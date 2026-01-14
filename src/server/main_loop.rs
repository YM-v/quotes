use std::{
    cmp::Reverse,
    collections::{BinaryHeap, HashMap, HashSet},
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    sync::{Arc, LazyLock, atomic::AtomicBool},
    time::{Duration, Instant},
};

use anyhow::Context;
use log::{debug, info};
use mio::{
    Events, Interest, Token, Waker,
    net::{TcpListener, TcpStream, UdpSocket},
};
use regex::Regex;

mod nonblocking_read_line;
mod nonblocking_write;

use nonblocking_read_line::non_blocking_read_line;
use nonblocking_write::non_blocking_write;

use crate::{Dispatcher, KNOWN_TICKERS};

struct Poll {
    poll: mio::Poll,
    next_token_id: usize,
}

impl Poll {
    fn new() -> io::Result<Self> {
        Ok(Self {
            poll: mio::Poll::new()?,
            next_token_id: 0,
        })
    }

    fn new_waker(&mut self) -> io::Result<(Waker, Token)> {
        let token = Token(self.next_token_id);
        let waker = Waker::new(self.poll.registry(), token)?;
        self.next_token_id += 1;
        Ok((waker, token))
    }

    fn register<S>(&mut self, source: &mut S, interests: Interest) -> io::Result<Token>
    where
        S: mio::event::Source,
    {
        let token = Token(self.next_token_id);
        self.poll.registry().register(source, token, interests)?;
        self.next_token_id += 1;
        Ok(token)
    }

    fn deregister<S>(&self, source: &mut S)
    where
        S: mio::event::Source,
    {
        self.poll
            .registry()
            .deregister(source)
            .expect("Deregistration should be successful");
    }

    fn poll(&mut self, events: &mut Events, timeout: Duration) -> io::Result<()> {
        loop {
            match self.poll.poll(events, Some(timeout)) {
                Ok(_) => break Ok(()),
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                // It's unclear what can be done with poll errors,
                // so we return an error and exit the main loop
                Err(e) => break Err(e),
            }
        }
    }
}

struct TcpCommunication {
    listener: TcpListener,
    listener_token: Token,
    connections: HashMap<Token, TcpConnection>,
}

impl TcpCommunication {
    fn new(addr: SocketAddr, poll: &mut Poll) -> anyhow::Result<Self> {
        let mut listener = TcpListener::bind(addr).context("Failed to create TCP listener")?;
        let listener_token = poll
            .register(&mut listener, Interest::READABLE)
            .context("Failed to configure Poll for TCP listener")?;
        Ok(Self {
            listener,
            listener_token,
            connections: HashMap::new(),
        })
    }

    fn accept(&mut self, poll: &mut Poll) -> anyhow::Result<()> {
        loop {
            match self.listener.accept() {
                Ok((mut stream, addr)) => {
                    match poll.register(&mut stream, Interest::READABLE | Interest::WRITABLE) {
                        Ok(token) => {
                            let connection = TcpConnection::new(token, stream);
                            info!(
                                "New connection from {addr} through interface {} [{}]",
                                connection.interface(),
                                token.0
                            );
                            self.connections.insert(token, connection);
                        }
                        Err(e) => {
                            // I think it's safe to continue working here.
                            // If there's a problem with Poll, the next call to poll()
                            // in the main loop will fail
                            info!("Failed to configure Poll for connection from {addr}: {e}");
                        }
                    }
                }

                // These errors are not critical, so we continue
                Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(ref e) if e.kind() == io::ErrorKind::ConnectionReset => continue,
                Err(ref e) if e.kind() == io::ErrorKind::ConnectionAborted => continue,

                // All connections have been processed
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break Ok(()),

                // The remaining errors are critical, so we exit with an error
                Err(e) => Err(e).context("Failed to accept connection")?,
            }
        }
    }

    fn contains(&self, token: &Token) -> bool {
        self.connections.contains_key(token)
    }

    fn get_connection(&mut self, token: &Token) -> &mut TcpConnection {
        self.connections
            .get_mut(token)
            .expect("The connection must exist")
    }

    fn drop_connection(&mut self, token: &Token, poll: &mut Poll) {
        let mut connection = self
            .connections
            .remove(token)
            .expect("The connection must exist");
        poll.deregister(&mut connection.stream);
        info!("Connection dropped [{}]", token.0);
    }
}

// A simple TCP communication protocol is implemented.
// Communication proceeds as follows:
// 1. The client establishes a connection with the server.
// 2. The client sends a command to the server.
// 3. The server executes the command and sends a response to the client.
//    If the command is invalid or cannot be executed, the server sends
//    an error message to the client.
// 4. After the server responds, the client can send the next command
//    or terminate the connection.
// 5. The server can independently close the connection if read and/or
//    write errors occur.
//
// The following commands are supported:
// 1. LIST\n
//    Request a list of tickers supported by the server.
//    Server response: OK\n<TICKERS>\n
// 2. GET <TICKER>\n
//    Request data for ticker <TICKER>.
//    Server response: OK\n<DATA>\n
// 3. STREAM udp://<IP>:<PORT> <TICKERS>
//    Request to stream quotes for the specified tickers <TICKERS>
//    to address <IP>:<PORT> via UDP.
//    Server response: OK\n\n
//
// In case of an error, the server returns an error message of the following type:
// ERR <MSG>\n
struct TcpConnection {
    token: Token,
    stream: TcpStream,
    in_buf: Vec<u8>,
    out_buf: Vec<u8>,
}

impl TcpConnection {
    fn new(token: Token, stream: TcpStream) -> Self {
        Self {
            token,
            stream,
            in_buf: Vec::with_capacity(1024),
            out_buf: Vec::with_capacity(1024),
        }
    }

    fn interface(&self) -> IpAddr {
        self.stream
            .local_addr()
            .expect("The local address must be accessible")
            .ip()
    }

    fn process_incoming_commands<F>(&mut self, mut f: F) -> anyhow::Result<()>
    where
        F: FnMut(Command) -> Result<String, String>,
    {
        loop {
            match non_blocking_read_line(&mut self.stream, &mut self.in_buf) {
                Ok(line) => {
                    let msg = match String::from_utf8(line) {
                        Ok(line) => match Command::from_str(&line) {
                            Ok(cmd) => match f(cmd) {
                                Ok(msg) => format!("OK\n{msg}\n"),
                                Err(msg) => format!("ERR {msg}\n"),
                            },
                            Err(msg) => format!("ERR {msg}\n"),
                        },
                        Err(_) => "ERR Invalid command line characters".to_string(),
                    };

                    self.write(msg.as_bytes()).with_context(|| {
                        format!("Failed to write to connection [{}]", self.token.0)
                    })?;
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break Ok(()),
                Err(e) => {
                    break Err(e)
                        .context(format!("Failed to read from connection [{}]", self.token.0));
                }
            }
        }
    }

    fn write(&mut self, line: &[u8]) -> io::Result<()> {
        if let Err(e) = non_blocking_write(&mut self.stream, &mut self.out_buf, line) {
            if e.kind() != io::ErrorKind::WouldBlock {
                return Err(e);
            }
        }
        Ok(())
    }
}

#[derive(Debug)]
enum Command<'a> {
    List,
    Get(&'a str),
    Stream(SocketAddr, Vec<&'a str>),
}

impl<'a> Command<'a> {
    fn from_str(cmdline: &'a str) -> Result<Command<'a>, String> {
        static GET_RE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new("^GET ([A-Z]+)\n$").expect("The regular expression must be valid")
        });

        static STREAM_RE: LazyLock<Regex> = LazyLock::new(|| {
            Regex::new(concat!(
                    "^STREAM udp://",
                    "(",
                    "(?:(?:(?:[0-9]|[1-9][0-9]|1[0-9][0-9]|2[0-4][0-9]|25[0-5])\\.){3}",
                    "(?:[0-2]|[1-9][0-9]|1[0-9][0-9]|2[0-4][0-9]|25[0-5]))",
                    ":",
                    "(?:[1-9][0-9]{0,3}|[1-5][0-9]{4}|6[0-4][0-9]{3}|65[0-4][0-9]{2}|655[0-2][0-9]|6553[0-5])",
                    ") ",
                    "((?:(?:[A-Z]+),)*(?:[A-Z]+))\n$"
                )).expect("The regular expression must be valid")
        });

        if cmdline == "LIST\n" {
            Ok(Command::List)
        } else if GET_RE.is_match(&cmdline) {
            let (_, [ticker]) = GET_RE
                .captures(&cmdline)
                .map(|caps| caps.extract())
                .unwrap();
            Ok(Command::Get(ticker))
        } else if STREAM_RE.is_match(&cmdline) {
            let (_, [addr, tickers]) = STREAM_RE
                .captures(&cmdline)
                .map(|caps| caps.extract())
                .unwrap();
            Ok(Command::Stream(
                addr.parse().expect("The socket address must be valid"),
                tickers.split(',').collect(),
            ))
        } else {
            Err("Unknown command".to_string())
        }
    }
}

struct UdpClientData {
    token: Token,
    socket: UdpSocket,
    addr: SocketAddr,
    activated: AtomicBool,
    closed: AtomicBool,
}

struct UdpClient {
    data: Arc<UdpClientData>,
    keep_alive_instant: Instant,
}

impl UdpClient {
    fn new(interface: IpAddr, addr: SocketAddr, poll: &mut Poll) -> anyhow::Result<Self> {
        let mut socket = UdpSocket::bind(SocketAddr::new(interface, 0))
            .context("Failed to create UDP socket")?;
        let token = poll
            .register(&mut socket, Interest::READABLE)
            .context("Failed to configure Poll for UDP socket")?;
        let data = Arc::new(UdpClientData {
            token,
            socket,
            addr,
            activated: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        });
        Ok(Self {
            data,
            keep_alive_instant: Instant::now(),
        })
    }

    fn token(&self) -> Token {
        self.data.token
    }

    fn addr(&self) -> SocketAddr {
        self.data.addr
    }

    fn is_activated(&self) -> bool {
        self.data
            .activated
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    fn is_closed(&self) -> bool {
        self.data.closed.load(std::sync::atomic::Ordering::Relaxed)
    }

    fn sender(&self) -> UdpSender {
        UdpSender {
            data: self.data.clone(),
        }
    }
}

pub(crate) struct UdpSender {
    data: Arc<UdpClientData>,
}

impl UdpSender {
    pub(crate) fn addr(&self) -> SocketAddr {
        self.data.addr
    }

    pub(crate) fn activate(&self) {
        self.data
            .activated
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    pub(crate) fn send(&self, data: &[u8]) -> io::Result<()> {
        let sz = self.data.socket.send_to(data, self.data.addr)?;
        if data.len() != sz {
            panic!("UDP datagram sent incompletely");
        }
        Ok(())
    }

    pub(crate) fn close(self) {
        self.data
            .closed
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
}

struct UdpCommunication {
    clients: HashMap<Token, UdpClient>,
    non_activated_clients: HashSet<Token>,
    keep_alive_queue: BinaryHeap<Reverse<(Instant, Token)>>,
}

impl UdpCommunication {
    const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

    fn new() -> Self {
        Self {
            clients: HashMap::new(),
            non_activated_clients: HashSet::new(),
            keep_alive_queue: BinaryHeap::new(),
        }
    }

    fn contains(&self, token: &Token) -> bool {
        self.clients.contains_key(token)
    }

    fn add_client(&mut self, client: UdpClient) {
        let token = client.token();
        self.clients.insert(token, client);
        self.non_activated_clients.insert(token);
    }

    fn process_keep_alive(&mut self, poll: &mut Poll, dispatcher: &mut Dispatcher) {
        let activated_clients: Vec<Token> = self
            .non_activated_clients
            .extract_if(|token| {
                self.clients
                    .get(token)
                    .expect("The client must exist")
                    .is_activated()
            })
            .collect();

        for token in activated_clients {
            let client = self.clients.get_mut(&token).expect("The client must exits");
            client.keep_alive_instant = Instant::now();
            self.keep_alive_queue
                .push(Reverse((client.keep_alive_instant, token)));
        }

        while let Some(Reverse((instant, _))) = self.keep_alive_queue.peek()
            && instant.elapsed() > UdpCommunication::KEEP_ALIVE_TIMEOUT
        {
            let token = self.keep_alive_queue.pop().unwrap().0.1;
            let client = self.clients.get_mut(&token).expect("The client must exist");
            if client.is_closed() {
                poll.deregister(
                    &mut Arc::get_mut(&mut client.data)
                        .expect("Client should not be shared")
                        .socket,
                );
                self.clients.remove(&token).expect("The client must exist");
            } else if client.keep_alive_instant.elapsed() > UdpCommunication::KEEP_ALIVE_TIMEOUT {
                dispatcher.delete_client(client.addr());
                self.keep_alive_queue.push(Reverse((
                    Instant::now() - UdpCommunication::KEEP_ALIVE_TIMEOUT,
                    token,
                )))
            } else {
                self.keep_alive_queue
                    .push(Reverse((client.keep_alive_instant, token)));
            }
        }
    }

    fn process_keep_alive_message(&mut self, token: &Token) {
        let client = self.clients.get_mut(token).expect("The client must exist");
        let mut buf = [0u8; 16];
        loop {
            match client.data.socket.recv_from(&mut buf) {
                Ok((sz, addr)) => {
                    if addr == client.addr() && sz == 10 && &buf[..10] == b"KEEPALIVE\n" {
                        client.keep_alive_instant = Instant::now();
                    }
                }
                Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => break,
                Err(e) => {
                    debug!("Error reading from UDP socket: {e}");
                }
            }
        }
    }
}

pub(super) struct MainLoop {
    poll: Poll,
    waker: (Arc<Waker>, Token),
    listen_addr: SocketAddr,
}

impl MainLoop {
    pub(super) fn new(ip: Ipv4Addr, port: u16) -> anyhow::Result<Self> {
        let mut poll = Poll::new().context("Failed to create Poll")?;
        let (waker, waker_token) = poll.new_waker().context("Failed to create Waker")?;
        let waker = Arc::new(waker);

        Ok(Self {
            poll,
            waker: (waker, waker_token),
            listen_addr: SocketAddr::new(ip.into(), port),
        })
    }

    pub(super) fn get_stopper(&self) -> MainLoopStopper {
        MainLoopStopper {
            waker: Arc::clone(&self.waker.0),
        }
    }

    pub(super) fn exec(mut self, dispatcher: &mut Dispatcher) -> anyhow::Result<()> {
        info!("The main loop starts");

        let mut tcp = TcpCommunication::new(self.listen_addr, &mut self.poll)
            .context("Failed to initialize TCP communication")?;

        let mut udp = UdpCommunication::new();

        let mut events = Events::with_capacity(16);

        'top_level: loop {
            self.poll
                .poll(&mut events, Duration::from_millis(100))
                .context("The poll() call failed")?;

            for event in &events {
                match event.token() {
                    token if token == self.waker.1 => break 'top_level,

                    token if token == tcp.listener_token => tcp.accept(&mut self.poll)?,

                    token if tcp.contains(&token) => {
                        let connection = tcp.get_connection(&token);
                        let interface = connection.interface();
                        let result = if event.is_readable() {
                            connection.process_incoming_commands(|cmd| match cmd {
                                Command::List => Ok(Self::get_tickers()),
                                Command::Get(ticker) => Self::get_stock_quote(ticker, dispatcher),
                                Command::Stream(addr, tickers) => {
                                    self.add_stream(interface, addr, tickers, dispatcher, &mut udp)
                                }
                            })
                        } else if event.is_writable() {
                            connection.write(&[]).with_context(|| {
                                format!("Failed to write to connection [{}]", token.0)
                            })
                        } else {
                            Ok(())
                        };
                        if let Err(e) = result {
                            info!("{e:#}");
                            tcp.drop_connection(&token, &mut self.poll);
                        }
                    }

                    token if udp.contains(&token) => {
                        udp.process_keep_alive_message(&token);
                    }

                    _ => {}
                }
            }

            udp.process_keep_alive(&mut self.poll, dispatcher);
        }

        info!("The main loop ends");
        Ok(())
    }

    fn get_tickers() -> String {
        let known_tickers = KNOWN_TICKERS
            .get()
            .expect("The list of known tickers must be initialized");
        known_tickers.get_tickers()
    }

    fn get_stock_quote(ticker: &str, dispatcher: &Dispatcher) -> Result<String, String> {
        let known_tickers = KNOWN_TICKERS
            .get()
            .expect("The list of known tickers must be initialized");
        if !known_tickers.contains(&ticker) {
            return Err(format!("Unknown ticker {ticker}"));
        }
        if let Some(stock_quote) = dispatcher.get_stock_quote(&ticker) {
            Ok(serde_json::to_string(&stock_quote).expect("Serialization should be successful"))
        } else {
            Err(format!(
                "The stock quote is not yet available for the ticker {ticker}"
            ))
        }
    }

    fn add_stream(
        &mut self,
        interface: IpAddr,
        addr: SocketAddr,
        tickers: Vec<&str>,
        dispatcher: &mut Dispatcher,
        udp: &mut UdpCommunication,
    ) -> Result<String, String> {
        let known_tickers = KNOWN_TICKERS
            .get()
            .expect("The list of known tickers must be initialized");
        for ticker in &tickers {
            if !known_tickers.contains(ticker) {
                return Err(format!("Unknown ticker {ticker}"));
            }
        }

        match UdpClient::new(interface, addr, &mut self.poll) {
            Ok(client) => {
                dispatcher.add_client(client.sender(), tickers)?;
                udp.add_client(client);
                Ok(String::new())
            }
            Err(e) => {
                debug!(
                    "Failed to create UDP client for stream {} on interface {}: {:#}",
                    addr, interface, e
                );
                Err("Internal error".to_string())
            }
        }
    }
}

pub(super) struct MainLoopStopper {
    waker: Arc<Waker>,
}

impl MainLoopStopper {
    pub(super) fn stop(&self) {
        self.waker.wake().expect("The wake() call should succeed");
    }
}
