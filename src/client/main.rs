use std::{
    fs,
    io::{self, BufRead, Write},
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream},
    path::PathBuf,
    time::{Duration, SystemTime},
};

use anyhow::{Context, anyhow};
use chrono::{DateTime, Utc};
use clap::Parser;
use log::{debug, info, warn};

#[derive(clap::Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[arg(short = 'a', long, value_name = "IP")]
    #[arg(help = "IP address of the stock quote server")]
    #[arg(default_value_t = Ipv4Addr::LOCALHOST)]
    server_addr: Ipv4Addr,

    #[arg(short = 'p', long, value_name = "PORT")]
    #[arg(help = "Port of the stock quote server")]
    #[arg(value_parser = clap::value_parser!(u16).range(1..))]
    #[arg(default_value_t = 2048)]
    server_port: u16,

    #[arg(short = 'u', long, value_name = "PORT")]
    #[arg(help = "UDP port for receiving stock quotes from the server")]
    #[arg(default_value_t = 0)]
    udp_port: u16,

    #[command(flatten)]
    tickers: Tickers,
}

#[derive(clap::Args)]
#[group(required = true, multiple = false)]
struct Tickers {
    #[arg(short, long)]
    #[arg(help = "Comma separated list of tickers to subscribe to")]
    tickers: Option<String>,

    #[arg(help = "File with a list of tickers for subscription")]
    tickers_file: Option<PathBuf>,
}

impl Tickers {
    fn take(self) -> anyhow::Result<String> {
        // There's no processing here, as I think it's unnecessary. A full check can only be
        // performed server-side, as only the server knows the list of tickers it supports.
        // Here, you can only perform some basic checking, but why bother if the server will
        // check everything anyway when you subscribe to tickers?
        Ok(if self.tickers.is_some() {
            self.tickers.unwrap()
        } else {
            let file = self.tickers_file.expect("Tickers file must be specified");
            fs::read_to_string(&file)
                .with_context(|| format!("Failed to read tickers file {}", file.to_string_lossy()))?
                .replace('\n', ",")
                .replace('\r', "")
        })
    }
}

const STREAM_TOKEN: mio::Token = mio::Token(0);
const SHUTDOWN_TOKEN: mio::Token = mio::Token(1);
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(2);
const STOCK_QUOTE_BUF_SIZE: usize = 256;

fn main() -> anyhow::Result<()> {
    env_logger::init();

    let cli = Cli::parse();
    let tickers = cli.tickers.take()?;

    debug!("Expected tickers: {}", tickers);

    let mut stock_quotes_stream = subsribe_to_tickers(
        SocketAddrV4::new(cli.server_addr, cli.server_port),
        cli.udp_port,
        &tickers,
    )?;

    let mut poll = mio::Poll::new().context("Failed to create poll")?;
    let shutdown_waker = mio::Waker::new(poll.registry(), SHUTDOWN_TOKEN)
        .context("Failed to create shutdown waker")?;

    ctrlc::set_handler(move || {
        shutdown_waker
            .wake()
            .expect("Failed to terminate process gracefully")
    })
    .expect("Error setting Ctrl-C handler");

    poll.registry()
        .register(
            &mut stock_quotes_stream,
            STREAM_TOKEN,
            mio::Interest::READABLE,
        )
        .context("Failed to configure poll")?;

    let mut buf = [0; STOCK_QUOTE_BUF_SIZE];
    let mut events = mio::Events::with_capacity(1);
    let mut srv_addr: Option<SocketAddr> = None;
    let mut keep_alive_last_time = SystemTime::now();

    info!("Starting main loop…");

    // The project specifications called for two threads - one for receiving quote data
    // and the other for maintaining the connection - and also specified the need for
    // graceful shutdown when pressing Ctrl+C. I implemented a slightly different approach
    // and used an asynchronous I/O library, which makes it easy to organize both receiving
    // quote data and maintaining the connection within a single thread. Asynchronous I/O
    // also allows for a proper shutdown process if needed.
    'top_level: loop {
        match poll.poll(&mut events, Some(KEEP_ALIVE_TIMEOUT)) {
            Ok(_) => {}
            Err(ref e) if e.kind() == io::ErrorKind::Interrupted => continue,
            Err(e) => Err(e).context("Poll call failed")?,
        }

        for event in &events {
            match event.token() {
                STREAM_TOKEN => {
                    let (nbytes, addr) = stock_quotes_stream
                        .recv_from(&mut buf)
                        .context("Unable to read UDP packet")?;

                    // When we first receive valid data from the server, we save the server
                    // address and subsequently ignore all datagrams with a different address.
                    if srv_addr.is_none() && print_stock_quote(&buf[..nbytes]).is_ok() {
                        srv_addr = Some(addr);
                    } else if srv_addr.is_some() {
                        if let Err(e) = print_stock_quote(&buf[..nbytes]) {
                            warn!(
                                "Invalid data received from the server: {:?} {}",
                                &buf[..nbytes],
                                e
                            );
                        }
                    }
                }
                SHUTDOWN_TOKEN => break 'top_level,
                _ => unreachable!(),
            }
        }

        if srv_addr.is_some()
            && keep_alive_last_time.elapsed().unwrap_or(KEEP_ALIVE_TIMEOUT) >= KEEP_ALIVE_TIMEOUT
        {
            debug!("Sending a keep-alive datagram…");
            stock_quotes_stream.send_to(b"KEEPALIVE\n", srv_addr.unwrap())?;
            keep_alive_last_time = SystemTime::now();
        }
    }

    info!("Shutting down…");

    Ok(())
}

fn subsribe_to_tickers(
    server: SocketAddrV4,
    udp_port: u16,
    tickers: &str,
) -> anyhow::Result<mio::net::UdpSocket> {
    let mut control_stream =
        TcpStream::connect(server).context("Failed to connect to the server")?;

    // After connecting to the server, we need to determine the local address
    // (specifically, the local IP address and the interface behind it).
    // This will allow us to bind the UDP socket to this same interface instead
    // of binding all interfaces.
    let control_stream_local_addr = control_stream
        .local_addr()
        .expect("The local TCP socket address is not available");

    assert!(control_stream_local_addr.is_ipv4());

    let stock_quotes_stream =
        mio::net::UdpSocket::bind(SocketAddr::new(control_stream_local_addr.ip(), udp_port))
            .context("Failed to open UDP socket")?;

    // Since the program supports specifying local UDP port 0, the OS will
    // automatically assign the port during binding. Therefore, after binding
    // the UDP socket, it is necessary to obtain the actual local socket address
    // information in order to transmit it to the server.
    let stock_quotes_stream_local_addr = stock_quotes_stream
        .local_addr()
        .expect("The local UDP socket address is not available");

    assert!(stock_quotes_stream_local_addr.is_ipv4());

    let request = format!(
        "STREAM udp://{}:{} {}\n",
        stock_quotes_stream_local_addr.ip(),
        stock_quotes_stream_local_addr.port(),
        tickers,
    );

    control_stream
        .write_all(request.as_bytes())
        .context("Failed to send stock quote subscription request to server")?;

    control_stream
        .flush()
        .context("Failed to send stock quote subscription request to server")?;

    let mut control_stream_reader = io::BufReader::new(control_stream);
    let mut responce = String::new();
    control_stream_reader
        .read_line(&mut responce)
        .context("Error receiving responce from server")?;

    if responce != "OK\n" {
        return Err(anyhow!(
            "Failed to subscribe to stock quotes. Server responce: '{}'",
            responce.trim()
        ));
    }

    Ok(stock_quotes_stream)
}

fn print_stock_quote(buf: &[u8]) -> anyhow::Result<()> {
    #[derive(serde::Deserialize)]
    struct StockQuote {
        ticker: String,
        price: f64,
        volume: u32,
        timestamp: u64,
    }

    let sq = serde_json::from_slice::<StockQuote>(buf)?;
    let timestamp = SystemTime::UNIX_EPOCH + Duration::from_secs(sq.timestamp);
    let timestamp = DateTime::<Utc>::from(timestamp);
    println!(
        "{}: ${:.2} {} @{}",
        sq.ticker, sq.price, sq.volume, timestamp
    );
    Ok(())
}
