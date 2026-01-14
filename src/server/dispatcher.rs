use std::{
    collections::HashMap,
    io,
    net::SocketAddr,
    sync::{
        Arc, Mutex,
        mpsc::{Receiver, Sender, channel},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use log::info;

use crate::{KNOWN_TICKERS, generator::StockQuote, main_loop::UdpSender};

struct ClientData {
    join_handle: JoinHandle<()>,
    tickers: Vec<&'static str>,
}

struct TickerData {
    stock_quote: Option<StockQuote>,
    clients: HashMap<SocketAddr, Sender<StockQuote>>,
}

struct DispatcherData {
    clients: HashMap<SocketAddr, ClientData>,
    tickers: HashMap<&'static str, TickerData>,
}

impl DispatcherData {
    fn add_client(&mut self, udp_sender: UdpSender, tickers: Vec<&str>) {
        let addr = udp_sender.addr();

        let (sender, receiver) = channel();
        let join_handle = thread::spawn(move || {
            let addr = udp_sender.addr();
            info!("The thread for UDP stream {addr} starts");

            const WOULDBLOCK_TIMEOUT: Duration = Duration::from_millis(50);

            let mut need_activate = true;
            let mut stock_quotes = receiver.iter().peekable();

            // We use peek because if for some reason we cannot send data via UDP
            // (we receive WouldBlock), the data will remain in the channel.
            while let Some(&stock_quote) = stock_quotes.peek() {
                let data = serde_json::to_string(&stock_quote)
                    .expect("Serialization should be successful");
                match udp_sender.send(data.as_bytes()) {
                    Ok(_) => {
                        if need_activate {
                            // After the first send, we "activate" the UDP stream,
                            // after which Keep Alive tracking will begin for it.
                            udp_sender.activate();
                            need_activate = false;
                        }
                        stock_quotes.next();
                    }
                    Err(ref e) if e.kind() == io::ErrorKind::WouldBlock => {
                        thread::sleep(WOULDBLOCK_TIMEOUT);
                        continue;
                    }
                    Err(e) => {
                        info!("Error writing data to UDP stream {addr}: {e:#}");
                        break;
                    }
                }
            }

            // We close the UDP stream here, after which it will be deleted in the main thread.
            udp_sender.close();

            info!("The thread for UDP stream {addr} ends");
        });

        let tickers = make_tickers_static(tickers);

        for ticker in &tickers {
            let ticker_data = self.tickers.get_mut(ticker).expect("The ticker must exist");
            ticker_data.clients.insert(addr, sender.clone());
            if let Some(stock_quote) = ticker_data.stock_quote {
                sender
                    .send(stock_quote)
                    .expect("The receiver must be accessible");
            }
        }

        self.clients.insert(
            addr,
            ClientData {
                join_handle,
                tickers,
            },
        );
    }

    fn delete_client(&mut self, addr: SocketAddr) {
        let client_data = self.clients.remove(&addr).expect("The client must exist");

        for ticker in &client_data.tickers {
            self.tickers
                .get_mut(ticker)
                .expect("The ticker must exist")
                .clients
                .remove(&addr)
                .expect("The client must exist");
        }

        client_data
            .join_handle
            .join()
            .expect("The thread for UDP stream must be already spawned");
    }
}

fn make_tickers_static(tickers: Vec<&str>) -> Vec<&'static str> {
    let known_tickers = KNOWN_TICKERS
        .get()
        .expect("The list of known tickers must be initialized");
    let mut static_tickers = Vec::with_capacity(tickers.len());
    for ticker in tickers {
        static_tickers.push(known_tickers.get_ticker(ticker));
    }
    static_tickers
}

pub(super) struct Dispatcher {
    join_handle: JoinHandle<()>,
    data: Arc<Mutex<DispatcherData>>,
}

impl Dispatcher {
    pub(super) fn start(stock_quote_receiver: Receiver<StockQuote>) -> Self {
        let mut data = DispatcherData {
            clients: HashMap::new(),
            tickers: HashMap::new(),
        };

        let known_tickers = KNOWN_TICKERS
            .get()
            .expect("The list of known tickers must be initialized");

        for (ticker, _) in known_tickers.iter() {
            data.tickers.insert(
                &ticker,
                TickerData {
                    stock_quote: None,
                    clients: HashMap::new(),
                },
            );
        }

        let data = Arc::new(Mutex::new(data));

        let join_handle = {
            let data = data.clone();
            thread::spawn(move || {
                info!("The dispatcher thread starts");

                while let Ok(stock_quote) = stock_quote_receiver.recv() {
                    let mut data = data.lock().expect("The mutex must not be poisoned");
                    let ticker_data = data
                        .tickers
                        .get_mut(stock_quote.ticker)
                        .expect("The ticker must exist");
                    ticker_data.stock_quote = Some(stock_quote);
                    for sender in ticker_data.clients.values() {
                        sender
                            .send(stock_quote)
                            .expect("The receiver must be accessible");
                    }
                }

                info!("The dispatcher thread ends");
            })
        };

        Self { join_handle, data }
    }

    pub(super) fn stop(mut self) {
        let client_addrs: Vec<SocketAddr> = self
            .data
            .lock()
            .expect("The mutex must not be poisoned")
            .clients
            .keys()
            .cloned()
            .collect();

        for addr in client_addrs {
            self.delete_client(addr);
        }

        self.join_handle
            .join()
            .expect("The dispatcher thread must be already spawned");
    }

    pub(crate) fn get_stock_quote(&self, ticker: &str) -> Option<StockQuote> {
        let data = self.data.lock().expect("The mutex must not be poisoned");
        data.tickers
            .get(ticker)
            .expect("The ticker must be exist")
            .stock_quote
    }

    pub(crate) fn add_client(
        &mut self,
        udp_sender: UdpSender,
        tickers: Vec<&str>,
    ) -> Result<(), String> {
        let addr = udp_sender.addr();
        let mut data = self.data.lock().expect("The mutex must not be poisoned");
        if data.clients.contains_key(&addr) {
            return Err(format!("UDP stream for {addr} already exists"));
        }

        data.add_client(udp_sender, tickers);
        Ok(())
    }

    pub(crate) fn delete_client(&mut self, addr: SocketAddr) {
        let mut data = self.data.lock().expect("The mutex must not be poisoned");
        data.delete_client(addr);
    }
}
