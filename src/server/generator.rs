use std::{
    cmp::Reverse,
    collections::BinaryHeap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
        mpsc::Sender,
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use log::{debug, info};
use serde::Serialize;

use crate::{KNOWN_TICKERS, known_tickers::TickerRules};

#[derive(Debug, Copy, Clone, Serialize)]
pub(crate) struct StockQuote {
    pub(crate) ticker: &'static str,
    pub(crate) price: f64,
    pub(crate) volume: u32,
    pub(crate) timestamp: u64,
}

#[derive(Debug)]
pub(super) struct Generator {
    join_handle: JoinHandle<()>,
    stop_requested: Arc<AtomicBool>,
}

impl Generator {
    pub(super) fn start(stock_quote_sender: Sender<StockQuote>) -> Self {
        let stop_requested = Arc::new(AtomicBool::new(false));
        let stop_requested_clone = stop_requested.clone();
        let join_handle = thread::spawn(move || {
            generator_thread_func(stock_quote_sender, stop_requested_clone);
        });
        Self {
            join_handle,
            stop_requested,
        }
    }

    pub(super) fn stop(self) {
        self.stop_requested.store(true, Ordering::Relaxed);
        self.join_handle
            .join()
            .expect("The generator thread must be already spawned");
    }
}

const SLEEP_TIME_MS: u64 = 50;
const SLEEP_DURATION: Duration = Duration::from_millis(SLEEP_TIME_MS);

fn generator_thread_func(stock_quote_sender: Sender<StockQuote>, stop_requested: Arc<AtomicBool>) {
    // How the stock quote generator works:
    // The generator has a priority queue sorted by the next stock quote generation time
    // (the shorter the time, the higher the priority). Every 50 ms, the generator checks
    // the queue and, for quotes whose time has expired, generates new data and the next
    // generation time. The generated quote data is transmitted to the channel, and the
    // quote itself, with the new generation time, is placed back in the queue.
    // And so on.

    info!("The generator thread starts");

    let known_tickers = &KNOWN_TICKERS
        .get()
        .expect("The list of known tickers must be initialized");

    let mut current_time_ms = 0;

    // Priority queue (min-heap) by next data generation time
    let mut heap = BinaryHeap::with_capacity(known_tickers.len());
    for (ticker, rules) in known_tickers.iter() {
        // We ignore the quote data here, simulating the absence of quote data
        // at the initial moment
        let (_, next_gen_time_ms) = gen_data(ticker, rules, current_time_ms);
        heap.push(Reverse((next_gen_time_ms, ticker)));
    }

    while !stop_requested.load(Ordering::Relaxed) {
        while heap.peek().expect("Heap must not be empty").0.0 <= current_time_ms {
            let (_, ticker) = heap.pop().expect("Heap must not be empty").0;

            debug!(
                "Generate new data for ticker {}@{}ms",
                ticker, current_time_ms
            );

            let rules = known_tickers.get_rules(&ticker);
            let (stock_quote, next_gen_time_ms) = gen_data(ticker, rules, current_time_ms);

            debug!("{:?}", stock_quote);

            stock_quote_sender
                .send(stock_quote)
                .expect("Sending data to the channel should be okay");

            heap.push(Reverse((next_gen_time_ms, ticker)));
        }

        thread::sleep(SLEEP_DURATION);
        current_time_ms += SLEEP_TIME_MS;
    }

    info!("The generator thread ends");
}

fn gen_data(ticker: &'static str, rules: &TickerRules, time_ms: u64) -> (StockQuote, u64) {
    let time = time_ms as f64 / 1000.0;

    let stock_quote = StockQuote {
        ticker,
        price: rules.price_change_rule.calculate(time, get_random),
        volume: rules.volume_change_rule.calculate(time, get_random).round() as u32,
        timestamp: get_timestamp(),
    };

    // Generate a timeout that is a multiple of the generator thread's wait time
    let timeout = rules.timeout_change_rule.calculate(time, get_random);
    let timeout = ((timeout / (SLEEP_TIME_MS as f64)).round() as u64 + 1) * SLEEP_TIME_MS;

    (stock_quote, time_ms + timeout)
}

#[cfg(not(test))]
mod helpers {
    use rand::Rng;
    use std::time::SystemTime;

    pub(super) fn get_random(max: f64) -> f64 {
        assert!(max >= 0.0);
        rand::rng().random_range(-max..=max)
    }

    pub(super) fn get_timestamp() -> u64 {
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("The system time must be after the Unix epoch")
            .as_secs()
    }
}

#[cfg(test)]
mod helpers {
    pub(super) fn get_random(max: f64) -> f64 {
        assert!(max >= 0.0);
        max * 0.1
    }

    pub(super) fn get_timestamp() -> u64 {
        1234567890
    }
}

use helpers::*;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_gen_data() {
        let rules =
            TickerRules::from_str("price=1000,100 volume=2450,1480 timeout=856,483").unwrap();
        let (stock_quote, timeout_ms) = gen_data("X", &rules, 1000);
        assert_eq!(stock_quote.ticker, "X");
        assert_eq!(stock_quote.price, 1010.);
        assert_eq!(stock_quote.volume, 2598);
        assert_eq!(stock_quote.timestamp, 1234567890);
        assert_eq!(timeout_ms, 1950);
    }
}
