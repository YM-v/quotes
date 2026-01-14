use std::{
    net::Ipv4Addr,
    path::PathBuf,
    sync::{OnceLock, mpsc::channel},
};

use anyhow::Context;
use clap::Parser;

mod dispatcher;
mod generator;
mod known_tickers;
mod main_loop;

use dispatcher::Dispatcher;
use generator::Generator;
use known_tickers::KnownTickers;
use main_loop::MainLoop;

static KNOWN_TICKERS: OnceLock<KnownTickers> = OnceLock::new();

#[derive(Parser)]
#[command(version, about, long_about = None)]
struct Cli {
    #[arg(short = 'a', long, value_name = "IP")]
    #[arg(help = "Server IPv4 address")]
    #[arg(default_value_t = Ipv4Addr::UNSPECIFIED)]
    server_addr: Ipv4Addr,

    #[arg(short = 'p', long, value_name = "PORT")]
    #[arg(help = "Server port")]
    #[arg(value_parser = clap::value_parser!(u16).range(1..))]
    #[arg(default_value_t = 2048)]
    server_port: u16,

    #[arg(help = "File with known tickers and rules")]
    tickers_file: Option<PathBuf>,
}

fn main() -> anyhow::Result<()> {
    env_logger::init();

    let cli = Cli::parse();
    init_known_tickers(&cli.tickers_file)?;

    // Server threads:
    // - The main thread for network communication over TCP
    //   and Keep Alive monitoring for UDP.
    // - The stock quote generator thread.
    // - The stock quote dispatcher thread.
    // - A thread for each UDP stock quote stream.
    //
    // The generator and dispatcher communicate via a channel.
    // The generator writes stock quotes to the channel, the dispatcher
    // reads them from the channel, and then distributes them to UDP streams
    // through separate channels.
    //
    // Termination occurs as follows: the main loop of the main thread completes,
    // after which the generator thread terminates (using an atomic variable).
    // The generator closes the transmit portion of the channel to the dispatcher,
    // which terminates the dispatcher loop. The dispatcher closes the transmit
    // portions of all channels to UDP streams, which terminates them.
    // The server terminates.

    let main_loop =
        MainLoop::new(cli.server_addr, cli.server_port).context("Failed to create main loop")?;

    let stopper = main_loop.get_stopper();
    ctrlc::set_handler(move || stopper.stop()).context("Failed to register Ctrl+C handler")?;

    let (stock_quote_sender, stock_quote_receiver) = channel();
    let generator = Generator::start(stock_quote_sender);
    let mut dispatcher = Dispatcher::start(stock_quote_receiver);

    main_loop
        .exec(&mut dispatcher)
        .context("Error while executing the main loop")?;

    generator.stop();
    dispatcher.stop();

    Ok(())
}

fn init_known_tickers(tickers_file: &Option<PathBuf>) -> anyhow::Result<()> {
    let known_tickers = KnownTickers::new(tickers_file)
        .context("Error reading file with known tickers and rules")?;

    KNOWN_TICKERS
        .set(known_tickers)
        .expect("Initialization of known tickers should be okay");

    Ok(())
}
