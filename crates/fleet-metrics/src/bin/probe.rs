//! Emit only validated samples on stdout. Outages and recovery go to stderr.

use std::num::NonZeroU32;
use std::time::Duration;

use anyhow::Result;
use clap::Parser;
use fleet_metrics::client::Client;
use fleet_metrics::endpoint::Endpoint;
use tokio::time::sleep;

#[derive(Debug, Parser)]
#[command(about = "Read fresh, ordered WSS metrics as JSON lines")]
struct Args {
    #[command(flatten)]
    endpoint: Endpoint,
    /// Number of validated samples to collect across connections.
    #[arg(long, default_value = "3")]
    count: NonZeroU32,
    /// Total additional connections allowed after an outage.
    #[arg(long, default_value = "0")]
    retries: u16,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let args = Args::parse();
    // Wrong arguments or unreadable certificates end the probe now instead of using up retries.
    args.endpoint.name()?;
    args.endpoint.connector()?;
    let mut client = Client::new(args.endpoint);
    let mut remaining = args.count.get();
    for attempt in 0..=args.retries {
        let result: Result<()> = async {
            let mut readings = client.connect().await?;
            let mut first = true;
            while remaining > 0 {
                let sample = readings.next().await?;
                if attempt > 0 && first {
                    eprintln!("reconnected");
                }
                first = false;
                println!("{}", serde_json::to_string(&sample)?);
                remaining -= 1;
            }
            Ok(())
        }
        .await;
        match result {
            Ok(()) => return Ok(()),
            Err(error) if attempt == args.retries => return Err(error.context("unavailable")),
            Err(error) => eprintln!("unavailable: {error}"),
        }
        sleep(Duration::from_secs(1)).await;
    }
    unreachable!("the final attempt always returns")
}
