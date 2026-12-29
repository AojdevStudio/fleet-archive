//! Emit only validated samples on stdout. Outages and recovery go to stderr.

use std::num::NonZeroU32;
use std::time::Duration;

use anyhow::{Context, Result, bail};
use clap::Parser;
use fleet_metrics::endpoint::{Endpoint, check_local, limits};
use fleet_metrics::{DEADLINE, PATH, Sample, now_ms};
use futures_util::StreamExt;
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::Message;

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
    let name = args.endpoint.name()?;
    let tls = args.endpoint.connector()?;
    let mut remaining = args.count.get();
    let mut previous_ms = 0;
    for attempt in 0..=args.retries {
        let result: Result<()> = async {
            let (mut ws, _) = timeout(DEADLINE, async {
                let socket = TcpStream::connect(args.endpoint.addr).await?;
                check_local(socket.local_addr()?.ip())?;
                let secure = tls.connect(name.clone(), socket).await?;
                let uri = format!("wss://{}{PATH}", args.endpoint.addr);
                Ok::<_, anyhow::Error>(client_async_with_config(uri, secure, Some(limits())).await?)
            })
            .await
            .context("connection timed out")??;

            // A restarted server may reset its sequence, but never replay a timestamp.
            let mut previous_seq = 0;
            while remaining > 0 {
                let message = timeout(DEADLINE, ws.next())
                    .await
                    .context("reading timed out")?
                    .context("disconnected")??;
                let Message::Text(text) = message else {
                    bail!("expected a metrics text frame")
                };
                let sample: Sample = serde_json::from_str(&text)?;
                sample.validate(&args.endpoint.host, now_ms()?, previous_seq, previous_ms)?;
                if attempt > 0 && previous_seq == 0 {
                    eprintln!("reconnected");
                }
                println!("{}", serde_json::to_string(&sample)?);
                previous_seq = sample.seq;
                previous_ms = sample.ts_ms;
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
