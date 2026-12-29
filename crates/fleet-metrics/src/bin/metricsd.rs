//! Serve one shared sample per second. A slow reader cannot queue old samples.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use fleet_metrics::endpoint::{Endpoint, allowed, check_local, limits};
use fleet_metrics::{DEADLINE, PATH, Sample, now_ms};
use fleet_sched::worker::MetricsReader;
use futures_util::{SinkExt, StreamExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::time::timeout;
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::accept_hdr_async_with_config;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{Callback, ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;

#[derive(Debug, Parser)]
#[command(about = "Stream local machine metrics over mutually authenticated WSS")]
struct Args {
    #[command(flatten)]
    endpoint: Endpoint,
    /// Local path on the volume to measure.
    #[arg(long, default_value = "/")]
    volume: PathBuf,
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<()> {
    let Args { endpoint, volume } = Args::parse();
    endpoint.name()?;
    check_local(endpoint.addr.ip())?;
    let tls = endpoint.acceptor()?;
    let mut reader = MetricsReader::new(&volume)?;
    let listener = TcpListener::bind(endpoint.addr).await?;
    eprintln!("listening {}", listener.local_addr()?);

    let (updates, latest) = watch::channel(None);
    // Prime CPU counters for a full period. Blocking OS reads never run on the network reactor.
    std::thread::spawn(move || {
        for seq in 1_u64.. {
            std::thread::sleep(Duration::from_secs(1));
            let sample = now_ms().ok().and_then(|ts_ms| {
                let reading = reader.read()?;
                Some(Sample {
                    v: 1,
                    host: endpoint.host.clone(),
                    seq,
                    ts_ms,
                    cpu_pct: reading.cpu_pct.into(),
                    available_bytes: reading.available_bytes,
                    disk_free_bytes: reading.disk_free_bytes,
                })
            });
            if updates.send(sample).is_err() {
                break;
            }
        }
    });

    let slots = Arc::new(Semaphore::new(8));
    loop {
        let (socket, peer) = listener.accept().await?;
        if !allowed(peer.ip()) {
            continue;
        }
        let Ok(permit) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let tls = tls.clone();
        let samples = latest.clone();
        tokio::spawn(async move {
            let _permit = permit;
            // A failed handshake, invalid input or stalled peer only ends its own connection.
            let _ = stream(socket, tls, samples).await;
        });
    }
}

struct MetricsOnly;

impl Callback for MetricsOnly {
    fn on_request(self, request: &Request, response: Response) -> Result<Response, ErrorResponse> {
        if request.uri() == PATH {
            Ok(response)
        } else {
            let mut error = ErrorResponse::new(None);
            *error.status_mut() = StatusCode::NOT_FOUND;
            Err(error)
        }
    }
}

async fn stream(socket: TcpStream, tls: TlsAcceptor, mut samples: watch::Receiver<Option<Sample>>) -> Result<()> {
    let mut ws = timeout(DEADLINE, async {
        let secure = tls.accept(socket).await?;
        accept_hdr_async_with_config(secure, MetricsOnly, Some(limits())).await
    })
    .await??;

    // Start with a new sample even if the last one predates the handshake.
    samples.mark_unchanged();
    loop {
        tokio::select! {
            // This is a receive-only feed for the client. No application input is accepted.
            _ = ws.next() => return Ok(()),
            changed = timeout(DEADLINE, samples.changed()) => changed??,
        }
        let text = {
            let current = samples.borrow_and_update();
            let sample = current.as_ref().context("reading unavailable")?;
            sample.validate(&sample.host, now_ms()?, 0, 0)?;
            serde_json::to_string(sample)?
        };
        timeout(DEADLINE, ws.send(Message::text(text))).await??;
    }
}
