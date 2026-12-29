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
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Semaphore, watch};
use tokio::time::{Instant, timeout, timeout_at};
use tokio_rustls::TlsAcceptor;
use tokio_tungstenite::accept_hdr_async_with_config;
use tokio_tungstenite::tungstenite::handshake::server::{Callback, ErrorResponse, Request, Response};
use tokio_tungstenite::tungstenite::http::StatusCode;
use tokio_tungstenite::tungstenite::{Error, Message};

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
    // Only a delivered sample moves this, so control frames cannot keep a silent feed open.
    let mut deadline = Instant::now() + DEADLINE;
    loop {
        tokio::select! {
            // An expired deadline must win over a peer that always has a frame waiting.
            biased;
            changed = timeout_at(deadline, samples.changed()) => changed??,
            incoming = ws.next() => match incoming {
                // tungstenite queues the Pong and sends it on the next read or write.
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                Some(Ok(Message::Close(_))) => {
                    // Send the queued Close reply, then end TLS cleanly.
                    timeout_at(deadline, async {
                        ws.flush().await?;
                        Ok::<_, Error>(ws.get_mut().shutdown().await?)
                    })
                    .await??;
                    return Ok(());
                }
                // This is a receive-only feed for the client. No application input is accepted.
                _ => return Ok(()),
            },
        }
        let text = {
            let current = samples.borrow_and_update();
            let sample = current.as_ref().context("reading unavailable")?;
            sample.validate(&sample.host, now_ms()?, 0, 0)?;
            serde_json::to_string(sample)?
        };
        timeout(DEADLINE, ws.send(Message::text(text))).await??;
        deadline = Instant::now() + DEADLINE;
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use tokio::time::interval;
    use tokio_tungstenite::client_async_with_config;

    use super::*;

    /// The real `stream` over loopback TLS, fed by a channel that never produces a sample.
    #[tokio::test]
    async fn control_traffic_does_not_extend_the_sample_deadline() -> Result<()> {
        timeout(Duration::from_secs(15), async {
            let tmp = tempfile::tempdir()?;
            for (role, name) in [("server", "node"), ("client", "reader")] {
                let made = std::process::Command::new("sh")
                    .arg(Path::new(env!("CARGO_MANIFEST_DIR")).join("test-identity.sh"))
                    .args([role, &format!("{name}.test")])
                    .arg(tmp.path().join(name))
                    .output()?;
                anyhow::ensure!(made.status.success(), "{}", String::from_utf8_lossy(&made.stderr));
            }
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let addr = listener.local_addr()?;
            let endpoint = |identity: &str, trust: &str| Endpoint {
                addr,
                host: "node.test".into(),
                identity: tmp.path().join(identity),
                trust: tmp.path().join(trust).join("ca.pem"),
            };
            let tls = endpoint("node", "reader").acceptor()?;
            let (_updates, latest) = watch::channel(None);
            let server = tokio::spawn(async move { stream(listener.accept().await?.0, tls, latest).await });

            let reader = endpoint("reader", "node");
            let secure = reader
                .connector()?
                .connect(reader.name()?, TcpStream::connect(addr).await?)
                .await?;
            let uri = format!("wss://{addr}{PATH}");
            let (mut ws, _) = client_async_with_config(uri, secure, Some(limits())).await?;
            let connected = Instant::now();
            let mut pings = interval(Duration::from_millis(100));
            let mut pongs = 0;
            loop {
                tokio::select! {
                    _ = pings.tick() => if ws.send(Message::Ping("busy".into())).await.is_err() { break },
                    reply = ws.next() => match reply {
                        Some(Ok(Message::Pong(_))) => pongs += 1,
                        _ => break,
                    },
                }
            }

            let open_for = connected.elapsed();
            assert!(pongs >= 10, "only {pongs} pongs in {open_for:?}");
            assert!(
                open_for > DEADLINE - Duration::from_millis(500) && open_for < DEADLINE + Duration::from_secs(1),
                "{open_for:?}"
            );
            let ended = server.await?.err().context("server ended without an error")?;
            assert!(ended.is::<tokio::time::error::Elapsed>(), "{ended:?}");
            Ok(())
        })
        .await?
    }
}
