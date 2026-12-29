//! Real binaries, local OS counters, disposable certificates and loopback sockets only.

use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use fleet_metrics::endpoint::{Endpoint, limits};
use fleet_metrics::{PATH, Sample};
use futures_util::{SinkExt, StreamExt};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;
use tokio_tungstenite::tungstenite::{Error, Message};
use tokio_tungstenite::{WebSocketStream, client_async_with_config};

async fn start(dir: &Path, addr: SocketAddr) -> Result<(Child, SocketAddr)> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_metricsd"))
        .current_dir(dir)
        .args([
            "--host",
            "node.test",
            "--identity",
            "node",
            "--trust",
            "reader/ca.pem",
            "--addr",
        ])
        .arg(addr.to_string())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let mut line = String::new();
    BufReader::new(child.stderr.take().context("stderr")?)
        .read_line(&mut line)
        .await?;
    let bound = line
        .trim()
        .strip_prefix("listening ")
        .with_context(|| format!("startup: {line}"))?;
    Ok((child, bound.parse()?))
}

fn probe(dir: &Path, addr: SocketAddr, name: &str, client: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_probe"));
    command
        .current_dir(dir)
        .args(["--host", name, "--identity", client, "--trust", "node/ca.pem", "--addr"])
        .arg(addr.to_string())
        .kill_on_drop(true);
    command
}

#[tokio::test]
async fn mutually_authenticated_stream_recovers_after_restart() -> Result<()> {
    timeout(Duration::from_secs(20), exercise()).await?
}

async fn identities(dir: &Path) -> Result<()> {
    for (role, name) in [("server", "node"), ("client", "reader"), ("client", "other")] {
        let result = Command::new("sh")
            .arg("test-identity.sh")
            .args([role, &format!("{name}.test")])
            .arg(dir.join(name))
            .output()
            .await?;
        ensure!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    }
    Ok(())
}

async fn secure(dir: &Path, addr: SocketAddr) -> Result<TlsStream<TcpStream>> {
    let client = Endpoint {
        addr,
        host: "node.test".into(),
        identity: dir.join("reader"),
        trust: dir.join("node/ca.pem"),
    };
    Ok(client
        .connector()?
        .connect(client.name()?, TcpStream::connect(addr).await?)
        .await?)
}

type Reader = WebSocketStream<TlsStream<TcpStream>>;

/// Connect and wait for the first sample, so the server is known to be streaming.
async fn subscribe(dir: &Path, addr: SocketAddr) -> Result<Reader> {
    let uri = format!("wss://{addr}{PATH}");
    let (mut ws, _) = client_async_with_config(uri, secure(dir, addr).await?, Some(limits())).await?;
    next_sample(&mut ws).await?;
    Ok(ws)
}

async fn next_sample(ws: &mut Reader) -> Result<Sample> {
    let message = ws.next().await.context("disconnected")??;
    let Message::Text(text) = message else {
        anyhow::bail!("expected a sample, got {message:?}")
    };
    Ok(serde_json::from_str(&text)?)
}

/// Skip samples already on their way and return the first control reply.
async fn next_control(ws: &mut Reader) -> Result<Message> {
    loop {
        let message = ws.next().await.context("disconnected")??;
        if !message.is_text() {
            return Ok(message);
        }
    }
}

#[tokio::test]
async fn control_frames_are_answered_and_telemetry_continues() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let tmp = tempfile::tempdir()?;
        identities(tmp.path()).await?;
        let (_server, addr) = start(tmp.path(), "127.0.0.1:0".parse()?).await?;
        let mut ws = subscribe(tmp.path(), addr).await?;

        // RFC 6455 allows control payloads from 0 to 125 bytes.
        for payload in [vec![], b"keepalive".to_vec(), vec![0xa5; 125]] {
            ws.send(Message::Ping(payload.clone().into())).await?;
            assert_eq!(next_control(&mut ws).await?, Message::Pong(payload.into()));
            next_sample(&mut ws).await?;
        }

        // An unsolicited Pong needs no reply.
        ws.send(Message::Pong("unsolicited".into())).await?;
        let first = next_sample(&mut ws).await?;
        assert!(next_sample(&mut ws).await?.seq > first.seq);

        let close = CloseFrame {
            code: CloseCode::Normal,
            reason: "done".into(),
        };
        ws.send(Message::Close(Some(close.clone()))).await?;
        assert_eq!(next_control(&mut ws).await?, Message::Close(Some(close)));
        let end = ws.next().await;
        assert!(end.is_none(), "expected a clean shutdown, got {end:?}");
        Ok(())
    })
    .await?
}

#[tokio::test]
async fn application_data_ends_the_connection() -> Result<()> {
    timeout(Duration::from_secs(20), async {
        let tmp = tempfile::tempdir()?;
        identities(tmp.path()).await?;
        let (_server, addr) = start(tmp.path(), "127.0.0.1:0".parse()?).await?;
        for input in [Message::text("read"), Message::binary(vec![1]), Message::text("")] {
            let mut ws = subscribe(tmp.path(), addr).await?;
            ws.send(input.clone()).await?;
            // One sample may already be in flight. An open feed would keep sending them.
            let mut late = 0;
            while let Some(Ok(message)) = ws.next().await {
                assert!(message.is_text(), "{input:?} was answered with {message:?}");
                late += 1;
                assert!(late <= 1, "still streaming after {input:?}");
            }
        }
        Ok(())
    })
    .await?
}

async fn exercise() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    identities(dir).await?;
    let (mut server, addr) = start(dir, "127.0.0.1:0".parse()?).await?;
    for (host, identity) in [("wrong.test", "reader"), ("node.test", "other")] {
        let result = probe(dir, addr, host, identity).args(["--count", "1"]).output().await?;
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("unavailable"));
    }

    let uri = format!("wss://{addr}/v2/metrics");
    let upgrade = client_async_with_config(uri, secure(dir, addr).await?, Some(limits())).await;
    assert!(matches!(upgrade, Err(Error::Http(response)) if response.status() == 404));

    let mut reader = probe(dir, addr, "node.test", "reader")
        .args(["--count", "4", "--retries", "3"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()?;
    let mut lines = BufReader::new(reader.stdout.take().context("stdout")?).lines();
    let mut samples: Vec<Sample> = vec![];
    for i in 0..4 {
        let line = lines.next_line().await?.context("missing reading")?;
        let sample: Sample = serde_json::from_str(&line)?;
        assert_eq!((sample.host.as_str(), sample.v), ("node.test", 1));
        assert!((0.0..=100.0).contains(&sample.cpu_pct));
        if let Some(last) = samples.last() {
            assert!(sample.ts_ms > last.ts_ms);
            if i != 2 {
                assert!(sample.seq > last.seq && sample.ts_ms - last.ts_ms >= 900);
            }
        }
        samples.push(sample);
        if i == 1 {
            server.kill().await?;
            (server, _) = start(dir, addr).await?;
        }
    }
    let result = reader.wait_with_output().await?;
    let status = String::from_utf8(result.stderr)?;
    assert!(result.status.success(), "{status}");
    assert!(
        status.starts_with("unavailable") && status.ends_with("reconnected\n"),
        "{status}"
    );
    server.kill().await?;
    Ok(())
}
