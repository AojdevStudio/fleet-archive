//! Real binaries, local OS counters, disposable certificates and loopback sockets only.

use std::net::SocketAddr;
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use fleet_metrics::Sample;
use fleet_metrics::endpoint::{Endpoint, limits};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::net::TcpStream;
use tokio::process::{Child, Command};
use tokio::time::timeout;
use tokio_tungstenite::client_async_with_config;
use tokio_tungstenite::tungstenite::Error;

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

async fn exercise() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let dir = tmp.path();
    for (role, name) in [("server", "node"), ("client", "reader"), ("client", "other")] {
        let result = Command::new("sh")
            .arg("test-identity.sh")
            .args([role, &format!("{name}.test")])
            .arg(dir.join(name))
            .output()
            .await?;
        ensure!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    }
    let (mut server, addr) = start(dir, "127.0.0.1:0".parse()?).await?;
    for (host, identity) in [("wrong.test", "reader"), ("node.test", "other")] {
        let result = probe(dir, addr, host, identity).args(["--count", "1"]).output().await?;
        assert!(!result.status.success() && result.stdout.is_empty());
        assert!(String::from_utf8_lossy(&result.stderr).contains("unavailable"));
    }

    let client = Endpoint {
        addr,
        host: "node.test".into(),
        identity: dir.join("reader"),
        trust: dir.join("node/ca.pem"),
    };
    let secure = client
        .connector()?
        .connect(client.name()?, TcpStream::connect(addr).await?)
        .await?;
    let upgrade = client_async_with_config(format!("wss://{addr}/v2/metrics"), secure, Some(limits())).await;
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
