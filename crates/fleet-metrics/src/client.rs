//! The reading side of the stream, shared by the probe and the dashboard.

use anyhow::{Context, Result, bail};
use futures_util::StreamExt;
use tokio::net::TcpStream;
use tokio::time::timeout;
use tokio_rustls::client::TlsStream;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{WebSocketStream, client_async_with_config};

use crate::endpoint::{Endpoint, check_local, limits};
use crate::{DEADLINE, PATH, Sample, now_ms};

/// Reads one reporter across connections. A reading never repeats or goes back in time, even
/// when the reporter restarts and its sequence starts again.
#[derive(Debug)]
pub struct Client {
    endpoint: Endpoint,
    previous_ms: u64,
}

impl Client {
    pub fn new(endpoint: Endpoint) -> Self {
        Self {
            endpoint,
            previous_ms: 0,
        }
    }

    /// Opens an authenticated stream. The certificates are read again each time, so a renewed
    /// identity takes effect at the next connection.
    pub async fn connect(&mut self) -> Result<Readings<'_>> {
        let name = self.endpoint.name()?;
        let tls = self.endpoint.connector()?;
        let addr = self.endpoint.addr;
        let (ws, _) = timeout(DEADLINE, async {
            let socket = TcpStream::connect(addr).await?;
            check_local(socket.local_addr()?.ip())?;
            let secure = tls.connect(name, socket).await?;
            Ok::<_, anyhow::Error>(
                client_async_with_config(format!("wss://{addr}{PATH}"), secure, Some(limits())).await?,
            )
        })
        .await
        .context("connection timed out")??;
        Ok(Readings {
            ws,
            client: self,
            previous_seq: 0,
        })
    }
}

/// One open connection.
#[derive(Debug)]
pub struct Readings<'a> {
    ws: WebSocketStream<TlsStream<TcpStream>>,
    client: &'a mut Client,
    previous_seq: u64,
}

impl Readings<'_> {
    /// The next validated sample. After an error the connection is done: drop it and connect again.
    pub async fn next(&mut self) -> Result<Sample> {
        let message = timeout(DEADLINE, self.ws.next())
            .await
            .context("reading timed out")?
            .context("disconnected")??;
        let Message::Text(text) = message else {
            bail!("expected a metrics text frame")
        };
        let sample: Sample = serde_json::from_str(&text)?;
        sample.validate(
            &self.client.endpoint.host,
            now_ms()?,
            self.previous_seq,
            self.client.previous_ms,
        )?;
        self.previous_seq = sample.seq;
        self.client.previous_ms = sample.ts_ms;
        Ok(sample)
    }
}
