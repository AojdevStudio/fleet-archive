//! The CLI supplies both trust directions explicitly. There is no system-root fallback.

use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::{Context, Result, ensure};
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, pem::PemObject};
use tokio_rustls::rustls::{ClientConfig, RootCertStore, ServerConfig, server::WebPkiClientVerifier, version::TLS13};
use tokio_rustls::{TlsAcceptor, TlsConnector};
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;

/// Shared connection arguments for both ends of the stream.
#[derive(Debug, Clone)]
#[cfg_attr(feature = "cli", derive(clap::Args))]
pub struct Endpoint {
    /// Literal loopback or Tailscale IP and port.
    #[cfg_attr(feature = "cli", arg(long))]
    pub addr: SocketAddr,
    /// Server DNS SAN and expected wire identity (no DNS lookup).
    #[cfg_attr(feature = "cli", arg(long))]
    pub host: String,
    /// Local directory containing cert.pem and key.pem.
    #[cfg_attr(feature = "cli", arg(long))]
    pub identity: PathBuf,
    /// PEM file containing the peer's dedicated issuing CA.
    #[cfg_attr(feature = "cli", arg(long))]
    pub trust: PathBuf,
}

/// Allow loopback and Tailscale's IPv4 and IPv6 address ranges only.
pub fn allowed(ip: IpAddr) -> bool {
    ip.is_loopback()
        || match ip {
            IpAddr::V4(v4) => matches!(v4.octets(), [100, 64..=127, _, _]),
            IpAddr::V6(v6) => matches!(v6.segments(), [0xfd7a, 0x115c, 0xa1e0, ..]),
        }
}

/// Reject an ordinary network interface even if its provider also uses shared IPv4 space.
pub fn check_local(ip: IpAddr) -> Result<()> {
    if ip.is_loopback() {
        return Ok(());
    }
    let interfaces = if_addrs::get_if_addrs()?;
    ensure!(
        allowed(ip)
            && interfaces.iter().any(|nic| {
                nic.ip() == ip
                    && (nic.name == "tailscale0"
                        || (nic.name.starts_with("utun")
                            && interfaces
                                .iter()
                                .any(|other| other.name == nic.name && other.ip().is_ipv6() && allowed(other.ip()))))
            }),
        "expected a local Tailscale interface"
    );
    Ok(())
}

impl Endpoint {
    /// Validate the network address and the server identity before opening a socket.
    pub fn name(&self) -> Result<ServerName<'static>> {
        ensure!(allowed(self.addr.ip()), "expected loopback or Tailscale address");
        let name = ServerName::try_from(self.host.clone())?;
        ensure!(matches!(name, ServerName::DnsName(_)), "expected a DNS SAN");
        Ok(name)
    }

    fn credentials(&self) -> Result<(RootCertStore, Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)> {
        let mut roots = RootCertStore::empty();
        roots.add(CertificateDer::from_pem_file(&self.trust).context("reading peer CA")?)?;
        let cert = CertificateDer::from_pem_file(self.identity.join("cert.pem")).context("reading certificate")?;
        let key = PrivateKeyDer::from_pem_file(self.identity.join("key.pem")).context("reading private key")?;
        Ok((roots, vec![cert], key))
    }

    /// Require a valid client certificate signed by the specified authority.
    pub fn acceptor(&self) -> Result<TlsAcceptor> {
        let (roots, chain, key) = self.credentials()?;
        let verifier = WebPkiClientVerifier::builder(Arc::new(roots)).build()?;
        let config = ServerConfig::builder_with_protocol_versions(&[&TLS13])
            .with_client_cert_verifier(verifier)
            .with_single_cert(chain, key)?;
        Ok(TlsAcceptor::from(Arc::new(config)))
    }

    /// Authenticate as the probe and verify the server against the specified authority.
    pub fn connector(&self) -> Result<TlsConnector> {
        let (roots, chain, key) = self.credentials()?;
        let config = ClientConfig::builder_with_protocol_versions(&[&TLS13])
            .with_root_certificates(roots)
            .with_client_auth_cert(chain, key)?;
        Ok(TlsConnector::from(Arc::new(config)))
    }
}

/// A v1 frame fits in 512 bytes even with a full-length DNS name.
pub fn limits() -> WebSocketConfig {
    WebSocketConfig::default()
        .read_buffer_size(1024)
        .write_buffer_size(1024)
        .max_write_buffer_size(4096)
        .max_frame_size(Some(1024))
        .max_message_size(Some(1024))
}
