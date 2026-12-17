//! Configure all listener transports before opening the store.
use crate::{session, websocket};
use anyhow::{Context, Result, ensure};
use motemq_core::{LOCAL, port, status_port};
use std::net::{Ipv4Addr, SocketAddrV4};
use std::{env, io, path::PathBuf, sync::Arc, time::Duration};
use tokio::{io::AsyncWriteExt, net::TcpStream, sync::watch, time::timeout};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        RootCertStore, ServerConfig,
        crypto::aws_lc_rs,
        pki_types::{CertificateDer, PrivateKeyDer, pem::PemObject},
        server::{NoServerSessionStorage, WebPkiClientVerifier},
    },
};

const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(5);

pub struct Endpoint {
    pub address: Ipv4Addr,
    pub port: u16,
    pub transport: Transport,
    pub upgrade: Option<websocket::Upgrade>,
}

#[derive(Clone)]
pub enum Transport {
    Tcp,
    Tls(TlsAcceptor),
    Mutual(TlsAcceptor),
}

fn required_path(name: &str) -> Result<PathBuf> {
    let path = env::var_os(name)
        .filter(|value| !value.is_empty())
        .with_context(|| format!("missing {name}"))?;
    Ok(path.into())
}

fn certificates(name: &str) -> Result<Vec<CertificateDer<'static>>> {
    let path = required_path(name)?;
    let certs = CertificateDer::pem_file_iter(path)
        .with_context(|| format!("cannot read {name}"))?
        .collect::<Result<Vec<_>, _>>()
        .with_context(|| format!("invalid PEM in {name}"))?;
    ensure!(!certs.is_empty(), "no certificates in {name}");
    Ok(certs)
}

impl Transport {
    pub fn from_env() -> Result<Self> {
        let mode = match env::var("MOTEMQ_TLS_MODE") {
            Ok(mode) => mode,
            Err(env::VarError::NotPresent) => "off".into(),
            Err(_) => anyhow::bail!("invalid MOTEMQ_TLS_MODE"),
        };
        for (key, _) in env::vars_os() {
            let key = key.to_string_lossy();
            if key.starts_with("MOTEMQ_TLS") && key != "MOTEMQ_TLS_MODE" {
                ensure!(mode != "off", "TLS options require MOTEMQ_TLS_MODE");
                ensure!(
                    matches!(
                        &*key,
                        "MOTEMQ_TLS_CERT" | "MOTEMQ_TLS_KEY" | "MOTEMQ_TLS_CLIENT_CA"
                    ),
                    "unknown TLS setting"
                );
            }
        }
        if mode == "off" {
            return Ok(Self::Tcp);
        }
        ensure!(
            matches!(mode.as_str(), "server" | "mutual"),
            "MOTEMQ_TLS_MODE must be off, server or mutual"
        );
        ensure!(
            mode == "mutual" || env::var_os("MOTEMQ_TLS_CLIENT_CA").is_none(),
            "client CA requires mutual TLS"
        );
        let certs = certificates("MOTEMQ_TLS_CERT")?;
        let mut keys = PrivateKeyDer::pem_file_iter(required_path("MOTEMQ_TLS_KEY")?)
            .context("cannot read MOTEMQ_TLS_KEY")?;
        let key = keys
            .next()
            .context("no private key in MOTEMQ_TLS_KEY")?
            .context("invalid MOTEMQ_TLS_KEY")?;
        ensure!(keys.next().is_none(), "expected one TLS private key");
        let provider = Arc::new(aws_lc_rs::default_provider());
        let builder = ServerConfig::builder_with_provider(provider.clone())
            .with_safe_default_protocol_versions()?;
        let builder = if mode == "mutual" {
            let mut roots = RootCertStore::empty();
            for ca in certificates("MOTEMQ_TLS_CLIENT_CA")? {
                roots.add(ca).context("invalid TLS client CA")?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .context("cannot configure client certificate verification")?;
            builder.with_client_cert_verifier(verifier)
        } else {
            builder.with_no_client_auth()
        };
        let mut config = builder
            .with_single_cert(certs, key)
            .context("invalid TLS certificate or private key")?;
        if mode == "mutual" {
            // Require a fresh certificate verification at every MQTT reconnect.
            config.session_storage = Arc::new(NoServerSessionStorage {});
            config.send_tls13_tickets = 0;
            Ok(Self::Mutual(TlsAcceptor::from(Arc::new(config))))
        } else {
            Ok(Self::Tls(TlsAcceptor::from(Arc::new(config))))
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Tcp => "TCP",
            Self::Tls(_) => "TLS",
            Self::Mutual(_) => "mTLS",
        }
    }

    pub fn default_port(&self) -> u16 {
        if matches!(self, Self::Tcp) {
            1883
        } else {
            8883
        }
    }
}

fn device_address(value: &str) -> Result<SocketAddrV4> {
    let addr = value
        .parse::<SocketAddrV4>()
        .context("expected IPv4:port")?;
    ensure!(
        (*addr.ip() == LOCAL || addr.ip().is_private()) && addr.port() != 0,
        "use 127.0.0.1 or a private IPv4 address and a nonzero port"
    );
    Ok(addr)
}

impl Endpoint {
    pub fn from_env() -> Result<Vec<Self>> {
        let transport = Transport::from_env()?;
        let encrypted = !matches!(transport, Transport::Tcp);
        let mut endpoints = vec![Self {
            address: LOCAL,
            port: port("MOTEMQ_MQTT_PORT", transport.default_port())?,
            transport: transport.clone(),
            upgrade: None,
        }];
        for (key, _) in env::vars_os() {
            let key = key.to_string_lossy();
            if key.starts_with("MOTEMQ_WS")
                || key.starts_with("MOTEMQ_TCP")
                || key.starts_with("MOTEMQ_DEVICE")
            {
                ensure!(
                    matches!(
                        &*key,
                        "MOTEMQ_DEVICE_BIND"
                            | "MOTEMQ_WS_PORT"
                            | "MOTEMQ_WSS_PORT"
                            | "MOTEMQ_TCP_PORT"
                            | "MOTEMQ_WS_ORIGINS"
                    ),
                    "unknown MQTT listener setting"
                );
            }
        }
        if env::var_os("MOTEMQ_TCP_PORT").is_some() {
            ensure!(
                encrypted,
                "use MOTEMQ_MQTT_PORT for the primary TCP listener"
            );
            endpoints.push(Self {
                address: LOCAL,
                port: port("MOTEMQ_TCP_PORT", 1883)?,
                transport: Transport::Tcp,
                upgrade: None,
            });
        }
        for (key, default_port, secure) in [
            ("MOTEMQ_WS_PORT", 8083, false),
            ("MOTEMQ_WSS_PORT", 8084, true),
        ] {
            if env::var_os(key).is_none() {
                continue;
            }
            ensure!(
                !secure || encrypted,
                "WSS requires MOTEMQ_TLS_MODE=server or mutual"
            );
            let ws_port = port(key, default_port)?;
            endpoints.push(Self {
                address: LOCAL,
                port: ws_port,
                transport: if secure {
                    transport.clone()
                } else {
                    Transport::Tcp
                },
                upgrade: Some(websocket::Upgrade::from_env(ws_port, secure)?),
            });
        }
        ensure!(
            env::var_os("MOTEMQ_WS_ORIGINS").is_none()
                || endpoints.iter().any(|e| e.upgrade.is_some()),
            "MOTEMQ_WS_ORIGINS requires a WS or WSS listener"
        );
        // Only the extra raw MQTT listener can leave loopback. Never inherit
        // a plaintext fallback when the primary listener requires certificates.
        if let Some(value) = env::var_os("MOTEMQ_DEVICE_BIND") {
            let addr = device_address(value.to_str().context("invalid MOTEMQ_DEVICE_BIND")?)
                .context("invalid MOTEMQ_DEVICE_BIND")?;
            ensure!(
                addr.port() != status_port()?
                    && addr.port() != port("MOTEMQ_API_PORT", 18083)?
                    && !endpoints
                        .iter()
                        .any(|e| e.address == *addr.ip() && e.port == addr.port()),
                "MOTEMQ_DEVICE_BIND conflicts with an existing listener"
            );
            if !encrypted && *addr.ip() != LOCAL {
                eprintln!(
                    "WARNING: MOTEMQ_DEVICE_BIND uses plaintext MQTT. Use TLS for credentials and messages."
                );
            }
            endpoints.push(Self {
                address: *addr.ip(),
                port: addr.port(),
                transport,
                upgrade: None,
            });
        }
        Ok(endpoints)
    }

    pub fn info(&self) -> motemq_core::admin::MqttListener {
        let (transport, path) = match (&self.transport, &self.upgrade) {
            (Transport::Tcp, Some(_)) => ("WS", websocket::PATH),
            (_, Some(_)) => ("WSS", websocket::PATH),
            (transport, None) => (transport.label(), ""),
        };
        motemq_core::admin::MqttListener {
            address: self.address.to_string(),
            transport: transport.into(),
            port: self.port.into(),
            path: path.into(),
            mutual_tls: matches!(self.transport, Transport::Mutual(_)),
        }
    }

    async fn serve_stream(
        &self,
        stream: impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin,
        context: session::Context<'_>,
        certificate: Option<String>,
        stop: watch::Receiver<()>,
    ) -> io::Result<()> {
        if let Some(upgrade) = &self.upgrade {
            // Allocate upgrade state only for a WebSocket listener.
            Box::pin(upgrade.serve(stream, context, certificate, stop)).await
        } else {
            session::serve(stream, context, certificate, stop).await
        }
    }

    pub async fn serve(
        &self,
        socket: TcpStream,
        context: session::Context<'_>,
        stop: watch::Receiver<()>,
    ) -> io::Result<()> {
        socket.set_nodelay(true)?;
        match &self.transport {
            Transport::Tcp => self.serve_stream(socket, context, None, stop).await,
            Transport::Tls(acceptor) | Transport::Mutual(acceptor) => {
                // Keep the TLS stream and handshake out of plain TCP tasks.
                Box::pin(self.serve_tls(acceptor, socket, context, stop)).await
            }
        }
    }

    async fn serve_tls(
        &self,
        acceptor: &TlsAcceptor,
        socket: TcpStream,
        context: session::Context<'_>,
        mut stop: watch::Receiver<()>,
    ) -> io::Result<()> {
        let mut stream = tokio::select! {
            _ = stop.changed() => return Ok(()),
            result = timeout(HANDSHAKE_TIMEOUT, acceptor.accept(socket)) => result??,
        };
        let certificate = if matches!(self.transport, Transport::Mutual(_)) {
            let leaf = stream
                .get_ref()
                .1
                .peer_certificates()
                .and_then(|chain| chain.first())
                .ok_or(io::ErrorKind::PermissionDenied)?;
            Some(mqtt_auth::fingerprint(leaf.as_ref()))
        } else {
            None
        };
        let result = self
            .serve_stream(&mut stream, context, certificate, stop)
            .await;
        let _ = timeout(Duration::from_secs(1), stream.shutdown()).await;
        result
    }
}

#[cfg(test)]
mod tests {
    use super::device_address;

    #[test]
    fn private_device_listeners_are_explicit() -> anyhow::Result<()> {
        for address in [
            "192.168.0.7:1883",
            "172.31.0.1:8883",
            "10.1.2.3:1",
            "127.0.0.1:65535",
        ] {
            assert_eq!(device_address(address)?.to_string(), address);
        }
        for address in [
            "10.0.0.1:0",
            "0.0.0.0:1883",
            "localhost:1883",
            "172.32.0.1:8883",
            "[::]:1883",
            "224.0.0.1:1883",
        ] {
            assert!(device_address(address).is_err());
        }
        Ok(())
    }
}
