//! Management contract and bounded local status reads shared by the CLI and API.
use anyhow::{Context, Result, ensure};
use prost::Message;
use sha2::{Digest, Sha256};
use std::{net::Ipv4Addr, time::Duration};
use subtle::ConstantTimeEq;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};

#[expect(
    clippy::useless_borrows_in_formatting,
    reason = "pbjson-build 0.9 emits &FIELDS in generated diagnostics"
)]
pub mod admin {
    include!(concat!(env!("OUT_DIR"), "/motemq.admin.v1.rs"));
    include!(concat!(env!("OUT_DIR"), "/motemq.admin.v1.serde.rs"));
}

pub const LOCAL: Ipv4Addr = Ipv4Addr::LOCALHOST;
pub const STATUS_HEADER: &[u8] = b"MOTEMQ/1\n";

pub fn port(key: &str, fallback: u16) -> Result<u16> {
    let value = match std::env::var(key) {
        Ok(input) => input.parse().with_context(|| format!("invalid {key}"))?,
        Err(std::env::VarError::NotPresent) => fallback,
        Err(_) => anyhow::bail!("invalid {key}"),
    };
    ensure!(value != 0, "{key} must be a nonzero port");
    Ok(value)
}

pub fn status_port() -> Result<u16> {
    port("MOTEMQ_STATUS_PORT", 18884)
}

/// Process-local development secrets only. Never serialize, log or use as a password store.
pub struct Secret(String);

impl Secret {
    pub fn read(key: &str) -> Result<Self> {
        let value = std::env::var(key)
            .ok()
            .with_context(|| format!("missing {key}"))?;
        ensure!(
            (12..=256).contains(&value.len()) && !value.trim().is_empty(),
            "{key} must contain 12–256 bytes"
        );
        Ok(Self(value))
    }

    pub fn matches(&self, supplied: &[u8]) -> bool {
        Sha256::digest(self.0.as_bytes())
            .ct_eq(&Sha256::digest(supplied))
            .into()
    }

    pub fn ensure_distinct(&self, other: &Self) -> Result<()> {
        ensure!(
            !self.matches(other.0.as_bytes()),
            "MoteMQ credentials must be distinct"
        );
        Ok(())
    }
}

/// A request consists of a length-prefixed private token. Both peers are loopback-only.
pub async fn authorize_status(stream: &mut TcpStream, token: &Secret) -> Result<()> {
    let len = stream.read_u16().await? as usize;
    ensure!(len <= 256, "invalid status request");
    let mut buf = [0; 256];
    stream.read_exact(&mut buf[..len]).await?;
    ensure!(token.matches(&buf[..len]), "invalid status token");
    Ok(())
}

pub struct StatusClient {
    pub port: u16,
    pub token: Secret,
}

impl StatusClient {
    pub fn from_env() -> Result<Self> {
        Ok(Self {
            port: status_port()?,
            token: Secret::read("MOTEMQ_STATUS_TOKEN")?,
        })
    }

    pub async fn overview(&self) -> Result<admin::GetOverviewResponse> {
        timeout(Duration::from_secs(1), async {
            let mut stream = TcpStream::connect((LOCAL, self.port)).await?;
            let mut header = [0; STATUS_HEADER.len()];
            stream.read_exact(&mut header).await?;
            ensure!(header == STATUS_HEADER, "unknown broker");
            let token = self.token.0.as_bytes();
            stream.write_u16(token.len() as u16).await?;
            stream.write_all(token).await?;
            let mut data = Vec::new();
            stream.take(4097).read_to_end(&mut data).await?;
            ensure!(data.len() <= 4096, "oversized snapshot");
            let state = admin::GetOverviewResponse::decode(data.as_slice())?;
            ensure!(
                !state.version.is_empty() && (1..=65535).contains(&state.mqtt_port),
                "invalid snapshot"
            );
            Ok(state)
        })
        .await
        .context("broker status timed out")?
    }
}

impl admin::ListAlarmsRequest {
    pub fn valid(&self) -> bool {
        self.query.len() <= 128
            && !self.query.contains('\0')
            && matches!(self.status.as_str(), "" | "active" | "history")
            && matches!(
                self.kind.as_str(),
                "" | "backlog"
                    | "slow_ack"
                    | "auth_failure"
                    | "auth_throttled"
                    | "connection_rejected"
                    | "connection_lost"
            )
    }
}

/// Typed operations carried only by the owner-authenticated local control socket.
#[derive(serde::Serialize, serde::Deserialize)]
pub enum ClientCommand {
    ListRules(admin::ListRulesRequest),
    ListDeliveries(admin::ListRulesRequest),
    ChangeRule(admin::ChangeRuleRequest),
    TestRule(admin::TestRuleRequest),
    ListAlarms(admin::ListAlarmsRequest),
    Trace {
        workspace: String,
        operation: TraceOperation,
    },
    ListRetained(admin::ListRetainedRequest),
    GetRetained(admin::GetRetainedRequest),
    PublishRetained(admin::PublishRetainedRequest),
    DeleteRetained(admin::DeleteRetainedRequest),
    ListClients(admin::ListClientsRequest),
    ListSubscriptions(admin::ListSubscriptionsRequest),
    SetSubscription(admin::SetSubscriptionRequest),
    RemoveSubscription(admin::RemoveSubscriptionRequest),
    GetClient(admin::GetClientRequest),
    KickClient(admin::KickClientRequest),
}

pub fn data_dir() -> std::path::PathBuf {
    std::env::var_os("MOTEMQ_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| ".local/broker".into())
}

#[derive(serde::Serialize, serde::Deserialize)]
pub enum TraceOperation {
    List(admin::TraceQuery),
    Change {
        input: admin::TraceChange,
        new_id: String,
    },
    Purge,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub enum TraceReply {
    State(admin::TraceSnapshot),
    Invalid,
    Missing,
    Conflict,
    Full,
}
