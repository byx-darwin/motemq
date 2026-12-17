//! Endpoints are provisioned by the node owner. A rule can select a name only.
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::{StreamExt, stream::FuturesUnordered};
use mqtt_router::{Dispatch, Outcome, Router, WebhookTarget};
use reqwest::{
    Client, Url,
    header::{AUTHORIZATION, CONTENT_TYPE, HeaderValue},
};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, time::Duration};
use tokio::sync::watch;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Config {
    url: String,
    filter: String,
    token: Option<String>,
    #[serde(rename = "caFile")]
    ca_file: Option<std::path::PathBuf>,
}

struct Endpoint {
    client: Client,
    url: Url,
    authorization: Option<HeaderValue>,
}

pub struct Sender {
    endpoints: BTreeMap<String, Endpoint>,
}

impl Sender {
    pub async fn configure(router: &Router) -> Result<Option<Self>> {
        let raw = std::env::var_os("MOTEMQ_WEBHOOKS").unwrap_or_else(|| "{}".into());
        let invalid = || anyhow::anyhow!("invalid MOTEMQ_WEBHOOKS configuration");
        ensure!(raw.len() <= 65536, "webhook configuration too large");
        let configs: BTreeMap<String, Config> =
            serde_json::from_str(raw.to_str().ok_or_else(invalid)?).map_err(|_| invalid())?;
        let mut targets = BTreeMap::new();
        let mut endpoints = BTreeMap::new();
        for (name, c) in configs {
            let url = Url::parse(&c.url).map_err(|_| invalid())?;
            ensure!(
                c.url.len() <= 2048
                    && !c.url.chars().any(char::is_whitespace)
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.fragment().is_none()
                    && url.host_str().is_some()
                    && url.port() != Some(0)
                    && (url.scheme() == "https"
                        || (url.scheme() == "http"
                            && matches!(url.host_str(), Some("127.0.0.1" | "[::1]")))),
                "webhooks require HTTPS or loopback HTTP and no URL credentials or fragments"
            );
            let authorization = if let Some(token) = c.token {
                ensure!(
                    (1..=2048).contains(&token.len())
                        && token.bytes().all(|b| b.is_ascii_graphic()),
                    "invalid webhook token"
                );
                let mut value =
                    HeaderValue::from_str(&format!("Bearer {token}")).map_err(|_| invalid())?;
                value.set_sensitive(true);
                Some(value)
            } else {
                None
            };
            // Each endpoint gets its own trust store. Pin the destination
            // and topic scope, while allowing the operator to rotate tokens.
            let mut client = Client::builder()
                .no_proxy()
                .retry(reqwest::retry::never())
                .redirect(reqwest::redirect::Policy::none())
                .connect_timeout(Duration::from_secs(2))
                .timeout(Duration::from_secs(3));
            let mut digest = Sha256::new()
                .chain_update(url.as_str())
                .chain_update([0])
                .chain_update(&c.filter);
            if let Some(path) = c.ca_file {
                let meta = std::fs::metadata(&path)?;
                ensure!(
                    url.scheme() == "https" && meta.is_file() && meta.len() <= 1024 * 1024,
                    "invalid webhook CA file or protocol"
                );
                let pem = std::fs::read(&path)?;
                let roots = reqwest::Certificate::from_pem_bundle(&pem)?;
                ensure!(!roots.is_empty(), "empty webhook CA bundle");
                client = client.tls_certs_only(roots);
                digest.update([0]);
                digest.update(&pem);
            }
            let fingerprint = digest.finalize().to_vec();
            targets.insert(
                name.clone(),
                WebhookTarget {
                    filter: c.filter,
                    fingerprint,
                },
            );
            endpoints.insert(
                name,
                Endpoint {
                    client: client.build()?,
                    url,
                    authorization,
                },
            );
        }
        if !router.configure_webhooks(targets).await? {
            return Ok(None);
        }
        Ok(Some(Self { endpoints }))
    }

    async fn send(&self, job: Dispatch) -> (String, Outcome) {
        let endpoint = &self.endpoints[&job.webhook];
        let (encoding, payload) = match std::str::from_utf8(&job.payload) {
            Ok(s) => ("utf8", s.to_owned()),
            Err(_) => ("base64", STANDARD.encode(&job.payload)),
        };
        let body = serde_json::json!({"id":job.id,"rule":job.rule,"topic":job.topic,
            "qos":job.qos,"createdAtMs":job.created,"encoding":encoding,"payload":payload});
        let mut request = endpoint
            .client
            .post(endpoint.url.clone())
            .header("Idempotency-Key", &job.id)
            .header(CONTENT_TYPE, "application/json")
            .body(body.to_string());
        if let Some(token) = &endpoint.authorization {
            request = request.header(AUTHORIZATION, token.clone());
        }
        // Never log the remote URL, response body or credentials.
        let outcome = match request.send().await {
            Ok(r) => Outcome::Http(r.status().as_u16()),
            Err(e) if e.is_timeout() => Outcome::Timeout,
            Err(_) => Outcome::Connection,
        };
        (job.id, outcome)
    }
}

pub async fn run(
    sender: Option<Sender>,
    router: Router,
    mut stop: watch::Receiver<()>,
) -> Result<()> {
    let Some(sender) = sender else {
        let _ = stop.changed().await;
        return Ok(());
    };
    let mut inflight = FuturesUnordered::new();
    loop {
        while inflight.len() < 4 && matches!(stop.has_changed(), Ok(false)) {
            let Some(job) = router.claim_webhook().await? else {
                break;
            };
            inflight.push(sender.send(job));
        }
        tokio::select! {
            _=stop.changed()=>break,
            Some((id,outcome))=inflight.next(), if !inflight.is_empty()=>router.finish_webhook(&id,outcome).await?,
            _=tokio::time::sleep(Duration::from_millis(50)),if inflight.len()<4=>{},
        }
    }
    while let Some((id, outcome)) = inflight.next().await {
        router.finish_webhook(&id, outcome).await?;
    }
    Ok(())
}
