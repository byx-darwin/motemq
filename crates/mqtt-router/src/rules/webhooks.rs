//! Durable HTTP work shares the publication's Fjall batch. No network I/O under the router lock.
use super::{Engine, Plan, Publication, Router, new_version, valid_name};
use crate::{State, now_ms};
use anyhow::{Result, ensure};
use mqtt_auth::{Action, Policy};
use mqtt_storage::Batch;
use prost::{Message, bytes::Bytes};
use serde_json::{Value, json};
use std::collections::BTreeMap;

const MAX_PENDING: usize = 64;
const HISTORY: usize = 100;
const ATTEMPTS: u32 = 3;

// No URLs or credentials cross the owner socket or enter the database.
pub struct WebhookTarget {
    pub filter: String,
    pub fingerprint: Vec<u8>,
}

pub(super) fn valid_key(s: &str) -> bool {
    (1..=64).contains(&s.len())
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_.".contains(&b))
}

pub struct Dispatch {
    pub id: String,
    pub webhook: String,
    pub rule: String,
    pub topic: String,
    pub qos: u32,
    pub created: u64,
    pub payload: Bytes,
}

pub enum Outcome {
    Http(u16),
    Timeout,
    Connection,
}

#[derive(Clone, PartialEq, Message)]
pub(super) struct Job {
    #[prost(string, tag = "1")]
    pub id: String,
    #[prost(string, tag = "2")]
    rule: String,
    #[prost(string, tag = "3")]
    version: String,
    #[prost(string, tag = "4")]
    webhook: String,
    #[prost(string, tag = "5")]
    topic: String,
    #[prost(uint32, tag = "6")]
    qos: u32,
    #[prost(bytes = "bytes", tag = "7")]
    payload: Bytes,
    #[prost(string, tag = "8")]
    source: String,
    #[prost(string, tag = "9")]
    user: String,
    #[prost(uint64, tag = "10")]
    created: u64,
    #[prost(uint64, tag = "11")]
    updated: u64,
    #[prost(uint64, optional, tag = "12")]
    expires: Option<u64>,
    #[prost(uint64, tag = "13")]
    due: u64,
    #[prost(uint32, tag = "14")]
    attempts: u32,
    #[prost(uint32, tag = "15")]
    http: u32,
    #[prost(string, tag = "16")]
    status: String,
    #[prost(string, tag = "17")]
    reason: String,
    #[prost(string, repeated, tag = "18")]
    results: Vec<String>,
}

impl Job {
    pub(super) fn new(
        rule: &str,
        version: &str,
        webhook: &str,
        message: &Publication,
        now: u64,
        payload: Bytes,
        (source, user): (&str, &str),
    ) -> Result<Self> {
        Ok(Self {
            id: format!("{:032x}", new_version()?),
            rule: rule.into(),
            version: version.into(),
            webhook: webhook.into(),
            topic: message.topic.clone(),
            qos: message.qos,
            payload,
            source: source.into(),
            user: user.into(),
            created: now,
            updated: now,
            due: now,
            expires: message.expiry.map(|s| now + u64::from(s) * 1000),
            status: "queued".into(),
            ..Default::default()
        })
    }

    fn pending(&self) -> bool {
        matches!(self.status.as_str(), "queued" | "retrying" | "sending")
    }

    fn summary(&self) -> Value {
        json!({"id":self.id,"rule":self.rule,"webhook":self.webhook,"topic":self.topic,
            "status":self.status,"attemptResults":self.results,"reason":self.reason,"attempts":self.attempts,"httpStatus":self.http,
            "createdAtMs":self.created.to_string(),"updatedAtMs":self.updated.to_string(),"nextAtMs":self.due.to_string()})
    }

    fn finish(&mut self, status: &str, reason: &str) {
        self.status = status.into();
        self.reason = reason.into();
        self.due = 0;
        self.payload = Bytes::new();
        self.source.clear();
        self.user.clear();
    }

    fn cancel_reason(&self, engine: &Engine, policy: &Policy) -> Option<&'static str> {
        let Some(rule) = engine.book.rules.get(&self.rule) else {
            return Some("rule");
        };
        if rule.version != self.version
            || !rule.definition.enabled
            || rule.definition.webhook.as_deref() != Some(&self.webhook)
        {
            return Some("rule");
        }
        if !engine.bound(rule) || !mqtt_auth::covers(&rule.definition.filter, &self.topic) {
            return Some("endpoint");
        }
        if policy.banned(&self.source)
            || !policy.enabled(&self.user)
            || !policy.allows(&self.user, Action::Pub, &self.topic)
        {
            return Some("policy");
        }
        None
    }
}

pub(super) fn restore(records: Vec<(String, Vec<u8>)>) -> Result<BTreeMap<String, Job>> {
    let mut outbox = BTreeMap::new();
    for (key, bytes) in records {
        let mut job = Job::decode(bytes.as_slice())?;
        ensure!(
            job.id == key
                && key.len() == 32
                && key.bytes().all(|b| b.is_ascii_hexdigit())
                && valid_key(&job.webhook)
                && valid_name(&job.rule)
                && job.version.len() == 32
                && mqtt_protocol::valid_topic_name(&job.topic)
                && job.qos <= 2
                && job.attempts <= ATTEMPTS
                && job.results.len() <= ATTEMPTS as usize
                && job.payload.len() <= mqtt_protocol::MAX_PACKET
                && (if job.pending() {
                    !job.user.is_empty() && !job.source.is_empty()
                } else {
                    matches!(
                        job.status.as_str(),
                        "delivered" | "failed" | "expired" | "canceled"
                    ) && job.payload.is_empty()
                }),
            "invalid persisted webhook delivery"
        );
        // The receiver may have accepted this attempt before the crash.
        // Preserve its ID and count. The next claim enforces the retry budget.
        if job.status == "sending" {
            job.status = "retrying".into();
            job.reason = "interrupted".into();
            job.results.push(job.reason.clone());
            job.due = now_ms();
        }
        outbox.insert(key, job);
    }
    let pending = outbox.values().filter(|j| j.pending()).count();
    ensure!(
        pending <= MAX_PENDING && outbox.len() - pending <= HISTORY,
        "webhook journal exceeds limits"
    );
    Ok(outbox)
}

impl Engine {
    pub(in crate::rules) fn pending(&self) -> usize {
        self.outbox.values().filter(|j| j.pending()).count()
    }

    pub(crate) fn stage_webhooks(&self, plan: &Plan, changes: &mut Batch) -> bool {
        if plan.hooks.is_empty() {
            return true;
        }
        if self.pending() + plan.hooks.len() > MAX_PENDING {
            return false;
        }
        for job in &plan.hooks {
            changes.webhook(&job.id, Some(job.encode_to_vec()));
        }
        true
    }
}

impl State {
    async fn store_job(&mut self, job: Job) -> Result<()> {
        let mut changes = Batch::default();
        let journal = &self.rules.outbox;
        let remove = if !job.pending() && journal.len() - self.rules.pending() >= HISTORY {
            journal
                .values()
                .filter(|j| !j.pending())
                .min_by_key(|j| j.updated)
                .map(|j| j.id.clone())
        } else {
            None
        };
        if let Some(id) = &remove {
            changes.webhook(id, None);
        }
        changes.webhook(&job.id, Some(job.encode_to_vec()));
        self.commit(changes).await?;
        if let Some(id) = remove {
            self.rules.outbox.remove(&id);
        }
        self.rules.outbox.insert(job.id.clone(), job);
        Ok(())
    }
}

impl Router {
    pub async fn configure_webhooks(
        &self,
        targets: BTreeMap<String, WebhookTarget>,
    ) -> Result<bool> {
        ensure!(
            targets.len() <= 16
                && targets.iter().all(|(name, t)| valid_key(name)
                    && t.fingerprint.len() == 32
                    && t.filter.len() <= 512
                    && !t.filter.starts_with("$share/")
                    && mqtt_auth::valid_filter(&t.filter)),
            "invalid webhook name or topic scope"
        );
        let mut state = self.state.lock().await;
        let active = !targets.is_empty() || state.rules.pending() > 0;
        state.rules.targets = targets;
        Ok(active)
    }

    pub async fn list_deliveries(&self) -> Value {
        let state = self.state.lock().await;
        let mut rows: Vec<_> = state.rules.outbox.values().collect();
        rows.sort_by_key(|j| std::cmp::Reverse((j.updated, j.created)));
        json!({"deliveries":rows.into_iter().map(Job::summary).collect::<Vec<_>>()})
    }

    pub async fn claim_webhook(&self) -> Result<Option<Dispatch>> {
        loop {
            let policy = self.policy.read().await;
            let mut state = self.state.lock().await;
            let now = now_ms();
            let Some(mut job) = state
                .rules
                .outbox
                .values()
                .filter(|j| {
                    matches!(j.status.as_str(), "queued" | "retrying")
                        && (j.due <= now || j.expires.is_some_and(|end| end <= now))
                })
                .min_by_key(|j| (j.due, j.created))
                .cloned()
            else {
                return Ok(None);
            };
            job.updated = now;
            if job.expires.is_some_and(|end| end <= now) {
                job.finish("expired", "expiry");
            } else if let Some(reason) = job.cancel_reason(&state.rules, &policy) {
                job.finish("canceled", reason);
            } else if job.attempts >= ATTEMPTS {
                job.finish("failed", "interrupted");
            } else {
                job.status = "sending".into();
                job.attempts += 1;
                job.due = 0;
                job.reason.clear();
                job.http = 0;
                let dispatch = Dispatch {
                    id: job.id.clone(),
                    rule: job.rule.clone(),
                    webhook: job.webhook.clone(),
                    topic: job.topic.clone(),
                    qos: job.qos,
                    created: job.created,
                    payload: job.payload.clone(),
                };
                state.store_job(job).await?;
                return Ok(Some(dispatch));
            }
            state.store_job(job).await?;
        }
    }

    pub async fn finish_webhook(&self, id: &str, outcome: Outcome) -> Result<()> {
        let mut state = self.state.lock().await;
        let mut job = state
            .rules
            .outbox
            .get(id)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("missing webhook job"))?;
        ensure!(job.status == "sending", "unexpected webhook completion");
        job.updated = now_ms();
        let (reason, retry) = match outcome {
            Outcome::Http(code) => {
                job.http = code.into();
                ("http", matches!(code, 408 | 429 | 500..=599))
            }
            Outcome::Connection => ("connection", true),
            Outcome::Timeout => ("timeout", true),
        };
        job.results.push(if job.http > 0 {
            job.http.to_string()
        } else {
            reason.to_owned()
        });
        if (200..300).contains(&job.http) {
            job.finish("delivered", "");
        } else if retry && job.attempts < ATTEMPTS {
            job.status = "retrying".into();
            job.reason = reason.into();
            job.due = job.updated + if job.attempts == 1 { 1000 } else { 2000 };
        } else {
            job.finish("failed", reason);
        }
        state.store_job(job).await
    }
}
