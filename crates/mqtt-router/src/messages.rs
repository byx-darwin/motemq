//! Retained values belong to topics, independent of the publishing session.
use super::{
    Decision, Delivery, Router, State,
    clients::PAGE_SIZE,
    new_version, now_ms,
    shared::{Fanout, Members, Selection, is_shared, target},
};
use anyhow::{Result, ensure};
use mqtt_auth::{Action, Policy, covers};
use mqtt_protocol::ForwardedFormat;
use mqtt_storage::Batch;
use prost::{Message, bytes::Bytes};
use serde_json::{Value, json};

pub(super) enum Origin {
    Publish,
    Internal,
    QoS2(u16),
    EndingSession,
}

const MAX_RETAINED: usize = 1024;
// NUL cannot be part of a wire Client ID. A management publish has no MQTT peer.
const MANAGEMENT_SOURCE: &str = "\0console";

#[derive(Clone, Message)]
pub struct Publication {
    #[prost(string, tag = "1")]
    pub topic: String,
    #[prost(bytes = "bytes", tag = "2")]
    pub payload: Bytes,
    #[prost(uint32, tag = "3")]
    pub qos: u32,
    #[prost(bool, tag = "4")]
    pub retain: bool,
    #[prost(uint32, optional, tag = "5")]
    pub expiry: Option<u32>,
    #[prost(bytes = "bytes", tag = "6")]
    pub forwarded_properties: Bytes,
}

impl Publication {
    pub(super) fn validate_body(&self) -> Result<(), u8> {
        mqtt_protocol::validate_forwarded_body(&self.forwarded_properties, &self.payload)
    }
}

// Only a new durable body can require a new compatibility marker.
pub(super) fn mark_properties(batch: &mut Batch, properties: &[u8]) {
    if !properties.is_empty() {
        match mqtt_protocol::forwarded_format(properties) {
            ForwardedFormat::UserProperties => batch.user_properties(),
            ForwardedFormat::RequestResponse => batch.request_response(),
            ForwardedFormat::PayloadFormat => batch.payload_format(),
        }
    }
}

// Never trust a recovered boundary. Invalid property bytes must not become
// packet fields or part of the application's payload.
pub(super) fn valid_body(body: &[u8], prefix: u32) -> bool {
    body.split_at_checked(prefix as usize)
        .is_some_and(|(props, payload)| {
            mqtt_protocol::validate_forwarded_body(props, payload).is_ok()
        })
}

#[derive(Clone, Message)]
pub(super) struct Retained {
    #[prost(string, tag = "1")]
    pub source: String,
    #[prost(bytes = "bytes", tag = "2")]
    body: Bytes,
    #[prost(uint32, tag = "3")]
    pub qos: u32,
    #[prost(uint64, optional, tag = "4")]
    pub(super) expires_ms: Option<u64>,
    #[prost(uint32, tag = "5")]
    forwarded_properties_len: u32,
    #[prost(uint64, optional, tag = "6")]
    published_at_ms: Option<u64>,
    #[prost(string, tag = "7")]
    version: String,
}

impl Retained {
    fn publication(source: &str, publication: &Publication, now: u64) -> Self {
        Self {
            published_at_ms: None,
            version: String::new(),
            source: source.to_owned(),
            // Build once per publication, then share the bytes across all recipients.
            body: if publication.forwarded_properties.is_empty() {
                publication.payload.clone()
            } else {
                [
                    &publication.forwarded_properties[..],
                    &publication.payload[..],
                ]
                .concat()
                .into()
            },
            forwarded_properties_len: publication.forwarded_properties.len() as u32,
            qos: publication.qos,
            expires_ms: publication
                .expiry
                .map(|seconds| now + 1000 * u64::from(seconds)),
        }
    }

    fn summary(&self, topic: &str) -> Value {
        let managed = self.source == MANAGEMENT_SOURCE;
        json!({
            "topic": topic, "qos": self.qos, "size": self.body.len() - self.forwarded_properties_len as usize,
            "managed": managed, "source": if managed { "" } else { self.source.as_str() },
            "publishedAtMs": self.published_at_ms.map(|n| n.to_string()),
            "expiresAtMs": self.expires_ms.map(|n| n.to_string()), "version": self.version,
        })
    }

    pub(super) fn expired(&self, now: u64) -> bool {
        self.expires_ms.is_some_and(|end| end <= now)
    }

    pub(super) fn delivery(&self, topic: &str, retain: bool) -> Delivery {
        Delivery {
            topic: topic.to_owned(),
            body: self.body.clone(),
            forwarded_properties_len: self.forwarded_properties_len,
            retain,
            expires_ms: self.expires_ms,
            ..Delivery::default()
        }
    }
}

impl State {
    pub(super) fn restore_retained(&mut self, entries: Vec<(String, Vec<u8>)>) -> Result<()> {
        ensure!(
            entries.len() <= MAX_RETAINED,
            "too many retained MQTT topics"
        );
        for (topic, bytes) in entries {
            let mut value = Retained::decode(&bytes[..])?;
            // Legacy values have no known publish time. Never substitute the restart time.
            if value.version.is_empty() {
                value.version = format!("{:032x}", new_version()?);
            }
            ensure!(
                mqtt_protocol::valid_topic_name(&topic)
                    && (1..=128).contains(&value.source.len())
                    && value.version.len() == 32
                    && value.version.bytes().all(|b| b.is_ascii_hexdigit())
                    && value.qos <= 2
                    && valid_body(&value.body, value.forwarded_properties_len)
                    && (value.forwarded_properties_len as usize) < value.body.len(),
                "invalid retained MQTT publication"
            );
            self.retained.insert(topic, value);
        }
        Ok(())
    }

    // A non-retained publication with no rules changes only session state.
    pub(super) fn queue_publication(
        &self,
        policy: &Policy,
        source: &str,
        publication: &Publication,
        pending: &mut super::writes::Pending,
    ) -> bool {
        let now = now_ms();
        let value = Retained::publication(source, publication, now);
        if !pending.fanout.propose(|proposal| {
            self.reserve_routes(policy, publication, &value, now, false, proposal)
        }) {
            return false;
        }
        pending.published += 1;
        pending.expired += u64::from(publication.expiry == Some(0));
        true
    }

    fn reserve_routes(
        &self,
        policy: &Policy,
        publication: &Publication,
        value: &Retained,
        now: u64,
        ending: bool,
        fanout: &mut Fanout,
    ) -> bool {
        let source = value.source.as_str();
        let topic = &publication.topic;
        if value.expired(now) {
            return true;
        }
        let candidates = self.routes.candidates(topic);
        for id in candidates.ordinary() {
            let Some(peer) = self.peers.get(id) else {
                continue;
            };
            if (ending && id == source)
                || peer.session.expired(now)
                || policy.banned(id)
                || !policy.enabled(&peer.session.owner)
                || !policy.allows(&peer.session.owner, Action::Sub, topic)
            {
                continue;
            }
            let mut ordinary = None;
            let mut subscription_ids = Vec::new();
            for (key, sub) in &peer.session.filters {
                if !is_shared(key) && !(sub.no_local && id == source) && covers(key, topic) {
                    ordinary = ordinary.max(Some((sub.qos, sub.retain_as_published)));
                    subscription_ids.extend(sub.identifier);
                }
            }
            if let Some((allowed, rap)) = ordinary {
                let qos = publication.qos.min(allowed);
                if qos == 0 && peer.online.is_none() {
                    continue;
                }
                let mut message = value.delivery(topic, publication.retain && rap);
                // MQTT permits any order. Keep wire output stable without deduplicating.
                subscription_ids.sort_unstable();
                message.subscription_ids = subscription_ids;
                if !fanout.reserve(id, peer, message, qos, now) {
                    return false;
                }
            }
        }
        for (key, group) in candidates.shared {
            if !target(key).is_some_and(|filter| covers(filter, topic)) {
                continue;
            }
            let members = Members {
                group,
                exclude: ending.then_some(source),
            };
            let mut message = value.delivery(topic, publication.retain);
            message.shared_filter = key.to_owned();
            message.shared_retain = publication.retain;
            if fanout.select(self, policy, members, message, publication.qos, now)
                == Selection::Full
            {
                return false;
            }
        }
        true
    }

    // Reserve every online destination first. Retained state and durable
    // deliveries must change together, before either PUBACK or fan-out.
    pub(super) async fn route(
        &mut self,
        policy: &Policy,
        source: &str,
        publication: &Publication,
        mut changes: Batch,
        origin: Origin,
    ) -> Result<Decision> {
        // Publications are validated before admission, Wills at registration or recovery.
        let now = now_ms();
        let topic = &publication.topic;
        let mut value = Retained::publication(source, publication, now);
        let erase = publication.payload.is_empty() || value.expired(now);
        if publication.retain {
            if !erase && !self.retained.contains_key(topic) && self.retained.len() >= MAX_RETAINED {
                self.purge(policy, now).await?;
                if self.retained.len() >= MAX_RETAINED {
                    return Ok(Decision::Rejected);
                }
            }
            if !erase {
                value.published_at_ms = Some(now);
                value.version = format!("{:032x}", new_version()?);
                mark_properties(&mut changes, &publication.forwarded_properties);
            }
            if !erase && value.qos == 2 {
                changes.qos2_features();
            }
            changes.retained(topic, (!erase).then(|| value.encode_to_vec()));
        }
        let mut fanout = Fanout::default();
        if let Origin::QoS2(id) = origin {
            let mut session = self.peers[source].session.clone();
            session.incoming.push(id.into());
            fanout.sessions.insert(source.to_owned(), session);
        }
        let ending = matches!(origin, Origin::EndingSession);
        if !self.reserve_routes(policy, publication, &value, now, ending, &mut fanout) {
            return Ok(Decision::Rejected);
        }
        // Only an admitted MQTT publication can trigger rules. Each output
        // joins this batch and bypasses the evaluator, even when rules overlap.
        let actions = if !matches!(origin, Origin::Publish | Origin::QoS2(_)) || value.expired(now)
        {
            Default::default()
        } else {
            self.rules.evaluate(
                policy,
                source,
                &self.peers[source].session.owner,
                publication,
                now,
            )?
        };
        if !self.rules.stage_webhooks(&actions, &mut changes) {
            self.rules.record(actions, false);
            return Ok(Decision::Rejected);
        }
        for output in &actions.mqtt {
            let derived = Retained {
                source: source.to_owned(),
                body: output.payload.clone(),
                qos: output.qos,
                expires_ms: value.expires_ms,
                ..Default::default()
            };
            if !self.reserve_routes(policy, output, &derived, now, false, &mut fanout) {
                self.rules.record(actions, false);
                return Ok(Decision::Rejected);
            }
        }
        if matches!(origin, Origin::EndingSession)
            && let Some(peer) = self.peers.get(source)
        {
            fanout.handoff(self, policy, source, &peer.session, now);
        }
        fanout.stage(self, &mut changes);
        self.commit(changes).await?;
        if publication.retain {
            if erase {
                self.retained.remove(topic);
            } else {
                self.track_expiry(value.expires_ms);
                self.retained.insert(topic.clone(), value);
            }
        }
        fanout.apply(self);
        self.rules.record(actions, true);
        self.totals.published += 1;
        if publication.expiry == Some(0) {
            self.totals.dropped += 1;
        }
        Ok(Decision::Allowed)
    }
}

impl Router {
    pub async fn list_retained(&self, query: &str, page: u32) -> Result<Value> {
        ensure!(
            query.len() <= 512 && !query.contains('\0'),
            "invalid topic query"
        );
        let state = self.state.lock().await;
        let now = now_ms();
        let rows: Vec<_> = state
            .retained
            .iter()
            .filter(|(topic, value)| !value.expired(now) && topic.contains(query))
            .collect();
        let total = rows.len();
        let page = (page as usize).clamp(1, total.div_ceil(PAGE_SIZE).max(1));
        let messages: Vec<_> = rows
            .into_iter()
            .skip((page - 1) * PAGE_SIZE)
            .take(PAGE_SIZE)
            .map(|(topic, value)| value.summary(topic))
            .collect();
        Ok(
            json!({"messages":messages, "page":page, "pageSize":PAGE_SIZE, "total":total, "capacity": MAX_RETAINED}),
        )
    }

    pub async fn get_retained(&self, topic: &str) -> Option<(Value, Bytes)> {
        let state = self.state.lock().await;
        let current = state
            .retained
            .get(topic)
            .filter(|value| !value.expired(now_ms()))?;
        Some((
            current.summary(topic),
            current
                .body
                .slice(current.forwarded_properties_len as usize..),
        ))
    }
}

impl Router {
    pub async fn publish_retained(
        &self,
        publication: Publication,
        expected: &str,
        admit: impl FnOnce(&str) -> bool,
    ) -> Result<Value> {
        let props = mqtt_protocol::PublishProperties {
            expiry: publication.expiry,
            forwarded_properties: &publication.forwarded_properties,
            ..Default::default()
        };
        if !publication.retain
            || publication.payload.is_empty()
            || publication.qos > 2
            || publication.expiry == Some(0)
            || publication.validate_body().is_err()
            || props.packet_size(
                &publication.topic,
                &publication.payload,
                publication.qos != 0,
            ) > mqtt_protocol::MAX_PACKET
        {
            return Ok(json!({"result": "invalid"}));
        }
        self.change_retained(publication, expected, admit).await
    }

    pub async fn delete_retained(
        &self,
        topic: &str,
        expected: &str,
        admit: impl FnOnce(&str) -> bool,
    ) -> Result<Value> {
        let clear = Publication {
            topic: topic.to_owned(),
            retain: true,
            ..Publication::default()
        };
        self.change_retained(clear, expected, admit).await
    }

    // Only the owner socket can publish as the management principal. Never
    // impersonate an MQTT device or bypass downstream ACLs, quotas and routing.
    async fn change_retained(
        &self,
        mut publication: Publication,
        expected: &str,
        admit: impl FnOnce(&str) -> bool,
    ) -> Result<Value> {
        let delete = publication.payload.is_empty();
        let create = expected == "new" && !delete;
        if !mqtt_protocol::valid_topic_name(&publication.topic)
            || (!create
                && (expected.len() != 32 || !expected.bytes().all(|n| n.is_ascii_hexdigit())))
        {
            return Ok(json!({"result": "invalid"}));
        }
        let policy = self.policy.read().await;
        let mut state = self.state.lock().await;
        let now = now_ms();
        // Compare and route under the same lock, including changes from devices and Wills.
        let current = state
            .retained
            .get(&publication.topic)
            .filter(|v| !v.expired(now));
        let success = match current {
            None if create => "created",
            Some(old) if old.version == expected => {
                if delete {
                    publication.qos = old.qos;
                    "deleted"
                } else {
                    "replaced"
                }
            }
            _ => return Ok(json!({"result": "conflict"})),
        };
        if !admit(MANAGEMENT_SOURCE) {
            return Ok(json!({"result": "limited"}));
        }
        let decision = state
            .route(
                &policy,
                MANAGEMENT_SOURCE,
                &publication,
                Batch::default(),
                Origin::Internal,
            )
            .await?;
        let result = match decision {
            Decision::Allowed => success,
            Decision::Rejected => "capacity",
            Decision::Denied => "denied",
        };
        eprintln!(
            "MQTT retained topic={:?} result={result}",
            publication.topic
        );
        Ok(json!({"result": result}))
    }
}
