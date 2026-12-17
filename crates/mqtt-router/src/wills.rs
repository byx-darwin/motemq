//! An armed Will survives a broker crash even when Session Expiry is zero.
//! A pending Will and its fan-out are never committed as separate outcomes.
use super::{Decision, MAX_SESSIONS, Publication, Session, State, messages::Origin};
use anyhow::{Result, ensure};
use mqtt_auth::{Action, Policy};
use mqtt_storage::Batch;
use prost::Message;

#[derive(Clone, Message)]
pub struct Will {
    #[prost(message, required, tag = "1")]
    pub publication: Publication,
    #[prost(uint32, tag = "2")]
    pub delay: u32,
}

#[derive(Clone, Message)]
pub(super) struct WillRecord {
    #[prost(message, required, tag = "1")]
    pub will: Will,
    #[prost(string, tag = "2")]
    pub owner: String,
    #[prost(string, optional, tag = "3")]
    pub certificate: Option<String>,
    // Absent while connected. Disconnect sets an absolute publication time.
    #[prost(uint64, optional, tag = "4")]
    pub due: Option<u64>,
}

impl WillRecord {
    pub(super) fn authorized(&self, policy: &Policy, id: &str) -> bool {
        policy.enabled(&self.owner)
            && !policy.banned(id)
            && policy.accepts_certificate(&self.owner, self.certificate.as_deref())
            && policy.allows(&self.owner, Action::Pub, &self.will.publication.topic)
    }

    pub(super) fn schedule(&mut self, now: u64, ttl: u32) {
        self.due = Some(now + 1000 * u64::from(self.will.delay.min(ttl)));
    }
}

impl State {
    pub(super) fn restore_wills(
        &mut self,
        entries: Vec<(String, Vec<u8>)>,
        last_active: u64,
        policy: &Policy,
        changes: &mut Batch,
    ) -> Result<()> {
        ensure!(entries.len() <= MAX_SESSIONS, "too many MQTT Wills");
        for (id, bytes) in entries {
            let mut record = WillRecord::decode(&bytes[..])?;
            let message = &record.will.publication;
            let peer = self.peers.get(&id);
            ensure!(
                (1..=128).contains(&id.len())
                    && policy.known(&record.owner)
                    && peer.is_none_or(|p| p.session.owner == record.owner)
                    && mqtt_protocol::valid_topic_name(&message.topic)
                    && message.validate_body().is_ok()
                    && message.qos <= 2,
                "invalid persisted MQTT Will"
            );
            if record.due.is_none() {
                record.schedule(last_active, peer.map_or(0, |p| p.session.ttl));
                changes.will(&id, Some(record.encode_to_vec()));
            }
            self.wills.insert(id, record);
        }
        Ok(())
    }

    pub(super) async fn fire_due(&mut self, policy: &Policy, now: u64) -> Result<()> {
        let mut due: Vec<_> = self
            .wills
            .iter()
            .filter_map(|(id, record)| record.due.filter(|t| *t <= now).map(|t| (t, id.clone())))
            .collect();
        due.sort_unstable();
        for (_, id) in due {
            self.fire_will(policy, &id, false).await?;
        }
        Ok(())
    }

    // A full queue leaves the record durable. The next checkpoint will retry it.
    pub(super) async fn fire_will(
        &mut self,
        policy: &Policy,
        id: &str,
        end_session: bool,
    ) -> Result<bool> {
        let Some(record) = self.wills.get(id).cloned() else {
            return Ok(true);
        };
        let mut changes = Batch::default();
        changes.will(id, None);
        // A Clean Start terminates the source session. Its old subscriptions
        // cannot consume the Will or block it with a full offline queue.
        if end_session && let Some(peer) = self.peers.get(id) {
            Session::stage(&mut changes, id, Some(&peer.session), None);
        }
        if record.authorized(policy, id) {
            let origin = if end_session {
                Origin::EndingSession
            } else {
                Origin::Internal
            };
            let decision = self
                .route(policy, id, &record.will.publication, changes, origin)
                .await?;
            if matches!(decision, Decision::Rejected) {
                return Ok(false);
            }
        } else {
            let mut fanout = super::Fanout::default();
            if end_session && let Some(peer) = self.peers.get(id) {
                fanout.handoff(self, policy, id, &peer.session, super::now_ms());
                fanout.stage(self, &mut changes);
            }
            self.commit(changes).await?;
            fanout.apply(self);
            self.totals.dropped += 1;
        }
        if end_session {
            self.remove_peer(id);
        }
        self.wills.remove(id);
        Ok(true)
    }
}
