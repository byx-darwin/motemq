//! Policy changes, session cleanup and the broker clock share one Fjall commit.
use super::{Admission, Delivery, Registration, Router, Session, State, now_ms, shared};
use anyhow::Result;
use mqtt_auth::{
    Action, Command, LOCAL, Policy,
    scram::{Challenge, Verified},
};
use mqtt_storage::Batch;
use serde_json::Value;
use tokio::sync::RwLockReadGuard;

pub enum Proof {
    Password { password: Vec<u8>, local_ok: bool },
    Scram(Verified),
}

pub struct Login {
    pub connection: super::Connection,
    pub username: String,
    pub proof: Proof,
    pub certificate: Option<String>,
}

impl Router {
    pub async fn known(&self, name: &str) -> bool {
        self.policy.read().await.known(name)
    }

    pub async fn start_scram(&self, first: &[u8], certificate: Option<&str>) -> Option<Challenge> {
        let policy = self.policy.read().await;
        let challenge = policy.challenge(first)?;
        policy
            .accepts_certificate(challenge.username(), certificate)
            .then_some(challenge)
    }

    // Do not hold a router or policy lock while hashing. A concurrent password
    // change or suspension must invalidate the pending authentication attempt.
    pub(super) async fn authenticate(
        &self,
        name: &str,
        proof: Proof,
        certificate: Option<&str>,
    ) -> Result<RwLockReadGuard<'_, Policy>, Admission> {
        let policy = self.policy.read().await;
        if !policy.enabled(name) {
            return Err(Admission::InvalidCredentials);
        }
        if !policy.accepts_certificate(name, certificate) {
            return Err(Admission::AuthenticationDenied);
        }
        let (password, local_ok) = match proof {
            Proof::Scram(verified) => {
                return if verified.matches(name, &policy) {
                    Ok(policy)
                } else {
                    Err(Admission::AuthenticationDenied)
                };
            }
            Proof::Password { password, local_ok } => (password, local_ok),
        };
        if name == LOCAL {
            return if local_ok {
                Ok(policy)
            } else {
                Err(Admission::InvalidCredentials)
            };
        }
        let Some(credential) = policy.credential(name).cloned() else {
            return Err(Admission::InvalidCredentials);
        };
        drop(policy);
        if !credential
            .verify(password)
            .await
            .map_err(|_| Admission::Busy)?
        {
            return Err(Admission::InvalidCredentials);
        }
        let policy = self.policy.read().await;
        if !policy.enabled(name) || policy.credential(name) != Some(&credential) {
            return Err(Admission::InvalidCredentials);
        }
        if !policy.accepts_certificate(name, certificate) {
            return Err(Admission::AuthenticationDenied);
        }
        Ok(policy)
    }

    pub async fn control(&self, command: Command, expected_version: Option<u64>) -> Result<Value> {
        self.control_observed(command, expected_version, |_, _, _| {})
            .await
    }

    /// Only report filters actually removed by a committed policy change.
    pub async fn control_observed(
        &self,
        command: Command,
        expected_version: Option<u64>,
        mut removed: impl FnMut(&str, &str, u32),
    ) -> Result<Value> {
        if matches!(command, Command::List) {
            return self.policy.read().await.list();
        }
        let mut policy = self.policy.write().await;
        // Compare while holding the very same guard used through the Fjall commit.
        if expected_version.is_some_and(|version| version != policy.version()) {
            return Ok(serde_json::json!({"result": "conflict"}));
        }
        let now = now_ms();
        let target = match &command {
            Command::Acl(name, _) => Some(name.clone()),
            _ => None,
        };
        let validated = policy.updated(command, now).and_then(|next| {
            let bytes = next.encode()?;
            Ok((next, bytes))
        });
        let (next, bytes) = match validated {
            Ok(change) => change,
            Err(_) if expected_version.is_some() => {
                return Ok(serde_json::json!({"result": "invalid"}));
            }
            Err(error) => return Err(error),
        };
        let mut state = self.state.lock().await;
        let mut changes = Batch::default();
        changes.auth(bytes);
        // Revocation is final for an already armed Will, even when rights
        // are restored before its original publication deadline.
        let mut cancelled = Vec::new();
        for (id, record) in &state.wills {
            if !record.authorized(&next, id) {
                changes.will(id, None);
                cancelled.push(id.clone());
            }
        }
        let mut replacements = Vec::new();
        let mut disconnects = Vec::new();
        let (mut filters, mut unsent) = (0, 0);
        for (id, peer) in &state.peers {
            let old = &peer.session;
            let owner = &old.owner;
            let revoke = !next.enabled(owner)
                || next.banned(id)
                || !next.accepts_certificate(owner, peer.certificate.as_deref())
                || next.credential(owner) != policy.credential(owner)
                || old
                    .queue
                    .iter()
                    .any(|m| m.sent && !next.allows(owner, Action::Sub, &m.topic));
            if revoke
                && let Some(sender) = &peer.revoke
                && sender.borrow().is_none()
            {
                disconnects.push(sender.clone());
            }
            if target.as_ref() != Some(owner) {
                continue;
            }
            let mut session = old.clone();
            session.filters.retain(|key, _| {
                shared::target(key).is_some_and(|filter| next.allows(owner, Action::Sub, filter))
            });
            // An in-flight ID is never silently acknowledged or discarded.
            session.queue.retain(|m| {
                m.sent
                    || (next.allows(owner, Action::Sub, &m.topic)
                        && m.matches_subscription(&session.filters))
            });
            if session.filters.len() != old.filters.len() || session.queue.len() != old.queue.len()
            {
                filters += old.filters.len() - session.filters.len();
                unsent += old.queue.len() - session.queue.len();
                Session::stage(&mut changes, id, Some(old), Some(&session));
                replacements.push((id.clone(), session));
            }
        }
        state.commit(changes).await?;
        for id in cancelled {
            state.wills.remove(&id);
            state.totals.dropped += 1;
        }
        let State { peers, routes, .. } = &mut *state;
        for (id, session) in replacements {
            if let Some(peer) = peers.get_mut(&id) {
                if peer.session.filters != session.filters {
                    for (key, options) in &peer.session.filters {
                        if !session.filters.contains_key(key) {
                            routes.remove(&id, key);
                            removed(&id, key, options.qos);
                        }
                    }
                    peer.subscription_changed();
                }
                peer.session = session;
            }
        }
        let disconnected = disconnects.len();
        for sender in disconnects {
            sender.send_replace(Some(mqtt_protocol::NOT_AUTHORIZED));
        }
        state.totals.dropped += unsent as u64;
        *policy = next;
        let mut summary = policy.summary();
        summary["removed_filters"] = filters.into();
        summary["removed_unsent"] = unsent.into();
        summary["disconnects_requested"] = disconnected.into();
        eprintln!("MQTT policy applied {summary}");
        Ok(summary)
    }
}

impl Registration {
    pub fn username(&self) -> &str {
        &self.username
    }

    // This socket already passed certificate checks. A policy change that
    // invalidates that binding permanently signals its revocation channel.
    pub async fn start_reauthentication(&self, first: &[u8]) -> Option<Challenge> {
        let policy = self.router.policy.read().await;
        let challenge = policy.challenge(first)?;
        (self.revoked.borrow().is_none() && challenge.username() == self.username.as_ref())
            .then_some(challenge)
    }

    pub async fn accepts_reauthentication(&self, verified: Verified) -> bool {
        let policy = self.router.policy.read().await;
        self.revoked.borrow().is_none()
            && !policy.banned(&self.id)
            && verified.matches(&self.username, &policy)
    }

    pub(super) fn authorized(&self, policy: &Policy, action: Action, topic: &str) -> bool {
        self.revoked.borrow().is_none()
            && policy.enabled(&self.username)
            && !policy.banned(&self.id)
            && policy.allows(&self.username, action, topic)
    }

    /// Validate one contiguous stream write before marking any of its records
    /// attempted. A stale notification falls back to individual checks.
    pub async fn prepare_qos1_burst(
        &self,
        messages: &[&Delivery],
    ) -> Result<Option<RwLockReadGuard<'_, Policy>>> {
        let Some(first) = messages.first() else {
            return Ok(None);
        };
        let guard = self.router.policy.read().await;
        if !self.persistent
            || messages.iter().any(|m| {
                m.sent != first.sent
                    || m.qos2
                    || m.id().is_none()
                    || m.expires_ms.is_some()
                    || !self.authorized(&guard, Action::Sub, &m.topic)
            })
        {
            return Ok(None);
        }
        // Direct attempts were committed together before handoff. They still
        // require the same live policy checks and permit through the write.
        if first.sent {
            return Ok(Some(guard));
        }
        let ready = self
            .edit_queue(|queue| {
                if self.revoked.borrow().is_some() || !messages.iter().all(|m| queue.contains(m)) {
                    return false;
                }
                for record in queue {
                    if messages.iter().any(|m| m.packet_id == record.packet_id) {
                        record.sent = true;
                    }
                }
                true
            })
            .await?;
        Ok(ready.then_some(guard))
    }

    /// Keep this permit through the socket write. The inbox may still contain
    /// notifications for queued records removed by a policy update.
    pub async fn prepare_delivery(
        &self,
        message: &Delivery,
    ) -> Result<Option<RwLockReadGuard<'_, Policy>>> {
        let guard = self.router.policy.read().await;
        if !self.authorized(&guard, Action::Sub, &message.topic) {
            return Ok(None);
        }
        if let Some(id) = message.id() {
            if !message.sent && !self.mark_sent(id).await? {
                return Ok(None);
            }
        } else {
            let state = self.router.state.lock().await;
            if !message.matches_subscription(&state.peers[&self.id].session.filters) {
                return Ok(None);
            }
        }
        Ok(Some(guard))
    }
}
