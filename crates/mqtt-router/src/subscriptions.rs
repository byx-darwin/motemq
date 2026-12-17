//! Management queries operate on the same live subscriptions as the MQTT router.
use super::{
    Decision, Fanout, MAX_SUBSCRIPTIONS, Peer, Router, SUBSCRIPTION_ID_RANGE, Session, State,
    Subscription, clients::PAGE_SIZE, is_shared, now_ms, target,
};
use anyhow::{Result, ensure};
use mqtt_auth::{Action, Policy, covers};
use mqtt_storage::Batch;
use serde_json::{Value, json};

// A new incarnation on admission/recovery invalidates pre-restart commands.
impl Peer {
    fn may_subscribe(&self, policy: &Policy, id: &str, filter: &str) -> bool {
        let owner = &self.session.owner;
        !self.revoke.as_ref().is_some_and(|r| r.borrow().is_some())
            && policy.enabled(owner)
            && !policy.banned(id)
            && policy.allows(owner, Action::Sub, filter)
    }

    pub(super) fn subscription_version(&self) -> String {
        format!("{:032x}", self.subscription_version)
    }

    pub(super) fn subscription_changed(&mut self) {
        self.subscription_version = self.subscription_version.wrapping_add(1);
    }
}

fn group_of(key: &str) -> &str {
    key.strip_prefix("$share/")
        .and_then(|tail| tail.split_once('/'))
        .map_or("", |(name, _)| name)
}

impl Router {
    pub async fn list_subscriptions(
        &self,
        client_id: &str,
        filter: &str,
        group: &str,
        qos: Option<u32>,
        page: u32,
    ) -> Result<Value> {
        ensure!(
            client_id.len() <= 128
                && filter.len() <= 512
                && group.len() <= 512
                && qos.is_none_or(|q| q <= 2),
            "invalid subscription query"
        );
        let state = self.state.lock().await;
        let now = now_ms();
        let matches = |key: &str, granted: u32| {
            qos.is_none_or(|q| q == granted)
                && key.contains(filter)
                && (group.is_empty() || group_of(key) == group)
        };
        // Sort at most MAX_SESSIONS peers and only materialize filters on this page.
        let mut peers = Vec::new();
        let mut total = 0;
        for (id, peer) in &state.peers {
            if peer.session.expired(now) || !id.contains(client_id) {
                continue;
            }
            let count = peer
                .session
                .filters
                .iter()
                .filter(|(key, sub)| matches(key, sub.qos))
                .count();
            if count > 0 {
                peers.push((id, peer, count));
                total += count;
            }
        }
        peers.sort_unstable_by_key(|(id, _, _)| *id);
        let page = (page as usize).clamp(1, total.div_ceil(PAGE_SIZE).max(1));
        let mut skip = (page - 1) * PAGE_SIZE;
        let mut rows = Vec::with_capacity(PAGE_SIZE);
        for (id, peer, count) in peers {
            if skip >= count {
                skip -= count;
                continue;
            }
            let mut filters: Vec<_> = peer
                .session
                .filters
                .iter()
                .filter(|(key, sub)| matches(key, sub.qos))
                .collect();
            filters.sort_unstable_by_key(|(key, _)| *key);
            for (key, sub) in filters.into_iter().skip(skip).take(PAGE_SIZE - rows.len()) {
                rows.push(json!({
                    "clientId": id, "username": peer.session.owner, "online": peer.online.is_some(),
                    "subscriptionVersion": peer.subscription_version(), "filter": key, "group": group_of(key),
                    "qos": sub.qos, "identifier": sub.identifier, "noLocal": sub.no_local,
                    "retainAsPublished": sub.retain_as_published,
                }));
            }
            if rows.len() == PAGE_SIZE {
                break;
            }
            skip = 0;
        }
        Ok(json!({"subscriptions": rows, "total": total, "page": page, "pageSize": PAGE_SIZE}))
    }
}

impl State {
    pub(super) fn check_subscription(
        &self,
        policy: &Policy,
        id: &str,
        topic: &str,
        options: Subscription,
    ) -> Result<(), Decision> {
        let Some(filter) = target(topic) else {
            return Err(Decision::Rejected);
        };
        if (is_shared(topic) && options.no_local)
            || options
                .identifier
                .is_some_and(|n| !SUBSCRIPTION_ID_RANGE.contains(&n))
        {
            return Err(Decision::Rejected);
        }
        if !self.peers[id].may_subscribe(policy, id, filter) {
            return Err(Decision::Denied);
        }
        Ok(())
    }

    pub(super) async fn subscribe(
        &mut self,
        policy: &Policy,
        id: &str,
        topic: String,
        options: Subscription,
        handling: u8,
    ) -> Result<Decision> {
        if let Err(reason) = self.check_subscription(policy, id, &topic, options) {
            return Ok(reason);
        }
        let current = &self.peers[id].session;
        // Retain Handling 1/2 never replays an existing subscription.
        if handling != 0 && current.filters.get(&topic) == Some(&options) {
            return Ok(Decision::Allowed);
        }
        let mut session = current.clone();
        if session.filters.len() >= MAX_SUBSCRIPTIONS && !session.filters.contains_key(&topic) {
            return Ok(Decision::Rejected);
        }
        let existing = session.filters.insert(topic.clone(), options).is_some();
        let replay = !is_shared(&topic) && (handling == 0 || (handling == 1 && !existing));
        let peer = &self.peers[id];
        let Some(online) = &peer.online else {
            return Ok(Decision::Denied);
        };
        let mut sends = Vec::new();
        if replay {
            let now = now_ms();
            for (name, retained) in &self.retained {
                if retained.expired(now)
                    || (options.no_local && retained.source == id)
                    || !covers(&topic, name)
                    || !policy.allows(&peer.session.owner, Action::Sub, name)
                {
                    continue;
                }
                let Ok(permit) = online.sender.clone().try_reserve_owned() else {
                    return Ok(Decision::Rejected);
                };
                let mut message = retained.delivery(name, true);
                message.subscription_ids.extend(options.identifier);
                let qos = options.qos.min(retained.qos);
                if qos > 0 {
                    message.qos2 = qos == 2;
                    if session.queue_full() {
                        return Ok(Decision::Rejected);
                    }
                    session.enqueue(&mut message);
                }
                sends.push((permit, message));
            }
        }
        let mut changes = Batch::default();
        if options.retain_as_published && session.ttl > 0 {
            changes.message_features();
        }
        Session::stage(&mut changes, id, Some(&peer.session), Some(&session));
        self.commit(changes).await?;
        if !existing {
            self.routes.add(id, &topic);
        }
        if let Some(peer) = self.peers.get_mut(id) {
            peer.session = session;
            peer.subscription_changed();
        }
        for (permit, message) in sends {
            permit.send(Box::new(message));
        }
        Ok(Decision::Allowed)
    }

    pub(super) async fn unsubscribe(
        &mut self,
        policy: &Policy,
        id: &str,
        topic: &str,
    ) -> Result<Decision> {
        let Some(filter) = target(topic) else {
            return Ok(Decision::Rejected);
        };
        if !self.peers[id].may_subscribe(policy, id, filter) {
            return Ok(Decision::Denied);
        }
        let mut session = self.peers[id].session.clone();
        if session.filters.remove(topic).is_none() {
            return Ok(Decision::Rejected);
        }
        // Finish in-flight exchanges, but an unsubscribed consumer must
        // never start an old job after its receive window opens again.
        let mut fanout = Fanout::default();
        if is_shared(topic) {
            let now = now_ms();
            session.queue.retain(|m| {
                if !m.sent && m.shared_filter == topic {
                    fanout.reassign(self, policy, id, m, now);
                    return false;
                }
                true
            });
        }
        fanout.sessions.insert(id.to_owned(), session);
        let mut changes = Batch::default();
        fanout.stage(self, &mut changes);
        self.commit(changes).await?;
        fanout.apply(self);
        self.routes.remove(id, topic);
        if let Some(peer) = self.peers.get_mut(id) {
            peer.subscription_changed();
        }
        Ok(Decision::Allowed)
    }
}

impl Router {
    /// Compare the operator's snapshot and commit under the same locks as MQTT
    /// SUBSCRIBE/UNSUBSCRIBE. None cancels, Some(0) is an actual QoS 0 grant.
    pub async fn manage_subscription(
        &self,
        id: &str,
        version: &str,
        topic: &str,
        qos: Option<u32>,
    ) -> Result<Value> {
        if qos.is_some_and(|q| q > 2) || topic.contains('\0') || target(topic).is_none() {
            return Ok(json!({"result": "invalid"}));
        }
        let policy = self.policy.read().await;
        let mut state = self.state.lock().await;
        let Some(peer) = state.peers.get(id).filter(|p| !p.session.expired(now_ms())) else {
            return Ok(json!({"result": "missing"}));
        };
        if peer.subscription_version() != version
            || peer.revoke.as_ref().is_some_and(|r| r.borrow().is_some())
        {
            return Ok(json!({"result": "conflict"}));
        }
        let previous = peer.session.filters.get(topic).copied();
        let (decision, success) = if let Some(qos) = qos {
            if peer.online.is_none() {
                return Ok(json!({"result": "offline"}));
            }
            // Changing QoS must not reset the device's subscription options,
            // identifier or trigger a second replay of retained publications.
            let options = Subscription {
                qos,
                ..previous.unwrap_or_default()
            };
            let result = match previous {
                None => "added",
                Some(old) if old == options => "unchanged",
                Some(_) => "updated",
            };
            (
                state
                    .subscribe(&policy, id, topic.to_owned(), options, 1)
                    .await?,
                result,
            )
        } else {
            if previous.is_none() {
                return Ok(json!({"result": "missing"}));
            }
            (state.unsubscribe(&policy, id, topic).await?, "removed")
        };
        let result = match decision {
            Decision::Allowed => success,
            Decision::Denied => "denied",
            Decision::Rejected => "limit",
        };
        eprintln!("MQTT subscription client={id:?} filter={topic:?} qos={qos:?} result={result}");
        let mut response = json!({"result": result});
        if let Some(before) = previous {
            response["previousQos"] = before.qos.into();
        }
        Ok(response)
    }
}
