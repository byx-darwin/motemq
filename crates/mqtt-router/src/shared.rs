//! The full $share/name/filter identifies a subscription. ACLs and matching
//! operate on the inner filter, never on the group name.
use super::{Delivery, Peer, Session, State, Subscription};
use mqtt_auth::{Action, Policy, covers};
use mqtt_storage::Batch;
use std::{
    collections::{HashMap, VecDeque},
    ops::Bound::{Excluded, Included, Unbounded},
    sync::Arc,
};
use tokio::sync::{mpsc::OwnedPermit, oneshot};

const PREFIX: &str = "$share/";

pub(super) struct Members<'a> {
    pub group: &'a super::routes::Group,
    pub exclude: Option<&'a str>,
}

#[derive(PartialEq, Eq)]
pub(super) enum Selection {
    Accepted,
    NoMatch,
    Full,
}

pub(super) fn is_shared(key: &str) -> bool {
    key.starts_with(PREFIX)
}

pub(super) fn target(key: &str) -> Option<&str> {
    if key.len() > 512 {
        return None;
    }
    let filter = if let Some(rest) = key.strip_prefix(PREFIX) {
        let (group, filter) = rest.split_once('/')?;
        if group.is_empty() || group.contains(['+', '#', '\0']) {
            return None;
        }
        filter
    } else {
        key
    };
    mqtt_auth::valid_filter(filter).then_some(filter)
}

pub fn valid_filter(key: &str) -> bool {
    target(key).is_some()
}

impl Delivery {
    // The offer has passed the window and wire-size checks. Keep at most
    // one small body in the session, never an entire multi-packet window.
    fn prepare_attempt(&mut self, outgoing: &mut Self, single: bool) {
        self.sent = true;
        self.inline = single && self.can_inline();
        outgoing.sent = true;
    }

    pub(super) fn matches_subscription(&self, filters: &HashMap<String, Subscription>) -> bool {
        if self.shared_filter.is_empty() {
            filters
                .keys()
                .any(|key| !is_shared(key) && covers(key, &self.topic))
        } else {
            filters.contains_key(&self.shared_filter)
        }
    }
}

type Reservation = (OwnedPermit<Box<Delivery>>, Delivery);
type DirectWrite = VecDeque<Box<Delivery>>;

struct Offer {
    capacity: usize,
    reply: oneshot::Sender<DirectWrite>,
    reserved: Vec<Reservation>,
}

// Multiple groups, a normal subscription, and an incoming QoS 2 receipt may
// all affect the same session. Stage the final snapshot exactly once per ID.
#[derive(Default)]
pub(super) struct Fanout<'a> {
    prior: Option<&'a Fanout<'static>>,
    pub sessions: HashMap<String, Session>,
    sends: Vec<Reservation>,
    // Indices into sends, so fallback never reorders a mixed stream.
    waiting: Vec<(usize, String)>,
    offers: HashMap<Arc<str>, Offer>,
    // A proposal must remain discardable until every destination is reserved.
    candidates: Vec<(Arc<str>, Reservation)>,
    cursors: HashMap<String, String>,
    dropped: u64,
    pub queued_bytes: usize,
}

impl Offer {
    fn prepare(&mut self, peer: &Peer, session: &mut Session) -> Option<()> {
        let count = self.reserved.len();
        if count == 0 || count > self.capacity || self.reply.is_closed() {
            return None;
        }
        let online = peer.online.as_ref()?;
        if session.queue.len() != count
            || count > usize::from(online.connection.receive_maximum)
            || online.sender.capacity() + count != online.sender.max_capacity()
        {
            return None;
        }
        // Validate the whole write before marking any attempts. MQTT 5 size
        // is a conservative upper bound for a 3.1.1 stream without properties.
        let mut room = super::MAX_BURST_BYTES.min(online.connection.max_packet_size as usize);
        for (queued, (permit, message)) in session.queue.iter().zip(&self.reserved) {
            if !permit.same_channel_as_sender(&online.sender)
                || message.id().is_none()
                || message.sent
                || message.qos2
                || message.expires_ms.is_some()
                || queued != message
                || !(online.fits)(message, true)
            {
                return None;
            }
            if count > 1 {
                room = room.checked_sub(message.properties().packet_size(
                    &message.topic,
                    message.payload(),
                    true,
                ))?;
            }
        }
        for (queued, (_, message)) in session.queue.iter_mut().zip(&mut self.reserved) {
            queued.prepare_attempt(message, count == 1);
        }
        Some(())
    }
}

impl Fanout<'static> {
    pub fn offer(&mut self, id: &str, capacity: usize) -> oneshot::Receiver<DirectWrite> {
        let (reply, rx) = oneshot::channel();
        self.offers.insert(
            Arc::from(id),
            Offer {
                capacity,
                reply,
                reserved: Vec::new(),
            },
        );
        rx
    }

    // A window, expiry, or earlier notification can disqualify one socket
    // without changing another's write. Keep each socket's reservations FIFO.
    pub fn prepare_direct(&mut self, state: &State) {
        for (id, offer) in &mut self.offers {
            let prepared = self
                .sessions
                .get_mut(id.as_ref())
                .and_then(|session| offer.prepare(&state.peers[id.as_ref()], session));
            if prepared.is_none() {
                self.sends.append(&mut offer.reserved);
            }
        }
        // A reader may have finished its previous ACK several commits ago.
        // Only take its offer for a single, unobstructed write.
        for (index, id) in &self.waiting {
            let (permit, message) = &mut self.sends[*index];
            let peer = &state.peers[id];
            let Some(online) = &peer.online else { continue };
            let Some(session) = self.sessions.get_mut(id) else {
                continue;
            };
            if let [queued] = session.queue.as_mut_slice()
                && session.releases.is_empty()
                && queued == message
                && permit.same_channel_as_sender(&online.sender)
                && online.sender.capacity() + 1 == online.sender.max_capacity()
                && !online.sender.is_closed()
                && (online.acks.waiting_for_write()
                    || self.offers.get(id.as_str()).is_some_and(|offer| {
                        offer.capacity > 0 && !offer.reply.is_closed() && offer.reserved.is_empty()
                    }))
                && (online.fits)(message, true)
            {
                queued.prepare_attempt(message, true);
            }
        }
    }

    // Each publication reserves separately. Drop a rejected proposal without
    // changing earlier reservations, packet identifiers or shared cursors.
    pub fn propose(&mut self, reserve: impl FnOnce(&mut Fanout<'_>) -> bool) -> bool {
        let mut proposal = Fanout {
            prior: Some(self),
            ..Default::default()
        };
        if !reserve(&mut proposal) {
            return false;
        }
        let Fanout {
            sessions,
            sends,
            waiting,
            candidates,
            cursors,
            dropped,
            queued_bytes,
            ..
        } = proposal;
        for (id, reservation) in candidates {
            if let Some(offer) = self.offers.get_mut(&id) {
                offer.reserved.push(reservation);
            } else {
                self.sends.push(reservation);
            }
        }
        let offset = self.sends.len();
        self.waiting
            .extend(waiting.into_iter().map(|(i, id)| (i + offset, id)));
        // Move the first reservation wholesale. A broadcast may hold
        // thousands of sessions and permits, each already checked above.
        if self.sessions.is_empty() && self.sends.is_empty() && self.cursors.is_empty() {
            self.sessions = sessions;
            self.sends = sends;
            self.cursors = cursors;
        } else {
            self.sessions.extend(sessions);
            self.sends.extend(sends);
            self.cursors.extend(cursors);
        }
        self.dropped += dropped;
        self.queued_bytes += queued_bytes;
        true
    }
}

impl Fanout<'_> {
    fn busy(&self, id: &str, peer: &Peer) -> bool {
        let Some(online) = &peer.online else {
            return false;
        };
        // Include reservations made earlier in the same commit, before the
        // socket has even had a chance to send them.
        let session = self
            .sessions
            .get(id)
            .or_else(|| self.prior.and_then(|p| p.sessions.get(id)))
            .unwrap_or(&peer.session);
        online
            .acks
            .busy(session.queue.len(), online.connection.receive_maximum)
    }

    pub fn reserve(
        &mut self,
        id: &str,
        peer: &Peer,
        mut message: Delivery,
        qos: u32,
        now: u64,
    ) -> bool {
        let permit = if let Some(online) = &peer.online {
            if !message.shared_filter.is_empty() && !(online.fits)(&message, qos > 0) {
                return false;
            }
            let Ok(permit) = online.sender.clone().try_reserve_owned() else {
                return false;
            };
            Some(permit)
        } else {
            None
        };
        if qos > 0 {
            // Skipping a full member must not rewrite its durable snapshot.
            let session = if let Some(session) = self.sessions.get_mut(id) {
                if session.queue_full() {
                    return false;
                }
                session
            } else {
                let current = self
                    .prior
                    .and_then(|p| p.sessions.get(id))
                    .unwrap_or(&peer.session);
                if current.queue_full()
                    && (peer.online.is_some() || !current.queue.iter().any(|m| m.expired(now)))
                {
                    return false;
                }
                let mut session = current.clone();
                if peer.online.is_none() {
                    session.queue.retain(|m| !m.expired(now));
                }
                self.sessions.entry(id.to_owned()).or_insert(session)
            };
            if session.ttl > 0 {
                self.queued_bytes += message.body.len();
            }
            message.qos2 = qos == 2;
            session.enqueue(&mut message);
        }
        if let Some(permit) = permit {
            if let Some((key, _)) = self.prior.and_then(|p| p.offers.get_key_value(id)) {
                self.candidates.push((key.clone(), (permit, message)));
                return true;
            }
            if qos == 1
                && !message.sent
                && message.expires_ms.is_none()
                && peer.session.ttl > 0
                && peer.session.releases.is_empty()
                // Keep just the first candidate. A later ACK in this same
                // group can free the receive slot before prepare_direct runs.
                && self.prior.is_some_and(|prior| !prior.sessions.contains_key(id))
                && (!peer.session.queue.is_empty()
                    || peer.online.as_ref().is_some_and(|o| o.acks.waiting_for_write()))
            {
                self.waiting.push((self.sends.len(), id.to_owned()));
            }
            self.sends.push((permit, message));
        }
        true
    }

    pub fn select(
        &mut self,
        state: &State,
        policy: &Policy,
        members: Members<'_>,
        message: Delivery,
        qos: u32,
        now: u64,
    ) -> Selection {
        let key = &message.shared_filter;
        let last = self
            .cursors
            .get(key)
            .or_else(|| self.prior.and_then(|p| p.cursors.get(key)))
            .or(members.group.last.as_ref())
            .map_or("", String::as_str);
        // Seek past the previous ID, even if that member has since left.
        let rotation = members
            .group
            .ids
            .range::<str, _>((Excluded(last), Unbounded))
            .chain(
                members
                    .group
                    .ids
                    .range::<str, _>((Unbounded, Included(last))),
            );
        let mut matched = false;
        // Prefer a worker with headroom. If every candidate is busy, keep
        // the existing bounded online queue ahead of any offline worker.
        let mut deferred = false;
        for (online, prefer_ready) in [(true, true), (true, false), (false, false)] {
            if online && !prefer_ready && !deferred {
                continue;
            }
            let mut eligible = false;
            for id in rotation.clone() {
                let Some(peer) = state.peers.get(id) else {
                    continue;
                };
                if peer.online.is_some() != online
                    || members.exclude == Some(id.as_str())
                    || peer.session.expired(now)
                    || peer.revoke.as_ref().is_some_and(|r| r.borrow().is_some())
                    || policy.banned(id)
                    || !policy.enabled(&peer.session.owner)
                    || !policy.allows(&peer.session.owner, Action::Sub, &message.topic)
                {
                    continue;
                }
                let Some(sub) = peer.session.filters.get(key) else {
                    continue;
                };
                matched = true;
                let grant = qos.min(sub.qos);
                if !online && grant == 0 {
                    continue;
                }
                eligible = true;
                if prefer_ready && grant > 0 && self.busy(id, peer) {
                    deferred = true;
                    continue;
                }
                let mut copy = message.clone();
                // A handoff starts a new delivery with this member's identifiers.
                copy.subscription_ids.clear();
                copy.subscription_ids.extend(sub.identifier);
                copy.retain = copy.shared_retain && sub.retain_as_published;
                if self.reserve(id, peer, copy, grant, now) {
                    self.cursors.insert(key.clone(), id.clone());
                    return Selection::Accepted;
                }
            }
            // Full online queues must not silently divert jobs to offline members.
            if eligible && !(prefer_ready && deferred) {
                return Selection::Full;
            }
        }
        if matched {
            // No offline queue for a QoS 0 delivery.
            Selection::Accepted
        } else {
            Selection::NoMatch
        }
    }

    // MQTT 5 §4.8.2: an unfinished QoS 1 delivery can change hands when
    // its session ends. An unfinished QoS 2 exchange belongs to that session.
    pub fn handoff(
        &mut self,
        state: &State,
        policy: &Policy,
        source: &str,
        session: &Session,
        now: u64,
    ) {
        for original in &session.queue {
            if !original.shared_filter.is_empty() && !original.qos2 {
                self.reassign(state, policy, source, original, now);
            }
        }
    }

    pub fn reassign(
        &mut self,
        state: &State,
        policy: &Policy,
        source: &str,
        original: &Delivery,
        now: u64,
    ) {
        if original.expires_ms.is_some_and(|end| end <= now) {
            return;
        }
        let Some(group) = state.routes.group(&original.shared_filter) else {
            self.dropped += 1;
            return;
        };
        let mut message = original.clone();
        message.sent = false;
        message.packet_id = 0;
        let qos = if original.qos2 { 2 } else { 1 };
        let members = Members {
            group,
            exclude: Some(source),
        };
        if self.select(state, policy, members, message, qos, now) != Selection::Accepted {
            self.dropped += 1;
        }
    }

    pub fn stage(&self, state: &State, changes: &mut Batch) {
        for (id, session) in &self.sessions {
            Session::stage(changes, id, Some(&state.peers[id].session), Some(session));
        }
    }

    pub fn apply(self, state: &mut State) {
        for (id, session) in self.sessions {
            if let Some(peer) = state.peers.get_mut(&id) {
                peer.session = session;
            }
        }
        state.totals.dropped += self.dropped;
        for (key, id) in self.cursors {
            state.routes.advance(&key, id);
        }
        for (index, id) in self.waiting {
            let message = &self.sends[index].1;
            if message.sent
                && let Some(online) = &state.peers[&id].online
            {
                // State is locked from selection until apply. A failed commit
                // publishes neither a packet identifier nor a notification.
                online.acks.committed_attempt(message.packet_id);
            }
        }
        for (permit, message) in self.sends {
            permit.send(Box::new(message));
        }
        for (_, offer) in self.offers {
            if !offer.reserved.is_empty() {
                // Only the committed attempts reach the live socket. On
                // cancellation its durable queue is replayed with DUP.
                let messages = offer
                    .reserved
                    .into_iter()
                    .map(|(_, msg)| Box::new(msg))
                    .collect();
                let _ = offer.reply.send(messages);
            }
        }
    }
}
