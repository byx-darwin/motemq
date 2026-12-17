//! MQTT sessions outlive sockets. Serialize admission, persistence and dispatch in that order.
use anyhow::{Result, ensure};
mod access;
mod acks;
pub use acks::{DownlinkAcks, Oldest as OldestAck, WaitingFor};
mod clients;
mod subscriptions;
pub use clients::{
    Connection, DEFAULT_ACK_TIMEOUT_MS, DEFAULT_QUEUE_THRESHOLD, SubscriberPressure,
};
mod messages;
mod routes;
mod rules;
pub use rules::{
    RuleDefinition,
    webhooks::{Dispatch, Outcome, WebhookTarget},
};
mod shared;
mod wills;
mod writes;
pub use access::{Login, Proof};
pub use messages::Publication;
use messages::Retained;
use mqtt_auth::{Action, Policy, covers};
pub use mqtt_storage::AlarmArchive;
use mqtt_storage::{Batch, Snapshot, Store};
use prost::{Message, bytes::Bytes};
pub use shared::valid_filter;
use shared::{Fanout, is_shared, target};
use std::{
    collections::{BTreeMap, HashMap, HashSet, VecDeque},
    path::Path,
    sync::{Arc, atomic::Ordering},
    time::{SystemTime, UNIX_EPOCH},
};
use tokio::sync::{RwLock, mpsc, watch};
pub use wills::Will;
use wills::WillRecord;

// Opaque change markers are concurrency checks, never authorization tokens.
fn new_version() -> Result<u128> {
    let mut bytes = [0; 16];
    getrandom::fill(&mut bytes).map_err(|_| anyhow::anyhow!("MQTT version unavailable"))?;
    Ok(u128::from_be_bytes(bytes))
}

const MAX_SUBSCRIPTIONS: usize = 128;
const SUBSCRIPTION_ID_RANGE: std::ops::RangeInclusive<u32> = 1..=268_435_455;
/// Absolute bound for admission, recovery and the broker's connection quota.
pub const MAX_SESSIONS: usize = 10_000;
const BASE_SESSION_LIMIT: usize = 1024;
/// Portable MQTT client identifiers use at most 23 ASCII letters or digits.
pub const ASSIGNED_ID_LEN: usize = 23;
const QUEUE_SIZE: usize = 32;
// Persisted format limit, including any forwarded property prefix.
const MAX_INLINE_BODY: usize = 64;
/// Bound a multi-packet stream write, including all headers and properties.
/// Allow a full window of 512-byte payloads with up to 64 bytes of
/// framing each. Longer topics or properties simply split the write.
pub const MAX_BURST_BYTES: usize = 18 * 1024;

// Internal snapshot schema. Field numbers are persisted on disk.
#[derive(Clone, PartialEq, Message)]
pub struct Delivery {
    #[prost(string, tag = "1")]
    pub topic: String,
    #[prost(bytes = "bytes", tag = "2")]
    // An immutable body. Legacy records have a zero-length property prefix.
    body: Bytes,
    #[prost(uint32, tag = "3")]
    packet_id: u32,
    #[prost(bool, tag = "4")]
    pub sent: bool,
    #[prost(uint64, optional, tag = "5")]
    expires_ms: Option<u64>,
    #[prost(bool, tag = "6")]
    pub retain: bool,
    #[prost(bool, tag = "7")]
    pub qos2: bool,
    // Empty for a regular subscription. Each shared copy has a distinct key.
    #[prost(string, tag = "8")]
    shared_filter: String,
    // Preserve the incoming RETAIN flag if a different member takes over.
    #[prost(bool, tag = "9")]
    shared_retain: bool,
    // Capture matches when the delivery is created, including repeated identifiers.
    #[prost(uint32, repeated, tag = "10")]
    pub subscription_ids: Vec<u32>,
    #[prost(uint32, tag = "11")]
    forwarded_properties_len: u32,
    // Set once at direct admission. Never infer the on-disk location from
    // length on recovery: older brokers stored even tiny bodies separately.
    #[prost(bool, tag = "12")]
    inline: bool,
}

impl Delivery {
    fn can_inline(&self) -> bool {
        self.sent
            && !self.qos2
            && self.shared_filter.is_empty()
            && self.expires_ms.is_none()
            && (1..=MAX_INLINE_BODY).contains(&self.body.len())
    }

    pub fn properties(&self) -> mqtt_protocol::PublishProperties<'_> {
        mqtt_protocol::PublishProperties {
            expiry: self.remaining(),
            topic_alias: None,
            subscription_ids: &self.subscription_ids,
            forwarded_properties: self.forwarded_properties(),
        }
    }

    pub fn forwarded_properties(&self) -> &[u8] {
        &self.body[..self.forwarded_properties_len as usize]
    }

    pub fn payload(&self) -> &[u8] {
        &self.body[self.forwarded_properties_len as usize..]
    }

    pub fn remaining(&self) -> Option<u32> {
        self.expires_ms.map(|deadline| {
            deadline
                .saturating_sub(now_ms())
                .div_ceil(1000)
                .min(u32::MAX.into()) as u32
        })
    }

    fn expired(&self, now: u64) -> bool {
        !self.sent && self.expires_ms.is_some_and(|end| end <= now)
    }

    pub fn id(&self) -> Option<u16> {
        (self.packet_id != 0).then_some(self.packet_id as u16)
    }
}

#[derive(Clone, Copy, PartialEq, Message)]
pub struct Subscription {
    #[prost(uint32, tag = "1")]
    pub qos: u32,
    #[prost(bool, tag = "2")]
    pub no_local: bool,
    #[prost(bool, tag = "3")]
    pub retain_as_published: bool,
    #[prost(uint32, optional, tag = "4")]
    pub identifier: Option<u32>,
}

#[derive(Clone, PartialEq, Message)]
struct Session {
    #[prost(map = "string, message", tag = "1")]
    filters: HashMap<String, Subscription>,
    #[prost(uint32, tag = "2")]
    ttl: u32,
    #[prost(uint64, optional, tag = "3")]
    deadline: Option<u64>,
    #[prost(message, repeated, tag = "4")]
    queue: Vec<Delivery>,
    #[prost(uint32, tag = "5")]
    next_id: u32,
    #[prost(string, tag = "6")]
    owner: String,
    // Inbound QoS 2 messages already routed, awaiting PUBREL.
    #[prost(uint32, repeated, tag = "7")]
    incoming: Vec<u32>,
    // Outbound payloads have been accepted. Only retransmit PUBREL, in order.
    #[prost(uint32, repeated, tag = "8")]
    releases: Vec<u32>,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl Session {
    fn offline(&mut self, now: u64) {
        self.deadline = (self.ttl != u32::MAX).then(|| now + u64::from(self.ttl) * 1000);
    }

    fn expired(&self, now: u64) -> bool {
        self.deadline.is_some_and(|end| end <= now)
    }

    fn queue_full(&self) -> bool {
        self.queue.len() + self.releases.len() >= QUEUE_SIZE
    }

    fn enqueue(&mut self, message: &mut Delivery) {
        loop {
            self.next_id = self.next_id % 65535 + 1;
            if !self.releases.contains(&self.next_id)
                && !self.queue.iter().any(|m| m.packet_id == self.next_id)
            {
                break;
            }
        }
        message.packet_id = self.next_id;
        self.queue.push(message.clone());
    }

    fn validate(&self, id: &str) -> Result<()> {
        ensure!(
            !id.is_empty()
                && id.len() <= 128
                && self.ttl != 0
                && self.next_id <= u16::MAX.into()
                && self.queue.len() + self.releases.len() <= QUEUE_SIZE
                && self.filters.iter().all(|(key, s)| s.qos <= 2
                    && s.identifier
                        .is_none_or(|n| SUBSCRIPTION_ID_RANGE.contains(&n))
                    && valid_filter(key)
                    && !(s.no_local && is_shared(key)))
                && self.filters.len() <= MAX_SUBSCRIPTIONS,
            "invalid persisted MQTT session"
        );
        ensure!(
            self.incoming.len() <= QUEUE_SIZE
                && self.incoming.iter().enumerate().all(|(i, id)| {
                    (1..=u16::MAX.into()).contains(id) && !self.incoming[..i].contains(id)
                }),
            "invalid incoming MQTT packet identifiers"
        );
        for (index, id) in self.releases.iter().enumerate() {
            ensure!(
                (1..=u16::MAX.into()).contains(id)
                    && !self.releases[..index].contains(id)
                    && !self.queue.iter().any(|m| m.packet_id == *id),
                "invalid pending PUBREL identifier"
            );
        }
        for (index, message) in self.queue.iter().enumerate() {
            ensure!(
                !message.inline || (index == 0 && message.can_inline()),
                "invalid inline MQTT payload"
            );
            ensure!(
                message.subscription_ids.len() <= MAX_SUBSCRIPTIONS
                    && (message.shared_filter.is_empty() || message.subscription_ids.len() <= 1)
                    && message
                        .subscription_ids
                        .iter()
                        .all(|n| SUBSCRIPTION_ID_RANGE.contains(n)),
                "invalid persisted MQTT subscription identifiers"
            );
            ensure!(
                (message.shared_filter.is_empty()
                    || (is_shared(&message.shared_filter)
                        && target(&message.shared_filter)
                            .is_some_and(|f| covers(f, &message.topic))))
                    && (1..=u16::MAX.into()).contains(&message.packet_id)
                    && !self.queue[..index]
                        .iter()
                        .any(|m| m.packet_id == message.packet_id),
                "invalid or duplicate MQTT packet identifier"
            );
        }
        Ok(())
    }

    fn stage_connection(batch: &mut Batch, id: &str, old: Option<&Self>, new: &Self) {
        // A permanent session has no offline deadline. Switching the socket
        // alone does not change its durable state. Will changes are staged separately.
        if new.ttl == u32::MAX && old == Some(new) {
            return;
        }
        Self::stage(batch, id, old, Some(new));
    }

    // Only external bodies own a separate key. Packet ID reuse can change
    // the storage location even when the payload itself hasn't changed.
    fn stage(batch: &mut Batch, id: &str, old: Option<&Self>, new: Option<&Self>) {
        let old = old.filter(|s| s.ttl > 0);
        let new = new.filter(|s| s.ttl > 0);
        if old.is_none() && new.is_none() {
            return;
        }
        let before = old.map_or(&[][..], |s| s.queue.as_slice());
        let after = new.map_or(&[][..], |s| s.queue.as_slice());
        for message in before.iter().filter(|m| !m.inline) {
            if !after
                .iter()
                .any(|m| !m.inline && m.packet_id == message.packet_id)
            {
                batch.payload(id, message.packet_id, None);
            }
        }
        let metadata = new.map(|s| {
            if s.filters.values().any(|sub| sub.identifier.is_some())
                || s.queue.iter().any(|m| !m.subscription_ids.is_empty())
            {
                batch.subscription_identifiers();
            }
            if s.filters.keys().any(|key| is_shared(key))
                || s.queue.iter().any(|m| !m.shared_filter.is_empty())
            {
                batch.shared_features();
            }
            if !s.incoming.is_empty()
                || !s.releases.is_empty()
                || s.queue.iter().any(|m| m.qos2)
                || s.filters.values().any(|sub| sub.qos == 2)
            {
                batch.qos2_features();
            }
            let mut header = s.clone();
            for message in &mut header.queue {
                if message.inline {
                    messages::mark_properties(batch, message.forwarded_properties());
                    continue;
                }
                // An ACK and a new enqueue may share a commit. After packet
                // number wraparound the same ID can then name a new body.
                let previous = before
                    .iter()
                    .find(|m| !m.inline && m.packet_id == message.packet_id);
                if !previous.is_some_and(|m| {
                    m.forwarded_properties_len == message.forwarded_properties_len
                        && m.body == message.body
                }) {
                    messages::mark_properties(batch, message.forwarded_properties());
                    if previous.is_some() {
                        batch.payload(id, message.packet_id, Some(&message.body));
                    } else {
                        batch.new_payload(id, message.packet_id, &message.body);
                    }
                }
                message.body = Bytes::new();
            }
            header.encode_to_vec()
        });
        batch.session(id, metadata);
    }
}

/// Convert inline Protobuf snapshots only after validating every source session.
/// The normal broker build does not compile the SQLite reader.
#[cfg(feature = "sqlite-import")]
pub async fn import_sessions(
    root: &Path,
    records: Vec<(String, Vec<u8>)>,
    last_active: Option<u64>,
) -> Result<()> {
    ensure!(records.len() <= MAX_SESSIONS, "too many SQLite sessions");
    let mut batch = Batch::default();
    let mut seen = std::collections::HashSet::new();
    for (id, bytes) in records {
        let session = Session::decode(&bytes[..])?;
        ensure!(session.owner.is_empty(), "unexpected legacy session owner");
        session.validate(&id)?;
        ensure!(
            session
                .queue
                .iter()
                .all(|m| !m.inline && m.forwarded_properties_len == 0),
            "unexpected message properties or inline marker in legacy SQLite session"
        );
        Session::stage(&mut batch, &id, None, Some(&session));
        ensure!(seen.insert(id), "duplicate SQLite session");
    }
    Store::initialize(root, batch, last_active.unwrap_or_else(now_ms)).await
}

// Broker recovery and legacy import must reject the same malformed records.
fn decode_snapshot(mut snapshot: Snapshot) -> Result<Vec<(String, Session)>> {
    ensure!(
        snapshot.sessions.len() <= MAX_SESSIONS,
        "too many persisted MQTT sessions"
    );
    let mut sessions = Vec::with_capacity(snapshot.sessions.len());
    for (id, bytes) in snapshot.sessions {
        let mut session = Session::decode(&bytes[..])?;
        session.validate(&id)?;
        // Every snapshot written before named accounts belonged to local.
        if session.owner.is_empty() {
            session.owner = mqtt_auth::LOCAL.into();
        }
        for message in &mut session.queue {
            if !message.inline {
                ensure!(message.body.is_empty(), "unexpected inline MQTT payload");
                message.body = snapshot
                    .payloads
                    .remove(&(id.clone(), message.packet_id))
                    .ok_or_else(|| anyhow::anyhow!("missing MQTT payload"))?;
            }
            ensure!(
                messages::valid_body(&message.body, message.forwarded_properties_len),
                "invalid queued MQTT message or forwarded properties"
            );
        }
        sessions.push((id, session));
    }
    ensure!(snapshot.payloads.is_empty(), "orphaned MQTT payload");
    Ok(sessions)
}

#[cfg(feature = "rocksdb-import")]
pub async fn import_rocksdb_snapshot(root: &Path, snapshot: Snapshot) -> Result<()> {
    let last_active = snapshot
        .last_active_ms
        .ok_or_else(|| anyhow::anyhow!("missing MQTT broker clock"))?;
    let mut batch = Batch::default();
    for (id, session) in decode_snapshot(snapshot)? {
        ensure!(
            session.owner == mqtt_auth::LOCAL,
            "unexpected legacy session owner"
        );
        ensure!(
            session.queue.iter().all(|m| !m.inline),
            "unexpected inline marker in legacy RocksDB session"
        );
        Session::stage(&mut batch, &id, None, Some(&session));
    }
    Store::initialize(root, batch, last_active).await
}

type PacketLimit = Box<dyn Fn(&Delivery, bool) -> bool + Send + Sync>;

struct Online {
    acks: DownlinkAcks,
    connection: Connection,
    connected_at_ms: u64,
    connection_id: String,
    // Keep the 32-slot channel bounded without allocating a full Delivery
    // per slot for every idle connection.
    sender: mpsc::Sender<Box<Delivery>>,
    fits: PacketLimit,
}

struct Peer {
    subscription_version: u128,
    certificate: Option<String>,
    revoke: Option<watch::Sender<Option<u8>>>,
    session: Session,
    online: Option<Online>,
}

#[derive(Clone, Copy, Default)]
pub struct Metrics {
    pub storage: Option<mqtt_storage::Stats>,
    pub pending_deliveries: u32,
    pub connections: u32,
    pub subscriptions: u32,
    pub shared_subscriptions: u32,
    pub shared_consumers: u32,
    pub published: u64,
    pub delivered: u64,
    pub dropped: u64,
    pub retained_messages: u32,
    pub pending_wills: u32,
}

#[derive(Default)]
struct State {
    // A scheduling hint only. Never persisted or used for admission.
    publisher_widths: [usize; 2],
    connection_limit: usize,
    #[cfg(test)]
    commit_count: usize,
    #[cfg(test)]
    fail_commit: bool,
    rules: rules::Engine,
    peers: HashMap<String, Peer>,
    routes: routes::Routes,
    // Earliest possible session or retained expiry. An earlier stale bound after
    // a resume, overwrite or deletion only causes one extra scan.
    next_purge_ms: Option<u64>,
    retained: BTreeMap<String, Retained>,
    wills: HashMap<String, WillRecord>,
    totals: Metrics,
    store: Option<Store>,
}

impl State {
    fn session_limit(&self) -> usize {
        self.connection_limit.max(BASE_SESSION_LIMIT)
    }

    // Called under the admission lock, held until the new peer is inserted.
    fn fresh_client_id(&self, policy: &Policy) -> Option<String> {
        const ALPHABET: &[u8; 32] = b"abcdefghijklmnopqrstuvwxyz234567";
        for _ in 0..8 {
            let mut bytes = [0; ASSIGNED_ID_LEN];
            getrandom::fill(&mut bytes).ok()?;
            let id: String = bytes
                .into_iter()
                .map(|b| ALPHABET[usize::from(b & 31)] as char)
                .collect();
            if !self.peers.contains_key(&id) && !self.wills.contains_key(&id) && !policy.banned(&id)
            {
                return Some(id);
            }
        }
        None
    }

    async fn commit(&mut self, changes: Batch) -> Result<()> {
        #[cfg(test)]
        if !changes.is_empty() {
            self.commit_count += 1;
            ensure!(!self.fail_commit, "simulated commit failure");
        }
        if !changes.is_empty()
            && let Some(store) = &mut self.store
        {
            store.commit(changes, now_ms()).await?;
        }
        Ok(())
    }

    fn remove_peer(&mut self, id: &str) {
        if let Some(peer) = self.peers.remove(id) {
            self.routes.forget(id, &peer.session);
        }
    }

    fn track_expiry(&mut self, deadline: Option<u64>) {
        if let Some(end) = deadline {
            self.next_purge_ms = Some(self.next_purge_ms.map_or(end, |old| old.min(end)));
        }
    }

    async fn purge(&mut self, policy: &Policy, now: u64) -> Result<()> {
        if self.next_purge_ms.is_none_or(|end| end > now) {
            return Ok(());
        }
        let mut expired = Batch::default();
        let mut fanout = Fanout::default();
        for (id, peer) in &self.peers {
            if peer.session.expired(now) {
                Session::stage(&mut expired, id, Some(&peer.session), None);
                fanout.handoff(self, policy, id, &peer.session, now);
            }
        }
        for (topic, value) in &self.retained {
            if value.expired(now) {
                expired.retained(topic, None);
            }
        }
        if !expired.is_empty() {
            fanout.stage(self, &mut expired);
            self.commit(expired).await?;
            fanout.apply(self);
            self.retained.retain(|_, value| !value.expired(now));
            self.peers.retain(|id, peer| {
                if peer.session.expired(now) {
                    self.routes.forget(id, &peer.session);
                    return false;
                }
                true
            });
        }
        // Advance only after commit. A failed purge must remain due for retry.
        self.next_purge_ms = self
            .peers
            .values()
            .filter_map(|peer| peer.session.deadline)
            .chain(self.retained.values().filter_map(|value| value.expires_ms))
            .min();
        Ok(())
    }

    async fn replace(&mut self, id: &str, session: Session) -> Result<()> {
        let mut batch = Batch::default();
        Session::stage(
            &mut batch,
            id,
            Some(&self.peers[id].session),
            Some(&session),
        );
        self.commit(batch).await?;
        if let Some(peer) = self.peers.get_mut(id) {
            peer.session = session;
        }
        Ok(())
    }
}

#[derive(Clone)]
#[cfg_attr(test, derive(Default))]
pub struct Router {
    // Acquire policy before state. A delivery holds a read permit through
    // the socket write, so a policy update cannot race the last check.
    policy: Arc<RwLock<Policy>>,
    state: Arc<writes::SharedState>,
}

pub enum Decision {
    Allowed,
    Denied,
    Rejected,
}

pub enum PublishResult {
    RateLimited,
    Accepted,
    Denied,
    Rejected,
    IdentifierInUse,
    InvalidPayload,
}

pub enum Admission {
    Connected(Registration),
    DuplicateId,
    Capacity,
    CannotResume,
    InvalidCredentials,
    AuthenticationDenied,
    Forbidden,
    Banned,
    Busy,
}

// A group can finish after its caller was cancelled. Until register()
// returns, this guard owns cleanup of a connection published by the group.
struct AdmissionReply(Admission);

impl AdmissionReply {
    fn take(&mut self) -> Admission {
        std::mem::replace(&mut self.0, Admission::Busy)
    }
}

impl Drop for AdmissionReply {
    fn drop(&mut self) {
        if let Admission::Connected(client) = self.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            runtime.spawn(async move {
                if let Err(error) = client.disconnect().await {
                    eprintln!("MQTT cancelled admission cleanup failed: {error:#}");
                }
            });
        }
    }
}

pub struct Registration {
    pub acks: DownlinkAcks,
    router: Router,
    id: String,
    assigned: bool,
    pub present: bool,
    persistent: bool,
    pub revoked: watch::Receiver<Option<u8>>,
    username: Box<str>,
    pub disconnect_expiry: Option<u32>,
    pub normal_disconnect: bool,
    pub inbox: mpsc::Receiver<Box<Delivery>>,
    pub releases: Box<[u16]>,
}

// A fresh session and a resume use the same channels, queue replay and
// connection identity. Neither becomes visible before its commit succeeds.
struct Incoming {
    connection: Connection,
    certificate: Option<String>,
    fits: PacketLimit,
}

impl Incoming {
    fn attach(
        self,
        router: &Router,
        id: String,
        assigned: bool,
        present: bool,
        session: Session,
    ) -> Result<(Peer, Registration)> {
        let now = now_ms();
        let username = session.owner.clone().into_boxed_str();
        let persistent = session.ttl > 0;
        let acks = DownlinkAcks::default();
        let releases = session.releases.iter().map(|id| *id as u16).collect();
        let (send, inbox) = mpsc::channel(QUEUE_SIZE);
        let (revoke, revoked) = watch::channel(None);
        let subscription_version = new_version()?;
        let mut nonce = [0u8; 16];
        getrandom::fill(&mut nonce).map_err(|_| anyhow::anyhow!("connection id unavailable"))?;
        let connection_id = format!("{:032x}", u128::from_be_bytes(nonce));
        for message in &session.queue {
            send.try_send(Box::new(message.clone()))
                .map_err(|_| anyhow::anyhow!("session queue overflow"))?;
        }
        let peer = Peer {
            subscription_version,
            session,
            online: Some(Online {
                acks: acks.clone(),
                connection: self.connection,
                connected_at_ms: now,
                connection_id,
                sender: send,
                fits: self.fits,
            }),
            revoke: Some(revoke),
            certificate: self.certificate,
        };
        Ok((
            peer,
            Registration {
                acks,
                router: router.clone(),
                id,
                assigned,
                present,
                persistent,
                disconnect_expiry: None,
                normal_disconnect: false,
                username,
                revoked,
                releases,
                inbox,
            },
        ))
    }
}

impl Router {
    pub async fn alarm_archive(&self) -> Option<AlarmArchive> {
        self.state
            .lock()
            .await
            .store
            .as_ref()
            .map(Store::alarm_archive)
    }

    pub async fn open(dir: &Path) -> Result<Self> {
        Self::open_with_connection_limit(dir, BASE_SESSION_LIMIT).await
    }

    /// The configured connection count expands admission only. Recovery uses
    /// the hard bound so lowering a quota never strands existing sessions.
    pub async fn open_with_connection_limit(dir: &Path, connection_limit: usize) -> Result<Self> {
        ensure!(
            (1..=MAX_SESSIONS).contains(&connection_limit),
            "invalid MQTT connection limit"
        );
        let (mut store, mut snapshot) = Store::open(dir).await?;
        let policy = snapshot
            .auth
            .as_deref()
            .map(Policy::decode)
            .transpose()?
            .unwrap_or_default();
        let mut state = State {
            connection_limit,
            next_purge_ms: Some(0), // rebuild the bound from the complete snapshot
            rules: rules::Engine::load(
                snapshot.rules.take(),
                std::mem::take(&mut snapshot.webhooks),
            )?,
            ..Default::default()
        };
        state.restore_retained(std::mem::take(&mut snapshot.retained))?;
        let mut updates = Batch::default();
        let now = now_ms();
        let last_active = snapshot.last_active_ms.unwrap_or(now).min(now);
        let wills = std::mem::take(&mut snapshot.wills);
        for (id, mut session) in decode_snapshot(snapshot)? {
            ensure!(policy.known(&session.owner), "invalid MQTT session owner");
            if session.deadline.is_none() && session.ttl != u32::MAX {
                session.offline(last_active);
                Session::stage(&mut updates, &id, Some(&session), Some(&session));
            }
            for key in session.filters.keys() {
                state.routes.add(&id, key);
            }
            state.peers.insert(
                id,
                Peer {
                    subscription_version: new_version()?,
                    session,
                    online: None,
                    revoke: None,
                    certificate: None,
                },
            );
        }
        state.restore_wills(wills, last_active, &policy, &mut updates)?;
        store.commit(updates, now).await?;
        state.store = Some(store);
        state.purge(&policy, now).await?;
        state.fire_due(&policy, now).await?;
        Ok(Self {
            state: Arc::new(writes::SharedState::new(state)),
            policy: Arc::new(RwLock::new(policy)),
        })
    }

    /// Limit the uncertainty of a forced shutdown without rewriting active sessions.
    pub async fn checkpoint(&self) -> Result<()> {
        let policy = self.policy.read().await;
        let mut state = self.state.lock().await;
        let now = now_ms();
        state.purge(&policy, now).await?;
        state.fire_due(&policy, now).await?;
        let mut dirty = Batch::default();
        let mut active = state.wills.values().any(|record| record.due.is_none());
        let mut trimmed = Vec::new();
        for (id, peer) in &state.peers {
            if peer.online.is_some() {
                active |= peer.session.ttl > 0 && peer.session.ttl != u32::MAX;
            } else if peer.session.queue.iter().any(|m| m.expired(now)) {
                let mut session = peer.session.clone();
                session.queue.retain(|m| !m.expired(now));
                Session::stage(&mut dirty, id, Some(&peer.session), Some(&session));
                trimmed.push((id.clone(), session));
            }
        }
        if (active || !dirty.is_empty())
            && let Some(store) = &mut state.store
        {
            store.commit(dirty, now).await?;
        }
        for (id, session) in trimmed {
            if let Some(peer) = state.peers.get_mut(&id) {
                peer.session = session;
            }
        }
        let store = state.store.as_mut().and_then(Store::prepare_maintenance);
        drop(state);
        drop(policy);
        if let Some(store) = store {
            store.maintain().await?;
        }
        Ok(())
    }

    pub async fn register(
        &self,
        login: Login,
        id: String,
        clean: bool,
        ttl: u32,
        will: Option<Will>,
        fits: impl Fn(&Delivery, bool) -> bool + Send + Sync + 'static,
    ) -> Result<Admission> {
        let auth = match self
            .authenticate(&login.username, login.proof, login.certificate.as_deref())
            .await
        {
            Ok(policy) => policy,
            Err(reason) => return Ok(reason),
        };
        if auth.banned(&id) {
            return Ok(Admission::Banned);
        }
        if let Some(will) = &will {
            ensure!(
                will.publication.validate_body().is_ok(),
                "invalid MQTT Will properties"
            );
        }
        let armed = will.map(|will| WillRecord {
            will,
            owner: login.username.clone(),
            certificate: login.certificate.clone(),
            due: None,
        });
        let incoming = Incoming {
            connection: login.connection,
            certificate: login.certificate,
            fits: Box::new(fits),
        };
        let assigned = id.is_empty();
        let incoming = if !assigned && ttl > 0 && armed.is_none() {
            use std::ops::ControlFlow::{Break, Continue};
            let result = self
                .write_sessions(|state, pending| -> Result<_> {
                    // Leave expiry, ownership checks, existing sessions and Will
                    // transitions to the ordinary serialized admission path.
                    if state.peers.contains_key(&id)
                        || state.wills.contains_key(&id)
                        || state.next_purge_ms.is_some_and(|t| t <= now_ms())
                        || pending.admissions.iter().any(|(key, _)| key == &id)
                    {
                        return Ok(Continue(incoming));
                    }
                    if state.peers.len() + pending.admissions.len() >= state.session_limit() {
                        return Ok(Break(AdmissionReply(Admission::Capacity)));
                    }
                    let session = Session {
                        ttl,
                        owner: login.username.clone(),
                        ..Default::default()
                    };
                    let (peer, registration) =
                        incoming.attach(self, id.clone(), false, false, session)?;
                    pending.admissions.push((id.clone(), peer));
                    Ok(Break(AdmissionReply(Admission::Connected(registration))))
                })
                .await??;
            match result {
                Break(mut reply) => return Ok(reply.take()),
                Continue(incoming) => incoming,
            }
        } else {
            incoming
        };
        let mut state = self.state.lock().await;
        let id = if assigned {
            let Some(fresh) = state.fresh_client_id(&auth) else {
                return Ok(Admission::Busy);
            };
            fresh
        } else {
            id
        };
        if armed.as_ref().is_some_and(|w| !w.authorized(&auth, &id)) {
            return Ok(Admission::Forbidden);
        }
        let now = now_ms();
        state.purge(&auth, now).await?;
        let old = state.peers.get(&id);
        if old.is_some_and(|p| p.session.owner != login.username) {
            return Ok(Admission::Forbidden);
        }
        if old.is_some_and(|p| p.online.is_some()) {
            return Ok(Admission::DuplicateId);
        }
        let session_limit = state.session_limit();
        if old.is_none() && state.peers.len() >= session_limit {
            return Ok(Admission::Capacity);
        }
        if armed.is_some() && !state.wills.contains_key(&id) && state.wills.len() >= session_limit {
            return Ok(Admission::Capacity);
        }
        let present = !clean && old.is_some();
        // A rejected resume must not cancel the previous Will. A successful
        // Clean Start ends the old session and publishes its pending Will.
        if state
            .wills
            .get(&id)
            .is_some_and(|w| !present || w.due.is_some_and(|t| t <= now))
            && !state.fire_will(&auth, &id, !present).await?
        {
            return Ok(Admission::Busy);
        }
        let old = state.peers.get(&id);
        let mut session = old
            .filter(|_| present)
            .map(|p| p.session.clone())
            .unwrap_or_default();
        let now = now_ms();
        session.owner = login.username.clone();
        session.queue.retain(|m| !m.expired(now));
        if session
            .queue
            .iter()
            .any(|m| m.sent && !auth.allows(&session.owner, Action::Sub, &m.topic))
        {
            return Ok(Admission::Forbidden);
        }
        // An offline shared job already belongs to exactly one queue. Reject
        // a smaller packet limit before the writer can discard that job.
        if session
            .queue
            .iter()
            .any(|m| (m.sent || !m.shared_filter.is_empty()) && !(incoming.fits)(m, true))
        {
            return Ok(Admission::CannotResume);
        }
        session.ttl = ttl;
        session.deadline = None;
        let mut batch = Batch::default();
        Session::stage_connection(&mut batch, &id, old.map(|peer| &peer.session), &session);
        if let Some(record) = &armed {
            if record.will.publication.qos == 2 {
                batch.qos2_features();
            }
            messages::mark_properties(&mut batch, &record.will.publication.forwarded_properties);
        }
        if armed.is_some() || state.wills.contains_key(&id) {
            batch.will(&id, armed.as_ref().map(Message::encode_to_vec));
        }
        let mut fanout = Fanout::default();
        if !present && let Some(peer) = old {
            fanout.handoff(&state, &auth, &id, &peer.session, now);
            fanout.stage(&state, &mut batch);
        }
        let (peer, registration) = incoming.attach(self, id.clone(), assigned, present, session)?;
        state.commit(batch).await?;
        fanout.apply(&mut state);
        if let Some(record) = armed {
            state.wills.insert(id.clone(), record);
        } else {
            state.wills.remove(&id);
        }
        if !present {
            state.remove_peer(&id);
        }
        state.peers.insert(id, peer);
        Ok(Admission::Connected(registration))
    }

    pub async fn metrics(&self) -> Metrics {
        let state = self.state.lock().await;
        let now = now_ms();
        let mut groups = HashSet::new();
        let mut consumers = 0;
        let mut subscriptions = 0;
        let mut pending_deliveries = 0;
        for peer in state.peers.values().filter(|p| !p.session.expired(now)) {
            if peer.session.ttl > 0 {
                pending_deliveries +=
                    (peer.session.queue.len() + peer.session.releases.len()) as u32;
            }
            subscriptions += peer.session.filters.len() as u32;
            let mut member = false;
            for key in peer.session.filters.keys().filter(|k| is_shared(k)) {
                groups.insert(key);
                member = true;
            }
            if member && peer.online.is_some() {
                consumers += 1;
            }
        }
        Metrics {
            storage: state.store.as_ref().map(Store::stats),
            pending_deliveries,
            connections: state.peers.values().filter(|p| p.online.is_some()).count() as u32,
            subscriptions,
            shared_subscriptions: groups.len() as u32,
            shared_consumers: consumers,
            retained_messages: state.retained.values().filter(|m| !m.expired(now)).count() as u32,
            pending_wills: state.wills.values().filter(|w| w.due.is_some()).count() as u32,
            delivered: self.state.delivered.load(Ordering::Relaxed),
            ..state.totals
        }
    }
}

impl Registration {
    pub fn assigned_client_id(&self) -> Option<&str> {
        self.assigned.then_some(self.id.as_str())
    }

    pub async fn disconnect(self) -> Result<()> {
        let policy = self.router.policy.read().await;
        let mut state = self.router.state.lock().await;
        let Some(peer) = state.peers.get_mut(&self.id) else {
            return Ok(());
        };
        // A failed admission may have been retried with the same client ID
        // before its cleanup task ran. Never disconnect a different socket.
        if !peer
            .revoke
            .as_ref()
            .is_some_and(|sender| self.revoked.same_channel(&sender.subscribe()))
        {
            return Ok(());
        }
        peer.subscription_changed();
        peer.online = None;
        peer.revoke = None;
        peer.certificate = None;
        let mut session = peer.session.clone();
        if session.ttl > 0
            && self.revoked.borrow().is_none()
            && let Some(ttl) = self.disconnect_expiry
        {
            session.ttl = ttl;
        }
        let now = now_ms();
        session.offline(now);
        let mut batch = Batch::default();
        Session::stage_connection(&mut batch, &self.id, Some(&peer.session), &session);
        let mut pending = state.wills.get(&self.id).cloned();
        if pending.is_some() {
            if self.normal_disconnect {
                pending = None;
            } else if let Some(record) = &mut pending {
                record.schedule(now, session.ttl);
            }
            batch.will(&self.id, pending.as_ref().map(Message::encode_to_vec));
        }
        let mut fanout = Fanout::default();
        if session.ttl == 0 {
            fanout.handoff(&state, &policy, &self.id, &session, now);
            fanout.stage(&state, &mut batch);
        }
        state.commit(batch).await?;
        fanout.apply(&mut state);
        if session.ttl == 0 {
            state.remove_peer(&self.id);
        } else {
            state.track_expiry(session.deadline);
            if let Some(peer) = state.peers.get_mut(&self.id) {
                peer.session = session;
            }
        }
        if let Some(record) = pending {
            let immediate = record.due.is_some_and(|t| t <= now);
            state.wills.insert(self.id.clone(), record);
            if immediate {
                state.fire_will(&policy, &self.id, false).await?;
            }
        } else {
            state.wills.remove(&self.id);
        }
        Ok(())
    }

    pub async fn subscribe(
        &self,
        topic: String,
        options: Subscription,
        handling: u8,
    ) -> Result<Decision> {
        let policy = self.router.policy.read().await;
        if self.persistent && !options.retain_as_published {
            let decision = self
                .router
                .write_sessions(|state, pending| {
                    let peer = &state.peers[&self.id];
                    // A first subscription with no retained replay can become
                    // visible at commit, after all publications in this group.
                    if !state.retained.is_empty()
                        || !peer.session.filters.is_empty()
                        || pending.fanout.sessions.contains_key(&self.id)
                    {
                        return None;
                    }
                    if let Err(reason) =
                        state.check_subscription(&policy, &self.id, &topic, options)
                    {
                        return Some(reason);
                    }
                    pending
                        .session(state, &self.id)
                        .filters
                        .insert(topic.clone(), options);
                    pending.subscriptions.push((self.id.clone(), topic.clone()));
                    Some(Decision::Allowed)
                })
                .await?;
            if let Some(decision) = decision {
                return Ok(decision);
            }
        }
        let mut state = self.router.state.lock().await;
        state
            .subscribe(&policy, &self.id, topic, options, handling)
            .await
    }

    pub async fn unsubscribe(&self, topic: &str) -> Result<Decision> {
        let policy = self.router.policy.read().await;
        let mut state = self.router.state.lock().await;
        state.unsubscribe(&policy, &self.id, topic).await
    }

    pub async fn incoming_in_use(&self, id: u16) -> bool {
        self.router.state.lock().await.peers[&self.id]
            .session
            .incoming
            .contains(&u32::from(id))
    }

    pub async fn finish_incoming(&self, id: u16) -> Result<bool> {
        let mut state = self.router.state.lock().await;
        let mut session = state.peers[&self.id].session.clone();
        let Some(index) = session.incoming.iter().position(|n| *n == u32::from(id)) else {
            return Ok(false);
        };
        session.incoming.swap_remove(index);
        state.replace(&self.id, session).await?;
        Ok(true)
    }

    pub async fn publish(
        &self,
        publication: Publication,
        id: Option<u16>,
    ) -> Result<PublishResult> {
        self.publish_if(publication, id, |_| true).await
    }

    fn check_publish(
        &self,
        state: &mut State,
        policy: &Policy,
        publication: &Publication,
        id: Option<u16>,
        validation: Result<(), u8>,
        admit: impl FnOnce(&str) -> bool,
    ) -> Result<std::ops::ControlFlow<PublishResult, messages::Origin>> {
        use std::ops::ControlFlow::{Break, Continue};
        let incoming = &state.peers[&self.id].session.incoming;
        if id.is_some_and(|id| incoming.contains(&u32::from(id))) {
            // Ownership was already accepted. Never route the payload again.
            return Ok(Break(if publication.qos == 2 {
                PublishResult::Accepted
            } else {
                PublishResult::IdentifierInUse
            }));
        }
        if !self.authorized(policy, Action::Pub, &publication.topic) {
            return Ok(Break(PublishResult::Denied));
        }
        if let Err(code) = validation {
            ensure!(
                code == mqtt_protocol::PAYLOAD_FORMAT_INVALID,
                "invalid MQTT publication properties"
            );
            return Ok(Break(PublishResult::InvalidPayload));
        }
        let origin = if publication.qos == 2 {
            if incoming.len() >= QUEUE_SIZE {
                return Ok(Break(PublishResult::Rejected));
            }
            messages::Origin::QoS2(
                id.ok_or_else(|| anyhow::anyhow!("missing MQTT packet identifier"))?,
            )
        } else {
            messages::Origin::Publish
        };
        if !admit(&self.username) {
            state.totals.dropped += 1;
            return Ok(Break(PublishResult::RateLimited));
        }
        Ok(Continue(origin))
    }

    fn queue_qos1(
        &self,
        state: &mut State,
        pending: &mut writes::Pending,
        policy: &Policy,
        publication: &Publication,
    ) -> PublishResult {
        if state.queue_publication(policy, &self.id, publication, pending) {
            PublishResult::Accepted
        } else {
            state.totals.dropped += 1;
            PublishResult::Rejected
        }
    }

    // A publisher can outrun ACKs on other TCP connections. Look only at
    // attempted ordinary deliveries which another socket could clear. A
    // shared group can select a different worker and needs no such pause.
    fn blocked_reader(
        &self,
        state: &State,
        pending: &writes::Pending,
        policy: &Policy,
        packets: &[(u16, Publication)],
    ) -> Option<tokio::sync::futures::OwnedNotified> {
        let topic = &packets[0].1.topic;
        if !packets
            .iter()
            .all(|(_, p)| p.topic == *topic && p.expiry.is_none())
            || !self.authorized(policy, Action::Pub, topic)
        {
            return None;
        }
        state.routes.candidates(topic).ordinary().find_map(|id| {
            let peer = state.peers.get(id)?;
            let online = peer.online.as_ref()?;
            let session = pending.fanout.sessions.get(id).unwrap_or(&peer.session);
            (id != self.id
                && session.queue.len() + session.releases.len() + packets.len() > QUEUE_SIZE
                // ACKs cannot clear unsent messages or QoS 2 exchanges.
                && session.queue.iter().filter(|m| !m.sent || m.qos2).count()
                    + session.releases.len()
                    + packets.len()
                    <= QUEUE_SIZE
                && session.filters.iter().any(|(key, sub)| {
                    sub.qos > 0 && !is_shared(key) && mqtt_auth::covers(key, topic)
                })
                && !policy.banned(id)
                && policy.enabled(&session.owner)
                && policy.allows(&session.owner, Action::Sub, topic))
            .then(|| online.acks.wait_for_progress())
        })
    }

    /// Only consume the returned prefix. Stop immediately on rejection, as
    /// MQTT 3.1.1 requires closing instead of acknowledging a rejected packet.
    pub async fn publish_qos1_prefix(
        &self,
        packets: &[(u16, Publication)],
        mut admit: impl FnMut(&str) -> bool,
    ) -> Result<Vec<PublishResult>> {
        use std::ops::ControlFlow::{Break, Continue};
        let count = packets
            .iter()
            .take(usize::from(mqtt_protocol::RECEIVE_MAXIMUM))
            .take_while(|(id, p)| *id != 0 && p.qos == 1 && !p.retain && p.validate_body().is_ok())
            .count();
        if count < 2 {
            return Ok(Vec::new());
        }
        let mut deadline = None;
        loop {
            let mut progress = None;
            let policy = self.router.policy.read().await;
            let result = self
                .router
                .write_sessions_if(
                    |state, pending| {
                        if state.rules.is_empty()
                            && deadline.is_none_or(|t| tokio::time::Instant::now() < t)
                        {
                            progress =
                                self.blocked_reader(state, pending, &policy, &packets[..count]);
                        }
                        progress.is_none()
                    },
                    |state, pending| -> Result<_> {
                        if !state.rules.is_empty() {
                            return Ok(Vec::new());
                        }
                        let mut results = Vec::with_capacity(count);
                        for (id, p) in &packets[..count] {
                            let result = match self.check_publish(
                                state,
                                &policy,
                                p,
                                Some(*id),
                                Ok(()),
                                &mut admit,
                            )? {
                                Break(result) => result,
                                Continue(_) => self.queue_qos1(state, pending, &policy, p),
                            };
                            let stop = !matches!(result, PublishResult::Accepted) || pending.full();
                            results.push(result);
                            if stop {
                                break;
                            }
                        }
                        Ok(results)
                    },
                )
                .await?;
            if let Some(results) = result {
                return results;
            }
            // No reservations or rate charges while waiting. All blocked
            // readers share one budget, even across spurious wakes.
            drop(policy);
            let until = *deadline.get_or_insert_with(|| {
                let budget = if count == QUEUE_SIZE {
                    writes::FULL_ACK_GRACE
                } else {
                    std::time::Duration::from_millis(1)
                };
                tokio::time::Instant::now() + budget
            });
            if let Some(wake) = progress {
                let _ = tokio::time::timeout_at(until, wake).await;
            }
        }
    }

    /// Check the caller's rate budget once, after deduplication and ACL, before
    /// any retained write, shared-group selection or session mutation.
    pub async fn publish_if(
        &self,
        publication: Publication,
        id: Option<u16>,
        admit: impl FnOnce(&str) -> bool,
    ) -> Result<PublishResult> {
        // Check text outside the shared lock. An accepted QoS 2 duplicate
        // must still acknowledge the original message regardless of new bytes.
        let validation = publication.validate_body();
        let policy = self.router.policy.read().await;
        use std::ops::ControlFlow::{Break, Continue};
        let check = |state: &mut State| {
            self.check_publish(state, &policy, &publication, id, validation, admit)
        };

        // Keep the admission callback single-use. If there are rules, run
        // the original transaction including rule/webhook state instead.
        let check = if publication.qos == 1 && !publication.retain {
            let prepared = self
                .router
                .write_sessions(|state, pending| -> Result<_> {
                    if !state.rules.is_empty() {
                        return Ok(Continue(check));
                    }
                    if let Break(result) = check(state)? {
                        return Ok(Break(result));
                    }
                    Ok(Break(self.queue_qos1(
                        state,
                        pending,
                        &policy,
                        &publication,
                    )))
                })
                .await??;
            match prepared {
                Break(result) => return Ok(result),
                Continue(check) => check,
            }
        } else {
            check
        };
        let mut state = self.router.state.lock().await;
        let origin = match check(&mut state)? {
            Break(result) => return Ok(result),
            Continue(origin) => origin,
        };
        let decision = state
            .route(&policy, &self.id, &publication, Batch::default(), origin)
            .await?;
        Ok(match decision {
            Decision::Allowed => PublishResult::Accepted,
            Decision::Denied => PublishResult::Denied,
            Decision::Rejected => {
                state.totals.dropped += 1;
                PublishResult::Rejected
            }
        })
    }

    // Session expiry can change only on DISCONNECT. A transient session
    // needs no durable snapshot for a single queue edit. Taking the state
    // lock still orders it after any pending multi-recipient publication.
    async fn edit_queue<T>(&self, edit: impl FnOnce(&mut Vec<Delivery>) -> T) -> Result<T> {
        if self.persistent {
            self.router
                .write_sessions(|state, pending| edit(&mut pending.session(state, &self.id).queue))
                .await
        } else {
            let mut state = self.router.state.lock().await;
            let peer = state
                .peers
                .get_mut(&self.id)
                .ok_or_else(|| anyhow::anyhow!("missing MQTT session"))?;
            Ok(edit(&mut peer.session.queue))
        }
    }

    /// Persist the attempt before the first write. A crash during the write must replay as DUP.
    async fn mark_sent(&self, id: u16) -> Result<bool> {
        self.edit_queue(|queue| {
            let Some(message) = queue.iter_mut().find(|m| m.id() == Some(id)) else {
                return false;
            };
            message.sent = true;
            true
        })
        .await
    }

    /// Commit the transition before sending PUBREL. The body is removed
    /// atomically with recording the identifier, which remains reserved.
    pub async fn begin_release(&self, id: u16) -> Result<()> {
        let mut state = self.router.state.lock().await;
        let mut session = state.peers[&self.id].session.clone();
        let index = session
            .queue
            .iter()
            .position(|m| m.qos2 && m.sent && m.id() == Some(id))
            .ok_or_else(|| anyhow::anyhow!("no pending QoS 2 delivery"))?;
        let message = session.queue.remove(index);
        session.releases.push(message.packet_id);
        state.replace(&self.id, session).await
    }

    pub async fn finish_release(&self, id: u16) -> Result<()> {
        let mut state = self.router.state.lock().await;
        let mut session = state.peers[&self.id].session.clone();
        session.releases.retain(|packet| *packet != u32::from(id));
        state.replace(&self.id, session).await
    }

    pub async fn complete(&self, id: u16) -> Result<()> {
        self.complete_many(&[id]).await
    }

    /// Offer a freed slot for immediate first delivery. A returned message
    /// already has its attempt recorded, but goes on this socket without DUP.
    pub async fn complete_idle_ack(
        &self,
        id: u16,
        allow_direct: bool,
    ) -> Result<Option<Box<Delivery>>> {
        Ok(self
            .complete_idle_acks(&[id], usize::from(allow_direct))
            .await?
            .pop_front())
    }

    /// Only offer as many packets as the socket can take in its next write.
    /// Zero still lets an idle ACK run share the next enqueue commit.
    pub async fn complete_idle_acks(
        &self,
        ids: &[u16],
        capacity: usize,
    ) -> Result<VecDeque<Box<Delivery>>> {
        if !self.persistent {
            self.complete_many(ids).await?;
            return Ok(VecDeque::new());
        }
        let offer = self
            .router
            .write_sessions(|state, pending| {
                if self.revoked.borrow().is_some() {
                    return None;
                }
                let may_handoff = capacity > 0
                    && pending.published > 0
                    && state.peers[&self.id].session.queue.len() == ids.len();
                let session = pending.session(state, &self.id);
                let before = session.queue.len();
                let last = !ids.is_empty() && before == ids.len() && session.releases.is_empty();
                session
                    .queue
                    .retain(|m| m.id().is_none_or(|id| !ids.contains(&id)));
                if session.queue.len() < before {
                    self.acks.queue_changed();
                }
                let cleared = last && session.queue.is_empty();
                let late =
                    may_handoff && matches!(session.queue.as_slice(), [m] if !m.sent && !m.qos2);
                // Alias planning, tracing and WebSocket framing still benefit
                // from ACK coalescing even though they use the regular inbox.
                // A late ACK also drains the previously committed queue.
                // Keep the current group open for other publishers.
                if cleared || late {
                    pending.idle_ack(ids.len());
                }
                // A late offer cannot move an earlier reservation out of
                // FIFO order. prepare_direct checks and marks it in place.
                (capacity > 0 && (cleared || late))
                    .then(|| pending.fanout.offer(&self.id, capacity))
            })
            .await?;
        // The group resolves the offer before completing the commit waiter.
        Ok(offer
            .and_then(|mut rx| rx.try_recv().ok())
            .unwrap_or_default())
    }

    /// The connection has validated these packet IDs against its outstanding ACKs.
    pub async fn complete_many(&self, ids: &[u16]) -> Result<()> {
        self.edit_queue(|queue| {
            if self.revoked.borrow().is_none() {
                let before = queue.len();
                queue.retain(|m| m.id().is_none_or(|id| !ids.contains(&id)));
                if queue.len() < before {
                    self.acks.queue_changed();
                }
            }
        })
        .await
    }

    pub async fn record_write(&self, sent: bool) {
        if sent {
            self.router.state.delivered.fetch_add(1, Ordering::Relaxed);
        } else {
            self.router.state.lock().await.totals.dropped += 1;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn inline_snapshot_requires_one_unambiguous_valid_body() -> Result<()> {
        let message = Delivery {
            topic: "local/data".into(),
            packet_id: 1,
            sent: true,
            inline: true,
            body: Bytes::from_static(b"value"),
            ..Default::default()
        };
        let restore = |queue, external| {
            let session = Session {
                ttl: u32::MAX,
                queue,
                ..Default::default()
            };
            let mut snapshot = Snapshot::default();
            snapshot
                .sessions
                .push(("reader".into(), session.encode_to_vec()));
            if external {
                snapshot.payloads.insert(("reader".into(), 1), Bytes::new());
            }
            decode_snapshot(snapshot)
        };
        let recovered = restore(vec![message.clone()], false)?;
        assert_eq!(recovered[0].1.queue, std::slice::from_ref(&message));
        assert!(restore(vec![message.clone()], true).is_err());
        let mut second = message.clone();
        second.packet_id = 2;
        assert!(restore(vec![message.clone(), second], false).is_err());
        for invalid in [
            Delivery {
                inline: false,
                ..message.clone()
            },
            Delivery {
                sent: false,
                ..message.clone()
            },
            Delivery {
                qos2: true,
                ..message.clone()
            },
            Delivery {
                shared_filter: "$share/jobs/local/data".into(),
                ..message.clone()
            },
            Delivery {
                body: Bytes::new(),
                ..message.clone()
            },
            Delivery {
                body: Bytes::from(vec![1; MAX_INLINE_BODY + 1]),
                ..message.clone()
            },
            Delivery {
                forwarded_properties_len: 6,
                ..message
            },
        ] {
            assert!(restore(vec![invalid], false).is_err());
        }
        Ok(())
    }

    #[test]
    fn permanent_session_reconnect_skips_only_unchanged_records() {
        let writes = |old: Option<&Session>, new: &Session| {
            let mut batch = Batch::default();
            Session::stage_connection(&mut batch, "meter", old, new);
            !batch.is_empty()
        };
        let live = Session {
            ttl: u32::MAX,
            owner: "local".into(),
            queue: vec![Delivery {
                topic: "local/reading".into(),
                packet_id: 1,
                expires_ms: Some(100),
                ..Default::default()
            }],
            ..Default::default()
        };
        let mut offline = live.clone();
        offline.offline(10);
        assert!(writes(None, &live));
        assert!(!writes(Some(&live), &offline));
        assert!(!writes(Some(&offline), &live));

        let mut resumed = offline.clone();
        resumed.queue.retain(|message| !message.expired(100));
        assert!(writes(Some(&offline), &resumed));
        let mut finite = live.clone();
        finite.ttl = 60;
        assert!(writes(Some(&live), &finite));
        assert!(writes(Some(&finite), &live));
        let mut disconnected = finite.clone();
        disconnected.offline(10);
        assert!(writes(Some(&finite), &disconnected));
        assert!(writes(Some(&disconnected), &finite));
        assert!(writes(Some(&offline), &Session::default()));
    }

    async fn register(router: &Router, id: &str, ttl: u32) -> Result<Admission> {
        router
            .register(
                Login {
                    connection: Connection {
                        version: mqtt_protocol::Version::V5,
                        remote: "127.0.0.1:12345".parse()?,
                        transport: "TCP".into(),
                        port: 1883,
                        keep_alive: 30,
                        receive_maximum: 32,
                        max_packet_size: 65536,
                        scram: false,
                        clean_start: true,
                    },
                    username: "local".into(),
                    proof: Proof::Password {
                        password: vec![],
                        local_ok: true,
                    },
                    certificate: None,
                },
                id.into(),
                true,
                ttl,
                None,
                |_, _| true,
            )
            .await
    }

    async fn connect(router: &Router, id: &str, ttl: u32) -> Result<Registration> {
        match register(router, id, ttl).await? {
            Admission::Connected(client) => Ok(client),
            _ => anyhow::bail!("registration refused"),
        }
    }

    #[tokio::test]
    async fn pending_admission_reserves_one_id_and_the_last_session_slot() -> Result<()> {
        let router = Router::default();
        let mut clients = Vec::new();
        for i in 1..BASE_SESSION_LIMIT {
            clients.push(connect(&router, &format!("live-{i}"), 0).await?);
        }
        let (first, duplicate, excess) = tokio::join!(biased;
            register(&router, "last", 600),
            register(&router, "last", 600),
            register(&router, "extra", 600)
        );
        assert!(matches!(first?, Admission::Connected(_)));
        assert!(matches!(duplicate?, Admission::DuplicateId));
        assert!(matches!(excess?, Admission::Capacity));
        assert_eq!(
            router.metrics().await.connections as usize,
            BASE_SESSION_LIMIT
        );
        Ok(())
    }

    #[tokio::test]
    async fn cancelled_registration_does_not_leave_a_phantom_connection() -> Result<()> {
        let router = Router::default();
        tokio::select! {
            biased;
            _ = register(&router, "gone", 600) => panic!("commit should still be pending"),
            _ = std::future::ready(()) => {}
        }
        // Wait for the group and cancellation cleanup, then reuse the ID.
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while router.metrics().await.connections != 0 {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        let client = connect(&router, "gone", 600).await?;
        client.disconnect().await
    }

    #[tokio::test]
    async fn failed_batch_leaves_no_new_peer_subscription_or_index_entry() -> Result<()> {
        let router = Router::default();
        let reader = connect(&router, "reader", u32::MAX).await?;
        let options = Subscription {
            qos: 1,
            ..Default::default()
        };
        let topic = "local/meter";
        router.state.lock().await.fail_commit = true;
        let (joining, subscribing) = tokio::join!(
            register(&router, "fresh", 600),
            reader.subscribe(topic.into(), options, 0)
        );
        assert!(joining.is_err());
        assert!(subscribing.is_err());
        {
            let mut state = router.state.lock().await;
            assert!(!state.peers.contains_key("fresh"));
            assert!(state.peers["reader"].session.filters.is_empty());
            assert!(state.routes.candidates(topic).ordinary().next().is_none());
            state.fail_commit = false;
        }
        let writer = connect(&router, "fresh", 600).await?;
        assert!(!writer.present);
        assert!(matches!(
            reader.subscribe(topic.into(), options, 0).await?,
            Decision::Allowed
        ));
        assert_eq!(router.metrics().await.subscriptions, 1);
        Ok(())
    }

    #[tokio::test]
    async fn publish_before_ack_can_use_the_freed_slot_only_after_commit() -> Result<()> {
        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let writer = connect(&router, "writer", 0).await?;
        let topic = "local/data";
        reader
            .subscribe(
                topic.into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        let packet = |n| Publication {
            topic: topic.into(),
            qos: 1,
            payload: vec![n].into(),
            ..Default::default()
        };
        writer.publish(packet(1), Some(1)).await?;
        assert_eq!(reader.inbox.try_recv()?.id(), Some(1));
        assert!(reader.mark_sent(1).await?);
        for fail in [true, false] {
            router.state.lock().await.fail_commit = fail;
            let (published, ack) = tokio::join!(biased;
                writer.publish(packet(2), Some(2)),
                reader.complete_idle_acks(&[1], 1)
            );
            if fail {
                assert!(published.is_err() && ack.is_err());
                assert!(reader.inbox.is_empty());
                assert!(!reader.acks.take_attempt(2));
                assert_eq!(
                    router.state.lock().await.peers["reader"].session.queue[0].id(),
                    Some(1)
                );
            } else {
                assert!(matches!(published?, PublishResult::Accepted));
                assert!(ack?.is_empty());
                let next = reader.inbox.try_recv()?;
                assert!(next.sent && reader.acks.take_attempt(2));
                assert_eq!(next.payload(), &[2]);
                let commits = router.state.lock().await.commit_count;
                assert!(reader.prepare_delivery(&next).await?.is_some());
                assert_eq!(router.state.lock().await.commit_count, commits);
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn idle_ordinary_reader_commits_first_attempt_with_enqueue() -> Result<()> {
        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let writer = connect(&router, "writer", 0).await?;
        let topic = "local/data";
        reader
            .subscribe(
                topic.into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        let packet = Publication {
            topic: topic.into(),
            qos: 1,
            ..Default::default()
        };
        for fail in [true, false] {
            router.state.lock().await.fail_commit = fail;
            let offer = reader.acks.offer_write();
            let result = writer.publish(packet.clone(), Some(1)).await;
            drop(offer);
            if fail {
                assert!(result.is_err());
                assert!(reader.inbox.is_empty());
                assert!(!reader.acks.take_attempt(1));
                assert!(
                    router.state.lock().await.peers["reader"]
                        .session
                        .queue
                        .is_empty()
                );
            } else {
                assert!(matches!(result?, PublishResult::Accepted));
                let msg = reader.inbox.try_recv()?;
                assert!(msg.sent && reader.acks.take_attempt(1));
                let commits = router.state.lock().await.commit_count;
                assert!(reader.prepare_delivery(&msg).await?.is_some());
                assert_eq!(router.state.lock().await.commit_count, commits);
            }
        }
        reader.complete(1).await?;
        router
            .state
            .lock()
            .await
            .peers
            .get_mut("reader")
            .and_then(|p| p.online.as_mut())
            .ok_or_else(|| anyhow::anyhow!("missing reader"))?
            .fits = Box::new(|_, _| false);
        let _offer = reader.acks.offer_write();
        writer.publish(packet, Some(2)).await?;
        assert!(!reader.inbox.try_recv()?.sent);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn full_ack_after_shared_ack_keeps_one_deadline_and_wakes_on_publish() -> Result<()> {
        use tokio::time::{Duration, Instant};

        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let mut worker = connect(&router, "worker", u32::MAX).await?;
        let writer = connect(&router, "writer", 0).await?;
        let opts = Subscription {
            qos: 1,
            ..Default::default()
        };
        reader.subscribe("local/data".into(), opts, 0).await?;
        worker
            .subscribe("$share/jobs/local/job".into(), opts, 0)
            .await?;
        let message = |topic: &str| Publication {
            topic: topic.into(),
            qos: 1,
            ..Default::default()
        };
        let window: Vec<_> = (1..=32).map(|id| (id, message("local/data"))).collect();
        for publish in [true, false] {
            writer.publish(message("local/job"), Some(1)).await?;
            let job = worker.inbox.try_recv()?.packet_id as u16;
            assert!(worker.mark_sent(job).await?);
            let sent = writer.publish_qos1_prefix(&window, |_| true).await?;
            assert_eq!(sent.len(), QUEUE_SIZE);
            let mut ids = Vec::new();
            for _ in 0..QUEUE_SIZE {
                let id = reader.inbox.try_recv()?.packet_id as u16;
                assert!(reader.mark_sent(id).await?);
                ids.push(id);
            }
            let commits = router.state.lock().await.commit_count;
            let start = Instant::now();
            let acks = async {
                tokio::join!(biased;
                    worker.complete_idle_ack(job, true),
                    reader.complete_idle_acks(&ids, QUEUE_SIZE)
                )
            };
            tokio::pin!(acks);
            // The first single ACK alone would have flushed at 1 ms.
            tokio::select! {
                biased;
                _ = &mut acks => panic!("full window was flushed early"),
                _ = tokio::time::sleep(Duration::from_millis(3)) => (),
            }
            if publish {
                let r = writer.publish(message("local/job"), Some(2)).await?;
                assert!(matches!(r, PublishResult::Accepted));
            }
            let (a, b) = acks.await;
            let replacement = a?;
            assert!(b?.is_empty());
            assert_eq!(router.state.lock().await.commit_count, commits + 1);
            if publish {
                assert_eq!(start.elapsed(), Duration::from_millis(3));
                let next = replacement.ok_or_else(|| anyhow::anyhow!("missing handoff"))?;
                worker.complete(next.packet_id as u16).await?;
            } else {
                assert!(replacement.is_none());
                assert_eq!(start.elapsed(), Duration::from_millis(4));
            }
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn pressure_check_does_not_flush_acks_before_the_last_reader_joins() -> Result<()> {
        let router = Router::default();
        let mut readers = Vec::new();
        for name in ["first", "last"] {
            let reader = connect(&router, name, u32::MAX).await?;
            reader
                .subscribe(
                    "local/data".into(),
                    Subscription {
                        qos: 1,
                        ..Default::default()
                    },
                    0,
                )
                .await?;
            readers.push(reader);
        }
        let writer = connect(&router, "writer", 0).await?;
        let msg = Publication {
            topic: "local/data".into(),
            qos: 1,
            ..Default::default()
        };
        let packets: Vec<_> = (1..=32).map(|id| (id, msg.clone())).collect();
        writer.publish_qos1_prefix(&packets, |_| true).await?;
        let ids: Vec<_> = (1..=32).collect();
        for reader in &mut readers {
            for id in &ids {
                assert_eq!(reader.inbox.try_recv()?.id(), Some(*id));
                assert!(reader.mark_sent(*id).await?);
            }
        }
        let commits = router.state.lock().await.commit_count;
        let mut charges = 0;
        let start = tokio::time::Instant::now();
        let (first, published, last) = tokio::join!(biased;
            readers[0].complete_idle_acks(&ids, QUEUE_SIZE),
            writer.publish_qos1_prefix(&packets, |_| { charges += 1; true }),
            readers[1].complete_idle_acks(&ids, QUEUE_SIZE)
        );
        assert!(
            published?
                .iter()
                .all(|x| matches!(x, PublishResult::Accepted))
        );
        assert_eq!(charges, QUEUE_SIZE);
        assert_eq!(router.state.lock().await.commit_count, commits + 1);
        assert_eq!(
            start.elapsed(),
            std::time::Duration::ZERO,
            "ready ACK should wake the publisher without a timer tick"
        );
        for deliveries in [first?, last?] {
            assert_eq!(deliveries.len(), QUEUE_SIZE);
            assert!(deliveries.iter().all(|m| m.sent));
        }
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn repeated_wakes_cannot_extend_a_full_window_or_charge_it_twice() -> Result<()> {
        use tokio::time::{Duration, Instant, sleep};
        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let writer = connect(&router, "writer", 0).await?;
        reader
            .subscribe(
                "local/data".into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        let msg = Publication {
            topic: "local/data".into(),
            qos: 1,
            ..Default::default()
        };
        let packets: Vec<_> = (1..=32).map(|id| (id, msg.clone())).collect();
        writer.publish_qos1_prefix(&packets, |_| true).await?;
        for id in 1..=32 {
            assert_eq!(reader.inbox.try_recv()?.id(), Some(id));
            assert!(reader.mark_sent(id).await?);
        }
        let start = Instant::now();
        let mut charges = 0;
        let (outcome, ()) = tokio::join!(biased;
            writer.publish_qos1_prefix(&packets, |_| { charges += 1; true }),
            async {
                for _ in 0..3 {
                    sleep(Duration::from_millis(1)).await;
                    reader.acks.queue_changed();
                }
            }
        );
        assert_eq!(start.elapsed(), writes::FULL_ACK_GRACE);
        assert!(matches!(outcome?.as_slice(), [PublishResult::Rejected]));
        assert_eq!(charges, 1);
        Ok(())
    }

    #[tokio::test]
    async fn mixed_window_allows_an_in_progress_ack_before_charging_publishers() -> Result<()> {
        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let worker = connect(&router, "worker", u32::MAX).await?;
        let writer = connect(&router, "writer", 0).await?;
        let opts = Subscription {
            qos: 1,
            ..Default::default()
        };
        reader.subscribe("local/data".into(), opts, 0).await?;
        let packet = Publication {
            topic: "local/data".into(),
            qos: 1,
            ..Default::default()
        };
        let frames: Vec<_> = (1..=32).map(|n| (n, packet.clone())).collect();
        assert_eq!(
            writer.publish_qos1_prefix(&frames, |_| true).await?.len(),
            32
        );
        let mut ids = Vec::new();
        for _ in 0..32 {
            let msg = reader.inbox.try_recv()?;
            let id = msg
                .id()
                .ok_or_else(|| anyhow::anyhow!("missing packet id"))?;
            assert!(reader.mark_sent(id).await?);
            ids.push(id);
        }
        worker
            .subscribe("$share/jobs/local/data".into(), opts, 0)
            .await?;
        let mut charges = 0;
        // Poll publisher first while the last window still occupies the queue.
        let (published, ack) = tokio::join!(biased;
            writer.publish_qos1_prefix(&frames[..8], |_| { charges += 1; true }),
            reader.complete_idle_acks(&ids, 0)
        );
        assert!(ack?.is_empty());
        let results = published?;
        assert_eq!(results.len(), 8);
        assert!(results.iter().all(|r| matches!(r, PublishResult::Accepted)));
        assert_eq!(charges, 8);
        assert_eq!(reader.inbox.len(), 8);
        assert_eq!(worker.inbox.len(), 8);
        assert_eq!(router.metrics().await.dropped, 0);
        // Once full again with no ACK, refuse exactly one publication.
        assert_eq!(
            writer
                .publish_qos1_prefix(&frames[..24], |_| true)
                .await?
                .len(),
            24
        );
        let denied = tokio::time::timeout(
            std::time::Duration::from_secs(1),
            writer.publish_qos1_prefix(&frames[..8], |_| {
                charges += 1;
                true
            }),
        )
        .await??;
        assert!(matches!(denied.as_slice(), [PublishResult::Rejected]));
        assert_eq!(charges, 9);
        assert_eq!(router.metrics().await.dropped, 1);
        assert_eq!(reader.inbox.len(), 32);
        assert_eq!(worker.inbox.len(), 32);
        Ok(())
    }

    #[tokio::test]
    async fn idle_shared_attempt_survives_read_races_but_not_failed_commits() -> Result<()> {
        let router = Router::default();
        let mut worker = connect(&router, "worker", u32::MAX).await?;
        let source = connect(&router, "source", 0).await?;
        let opts = Subscription {
            qos: 1,
            ..Default::default()
        };
        assert!(matches!(
            worker
                .subscribe("$share/jobs/local/+".into(), opts, 0)
                .await?,
            Decision::Allowed
        ));
        let packet = |n| Publication {
            topic: "local/job".into(),
            qos: 1,
            payload: vec![n].into(),
            ..Default::default()
        };
        for fail in [true, false] {
            router.state.lock().await.fail_commit = fail;
            {
                let _waiting = worker.acks.offer_write();
                let result = source.publish(packet(1), Some(1)).await;
                assert_eq!(result.is_err(), fail);
                // A control packet wins select and drops the pending recv.
            }
            let state = router.state.lock().await;
            let queue = &state.peers["worker"].session.queue;
            if fail {
                assert!(queue.is_empty() && worker.inbox.is_empty());
                assert!(!worker.acks.take_attempt(1));
            } else {
                assert_eq!(queue.len(), 1);
                assert!(queue[0].sent);
            }
        }
        let msg = worker.inbox.try_recv()?;
        let Some(id) = msg.id() else {
            anyhow::bail!("missing packet ID");
        };
        assert!(msg.sent && worker.acks.take_attempt(id));
        assert!(!worker.acks.take_attempt(id));
        assert!(worker.prepare_delivery(&msg).await?.is_some());
        worker.complete(id).await?;

        // A cancelled wait before selection must leave no offer behind.
        drop(worker.acks.offer_write());
        source.publish(packet(2), Some(2)).await?;
        assert!(!worker.inbox.try_recv()?.sent);
        Ok(())
    }

    #[tokio::test]
    async fn shared_ack_and_replacement_restore_bodies_on_commit_failure() -> Result<()> {
        let router = Router::default();
        let mut worker = connect(&router, "worker", u32::MAX).await?;
        let source = connect(&router, "source", 0).await?;
        let options = Subscription {
            qos: 1,
            ..Default::default()
        };
        worker
            .subscribe("$share/jobs/local/+".into(), options, 0)
            .await?;
        let packet = |n| Publication {
            topic: "local/job".into(),
            qos: 1,
            payload: vec![n; 32].into(),
            ..Default::default()
        };
        source.publish(packet(1), Some(1)).await?;
        let first = worker.inbox.try_recv()?;
        let id = first
            .id()
            .ok_or_else(|| anyhow::anyhow!("missing packet id"))?;
        assert!(worker.mark_sent(id).await?);
        let packets = [(2, packet(2)), (3, packet(3))];
        for fail in [true, false] {
            router.state.lock().await.fail_commit = fail;
            let (ack, published) = tokio::join!(biased;
                worker.complete_idle_acks(std::slice::from_ref(&id), 2),
                source.publish_qos1_prefix(&packets, |_| true)
            );
            assert!(worker.inbox.is_empty());
            let state = router.state.lock().await;
            let queue = &state.peers["worker"].session.queue;
            if fail {
                assert!(ack.is_err() && published.is_err());
                assert_eq!(queue.len(), 1);
                assert_eq!(queue[0].payload(), &[1; 32]);
                assert_eq!(queue[0].id(), Some(id));
            } else {
                assert!(matches!(
                    published?.as_slice(),
                    [PublishResult::Accepted, PublishResult::Accepted]
                ));
                let messages = ack?;
                assert_eq!(messages.len(), 2);
                assert_eq!(queue.len(), 2);
                for (i, message) in messages.iter().enumerate() {
                    assert_eq!(message.payload(), &[i as u8 + 2; 32]);
                    assert_eq!(message.as_ref(), &queue[i]);
                    assert_eq!(message.id(), Some(id + 1 + i as u16));
                }
            }
        }
        worker.complete_idle_acks(&[id + 1, id + 2], 0).await?;
        let state = router.state.lock().await;
        let queue = &state.peers["worker"].session.queue;
        assert!(queue.is_empty());
        Ok(())
    }

    #[tokio::test]
    #[ignore = "manual release benchmark without TCP or Fjall"]
    async fn measure_shared_windows() -> Result<()> {
        let router = Router::default();
        let mut workers = Vec::new();
        for i in 0..128 {
            let worker = connect(&router, &format!("w{i:04}"), u32::MAX).await?;
            let opts = Subscription {
                qos: 1,
                ..Default::default()
            };
            assert!(matches!(
                worker
                    .subscribe("$share/jobs/local/jobs/+".into(), opts, 0)
                    .await?,
                Decision::Allowed
            ));
            workers.push(worker);
        }
        let source = connect(&router, "writer", 0).await?;
        let packets: Vec<_> = (1u16..=8)
            .map(|i| {
                (
                    i,
                    Publication {
                        topic: "local/jobs/new".into(),
                        qos: 1,
                        payload: vec![i as u8; 32].into(),
                        ..Default::default()
                    },
                )
            })
            .collect();
        // Each window ACKs the previous eight workers while the next eight
        // offer their write slots. Exclude setup and warmup from the timer.
        let mut prior = [0u16; 8];
        let mut start = std::time::Instant::now();
        for step in 0..(1024 + 16384) {
            if step == 1024 {
                start = std::time::Instant::now();
            }
            let next = step % 16 * 8;
            let old = (step + 15) % 16 * 8;
            let waiting: Vec<_> = workers[next..next + 8]
                .iter()
                .map(|w| w.acks.offer_write())
                .collect();
            assert!(waiting.iter().all(Option::is_some));
            let send = source.publish_qos1_prefix(&packets, |_| true);
            let published = if step > 0 {
                let ack = |i: usize| workers[old + i].complete_idle_ack(prior[i], true);
                let (a, b, c, d, e, f, g, h, p) = tokio::join!(biased;
                    ack(0), ack(1), ack(2), ack(3), ack(4), ack(5), ack(6), ack(7), send
                );
                for r in [a, b, c, d, e, f, g, h] {
                    assert!(r?.is_none());
                }
                p?
            } else {
                send.await?
            };
            assert_eq!(published.len(), 8);
            assert!(
                published
                    .iter()
                    .all(|p| matches!(p, PublishResult::Accepted))
            );
            drop(waiting);
            for (i, w) in workers[next..next + 8].iter_mut().enumerate() {
                let packet = w.inbox.try_recv()?;
                assert_eq!(packet.payload(), &[i as u8 + 1; 32]);
                let id = packet
                    .id()
                    .ok_or_else(|| anyhow::anyhow!("missing packet id"))?;
                assert!(packet.sent && w.acks.take_attempt(id));
                prior[i] = id;
            }
        }
        let elapsed = start.elapsed().as_nanos();
        let state = router.state.lock().await;
        let queues = state.peers.values().map(|p| &p.session.queue);
        assert_eq!(queues.clone().map(Vec::len).sum::<usize>(), 8);
        let slots = queues.map(Vec::capacity).sum::<usize>();
        println!(
            "ns/batch={} slots={slots} bytes/slot={} total_commits={}",
            elapsed / 16384,
            std::mem::size_of::<Delivery>(),
            state.commit_count
        );
        Ok(())
    }

    #[tokio::test]
    async fn multiple_shared_jobs_decline_the_idle_slot_in_fifo_order() -> Result<()> {
        let router = Router::default();
        let mut worker = connect(&router, "worker", u32::MAX).await?;
        let source = connect(&router, "source", 0).await?;
        let options = Subscription {
            qos: 1,
            ..Default::default()
        };
        for key in ["$share/jobs/local/a", "local/b"] {
            assert!(matches!(
                worker.subscribe(key.into(), options, 0).await?,
                Decision::Allowed
            ));
        }
        let packets = ["local/a", "local/b"].map(|topic| Publication {
            topic: topic.into(),
            qos: 1,
            ..Default::default()
        });
        let [a, b] = packets;
        let incoming = [(1, a), (2, b)];
        let waiting = worker.acks.offer_write();
        source.publish_qos1_prefix(&incoming, |_| true).await?;
        drop(waiting);
        let first = worker.inbox.try_recv()?;
        let second = worker.inbox.try_recv()?;
        assert_eq!((&*first.topic, &*second.topic), ("local/a", "local/b"));
        assert!(!first.sent && !second.sent);
        Ok(())
    }

    #[tokio::test]
    async fn broadcast_commit_rolls_back_all_readers_and_respects_each_window() -> Result<()> {
        let router = Router::default();
        let mut fast = connect(&router, "fast", u32::MAX).await?;
        let mut other = connect(&router, "other", u32::MAX).await?;
        let mut slow = connect(&router, "slow", u32::MAX).await?;
        let sender = connect(&router, "sender", 0).await?;
        let packet = |n| Publication {
            topic: "local/meter".into(),
            qos: 1,
            payload: vec![n].into(),
            ..Default::default()
        };
        for reader in [&fast, &other, &slow] {
            let options = Subscription {
                qos: 1,
                ..Default::default()
            };
            assert!(matches!(
                reader.subscribe("local/meter".into(), options, 0).await?,
                Decision::Allowed
            ));
        }
        assert!(matches!(
            sender.publish(packet(1), Some(1)).await?,
            PublishResult::Accepted
        ));
        let mut ids = [0; 3];
        for (reader, id) in [&mut fast, &mut other, &mut slow].into_iter().zip(&mut ids) {
            *id = reader
                .inbox
                .try_recv()?
                .id()
                .ok_or_else(|| anyhow::anyhow!("missing delivery id"))?;
            assert!(reader.mark_sent(*id).await?);
        }
        let packets = [(2, packet(2)), (3, packet(3))];
        for fail in [true, false] {
            let before = {
                let mut state = router.state.lock().await;
                state.fail_commit = fail;
                state.commit_count
            };
            // Poll all three ACKs and the publication before the driver runs.
            let (a, b, c, published) = tokio::join!(biased;
                fast.complete_idle_acks(&ids[..1], 2),
                other.complete_idle_acks(&ids[1..2], 2),
                slow.complete_idle_acks(&ids[2..], 1),
                sender.publish_qos1_prefix(&packets, |_| true)
            );
            let state = router.state.lock().await;
            assert_eq!(state.commit_count, before + 1);
            assert!(fast.inbox.try_recv().is_err());
            assert!(other.inbox.try_recv().is_err());
            if fail {
                assert!(a.is_err() && b.is_err() && c.is_err() && published.is_err());
                assert!(slow.inbox.try_recv().is_err());
                for (name, id) in ["fast", "other", "slow"].into_iter().zip(ids) {
                    let queue = &state.peers[name].session.queue;
                    assert_eq!(queue.len(), 1);
                    assert!(queue[0].sent && queue[0].id() == Some(id));
                }
                continue;
            }
            assert!(matches!(
                published?.as_slice(),
                [PublishResult::Accepted, PublishResult::Accepted]
            ));
            let direct = a?;
            let second = b?;
            assert_eq!(direct.len(), 2);
            assert_eq!(second.len(), 2);
            assert!(c?.is_empty());
            for (i, msg) in direct.iter().enumerate() {
                let queued = slow.inbox.try_recv()?;
                assert_eq!(msg.payload(), &[i as u8 + 2]);
                assert_eq!(queued.payload(), msg.payload());
                assert!(msg.sent && !queued.sent);
                assert_eq!(msg.as_ref(), &state.peers["fast"].session.queue[i]);
                assert!(second[i].sent);
                assert_eq!(second[i].as_ref(), &state.peers["other"].session.queue[i]);
                assert_eq!(queued.as_ref(), &state.peers["slow"].session.queue[i]);
            }
            assert!(slow.inbox.try_recv().is_err());
        }
        Ok(())
    }

    #[tokio::test]
    async fn last_ack_and_next_publication_rollback_together() -> Result<()> {
        let router = Router::default();
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let sender = connect(&router, "sender", 0).await?;
        let topic = "local/meter";
        let options = Subscription {
            qos: 1,
            ..Default::default()
        };
        assert!(matches!(
            reader.subscribe(topic.into(), options, 0).await?,
            Decision::Allowed
        ));
        let publish = |id| {
            sender.publish(
                Publication {
                    topic: topic.into(),
                    qos: 1,
                    ..Default::default()
                },
                Some(id),
            )
        };
        assert!(matches!(publish(1).await?, PublishResult::Accepted));
        let Some(id) = reader.inbox.try_recv()?.id() else {
            anyhow::bail!("missing delivery id");
        };
        assert!(reader.mark_sent(id).await?);
        let before = {
            let mut state = router.state.lock().await;
            state.fail_commit = true;
            state.commit_count
        };
        let (ack, next) = tokio::join!(biased; reader.complete_idle_ack(id, true), publish(2));
        assert!(ack.is_err() && next.is_err());
        assert!(reader.inbox.try_recv().is_err());
        {
            let mut state = router.state.lock().await;
            assert_eq!(state.commit_count, before + 1);
            let queue = &state.peers["reader"].session.queue;
            assert_eq!(queue.len(), 1);
            assert_eq!(queue[0].id(), Some(id));
            assert!(queue[0].sent);
            state.fail_commit = false;
        }
        let (ack, next) = tokio::join!(biased; reader.complete_idle_ack(id, true), publish(2));
        assert!(matches!(next?, PublishResult::Accepted));
        let Some(direct) = ack? else {
            anyhow::bail!("expected a direct delivery");
        };
        assert!(reader.inbox.try_recv().is_err());
        let Some(next_id) = direct.id() else {
            anyhow::bail!("missing direct delivery id");
        };
        assert_ne!(next_id, id);
        {
            let state = router.state.lock().await;
            assert_eq!(state.commit_count, before + 2);
            let queue = &state.peers["reader"].session.queue;
            assert_eq!(queue.as_slice(), std::slice::from_ref(direct.as_ref()));
            assert!(direct.sent);
        }
        // With no other readers or writers the ACK must also commit on its own.
        tokio::time::timeout(
            std::time::Duration::from_secs(1),
            reader.complete_idle_ack(next_id, true),
        )
        .await??;
        assert!(
            router.state.lock().await.peers["reader"]
                .session
                .queue
                .is_empty()
        );
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn staggered_publishers_share_a_commit_and_fail_together() -> Result<()> {
        use tokio::time::{Duration, Instant};

        let router = Router::default();
        let a = connect(&router, "a", 0).await?;
        let b = connect(&router, "b", 0).await?;
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        reader
            .subscribe(
                "local/jobs".into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        let message = |n| Publication {
            topic: "local/jobs".into(),
            qos: 1,
            payload: vec![n].into(),
            ..Default::default()
        };
        // Two independent connection tasks have already shared a write.
        let (x, y) =
            tokio::join!(biased; a.publish(message(1), Some(1)), b.publish(message(2), Some(1)));
        assert!(matches!(x?, PublishResult::Accepted));
        assert!(matches!(y?, PublishResult::Accepted));
        for n in [1, 2] {
            assert_eq!(reader.inbox.try_recv()?.payload(), &[n]);
        }
        let before = router.state.lock().await.commit_count;
        let start = Instant::now();
        let delayed = async |n, id| {
            for _ in 0..8 {
                tokio::task::yield_now().await;
            }
            b.publish(message(n), Some(id)).await
        };
        let (x, y) = tokio::join!(biased; a.publish(message(3), Some(2)), delayed(4, 2));
        assert!(matches!(x?, PublishResult::Accepted));
        assert!(matches!(y?, PublishResult::Accepted));
        assert_eq!(router.state.lock().await.commit_count, before + 1);
        assert_eq!(start.elapsed(), Duration::ZERO);
        for n in [3, 4] {
            assert_eq!(reader.inbox.try_recv()?.payload(), &[n]);
        }

        router.state.lock().await.fail_commit = true;
        let (x, y) = tokio::join!(biased; a.publish(message(5), Some(3)), delayed(6, 3));
        assert!(x.is_err() && y.is_err());
        assert!(reader.inbox.is_empty());
        let state = router.state.lock().await;
        assert_eq!(state.commit_count, before + 2);
        assert_eq!(state.peers["reader"].session.queue.len(), 4);
        assert_eq!(state.totals.published, 4);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn late_ack_does_not_split_the_next_publishers() -> Result<()> {
        let router = Router::default();
        let a = connect(&router, "a", 0).await?;
        let b = connect(&router, "b", 0).await?;
        let mut reader = connect(&router, "reader", u32::MAX).await?;
        let mut other = connect(&router, "other", u32::MAX).await?;
        for (sub, topic) in [(&reader, "local/a"), (&other, "local/b")] {
            sub.subscribe(
                topic.into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        }
        let packet = |t: &str| Publication {
            topic: t.into(),
            qos: 1,
            ..Default::default()
        };
        let wa = reader.acks.offer_write();
        let wb = other.acks.offer_write();
        let (x, y) = tokio::join!(biased;
            a.publish(packet("local/a"), Some(1)),
            b.publish(packet("local/b"), Some(1))
        );
        x?;
        y?;
        assert_eq!(reader.inbox.try_recv()?.id(), Some(1));
        assert_eq!(other.inbox.try_recv()?.id(), Some(1));
        drop((wa, wb));
        assert!(reader.acks.take_attempt(1));
        assert!(other.acks.take_attempt(1));
        let before = router.state.lock().await.commit_count;
        let (x, ack, y) = tokio::join!(biased;
            a.publish(packet("local/a"), Some(2)),
            reader.complete_idle_acks(&[1], 1),
            async {
                for _ in 0..8 { tokio::task::yield_now().await; }
                b.publish(packet("local/b"), Some(2)).await
            }
        );
        x?;
        y?;
        assert!(ack?.is_empty());
        let next = reader.inbox.try_recv()?;
        assert!(next.sent && reader.acks.take_attempt(2));
        assert_eq!(router.state.lock().await.commit_count, before + 1);
        Ok(())
    }

    #[tokio::test(start_paused = true)]
    async fn publisher_grace_expires_once_and_skips_reads_and_bursts() -> Result<()> {
        use tokio::time::{Duration, Instant};

        let router = Router::default();
        let a = connect(&router, "a", 0).await?;
        let b = connect(&router, "b", 0).await?;
        let reader = connect(&router, "reader", u32::MAX).await?;
        reader
            .subscribe(
                "local/jobs".into(),
                Subscription {
                    qos: 1,
                    ..Default::default()
                },
                0,
            )
            .await?;
        let msg = Publication {
            topic: "local/jobs".into(),
            qos: 1,
            ..Default::default()
        };
        let warm = async |id| -> Result<()> {
            let (x, y) = tokio::join!(biased;
                a.publish(msg.clone(), Some(id)),
                b.publish(msg.clone(), Some(id))
            );
            x?;
            y?;
            Ok(())
        };

        warm(1).await?;
        let start = Instant::now();
        a.publish(msg.clone(), Some(2)).await?;
        assert_eq!(start.elapsed(), Duration::from_millis(1));
        a.publish(msg.clone(), Some(3)).await?;
        assert_eq!(start.elapsed(), Duration::from_millis(1));

        warm(4).await?;
        let start = Instant::now();
        let (x, _) = tokio::join!(biased; a.publish(msg.clone(), Some(5)), router.metrics());
        x?;
        assert_eq!(start.elapsed(), Duration::ZERO);

        warm(6).await?;
        let start = Instant::now();
        let packets = [(7, msg.clone()), (8, msg.clone())];
        assert_eq!(a.publish_qos1_prefix(&packets, |_| true).await?.len(), 2);
        assert_eq!(start.elapsed(), Duration::ZERO);
        Ok(())
    }

    #[tokio::test]
    async fn independent_durable_connections_share_commits() -> Result<()> {
        let router = Router::default();
        let mut tasks = Vec::new();
        for i in 0..32 {
            let router = router.clone();
            tasks.push(tokio::spawn(async move {
                connect(
                    &router,
                    &format!("new-{i}"),
                    if i % 2 == 0 { 300 } else { u32::MAX },
                )
                .await
            }));
        }
        let mut clients = Vec::new();
        for task in tasks {
            clients.push(task.await??);
        }
        assert_eq!(router.metrics().await.connections, 32);
        let commits = router.state.lock().await.commit_count;
        assert!(
            (1..32).contains(&commits),
            "expected shared commits, got {commits}"
        );
        for client in clients {
            client.disconnect().await?;
        }
        Ok(())
    }

    #[tokio::test]
    async fn independent_first_subscriptions_share_commits_and_index_every_route() -> Result<()> {
        let router = Router::default();
        let mut clients = Vec::new();
        for i in 0..32 {
            clients.push(connect(&router, &format!("sub-{i}"), u32::MAX).await?);
        }
        let before = router.state.lock().await.commit_count;
        let mut tasks = Vec::new();
        for client in clients.drain(..) {
            tasks.push(tokio::spawn(async move {
                let options = Subscription {
                    qos: 1,
                    ..Default::default()
                };
                assert!(matches!(
                    client.subscribe("local/item".into(), options, 0).await?,
                    Decision::Allowed
                ));
                Ok::<_, anyhow::Error>(client)
            }));
        }
        for task in tasks {
            clients.push(task.await??);
        }
        let state = router.state.lock().await;
        assert_eq!(state.routes.candidates("local/item").ordinary().count(), 32);
        assert!((1..32).contains(&(state.commit_count - before)));
        Ok(())
    }

    #[tokio::test]
    async fn socket_success_count_does_not_wait_on_an_unrelated_disk_commit() -> Result<()> {
        let router = Router::default();
        let peer = connect(&router, "fast", 0).await?;
        let locked = router.state.lock().await;
        tokio::time::timeout(
            std::time::Duration::from_millis(100),
            peer.record_write(true),
        )
        .await?;
        drop(locked);
        assert_eq!(router.metrics().await.delivered, 1);
        Ok(())
    }

    #[tokio::test]
    async fn queue_pressure_rejects_entire_fanout_and_disconnect_removes_routes() -> Result<()> {
        let router = Router::default();
        let publication = |qos| Publication {
            topic: "local/x".into(),
            qos,
            ..Default::default()
        };
        let sender = connect(&router, "sender", 0).await?;
        let slow = connect(&router, "slow", 0).await?;
        let mut fast = connect(&router, "fast", 0).await?;
        for client in [&slow, &fast] {
            assert!(matches!(
                client
                    .subscribe(
                        "local/x".into(),
                        Subscription {
                            qos: 1,
                            no_local: false,
                            retain_as_published: false,
                            identifier: None,
                        },
                        0
                    )
                    .await?,
                Decision::Allowed
            ));
        }
        for _ in 0..QUEUE_SIZE {
            assert!(matches!(
                sender.publish(publication(1), Some(1)).await?,
                PublishResult::Accepted
            ));
            let delivery = fast.inbox.try_recv()?;
            fast.complete(delivery.id().ok_or_else(|| anyhow::anyhow!("missing id"))?)
                .await?;
        }
        assert!(matches!(
            sender.publish(publication(1), Some(1)).await?,
            PublishResult::Rejected
        ));
        assert!(fast.inbox.try_recv().is_err());
        slow.disconnect().await?;
        assert_eq!(router.metrics().await.subscriptions, 1);
        assert!(matches!(
            sender.publish(publication(0), None).await?,
            PublishResult::Accepted
        ));
        Ok(())
    }
}
