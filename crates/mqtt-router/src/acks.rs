//! One set of outstanding downlink acknowledgements per live connection.
//! Both the MQTT state machine and the monitor observe the same transitions.
use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU32, Ordering},
    },
    time::Instant,
};

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum WaitingFor {
    Ack,
    Receipt,
    Completion { uses_slot: bool },
}

#[derive(Clone, Copy)]
struct Pending {
    expected: WaitingFor,
    since: Instant,
}

#[derive(Clone, Default)]
pub struct DownlinkAcks(Arc<Socket>);

#[derive(Default)]
struct Socket {
    pending: Mutex<HashMap<u16, Pending>>,
    // Zero is inactive, WAITING offers one write, 1..=65535 identifies
    // a committed first attempt. A reconnect always gets a fresh slot.
    attempt: AtomicU32,
    // Allocate only if a publisher actually encounters queue pressure.
    progress: OnceLock<Arc<tokio::sync::Notify>>,
}

const WAITING: u32 = u32::MAX;

#[must_use]
pub struct WriteOffer<'a>(&'a AtomicU32);

impl Drop for WriteOffer<'_> {
    fn drop(&mut self) {
        // A control packet can win select while the commit is in progress.
        // Withdraw availability without clearing an already committed ID.
        let _ = self
            .0
            .compare_exchange(WAITING, 0, Ordering::Relaxed, Ordering::Relaxed);
    }
}

#[derive(Clone, Copy)]
pub struct Oldest {
    pub packet_id: u16,
    pub expected: &'static str,
    pub elapsed_ms: u64,
}

impl DownlinkAcks {
    // No guard crosses an await. The connection task is the sole writer.
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<u16, Pending>> {
        self.0.pending.lock().unwrap_or_else(|err| err.into_inner())
    }

    /// Hold only while waiting on an empty inbox with a free receive window.
    pub fn offer_write(&self) -> Option<WriteOffer<'_>> {
        let slot = &self.0.attempt;
        slot.compare_exchange(0, WAITING, Ordering::Relaxed, Ordering::Relaxed)
            .ok()
            .map(|_| WriteOffer(slot))
    }

    pub(super) fn waiting_for_write(&self) -> bool {
        self.0.attempt.load(Ordering::Relaxed) == WAITING
    }

    // The state lock serializes writers. Sending through the inbox orders
    // the ID store before take_attempt, even if the read wait was cancelled.
    pub(super) fn committed_attempt(&self, id: u32) {
        self.0.attempt.store(id, Ordering::Relaxed);
    }

    pub fn take_attempt(&self, id: u16) -> bool {
        self.0
            .attempt
            .compare_exchange(u32::from(id), 0, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    pub fn sent(&self, id: u16, expected: WaitingFor) {
        self.lock().insert(
            id,
            Pending {
                expected,
                since: Instant::now(),
            },
        );
    }

    pub fn get(&self, id: u16) -> Option<WaitingFor> {
        self.lock().get(&id).map(|pending| pending.expected)
    }

    // Subscribe while the router still owns the pending snapshot. A wake
    // only means recheck capacity, never that the ACK has been committed.
    pub(super) fn wait_for_progress(&self) -> tokio::sync::futures::OwnedNotified {
        self.0
            .progress
            .get_or_init(Default::default)
            .clone()
            .notified_owned()
    }

    pub(super) fn queue_changed(&self) {
        if let Some(progress) = self.0.progress.get() {
            progress.notify_waiters();
        }
    }

    pub fn remove(&self, id: u16) -> Option<WaitingFor> {
        self.lock().remove(&id).map(|pending| pending.expected)
    }

    // The session queue already counts PUBLISH awaiting PUBACK/PUBREC.
    // Only live QoS 2 exchanges keep a slot after moving to PUBREL.
    pub(super) fn busy(&self, queued: usize, maximum: u16) -> bool {
        let mut available = usize::from(maximum).saturating_sub(queued);
        if available == 0 {
            return true;
        }
        let now = Instant::now();
        let timeout = std::time::Duration::from_millis(u64::from(super::DEFAULT_ACK_TIMEOUT_MS));
        for pending in self.lock().values() {
            if now.saturating_duration_since(pending.since) >= timeout {
                return true;
            }
            if matches!(pending.expected, WaitingFor::Completion { uses_slot: true }) {
                available -= 1;
                if available == 0 {
                    return true;
                }
            }
        }
        false
    }

    pub(super) fn oldest(&self, now: Instant) -> Option<Oldest> {
        let entries = self.lock();
        let (&packet_id, pending) = entries.iter().min_by_key(|(id, p)| (p.since, **id))?;
        let expected = match pending.expected {
            WaitingFor::Ack => "PUBACK",
            WaitingFor::Receipt => "PUBREC",
            WaitingFor::Completion { .. } => "PUBCOMP",
        };
        Some(Oldest {
            packet_id,
            expected,
            elapsed_ms: now.saturating_duration_since(pending.since).as_millis() as u64,
        })
    }
}
