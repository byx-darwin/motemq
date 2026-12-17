//! Serialize session changes in memory and share one synchronous disk commit.
//! A group owns the ordinary state lock until persistence and dispatch finish.
//! Only session mutations may join. They read the pending snapshot, while
//! management, checkpoints and complex admission see committed state.
use super::{Fanout, Peer, QUEUE_SIZE, Router, Session, State};
use anyhow::{Context, Result};
use std::sync::{Arc, atomic::AtomicU64};
use tokio::sync::{Mutex, Notify, OwnedMutexGuard, oneshot};

// Cap both operations and affected sessions so broad fan-out flushes early.
const MAX_OPERATIONS: usize = 512;
// Large groups already have enough work to amortize a sync.
const MAX_COLLECT: usize = 32;

// Writers queuing behind SyncAll can settle into two alternating groups.
// Give them one chance to meet. If either recent wave was large, let the
// ready queue batch naturally instead of serializing two busy waves.
fn publisher_target([last, prior]: [usize; 2], queued: bool) -> usize {
    if last == 0 || last.max(prior) > MAX_COLLECT {
        0
    } else if queued {
        MAX_COLLECT
    } else {
        last
    }
}

// Busy groups should normally coalesce a full wave. Limit extra
// collection only when the FIFO of ready tasks is itself slow.
const BUSY_COLLECT_LIMIT: std::time::Duration = std::time::Duration::from_millis(2);

// Idle ACKs and independent single publishes share one deadline, measured
// from the first edit. A reader of committed state always wakes the driver.
const ACK_GRACE: std::time::Duration = std::time::Duration::from_millis(1);
// A reader draining a burst can finish while its peers are still reading it.
// Give their ACKs and the next publication one more millisecond to join.
const BURST_ACK_GRACE: std::time::Duration = std::time::Duration::from_millis(2);
// A full window of ordinary deliveries often finishes after the first
// shared worker. Bound the whole group from its original start time.
pub(super) const FULL_ACK_GRACE: std::time::Duration = std::time::Duration::from_millis(4);
// Close the group after crossing this threshold. Never split a single
// publication across commits, even if its fan-out alone exceeds it.
const FLUSH_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(super) struct SharedState {
    pub(super) delivered: AtomicU64,
    committed: Arc<Mutex<State>>,
    writes: Mutex<Option<Group>>,
    flush_group: Arc<Notify>,
}

impl SharedState {
    pub fn new(state: State) -> Self {
        Self {
            delivered: AtomicU64::default(),
            committed: Arc::new(Mutex::new(state)),
            writes: Mutex::default(),
            flush_group: Arc::default(),
        }
    }

    pub async fn lock(&self) -> tokio::sync::MutexGuard<'_, State> {
        self.flush_group.notify_waiters();
        self.committed.lock().await
    }
}

struct Group {
    opened: tokio::time::Instant,
    state: OwnedMutexGuard<State>,
    pending: Pending,
    single_writes: usize,
    target: usize,
    waiting: bool,
    driver: Option<tokio::task::AbortHandle>,
    replies: Vec<oneshot::Sender<Result<(), Arc<str>>>>,
}

#[derive(Default)]
pub(super) struct Pending {
    pub admissions: Vec<(String, Peer)>,
    pub subscriptions: Vec<(String, String)>,
    pub fanout: Fanout<'static>,
    pub published: u64,
    pub expired: u64,
    idle_acks: usize,
    ack_grace: std::time::Duration,
}

impl Pending {
    pub fn idle_ack(&mut self, packets: usize) {
        if packets == QUEUE_SIZE {
            self.ack_grace = FULL_ACK_GRACE;
        } else if self.idle_acks == 0 {
            self.ack_grace = if packets > 1 {
                BURST_ACK_GRACE
            } else {
                ACK_GRACE
            };
        }
        self.idle_acks += 1;
    }

    pub fn full(&self) -> bool {
        self.fanout.sessions.len() + self.admissions.len() >= MAX_OPERATIONS
            || self.published >= MAX_OPERATIONS as u64
            || self.fanout.queued_bytes >= FLUSH_BYTES
    }

    pub fn session<'a>(&'a mut self, state: &State, id: &str) -> &'a mut Session {
        self.fanout
            .sessions
            .entry(id.to_owned())
            .or_insert_with(|| state.peers[id].session.clone())
    }

    fn apply(self, state: &mut State) {
        state.peers.extend(self.admissions);
        self.fanout.apply(state);
        for (id, filter) in self.subscriptions {
            state.routes.add(&id, &filter);
            if let Some(peer) = state.peers.get_mut(&id) {
                peer.subscription_changed();
            }
        }
        state.totals.published += self.published;
        state.totals.dropped += self.expired;
    }
}

impl Group {
    // A publisher waits for its write to complete before its next request.
    // Count independent single-message edits, never packets in a TCP burst.
    fn single_publishers_only(&self) -> bool {
        self.pending.published == self.single_writes as u64
            && self.replies.len() == self.single_writes + self.pending.idle_acks
            && self.pending.ack_grace <= ACK_GRACE
    }

    fn collecting(&self) -> bool {
        self.target > 1 && self.single_writes < self.target && self.single_publishers_only()
    }

    // A FIFO mutex can leave the driver behind hundreds of ready sockets.
    // Once enough independent publishers have joined, let the current writer
    // close an aging batch. Never add a timer or split a publication.
    fn due(&self) -> bool {
        self.replies.len() >= MAX_OPERATIONS
            || self.pending.full()
            || (self.single_writes >= MAX_COLLECT
                && self.single_publishers_only()
                && self.opened.elapsed() >= BUSY_COLLECT_LIMIT)
    }

    async fn flush(mut self) {
        self.pending.fanout.prepare_direct(&self.state);
        let mut changes = mqtt_storage::Batch::default();
        for (id, peer) in &self.pending.admissions {
            Session::stage(&mut changes, id, None, Some(&peer.session));
        }
        self.pending.fanout.stage(&self.state, &mut changes);
        let result = self
            .state
            .commit(changes)
            .await
            .map_err(|e| Arc::<str>::from(format!("{e:#}")));
        if result.is_ok() {
            let width = if self.pending.published == self.single_writes as u64 {
                self.single_writes
            } else {
                0
            };
            self.state.publisher_widths = [width, self.state.publisher_widths[0]];
            self.pending.apply(&mut self.state);
        }
        drop(self.state);
        for reply in self.replies {
            let _ = reply.send(result.clone());
        }
    }
}

impl Router {
    pub(super) async fn write_sessions<T>(
        &self,
        edit: impl FnOnce(&mut State, &mut Pending) -> T,
    ) -> Result<T> {
        self.write_sessions_if(|_, _| true, edit)
            .await?
            .context("unconditional session edit skipped")
    }

    // Check the same snapshot the edit would use. A blocked publisher must
    // neither join the commit nor wake a group still collecting reader ACKs.
    pub(super) async fn write_sessions_if<T>(
        &self,
        ready: impl FnOnce(&State, &Pending) -> bool,
        edit: impl FnOnce(&mut State, &mut Pending) -> T,
    ) -> Result<Option<T>> {
        let mut slot = self.state.writes.lock().await;
        let mut group = match slot.take() {
            Some(group) => group,
            None => {
                let committed = &self.state.committed;
                let (state, queued) = match committed.clone().try_lock_owned() {
                    Ok(state) => (state, false),
                    Err(_) => (committed.clone().lock_owned().await, true),
                };
                Group {
                    opened: tokio::time::Instant::now(),
                    target: publisher_target(state.publisher_widths, queued),
                    state,
                    waiting: false,
                    single_writes: 0,
                    pending: Pending::default(),
                    driver: None,
                    replies: Vec::new(),
                }
            }
        };
        let first = group.replies.is_empty();
        if !ready(&group.state, &group.pending) {
            if !first {
                *slot = Some(group);
            }
            return Ok(None);
        }
        let before = group.pending.published;
        let value = edit(&mut group.state, &mut group.pending);
        if group.pending.published == before + 1 {
            group.single_writes += 1;
        }
        if first
            && group.pending.admissions.is_empty()
            && !group.pending.fanout.sessions.values().any(|s| s.ttl > 0)
        {
            group.pending.apply(&mut group.state);
            return Ok(Some(value));
        }

        let (tx, rx) = oneshot::channel();
        group.replies.push(tx);
        if group.due() {
            // The queued driver is still waiting for this lock. It must not
            // take a subsequent group after we dispatch the full one here.
            if let Some(driver) = group.driver.take() {
                driver.abort();
            }
            tokio::spawn(group.flush());
        } else {
            if first {
                let shared = self.state.clone();
                // Subscribe before releasing the slot, even if the driver
                // isn't polled until after the next writer has joined.
                group.waiting = group.pending.idle_acks == 1 || group.collecting();
                let wake = group.waiting.then(|| {
                    (
                        tokio::time::Instant::now(),
                        group.pending.ack_grace.max(ACK_GRACE),
                        shared.flush_group.clone().notified_owned(),
                    )
                });
                // Let ready publishers and ACKs join the batch even after
                // an idle ACK wake, without adding another timer.
                let data_edit =
                    group.pending.admissions.is_empty() && group.pending.subscriptions.is_empty();
                let driver = tokio::spawn(async move {
                    if let Some((start, grace, wake)) = wake {
                        tokio::pin!(wake);
                        // A full ACK run can join behind a single shared ACK.
                        // Keep the original notification armed across both waits.
                        if tokio::time::timeout_at(start + grace, &mut wake)
                            .await
                            .is_err()
                            && grace < FULL_ACK_GRACE
                        {
                            let full = shared.writes.lock().await.as_ref().is_some_and(|g| {
                                g.pending.ack_grace == FULL_ACK_GRACE
                                    && g.pending.idle_acks == g.replies.len()
                            });
                            if full {
                                let _ = tokio::time::timeout_at(start + FULL_ACK_GRACE, wake).await;
                            }
                        }
                    }
                    if data_edit {
                        tokio::task::yield_now().await;
                    }
                    // Aborting a driver cannot preempt a poll already in progress.
                    // It may only take the group that installed it.
                    let pending = shared.writes.lock().await.take_if(|g| {
                        g.driver
                            .as_ref()
                            .is_some_and(|h| h.id() == tokio::task::id())
                    });
                    if let Some(group) = pending {
                        group.flush().await;
                    }
                });
                group.driver = Some(driver.abort_handle());
            } else if group.waiting
                && group.pending.idle_acks < group.replies.len()
                && !group.collecting()
            {
                group.waiting = false;
                self.state.flush_group.notify_waiters();
            }
            *slot = Some(group);
        }
        drop(slot);
        rx.await?.map_err(|e| anyhow::anyhow!("{e}"))?;
        Ok(Some(value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test(start_paused = true)]
    async fn busy_group_checks_age_only_after_independent_publishes() {
        let mut group = Group {
            opened: tokio::time::Instant::now(),
            state: SharedState::default().committed.lock_owned().await,
            pending: Pending::default(),
            single_writes: MAX_COLLECT,
            target: 0,
            waiting: false,
            driver: None,
            replies: (0..MAX_COLLECT).map(|_| oneshot::channel().0).collect(),
        };
        group.pending.published = MAX_COLLECT as u64;
        assert!(!group.due());
        tokio::time::advance(BUSY_COLLECT_LIMIT - std::time::Duration::from_micros(1)).await;
        assert!(!group.due());
        tokio::time::advance(std::time::Duration::from_micros(1)).await;
        assert!(group.due());
        group.pending.published += 1;
        assert!(!group.due(), "a multi-packet burst must stay together");
        group.pending.published -= 1;
        group.pending.idle_ack(QUEUE_SIZE);
        group.replies.push(oneshot::channel().0);
        assert!(!group.due(), "keep the full ACK grace");
        group.pending.ack_grace = ACK_GRACE;
        assert!(group.due());
        group.single_writes -= 1;
        group.pending.published -= 1;
        group.replies.pop();
        assert!(!group.due());
    }

    #[test]
    fn only_small_recent_publisher_groups_use_a_timer() {
        assert_eq!(publisher_target([0, 0], true), 0);
        assert_eq!(publisher_target([1, 1], false), 1);
        assert_eq!(publisher_target([1, 1], true), MAX_COLLECT);
        assert_eq!(publisher_target([8, 2], false), 8);
        for queued in [false, true] {
            assert_eq!(publisher_target([MAX_COLLECT + 1, 1], queued), 0);
            assert_eq!(publisher_target([1, MAX_COLLECT + 1], queued), 0);
        }
    }

    #[test]
    fn full_window_upgrades_an_ack_group_started_by_a_shared_worker() {
        let mut pending = Pending::default();
        pending.idle_ack(1);
        assert_eq!(pending.ack_grace, ACK_GRACE);
        pending.idle_ack(8);
        assert_eq!(pending.ack_grace, ACK_GRACE);
        pending.idle_ack(QUEUE_SIZE);
        assert!(pending.ack_grace > BURST_ACK_GRACE);
        let full = pending.ack_grace;
        pending.idle_ack(1);
        assert_eq!(pending.ack_grace, full);
        let mut normal = Pending::default();
        normal.idle_ack(8);
        assert_eq!(normal.ack_grace, BURST_ACK_GRACE);
    }
}
