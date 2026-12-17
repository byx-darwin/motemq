//! Broker-owned incidents. A management query never starts or ends an alarm.
use motemq_core::admin::{ListAlarmsRequest, ListAlarmsResponse, MqttAlarm, MqttLimits};
use mqtt_router::{
    AlarmArchive, DEFAULT_ACK_TIMEOUT_MS, DEFAULT_QUEUE_THRESHOLD, Router, SubscriberPressure,
};
use prost::Message;
use std::{
    collections::{BTreeMap, VecDeque},
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

const HISTORY: usize = 200;
const PAGE: usize = 20;

#[derive(Message)]
struct History {
    #[prost(message, repeated, tag = "1")]
    entries: Vec<MqttAlarm>,
}

pub struct Center {
    state: Mutex<State>,
    archive: Option<AlarmArchive>,
    lost: AtomicU64,
    quiet_seconds: u32,
}

#[derive(Default)]
struct State {
    archive_state: &'static str,
    // Connection IDs distinguish different generations of the same MQTT client.
    active: BTreeMap<(&'static str, String), MqttAlarm>,
    events: BTreeMap<&'static str, (Instant, MqttAlarm)>,
    limits: MqttLimits,
    history: VecDeque<MqttAlarm>,
    sequence: u64,
    sampled_ms: u64,
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

impl State {
    fn start(&mut self, kind: &'static str, client: &str, value: u64) -> MqttAlarm {
        self.sequence += 1;
        MqttAlarm {
            id: self.sequence,
            kind: kind.into(),
            client_id: client.into(),
            started_ms: self.sampled_ms,
            last_ms: self.sampled_ms,
            value,
            peak: value,
            ..Default::default()
        }
    }

    fn finish(&mut self, mut alarm: MqttAlarm, reason: &str) {
        alarm.ended_ms = Some(self.sampled_ms);
        alarm.ended_by = reason.into();
        self.history.push_front(alarm);
        self.history.truncate(HISTORY);
        if self.archive_state == "saved" {
            self.archive_state = "pending";
        }
    }

    fn node(&mut self, limits: MqttLimits, lost: u64, quiet: Duration) {
        let prior = std::mem::replace(&mut self.limits, limits);
        let limits = &self.limits;
        let changes = [
            ("auth_failure", limits.auth_failures - prior.auth_failures),
            (
                "auth_throttled",
                limits.throttled_auth - prior.throttled_auth,
            ),
            (
                "connection_rejected",
                (limits.rejected_connections - prior.rejected_connections)
                    + (limits.throttled_connects - prior.throttled_connects),
            ),
            ("connection_lost", lost),
        ];
        let now = Instant::now();
        for (kind, count) in changes {
            if count > 0 {
                let mut alarm = self
                    .events
                    .remove(kind)
                    .map(|(_, alarm)| alarm)
                    .unwrap_or_else(|| self.start(kind, "", 0));
                alarm.value += count;
                alarm.peak = alarm.value;
                alarm.last_ms = self.sampled_ms;
                self.events.insert(kind, (now, alarm));
            } else if self
                .events
                .get(kind)
                .is_some_and(|(last, _)| now.duration_since(*last) >= quiet)
                && let Some((_, alarm)) = self.events.remove(kind)
            {
                self.finish(alarm, "quiet");
            }
        }
    }

    fn subscribers(&mut self, peers: &[SubscriberPressure]) {
        let mut previous = std::mem::take(&mut self.active);
        for peer in peers {
            let wait = peer.oldest.map_or(0, |ack| ack.elapsed_ms);
            for (kind, value, threshold) in [
                ("backlog", peer.queued as u64, DEFAULT_QUEUE_THRESHOLD),
                ("slow_ack", wait, DEFAULT_ACK_TIMEOUT_MS),
            ] {
                if previous.is_empty() && value < u64::from(threshold) {
                    continue;
                }
                let key = (kind, peer.connection_id.clone());
                let prior = previous.remove(&key);
                if value >= u64::from(threshold) {
                    let mut alarm =
                        prior.unwrap_or_else(|| self.start(kind, &peer.client_id, value));
                    alarm.last_ms = self.sampled_ms;
                    alarm.value = value;
                    alarm.peak = alarm.peak.max(value);
                    if kind == "slow_ack"
                        && let Some(ack) = peer.oldest
                    {
                        alarm.packet_id = Some(ack.packet_id.into());
                        alarm.expected = ack.expected.into();
                    }
                    self.active.insert(key, alarm);
                } else if let Some(alarm) = prior {
                    self.finish(alarm, "recovered");
                }
            }
        }
        for (_, alarm) in previous {
            self.finish(alarm, "offline");
        }
    }
}

impl Center {
    pub async fn open(router: &Router, quiet_seconds: u32) -> Self {
        let archive = router.alarm_archive().await;
        let mut state = State {
            archive_state: "saved",
            ..Default::default()
        };
        let restored = if let Some(store) = &archive {
            store.load().await.and_then(|raw| {
                let Some(raw) = raw else {
                    return Ok(History::default());
                };
                let saved = History::decode(raw.as_slice())?;
                anyhow::ensure!(
                    saved.entries.len() <= HISTORY
                        && saved.entries.iter().all(|entry| entry.id != 0
                            && entry.id < u64::MAX / 2
                            && entry.ended_ms.is_some()
                            && entry.client_id.len() <= 128),
                    "invalid alarm archive"
                );
                Ok(saved)
            })
        } else {
            Err(anyhow::anyhow!("no alarm archive"))
        };
        match restored {
            Ok(saved) => {
                state.sequence = saved
                    .entries
                    .iter()
                    .map(|entry| entry.id)
                    .max()
                    .unwrap_or(0);
                state.history = saved.entries.into();
            }
            Err(error) => {
                // Avoid overwriting a failed load with a partial history.
                state.archive_state = "unavailable";
                eprintln!("Alarm history unavailable: {error}");
            }
        }
        Self {
            state: Mutex::new(state),
            archive,
            quiet_seconds,
            lost: AtomicU64::new(0),
        }
    }

    // Only the sampler appends and flushes. No lock crosses a storage operation.
    pub async fn flush(&self) {
        let Some(archive) = &self.archive else {
            return;
        };
        let history = {
            let state = self.state();
            if !matches!(state.archive_state, "pending" | "failed") {
                return;
            }
            History {
                entries: state.history.iter().cloned().collect(),
            }
        };
        match archive.save(history.encode_to_vec()).await {
            Ok(()) => self.state().archive_state = "saved",
            Err(error) => {
                let mut state = self.state();
                if state.archive_state != "failed" {
                    eprintln!("Alarm history write failed: {error}");
                }
                state.archive_state = "failed";
            }
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|error| error.into_inner())
    }

    pub fn active(&self) -> u32 {
        let state = self.state();
        (state.active.len() + state.events.len()) as u32
    }

    pub fn connection_lost(&self) {
        self.lost.fetch_add(1, Ordering::Relaxed);
    }

    pub fn sample(&self, peers: Vec<SubscriberPressure>, limits: MqttLimits) {
        let mut state = self.state();
        state.sampled_ms = now_ms();
        state.subscribers(&peers);
        state.node(
            limits,
            self.lost.swap(0, Ordering::Relaxed),
            Duration::from_secs(self.quiet_seconds.into()),
        );
    }

    pub fn list(&self, input: ListAlarmsRequest) -> ListAlarmsResponse {
        let state = self.state();
        let matches = |item: &&MqttAlarm| {
            (input.kind.is_empty() || item.kind == input.kind)
                && item.client_id.contains(&input.query)
        };
        let mut active: Vec<_> = state
            .active
            .values()
            .chain(state.events.values().map(|(_, alarm)| alarm))
            .filter(matches)
            .collect();
        active.sort_unstable_by_key(|alarm| std::cmp::Reverse(alarm.id));
        let history: Vec<_> = state.history.iter().filter(matches).collect();
        let rows = if input.status == "history" {
            &history
        } else {
            &active
        };
        let page = (input.page as usize).clamp(1, rows.len().div_ceil(PAGE).max(1));
        ListAlarmsResponse {
            alarms: rows
                .iter()
                .skip((page - 1) * PAGE)
                .take(PAGE)
                .copied()
                .cloned()
                .collect(),
            page: page as u32,
            page_size: PAGE as u32,
            total: rows.len() as u32,
            active: active.len() as u32,
            history: history.len() as u32,
            queue_threshold: DEFAULT_QUEUE_THRESHOLD,
            ack_timeout_ms: DEFAULT_ACK_TIMEOUT_MS,
            sampled_ms: state.sampled_ms,
            archive_state: state.archive_state.into(),
            quiet_seconds: self.quiet_seconds,
        }
    }
}
