//! Process-wide MQTT limits. All transports share the same admission budget.
use anyhow::{Result, ensure};
use motemq_core::admin::MqttLimits;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard},
    time::Instant,
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

const SECOND: u64 = 1_000_000_000;
const MINUTE: u64 = 60 * SECOND;

// One token costs a period in nanoseconds. Keep fractional credit between
// attempts and use monotonic time so wall-clock corrections cannot create a burst.
#[derive(Default)]
struct Bucket {
    debt: u64,
    last: Option<Instant>,
}

impl Bucket {
    fn available(&mut self, now: Instant, rate: u32, period: u64) -> bool {
        let elapsed = self.last.replace(now).map_or(0, |last| {
            now.saturating_duration_since(last)
                .as_nanos()
                .min(u128::from(period)) as u64
        });
        self.debt = self.debt.saturating_sub(elapsed * u64::from(rate));
        self.debt + period <= period * u64::from(rate)
    }
}

#[derive(Default)]
struct State {
    rejected_connections: u64,
    throttled_connects: u64,
    throttled_publishes: u64,
    auth_failures: u64,
    throttled_auth: u64,
    connect: Bucket,
    publish: Bucket,
    publishers: HashMap<String, Bucket>,
    auth: HashMap<String, FailureBudget>,
}

pub struct Limits {
    state: Mutex<State>,
    connect_per_second: u32,
    publish_per_second: u32,
    account_publish_per_second: u32,
    auth_failures_per_minute: u32,
    pub(crate) max_connections: u32,
    connections: Arc<Semaphore>,
}

pub(crate) fn setting(key: &str, default: u32, min: u32, max: u32) -> Result<u32> {
    let Some(value) = std::env::var_os(key) else {
        return Ok(default);
    };
    value
        .to_str()
        .filter(|s| s.bytes().all(|b| b.is_ascii_digit()))
        .and_then(|s| s.parse().ok())
        .filter(|n| (min..=max).contains(n))
        .ok_or_else(|| anyhow::anyhow!("{key} must be an integer from {min} to {max}"))
}

impl Limits {
    pub fn from_env() -> Result<Self> {
        const AUTH: &str = "MOTEMQ_LIMIT_AUTH_FAILURES_PER_MINUTE";
        const ACCOUNT: &str = "MOTEMQ_LIMIT_ACCOUNT_PUBLISH_PER_SECOND";
        const PUBLISH: &str = "MOTEMQ_LIMIT_PUBLISH_PER_SECOND";
        const CONNECT: &str = "MOTEMQ_LIMIT_CONNECT_PER_SECOND";
        const CONNECTIONS: &str = "MOTEMQ_LIMIT_CONNECTIONS";
        for (key, _) in std::env::vars_os() {
            let key = key.to_string_lossy();
            ensure!(
                !key.starts_with("MOTEMQ_LIMIT")
                    || matches!(
                        key.as_ref(),
                        CONNECTIONS | CONNECT | PUBLISH | ACCOUNT | AUTH
                    ),
                "unknown MQTT limit setting {key}"
            );
        }
        let max_connections = setting(CONNECTIONS, 256, 1, mqtt_router::MAX_SESSIONS as u32)?;
        Ok(Self {
            state: Mutex::default(),
            auth_failures_per_minute: setting(AUTH, 0, 0, 1_000_000)?,
            account_publish_per_second: setting(ACCOUNT, 0, 0, 1_000_000)?,
            publish_per_second: setting(PUBLISH, 0, 0, 1_000_000)?,
            connect_per_second: setting(CONNECT, 0, 0, 1_000_000)?,
            max_connections,
            connections: Arc::new(Semaphore::new(max_connections as usize)),
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    pub fn snapshot(&self) -> MqttLimits {
        let state = self.state();
        MqttLimits {
            max_connections: self.max_connections,
            occupied_connections: self.max_connections
                - self.connections.available_permits() as u32,
            connect_per_second: self.connect_per_second,
            publish_per_second: self.publish_per_second,
            account_publish_per_second: self.account_publish_per_second,
            auth_failures_per_minute: self.auth_failures_per_minute,
            rejected_connections: state.rejected_connections,
            throttled_connects: state.throttled_connects,
            throttled_publishes: state.throttled_publishes,
            auth_failures: state.auth_failures,
            throttled_auth: state.throttled_auth,
        }
    }

    pub fn try_connection(&self) -> Option<OwnedSemaphorePermit> {
        match self.connections.clone().try_acquire_owned() {
            Ok(permit) => Some(permit),
            Err(_) => {
                self.state().rejected_connections += 1;
                None
            }
        }
    }

    // The router supplies an authenticated account, never a free-form Client ID.
    // Charge both budgets together or neither. No lock is held across I/O.
    pub fn publish(&self, name: &str) -> bool {
        let per_user = self.account_publish_per_second;
        let total = self.publish_per_second;
        if total == 0 && per_user == 0 {
            return true;
        }
        let mut state = self.state();
        let now = Instant::now();
        if total != 0 && !state.publish.available(now, total, SECOND) {
            state.throttled_publishes += 1;
            return false;
        }
        if per_user != 0 {
            let bucket = match state.publishers.get_mut(name) {
                Some(bucket) => bucket,
                None => state.publishers.entry(name.to_owned()).or_default(),
            };
            if !bucket.available(now, per_user, SECOND) {
                state.throttled_publishes += 1;
                return false;
            }
            bucket.debt += SECOND;
        }
        if total != 0 {
            state.publish.debt += SECOND;
        }
        true
    }

    // Only known accounts have individual buckets. Unrecognized names share
    // one bucket, so client input can never grow this map without bound.
    pub async fn authenticate(
        &self,
        router: &mqtt_router::Router,
        name: &str,
    ) -> Option<Attempt<'_>> {
        let key = if self.auth_failures_per_minute != 0 && router.known(name).await {
            name
        } else {
            ""
        };
        self.reserve(key)
    }

    pub fn reserve(&self, name: &str) -> Option<Attempt<'_>> {
        let mut attempt = Attempt {
            limits: self,
            key: None,
            failed: false,
        };
        let rate = self.auth_failures_per_minute;
        if rate != 0 {
            let key = name.to_owned();
            let mut state = self.state();
            let budget = state.auth.entry(key.clone()).or_default();
            if !budget
                .failures
                .available(Instant::now(), rate - budget.pending, MINUTE)
            {
                state.throttled_auth += 1;
                return None;
            }
            budget.pending += 1;
            attempt.key = Some(key);
        }
        Some(attempt)
    }

    pub fn connect(&self) -> bool {
        if self.connect_per_second == 0 {
            return true;
        }
        let mut state = self.state();
        if !state
            .connect
            .available(Instant::now(), self.connect_per_second, SECOND)
        {
            state.throttled_connects += 1;
            return false;
        }
        state.connect.debt += SECOND;
        true
    }
}

#[derive(Default)]
struct FailureBudget {
    failures: Bucket,
    pending: u32,
}

// Reserve a slot before password verification. Concurrent attempts cannot
// all spend the last slot. Cancellation and non-credential errors release it.
pub struct Attempt<'a> {
    limits: &'a Limits,
    key: Option<String>,
    failed: bool,
}

impl Attempt<'_> {
    pub fn fail(mut self) {
        self.failed = true;
    }
}

impl Drop for Attempt<'_> {
    fn drop(&mut self) {
        if !self.failed && self.key.is_none() {
            return;
        }
        let mut state = self.limits.state();
        if self.failed {
            state.auth_failures += 1;
        }
        if let Some(key) = &self.key
            && let Some(budget) = state.auth.get_mut(key)
        {
            budget.pending -= 1;
            if self.failed {
                budget.failures.available(
                    Instant::now(),
                    self.limits.auth_failures_per_minute,
                    MINUTE,
                );
                budget.failures.debt += MINUTE;
            }
        }
    }
}
