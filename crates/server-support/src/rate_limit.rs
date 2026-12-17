//! Application-owned counters for endpoint and personal quotas.

use std::{
    error::Error,
    fmt::{self, Display, Formatter},
    future::Future,
    num::NonZeroU64,
};

/// The capacity and duration of one fixed window.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quota {
    capacity: u64,
    window_seconds: NonZeroU64,
}

impl Quota {
    /// Construct a quota. A zero capacity denies every request for the bucket.
    #[must_use]
    pub const fn new(capacity: u64, window_seconds: NonZeroU64) -> Self {
        Self {
            capacity,
            window_seconds,
        }
    }

    /// Number of requests that may be admitted per window.
    #[must_use]
    pub const fn capacity(self) -> u64 {
        self.capacity
    }

    /// Fixed window length in seconds.
    #[must_use]
    pub const fn window_seconds(self) -> NonZeroU64 {
        self.window_seconds
    }
}

/// One application-defined counter key and its quota.
#[derive(Clone, Copy, PartialEq, Eq)]
pub struct Bucket<'a> {
    key: &'a str,
    quota: Quota,
}

impl<'a> Bucket<'a> {
    /// Construct a bucket from a stable application-owned key.
    ///
    /// Keys must be nonempty and distinguish different rules, scopes, and deployments
    /// sharing the same storage. Use an authenticated identity for personal keys.
    #[must_use]
    pub const fn new(key: &'a str, quota: Quota) -> Self {
        Self { key, quota }
    }

    /// Stable key the storage adapter uses to identify the counter.
    #[must_use]
    pub const fn key(self) -> &'a str {
        self.key
    }

    /// Rule the storage adapter applies to this counter.
    #[must_use]
    pub const fn quota(self) -> Quota {
        self.quota
    }
}

impl fmt::Debug for Bucket<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.debug_struct("Bucket")
            .field("quota", &self.quota)
            .finish_non_exhaustive()
    }
}

/// The counters to evaluate together for a single request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Quotas<'a> {
    endpoint: Bucket<'a>,
    personal: Option<Bucket<'a>>,
}

impl<'a> Quotas<'a> {
    /// Build one request quota. Use the same endpoint key for aliases of the same operation.
    ///
    /// Pass a personal bucket only when the application has verified the identity and found a
    /// personal rule. The personal key is the same across that account's endpoints and sessions.
    /// The two bucket keys must address distinct counters in the selected store.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidQuotaKeys`] when a key is empty or both buckets use the same key.
    pub fn new(
        endpoint: Bucket<'a>,
        personal: Option<Bucket<'a>>,
    ) -> Result<Self, InvalidQuotaKeys> {
        if endpoint.key().is_empty()
            || personal
                .is_some_and(|bucket| bucket.key().is_empty() || bucket.key() == endpoint.key())
        {
            return Err(InvalidQuotaKeys);
        }
        Ok(Self { endpoint, personal })
    }

    /// Quota shared by every request to the endpoint.
    #[must_use]
    pub const fn endpoint(self) -> Bucket<'a> {
        self.endpoint
    }

    /// Optional quota shared by the verified account's requests.
    #[must_use]
    pub const fn personal(self) -> Option<Bucket<'a>> {
        self.personal
    }
}

/// At least one required counter key is empty or the two counter keys are identical.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidQuotaKeys;

impl Display for InvalidQuotaKeys {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("quota counter keys must be nonempty and distinct")
    }
}

impl Error for InvalidQuotaKeys {}

/// The layer that rejected a request and its remaining wait in whole seconds.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LimitExceeded {
    /// The endpoint quota blocked the request.
    Endpoint(NonZeroU64),
    /// The authenticated account's quota blocked the request.
    Personal(NonZeroU64),
    /// Both quotas blocked the request.
    Both {
        /// Endpoint wait until the window resets.
        endpoint: NonZeroU64,
        /// Personal wait until the window resets.
        personal: NonZeroU64,
    },
}

impl LimitExceeded {
    /// Time until every rejecting window has expired.
    #[must_use]
    pub const fn retry_after(self) -> NonZeroU64 {
        match self {
            Self::Endpoint(wait) | Self::Personal(wait) => wait,
            Self::Both { endpoint, personal } => {
                if endpoint.get() >= personal.get() {
                    endpoint
                } else {
                    personal
                }
            }
        }
    }
}

/// Result of the atomic counter operation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Decision {
    /// Every requested quota admitted the request and was debited.
    Allowed,
    /// At least one quota denied the request. Neither quota was debited.
    Limited(LimitExceeded),
}

impl Decision {
    /// Longest retry delay if at least one quota denied the request.
    #[must_use]
    pub const fn retry_after(self) -> Option<NonZeroU64> {
        match self {
            Self::Allowed => None,
            Self::Limited(limited) => Some(limited.retry_after()),
        }
    }
}

/// The counter adapter could not make an admission decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StoreUnavailable;

impl Display for StoreUnavailable {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        f.write_str("rate limit counter store is unavailable")
    }
}

impl Error for StoreUnavailable {}

/// Application-supplied storage used to check quotas and record admitted requests.
///
/// Implement both counter checks and all debits in one atomic operation. Use a common clock for a
/// shared store and derive its epoch-aligned windows from the configured duration. A process-local
/// store may start a window on first use. Expire each count at the end of its window. A denied
/// request leaves every count unchanged even when only one bucket is full. Return the individual
/// waits of the blocking buckets.
pub trait CounterStore: Send + Sync {
    /// Decide one request and debit all configured counters only on admission.
    ///
    /// # Errors
    ///
    /// Return [`StoreUnavailable`] if the storage operation fails or its outcome is unknown.
    /// The caller should stop the protected request before running its business operation.
    fn check_and_consume(
        &self,
        quotas: Quotas<'_>,
    ) -> impl Future<Output = Result<Decision, StoreUnavailable>> + Send;
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU64;

    use super::{Bucket, Decision, InvalidQuotaKeys, LimitExceeded, Quota, Quotas};

    #[test]
    fn test_should_reject_empty_or_shared_bucket_keys() {
        let rule = Quota::new(2, NonZeroU64::MIN);
        let endpoint = Bucket::new("endpoint:widgets", rule);
        let empty = Bucket::new("", rule);

        for (first, second) in [
            (empty, None),
            (endpoint, Some(empty)),
            (endpoint, Some(endpoint)),
        ] {
            assert_eq!(Quotas::new(first, second), Err(InvalidQuotaKeys));
        }
    }

    #[test]
    fn test_should_keep_distinct_bucket_keys() -> Result<(), InvalidQuotaKeys> {
        let rule = Quota::new(2, NonZeroU64::MIN);
        let endpoint = Bucket::new("endpoint:widgets", rule);
        let personal = Bucket::new("person:alice", rule);

        let quotas = Quotas::new(endpoint, Some(personal))?;

        assert_eq!(quotas.endpoint(), endpoint);
        assert_eq!(quotas.personal(), Some(personal));
        assert_eq!(Quotas::new(endpoint, None)?.personal(), None);
        Ok(())
    }

    #[test]
    fn test_should_wait_for_both_limited_buckets() {
        let decision = Decision::Limited(LimitExceeded::Both {
            endpoint: NonZeroU64::MIN,
            personal: NonZeroU64::new(7).unwrap_or(NonZeroU64::MIN),
        });

        assert_eq!(decision.retry_after().map(NonZeroU64::get), Some(7));
        assert_eq!(Decision::Allowed.retry_after(), None);
    }
}
