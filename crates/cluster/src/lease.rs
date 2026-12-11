//! Primary lease and failure detection. Callers pass time in as monotonic milliseconds so
//! that tests stay deterministic.

use serde::{Deserialize, Serialize};

/// Monotonic clock milliseconds.
pub type Millis = u64;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseConfig {
    /// Primary lease duration. The primary must fence itself once its lease expires.
    pub lease_ms: Millis,
    /// Margin for clock rate drift between nodes.
    pub max_drift_ms: Millis,
    /// How long the primary may be silent before a failover starts.
    pub failover_timeout_ms: Millis,
}

impl Default for LeaseConfig {
    fn default() -> Self {
        LeaseConfig {
            lease_ms: 3_000,
            max_drift_ms: 500,
            failover_timeout_ms: 5_000,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "failover_timeout ({failover_timeout_ms} ms) must be at least lease + max_drift ({min_ms} ms)"
)]
pub struct LeaseConfigError {
    pub failover_timeout_ms: Millis,
    pub min_ms: Millis,
}

impl LeaseConfig {
    /// Failure detection must fire after the old primary's lease (plus drift margin) has expired,
    /// so the old primary has fenced itself before a new one is promoted.
    pub fn validate(&self) -> Result<(), LeaseConfigError> {
        let min_ms = self.lease_ms + self.max_drift_ms;
        if self.failover_timeout_ms < min_ms {
            return Err(LeaseConfigError {
                failover_timeout_ms: self.failover_timeout_ms,
                min_ms,
            });
        }
        Ok(())
    }
}

/// Primary-side lease.
///
/// The expiry counts from when the renewal request was **sent**, so time spent in flight only
/// makes the lease more conservative.
/// The leader must confirm it is still leader via ReadIndex before answering a renewal;
/// otherwise a just-replaced leader could keep renewing the old primary.
#[derive(Debug, Clone)]
pub struct PrimaryLease {
    lease_ms: Millis,
    expires_at: Option<Millis>,
}

impl PrimaryLease {
    pub fn new(cfg: &LeaseConfig) -> Self {
        PrimaryLease {
            lease_ms: cfg.lease_ms,
            expires_at: None,
        }
    }

    /// The leader acknowledged the renewal request sent at `sent_at`.
    pub fn renew(&mut self, sent_at: Millis) {
        let candidate = sent_at + self.lease_ms;
        self.expires_at = Some(self.expires_at.map_or(candidate, |e| e.max(candidate)));
    }

    pub fn revoke(&mut self) {
        self.expires_at = None;
    }

    pub fn is_valid(&self, now: Millis) -> bool {
        self.expires_at.is_some_and(|e| now < e)
    }
}

/// Leader-side failure detection for the primary.
///
/// A new leader treats its takeover time as the latest heartbeat. That avoids an immediate
/// false positive and waits a full detection period, by which time every lease granted by the
/// previous leader has expired.
#[derive(Debug, Clone)]
pub struct FailureDetector {
    timeout_ms: Millis,
    last_seen: Millis,
}

impl FailureDetector {
    pub fn new(cfg: &LeaseConfig, now: Millis) -> Self {
        FailureDetector {
            timeout_ms: cfg.failover_timeout_ms,
            last_seen: now,
        }
    }

    /// Records a healthy heartbeat from the primary.
    pub fn observe(&mut self, now: Millis) {
        self.last_seen = self.last_seen.max(now);
    }

    pub fn should_fail_over(&self, now: Millis) -> bool {
        now.saturating_sub(self.last_seen) >= self.timeout_ms
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_is_valid() {
        assert_eq!(LeaseConfig::default().validate(), Ok(()));
        let bad = LeaseConfig {
            failover_timeout_ms: 3_000,
            ..LeaseConfig::default()
        };
        assert!(bad.validate().is_err());
    }

    #[test]
    fn lease_counts_from_send_time_and_never_shrinks() {
        let mut lease = PrimaryLease::new(&LeaseConfig::default());
        assert!(!lease.is_valid(0));
        lease.renew(1_000);
        assert!(lease.is_valid(3_999));
        assert!(!lease.is_valid(4_000));
        lease.renew(500); // late, older acknowledgement
        assert!(lease.is_valid(3_999));
        lease.revoke();
        assert!(!lease.is_valid(1_000));
    }

    #[test]
    fn detector_fires_only_after_lease_has_expired() {
        let cfg = LeaseConfig::default();
        let mut lease = PrimaryLease::new(&cfg);
        let mut detector = FailureDetector::new(&cfg, 0);

        // The primary sends a renewal at t=1000 and the leader receives it at t=1100.
        lease.renew(1_000);
        detector.observe(1_100);
        for now in 1_100..10_000 {
            if detector.should_fail_over(now) {
                assert!(!lease.is_valid(now), "lease still valid at {now}");
            }
        }
        assert!(detector.should_fail_over(6_100));
    }
}
