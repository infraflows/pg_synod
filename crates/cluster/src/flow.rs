//! Flow control: slows down writers on the primary while the sync quorum falls behind in
//! replay, which bounds how long a promotion waits for replay and how long BEFORE reads wait.
//!
//! The lag that matters is the k-th smallest replay lag among the connected standbys of the
//! current sync config: with k of them close, the next primary is close too. When fewer than k
//! are connected, synchronous replication already holds commits back and flow control stays
//! out of the way.

use std::time::Duration;

use crate::types::Lsn;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FlowConfig {
    /// Replay lag in bytes above which writers are slowed down; 0 turns flow control off.
    pub max_lag: u64,
    /// Delay per committing write transaction at twice `max_lag` and beyond.
    pub max_delay: Duration,
}

/// The k-th smallest replay lag, in bytes, among connected sync standbys; `None` when fewer
/// than k are connected or k is 0.
pub fn quorum_replay_lag(
    k: usize,
    flush: Lsn,
    replay: impl IntoIterator<Item = Lsn>,
) -> Option<u64> {
    if k == 0 {
        return None;
    }
    let mut lags: Vec<u64> = replay
        .into_iter()
        .map(|lsn| flush.0.saturating_sub(lsn.0))
        .collect();
    lags.sort_unstable();
    lags.get(k - 1).copied()
}

/// The delay committing write transactions currently get. Each update moves it halfway to a
/// target proportional to how far the lag is above the limit, so it neither jumps nor lingers.
#[derive(Debug, Clone, Default)]
pub struct FlowControl {
    delay: Duration,
}

/// Delays shorter than this are not worth a sleep.
const MIN_DELAY: Duration = Duration::from_micros(100);

impl FlowControl {
    pub fn delay(&self) -> Duration {
        self.delay
    }

    pub fn update(&mut self, config: &FlowConfig, lag: Option<u64>) -> Duration {
        let target = match lag {
            Some(lag) if config.max_lag > 0 && lag > config.max_lag => {
                let over = (lag - config.max_lag) as f64 / config.max_lag as f64;
                config.max_delay.mul_f64(over.min(1.0))
            }
            _ => Duration::ZERO,
        };
        self.delay = (self.delay + target) / 2;
        if self.delay < MIN_DELAY {
            self.delay = if target.is_zero() {
                Duration::ZERO
            } else {
                target.min(MIN_DELAY)
            };
        }
        self.delay
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CONFIG: FlowConfig = FlowConfig {
        max_lag: 1_000,
        max_delay: Duration::from_millis(100),
    };

    #[test]
    fn quorum_lag_is_the_kth_smallest_of_connected_standbys() {
        let replay = [Lsn(9_000), Lsn(5_000), Lsn(9_900)];
        assert_eq!(quorum_replay_lag(1, Lsn(10_000), replay), Some(100));
        assert_eq!(quorum_replay_lag(2, Lsn(10_000), replay), Some(1_000));
        assert_eq!(
            quorum_replay_lag(4, Lsn(10_000), replay),
            None,
            "too few connected"
        );
        assert_eq!(
            quorum_replay_lag(0, Lsn(10_000), replay),
            None,
            "asynchronous"
        );
        assert_eq!(
            quorum_replay_lag(1, Lsn(10), [Lsn(20)]),
            Some(0),
            "replay ahead of a stale flush"
        );
    }

    #[test]
    fn delay_follows_the_lag_smoothly_and_settles_at_zero() {
        let mut flow = FlowControl::default();
        assert_eq!(flow.update(&CONFIG, Some(900)), Duration::ZERO);
        // Twice the limit: heads for the full delay, halfway each update.
        assert_eq!(flow.update(&CONFIG, Some(2_000)), Duration::from_millis(50));
        assert_eq!(flow.update(&CONFIG, Some(2_000)), Duration::from_millis(75));
        for _ in 0..20 {
            flow.update(&CONFIG, Some(10_000));
        }
        assert!(flow.delay() <= CONFIG.max_delay);
        assert!(flow.delay() > Duration::from_millis(99));
        // Back under the limit: decays to exactly zero.
        for _ in 0..20 {
            flow.update(&CONFIG, Some(10));
        }
        assert_eq!(flow.delay(), Duration::ZERO);
    }

    #[test]
    fn off_or_unknown_lag_means_no_delay() {
        let mut flow = FlowControl::default();
        flow.update(&CONFIG, Some(5_000));
        let off = FlowConfig {
            max_lag: 0,
            ..CONFIG
        };
        for _ in 0..20 {
            flow.update(&off, Some(5_000));
        }
        assert_eq!(flow.delay(), Duration::ZERO);
        flow.update(&CONFIG, Some(5_000));
        for _ in 0..20 {
            flow.update(&CONFIG, None);
        }
        assert_eq!(flow.delay(), Duration::ZERO);
    }
}
