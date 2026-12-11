//! Quorum sync replication config (`synchronous_standby_names = 'ANY k (...)'`) and how to
//! change it safely.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use crate::member::{Member, Role};
use crate::types::NodeId;

/// A sync config: a commit on the primary waits for any `k` of `standbys` to confirm the flush.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncConfig {
    /// Monotonically increasing version, referenced by `ConfirmSync`.
    pub version: u64,
    pub standbys: BTreeSet<NodeId>,
    pub k: usize,
}

impl SyncConfig {
    /// Default k: `max(1, ⌊s/2⌋)` where s is the number of sync candidates; 0 when s = 0 (fully
    /// asynchronous).
    ///
    /// With d = s + 1 data nodes and k = ⌊s/2⌋, writes survive k standby failures, and a lossless
    /// failover survives the primary plus k − 1 standbys failing together.
    /// For d = 2, k = 1 favors RPO = 0 (like MGR, which blocks writes without a majority).
    pub fn default_k(s: usize) -> usize {
        if s == 0 { 0 } else { (s / 2).max(1) }
    }

    /// Sync config with `primary` as the primary: S is every voter except the primary.
    pub fn for_primary(version: u64, primary: NodeId, members: &BTreeMap<NodeId, Member>) -> Self {
        let standbys: BTreeSet<NodeId> = members
            .values()
            .filter(|m| m.role == Role::Voter && m.id != primary)
            .map(|m| m.id)
            .collect();
        let k = Self::default_k(standbys.len());
        SyncConfig {
            version,
            standbys,
            k,
        }
    }

    /// Minimum number of reports from `standbys` for a lossless failover: |S| − k + 1.
    ///
    /// Committed data is on at least k sync standbys, so any |S| − k + 1 standbys intersect them.
    /// With k = 0 commits depend on no standby and only the old primary's own report can cover
    /// them, so this returns `None`.
    pub fn reports_needed(&self) -> Option<usize> {
        (self.k > 0).then(|| self.standbys.len() + 1 - self.k)
    }

    /// How many of `reporters` are sync standbys of this config.
    pub fn reports_from(&self, reporters: &BTreeSet<NodeId>) -> usize {
        self.standbys.intersection(reporters).count()
    }

    /// Whether `reporters` cover every commit made under this config.
    pub fn is_covered_by(&self, reporters: &BTreeSet<NodeId>) -> bool {
        self.reports_needed()
            .is_some_and(|need| self.reports_from(reporters) >= need)
    }

    /// Whether two configs have the same quorum rule (ignoring the version).
    pub fn same_quorum(&self, other: &SyncConfig) -> bool {
        self.k == other.k && self.standbys == other.standbys
    }
}

/// The current sync config plus older configs the primary has not yet confirmed as passed.
///
/// Until the primary rewrites synchronous_standby_names and reloads, it still commits under
/// the old config, and WAL written before the reload was only acknowledged under it. So until
/// the primary confirms that k standbys of the new config have passed the switch point,
/// a failover must satisfy the coverage condition of every unconfirmed config as well.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SyncState {
    pub current: SyncConfig,
    /// Unconfirmed configs, oldest first.
    pub unconfirmed: Vec<SyncConfig>,
}

impl SyncState {
    pub fn new(current: SyncConfig) -> Self {
        SyncState {
            current,
            unconfirmed: Vec::new(),
        }
    }

    /// Every config whose coverage condition still applies: the current one plus unconfirmed ones.
    pub fn active(&self) -> impl Iterator<Item = &SyncConfig> {
        std::iter::once(&self.current).chain(self.unconfirmed.iter())
    }

    /// Whether any active config lists `id` as a sync standby.
    pub fn involves(&self, id: NodeId) -> bool {
        self.active().any(|c| c.standbys.contains(&id))
    }

    /// Switches to `next`. Does nothing, not even bump the version, if the quorum rule is unchanged.
    pub fn transition_to(&mut self, next: SyncConfig) {
        if self.current.same_quorum(&next) {
            return;
        }
        let previous = std::mem::replace(&mut self.current, next);
        self.unconfirmed.push(previous);
    }

    /// The primary confirms `version` is in effect and has passed the switch point. Only the
    /// current version is accepted; returns whether it was.
    pub fn confirm(&mut self, version: u64) -> bool {
        if self.current.version != version {
            return false;
        }
        self.unconfirmed.clear();
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg(standbys: &[u64], k: usize) -> SyncConfig {
        SyncConfig {
            version: 1,
            standbys: standbys.iter().map(|&i| NodeId(i)).collect(),
            k,
        }
    }

    fn ids(ids: &[u64]) -> BTreeSet<NodeId> {
        ids.iter().map(|&i| NodeId(i)).collect()
    }

    #[test]
    fn default_k_matches_majority_durability() {
        let ks: Vec<usize> = (0..=6).map(SyncConfig::default_k).collect();
        // d = 1..=7 data nodes
        assert_eq!(ks, [0, 1, 1, 1, 2, 2, 3]);
    }

    #[test]
    fn coverage_needs_s_minus_k_plus_one() {
        // 5 data nodes: 4 sync candidates, k = 2, so 3 reports are needed.
        let c = cfg(&[2, 3, 4, 5], 2);
        assert_eq!(c.reports_needed(), Some(3));
        assert!(!c.is_covered_by(&ids(&[2, 3])));
        assert!(
            !c.is_covered_by(&ids(&[2, 3, 9])),
            "non-members do not count"
        );
        assert!(c.is_covered_by(&ids(&[2, 3, 5])));
    }

    #[test]
    fn async_config_can_never_be_covered() {
        assert_eq!(cfg(&[], 0).reports_needed(), None);
        assert!(!cfg(&[2], 0).is_covered_by(&ids(&[2])));
    }

    #[test]
    fn transition_keeps_old_config_until_confirmed() {
        let mut s = SyncState::new(cfg(&[2, 3], 1));
        s.transition_to(SyncConfig {
            version: 2,
            ..cfg(&[2, 3], 1)
        });
        assert!(s.unconfirmed.is_empty(), "same quorum is a no-op");
        assert_eq!(s.current.version, 1);

        s.transition_to(SyncConfig {
            version: 2,
            ..cfg(&[2], 1)
        });
        assert_eq!(s.active().count(), 2);
        assert!(s.involves(NodeId(3)));

        assert!(!s.confirm(1), "stale version is rejected");
        assert!(s.confirm(2));
        assert!(!s.involves(NodeId(3)));
    }
}
