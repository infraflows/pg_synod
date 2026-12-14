//! Election: freeze -> collect -> elect.
//!
//! [`decide`] is a pure function. The Raft leader uses it to decide when to propose `Elect`,
//! and [`crate::ClusterState::apply`] runs it again to validate the proposal.
//!
//! `decide` returns a result as soon as coverage holds. The leader may wait a short grace
//! period for more reports to pick a better node; e.g. a switchover should wait for the target.

use std::cmp::Reverse;
use std::collections::BTreeSet;

use crate::member::Role;
use crate::state::{ClusterState, Phase, TransitionKind};
use crate::types::{NodeId, WalPosition};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Decision {
    /// No primary transition is in the collecting phase.
    Idle,
    /// Reports do not yet cover every commit; keep waiting.
    Wait { gaps: Vec<CoverageGap> },
    Elect {
        winner: NodeId,
        expected: WalPosition,
    },
    /// Coverage holds, but no node holding the newest WAL can be elected; electing any other node
    /// would lose data, so an operator must step in.
    Blocked(BlockReason),
}

/// Unmet coverage condition of one sync config.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CoverageGap {
    pub config_version: u64,
    pub have: usize,
    /// `None` means the config is asynchronous (k = 0) and only the old primary's report can
    /// cover it.
    pub need: Option<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BlockReason {
    NoElectableHolder {
        holders: Vec<NodeId>,
        best: WalPosition,
    },
}

pub fn decide(state: &ClusterState) -> Decision {
    let (Some(t), Some(sync)) = (&state.transition, &state.sync) else {
        return Decision::Idle;
    };
    if t.phase != Phase::Collecting {
        return Decision::Idle;
    }

    let reporters: BTreeSet<NodeId> = t.reports.keys().copied().collect();
    // When the old primary itself reports, its WAL is a superset of every commit. A standby
    // cluster commits nothing of its own, so it needs no coverage: the leader waits for the
    // live members' reports and the most advanced one leads, catching up from the upstream.
    if !reporters.contains(&t.from) && state.upstream.is_none() {
        let gaps: Vec<CoverageGap> = sync
            .active()
            .filter(|c| !c.is_covered_by(&reporters))
            .map(|c| CoverageGap {
                config_version: c.version,
                have: c.reports_from(&reporters),
                need: c.reports_needed(),
            })
            .collect();
        if !gaps.is_empty() {
            return Decision::Wait { gaps };
        }
    }

    // Take the maximum only over nodes that may hold commits: the old primary, voters, and members
    // of active sync configs. Any other learner may be ahead, but its extra WAL cannot be
    // committed and is rewound when it rejoins.
    let relevant = |id: NodeId| {
        id == t.from
            || sync.involves(id)
            || state
                .members
                .get(&id)
                .is_some_and(|m| m.role == Role::Voter)
    };
    let relevant_reports = || t.reports.iter().filter(|(id, _)| relevant(**id));
    let Some(best) = relevant_reports().map(|(_, p)| *p).max() else {
        // Coverage implies at least one relevant report; this is only defensive.
        return Decision::Wait { gaps: Vec::new() };
    };
    let holders: Vec<NodeId> = relevant_reports()
        .filter(|(_, p)| **p == best)
        .map(|(id, _)| *id)
        .collect();

    let target = match t.kind {
        TransitionKind::Switchover { target } => Some(target),
        TransitionKind::Failover => None,
    };
    // Tie-breaks among the holders of the most WAL: the switchover target, then the better
    // zone, then not the old primary (avoids flapping), then higher weight, then lower id. A
    // zone never outweighs WAL: only holders are compared. In maintenance mode the old
    // primary comes right after the target instead: a primary restarted in place (safe boot
    // brings it back as a standby) takes office again rather than handing over.
    let paused = state.failover_paused;
    let winner = holders
        .iter()
        .copied()
        .filter(|id| state.is_electable(*id))
        .max_by_key(|id| {
            let m = &state.members[id];
            let zone_rank = state.zone_priority.rank(&m.zone);
            (
                Some(*id) == target,
                paused && *id == t.from,
                Reverse(zone_rank),
                !paused && *id != t.from,
                m.weight,
                Reverse(*id),
            )
        });

    match winner {
        Some(winner) => Decision::Elect {
            winner,
            expected: best,
        },
        None => Decision::Blocked(BlockReason::NoElectableHolder { holders, best }),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::member::AdminState;
    use crate::state::Command;
    use crate::state::tests::{cluster, member, pos};
    use crate::types::{Lsn, Term, TimelineId};

    fn report(s: &mut ClusterState, node: u64, lsn: u64) {
        let term = s.latest_term();
        s.apply(Command::ReportFrozen {
            term,
            node: NodeId(node),
            position: pos(lsn),
        })
        .unwrap();
    }

    fn failover(n: u64) -> ClusterState {
        let mut s = cluster(n);
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        s
    }

    fn elect(winner: u64, lsn: u64) -> Decision {
        Decision::Elect {
            winner: NodeId(winner),
            expected: pos(lsn),
        }
    }

    #[test]
    fn idle_without_collecting_transition() {
        assert_eq!(decide(&cluster(3)), Decision::Idle);
    }

    #[test]
    fn three_nodes_need_both_standbys() {
        let mut s = failover(3);
        report(&mut s, 3, 100);
        assert_eq!(
            decide(&s),
            Decision::Wait {
                gaps: vec![CoverageGap {
                    config_version: 3,
                    have: 1,
                    need: Some(2)
                }]
            }
        );
        report(&mut s, 2, 80);
        assert_eq!(decide(&s), elect(3, 100));
    }

    #[test]
    fn five_nodes_need_a_majority_of_standbys() {
        let mut s = failover(5);
        report(&mut s, 2, 10);
        report(&mut s, 3, 30);
        assert!(matches!(decide(&s), Decision::Wait { .. }));
        report(&mut s, 5, 20);
        assert_eq!(decide(&s), elect(3, 30));
    }

    #[test]
    fn old_primary_report_alone_is_sufficient() {
        let mut s = failover(3);
        report(&mut s, 1, 120);
        assert_eq!(decide(&s), elect(1, 120));
        report(&mut s, 2, 120);
        assert_eq!(
            decide(&s),
            elect(2, 120),
            "prefer a non-old-primary on ties"
        );
    }

    #[test]
    fn unconfirmed_config_must_also_be_covered() {
        let mut s = cluster(3);
        // pg3 becomes a learner: new config S={pg2}, old config S={pg2,pg3} still unconfirmed.
        s.apply(Command::SetRole {
            id: NodeId(3),
            role: crate::Role::Learner,
        })
        .unwrap();
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        report(&mut s, 2, 50);
        assert!(matches!(decide(&s), Decision::Wait { gaps } if gaps.len() == 1));
        // pg3 may still hold commits from the old config, so its position counts and it is electable.
        report(&mut s, 3, 70);
        assert_eq!(decide(&s), elect(3, 70));
    }

    #[test]
    fn learner_outside_sync_configs_is_ignored() {
        let mut s = cluster(3);
        s.apply(Command::AddMember(
            member(4).with_role(crate::Role::Learner),
        ))
        .unwrap();
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        report(&mut s, 4, 999);
        report(&mut s, 2, 50);
        report(&mut s, 3, 40);
        assert_eq!(decide(&s), elect(2, 50));
    }

    #[test]
    fn maintenance_holder_blocks_instead_of_losing_data() {
        let mut s = failover(3);
        s.apply(Command::SetAdmin {
            id: NodeId(2),
            admin: AdminState::Maintenance,
        })
        .unwrap();
        report(&mut s, 2, 100);
        report(&mut s, 3, 90);
        assert_eq!(
            decide(&s),
            Decision::Blocked(BlockReason::NoElectableHolder {
                holders: vec![NodeId(2)],
                best: pos(100)
            })
        );
    }

    #[test]
    fn preferred_zone_breaks_ties_before_weight_but_never_beats_wal() {
        let mut s = failover(4);
        for (id, zone) in [(2, "dc2"), (3, "dc1"), (4, "dc1")] {
            s.apply(Command::SetZone {
                id: NodeId(id),
                zone: zone.into(),
            })
            .unwrap();
        }
        s.apply(Command::SetWeight {
            id: NodeId(2),
            weight: 90,
        })
        .unwrap();
        s.apply(Command::SetZonePriority(crate::state::ZonePriority {
            zones: vec!["dc1".into(), "dc2".into()],
            failback_after_ms: None,
        }))
        .unwrap();
        report(&mut s, 2, 100);
        report(&mut s, 3, 100);
        report(&mut s, 4, 90);
        assert_eq!(decide(&s), elect(3, 100), "dc1 over the heavier dc2 member");

        let mut behind = failover(4);
        for (id, zone) in [(2, "dc2"), (3, "dc1")] {
            behind
                .apply(Command::SetZone {
                    id: NodeId(id),
                    zone: zone.into(),
                })
                .unwrap();
        }
        behind.zone_priority.zones = vec!["dc1".into()];
        report(&mut behind, 2, 100);
        report(&mut behind, 3, 90);
        report(&mut behind, 4, 90);
        assert_eq!(
            decide(&behind),
            elect(2, 100),
            "the only holder of the most WAL"
        );
    }

    #[test]
    fn weight_breaks_ties() {
        let mut s = failover(3);
        s.apply(Command::SetWeight {
            id: NodeId(3),
            weight: 90,
        })
        .unwrap();
        report(&mut s, 2, 100);
        report(&mut s, 3, 100);
        assert_eq!(decide(&s), elect(3, 100));
    }

    #[test]
    fn newer_timeline_wins_over_larger_lsn() {
        let mut s = cluster(3);
        // Complete one failover first to move to timeline 2.
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        report(&mut s, 2, 100);
        report(&mut s, 3, 100);
        s.apply(Command::Elect {
            term: Term(2),
            winner: NodeId(2),
            expected: pos(100),
        })
        .unwrap();
        s.apply(Command::Promoted {
            term: Term(2),
            node: NodeId(2),
            timeline: TimelineId(2),
            history: vec![crate::state::tests::switch(1, 2, 100)],
        })
        .unwrap();
        let version = s.sync.as_ref().unwrap().current.version;
        s.apply(Command::ConfirmSync { version }).unwrap();

        s.apply(Command::BeginFailover { term: Term(3) }).unwrap();
        let stale = WalPosition {
            timeline: TimelineId(1),
            lsn: Lsn(500),
        };
        let fresh = WalPosition {
            timeline: TimelineId(2),
            lsn: Lsn(120),
        };
        s.apply(Command::ReportFrozen {
            term: Term(3),
            node: NodeId(1),
            position: stale,
        })
        .unwrap();
        s.apply(Command::ReportFrozen {
            term: Term(3),
            node: NodeId(3),
            position: fresh,
        })
        .unwrap();
        assert_eq!(
            decide(&s),
            Decision::Elect {
                winner: NodeId(3),
                expected: fresh
            }
        );
    }

    #[test]
    fn switchover_prefers_target_and_falls_back_when_it_lags() {
        let mut s = cluster(3);
        s.apply(Command::BeginSwitchover {
            term: Term(2),
            target: NodeId(3),
        })
        .unwrap();
        report(&mut s, 1, 200);
        report(&mut s, 2, 200);
        report(&mut s, 3, 200);
        assert_eq!(decide(&s), elect(3, 200));

        let mut lagging = cluster(3);
        lagging
            .apply(Command::BeginSwitchover {
                term: Term(2),
                target: NodeId(3),
            })
            .unwrap();
        report(&mut lagging, 1, 200);
        report(&mut lagging, 2, 200);
        report(&mut lagging, 3, 150);
        assert_eq!(decide(&lagging), elect(2, 200));
    }

    #[test]
    fn maintenance_mode_keeps_a_restarted_primary() {
        // Normally the standby wins a tie with the old primary.
        let mut s = failover(3);
        report(&mut s, 1, 120);
        report(&mut s, 2, 120);
        assert_eq!(decide(&s), elect(2, 120));

        // Paused, the primary that restarted in place takes office again, even against a
        // better zone.
        let mut s = cluster(3);
        s.apply(Command::SetFailoverPaused { paused: true })
            .unwrap();
        s.apply(Command::SetZone {
            id: NodeId(2),
            zone: "dc1".into(),
        })
        .unwrap();
        s.apply(Command::SetZonePriority(crate::ZonePriority {
            zones: vec!["dc1".into()],
            failback_after_ms: None,
        }))
        .unwrap();
        s.apply(Command::BeginFailover { term: Term(2) }).unwrap();
        report(&mut s, 1, 120);
        report(&mut s, 2, 120);
        assert_eq!(decide(&s), elect(1, 120));
        // WAL still comes first: a standby ahead of it wins.
        report(&mut s, 3, 130);
        assert_eq!(decide(&s), elect(3, 130));

        // A switchover's target still wins.
        let mut s = cluster(3);
        s.apply(Command::SetFailoverPaused { paused: true })
            .unwrap();
        s.apply(Command::BeginSwitchover {
            term: Term(2),
            target: NodeId(3),
        })
        .unwrap();
        for node in [1, 2, 3] {
            report(&mut s, node, 200);
        }
        assert_eq!(decide(&s), elect(3, 200));
    }
}
