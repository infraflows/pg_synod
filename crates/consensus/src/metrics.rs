//! Prometheus metrics in the text exposition format (version 0.0.4), served at `/metrics` by
//! the HTTP endpoints. Every member reports itself; the Raft leader also reports every
//! member's latest heartbeat, since only it receives them.

use std::fmt::Write;

use cluster::{Role, SyncMode};
use openraft::async_runtime::WatchReceiver;

use crate::http::View;
use crate::node::Inner;

pub(crate) const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Roles `synod_role` reports, one of which is 1.
const ROLES: [&str; 6] = [
    "primary",
    "replica",
    "standby",
    "read-write",
    "witness",
    "down",
];

pub(crate) fn render(inner: &Inner, view: &View) -> String {
    let mut out = Exposition::default();
    let metrics = inner.raft.metrics().borrow_watched().clone();
    let state = &view.state;
    let flag = |b: bool| if b { 1.0 } else { 0.0 };

    out.gauge(
        "synod_up",
        "Whether the pg_synod node is running.",
        [(vec![], 1.0)],
    );
    let name = view.member().map(|m| m.name.clone()).unwrap_or_default();
    let zone = view.member().map(|m| m.zone.clone()).unwrap_or_default();
    out.gauge(
        "synod_node_info",
        "This node's identity.",
        [(
            vec![
                ("node_id", inner.id.to_string()),
                ("name", name),
                ("zone", zone),
                ("cluster", state.cluster_id.clone().unwrap_or_default()),
            ],
            1.0,
        )],
    );
    let role = view.role();
    out.gauge(
        "synod_role",
        "This node's role: 1 for the current one.",
        ROLES.map(|r| (vec![("role", r.to_owned())], flag(r == role))),
    );
    out.gauge(
        "synod_lease_valid",
        "Whether this node holds the primary lease.",
        [(vec![], flag(view.lease_valid))],
    );

    let leader = metrics.current_leader == Some(inner.id);
    out.gauge(
        "synod_raft_leader",
        "Whether this node is the Raft leader.",
        [(vec![], flag(leader))],
    );
    out.gauge(
        "synod_raft_term",
        "Current Raft term.",
        [(vec![], metrics.current_term as f64)],
    );
    out.gauge(
        "synod_raft_last_log_index",
        "Index of the last entry in this node's Raft log.",
        [(vec![], metrics.last_log_index.unwrap_or(0) as f64)],
    );
    out.gauge(
        "synod_raft_last_applied_index",
        "Index of the last Raft entry applied to the state machine.",
        [(vec![], metrics.last_applied.map_or(0, |id| id.index) as f64)],
    );

    if let Some(epoch) = &state.epoch {
        out.gauge(
            "synod_cluster_primary_id",
            "Node id of the cluster's primary.",
            [(vec![], epoch.primary.0 as f64)],
        );
        out.gauge(
            "synod_cluster_term",
            "Primary term; it grows with every failover or switchover.",
            [(vec![], epoch.term.0 as f64)],
        );
        out.gauge(
            "synod_cluster_timeline",
            "Timeline of the primary's epoch.",
            [(vec![], f64::from(epoch.timeline.0))],
        );
    }
    out.gauge(
        "synod_transition_in_progress",
        "Whether a failover or switchover is in progress.",
        [(vec![], flag(state.transition.is_some()))],
    );
    let count = |role: Role| state.members.values().filter(|m| m.role == role).count() as f64;
    out.gauge(
        "synod_members",
        "Cluster members by role.",
        [
            ("voter", Role::Voter),
            ("learner", Role::Learner),
            ("witness", Role::Witness),
        ]
        .map(|(label, role)| (vec![("role", label.to_owned())], count(role))),
    );
    if let Some(sync) = &state.sync {
        out.gauge(
            "synod_sync_quorum_k",
            "Standby acknowledgements every commit waits for.",
            [(vec![], sync.current.k as f64)],
        );
        out.gauge(
            "synod_sync_standbys",
            "Standbys in the current sync config.",
            [(vec![], sync.current.standbys.len() as f64)],
        );
        out.gauge(
            "synod_sync_unconfirmed_configs",
            "Older sync configs still waiting for the new quorum to catch up.",
            [(vec![], sync.unconfirmed.len() as f64)],
        );
    }
    out.gauge(
        "synod_sync_relaxed",
        "Whether relaxed sync mode is on.",
        [(vec![], flag(state.sync_mode == SyncMode::Relaxed))],
    );
    out.gauge(
        "synod_sync_degraded",
        "Whether replication is degraded to asynchronous (relaxed mode only).",
        [(vec![], flag(state.sync_degraded))],
    );
    out.gauge(
        "synod_failover_paused",
        "Whether maintenance mode pauses automatic failover and failback.",
        [(vec![], flag(state.failover_paused))],
    );

    out.gauge(
        "synod_pg_up",
        "Whether PostgreSQL reports its status.",
        [(vec![], flag(view.local.is_some()))],
    );
    if let Some(local) = &view.local {
        out.gauge(
            "synod_pg_in_recovery",
            "Whether PostgreSQL is in recovery.",
            [(vec![], flag(local.in_recovery))],
        );
        out.gauge(
            "synod_pg_wal_receiver_streaming",
            "Whether the wal_receiver is streaming.",
            [(vec![], flag(local.wal_receiver_streaming))],
        );
        if let Some(position) = local.position {
            out.gauge(
                "synod_pg_timeline",
                "Timeline of the last flushed WAL record.",
                [(vec![], f64::from(position.timeline))],
            );
            out.gauge(
                "synod_pg_flush_lsn_bytes",
                "Flushed (on a standby: received) WAL position.",
                [(vec![], position.lsn as f64)],
            );
        }
        out.gauge(
            "synod_pg_replay_lsn_bytes",
            "Replayed WAL position.",
            [(vec![], local.replay_lsn as f64)],
        );
        out.gauge(
            "synod_archive_waiting_segments",
            "WAL segments waiting for this server's archiver.",
            [(vec![], f64::from(local.archive_waiting))],
        );
        out.gauge(
            "synod_archive_stalled_seconds",
            "How long the oldest waiting segment has waited without the archiver moving on.",
            [(vec![], local.archive_stalled_ms as f64 / 1_000.0)],
        );
        out.gauge(
            "synod_archive_stalled",
            "Whether that is longer than synod.archive_stall_timeout.",
            [(vec![], flag(local.archive_stalled))],
        );
        out.gauge(
            "synod_archive_failed_count",
            "Failed archive_command runs since the archiver statistics were reset.",
            [(vec![], local.archive_failed_count as f64)],
        );
        out.gauge(
            "synod_archive_slot_retained_bytes",
            "WAL the synod_archive slot keeps on this node until the primary archives it.",
            [(vec![], local.archive_slot_retained_bytes as f64)],
        );
    }
    if let Some(archived) = state.archived {
        out.gauge(
            "synod_cluster_archived_lsn_bytes",
            "Every WAL segment before this position is archived, as the primary last reported.",
            [(vec![], archived.0 as f64)],
        );
    }

    if leader {
        let peers = inner.peer_statuses();
        let primary_lsn = state
            .epoch
            .as_ref()
            .and_then(|e| peers.get(&e.primary.0))
            .and_then(|(_, s)| s.position)
            .map(|p| p.lsn);
        let named = |id: &u64| {
            let name = state
                .members
                .get(&cluster::NodeId(*id))
                .map_or_else(|| id.to_string(), |m| m.name.clone());
            vec![("member", name)]
        };
        out.gauge(
            "synod_member_heartbeat_age_seconds",
            "Seconds since each member's latest heartbeat (Raft leader only).",
            peers
                .iter()
                .map(|(id, (age, _))| (named(id), *age as f64 / 1_000.0)),
        );
        out.gauge(
            "synod_member_flush_lsn_bytes",
            "Each member's flushed WAL position (Raft leader only).",
            peers
                .iter()
                .filter_map(|(id, (_, s))| s.position.map(|p| (named(id), p.lsn as f64))),
        );
        out.gauge(
            "synod_member_replay_lsn_bytes",
            "Each member's replayed WAL position (Raft leader only).",
            peers
                .iter()
                .map(|(id, (_, s))| (named(id), s.replay_lsn as f64)),
        );
        out.gauge(
            "synod_member_archive_waiting_segments",
            "WAL segments waiting for each member's archiver (Raft leader only).",
            peers
                .iter()
                .map(|(id, (_, s))| (named(id), f64::from(s.archive_waiting))),
        );
        out.gauge(
            "synod_member_archive_stalled",
            "Whether each member's archiver is stalled (Raft leader only).",
            peers
                .iter()
                .map(|(id, (_, s))| (named(id), flag(s.archive_stalled))),
        );
        out.gauge(
            "synod_member_archive_slot_retained_bytes",
            "WAL each member's synod_archive slot keeps (Raft leader only).",
            peers
                .iter()
                .map(|(id, (_, s))| (named(id), s.archive_slot_retained_bytes as f64)),
        );
        if let Some(primary_lsn) = primary_lsn {
            out.gauge(
                "synod_member_replay_lag_bytes",
                "How far each standby's replay is behind the primary's flush position (Raft leader only).",
                peers
                    .iter()
                    .filter(|(_, (_, s))| s.in_recovery)
                    .map(|(id, (_, s))| (named(id), primary_lsn.saturating_sub(s.replay_lsn) as f64)),
            );
        }
    }

    if let Some(extra) = &inner.extra_metrics {
        out.out.push_str(&extra.render());
    }
    out.out
}

#[derive(Default)]
struct Exposition {
    out: String,
}

impl Exposition {
    fn gauge<I>(&mut self, name: &str, help: &str, samples: I)
    where
        I: IntoIterator<Item = (Vec<(&'static str, String)>, f64)>,
    {
        let _ = writeln!(self.out, "# HELP {name} {help}\n# TYPE {name} gauge");
        for (labels, value) in samples {
            self.out.push_str(name);
            if !labels.is_empty() {
                let rendered: Vec<String> = labels
                    .iter()
                    .map(|(k, v)| format!("{k}=\"{}\"", escape_label(v)))
                    .collect();
                let _ = write!(self.out, "{{{}}}", rendered.join(","));
            }
            let _ = writeln!(self.out, " {value}");
        }
    }
}

fn escape_label(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// One gauge in the exposition format, for embedders that add metrics of their own.
pub fn gauge_text(name: &str, help: &str, value: f64) -> String {
    format!("# HELP {name} {help}\n# TYPE {name} gauge\n{name} {value}\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn renders_samples_with_escaped_labels() {
        let mut out = Exposition::default();
        out.gauge(
            "x_total",
            "An example.",
            [(vec![("name", "a\"b\\c".to_owned())], 2.5), (vec![], 1.0)],
        );
        assert_eq!(
            out.out,
            "# HELP x_total An example.\n# TYPE x_total gauge\nx_total{name=\"a\\\"b\\\\c\"} 2.5\nx_total 1\n"
        );
        assert_eq!(
            gauge_text("y", "Why.", 0.0),
            "# HELP y Why.\n# TYPE y gauge\ny 0\n"
        );
    }
}
