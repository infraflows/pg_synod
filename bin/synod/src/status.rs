//! `synod status`: the cluster as one member sees it, with a health verdict.
//!
//! The status comes from `synod.v1.AdminService/GetStatus`. Member heartbeats only reach the
//! Raft leader; a member that is not the leader forwards the request to it.

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::path::Path;
use std::time::Duration;

use protocol::convert::{admin_state_from_i32, role_from_i32};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;
use serde::Serialize;

/// A member whose last heartbeat is older than this is reported unreachable. Heartbeats are
/// sent every 500 ms.
const STALE_MS: u64 = 3_000;

#[derive(Debug, Serialize)]
pub struct StatusView {
    pub cluster_id: String,
    pub raft_leader: Option<String>,
    pub primary: Option<String>,
    pub term: Option<u64>,
    pub timeline: Option<u32>,
    pub sync: Option<SyncView>,
    pub transition: Option<TransitionView>,
    pub members: Vec<MemberView>,
    /// Zones in order of preference for the primary.
    pub zone_priority: Vec<String>,
    pub failback_after_ms: Option<u64>,
    /// Cluster-wide PostgreSQL settings.
    pub settings: BTreeMap<String, String>,
    /// Cluster feature level, and members whose software supports a higher one (a rolling
    /// upgrade in progress).
    pub level: u32,
    pub upgraded: Vec<String>,
    /// Maintenance mode: no automatic failover or failback.
    pub failover_paused: bool,
    /// The rolling restart in progress.
    pub restart: Option<RestartView>,
    /// Standby cluster: the conninfo its standby leader replicates from.
    pub upstream: Option<String>,
    /// Slots kept for external consumers, with the primary's latest reported position.
    pub external_slots: BTreeMap<String, Option<String>>,
    /// Archiving with archive_mode = on: everything before this position is archived.
    pub archived: Option<String>,
    pub health: Health,
}

#[derive(Debug, Serialize)]
pub struct SyncView {
    pub synchronous_standby_names: String,
    pub unconfirmed_changes: usize,
    /// strict or relaxed.
    pub mode: String,
    /// Relaxed mode only: the primary commits without waiting for any standby.
    pub degraded: bool,
}

#[derive(Debug, Serialize)]
pub struct TransitionView {
    pub kind: String,
    pub term: u64,
    pub phase: String,
    pub from: String,
    pub winner: Option<String>,
    pub reports: BTreeMap<String, String>,
}

#[derive(Debug, Serialize)]
pub struct MemberView {
    pub id: u64,
    pub name: String,
    pub role: String,
    pub zone: String,
    pub admin: String,
    /// primary, streaming, standby (in recovery, not streaming), read-write (out of recovery
    /// but not the recorded primary), witness or unreachable.
    pub state: String,
    pub position: Option<String>,
    /// Bytes of WAL behind the primary, when both are on the same timeline.
    pub lag_bytes: Option<u64>,
    pub last_seen_ms: Option<u64>,
    /// Settings that take effect once this member restarts.
    pub pending_restart: Vec<String>,
    /// WAL segments waiting for this member's archiver.
    pub archive_waiting: u32,
    /// How long the oldest of them has waited without the archiver moving on.
    pub archive_stalled_ms: u64,
    /// WAL this member's synod_archive slot keeps until the primary archives it.
    pub archive_slot_retained_bytes: u64,
}

#[derive(Debug, Serialize)]
pub struct RestartView {
    /// The member restarting now.
    pub current: Option<String>,
    /// Members still to restart, in order, `current` first while it restarts.
    pub remaining: Vec<String>,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
pub struct Health {
    pub healthy: bool,
    pub problems: Vec<String>,
}

/// A duration for people: `45s`, `6m 10s`, `2h 5m`.
fn duration_text(ms: u64) -> String {
    let s = ms / 1_000;
    match s {
        0..60 => format!("{s}s"),
        60..3_600 => format!("{}m {}s", s / 60, s % 60),
        _ => format!("{}h {}m", s / 3_600, s % 3_600 / 60),
    }
}

fn position_text(p: &pb::WalPosition) -> String {
    cluster::WalPosition::from(*p).to_string()
}

pub fn view(status: &pb::GetStatusResponse) -> StatusView {
    let names: BTreeMap<u64, String> = status
        .members
        .iter()
        .filter_map(|m| m.member.as_ref())
        .map(|m| (m.id, m.name.clone()))
        .collect();
    let name = |id: u64| {
        names
            .get(&id)
            .cloned()
            .unwrap_or_else(|| format!("node {id}"))
    };
    let primary_id = status.epoch.map(|e| e.primary_id);
    // A standby cluster's epoch primary is its standby leader, in recovery.
    let standby_cluster = status.upstream.is_some();
    let primary_position = status
        .members
        .iter()
        .find(|m| m.member.as_ref().map(|x| x.id) == primary_id)
        .and_then(|m| m.status.as_ref())
        .filter(|s| !s.in_recovery || standby_cluster)
        .and_then(|s| s.position);

    let mut problems = Vec::new();
    if status.epoch.is_none() {
        problems.push("the cluster is not bootstrapped".to_owned());
    }
    if status.raft_leader_id == 0 {
        problems.push("there is no Raft leader".to_owned());
    }

    let transition = status.transition.as_ref().map(|t| {
        let kind = if t.switchover_target_id != 0 {
            format!("switchover to {}", name(t.switchover_target_id))
        } else {
            "failover".to_owned()
        };
        let phase = match pb::TransitionPhase::try_from(t.phase) {
            Ok(pb::TransitionPhase::Draining) => "draining",
            Ok(pb::TransitionPhase::Collecting) => "collecting",
            Ok(pb::TransitionPhase::Promoting) => "promoting",
            _ => "unknown",
        };
        problems.push(format!("{kind} in progress (term {}, {phase})", t.term));
        TransitionView {
            kind,
            term: t.term,
            phase: phase.to_owned(),
            from: name(t.from_id),
            winner: (t.winner_id != 0).then(|| name(t.winner_id)),
            reports: t
                .reports
                .iter()
                .map(|(id, p)| (name(*id), position_text(p)))
                .collect(),
        }
    });

    let mut members = Vec::new();
    for entry in &status.members {
        let Some(m) = &entry.member else { continue };
        let role = role_from_i32(m.role).ok();
        let reachable = entry
            .status
            .as_ref()
            .filter(|_| entry.last_seen_ms <= STALE_MS);
        let is_primary = Some(m.id) == primary_id;
        let state = match (role, reachable) {
            (Some(cluster::Role::Witness), _) => "witness",
            (_, None) => "unreachable",
            (_, Some(s)) if is_primary && standby_cluster && s.in_recovery => "standby-leader",
            (_, Some(s)) if !s.in_recovery && is_primary => "primary",
            (_, Some(s)) if !s.in_recovery => "read-write",
            (_, Some(s)) if s.wal_receiver_streaming => "streaming",
            _ => "standby",
        };
        if transition.is_none() {
            match state {
                "unreachable" if is_primary => {
                    problems.push(format!("primary {} is unreachable", m.name))
                }
                "unreachable" => problems.push(format!("{} is unreachable", m.name)),
                "standby" if is_primary => {
                    problems.push(format!("primary {} is in recovery", m.name))
                }
                "standby" => problems.push(format!("{} is not streaming", m.name)),
                "read-write" => {
                    problems.push(format!("{} accepts writes but is not the primary", m.name))
                }
                "standby-leader" if !reachable.is_some_and(|s| s.wal_receiver_streaming) => {
                    problems.push(format!(
                        "standby leader {} is not streaming from the upstream",
                        m.name
                    ))
                }
                _ => {}
            }
        }
        if let Some(s) = reachable.filter(|s| s.archive_stalled) {
            problems.push(format!(
                "archiving on {} has made no progress for {}: {} WAL segment(s) wait, and the \
                 standbys keep them too (check archive_command and pg_stat_archiver)",
                m.name,
                duration_text(s.archive_stalled_ms),
                s.archive_waiting
            ));
        }
        let position = reachable.and_then(|s| s.position);
        let lag_bytes = match (position, primary_position) {
            (Some(p), Some(primary)) if !is_primary && p.timeline == primary.timeline => {
                Some(primary.lsn.saturating_sub(p.lsn))
            }
            _ => None,
        };
        members.push(MemberView {
            id: m.id,
            name: m.name.clone(),
            role: role
                .map_or("unknown", |r| match r {
                    cluster::Role::Voter => "voter",
                    cluster::Role::Learner => "learner",
                    cluster::Role::Witness => "witness",
                })
                .to_owned(),
            zone: m.zone.clone(),
            admin: match admin_state_from_i32(m.admin) {
                Ok(cluster::AdminState::Online) => "online",
                Ok(cluster::AdminState::Maintenance) => "maintenance",
                Err(_) => "unknown",
            }
            .to_owned(),
            state: state.to_owned(),
            position: position.as_ref().map(position_text),
            lag_bytes,
            last_seen_ms: entry.status.as_ref().map(|_| entry.last_seen_ms),
            pending_restart: reachable
                .map(|s| s.pending_restart.clone())
                .unwrap_or_default(),
            archive_waiting: reachable.map_or(0, |s| s.archive_waiting),
            archive_stalled_ms: reachable.map_or(0, |s| s.archive_stalled_ms),
            archive_slot_retained_bytes: reachable.map_or(0, |s| s.archive_slot_retained_bytes),
        });
    }

    let sync = status.sync.as_ref().map(|s| {
        if s.degraded {
            problems.push(
                "replication is degraded to asynchronous: recent commits exist only on the primary"
                    .to_owned(),
            );
        }
        if !s.unconfirmed.is_empty() {
            problems.push(format!(
                "{} sync configuration change(s) not yet confirmed by the primary",
                s.unconfirmed.len()
            ));
        }
        SyncView {
            synchronous_standby_names: s
                .current
                .as_ref()
                .map(|c| c.rendered.clone())
                .unwrap_or_default(),
            unconfirmed_changes: s.unconfirmed.len(),
            mode: match pb::SyncMode::try_from(s.mode) {
                Ok(pb::SyncMode::Relaxed) => "relaxed",
                _ => "strict",
            }
            .to_owned(),
            degraded: s.degraded,
        }
    });

    if status.failover_paused {
        problems.push(
            "automatic failover is paused (maintenance mode): if the primary fails, no standby \
             takes over until it is resumed (synod resume, or SELECT synod.resume())"
                .to_owned(),
        );
    }

    let priority = status.zone_priority.clone().unwrap_or_default();
    if let Some(first) = priority.zones.first()
        && transition.is_none()
        && let Some(primary) = status
            .members
            .iter()
            .filter_map(|m| m.member.as_ref())
            .find(|m| Some(m.id) == primary_id)
        && &primary.zone != first
    {
        let zone = if primary.zone.is_empty() {
            "no zone"
        } else {
            &primary.zone
        };
        problems.push(format!(
            "primary {} runs in {zone}, not in the preferred zone {first}",
            primary.name
        ));
    }

    StatusView {
        cluster_id: status.cluster_id.clone(),
        raft_leader: (status.raft_leader_id != 0).then(|| name(status.raft_leader_id)),
        primary: primary_id.map(name),
        term: status.epoch.map(|e| e.term),
        timeline: status.epoch.map(|e| e.timeline),
        sync,
        transition,
        members,
        zone_priority: priority.zones,
        failback_after_ms: Some(priority.failback_after_ms).filter(|ms| *ms > 0),
        settings: status.settings.clone().into_iter().collect(),
        level: status.cluster_level.max(1),
        upgraded: status
            .members
            .iter()
            .filter_map(|m| m.member.as_ref())
            .filter(|m| m.level > status.cluster_level.max(1))
            .map(|m| m.name.clone())
            .collect(),
        failover_paused: status.failover_paused,
        external_slots: status
            .external_slots
            .iter()
            .map(|(name, lsn)| {
                (
                    name.clone(),
                    (*lsn != 0).then(|| cluster::Lsn(*lsn).to_string()),
                )
            })
            .collect(),
        archived: status.archived_lsn.map(|lsn| cluster::Lsn(lsn).to_string()),
        upstream: status.upstream.as_ref().map(|u| match &u.slot {
            Some(slot) => format!("{} (slot {slot})", u.conninfo),
            None => u.conninfo.clone(),
        }),
        restart: status.restart.as_ref().map(|r| RestartView {
            current: (r.current_id != 0).then(|| name(r.current_id)),
            remaining: r.remaining_ids.iter().map(|id| name(*id)).collect(),
        }),
        health: Health {
            healthy: problems.is_empty(),
            problems,
        },
    }
}

pub fn render_text(view: &StatusView) -> String {
    let dash = || "-".to_owned();
    let mut out = String::new();
    let _ = writeln!(
        out,
        "cluster     {}   raft leader {}",
        if view.cluster_id.is_empty() {
            "-"
        } else {
            &view.cluster_id
        },
        view.raft_leader.clone().unwrap_or_else(dash)
    );
    let _ = writeln!(
        out,
        "primary     {}   term {}   timeline {}",
        view.primary.clone().unwrap_or_else(dash),
        view.term.map_or_else(dash, |t| t.to_string()),
        view.timeline.map_or_else(dash, |t| t.to_string())
    );
    if let Some(sync) = &view.sync {
        let names = match sync.synchronous_standby_names.as_str() {
            "" => "(asynchronous)",
            names => names,
        };
        let pending = match sync.unconfirmed_changes {
            0 => String::new(),
            n => format!("   ({n} change(s) pending)"),
        };
        let mode = if sync.degraded {
            "   [relaxed, degraded]".to_owned()
        } else {
            format!("   [{}]", sync.mode)
        };
        let _ = writeln!(out, "sync        {names}{mode}{pending}");
    }
    match &view.transition {
        None => {
            let _ = writeln!(out, "transition  none");
        }
        Some(t) => {
            let winner = t
                .winner
                .as_ref()
                .map_or_else(String::new, |w| format!(", winner {w}"));
            let _ = writeln!(
                out,
                "transition  {} (term {}, {}, replacing {}{winner})",
                t.kind, t.term, t.phase, t.from
            );
            for (member, position) in &t.reports {
                let _ = writeln!(out, "            reported {member} at {position}");
            }
        }
    }
    if let Some(upstream) = &view.upstream {
        let _ = writeln!(out, "upstream    {upstream}   [standby cluster]");
    }
    if !view.external_slots.is_empty() {
        let slots: Vec<String> = view
            .external_slots
            .iter()
            .map(|(name, lsn)| match lsn {
                Some(lsn) => format!("{name} at {lsn}"),
                None => name.clone(),
            })
            .collect();
        let _ = writeln!(out, "ext. slots  {}", slots.join(", "));
    }
    if let Some(archived) = &view.archived {
        let waiting: Vec<String> = view
            .members
            .iter()
            .filter(|m| m.archive_waiting > 0)
            .map(|m| format!("{} on {}", m.archive_waiting, m.name))
            .collect();
        let _ = if waiting.is_empty() {
            writeln!(out, "archive     archived up to {archived}")
        } else {
            writeln!(
                out,
                "archive     archived up to {archived}; segments waiting: {}",
                waiting.join(", ")
            )
        };
    }
    if view.failover_paused {
        let _ = writeln!(out, "maintenance automatic failover paused");
    }
    if let Some(r) = &view.restart {
        let line = match &r.current {
            Some(current) => {
                let rest: Vec<&str> = r
                    .remaining
                    .iter()
                    .filter(|m| *m != current)
                    .map(String::as_str)
                    .collect();
                if rest.is_empty() {
                    format!("{current} restarting")
                } else {
                    format!("{current} restarting, then {}", rest.join(", "))
                }
            }
            None => format!(
                "next {} (once every member streams)",
                r.remaining.join(", ")
            ),
        };
        let _ = writeln!(out, "restart     {line}");
    }
    let upgrade = if view.upgraded.is_empty() {
        String::new()
    } else {
        format!(
            "   (upgrade in progress: {} on a newer release)",
            view.upgraded.join(", ")
        )
    };
    let _ = writeln!(out, "level       {}{upgrade}", view.level);
    if !view.zone_priority.is_empty() {
        let failback = view.failback_after_ms.map_or_else(
            || "   (no failback)".to_owned(),
            |ms| format!("   (failback after {}s)", ms as f64 / 1000.0),
        );
        let _ = writeln!(
            out,
            "zones       {}{failback}",
            view.zone_priority.join(" > ")
        );
    }
    if !view.settings.is_empty() {
        let settings: Vec<String> = view
            .settings
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect();
        let _ = writeln!(out, "settings    {}", settings.join(", "));
    }
    out.push('\n');

    let header = [
        "ID", "NAME", "ROLE", "ZONE", "ADMIN", "STATE", "POSITION", "LAG", "SEEN",
    ]
    .map(String::from);
    let rows: Vec<[String; 9]> = view
        .members
        .iter()
        .map(|m| {
            [
                m.id.to_string(),
                m.name.clone(),
                m.role.clone(),
                if m.zone.is_empty() {
                    dash()
                } else {
                    m.zone.clone()
                },
                m.admin.clone(),
                m.state.clone(),
                m.position.clone().unwrap_or_else(dash),
                m.lag_bytes.map_or_else(dash, |b| format!("{b} B")),
                m.last_seen_ms
                    .map_or_else(dash, |ms| format!("{:.1}s ago", ms as f64 / 1000.0)),
            ]
        })
        .collect();
    let widths: Vec<usize> = (0..9)
        .map(|i| {
            rows.iter()
                .map(|r| r[i].len())
                .chain([header[i].len()])
                .max()
                .unwrap_or(0)
        })
        .collect();
    for row in std::iter::once(&header).chain(rows.iter()) {
        let line: Vec<String> = row
            .iter()
            .zip(&widths)
            .map(|(cell, w)| format!("{cell:<w$}"))
            .collect();
        let _ = writeln!(out, "{}", line.join("  ").trim_end());
    }
    for m in view
        .members
        .iter()
        .filter(|m| !m.pending_restart.is_empty())
    {
        let _ = writeln!(
            out,
            "{} needs a restart for: {}",
            m.name,
            m.pending_restart.join(", ")
        );
    }
    out.push('\n');

    if view.health.healthy {
        out.push_str("health      ok\n");
    } else {
        out.push_str("health      degraded\n");
        for problem in &view.health.problems {
            let _ = writeln!(out, "            - {problem}");
        }
    }
    out
}

/// Calls GetStatus on the member at `address`.
pub fn fetch(
    address: &str,
    transport: &consensus::Transport,
    timeout: Duration,
) -> Result<pb::GetStatusResponse, String> {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot create runtime: {e}"))?;
    runtime.block_on(async {
        let endpoint = transport
            .endpoint(address)?
            .connect_timeout(timeout)
            .timeout(timeout);
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| format!("cannot reach {address}: {e}"))?;
        AdminServiceClient::new(transport.authenticated(channel))
            .get_status(pb::GetStatusRequest {})
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| format!("{address}: {}", status.message()))
    })
}

/// `synod.local_address` as set in the data directory's configuration; postgresql.auto.conf
/// wins over postgresql.conf, and a later line over an earlier one, as in PostgreSQL.
pub fn address_from_config(pgdata: &Path) -> Result<String, String> {
    config_setting(pgdata, "synod.local_address")
        .ok_or_else(|| format!("synod.local_address is not set in {}", pgdata.display()))
}

/// The cluster secret the member in `pgdata` uses, from synod.auth_secret_file; a relative path
/// is taken from the data directory.
pub fn secret_from_config(pgdata: &Path) -> Result<Option<consensus::ClusterSecret>, String> {
    config_setting(pgdata, "synod.auth_secret_file")
        .map(|file| consensus::ClusterSecret::from_file(&pgdata.join(file)))
        .transpose()
}

/// The TLS the member in `pgdata` uses, from its synod.tls_* settings; relative paths are taken
/// from the data directory.
pub fn tls_from_config(pgdata: &Path) -> Result<consensus::Transport, String> {
    let path = |name| config_setting(pgdata, name).map(|v| pgdata.join(v));
    let (ca, cert, key) = (
        path("synod.tls_ca_file"),
        path("synod.tls_cert_file"),
        path("synod.tls_key_file"),
    );
    consensus::Transport::from_files(ca.as_deref(), cert.as_deref(), key.as_deref())
}

/// The last non-empty value of `name` in postgresql.conf, then postgresql.auto.conf.
pub fn config_setting(pgdata: &Path, name: &str) -> Option<String> {
    let mut found = None;
    for file in ["postgresql.conf", "postgresql.auto.conf"] {
        let Ok(text) = std::fs::read_to_string(pgdata.join(file)) else {
            continue;
        };
        for (setting, value) in text.lines().filter_map(parse_setting) {
            if setting == name {
                found = Some(value);
            }
        }
    }
    found.filter(|v| !v.is_empty())
}

/// Parses one configuration line into (lowercased name, value); `None` for anything else.
pub(crate) fn parse_setting(line: &str) -> Option<(String, String)> {
    let line = line.trim();
    if line.is_empty() || line.starts_with('#') {
        return None;
    }
    let split = line.find(|c: char| c == '=' || c.is_whitespace())?;
    let name = line[..split].to_ascii_lowercase();
    let rest = line[split..]
        .trim_start()
        .strip_prefix('=')
        .unwrap_or(&line[split..])
        .trim_start();
    let value = if rest.starts_with('\'') {
        // Find the closing quote, skipping doubled quotes and backslash escapes.
        let bytes = rest.as_bytes();
        let mut i = 1;
        while i < bytes.len() {
            match bytes[i] {
                b'\\' => i += 2,
                b'\'' if bytes.get(i + 1) == Some(&b'\'') => i += 2,
                b'\'' => break,
                _ => i += 1,
            }
        }
        cluster::render::unquote_guc_string(rest.get(..=i)?)?
    } else {
        rest.split(|c: char| c.is_whitespace() || c == '#')
            .next()?
            .to_owned()
    };
    Some((name, value))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn member(id: u64, role: cluster::Role) -> pb::Member {
        cluster::Member::new(id, format!("pg{id}"), format!("10.0.0.{id}:7432"), "host=x")
            .with_role(role)
            .into()
    }

    fn node(in_recovery: bool, streaming: bool, timeline: u32, lsn: u64) -> pb::NodeStatus {
        pb::NodeStatus {
            in_recovery,
            position: Some(pb::WalPosition { timeline, lsn }),
            replay_lsn: lsn,
            wal_receiver_streaming: streaming,
            pending_restart: Vec::new(),
            ..Default::default()
        }
    }

    fn entry(m: pb::Member, status: Option<pb::NodeStatus>, seen: u64) -> pb::MemberStatus {
        pb::MemberStatus {
            member: Some(m),
            status,
            last_seen_ms: seen,
        }
    }

    /// pg1 primary, pg2 streaming 100 bytes behind, pg3 streaming learner.
    fn healthy() -> pb::GetStatusResponse {
        pb::GetStatusResponse {
            cluster_id: "demo".into(),
            members: vec![
                entry(
                    member(1, cluster::Role::Voter),
                    Some(node(false, false, 3, 1_000)),
                    100,
                ),
                entry(
                    member(2, cluster::Role::Voter),
                    Some(node(true, true, 3, 900)),
                    200,
                ),
                entry(
                    member(3, cluster::Role::Learner),
                    Some(node(true, true, 3, 1_000)),
                    300,
                ),
            ],
            epoch: Some(pb::Epoch {
                primary_id: 1,
                term: 3,
                timeline: 3,
            }),
            sync: Some(pb::SyncStatus {
                current: Some(pb::SyncConfig {
                    version: 4,
                    standby_ids: vec![2],
                    k: 1,
                    rendered: r#"ANY 1 ("pg2")"#.into(),
                }),
                unconfirmed: vec![],
                mode: pb::SyncMode::Strict.into(),
                degraded: false,
            }),
            transition: None,
            raft_leader_id: 2,
            settings: Default::default(),
            zone_priority: None,
            failover_paused: false,
            restart: None,
            upstream: None,
            external_slots: Default::default(),
            archived_lsn: None,
            cluster_level: 1,
        }
    }

    #[test]
    fn a_stalled_archiver_is_a_problem() {
        let mut s = healthy();
        s.archived_lsn = Some(0x3000000);
        let primary = s.members[0].status.as_mut().unwrap();
        primary.archive_waiting = 12;
        primary.archive_stalled_ms = 370_000;
        let v = view(&s);
        assert!(v.health.healthy, "not past the timeout: {:?}", v.health);
        let text = render_text(&v);
        assert!(
            text.contains("archive     archived up to 0/3000000; segments waiting: 12 on pg1"),
            "{text}"
        );

        s.members[0].status.as_mut().unwrap().archive_stalled = true;
        let v = view(&s);
        assert!(!v.health.healthy);
        assert!(
            v.health.problems[0]
                .starts_with("archiving on pg1 has made no progress for 6m 10s: 12 WAL segment(s)"),
            "{:?}",
            v.health
        );
    }

    #[test]
    fn healthy_cluster() {
        let v = view(&healthy());
        assert_eq!(
            v.health,
            Health {
                healthy: true,
                problems: vec![]
            }
        );
        assert_eq!(v.primary.as_deref(), Some("pg1"));
        assert_eq!(v.raft_leader.as_deref(), Some("pg2"));
        let states: Vec<&str> = v.members.iter().map(|m| m.state.as_str()).collect();
        assert_eq!(states, ["primary", "streaming", "streaming"]);
        assert_eq!(v.members[1].lag_bytes, Some(100));
        assert_eq!(
            v.members[0].lag_bytes, None,
            "no lag for the primary itself"
        );

        let text = render_text(&v);
        assert!(
            text.contains("primary     pg1   term 3   timeline 3"),
            "{text}"
        );
        assert!(text.contains("100 B"), "{text}");
        assert!(text.ends_with("health      ok\n"), "{text}");
    }

    #[test]
    fn zones_and_settings_are_shown_and_a_primary_outside_the_preferred_zone_is_a_problem() {
        let mut s = healthy();
        for (m, zone) in s.members.iter_mut().zip(["dc2", "dc1", "dc1"]) {
            m.member.as_mut().unwrap().zone = zone.into();
        }
        s.settings.insert("work_mem".into(), "64MB".into());
        s.zone_priority = Some(pb::ZonePriority {
            zones: vec!["dc1".into(), "dc2".into()],
            failback_after_ms: 60_000,
        });
        let v = view(&s);
        assert_eq!(
            v.health.problems,
            ["primary pg1 runs in dc2, not in the preferred zone dc1"]
        );
        let text = render_text(&v);
        assert!(
            text.contains("zones       dc1 > dc2   (failback after 60s)"),
            "{text}"
        );
        assert!(text.contains("settings    work_mem=64MB"), "{text}");
        assert!(text.contains("pg2   voter    dc1"), "{text}");
    }

    #[test]
    fn a_rolling_upgrade_is_shown_but_is_not_a_problem() {
        let mut s = healthy();
        s.members[1].member.as_mut().unwrap().level = 2;
        let v = view(&s);
        assert!(v.health.healthy);
        assert_eq!(v.upgraded, ["pg2"]);
        let text = render_text(&v);
        assert!(
            text.contains("level       1   (upgrade in progress: pg2 on a newer release)"),
            "{text}"
        );
    }

    #[test]
    fn degraded_cluster_explains_why() {
        let mut s = healthy();
        s.members[1].last_seen_ms = 10_000; // pg2 stopped heartbeating
        s.members[2].status = Some(node(true, false, 3, 500)); // pg3 not streaming
        s.sync
            .as_mut()
            .unwrap()
            .unconfirmed
            .push(pb::SyncConfig::default());
        let v = view(&s);
        assert!(!v.health.healthy);
        assert_eq!(
            v.health.problems,
            [
                "pg2 is unreachable",
                "pg3 is not streaming",
                "1 sync configuration change(s) not yet confirmed by the primary"
            ]
        );
        assert_eq!(v.members[1].state, "unreachable");
        assert_eq!(v.members[1].position, None);
        assert!(render_text(&v).contains("            - pg3 is not streaming"));
    }

    #[test]
    fn degraded_replication_is_a_problem() {
        let mut s = healthy();
        let sync = s.sync.as_mut().unwrap();
        sync.mode = pb::SyncMode::Relaxed.into();
        sync.degraded = true;
        let v = view(&s);
        assert!(
            v.health.problems[0].starts_with("replication is degraded"),
            "{:?}",
            v.health
        );
        assert!(render_text(&v).contains("[relaxed, degraded]"));
    }

    #[test]
    fn standby_cluster_leader_is_not_a_primary_in_recovery() {
        let mut s = healthy();
        s.upstream = Some(pb::Upstream {
            conninfo: "host=upstream".into(),
            slot: Some("dr".into()),
        });
        s.members[0].status = Some(node(true, true, 3, 1_000));
        let v = view(&s);
        assert!(v.health.healthy, "{:?}", v.health);
        assert_eq!(v.members[0].state, "standby-leader");
        assert_eq!(v.members[1].lag_bytes, Some(100), "lag behind the leader");
        assert!(
            render_text(&v).contains("upstream    host=upstream (slot dr)   [standby cluster]")
        );

        s.members[0].status = Some(node(true, false, 3, 1_000));
        let v = view(&s);
        assert_eq!(
            v.health.problems,
            ["standby leader pg1 is not streaming from the upstream"]
        );
    }

    #[test]
    fn maintenance_mode_is_a_problem() {
        let mut s = healthy();
        s.failover_paused = true;
        let v = view(&s);
        assert!(!v.health.healthy);
        assert!(
            v.health.problems[0].starts_with("automatic failover is paused"),
            "{:?}",
            v.health
        );
        assert!(render_text(&v).contains("maintenance automatic failover paused"));
    }

    #[test]
    fn transition_is_shown_instead_of_member_noise() {
        let mut s = healthy();
        s.members[0].status = None; // the primary is gone
        s.transition = Some(pb::TransitionStatus {
            term: 4,
            from_id: 1,
            switchover_target_id: 0,
            phase: pb::TransitionPhase::Collecting.into(),
            reports: [(
                2,
                pb::WalPosition {
                    timeline: 3,
                    lsn: 900,
                },
            )]
            .into(),
            winner_id: 0,
        });
        let v = view(&s);
        assert_eq!(
            v.health.problems,
            ["failover in progress (term 4, collecting)"]
        );
        let text = render_text(&v);
        assert!(
            text.contains("transition  failover (term 4, collecting, replacing pg1)"),
            "{text}"
        );
        assert!(text.contains("reported pg2 at 0/384@tl3"), "{text}");
    }

    #[test]
    fn unbootstrapped_node() {
        let v = view(&pb::GetStatusResponse::default());
        assert_eq!(
            v.health.problems,
            ["the cluster is not bootstrapped", "there is no Raft leader"]
        );
        assert!(render_text(&v).contains("primary     -   term -   timeline -"));
    }

    #[test]
    fn json_has_the_computed_fields() {
        let json = serde_json::to_value(view(&healthy())).unwrap();
        assert_eq!(json["members"][1]["state"], "streaming");
        assert_eq!(json["members"][1]["lag_bytes"], 100);
        assert_eq!(json["health"]["healthy"], true);
    }

    #[test]
    fn reads_the_address_from_the_data_directory() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("postgresql.conf"),
            "#synod.local_address = '1.1.1.1:1'\nsynod.local_address = '10.0.0.1:7432' # main\n",
        )
        .unwrap();
        assert_eq!(address_from_config(dir.path()).unwrap(), "10.0.0.1:7432");
        std::fs::write(
            dir.path().join("postgresql.auto.conf"),
            "synod.local_address = '10.0.0.9:7432'\n",
        )
        .unwrap();
        assert_eq!(
            address_from_config(dir.path()).unwrap(),
            "10.0.0.9:7432",
            "auto.conf wins"
        );

        assert_eq!(
            parse_setting("Port 5433"),
            Some(("port".into(), "5433".into()))
        );
        assert_eq!(
            parse_setting("x = 'it''s' # c"),
            Some(("x".into(), "it's".into()))
        );
        assert!(address_from_config(&dir.path().join("missing")).is_err());
    }
}
