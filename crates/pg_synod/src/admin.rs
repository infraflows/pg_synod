//! Cluster administration SQL functions.
//!
//! The Raft node lives in the pg_synod worker, a different process from the session, so
//! these functions call its `synod.v1.AdminService` at `synod.local_address`. Writes are
//! forwarded to the Raft leader by the node. Each call runs on a single-threaded runtime in
//! the session's own thread and is bounded by [`RPC_TIMEOUT`].

use std::future::Future;
use std::time::Duration;

use cluster::Role;
use consensus::Channel;
use pgrx::prelude::*;
use protocol::convert::{admin_state_from_i32, role_from_i32};
use protocol::synod::v1 as pb;
use protocol::synod::v1::admin_service_client::AdminServiceClient;

use crate::{guc, observe};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// Bounds a whole call, including the leader waiting for a new member to catch up.
const RPC_TIMEOUT: Duration = Duration::from_secs(45);

/// Calls the AdminService at `addr`; returns an error message on failure.
fn call_at<T, F, Fut>(addr: &str, f: F) -> Result<T, String>
where
    F: FnOnce(AdminServiceClient<Channel>) -> Fut,
    Fut: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .map_err(|e| format!("cannot create runtime: {e}"))?;
    let transport = guc::transport()?;
    runtime.block_on(async {
        let endpoint = transport
            .endpoint(addr)?
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(RPC_TIMEOUT);
        let channel = endpoint
            .connect()
            .await
            .map_err(|e| format!("cannot reach {addr}: {e}"))?;
        f(AdminServiceClient::new(transport.authenticated(channel)))
            .await
            .map(tonic::Response::into_inner)
            .map_err(|status| status.message().to_owned())
    })
}

/// Calls the local node's AdminService, raising an SQL error on failure.
fn call_local<T, F, Fut>(f: F) -> T
where
    F: FnOnce(AdminServiceClient<Channel>) -> Fut,
    Fut: Future<Output = Result<tonic::Response<T>, tonic::Status>>,
{
    if guc::node_id().is_none() {
        error!("pg_synod: synod.node_id is not set, so group communication is off");
    }
    let addr = guc::local_address();
    call_at(&addr, f).unwrap_or_else(|e| error!("pg_synod: {e}"))
}

fn parse_role(role: &str) -> Role {
    match role.to_ascii_lowercase().as_str() {
        "voter" => Role::Voter,
        "learner" => Role::Learner,
        "witness" => Role::Witness,
        other => error!("pg_synod: unknown role {other:?}; expected voter, learner or witness"),
    }
}

fn role_name(role: i32) -> String {
    match role_from_i32(role) {
        Ok(Role::Voter) => "voter",
        Ok(Role::Learner) => "learner",
        Ok(Role::Witness) => "witness",
        Err(_) => "unknown",
    }
    .into()
}

fn member_id(id: i64) -> u64 {
    u64::try_from(id).unwrap_or_else(|_| error!("pg_synod: member id must not be negative"))
}

/// Initializes a new cluster with this node as its only member and primary. With `upstream`,
/// a standby cluster instead: this node, a standby copied from that upstream (synod clone
/// --source), leads it as its standby leader and keeps replicating from the upstream, through
/// `upstream_slot` if given.
///
/// The cluster starts with the cluster-wide settings in this node's managed.conf, such as
/// those a copy or a restored backup (synod restore) brought along; a fresh data directory
/// has none. Settings that cannot be cluster-wide, such as a recovery target, are left out.
#[pg_extern]
fn bootstrap(
    upstream: default!(Option<&str>, "NULL"),
    upstream_slot: default!(Option<&str>, "NULL"),
) -> String {
    let obs = observe::observe();
    match (upstream, obs.in_recovery) {
        (None, true) => {
            error!("pg_synod: bootstrap must run on a primary, but this server is in recovery")
        }
        (Some(_), false) => error!(
            "pg_synod: a standby cluster is bootstrapped on a standby of its upstream, but this server is not in recovery"
        ),
        _ => {}
    }
    let member = guc::self_member(Role::Voter).unwrap_or_else(|e| error!("pg_synod: {e}"));
    if let Some(blocker) = guc::rewind_blocker() {
        error!("pg_synod: cannot bootstrap: {blocker}");
    }
    let cluster_id = guc::group_name();
    if cluster_id.is_empty() {
        error!("pg_synod: synod.group_name is not set");
    }
    let settings: std::collections::BTreeMap<String, String> =
        crate::managed_conf::read(&crate::files::data_dir())
            .map(|conf| conf.settings)
            .unwrap_or_default()
            .into_iter()
            .filter(|(name, value)| cluster::settings::validate_setting(name, value).is_ok())
            .collect();
    let kept = settings.len();
    let request = pb::BootstrapRequest {
        cluster_id: cluster_id.clone(),
        member: Some(member.into()),
        timeline: obs.position.timeline.0,
        settings: settings.into_iter().collect(),
        upstream: upstream.map(|conninfo| pb::Upstream {
            conninfo: conninfo.to_owned(),
            slot: upstream_slot.map(str::to_owned),
        }),
    };
    call_local(|mut c| async move { c.bootstrap(request).await });
    let kept = match kept {
        0 => String::new(),
        n => format!(", keeping {n} cluster setting(s) from managed.conf"),
    };
    if upstream.is_some() {
        format!(
            "bootstrapped standby cluster {cluster_id:?} with this node as standby leader{kept}"
        )
    } else {
        format!("bootstrapped cluster {cluster_id:?} with this node as primary{kept}")
    }
}

/// Standby cluster: replicate from another upstream, e.g. after the upstream cluster's
/// primary moved behind a different address.
#[pg_extern]
fn set_upstream(conninfo: &str, slot: default!(Option<&str>, "NULL")) {
    let request = pb::SetUpstreamRequest {
        upstream: Some(pb::Upstream {
            conninfo: conninfo.to_owned(),
            slot: slot.map(str::to_owned),
        }),
    };
    call_local(|mut c| async move { c.set_upstream(request).await });
}

/// Keeps physical slot synod_ext_<name> for a consumer outside the cluster, such as a standby
/// cluster (its `upstream_slot`): on the primary, and as a copy on every standby that can be
/// elected, advanced as the consumer moves on, so that it survives a failover. Returns the
/// slot's name.
#[pg_extern]
fn add_external_slot(name: &str) -> String {
    set_external_slot(name, true)
}

/// Stops keeping slot synod_ext_<name>; its copies go after an hour unused.
#[pg_extern]
fn drop_external_slot(name: &str) {
    set_external_slot(name, false);
}

fn set_external_slot(name: &str, present: bool) -> String {
    let request = pb::SetExternalSlotRequest {
        name: name.to_owned(),
        present,
    };
    call_local(|mut c| async move { c.set_external_slot(request).await }).slot_name
}

/// The slots kept for external consumers, with the primary's latest reported restart_lsn.
#[pg_extern]
fn external_slots()
-> TableIterator<'static, (name!(slot_name, String), name!(restart_lsn, Option<String>))> {
    let rows: Vec<_> = status()
        .external_slots
        .into_iter()
        .map(|(name, lsn)| (name, (lsn != 0).then(|| cluster::Lsn(lsn).to_string())))
        .collect();
    TableIterator::new(rows)
}

/// Disaster recovery: turns this standby cluster into an ordinary one. It stops replicating
/// from the upstream, and its standby leader (or the most advanced member) is promoted. The
/// upstream cluster is not told: make sure applications no longer write there.
#[pg_extern]
fn promote_cluster() -> String {
    let request = pb::SetUpstreamRequest { upstream: None };
    call_local(|mut c| async move { c.set_upstream(request).await });
    "the cluster no longer follows its upstream; a primary is being elected".to_owned()
}

/// Joins this node to an existing cluster through `seed` or, by default, `synod.seeds`.
#[pg_extern]
fn join(seed: default!(Option<&str>, "NULL"), role: default!(&str, "'voter'")) -> String {
    let member = guc::self_member(parse_role(role)).unwrap_or_else(|e| error!("pg_synod: {e}"));
    if let Some(blocker) = guc::rewind_blocker() {
        error!("pg_synod: cannot join: {blocker}");
    }
    let seeds = match seed {
        Some(seed) => vec![seed.to_owned()],
        None => guc::seeds(),
    };
    if seeds.is_empty() {
        error!("pg_synod: no seed given and synod.seeds is empty");
    }
    let mut failures = Vec::new();
    for seed in &seeds {
        let request = pb::AddMemberRequest {
            member: Some(member.clone().into()),
        };
        match call_at(seed, |mut c| async move { c.add_member(request).await }) {
            Ok(_) => return format!("joined the cluster through {seed}"),
            Err(e) => failures.push(format!("{seed}: {e}")),
        }
    }
    error!(
        "pg_synod: could not join through any seed: {}",
        failures.join("; ")
    )
}

/// Removes a member. It must already be a learner outside every active sync config.
#[pg_extern]
fn remove_member(id: i64) {
    let request = pb::RemoveMemberRequest { id: member_id(id) };
    call_local(|mut c| async move { c.remove_member(request).await });
}

/// Changes a member's role: voter, learner or witness.
#[pg_extern]
fn set_role(id: i64, role: &str) {
    let role = pb::Role::from(parse_role(role)).into();
    let request = pb::SetRoleRequest {
        id: member_id(id),
        role,
    };
    call_local(|mut c| async move { c.set_role(request).await });
}

/// Changes a member's election weight (0..=255).
#[pg_extern]
fn set_weight(id: i64, weight: i32) {
    let weight =
        u32::try_from(weight).unwrap_or_else(|_| error!("pg_synod: weight must be 0..=255"));
    let request = pb::SetWeightRequest {
        id: member_id(id),
        weight,
    };
    call_local(|mut c| async move { c.set_weight(request).await });
}

/// Starts a planned switchover to `target`; returns the term it uses.
#[pg_extern]
fn switchover(target: i64) -> i64 {
    let request = pb::SwitchoverRequest {
        target_id: member_id(target),
    };
    let reply = call_local(|mut c| async move { c.switchover(request).await });
    i64::try_from(reply.term).unwrap_or(i64::MAX)
}

/// Sets what happens when the primary has no synchronous standby left: 'strict' keeps
/// waiting (RPO = 0); 'relaxed' commits asynchronously until a standby is back.
#[pg_extern]
fn set_sync_mode(mode: &str) {
    let mode = match mode.to_ascii_lowercase().as_str() {
        "strict" => pb::SyncMode::Strict,
        "relaxed" => pb::SyncMode::Relaxed,
        other => error!("pg_synod: unknown sync mode {other:?}; expected strict or relaxed"),
    };
    let request = pb::SetSyncModeRequest { mode: mode.into() };
    call_local(|mut c| async move { c.set_sync_mode(request).await });
}

/// Maintenance mode: no automatic failover or failback until `synod.resume()`, and a primary
/// restarted in place takes office again instead of handing over to a standby. For planned
/// work such as a minor upgrade of the primary.
#[pg_extern]
fn pause() {
    set_failover_paused(true);
}

/// Ends maintenance mode.
#[pg_extern]
fn resume() {
    set_failover_paused(false);
}

/// Restarts data members one at a time: the standbys first, each once the cluster is healthy
/// again, then the primary, which first hands over to a restarted standby. By default only
/// the members with settings waiting for a restart (pending_restart in synod.members()); with
/// `pending_only => false`, every data member. Returns the order. Each member's server is
/// shut down and must be started again by its service manager (systemd `Restart=always`).
#[pg_extern]
fn restart(pending_only: default!(bool, "true")) -> String {
    let status = status();
    let members: Vec<(u64, String)> = status
        .members
        .iter()
        .filter_map(|entry| {
            let m = entry.member.as_ref()?;
            let data = !matches!(role_from_i32(m.role), Ok(cluster::Role::Witness));
            let pending = entry
                .status
                .as_ref()
                .is_some_and(|s| !s.pending_restart.is_empty());
            (data && (pending || !pending_only)).then(|| (m.id, m.name.clone()))
        })
        .collect();
    if members.is_empty() {
        return "no member needs a restart".to_owned();
    }
    let request = pb::BeginRestartRequest {
        member_ids: members.iter().map(|(id, _)| *id).collect(),
    };
    let reply = call_local(|mut c| async move { c.begin_restart(request).await });
    let names: Vec<String> = reply
        .member_ids
        .iter()
        .filter_map(|id| {
            members
                .iter()
                .find(|(m, _)| m == id)
                .map(|(_, n)| n.clone())
        })
        .collect();
    format!("restarting {}", names.join(", then "))
}

/// Stops a rolling restart; a member restarting now still finishes.
#[pg_extern]
fn cancel_restart() {
    call_local(|mut c| async move { c.cancel_restart(pb::CancelRestartRequest {}).await });
}

fn set_failover_paused(paused: bool) {
    let request = pb::SetFailoverPausedRequest { paused };
    call_local(|mut c| async move { c.set_failover_paused(request).await });
}

fn status() -> pb::GetStatusResponse {
    call_local(|mut c| async move { c.get_status(pb::GetStatusRequest {}).await })
}

/// A multi-host libpq connection string over the data members, for clients to find the
/// primary (target 'primary', the default) or a standby ('standby', 'prefer-standby') with
/// target_session_attrs. See `cluster::routing`.
#[pg_extern]
fn conninfo(
    target: default!(&str, "'primary'"),
    dbname: default!(Option<&str>, "NULL"),
    user: default!(Option<&str>, "NULL"),
    connect_timeout: default!(i32, 3),
    load_balance: default!(bool, false),
    uri: default!(bool, false),
    zone: default!(Option<&str>, "NULL"),
) -> String {
    use cluster::routing::{ConninfoOptions, client_conninfo};
    let fail = |e: &dyn std::fmt::Display| -> ! { error!("synod.conninfo: {e}") };
    let target = target.parse().unwrap_or_else(|e| fail(&e));
    let options = ConninfoOptions {
        target,
        dbname: dbname.map(str::to_owned),
        user: user.map(str::to_owned),
        connect_timeout: u32::try_from(connect_timeout).ok().filter(|s| *s > 0),
        load_balance,
        uri,
        zone: zone.map(str::to_owned),
    };
    let response = status();
    let members: Vec<cluster::Member> = response
        .members
        .into_iter()
        .filter_map(|m| m.member)
        .filter_map(|m| cluster::Member::try_from(m).ok())
        .collect();
    let primary = response.epoch.map(|e| cluster::NodeId(e.primary_id));
    client_conninfo(&members, primary, &options).unwrap_or_else(|e| fail(&e))
}

/// Sets a cluster-wide PostgreSQL setting, written by every data member into its managed.conf
/// and reloaded, or removes it when `value` is NULL. The value is checked by this server first;
/// a member whose server rejects it leaves it out and logs why. A setting that needs a restart
/// takes effect when each member restarts (see pending_restart in synod.settings()).
#[pg_extern]
fn set_setting(name: &str, value: Option<&str>) -> String {
    match value {
        Some(value) => {
            cluster::settings::validate_setting(name, value)
                .unwrap_or_else(|e| error!("synod.set_setting: {e}"));
            // Raises this server's own error for an unknown setting or a bad value.
            guc::server_accepts(name, value, pg_sys::PGERROR);
        }
        None => cluster::settings::validate_name(name)
            .unwrap_or_else(|e| error!("synod.set_setting: {e}")),
    }
    let request = pb::SetSettingRequest {
        name: name.to_owned(),
        value: value.map(str::to_owned),
    };
    call_local(|mut c| async move { c.set_setting(request).await });
    // The name passed validate_name: lowercase letters, digits, '_' and one '.'.
    // Read-only SPI: the writable path would assign a transaction id, which fails on a standby.
    let restart = crate::spi::select_one::<bool>(&format!(
        "SELECT context = 'postmaster' FROM pg_settings WHERE name = '{name}'"
    ))
    .unwrap_or(false);
    match (value, restart) {
        (None, _) => format!("{name} is no longer set cluster-wide"),
        (Some(value), false) => format!("{name} = '{value}' set cluster-wide; members reload it"),
        (Some(value), true) => format!(
            "{name} = '{value}' set cluster-wide; it takes effect when each member restarts"
        ),
    }
}

/// Cluster-wide settings, and how each stands on this node: its value here, whether it waits
/// for a restart, and whether this server accepts it.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn settings() -> TableIterator<
    'static,
    (
        name!(name, String),
        name!(value, String),
        name!(local_value, Option<String>),
        name!(pending_restart, Option<bool>),
        name!(accepted, bool),
    ),
> {
    let mut settings: Vec<(String, String)> = status().settings.into_iter().collect();
    settings.sort();
    let rows: Vec<_> = settings
        .into_iter()
        .map(|(name, value)| {
            let accepted = guc::server_accepts(&name, &value, pg_sys::DEBUG5);
            // Names in the cluster state passed validate_name, so they quote safely.
            // Read-only SPI, which works on a standby too.
            let local = crate::spi::select_one::<String>(&format!(
                "SELECT current_setting('{name}', true)"
            ));
            let pending = crate::spi::select_one::<bool>(&format!(
                "SELECT pending_restart FROM pg_settings WHERE name = '{name}'"
            ));
            (name, value, local, pending, accepted)
        })
        .collect();
    TableIterator::new(rows)
}

/// Sets a member's zone: letters, digits, '_', '-' and '.', or '' for none.
#[pg_extern]
fn set_zone(id: i64, zone: &str) {
    let request = pb::SetZoneRequest {
        id: member_id(id),
        zone: zone.to_owned(),
    };
    call_local(|mut c| async move { c.set_zone(request).await });
}

/// Zones in order of preference for the primary. Elections prefer a better zone among the
/// members holding the most WAL; with `failback_after_ms` above 0, the primary is also switched
/// back to a better zone once a member there has been caught up and healthy that long.
/// An empty array removes the preference.
#[pg_extern]
fn set_zone_priority(zones: Vec<String>, failback_after_ms: default!(i32, 60000)) {
    let request = pb::SetZonePriorityRequest {
        priority: Some(pb::ZonePriority {
            zones,
            failback_after_ms: u64::try_from(failback_after_ms).unwrap_or(0),
        }),
    };
    call_local(|mut c| async move { c.set_zone_priority(request).await });
}

fn to_i64(v: u64) -> i64 {
    i64::try_from(v).unwrap_or(i64::MAX)
}

/// Cluster members as recorded in the replicated cluster state.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn members() -> TableIterator<
    'static,
    (
        name!(id, i64),
        name!(name, String),
        name!(role, String),
        name!(weight, i32),
        name!(admin, String),
        name!(zone, String),
        name!(level, i32),
        name!(is_primary, bool),
        name!(raft_addr, String),
        name!(pg_conninfo, String),
        name!(pending_restart, Option<Vec<String>>),
    ),
> {
    let status = status();
    let primary = status.epoch.map(|e| e.primary_id);
    let rows: Vec<_> = status
        .members
        .into_iter()
        .filter_map(|entry| {
            let pending = entry.status.map(|s| s.pending_restart);
            entry.member.map(|m| (m, pending))
        })
        .map(|(m, pending)| {
            let admin = match admin_state_from_i32(m.admin) {
                Ok(cluster::AdminState::Online) => "online",
                Ok(cluster::AdminState::Maintenance) => "maintenance",
                Err(_) => "unknown",
            };
            (
                to_i64(m.id),
                m.name,
                role_name(m.role),
                i32::try_from(m.weight).unwrap_or(i32::MAX),
                admin.to_owned(),
                m.zone,
                i32::try_from(m.level.max(1)).unwrap_or(i32::MAX),
                primary == Some(m.id),
                m.raft_addr,
                m.pg_conninfo,
                pending,
            )
        })
        .collect();
    TableIterator::new(rows)
}

/// Cluster-wide status from the replicated cluster state, as seen by this node.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn cluster_status() -> TableIterator<
    'static,
    (
        name!(cluster_id, String),
        name!(raft_leader_id, Option<i64>),
        name!(primary_id, Option<i64>),
        name!(term, Option<i64>),
        name!(timeline, Option<i64>),
        name!(synchronous_standby_names, Option<String>),
        name!(unconfirmed_sync_configs, i32),
        name!(transition_phase, Option<String>),
        name!(sync_mode, Option<String>),
        name!(sync_degraded, bool),
        name!(level, i32),
        name!(failover_paused, bool),
        name!(restart_current, Option<String>),
        name!(restart_remaining, Option<Vec<String>>),
        name!(upstream, Option<String>),
        name!(archived_lsn, Option<String>),
    ),
> {
    let s = status();
    let phase = s
        .transition
        .map(|t| match pb::TransitionPhase::try_from(t.phase) {
            Ok(pb::TransitionPhase::Draining) => "draining",
            Ok(pb::TransitionPhase::Collecting) => "collecting",
            Ok(pb::TransitionPhase::Promoting) => "promoting",
            _ => "unknown",
        });
    let names: std::collections::BTreeMap<u64, String> = s
        .members
        .iter()
        .filter_map(|m| m.member.as_ref())
        .map(|m| (m.id, m.name.clone()))
        .collect();
    let name = |id: u64| names.get(&id).cloned().unwrap_or_else(|| id.to_string());
    let restart_current = s
        .restart
        .as_ref()
        .filter(|r| r.current_id != 0)
        .map(|r| name(r.current_id));
    let restart_remaining = s
        .restart
        .as_ref()
        .map(|r| r.remaining_ids.iter().map(|id| name(*id)).collect());
    TableIterator::once((
        s.cluster_id,
        (s.raft_leader_id != 0).then(|| to_i64(s.raft_leader_id)),
        s.epoch.map(|e| to_i64(e.primary_id)),
        s.epoch.map(|e| to_i64(e.term)),
        s.epoch.map(|e| i64::from(e.timeline)),
        s.sync
            .as_ref()
            .and_then(|x| x.current.as_ref())
            .map(|c| c.rendered.clone()),
        s.sync.as_ref().map_or(0, |x| {
            i32::try_from(x.unconfirmed.len()).unwrap_or(i32::MAX)
        }),
        phase.map(str::to_owned),
        s.sync
            .as_ref()
            .map(|x| match pb::SyncMode::try_from(x.mode) {
                Ok(pb::SyncMode::Relaxed) => "relaxed".to_owned(),
                _ => "strict".to_owned(),
            }),
        s.sync.as_ref().is_some_and(|x| x.degraded),
        i32::try_from(s.cluster_level.max(1)).unwrap_or(i32::MAX),
        s.failover_paused,
        restart_current,
        restart_remaining,
        s.upstream.map(|u| u.conninfo),
        s.archived_lsn.map(|lsn| cluster::Lsn(lsn).to_string()),
    ))
}

// Administration changes the cluster and every member's configuration: superusers only, as
// for every function by default here. Status is for monitoring roles; reading with
// consistency and building connection strings is for everyone.
pgrx::extension_sql!(
    r#"
GRANT USAGE ON SCHEMA synod TO PUBLIC;
REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA synod FROM PUBLIC;
GRANT EXECUTE ON FUNCTION
    synod.version(),
    synod.local_status(),
    synod.members(),
    synod.cluster_status(),
    synod.settings()
TO pg_monitor;
GRANT EXECUTE ON FUNCTION
    synod.version(),
    synod.last_commit_lsn(),
    synod.wait_for_lsn(pg_lsn, integer),
    synod.wait_for_primary(integer),
    synod.conninfo(text, text, text, integer, boolean, boolean, text)
TO PUBLIC;
"#,
    name = "privileges",
    finalize
);
