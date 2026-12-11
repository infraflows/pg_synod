//! `synod.*` SQL API. The control file installs every function into the `synod` schema.

use pgrx::prelude::*;

use crate::{guc, shmem};

/// Version of the loaded pg_synod library.
#[pg_extern]
fn version() -> &'static str {
    env!("CARGO_PKG_VERSION")
}

/// Local status as last published by the pg_synod worker.
///
/// Returns no row until the worker has completed its first cycle.
#[pg_extern]
#[allow(clippy::type_complexity)]
fn local_status() -> TableIterator<
    'static,
    (
        name!(node_name, String),
        name!(in_recovery, bool),
        name!(timeline, i64),
        name!(flush_lsn, String),
        name!(replay_lsn, String),
        name!(wal_receiver_streaming, bool),
        name!(worker_pid, i32),
        name!(last_tick_age_ms, i64),
        name!(raft_state, String),
        name!(raft_leader_id, Option<i64>),
        name!(raft_term, Option<i64>),
        name!(flow_control_delay_ms, f64),
    ),
> {
    let s = shmem::snapshot();
    if !s.observed {
        return TableIterator::new(std::iter::empty());
    }
    // SAFETY: reads the current time.
    let now = unsafe { pg_sys::GetCurrentTimestamp() };
    TableIterator::once((
        guc::node_name(),
        s.in_recovery,
        i64::from(s.timeline),
        cluster::Lsn(s.flush_lsn).to_string(),
        cluster::Lsn(s.replay_lsn).to_string(),
        s.wal_receiver_streaming,
        s.worker_pid,
        (now - s.last_tick) / 1_000,
        s.raft_state.as_str().to_owned(),
        (s.raft_leader_id != 0).then(|| i64::try_from(s.raft_leader_id).unwrap_or(i64::MAX)),
        s.raft_running
            .then(|| i64::try_from(s.raft_term).unwrap_or(i64::MAX)),
        s.flow_delay_us as f64 / 1_000.0,
    ))
}
