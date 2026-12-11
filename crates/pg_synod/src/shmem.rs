//! Shared memory published by the pg_synod worker and read by the SQL API.

use pgrx::prelude::*;
use pgrx::{PGRXSharedMemory, PgLwLock, pg_shmem_init};

/// Latest local status, written by the worker every cycle.
#[derive(Debug, Clone, Copy, Default)]
pub struct LocalStatus {
    /// Whether the worker has published at least one observation.
    pub observed: bool,
    pub worker_pid: i32,
    /// `GetCurrentTimestamp()` of the latest worker cycle.
    pub last_tick: pg_sys::TimestampTz,
    pub in_recovery: bool,
    pub timeline: u32,
    pub flush_lsn: u64,
    pub replay_lsn: u64,
    pub wal_receiver_streaming: bool,
    /// Whether the Raft node is running in the worker.
    pub raft_running: bool,
    pub raft_state: RaftState,
    /// Raft leader id, 0 when unknown.
    pub raft_leader_id: u64,
    pub raft_term: u64,
    /// Flow control delay per committing write transaction, in microseconds.
    pub flow_delay_us: u64,
}

/// Raft role of the local node.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum RaftState {
    #[default]
    Off,
    Learner,
    Follower,
    Candidate,
    Leader,
    Shutdown,
}

impl RaftState {
    pub fn as_str(self) -> &'static str {
        match self {
            RaftState::Off => "off",
            RaftState::Learner => "learner",
            RaftState::Follower => "follower",
            RaftState::Candidate => "candidate",
            RaftState::Leader => "leader",
            RaftState::Shutdown => "shutdown",
        }
    }
}

// SAFETY: plain-old-data with no pointers, so it is valid in every backend's address space.
unsafe impl PGRXSharedMemory for LocalStatus {}

// SAFETY: the name is unique to this extension.
static STATUS: PgLwLock<LocalStatus> = unsafe { PgLwLock::new(c"pg_synod_status") };

/// Requests and initializes shared memory. Called once from `_PG_init`.
pub fn init() {
    pg_shmem_init!(STATUS);
}

pub fn publish(status: LocalStatus) {
    *STATUS.exclusive() = status;
}

pub fn snapshot() -> LocalStatus {
    *STATUS.share()
}
