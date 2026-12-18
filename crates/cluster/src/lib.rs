//! Pure-logic core of pg_synod. It has no PostgreSQL dependency, so it can be tested with
//! deterministic simulation.
//!
//! - [`state`]: the Raft-replicated cluster state machine (members, primary epoch, sync config,
//!   primary transitions)
//! - [`election`]: the freeze -> collect -> elect algorithm
//! - [`controller`]: per-node reconcile logic that turns cluster state into PostgreSQL actions
//! - [`sync`]: quorum sync config and how to change it safely
//! - [`lease`]: primary lease and failure detection
//! - [`flow`]: flow control from the sync quorum's replay lag
//! - [`settings`]: cluster-wide PostgreSQL settings
//! - [`routing`]: multi-host libpq connection strings over the members
//! - [`render`]: renders primary_conninfo, synchronous_standby_names and other config text

pub mod controller;
pub mod election;
pub mod flow;
pub mod lease;
pub mod member;
pub mod render;
pub mod routing;
pub mod settings;
pub mod state;
pub mod sync;
pub mod types;

pub use controller::{
    Action, ArchiveMode, Controller, LocalObservation, ManagedConf, WalReceiver, WalSegments,
};
pub use election::{BlockReason, CoverageGap, Decision, decide};
pub use member::{AdminState, Member, Role};
pub use state::{
    ApplyError, ClusterState, Command, Epoch, LEVEL, Phase, RollingRestart, SyncMode,
    TimelineSwitch, Transition, TransitionKind, Upstream, ZonePriority,
};
pub use sync::{SyncConfig, SyncState};
pub use types::{Lsn, NodeId, Term, TimelineId, WalPosition};
