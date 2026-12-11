//! openraft type configuration.

use std::fmt;

use serde::{Deserialize, Serialize};

/// A cluster command replicated through Raft and applied to [`cluster::ClusterState`]. Kept as
/// JSON inside log entries; see the `codec` module.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Request(#[serde(with = "crate::codec::json_bytes")] pub cluster::Command);

impl fmt::Display for Request {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self.0)
    }
}

/// The state machine's verdict on a command. Rejection is deterministic, so every node
/// reaches the same verdict for the same log entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Response {
    pub rejected: Option<String>,
}

openraft::declare_raft_types!(
    /// Raft types used by pg_synod.
    pub TypeConfig:
        D = Request,
        R = Response,
        Node = openraft::BasicNode,
);

/// Raft node id; the same as [`cluster::NodeId`]'s inner value.
pub type NodeId = u64;

pub type Raft = openraft::Raft<TypeConfig, crate::store::StateMachine>;
