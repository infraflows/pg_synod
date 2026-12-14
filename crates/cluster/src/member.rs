//! Cluster members.

use serde::{Deserialize, Serialize};

use crate::types::NodeId;

/// Maximum member name length. Names are also application_name and appear in
/// synchronous_standby_names, so they stay well within PostgreSQL's NAMEDATALEN (64).
pub const MAX_NAME_LEN: usize = 50;

/// Member role.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Role {
    /// Holds data, votes in Raft, joins the sync standby list, and can be elected primary.
    Voter,
    /// Asynchronous read replica that holds data: no vote, not in the sync list, normally never
    /// elected.
    Learner,
    /// Vote-only Raft member that runs no PostgreSQL (`synodctl witness`).
    Witness,
}

impl Role {
    /// Whether the member runs PostgreSQL and holds data.
    pub fn has_data(self) -> bool {
        !matches!(self, Role::Witness)
    }

    /// Whether the member votes in Raft.
    pub fn votes(self) -> bool {
        matches!(self, Role::Voter | Role::Witness)
    }
}

/// Operator-controlled state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum AdminState {
    #[default]
    Online,
    /// Keeps replicating and reporting, but is never elected primary.
    Maintenance,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Member {
    pub id: NodeId,
    /// Member name; also the wal_receiver's application_name and the replication slot suffix,
    /// and the name written into synchronous_standby_names.
    pub name: String,
    /// Group communication address (Raft/gRPC).
    pub raft_addr: String,
    /// conninfo other nodes use to replicate from this node, without application_name.
    pub pg_conninfo: String,
    pub role: Role,
    /// Election weight; higher is preferred. Only compared between candidates at the same WAL
    /// position.
    pub weight: u8,
    pub zone: String,
    pub admin: AdminState,
    /// Highest cluster feature level this member's software supports (`crate::LEVEL` of
    /// its build); reported again when it restarts on another release.
    #[serde(default = "crate::state::first_level")]
    pub level: u32,
}

impl Member {
    /// Creates a member with defaults: voter, weight 50, online, empty zone.
    pub fn new(
        id: u64,
        name: impl Into<String>,
        raft_addr: impl Into<String>,
        pg_conninfo: impl Into<String>,
    ) -> Self {
        Member {
            id: NodeId(id),
            name: name.into(),
            raft_addr: raft_addr.into(),
            pg_conninfo: pg_conninfo.into(),
            role: Role::Voter,
            weight: 50,
            zone: String::new(),
            admin: AdminState::Online,
            level: crate::LEVEL,
        }
    }

    #[must_use]
    pub fn with_role(mut self, role: Role) -> Self {
        self.role = role;
        self
    }

    #[must_use]
    pub fn with_weight(mut self, weight: u8) -> Self {
        self.weight = weight;
        self
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid member name {0:?}: must match [a-z][a-z0-9_]{{0,49}}")]
pub struct InvalidName(pub String);

/// Validates a member name: `[a-z][a-z0-9_]{0,49}`.
///
/// The restricted charset lets names go into conninfo, synchronous_standby_names and slot
/// names without escaping.
/// A zone name: letters, digits, `_`, `-` and `.`, at most 63 bytes; empty means no zone.
pub fn validate_zone(zone: &str) -> Result<(), InvalidName> {
    let ok = zone.len() <= 63
        && zone
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'));
    if ok {
        Ok(())
    } else {
        Err(InvalidName(zone.to_owned()))
    }
}

pub fn validate_name(name: &str) -> Result<(), InvalidName> {
    let mut bytes = name.bytes();
    let first_ok = bytes.next().is_some_and(|b| b.is_ascii_lowercase());
    let rest_ok = bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if first_ok && rest_ok && name.len() <= MAX_NAME_LEN {
        Ok(())
    } else {
        Err(InvalidName(name.to_owned()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_simple_names() {
        for ok in ["pg1", "a", "db_east_01", &"x".repeat(MAX_NAME_LEN)] {
            assert_eq!(validate_name(ok), Ok(()), "{ok:?}");
        }
    }

    #[test]
    fn rejects_names_needing_escapes() {
        for bad in [
            "",
            "1pg",
            "Pg1",
            "pg-1",
            "pg 1",
            "pg\"1",
            "pg'1",
            &"x".repeat(51),
        ] {
            assert!(validate_name(bad).is_err(), "{bad:?}");
        }
    }
}
