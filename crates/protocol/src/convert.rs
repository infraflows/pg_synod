//! Conversions between protobuf types and [`cluster`] types.
//!
//! cluster -> protobuf always succeeds; protobuf -> cluster validates enum values, required
//! fields and value ranges.

use crate::synod::v1 as pb;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConvertError {
    #[error("missing required field {0}")]
    MissingField(&'static str),
    #[error("invalid value {value} for {field}")]
    InvalidEnum { field: &'static str, value: i32 },
    #[error("{field} = {value} is out of range")]
    OutOfRange { field: &'static str, value: u64 },
}

impl From<cluster::WalPosition> for pb::WalPosition {
    fn from(p: cluster::WalPosition) -> Self {
        pb::WalPosition {
            timeline: p.timeline.0,
            lsn: p.lsn.0,
        }
    }
}

impl From<pb::WalPosition> for cluster::WalPosition {
    fn from(p: pb::WalPosition) -> Self {
        cluster::WalPosition::new(p.timeline, p.lsn)
    }
}

impl From<cluster::Role> for pb::Role {
    fn from(r: cluster::Role) -> Self {
        match r {
            cluster::Role::Voter => pb::Role::Voter,
            cluster::Role::Learner => pb::Role::Learner,
            cluster::Role::Witness => pb::Role::Witness,
        }
    }
}

/// Parses a role from its protobuf wire `i32`; `UNSPECIFIED` and unknown values are errors.
pub fn role_from_i32(value: i32) -> Result<cluster::Role, ConvertError> {
    match pb::Role::try_from(value) {
        Ok(pb::Role::Voter) => Ok(cluster::Role::Voter),
        Ok(pb::Role::Learner) => Ok(cluster::Role::Learner),
        Ok(pb::Role::Witness) => Ok(cluster::Role::Witness),
        Ok(pb::Role::Unspecified) | Err(_) => Err(ConvertError::InvalidEnum {
            field: "role",
            value,
        }),
    }
}

impl From<cluster::AdminState> for pb::AdminState {
    fn from(a: cluster::AdminState) -> Self {
        match a {
            cluster::AdminState::Online => pb::AdminState::Online,
            cluster::AdminState::Maintenance => pb::AdminState::Maintenance,
        }
    }
}

/// Parses an admin state from its protobuf wire `i32`; `UNSPECIFIED` and unknown values are
/// errors.
pub fn admin_state_from_i32(value: i32) -> Result<cluster::AdminState, ConvertError> {
    match pb::AdminState::try_from(value) {
        Ok(pb::AdminState::Online) => Ok(cluster::AdminState::Online),
        Ok(pb::AdminState::Maintenance) => Ok(cluster::AdminState::Maintenance),
        Ok(pb::AdminState::Unspecified) | Err(_) => Err(ConvertError::InvalidEnum {
            field: "admin",
            value,
        }),
    }
}

impl From<cluster::SyncMode> for pb::SyncMode {
    fn from(mode: cluster::SyncMode) -> Self {
        match mode {
            cluster::SyncMode::Strict => pb::SyncMode::Strict,
            cluster::SyncMode::Relaxed => pb::SyncMode::Relaxed,
        }
    }
}

/// Parses a sync mode from its protobuf wire `i32`; `UNSPECIFIED` and unknown values are
/// errors.
pub fn sync_mode_from_i32(value: i32) -> Result<cluster::SyncMode, ConvertError> {
    match pb::SyncMode::try_from(value) {
        Ok(pb::SyncMode::Strict) => Ok(cluster::SyncMode::Strict),
        Ok(pb::SyncMode::Relaxed) => Ok(cluster::SyncMode::Relaxed),
        Ok(pb::SyncMode::Unspecified) | Err(_) => Err(ConvertError::InvalidEnum {
            field: "sync_mode",
            value,
        }),
    }
}

impl From<cluster::Upstream> for pb::Upstream {
    fn from(u: cluster::Upstream) -> Self {
        pb::Upstream {
            conninfo: u.conninfo,
            slot: u.slot,
        }
    }
}

impl From<pb::Upstream> for cluster::Upstream {
    fn from(u: pb::Upstream) -> Self {
        cluster::Upstream {
            conninfo: u.conninfo,
            slot: u.slot.filter(|s| !s.is_empty()),
        }
    }
}

impl From<cluster::Member> for pb::Member {
    fn from(m: cluster::Member) -> Self {
        pb::Member {
            id: m.id.0,
            name: m.name,
            raft_addr: m.raft_addr,
            pg_conninfo: m.pg_conninfo,
            role: pb::Role::from(m.role).into(),
            weight: m.weight.into(),
            zone: m.zone,
            admin: pb::AdminState::from(m.admin).into(),
            level: m.level,
        }
    }
}

impl TryFrom<pb::Member> for cluster::Member {
    type Error = ConvertError;

    /// Validates the wire format only; rules such as the member name format are checked by
    /// the state machine on apply.
    fn try_from(m: pb::Member) -> Result<Self, Self::Error> {
        let weight = u8::try_from(m.weight).map_err(|_| ConvertError::OutOfRange {
            field: "weight",
            value: m.weight.into(),
        })?;
        Ok(cluster::Member {
            id: cluster::NodeId(m.id),
            name: m.name,
            raft_addr: m.raft_addr,
            pg_conninfo: m.pg_conninfo,
            role: role_from_i32(m.role)?,
            weight,
            zone: m.zone,
            admin: admin_state_from_i32(m.admin)?,
            level: m.level.max(1),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn member_round_trips() {
        let member = cluster::Member::new(7, "pg7", "10.0.0.7:7432", "host=10.0.0.7")
            .with_role(cluster::Role::Learner)
            .with_weight(80);
        let wire = pb::Member::from(member.clone());
        assert_eq!(wire.role, pb::Role::Learner as i32);
        assert_eq!(cluster::Member::try_from(wire), Ok(member));
    }

    #[test]
    fn rejects_unspecified_and_unknown_enums() {
        let mut wire = pb::Member::from(cluster::Member::new(1, "pg1", "", ""));
        wire.role = pb::Role::Unspecified as i32;
        let err = cluster::Member::try_from(wire.clone());
        assert_eq!(
            err,
            Err(ConvertError::InvalidEnum {
                field: "role",
                value: 0
            })
        );
        wire.role = 99;
        assert!(cluster::Member::try_from(wire).is_err());
        assert!(admin_state_from_i32(0).is_err());
    }

    #[test]
    fn rejects_weight_above_u8() {
        let mut wire = pb::Member::from(cluster::Member::new(1, "pg1", "", ""));
        wire.weight = 256;
        let err = cluster::Member::try_from(wire);
        assert_eq!(
            err,
            Err(ConvertError::OutOfRange {
                field: "weight",
                value: 256
            })
        );
    }
}
