//! pg_synod node-to-node protocol.
//!
//! The code under `raft/` and `synod/` is generated from the root `proto/` directory by
//! `make proto` (`cd proto && buf generate`); do not edit it by hand. Only this file and
//! [`convert`] are hand-written.

/// openraft node-to-node communication (Protobuf package: raft.v1)
pub mod raft {
    pub mod v1 {
        include!("raft/v1/raft.v1.rs");
    }
}

/// Administration API and node-to-node control plane (Protobuf package: synod.v1)
pub mod synod {
    pub mod v1 {
        include!("synod/v1/synod.v1.rs");
    }
}

pub mod convert;

pub use convert::ConvertError;

/// Protocol version: how messages are framed. Carried by heartbeats and Raft requests.
/// Receivers accept every version from [`MIN_PROTOCOL_VERSION`] on, so a release that raises
/// it still talks to the previous one during a rolling upgrade. Features are negotiated
/// separately, by the cluster feature level (`cluster::LEVEL`).
pub const PROTOCOL_VERSION: u32 = 1;

/// Oldest protocol version this release still accepts.
pub const MIN_PROTOCOL_VERSION: u32 = 1;
