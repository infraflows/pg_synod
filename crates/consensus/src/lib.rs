//! pg_synod's Raft node.
//!
//! [`SynodNode`] replicates [`cluster::ClusterState`] with openraft: the log and state machine
//! live in a redb database ([`store`]), peers talk over tonic (`raft.v1`, [`network`]), and the
//! same server exposes the `synod.v1` administration API. The crate has no PostgreSQL
//! dependency; the pg_synod extension runs it on a tokio runtime inside its background worker.

pub mod codec;
pub mod error;
mod http;
mod liveness;
pub mod metrics;
pub mod network;
mod node;
mod server;
pub mod store;
pub mod transport;
pub mod types;

pub use error::Error;
pub use http::{AllowList, HttpSecurity, HttpTls};
pub use node::{CommitProbe, MetricsProbe, NodeConfig, RaftRole, RaftStatus, SynodNode, Timing};
pub use server::status_response;
pub use transport::{Channel, ClusterSecret, TlsMaterial, Transport};
pub use types::{NodeId, Raft, Request, Response, TypeConfig};
