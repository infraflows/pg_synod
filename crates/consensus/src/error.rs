//! Errors returned by the node API.

use std::io;

#[derive(Debug, thiserror::Error)]
pub enum Error {
    /// The cluster state machine rejected the command; retrying will not help.
    #[error("rejected: {0}")]
    Rejected(String),
    /// The request is malformed or conflicts with the node's own configuration.
    #[error("invalid request: {0}")]
    Invalid(String),
    /// No leader could be reached, e.g. during an election or without a quorum.
    #[error("no leader available: {0}")]
    Unavailable(String),
    #[error("storage error: {0}")]
    Storage(#[from] io::Error),
    #[error("raft error: {0}")]
    Raft(String),
    #[error("transport error: {0}")]
    Transport(#[from] tonic::transport::Error),
}

impl Error {
    pub(crate) fn raft(e: impl std::fmt::Display) -> Self {
        Error::Raft(e.to_string())
    }
}

impl From<Error> for tonic::Status {
    fn from(e: Error) -> Self {
        match e {
            Error::Rejected(msg) => tonic::Status::failed_precondition(msg),
            Error::Invalid(msg) => tonic::Status::invalid_argument(msg),
            Error::Unavailable(msg) => tonic::Status::unavailable(msg),
            other => tonic::Status::internal(other.to_string()),
        }
    }
}

impl From<tonic::Status> for Error {
    fn from(status: tonic::Status) -> Self {
        let msg = status.message().to_owned();
        match status.code() {
            tonic::Code::FailedPrecondition => Error::Rejected(msg),
            tonic::Code::InvalidArgument => Error::Invalid(msg),
            tonic::Code::Unavailable | tonic::Code::DeadlineExceeded => Error::Unavailable(msg),
            _ => Error::Raft(msg),
        }
    }
}
