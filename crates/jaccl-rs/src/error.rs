use std::io;

/// Result alias for this crate.
pub type Result<T, E = Error> = core::result::Result<T, E>;

/// Errors returned by this crate.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// A verbs call failed.
    #[error(transparent)]
    Rdma(#[from] librdma_rs::Error),
    /// The side channel failed.
    #[error("side channel: {0}")]
    SideChannel(#[from] io::Error),
    /// The configuration is invalid.
    #[error("invalid configuration: {0}")]
    Config(String),
    /// An argument was rejected.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// A peer sent malformed setup data.
    #[error("protocol error: {0}")]
    Protocol(String),
    /// A work request failed, or a queue pair entered an error state.
    #[error("transfer failed: {0}")]
    Transfer(String),
    /// An earlier operation failed; the group is unusable.
    #[error("group failed earlier: {0}")]
    Failed(String),
    /// An operation's deadline passed; the group is unusable.
    #[error("timed out: {0}")]
    TimedOut(String),
    /// The group was aborted, locally or by a peer; it is unusable.
    #[error("aborted: {0}")]
    Aborted(String),
}
