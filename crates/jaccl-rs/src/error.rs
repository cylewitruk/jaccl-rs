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
    /// Nothing could be done without waiting; nothing was accepted.
    #[error("the operation would block")]
    WouldBlock,
    /// The buffer is too small for the message, which stays queued.
    #[error("the message needs a {needed}-byte buffer")]
    Truncated {
        /// The message's length.
        needed: usize,
    },
    /// The peer closed the channel.
    #[error("closed: {0}")]
    Closed(String),
    /// Setup was cancelled through its [`SetupContext`](crate::SetupContext).
    #[error("setup was cancelled")]
    Cancelled,
    /// This member of a [`ChannelSet`](crate::ChannelSet) voted to commit
    /// but couldn't learn the set's decision: the set may have committed.
    /// Its channels were faulted, so its peers' channels fault in turn.
    #[error("the channel set's outcome is unknown: {0}")]
    OutcomeUnknown(String),
    /// Opening a provider link failed during collective setup.
    #[error("collective setup: open on {device} ({requirements}): {source}")]
    CollectiveSetup {
        /// The local RDMA device.
        device: String,
        /// The requested topology and its per-rank queue-pair budget.
        requirements: String,
        /// The provider error.
        source: Box<Error>,
    },
    /// A channel setup step on the RDMA provider failed.
    #[error("channel setup: {step} on {device} (to {peer}): {source}")]
    Setup {
        /// The step: `open`, `alloc`, `init`, `destination`, `connect` or
        /// `post_recv`.
        step: &'static str,
        /// The local RDMA device.
        device: String,
        /// The peer, as diagnostics name it.
        peer: String,
        /// What failed.
        source: Box<Error>,
    },
}

/// Reports a side channel timeout during setup as [`Error::TimedOut`].
pub fn during_setup(error: Error) -> Error {
    match error {
        Error::SideChannel(error) if error.kind() == io::ErrorKind::TimedOut => {
            Error::TimedOut(format!("setup: {error}"))
        }
        error => error,
    }
}
