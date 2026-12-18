//! Unofficial Rust-native port of MLX's JACCL: collective communication
//! (all-reduce, all-gather, reduce-scatter, send/recv) for Apple silicon and
//! Linux over RDMA on Thunderbolt, wire-compatible with
//! JACCL as shipped in MLX 0.32.5. Not affiliated with Apple or MLX.
//!
//! macOS uses [`librdma_rs`]. Linux uses the experimental
//! [`tb_uc` driver](https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536).
//! Mixed groups require macOS 26.3 or later for matching size classes.
//! Both use the same setup, message framing and collective algorithms.
//!
//! # Example
//!
//! ```no_run
//! use jaccl_rs::{Config, ReduceOp};
//!
//! # fn main() -> jaccl_rs::Result<()> {
//! // JACCL_RANK, JACCL_IBV_DEVICES and JACCL_COORDINATOR (or the MLX_*
//! // names), as for MLX's `jaccl` backend.
//! let mut group = jaccl_rs::init(&Config::from_env()?)?;
//! let mut data = vec![1.0_f32; 1024];
//! group.all_reduce_in_place(ReduceOp::Sum, &mut data)?;
//! let mut gathered = vec![0; 8 * group.size()];
//! group.all_gather(&[7; 8], &mut gathered)?;
//! # Ok(())
//! # }
//! ```
//!
//! # Wire compatibility
//!
//! A jaccl-rs rank can join a group with MLX/JACCL ranks. Matching JACCL:
//!
//! - **Setup:** the [side channel](SideChannel) (TCP via rank 0, or any
//!   [`AllGather`]) exchanges each queue pair's [`Destination`] in JACCL's
//!   order and layout; queue pairs are UC with 32 send/receive requests,
//!   PSN 7, MTU 1024 and local GID index 1.
//! - **Framing:** every message is a whole staging buffer of one of 8 size
//!   classes (4 KiB to 512 KiB, chosen from the per-wire message size; 4
//!   KiB only before macOS 26.3, see [`SizeClasses`]), two in flight per
//!   peer and direction. Larger messages are chunked, so any length works.
//! - **Algorithms:** the mesh and ring collectives, wire splits and size
//!   thresholds are JACCL's, so both sides post matching sends and
//!   receives.
//!
//! Collectives stage through reusable registered buffers. On Linux the
//! service copies for ordinary reads and writes. Registered channels can
//! opt into mapped DMA buffers on Linux. See the Linux setup guide.
//!
//! # Threads
//!
//! Collectives take `&mut self`. With several wires, a large collective
//! runs each extra wire on a thread the group keeps for its lifetime, as
//! JACCL's thread pool does.

#[cfg(target_os = "linux")]
pub mod affinity;
mod cancel;
pub mod channel;
mod config;
mod control;
#[cfg(target_os = "linux")]
mod cuda;
mod data;
mod domain;
mod element;
mod error;
#[cfg(any(test, feature = "fake"))]
pub mod fake;
mod group;
mod host;
mod link;
mod memory;
mod mesh;
#[cfg_attr(target_os = "linux", path = "linux.rs")]
mod rdma;
mod ring;
mod routed;
mod side_channel;
mod split;
mod store;
#[cfg(test)]
mod tests;
pub mod wire;

pub use crate::cancel::{AbortHandle, CancelRegistration, CancelToken, SetupContext};
pub use crate::channel::{
    Channel, ChannelBuilder, ChannelOptions, ChannelSet, ChannelSetBuilder, ConfigSetBuilder, Edge,
    EdgeTransport, Event, Incoming, Lease, Received, RegionError, RequestId, RoutedChannels,
    RoutedLink, Sent, TcpEdges, Ticket, ZeroCopy,
};
pub use crate::config::{Config, Devices};
pub use crate::control::{
    ControlParts, ControlRead, ControlShutdown, ControlStream, ControlWrite, Ready, Rendezvous,
    TcpAccept, TcpDial,
};
#[cfg(target_os = "linux")]
pub use crate::cuda::CudaBuffer;
pub use crate::domain::FailureDomain;
pub use crate::element::{Bool, Dtype, Element, ReduceOp};
pub use crate::error::{Error, Result};
pub use crate::group::{Group, init, init_with, is_available};
pub use crate::link::{Backend, Link};
pub use crate::memory::{Gather, Sink, Source};
pub use crate::mesh::MeshGroup;
pub use crate::rdma::{RdmaBackend, RdmaLink};
pub use crate::ring::RingGroup;
pub use crate::side_channel::{AllGather, SideChannel, TcpAllGather};
pub use crate::store::{MemoryStore, ScopedStore, Store, TcpStore, TcpStoreHost};
pub use crate::wire::{Destination, SizeClasses};
