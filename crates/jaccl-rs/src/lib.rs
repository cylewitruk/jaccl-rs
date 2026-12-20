//! Thunderbolt RDMA collectives and point-to-point channels for Apple
//! silicon and Linux. This unofficial Rust port of MLX's JACCL is
//! independent of Apple and MLX.
//!
//! macOS uses [`librdma_rs`]. Linux uses the experimental
//! [`tb_uc` driver](https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536).
//! Mixed groups require macOS 26.3 or later for matching size classes.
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
//! Standard mesh and ring operations match MLX JACCL 0.32.5, including
//! all-reduce, all-gather, sum-scatter and point-to-point transfers.
//! Routing, channels, streaming gather and acknowledged shutdown require
//! jaccl-rs peers.
//!
//! - The [side channel](SideChannel) exchanges each queue pair's
//!   [`Destination`] in JACCL order. Use TCP via rank 0 or a custom
//!   [`AllGather`]. Queue pairs use UC, 32 send and receive requests,
//!   PSN 7, MTU 1024 and local GID index 1.
//! - Each wire uses two buffers per peer and direction for each of eight
//!   [size classes](SizeClasses) from 4 KiB to 512 KiB. macOS 26.2 uses
//!   only 4 KiB. Larger transfers are split into chunks.
//! - Matching algorithms, wire splits and size thresholds keep sends
//!   and receives aligned across ranks.
//!
//! When all peers support [sequencing](Group::is_sequenced), sends
//! include sequence trailers and end on a 16-byte boundary. Receives
//! reserve whole frames. A gap stops the group before the mismatched
//! payload is used. A missing final post still requires a
//! [timeout](Group::set_timeout).
//!
//! Collectives reuse registered slots. On Linux, ordinary reads and
//! writes copy through the kernel. Use [`RdmaBackend`] to request mapped
//! DMA buffers for collectives and channels. See the
//! [Linux setup guide](https://github.com/cylewitruk/jaccl-rs/blob/main/docs/linux.md).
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
pub use crate::config::{Config, Devices, StreamWindow};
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
