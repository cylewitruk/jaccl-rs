//! Unofficial Rust-native port of MLX's JACCL: collective communication
//! (all-reduce, all-gather, reduce-scatter, send/recv) for Apple silicon
//! Macs over RDMA on Thunderbolt 5 (macOS 26.2+), wire-compatible with
//! JACCL as shipped in MLX 0.32.5. Not affiliated with Apple or MLX.
//!
//! Built on [`librdma_rs`], which provides the verbs bindings and buffer
//! ownership; this crate adds JACCL's setup protocol, message framing and
//! collective algorithms.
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
//! Data is staged through registered buffers, as in JACCL: one copy each
//! way, no per-call registration.
//!
//! # Threads
//!
//! Collectives take `&mut self`. With several wires, a large collective
//! runs one scoped thread per extra wire, as JACCL's thread pool does.

mod config;
mod element;
mod error;
mod side_channel;
pub mod wire;

pub use crate::config::{Config, Devices};
pub use crate::element::{Bool, Dtype, Element, ReduceOp};
pub use crate::error::{Error, Result};
pub use crate::side_channel::{AllGather, SideChannel, TcpAllGather};
pub use crate::wire::{Destination, SizeClasses};
