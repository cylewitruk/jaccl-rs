//! Forming a group from a [`Config`] and running collectives on it.

use librdma_rs::sys::LibRdma;

use crate::config::Config;
use crate::element::{Element, ReduceOp};
use crate::error::{Error, Result};
use crate::link::{Backend, Link};
use crate::mesh::MeshGroup;
use crate::rdma::{RdmaBackend, RdmaLink};
use crate::ring::RingGroup;
use crate::side_channel::{AllGather, SideChannel, TcpAllGather};
use crate::wire::SizeClasses;

/// A JACCL communication group: a [mesh](MeshGroup) or a [ring](RingGroup).
///
/// Collectives must be called in the same order, with matching lengths, on
/// every rank. Like JACCL, nothing times out: a missing peer blocks the
/// caller, though a queue pair entering an error state is detected.
pub enum Group<L: Link = RdmaLink> {
    /// Fully connected.
    Mesh(MeshGroup<L>),
    /// Neighbours only.
    Ring(RingGroup<L>),
}

macro_rules! delegate {
    ($self:ident, $group:ident => $call:expr) => {
        match $self {
            Group::Mesh($group) => $call,
            Group::Ring($group) => $call,
        }
    };
}

/// The topology a [`Config`] selects, with its connectivity.
enum Shape {
    Mesh(Vec<Vec<String>>),
    Ring {
        left: Vec<String>,
        right: Vec<String>,
    },
}

impl Shape {
    /// As JACCL's `init`: a ring if preferred and valid, else a mesh if
    /// valid, else a ring.
    fn of(config: &Config) -> Result<Self> {
        let ring = || {
            config
                .ring_connectivity()
                .map(|(left, right)| Self::Ring { left, right })
        };
        if config.prefer_ring() && config.is_valid_ring() {
            ring()
        } else if config.is_valid_mesh() {
            config.mesh_connectivity().map(Self::Mesh)
        } else if config.is_valid_ring() {
            ring()
        } else {
            Err(Error::Config(
                "the configuration should define a valid mesh or a valid ring".into(),
            ))
        }
    }
}

impl<L: Link> Group<L> {
    /// Forms the group `config` describes, choosing the topology as JACCL's
    /// `init` does: a ring if preferred and valid, else a mesh if valid,
    /// else a ring.
    pub fn new<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        Self::build(backend, config, Shape::of(config)?, side_channel, classes)
    }

    fn build<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        shape: Shape,
        side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        match shape {
            Shape::Mesh(devices) => {
                MeshGroup::new(backend, config.rank(), &devices, side_channel, classes)
                    .map(Self::Mesh)
            }
            Shape::Ring { left, right } => RingGroup::new(
                backend,
                config.rank(),
                config.size(),
                &left,
                &right,
                side_channel,
                classes,
            )
            .map(Self::Ring),
        }
    }

    /// This rank.
    pub fn rank(&self) -> usize {
        delegate!(self, group => group.rank())
    }

    /// Number of ranks.
    pub fn size(&self) -> usize {
        delegate!(self, group => group.size())
    }

    /// Reduces `input` across ranks into `output` (same length).
    pub fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        output: &mut [T],
    ) -> Result<()> {
        delegate!(self, group => group.all_reduce(op, input, output))
    }

    /// Reduces `data` across ranks in place.
    pub fn all_reduce_in_place<T: Element>(&mut self, op: ReduceOp, data: &mut [T]) -> Result<()> {
        delegate!(self, group => group.all_reduce_in_place(op, data))
    }

    /// Gathers every rank's `input` into `output`, rank `r`'s at
    /// `output[r * input.len()..]`.
    pub fn all_gather(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        delegate!(self, group => group.all_gather(input, output))
    }

    /// Reduce-scatter with a sum: `input` holds `size` chunks of
    /// `output.len()` elements; rank `r` receives the sum of every rank's
    /// chunk `r`.
    pub fn sum_scatter<T: Element>(&mut self, input: &[T], output: &mut [T]) -> Result<()> {
        delegate!(self, group => group.sum_scatter(input, output))
    }

    /// Sends `data` to rank `dst` (a neighbour, in a ring), which must
    /// receive the same length.
    pub fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        delegate!(self, group => group.send(data, dst))
    }

    /// Receives `out.len()` bytes from rank `src` (a neighbour, in a ring).
    pub fn recv(&mut self, out: &mut [u8], src: usize) -> Result<()> {
        delegate!(self, group => group.recv(out, src))
    }

    /// Waits for every rank.
    pub fn barrier(&mut self) -> Result<()> {
        delegate!(self, group => group.barrier())
    }
}

/// Whether `librdma.dylib` loads (JACCL's `is_available`).
pub fn is_available() -> bool {
    LibRdma::get().is_ok()
}

/// Forms the group `config` describes over RDMA, exchanging addresses
/// through JACCL's TCP side channel at the configured coordinator. An
/// invalid configuration fails before connecting to any peer.
pub fn init(config: &Config) -> Result<Group> {
    let coordinator = config.coordinator().ok_or_else(|| {
        Error::Config("no coordinator (JACCL_COORDINATOR/MLX_JACCL_COORDINATOR)".into())
    })?;
    form(config, || {
        TcpAllGather::connect(config.rank(), config.size(), coordinator)
    })
}

/// As [`init`], exchanging addresses through `all_gather` instead.
pub fn init_with(config: &Config, all_gather: impl AllGather + 'static) -> Result<Group> {
    form(config, || Ok(all_gather))
}

/// Chooses the topology and loads `librdma.dylib` before `connect`, so
/// local errors surface without waiting for peers.
fn form<A: AllGather + 'static>(
    config: &Config,
    connect: impl FnOnce() -> Result<A>,
) -> Result<Group> {
    let shape = Shape::of(config)?;
    let mut backend = RdmaBackend::new()?;
    let side_channel = SideChannel::new(config.size(), connect()?);
    Group::build(
        &mut backend,
        config,
        shape,
        side_channel,
        SizeClasses::detect(),
    )
}
