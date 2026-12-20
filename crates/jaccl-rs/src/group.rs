//! Forming a group from a [`Config`] and running collectives on it.

use core::fmt;
use core::mem::MaybeUninit;
use std::io;
use std::sync::Arc;
use std::sync::mpsc::Receiver;
use std::time::{Duration, Instant};

use crate::cancel::{AbortHandle, CancelToken, Cancellable as _, Failure, SetupContext};
use crate::config::Config;
use crate::data::check_len;
use crate::element::{Element, ReduceOp};
use crate::error::{Error, Result, during_setup};
use crate::link::{Backend, Link};
use crate::memory::{Gather, Sink, Source, Transfer};
use crate::mesh::MeshGroup;
use crate::rdma::{RdmaBackend, RdmaLink};
use crate::ring::RingGroup;
use crate::routed::{Plan, Routed};
use crate::side_channel::{
    self, AbortChannel, AbortStreams, AllGather, ControlHooks, SideChannel, TcpAllGather,
};
use crate::wire::SizeClasses;

/// A [mesh](MeshGroup), [ring](RingGroup) or [routed](Config::with_routing) group.
///
/// Collectives must be called in the same order, with matching lengths, on
/// every rank. Like JACCL, nothing times out by default: a missing peer
/// blocks the caller, though a queue pair entering an error state is
/// detected. [Sequenced groups](Self::is_sequenced) reject out-of-order
/// posts before using their payload. A missing final post still needs a
/// timeout. With legacy peers a later post can satisfy an earlier receive
/// after silent loss. jaccl-rs adds:
///
/// - a per-call [timeout](Self::set_timeout) and an absolute
///   [deadline](Self::set_deadline);
/// - [aborting](Self::abort_handle) from another thread;
/// - with an [abort channel](Config::with_abort_channel), aborting every
///   rank when one rank faults or exits.
///
/// A transfer failure, timeout or abort stops the group. Use [`check`](Self::check)
/// to query its state. Drop a stopped group and form a new one. Arguments
/// rejected before posting leave the group unchanged. Calls return only
/// once all workers have finished accessing the caller's buffers.
pub struct Group<L: Link = RdmaLink> {
    topology: Topology<L>,
    failure: Arc<Failure>,
    timeout: Option<Duration>,
    deadline: Option<Instant>,
    /// Closed, without aborting the peers, when the group drops.
    abort_channel: Option<(AbortChannel, Vec<Receiver<u8>>)>,
}

enum Topology<L: Link> {
    Mesh(MeshGroup<L>),
    Ring(RingGroup<L>),
    Routed(Box<Routed<L>>),
}

macro_rules! delegate {
    ($topology:expr, $group:ident => $call:expr) => {
        match $topology {
            Topology::Mesh($group) => $call,
            Topology::Ring($group) => $call,
            Topology::Routed($group) => $call,
        }
    };
}

/// The topology a [`Config`] selects, with its connectivity.
enum Shape {
    Routed(Plan),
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
        if config.routed() {
            Plan::new(config).map(Self::Routed)
        } else if config.prefer_ring() && config.is_valid_ring() {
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
    /// Forms the group `config` describes, exchanging addresses over
    /// `side_channel` and choosing the topology as JACCL's `init` does: a
    /// ring if preferred and valid, else a mesh if valid, else a ring.
    ///
    /// The [setup timeout](Config::with_setup_timeout) and
    /// [abort channel](Config::with_abort_channel) need JACCL's TCP side
    /// channel: see [`connect`](Self::connect). With another side channel,
    /// the timeout is not applied and the abort channel is rejected.
    pub fn new<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        if config.abort_channel() {
            return Err(Error::InvalidArgument(
                "the abort channel needs JACCL's TCP side channel".into(),
            ));
        }
        Self::build(backend, config, Shape::of(config)?, side_channel, classes)
    }

    /// Forms the group `config` describes over JACCL's TCP side channel at
    /// its coordinator, honouring the setup timeout and abort channel. An
    /// invalid configuration fails before connecting to any peer.
    pub fn connect<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        classes: SizeClasses,
    ) -> Result<Self> {
        let coordinator = config.coordinator().ok_or_else(|| {
            Error::Config("no coordinator (JACCL_COORDINATOR/MLX_JACCL_COORDINATOR)".into())
        })?;
        let shape = Shape::of(config)?;
        let deadline = config
            .setup_timeout()
            .and_then(|timeout| Instant::now().checked_add(timeout));
        let tcp = TcpAllGather::connect_until(config.rank(), config.size(), coordinator, deadline)
            .map_err(during_setup)?;
        let streams = AbortStreams::clone_from(&tcp, config.size())?;
        let side_channel = SideChannel::new(config.size(), tcp);
        let mut group =
            Self::build(backend, config, shape, side_channel, classes).map_err(during_setup)?;
        // The last exchange may have finished after the deadline.
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(Error::TimedOut("setup: the setup deadline passed".into()));
        }
        if config.abort_channel() {
            let channel =
                AbortChannel::start(streams, deadline, &group.failure, ControlHooks::default())
                    .map_err(during_setup)?;
            group.abort_channel = Some(channel);
        } else {
            streams.release()?;
        }
        Ok(group)
    }

    fn build<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        shape: Shape,
        side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        let topology = match shape {
            Shape::Routed(plan) => Topology::Routed(Box::new(Routed::new(
                backend,
                config,
                plan,
                side_channel,
                classes,
            )?)),
            Shape::Mesh(devices) => {
                MeshGroup::new(backend, config.rank(), &devices, side_channel, classes)
                    .map(Topology::Mesh)?
            }
            Shape::Ring { left, right } => RingGroup::open(
                backend,
                config.rank(),
                config.size(),
                (&left, &right),
                config.stream_window(),
                side_channel,
                classes,
            )
            .map(Topology::Ring)?,
        };
        let failure = Arc::clone(delegate!(&topology, group => group.failure()));
        Ok(Self {
            topology,
            failure,
            timeout: None,
            deadline: None,
            abort_channel: None,
        })
    }

    /// This rank.
    pub fn rank(&self) -> usize {
        delegate!(&self.topology, group => group.rank())
    }

    /// Number of ranks.
    pub fn size(&self) -> usize {
        delegate!(&self.topology, group => group.size())
    }

    /// Whether every rank negotiated per-post loss detection. Groups with
    /// an MLX or legacy peer use the original unsequenced data format.
    pub fn is_sequenced(&self) -> bool {
        delegate!(&self.topology, group => group.is_sequenced())
    }

    /// Whether both peers agreed to the extended credit-free streaming window.
    pub fn has_extended_stream_window(&self) -> bool {
        matches!(&self.topology, Topology::Ring(ring) if ring.has_extended_stream_window())
    }

    /// Whether the group uses the ring protocol.
    pub fn is_ring(&self) -> bool {
        matches!(self.topology, Topology::Ring(_))
    }

    /// Whether this group uses cooperative routing.
    pub fn is_routed(&self) -> bool {
        matches!(self.topology, Topology::Routed(_))
    }

    /// Forward one matching send/receive on intermediate ranks. Ranks outside
    /// the path do nothing. Endpoints call `send` and `recv` instead. Operations
    /// sharing any link must be issued in the same order at both ends.
    pub fn forward(&mut self, src: usize, dst: usize, bytes: usize) -> Result<()> {
        self.run(|topology| match topology {
            Topology::Routed(group) => group.forward(src, dst, bytes),
            _ => Err(Error::InvalidArgument(
                "forward requires a routed group".into(),
            )),
        })
    }

    /// Bounds each later call: one that has not finished after `timeout`
    /// fails with [`Error::TimedOut`], poisoning the group. `None` (the
    /// default) waits indefinitely, as JACCL does.
    pub fn set_timeout(&mut self, timeout: Option<Duration>) {
        self.timeout = timeout;
    }

    /// The per-call timeout.
    pub fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    /// Bounds each later call by an absolute `deadline`, as well as by the
    /// [timeout](Self::set_timeout): a call still running at whichever
    /// comes first fails with [`Error::TimedOut`]. `None` (the default)
    /// sets none.
    pub fn set_deadline(&mut self, deadline: Option<Instant>) {
        self.deadline = deadline;
    }

    /// The absolute deadline.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// A handle that aborts this group from any thread.
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle::new(&self.failure)
    }

    /// Fails if the group stopped: a call failed or timed out, or the group
    /// was aborted.
    pub fn check(&self) -> Result<()> {
        self.failure.check()
    }

    /// The earlier of the relative and absolute limits for one call.
    fn call_deadline(&self) -> Option<Instant> {
        let after_timeout = self
            .timeout
            .and_then(|timeout| Instant::now().checked_add(timeout));
        match (after_timeout, self.deadline) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        }
    }

    /// Collectively release the group after every rank has finished its
    /// matching operations. Call once on every rank, including idle ranks. All ranks must support close.
    /// This is a jaccl-rs extension. With MLX peers use ordinary drop.
    ///
    /// The timeout and deadline cover the control handshake. Provider
    /// destructors and custom all-gather callbacks cannot be preempted.
    /// Errors consume the group too. Success confirms peer participation,
    /// not the status of platform-specific destructors.
    pub fn close(self) -> Result<()> {
        self.close_in_order(L::CLOSE_FIRST)
    }

    /// Run the negotiated shutdown phases using the local provider's release order.
    pub(crate) fn close_in_order(mut self, release_first: bool) -> Result<()> {
        self.check()?;
        let deadline = self.call_deadline();
        let failure = &self.failure;
        let _armed = failure.arm(deadline);
        let rank = self.rank();
        let mut side = delegate!(&mut self.topology, group => group.control.take())
            .expect("the group owns the setup connection until close");

        // The abort channel already owns the readers when enabled. Otherwise
        // use the setup all-gather with the current call's cancellation state.
        let _wake = if self.abort_channel.is_none() {
            let cancel = CancelToken::new();
            let context = SetupContext::new(deadline, Some(cancel.clone()));
            failure.on_fault(Box::new(move |_| cancel.cancel()));
            side.prepare_close(&context)?
        } else {
            None
        };
        let mut rendezvous = |phase: u8| -> Result<()> {
            failure.check_deadline()?;
            let result = if let Some((channel, receivers)) = &self.abort_channel {
                channel.rendezvous(rank, receivers, phase, deadline)
            } else {
                side.all_gather_i32(i32::from(phase)).and_then(|values| {
                    if values.iter().all(|&value| value == i32::from(phase)) {
                        Ok(())
                    } else {
                        Err(Error::Protocol("out-of-order group close".into()))
                    }
                })
            };
            failure.check_deadline()?;
            match result {
                Err(Error::SideChannel(e)) if e.kind() == io::ErrorKind::TimedOut => {
                    Err(Error::TimedOut("group close".into()))
                }
                other => other,
            }
        };

        // First protect the last receive, then retire firmware paths while
        // their peers are live. Do not allow reopen until both have released.
        let mut links = Some(self.topology);
        let result = (|| {
            rendezvous(side_channel::FINISHED)?;
            if release_first {
                drop(links.take());
            }
            rendezvous(side_channel::RELEASED)?;
            drop(links.take());
            rendezvous(side_channel::CLOSED)
        })();
        result.map_err(|error| failure.record(error))
    }

    /// Runs `op` with the per-call deadline, failing if the group stopped
    /// before or during it, or `op` finished after the deadline.
    fn run<R>(&mut self, op: impl FnOnce(&mut Topology<L>) -> Result<R>) -> Result<R> {
        self.failure.check()?;
        let _armed = self.failure.arm(self.call_deadline());
        match op(&mut self.topology) {
            // Rejected before anything was posted; the group is unchanged.
            Err(error @ (Error::InvalidArgument(_) | Error::Config(_))) => Err(error),
            // An abort or timeout recorded meanwhile caused or outranks the
            // operation's own error; otherwise that error is the original.
            Err(error) => {
                // A routed schedule can fail between posts, before the next
                // provider call gets a chance to latch the group's failure.
                if self.is_routed() && self.failure.check().is_ok() {
                    return Err(self.failure.record(error));
                }
                Err(self.failure.interruption().unwrap_or(error))
            }
            // Still armed: a late finish is a timeout.
            Ok(value) => self.failure.check_deadline().map(|()| value),
        }
    }

    /// Reduces `input` across ranks into `output` (same length).
    /// Routed ranks use a fixed tree order for each topology.
    /// For floating-point reproducibility on a mesh, see [`MeshGroup::all_reduce`].
    pub fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        output: &mut [T],
    ) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.all_reduce(op, input, output)))
    }

    /// Reduces `data` in place with the same ordering as [`all_reduce`](Self::all_reduce).
    pub fn all_reduce_in_place<T: Element>(&mut self, op: ReduceOp, data: &mut [T]) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.all_reduce_in_place(op, data)))
    }

    /// Produce and consume transport slots directly on the first wire.
    /// All ranks must call this protocol with the same byte count. Returning
    /// an error from a callback terminates the group. Timeouts cannot
    /// preempt a callback.
    pub fn all_gather_with(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.all_gather_with(bytes, io)))
    }

    /// Stream a source into a rank-major destination, including opaque
    /// device allocations. Uses the same protocol as [`Self::all_gather_with`].
    pub fn all_gather_memory<S: Source + ?Sized, D: Sink + ?Sized>(
        &mut self,
        source: &mut S,
        destination: &mut D,
    ) -> Result<()> {
        let stride = source.byte_len();
        if stride > destination.capacity_bytes() / self.size() {
            return Err(Error::InvalidArgument(
                "gather destination too small".into(),
            ));
        }
        self.all_gather_with(
            stride,
            &mut Transfer {
                source,
                destination,
                stride,
            },
        )
    }

    /// Gathers every rank's `input` into `output`, rank `r`'s at
    /// `output[r * input.len()..]`.
    pub fn all_gather(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.all_gather(input, output)))
    }

    /// Like [`Self::all_gather`], accepting uninitialized storage. Only
    /// success guarantees that every output byte has been initialized.
    pub fn all_gather_uninit(
        &mut self,
        input: &[u8],
        output: &mut [MaybeUninit<u8>],
    ) -> Result<()> {
        self.run(|topology| match topology {
            Topology::Mesh(group) => group.gather_into(input, output),
            Topology::Routed(group) => group.all_gather(input, output),
            Topology::Ring(group) => {
                let expected = input
                    .len()
                    .checked_mul(group.size())
                    .ok_or_else(|| Error::InvalidArgument("gather size overflow".into()))?;
                check_len(output.len(), expected)?;

                // Ring forwards received pieces out of the destination.
                output.fill(MaybeUninit::new(0));
                // SAFETY: the fill initialized every byte before the borrow.
                group.all_gather(input, unsafe { output.assume_init_mut() })
            }
        })
    }

    /// Reduce-scatter with a sum: `input` holds `size` chunks of
    /// `output.len()` elements; rank `r` receives the sum of every rank's
    /// chunk `r`.
    /// Routed ranks use a fixed tree order for each topology.
    /// For floating-point reproducibility on a mesh, see [`MeshGroup::sum_scatter`].
    pub fn sum_scatter<T: Element>(&mut self, input: &[T], output: &mut [T]) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.sum_scatter(input, output)))
    }

    /// Fails unless [`send`](Self::send) and [`recv`](Self::recv) can reach
    /// `peer`: any other rank in a mesh or routed group, a neighbour in a ring.
    pub fn check_peer(&self, peer: usize) -> Result<()> {
        delegate!(&self.topology, group => group.check_peer(peer))
    }

    /// Sends `data` to rank `dst` (a neighbour, in a ring), which must
    /// receive the same length. Routed intermediates call [`forward`](Self::forward).
    pub fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.send(data, dst)))
    }

    /// Receives `out.len()` bytes from rank `src` (a neighbour, in a ring).
    /// Routed intermediates call [`forward`](Self::forward).
    pub fn recv(&mut self, out: &mut [u8], src: usize) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.recv_into(out, src)))
    }

    /// Like [`Self::recv`], accepting uninitialized storage. On failure
    /// the destination may be only partially initialized.
    pub fn recv_uninit(&mut self, out: &mut [MaybeUninit<u8>], src: usize) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.recv_into(out, src)))
    }

    /// Waits for every rank on the data links. For independent confirmation
    /// over TCP use [`control_barrier`](Self::control_barrier).
    pub fn barrier(&mut self) -> Result<()> {
        self.run(|topology| delegate!(topology, group => group.barrier()))
    }

    /// Waits for every rank on the TCP [abort channel](Config::with_abort_channel).
    ///
    /// Call on every rank after a matching operation, before using its output
    /// or posting the next operation. If a receive is missing, no rank can
    /// start the next transfer and accidentally satisfy it. Set a
    /// [timeout](Self::set_timeout) to bound the wait. This adds a control
    /// round trip. It cannot verify payload integrity or separate operations
    /// within a batch.
    ///
    /// Every peer must support this barrier and enable the abort channel.
    /// Without the channel, this returns [`Error::InvalidArgument`] and
    /// leaves the group usable. Older peers abort on an unknown frame.
    pub fn control_barrier(&mut self) -> Result<()> {
        self.check()?;
        let Some((channel, receivers)) = &self.abort_channel else {
            return Err(Error::InvalidArgument(
                "control_barrier requires the abort channel on every rank".into(),
            ));
        };

        let deadline = self.call_deadline();
        let failure = &self.failure;
        let _armed = failure.arm(deadline);
        failure.check_deadline()?;
        let result = channel.rendezvous(
            self.rank(),
            receivers,
            side_channel::CONTROL_BARRIER,
            deadline,
        );
        failure.check_deadline()?;

        match result {
            Err(Error::SideChannel(e)) if e.kind() == io::ErrorKind::TimedOut => {
                failure.time_out("control barrier");
                failure.check()
            }
            Err(Error::TimedOut(reason)) => {
                failure.time_out(&reason);
                failure.check()
            }
            Err(Error::Aborted(reason)) => {
                failure.abort(&reason);
                failure.check()
            }
            Err(error) => Err(failure.record(error)),
            Ok(()) => Ok(()),
        }
    }
}

impl<L: Link> fmt::Debug for Group<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Group")
            .field("rank", &self.rank())
            .field("size", &self.size())
            .field("ring", &self.is_ring())
            .field("routed", &self.is_routed())
            .field("timeout", &self.timeout)
            .field("deadline", &self.deadline)
            .field("abort_channel", &self.abort_channel.is_some())
            .field("failure", &self.failure)
            .finish_non_exhaustive()
    }
}

/// Whether the native provider is available on this host.
pub fn is_available() -> bool {
    crate::rdma::is_available()
}

/// Forms the group `config` describes over RDMA, exchanging addresses
/// through JACCL's TCP side channel at the configured coordinator (see
/// [`Group::connect`]).
pub fn init(config: &Config) -> Result<Group> {
    Group::connect(&mut RdmaBackend::new()?, config, SizeClasses::detect())
}

/// As [`init`], exchanging addresses through `all_gather` instead (see
/// [`Group::new`]).
pub fn init_with(config: &Config, all_gather: impl AllGather + 'static) -> Result<Group> {
    Group::new(
        &mut RdmaBackend::new()?,
        config,
        SideChannel::new(config.size(), all_gather),
        SizeClasses::detect(),
    )
}
