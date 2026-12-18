//! A point-to-point message channel between two processes: requests with
//! correlated replies, one-way messages, and non-blocking submission, for
//! callers interleaving several streams. A jaccl-rs extension: both ends
//! must run jaccl-rs.
//!
//! [`Channel::connect`] pairs the two ranks of a two-rank [`Config`](crate::Config)
//! through its coordinator. [`ChannelBuilder`] connects any two processes,
//! in a job of any size or topology, over a [`ControlStream`](crate::ControlStream)
//! the caller provides or a [`Rendezvous`](crate::Rendezvous) establishes,
//! with optional identities and a cancellable [`SetupContext`](crate::SetupContext).
//! By default each channel has its own failure domain: a fault on one
//! doesn't touch another. Channels that join a [`FailureDomain`] share
//! their fate. Each channel uses one queue pair. Channels and groups share
//! the provider's queue-pair limit.
//!
//! Each rank posts a ring of equal receive slots and announces their size
//! and its largest message at setup. A message travels as one or more
//! segments, each spanning one slot of the receiver's size (Thunderbolt
//! requires a receive to span the send's frame count): a whole slot, or
//! from registered memory its header and payload, padded to the slot's
//! frames ([below](#without-copies)). It is delivered
//! once every segment arrived. Credits keep sends within the peer's posted
//! receives (per segment) and its inbox (per message): both are cumulative
//! totals, carried in every segment's header and, when no traffic flows,
//! over the control connection (which also carries aborts) by a driver
//! thread per channel. The driver also asks an idle peer for credit
//! (NUDGE), serves such requests, and runs the closing drain, in which both
//! sides announce what they sent and confirm what they received.
//!
//! A reply can be written straight into memory the requester chooses as its
//! segments arrive ([`Channel::submit_into`]; [`Channel::exchange`] does so
//! with its buffer), such as an MLX array's shared Metal buffer, with no
//! copy at the claim.
//!
//! # Without copies
//!
//! Memory the caller owns, registered once with [`Channel::register`]
//! (such as a Metal buffer in shared storage), is sent from in place:
//! [`Channel::send_region`], [`submit_region`](Channel::submit_region) and
//! [`reply_region`](Channel::reply_region) take a part of it holding
//! [`HEADER_BYTES`] for the header, then the payload, and hand it back as a
//! [`Sent`] once the NIC is done ([`Channel::reclaim`]). A message larger
//! than one of the peer's slots is copied through staging buffers instead.
//!
//! In [zero-copy mode](ZeroCopy), a message that fits one receive slot
//! stays in it, to be claimed as a [`Lease`] ([`Channel::serve_lease`],
//! [`Channel::wait_lease`]): the slot is posted again when the lease is
//! dropped. The slots can be the caller's memory
//! ([`ZeroCopy::recv_arena`]), so a GPU reads a message where it landed.
//! A slot fits a message only if a send and its receive span the same
//! number of 4 KiB frames, as Thunderbolt requires: size each direction's
//! slots for its messages ([`ChannelOptions::recv_slot_bytes`]). A send
//! from registered memory is its header and payload, padded with zeros to
//! the peer's slot frames, rather than a whole slot.
//!
//! Sends land in the receives a rank posted, in posting order: the receiver,
//! not the sender, decides where a message lands. A held slot isn't posted,
//! so the peer has one receive fewer until it is released; at most
//! [`ZeroCopy::max_held`] slots are held at once (by default all but one),
//! and messages beyond that are copied out, so the peer can always make
//! progress.

mod driver;
mod protocol;
mod set;
mod setup;
mod state;
mod zero_copy;

use core::cell::Cell;
use core::fmt;
use std::hint;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub use self::protocol::{HEADER_BYTES, PROTOCOL_VERSION};
pub use self::set::{
    ChannelSet, ChannelSetBuilder, ConfigSetBuilder, Edge, EdgeTransport, RoutedChannels,
    RoutedLink, TcpEdges,
};
pub use self::setup::ChannelBuilder;
pub use self::zero_copy::{Lease, RegionError, Sent, ZeroCopy};

use self::driver::Driver;
use self::protocol::{Hello, Kind, MAX_POSTED_FRAMES};
use self::state::{Dest, Out, State};
use crate::cancel::{AbortHandle, Failure};
use crate::control;
use crate::domain::{self, FailureDomain, Membership};
use crate::error::{Error, Result};
use crate::link::Link;
use crate::rdma::RdmaLink;
use crate::side_channel::{AbortChannel, ControlHooks};
use crate::wire::{FRAME_SIZE, MAX_RECV_WR, MAX_SEND_WR};

/// Polls before the driver and callers outside reply waits back off.
const SPINS: u32 = 64;
/// How long the driver waits, serving a NUDGE only a held slot's release
/// can answer, before it polls again (for a segment still in flight).
const STALL_POLL: Duration = Duration::from_micros(100);
/// How long dropping a channel waits for the closing drain.
const DROP_CLOSE: Duration = Duration::from_secs(1);
/// [`Peer::drain`] before the peer announced its drain.
const NO_DRAIN: u64 = u64::MAX;
const DEADLINE_PASSED: &str = "the operation's deadline passed";

/// How a rank sizes its side of a [`Channel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelOptions {
    /// The largest message this rank receives (1 to `u32::MAX` bytes),
    /// enforced exactly.
    pub max_recv_payload: usize,
    /// The size of this rank's receive slots, in whole 4 KiB frames (4 KiB
    /// to 4,190,208 bytes, 1,023 frames). Each carries a 64-byte header and
    /// one segment of a message; every segment the peer sends spans this
    /// many frames.
    /// `None` sizes one slot to fit the largest message, up to 1,023
    /// frames; set it explicitly for large messages, as `recv_slots` slots
    /// must fit 1,023 frames in all.
    pub recv_slot_bytes: Option<usize>,
    /// Receive slots this rank keeps posted (1 to 32), spanning at most
    /// 1,023 frames in all (Apple's limit for posted receives): 31 slots of
    /// 132 KiB, for example.
    pub recv_slots: usize,
    /// Unsolicited messages (requests and one-way) this rank holds
    /// unclaimed, or partly received, at most.
    pub inbox: usize,
    /// Segments in flight at most (1 to 32). Fewer are used if that many of
    /// the peer's slots would exceed 1,023 frames, Apple's limit for posted
    /// sends.
    pub send_slots: usize,
    /// Requests awaiting their reply at most.
    pub max_outstanding: usize,
}

impl Default for ChannelOptions {
    /// 64 KiB messages in one slot each, 8 receive slots, 4 inbox entries,
    /// 4 segments in flight and 4 outstanding requests.
    fn default() -> Self {
        Self {
            max_recv_payload: 64 << 10,
            recv_slot_bytes: None,
            recv_slots: 8,
            inbox: 4,
            send_slots: 4,
            max_outstanding: 4,
        }
    }
}

impl ChannelOptions {
    /// The receive slot size, in whole frames.
    fn slot_bytes(&self) -> usize {
        self.recv_slot_bytes.unwrap_or_else(|| {
            (self.max_recv_payload + HEADER_BYTES)
                .next_multiple_of(FRAME_SIZE)
                .min(MAX_POSTED_FRAMES * FRAME_SIZE)
        })
    }

    fn validate(&self) -> Result<()> {
        let invalid = |what: &str| Err(Error::InvalidArgument(what.into()));
        // Before rounding, which could otherwise overflow.
        if !(1..=protocol::max_message()).contains(&self.max_recv_payload) {
            return invalid("max_recv_payload must be 1 to 4,294,967,295 bytes");
        }
        if self.recv_slot_bytes.is_some_and(|bytes| {
            !(FRAME_SIZE..=MAX_POSTED_FRAMES * FRAME_SIZE).contains(&bytes)
                || !bytes.is_multiple_of(FRAME_SIZE)
        }) {
            return invalid("recv_slot_bytes must be whole 4 KiB frames, 4 KiB to 4,190,208 bytes");
        }
        if !(1..=MAX_RECV_WR as usize).contains(&self.recv_slots) {
            return invalid("recv_slots must be 1 to 32");
        }
        if self.recv_slots * (self.slot_bytes() / FRAME_SIZE) > MAX_POSTED_FRAMES {
            return invalid(
                "recv_slots × slot frames must be at most 1,023, Apple's limit for posted receives: use fewer or smaller slots",
            );
        }
        if !(1..=MAX_SEND_WR as usize).contains(&self.send_slots) {
            return invalid("send_slots must be 1 to 32");
        }
        if self.inbox == 0 || self.max_outstanding == 0 {
            return invalid("inbox and max_outstanding must be positive");
        }
        Ok(())
    }
}

/// A request awaiting its reply.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Ticket(u64);

/// A received request, to answer with [`Channel::reply`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct RequestId(u64);

macro_rules! id {
    ($ty:ident) => {
        impl $ty {
            /// The message id, unique per sender.
            pub fn id(self) -> u64 {
                self.0
            }

            /// From a message id (as returned by [`id`](Self::id)).
            pub fn from_id(id: u64) -> Self {
                Self(id)
            }
        }
    };
}
id!(Ticket);
id!(RequestId);

/// A claimed reply: its tag and the bytes copied out.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Received {
    /// The sender's tag.
    pub tag: u64,
    /// The message length.
    pub len: usize,
}

/// A claimed unsolicited message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Incoming {
    /// The sender's tag.
    pub tag: u64,
    /// The message length.
    pub len: usize,
    /// The request to reply to; `None` for a one-way message.
    pub request: Option<RequestId>,
}

/// A message that arrived whole, reported once by [`Channel::poll`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Event {
    /// The reply to `ticket` can be claimed.
    Reply {
        /// The request it answers.
        ticket: Ticket,
        /// The reply's tag.
        tag: u64,
        /// Its length.
        len: usize,
    },
    /// An unsolicited message can be claimed with [`Channel::serve`].
    /// Reported in the order the messages started arriving.
    Incoming {
        /// Its tag.
        tag: u64,
        /// Its length.
        len: usize,
    },
}

/// The send slots to allocate: as many as asked, but no more than fit
/// [`MAX_POSTED_FRAMES`] at the peer's slot size (which [`Hello::decode`]
/// keeps within it), so posting never exceeds the provider's limit (which
/// would fail mid-message).
fn send_slots(options: &ChannelOptions, theirs: &Hello) -> usize {
    let frames = theirs.slot_bytes / FRAME_SIZE;
    options.send_slots.min(MAX_POSTED_FRAMES / frames)
}

/// What this rank knows of its peer, shared with the control connection's
/// reader.
struct Peer {
    /// The peer's cumulative posted receives (physical credit).
    posted: AtomicU64,
    /// The peer's cumulative granted inbox entries.
    inbox: AtomicU64,
    /// The peer's announced segment total, once it started closing
    /// ([`NO_DRAIN`] before).
    drain: AtomicU64,
    /// The peer received everything this rank announced.
    done: AtomicBool,
    /// This rank received everything the peer announced, and said so.
    done_sent: AtomicBool,
    /// The peer's control connection closed normally.
    closed: AtomicBool,
}

impl Peer {
    fn new(theirs: &Hello) -> Self {
        Self {
            posted: AtomicU64::new(theirs.recv_slots),
            inbox: AtomicU64::new(theirs.inbox),
            drain: AtomicU64::new(NO_DRAIN),
            done: AtomicBool::new(false),
            done_sent: AtomicBool::new(false),
            closed: AtomicBool::new(false),
        }
    }

    /// Grants can arrive out of order over different paths.
    fn grant(&self, posted: u64, inbox: u64) {
        self.posted.fetch_max(posted, Ordering::AcqRel);
        self.inbox.fetch_max(inbox, Ordering::AcqRel);
    }

    /// The peer's announced segment total, once it started closing.
    fn drain(&self) -> Option<u64> {
        let count = self.drain.load(Ordering::Acquire);
        (count != NO_DRAIN).then_some(count)
    }

    /// Whether both sides confirmed receiving everything.
    fn drained(&self) -> bool {
        self.done.load(Ordering::Acquire) && self.done_sent.load(Ordering::Acquire)
    }

    /// Hooks updating `peer` and `driver` from the control connection.
    fn hooks(peer: &Arc<Self>, driver: &Arc<Driver>, failure: &Arc<Failure>) -> ControlHooks {
        let credit = Arc::clone(peer);
        let (close, close_failure) = (Arc::clone(peer), Arc::clone(failure));
        let nudge = Arc::clone(driver);
        let (drain, drain_driver) = (Arc::clone(peer), Arc::clone(driver));
        let (done, done_driver) = (Arc::clone(peer), Arc::clone(driver));
        ControlHooks {
            credit: Some(Box::new(move |posted, inbox| {
                credit.grant(posted, inbox);
            })),
            close: Some(Box::new(move || {
                close.closed.store(true, Ordering::Release);
                // A clean close comes only after both sides' DONE.
                if !close.drained() {
                    close_failure.abort("the peer closed the channel before draining it");
                }
            })),
            nudge: Some(Box::new(move |at| nudge.peer_short_of_credit(at))),
            drain: Some(Box::new(move |count| {
                drain.drain.store(count, Ordering::Release);
                drain_driver.start_drain();
            })),
            done: Some(Box::new(move || {
                done.done.store(true, Ordering::Release);
                done_driver.wake();
            })),
        }
    }
}

/// What the channel's callers and its driver thread share.
struct Shared<L: Link> {
    state: Mutex<State<L>>,
    peer: Arc<Peer>,
    failure: Arc<Failure>,
    driver: Arc<Driver>,
}

/// The writer can observe a disconnect before the watcher reads the
/// abort frame. Whichever wins must identify the same peer. Local
/// shutdown can also produce `NotConnected` after a fault, but the
/// first recorded cause still wins.
#[cold]
fn report_write_error(failure: &Failure, label: &str, error: io::Error) {
    if control::disconnected(&error) {
        failure.abort(&format!("lost the connection to {label}: {error}"));
    } else {
        failure.record(Error::SideChannel(error));
    }
}

/// The driver thread: grants owed credit, sends NUDGEs, serves the peer's
/// NUDGEs and runs the closing drain, until stopped.
fn drive<L: Link>(shared: &Shared<L>, control: &AbortChannel, label: &str) {
    let Shared {
        peer,
        failure,
        driver,
        ..
    } = shared;
    let report = |sent: io::Result<()>| {
        if let Err(error) = sent
            && !peer.closed.load(Ordering::Acquire)
        {
            report_write_error(failure, label, error);
        }
    };
    let mut announced = false;
    // This rank's DONE reached the socket.
    let mut done_written = false;
    let mut spins = 0_u32;
    // Consecutive steps serving a NUDGE that found nothing to do.
    let mut stalls = 0_u32;
    while let Some(work) = driver.next() {
        // Once the peer announced its drain it sends nothing more, so it
        // needs no credit. Skipping these also keeps them off a socket the
        // peer may close: it closes only after this thread's DONE, which
        // follows them.
        let peer_draining = peer.drain().is_some();
        if let Some(at) = work.serve
            && peer_draining
        {
            driver.served(at);
        }
        if let Some((posted, inbox)) = work.grant
            && !peer_draining
        {
            report(control.send_credit(posted, inbox));
        }
        if let Some(at) = work.nudge
            && !peer_draining
        {
            report(control.send_nudge(at));
        }
        // A closing peer sends nothing more: its NUDGE needs no answer.
        let serve = work.serve.filter(|_| !peer_draining);
        if serve.is_none() && !work.drain {
            spins = 0;
            continue;
        }
        if failure.check().is_err() {
            driver.fault();
            continue;
        }
        let mut stalled = false;
        let step = {
            // A poisoned lock means a call panicked mid-step: fault rather
            // than touch state (or a destination) it may have left behind.
            let Ok(mut state) = shared.state.lock() else {
                failure.abort("a channel call panicked");
                driver.fault();
                continue;
            };
            let step = state.progress(peer).and_then(|handled| {
                if let Some(at) = serve {
                    if state.posted_total() > at {
                        driver.served(at);
                    } else {
                        // Nothing arrived, and slots are held: only a
                        // release (which wakes this thread) or a segment
                        // still in flight can serve it. Wait, not spin.
                        stalled = handled == 0 && state.held() > 0;
                    }
                }
                if work.drain {
                    state.drain_step(peer, announced)
                } else {
                    Ok((None, false))
                }
            });
            // Credit flows at once while serving or draining.
            state.owe(true);
            step
        };
        match step {
            Err(error) => {
                failure.record(error);
                driver.fault();
            }
            Ok((announce, done)) => {
                if let Some(count) = announce {
                    announced = true;
                    report(control.send_drain(count));
                }
                // Marked before it's written: the peer may tear down as
                // soon as it reads it, and its CLOSE must not look early.
                if done && !peer.done_sent.swap(true, Ordering::AcqRel) {
                    match control.send_done() {
                        Ok(()) => done_written = true,
                        // Latched even if the peer closed: without its DONE
                        // the drain can't finish, so close must fail, not
                        // wait.
                        Err(error) => report_write_error(failure, label, error),
                    }
                }
                if done_written && peer.done.load(Ordering::Acquire) && failure.check().is_ok() {
                    driver.set_drained();
                }
            }
        }
        spins = spins.saturating_add(1);
        // After a spin of empty polls, in case a segment was just in
        // flight. A release since `next` handed out this work ends the
        // pause at once.
        stalls = if stalled { stalls + 1 } else { 0 };
        if stalls >= SPINS {
            driver.pause(work.signals, STALL_POLL);
            continue;
        }
        if spins < SPINS {
            hint::spin_loop();
        } else {
            thread::yield_now();
        }
    }
}

/// A point-to-point message channel; see the [module docs](self).
///
/// Every method takes `&self`: one thread may wait for a reply while
/// another submits or serves. Faults poison the channel as they do a
/// [`Group`](crate::Group): a failed transfer, an abort, a wait on a
/// submitted request that times out, or a send whose deadline passes after
/// part of it was sent. Waiting for credit before anything is sent, and an
/// idle [`serve`](Self::serve), time out without poisoning.
///
/// Dropping a channel closes it as [`close`](Self::close) does, waiting up
/// to 1 s for the drain, then (if it timed out) up to 1 s more to write the
/// abort to the peer.
pub struct Channel<L: Link = RdmaLink> {
    /// Dropped first, after the driver stops: tells the peer this rank
    /// closed (or faulted) before the queue pair goes away.
    _control: Arc<AbortChannel>,
    shared: Arc<Shared<L>>,
    driver: Option<JoinHandle<()>>,
    rank: usize,
    local_id: Option<u64>,
    peer_id: Option<u64>,
    max_send_payload: usize,
    /// The payload one segment to the peer carries.
    peer_segment: usize,
    /// The peer accepts segments shorter than its slots.
    peer_padding: protocol::Padding,
    /// Zero-copy mode.
    zero_copy: bool,
    /// Its failure domain membership, if any; left after the drain.
    domain: Option<Membership>,
    /// The closing drain ran (or was given up).
    closed: bool,
}

impl<L: Link> fmt::Debug for Channel<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("local_id", &self.local_id)
            .field("peer_id", &self.peer_id)
            .field("max_send_payload", &self.max_send_payload)
            .field("failure", &self.shared.failure)
            .finish_non_exhaustive()
    }
}

/// Waiting for a specific reply can take less than a scheduling quantum.
/// Credit and unsolicited traffic may need the channel driver to run first.
enum PollWindow {
    /// Count misses before yielding to other runnable threads.
    Brief(u32),
    /// Start timing only when the reply isn't already available.
    Reply,
    /// Time of the first missed reply poll.
    Active(Instant),
    /// Yield on the next miss and every miss thereafter.
    Yielding,
}

impl PollWindow {
    /// Only a ticket claim waits for the peer to answer a posted request.
    fn for_wait(expiry: Expiry) -> Self {
        match expiry {
            Expiry::Benign => Self::Brief(0),
            Expiry::Fatal(_) => Self::Reply,
        }
    }

    /// A segmented reply can need more receive credit before it can finish.
    fn grant_due(&mut self) {
        if matches!(self, Self::Reply | Self::Active(_)) {
            *self = Self::Yielding;
        }
    }

    /// Poll once more at expiry in case the reply arrived while we were descheduled.
    fn spin_again(&mut self, now: impl FnOnce() -> Instant) -> bool {
        match self {
            Self::Brief(spins) => {
                *spins = spins.saturating_add(1);
                return *spins < SPINS;
            }
            Self::Reply => *self = Self::Active(now()),
            Self::Active(start) if now().duration_since(*start) >= Duration::from_millis(1) => {
                *self = Self::Yielding;
            }
            Self::Active(_) => {}
            Self::Yielding => return false,
        }
        true
    }

    /// Called only after releasing the channel lock.
    fn pause(&mut self) {
        if self.spin_again(Instant::now) {
            hint::spin_loop();
        } else {
            thread::yield_now();
        }
    }
}

/// How long a send may wait.
#[derive(Clone, Copy)]
enum Wait {
    /// Not at all: the whole message is posted now, or nothing.
    Try,
    /// Until the deadline, streaming the message as credit allows.
    Until(Option<Instant>),
}

impl<L: Link> Channel<L> {
    /// This end's rank: through [`connect`](Self::connect), its config
    /// rank; through a [`ChannelBuilder`], its [`local_id`](Self::local_id)
    /// if that fits a `usize`, else 0.
    #[deprecated(note = "use `local_id`, which is authoritative")]
    pub fn rank(&self) -> usize {
        self.rank
    }

    /// The id this end announced: its config rank through
    /// [`connect`](Self::connect); `None` if anonymous.
    pub fn local_id(&self) -> Option<u64> {
        self.local_id
    }

    /// Joins `domain` (once connected): the channel's faults reach it, and
    /// its faults reach the channel. Leaves any earlier one first (leaving
    /// clears the hook the new one installs).
    fn join_domain(&mut self, domain: &FailureDomain) {
        self.domain = None;
        let peer = self
            .peer_id
            .map_or_else(|| "the peer".into(), |id| format!("peer {id}"));
        self.domain = Some(domain::join(domain, &self.shared.failure, &peer));
    }

    /// The id the peer announced: its config rank through
    /// [`connect`](Self::connect); `None` if anonymous.
    pub fn peer_id(&self) -> Option<u64> {
        self.peer_id
    }

    /// The largest message the peer accepts.
    pub fn max_send_payload(&self) -> usize {
        self.max_send_payload
    }

    /// A handle that aborts this channel from any thread.
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle::new(&self.shared.failure)
    }

    /// Fails if the channel stopped: a fault, an abort or a timed-out wait,
    /// or the peer closing ([`Error::Closed`]; messages that already arrived
    /// can still be claimed). Loss of the control connection reports
    /// [`Error::Aborted`] with the peer label. The peer's own reason is
    /// available only if the watcher records it before the writer detects the disconnect.
    pub fn check(&self) -> Result<()> {
        self.shared.failure.check()?;
        if self.shared.peer.drain().is_some() {
            return Err(Error::Closed("the peer closed the channel".into()));
        }
        Ok(())
    }

    /// Submits a request without waiting: once it returns a ticket, the
    /// whole request is posted (and `payload` may be reused). Fails with
    /// [`Error::WouldBlock`], accepting nothing, without credit or send
    /// slots for all of it, or room for another outstanding request; with
    /// [`Error::InvalidArgument`] if it has more segments than could ever be
    /// posted at once (use [`submit`](Self::submit)).
    pub fn try_submit(&self, tag: u64, payload: &[u8]) -> Result<Ticket> {
        self.post(Kind::Request, tag, 0, payload, Wait::Try, None, None)
            .map(Ticket)
            .map_err(|(_, error)| error)
    }

    /// Submits a request, posting it as credit allows, until `deadline`.
    /// Timing out before anything is sent posts nothing and doesn't poison;
    /// afterwards it poisons the channel.
    pub fn submit(&self, tag: u64, payload: &[u8], deadline: Option<Instant>) -> Result<Ticket> {
        self.post(
            Kind::Request,
            tag,
            0,
            payload,
            Wait::Until(deadline),
            None,
            None,
        )
        .map(Ticket)
        .map_err(|(_, error)| error)
    }

    /// Sends a one-way message without waiting, as
    /// [`try_submit`](Self::try_submit).
    pub fn try_send(&self, tag: u64, payload: &[u8]) -> Result<()> {
        self.post(Kind::OneWay, tag, 0, payload, Wait::Try, None, None)
            .map(drop)
            .map_err(|(_, error)| error)
    }

    /// Sends a one-way message until `deadline`, as
    /// [`submit`](Self::submit).
    pub fn send(&self, tag: u64, payload: &[u8], deadline: Option<Instant>) -> Result<()> {
        self.post(
            Kind::OneWay,
            tag,
            0,
            payload,
            Wait::Until(deadline),
            None,
            None,
        )
        .map(drop)
        .map_err(|(_, error)| error)
    }

    /// Replies to `request` without waiting, as
    /// [`try_submit`](Self::try_submit). The reply uses the inbox entry its
    /// request reserved at the peer.
    pub fn try_reply(&self, request: RequestId, tag: u64, payload: &[u8]) -> Result<()> {
        self.post(Kind::Reply, tag, request.0, payload, Wait::Try, None, None)
            .map(drop)
            .map_err(|(_, error)| error)
    }

    /// Replies to `request` until `deadline`, as [`submit`](Self::submit).
    /// The reply uses the inbox entry its request reserved at the peer.
    pub fn reply(
        &self,
        request: RequestId,
        tag: u64,
        payload: &[u8],
        deadline: Option<Instant>,
    ) -> Result<()> {
        self.post(
            Kind::Reply,
            tag,
            request.0,
            payload,
            Wait::Until(deadline),
            None,
            None,
        )
        .map(drop)
        .map_err(|(_, error)| error)
    }

    /// As [`try_submit`](Self::try_submit), with the reply written into
    /// `out` as its segments arrive (if it fits; else it's kept as usual).
    /// Claim it with an empty buffer: that returns its length and tag
    /// without a copy. Another buffer gets a copy.
    ///
    /// # Safety
    ///
    /// `out` is valid for reads and writes of `capacity` bytes, and nothing
    /// else accesses them, until a claim of the ticket returns anything but
    /// [`Error::WouldBlock`], [`detach`](Self::detach) of it returns,
    /// [`close`](Self::close) returns, or dropping the channel finishes
    /// (a peer closing, or [`check`](Self::check) failing, isn't enough). If
    /// this fails, `out` is free again when it returns.
    pub unsafe fn try_submit_into(
        &self,
        tag: u64,
        payload: &[u8],
        out: *mut u8,
        capacity: usize,
    ) -> Result<Ticket> {
        // SAFETY: forwarded from the caller.
        let out = unsafe { Out::raw(out, capacity) };
        let dest = Dest {
            out,
            explicit: true,
        };
        self.post_into(tag, payload, Wait::Try, dest)
            .map(Ticket)
            .map_err(|(_, error)| error)
    }

    /// As [`submit`](Self::submit), with the reply written into `out`, as
    /// [`try_submit_into`](Self::try_submit_into).
    ///
    /// # Safety
    ///
    /// As [`try_submit_into`](Self::try_submit_into).
    pub unsafe fn submit_into(
        &self,
        tag: u64,
        payload: &[u8],
        out: *mut u8,
        capacity: usize,
        deadline: Option<Instant>,
    ) -> Result<Ticket> {
        // SAFETY: forwarded from the caller.
        let out = unsafe { Out::raw(out, capacity) };
        let dest = Dest {
            out,
            explicit: true,
        };
        self.post_into(tag, payload, Wait::Until(deadline), dest)
            .map(Ticket)
            .map_err(|(_, error)| error)
    }

    /// Releases `ticket`'s destination without claiming: whatever of the
    /// reply arrived is kept, so it can still be claimed into a buffer.
    /// Once this returns, the channel no longer touches the destination.
    pub fn detach(&self, ticket: Ticket) -> Result<()> {
        self.lock()?.detach(ticket)
    }

    /// Claims `ticket`'s reply without waiting, copying it into `out`. Fails
    /// with [`Error::WouldBlock`] until all of it arrived, or
    /// [`Error::Truncated`] if `out` is too small (the reply stays queued).
    /// For a [`submit_into`](Self::submit_into) ticket, an empty `out`
    /// claims a reply already in its destination, and any outcome but
    /// [`Error::WouldBlock`] releases the destination.
    pub fn try_recv(&self, ticket: Ticket, out: &mut [u8]) -> Result<Received> {
        self.claim(ticket, Out::of(out), false, None, false)
    }

    /// Waits until `deadline` for `ticket`'s reply, copying it into `out`.
    /// Timing out poisons the channel: whether the reply was sent is
    /// unknown.
    pub fn wait(
        &self,
        ticket: Ticket,
        out: &mut [u8],
        deadline: Option<Instant>,
    ) -> Result<Received> {
        self.claim(ticket, Out::of(out), true, deadline, false)
    }

    /// Claims the next unsolicited message without waiting.
    pub fn try_serve(&self, out: &mut [u8]) -> Result<Incoming> {
        let out = Out::of(out);
        self.with_state(|state, peer| state.claim_incoming(peer, out))
    }

    /// Waits until `deadline` for the next unsolicited message. An idle
    /// timeout fails with [`Error::TimedOut`] without poisoning.
    pub fn serve(&self, out: &mut [u8], deadline: Option<Instant>) -> Result<Incoming> {
        let out = Out::of(out);
        self.block(deadline, Expiry::Benign, |state, peer| {
            state.claim_incoming(peer, out)
        })
    }

    /// As [`try_recv`](Self::try_recv) (`wait` false) or
    /// [`wait`](Self::wait), copying into possibly uninitialized memory, as
    /// from C.
    ///
    /// # Safety
    ///
    /// `out` is valid for writes of `capacity` bytes, and nothing else
    /// accesses them, until the call returns.
    pub unsafe fn recv_raw(
        &self,
        ticket: Ticket,
        out: *mut u8,
        capacity: usize,
        wait: bool,
        deadline: Option<Instant>,
    ) -> Result<Received> {
        // SAFETY: forwarded from the caller.
        let out = unsafe { Out::raw(out, capacity) };
        self.claim(ticket, out, wait, deadline, false)
    }

    /// As [`try_serve`](Self::try_serve) (`wait` false) or
    /// [`serve`](Self::serve), copying into possibly uninitialized memory,
    /// as from C.
    ///
    /// # Safety
    ///
    /// As [`recv_raw`](Self::recv_raw).
    pub unsafe fn serve_raw(
        &self,
        out: *mut u8,
        capacity: usize,
        wait: bool,
        deadline: Option<Instant>,
    ) -> Result<Incoming> {
        // SAFETY: forwarded from the caller.
        let out = unsafe { Out::raw(out, capacity) };
        if wait {
            self.block(deadline, Expiry::Benign, |state, peer| {
                state.claim_incoming(peer, out)
            })
        } else {
            self.with_state(|state, peer| state.claim_incoming(peer, out))
        }
    }

    /// Submits `request` and waits for its reply, for callers with nothing
    /// to overlap; one deadline covers both. The outer result fails only if
    /// nothing was sent. Once anything was, the ticket is returned with the
    /// inner result, which is [`wait`](Self::wait)'s (so a truncated reply
    /// can be claimed again), or the fault that stopped the send.
    pub fn exchange(
        &self,
        tag: u64,
        request: &[u8],
        out: &mut [u8],
        deadline: Option<Instant>,
    ) -> Result<(Ticket, Result<Received>)> {
        self.exchange_into(tag, request, Out::of(out), deadline)
    }

    /// As [`exchange`](Self::exchange), copying into possibly uninitialized
    /// memory, as from C.
    ///
    /// # Safety
    ///
    /// `out` is valid for writes of `capacity` bytes, and nothing else
    /// accesses them, until the call returns. It may start uninitialized,
    /// but must be readable by the CPU: the reply is written into it as it
    /// arrives, and a competing claim of the ticket copies back out what
    /// was written.
    pub unsafe fn exchange_raw(
        &self,
        tag: u64,
        request: &[u8],
        out: *mut u8,
        capacity: usize,
        deadline: Option<Instant>,
    ) -> Result<(Ticket, Result<Received>)> {
        // SAFETY: forwarded from the caller.
        let out = unsafe { Out::raw(out, capacity) };
        self.exchange_into(tag, request, out, deadline)
    }

    fn exchange_into(
        &self,
        tag: u64,
        request: &[u8],
        out: Out,
        deadline: Option<Instant>,
    ) -> Result<(Ticket, Result<Received>)> {
        // `out` is the reply's destination for the call, claimed in place.
        let dest = Dest {
            out,
            explicit: false,
        };
        // Armed from the commit (which records the id under the state lock)
        // until the reply is claimed in place: released on every exit, even
        // unwinding.
        let release = Release(self, Cell::new(None));
        let posted = self.post(
            Kind::Request,
            tag,
            0,
            request,
            Wait::Until(deadline),
            Some(dest),
            Some(&release.1),
        );
        match posted {
            Ok(id) => Ok((
                Ticket(id),
                self.claim(Ticket(id), out, true, deadline, true),
            )),
            Err((Some(id), error)) => Ok((Ticket(id), Err(error))),
            Err((None, error)) => Err(error),
        }
    }

    /// Makes progress without waiting and appends up to `max` events for
    /// messages that arrived whole and are not claimed yet, each reported
    /// once (the rest wait for later calls). Once the peer closed and
    /// nothing is left to report, fails with [`Error::Closed`].
    pub fn poll(&self, events: &mut Vec<Event>, max: usize) -> Result<usize> {
        self.with_state(|state, peer| state.take_events(peer, events, max))
    }

    /// Without waiting: succeeds if every segment posted so far completed
    /// locally, else fails with [`Error::WouldBlock`].
    pub fn try_flush(&self) -> Result<()> {
        self.with_state(|state, _| {
            let (sent, done) = state.sends();
            if done >= sent {
                Ok(())
            } else {
                Err(Error::WouldBlock)
            }
        })
    }

    /// Waits until `deadline` for every segment posted before the call to
    /// complete locally; timing out doesn't poison.
    pub fn flush(&self, deadline: Option<Instant>) -> Result<()> {
        let target = self.lock()?.sends().0;
        self.block(deadline, Expiry::Benign, |state, _| {
            if state.sends().1 >= target {
                Ok(())
            } else {
                Err(Error::WouldBlock)
            }
        })
    }

    /// Closes the channel: stops accepting messages, lets committed ones
    /// finish, then waits until `deadline` for both sides to confirm they
    /// received everything the other sent. Messages that already arrived
    /// stay claimable until it returns. Timing out aborts the peer.
    pub fn close(mut self, deadline: Option<Instant>) -> Result<()> {
        self.drain(deadline)
    }

    fn drain(&mut self, deadline: Option<Instant>) -> Result<()> {
        if self.closed {
            return Ok(());
        }
        self.closed = true;
        let Shared {
            failure, driver, ..
        } = &*self.shared;
        failure.check()?;
        driver.start_drain();
        let drained = driver.wait_drained(failure, deadline);
        if let Err(Error::TimedOut(reason)) = &drained {
            failure.abort(reason);
        }
        drained
    }

    /// Sends one message: without waiting (all of it or nothing), or
    /// streaming it until the deadline. Returns its id; on failure, the id
    /// too if it was committed (its first segment posted).
    #[allow(clippy::too_many_arguments, reason = "the message and how to send it")]
    fn post(
        &self,
        kind: Kind,
        tag: u64,
        reply_to: u64,
        payload: &[u8],
        wait: Wait,
        dest: Option<Dest>,
        committed_id: Option<&Cell<Option<u64>>>,
    ) -> Result<u64, (Option<u64>, Error)> {
        let deadline = match wait {
            Wait::Try => {
                return self
                    .with_state(|state, peer| {
                        let mut message = state.outgoing(kind, tag, reply_to, payload);
                        let started =
                            state.start(peer, &mut message, true, None, dest, committed_id);
                        let committed = message.committed().then(|| message.id());
                        Ok(started
                            .map(|_| message.id())
                            .map_err(|error| (committed, error)))
                    })
                    .unwrap_or_else(|error| Err((None, error)));
            }
            Wait::Until(deadline) => deadline,
        };
        let Shared { peer, failure, .. } = &*self.shared;
        // After the commit point every failure is the channel's: the peer
        // can't complete a message cut short.
        let fatal = |id: u64, error: Error| {
            match error {
                Error::TimedOut(_) => failure.time_out(DEADLINE_PASSED),
                error => drop(failure.record(error)),
            }
            let error = failure.check().err();
            (
                Some(id),
                error.unwrap_or_else(|| Error::TimedOut(DEADLINE_PASSED.into())),
            )
        };
        let mut message = None;
        let mut window = PollWindow::Brief(0);
        loop {
            let outcome = {
                let committed = message
                    .as_ref()
                    .filter(|message: &&state::Outgoing<'_>| message.committed())
                    .map(state::Outgoing::id);
                let mut state = self.lock().map_err(|error| (committed, error))?;
                failure.check().map_err(|error| (committed, error))?;
                state.progress(peer).map_err(|error| (committed, error))?;
                let expired = deadline.is_some_and(|deadline| Instant::now() >= deadline);
                let message =
                    message.get_or_insert_with(|| state.outgoing(kind, tag, reply_to, payload));
                let outcome = match committed {
                    Some(id) if expired => Err((id, Error::TimedOut(DEADLINE_PASSED.into()))),
                    Some(id) => state
                        .pump(peer, message, deadline)
                        .map_err(|error| (id, error)),
                    None if expired => {
                        state.owe(false);
                        return Err((None, Error::TimedOut(DEADLINE_PASSED.into())));
                    }
                    None => match state.start(peer, message, false, deadline, dest, committed_id) {
                        Err(Error::WouldBlock) => Ok(false),
                        Err(error) if !message.committed() => {
                            state.owe(false);
                            return Err((None, error));
                        }
                        other => other.map_err(|error| (message.id(), error)),
                    },
                };
                state.owe(!matches!(outcome, Ok(true)));
                outcome.map(|done| done.then(|| message.id()))
            };
            match outcome {
                Ok(Some(id)) => return Ok(id),
                Ok(None) => {}
                // Latched without the state lock: aborting writes to the peer.
                Err((id, error)) => return Err(fatal(id, error)),
            }
            window.pause();
        }
    }

    /// Claims `ticket`'s reply. Any outcome but [`Error::WouldBlock`]
    /// releases its destination (revoked under the state lock).
    /// `owner`: the claim is `exchange`'s, of a reply in its own `out`.
    fn claim(
        &self,
        ticket: Ticket,
        out: Out,
        wait: bool,
        deadline: Option<Instant>,
        owner: bool,
    ) -> Result<Received> {
        self.claim_with(ticket, wait, deadline, |state, peer| {
            state.claim_reply(peer, ticket, out, owner)
        })
    }

    /// Runs `op`, a claim of `ticket`'s reply, waiting until `deadline`
    /// (poisoning if the reply is still due) or not at all.
    fn claim_with<R>(
        &self,
        ticket: Ticket,
        wait: bool,
        deadline: Option<Instant>,
        mut op: impl FnMut(&mut State<L>, &Peer) -> Result<R>,
    ) -> Result<R> {
        let claimed = if wait {
            self.block(deadline, Expiry::Fatal(ticket), &mut op)
        } else {
            self.with_state(&mut op)
        };
        // A claim releases the destination itself, under the lock it claims
        // under, for its own outcomes (`Truncated`, `Closed`). A failure
        // before it ran is the channel's fault: the destination is then
        // forgotten, unread (a no-op for a ticket that isn't there).
        if claimed.is_err() && self.shared.failure.check().is_err() {
            self.revoke(ticket.0);
        }
        claimed
    }

    /// Submits a request whose reply is written into `dest`; a failure
    /// once anything was sent releases `dest` before returning.
    fn post_into(
        &self,
        tag: u64,
        payload: &[u8],
        wait: Wait,
        dest: Dest,
    ) -> Result<u64, (Option<u64>, Error)> {
        // Armed from the commit until the caller has the ticket: a failure, or
        // unwinding, releases `dest` on the way out.
        let release = Release(self, Cell::new(None));
        let posted = self.post(
            Kind::Request,
            tag,
            0,
            payload,
            wait,
            Some(dest),
            Some(&release.1),
        );
        if posted.is_ok() {
            release.1.set(None);
        }
        posted
    }

    /// Stops writing to `ticket`'s destination. Waiting for the state lock
    /// means no copy is in flight once this returns.
    fn revoke(&self, ticket: u64) {
        self.with_lock(|state| state.revoke(ticket));
    }

    /// Runs `op` under the state lock, even a poisoned one: a call panicked
    /// mid-step, so the channel faults first (and destinations are then
    /// forgotten, not read).
    fn with_lock(&self, op: impl FnOnce(&mut State<L>)) {
        let mut state = self.shared.state.lock().unwrap_or_else(|poisoned| {
            self.shared.failure.abort("a channel call panicked");
            poisoned.into_inner()
        });
        op(&mut state);
    }

    fn lock(&self) -> Result<MutexGuard<'_, State<L>>> {
        self.shared.state.lock().map_err(|_| self.poisoned())
    }

    fn poisoned(&self) -> Error {
        // Only a panic poisons the lock; the state may be inconsistent.
        self.shared.failure.abort("a channel call panicked");
        self.shared.failure.check().unwrap_err()
    }

    /// Makes progress, then runs `op`, without waiting for anything but
    /// the state lock, which every holder (a caller or the driver) holds
    /// for one bounded step, with no I/O but posting and polling.
    fn with_state<R>(&self, op: impl FnOnce(&mut State<L>, &Peer) -> Result<R>) -> Result<R> {
        let mut state = self.lock()?;
        self.shared.failure.check()?;
        state.progress(&self.shared.peer)?;
        let result = op(&mut state, &self.shared.peer);
        state.owe(false);
        result
    }

    /// Retries `op` until it stops failing with [`Error::WouldBlock`] or
    /// `deadline` passes, checked after each progress step, right before
    /// `op`. Grant at once if the peer has used all its
    /// advertised credit. On expiry, `expiry`
    /// decides between a plain timeout and poisoning.
    fn block<R>(
        &self,
        deadline: Option<Instant>,
        expiry: Expiry,
        mut op: impl FnMut(&mut State<L>, &Peer) -> Result<R>,
    ) -> Result<R> {
        let Shared { peer, failure, .. } = &*self.shared;
        let mut window = PollWindow::for_wait(expiry);
        loop {
            {
                let mut state = self.lock()?;
                failure.check()?;
                state.progress(peer)?;
                let expired = deadline.is_some_and(|deadline| Instant::now() >= deadline);
                if expired {
                    // Progress may have re-posted receives: grant them even
                    // though this call is about to give up.
                    state.owe(false);
                    match expiry {
                        Expiry::Benign => {
                            return Err(Error::TimedOut(DEADLINE_PASSED.into()));
                        }
                        // Only a ticket still awaiting its reply is in
                        // doubt; otherwise the claim answers (or rejects)
                        // without waiting.
                        Expiry::Fatal(ticket) if state.awaiting(ticket) => {
                            drop(state);
                            failure.time_out(DEADLINE_PASSED);
                            return Err(failure
                                .check()
                                .err()
                                .unwrap_or_else(|| Error::TimedOut(DEADLINE_PASSED.into())));
                        }
                        Expiry::Fatal(_) => {}
                    }
                }
                match op(&mut state, peer) {
                    Err(Error::WouldBlock) if !expired => {
                        if state.owe(true) {
                            window.grant_due();
                        }
                    }
                    other => {
                        state.owe(false);
                        return other;
                    }
                }
            }
            window.pause();
        }
    }
}

impl<L: Link> Drop for Channel<L> {
    fn drop(&mut self) {
        if self.shared.failure.check().is_ok() {
            let _ = self.drain(Instant::now().checked_add(DROP_CLOSE));
        }
        self.shared.driver.stop();
        if let Some(driver) = self.driver.take() {
            let _ = driver.join();
        }
    }
}

/// Releases a ticket's destination when dropped, once the ticket was
/// committed.
struct Release<'a, L: Link>(&'a Channel<L>, Cell<Option<u64>>);

impl<L: Link> Drop for Release<'_, L> {
    fn drop(&mut self) {
        if let Some(ticket) = self.1.get() {
            self.0.revoke(ticket);
        }
    }
}

/// What a passed deadline means for a blocking call.
#[derive(Clone, Copy)]
enum Expiry {
    /// Nothing is in doubt: time out without poisoning.
    Benign,
    /// Waiting for this ticket's reply: poison the channel if it is still
    /// awaited, since whether the peer replied is unknown.
    Fatal(Ticket),
}

#[cfg(test)]
mod tests;
