//! A point-to-point message channel between two ranks: requests with
//! correlated replies, one-way messages, and non-blocking submission, for
//! callers interleaving several streams. A jaccl-rs extension: both ends
//! must run jaccl-rs.
//!
//! Each rank posts a ring of equal receive slots and announces their size
//! and its largest message at setup. A message travels as one or more
//! segments, each one whole slot of the receiver's size (Thunderbolt
//! requires a receive to span the send's frame count), and is delivered
//! once every segment arrived. Credits keep sends within the peer's posted
//! receives (per segment) and its inbox (per message): both are cumulative
//! totals, carried in every segment's header and, when no traffic flows,
//! over the TCP control connection (which also carries aborts) by a driver
//! thread per channel. The driver also asks an idle peer for credit
//! (NUDGE), serves such requests, and runs the closing drain, in which both
//! sides announce what they sent and confirm what they received.
//!
//! A reply can be written straight into memory the requester chooses as its
//! segments arrive ([`Channel::submit_into`]; [`Channel::exchange`] does so
//! with its buffer), such as an MLX array's shared Metal buffer, with no
//! copy at the claim.

mod driver;
mod protocol;
mod state;

use core::cell::Cell;
use core::fmt;
use std::hint;
use std::io;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

pub use self::protocol::{HEADER_BYTES, PROTOCOL_VERSION};

use self::driver::Driver;
use self::protocol::{Hello, Kind, MAX_POSTED_FRAMES};
use self::state::{Dest, Out, Sizes, State};
use crate::cancel::{AbortHandle, Failure};
use crate::config::Config;
use crate::error::{Error, Result, during_setup};
use crate::link::{Backend, Conn, Link};
use crate::rdma::RdmaLink;
use crate::side_channel::{
    AbortChannel, AbortStreams, AllGather as _, ControlHooks, SideChannel, TcpAllGather,
};
use crate::wire::{FRAME_SIZE, MAX_RECV_WR, MAX_SEND_WR};

/// Spins before a waiting thread starts yielding.
const SPINS: u32 = 64;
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
    /// one segment of a message; the peer pads every segment to this size.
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

/// Registers every slot, brings `link` up to RTS through the address
/// exchange on `tcp`, then posts the receives. Registration precedes INIT
/// and nothing is deregistered while the queue pair lives (Apple's EFAULT
/// bug). Returns the connection and the idle send slots.
#[allow(clippy::type_complexity, reason = "slot index, buffer, dirty length")]
fn connect_link<L: Link>(
    link: L,
    failure: &Arc<Failure>,
    tcp: TcpAllGather,
    peer_rank: usize,
    options: &ChannelOptions,
    theirs: &Hello,
) -> Result<(Conn<L>, Vec<(usize, L::Buf, usize)>)> {
    let mut conn = Conn::new(link, Arc::clone(failure));
    let recv_bufs = (0..options.recv_slots)
        .map(|_| L::alloc(&[conn.link()], options.slot_bytes()))
        .collect::<Result<Vec<_>>>()?;
    let idle = (0..send_slots(options, theirs))
        .map(|index| {
            let buf = L::alloc(&[conn.link()], theirs.slot_bytes)?;
            Ok((index, buf, theirs.slot_bytes))
        })
        .collect::<Result<Vec<_>>>()?;
    conn.link_mut().init()?;
    let addresses = SideChannel::new(2, tcp)
        .all_gather_destinations(&[conn.link().destination()?])
        .map_err(during_setup)?;
    conn.link_mut().connect(&addresses[peer_rank][0])?;
    for (index, buf) in (0_u64..).zip(recv_bufs) {
        conn.post_recv(buf, index)?;
    }
    Ok((conn, idle))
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
                credit.posted.fetch_max(posted, Ordering::AcqRel);
                credit.inbox.fetch_max(inbox, Ordering::AcqRel);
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

/// The driver thread: grants owed credit, sends NUDGEs, serves the peer's
/// NUDGEs and runs the closing drain, until stopped.
fn drive<L: Link>(shared: &Shared<L>, control: &AbortChannel) {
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
            failure.record(Error::SideChannel(error));
        }
    };
    let mut announced = false;
    // This rank's DONE reached the socket.
    let mut done_written = false;
    let mut spins = 0_u32;
    while let Some(work) = driver.next() {
        // Once the peer announced its drain it sends nothing more, so it
        // needs no credit. Skipping these also keeps them off a socket the
        // peer may close: it closes only after this thread's DONE, which
        // follows them.
        let peer_draining = peer.drain().is_some();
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
        if work.serve.is_none() && !work.drain {
            spins = 0;
            continue;
        }
        if failure.check().is_err() {
            driver.fault();
            continue;
        }
        let step = {
            // A poisoned lock means a call panicked mid-step: fault rather
            // than touch state (or a destination) it may have left behind.
            let Ok(mut state) = shared.state.lock() else {
                failure.abort("a channel call panicked");
                driver.fault();
                continue;
            };
            let step = state.progress(peer).and_then(|()| {
                if let Some(at) = work.serve
                    && state.posted_total() > at
                {
                    driver.served(at);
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
                        Err(error) => drop(failure.record(Error::SideChannel(error))),
                    }
                }
                if done_written && peer.done.load(Ordering::Acquire) && failure.check().is_ok() {
                    driver.set_drained();
                }
            }
        }
        spins = spins.saturating_add(1);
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
    max_send_payload: usize,
    /// The closing drain ran (or was given up).
    closed: bool,
}

impl<L: Link> fmt::Debug for Channel<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("rank", &self.rank)
            .field("max_send_payload", &self.max_send_payload)
            .field("failure", &self.shared.failure)
            .finish_non_exhaustive()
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

impl<L: Link + 'static> Channel<L> {
    /// Connects rank `config.rank()` of a two-rank `config` to its peer
    /// over the first device between them, through the TCP coordinator
    /// (honouring the setup timeout). Both ranks must call this; each sizes
    /// its own receive side with `options`.
    pub fn connect<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        options: &ChannelOptions,
    ) -> Result<Self> {
        options.validate()?;
        if config.size() != 2 {
            return Err(Error::Config("a channel links exactly two ranks".into()));
        }
        let rank = config.rank();
        let peer_rank = 1 - rank;
        let device = config
            .mesh_connectivity()?
            .first()
            .map(|wire| wire[peer_rank].clone())
            .ok_or_else(|| Error::Config("no device between the two ranks".into()))?;
        let coordinator = config.coordinator().ok_or_else(|| {
            Error::Config("no coordinator (JACCL_COORDINATOR/MLX_JACCL_COORDINATOR)".into())
        })?;
        let deadline = config
            .setup_timeout()
            .and_then(|timeout| Instant::now().checked_add(timeout));

        let mut tcp =
            TcpAllGather::connect_until(rank, 2, coordinator, deadline).map_err(during_setup)?;
        let streams = AbortStreams::clone_from(&tcp, 2)?;
        let hello = Hello {
            slot_bytes: options.slot_bytes(),
            max_message: options.max_recv_payload,
            recv_slots: u64::try_from(options.recv_slots).unwrap_or(u64::MAX),
            inbox: u64::try_from(options.inbox).unwrap_or(u64::MAX),
        };
        let mut hellos = [0; 2 * protocol::HELLO_BYTES];
        tcp.all_gather(&hello.encode(), &mut hellos)
            .map_err(|error| during_setup(error.into()))?;
        let theirs =
            Hello::decode(&hellos[peer_rank * protocol::HELLO_BYTES..][..protocol::HELLO_BYTES])?;

        let failure = Arc::new(Failure::default());
        let link = backend.open(&device)?;
        let (conn, idle) = connect_link(link, &failure, tcp, peer_rank, options, &theirs)?;
        let peer = Arc::new(Peer::new(&theirs));
        let driver = Arc::new(Driver::new((hello.recv_slots, hello.inbox)));
        // Also the barrier: both ranks are connected, every receive posted.
        let control = AbortChannel::start(
            streams,
            deadline,
            &failure,
            Peer::hooks(&peer, &driver, &failure),
        )
        .map_err(during_setup)?;
        let control = Arc::new(control);
        let sizes = Sizes {
            segment: hello.slot_bytes - HEADER_BYTES,
            peer_segment: theirs.slot_bytes - HEADER_BYTES,
            max_message: options.max_recv_payload,
            peer_max_message: theirs.max_message,
            recv_slots: hello.recv_slots,
            peer_recv_slots: theirs.recv_slots,
            inbox: options.inbox,
            send_slots: send_slots(options, &theirs),
            max_outstanding: options.max_outstanding,
        };
        let shared = Arc::new(Shared {
            state: Mutex::new(State::new(conn, sizes, idle, Arc::clone(&driver))),
            peer,
            failure,
            driver,
        });
        let thread = {
            let (shared, control) = (Arc::clone(&shared), Arc::clone(&control));
            thread::Builder::new()
                .name("jaccl-rs-channel".into())
                .spawn(move || drive(&shared, &control))?
        };
        // Built before the last check, so a late setup's drop stops the
        // driver and closes the connection.
        let channel = Self {
            _control: control,
            shared,
            driver: Some(thread),
            rank,
            max_send_payload: theirs.max_message,
            closed: false,
        };
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            // The peer may have finished: it must not wait on this rank.
            channel.shared.failure.abort("setup timed out");
            return Err(Error::TimedOut("setup: the setup deadline passed".into()));
        }
        Ok(channel)
    }
}

impl<L: Link> Channel<L> {
    /// This rank (0 or 1).
    pub fn rank(&self) -> usize {
        self.rank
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
    /// can still be claimed).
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
        let mut spins = 0_u32;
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
            spins = spins.saturating_add(1);
            if spins < SPINS {
                hint::spin_loop();
            } else {
                thread::yield_now();
            }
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
        let claimed = if wait {
            self.block(deadline, Expiry::Fatal(ticket), |state, peer| {
                state.claim_reply(peer, ticket, out, owner)
            })
        } else {
            self.with_state(|state, peer| state.claim_reply(peer, ticket, out, owner))
        };
        // `claim_reply` releases the destination itself, under the lock it
        // claims under, for its own outcomes (`Truncated`, `Closed`). A
        // failure before it ran is the channel's fault: the destination is
        // then forgotten, unread (a no-op for a ticket that isn't there).
        if claimed.is_err() && self.shared.failure.check().is_err() {
            self.with_lock(|state| state.revoke(ticket.0));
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
        let posted = self.post(Kind::Request, tag, 0, payload, wait, Some(dest), None);
        if let Err((Some(id), _)) = &posted {
            self.revoke(*id);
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
    /// `op`. While waiting, owed credit is granted at once, so a peer
    /// blocked on this rank's credit can proceed. On expiry, `expiry`
    /// decides between a plain timeout and poisoning.
    fn block<R>(
        &self,
        deadline: Option<Instant>,
        expiry: Expiry,
        mut op: impl FnMut(&mut State<L>, &Peer) -> Result<R>,
    ) -> Result<R> {
        let Shared { peer, failure, .. } = &*self.shared;
        let mut spins = 0_u32;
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
                    Err(Error::WouldBlock) if !expired => state.owe(true),
                    other => {
                        state.owe(false);
                        return other;
                    }
                }
            }
            spins = spins.saturating_add(1);
            if spins < SPINS {
                hint::spin_loop();
            } else {
                thread::yield_now();
            }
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
