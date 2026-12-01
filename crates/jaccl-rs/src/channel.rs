//! A point-to-point message channel between two ranks: requests with
//! correlated replies, one-way messages, and non-blocking submission, for
//! callers interleaving several streams. A jaccl-rs extension: both ends
//! must run jaccl-rs.
//!
//! Each rank posts a ring of equal receive slots and announces their size
//! at setup; every message is sent as one whole slot of the receiver's size
//! (Thunderbolt requires a receive to span the send's frame count). Credits
//! keep sends within the peer's posted receives and its inbox: both are
//! cumulative totals, carried in every slot header and, when no traffic
//! flows, over the TCP control connection (which also carries aborts) by a
//! granting thread per channel, so no call waits on the socket.

use core::{fmt, mem};
use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, TryLockError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{hint, ptr};

use crate::cancel::{AbortHandle, Failure};
use crate::config::Config;
use crate::error::{Error, Result, during_setup};
use crate::link::{Backend, Conn, Link};
use crate::rdma::RdmaLink;
use crate::side_channel::{
    AbortChannel, AbortStreams, AllGather as _, ControlHooks, SideChannel, TcpAllGather,
};
use crate::wire::{FRAME_SIZE, MAX_RECV_WR, MAX_SEND_WR};

/// The channel protocol version, exchanged at setup.
pub const PROTOCOL_VERSION: u16 = 1;
/// Bytes of the header at the start of every slot.
pub const HEADER_BYTES: usize = 64;
/// The largest slot: Thunderbolt's largest message, 4095 frames.
const MAX_SLOT_BYTES: usize = 4095 * FRAME_SIZE;
const MAGIC: [u8; 4] = *b"JRCH";
/// Tag bit marking a send completion; the rest is the slot index.
const SEND: u64 = 1 << 63;
/// Completions handled per progress step.
const POLL_BATCH: usize = 16;
/// Spins before a waiting thread starts yielding.
const SPINS: u32 = 64;
/// Owed credit not carried by an outgoing message within this long is
/// granted over TCP, so a sender never waits on credit a quiet receiver
/// holds.
const GRANT_DELAY: Duration = Duration::from_micros(100);
const HELLO_BYTES: usize = 24;

/// How a rank sizes its side of a [`Channel`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ChannelOptions {
    /// The largest payload this rank receives (1 to 16,773,056 bytes),
    /// enforced exactly. Its slots hold this plus the header, rounded up to
    /// whole 4 KiB frames; the peer pads every message to that size.
    pub max_recv_payload: usize,
    /// Receive slots this rank keeps posted (1 to 32).
    pub recv_slots: usize,
    /// Unsolicited messages (requests and one-way) this rank holds
    /// unclaimed at most.
    pub inbox: usize,
    /// Sends in flight at most (1 to 32).
    pub send_slots: usize,
    /// Requests awaiting their reply at most.
    pub max_outstanding: usize,
}

impl Default for ChannelOptions {
    /// 64 KiB payloads, 8 receive slots, 4 inbox entries, 4 sends in flight
    /// and 4 outstanding requests.
    fn default() -> Self {
        Self {
            max_recv_payload: 64 << 10,
            recv_slots: 8,
            inbox: 4,
            send_slots: 4,
            max_outstanding: 4,
        }
    }
}

impl ChannelOptions {
    /// The receive slot size: payload and header, in whole frames.
    fn slot_bytes(&self) -> usize {
        (self.max_recv_payload + HEADER_BYTES).next_multiple_of(FRAME_SIZE)
    }

    fn validate(&self) -> Result<()> {
        let invalid = |what: &str| Err(Error::InvalidArgument(what.into()));
        // Before rounding, which could otherwise overflow.
        if !(1..=MAX_SLOT_BYTES - HEADER_BYTES).contains(&self.max_recv_payload) {
            return invalid("max_recv_payload must be 1 to 16,773,056 bytes");
        }
        if !(1..=MAX_RECV_WR as usize).contains(&self.recv_slots) {
            return invalid("recv_slots must be 1 to 32");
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
    /// The payload length.
    pub len: usize,
}

/// A claimed unsolicited message.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Incoming {
    /// The sender's tag.
    pub tag: u64,
    /// The payload length.
    pub len: usize,
    /// The request to reply to; `None` for a one-way message.
    pub request: Option<RequestId>,
}

/// A message that arrived, reported once by [`Channel::poll`].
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
    Incoming {
        /// Its tag.
        tag: u64,
        /// Its length.
        len: usize,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Request = 1,
    Reply = 2,
    OneWay = 3,
}

/// The fixed header at the start of every slot (little-endian).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Header {
    kind: Kind,
    len: usize,
    message_id: u64,
    reply_to: u64,
    tag: u64,
    posted_total: u64,
    inbox_total: u64,
}

impl Header {
    fn encode(&self, out: &mut [u8]) {
        out[..HEADER_BYTES].fill(0);
        out[0..4].copy_from_slice(&MAGIC);
        out[4..6].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        out[6] = self.kind as u8;
        out[8..12].copy_from_slice(&u32::try_from(self.len).unwrap_or(u32::MAX).to_le_bytes());
        for (at, value) in [
            (16, self.message_id),
            (24, self.reply_to),
            (32, self.tag),
            (40, self.posted_total),
            (48, self.inbox_total),
        ] {
            out[at..at + 8].copy_from_slice(&value.to_le_bytes());
        }
    }

    fn decode(slot: &[u8]) -> Result<Self> {
        let protocol = |what: &str| Error::Protocol(format!("channel slot: {what}"));
        if slot.len() < HEADER_BYTES || slot[0..4] != MAGIC {
            return Err(protocol("bad magic"));
        }
        if u16::from_le_bytes([slot[4], slot[5]]) != PROTOCOL_VERSION {
            return Err(protocol("unsupported version"));
        }
        let kind = match slot[6] {
            1 => Kind::Request,
            2 => Kind::Reply,
            3 => Kind::OneWay,
            other => return Err(protocol(&format!("unknown kind {other}"))),
        };
        let word = |at: usize| u64::from_le_bytes(slot[at..at + 8].try_into().unwrap_or_default());
        let len = usize::try_from(u32::from_le_bytes(
            slot[8..12].try_into().unwrap_or_default(),
        ))
        .map_err(|_| protocol("bad length"))?;
        if len > slot.len() - HEADER_BYTES {
            return Err(protocol("length beyond the slot"));
        }
        Ok(Self {
            kind,
            len,
            message_id: word(16),
            reply_to: word(24),
            tag: word(32),
            posted_total: word(40),
            inbox_total: word(48),
        })
    }
}

/// What each rank announces at setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Hello {
    slot_bytes: usize,
    max_payload: usize,
    recv_slots: u64,
    inbox: u64,
}

impl Hello {
    fn encode(&self) -> [u8; HELLO_BYTES] {
        let mut out = [0; HELLO_BYTES];
        out[0..4].copy_from_slice(&MAGIC);
        out[4..6].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        out[8..12].copy_from_slice(
            &u32::try_from(self.slot_bytes)
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
        out[12..16].copy_from_slice(
            &u32::try_from(self.recv_slots)
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
        out[16..20].copy_from_slice(&u32::try_from(self.inbox).unwrap_or(u32::MAX).to_le_bytes());
        out[20..24].copy_from_slice(
            &u32::try_from(self.max_payload)
                .unwrap_or(u32::MAX)
                .to_le_bytes(),
        );
        out
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let protocol = |what: &str| Error::Protocol(format!("channel setup: {what}"));
        if bytes[0..4] != MAGIC {
            return Err(protocol("the peer did not open a channel"));
        }
        if u16::from_le_bytes([bytes[4], bytes[5]]) != PROTOCOL_VERSION {
            return Err(protocol("the peer runs another channel protocol version"));
        }
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap_or_default());
        let slot_bytes = usize::try_from(word(8)).map_err(|_| protocol("bad slot size"))?;
        if !(HEADER_BYTES + 1..=MAX_SLOT_BYTES).contains(&slot_bytes)
            || !slot_bytes.is_multiple_of(FRAME_SIZE)
        {
            return Err(protocol("bad slot size"));
        }
        let max_payload = usize::try_from(word(20)).map_err(|_| protocol("bad payload size"))?;
        if max_payload == 0 || max_payload > slot_bytes - HEADER_BYTES {
            return Err(protocol("bad payload size"));
        }
        Ok(Self {
            slot_bytes,
            max_payload,
            recv_slots: u64::from(word(12)),
            inbox: u64::from(word(16)),
        })
    }
}

/// A received message, copied out of its slot.
struct Message {
    header: Header,
    payload: Vec<u8>,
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
    let idle = (0..options.send_slots)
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

/// State shared with the control connection's reader.
#[derive(Default)]
struct Peer {
    /// The peer's cumulative posted receives (physical credit).
    posted: AtomicU64,
    /// The peer's cumulative granted inbox entries.
    inbox: AtomicU64,
    /// The peer closed normally.
    closed: AtomicBool,
}

/// Credit owed to the peer: the totals last advertised, and what is owed
/// beyond them and when it is due. Callers record debts; the granting
/// thread sends them, so no call ever waits on the control socket.
struct Grants {
    inner: Mutex<GrantsInner>,
    wake: Condvar,
}

struct GrantsInner {
    advertised: (u64, u64),
    /// Totals owed and when they are due.
    owed: Option<((u64, u64), Instant)>,
    stop: bool,
}

impl Grants {
    fn new(advertised: (u64, u64)) -> Self {
        Self {
            inner: Mutex::new(GrantsInner {
                advertised,
                owed: None,
                stop: false,
            }),
            wake: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, GrantsInner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that `totals` are owed. They are due now when `waiting` (the
    /// caller is about to wait) or once `halves` (half of each capacity)
    /// are owed, else [`GRANT_DELAY`] after the debt began, unless a
    /// message carries them first.
    fn owe(&self, totals: (u64, u64), waiting: bool, halves: (u64, u64)) {
        let mut inner = self.lock();
        let (posted, inbox) = inner.advertised;
        if totals.0 <= posted && totals.1 <= inbox {
            inner.owed = None;
            return;
        }
        let now = waiting
            || totals.0.saturating_sub(posted) >= halves.0
            || totals.1.saturating_sub(inbox) >= halves.1;
        let at = Instant::now();
        let due = match (inner.owed, now) {
            (_, true) => at,
            (Some((_, due)), false) => due,
            (None, false) => at + GRANT_DELAY,
        };
        let sooner = inner.owed.is_none_or(|(_, before)| due < before);
        inner.owed = Some((totals, due));
        if sooner {
            self.wake.notify_one();
        }
    }

    /// A message carried `totals` to the peer.
    fn carried(&self, totals: (u64, u64)) {
        let mut inner = self.lock();
        inner.advertised = (
            inner.advertised.0.max(totals.0),
            inner.advertised.1.max(totals.1),
        );
        if inner
            .owed
            .is_some_and(|(owed, _)| owed.0 <= inner.advertised.0 && owed.1 <= inner.advertised.1)
        {
            inner.owed = None;
        }
    }

    fn stop(&self) {
        self.lock().stop = true;
        self.wake.notify_one();
    }

    /// The granting thread: sends each debt once due, until stopped. A
    /// failed write faults the channel unless the peer already closed.
    fn run(&self, control: &AbortChannel, peer: &Peer, failure: &Failure) {
        let mut inner = self.lock();
        loop {
            if inner.stop {
                return;
            }
            let Some((totals, due)) = inner.owed else {
                inner = self
                    .wake
                    .wait(inner)
                    .unwrap_or_else(PoisonError::into_inner);
                continue;
            };
            let now = Instant::now();
            if now < due {
                inner = self
                    .wake
                    .wait_timeout(inner, due - now)
                    .unwrap_or_else(PoisonError::into_inner)
                    .0;
                continue;
            }
            inner.owed = None;
            inner.advertised = totals;
            drop(inner);
            if let Err(error) = control.send_credit(totals.0, totals.1)
                && !peer.closed.load(Ordering::Acquire)
            {
                failure.record(Error::SideChannel(error));
            }
            inner = self.lock();
        }
    }
}

impl Peer {
    /// Hooks updating `peer` from the control connection.
    fn hooks(peer: &Arc<Self>) -> ControlHooks {
        let (credit, close) = (Arc::clone(peer), Arc::clone(peer));
        ControlHooks {
            on_credit: Some(Box::new(move |posted, inbox| {
                credit.posted.fetch_max(posted, Ordering::AcqRel);
                credit.inbox.fetch_max(inbox, Ordering::AcqRel);
            })),
            on_close: Some(Box::new(move || {
                close.closed.store(true, Ordering::Release);
            })),
        }
    }
}

struct State<L: Link> {
    conn: Conn<L>,
    /// The largest payload the peer accepts, and this rank.
    peer_max_payload: usize,
    max_recv_payload: usize,
    /// Idle send slots, and how many leading bytes of each may be non-zero.
    idle: Vec<(usize, L::Buf, usize)>,
    /// Posted sends by slot index, with their dirty length.
    posted: Vec<Option<(L::Frozen, usize)>>,
    /// Receives this rank has posted, cumulatively.
    posted_total: u64,
    /// Inbox entries this rank has granted, cumulatively.
    inbox_total: u64,
    /// Credit owed to the peer, for the granting thread.
    grants: Arc<Grants>,
    recv_slots: u64,
    inbox_capacity: usize,
    /// Messages sent, and unsolicited ones among them, cumulatively.
    sent: u64,
    unsolicited_sent: u64,
    next_id: u64,
    max_outstanding: usize,
    /// Requests awaiting replies, with the reply once it arrived.
    outstanding: HashMap<u64, Option<Message>>,
    /// Unsolicited messages not yet claimed, in arrival order.
    inbox: VecDeque<Message>,
    /// Arrivals not yet reported or claimed, keyed by message id.
    events: VecDeque<(u64, Event)>,
    /// The peer closed, and a progress step that began after the close
    /// was known drained the completion queue: nothing more will arrive.
    closed: bool,
    completions: Vec<(u64, Option<L::Buf>)>,
}

/// A point-to-point message channel; see the [module docs](self).
///
/// Every method takes `&self`: one thread may wait for a reply while
/// another submits or serves. Faults poison the channel as they do a
/// [`Group`](crate::Group): a failed transfer, an abort, or a wait on a
/// posted request that times out. Waiting for credit, and an idle
/// [`serve`](Self::serve), time out without poisoning.
pub struct Channel<L: Link = RdmaLink> {
    /// Dropped first, after the granting thread stops (see `Drop`): tells
    /// the peer this rank closed (or faulted) before the queue pair goes
    /// away.
    _control: Arc<AbortChannel>,
    grants: Arc<Grants>,
    granter: Option<JoinHandle<()>>,
    state: Mutex<State<L>>,
    peer: Arc<Peer>,
    failure: Arc<Failure>,
    rank: usize,
    max_send_payload: usize,
}

impl<L: Link> fmt::Debug for Channel<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("rank", &self.rank)
            .field("max_send_payload", &self.max_send_payload)
            .field("failure", &self.failure)
            .finish_non_exhaustive()
    }
}

impl<L: Link> Channel<L> {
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
            max_payload: options.max_recv_payload,
            recv_slots: u64::try_from(options.recv_slots).unwrap_or(u64::MAX),
            inbox: u64::try_from(options.inbox).unwrap_or(u64::MAX),
        };
        let mut hellos = [0; 2 * HELLO_BYTES];
        tcp.all_gather(&hello.encode(), &mut hellos)
            .map_err(|error| during_setup(error.into()))?;
        let theirs = Hello::decode(&hellos[peer_rank * HELLO_BYTES..][..HELLO_BYTES])?;

        let failure = Arc::new(Failure::default());
        let link = backend.open(&device)?;
        let (conn, idle) = connect_link(link, &failure, tcp, peer_rank, options, &theirs)?;
        let peer = Arc::new(Peer {
            posted: AtomicU64::new(theirs.recv_slots),
            inbox: AtomicU64::new(theirs.inbox),
            closed: AtomicBool::new(false),
        });
        // Also the barrier: both ranks are connected, every receive posted.
        let control = AbortChannel::start(streams, deadline, &failure, Peer::hooks(&peer))
            .map_err(during_setup)?;
        let control = Arc::new(control);
        let grants = Arc::new(Grants::new((hello.recv_slots, hello.inbox)));
        let granter = {
            let (grants, control, peer, failure) = (
                Arc::clone(&grants),
                Arc::clone(&control),
                Arc::clone(&peer),
                Arc::clone(&failure),
            );
            thread::Builder::new()
                .name("jaccl-rs-credit".into())
                .spawn(move || grants.run(&control, &peer, &failure))?
        };
        // Built before the last check, so a late setup's drop stops the
        // granting thread and closes the connection.
        let channel = Self {
            granter: Some(granter),
            _control: control,
            grants: Arc::clone(&grants),
            state: Mutex::new(State {
                conn,
                peer_max_payload: theirs.max_payload,
                max_recv_payload: options.max_recv_payload,
                idle,
                posted: (0..options.send_slots).map(|_| None).collect(),
                posted_total: hello.recv_slots,
                inbox_total: hello.inbox,
                grants,
                recv_slots: hello.recv_slots,
                inbox_capacity: options.inbox,
                sent: 0,
                unsolicited_sent: 0,
                next_id: 1,
                max_outstanding: options.max_outstanding,
                outstanding: HashMap::new(),
                inbox: VecDeque::new(),
                events: VecDeque::new(),
                closed: false,
                completions: Vec::with_capacity(POLL_BATCH),
            }),
            peer,
            failure,
            rank,
            max_send_payload: theirs.max_payload,
        };
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            return Err(Error::TimedOut("setup: the setup deadline passed".into()));
        }
        Ok(channel)
    }

    /// This rank (0 or 1).
    pub fn rank(&self) -> usize {
        self.rank
    }

    /// The largest payload the peer accepts.
    pub fn max_send_payload(&self) -> usize {
        self.max_send_payload
    }

    /// A handle that aborts this channel from any thread.
    pub fn abort_handle(&self) -> AbortHandle {
        AbortHandle::new(&self.failure)
    }

    /// Fails if the channel stopped: a fault, an abort or a timed-out wait,
    /// or the peer closing ([`Error::Closed`]; messages that already arrived
    /// can still be claimed).
    pub fn check(&self) -> Result<()> {
        self.failure.check()?;
        if self.peer.closed.load(Ordering::Acquire) {
            return Err(Error::Closed("the peer closed the channel".into()));
        }
        Ok(())
    }

    /// Submits a request without waiting: once it returns a ticket, the
    /// request is posted (and `payload` may be reused). Fails with
    /// [`Error::WouldBlock`], accepting nothing, without credit, a free
    /// send slot or room for another outstanding request.
    pub fn try_submit(&self, tag: u64, payload: &[u8]) -> Result<Ticket> {
        self.with_state(|state, peer| state.post(peer, Kind::Request, tag, 0, payload, None))
            .map(Ticket)
    }

    /// As [`try_submit`](Self::try_submit), waiting for credit until
    /// `deadline`; timing out posts nothing and doesn't poison.
    pub fn submit(&self, tag: u64, payload: &[u8], deadline: Option<Instant>) -> Result<Ticket> {
        self.block(deadline, Expiry::Benign, |state, peer| {
            state.post(peer, Kind::Request, tag, 0, payload, deadline)
        })
        .map(Ticket)
    }

    /// Sends a one-way message without waiting, as
    /// [`try_submit`](Self::try_submit).
    pub fn try_send(&self, tag: u64, payload: &[u8]) -> Result<()> {
        self.with_state(|state, peer| state.post(peer, Kind::OneWay, tag, 0, payload, None))
            .map(drop)
    }

    /// Sends a one-way message, waiting for credit until `deadline`.
    pub fn send(&self, tag: u64, payload: &[u8], deadline: Option<Instant>) -> Result<()> {
        self.block(deadline, Expiry::Benign, |state, peer| {
            state.post(peer, Kind::OneWay, tag, 0, payload, deadline)
        })
        .map(drop)
    }

    /// Replies to `request` without waiting, as
    /// [`try_submit`](Self::try_submit). The reply uses the inbox entry its
    /// request reserved at the peer.
    pub fn try_reply(&self, request: RequestId, tag: u64, payload: &[u8]) -> Result<()> {
        self.with_state(|state, peer| state.post(peer, Kind::Reply, tag, request.0, payload, None))
            .map(drop)
    }

    /// Replies to `request`, waiting for credit until `deadline`. The reply
    /// uses the inbox entry its request reserved at the peer.
    pub fn reply(
        &self,
        request: RequestId,
        tag: u64,
        payload: &[u8],
        deadline: Option<Instant>,
    ) -> Result<()> {
        self.block(deadline, Expiry::Benign, |state, peer| {
            state.post(peer, Kind::Reply, tag, request.0, payload, deadline)
        })
        .map(drop)
    }

    /// Claims `ticket`'s reply without waiting, copying it into `out`. Fails
    /// with [`Error::WouldBlock`] until it arrives, or
    /// [`Error::Truncated`] if `out` is too small (the reply stays queued).
    pub fn try_recv(&self, ticket: Ticket, out: &mut [u8]) -> Result<Received> {
        let out = Out::of(out);
        self.with_state(|state, _| state.claim_reply(ticket, out))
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
        let out = Out::of(out);
        self.block(deadline, Expiry::Fatal(ticket), |state, _| {
            state.claim_reply(ticket, out)
        })
    }

    /// Claims the next unsolicited message without waiting.
    pub fn try_serve(&self, out: &mut [u8]) -> Result<Incoming> {
        let out = Out::of(out);
        self.with_state(|state, _| state.claim_incoming(out))
    }

    /// Waits until `deadline` for the next unsolicited message. An idle
    /// timeout fails with [`Error::TimedOut`] without poisoning.
    pub fn serve(&self, out: &mut [u8], deadline: Option<Instant>) -> Result<Incoming> {
        let out = Out::of(out);
        self.block(deadline, Expiry::Benign, |state, _| {
            state.claim_incoming(out)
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
        if wait {
            self.block(deadline, Expiry::Fatal(ticket), |state, _| {
                state.claim_reply(ticket, out)
            })
        } else {
            self.with_state(|state, _| state.claim_reply(ticket, out))
        }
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
            self.block(deadline, Expiry::Benign, |state, _| {
                state.claim_incoming(out)
            })
        } else {
            self.with_state(|state, _| state.claim_incoming(out))
        }
    }

    /// Submits `request` and waits for its reply, for callers with nothing
    /// to overlap. The outer result fails if nothing was posted; the inner
    /// one is [`wait`](Self::wait)'s, for the returned ticket (so a
    /// truncated reply can be claimed again).
    pub fn exchange(
        &self,
        tag: u64,
        request: &[u8],
        out: &mut [u8],
        deadline: Option<Instant>,
    ) -> Result<(Ticket, Result<Received>)> {
        let ticket = self.submit(tag, request, deadline)?;
        Ok((ticket, self.wait(ticket, out, deadline)))
    }

    /// Makes progress without waiting and appends up to `max` events for
    /// messages that arrived and are not claimed yet, each reported once
    /// (the rest wait for later calls). Once the peer closed and nothing is
    /// left to report, fails with [`Error::Closed`].
    pub fn poll(&self, events: &mut Vec<Event>, max: usize) -> Result<usize> {
        self.with_state(|state, _| {
            if state.events.is_empty() && state.closed {
                return Err(Error::Closed("the peer closed the channel".into()));
            }
            let n = state.events.len().min(max);
            events.extend(state.events.drain(..n).map(|(_, event)| event));
            Ok(n)
        })
    }

    fn poisoned(&self) -> Error {
        // Only a panic poisons the lock; the state may be inconsistent.
        self.failure.abort("a channel call panicked");
        self.failure.check().unwrap_err()
    }

    /// Makes progress, then runs `op`, without waiting: fails with
    /// [`Error::WouldBlock`] if another call holds the channel.
    fn with_state<R>(&self, op: impl FnOnce(&mut State<L>, &Peer) -> Result<R>) -> Result<R> {
        let mut state = match self.state.try_lock() {
            Ok(state) => state,
            Err(TryLockError::WouldBlock) => return Err(Error::WouldBlock),
            Err(TryLockError::Poisoned(_)) => return Err(self.poisoned()),
        };
        self.failure.check()?;
        state.progress(&self.peer)?;
        let result = op(&mut state, &self.peer);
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
        let mut spins = 0_u32;
        loop {
            {
                let mut state: MutexGuard<'_, State<L>> =
                    self.state.lock().map_err(|_| self.poisoned())?;
                self.failure.check()?;
                state.progress(&self.peer)?;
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
                            self.failure.time_out(DEADLINE_PASSED);
                            return Err(self
                                .failure
                                .check()
                                .err()
                                .unwrap_or_else(|| Error::TimedOut(DEADLINE_PASSED.into())));
                        }
                        Expiry::Fatal(_) => {}
                    }
                }
                match op(&mut state, &self.peer) {
                    Err(Error::WouldBlock) if !expired => state.owe(true),
                    other => {
                        state.owe(false);
                        return other;
                    }
                }
            }
            spins += 1;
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
        // Stop granting before the control connection closes.
        self.grants.stop();
        if let Some(granter) = self.granter.take() {
            let _ = granter.join();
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

const DEADLINE_PASSED: &str = "the operation's deadline passed";

impl<L: Link> State<L> {
    /// Handles up to [`POLL_BATCH`] completions: frees sent slots, copies
    /// received messages out and re-posts their slots.
    fn progress(&mut self, peer: &Peer) -> Result<()> {
        let closed_before = peer.closed.load(Ordering::Acquire);
        let mut completions = mem::take(&mut self.completions);
        let polled = self
            .conn
            .poll(POLL_BATCH, |tag, buf| completions.push((tag, buf)));
        if closed_before && polled.as_ref().is_ok_and(|&n| n < POLL_BATCH) {
            self.closed = true;
        }
        let result = polled.and_then(|_| {
            completions
                .drain(..)
                .try_for_each(|(tag, buf)| self.complete(peer, tag, buf))
        });
        completions.clear();
        self.completions = completions;
        result
    }

    fn complete(&mut self, peer: &Peer, tag: u64, buf: Option<L::Buf>) -> Result<()> {
        let protocol = |what: &str| Error::Protocol(format!("channel: {what}"));
        let Some(buf) = buf else {
            let index = usize::try_from(tag & !SEND).map_err(|_| protocol("bad send tag"))?;
            let (frozen, dirty) = self
                .posted
                .get_mut(index)
                .and_then(Option::take)
                .ok_or_else(|| protocol("unknown send completion"))?;
            let buf = L::try_thaw(frozen).map_err(|_| protocol("send buffer still shared"))?;
            self.idle.push((index, buf, dirty));
            return Ok(());
        };
        let header = Header::decode(&buf).map_err(|error| self.conn_fault(error))?;
        if header.len > self.max_recv_payload {
            return Err(self.conn_fault(protocol("a payload beyond the announced maximum")));
        }
        let payload = buf[HEADER_BYTES..][..header.len].to_vec();
        peer.posted.fetch_max(header.posted_total, Ordering::AcqRel);
        peer.inbox.fetch_max(header.inbox_total, Ordering::AcqRel);
        self.conn.post_recv(buf, tag)?;
        self.posted_total += 1;
        let message = Message { header, payload };
        match header.kind {
            Kind::Reply => {
                let Some(slot @ None) = self.outstanding.get_mut(&header.reply_to) else {
                    let error = protocol("a reply to no outstanding request");
                    return Err(self.conn.failure().record(error));
                };
                *slot = Some(message);
                let event = Event::Reply {
                    ticket: Ticket(header.reply_to),
                    tag: header.tag,
                    len: header.len,
                };
                self.events.push_back((header.message_id, event));
            }
            Kind::Request | Kind::OneWay => {
                if self.inbox.len() >= self.inbox_capacity {
                    return Err(self.conn_fault(protocol("the peer overran the inbox")));
                }
                let event = Event::Incoming {
                    tag: header.tag,
                    len: header.len,
                };
                self.events.push_back((header.message_id, event));
                self.inbox.push_back(message);
            }
        }
        Ok(())
    }

    /// Records a protocol violation as the channel's fault (the connection
    /// latches transport errors itself).
    fn conn_fault(&self, error: Error) -> Error {
        self.conn.failure().record(error)
    }

    /// Posts one message as a whole peer slot, or fails with
    /// [`Error::WouldBlock`] having accepted nothing.
    #[allow(clippy::too_many_arguments, reason = "the message and its deadline")]
    fn post(
        &mut self,
        peer: &Peer,
        kind: Kind,
        tag: u64,
        reply_to: u64,
        payload: &[u8],
        deadline: Option<Instant>,
    ) -> Result<u64> {
        if peer.closed.load(Ordering::Acquire) {
            return Err(Error::Closed("the peer closed the channel".into()));
        }
        if payload.len() > self.peer_max_payload {
            return Err(Error::InvalidArgument(format!(
                "a {}-byte payload exceeds the peer's {}-byte limit",
                payload.len(),
                self.peer_max_payload
            )));
        }
        let unsolicited = kind != Kind::Reply;
        if self.sent >= peer.posted.load(Ordering::Acquire)
            || (unsolicited && self.unsolicited_sent >= peer.inbox.load(Ordering::Acquire))
            || (kind == Kind::Request && self.outstanding.len() >= self.max_outstanding)
            || self.idle.is_empty()
        {
            return Err(Error::WouldBlock);
        }
        let Some((index, mut buf, dirty)) = self.idle.pop() else {
            return Err(Error::WouldBlock);
        };
        let id = self.next_id;
        Header {
            kind,
            len: payload.len(),
            message_id: id,
            reply_to,
            tag,
            posted_total: self.posted_total,
            inbox_total: self.inbox_total,
        }
        .encode(&mut buf);
        let end = HEADER_BYTES + payload.len();
        buf[HEADER_BYTES..end].copy_from_slice(payload);
        if dirty > end {
            buf[end..dirty].fill(0);
        }
        // Staging a large payload takes time: never post after the
        // deadline. The slot goes back unused (its tail is now clean).
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            self.idle.push((index, buf, end));
            return Err(Error::TimedOut(DEADLINE_PASSED.into()));
        }
        let frozen = L::freeze(buf);
        if let Err(error) = self.conn.post_send(&frozen, SEND | index as u64) {
            // Latched by `conn`; the buffer stays owned.
            self.posted[index] = Some((frozen, end));
            return Err(error);
        }
        self.posted[index] = Some((frozen, end));
        // The header carried the current totals.
        self.grants.carried((self.posted_total, self.inbox_total));
        self.next_id += 1;
        self.sent += 1;
        if unsolicited {
            self.unsolicited_sent += 1;
        }
        if kind == Kind::Request {
            self.outstanding.insert(id, None);
        }
        Ok(id)
    }

    fn claim_reply(&mut self, ticket: Ticket, out: Out) -> Result<Received> {
        let Some(slot) = self.outstanding.get(&ticket.0) else {
            return Err(Error::InvalidArgument(format!(
                "unknown ticket {}",
                ticket.0
            )));
        };
        let Some(message) = slot else {
            return if self.closed {
                Err(Error::Closed(
                    "the peer closed the channel before replying".into(),
                ))
            } else {
                Err(Error::WouldBlock)
            };
        };
        let received = copy_out(message, out)?;
        self.forget_event(message.header.message_id);
        self.outstanding.remove(&ticket.0);
        Ok(received)
    }

    fn claim_incoming(&mut self, out: Out) -> Result<Incoming> {
        let Some(message) = self.inbox.front() else {
            return if self.closed {
                Err(Error::Closed("the peer closed the channel".into()))
            } else {
                Err(Error::WouldBlock)
            };
        };
        let Received { tag, len } = copy_out(message, out)?;
        let id = message.header.message_id;
        let request = (message.header.kind == Kind::Request).then_some(RequestId(id));
        self.forget_event(id);
        self.inbox.pop_front();
        // The entry is free again.
        self.inbox_total += 1;
        Ok(Incoming { tag, len, request })
    }

    /// Drops message `id`'s pending event: a claimed message is no longer
    /// news for `poll`.
    fn forget_event(&mut self, id: u64) {
        if let Some(at) = self.events.iter().position(|&(event, _)| event == id) {
            self.events.remove(at);
        }
    }

    /// Records the credit owed to the peer for the granting thread (due at
    /// once when `waiting`).
    fn owe(&self, waiting: bool) {
        let halves = (
            self.recv_slots.div_ceil(2),
            u64::try_from(self.inbox_capacity.div_ceil(2)).unwrap_or(1),
        );
        self.grants
            .owe((self.posted_total, self.inbox_total), waiting, halves);
    }

    /// Whether `ticket` is outstanding with no reply yet.
    fn awaiting(&self, ticket: Ticket) -> bool {
        matches!(self.outstanding.get(&ticket.0), Some(None))
    }
}

/// Where a claimed message is copied: `capacity` writable bytes at `ptr`,
/// possibly uninitialized, exclusively the call's while it runs.
#[derive(Clone, Copy)]
struct Out {
    ptr: *mut u8,
    capacity: usize,
}

impl Out {
    fn of(buf: &mut [u8]) -> Self {
        Self {
            ptr: buf.as_mut_ptr(),
            capacity: buf.len(),
        }
    }

    /// # Safety
    ///
    /// `ptr` is valid for writes of `capacity` bytes, and nothing else
    /// accesses them, while the `Out` is used.
    unsafe fn raw(ptr: *mut u8, capacity: usize) -> Self {
        Self { ptr, capacity }
    }
}

/// Copies `message`'s payload into `out`, or fails with
/// [`Error::Truncated`].
fn copy_out(message: &Message, out: Out) -> Result<Received> {
    let len = message.payload.len();
    if len > out.capacity {
        return Err(Error::Truncated { needed: len });
    }
    // SAFETY: `out` holds `capacity >= len` writable bytes (its invariant),
    // which can't overlap the channel's own copy of the payload.
    unsafe { ptr::copy_nonoverlapping(message.payload.as_ptr(), out.ptr, len) };
    Ok(Received {
        tag: message.header.tag,
        len,
    })
}

#[cfg(test)]
mod tests;
