//! Channel setup: through a two-rank config's coordinator
//! ([`Channel::connect`], the 0.2.0 wire format), or directly over any
//! control stream ([`ChannelBuilder`]). Both bring the link up and start
//! the channel the same way.

use core::slice;
use std::sync::{Arc, Mutex};
use std::time::Instant;

use super::driver::Driver;
use super::protocol::{self, HELLO_BYTES, Hello, PAD_FINAL_FRAME, SHORT_SEGMENTS};
use super::state::{Sizes, State};
use super::zero_copy::{self, ZeroCopy};
use super::{Channel, ChannelOptions, HEADER_BYTES, Peer, Shared, drive, send_slots};
use crate::cancel::{CancelRegistration, Failure, SetupContext};
use crate::config::Config;
use crate::control::{ControlStream as _, Origin, Parked, Rendezvous, Spoke, setup_error, turn};
use crate::domain::FailureDomain;
use crate::error::{Error, Result, during_setup};
use crate::link::{Backend, Conn, Link};
use crate::rdma::RdmaLink;
use crate::side_channel::{
    ABORT_HELLO, AbortChannel, CONTROL_WRITE_TIMEOUT, TcpAllGather, Watcher, star_gather,
};
use crate::wire::{Destination, FRAME_SIZE};

/// The direct path's setup header magic.
const SETUP_MAGIC: [u8; 4] = *b"JRCS";
/// The direct path's setup header version.
const SETUP_VERSION: u16 = 1;
/// The setup header's fixed prefix.
const SETUP_PREFIX: usize = 24;
/// Longest reason a setup header carries.
const MAX_SETUP_REASON: usize = 256;
/// Setup header status: ready.
const STATUS_OK: u8 = 0;
/// Setup header status: this end failed; a reason follows.
const STATUS_ABORT: u8 = 1;
/// Setup header flag: a local id is present.
const FLAG_ID: u8 = 1;

/// How a setup's exchanges travel.
#[derive(Clone, Copy)]
enum Mode {
    /// JACCL's two-rank TCP all-gather through the coordinator: rank 0
    /// reads the other's bytes, then sends both back.
    Coordinator { rank: usize },
    /// Both ends send at once.
    Direct,
}

/// The control stream during setup. Dropped before setup finished, it
/// shuts the stream down, so the peer's pending read returns at once.
struct Wire {
    spoke: Option<Spoke>,
    mode: Mode,
    origin: Arc<Origin>,
    deadline: Option<Instant>,
}

impl Wire {
    fn new(spoke: Spoke, mode: Mode, origin: Arc<Origin>, deadline: Option<Instant>) -> Self {
        Self {
            spoke: Some(spoke),
            mode,
            origin,
            deadline,
        }
    }

    fn spoke(&mut self) -> Result<&mut Spoke> {
        self.spoke
            .as_mut()
            .ok_or_else(|| Error::Protocol("the control stream was handed over".into()))
    }

    /// Sends `mine` and fills `theirs` with the peer's bytes. Over the
    /// coordinator, both are the same length.
    fn swap(&mut self, mine: &[u8], theirs: &mut [u8]) -> Result<()> {
        let (mode, deadline, origin) = (self.mode, self.deadline, Arc::clone(&self.origin));
        let spoke = self.spoke()?;
        match mode {
            Mode::Direct => turn(spoke, mine, theirs, deadline, &origin),
            Mode::Coordinator { rank } => {
                let mut both = vec![0; 2 * mine.len()];
                if let Err(error) =
                    star_gather(rank, slice::from_mut(spoke), mine, &mut both, deadline)
                {
                    origin.fail(setup_error(error), &*spoke.shutdown);
                    return Err(
                        origin.take_or(Error::Aborted("the peer stopped during setup".into()))
                    );
                }
                theirs.copy_from_slice(&both[(1 - rank) * mine.len()..][..mine.len()]);
                Ok(())
            }
        }
    }

    /// Hands the stream over once setup succeeded.
    fn into_spoke(mut self) -> Option<Spoke> {
        self.spoke.take()
    }
}

impl Drop for Wire {
    fn drop(&mut self) {
        if let Some(spoke) = &self.spoke {
            let _ = spoke.shutdown.shutdown();
        }
    }
}

/// Names a failed provider step: the step, the device and the peer.
struct Steps<'a> {
    device: &'a str,
    peer: &'a str,
}

impl Steps<'_> {
    fn at<T>(&self, step: &'static str, result: Result<T>) -> Result<T> {
        result.map_err(|source| Error::Setup {
            step,
            device: self.device.into(),
            peer: self.peer.into(),
            source: Box::new(source),
        })
    }
}

/// Who the two ends are.
#[derive(Clone, Copy)]
struct Ends {
    /// [`Channel::rank`]'s value.
    rank: usize,
    local_id: Option<u64>,
    peer_id: Option<u64>,
}

impl Ends {
    /// How diagnostics name the peer.
    fn label(&self, coordinator: bool) -> String {
        match (coordinator, self.peer_id) {
            (true, Some(id)) => format!("rank {id}"),
            (false, Some(id)) => format!("peer {id}"),
            (_, None) => "the peer".into(),
        }
    }
}

/// Tell the sender which final-frame lengths this receiver accepts.
fn hello_of<L: Link>(options: &ChannelOptions) -> Hello {
    Hello {
        slot_bytes: options.slot_bytes(),
        max_message: options.max_recv_payload,
        recv_slots: u64::try_from(options.recv_slots).unwrap_or(u64::MAX),
        inbox: u64::try_from(options.inbox).unwrap_or(u64::MAX),
        flags: if L::PAD_FINAL_FRAME {
            PAD_FINAL_FRAME
        } else {
            SHORT_SEGMENTS
        },
    }
}

impl<L: Link + 'static> Channel<L> {
    /// Connects rank `config.rank()` of a two-rank `config` to its peer
    /// over the first device between them, through the TCP coordinator
    /// (honouring the setup timeout). Both ranks must call this; each sizes
    /// its own receive side with `options`. Compatible with jaccl-rs 0.2.0
    /// peers. For other topologies, or to bring your own control stream,
    /// use [`ChannelBuilder`].
    pub fn connect<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        options: &ChannelOptions,
    ) -> Result<Self> {
        Self::connect_in(backend, config, options, None)
    }

    /// As [`connect`](Self::connect), in [zero-copy mode](ZeroCopy). The
    /// peer must run jaccl-rs 0.3 or later.
    pub fn connect_zero_copy<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        options: &ChannelOptions,
        zero_copy: &ZeroCopy,
    ) -> Result<Self> {
        Self::connect_in(backend, config, options, Some(zero_copy))
    }

    fn connect_in<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        options: &ChannelOptions,
        zero_copy: Option<&ZeroCopy>,
    ) -> Result<Self> {
        options.validate()?;
        if let Some(zero_copy) = zero_copy {
            zero_copy::validate(zero_copy, options)?;
        }
        if config.size() != 2 {
            return Err(Error::Config(
                "Channel::connect links the two ranks of a two-rank config; use ChannelBuilder otherwise"
                    .into(),
            ));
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
        let cx = SetupContext::new(
            config
                .setup_timeout()
                .and_then(|timeout| Instant::now().checked_add(timeout)),
            None,
        );
        let tcp = TcpAllGather::connect_until(rank, 2, coordinator, cx.deadline())
            .map_err(during_setup)?;
        let stream = tcp
            .into_streams()
            .pop()
            .ok_or_else(|| Error::Protocol("no connection to the peer".into()))?;
        let spoke = Spoke::new(Box::new(stream).split()?);
        let mut wire = Wire::new(
            spoke,
            Mode::Coordinator { rank },
            Arc::default(),
            cx.deadline(),
        );
        let hello = hello_of::<L>(options);
        let mut theirs = [0; HELLO_BYTES];
        wire.swap(&hello.encode(), &mut theirs)?;
        let theirs = Hello::decode(&theirs)?;
        let ends = Ends {
            rank,
            local_id: u64::try_from(rank).ok(),
            peer_id: u64::try_from(peer_rank).ok(),
        };
        let label = ends.label(true);
        let steps = Steps {
            device: &device,
            peer: &label,
        };
        // After the hello, as in 0.2.0.
        cx.remaining()?;
        let link = steps.at("open", backend.open(&device))?;
        finish(
            link,
            (options, zero_copy),
            (hello, theirs),
            wire,
            ends,
            &steps,
            None,
            &cx,
        )
    }
}

/// Connects a [`Channel`] to one peer over a [`ControlStream`](crate::ControlStream)
/// the caller provides or a [`Rendezvous`] establishes: any two processes,
/// in a job of any size. Both ends build and connect one; each sizes its
/// own receive side.
///
/// ```no_run
/// # use std::time::{Duration, Instant};
/// use jaccl_rs::{Channel, ChannelOptions, RdmaBackend, SetupContext, TcpDial};
///
/// # fn main() -> jaccl_rs::Result<()> {
/// let cx = SetupContext::new(Some(Instant::now() + Duration::from_secs(30)), None);
/// let channel = Channel::builder("<device-to-peer>", ChannelOptions::default())
///     .local_id(0)
///     .expect_peer(3)
///     .connect(&mut RdmaBackend::new()?, TcpDial("192.0.2.3:5000".parse().unwrap()), &cx)?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ChannelBuilder {
    device: String,
    options: ChannelOptions,
    local_id: Option<u64>,
    expect_peer: Option<u64>,
    domain: Option<FailureDomain>,
    zero_copy: Option<ZeroCopy>,
}

impl Channel<RdmaLink> {
    /// A builder for a channel over `device`, the local RDMA device that
    /// reaches the peer, sized by `options`.
    pub fn builder(device: impl Into<String>, options: ChannelOptions) -> ChannelBuilder {
        ChannelBuilder::new(device, options)
    }
}

impl ChannelBuilder {
    /// As [`Channel::builder`], for any [`Backend`].
    pub fn new(device: impl Into<String>, options: ChannelOptions) -> Self {
        Self {
            device: device.into(),
            options,
            local_id: None,
            expect_peer: None,
            domain: None,
            zero_copy: None,
        }
    }

    /// Connects in [zero-copy mode](ZeroCopy). The peer must run jaccl-rs
    /// 0.3 or later.
    #[must_use]
    pub fn zero_copy(mut self, zero_copy: ZeroCopy) -> Self {
        self.zero_copy = Some(zero_copy);
        self
    }

    /// Announces `id` to the peer (otherwise this end is anonymous).
    #[must_use]
    pub fn local_id(mut self, id: u64) -> Self {
        self.local_id = Some(id);
        self
    }

    /// Requires the peer to announce `id`: an anonymous or other peer is
    /// rejected. Without it, any peer is accepted.
    #[must_use]
    pub fn expect_peer(mut self, id: u64) -> Self {
        self.expect_peer = Some(id);
        self
    }

    /// Joins the channel to `domain` once it's connected: a fault on it, or
    /// on another member, aborts the rest.
    #[must_use]
    pub fn failure_domain(mut self, domain: &FailureDomain) -> Self {
        self.domain = Some(domain.clone());
        self
    }

    /// Establishes the control stream through `rendezvous`, then connects.
    ///
    /// `cx` bounds and can cancel every wait on the network: the
    /// rendezvous, each handshake exchange and the final barrier. Calls into
    /// the RDMA provider aren't interrupted; teardown on failure isn't
    /// bounded by it.
    ///
    /// A failure before this end sends its part of the final barrier makes
    /// both ends fail. One after it may come once the peer already
    /// returned its channel, which then faults: the peer lost its
    /// connection.
    pub fn connect<B: Backend>(
        self,
        backend: &mut B,
        rendezvous: impl Rendezvous,
        cx: &SetupContext,
    ) -> Result<Channel<B::Link>>
    where
        B::Link: 'static,
    {
        let device = self.device.clone();
        self.connect_with(
            |steps| steps.at("open", backend.open(&device)),
            rendezvous,
            cx,
        )
    }

    /// As [`connect`](Self::connect), over a link already opened on this
    /// builder's device (a channel set opens its links one after another).
    pub fn connect_opened<L: Link + 'static>(
        self,
        link: L,
        rendezvous: impl Rendezvous,
        cx: &SetupContext,
    ) -> Result<Channel<L>> {
        self.connect_with(|_| Ok(link), rendezvous, cx)
    }

    fn connect_with<L: Link + 'static>(
        self,
        open: impl FnOnce(&Steps<'_>) -> Result<L>,
        rendezvous: impl Rendezvous,
        cx: &SetupContext,
    ) -> Result<Channel<L>> {
        let stream = Box::new(rendezvous).establish(cx)?;
        let spoke = Spoke::new(stream.split()?);
        let origin = Arc::new(Origin::default());
        let registration = {
            let (origin, shutdown) = (Arc::clone(&origin), Arc::clone(&spoke.shutdown));
            cx.on_cancel(Box::new(move || origin.fail(Error::Cancelled, &*shutdown)))
        };
        let mut wire = Wire::new(spoke, Mode::Direct, origin, cx.deadline());
        cx.remaining()?;

        // Kept, not returned: the peer must hear it in the header.
        let expected = self
            .expect_peer
            .map_or_else(|| "the peer".into(), |id| format!("peer {id}"));
        let prepared = self
            .options
            .validate()
            .and_then(|()| {
                self.zero_copy.as_ref().map_or(Ok(()), |zero_copy| {
                    zero_copy::validate(zero_copy, &self.options)
                })
            })
            .and_then(|()| {
                open(&Steps {
                    device: &self.device,
                    peer: &expected,
                })
            });
        let reason = prepared.as_ref().err().map(ToString::to_string);
        let (prefix, reason) = encode_header(reason.as_deref(), self.local_id);
        let exchanged = (|| {
            let mut theirs = [0; SETUP_PREFIX];
            wire.swap(&prefix, &mut theirs)?;
            let peer = decode_header(&theirs);
            // Both ends know both statuses, so both take this turn or
            // neither.
            let mut their_reason = Vec::new();
            if let Ok(peer) = &peer
                && (prepared.is_err() || peer.abort)
            {
                their_reason = vec![0; peer.reason_len];
                wire.swap(&reason, &mut their_reason)?;
            }
            Ok::<_, Error>((peer, their_reason))
        })();
        // The first that applies wins: this end's failure (whether or not
        // the peer heard it), an incompatible peer, the peer's failure, an
        // unexpected identity.
        let link = prepared?;
        let (peer, their_reason) = exchanged?;
        let peer = peer?;
        if peer.abort {
            return Err(Error::Aborted(format!(
                "the peer failed setup: {}",
                String::from_utf8_lossy(&their_reason)
            )));
        }
        if let Some(expected) = self.expect_peer
            && peer.local_id != Some(expected)
        {
            let got = peer
                .local_id
                .map_or_else(|| "is anonymous".into(), |id| format!("identifies as {id}"));
            return Err(Error::Protocol(format!(
                "expected peer {expected}, but the peer {got}"
            )));
        }

        let hello = hello_of::<L>(&self.options);
        let mut theirs = [0; HELLO_BYTES];
        wire.swap(&hello.encode(), &mut theirs)?;
        let theirs = Hello::decode(&theirs)?;
        let ends = Ends {
            rank: self
                .local_id
                .and_then(|id| usize::try_from(id).ok())
                .unwrap_or(0),
            local_id: self.local_id,
            peer_id: peer.local_id,
        };
        let label = ends.label(false);
        let steps = Steps {
            device: &self.device,
            peer: &label,
        };
        let mut channel = finish(
            link,
            (&self.options, self.zero_copy.as_ref()),
            (hello, theirs),
            wire,
            ends,
            &steps,
            Some(registration),
            cx,
        )?;
        if let Some(domain) = &self.domain {
            channel.join_domain(domain);
        }
        Ok(channel)
    }
}

/// A peer's setup header.
struct Header {
    /// The peer failed; its reason follows.
    abort: bool,
    local_id: Option<u64>,
    reason_len: usize,
}

/// This end's setup header prefix, and the reason that follows it when
/// `failed`.
fn encode_header(failed: Option<&str>, local_id: Option<u64>) -> ([u8; SETUP_PREFIX], Vec<u8>) {
    let reason = failed.map_or_else(Vec::new, |reason| {
        let mut end = reason.len().min(MAX_SETUP_REASON);
        while !reason.is_char_boundary(end) {
            end -= 1;
        }
        reason.as_bytes()[..end].to_vec()
    });
    let mut prefix = [0; SETUP_PREFIX];
    prefix[0..4].copy_from_slice(&SETUP_MAGIC);
    prefix[4..6].copy_from_slice(&SETUP_VERSION.to_le_bytes());
    prefix[6] = if failed.is_some() {
        STATUS_ABORT
    } else {
        STATUS_OK
    };
    if let Some(id) = local_id {
        prefix[7] = FLAG_ID;
        prefix[8..16].copy_from_slice(&id.to_le_bytes());
    }
    let len = u16::try_from(reason.len()).unwrap_or(u16::MAX);
    prefix[16..18].copy_from_slice(&len.to_le_bytes());
    (prefix, reason)
}

/// Decodes a peer's setup header prefix; an error means the peer isn't a
/// compatible jaccl-rs channel.
fn decode_header(prefix: &[u8; SETUP_PREFIX]) -> Result<Header> {
    let incompatible =
        || Error::Protocol("channel setup: the peer is not a compatible jaccl-rs channel".into());
    if prefix[0..4] != SETUP_MAGIC || u16::from_le_bytes([prefix[4], prefix[5]]) != SETUP_VERSION {
        return Err(incompatible());
    }
    let reason_len = usize::from(u16::from_le_bytes([prefix[16], prefix[17]]));
    let abort = match prefix[6] {
        STATUS_OK if reason_len == 0 => false,
        STATUS_ABORT if reason_len <= MAX_SETUP_REASON => true,
        _ => return Err(incompatible()),
    };
    if prefix[7] & !FLAG_ID != 0 || prefix[18..].iter().any(|&byte| byte != 0) {
        return Err(incompatible());
    }
    let local_id = (prefix[7] & FLAG_ID != 0)
        .then(|| u64::from_le_bytes(prefix[8..16].try_into().unwrap_or_default()));
    Ok(Header {
        abort,
        local_id,
        reason_len,
    })
}

/// The receive slots: cut from the caller's arena, registered with `link`,
/// or allocated.
fn recv_slots<L: Link>(
    link: &L,
    options: &ChannelOptions,
    zero_copy: Option<&ZeroCopy>,
    steps: &Steps<'_>,
    cx: &SetupContext,
) -> Result<Vec<L::Buf>> {
    let slot = options.slot_bytes();
    cx.remaining()?;
    let supplied = zero_copy.map(zero_copy::take_arena).transpose()?.flatten();
    let mut rest = if let Some(arena) = supplied {
        // SAFETY: the contract of ZeroCopy::recv_arena.
        steps.at("register", unsafe {
            L::register(&[link], arena.base, arena.len, arena.owner)
        })?
    } else if let Some(mapped) = steps.at("arena", link.arena(slot * options.recv_slots, true))? {
        mapped
    } else {
        return (0..options.recv_slots)
            .map(|_| {
                cx.remaining()?;
                steps.at("alloc", L::alloc(&[link], slot))
            })
            .collect();
    };
    let mut slots = Vec::with_capacity(options.recv_slots);
    for _ in 0..options.recv_slots {
        let (head, tail) = L::split(rest, slot);
        slots.push(head);
        rest = tail;
    }
    Ok(slots)
}

/// `count` send slots of the peer's `slot` size, with their dirty length.
fn send_slots_of<L: Link>(
    link: &L,
    count: usize,
    slot: usize,
    steps: &Steps<'_>,
    cx: &SetupContext,
) -> Result<Vec<(usize, L::Buf, usize)>> {
    cx.remaining()?;
    let mut arena = steps.at("staging", link.staging_arena(count * slot))?;
    (0..count)
        .map(|index| {
            cx.remaining()?;
            let buf = if let Some(rest) = arena.take() {
                let (head, tail) = L::split(rest, slot);
                arena = Some(tail);
                head
            } else {
                steps.at("alloc", L::alloc(&[link], slot))?
            };
            Ok((index, buf, slot))
        })
        .collect()
}

/// What this end runs with, beyond the hellos.
struct Agreed {
    /// The peer accepts segments shorter than its slots.
    peer_padding: protocol::Padding,
    /// Zero-copy mode: the receive slots that may hold a message.
    max_held: Option<usize>,
    send_slots: usize,
}

/// Checks this end's settings against the peer's hello and what the
/// provider granted.
fn agree<L: Link>(
    link: &L,
    (options, zero_copy): (&ChannelOptions, Option<&ZeroCopy>),
    theirs: &Hello,
    label: &str,
) -> Result<Agreed> {
    let peer_padding = if theirs.flags & PAD_FINAL_FRAME != 0 {
        protocol::Padding::Padded
    } else if theirs.flags & SHORT_SEGMENTS != 0 {
        protocol::Padding::Short
    } else {
        protocol::Padding::Full
    };
    if zero_copy.is_some() && matches!(peer_padding, protocol::Padding::Full) {
        return Err(Error::Protocol(format!(
            "zero-copy mode needs a peer running jaccl-rs 0.3 or later, and {label} runs an older version"
        )));
    }
    let (send_frames, recv_frames) = link.posted_frames();
    let frames = |slot: usize| slot / FRAME_SIZE;
    let limit = |assumed: bool| {
        if assumed {
            "provider grant unavailable, assuming"
        } else {
            "provider granted"
        }
    };
    if options.recv_slots * frames(options.slot_bytes()) > recv_frames {
        return Err(Error::InvalidArgument(format!(
            "recv_slots × slot frames exceeds the receive queue limit ({} {recv_frames} frames)",
            limit(link.assumed_frame_limits().1)
        )));
    }
    let send_slots = send_slots(options, theirs).min(send_frames / frames(theirs.slot_bytes));
    if send_slots == 0 {
        return Err(Error::InvalidArgument(format!(
            "send queue cannot fit one of {label}'s {}-byte slots ({} {send_frames} frames)",
            theirs.slot_bytes,
            limit(link.assumed_frame_limits().0)
        )));
    }
    Ok(Agreed {
        peer_padding,
        max_held: zero_copy
            .map(|zero_copy| zero_copy::held_slots(zero_copy, options))
            .transpose()?,
        send_slots,
    })
}

/// Brings `link` up through `wire` and starts the channel: registers every
/// slot, exchanges queue pair addresses, posts the receives, parks the
/// driver and watcher threads, runs the barrier, then (once nothing can
/// fail) releases them. Registration precedes INIT and nothing is
/// deregistered before it (Apple's EFAULT bug).
#[allow(clippy::too_many_arguments, reason = "setup state handed over")]
fn finish<L: Link + 'static>(
    link: L,
    (options, zero_copy): (&ChannelOptions, Option<&ZeroCopy>),
    (hello, theirs): (Hello, Hello),
    mut wire: Wire,
    ends: Ends,
    steps: &Steps<'_>,
    registration: Option<CancelRegistration>,
    cx: &SetupContext,
) -> Result<Channel<L>> {
    let label = steps.peer;
    let Agreed {
        peer_padding,
        max_held,
        send_slots,
    } = agree(&link, (options, zero_copy), &theirs, label)?;
    let failure = Arc::new(Failure::default());
    let mut conn = Conn::new(link, Arc::clone(&failure));
    let recv_bufs = recv_slots(conn.link(), options, zero_copy, steps, cx)?;
    let idle = send_slots_of(conn.link(), send_slots, theirs.slot_bytes, steps, cx)?;
    cx.remaining()?;
    steps.at("init", conn.link_mut().init())?;
    // A count, then the address: JACCL's destination exchange.
    let mut count = [0; 4];
    wire.swap(&1_i32.to_le_bytes(), &mut count)?;
    if i32::from_le_bytes(count) != 1 {
        return Err(Error::Protocol(format!(
            "{label} sent {} destinations, expected 1",
            i32::from_le_bytes(count)
        )));
    }
    let mut remote = [0; Destination::SIZE];
    cx.remaining()?;
    let destination = steps.at("destination", conn.link().destination())?;
    wire.swap(&destination.encode(), &mut remote)?;
    cx.remaining()?;
    steps.at(
        "connect",
        conn.link_mut().connect(&Destination::decode(&remote)),
    )?;
    for (index, buf) in (0_u64..).zip(recv_bufs) {
        cx.remaining()?;
        steps.at("post_recv", conn.post_recv(buf, index))?;
    }

    let peer = Arc::new(Peer::new(&theirs));
    let driver = Arc::new(Driver::new((hello.recv_slots, hello.inbox)));
    let hooks = Arc::new(Peer::hooks(&peer, &driver, &failure));
    let sizes = Sizes {
        segment: hello.slot_bytes - HEADER_BYTES,
        peer_segment: theirs.slot_bytes - HEADER_BYTES,
        max_message: options.max_recv_payload,
        peer_max_message: theirs.max_message,
        recv_slots: hello.recv_slots,
        peer_recv_slots: theirs.recv_slots,
        inbox: options.inbox,
        send_slots,
        max_outstanding: options.max_outstanding,
        max_held,
        peer_padding,
    };
    let shared = Arc::new(Shared {
        state: Mutex::new(State::new(conn, sizes, idle, Arc::clone(&driver))),
        peer,
        failure: Arc::clone(&failure),
        driver,
    });
    // Parked before the barrier: a failed spawn must fail both ends.
    let label = Arc::<str>::from(label);
    let watcher = Watcher::spawn(Arc::clone(&label), &failure, &hooks, None)?;
    let driving = {
        let shared = Arc::clone(&shared);
        Parked::spawn("jaccl-rs-channel", move |control: Arc<AbortChannel>| {
            drive(&shared, &control, &label);
        })?
    };
    // The barrier: both ends are connected, every receive posted.
    let mut barrier = [0; ABORT_HELLO.len()];
    wire.swap(&ABORT_HELLO, &mut barrier)?;
    if barrier != ABORT_HELLO {
        return Err(Error::Protocol(
            "every rank must enable the abort channel".into(),
        ));
    }
    wire.spoke()?.runtime_timeouts(CONTROL_WRITE_TIMEOUT)?;
    // The last exchange may have finished after the deadline.
    cx.remaining()?;
    // Cancellation or success, decided once: after this, cancelling the
    // context can't touch the channel.
    if let Some(registration) = registration
        && !registration.disarm()
    {
        return Err(Error::Cancelled);
    }

    // Nothing below can fail.
    let control = Arc::new(AbortChannel::run(
        wire.into_spoke().into_iter().collect(),
        vec![watcher],
        &failure,
    ));
    let thread = driving.release(Arc::clone(&control));
    Ok(Channel {
        _control: control,
        shared,
        driver: thread,
        rank: ends.rank,
        local_id: ends.local_id,
        peer_id: ends.peer_id,
        max_send_payload: theirs.max_message,
        peer_segment: theirs.slot_bytes - HEADER_BYTES,
        peer_padding,
        zero_copy: zero_copy.is_some(),
        closed: false,
        domain: None,
    })
}

#[cfg(test)]
mod tests;
