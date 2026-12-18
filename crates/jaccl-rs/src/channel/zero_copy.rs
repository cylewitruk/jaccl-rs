//! Messages without copies: sends straight from registered memory the
//! caller owns, and receives claimed in the slot they landed in.

use core::fmt;
use core::ops::{Deref, DerefMut};
use core::ptr::NonNull;
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::Instant;

use super::protocol::{self, HEADER_BYTES, Kind};
use super::state::{Body, Message, State};
use super::{Channel, ChannelOptions, Expiry, RequestId, Shared, Ticket, Wait};
use crate::error::{Error, Result};
use crate::link::Link;
use crate::memory::{Sink, Source};
use crate::rdma::RdmaLink;

/// Zero-copy mode for a [`Channel`], set with
/// [`ChannelBuilder::zero_copy`](super::ChannelBuilder::zero_copy) or
/// [`Channel::connect_zero_copy`]: a one-segment message stays in the
/// receive slot it landed in until claimed as a [`Lease`] (or copied out),
/// and the receive slots can be the caller's memory
/// ([`recv_arena`](Self::recv_arena)).
///
/// The peer must run jaccl-rs 0.3 or later, which accepts segments shorter
/// than its slots, as sends from registered memory are; setup fails with
/// [`Error::Protocol`] against an older one.
#[derive(Clone, Default)]
pub struct ZeroCopy {
    /// Taken by the first channel set up with it.
    arena: Option<Arc<Mutex<Option<Arena>>>>,
    max_held: Option<usize>,
}

/// Caller memory for the receive slots, registered at setup.
pub struct Arena {
    pub base: NonNull<u8>,
    pub len: usize,
    pub owner: Box<dyn Send>,
}

// SAFETY: the memory is the channel's alone from setup on (the contract of
// `ZeroCopy::recv_arena`), and the owner is `Send`.
unsafe impl Send for Arena {}

impl fmt::Debug for ZeroCopy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ZeroCopy")
            .field("recv_arena", &self.arena.is_some())
            .field("max_held", &self.max_held)
            .finish()
    }
}

impl ZeroCopy {
    /// Zero-copy mode with receive slots the channel allocates.
    pub fn new() -> Self {
        Self::default()
    }

    /// Use the buffer from [`RdmaLink::map_recv`] as the receive arena.
    /// Connect the same link with [`ChannelBuilder::connect_opened`](super::ChannelBuilder::connect_opened).
    #[cfg(target_os = "linux")]
    #[must_use]
    pub fn recv_buffer(self, mut buf: <RdmaLink as Link>::Buf) -> Self {
        let len = buf.len();
        let base = NonNull::from(&mut buf[..]).cast();
        // SAFETY: HostBuf owns an exclusive range in a stable allocation.
        // Moving it into the arena preserves that range until the last lease.
        unsafe { self.recv_arena(base, len, buf) }
    }

    /// Receives into `len` bytes of caller memory at `base`, such as a
    /// Metal buffer in shared storage: registered with the channel's link
    /// at setup and cut into its receive slots from the start (it must
    /// hold `recv_slots` × the slot size). A message's payload is then at
    /// its slot's offset plus [`HEADER_BYTES`]. Follow the RDMA provider's
    /// alignment requirements for registered memory.
    ///
    /// One channel uses it: the first set up with this (or a clone), once
    /// setup gets past the handshake; another then fails. `owner` is
    /// dropped once that channel and every lease of it are gone and the
    /// memory is deregistered (leaked if that fails), or if setup fails
    /// after taking it. Its `Drop` may run inside the channel's calls, under
    /// its lock: it must not call into any channel, nor drop a lease.
    ///
    /// # Safety
    ///
    /// `base..base + len` is initialised and valid for reads and writes
    /// until `owner` is dropped, and nothing else accesses it meanwhile
    /// except through leases.
    #[must_use]
    pub unsafe fn recv_arena<O: Send + 'static>(
        mut self,
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Self {
        let arena = Arena {
            base,
            len,
            owner: Box::new(owner),
        };
        self.arena = Some(Arc::new(Mutex::new(Some(arena))));
        self
    }

    /// Receive slots that may hold a message at once, unclaimed or leased
    /// (fewer than `recv_slots`; by default all but one). A one-segment
    /// message arriving when that many are held is copied out instead, and
    /// its slot posted again, so the peer can always make progress.
    #[must_use]
    pub fn max_held(mut self, slots: usize) -> Self {
        self.max_held = Some(slots);
        self
    }
}

/// The slots `zero_copy` may hold, for `options`.
pub fn held_slots(zero_copy: &ZeroCopy, options: &ChannelOptions) -> Result<usize> {
    let max = zero_copy
        .max_held
        .unwrap_or_else(|| options.recv_slots.saturating_sub(1));
    if max >= options.recv_slots {
        return Err(Error::InvalidArgument(
            "max_held must be below recv_slots, so a slot is always posted".into(),
        ));
    }
    Ok(max)
}

/// Checks `zero_copy` against `options`.
pub fn validate(zero_copy: &ZeroCopy, options: &ChannelOptions) -> Result<()> {
    held_slots(zero_copy, options)?;
    let need = options.recv_slots * options.slot_bytes();
    let short = zero_copy.arena.as_ref().is_some_and(|arena| {
        arena
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .as_ref()
            .is_some_and(|arena| arena.len < need)
    });
    if short {
        return Err(Error::InvalidArgument(format!(
            "the receive arena must hold {need} bytes: recv_slots × the slot size"
        )));
    }
    Ok(())
}

/// Takes `zero_copy`'s receive arena, if it has one.
pub fn take_arena(zero_copy: &ZeroCopy) -> Result<Option<Arena>> {
    let Some(arena) = &zero_copy.arena else {
        return Ok(None);
    };
    arena
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .take()
        .map(Some)
        .ok_or_else(|| {
            Error::InvalidArgument("the receive arena is in use by another channel".into())
        })
}

/// A received message claimed where it is: in zero-copy mode, the receive
/// slot it landed in (when it fit one, and a slot could be held); otherwise
/// the channel's own buffer, handed over. Dereferences to the payload.
///
/// Dropping a slot's lease posts the slot again (credit for the peer); keep
/// it no longer than needed, as the peer has one receive fewer meanwhile. It
/// stays valid after the channel faults or is dropped; its memory is then
/// just freed.
pub struct Lease<L: Link = RdmaLink> {
    body: Option<Body<L>>,
    len: usize,
    tag: u64,
    request: Option<RequestId>,
    channel: Weak<Shared<L>>,
}

impl<L: Link> Lease<L> {
    /// Transfer the whole payload to a device or host range while the slot is held.
    pub fn copy_to(&self, dst: &mut (impl Sink + ?Sized), offset: usize) -> Result<()> {
        if offset
            .checked_add(self.len())
            .is_none_or(|end| end > dst.capacity_bytes())
        {
            return Err(Error::InvalidArgument("lease exceeds destination".into()));
        }
        dst.write_from(offset, self)
    }

    fn new(message: Message<L>, request: Option<RequestId>, channel: &Arc<Shared<L>>) -> Self {
        Self {
            len: message.len,
            tag: message.tag,
            body: Some(message.body),
            request,
            channel: Arc::downgrade(channel),
        }
    }

    /// The sender's tag.
    pub fn tag(&self) -> u64 {
        self.tag
    }

    /// The request to reply to; `None` for a reply or a one-way message.
    pub fn request(&self) -> Option<RequestId> {
        self.request
    }

    /// Whether the payload is in its receive slot (no copy was made).
    pub fn in_slot(&self) -> bool {
        matches!(self.body, Some(Body::Slot(_)))
    }
}

impl<L: Link> Deref for Lease<L> {
    type Target = [u8];

    fn deref(&self) -> &[u8] {
        self.body
            .as_ref()
            .map_or(&[], |body| body.payload(self.len))
    }
}

impl<L: Link> DerefMut for Lease<L> {
    fn deref_mut(&mut self) -> &mut [u8] {
        let len = self.len;
        self.body
            .as_mut()
            .map_or(&mut [], |body| body.payload_mut(len))
    }
}

impl<L: Link> fmt::Debug for Lease<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Lease")
            .field("tag", &self.tag)
            .field("len", &self.len)
            .field("request", &self.request)
            .field("in_slot", &self.in_slot())
            .finish_non_exhaustive()
    }
}

impl<L: Link> Drop for Lease<L> {
    fn drop(&mut self) {
        let (Some(body), Some(shared)) = (self.body.take(), self.channel.upgrade()) else {
            return;
        };
        // A poisoned lock means the channel faulted: the body is just
        // freed. So is a slot not posted again, outside the lock (its
        // memory's owner may be dropped with it).
        let unposted = shared.state.lock().ok().and_then(|mut state| {
            let unposted = state.release(body);
            state.owe(false);
            unposted
        });
        drop(unposted);
    }
}

/// A message sent from a caller's buffer: the buffer, held until the NIC is
/// done with it. Reclaim it with [`Channel::reclaim`] on the channel that
/// sent it, or [`try_reclaim`](Self::try_reclaim); dropping this gives it
/// up (it is freed once the send completes).
pub struct Sent<L: Link = RdmaLink> {
    frozen: L::Frozen,
    /// The part of the buffer beyond what was sent.
    rest: Option<L::Buf>,
    /// The channel that posted it, if it was posted.
    channel: Option<Weak<Shared<L>>>,
}

impl<L: Link> Sent<L> {
    /// A buffer no send holds.
    fn idle(buf: L::Buf) -> Self {
        Self {
            frozen: L::freeze(buf),
            rest: None,
            channel: None,
        }
    }

    /// The buffer, whole again, once its send completed (and the channel
    /// saw it complete, or was dropped).
    #[allow(clippy::result_large_err, reason = "returns the handle")]
    pub fn try_reclaim(self) -> Result<L::Buf, Self> {
        let Self {
            frozen,
            rest,
            channel,
        } = self;
        match (L::try_thaw(frozen), rest) {
            (Err(frozen), rest) => Err(Self {
                frozen,
                rest,
                channel,
            }),
            (Ok(head), None) => Ok(head),
            // The parts of one split: they rejoin.
            (Ok(head), Some(rest)) => Ok(L::unsplit(head, rest).unwrap_or_else(|(head, _)| {
                debug_assert!(false, "the parts of one split rejoin");
                head
            })),
        }
    }
}

impl<L: Link> fmt::Debug for Sent<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Sent").finish_non_exhaustive()
    }
}

/// A failed send from a caller's buffer, or a failed reclaim, with the
/// buffer's handle: reclaimable at once if nothing was sent.
pub struct RegionError<L: Link = RdmaLink> {
    /// What failed.
    pub error: Error,
    /// The buffer.
    pub sent: Sent<L>,
}

impl<L: Link> fmt::Debug for RegionError<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RegionError")
            .field("error", &self.error)
            .finish_non_exhaustive()
    }
}

impl<L: Link> fmt::Display for RegionError<L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.error.fmt(f)
    }
}

impl<L: Link> std::error::Error for RegionError<L> {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.error)
    }
}

impl<L: Link> From<RegionError<L>> for Error {
    /// The error; the buffer is given up (freed once no send holds it).
    fn from(error: RegionError<L>) -> Self {
        error.error
    }
}

#[cfg(target_os = "linux")]
impl Channel<RdmaLink> {
    /// Map one reusable Linux TX arena for this channel. Fails if mapped
    /// staging already owns the arena. For direct DMA,
    /// split on 4096-byte boundaries and send regions that fit a peer slot.
    pub fn map_send(&self, len: usize) -> Result<<RdmaLink as Link>::Buf> {
        self.lock()?.link().map_send(len)
    }
}

impl<L: Link> Channel<L> {
    /// Registers `len` bytes of caller-owned memory at `base` with every
    /// channel in `channels` (once per link), for sending from with
    /// [`send_region`](Self::send_region) and its siblings: the result is
    /// one buffer, to cut into parts with [`Link::split`] (for
    /// [`RdmaLink`], `RegisteredBuf::split_at`). Registering is slow, and
    /// holds up those channels meanwhile: do it once, not per message.
    ///
    /// `owner`'s `Drop` may run inside any channel's call that releases the
    /// last part of the memory, under that channel's lock. It must not call
    /// into any channel, directly or not, nor drop a lease: free memory
    /// only. The same holds for memory registered through
    /// [`Link::register`] and sent from here.
    ///
    /// # Safety
    ///
    /// As for [`Link::register`].
    pub unsafe fn register<O: Send + 'static>(
        channels: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<L::Buf> {
        // Each channel once, locked in address order: callers passing the
        // same channels in other orders can't deadlock.
        let mut channels = channels.to_vec();
        channels.sort_by_key(|channel| Arc::as_ptr(&channel.shared));
        channels.dedup_by_key(|channel| Arc::as_ptr(&channel.shared));
        let mut states = Vec::with_capacity(channels.len());
        for channel in channels {
            states.push(channel.lock()?);
        }
        let links: Vec<&L> = states.iter().map(|state| state.link()).collect();
        // SAFETY: forwarded caller contract.
        unsafe { L::register(&links, base, len, owner) }
    }

    /// Allocate transport storage, including headers and padding. Split
    /// the returned arena on frame boundaries for concurrent sends.
    pub fn allocate_region(&self, bytes: usize) -> Result<L::Buf> {
        let state = self.lock()?;
        let link = state.link();
        match link.arena(bytes, false)? {
            Some(arena) => Ok(arena),
            None => L::alloc(&[link], bytes),
        }
    }

    /// Whether this link can DMA directly from this registration. The
    /// logical payload must also fit in one peer segment.
    pub fn direct_send(&self, buf: &L::Buf) -> Result<bool> {
        Ok(self.lock()?.link().direct_send(buf))
    }

    /// Fill a reusable send region from host or device storage. The buffer
    /// stays with the caller if production fails. Returns the payload length
    /// for `submit_region`, `reply_region` or `send_region`.
    pub fn fill_region(
        &self,
        buf: &mut L::Buf,
        source: &mut (impl Source + ?Sized),
    ) -> Result<usize> {
        let n = source.byte_len();
        let end = HEADER_BYTES
            .checked_add(n)
            .ok_or_else(|| Error::InvalidArgument("payload length overflow".into()))?;
        if buf.len() < self.region_bytes(n).unwrap_or(end) || n > self.max_send_payload() {
            return Err(Error::InvalidArgument(
                "payload or padding exceeds capacity".into(),
            ));
        }
        source.read_into(0, &mut buf[HEADER_BYTES..end])?;
        Ok(n)
    }

    /// Whether the channel is in zero-copy mode ([`ZeroCopy`]).
    pub fn is_zero_copy(&self) -> bool {
        self.zero_copy
    }

    /// Sends a one-way message from `buf`, a part of memory registered with
    /// this channel ([`register`](Self::register)): [`HEADER_BYTES`] for the
    /// header, which this writes, then the payload's `len` bytes. Waits
    /// until `deadline` for credit, as [`send`](Self::send).
    ///
    /// A message that fits one of the peer's slots is sent in place: `buf`
    /// must then also hold the padding that makes the send span the peer's
    /// slot frames, up to the slot size ([`region_bytes`](Self::region_bytes));
    /// this zeroes those bytes, so anything there is lost. A larger message
    /// is sent as any other, copied through staging buffers. Either way, the
    /// handle returns `buf` once the NIC is done with it; on failure, the
    /// error carries it.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn send_region(
        &self,
        tag: u64,
        buf: L::Buf,
        len: usize,
        deadline: Option<Instant>,
    ) -> Result<Sent<L>, RegionError<L>> {
        self.post_region((Kind::OneWay, tag, 0), buf, len, Wait::Until(deadline))
            .map(|(_, sent)| sent)
    }

    /// Attempt the entire send without waiting for credit.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn try_send_region(
        &self,
        tag: u64,
        buf: L::Buf,
        len: usize,
    ) -> Result<Sent<L>, RegionError<L>> {
        self.post_region((Kind::OneWay, tag, 0), buf, len, Wait::Try)
            .map(|(_, sent)| sent)
    }

    /// Submits a request from `buf`, as [`send_region`](Self::send_region),
    /// and [`submit`](Self::submit).
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn submit_region(
        &self,
        tag: u64,
        buf: L::Buf,
        len: usize,
        deadline: Option<Instant>,
    ) -> Result<(Ticket, Sent<L>), RegionError<L>> {
        self.post_region((Kind::Request, tag, 0), buf, len, Wait::Until(deadline))
            .map(|(id, sent)| (Ticket(id), sent))
    }

    /// Attempt the entire submit without waiting for credit.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn try_submit_region(
        &self,
        tag: u64,
        buf: L::Buf,
        len: usize,
    ) -> Result<(Ticket, Sent<L>), RegionError<L>> {
        self.post_region((Kind::Request, tag, 0), buf, len, Wait::Try)
            .map(|(id, sent)| (Ticket(id), sent))
    }

    /// Replies to `request` from `buf`, as
    /// [`send_region`](Self::send_region), and [`reply`](Self::reply).
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn reply_region(
        &self,
        request: RequestId,
        tag: u64,
        buf: L::Buf,
        len: usize,
        deadline: Option<Instant>,
    ) -> Result<Sent<L>, RegionError<L>> {
        self.post_region(
            (Kind::Reply, tag, request.0),
            buf,
            len,
            Wait::Until(deadline),
        )
        .map(|(_, sent)| sent)
    }

    /// Attempt the entire reply without waiting for credit.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn try_reply_region(
        &self,
        request: RequestId,
        tag: u64,
        buf: L::Buf,
        len: usize,
    ) -> Result<Sent<L>, RegionError<L>> {
        self.post_region((Kind::Reply, tag, request.0), buf, len, Wait::Try)
            .map(|(_, sent)| sent)
    }

    /// The bytes a buffer needs to send a `len`-byte message in place: its
    /// header, the payload and the padding to span the peer's slot frames.
    /// `None` if the message takes more than one of the peer's slots (it is
    /// then copied, and needs [`HEADER_BYTES`] + `len`). For Apple sends,
    /// round the backing registration up to whole 4096-byte frames even
    /// when this wire length is shorter.
    pub fn region_bytes(&self, len: usize) -> Option<usize> {
        protocol::in_place_len(len, self.peer_segment + HEADER_BYTES, self.peer_padding)
    }

    /// Waits until `deadline` for the send holding `sent` to complete, and
    /// returns its buffer. Timing out doesn't poison; on any failure the
    /// error carries the handle. A `sent` still held by another channel's
    /// send fails with [`Error::InvalidArgument`]: only that channel sees
    /// the send complete.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    pub fn reclaim(
        &self,
        sent: Sent<L>,
        deadline: Option<Instant>,
    ) -> Result<L::Buf, RegionError<L>> {
        let mut pending = match sent.try_reclaim() {
            Ok(buf) => return Ok(buf),
            Err(sent) => Some(sent),
        };
        let ours = Arc::downgrade(&self.shared);
        if let Some(sent) = pending.take_if(|sent| {
            sent.channel
                .as_ref()
                .is_some_and(|channel| !channel.ptr_eq(&ours))
        }) {
            return Err(RegionError {
                error: Error::InvalidArgument("sent by another channel".into()),
                sent,
            });
        }
        let reclaimed = self.block(deadline, Expiry::Benign, |_, _| {
            match pending.take().map(Sent::try_reclaim) {
                Some(Ok(buf)) => Ok(buf),
                Some(Err(sent)) => {
                    pending = Some(sent);
                    Err(Error::WouldBlock)
                }
                None => Err(Error::InvalidArgument("reclaimed already".into())),
            }
        });
        match (reclaimed, pending) {
            (Ok(buf), _) => Ok(buf),
            (Err(error), Some(sent)) => Err(RegionError { error, sent }),
            (Err(_), None) => unreachable!("kept unless reclaimed"),
        }
    }

    /// Sends one message from `buf`: in place if it fits one of the peer's
    /// slots, else staged. Returns its id and the buffer's handle.
    #[allow(clippy::result_large_err, reason = "returns the buffer")]
    fn post_region(
        &self,
        (kind, tag, reply_to): (Kind, u64, u64),
        buf: L::Buf,
        len: usize,
        wait: Wait,
    ) -> Result<(u64, Sent<L>), RegionError<L>> {
        if buf.len() < HEADER_BYTES.saturating_add(len) {
            return Err(RegionError {
                error: Error::InvalidArgument(format!(
                    "a {}-byte buffer can't hold a header and {len} bytes",
                    buf.len()
                )),
                sent: Sent::idle(buf),
            });
        }
        if len > self.peer_segment {
            let posted = self.post(
                kind,
                tag,
                reply_to,
                &buf[HEADER_BYTES..][..len],
                wait,
                None,
                None,
            );
            let sent = Sent::idle(buf);
            return match posted {
                Ok(id) => Ok((id, sent)),
                Err((_, error)) => Err(RegionError { error, sent }),
            };
        }
        let mut region = Some(buf);
        let mut posted = None;
        let id = match wait {
            Wait::Try => self.with_state(|state, peer| {
                state.send_region(
                    peer,
                    (kind, tag, reply_to),
                    &mut region,
                    len,
                    &mut posted,
                    None,
                )
            }),
            Wait::Until(deadline) => self.block(deadline, Expiry::Benign, |state, peer| {
                state.send_region(
                    peer,
                    (kind, tag, reply_to),
                    &mut region,
                    len,
                    &mut posted,
                    deadline,
                )
            }),
        };
        let sent = match (posted, region) {
            (Some((frozen, rest)), _) => Sent {
                frozen,
                rest,
                channel: Some(Arc::downgrade(&self.shared)),
            },
            (None, Some(buf)) => Sent::idle(buf),
            (None, None) => unreachable!("the buffer is posted or kept"),
        };
        match id {
            Ok(id) => Ok((id, sent)),
            Err(error) => Err(RegionError { error, sent }),
        }
    }

    /// Claims the next unsolicited message without waiting, as a lease.
    pub fn try_serve_lease(&self) -> Result<Lease<L>> {
        let (message, request) = self.with_state(State::take_incoming)?;
        Ok(Lease::new(message, request, &self.shared))
    }

    /// Waits until `deadline` for the next unsolicited message, as
    /// [`serve`](Self::serve), and claims it as a lease.
    pub fn serve_lease(&self, deadline: Option<Instant>) -> Result<Lease<L>> {
        let (message, request) = self.block(deadline, Expiry::Benign, |state, peer| {
            state.take_incoming(peer)
        })?;
        Ok(Lease::new(message, request, &self.shared))
    }

    /// Claims `ticket`'s reply without waiting, as a lease. A
    /// [`submit_into`](Self::submit_into) reply already in its destination
    /// is copied out of it, and the destination released.
    pub fn try_recv_lease(&self, ticket: Ticket) -> Result<Lease<L>> {
        self.lease_reply(ticket, false, None)
    }

    /// Waits until `deadline` for `ticket`'s reply, as [`wait`](Self::wait),
    /// and claims it as a lease.
    pub fn wait_lease(&self, ticket: Ticket, deadline: Option<Instant>) -> Result<Lease<L>> {
        self.lease_reply(ticket, true, deadline)
    }

    fn lease_reply(
        &self,
        ticket: Ticket,
        wait: bool,
        deadline: Option<Instant>,
    ) -> Result<Lease<L>> {
        let message = self.claim_with(ticket, wait, deadline, |state, peer| {
            state.take_reply(peer, ticket)
        })?;
        Ok(Lease::new(message, None, &self.shared))
    }
}

#[cfg(test)]
mod tests;
