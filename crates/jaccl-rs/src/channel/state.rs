//! The channel's state behind its lock: posting segments, reassembling
//! messages, claims, and the closing drain's checks.

use core::cell::Cell;
use core::mem;
use std::collections::{HashMap, VecDeque};
use std::ptr;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Instant;

use super::driver::Driver;
use super::protocol::{self, HEADER_BYTES, Header, Kind};
use super::{DEADLINE_PASSED, Event, Incoming, Peer, Received, RequestId, Ticket};
use crate::error::{Error, Result};
use crate::link::{Conn, Link};

/// Tag bit marking a send completion; the rest is the slot index.
const SEND: u64 = 1 << 63;
/// Completions handled per progress step.
const POLL_BATCH: usize = 16;
/// Reassembly buffers up to this size are kept for reuse, so steady
/// traffic doesn't page-fault fresh allocations, without one very large
/// message pinning its buffer.
const KEEP_BUFFER: usize = 16 << 20;

/// Where a whole received message's bytes are.
pub enum Body<L: Link> {
    /// The channel's own buffer, from its start; may be longer.
    Owned(Vec<u8>),
    /// The receive slot it landed in, after the header (zero-copy mode).
    /// Not posted again until released.
    Slot(L::Buf),
}

impl<L: Link> Body<L> {
    /// The first `len` payload bytes.
    pub fn payload(&self, len: usize) -> &[u8] {
        match self {
            Self::Owned(buf) => &buf[..len],
            Self::Slot(buf) => &buf[HEADER_BYTES..][..len],
        }
    }

    /// As [`payload`](Self::payload), mutably.
    pub fn payload_mut(&mut self, len: usize) -> &mut [u8] {
        match self {
            Self::Owned(buf) => &mut buf[..len],
            Self::Slot(buf) => &mut buf[HEADER_BYTES..][..len],
        }
    }
}

/// A whole received message.
pub struct Message<L: Link> {
    kind: Kind,
    id: u64,
    pub tag: u64,
    pub len: usize,
    pub body: Body<L>,
}

/// A request's reply, by ticket.
enum Reply<L: Link> {
    /// No segment yet, with its destination, if any.
    Awaiting(Option<Dest>),
    /// Its first segment arrived: this message id is being reassembled (a
    /// ticket binds one message).
    Bound(u64),
    /// Complete, in the channel's own buffer or its slot.
    Ready(Message<L>),
    /// Complete, in its destination.
    Delivered {
        id: u64,
        tag: u64,
        len: usize,
        dest: Dest,
    },
}

/// Where a reply is written as its segments arrive, given with its request.
#[derive(Clone, Copy)]
pub struct Dest {
    pub out: Out,
    /// Given by `submit_into`: an empty claim takes the reply without a
    /// copy. (`exchange`'s own destination is claimed only by `exchange`.)
    pub explicit: bool,
}

/// Where a message's bytes go.
enum Target<L: Link> {
    /// The channel's own buffer.
    Internal(Vec<u8>),
    /// A reply's destination, which the reply fits.
    Direct(Dest),
    /// The slot a one-segment message landed in: nothing to copy.
    Slot(L::Buf),
}

impl<L: Link> Target<L> {
    /// Copies `payload` to offset `at`.
    fn write(&mut self, at: usize, payload: &[u8]) {
        match self {
            Self::Internal(buf) => buf[at..at + payload.len()].copy_from_slice(payload),
            // Already in place.
            Self::Slot(_) => {}
            // Null pointers are invalid even for empty copies.
            Self::Direct(_) if payload.is_empty() => {}
            // SAFETY: the reply fits the destination (checked at segment
            // 0), whose contract keeps it writable, and exclusively the
            // channel's, until revoked under the state lock this runs
            // under; a registered slot can't overlap it.
            Self::Direct(dest) => unsafe {
                ptr::copy_nonoverlapping(payload.as_ptr(), dest.out.ptr.add(at), payload.len());
            },
        }
    }
}

/// An unsolicited message, in the order its first segment arrived.
struct Unsolicited<L: Link> {
    id: u64,
    /// `None` while segments are missing.
    message: Option<Message<L>>,
    /// Reported by `poll`.
    announced: bool,
}

/// A message with segments missing.
struct Partial<L: Link> {
    kind: Kind,
    tag: u64,
    reply_to: u64,
    len: usize,
    /// Empty while received segments form a prefix. A gap requires an
    /// explicit record for duplicate detection and destination detachment.
    got: Vec<bool>,
    missing: usize,
    target: Target<L>,
}

impl<L: Link> Partial<L> {
    /// Whether this segment has already been written to the target.
    fn received(&self, index: usize, segments: usize) -> bool {
        if self.got.is_empty() {
            index < segments - self.missing
        } else {
            self.got[index]
        }
    }

    /// Record a new segment, expanding the prefix only on the first gap.
    fn record(&mut self, index: usize, segments: usize) {
        let prefix = segments - self.missing;
        if self.got.is_empty() && index != prefix {
            self.got.resize(segments, false);
            self.got[..prefix].fill(true);
        }
        if !self.got.is_empty() {
            self.got[index] = true;
        }
        self.missing -= 1;
    }
}

/// A message being sent.
pub struct Outgoing<'a> {
    kind: Kind,
    tag: u64,
    reply_to: u64,
    payload: &'a [u8],
    segments: usize,
    /// The next segment to post.
    next: usize,
    id: u64,
    /// Committed but not fully posted after its first call.
    streaming: bool,
}

impl Outgoing<'_> {
    /// The message id, once committed.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// Whether its first segment is posted: from then on it must be sent
    /// whole, or the channel faults.
    pub fn committed(&self) -> bool {
        self.next > 0
    }
}

/// How the two ranks sized the channel.
pub struct Sizes {
    /// Payload bytes per segment this rank receives and sends.
    pub segment: usize,
    pub peer_segment: usize,
    pub max_message: usize,
    pub peer_max_message: usize,
    pub recv_slots: u64,
    pub peer_recv_slots: u64,
    pub inbox: usize,
    pub send_slots: usize,
    pub max_outstanding: usize,
    /// Zero-copy mode: one-segment messages stay in their slots, at most
    /// this many at once (unclaimed or leased); later ones are copied.
    pub max_held: Option<usize>,
    /// The peer accepts segments shorter than its slots.
    pub peer_padding: protocol::Padding,
}

/// Storage retained until this send completes.
enum Source<L: Link> {
    /// Hold the caller's region and park the unused staging buffer.
    Region(L::Frozen, L::Buf),
    /// The provider owns the head unless it returned a frozen handle.
    /// Keep any unsent tail to reassemble the full staging slot.
    Staged(Option<L::Frozen>, Option<L::Buf>),
}

impl<L: Link> Source<L> {
    /// Recover the full staging slot, including any unsent tail.
    fn reclaim(self, returned: Option<(L::Buf, usize)>) -> Result<L::Buf> {
        let (head, tail) = match (self, returned) {
            (Self::Region(hold, parked), None) => {
                drop(hold);
                return Ok(parked);
            }
            // Send byte counts are provider-specific. Only receives use them.
            (Self::Staged(None, tail), Some((head, _))) => (head, tail),
            (Self::Staged(Some(frozen), tail), None) => {
                let head = L::try_thaw(frozen).map_err(|_| protocol("send buffer still shared"))?;
                (head, tail)
            }
            _ => return Err(protocol("unexpected send completion buffer")),
        };
        match tail {
            Some(tail) => L::unsplit(head, tail).map_err(|_| protocol("unrelated staging buffers")),
            None => Ok(head),
        }
    }
}

/// A posted send, by send slot index.
struct PostedSend<L: Link> {
    source: Source<L>,
    /// The slot's staging buffer's dirty length.
    dirty: usize,
}

/// Keep the unsent part of a registration out of the work request.
fn prefix<L: Link>(buf: L::Buf, end: usize) -> (L::Buf, Option<L::Buf>) {
    if end == buf.len() {
        (buf, None)
    } else {
        let (head, rest) = L::split(buf, end);
        (head, Some(rest))
    }
}

pub struct State<L: Link> {
    conn: Conn<L>,
    sizes: Sizes,
    /// Idle send slots, and how many leading bytes of each may be non-zero.
    idle: Vec<(usize, L::Buf, usize)>,
    /// Posted sends by slot index.
    posted: Vec<Option<PostedSend<L>>>,
    /// Receive slots holding a message (unclaimed or leased), not posted.
    held: usize,
    /// Receives this rank has posted, cumulatively.
    posted_total: u64,
    /// Inbox entries this rank has granted, cumulatively.
    inbox_total: u64,
    driver: Arc<Driver>,
    /// Segments sent and completed, unsolicited messages sent, and segments
    /// received, cumulatively.
    sent: u64,
    send_done: u64,
    unsolicited_sent: u64,
    received: u64,
    next_id: u64,
    /// First segments are posted in commit order, starting at one.
    expected_id: u64,
    outstanding: HashMap<u64, Reply<L>>,
    partial: HashMap<u64, Partial<L>>,
    inbox: VecDeque<Unsolicited<L>>,
    /// Arrivals not yet reported or claimed, keyed by message id.
    events: VecDeque<(u64, Event)>,
    pool: Vec<Vec<u8>>,
    /// Committed messages not fully posted.
    streaming: usize,
    /// Admissions stopped: the channel is closing.
    closing: bool,
    completions: Vec<Completion<L>>,
}

/// A polled completion: its tag, and for a receive the buffer and the bytes
/// received.
type Completion<L> = (u64, Option<(<L as Link>::Buf, usize)>);

impl<L: Link> State<L> {
    pub fn new(
        conn: Conn<L>,
        sizes: Sizes,
        idle: Vec<(usize, L::Buf, usize)>,
        driver: Arc<Driver>,
    ) -> Self {
        Self {
            posted: (0..sizes.send_slots).map(|_| None).collect(),
            held: 0,
            posted_total: sizes.recv_slots,
            inbox_total: u64::try_from(sizes.inbox).unwrap_or(u64::MAX),
            conn,
            sizes,
            idle,
            driver,
            sent: 0,
            send_done: 0,
            unsolicited_sent: 0,
            received: 0,
            next_id: 1,
            expected_id: 1,
            outstanding: HashMap::new(),
            partial: HashMap::new(),
            inbox: VecDeque::new(),
            events: VecDeque::new(),
            pool: Vec::new(),
            streaming: 0,
            closing: false,
            completions: Vec::with_capacity(POLL_BATCH),
        }
    }

    /// The link.
    pub fn link(&self) -> &L {
        self.conn.link()
    }

    /// Receive slots holding a message, unclaimed or leased.
    pub fn held(&self) -> usize {
        self.held
    }

    /// Receives this rank has posted, cumulatively.
    pub fn posted_total(&self) -> u64 {
        self.posted_total
    }

    /// Cumulative receive and inbox grants carried by outgoing data.
    pub fn credits(&self) -> (u64, u64) {
        (self.posted_total, self.inbox_total)
    }

    /// Segments posted, and those whose send completed.
    pub fn sends(&self) -> (u64, u64) {
        (self.sent, self.send_done)
    }

    /// The peer closed and every segment it sent arrived: nothing more
    /// will.
    pub fn closed(&self, peer: &Peer) -> bool {
        peer.drain().is_some_and(|count| self.received >= count)
    }

    /// Handles up to [`POLL_BATCH`] completions: frees sent slots, copies
    /// received segments out and re-posts their slots. Returns how many.
    pub fn progress(&mut self, peer: &Peer) -> Result<usize> {
        // Under the state lock: once the channel faulted, nothing more is
        // copied anywhere.
        self.conn.failure().check()?;
        let mut completions = mem::take(&mut self.completions);
        let result = self
            .conn
            .poll(POLL_BATCH, |tag, buf| completions.push((tag, buf)))
            .and_then(|handled| {
                completions
                    .drain(..)
                    .try_for_each(|(tag, buf)| self.complete(peer, tag, buf))
                    .map(|()| handled)
            });
        completions.clear();
        self.completions = completions;
        result
    }

    fn complete(&mut self, peer: &Peer, tag: u64, received: Option<(L::Buf, usize)>) -> Result<()> {
        if tag & SEND != 0 {
            let index =
                usize::try_from(tag & !SEND).map_err(|_| self.fault(protocol("bad send tag")))?;
            let posted = self
                .posted
                .get_mut(index)
                .and_then(Option::take)
                .ok_or_else(|| self.fault(protocol("unknown send completion")))?;
            let buf = posted
                .source
                .reclaim(received)
                .map_err(|error| self.fault(error))?;
            self.idle.push((index, buf, posted.dirty));
            self.send_done += 1;
            return Ok(());
        }
        let (buf, len) = received.ok_or_else(|| self.fault(protocol("missing receive buffer")))?;
        // Both send paths can trim the last frame to the negotiated length.
        let header = buf
            .get(..len)
            .ok_or_else(|| protocol("a segment longer than its slot"))
            .and_then(Header::decode)
            .map_err(|error| self.fault(error))?;
        let padding = if L::PAD_FINAL_FRAME {
            protocol::Padding::Padded
        } else {
            protocol::Padding::Short
        };
        if len != buf.len()
            && Some(len) != protocol::in_place_len(header.segment_len, buf.len(), padding)
        {
            return Err(self.fault(protocol("a segment of the wrong length")));
        }
        peer.grant(header.posted_total, header.inbox_total);
        self.received += 1;
        // Rejected before any copy: nothing may land after the peer's count.
        if peer.drain().is_some_and(|count| self.received > count) {
            return Err(self.fault(protocol("the peer sent beyond its closing count")));
        }
        if let Some(buf) = self.reassemble(&header, buf)? {
            self.conn.post_recv(buf, tag)?;
            self.posted_total += 1;
        }
        Ok(())
    }

    /// Releases a claimed message's body: its buffer is kept for reuse, or
    /// its slot posted again (a failure to post is the channel's fault).
    /// Returns a slot not posted because the channel faulted, to free.
    pub fn release(&mut self, body: Body<L>) -> Option<L::Buf> {
        let slot = match body {
            Body::Owned(buf) => {
                self.recycle(buf);
                return None;
            }
            Body::Slot(slot) => slot,
        };
        self.held -= 1;
        if self.conn.failure().check().is_err() {
            return Some(slot);
        }
        if self.conn.post_recv(slot, 0).is_ok() {
            self.posted_total += 1;
            // A driver serving the peer's NUDGE may wait for this.
            self.driver.released();
        }
        None
    }

    /// Records a protocol violation as the channel's fault (the connection
    /// latches transport errors itself).
    fn fault(&self, error: Error) -> Error {
        self.conn.failure().record(error)
    }

    /// Copies one segment out of its receive slot into its message,
    /// checking it against the message's first segment; delivers the
    /// message once complete. Returns the slot to post again, unless a
    /// one-segment message stays in it (zero-copy mode, with room to hold
    /// it).
    fn reassemble(&mut self, header: &Header, slot: L::Buf) -> Result<Option<L::Buf>> {
        let payload = &slot[HEADER_BYTES..][..header.segment_len];
        let segment = self.sizes.segment;
        let len = header.message_len;
        if len > self.sizes.max_message {
            return Err(self.fault(protocol("a message beyond the announced maximum")));
        }
        let segments = protocol::segments(len, segment);
        if header.index >= segments
            || payload.len() != protocol::segment_len(len, segment, header.index)
        {
            return Err(self.fault(protocol("a malformed segment")));
        }
        let id = header.message_id;
        let at = header.index * segment;
        if header.index == 0 {
            if id != self.expected_id {
                return Err(self.fault(protocol("a missing or out-of-order message id")));
            }
            self.expected_id = id.wrapping_add(1);
            let dest = self.reserve(header)?;
            if dest.is_none() && segments == 1 && self.may_hold() {
                self.held += 1;
                let target = Target::Slot(slot);
                self.deliver(header.kind, id, header.tag, header.reply_to, len, target);
                return Ok(None);
            }
            // Chosen before any byte is copied: a reply that doesn't fit its
            // destination never touches it.
            let mut target = match dest {
                Some(dest) if len <= dest.out.capacity => Target::Direct(dest),
                _ => Target::Internal(self.take_buffer(len)),
            };
            target.write(0, payload);
            if segments == 1 {
                self.deliver(header.kind, id, header.tag, header.reply_to, len, target);
            } else {
                let partial = Partial {
                    kind: header.kind,
                    tag: header.tag,
                    reply_to: header.reply_to,
                    len,
                    got: Vec::new(),
                    missing: segments - 1,
                    target,
                };
                self.partial.insert(id, partial);
            }
            return Ok(Some(slot));
        }
        let Some(partial) = self.partial.get_mut(&id).filter(|partial| {
            partial.kind == header.kind
                && partial.tag == header.tag
                && partial.reply_to == header.reply_to
                && partial.len == len
                && !partial.received(header.index, segments)
        }) else {
            return Err(self.fault(protocol("a segment that matches no message in progress")));
        };
        partial.target.write(at, payload);
        partial.record(header.index, segments);
        if partial.missing == 0
            && let Some(partial) = self.partial.remove(&id)
        {
            self.deliver(
                partial.kind,
                id,
                partial.tag,
                partial.reply_to,
                partial.len,
                partial.target,
            );
        }
        Ok(Some(slot))
    }

    /// Whether a one-segment message may stay in its slot: zero-copy mode,
    /// with fewer slots held than allowed.
    fn may_hold(&self) -> bool {
        self.sizes.max_held.is_some_and(|max| self.held < max)
    }

    /// Binds a new message's reservation: an inbox entry, or its request's
    /// ticket (once), returning the reply's destination.
    fn reserve(&mut self, header: &Header) -> Result<Option<Dest>> {
        if header.kind == Kind::Reply {
            return match self.outstanding.get_mut(&header.reply_to) {
                Some(reply @ Reply::Awaiting(_)) => {
                    let Reply::Awaiting(dest) =
                        mem::replace(reply, Reply::Bound(header.message_id))
                    else {
                        return Ok(None);
                    };
                    Ok(dest)
                }
                _ => Err(self.fault(protocol("a reply to no awaiting request"))),
            };
        }
        if self.inbox.len() >= self.sizes.inbox {
            return Err(self.fault(protocol("the peer overran the inbox")));
        }
        self.inbox.push_back(Unsolicited {
            id: header.message_id,
            message: None,
            announced: false,
        });
        Ok(None)
    }

    fn deliver(
        &mut self,
        kind: Kind,
        id: u64,
        tag: u64,
        reply_to: u64,
        len: usize,
        target: Target<L>,
    ) {
        let message = |body| Message {
            kind,
            id,
            tag,
            len,
            body,
        };
        let body = match (kind, target) {
            (Kind::Reply, target) => {
                let reply = match target {
                    Target::Internal(buf) => Reply::Ready(message(Body::Owned(buf))),
                    Target::Slot(buf) => Reply::Ready(message(Body::Slot(buf))),
                    Target::Direct(dest) => Reply::Delivered { id, tag, len, dest },
                };
                self.outstanding.insert(reply_to, reply);
                let ticket = Ticket(reply_to);
                self.events
                    .push_back((id, Event::Reply { ticket, tag, len }));
                return;
            }
            (_, Target::Internal(buf)) => Body::Owned(buf),
            (_, Target::Slot(buf)) => Body::Slot(buf),
            // Only replies have destinations.
            (_, Target::Direct(_)) => return,
        };
        let message = message(body);
        if let Some(entry) = self.inbox.iter_mut().find(|entry| entry.id == id) {
            entry.message = Some(message);
        }
        // Reported in arrival order: a complete message waits behind an
        // earlier partial one.
        for entry in &mut self.inbox {
            let Some(message) = &entry.message else {
                break;
            };
            if !entry.announced {
                entry.announced = true;
                let event = Event::Incoming {
                    tag: message.tag,
                    len: message.len,
                };
                self.events.push_back((entry.id, event));
            }
        }
    }

    /// A buffer of at least `len` initialized bytes, reused if one is kept.
    fn take_buffer(&mut self, len: usize) -> Vec<u8> {
        let at = self
            .pool
            .iter()
            .position(|buf| buf.len() >= len)
            .or_else(|| self.pool.len().checked_sub(1));
        let mut buf = at.map_or_default(|at| self.pool.swap_remove(at));
        if buf.len() < len {
            buf.resize(len, 0);
        }
        buf
    }

    fn recycle(&mut self, buf: Vec<u8>) {
        let keep = self.sizes.inbox + self.sizes.max_outstanding;
        if buf.capacity() <= KEEP_BUFFER && self.pool.len() < keep {
            self.pool.push(buf);
        }
    }

    /// A message to send, not yet committed.
    pub fn outgoing<'a>(
        &self,
        kind: Kind,
        tag: u64,
        reply_to: u64,
        payload: &'a [u8],
    ) -> Outgoing<'a> {
        Outgoing {
            kind,
            tag,
            reply_to,
            payload,
            segments: protocol::segments(payload.len(), self.sizes.peer_segment),
            next: 0,
            id: 0,
            streaming: false,
        }
    }

    /// Commits `message` and posts its first segments: all of them when
    /// `whole`, else as many as credit allows; returns whether all are
    /// posted. Before the first post (the commit point) it fails with
    /// [`Error::WouldBlock`] or a passed deadline, having reserved and
    /// posted nothing; afterwards any failure is the channel's fault.
    pub fn start(
        &mut self,
        peer: &Peer,
        message: &mut Outgoing<'_>,
        whole: bool,
        deadline: Option<Instant>,
        dest: Option<Dest>,
        committed_id: Option<&Cell<Option<u64>>>,
    ) -> Result<bool> {
        self.admit(peer, message.payload.len())?;
        let window = usize::try_from(self.sizes.peer_recv_slots)
            .unwrap_or(usize::MAX)
            .min(self.sizes.send_slots);
        if whole && message.segments > window {
            return Err(Error::InvalidArgument(format!(
                "a {}-segment message can't be posted at once (at most {window}): wait for it to be sent",
                message.segments
            )));
        }
        self.room(peer, message.kind)?;
        let need = if whole { message.segments } else { 1 };
        if !self.has_credit(peer, need) || self.idle.len() < need {
            return Err(Error::WouldBlock);
        }
        let Some((index, mut buf, dirty)) = self.idle.pop() else {
            return Err(Error::WouldBlock);
        };
        message.id = self.next_id;
        let end = self.stage(&mut buf, dirty, message, 0);
        // Staging a large segment takes time: never post after the
        // deadline. The slot goes back unused (its tail is now clean).
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            self.idle.push((index, buf, end));
            return Err(Error::TimedOut(DEADLINE_PASSED.into()));
        }
        self.post_staged(index, buf, end)?;
        self.commit(message.kind, message.id, dest, committed_id);
        message.next = 1;
        let done = self.pump(peer, message, deadline)?;
        if !done {
            message.streaming = true;
            self.streaming += 1;
        }
        Ok(done)
    }

    /// Fails unless a new `len`-byte message may be sent at all: the channel
    /// is open and the peer takes that size.
    fn admit(&self, peer: &Peer, len: usize) -> Result<()> {
        if self.closing || peer.drain().is_some() {
            return Err(Error::Closed("the channel is closing".into()));
        }
        if len > self.sizes.peer_max_message {
            return Err(Error::InvalidArgument(format!(
                "a {len}-byte message exceeds the peer's {}-byte limit",
                self.sizes.peer_max_message
            )));
        }
        Ok(())
    }

    /// Fails with [`Error::WouldBlock`] unless a message of `kind` has room:
    /// an outstanding request, or an entry in the peer's inbox.
    fn room(&self, peer: &Peer, kind: Kind) -> Result<()> {
        let unsolicited = kind != Kind::Reply;
        if (kind == Kind::Request && self.outstanding.len() >= self.sizes.max_outstanding)
            || (unsolicited && self.unsolicited_sent >= peer.inbox.load(Ordering::Acquire))
        {
            return Err(Error::WouldBlock);
        }
        Ok(())
    }

    /// Records message `id` as committed (its first segment posted), before
    /// anything else can fail.
    fn commit(
        &mut self,
        kind: Kind,
        id: u64,
        dest: Option<Dest>,
        committed_id: Option<&Cell<Option<u64>>>,
    ) {
        if let Some(cell) = committed_id {
            cell.set(Some(id));
        }
        self.next_id += 1;
        if kind != Kind::Reply {
            self.unsolicited_sent += 1;
        }
        if kind == Kind::Request {
            self.outstanding.insert(id, Reply::Awaiting(dest));
        }
    }

    /// Sends a one-segment message of `len` bytes straight from the
    /// caller's buffer in `region`: [`HEADER_BYTES`] for the header, which
    /// this writes, then the payload, then room to pad the send to span the
    /// peer's slot frames (zeroed here). Returns the message id once posted,
    /// never after `deadline`.
    ///
    /// The buffer stays in `region` on every failure before posting:
    /// [`Error::WouldBlock`] without credit, a send slot or room for the
    /// message, or a passed deadline. Once posted, or if posting fails (the
    /// channel's fault), `sent` holds it, frozen, and any unsent tail.
    pub fn send_region(
        &mut self,
        peer: &Peer,
        (kind, tag, reply_to): (Kind, u64, u64),
        region: &mut Option<L::Buf>,
        len: usize,
        sent: &mut Option<(L::Frozen, Option<L::Buf>)>,
        deadline: Option<Instant>,
    ) -> Result<u64> {
        let Some(buf) = region.as_ref() else {
            return Err(Error::InvalidArgument("no buffer to send".into()));
        };
        self.admit(peer, len)?;
        let slot = self.sizes.peer_segment + HEADER_BYTES;
        let Some(end) = protocol::in_place_len(len, slot, self.sizes.peer_padding) else {
            return Err(Error::InvalidArgument(format!(
                "a {len}-byte message takes more than one of the peer's {slot}-byte slots"
            )));
        };
        if buf.len() < end {
            return Err(Error::InvalidArgument(format!(
                "sending {len} bytes from a region needs a {end}-byte buffer: the header, the payload, and padding to span the peer's slot frames"
            )));
        }
        if !self.conn.link().can_post(buf) {
            return Err(Error::InvalidArgument(
                "the buffer isn't registered with this channel's link".into(),
            ));
        }
        self.room(peer, kind)?;
        if !self.has_credit(peer, 1) || self.idle.is_empty() {
            return Err(Error::WouldBlock);
        }
        let (Some((index, staging, dirty)), Some(mut buf)) = (self.idle.pop(), region.take())
        else {
            return Err(Error::InvalidArgument("no buffer to send".into()));
        };
        let id = self.next_id;
        Header {
            kind,
            segment_len: len,
            index: 0,
            message_id: id,
            reply_to,
            tag,
            posted_total: self.posted_total,
            inbox_total: self.inbox_total,
            message_len: len,
        }
        .encode(&mut buf);
        buf[HEADER_BYTES + len..end].fill(0);
        // Zeroing a large padding takes time: never post after the deadline.
        if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
            *region = Some(buf);
            self.idle.push((index, staging, dirty));
            return Err(Error::TimedOut(DEADLINE_PASSED.into()));
        }
        let (head, rest) = prefix::<L>(buf, end);
        let frozen = L::freeze(head);
        let posted = self.conn.post_send(&frozen, SEND | index as u64);
        *sent = Some((frozen.clone(), rest));
        if let Err(error) = posted {
            // Not posted (the link keeps no clone): the slot is idle again,
            // and the buffer can be reclaimed at once.
            self.idle.push((index, staging, dirty));
            return Err(error);
        }
        self.posted[index] = Some(PostedSend {
            source: Source::Region(frozen, staging),
            dirty,
        });
        self.carried();
        self.commit(kind, id, None, None);
        Ok(id)
    }

    /// Posts more of a committed message, as credit and send slots allow,
    /// never after `deadline`; returns whether all of it is posted.
    pub fn pump(
        &mut self,
        peer: &Peer,
        message: &mut Outgoing<'_>,
        deadline: Option<Instant>,
    ) -> Result<bool> {
        while message.next < message.segments {
            if !self.has_credit(peer, 1) {
                return Ok(false);
            }
            let Some((index, mut buf, dirty)) = self.idle.pop() else {
                return Ok(false);
            };
            let end = self.stage(&mut buf, dirty, message, message.next);
            if deadline.is_some_and(|deadline| Instant::now() >= deadline) {
                // The message can't be completed in time: the caller faults
                // the channel.
                self.idle.push((index, buf, end));
                return Err(Error::TimedOut(DEADLINE_PASSED.into()));
            }
            self.post_staged(index, buf, end)?;
            message.next += 1;
        }
        if message.streaming {
            message.streaming = false;
            self.streaming -= 1;
        }
        Ok(true)
    }

    /// Whether the peer has `need` receives posted beyond those already
    /// used; if not, asks the driver to NUDGE the peer.
    fn has_credit(&self, peer: &Peer, need: usize) -> bool {
        let posted = peer.posted.load(Ordering::Acquire);
        let need = u64::try_from(need).unwrap_or(u64::MAX);
        if posted.saturating_sub(self.sent) >= need {
            return true;
        }
        self.driver.short_of_credit(posted);
        false
    }

    /// Writes segment `index` of `message` into `buf`; returns its end.
    fn stage(&self, buf: &mut [u8], dirty: usize, message: &Outgoing<'_>, index: usize) -> usize {
        let segment = self.sizes.peer_segment;
        let len = protocol::segment_len(message.payload.len(), segment, index);
        let from = index * segment;
        Header {
            kind: message.kind,
            segment_len: len,
            index,
            message_id: message.id,
            reply_to: message.reply_to,
            tag: message.tag,
            posted_total: self.posted_total,
            inbox_total: self.inbox_total,
            message_len: message.payload.len(),
        }
        .encode(buf);
        let end = HEADER_BYTES + len;
        buf[HEADER_BYTES..end].copy_from_slice(&message.payload[from..from + len]);
        if dirty > end {
            buf[end..dirty].fill(0);
        }
        end
    }

    fn post_staged(&mut self, index: usize, buf: L::Buf, end: usize) -> Result<()> {
        let len = protocol::in_place_len(end - HEADER_BYTES, buf.len(), self.sizes.peer_padding)
            .ok_or_else(|| self.fault(protocol("staged segment exceeds its slot")))?;
        let (head, tail) = prefix::<L>(buf, len);
        let frozen = self
            .conn
            .post_send_single(SEND | index as u64, || Ok(head))?;
        self.posted[index] = Some(PostedSend {
            source: Source::Staged(frozen, tail),
            dirty: end,
        });
        self.carried();
        Ok(())
    }

    /// A segment was posted: its header carried the current totals.
    fn carried(&mut self) {
        self.driver.carried(self.credits());
        self.sent += 1;
    }

    /// Claims `ticket`'s reply into `out`. `owner`: the claim is
    /// `exchange`'s, of a reply delivered into its own `out`.
    pub fn claim_reply(
        &mut self,
        peer: &Peer,
        ticket: Ticket,
        out: Out,
        owner: bool,
    ) -> Result<Received> {
        let received = match self.outstanding.get(&ticket.0) {
            Some(Reply::Ready(message)) => (copy_out(message, out)?, message.id),
            Some(&Reply::Delivered { id, tag, len, dest }) => {
                // Already in place for the destination's owner; anyone
                // else gets a copy.
                let direct = owner || (dest.explicit && out.capacity == 0);
                if !direct {
                    if len > out.capacity {
                        // Kept for a retry, but no longer in the
                        // destination, which this claim releases.
                        self.revoke(ticket.0);
                        return Err(Error::Truncated { needed: len });
                    }
                    if len > 0 {
                        // SAFETY: the destination holds the whole reply and
                        // is still the channel's (not revoked); `out` holds
                        // `capacity >= len` writable bytes. The copy allows
                        // overlap.
                        unsafe { ptr::copy(dest.out.ptr, out.ptr, len) };
                    }
                }
                (Received { tag, len }, id)
            }
            _ => return Err(self.unanswered(peer, ticket)),
        };
        self.forget_event(received.1);
        if let Some(Reply::Ready(message)) = self.outstanding.remove(&ticket.0) {
            drop(self.release(message.body));
        }
        Ok(received.0)
    }

    /// Takes `ticket`'s whole reply, wherever it is, for a lease: in its
    /// destination, it is copied out and the destination released.
    pub fn take_reply(&mut self, peer: &Peer, ticket: Ticket) -> Result<Message<L>> {
        match self.outstanding.get(&ticket.0) {
            // Copied out of its destination, which this claim releases.
            Some(Reply::Delivered { .. }) => {
                self.revoke(ticket.0);
                // Revoking on a faulted channel forgets the reply.
                self.conn.failure().check()?;
                self.take_reply(peer, ticket)
            }
            Some(Reply::Ready(_)) => match self.outstanding.remove(&ticket.0) {
                Some(Reply::Ready(message)) => {
                    self.forget_event(message.id);
                    Ok(message)
                }
                _ => Err(Error::WouldBlock),
            },
            _ => Err(self.unanswered(peer, ticket)),
        }
    }

    /// Why `ticket` has no whole reply to claim: it is unknown, the peer
    /// closed before replying (what arrived is dropped, unread, under this
    /// lock), or the reply is still on its way.
    fn unanswered(&mut self, peer: &Peer, ticket: Ticket) -> Error {
        if !self.outstanding.contains_key(&ticket.0) {
            return Error::InvalidArgument(format!("unknown ticket {}", ticket.0));
        }
        if self.closed(peer) {
            self.forget(ticket.0);
            return Error::Closed("the peer closed the channel before replying".into());
        }
        Error::WouldBlock
    }

    /// Stops writing to `ticket`'s destination: whatever of the reply
    /// arrived moves to the channel's own buffer, so the reply can still be
    /// claimed. Fails for an unknown ticket.
    pub fn detach(&mut self, ticket: Ticket) -> Result<()> {
        if !self.outstanding.contains_key(&ticket.0) {
            return Err(Error::InvalidArgument(format!(
                "unknown ticket {}",
                ticket.0
            )));
        }
        self.revoke(ticket.0);
        Ok(())
    }

    /// Drops `ticket` and any partial reply without reading its
    /// destination. A partial reply left once the peer closed is the
    /// peer's protocol fault.
    pub fn forget(&mut self, ticket: u64) {
        if let Some(Reply::Bound(id)) = self.outstanding.remove(&ticket)
            && self.partial.remove(&id).is_some()
        {
            self.fault(protocol("the peer closed with a message partly sent"));
        }
    }

    /// As [`detach`](Self::detach), for any ticket (unknown ones are
    /// ignored). On a faulted channel the destination is forgotten without
    /// being read, along with the reply: nothing can be claimed anyway, and
    /// the destination's memory may already be gone (an unwinding caller).
    pub fn revoke(&mut self, ticket: u64) {
        if self.conn.failure().check().is_err() {
            self.forget(ticket);
            return;
        }
        let segment = self.sizes.segment;
        match self.outstanding.get_mut(&ticket) {
            Some(Reply::Awaiting(dest)) => *dest = None,
            Some(&mut Reply::Bound(id)) => {
                let Some(mut partial) = self.partial.remove(&id) else {
                    return;
                };
                if let Target::Direct(dest) = partial.target {
                    let mut buf = self.take_buffer(partial.len);
                    // Only what arrived: the rest of the destination may
                    // never have been written.
                    let segments = protocol::segments(partial.len, segment);
                    for index in (0..segments).filter(|&i| partial.received(i, segments)) {
                        let at = index * segment;
                        let n = protocol::segment_len(partial.len, segment, index);
                        if n > 0 {
                            // SAFETY: these bytes were written by this
                            // channel and the destination is still its own;
                            // `buf` holds `len` bytes.
                            unsafe {
                                ptr::copy_nonoverlapping(
                                    dest.out.ptr.add(at),
                                    buf[at..].as_mut_ptr(),
                                    n,
                                );
                            };
                        }
                    }
                    partial.target = Target::Internal(buf);
                }
                self.partial.insert(id, partial);
            }
            Some(&mut Reply::Delivered { id, tag, len, dest }) => {
                let mut buf = self.take_buffer(len);
                if len > 0 {
                    // SAFETY: the destination holds the whole reply and is
                    // still the channel's; `buf` holds `len` bytes.
                    unsafe { ptr::copy_nonoverlapping(dest.out.ptr, buf.as_mut_ptr(), len) };
                }
                let message = Message {
                    kind: Kind::Reply,
                    id,
                    tag,
                    len,
                    body: Body::Owned(buf),
                };
                self.outstanding.insert(ticket, Reply::Ready(message));
            }
            _ => {}
        }
    }

    pub fn claim_incoming(&mut self, peer: &Peer, out: Out) -> Result<Incoming> {
        let Received { tag, len } = copy_out(self.next_incoming(peer)?, out)?;
        let (message, request) = self.take_incoming(peer)?;
        drop(self.release(message.body));
        Ok(Incoming { tag, len, request })
    }

    /// The next whole unsolicited message, left queued.
    fn next_incoming(&self, peer: &Peer) -> Result<&Message<L>> {
        match self.inbox.front() {
            Some(Unsolicited {
                message: Some(message),
                ..
            }) => Ok(message),
            None if self.closed(peer) => Err(Error::Closed("the peer closed the channel".into())),
            _ => Err(Error::WouldBlock),
        }
    }

    /// Takes the next whole unsolicited message, freeing its inbox entry,
    /// with the request it is, if it is one.
    pub fn take_incoming(&mut self, peer: &Peer) -> Result<(Message<L>, Option<RequestId>)> {
        self.next_incoming(peer)?;
        let Some(Unsolicited {
            id,
            message: Some(message),
            ..
        }) = self.inbox.pop_front()
        else {
            return Err(Error::WouldBlock);
        };
        self.forget_event(id);
        // The entry is free again.
        self.inbox_total += 1;
        let request = (message.kind == Kind::Request).then_some(RequestId(id));
        Ok((message, request))
    }

    /// Hands out up to `max` unreported events.
    pub fn take_events(
        &mut self,
        peer: &Peer,
        events: &mut Vec<Event>,
        max: usize,
    ) -> Result<usize> {
        if self.events.is_empty() && self.closed(peer) {
            return Err(Error::Closed("the peer closed the channel".into()));
        }
        let n = self.events.len().min(max);
        events.extend(self.events.drain(..n).map(|(_, event)| event));
        Ok(n)
    }

    /// Drops message `id`'s pending event: a claimed message is no longer
    /// news for `poll`.
    fn forget_event(&mut self, id: u64) {
        if let Some(at) = self.events.iter().position(|&(event, _)| event == id) {
            self.events.remove(at);
        }
    }

    /// Report consumed credits when waiting, so an exhausted peer gets
    /// an immediate grant even below the usual batch threshold.
    /// Returns whether the driver needs to send a grant now.
    pub fn owe(&self, waiting: bool) -> bool {
        let halves = (
            self.sizes.recv_slots.div_ceil(2),
            u64::try_from(self.sizes.inbox.div_ceil(2)).unwrap_or(1),
        );
        let consumed = waiting.then(|| {
            let free = self.sizes.inbox - self.inbox.len();
            (self.received, self.inbox_total - free as u64)
        });
        self.driver.owe(self.credits(), consumed, halves)
    }

    /// Whether `ticket` is outstanding with its reply not complete.
    pub fn awaiting(&self, ticket: Ticket) -> bool {
        matches!(
            self.outstanding.get(&ticket.0),
            Some(Reply::Awaiting(_) | Reply::Bound(_))
        )
    }

    /// One step of the closing drain: stops admissions. Returns the segment
    /// total to announce, once nothing committed is unposted (and if not
    /// `announced` yet), and whether every segment the peer announced has
    /// arrived, with no message left partial.
    pub fn drain_step(&mut self, peer: &Peer, announced: bool) -> Result<(Option<u64>, bool)> {
        self.closing = true;
        let announce = (!announced && self.streaming == 0).then_some(self.sent);
        let Some(count) = peer.drain() else {
            return Ok((announce, false));
        };
        if self.received > count {
            return Err(self.fault(protocol("the peer sent beyond its closing count")));
        }
        if self.received < count {
            return Ok((announce, false));
        }
        if !self.partial.is_empty() {
            return Err(self.fault(protocol("the peer closed with a message partly sent")));
        }
        Ok((announce, true))
    }
}

fn protocol(what: &str) -> Error {
    Error::Protocol(format!("channel: {what}"))
}

/// Where a claimed message is copied: `capacity` writable bytes at `ptr`,
/// possibly uninitialized, exclusively the call's while it runs. As a
/// reply's destination, exclusively the channel's until revoked.
#[derive(Clone, Copy)]
pub struct Out {
    ptr: *mut u8,
    capacity: usize,
}

// SAFETY: an `Out` is a capability over memory its creator promised to the
// channel (for a call, or as a destination until revoked); the channel uses
// it from one thread at a time, under its state lock.
unsafe impl Send for Out {}

impl Out {
    pub fn of(buf: &mut [u8]) -> Self {
        Self {
            ptr: buf.as_mut_ptr(),
            capacity: buf.len(),
        }
    }

    /// # Safety
    ///
    /// `ptr` is valid for writes of `capacity` bytes, and nothing else
    /// accesses them, while the `Out` is used.
    pub unsafe fn raw(ptr: *mut u8, capacity: usize) -> Self {
        Self { ptr, capacity }
    }
}

/// Copies `message`'s payload into `out`, or fails with
/// [`Error::Truncated`].
fn copy_out<L: Link>(message: &Message<L>, out: Out) -> Result<Received> {
    let len = message.len;
    if len > out.capacity {
        return Err(Error::Truncated { needed: len });
    }
    // SAFETY: `out` holds `capacity >= len` writable bytes (its invariant),
    // which can't overlap the channel's own copy of the payload, nor a slot
    // the channel owns.
    unsafe { ptr::copy_nonoverlapping(message.body.payload(len).as_ptr(), out.ptr, len) };
    Ok(Received {
        tag: message.tag,
        len,
    })
}

#[cfg(test)]
mod tests {
    #[cfg(jaccl_bench_alloc)]
    use allocation_counter as allocations;

    use super::super::protocol::Hello;
    use super::*;
    use crate::cancel::Failure;
    use crate::fake::{Fabric, FakeLink, TestMemory};
    use crate::link::Backend as _;
    use crate::wire::FRAME_SIZE;

    const SEGMENT: usize = FRAME_SIZE - HEADER_BYTES;

    /// A state over an unconnected fake link: reassembly never touches it.
    fn state() -> (State<FakeLink>, Peer) {
        let link = Arc::new(Fabric::default()).backend().open("x").unwrap();
        let conn = Conn::new(link, Arc::new(Failure::default()));
        let sizes = Sizes {
            segment: SEGMENT,
            peer_segment: SEGMENT,
            max_message: 16 * SEGMENT,
            peer_max_message: 16 * SEGMENT,
            recv_slots: 8,
            peer_recv_slots: 8,
            inbox: 4,
            send_slots: 4,
            max_outstanding: 4,
            max_held: None,
            peer_padding: protocol::Padding::Short,
        };
        let state = State::new(conn, sizes, Vec::new(), Arc::new(Driver::new((8, 4))));
        let peer = Peer::new(&Hello {
            slot_bytes: FRAME_SIZE,
            max_message: 16 * SEGMENT,
            recv_slots: 8,
            inbox: 4,
            flags: 0,
        });
        (state, peer)
    }

    fn header(kind: Kind, id: u64, reply_to: u64, len: usize, index: usize) -> Header {
        Header {
            kind,
            segment_len: protocol::segment_len(len, SEGMENT, index),
            index,
            message_id: id,
            reply_to,
            tag: 0,
            posted_total: 0,
            inbox_total: 0,
            message_len: len,
        }
    }

    /// Feeds one segment of an all-`seed` message, in a receive slot.
    fn feed(state: &mut State<FakeLink>, header: &Header, seed: u8) -> Result<()> {
        state.received += 1;
        let mut slot = FakeLink::alloc(&[state.conn.link()], FRAME_SIZE)?;
        slot[HEADER_BYTES..][..header.segment_len].fill(seed);
        state.reassemble(header, slot).map(drop)
    }

    fn faults(state: &mut State<FakeLink>, header: &Header) {
        std::assert_matches!(feed(state, header, 0), Err(Error::Protocol(_)));
        std::assert_matches!(state.conn.failure().check(), Err(Error::Failed(_)));
    }

    #[test]
    fn a_segment_shorter_than_its_slot_faults() {
        let (mut state, peer) = state();
        let mut buf = FakeLink::alloc(&[state.conn.link()], FRAME_SIZE).unwrap();
        header(Kind::OneWay, 1, 0, 1, 0).encode(&mut buf);
        let result = state.complete(&peer, 0, Some((buf, FRAME_SIZE - 1)));
        std::assert_matches!(result, Err(Error::Protocol(_)));
        std::assert_matches!(state.conn.failure().check(), Err(Error::Failed(_)));
    }

    #[test]
    fn a_repeated_segment_faults() {
        let part = |i| header(Kind::OneWay, 1, 0, 5 * SEGMENT, i);
        for (next, duplicate) in [(2, 1), (3, 1), (3, 3)] {
            let (mut state, _) = state();
            for i in [0, 1, next] {
                feed(&mut state, &part(i), 1).unwrap();
            }
            faults(&mut state, &part(duplicate));
        }
    }

    /// Exclude slot allocation and warm up the inbox and buffer pool.
    #[cfg(jaccl_bench_alloc)]
    #[test]
    fn ordered_reassembly_reuses_storage() {
        let (mut state, peer) = state();
        let len = 3 * SEGMENT + 1;
        let mut out = vec![0; len];
        let mut slot = Some(FakeLink::alloc(&[state.conn.link()], FRAME_SIZE).unwrap());
        let mut receive = |id| {
            for index in 0..4 {
                let part = header(Kind::OneWay, id, 0, len, index);
                state.received += 1;
                slot = state.reassemble(&part, slot.take().unwrap()).unwrap();
            }
            state.claim_incoming(&peer, Out::of(&mut out)).unwrap();
        };
        receive(1);
        let counts = allocations::measure(|| receive(2));
        assert_eq!(counts.count_total, 0);
    }

    #[test]
    fn a_wrong_segment_length_faults() {
        let (mut state, _) = state();
        let mut short = header(Kind::OneWay, 1, 0, 2 * SEGMENT, 0);
        short.segment_len -= 1;
        faults(&mut state, &short);
    }

    #[test]
    fn an_index_beyond_the_message_faults() {
        let (mut state, _) = state();
        faults(&mut state, &header(Kind::OneWay, 1, 0, SEGMENT, 1));
    }

    #[test]
    fn a_mismatched_segment_faults() {
        let (mut state, _) = state();
        feed(&mut state, &header(Kind::OneWay, 1, 0, 2 * SEGMENT, 0), 1).unwrap();
        let mut other = header(Kind::OneWay, 1, 0, 2 * SEGMENT, 1);
        other.tag = 9;
        faults(&mut state, &other);
    }

    #[test]
    fn a_segment_of_no_message_faults() {
        let (mut state, _) = state();
        faults(&mut state, &header(Kind::OneWay, 1, 0, 2 * SEGMENT, 1));
    }

    #[test]
    fn a_reused_id_faults() {
        let (mut state, _) = state();
        feed(&mut state, &header(Kind::OneWay, 1, 0, 1, 0), 1).unwrap();
        faults(&mut state, &header(Kind::OneWay, 1, 0, 1, 0));
    }

    /// Gaps are invalid both at the first post and after an intact message.
    #[test]
    fn a_missing_message_id_faults() {
        for missing in 1..=2 {
            let (mut state, _) = state();
            for id in 1..missing {
                feed(&mut state, &header(Kind::OneWay, id, 0, 1, 0), 1).unwrap();
            }
            faults(&mut state, &header(Kind::OneWay, missing + 1, 0, 1, 0));
        }
    }

    #[test]
    fn an_oversized_message_faults() {
        let (mut state, _) = state();
        faults(&mut state, &header(Kind::OneWay, 1, 0, 16 * SEGMENT + 1, 0));
    }

    #[test]
    fn a_ticket_binds_one_reply() {
        let (mut state, _) = state();
        state.outstanding.insert(5, Reply::Awaiting(None));
        feed(&mut state, &header(Kind::Reply, 1, 5, 2 * SEGMENT, 0), 1).unwrap();
        faults(&mut state, &header(Kind::Reply, 2, 5, 2 * SEGMENT, 0));
    }

    #[test]
    fn a_reply_to_no_request_faults() {
        let (mut state, _) = state();
        faults(&mut state, &header(Kind::Reply, 1, 5, 1, 0));
    }

    /// A request awaiting a reply of `len` bytes into `dest`.
    fn awaiting_into(state: &mut State<FakeLink>, dest: &mut [u8], explicit: bool) {
        let out = Out::of(dest);
        state
            .outstanding
            .insert(5, Reply::Awaiting(Some(Dest { out, explicit })));
    }

    /// Detach before the first gap and finish in internal storage.
    #[test]
    fn detaching_an_ordered_prefix_keeps_later_segments_claimable() {
        let (mut state, peer) = state();
        let len = 3 * SEGMENT + 1;
        let mut dest = vec![0; len];
        awaiting_into(&mut state, &mut dest, true);
        let part = |i| header(Kind::Reply, 1, 5, len, i);
        for i in 0..2 {
            feed(&mut state, &part(i), 1).unwrap();
        }
        assert_eq!(state.partial[&1].got.capacity(), 0);
        state.detach(Ticket(5)).unwrap();
        dest.fill(0);
        for i in [3, 2] {
            feed(&mut state, &part(i), 2).unwrap();
        }
        let mut out = vec![0; len];
        state
            .claim_reply(&peer, Ticket(5), Out::of(&mut out), false)
            .unwrap();
        assert!(out[..2 * SEGMENT].iter().all(|&b| b == 1));
        assert!(out[2 * SEGMENT..].iter().all(|&b| b == 2));
        assert!(dest.iter().all(|&b| b == 0));
    }

    #[test]
    fn detaching_a_partial_reply_copies_only_what_arrived() {
        let (mut state, peer) = state();
        let mut dest = vec![0xEE_u8; 4 * SEGMENT];
        awaiting_into(&mut state, &mut dest, true);
        let len = 4 * SEGMENT;
        feed(&mut state, &header(Kind::Reply, 1, 5, len, 0), 1).unwrap();
        feed(&mut state, &header(Kind::Reply, 1, 5, len, 2), 3).unwrap();
        state.detach(Ticket(5)).unwrap();
        feed(&mut state, &header(Kind::Reply, 1, 5, len, 1), 2).unwrap();
        feed(&mut state, &header(Kind::Reply, 1, 5, len, 3), 4).unwrap();
        let mut buf = vec![0; len];
        state
            .claim_reply(&peer, Ticket(5), Out::of(&mut buf), false)
            .unwrap();
        let expected: Vec<u8> = (1..=4).flat_map(|seed| vec![seed; SEGMENT]).collect();
        assert_eq!(buf, expected);
        // Only segments 0 and 2 ever reached the destination.
        assert!(dest[SEGMENT..2 * SEGMENT].iter().all(|&b| b == 0xEE));
        assert!(dest[3 * SEGMENT..].iter().all(|&b| b == 0xEE));
    }

    #[test]
    fn detaching_a_delivered_reply_keeps_it() {
        let (mut state, peer) = state();
        let mut dest = vec![0_u8; SEGMENT];
        awaiting_into(&mut state, &mut dest, true);
        feed(&mut state, &header(Kind::Reply, 1, 5, 10, 0), 9).unwrap();
        state.detach(Ticket(5)).unwrap();
        dest.fill(0);
        let mut buf = [0; 10];
        state
            .claim_reply(&peer, Ticket(5), Out::of(&mut buf), false)
            .unwrap();
        assert_eq!(buf, [9; 10]);
    }

    #[test]
    fn an_empty_claim_takes_an_explicit_destination_without_a_copy() {
        let (mut state, peer) = state();
        let mut dest = vec![0_u8; SEGMENT];
        awaiting_into(&mut state, &mut dest, true);
        feed(&mut state, &header(Kind::Reply, 1, 5, 0, 0), 0).unwrap();
        let received = state
            .claim_reply(&peer, Ticket(5), Out::of(&mut []), false)
            .unwrap();
        assert_eq!(received.len, 0);
    }

    #[test]
    fn an_empty_probe_of_an_exchange_reply_is_truncated_and_kept() {
        let (mut state, peer) = state();
        let mut dest = vec![0_u8; SEGMENT];
        awaiting_into(&mut state, &mut dest, false);
        feed(&mut state, &header(Kind::Reply, 1, 5, 10, 0), 9).unwrap();
        std::assert_matches!(
            state.claim_reply(&peer, Ticket(5), Out::of(&mut []), false),
            Err(Error::Truncated { needed: 10 })
        );
        // Moved out of the destination: the probe released it.
        dest.fill(0);
        let mut buf = [0; 10];
        state
            .claim_reply(&peer, Ticket(5), Out::of(&mut buf), false)
            .unwrap();
        assert_eq!(buf, [9; 10]);
    }

    #[test]
    fn revoking_on_a_faulted_channel_forgets_without_reading() {
        let (mut state, _) = state();
        let mut dest = vec![0_u8; 2 * SEGMENT];
        awaiting_into(&mut state, &mut dest, true);
        feed(&mut state, &header(Kind::Reply, 1, 5, 2 * SEGMENT, 0), 1).unwrap();
        state.conn.failure().abort("test");
        // The destination may already be gone: nothing reads it.
        drop(dest);
        state.revoke(5);
        assert!(state.outstanding.is_empty() && state.partial.is_empty());
    }

    #[test]
    fn closed_forgets_a_partial_reply_unread() {
        let (mut state, peer) = state();
        let mut dest = vec![0xEE_u8; 2 * SEGMENT];
        awaiting_into(&mut state, &mut dest, true);
        feed(&mut state, &header(Kind::Reply, 1, 5, 2 * SEGMENT, 0), 1).unwrap();
        peer.drain.store(1, Ordering::Release);
        std::assert_matches!(
            state.claim_reply(&peer, Ticket(5), Out::of(&mut []), false),
            Err(Error::Closed(_))
        );
        state.forget(5);
        assert!(state.outstanding.is_empty() && state.partial.is_empty());
        // The abandoned message is still the peer's protocol fault.
        std::assert_matches!(state.conn.failure().check(), Err(Error::Failed(_)));
    }

    #[test]
    fn segments_beyond_the_peer_s_count_fault_before_any_copy() {
        let (mut state, peer) = state();
        let mut buf = FakeLink::alloc(&[state.conn.link()], FRAME_SIZE).unwrap();
        header(Kind::OneWay, 1, 0, 1, 0).encode(&mut buf);
        peer.drain.store(0, Ordering::Release);
        let result = state.complete(&peer, 0, Some((buf, FRAME_SIZE)));
        std::assert_matches!(result, Err(Error::Protocol(_)));
        assert!(state.inbox.is_empty(), "nothing was reassembled");
    }

    #[test]
    fn a_complete_message_waits_behind_an_earlier_partial_one() {
        let (mut state, peer) = state();
        feed(&mut state, &header(Kind::OneWay, 1, 0, 2 * SEGMENT, 0), 1).unwrap();
        feed(&mut state, &header(Kind::OneWay, 2, 0, 10, 0), 2).unwrap();
        let mut buf = vec![0; 2 * SEGMENT];
        std::assert_matches!(
            state.claim_incoming(&peer, Out::of(&mut buf)),
            Err(Error::WouldBlock)
        );
        let mut events = Vec::new();
        assert_eq!(state.take_events(&peer, &mut events, 8).unwrap(), 0);
        feed(&mut state, &header(Kind::OneWay, 1, 0, 2 * SEGMENT, 1), 1).unwrap();
        state.take_events(&peer, &mut events, 8).unwrap();
        assert_eq!(
            events,
            [
                Event::Incoming {
                    tag: 0,
                    len: 2 * SEGMENT
                },
                Event::Incoming { tag: 0, len: 10 }
            ]
        );
        let first = state.claim_incoming(&peer, Out::of(&mut buf)).unwrap();
        assert_eq!(
            (first.len, buf.iter().all(|&b| b == 1)),
            (2 * SEGMENT, true)
        );
        assert_eq!(
            state.claim_incoming(&peer, Out::of(&mut buf)).unwrap().len,
            10
        );
    }

    #[test]
    fn an_overrun_inbox_faults() {
        let (mut state, _) = state();
        for id in 1..=4 {
            feed(&mut state, &header(Kind::OneWay, id, 0, 1, 0), 0).unwrap();
        }
        faults(&mut state, &header(Kind::OneWay, 5, 0, 1, 0));
    }

    #[test]
    fn a_drain_reaching_its_count_with_a_partial_message_faults() {
        let (mut state, peer) = state();
        feed(&mut state, &header(Kind::OneWay, 1, 0, 2 * SEGMENT, 0), 1).unwrap();
        peer.drain.store(1, Ordering::Release);
        std::assert_matches!(state.drain_step(&peer, false), Err(Error::Protocol(_)));
    }

    /// Reassemble owned and shared sends without losing the tail or the registration.
    #[test]
    fn staged_completions_restore_whole_slots() {
        let (state, _) = state();
        let mut buf = FakeLink::alloc(&[state.conn.link()], FRAME_SIZE).unwrap();
        let base = buf.as_ptr();
        for end in [FRAME_SIZE, HEADER_BYTES, FRAME_SIZE - 1] {
            let (head, tail) = prefix::<FakeLink>(buf, end);
            buf = Source::<FakeLink>::Staged(None, tail)
                .reclaim(Some((head, 0)))
                .unwrap();
            assert_eq!((buf.as_ptr(), buf.len()), (base, FRAME_SIZE));

            let (head, tail) = prefix::<FakeLink>(buf, end);
            buf = Source::<FakeLink>::Staged(Some(FakeLink::freeze(head)), tail)
                .reclaim(None)
                .unwrap();
            assert_eq!((buf.as_ptr(), buf.len()), (base, FRAME_SIZE));
        }
        let missing = Source::<FakeLink>::Staged(None, None);
        std::assert_matches!(missing.reclaim(None), Err(Error::Protocol(_)));
        // An owned send may return a nonzero completion byte count.
        let owned = Source::<FakeLink>::Staged(None, None);
        let buf = owned.reclaim(Some((buf, FRAME_SIZE))).unwrap();
        assert_eq!((buf.as_ptr(), buf.len()), (base, FRAME_SIZE));
    }

    #[test]
    fn a_region_send_is_cut_to_the_peer_s_frames_or_its_whole_slot() {
        for (short, sent_len) in [(true, HEADER_BYTES + 10), (false, FRAME_SIZE)] {
            let (mut state, peer) = state();
            state.sizes.peer_padding = if short {
                protocol::Padding::Short
            } else {
                protocol::Padding::Full
            };
            let staging = FakeLink::alloc(&[state.conn.link()], FRAME_SIZE).unwrap();
            state.idle.push((0, staging, FRAME_SIZE));
            let len = 2 * FRAME_SIZE;
            let memory = TestMemory::new(len, &Arc::default());
            // SAFETY: the memory lives until its owner is dropped, and is
            // only reached through the buffer.
            let mut buf =
                unsafe { FakeLink::register(&[state.conn.link()], memory.base(), len, memory) }
                    .unwrap();
            buf.fill(0xEE);
            let (mut region, mut sent) = (Some(buf), None);
            // Unconnected, the post fails, after cutting the buffer.
            let posted = state.send_region(
                &peer,
                (Kind::OneWay, 0, 0),
                &mut region,
                10,
                &mut sent,
                None,
            );
            assert!(posted.is_err());
            let (frozen, rest) = sent.unwrap();
            assert_eq!(
                (frozen.len(), rest.unwrap().len()),
                (sent_len, len - sent_len)
            );
            assert!(frozen[HEADER_BYTES + 10..].iter().all(|&byte| byte == 0));
        }
    }

    #[test]
    fn a_drain_beyond_its_count_faults() {
        let (mut state, peer) = state();
        feed(&mut state, &header(Kind::OneWay, 1, 0, 1, 0), 1).unwrap();
        peer.drain.store(0, Ordering::Release);
        std::assert_matches!(state.drain_step(&peer, false), Err(Error::Protocol(_)));
    }
}
