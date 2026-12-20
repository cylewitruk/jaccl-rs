//! The transport abstraction the algorithms run on, and the shared
//! connection bookkeeping: fault latching, deadlines, stall detection and
//! staging buffer ownership.

use core::ops::DerefMut;
use core::ptr::NonNull;
use core::{iter, mem};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytemuck::Pod;

use crate::cancel::Failure;
use crate::element::Element;
use crate::error::{Error, Result};
use crate::memory::Gather;
use crate::wire::{
    BUFFER_SIZES, Destination, FRAME_SIZE, MAX_BUFFER_SIZE, MAX_POSTED_FRAMES, NUM_BUFFERS,
    SizeClasses, WorkId, WorkKind,
};

/// One JACCL connection: a UC queue pair whose sends and receives complete
/// on one completion queue.
///
/// [`RdmaLink`](crate::RdmaLink) is the real implementation; tests use an
/// in-process one.
///
/// Posting an owned buffer transfers it to the link until the caller polls
/// its completion. A frozen send allows shared reads through
/// [`frozen_bytes`](Self::frozen_bytes) while the NIC reads the buffer.
/// The caller can recover exclusive access through [`try_thaw`](Self::try_thaw)
/// once all other references are gone.
///
/// If queue pair destruction fails, the link leaks its posted buffers to
/// keep them valid for the NIC. These rules also apply to caller-owned
/// memory registered through [`register`](Self::register).
pub trait Link: Send + Sized {
    /// Release links after all ranks finish their calls, before other providers
    /// release theirs. Used only by explicit collective shutdown.
    const CLOSE_FIRST: bool = false;

    /// Require at least 13 bytes in the last frame of an incoming channel segment.
    const PAD_FINAL_FRAME: bool = false;

    /// Prefer a single owner even for multi-frame ring sends.
    const OWN_RING_SENDS: bool = false;

    /// CPU-visible transport storage. Opaque device allocations use
    /// [`Source`](crate::Source) and [`Sink`](crate::Sink) at the boundary.
    /// An exclusively owned, registered buffer, at least 8-byte aligned when
    /// allocated by [`alloc`](Self::alloc).
    type Buf: DerefMut<Target = [u8]> + Send;
    /// A read-only buffer that may be in several sends at once.
    type Frozen: Clone + Send;

    /// Whether this particular send avoids a provider staging copy.
    fn direct_send(&self, _buf: &Self::Buf) -> bool {
        false
    }

    /// Optional per-connection DMA storage, split into whole frames during
    /// setup. If RX is supplied, every receive must come from this arena.
    fn arena(&self, _bytes: usize, _receive: bool) -> Result<Option<Self::Buf>> {
        Ok(None)
    }

    /// Optional transmit arena reserved for channel staging slots.
    /// Providers may leave it available for caller-owned regions instead.
    fn staging_arena(&self, _bytes: usize) -> Result<Option<Self::Buf>> {
        Ok(None)
    }

    /// Allocates a zeroed buffer of `len` bytes usable on every link in
    /// `links`.
    fn alloc(links: &[&Self], len: usize) -> Result<Self::Buf>;
    /// Registers `len` bytes of caller-owned memory at `base` with every
    /// link in `links` (once per protection domain), as one buffer to
    /// [`split`](Self::split) into parts. Registering is slow: do it once,
    /// not per message.
    ///
    /// `owner` stands for the memory: it is dropped once every part is
    /// dropped and the memory deregistered, and leaked if deregistration
    /// fails (the NIC may still use the memory), so freeing the memory in
    /// its `Drop` is sound. On failure it is dropped before this returns.
    ///
    /// # Safety
    ///
    /// `base..base + len` is initialised and valid for reads and writes
    /// until `owner` is dropped, and nothing accesses it meanwhile except
    /// through the returned buffer and its parts.
    unsafe fn register<O: Send + 'static>(
        links: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<Self::Buf>;
    /// Splits `buf` into `[0, mid)` and `[mid, len)`.
    ///
    /// # Panics
    ///
    /// If `mid` exceeds the buffer's length.
    fn split(buf: Self::Buf, mid: usize) -> (Self::Buf, Self::Buf);
    /// Rejoins `head` with `tail` if `tail` immediately follows it in the
    /// same allocation; returns both unchanged otherwise.
    #[allow(clippy::result_large_err, reason = "returns the buffers")]
    fn unsplit(head: Self::Buf, tail: Self::Buf) -> Result<Self::Buf, (Self::Buf, Self::Buf)>;
    /// Whether `buf` can be posted on this link: it is registered with the
    /// link's protection domain.
    fn can_post(&self, buf: &Self::Buf) -> bool;
    /// Borrow the entire frozen buffer as a read-only slice, including
    /// while a send is in flight.
    fn frozen_bytes(buf: &Self::Frozen) -> &[u8];
    /// Makes `buf` shareable for sending.
    fn freeze(buf: Self::Buf) -> Self::Frozen;
    /// Recovers the buffer once no send holds it.
    fn try_thaw(frozen: Self::Frozen) -> Result<Self::Buf, Self::Frozen>;
    /// Maximum 4 KiB frames posted at once per queue (send, receive),
    /// capped at [`MAX_POSTED_FRAMES`]. Apple's provider sizes its queues
    /// in frames (TN3205).
    fn posted_frames(&self) -> (usize, usize) {
        (MAX_POSTED_FRAMES, MAX_POSTED_FRAMES)
    }
    /// Which [`posted_frames`](Self::posted_frames) limits (send, receive)
    /// are estimates because a provider grant was unavailable.
    fn assumed_frame_limits(&self) -> (bool, bool) {
        (false, false)
    }

    /// This end's address, to send to the peer.
    fn destination(&self) -> Result<Destination>;
    /// Brings the queue pair to INIT.
    fn init(&mut self) -> Result<()>;
    /// Connects to the peer at `remote` (RTR, then RTS).
    fn connect(&mut self, remote: &Destination) -> Result<()>;
    /// Fails if the queue pair is in an error state.
    fn check(&self) -> Result<()>;

    /// Posts a send of all of `buf`, completing with `tag`.
    /// The caller may drop its handle as soon as this returns. If the
    /// transfer still needs the buffer, retain a clone until the last read.
    fn post_send(&mut self, buf: &Self::Frozen, tag: u64) -> Result<()>;
    /// Sends to one peer. The default returns a frozen handle for the caller
    /// to thaw after completion. A link that takes ownership returns `None`
    /// here and the buffer through [`poll`](Self::poll).
    fn post_send_single(&mut self, buf: Self::Buf, tag: u64) -> Result<Option<Self::Frozen>> {
        let frozen = Self::freeze(buf);
        self.post_send(&frozen, tag)?;
        Ok(Some(frozen))
    }
    /// Posts a receive into all of `buf`, completing with `tag` and the
    /// buffer.
    fn post_recv(&mut self, buf: Self::Buf, tag: u64) -> Result<()>;
    /// Polls up to `max` completions. Receives return their buffer and byte
    /// count. Owned sends return their buffer with an ignored count. Shared
    /// sends return no buffer. Fails if any completion failed.
    fn poll(
        &mut self,
        max: usize,
        on_completion: impl FnMut(u64, Option<(Self::Buf, usize)>),
    ) -> Result<usize>;
}

/// Opens links by RDMA device name.
pub trait Backend {
    /// The link type.
    type Link: Link;
    /// Opens a new connection on `device`: its own context, protection
    /// domain, completion queue and queue pair.
    fn open(&mut self, device: &str) -> Result<Self::Link>;
}

/// Empty polls between stall checks.
const STALL_CHECK_POLLS: u64 = 1024;
/// Interval between queue pair queries while stalled.
const STALL_QUERY_INTERVAL: Duration = Duration::from_millis(100);
/// A stall at least this long is followed by a queue pair query, on the next
/// poll that finds nothing: never in the way of the completions that ended
/// the stall.
const STALL_WAKE_QUERY: Duration = Duration::from_millis(2);

/// A link with JACCL's per-connection bookkeeping: errors latch the group's
/// [`Failure`], every post and poll checks it and the operation's deadline,
/// and long runs of empty polls query the queue pair state.
pub struct Conn<L> {
    link: L,
    failure: Arc<Failure>,
    empty_polls: u64,
    stall_start: Instant,
    last_query: Instant,
    /// A stall ended: its queue pair query runs on the next empty poll.
    wake_query_due: bool,
}

impl<L: Link> Conn<L> {
    /// Add the collective's resource requirements to provider failures only.
    pub fn open(
        backend: &mut impl Backend<Link = L>,
        device: &str,
        failure: &Arc<Failure>,
        requirements: impl FnOnce() -> String,
    ) -> Result<Self> {
        let link = backend.open(device).map_err(|source| match source {
            Error::Rdma(_) | Error::Transfer(_) => Error::CollectiveSetup {
                device: device.into(),
                requirements: requirements(),
                source: Box::new(source),
            },
            other => other,
        })?;
        Ok(Self::new(link, Arc::clone(failure)))
    }

    /// Wraps `link`, reporting to `failure`.
    pub fn new(link: L, failure: Arc<Failure>) -> Self {
        let now = Instant::now();
        Self {
            link,
            failure,
            empty_polls: 0,
            stall_start: now,
            last_query: now,
            wake_query_due: false,
        }
    }

    /// The link.
    pub fn link(&self) -> &L {
        &self.link
    }

    /// The link, mutably.
    pub fn link_mut(&mut self) -> &mut L {
        &mut self.link
    }

    /// The fault state this connection reports to.
    pub fn failure(&self) -> &Arc<Failure> {
        &self.failure
    }

    fn guard<T>(&self, result: Result<T>) -> Result<T> {
        result.map_err(|error| self.failure.record(error))
    }

    /// Posts a send of all of `buf`, latching any failure.
    pub fn post_send(&mut self, buf: &L::Frozen, tag: u64) -> Result<()> {
        self.failure.check_deadline()?;
        let result = self.link.post_send(buf, tag);
        self.guard(result)
    }

    /// Check the deadline before taking the slot and latch any provider failure.
    pub fn post_send_single(
        &mut self,
        tag: u64,
        take: impl FnOnce() -> Result<L::Buf>,
    ) -> Result<Option<L::Frozen>> {
        self.failure.check_deadline()?;
        let result = self.link.post_send_single(take()?, tag);
        self.guard(result)
    }

    /// Posts a receive into all of `buf`, latching any failure.
    pub fn post_recv(&mut self, buf: L::Buf, tag: u64) -> Result<()> {
        self.failure.check_deadline()?;
        let result = self.link.post_recv(buf, tag);
        self.guard(result)
    }

    /// Polls up to `max` completions, latching any failure; long runs of
    /// empty polls query the queue pair state, and so does the first empty
    /// poll after a long stall ends.
    pub fn poll(
        &mut self,
        max: usize,
        on_completion: impl FnMut(u64, Option<(L::Buf, usize)>),
    ) -> Result<usize> {
        self.failure.check_deadline()?;
        let result = self.link.poll(max, on_completion);
        let n = self.guard(result)?;
        if n > 0 {
            // The completions go to the caller first; the query waits for a
            // poll that has nothing to hand over.
            self.wake_query_due |= self.empty_polls >= STALL_CHECK_POLLS
                && self.stall_start.elapsed() >= STALL_WAKE_QUERY;
            self.empty_polls = 0;
        } else {
            if mem::take(&mut self.wake_query_due) {
                self.check_link()?;
            }
            self.empty_polls += 1;
            if self.empty_polls.is_multiple_of(STALL_CHECK_POLLS) {
                self.check_stalled()?;
            }
        }
        Ok(n)
    }

    fn check_stalled(&mut self) -> Result<()> {
        self.failure.check()?;
        let now = Instant::now();
        if self.empty_polls == STALL_CHECK_POLLS {
            self.stall_start = now;
            self.last_query = now;
        } else if now - self.last_query >= STALL_QUERY_INTERVAL {
            self.last_query = now;
            self.check_link()?;
        }
        Ok(())
    }

    fn check_link(&self) -> Result<()> {
        let result = self.link.check();
        self.guard(result)
    }
}

/// Setup-only cursor over a link's registered pipeline storage.
pub struct Slots<L: Link> {
    send: Option<L::Buf>,
    recv: Option<L::Buf>,
    classes: SizeClasses,
}

impl<L: Link> Slots<L> {
    /// Reserve all size classes before arming any queue.
    pub fn new(link: &L, classes: SizeClasses, sends: usize, receives: usize) -> Result<Self> {
        let frames = if classes == SizeClasses::FrameOnly {
            1
        } else {
            (1 << BUFFER_SIZES) - 1
        };
        let pipeline = NUM_BUFFERS * frames * FRAME_SIZE;
        Ok(Self {
            send: link.arena(sends * pipeline, false)?,
            recv: link.arena(receives * pipeline, true)?,
            classes,
        })
    }

    /// Keep class indices stable even when only the first class is active.
    pub fn take(&mut self, class: usize, receive: bool, links: &[&L]) -> Result<Option<L::Buf>> {
        if class != 0 && self.classes == SizeClasses::FrameOnly {
            return Ok(None);
        }
        let bytes = FRAME_SIZE << class;
        let arena = if receive {
            &mut self.recv
        } else {
            &mut self.send
        };
        if arena.as_ref().is_some_and(|buf| buf.len() < bytes) {
            return Err(Error::Config("transport arena exhausted".into()));
        }
        let Some(rest) = arena.take() else {
            return L::alloc(links, bytes).map(Some);
        };
        let (slot, tail) = L::split(rest, bytes);
        *arena = Some(tail);
        Ok(Some(slot))
    }
}

/// Ownership state of one staging buffer.
enum Slot<L: Link> {
    /// Unused slot in the wire layout or an inactive size class.
    Unused,
    /// Owned and accessible.
    Idle(L::Buf),
    /// Frozen; `pending` sends have not completed.
    Sent { buf: L::Frozen, pending: usize },
    /// An owned send returns its buffer on completion.
    Sending,
    /// Expected wire length and ordinal bound at receive posting time.
    Receiving { len: usize, expected: u64 },
}

/// Independent send and receive ordinals on one direction of a wire.
#[derive(Default)]
struct Ordinals {
    sent: u64,
    received: u64,
}

/// Metadata for a sequenced wire. Empty counters select the MLX layout.
#[derive(Default)]
struct Sequences {
    lanes: Vec<Ordinals>,
    /// Multi-peer meshes share a single immutable post across destinations.
    /// Each peer reads its own word. Other topologies need just one word.
    rank: Option<usize>,
}

impl Sequences {
    /// Space reserved at the end of each slot, outside the typed payload.
    fn bytes(&self) -> usize {
        if self.rank.is_some() {
            self.lanes.len() * size_of::<u64>()
        } else {
            usize::from(!self.lanes.is_empty()) * size_of::<u64>()
        }
    }

    /// Write the next ordinal before handing the slot to the provider.
    fn stamp(&mut self, buf: &mut [u8], peer: usize) {
        let lane = &mut self.lanes[peer];
        lane.sent = lane.sent.wrapping_add(1);
        let index = if self.rank.is_some() { peer } else { 0 };
        let start = buf.len() - (index + 1) * size_of::<u64>();
        buf[start..][..8].copy_from_slice(&lane.sent.to_le_bytes());
    }

    /// A mismatch must stop the group before a caller sees this receive.
    fn validate(&self, buf: &[u8], expected: u64) -> Result<()> {
        let start = buf.len() - (self.rank.unwrap_or(0) + 1) * size_of::<u64>();
        let got = u64::from_le_bytes(buf[start..].as_chunks::<8>().0[0]);
        if got == expected {
            Ok(())
        } else {
            Err(Error::Protocol(format!(
                "collective sequence mismatch: expected {expected}, received {got}"
            )))
        }
    }
}

/// Choice of post sizes for a pipeline. Both ends derive this from the
/// operation, independently of local devices and buffer ownership.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Schedule {
    /// Ring reductions and scatter preserve the single-post fast path.
    RingReduce,
    /// Mesh reductions, scatter and point-to-point.
    Mesh,
    /// Mesh all-gather, including the gather phase of a reduction.
    MeshGather,
    /// Two directions can advance independently on the ring.
    RingGather,
    /// Ring send and receive share a single direction.
    RingMessage,
    /// Application callbacks produce one chunk at a time.
    Stream,
}

impl Schedule {
    /// Payload to fit in one post, before trailer and alignment.
    fn target(self, bytes: usize) -> usize {
        const CHUNK: usize = 64 * 1024;
        // Streaming callbacks serialize chunks. Large gathers also lose
        // bandwidth with frequent refills while copying the local input.
        if self == Self::Stream
            || (matches!(self, Self::MeshGather | Self::RingGather) && bytes > 1024 * 1024)
        {
            return bytes;
        }

        // Overlap staging with delivery in the measured latency bands.
        // At exactly 32 KiB the mesh benefits from a single larger send.
        let split = match self {
            Self::Mesh | Self::MeshGather => (6 * 1024..32 * 1024).contains(&bytes),
            Self::RingGather | Self::RingMessage => (15 * 1024..=32 * 1024).contains(&bytes),
            Self::RingReduce | Self::Stream => false,
        };
        if split {
            bytes.div_ceil(NUM_BUFFERS)
        } else if bytes > CHUNK {
            let posts = bytes.div_ceil(CHUNK);
            // Smaller ring messages hit a round-trip p99 cliff when
            // splitting leaves less than 48 KiB per bulk post.
            let posts = if self == Self::RingMessage {
                posts.min(bytes / (48 * 1024))
            } else {
                posts
            };
            bytes.div_ceil(posts)
        } else {
            bytes
        }
    }
}

/// A set of staging buffers, tracking which are owned by the hardware.
///
/// Posting tags carry the buffer index in their upper 32 bits and the
/// JACCL work id in the lower, so completions find their buffer.
pub struct Pool<L: Link> {
    slots: Vec<Slot<L>>,
    /// Previous payload extent to clear when staging a shorter message.
    /// The fixed trailer is rewritten separately before posting.
    dirty: Vec<usize>,
    sequences: Sequences,
    /// Bytes on the wire, including padding and sequence words. Zero for MLX.
    /// Receives reserve whole frames even when the last send frame is short.
    extent: usize,
    tails: Vec<Option<L::Buf>>,
}

impl<L: Link> Default for Pool<L> {
    fn default() -> Self {
        Self {
            slots: Vec::new(),
            dirty: Vec::new(),
            sequences: Sequences::default(),
            extent: 0,
            tails: Vec::new(),
        }
    }
}

impl<L: Link> Pool<L> {
    /// Enable once, after all slots are registered and all ranks agree.
    pub fn enable_sequences(&mut self, lanes: usize, multicast_rank: Option<usize>) {
        self.sequences.lanes.resize_with(lanes, Ordinals::default);
        self.sequences.rank = multicast_rank;
        self.tails.resize_with(self.slots.len(), || None);
    }

    /// Whether this wire sends sequence trailers.
    pub fn is_sequenced(&self) -> bool {
        !self.sequences.lanes.is_empty()
    }

    /// Reserved bytes at the end of each post.
    pub fn trailer_bytes(&self) -> usize {
        self.sequences.bytes()
    }

    /// Mesh and ring select one class for the entire pipeline.
    pub fn framing(
        &mut self,
        classes: SizeClasses,
        bytes: usize,
        schedule: Schedule,
    ) -> (usize, usize) {
        let target = if self.is_sequenced() && classes == SizeClasses::Enabled {
            schedule.target(bytes)
        } else {
            bytes
        };
        self.sequenced_framing(classes, target, MAX_BUFFER_SIZE)
            .unwrap_or_else(|| {
                classes.buffer_for(if schedule == Schedule::Stream {
                    bytes.min(MAX_BUFFER_SIZE).next_power_of_two()
                } else {
                    bytes
                })
            })
    }

    /// Balance the fewest possible posts across registered slots. The
    /// selected prefix applies until this pipeline drains. Legacy schedules
    /// select their own classes.
    pub fn sequenced_framing(
        &mut self,
        classes: SizeClasses,
        bytes: usize,
        max_post: usize,
    ) -> Option<(usize, usize)> {
        let trailer = self.trailer_bytes();
        if trailer == 0 {
            return None;
        }
        let limit = if classes == SizeClasses::FrameOnly {
            FRAME_SIZE
        } else {
            max_post
        } - trailer;
        let payload = if bytes <= limit {
            bytes
        } else {
            bytes.div_ceil(bytes.div_ceil(limit))
        };
        // An 8-byte tail can fail on Apple UC. A 16-byte boundary also
        // preserves whole elements. Keep a nonzero stride for empty inputs.
        self.extent = (payload.max(1) + trailer).next_multiple_of(16);
        let class = self.extent.div_ceil(FRAME_SIZE).next_power_of_two().ilog2() as usize;
        Some((class, self.extent - trailer))
    }

    /// Appends a buffer (or an unused slot); returns its index.
    pub fn push(&mut self, buf: Option<L::Buf>) -> usize {
        self.dirty.push(buf.as_deref().map_or(0, <[u8]>::len));
        self.slots.push(buf.map_or(Slot::Unused, Slot::Idle));
        self.slots.len() - 1
    }

    fn busy(id: usize) -> Error {
        Error::Transfer(format!("staging buffer {id} is in use by the hardware"))
    }

    /// Buffer `id`'s bytes, for reading.
    pub fn bytes(&self, id: usize) -> Result<&[u8]> {
        match &self.slots[id] {
            Slot::Idle(buf) => Ok(buf),
            _ => Err(Self::busy(id)),
        }
    }

    /// Only shared sends retain an immutable view during DMA.
    pub fn sending(&self, id: usize) -> Result<&[u8]> {
        match &self.slots[id] {
            Slot::Sent { buf, .. } => Ok(L::frozen_bytes(buf)),
            _ => Err(Self::busy(id)),
        }
    }

    /// Buffer `id`'s bytes, for staging. Fails while a send or receive of
    /// it is outstanding.
    fn bytes_mut(&mut self, id: usize, extent: usize) -> Result<(&mut [u8], usize)> {
        self.thaw(id, extent)?;
        match &mut self.slots[id] {
            Slot::Idle(buf) => Ok((buf, self.dirty[id])),
            _ => Err(Self::busy(id)),
        }
    }

    fn thaw(&mut self, id: usize, extent: usize) -> Result<()> {
        let slot = &mut self.slots[id];
        if let Slot::Sent { pending: 0, .. } = slot
            && let Slot::Sent { buf, .. } = mem::replace(slot, Slot::Unused)
        {
            *slot = Slot::Idle(L::try_thaw(buf).map_err(|_| Self::busy(id))?);
        }
        if extent != 0
            && let Slot::Idle(buf) = slot
            && buf.len() != extent
        {
            self.resize(id, extent)?;
        }
        Ok(())
    }

    /// Change the cached prefix without registering, allocating or copying data.
    fn resize(&mut self, id: usize, extent: usize) -> Result<()> {
        let Slot::Idle(mut buf) = mem::replace(&mut self.slots[id], Slot::Unused) else {
            return Err(Self::busy(id));
        };
        if let Some(tail) = self.tails[id].take() {
            buf = L::unsplit(buf, tail).map_err(|_| Self::busy(id))?;
        }
        if extent < buf.len() {
            let (head, tail) = L::split(buf, extent);
            self.tails[id] = Some(tail);
            buf = head;
        }
        // Growing exposes stale padding, including the former trailer.
        self.dirty[id] = buf.len();
        self.slots[id] = Slot::Idle(buf);
        Ok(())
    }

    fn tag(id: usize, work: WorkId) -> u64 {
        (id as u64) << 32 | u64::from(work.encode())
    }

    /// Fill a transport slot directly, clearing any previous longer payload.
    pub fn produce(
        &mut self,
        id: usize,
        offset: usize,
        len: usize,
        io: &mut impl Gather,
    ) -> Result<()> {
        let (bytes, dirty) = self.bytes_mut(id, self.extent)?;
        io.produce(offset, &mut bytes[..len])?;
        if dirty > len {
            bytes[len..dirty].fill(0);
        }
        self.dirty[id] = len;
        Ok(())
    }

    /// Forward between different connections' registered ranges.
    pub fn forward(&mut self, from: usize, to: usize, len: usize) -> Result<()> {
        self.thaw(to, self.extent)?;
        let [Slot::Idle(src), Slot::Idle(dst)] = self
            .slots
            .get_disjoint_mut([from, to])
            .map_err(|_| Self::busy(to))?
        else {
            return Err(Self::busy(to));
        };
        dst[..len].copy_from_slice(&src[..len]);
        if self.dirty[to] > len {
            dst[len..self.dirty[to]].fill(0);
        }
        self.dirty[to] = len;
        Ok(())
    }

    /// Copies `src` to the start of buffer `id`, in the representation
    /// peers expect ([`Element::canonicalize`]), and zeroes the rest.
    pub fn stage<T: Element>(&mut self, id: usize, src: &[T]) -> Result<()> {
        self.stage_prefix(id, src, self.extent)
    }

    /// Stage data or an empty credit in the requested prefix.
    fn stage_prefix<T: Element>(&mut self, id: usize, src: &[T], extent: usize) -> Result<()> {
        let len = mem::size_of_val(src);
        let (bytes, dirty) = self.bytes_mut(id, extent)?;
        let staged = bytemuck::cast_slice_mut::<u8, T>(&mut bytes[..len]);
        staged.copy_from_slice(src);
        T::canonicalize(staged);
        if dirty > len {
            bytes[len..dirty].fill(0);
        }
        self.dirty[id] = len;
        Ok(())
    }

    /// The first `n` elements of buffer `id`.
    pub fn view<T: Pod>(&self, id: usize, n: usize) -> Result<&[T]> {
        Ok(bytemuck::cast_slice(
            &self.bytes(id)?[..n * mem::size_of::<T>()],
        ))
    }

    /// Posts buffer `id` as a send on every connection in `targets`, each
    /// with its work id.
    pub fn send<'c>(
        &mut self,
        id: usize,
        targets: impl IntoIterator<Item = (&'c mut Conn<L>, WorkId)>,
    ) -> Result<()>
    where
        L: 'c,
    {
        let mut targets = targets.into_iter();
        let Some(first) = targets.next() else {
            return Ok(());
        };
        let slot = &mut self.slots[id];
        if let Slot::Idle(_) = slot
            && let Slot::Idle(mut buf) = mem::replace(slot, Slot::Unused)
        {
            if let Some(rank) = self.sequences.rank {
                // Private sends can skew counters across fanout destinations.
                for peer in 0..self.sequences.lanes.len() {
                    if peer != rank {
                        self.sequences.stamp(&mut buf, peer);
                    }
                }
            } else if !self.sequences.lanes.is_empty() {
                self.sequences.stamp(&mut buf, first.1.peer);
            }
            *slot = Slot::Sent {
                buf: L::freeze(buf),
                pending: 0,
            };
        }
        let Slot::Sent { buf, pending } = slot else {
            return Err(Self::busy(id));
        };
        for (conn, work) in iter::once(first).chain(targets) {
            conn.post_send(buf, Self::tag(id, work))?;
            *pending += 1;
        }
        Ok(())
    }

    /// Transfer an idle buffer to one request.
    fn take(&mut self, id: usize, work: WorkId, len: usize) -> Result<L::Buf> {
        let extent = match work.kind {
            WorkKind::Recv => len.next_multiple_of(FRAME_SIZE),
            WorkKind::Send => len,
        };
        self.thaw(id, extent)?;
        let slot = &mut self.slots[id];
        let Slot::Idle(buf) = slot else {
            return Err(Self::busy(id));
        };

        let posted = match work.kind {
            WorkKind::Send => {
                if !self.sequences.lanes.is_empty() {
                    self.sequences.stamp(buf, work.peer);
                }
                Slot::Sending
            }
            WorkKind::Recv => {
                let len = if len == 0 { buf.len() } else { len };
                let mut expected = 0;
                if !self.sequences.lanes.is_empty() {
                    let lane = &mut self.sequences.lanes[work.peer];
                    lane.received = lane.received.wrapping_add(1);
                    expected = lane.received;
                }
                Slot::Receiving { len, expected }
            }
        };
        let Slot::Idle(buf) = mem::replace(slot, posted) else {
            unreachable!("slot was idle")
        };
        Ok(buf)
    }

    /// A single destination can take ownership without a shared allocation.
    pub fn send_one(&mut self, id: usize, conn: &mut Conn<L>, work: WorkId) -> Result<()> {
        self.send_prefix(id, conn, work, self.extent)
    }

    /// Transfer one owned prefix without changing the data pipeline.
    fn send_prefix(
        &mut self,
        id: usize,
        conn: &mut Conn<L>,
        work: WorkId,
        len: usize,
    ) -> Result<()> {
        let sent = conn.post_send_single(Self::tag(id, work), || self.take(id, work, len))?;
        if let Some(buf) = sent {
            self.slots[id] = Slot::Sent { buf, pending: 1 };
        }
        Ok(())
    }

    /// Posts buffer `id` as a receive on `conn`.
    pub fn recv(&mut self, id: usize, conn: &mut Conn<L>, work: WorkId) -> Result<()> {
        self.recv_prefix(id, conn, work, self.extent)
    }

    /// The receive slot spans whole frames even when the expected prefix is short.
    fn recv_prefix(
        &mut self,
        id: usize,
        conn: &mut Conn<L>,
        work: WorkId,
        len: usize,
    ) -> Result<()> {
        let buf = self.take(id, work, len)?;
        conn.post_recv(buf, Self::tag(id, work))
    }

    /// A 1 KiB credit avoids the latency of tiny sends on Apple UC.
    /// The data pipeline keeps its own length while credits are in flight.
    pub fn credit(&mut self, id: usize, conn: &mut Conn<L>, work: WorkId) -> Result<()> {
        // Zero selects the whole legacy slot without splitting it.
        let len = if self.is_sequenced() { 1024 } else { 0 };
        match work.kind {
            WorkKind::Recv => self.recv_prefix(id, conn, work, len),
            WorkKind::Send => {
                self.stage_prefix::<u8>(id, &[], len)?;
                self.send_prefix(id, conn, work, len)
            }
        }
    }

    /// Validates a completion before returning its buffer to the slot and yielding its work id.
    fn complete(&mut self, tag: u64, buf: Option<(L::Buf, usize)>) -> Result<WorkId> {
        let protocol = || Error::Transfer(format!("completion with unknown tag {tag:#x}"));
        let id = usize::try_from(tag >> 32).map_err(|_| protocol())?;
        #[allow(clippy::cast_possible_truncation, reason = "lower 32 bits")]
        let work = WorkId::decode(tag as u32).ok_or_else(protocol)?;
        let slot = self.slots.get_mut(id).ok_or_else(protocol)?;
        match (&mut *slot, buf) {
            (Slot::Sending, Some((buf, _))) if work.kind == WorkKind::Send => {
                *slot = Slot::Idle(buf);
            }
            (Slot::Receiving { len, expected }, Some((buf, actual)))
                if work.kind == WorkKind::Recv =>
            {
                if actual != *len || actual > buf.len() {
                    return Err(Error::Transfer(format!(
                        "collective receive completed with {actual} bytes, expected {len}"
                    )));
                }
                if !self.sequences.lanes.is_empty() {
                    self.sequences.validate(&buf[..actual], *expected)?;
                }
                self.dirty[id] = actual;
                *slot = Slot::Idle(buf);
            }
            (Slot::Sent { pending, .. }, None) if work.kind == WorkKind::Send && *pending > 0 => {
                *pending -= 1;
            }
            _ => return Err(protocol()),
        }
        Ok(work)
    }
}

/// Polls `conns` in order for up to `max` completions in total, returning
/// buffers to `pool`; appends the completed work ids to `out`.
pub fn poll<'c, L: Link + 'c>(
    pool: &mut Pool<L>,
    conns: impl IntoIterator<Item = &'c mut Conn<L>>,
    max: usize,
    out: &mut Vec<WorkId>,
) -> Result<()> {
    let start = out.len();
    for conn in conns {
        let polled = out.len() - start;
        if polled >= max {
            break;
        }
        let mut error = None;
        conn.poll(max - polled, |tag, received| {
            match pool.complete(tag, received) {
                Ok(work) => out.push(work),
                Err(e) => {
                    error.get_or_insert(e);
                }
            }
        })?;
        if let Some(error) = error {
            return Err(conn.failure.record(error));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;
    use crate::fake::{Fabric, FakeLink, Stage};

    /// The two mesh pipelines use exactly 1,020 frames in each
    /// direction and cannot silently fall back to ordinary storage.
    #[test]
    fn exact_arena_budget() {
        let mut fabric = Fabric::default();
        fabric.mapped = true;
        let link = Arc::new(fabric).backend().open("mapped").unwrap();
        for classes in [SizeClasses::Enabled, SizeClasses::FrameOnly] {
            let mut slots = Slots::new(&link, classes, 2, 2).unwrap();
            let frames = if classes == SizeClasses::Enabled {
                1020
            } else {
                4
            };
            for buf in [&slots.send, &slots.recv] {
                assert_eq!(buf.as_ref().unwrap().len(), frames * FRAME_SIZE);
            }
            for class in 0..BUFFER_SIZES {
                for _ in 0..2 * NUM_BUFFERS {
                    for rx in [false, true] {
                        let slot = slots.take(class, rx, &[&link]).unwrap();
                        assert_eq!(
                            slot.is_some(),
                            class == 0 || classes == SizeClasses::Enabled
                        );
                    }
                }
            }
            for rx in [false, true] {
                assert!(slots.take(0, rx, &[&link]).is_err());
            }
        }
    }

    /// Two connected fake links on `fabric`, the first wrapped as a connection.
    fn connected(fabric: &Arc<Fabric>) -> (Conn<FakeLink>, FakeLink) {
        let mut backend = fabric.backend();
        let (mut a, mut b) = (backend.open("a").unwrap(), backend.open("b").unwrap());
        a.init().unwrap();
        b.init().unwrap();
        let (to_b, to_a) = (b.destination().unwrap(), a.destination().unwrap());
        a.connect(&to_b).unwrap();
        b.connect(&to_a).unwrap();
        (Conn::new(a, Arc::default()), b)
    }

    /// The stall timer starts at the first check, after the initial empty polls.
    fn stall(conn: &mut Conn<FakeLink>) {
        for _ in 0..STALL_CHECK_POLLS {
            assert_eq!(conn.poll(4, |_, _| {}).unwrap(), 0);
        }
        thread::sleep(STALL_WAKE_QUERY);
    }

    /// Sends a frame from `from` that `conn` has a receive posted for, and polls `conn` until it arrives.
    fn arrive(conn: &mut Conn<FakeLink>, from: &mut FakeLink) -> Result<usize> {
        let buf = FakeLink::alloc(&[from], FRAME)?;
        from.post_send(&FakeLink::freeze(buf), 7)?;
        conn.poll(4, |_, _| {})
    }

    const FRAME: usize = 4096;

    /// Credits reuse a class-zero slot without inheriting the data length.
    #[test]
    fn ring_credit_prefix() {
        for sequenced in [false, true] {
            let (mut conn, mut peer) = connected(&Arc::default());
            let mut pool = Pool::<FakeLink>::default();
            let id = pool.push(Some(FakeLink::alloc(&[conn.link()], FRAME).unwrap()));
            if sequenced {
                pool.enable_sequences(2, None);
            }

            // Start with nonzero data to exercise padding cleanup on reuse.
            pool.stage(id, &[7u8; FRAME]).unwrap();
            pool.framing(SizeClasses::Enabled, 32 * 1024, Schedule::Stream);
            let data_length = pool.extent;
            let rx = FakeLink::alloc(&[&peer], FRAME).unwrap();
            peer.post_recv(rx, 1).unwrap();
            pool.credit(id, &mut conn, WorkId::send(0, 1)).unwrap();
            assert_eq!(pool.extent, data_length);

            let mut received = None;
            peer.poll(1, |_, data| received = data).unwrap();
            let (bytes, len) = received.unwrap();
            if sequenced {
                assert_eq!(len, 1024);
                assert!(bytes[..len - 8].iter().all(|&b| b == 0));
                assert_eq!(bytes[len - 8..len], 1u64.to_le_bytes());
            } else {
                assert_eq!(len, FRAME);
                assert!(bytes.iter().all(|&b| b == 0));
            }
        }
    }

    /// Legacy collective receives require the full slot even when both lengths span one frame.
    #[test]
    fn collective_receive_requires_full_slot() {
        let (mut conn, mut peer) = connected(&Arc::default());
        let mut pool = Pool::<FakeLink>::default();
        let id = pool.push(Some(FakeLink::alloc(&[conn.link()], FRAME).unwrap()));
        let work = WorkId::recv(0, 1);
        let mut out = Vec::new();
        for len in [FRAME, FRAME - 1] {
            pool.recv(id, &mut conn, work).unwrap();
            let buf = FakeLink::alloc(&[&peer], len).unwrap();
            peer.post_send(&FakeLink::freeze(buf), 7).unwrap();
            let result = poll(&mut pool, [&mut conn], 1, &mut out);
            if len == FRAME {
                result.unwrap();
                assert_eq!(out, [work]);
                out.clear();
            } else {
                std::assert_matches!(result, Err(Error::Transfer(_)));
                assert_eq!(out, []);
                std::assert_matches!(conn.failure().check(), Err(Error::Failed(_)));
            }
        }
    }

    /// Short sends must match the negotiated byte count, even with a
    /// valid ordinal and the correct number of receive frames.
    #[test]
    fn sequenced_receive_checks_length_before_trailer() {
        for actual in [FRAME + 15, FRAME + 16, FRAME + 17, 2 * FRAME] {
            let (mut conn, mut peer) = connected(&Arc::default());
            let mut pool = Pool::<FakeLink>::default();
            let id = pool.push(Some(FakeLink::alloc(&[conn.link()], 2 * FRAME).unwrap()));
            pool.enable_sequences(2, None);
            pool.framing(SizeClasses::Enabled, FRAME, Schedule::Mesh);

            let work = WorkId::recv(0, 1);
            pool.recv(id, &mut conn, work).unwrap();
            let mut buf = FakeLink::alloc(&[&peer], actual).unwrap();
            buf[actual - 8..].copy_from_slice(&1u64.to_le_bytes());
            peer.post_send(&FakeLink::freeze(buf), 7).unwrap();

            let mut out = Vec::new();
            let result = poll(&mut pool, [&mut conn], 1, &mut out);
            if actual == FRAME + 16 {
                result.unwrap();
                assert_eq!(out, [work]);
                assert_eq!(pool.bytes(id).unwrap().len(), 2 * FRAME);
            } else {
                std::assert_matches!(result, Err(Error::Transfer(_)));
                assert_eq!(out, []);
                assert!(pool.bytes(id).is_err());
            }
        }
    }

    /// Check exact send lengths and that the registered prefix can be
    /// reused across short, aligned and multi-post payloads.
    #[test]
    fn sequenced_send_sizes() {
        let (conn, _) = connected(&Arc::default());
        let mut pool = Pool::<FakeLink>::default();
        for class in 0..BUFFER_SIZES {
            pool.push(Some(
                FakeLink::alloc(&[conn.link()], FRAME << class).unwrap(),
            ));
        }
        pool.enable_sequences(2, None);
        for (bytes, sent) in [
            (0, 16),
            (1, 16),
            (4088, 4096),
            (4089, 4112),
            (4096, 4112),
            (8192, 8208),
            (16376, 16384),
            (8201, 8224),
            (524_288, 262_160),
        ] {
            let (id, capacity) = pool.framing(SizeClasses::Enabled, bytes, Schedule::Stream);
            let len = bytes.min(capacity);
            pool.stage(id, &vec![7u8; len]).unwrap();
            let buf = pool.bytes(id).unwrap();
            assert_eq!(buf.len(), sent);
            assert!(buf[len..capacity].iter().all(|&b| b == 0));
        }

        // Even a trailer that's a multiple of 16 needs space for a stride.
        let mut mesh = Pool::<FakeLink>::default();
        mesh.enable_sequences(4, Some(0));
        assert!(mesh.framing(SizeClasses::Enabled, 0, Schedule::Mesh).1 > 0);
    }

    /// An owned send returns unchanged storage, including the dirty prefix
    /// that must be cleared before sending a shorter message.
    #[test]
    fn owned_send_reuses_storage_after_completion() {
        let (conn, _peer) = connected(&Arc::default());
        let mut pool = Pool::<FakeLink>::default();
        let id = pool.push(Some(FakeLink::alloc(&[conn.link()], FRAME).unwrap()));
        pool.stage(id, &[7_u8; 42]).unwrap();
        let work = WorkId::send(0, 1);
        let tag = Pool::<FakeLink>::tag(id, work);
        let buf = pool.take(id, work, 0).unwrap();
        assert!(pool.stage(id, &[0_u8]).is_err());
        assert!(pool.take(id, WorkId::recv(0, 1), 0).is_err());
        assert!(pool.complete(tag, None).is_err());
        assert_eq!(pool.complete(tag, Some((buf, 0))).unwrap(), work);
        assert_eq!(pool.dirty[id], 42);
        pool.stage(id, &[9_u8]).unwrap();
        let bytes = pool.bytes(id).unwrap();
        assert_eq!(bytes[0], 9);
        assert!(bytes[1..].iter().all(|&b| b == 0));
    }

    /// The shared fallback still reports single-send errors to the group.
    #[test]
    fn single_send_failure_latches() {
        let fabric = Arc::default();
        let (mut conn, _peer) = connected(&fabric);
        let mut pool = Pool::<FakeLink>::default();
        let id = pool.push(Some(FakeLink::alloc(&[conn.link()], FRAME).unwrap()));
        fabric.fail_next(Stage::PostSend);
        std::assert_matches!(
            pool.send_one(id, &mut conn, WorkId::send(0, 1)),
            Err(Error::Transfer(_))
        );
        std::assert_matches!(conn.failure().check(), Err(Error::Failed(_)));
    }

    #[test]
    fn a_long_stall_is_followed_by_a_query_on_the_next_empty_poll_not_the_one_that_ends_it() {
        let fabric = Arc::new(Fabric::default());
        let (mut conn, mut peer) = connected(&fabric);
        let recv = FakeLink::alloc(&[conn.link()], FRAME).unwrap();
        conn.post_recv(recv, 1).unwrap();
        stall(&mut conn);
        let checks = fabric.steps(Stage::Check);
        // The completion that ends the stall goes to the caller with no query in its way.
        assert_eq!(arrive(&mut conn, &mut peer).unwrap(), 1);
        assert_eq!(fabric.steps(Stage::Check), checks);
        // The next poll that finds nothing queries the queue pair, once.
        assert_eq!(conn.poll(4, |_, _| {}).unwrap(), 0);
        assert_eq!(fabric.steps(Stage::Check), checks + 1);
        assert_eq!(conn.poll(4, |_, _| {}).unwrap(), 0);
        assert_eq!(fabric.steps(Stage::Check), checks + 1);
    }

    #[test]
    fn a_queue_pair_in_error_after_a_stall_fails_the_next_empty_poll() {
        let fabric = Arc::new(Fabric::default());
        let (mut conn, mut peer) = connected(&fabric);
        let recv = FakeLink::alloc(&[conn.link()], FRAME).unwrap();
        conn.post_recv(recv, 1).unwrap();
        stall(&mut conn);
        fabric.fail_next(Stage::Check);
        assert_eq!(arrive(&mut conn, &mut peer).unwrap(), 1);
        assert!(conn.poll(4, |_, _| {}).is_err());
        // Latched: the connection stays failed.
        assert!(conn.poll(4, |_, _| {}).is_err());
    }

    #[test]
    fn a_short_stall_queries_nothing() {
        let fabric = Arc::new(Fabric::default());
        let (mut conn, mut peer) = connected(&fabric);
        let recv = FakeLink::alloc(&[conn.link()], FRAME).unwrap();
        conn.post_recv(recv, 1).unwrap();
        // Fewer empty polls than a stall needs.
        for _ in 0..STALL_CHECK_POLLS - 1 {
            conn.poll(4, |_, _| {}).unwrap();
        }
        assert_eq!(arrive(&mut conn, &mut peer).unwrap(), 1);
        conn.poll(4, |_, _| {}).unwrap();
        assert_eq!(fabric.steps(Stage::Check), 0);
    }
}
