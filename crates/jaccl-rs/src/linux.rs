//! Native Linux Thunderbolt UC provider. The service owns DMA memory.
//! Ordinary reads and writes copy. Mapped queues DMA directly into posted
//! receive slots and from frozen transmit ranges. DRAIN counts pending TX frames.

use core::ptr::NonNull;
use std::collections::VecDeque;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read as _, Write as _};
use std::net::Ipv4Addr;
use std::os::fd::AsRawFd as _;
use std::os::unix::fs::{FileTypeExt as _, OpenOptionsExt as _};
use std::sync::{Arc, OnceLock};

use librdma_rs::Gid;

use crate::host::HostBuf;
use crate::wire::{Destination, FRAME_SIZE, MAX_POSTED_FRAMES, MAX_RECV_WR, MAX_SEND_WR, PSN};
use crate::{Backend, Error, Link, Result};

// Immediate tb_uc ABI commands, _IO('u', number).
const DEPTH: libc::c_ulong = 0x7545;
const QPN: libc::c_ulong = 0x7540;
const CONNECT: libc::c_ulong = 0x7541;
const DRAIN: libc::c_ulong = 0x7542;

const SEND: libc::c_ulong = 0x7546;
const STOP: libc::c_ulong = 0x7547;
const POST_RX: libc::c_ulong = 0x7548;
const RECV: libc::c_ulong = 0x7549;

/// Validate the logical range before mmap rounds it to whole host pages.
fn mapping_offset(
    receive: bool,
    len: usize,
    limit: usize,
    page: libc::c_long,
) -> Result<libc::off_t> {
    if len == 0 || len > limit * FRAME_SIZE || (receive && !len.is_multiple_of(FRAME_SIZE)) {
        return Err(Error::InvalidArgument("invalid UC arena length".into()));
    }
    if page <= 0 {
        return Err(Error::Transfer("invalid host page size".into()));
    }
    Ok(if receive { page } else { 0 })
}

/// The mapping stays live until both the queue and all buffer parts are gone.
struct Mapping {
    base: NonNull<u8>,
    len: usize,
}

// SAFETY: this is immutable metadata. Only disjoint HostBuf ranges access the bytes.
unsafe impl Send for Mapping {}
// SAFETY: the last owner alone unmaps the area.
unsafe impl Sync for Mapping {}

impl Mapping {
    /// The link retains this mapping, so the address cannot be recycled.
    fn span(&self, bytes: &[u8]) -> Option<u64> {
        let offset = bytes
            .as_ptr()
            .addr()
            .wrapping_sub(self.base.as_ptr().addr());
        (offset.is_multiple_of(FRAME_SIZE) && offset.saturating_add(bytes.len()) <= self.len)
            .then_some(((offset as u64) << 32) | bytes.len() as u64)
    }
}

impl Drop for Mapping {
    fn drop(&mut self) {
        // SAFETY: this is the original mmap range and no views survive.
        unsafe { libc::munmap(self.base.as_ptr().cast(), self.len) };
    }
}

/// A shared mapped send must prevent thawing until the last frame retires.
enum SendBuffer {
    Copied,
    Shared(Arc<HostBuf<()>>),
    Owned(HostBuf<()>),
}

/// A UC queue pair has one open file description for its entire lifetime.
pub struct RdmaLink {
    file: File,
    mapped: bool,
    staging: bool,
    local: Destination,
    state: State,
    tx: OnceLock<Arc<Mapping>>,
    rx: OnceLock<Arc<Mapping>>,
    sends: Posted<SendBuffer>,
    receives: Posted<HostBuf<()>>,
    receive_first: bool,
}

/// Opening reserves the inbound path before the destination exchange.
#[derive(Clone, Copy, PartialEq)]
enum State {
    Open,
    Ready,
    Connected,
    Failed,
}

/// A request owns its buffer until completion.
struct Request<B> {
    tag: u64,
    frames: usize,
    buffer: B,
}

/// Posted requests in descriptor order, with independent frame and WR limits.
struct Posted<B> {
    frames: usize,
    limit: usize,
    queue: VecDeque<Request<B>>,
}

impl<B> Posted<B> {
    /// Reserve all bookkeeping before the first transfer.
    fn new(capacity: u32, limit: usize) -> Self {
        Self {
            frames: 0,
            limit,
            queue: VecDeque::with_capacity(capacity as usize),
        }
    }

    /// Check capacity before handing a request to the kernel.
    fn reserve(&self, len: usize, depth: u32) -> Result<usize> {
        let frames = len.div_ceil(FRAME_SIZE);
        if frames == 0 || frames > self.limit {
            return Err(Error::InvalidArgument("invalid UC transfer length".into()));
        }
        if self.frames + frames > self.limit || self.queue.len() >= depth as usize {
            return Err(Error::Transfer("UC work queue full".into()));
        }
        Ok(frames)
    }

    /// Record a successful submission.
    fn push(&mut self, tag: u64, frames: usize, buffer: B) {
        self.frames += frames;
        self.queue.push_back(Request {
            tag,
            frames,
            buffer,
        });
    }

    /// DRAIN includes all later descriptors. Never release a partially sent request.
    fn completed(&self, pending: usize) -> bool {
        self.queue
            .front()
            .is_some_and(|first| pending <= self.frames - first.frames)
    }

    /// Retire the entire posted capacity, even for a short receive.
    fn retire(&mut self) -> Request<B> {
        let request = self.queue.pop_front().expect("checked nonempty queue");
        self.frames -= request.frames;
        request
    }
}

/// Opens a Linux service node specified as `/dev/tbuc-…@<local IPv4>`.
pub struct RdmaBackend {
    mapped: bool,
    staging: bool,
}

impl RdmaBackend {
    /// Service resolution is deferred until the local device name is known.
    pub fn new() -> Result<Self> {
        Ok(Self {
            mapped: false,
            staging: false,
        })
    }

    /// Request DMA arenas for collective pipelines and channel receives.
    /// Requires a driver supporting pre-connection TX mapping for groups.
    #[must_use]
    pub fn with_mapped_buffers(mut self, enabled: bool) -> Self {
        self.mapped = enabled;
        self
    }

    /// Reserve the single TX mapping for channel staging slots. With this
    /// enabled, `Channel::allocate_region` uses ordinary host storage.
    /// The channel cannot also map a caller-owned TX region.
    #[must_use]
    pub fn with_mapped_staging(mut self, enabled: bool) -> Self {
        self.staging = enabled;
        self
    }

    /// The service uses its bound path. Its local GID comes from the device name.
    #[must_use]
    pub fn with_sgid_index(self, _index: u8) -> Self {
        self
    }
}

/// Whether the kernel has published any Thunderbolt service nodes.
pub fn is_available() -> bool {
    fs::read_dir("/dev").is_ok_and(|mut entries| {
        entries.any(|e| {
            e.is_ok_and(|entry| {
                let name = entry.file_name();
                let name = name.as_encoded_bytes();
                name.starts_with(b"tbuc-")
                    && entry.file_type().is_ok_and(|kind| kind.is_char_device())
            })
        })
    })
}

/// Device failures have separate diagnostics from the TCP side channel.
fn transfer(error: &io::Error) -> Error {
    Error::Transfer(error.to_string())
}

/// Read an immediate integer from the `tb_uc` user ABI.
fn command(file: &File, op: libc::c_ulong, arg: u32) -> Result<i32> {
    // SAFETY: the tb_uc commands take immediate integers, never pointers.
    let result = unsafe { libc::ioctl(file.as_raw_fd(), op, libc::c_ulong::from(arg)) };
    if result < 0 {
        Err(transfer(&io::Error::last_os_error()))
    } else {
        Ok(result)
    }
}

impl Backend for RdmaBackend {
    type Link = RdmaLink;

    fn open(&mut self, device: &str) -> Result<RdmaLink> {
        let (path, ip) = device
            .rsplit_once('@')
            .ok_or_else(|| Error::Config("expected /dev/tbuc-…@local-IPv4".into()))?;
        let address: Ipv4Addr = ip
            .parse()
            .map_err(|_| Error::Config(format!("invalid local IPv4 address {ip}")))?;
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .map_err(|error| transfer(&error))?;
        if !file
            .metadata()
            .map_err(|error| transfer(&error))?
            .file_type()
            .is_char_device()
        {
            return Err(Error::Config(format!("{path} is not a UC device")));
        }
        // The driver reserves one descriptor for the ring sentinel. Ask for
        // usable capacity so a different ring size cannot overcommit the queue.
        let limit = (command(&file, DEPTH, 0)?.cast_unsigned() as usize).min(MAX_POSTED_FRAMES);
        if limit == 0 {
            return Err(Error::Transfer("empty UC ring".into()));
        }

        let local = Destination {
            local_id: 0,
            queue_pair_number: command(&file, QPN, 0)?,
            packet_sequence_number: PSN.cast_signed(),
            gid: Gid::from_bytes(address.to_ipv6_mapped().octets()),
        };
        Ok(RdmaLink {
            file,
            mapped: self.mapped,
            staging: self.staging,
            local,
            state: State::Open,
            tx: OnceLock::new(),
            rx: OnceLock::new(),
            sends: Posted::new(MAX_SEND_WR, limit),
            receives: Posted::new(MAX_RECV_WR, limit),
            receive_first: true,
        })
    }
}

impl Drop for RdmaLink {
    fn drop(&mut self) {
        if self.tx.get().is_some() || self.rx.get().is_some() {
            // A VMA can outlive the fd. Drain before releasing frozen sends.
            let _ = command(&self.file, STOP, 0);
        }
    }
}

impl RdmaLink {
    /// Map the connected endpoint's one reusable TX arena. Split at 4096-byte
    /// boundaries for simultaneous sends. Unaligned parts use ordinary writes.
    pub fn map_send(&self, len: usize) -> Result<<Self as Link>::Buf> {
        self.require(State::Connected)?;
        self.map(len, false)
    }

    /// Select explicit RX posting before INIT. All receives must be whole
    /// frames split from this buffer. Only repost a part once the consumer
    /// releases it. Ordinary links continue to use read and automatic credits.
    pub fn map_recv(&self, len: usize) -> Result<<Self as Link>::Buf> {
        self.require(State::Open)?;
        self.map(len, true)
    }

    /// A page offset of one selects the RX allocation in the driver.
    fn map(&self, len: usize, receive: bool) -> Result<HostBuf<()>> {
        let (mapping, limit) = if receive {
            (&self.rx, self.receives.limit)
        } else {
            (&self.tx, self.sends.limit)
        };
        if mapping.get().is_some() {
            return Err(Error::InvalidArgument("duplicate UC mapping".into()));
        }
        // SAFETY: sysconf reads a process-independent system parameter.
        let offset = mapping_offset(receive, len, limit, unsafe {
            libc::sysconf(libc::_SC_PAGESIZE)
        })?;
        // SAFETY: the device supplies exclusive zeroed pages on its first shared
        // mapping. No address hint, fixed mapping or caller-owned range is used.
        let ptr = unsafe {
            libc::mmap(
                std::ptr::null_mut(),
                len,
                libc::PROT_READ | libc::PROT_WRITE,
                libc::MAP_SHARED,
                self.file.as_raw_fd(),
                offset,
            )
        };
        if ptr == libc::MAP_FAILED {
            return Err(transfer(&io::Error::last_os_error()));
        }
        let Some(base) = NonNull::new(ptr.cast()) else {
            // SAFETY: release a successful but unusable address-zero mapping.
            unsafe { libc::munmap(ptr, len) };
            return Err(Error::Transfer("null UC mapping".into()));
        };
        let owner = Arc::new(Mapping { base, len });
        mapping
            .set(owner.clone())
            .map_err(|_| Error::InvalidArgument("duplicate UC mapping".into()))?;
        // SAFETY: the owner keeps the VMA alive. Only this exclusive buffer
        // and its parts expose the allocation. The queue retains every posted
        // range until completion or synchronous shutdown.
        unsafe { HostBuf::register(base, len, owner, ()) }
    }

    /// Only a fresh connection may resume after a failed transfer.
    fn require(&self, expected: State) -> Result<()> {
        if self.state == expected {
            Ok(())
        } else {
            Err(Error::Transfer("invalid UC queue state".into()))
        }
    }

    /// Hand off a complete mapped range, stopping DMA on any partial post.
    fn post_span(&mut self, op: libc::c_ulong, span: u64) -> Result<()> {
        // SAFETY: the ioctl argument is an immediate offset and length.
        let n = unsafe { libc::ioctl(self.file.as_raw_fd(), op, span) };
        if n >= 0 && u64::from(n.cast_unsigned()) == span & 0xffff_ffff {
            return Ok(());
        }
        let error = if n < 0 {
            transfer(&io::Error::last_os_error())
        } else {
            Error::Transfer("partial mapped UC post".into())
        };
        self.state = State::Failed;
        let _ = command(&self.file, STOP, 0);
        Err(error)
    }

    /// Return the frame charge and whether the controller still uses the buffer.
    fn send(&mut self, bytes: &[u8]) -> Result<(usize, bool)> {
        self.require(State::Connected)?;

        let frames = self.sends.reserve(bytes.len(), MAX_SEND_WR)?;
        if let Some(span) = self.tx.get().and_then(|area| area.span(bytes)) {
            self.post_span(SEND, span)?;
            return Ok((frames, true));
        }
        loop {
            match self.file.write(bytes) {
                Ok(n) if n == bytes.len() => return Ok((frames, false)),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => (),
                // Reservation already accounts for every descriptor in flight.
                // EAGAIN here means driver and queue accounting disagree. Callers
                // have handed off ownership and cannot retry this post.
                result => {
                    self.state = State::Failed;
                    return Err(match result {
                        Err(error) => transfer(&error),
                        Ok(_) => Error::Transfer("incomplete UC write".into()),
                    });
                }
            }
        }
    }

    /// Advance one FIFO, trying the opposite direction first next time.
    fn advance(
        &mut self,
        pending: &mut Option<usize>,
        done: &mut impl FnMut(u64, Option<(HostBuf<()>, usize)>),
    ) -> Result<bool> {
        for receive in [self.receive_first, !self.receive_first] {
            if receive {
                let Some(front) = self.receives.queue.front_mut() else {
                    continue;
                };
                let result = if self.rx.get().is_some() {
                    // Only inspect metadata while the NIC owns the slot.
                    let capacity = front.frames * FRAME_SIZE;
                    // SAFETY: RECV takes the posted capacity as an immediate integer.
                    let n = unsafe { libc::ioctl(self.file.as_raw_fd(), RECV, capacity) };
                    usize::try_from(n).map_err(|_| io::Error::last_os_error())
                } else {
                    self.file.read(&mut front.buffer)
                };
                let len = match result {
                    Err(e)
                        if matches!(
                            e.kind(),
                            io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
                        ) =>
                    {
                        continue;
                    }
                    result => result.map_err(|error| transfer(&error))?,
                };
                if len.div_ceil(FRAME_SIZE) != front.frames {
                    return Err(Error::Transfer("UC receive frame count mismatch".into()));
                }
                let request = self.receives.retire();
                self.receive_first = false;
                done(request.tag, Some((request.buffer, len)));
                return Ok(true);
            }
            if !self.sends.queue.is_empty() {
                // No submissions can interleave with poll. One snapshot
                // covers this entire batch, even across receive callbacks.
                let count = if let Some(count) = *pending {
                    count
                } else {
                    let count = command(&self.file, DRAIN, 0)?.cast_unsigned() as usize;
                    *pending = Some(count);
                    count
                };
                if self.sends.completed(count) {
                    let request = self.sends.retire();
                    self.receive_first = true;
                    let returned = match request.buffer {
                        SendBuffer::Owned(buf) => Some((buf, 0)),
                        SendBuffer::Shared(hold) => {
                            drop(hold);
                            None
                        }
                        SendBuffer::Copied => None,
                    };
                    done(request.tag, returned);
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }
}

impl Link for RdmaLink {
    type Buf = HostBuf<()>;
    type Frozen = Arc<Self::Buf>;
    // Retire the firmware tunnel while the Apple queues are still alive.
    const CLOSE_FIRST: bool = true;
    const PAD_FINAL_FRAME: bool = true;
    const OWN_RING_SENDS: bool = true;

    fn direct_send(&self, buf: &Self::Buf) -> bool {
        self.tx.get().is_some_and(|area| area.span(buf).is_some())
    }

    fn arena(&self, bytes: usize, receive: bool) -> Result<Option<Self::Buf>> {
        if !self.mapped {
            return Ok(None);
        }
        if !receive && matches!(self.state, State::Connected) {
            // The one TX mapping already belongs to the staging slots.
            if self.staging && self.tx.get().is_some() {
                return Ok(None);
            }
            return self.map_send(bytes).map(Some);
        }
        self.require(State::Open)?;
        self.map(bytes, receive).map(Some)
    }

    fn staging_arena(&self, bytes: usize) -> Result<Option<Self::Buf>> {
        if !self.staging {
            return Ok(None);
        }
        self.require(State::Open)?;
        self.map(bytes, false).map(Some)
    }

    fn alloc(_: &[&Self], len: usize) -> Result<Self::Buf> {
        HostBuf::alloc(len, ())
    }

    unsafe fn register<O: Send + 'static>(
        links: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<Self::Buf> {
        if links.is_empty() {
            return Err(Error::InvalidArgument("no link to register with".into()));
        }
        // SAFETY: the registration caller transfers exclusive access until owner drops.
        unsafe { HostBuf::register(base, len, owner, ()) }
    }

    fn split(buf: Self::Buf, mid: usize) -> (Self::Buf, Self::Buf) {
        HostBuf::split(buf, mid)
    }

    fn unsplit(head: Self::Buf, tail: Self::Buf) -> Result<Self::Buf, (Self::Buf, Self::Buf)> {
        HostBuf::unsplit(head, tail)
    }

    fn can_post(&self, _: &Self::Buf) -> bool {
        true
    }

    fn frozen_bytes(buf: &Self::Frozen) -> &[u8] {
        &buf[..]
    }

    fn freeze(buf: Self::Buf) -> Self::Frozen {
        Arc::new(buf)
    }

    fn try_thaw(buf: Self::Frozen) -> Result<Self::Buf, Self::Frozen> {
        Arc::try_unwrap(buf)
    }

    fn posted_frames(&self) -> (usize, usize) {
        (self.sends.limit, self.receives.limit)
    }

    fn destination(&self) -> Result<Destination> {
        Ok(self.local)
    }

    fn init(&mut self) -> Result<()> {
        self.require(State::Open)?;
        self.state = State::Ready;
        Ok(())
    }

    fn connect(&mut self, remote: &Destination) -> Result<()> {
        self.require(State::Ready)?;
        self.state = State::Failed;
        let number = u32::try_from(remote.queue_pair_number)
            .map_err(|_| Error::Protocol("invalid UC queue number".into()))?;
        command(&self.file, CONNECT, number)?;

        self.state = State::Connected;
        Ok(())
    }

    fn check(&self) -> Result<()> {
        self.require(State::Connected)?;
        command(&self.file, DRAIN, 0).map(drop)
    }

    fn post_send(&mut self, buf: &Self::Frozen, tag: u64) -> Result<()> {
        let (frames, direct) = self.send(buf)?;
        let hold = if direct {
            SendBuffer::Shared(buf.clone())
        } else {
            SendBuffer::Copied
        };
        self.sends.push(tag, frames, hold);
        Ok(())
    }

    fn post_send_single(&mut self, buf: Self::Buf, tag: u64) -> Result<Option<Self::Frozen>> {
        let (frames, _) = self.send(&buf)?;
        self.sends.push(tag, frames, SendBuffer::Owned(buf));
        Ok(None)
    }

    fn post_recv(&mut self, buf: Self::Buf, tag: u64) -> Result<()> {
        self.require(State::Connected)?;

        let frames = self.receives.reserve(buf.len(), MAX_RECV_WR)?;
        if let Some(area) = self.rx.get() {
            let span = area
                .span(&buf)
                .filter(|_| buf.len().is_multiple_of(FRAME_SIZE))
                .ok_or_else(|| {
                    Error::InvalidArgument("expected whole frames in the RX mapping".into())
                })?;
            self.post_span(POST_RX, span)?;
        }
        self.receives.push(tag, frames, buf);
        Ok(())
    }

    fn poll(
        &mut self,
        max: usize,
        mut done: impl FnMut(u64, Option<(Self::Buf, usize)>),
    ) -> Result<usize> {
        self.require(State::Connected)?;
        let mut pending = None;
        for count in 0..max {
            match self.advance(&mut pending, &mut done) {
                Ok(true) => (),
                Ok(false) => return Ok(count),
                Err(error) => {
                    self.state = State::Failed;
                    return Err(error);
                }
            }
        }
        Ok(max)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::assert_matches;
    use std::os::fd::OwnedFd;
    use std::os::unix::net::UnixStream;

    /// The frame limit and span checks are independent of the VMA granule.
    #[test]
    fn host_pages_and_frame_limits() {
        for page in [4096, 16384, 65536] {
            for frames in [1, 3, 9, MAX_POSTED_FRAMES] {
                let len = frames * FRAME_SIZE;
                assert_eq!(
                    mapping_offset(true, len, MAX_POSTED_FRAMES, page).unwrap(),
                    page
                );
                assert_eq!(
                    mapping_offset(false, len, MAX_POSTED_FRAMES, page).unwrap(),
                    0
                );
                let mut bytes = vec![0u8; len.next_multiple_of(usize::try_from(page).unwrap()) + 1];
                // The test borrows heap storage instead of a real mapping.
                let area = std::mem::ManuallyDrop::new(Mapping {
                    base: NonNull::new(bytes.as_mut_ptr()).unwrap(),
                    len,
                });
                assert!(area.span(&bytes[len - FRAME_SIZE..len]).is_some());
                assert!(area.span(&bytes[len - FRAME_SIZE..=len]).is_none());
                assert!(area.span(&bytes[len..=len]).is_none());
            }
            assert!(mapping_offset(true, 1024 * FRAME_SIZE, MAX_POSTED_FRAMES, page).is_err());
        }
    }

    /// The last descriptor fits, even when its VMA needs a partial final page.
    #[test]
    #[ignore = "requires a loaded tb_uc_loop on Linux"]
    fn full_mapped_arenas() -> Result<()> {
        let node = "/dev/tbuc-loop@127.0.0.1";
        let mut backend = RdmaBackend::new()?.with_mapped_buffers(true);
        let mut link = backend.open(node)?;
        let mut peer = backend.open(node)?;
        let len = link.receives.limit * FRAME_SIZE;
        assert!(link.map_recv(len + FRAME_SIZE).is_err());
        let rx = link.map_recv(len)?;
        let tx = link.arena(len, false)?.expect("mapped transmit arena");
        link.init()?;
        peer.init()?;
        link.connect(&peer.destination()?)?;
        peer.connect(&link.destination()?)?;
        drop(link);
        assert!(rx.iter().chain(tx.iter()).all(|&b| b == 0));
        Ok(())
    }

    /// A frame-limited queue recovers exactly the credit of its front message.
    #[test]
    fn fifo_capacity_tracks_frames_and_requests() {
        let mut posted = Posted::new(2, MAX_POSTED_FRAMES);
        let full = FRAME_SIZE * MAX_POSTED_FRAMES;
        assert_matches!(posted.reserve(0, 2), Err(Error::InvalidArgument(_)));
        assert_matches!(posted.reserve(full + 1, 2), Err(Error::InvalidArgument(_)));

        let frames = posted.reserve(full - FRAME_SIZE, 2).unwrap();
        posted.push(1, frames, ());
        assert_matches!(posted.reserve(FRAME_SIZE + 1, 2), Err(Error::Transfer(_)));
        posted.push(2, posted.reserve(1, 2).unwrap(), ());
        assert_eq!(posted.retire().tag, 1);
        assert_eq!(posted.frames, 1);

        posted.push(3, posted.reserve(1, 2).unwrap(), ());
        assert_matches!(posted.reserve(1, 2), Err(Error::Transfer(_)));
        assert_eq!(posted.retire().tag, 2);
        assert_eq!(posted.retire().tag, 3);
        assert_eq!(posted.frames, 0);
    }

    /// One DRAIN sample may retire several complete requests but no partial one.
    #[test]
    fn completion_prefix_excludes_partial_sends() {
        let mut posted = Posted::new(3, 8);
        posted.push(1, 3, ());
        posted.push(2, 2, ());
        posted.push(3, 3, ());
        assert!(!posted.completed(6));
        assert!(posted.completed(5));
        assert!(posted.completed(3));
        assert_eq!(posted.retire().tag, 1);
        assert!(!posted.completed(4));
        assert!(posted.completed(3));
        assert_eq!(posted.retire().tag, 2);
        assert!(!posted.completed(1));
        assert!(posted.completed(0));
        assert_eq!(posted.retire().tag, 3);
        assert!(!posted.completed(0));
    }

    /// Simulate an unexpected EAGAIN after a successful reservation.
    #[test]
    fn backpressure_after_reservation_is_a_transfer_failure() {
        let (mut writer, _reader) = UnixStream::pair().unwrap();
        writer.set_nonblocking(true).unwrap();
        while writer.write(&[0; FRAME_SIZE]).is_ok() {}
        assert_eq!(
            writer.write(&[1]).unwrap_err().kind(),
            io::ErrorKind::WouldBlock
        );

        let mut link = RdmaLink {
            file: File::from(OwnedFd::from(writer)),
            mapped: false,
            staging: false,
            local: Destination::NONE,
            state: State::Connected,
            tx: OnceLock::new(),
            rx: OnceLock::new(),
            sends: Posted::new(1, 1),
            receives: Posted::new(1, 1),
            receive_first: true,
        };
        let buf = HostBuf::alloc(1, ()).unwrap();
        assert_matches!(link.post_send_single(buf, 1), Err(Error::Transfer(_)));
        assert!(link.state == State::Failed);
        assert!(link.sends.queue.is_empty());
    }

    /// The software controller completes synchronously. Cycle through all
    /// descriptors so the next ordinary write reuses a mapped descriptor.
    #[test]
    #[ignore = "requires a loaded tb_uc_loop on Linux"]
    fn mapped_sends_hold_and_release_their_views() -> Result<()> {
        let node = "/dev/tbuc-loop@127.0.0.1";
        let mut tx = RdmaBackend::new()?.open(node)?;
        let mut rx = RdmaBackend::new()?.open(node)?;
        tx.init()?;
        rx.init()?;
        tx.connect(&rx.destination()?)?;
        rx.connect(&tx.destination()?)?;

        let arena = tx.map_send(3 * FRAME_SIZE)?;
        assert!(tx.map_send(FRAME_SIZE).is_err());
        let (mut first, rest) = RdmaLink::split(arena, FRAME_SIZE);
        let (mut tail, _) = RdmaLink::split(rest, FRAME_SIZE + 1);
        assert!(first.iter().all(|&b| b == 0));
        first.fill(19);
        tail.fill(23);

        // The raw ioctl sees the page-rounded VMA. Safe buffers above
        // expose only the requested bytes, including on larger pages.
        // SAFETY: sysconf reads a process-independent system parameter.
        let page = unsafe { libc::sysconf(libc::_SC_PAGESIZE) }.cast_unsigned();
        let outside = 12288_u64.next_multiple_of(page);
        // Invalid spans must leave the queue usable.
        for (offset, len) in [(0_u64, 0), (1, 1), (outside - 4096, 4097), (0xffff_f000, 1)] {
            // SAFETY: UC_SEND takes a packed integer, never a pointer.
            let rc = unsafe { libc::ioctl(tx.file.as_raw_fd(), SEND, (offset << 32) | len) };
            assert_eq!(rc, -1);
            assert_eq!(
                io::Error::last_os_error().raw_os_error(),
                Some(libc::EINVAL)
            );
        }

        let frozen = RdmaLink::freeze(tail);
        tx.post_send(&frozen, 1)?;
        let frozen = RdmaLink::try_thaw(frozen).unwrap_err();
        assert_eq!(
            tx.poll(1, |tag, buf| {
                assert_eq!(tag, 1);
                assert!(buf.is_none());
            })?,
            1
        );
        let tail =
            RdmaLink::try_thaw(frozen).map_err(|_| Error::Transfer("buffer still held".into()))?;
        let mut output = vec![0; tail.len()];
        assert_eq!(
            rx.file.read(&mut output).map_err(|e| transfer(&e))?,
            tail.len()
        );
        assert_eq!(&output, &*tail);

        // Wrap to descriptor zero and ensure it no longer references the arena.
        let fill = vec![37; (tx.sends.limit - 2) * FRAME_SIZE];
        tx.file.write_all(&fill).map_err(|e| transfer(&e))?;
        assert_eq!(command(&tx.file, DRAIN, 0)?, 0);
        let mut received = vec![0; fill.len()];
        rx.file
            .read_exact(&mut received)
            .map_err(|e| transfer(&e))?;
        assert_eq!(received, fill);
        tx.file.write_all(&[9; 32]).map_err(|e| transfer(&e))?;
        rx.file
            .read_exact(&mut output[..32])
            .map_err(|e| transfer(&e))?;
        assert_eq!(&output[..32], &[9; 32]);
        assert!(tail.iter().all(|&b| b == 23));
        assert_eq!(command(&tx.file, DRAIN, 0)?, 0);

        // Close before polling. The frozen range must remain usable afterwards.
        let frozen = RdmaLink::freeze(first);
        tx.post_send(&frozen, 2)?;
        drop(tx);
        let mut first =
            RdmaLink::try_thaw(frozen).map_err(|_| Error::Transfer("buffer still held".into()))?;
        first.fill(27);
        assert!(tail.iter().all(|&b| b == 23));
        Ok(())
    }

    /// Hold one mapped slot while a different one cycles past ring wrap.
    #[test]
    #[ignore = "requires a loaded tb_uc_loop on Linux"]
    fn mapped_receive_only_reuses_reposted_slots() -> Result<()> {
        let node = "/dev/tbuc-loop@127.0.0.1";
        let mut tx = RdmaBackend::new()?.open(node)?;
        let mut rx = RdmaBackend::new()?.open(node)?;
        let arena = rx.map_recv(2 * FRAME_SIZE)?;
        let mut slots = RdmaLink::split(arena, FRAME_SIZE);
        tx.init()?;
        rx.init()?;
        tx.connect(&rx.destination()?)?;
        rx.connect(&tx.destination()?)?;

        let unrelated = RdmaLink::alloc(&[&rx], FRAME_SIZE)?;
        assert_matches!(rx.post_recv(unrelated, 0), Err(Error::InvalidArgument(_)));
        let rx_limit = rx.receives.limit;
        let mut exchange = |slot: HostBuf<()>, byte: u8| -> Result<_> {
            let ptr = slot.as_ptr();
            rx.post_recv(slot, u64::from(byte))?;
            assert_eq!(rx.poll(1, |_, _| unreachable!())?, 0);
            tx.file.write_all(&[byte; 17]).map_err(|e| transfer(&e))?;
            assert_eq!(command(&tx.file, DRAIN, 0)?, 0);
            let mut arrived = None;
            let count = rx.poll(1, |tag, buf| {
                assert_eq!(tag, u64::from(byte));
                arrived = buf;
            })?;
            assert_eq!(count, 1);
            let (buf, len) =
                arrived.ok_or_else(|| Error::Transfer("missing RX completion".into()))?;
            assert_eq!(buf.as_ptr(), ptr);
            assert_eq!(&buf[..len], &[byte; 17]);
            Ok(buf)
        };

        slots.0 = exchange(slots.0, 43)?;
        for i in 0..=rx_limit {
            slots.1 = exchange(slots.1, i.to_le_bytes()[0])?;
        }
        rx.post_recv(slots.1, 9)?;
        drop(rx);
        assert_eq!(&slots.0[..17], &[43; 17]);
        Ok(())
    }

    /// Reject configuration errors before a path can be allocated.
    #[test]
    fn malformed_addresses_do_not_open_a_device() {
        for name in ["", "/dev/tbuc-loop", "/dev/tbuc-loop@x"] {
            assert_matches!(
                RdmaBackend::new().unwrap().open(name).err(),
                Some(Error::Config(_))
            );
        }
        assert_eq!(crate::SizeClasses::detect(), crate::SizeClasses::Enabled);
    }
}
