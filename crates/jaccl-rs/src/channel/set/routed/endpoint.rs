//! A logical queue pair. Only the progress thread touches hardware.
//! Posting transfers ownership, including for registered caller memory.

use std::collections::VecDeque;
use std::ptr::NonNull;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use crate::channel::HEADER_BYTES;
use crate::channel::protocol::Header;
use crate::host::HostBuf;
use crate::wire::{MAX_RECV_WR, MAX_SEND_WR};
use crate::{Destination, Error, Link, Result};

/// Host memory shared between the local application and the forwarding thread.
type Buffer = HostBuf<()>;

/// A send keeps its owner's registration alive until the hop accepts the bytes.
pub enum SendBuffer {
    /// Fast path for a single send.
    Owned(Buffer),
    /// An explicitly shared send.
    Shared(Arc<Buffer>),
}

impl SendBuffer {
    /// Omit the logical slot's frame padding. Only physical slots need padding.
    pub fn packet(&self) -> Result<&[u8]> {
        let bytes: &[u8] = match self {
            Self::Owned(buf) => buf,
            Self::Shared(buf) => buf,
        };
        let header = Header::decode(bytes)?;
        Ok(&bytes[..HEADER_BYTES + header.segment_len])
    }
}

/// A receive returns its slot. A shared send returns only the work ID.
type Completion = (u64, Option<(Buffer, usize)>);

/// End-to-end channel credits bound these queues, independently per pair.
struct Queues {
    sends: VecDeque<(u64, SendBuffer)>,
    posted: VecDeque<(u64, Buffer)>,
    done: VecDeque<Completion>,
}

/// One application peer and its worker exchange buffers here.
pub struct Endpoint {
    queues: Mutex<Queues>,
    sending: AtomicBool,
    ready: AtomicBool,
}

impl Endpoint {
    /// Allocate once, outside the poll loop.
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            queues: Mutex::new(Queues {
                sends: VecDeque::with_capacity(MAX_SEND_WR as usize),
                posted: VecDeque::with_capacity(MAX_RECV_WR as usize),
                done: VecDeque::with_capacity((MAX_SEND_WR + MAX_RECV_WR) as usize),
            }),
            sending: AtomicBool::new(false),
            ready: AtomicBool::new(false),
        })
    }

    /// The flags avoid locking empty queues. Clear them only under the lock.
    fn lock(&self) -> MutexGuard<'_, Queues> {
        self.queues.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Submit one logical segment.
    fn submit(&self, tag: u64, buf: SendBuffer) {
        let mut queues = self.lock();
        queues.sends.push_back((tag, buf));
        self.sending.store(true, Ordering::Release);
    }

    /// Take one pending send in posting order.
    pub fn take(&self) -> Option<(u64, SendBuffer)> {
        if !self.sending.load(Ordering::Acquire) {
            return None;
        }
        let mut queues = self.lock();
        let send = queues.sends.pop_front();
        self.sending
            .store(!queues.sends.is_empty(), Ordering::Release);
        send
    }

    /// Return the original buffer once the first hop has staged its bytes.
    pub fn sent(&self, tag: u64, buf: SendBuffer) {
        let returned = match buf {
            SendBuffer::Owned(buf) => Some((buf, 0)),
            SendBuffer::Shared(buf) => {
                drop(buf);
                None
            }
        };
        let mut queues = self.lock();
        queues.done.push_back((tag, returned));
        self.ready.store(true, Ordering::Release);
    }

    /// Deliver only into an already posted logical receive. The sender
    /// reserved this credit before the packet entered the network.
    pub fn receive(&self, bytes: &[u8]) -> Result<()> {
        let (tag, mut buf) = self
            .lock()
            .posted
            .pop_front()
            .ok_or_else(|| Error::Protocol("uncredited routed segment".into()))?;
        let len = buf.len();
        if bytes.len() > len || HEADER_BYTES + Header::decode(bytes)?.segment_len != bytes.len() {
            return Err(Error::Protocol("bad routed segment length".into()));
        }
        buf[..bytes.len()].copy_from_slice(bytes);
        // Padding is private to the slot. Channel claims expose only segment_len.
        self.lock().done.push_back((tag, Some((buf, len))));
        self.ready.store(true, Ordering::Release);
        Ok(())
    }
}

/// Logical channel transport over a shared set of physical queue pairs.
/// Registered regions and leases refer to host slots at the endpoint.
pub struct RoutedLink(pub(super) Arc<Endpoint>);

impl Link for RoutedLink {
    type Buf = Buffer;
    type Frozen = Arc<Buffer>;

    fn alloc(_: &[&Self], len: usize) -> Result<Buffer> {
        Buffer::alloc(len, ())
    }

    unsafe fn register<O: Send + 'static>(
        _: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<Buffer> {
        // SAFETY: the caller grants exclusive access for the owner's lifetime.
        unsafe { Buffer::register(base, len, owner, ()) }
    }

    fn split(buf: Buffer, mid: usize) -> (Buffer, Buffer) {
        Buffer::split(buf, mid)
    }

    fn unsplit(head: Buffer, tail: Buffer) -> Result<Buffer, (Buffer, Buffer)> {
        Buffer::unsplit(head, tail)
    }

    fn can_post(&self, _: &Buffer) -> bool {
        true
    }

    fn frozen_bytes(buf: &Self::Frozen) -> &[u8] {
        buf
    }

    fn freeze(buf: Buffer) -> Self::Frozen {
        Arc::new(buf)
    }

    fn try_thaw(buf: Self::Frozen) -> Result<Buffer, Self::Frozen> {
        Arc::try_unwrap(buf)
    }

    fn destination(&self) -> Result<Destination> {
        Ok(Destination::NONE)
    }

    fn init(&mut self) -> Result<()> {
        Ok(())
    }

    fn connect(&mut self, remote: &Destination) -> Result<()> {
        if *remote != Destination::NONE {
            return Err(Error::Protocol("expected a logical endpoint".into()));
        }
        Ok(())
    }

    fn check(&self) -> Result<()> {
        // Failures are latched by the shared channel failure domain.
        Ok(())
    }

    fn post_send(&mut self, buf: &Self::Frozen, tag: u64) -> Result<()> {
        self.0.submit(tag, SendBuffer::Shared(Arc::clone(buf)));
        Ok(())
    }

    fn post_send_single(&mut self, buf: Buffer, tag: u64) -> Result<Option<Self::Frozen>> {
        self.0.submit(tag, SendBuffer::Owned(buf));
        Ok(None)
    }

    fn post_recv(&mut self, buf: Buffer, tag: u64) -> Result<()> {
        self.0.lock().posted.push_back((tag, buf));
        Ok(())
    }

    fn poll(
        &mut self,
        max: usize,
        mut complete: impl FnMut(u64, Option<(Buffer, usize)>),
    ) -> Result<usize> {
        if !self.0.ready.load(Ordering::Acquire) {
            return Ok(0);
        }
        let mut queues = self.0.lock();
        let count = max.min(queues.done.len());
        for (tag, result) in queues.done.drain(..count) {
            complete(tag, result);
        }
        self.0
            .ready
            .store(!queues.done.is_empty(), Ordering::Release);
        Ok(count)
    }
}
