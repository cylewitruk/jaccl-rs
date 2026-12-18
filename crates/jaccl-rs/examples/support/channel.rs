//! Shared configuration and registered buffers for two-rank channel examples.

use std::alloc::{self, Layout};
use std::env;
use std::error::Error;
use std::ptr::NonNull;

use jaccl_rs::channel::HEADER_BYTES;
use jaccl_rs::wire::FRAME_SIZE;
use jaccl_rs::{Channel, ChannelOptions, Lease, Sent};
use jaccl_rs::{Link, RdmaLink};

/// The provider owns the registered range.
type RegisteredBuf = <RdmaLink as Link>::Buf;

/// Fallible benchmark setup or exchange.
pub type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

/// Parse a fixed-size list of byte counts or iteration counts.
pub fn sizes<const N: usize>(name: &str) -> Result<Option<[usize; N]>> {
    let Some(value) = env::var_os(name) else {
        return Ok(None);
    };
    let fields = value
        .to_str()
        .ok_or("expected numeric settings")?
        .split(',')
        .map(str::parse)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(Some(fields.try_into().map_err(|_| {
        format!("{name} needs {N} comma-separated values")
    })?))
}

/// Receive slots are specified in rank order, with replies first.
pub fn options(
    rank: usize,
    max_recv_payload: usize,
    defaults: [usize; 2],
    depth: usize,
) -> Result<(ChannelOptions, [usize; 2])> {
    let slots = sizes("JACCL_CHANNEL_SLOTS")?.unwrap_or(defaults);
    let recv_slots = env::var("JACCL_CHANNEL_DEPTH").map_or(Ok(depth), |value| value.parse())?;
    let options = ChannelOptions {
        max_recv_payload,
        recv_slot_bytes: Some(*slots.get(rank).ok_or("expected two ranks")?),
        recv_slots,
        send_slots: 32,
        ..ChannelOptions::default()
    };
    Ok((options, slots))
}

/// Location of the receive arena and observed registered-path deliveries.
#[derive(Default)]
pub struct Slots {
    /// Address of the first slot, used only for comparison.
    base: usize,
    /// Bytes in one receive slot.
    stride: usize,
    /// Total bytes in the arena.
    bytes: usize,
    /// Messages delivered in the original slot.
    pub direct: usize,
    /// Messages delivered in a separate buffer.
    pub staged: usize,
}

impl Slots {
    /// Record the exact range registered for receives.
    pub fn new(ptr: NonNull<u8>, stride: usize, bytes: usize) -> Self {
        Self {
            base: ptr.as_ptr().addr(),
            stride,
            bytes,
            ..Self::default()
        }
    }

    /// Check the actual payload address against the registered slot layout.
    pub fn observe(&mut self, lease: &Lease) -> Result<Option<usize>> {
        self.record(lease.as_ptr().addr(), lease.len(), lease.in_slot())
    }

    /// Return the GPU buffer offset only for a payload contained in one slot.
    fn record(&mut self, address: usize, len: usize, in_slot: bool) -> Result<Option<usize>> {
        let offset = address.wrapping_sub(self.base);
        let in_arena = offset < self.bytes;
        if in_arena != in_slot
            || (in_arena
                && (offset % self.stride != HEADER_BYTES || len > self.stride - HEADER_BYTES))
        {
            return Err("lease does not match the receive arena".into());
        }
        if in_arena {
            self.direct += 1;
        } else {
            self.staged += 1;
        }
        Ok(in_arena.then_some(offset))
    }
}

/// Page-aligned, zeroed heap memory, freed once its registration is gone.
pub struct Memory {
    /// Start of the allocation.
    ptr: NonNull<u8>,
    /// Original size and alignment for deallocation.
    layout: Layout,
}

// SAFETY: plain heap memory, which any thread may free.
unsafe impl Send for Memory {}

impl Drop for Memory {
    fn drop(&mut self) {
        // SAFETY: allocated with this layout by `alloc_zeroed`, freed once.
        unsafe { alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// `len` zeroed, page-aligned bytes.
pub fn allocate(len: usize) -> Result<(NonNull<u8>, Memory)> {
    let layout = Layout::from_size_align(len.max(1), 16 << 10)?;
    // SAFETY: the layout's size is non-zero.
    let ptr = NonNull::new(unsafe { alloc::alloc_zeroed(layout) }).ok_or("out of memory")?;
    Ok((ptr, Memory { ptr, layout }))
}

/// `len` zeroed bytes registered with `channel`, filled with `fill` after
/// the header.
pub fn registered(channel: &Channel, len: usize, fill: u8) -> Result<RegisteredBuf> {
    // Cover the last frame in the Apple registration even when the work
    // request ends earlier. The negotiated wire length remains unchanged.
    let bytes = channel.region_bytes(len).unwrap_or(HEADER_BYTES + len);
    let (ptr, memory) = allocate(bytes.next_multiple_of(FRAME_SIZE))?;
    // SAFETY: the memory is valid until its owner is dropped, after the
    // registration, and only reached through the buffer.
    let mut buf = unsafe { Channel::register(&[channel], ptr, memory.layout.size(), memory) }?;
    buf[HEADER_BYTES..].fill(fill);
    Ok(buf)
}

/// A registered buffer, idle or held by a send.
pub enum Held {
    /// Ready to reuse.
    Idle(RegisteredBuf),
    /// Waiting for the channel to release the buffer.
    Sending(Sent),
}

impl Held {
    /// The buffer, once no send holds it.
    pub fn take(self, channel: &Channel) -> Result<RegisteredBuf> {
        match self {
            Self::Idle(buf) => Ok(buf),
            Self::Sending(sent) => Ok(channel.reclaim(sent, None)?),
        }
    }
}

/// Only an exact slot payload may be used as a Metal buffer offset.
#[test]
fn check_slot_offsets() -> Result {
    let stride = 4096;
    let (ptr, _owner) = allocate(2 * stride)?;
    let mut slots = Slots::new(ptr, stride, 2 * stride);
    let base = ptr.as_ptr().addr();
    let last = base + stride + HEADER_BYTES;
    let capacity = stride - HEADER_BYTES;
    assert_eq!(
        slots.record(last, capacity, true)?,
        Some(stride + HEADER_BYTES)
    );
    assert_eq!(slots.record(base + 2 * stride, 1, false)?, None);
    assert!(slots.record(last, capacity + 1, true).is_err());
    assert!(slots.record(last, 1, false).is_err());
    assert!(slots.record(last + 1, 1, true).is_err());
    assert!(slots.record(base, 1, true).is_err());
    assert!(slots.record(base + 2 * stride, 1, true).is_err());
    assert_eq!((slots.direct, slots.staged), (1, 1));
    Ok(())
}
