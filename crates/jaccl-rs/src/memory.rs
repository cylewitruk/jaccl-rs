//! Application memory and the transfer boundary to CPU-visible protocol slots.
//!
//! The transport owns its slots. The application owns the source and sink,
//! which may reside on an accelerator without a CPU address. The transfer
//! methods are synchronization points. An asynchronous implementation must
//! wait for the producer before reading, and finish using the borrowed slot
//! before returning, even on error.

use core::mem::MaybeUninit;

use crate::{Error, Result};

/// Read a logical byte range into an exclusive transport slot.
pub trait Source {
    /// Number of initialized bytes available to send.
    fn byte_len(&self) -> usize;

    /// Fill the entire destination starting at `offset` in the source.
    /// No operation may retain the destination after return.
    fn read_into(&mut self, offset: usize, dst: &mut [u8]) -> Result<()>;
}

/// Receive logical byte ranges, possibly out of order.
pub trait Sink {
    /// Capacity of the destination in bytes.
    fn capacity_bytes(&self) -> usize;

    /// Consume every byte at `offset`. Complete external reads before
    /// return so the transport may immediately re-post the slot.
    fn write_from(&mut self, offset: usize, src: &[u8]) -> Result<()>;

    /// As `write_from`, but may defer work on private storage until finish.
    /// No deferred operation may retain the borrowed slice.
    fn enqueue_from(&mut self, offset: usize, src: &[u8]) -> Result<()> {
        self.write_from(offset, src)
    }

    /// Complete all queued writes before the caller uses its destination.
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Validate before slicing, including when a device reports a large offset.
fn range_error() -> Error {
    Error::InvalidArgument("transfer outside memory range".into())
}

impl Source for [u8] {
    fn byte_len(&self) -> usize {
        self.len()
    }

    fn read_into(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        (&*self).read_into(offset, dst)
    }
}

impl Source for &[u8] {
    fn byte_len(&self) -> usize {
        self.len()
    }

    fn read_into(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        let bytes = self
            .get(offset..)
            .and_then(|tail| tail.get(..dst.len()))
            .ok_or_else(range_error)?;
        dst.copy_from_slice(bytes);
        Ok(())
    }
}

impl Sink for [u8] {
    fn capacity_bytes(&self) -> usize {
        self.len()
    }

    fn write_from(&mut self, offset: usize, src: &[u8]) -> Result<()> {
        let bytes = self
            .get_mut(offset..)
            .and_then(|tail| tail.get_mut(..src.len()))
            .ok_or_else(range_error)?;
        bytes.copy_from_slice(src);
        Ok(())
    }
}

/// Only successfully written ranges are initialized. Spare capacity is untouched.
impl Sink for [MaybeUninit<u8>] {
    fn capacity_bytes(&self) -> usize {
        self.len()
    }

    fn write_from(&mut self, offset: usize, src: &[u8]) -> Result<()> {
        let bytes = self
            .get_mut(offset..)
            .and_then(|tail| tail.get_mut(..src.len()))
            .ok_or_else(range_error)?;
        bytes.write_copy_of_slice(src);
        Ok(())
    }
}

/// Access a registered slot directly. The producer fills only the logical
/// bytes. The consumer sees each source rank's bytes at its rank-local
/// offset. Calls on one rank are serialized, without a global rank order.
pub trait Gather {
    /// Produce the next chunk before the link takes ownership.
    fn produce(&mut self, offset: usize, slot: &mut [u8]) -> Result<()>;

    /// Consume a completed chunk before the slot is recycled.
    fn consume(&mut self, rank: usize, offset: usize, slot: &[u8]) -> Result<()>;

    /// Drain private work before returning from an entered gather.
    fn finish(&mut self) -> Result<()> {
        Ok(())
    }
}

/// Bind an opaque source and destination for a rank-major gather.
pub struct Transfer<'a, S: ?Sized, D: ?Sized> {
    /// Local input.
    pub source: &'a mut S,
    /// Output in rank order.
    pub destination: &'a mut D,
    /// Number of bytes per rank, fixed for this call.
    pub stride: usize,
}

impl<S: Source + ?Sized, D: Sink + ?Sized> Gather for Transfer<'_, S, D> {
    fn produce(&mut self, offset: usize, slot: &mut [u8]) -> Result<()> {
        self.source.read_into(offset, slot)
    }

    fn consume(&mut self, rank: usize, offset: usize, slot: &[u8]) -> Result<()> {
        self.destination
            .enqueue_from(rank * self.stride + offset, slot)
    }

    fn finish(&mut self) -> Result<()> {
        self.destination.finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// No partial write or arithmetic wrap when a range is invalid.
    #[test]
    fn host_ranges() {
        let mut bytes = [1, 2, 3];
        let mut dst = [0; 2];
        bytes.read_into(1, &mut dst).unwrap();
        assert_eq!(dst, [2, 3]);
        bytes.write_from(0, &dst).unwrap();
        assert!(bytes.write_from(usize::MAX, &dst).is_err());
        assert!(bytes.read_into(2, &mut dst).is_err());
        assert_eq!(bytes, [2, 3, 3]);
        assert_eq!(dst, [2, 3]);
    }
}
