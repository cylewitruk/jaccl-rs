//! Owned host ranges shared by copying providers.

use core::ptr::NonNull;
use core::{fmt, slice};
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use crate::{Error, Result};

/// Memory registered with some host links: allocated (8-byte aligned) or
/// the caller's.
struct Allocation<D> {
    base: NonNull<u8>,
    domain: D,
    backing: Backing,
}

enum Backing {
    /// Leaked from a `Box<[u64]>`.
    Words(NonNull<[u64]>),
    /// The caller's, released by dropping its owner.
    External(#[allow(dead_code, reason = "dropped for its effect")] Box<dyn Send>),
}

// SAFETY: the memory is only reached through `HostBuf`s, which own
// disjoint ranges; the rest is immutable metadata.
unsafe impl<D: Send + Sync> Send for Allocation<D> {}
// SAFETY: as for `Send`.
unsafe impl<D: Send + Sync> Sync for Allocation<D> {}

impl<D> Drop for Allocation<D> {
    fn drop(&mut self) {
        if let Backing::Words(words) = self.backing {
            // SAFETY: leaked from a box, freed once.
            drop(unsafe { Box::from_raw(words.as_ptr()) });
        }
    }
}

/// An exclusively owned range of registered host memory.
pub struct HostBuf<D> {
    mem: Arc<Allocation<D>>,
    offset: usize,
    len: usize,
}

impl<D> HostBuf<D> {
    fn as_ptr(&self) -> *mut u8 {
        // SAFETY: `offset` is within the memory (`split` checks).
        unsafe { self.mem.base.as_ptr().add(self.offset) }
    }
}

impl<D> fmt::Debug for HostBuf<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HostBuf")
            .field("offset", &self.offset)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl<D> Deref for HostBuf<D> {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: in bounds, initialised, and owned exclusively by `self`.
        unsafe { slice::from_raw_parts(self.as_ptr(), self.len) }
    }
}

impl<D> DerefMut for HostBuf<D> {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `deref`, with `&mut self` making it unique.
        unsafe { slice::from_raw_parts_mut(self.as_ptr(), self.len) }
    }
}

impl<D> HostBuf<D> {
    /// Registration domain carried by all parts.
    pub fn domain(&self) -> &D {
        &self.mem.domain
    }

    /// Allocate an aligned, zero-initialized range.
    pub fn alloc(len: usize, domain: D) -> Result<Self> {
        let mut words = Vec::new();
        let n = len.div_ceil(8);
        words
            .try_reserve_exact(n)
            .map_err(|e| Error::Transfer(e.to_string()))?;
        words.resize(n, 0_u64);
        let words = NonNull::from(Box::leak(words.into_boxed_slice()));
        Ok(Self {
            mem: Arc::new(Allocation {
                base: words.cast(),
                domain,
                backing: Backing::Words(words),
            }),
            offset: 0,
            len,
        })
    }

    /// Keep a caller's exclusive range alive through the last split.
    ///
    /// # Safety
    /// The caller must uphold the memory contract of the link registration.
    pub unsafe fn register(
        base: NonNull<u8>,
        len: usize,
        owner: impl Send + 'static,
        domain: D,
    ) -> Result<Self> {
        if len == 0 {
            return Err(Error::InvalidArgument("an empty registration".into()));
        }
        Ok(Self {
            mem: Arc::new(Allocation {
                base,
                domain,
                backing: Backing::External(Box::new(owner)),
            }),
            offset: 0,
            len,
        })
    }

    /// Split exclusive ranges without moving their backing.
    pub fn split(buf: Self, mid: usize) -> (Self, Self) {
        assert!(mid <= buf.len, "split at {mid} beyond {}", buf.len);
        let tail = Self {
            mem: Arc::clone(&buf.mem),
            offset: buf.offset + mid,
            len: buf.len - mid,
        };
        (Self { len: mid, ..buf }, tail)
    }

    /// Rejoin adjacent ranges in allocation order.
    pub fn unsplit(head: Self, tail: Self) -> Result<Self, (Self, Self)> {
        if Arc::ptr_eq(&head.mem, &tail.mem) && head.offset + head.len == tail.offset {
            Ok(Self {
                len: head.len + tail.len,
                ..head
            })
        } else {
            Err((head, tail))
        }
    }
}
