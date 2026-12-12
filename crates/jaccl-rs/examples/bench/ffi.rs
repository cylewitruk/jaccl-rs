//! Optional two-rank MLX adapter for the Rust benchmark. See `ffi.cpp`.

use std::ffi::{CString, c_char, c_void};
use std::ptr::{self, NonNull};

use bytemuck::{cast_slice, cast_slice_mut};
use jaccl_rs::{Error, ReduceOp, Result};

unsafe extern "C" {
    fn bench_connect(
        ring: bool,
        rank: i32,
        address: *const c_char,
        devices: *const *const c_char,
        count: usize,
    ) -> *mut c_void;
    fn bench_drop(peer: *mut c_void);
    fn bench_call(peer: *mut c_void, op: u8, src: *const u8, dst: *mut u8, bytes: usize) -> bool;
}

/// Owns the C++ peer and its setup channel for the duration of a run.
pub struct Peer {
    /// Unique handle returned by the C++ bridge.
    handle: NonNull<c_void>,
    /// Local rank in this two-rank group.
    rank: usize,
}

impl Drop for Peer {
    fn drop(&mut self) {
        // SAFETY: connect transferred unique ownership. Calls finish synchronously.
        unsafe { bench_drop(self.handle.as_ptr()) };
    }
}

impl Peer {
    /// Construct the same two-rank mesh or split ring as the C++ executable.
    pub fn connect(
        mode: &str,
        rank: usize,
        address: &str,
        devices: &[String],
    ) -> super::Result<Self> {
        if !matches!(mode, "mesh" | "ring") || devices.is_empty() || rank > 1 {
            return Err("invalid C++ peer settings".into());
        }
        let address = CString::new(address)?;
        let names = devices
            .iter()
            .map(|s| CString::new(s.as_str()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let devices: Vec<_> = names.iter().map(|s| s.as_ptr()).collect();
        // SAFETY: the C strings and pointer array live through setup. C++ copies
        // their contents and returns an owned peer, or null on failure.
        let raw = unsafe {
            bench_connect(
                mode == "ring",
                i32::try_from(rank)?,
                address.as_ptr(),
                devices.as_ptr(),
                devices.len(),
            )
        };
        let handle = NonNull::new(raw).ok_or("MLX JACCL connection failed")?;
        Ok(Self { handle, rank })
    }

    /// The caller's rank.
    pub fn rank(&self) -> usize {
        self.rank
    }

    /// The native driver always constructs a pair.
    #[allow(
        clippy::unused_self,
        reason = "matches the group API in the shared timing loop"
    )]
    pub fn size(&self) -> usize {
        2
    }

    /// Pass exactly the ranges consumed by each synchronous MLX call.
    fn call(&mut self, op: u8, input: &[u8], output: &mut [u8]) -> Result<()> {
        let n = input.len();
        let m = output.len();
        let bytes = match op {
            b'b' if n == 0 && m == 0 => 0,
            b's' if m == 0 => n,
            b'r' if n == 0 => m,
            b'g' if n * 2 == m => n,
            b'c' if m * 2 == n => m,
            b'+' | b'<' | b'>' if n == 0 || n == m => m,
            _ => {
                return Err(Error::InvalidArgument(
                    "invalid MLX buffer lengths or operation".into(),
                ));
            }
        };
        let src = if n == 0 { ptr::null() } else { input.as_ptr() };
        // SAFETY: the peer is live and exclusively borrowed. The lengths above
        // match the two-rank ABI. Reductions and scatter originate from aligned
        // f32 slices. A null reduction source selects the same mutable buffer.
        // MLX completes before returning and the shim catches C++ exceptions.
        if unsafe { bench_call(self.handle.as_ptr(), op, src, output.as_mut_ptr(), bytes) } {
            Ok(())
        } else {
            Err(Error::Transfer("MLX JACCL operation failed".into()))
        }
    }

    /// Synchronize both ranks.
    pub fn barrier(&mut self) -> Result<()> {
        self.call(b'b', &[], &mut [])
    }

    /// Gather the two inputs in rank order.
    pub fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> Result<()> {
        self.call(b'g', src, dst)
    }

    /// Return the local half of the sum.
    pub fn sum_scatter(&mut self, src: &[f32], dst: &mut [f32]) -> Result<()> {
        self.call(b'c', cast_slice(src), cast_slice_mut(dst))
    }

    /// Reduce into a separate buffer or in place with an empty source.
    pub fn all_reduce(&mut self, op: ReduceOp, src: &[f32], dst: &mut [f32]) -> Result<()> {
        let code = match op {
            ReduceOp::Sum => b'+',
            ReduceOp::Min => b'<',
            ReduceOp::Max => b'>',
        };
        self.call(code, cast_slice(src), cast_slice_mut(dst))
    }

    /// Reduce the destination's original values.
    pub fn all_reduce_in_place(&mut self, op: ReduceOp, dst: &mut [f32]) -> Result<()> {
        self.all_reduce(op, &[], dst)
    }

    /// Send to the other rank.
    pub fn send(&mut self, src: &[u8], peer: usize) -> Result<()> {
        debug_assert_eq!(peer, 1 - self.rank);
        self.call(b's', src, &mut [])
    }

    /// Receive from the other rank.
    pub fn recv(&mut self, dst: &mut [u8], peer: usize) -> Result<()> {
        debug_assert_eq!(peer, 1 - self.rank);
        self.call(b'r', &[], dst)
    }
}
