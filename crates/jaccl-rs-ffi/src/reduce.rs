//! Dispatch typed host reductions to the same implementations as Rust.

use std::{ffi::c_void, slice};

use half::{bf16, f16};
use jaccl_rs::{Bool, Element, ReduceOp};
use num_complex::Complex32;

use super::{
    Fail, Outcome, check_buffer, check_disjoint, guard, handle, index, jaccl_rs_group, timeout,
};

/// Caller-provided ranges. Only all-reduce accepts identical addresses.
struct Buffers {
    input: *const c_void,
    output: *mut c_void,
    count: usize,
    capacity: usize,
}

impl Buffers {
    /// # Safety
    ///
    /// The caller supplies initialized, live ranges of the declared type
    /// and holds the destination exclusively for this call.
    unsafe fn run<T: Element>(
        &self,
        group: *const jaccl_rs_group,
        op: Option<ReduceOp>,
        nanos: i64,
    ) -> Outcome {
        // SAFETY: caller keeps group alive.
        let handle = unsafe { handle(group) }?;
        let parts = if op.is_none() {
            index(handle.size, "size")?
        } else {
            1
        };
        let n = self.count / parts;
        if !self.count.is_multiple_of(parts) || self.capacity < n {
            return Err(Fail::invalid("invalid reduction length or capacity"));
        }
        let bytes = self
            .count
            .checked_mul(size_of::<T>())
            .ok_or_else(|| Fail::invalid("reduction length overflow"))?;
        check_buffer(self.input, bytes, "input")?;
        check_buffer(self.output, bytes / parts, "output")?;
        if !self.input.cast::<T>().is_aligned() || !self.output.cast::<T>().is_aligned() {
            return Err(Fail::invalid("misaligned reduction buffer"));
        }
        let inplace = op.is_some() && self.input == self.output.cast_const();
        if !inplace {
            check_disjoint(self.input, bytes, self.output, bytes / parts)?;
        }

        handle.call(
            timeout(nanos),
            |_| Ok(()),
            |group, ()| {
                // SAFETY: checked alignment, length and overlap above. No
                // input reference is formed on the in-place path.
                let dst = if n == 0 {
                    &mut []
                } else {
                    // SAFETY: initialized output, exclusive and checked above.

                    unsafe { slice::from_raw_parts_mut(self.output.cast::<T>(), n) }
                };
                if let Some(op) = op
                    && inplace
                {
                    return group.all_reduce_in_place(op, dst);
                }
                let src = if n == 0 {
                    &[]
                } else {
                    // SAFETY: initialized and disjoint from dst as checked above.
                    unsafe { slice::from_raw_parts(self.input.cast::<T>(), self.count) }
                };
                match op {
                    Some(op) => group.all_reduce(op, src, dst),
                    None => group.sum_scatter(src, dst),
                }
            },
        )
    }

    /// # Safety
    ///
    /// Both ranges match the C element type, as required by the entry points.
    unsafe fn dispatch(
        &self,
        group: *const jaccl_rs_group,
        dtype: i32,
        op: Option<ReduceOp>,
        nanos: i64,
    ) -> Outcome {
        // Match against the Rust discriminants without transmuting an unchecked C integer.
        macro_rules! dispatch {
            ($($ty:ty),+) => {
                match dtype {
                    $(v if v == <$ty as Element>::DTYPE as i32 => {
                        // SAFETY: matched the element type supplied by the caller.
                        unsafe { self.run::<$ty>(group,op,nanos) }
                    },)+
                    _ => Err(Fail::invalid("unknown element type")),
                }
            };
        }
        dispatch!(
            Bool, i8, i16, i32, i64, u8, u16, u32, u64, f16, bf16, f32, f64, Complex32
        )
    }
}

/// Reduce count elements, optionally in place.
///
/// # Safety
///
/// A live group and initialized, aligned buffers as specified in the C header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_all_reduce(
    group: *const jaccl_rs_group,
    dtype: i32,
    op: i32,
    input: *const c_void,
    count: usize,
    output: *mut c_void,
    capacity: usize,
    nanos: i64,
) -> i32 {
    guard(|| {
        let op = match op {
            0 => ReduceOp::Sum,
            1 => ReduceOp::Max,
            2 => ReduceOp::Min,
            _ => return Err(Fail::invalid("unknown reduction")),
        };
        let buffers = Buffers {
            input,
            output,
            count,
            capacity,
        };
        // SAFETY: forwarded caller contract.
        unsafe { buffers.dispatch(group, dtype, Some(op), nanos) }
    })
}

/// Sum and scatter equal chunks of count total elements.
///
/// # Safety
///
/// A live group and initialized, aligned, disjoint ranges per the C header.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_sum_scatter(
    group: *const jaccl_rs_group,
    dtype: i32,
    input: *const c_void,
    count: usize,
    output: *mut c_void,
    capacity: usize,
    nanos: i64,
) -> i32 {
    guard(|| {
        let buffers = Buffers {
            input,
            output,
            count,
            capacity,
        };
        // SAFETY: forwarded caller contract.
        unsafe { buffers.dispatch(group, dtype, None, nanos) }
    })
}
