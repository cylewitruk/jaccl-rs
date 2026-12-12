//! Element types and reduction operations.

use bytemuck::{Pod, Zeroable};
use half::{bf16, f16};
use num_complex::Complex32;

/// JACCL's element type ids (`jaccl::Dtype`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[repr(i32)]
pub enum Dtype {
    /// `bool`
    Bool = 0,
    /// `int8_t`
    Int8,
    /// `int16_t`
    Int16,
    /// `int32_t`
    Int32,
    /// `int64_t`
    Int64,
    /// `uint8_t`
    UInt8,
    /// `uint16_t`
    UInt16,
    /// `uint32_t`
    UInt32,
    /// `uint64_t`
    UInt64,
    /// IEEE half precision.
    Float16,
    /// bfloat16.
    BFloat16,
    /// `float`
    Float32,
    /// `double`
    Float64,
    /// `std::complex<float>`
    Complex64,
}

/// A C++ `bool` as stored in memory: one byte, 0 or 1. Any other value
/// reads as `true` and is sent as 1.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Pod, Zeroable)]
#[repr(transparent)]
pub struct Bool(pub u8);

impl From<bool> for Bool {
    fn from(value: bool) -> Self {
        Self(u8::from(value))
    }
}

impl From<Bool> for bool {
    fn from(value: Bool) -> Self {
        value.0 != 0
    }
}

/// An element type collectives can reduce with JACCL's semantics.
/// Integer sums wrap. Floating-point sums round once per addition.
/// For numeric types, `max` and `min` select the right operand on ties
/// (including signed zeros) and unordered comparisons (including NaNs).
pub trait Element: Pod + Send + Sync {
    /// The matching JACCL type id.
    const DTYPE: Dtype;
    /// `acc + x`.
    fn sum(acc: Self, x: Self) -> Self;
    /// `acc > x ? acc : x`.
    fn max(acc: Self, x: Self) -> Self;
    /// `acc < x ? acc : x`.
    fn min(acc: Self, x: Self) -> Self;
    /// Rewrites values about to be sent into the representation JACCL
    /// peers require. Only [`Bool`] changes anything.
    fn canonicalize(_data: &mut [Self]) {}
}

macro_rules! ordered {
    () => {
        fn max(acc: Self, x: Self) -> Self {
            if acc > x { acc } else { x }
        }
        fn min(acc: Self, x: Self) -> Self {
            if acc < x { acc } else { x }
        }
    };
}

macro_rules! integers {
    ($($ty:ty => $dtype:ident),* $(,)?) => {$(
        impl Element for $ty {
            const DTYPE: Dtype = Dtype::$dtype;
            fn sum(acc: Self, x: Self) -> Self {
                acc.wrapping_add(x)
            }
            ordered!();
        }
    )*};
}

macro_rules! floats {
    ($($ty:ty => $dtype:ident),* $(,)?) => {$(
        impl Element for $ty {
            const DTYPE: Dtype = Dtype::$dtype;
            fn sum(acc: Self, x: Self) -> Self {
                acc + x
            }
            ordered!();
        }
    )*};
}

integers!(
    i8 => Int8, i16 => Int16, i32 => Int32, i64 => Int64,
    u8 => UInt8, u16 => UInt16, u32 => UInt32, u64 => UInt64,
);
// Half types add in `f32` and round once; as f32 carries more than twice
// their precision plus two bits, this equals native half arithmetic.
floats!(f16 => Float16, bf16 => BFloat16, f32 => Float32, f64 => Float64);

impl Element for Bool {
    const DTYPE: Dtype = Dtype::Bool;
    fn sum(acc: Self, x: Self) -> Self {
        Self::from(bool::from(acc) || bool::from(x))
    }
    fn max(acc: Self, x: Self) -> Self {
        Self::sum(acc, x)
    }
    fn min(acc: Self, x: Self) -> Self {
        Self::from(bool::from(acc) && bool::from(x))
    }
    fn canonicalize(data: &mut [Self]) {
        for value in data {
            *value = Self::from(bool::from(*value));
        }
    }
}

/// Lexicographic order on (real, imaginary), as JACCL defines it.
#[allow(clippy::float_cmp, reason = "exact comparison, as in JACCL")]
impl Element for Complex32 {
    const DTYPE: Dtype = Dtype::Complex64;
    fn sum(acc: Self, x: Self) -> Self {
        acc + x
    }
    fn max(acc: Self, x: Self) -> Self {
        let greater = acc.re > x.re || (acc.re == x.re && acc.im > x.im);
        if greater { acc } else { x }
    }
    fn min(acc: Self, x: Self) -> Self {
        let less = acc.re < x.re || (acc.re == x.re && acc.im < x.im);
        if less { acc } else { x }
    }
}

/// A reduction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ReduceOp {
    /// Elementwise sum.
    Sum,
    /// Elementwise maximum.
    Max,
    /// Elementwise minimum.
    Min,
}

impl ReduceOp {
    /// `acc[i] = acc[i] OP x[i]` over the common length.
    pub fn reduce_into<T: Element>(self, acc: &mut [T], x: &[T]) {
        match self {
            Self::Sum => zip_with(acc, x, T::sum),
            Self::Max => zip_with(acc, x, T::max),
            Self::Min => zip_with(acc, x, T::min),
        }
    }

    /// `out[i] = a[i] OP b[i]` over the common length.
    pub fn reduce_to<T: Element>(self, out: &mut [T], a: &[T], b: &[T]) {
        match self {
            Self::Sum => zip_to(out, a, b, T::sum),
            Self::Max => zip_to(out, a, b, T::max),
            Self::Min => zip_to(out, a, b, T::min),
        }
    }
}

/// Reduce into the right operand on rank one, preserving rank order even
/// for ties and unordered floating-point comparisons.
pub fn reduce_rhs<T: Element>(op: ReduceOp, left: &[T], right: &mut [T]) {
    match op {
        ReduceOp::Sum => zip_with(right, left, |r, l| T::sum(l, r)),
        ReduceOp::Max => zip_with(right, left, |r, l| T::max(l, r)),
        ReduceOp::Min => zip_with(right, left, |r, l| T::min(l, r)),
    }
}

/// Keep the operation statically dispatched inside the out-of-place loop.
#[inline]
fn zip_to<T: Copy>(out: &mut [T], a: &[T], b: &[T], f: impl Fn(T, T) -> T) {
    for ((out, &a), &b) in out.iter_mut().zip(a).zip(b) {
        *out = f(a, b);
    }
}

#[inline]
fn zip_with<T: Copy>(acc: &mut [T], x: &[T], f: impl Fn(T, T) -> T) {
    for (acc, &x) in acc.iter_mut().zip(x) {
        *acc = f(*acc, x);
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn integers_wrap() {
        assert_eq!(i8::sum(127, 1), -128);
        assert_eq!(u64::sum(u64::MAX, 2), 1);
    }

    #[test]
    fn bools_are_logical() {
        let (t, f) = (Bool(1), Bool(0));
        assert_eq!(Bool::sum(t, f), t);
        assert_eq!(Bool::sum(t, t), t);
        assert_eq!(Bool::min(t, f), f);
        assert_eq!(Bool::max(f, f), f);
    }

    #[test]
    fn complex_order_is_lexicographic() {
        let a = Complex32::new(1.0, 5.0);
        let b = Complex32::new(1.0, 2.0);
        let c = Complex32::new(2.0, 0.0);
        assert_eq!(Complex32::max(a, b), a);
        assert_eq!(Complex32::max(a, c), c);
        assert_eq!(Complex32::min(a, b), b);
    }

    #[test]
    fn ops_apply_in_both_forms() {
        let mut acc = [1_i32, 5, 3];
        ReduceOp::Max.reduce_into(&mut acc, &[4, 2, 3]);
        assert_eq!(acc, [4, 5, 3]);
        let mut out = [0_i32; 3];
        ReduceOp::Sum.reduce_to(&mut out, &[1, 2, 3], &[10, 20, 30]);
        assert_eq!(out, [11, 22, 33]);
    }

    /// Only the common prefix is written, whichever slice ends first.
    #[test]
    fn reduce_to_stops_at_shortest_slice() {
        let a = [1.5_f32; 36];
        let b = [2.0_f32; 36];
        for (out_len, a_len, b_len) in [(36, 33, 36), (36, 36, 33), (33, 36, 36), (36, 0, 36)] {
            let mut out = [42.0; 36];
            ReduceOp::Sum.reduce_to(&mut out[..out_len], &a[..a_len], &b[..b_len]);
            let mut expected = [42.0_f32; 36];
            expected[..out_len.min(a_len).min(b_len)].fill(3.5);
            assert_eq!(out.map(f32::to_bits), expected.map(f32::to_bits));
        }
    }

    /// Min and max select the right operand on ties and unordered comparisons.
    #[test]
    fn reduce_to_preserves_operand_order() {
        let nan = f32::from_bits(0x7fc0_0001);
        let a = [0.0, -0.0, nan, 1.0, 3.0, -1.0].repeat(5);
        let b = [-0.0, 0.0, 1.0, nan, 2.0, 2.0].repeat(5);
        for (op, expected) in [
            (ReduceOp::Min, [-0.0, 0.0, 1.0, nan, 2.0, -1.0]),
            (ReduceOp::Max, [-0.0, 0.0, 1.0, nan, 3.0, 2.0]),
        ] {
            let mut out = vec![42.0; a.len() + 1];
            op.reduce_to(&mut out, &a, &b);
            for (i, &value) in out[..a.len()].iter().enumerate() {
                assert_eq!(value.to_bits(), expected[i % expected.len()].to_bits());
            }
            assert_eq!(out[a.len()].to_bits(), 42.0_f32.to_bits());
        }
    }

    proptest! {
        /// Half sums round once, as native half arithmetic does.
        #[test]
        fn half_sums_round_once(a: u16, b: u16) {
            let (a, b) = (f16::from_bits(a), f16::from_bits(b));
            let exact = f64::from(a) + f64::from(b);
            let sum = f16::sum(a, b);
            prop_assume!(exact.is_finite() && sum.is_finite());
            prop_assert_eq!(sum, f16::from_f64(exact));
        }

        #[test]
        fn bf16_sums_round_once(a: u16, b: u16) {
            let (a, b) = (bf16::from_bits(a), bf16::from_bits(b));
            let exact = f64::from(a) + f64::from(b);
            let sum = bf16::sum(a, b);
            prop_assume!(exact.is_finite() && sum.is_finite());
            prop_assert_eq!(sum, bf16::from_f64(exact));
        }
    }
}
