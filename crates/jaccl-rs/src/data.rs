//! Views of the caller's data that algorithms read and write.

use core::mem;
use core::ops::Range;

use crate::error::{Error, Result};

/// A reduction's input and output; without an input it is in place.
pub struct Io<'a, T> {
    input: Option<&'a [T]>,
    output: &'a mut [T],
}

impl<'a, T> Io<'a, T> {
    /// Reads `input`, writes `output` (same length).
    pub fn new(input: &'a [T], output: &'a mut [T]) -> Self {
        debug_assert_eq!(input.len(), output.len());
        Self {
            input: Some(input),
            output,
        }
    }

    /// Reduces `data` in place.
    pub fn in_place(data: &'a mut [T]) -> Self {
        Self {
            input: None,
            output: data,
        }
    }

    /// Element count.
    pub fn len(&self) -> usize {
        self.output.len()
    }

    /// The separate input, if not in place.
    pub fn input(&self) -> Option<&'a [T]> {
        self.input
    }

    /// The input elements in `range` (the output's, in place).
    pub fn read(&self, range: Range<usize>) -> &[T] {
        match self.input {
            Some(input) => &input[range],
            None => &self.output[range],
        }
    }

    /// The output elements in `range`.
    pub fn write(&mut self, range: Range<usize>) -> &mut [T] {
        &mut self.output[range]
    }

    /// The whole output.
    pub fn output(&mut self) -> &mut [T] {
        self.output
    }

    /// Splits into `[0, mid)` and `[mid, len)`.
    pub fn split_at(self, mid: usize) -> (Self, Self) {
        let (head, tail) = self.output.split_at_mut(mid);
        let (input_head, input_tail) = match self.input {
            Some(input) => {
                let (head, tail) = input.split_at(mid);
                (Some(head), Some(tail))
            }
            None => (None, None),
        };
        (
            Self {
                input: input_head,
                output: head,
            },
            Self {
                input: input_tail,
                output: tail,
            },
        )
    }

    /// Splits into consecutive parts of `lens`.
    pub fn split(self, lens: impl IntoIterator<Item = usize>) -> Vec<Self> {
        let mut rest = self;
        let mut parts = Vec::new();
        for len in lens {
            let (head, tail) = rest.split_at(len);
            parts.push(head);
            rest = tail;
        }
        parts
    }
}

/// Where one ring wire works within each chunk: for direction `lr`,
/// `[offset[lr], end[lr])`. Every chunk is split into `dirs` regions, each
/// into `wires` slices of `per_wire` elements.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct WireSlice {
    /// Number of directions (1 or 2).
    pub dirs: usize,
    /// Start of the slice per direction.
    pub offset: [usize; 2],
    /// End of the slice per direction (may precede `offset`: empty).
    pub end: [usize; 2],
}

impl WireSlice {
    /// Wire `wire`'s slice of a `chunk`-element chunk split over `dirs`
    /// directions and `wires` wires, `per_wire` elements each.
    pub fn new(chunk: usize, dirs: usize, wires: usize, per_wire: usize, wire: usize) -> Self {
        let mut offset = [0; 2];
        let mut end = [0; 2];
        for lr in 0..dirs {
            offset[lr] = lr * wires * per_wire + wire * per_wire;
            let region_end = chunk.min((lr + 1) * wires * per_wire);
            end[lr] = region_end.min(offset[lr] + per_wire);
        }
        Self { dirs, offset, end }
    }
}

/// The parts of a buffer one wire may touch: its [`WireSlice`] of every
/// `stride`-element chunk, clipped to the buffer.
pub enum Pieces<'a, T> {
    /// A single wire can index the entire output directly.
    Whole(&'a mut [T]),
    /// Disjoint slices for parallel wires.
    Split {
        /// Elements per chunk.
        stride: usize,
        /// This wire's offsets in a chunk.
        slice: WireSlice,
        /// Indexed by `chunk * dirs + lr`.
        parts: Vec<&'a mut [T]>,
    },
}

impl<'a, T> Pieces<'a, T> {
    /// Splits `data`, `chunks` chunks of `stride` elements, into the pieces
    /// of each wire in `slices`. The slices must be disjoint and in order
    /// (as [`WireSlice::new`] makes them for consecutive wires), and fit in
    /// a stride.
    pub fn split(
        data: &'a mut [T],
        stride: usize,
        chunks: usize,
        slices: &[WireSlice],
    ) -> Vec<Self> {
        let len = data.len();
        let mut rest = data;
        let mut cursor = 0;
        let mut parts: Vec<_> = slices
            .iter()
            .map(|slice| Vec::with_capacity(chunks * slice.dirs))
            .collect();
        let dirs = slices.first().map_or(1, |slice| slice.dirs);
        for chunk in 0..chunks {
            // Empty slices may start past their chunk: clamping to it keeps
            // each piece before the next chunk's.
            let chunk_end = ((chunk + 1) * stride).min(len);
            for lr in 0..dirs {
                for (wire, slice) in slices.iter().enumerate() {
                    let start = (chunk * stride + slice.offset[lr]).min(chunk_end);
                    let end = (chunk * stride + slice.end[lr].max(slice.offset[lr])).min(chunk_end);
                    let skipped = mem::take(&mut rest).split_at_mut(start - cursor).1;
                    let (part, tail) = skipped.split_at_mut(end - start);
                    rest = tail;
                    cursor = end;
                    parts[wire].push(part);
                }
            }
        }
        parts
            .into_iter()
            .zip(slices)
            .map(|(parts, &slice)| Self::Split {
                stride,
                slice,
                parts,
            })
            .collect()
    }

    /// The `len` elements at absolute index `at`, which must lie in one
    /// piece. `len` must be positive.
    pub fn get(&mut self, at: usize, len: usize) -> &mut [T] {
        match self {
            Self::Whole(data) => &mut data[at..][..len],
            Self::Split {
                stride,
                slice,
                parts,
            } => {
                let chunk = at / *stride;
                let within = at % *stride;
                let lr = usize::from(slice.dirs == 2 && within >= slice.offset[1]);
                let part = &mut parts[chunk * slice.dirs + lr];
                &mut part[within - slice.offset[lr]..][..len]
            }
        }
    }
}

/// Fails unless a buffer holds `expected` elements.
pub fn check_len(actual: usize, expected: usize) -> Result<()> {
    if actual == expected {
        Ok(())
    } else {
        Err(Error::InvalidArgument(format!(
            "buffer holds {actual} elements, expected {expected}"
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn io_reads_input_or_output() {
        let input = [1, 2, 3];
        let mut output = [0; 3];
        let io = Io::new(&input, &mut output);
        assert_eq!(io.read(1..3), [2, 3]);
        let mut data = [7, 8];
        let mut io = Io::in_place(&mut data);
        io.write(0..1)[0] = 9;
        assert_eq!(io.read(0..2), [9, 8]);
        let parts = Io::in_place(&mut [1, 2, 3, 4, 5])
            .split([2, 3])
            .into_iter()
            .map(|io| io.len())
            .collect::<Vec<_>>();
        assert_eq!(parts, [2, 3]);
    }

    #[test]
    fn wire_slices_tile_each_chunk() {
        // 10 elements, 2 directions, 2 wires: 3 per wire.
        let slices: Vec<_> = (0..2)
            .map(|wire| WireSlice::new(10, 2, 2, 3, wire))
            .collect();
        assert_eq!(slices[0].offset, [0, 6]);
        assert_eq!(slices[0].end, [3, 9]);
        assert_eq!(slices[1].offset, [3, 9]);
        assert_eq!(slices[1].end, [6, 10]);
    }

    #[test]
    fn pieces_cover_disjoint_slices() {
        let mut data: Vec<u32> = (0..23).collect();
        let slices: Vec<_> = (0..2)
            .map(|wire| WireSlice::new(10, 2, 2, 3, wire))
            .collect();
        let mut pieces = Pieces::split(&mut data, 10, 3, &slices);
        assert_eq!(pieces[0].get(10, 3), [10, 11, 12]);
        assert_eq!(pieces[0].get(17, 2), [17, 18]);
        assert_eq!(pieces[1].get(19, 1), [19]);
        assert_eq!(pieces[1].get(13, 3), [13, 14, 15]);
        assert_eq!(pieces[0].get(20, 3), [20, 21, 22]);
        pieces[0].get(22, 1)[0] = 99;
        drop(pieces);
        assert_eq!(data[22], 99);
    }
}
