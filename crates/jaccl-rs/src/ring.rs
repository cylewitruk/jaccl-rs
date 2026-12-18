//! The ring group (`RingGroup` / `RingImpl`).

use core::mem;
use std::sync::Arc;

use crate::cancel::{Cancellable, Failure};
use crate::config::neighbours;
use crate::data::{Pieces, WireSlice, check_len};
use crate::element::{Element, ReduceOp};
use crate::error::{Error, Result};
use crate::link::{self, Backend, Conn, Link, Pool};
use crate::memory::{Gather, Sink};
use crate::side_channel::SideChannel;
use crate::split::{self, Workers};
use crate::wire::MAX_BUFFER_SIZE;
use crate::wire::{BUFFER_SIZES, NUM_BUFFERS, RING_MAX_CONNS, SizeClasses, WorkId, WorkKind};

/// Pipelined buffers per direction.
const PIPELINE: usize = NUM_BUFFERS;
/// Direction 0 sends right and receives from the left; direction 1 the
/// reverse.
const RIGHTWARD: usize = 0;
const LEFTWARD: usize = 1;

/// One wire of the ring: a connection to each neighbour and its buffers.
///
/// Pool layout: send buffers `[sz][buff][lr]`, then receive buffers.
struct RingWire<L: Link> {
    rank: usize,
    size: usize,
    classes: SizeClasses,
    left: Conn<L>,
    right: Conn<L>,
    pool: Pool<L>,
    wcs: Vec<WorkId>,
}

fn send_id(sz: usize, buff: usize, lr: usize) -> usize {
    sz * NUM_BUFFERS * 2 + buff * 2 + lr
}

fn recv_id(sz: usize, buff: usize, lr: usize) -> usize {
    BUFFER_SIZES * NUM_BUFFERS * 2 + send_id(sz, buff, lr)
}

/// A pass's geometry (`ring_pass` arguments): windows rotate by `stride`
/// modulo `total`; `limit` is the data length.
struct Pass {
    dirs: usize,
    limit: usize,
    stride: usize,
    total: usize,
    per_wire: usize,
    slice: WireSlice,
    send_offset: [usize; 2],
    recv_offset: [usize; 2],
}

impl Pass {
    fn rotate(&mut self) {
        let back = |offset: usize| (offset + self.total - self.stride) % self.total;
        let fwd = |offset: usize| (offset + self.stride) % self.total;
        self.send_offset[0] = back(self.send_offset[0]);
        self.recv_offset[0] = back(self.recv_offset[0]);
        if self.dirs == 2 {
            self.send_offset[1] = fwd(self.send_offset[1]);
            self.recv_offset[1] = fwd(self.recv_offset[1]);
        }
    }

    fn send_limit(&self, lr: usize) -> usize {
        self.slice.end[lr].min(self.limit.saturating_sub(self.send_offset[lr]))
    }

    fn recv_limit(&self, lr: usize) -> usize {
        self.slice.end[lr].min(self.limit.saturating_sub(self.recv_offset[lr]))
    }
}

/// Staging buffer size class `sz` of `n` elements, and the slices of a
/// `per_wire`-element window.
#[derive(Clone, Copy)]
struct Framing {
    sz: usize,
    n: usize,
    n_steps: usize,
}

impl Framing {
    fn new<T>(classes: SizeClasses, per_wire: usize) -> Self {
        let (sz, bytes) = classes.buffer_for(per_wire * mem::size_of::<T>());
        let n = bytes / mem::size_of::<T>();
        Self {
            sz,
            n,
            n_steps: per_wire.div_ceil(n),
        }
    }
}

/// Per-direction progress of a reduce-scatter step.
#[derive(Clone, Copy, Default)]
struct DirCounts {
    send: usize,
    recv: usize,
    /// Receives completed before their send slice was staged.
    deferred: usize,
}

/// One step of the ring reduce-scatter.
struct ScatterStep<'a, T> {
    op: ReduceOp,
    input: &'a [T],
    slice: WireSlice,
    framing: Framing,
    /// Step 0 sends from the input, later steps the partial in the output.
    first: bool,
    in_send: [usize; 2],
    in_recv: [usize; 2],
}

impl<T: Element> ScatterStep<'_, T> {
    fn send<L: Link>(
        &self,
        wire: &mut RingWire<L>,
        out: &mut Pieces<'_, T>,
        buff: usize,
        lr: usize,
        count: usize,
    ) -> Result<()> {
        let Framing { sz, n, .. } = self.framing;
        let offset = self.slice.offset[lr] + count * n;
        let len = n.min(self.slice.end[lr].saturating_sub(offset));
        // Staged even when empty, so the send carries no stale bytes.
        let src = if len == 0 {
            &[]
        } else if self.first {
            &self.input[self.in_send[lr] + offset..][..len]
        } else {
            &*out.get(offset, len)
        };
        wire.pool.stage(send_id(sz, buff, lr), src)?;
        wire.send_to(sz, buff, lr)
    }

    /// Reduces the deferred receives that staged sends unblocked; returns
    /// how many receives it reposted.
    fn drain<L: Link>(
        &self,
        wire: &mut RingWire<L>,
        out: &mut Pieces<'_, T>,
        lr: usize,
        counts: &mut DirCounts,
    ) -> Result<usize> {
        let Framing { sz, n, n_steps } = self.framing;
        let mut posted = 0;
        while counts.deferred > 0 && counts.recv < counts.send {
            let b = counts.recv % PIPELINE;
            let offset = self.slice.offset[lr] + counts.recv * n;
            let len = n.min(self.slice.end[lr].saturating_sub(offset));
            if len > 0 {
                let recv = wire.pool.view::<T>(recv_id(sz, b, lr), len)?;
                let base = &self.input[self.in_recv[lr] + offset..][..len];
                self.op.reduce_to(out.get(offset, len), recv, base);
            }
            counts.recv += 1;
            counts.deferred -= 1;
            if counts.recv + (PIPELINE - 1) < n_steps {
                wire.recv_from(sz, b, lr)?;
                posted += 1;
            }
        }
        Ok(posted)
    }
}

/// What a received slice does to the output.
#[derive(Clone, Copy)]
enum RecvOp<'a, T> {
    /// Copy a forwarded slice.
    Copy,
    /// Gather a separate input, filling our own output during the first step.
    Gather(&'a [T]),
    /// `out = out OP recv`.
    ReduceInPlace(ReduceOp),
    /// `out = input OP recv`.
    Reduce(ReduceOp, &'a [T]),
}

impl<T: Element> RecvOp<'_, T> {
    /// Apply a received slice at its absolute offset in the output.
    fn apply(self, dst: &mut [T], recv: &[T], at: usize) {
        match self {
            Self::Copy | Self::Gather(_) => dst.copy_from_slice(recv),
            Self::ReduceInPlace(op) => op.reduce_into(dst, recv),
            Self::Reduce(op, input) => op.reduce_to(dst, &input[at..][..dst.len()], recv),
        }
    }
}

impl<L: Link> RingWire<L> {
    /// Allocates and registers this wire's buffers as JACCL does: direction
    /// 1 sends left and receives right, direction 0 the reverse.
    fn allocate(&mut self) -> Result<()> {
        let (left, right) = (self.left.link(), self.right.link());
        let mut slots = [
            link::Slots::new(right, self.classes, 1, 1)?,
            link::Slots::new(left, self.classes, 1, 1)?,
        ];
        let mut sends = Vec::new();
        let mut recvs = Vec::new();
        for k in 0..BUFFER_SIZES {
            for _ in 0..NUM_BUFFERS {
                for lr in [RIGHTWARD, LEFTWARD] {
                    let (to, from) = if lr == LEFTWARD {
                        (left, right)
                    } else {
                        (right, left)
                    };
                    sends.push(slots[lr].take(k, false, &[to])?);
                    recvs.push(slots[1 - lr].take(k, true, &[from])?);
                }
            }
        }
        for buf in sends.into_iter().chain(recvs) {
            self.pool.push(buf);
        }
        Ok(())
    }

    fn send_to(&mut self, sz: usize, buff: usize, lr: usize) -> Result<()> {
        let conn = if lr == LEFTWARD {
            &mut self.left
        } else {
            &mut self.right
        };
        let id = send_id(sz, buff, lr);
        let work = WorkId::send(buff, lr);
        // Ownership avoids a shared allocation for one frame. Multi-frame
        // sends can have lower latency on the shared path.
        if sz == 0 || L::OWN_RING_SENDS {
            self.pool.send_one(id, conn, work)
        } else {
            self.pool.send(id, [(conn, work)])
        }
    }

    fn recv_from(&mut self, sz: usize, buff: usize, lr: usize) -> Result<()> {
        let conn = if lr == LEFTWARD {
            &mut self.right
        } else {
            &mut self.left
        };
        self.pool
            .recv(recv_id(sz, buff, lr), conn, WorkId::recv(buff, lr))
    }

    /// Polls this wire's left, then right connection.
    fn poll_wire(&mut self, max: usize) -> Result<Vec<WorkId>> {
        let mut wcs = mem::take(&mut self.wcs);
        wcs.clear();
        link::poll(
            &mut self.pool,
            [&mut self.left, &mut self.right],
            max,
            &mut wcs,
        )?;
        Ok(wcs)
    }

    /// Polls the connection used for direction `dir` sends or receives.
    fn poll_conn(&mut self, left: bool) -> Result<Vec<WorkId>> {
        let mut wcs = mem::take(&mut self.wcs);
        wcs.clear();
        let conn = if left {
            &mut self.left
        } else {
            &mut self.right
        };
        link::poll(&mut self.pool, [conn], PIPELINE, &mut wcs)?;
        Ok(wcs)
    }

    /// Stages the `count`th slice of direction `lr` and sends it. Step 0
    /// reads the separate input if present. Subsequent steps forward the output.
    #[allow(clippy::too_many_arguments, reason = "the pass state, unpacked")]
    fn send_slice<T: Element>(
        &mut self,
        out: &mut Pieces<'_, T>,
        source: RecvOp<'_, T>,
        pass: &Pass,
        framing: Framing,
        buff: usize,
        lr: usize,
        count: usize,
    ) -> Result<()> {
        let Framing { sz, n, .. } = framing;
        let offset = pass.slice.offset[lr] + count * n;
        let len = n.min(pass.send_limit(lr).saturating_sub(offset));
        let at = pass.send_offset[lr] + offset;
        let src = if len == 0 {
            &[]
        } else {
            match source {
                RecvOp::Gather(input) => &input[offset..offset + len],
                RecvOp::Reduce(_, input) => &input[at..at + len],
                RecvOp::Copy | RecvOp::ReduceInPlace(_) => &*out.get(at, len),
            }
        };
        self.pool.stage(send_id(sz, buff, lr), src)?;
        self.send_to(sz, buff, lr)
    }

    /// `size - 1` pipelined steps in every direction: send the current
    /// window, apply `recv_op` to the neighbour's, rotate.
    fn ring_pass<T: Element>(
        &mut self,
        out: &mut Pieces<'_, T>,
        recv_op: RecvOp<'_, T>,
        pass: &mut Pass,
    ) -> Result<()> {
        let dirs = pass.dirs;
        let wc_num = PIPELINE * 2 * dirs;
        let framing = Framing::new::<T>(self.classes, pass.per_wire);
        let Framing { sz, n, n_steps } = framing;
        let mut in_flight = 0;

        for k in 0..self.size - 1 {
            let source = if k == 0 { recv_op } else { RecvOp::Copy };
            let mut send_count = [0; 2];
            let mut recv_count = [0; 2];

            let mut buff = 0;
            while buff < n_steps && buff < PIPELINE {
                for lr in 0..dirs {
                    self.recv_from(sz, buff, lr)?;
                }
                for (lr, count) in send_count.iter_mut().enumerate().take(dirs) {
                    self.send_slice(out, source, pass, framing, buff, lr, *count)?;
                    *count += 1;
                }
                buff += 1;
                in_flight += 2 * dirs;
            }

            // Fill just this wire's own slices while its first transfers run.
            if let RecvOp::Gather(input) = source {
                for lr in 0..dirs {
                    let start = pass.slice.offset[lr];
                    let end = pass.slice.end[lr];
                    if start < end {
                        out.get(pass.send_offset[lr] + start, end - start)
                            .copy_from_slice(&input[start..end]);
                    }
                }
            }

            while in_flight > 0 {
                let wcs = self.poll_wire(wc_num)?;
                for work in &wcs {
                    in_flight -= 1;
                    let lr = work.peer;
                    if work.kind == WorkKind::Send && send_count[lr] < n_steps {
                        self.send_slice(out, source, pass, framing, work.buff, lr, send_count[lr])?;
                        in_flight += 1;
                        send_count[lr] += 1;
                    } else if work.kind == WorkKind::Recv {
                        let offset = pass.slice.offset[lr] + recv_count[lr] * n;
                        let len = n.min(pass.recv_limit(lr).saturating_sub(offset));
                        if len > 0 {
                            let at = pass.recv_offset[lr] + offset;
                            let recv = self.pool.view::<T>(recv_id(sz, work.buff, lr), len)?;
                            let dst = out.get(at, len);
                            recv_op.apply(dst, recv, at);
                        }
                        recv_count[lr] += 1;
                        if recv_count[lr] + (PIPELINE - 1) < n_steps {
                            self.recv_from(sz, work.buff, lr)?;
                            in_flight += 1;
                        }
                    }
                }
                self.wcs = wcs;
            }
            pass.rotate();
        }
        Ok(())
    }

    /// With two ranks and one frame group per direction, the second pass
    /// returns exactly the first pass's reduced slice. Use a separate buffer
    /// for each pass so neither direction waits for the other to drain.
    fn reduce_pair<T: Element>(
        &mut self,
        out: &mut Pieces<'_, T>,
        reduce: RecvOp<'_, T>,
        pass: &Pass,
        framing: Framing,
    ) -> Result<()> {
        let sz = framing.sz;
        for lr in 0..pass.dirs {
            self.recv_from(sz, 0, lr)?;
        }
        for lr in 0..pass.dirs {
            self.send_slice(out, reduce, pass, framing, 0, lr, 0)?;
        }
        for lr in 0..pass.dirs {
            self.recv_from(sz, 1, lr)?;
        }
        let mut pending = 4 * pass.dirs;
        while pending != 0 {
            let wcs = self.poll_wire(pending)?;
            pending -= wcs.len();
            for work in wcs.iter().filter(|w| w.kind == WorkKind::Recv) {
                let lr = work.peer;
                let start = pass.slice.offset[lr];
                let first = work.buff == 0;
                let (base, end) = if first {
                    (pass.recv_offset[lr], pass.recv_limit(lr))
                } else {
                    (pass.send_offset[lr], pass.send_limit(lr))
                };
                if start < end {
                    let len = end - start;
                    let at = base + start;
                    let recv = self.pool.view::<T>(recv_id(sz, work.buff, lr), len)?;
                    let dst = out.get(at, len);
                    if first {
                        reduce.apply(dst, recv, at);
                        self.pool.stage(send_id(sz, 1, lr), dst)?;
                    } else {
                        dst.copy_from_slice(recv);
                    }
                } else if first {
                    self.pool.stage::<T>(send_id(sz, 1, lr), &[])?;
                }
                // Empty slices still post a matching transfer, as in ring_pass.
                if first {
                    self.send_to(sz, 1, lr)?;
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Ring all-reduce (reduce-scatter, then all-gather) of this wire's
    /// slices. Without `input` it is in place.
    fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: Option<&[T]>,
        out: &mut Pieces<'_, T>,
        geometry: Geometry,
    ) -> Result<()> {
        let (left, right) = neighbours(self.rank, self.size);
        let mut pass = Pass {
            dirs: geometry.slice.dirs,
            limit: geometry.limit,
            stride: geometry.chunk,
            total: self.size * geometry.chunk,
            per_wire: geometry.per_wire,
            slice: geometry.slice,
            send_offset: [self.rank * geometry.chunk; 2],
            recv_offset: [left * geometry.chunk, right * geometry.chunk],
        };
        let reduce = match input {
            Some(input) => RecvOp::Reduce(op, input),
            None => RecvOp::ReduceInPlace(op),
        };
        let framing = Framing::new::<T>(self.classes, geometry.per_wire);
        if self.size == 2 && framing.n_steps == 1 {
            return self.reduce_pair(out, reduce, &pass, framing);
        }
        self.ring_pass(out, reduce, &mut pass)?;
        self.ring_pass(out, RecvOp::Copy, &mut pass)
    }

    /// Grant one send to the left neighbour only after posting its RX.
    fn grant(&mut self, sz: usize, buff: usize) -> Result<()> {
        self.recv_from(sz, buff, RIGHTWARD)?;
        self.pool.stage::<u8>(send_id(0, buff, LEFTWARD), &[])?;
        self.send_to(0, buff, LEFTWARD)
    }

    /// Data travels right and credits left. A slot has four completions,
    /// two in each direction. The next slot can complete out of order.
    fn stream_gather(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        let (sz, n) = self
            .classes
            .buffer_for(bytes.min(MAX_BUFFER_SIZE).next_power_of_two());
        let hops = self.size - 1;
        // The entry point checked bytes × size before any posts.
        let steps = bytes.div_ceil(n) * hops;
        let mut completed = [0; PIPELINE];
        let mut credit = [false; PIPELINE];
        for buff in 0..steps.min(PIPELINE) {
            self.recv_from(0, buff, LEFTWARD)?;
        }
        for buff in 0..steps.min(PIPELINE) {
            self.grant(sz, buff)?;
        }

        for step in 0..steps {
            let buff = step % PIPELINE;
            let hop = step % hops;
            let offset = step / hops * n;
            let len = n.min(bytes - offset);
            let refill = step + PIPELINE < steps;
            if hop == 0 {
                let tx = send_id(sz, buff, RIGHTWARD);
                self.pool.produce(tx, offset, len, io)?;
            }

            let mut posted = false;
            while completed[buff] < 3 {
                if !posted && credit[buff] {
                    // The peer can grant another credit as soon as it
                    // sees this send, so make room first.
                    if refill {
                        self.recv_from(0, buff, LEFTWARD)?;
                    }
                    credit[buff] = false;
                    posted = true;
                    if hop == 0 {
                        let tx = send_id(sz, buff, RIGHTWARD);
                        let work = WorkId::send(buff, RIGHTWARD);
                        self.pool.send(tx, [(&mut self.right, work)])?;
                        io.consume(self.rank, offset, &self.pool.sending(tx)?[..len])?;
                    } else {
                        self.send_to(sz, buff, RIGHTWARD)?;
                    }
                }
                let wcs = self.poll_wire(4 * PIPELINE)?;
                for work in &wcs {
                    if work.peer == LEFTWARD && work.kind == WorkKind::Recv {
                        credit[work.buff] = true;
                    } else {
                        completed[work.buff] += 1;
                    }
                }
                self.wcs = wcs;
            }

            completed[buff] = 0;
            let rx = recv_id(sz, buff, RIGHTWARD);
            let owner = (self.rank + self.size - hop - 1) % self.size;
            io.consume(owner, offset, &self.pool.bytes(rx)?[..len])?;
            if hop + 1 < hops {
                let tx = send_id(sz, (step + 1) % PIPELINE, RIGHTWARD);
                self.pool.forward(rx, tx, len)?;
            }
            if refill {
                self.grant(sz, buff)?;
            }
        }
        Ok(())
    }

    /// Ring all-gather of this wire's slices of every rank's `stride`
    /// bytes, in both directions.
    fn all_gather(
        &mut self,
        input: &[u8],
        out: &mut Pieces<'_, u8>,
        geometry: Geometry,
    ) -> Result<()> {
        let (left, right) = neighbours(self.rank, self.size);
        let stride = geometry.chunk;
        let mut pass = Pass {
            dirs: 2,
            limit: stride * self.size,
            stride,
            total: stride * self.size,
            per_wire: geometry.per_wire,
            slice: geometry.slice,
            send_offset: [self.rank * stride; 2],
            recv_offset: [left * stride, right * stride],
        };
        self.ring_pass(out, RecvOp::Gather(input), &mut pass)
    }

    /// Dual-direction ring reduce-scatter converging on chunk `rank`: the
    /// output (one chunk) holds the rolling partial; a received slice is
    /// reduced into it only once the matching send slice was staged.
    fn reduce_scatter<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        out: &mut Pieces<'_, T>,
        geometry: Geometry,
    ) -> Result<()> {
        let (rank, size, chunk) = (self.rank, self.size, geometry.chunk);
        let total = size * chunk;
        let mut step = ScatterStep {
            op,
            input,
            slice: geometry.slice,
            framing: Framing::new::<T>(self.classes, geometry.per_wire),
            first: true,
            in_send: [
                ((rank + size - 1) % size) * chunk,
                ((rank + 1) % size) * chunk,
            ],
            in_recv: [
                ((rank + 2 * size - 2) % size) * chunk,
                ((rank + 2) % size) * chunk,
            ],
        };
        let Framing { sz, n_steps, .. } = step.framing;
        let mut in_flight = 0;

        for _ in 0..size - 1 {
            let mut dirs = [DirCounts::default(); 2];
            let mut buff = 0;
            while buff < n_steps && buff < PIPELINE {
                for lr in 0..2 {
                    self.recv_from(sz, buff, lr)?;
                }
                for (lr, counts) in dirs.iter_mut().enumerate() {
                    step.send(self, out, buff, lr, counts.send)?;
                    counts.send += 1;
                }
                buff += 1;
                in_flight += 4;
            }

            while in_flight > 0 {
                let wcs = self.poll_wire(PIPELINE * 4)?;
                for work in &wcs {
                    in_flight -= 1;
                    let lr = work.peer;
                    let counts = &mut dirs[lr];
                    if work.kind == WorkKind::Send {
                        if counts.send < n_steps {
                            step.send(self, out, work.buff, lr, counts.send)?;
                            counts.send += 1;
                            in_flight += 1;
                        }
                    } else {
                        counts.deferred += 1;
                    }
                    in_flight += step.drain(self, out, lr, counts)?;
                }
                self.wcs = wcs;
            }

            step.first = false;
            step.in_send[0] = (step.in_send[0] + total - chunk) % total;
            step.in_recv[0] = (step.in_recv[0] + total - chunk) % total;
            step.in_send[1] = (step.in_send[1] + chunk) % total;
            step.in_recv[1] = (step.in_recv[1] + chunk) % total;
        }
        Ok(())
    }

    /// Sends this wire's slice of `data` in direction `dir`.
    fn send(&mut self, data: &[u8], dir: usize, bytes_per_wire: usize) -> Result<()> {
        let (sz, n) = self.classes.buffer_for(bytes_per_wire);
        let limit = data.len();
        let mut in_flight = 0;
        let mut read_offset = 0;
        let mut buff = 0;
        while read_offset < limit && buff < PIPELINE {
            self.pool.stage(
                send_id(sz, buff, dir),
                &data[read_offset..limit.min(read_offset + n)],
            )?;
            self.send_to(sz, buff, dir)?;
            buff += 1;
            read_offset += n;
            in_flight += 1;
        }
        while in_flight > 0 {
            let wcs = self.poll_conn(dir == LEFTWARD)?;
            for work in &wcs {
                in_flight -= 1;
                if read_offset < limit {
                    self.pool.stage(
                        send_id(sz, work.buff, dir),
                        &data[read_offset..limit.min(read_offset + n)],
                    )?;
                    self.send_to(sz, work.buff, dir)?;
                    read_offset += n;
                    in_flight += 1;
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Receives this wire's slice into `out` from direction `dir`.
    fn recv<T>(&mut self, out: &mut [T], dir: usize, bytes_per_wire: usize) -> Result<()>
    where
        [T]: Sink,
    {
        let (sz, n) = self.classes.buffer_for(bytes_per_wire);
        let limit = out.len();
        let mut in_flight = 0;
        let mut write_offset = 0;
        let mut buff = 0;
        while write_offset + n * buff < limit && buff < PIPELINE {
            self.recv_from(sz, buff, dir)?;
            buff += 1;
            in_flight += 1;
        }
        while in_flight > 0 {
            let wcs = self.poll_conn(dir != LEFTWARD)?;
            for work in &wcs {
                in_flight -= 1;
                let len = limit.saturating_sub(write_offset).min(n);
                let recv = self.pool.view::<u8>(recv_id(sz, work.buff, dir), len)?;
                out.write_from(write_offset, recv)?;
                write_offset += n;
                if write_offset + (PIPELINE - 1) * n < limit {
                    self.recv_from(sz, work.buff, dir)?;
                    in_flight += 1;
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }
}

/// How a collective is split over wires.
#[derive(Clone, Copy)]
struct Geometry {
    /// Elements per chunk (the window stride).
    chunk: usize,
    /// Elements per wire and direction.
    per_wire: usize,
    /// Data length in elements.
    limit: usize,
    /// This wire's slice of a chunk.
    slice: WireSlice,
}

/// A JACCL group where each rank connects only to its two neighbours:
/// highest bandwidth for large messages over several connections.
pub struct RingGroup<L: Link> {
    rank: usize,
    size: usize,
    wires: Vec<RingWire<L>>,
    failure: Arc<Failure>,
    workers: Workers,
    /// Kept open for the group's lifetime, as JACCL does.
    pub(crate) control: Option<SideChannel>,
}

impl<L: Link> Cancellable for RingGroup<L> {
    fn failure(&self) -> &Arc<Failure> {
        &self.failure
    }
}

impl<L: Link> RingGroup<L> {
    /// Connects rank `rank` of a `size`-rank ring through `left` and
    /// `right` (one device name per connection towards each neighbour).
    pub fn new<B: Backend<Link = L>>(
        backend: &mut B,
        rank: usize,
        size: usize,
        left: &[String],
        right: &[String],
        mut side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        if left.len() > RING_MAX_CONNS || right.len() > RING_MAX_CONNS {
            return Err(Error::Config(format!(
                "up to {RING_MAX_CONNS} connections per direction are supported but {} were provided",
                left.len().max(right.len())
            )));
        }
        if left.len() != right.len() || left.is_empty() || size < 2 || rank >= size {
            return Err(Error::Config("invalid ring connectivity".into()));
        }
        let failure = Arc::new(Failure::default());
        let mut open = |names: &[String]| -> Result<Vec<Conn<L>>> {
            names
                .iter()
                .map(|name| {
                    Conn::open(backend, name, &failure, || {
                        let wires = names.len();
                        let pairs = 2 * wires;
                        format!("ring, {size} ranks, {wires} wires, {pairs} queue pairs per rank")
                    })
                })
                .collect()
        };
        // In a two-rank ring both directions can share a physical port.
        // Reserve matching paths in the same order at both ends.
        let (lefts, rights) = if size == 2 && rank == 1 {
            let rights = open(right)?;
            (open(left)?, rights)
        } else {
            (open(left)?, open(right)?)
        };
        let mut wires: Vec<RingWire<L>> = lefts
            .into_iter()
            .zip(rights)
            .map(|(left, right)| RingWire {
                rank,
                size,
                classes,
                left,
                right,
                pool: Pool::default(),
                wcs: Vec::with_capacity(PIPELINE * 4),
            })
            .collect();
        for wire in &mut wires {
            wire.allocate()?;
        }
        for wire in &mut wires {
            wire.left.link_mut().init()?;
        }
        for wire in &mut wires {
            wire.right.link_mut().init()?;
        }

        let left_info = wires
            .iter()
            .map(|wire| wire.left.link().destination())
            .collect::<Result<Vec<_>>>()?;
        let right_info = wires
            .iter()
            .map(|wire| wire.right.link().destination())
            .collect::<Result<Vec<_>>>()?;
        let all_left = side_channel.all_gather_destinations(&left_info)?;
        let all_right = side_channel.all_gather_destinations(&right_info)?;
        let (left_peer, right_peer) = neighbours(rank, size);
        let missing =
            |peer: usize| Error::Protocol(format!("rank {peer} sent too few destinations"));
        for (i, wire) in wires.iter_mut().enumerate() {
            let remote = all_right[left_peer]
                .get(i)
                .ok_or_else(|| missing(left_peer))?;
            wire.left.link_mut().connect(remote)?;
        }
        for (i, wire) in wires.iter_mut().enumerate() {
            let remote = all_left[right_peer]
                .get(i)
                .ok_or_else(|| missing(right_peer))?;
            wire.right.link_mut().connect(remote)?;
        }
        // Before the barrier, so a rank that cannot start them fails every
        // rank's setup.
        let workers = Workers::new(wires.len())?;
        side_channel.barrier()?;

        Ok(Self {
            rank,
            size,
            workers,
            wires,
            failure,
            control: Some(side_channel),
        })
    }

    /// This rank.
    pub fn rank(&self) -> usize {
        self.rank
    }

    /// Number of ranks.
    pub fn size(&self) -> usize {
        self.size
    }

    fn run<J: Send>(
        &mut self,
        jobs: Vec<J>,
        f: impl Fn(&mut RingWire<L>, J) -> Result<()> + Sync,
    ) -> Result<()> {
        self.failure.check()?;
        let jobs: Vec<_> = self.wires.iter_mut().zip(jobs).collect();
        self.workers
            .dispatch(jobs, &self.failure, |(wire, job)| f(wire, job))
    }

    /// Run each wire on its own pieces, borrowing the output directly for one wire.
    fn run_pieces<T: Send>(
        &mut self,
        data: &mut [T],
        chunk: usize,
        chunks: usize,
        dirs: usize,
        wires: usize,
        run: impl Fn(&mut RingWire<L>, Geometry, &mut Pieces<'_, T>) -> Result<()> + Sync,
    ) -> Result<()> {
        let limit = data.len();
        let per_wire = chunk.div_ceil(dirs * wires);
        let slice = |wire| WireSlice::new(chunk, dirs, wires, per_wire, wire);
        let geometry = |slice| Geometry {
            chunk,
            per_wire,
            limit,
            slice,
        };
        if wires == 1 {
            return split::single(&self.failure, || {
                run(
                    &mut self.wires[0],
                    geometry(slice(0)),
                    &mut Pieces::Whole(data),
                )
            });
        }
        let slices: Vec<_> = (0..wires).map(slice).collect();
        let pieces = Pieces::split(data, chunk, chunks, &slices);
        let jobs = slices.into_iter().map(geometry).zip(pieces).collect();
        self.run(jobs, |wire, (geometry, mut out)| {
            run(wire, geometry, &mut out)
        })
    }

    /// Reduces `input` across ranks into `output` (same length).
    pub fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        output: &mut [T],
    ) -> Result<()> {
        check_len(output.len(), input.len())?;
        self.all_reduce_impl(op, Some(input), output)
    }

    /// Reduces `data` across ranks in place.
    pub fn all_reduce_in_place<T: Element>(&mut self, op: ReduceOp, data: &mut [T]) -> Result<()> {
        self.all_reduce_impl(op, None, data)
    }

    fn all_reduce_impl<T: Element>(
        &mut self,
        op: ReduceOp,
        input: Option<&[T]>,
        output: &mut [T],
    ) -> Result<()> {
        let count = output.len();
        let n_bytes = mem::size_of_val(output);
        let conns = self.wires.len();
        let (dirs, wires) = if n_bytes <= 32768 || count < self.size * 2 * conns {
            (1, 1)
        } else {
            (2, conns)
        };
        let chunk = count.div_ceil(self.size);
        if chunk == 0 {
            return self.failure.check();
        }
        self.run_pieces(
            output,
            chunk,
            self.size,
            dirs,
            wires,
            |wire, geometry, out| wire.all_reduce(op, input, out, geometry),
        )
    }

    /// Run a streaming gather on the first wire. See [`crate::Group::all_gather_with`].
    pub fn all_gather_with(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        split::stream(&self.failure, bytes, self.size, || {
            self.wires[0].stream_gather(bytes, io).and(io.finish())
        })
    }

    /// Gathers every rank's `input` into `output`, rank `r`'s at
    /// `output[r * input.len()..]`.
    pub fn all_gather(&mut self, input: &[u8], output: &mut [u8]) -> Result<()> {
        let n = input.len();
        check_len(output.len(), n * self.size)?;
        if n == 0 {
            return self.failure.check();
        }
        self.run_pieces(
            output,
            n,
            self.size,
            2,
            self.wires.len(),
            |wire, geometry, out| wire.all_gather(input, out, geometry),
        )
    }

    /// Reduce-scatter with a sum: `input` holds `size` chunks of
    /// `output.len()` elements; rank `r` receives the sum of every rank's
    /// chunk `r`.
    pub fn sum_scatter<T: Element>(&mut self, input: &[T], output: &mut [T]) -> Result<()> {
        let count = output.len();
        check_len(input.len(), count * self.size)?;
        let total = self.size * count;
        let conns = self.wires.len();
        let wires = if total < self.size * 2 * conns || mem::size_of_val(output) <= 65536 {
            1
        } else {
            conns
        };
        if count == 0 {
            return self.failure.check();
        }
        self.run_pieces(output, count, 1, 2, wires, |wire, geometry, out| {
            wire.reduce_scatter(ReduceOp::Sum, input, out, geometry)
        })
    }

    /// Fails unless [`send`](Self::send) and [`recv`](Self::recv) can
    /// reach `peer`: a direct neighbour.
    pub fn check_peer(&self, peer: usize) -> Result<()> {
        let (left, right) = neighbours(self.rank, self.size);
        if peer != left && peer != right {
            return Err(Error::InvalidArgument(format!(
                "in ring mode send and recv are only supported to direct neighbors, not {peer} from {}",
                self.rank
            )));
        }
        Ok(())
    }

    fn neighbour_dir(&self, peer: usize, op: &str) -> Result<bool> {
        self.check_peer(peer)?;
        let (left, right) = neighbours(self.rank, self.size);
        Ok(match op {
            // With two ranks left is right: sends go left, receives right.
            "send" => peer == left,
            _ => peer == right,
        })
    }

    /// Sends `data` to neighbour `dst`, which must
    /// [`recv`](Self::recv) the same length.
    pub fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        let dir = usize::from(self.neighbour_dir(dst, "send")?);
        if self.wires.len() == 1 {
            return split::single(&self.failure, || self.wires[0].send(data, dir, data.len()));
        }
        let per = data.len().div_ceil(self.wires.len());
        let jobs: Vec<_> = split::even(data.len(), self.wires.len())
            .into_iter()
            .map(|(offset, len)| &data[offset..offset + len])
            .collect();
        self.run(jobs, |wire, data| wire.send(data, dir, per))
    }

    /// Receives `out.len()` bytes from neighbour `src`.
    pub fn recv(&mut self, out: &mut [u8], src: usize) -> Result<()> {
        self.recv_into(out, src)
    }

    /// Receive into initialized bytes or caller-provided uninitialized storage.
    pub(crate) fn recv_into<T: Send>(&mut self, out: &mut [T], src: usize) -> Result<()>
    where
        [T]: Sink,
    {
        let dir = usize::from(self.neighbour_dir(src, "recv")?);
        if self.wires.len() == 1 {
            return split::single(&self.failure, || self.wires[0].recv(out, dir, out.len()));
        }
        let per = out.len().div_ceil(self.wires.len());
        let lens: Vec<_> = split::even(out.len(), self.wires.len())
            .into_iter()
            .map(|(_, len)| len)
            .collect();
        let jobs = split::split_mut(out, lens);
        self.run(jobs, |wire, out| wire.recv(out, dir, per))
    }

    /// Waits for every rank: an in-place all-sum of one byte.
    pub fn barrier(&mut self) -> Result<()> {
        self.all_reduce_in_place(ReduceOp::Sum, &mut [0_u8])
    }
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;
    use crate::fake::{Fabric, Stage, local_all_gathers};
    use crate::wire::FRAME_SIZE;

    /// Check the two-rank fast path and the general ring with reused send slots.
    #[test]
    fn empty_ring_slices_clear_reused_slots() {
        check_ring_padding(2);
        check_ring_padding(3);
    }

    /// Prime a full frame per rank, then inspect the frames received for a one-byte sum.
    fn check_ring_padding(size: usize) {
        let fabric = Arc::new(Fabric::default());
        thread::scope(|scope| {
            for (rank, gather) in local_all_gathers(size).into_iter().enumerate() {
                let mut backend = fabric.backend();
                scope.spawn(move || {
                    let devices = ["rdma_en0".to_owned()];
                    let mut group = RingGroup::new(
                        &mut backend,
                        rank,
                        size,
                        &devices,
                        &devices,
                        SideChannel::new(size, gather),
                        SizeClasses::Enabled,
                    )
                    .unwrap();
                    if size == 2 {
                        // Fake QPNs increase in open order. Each left connection
                        // must match its neighbour's right on a shared cable.
                        let wire = &group.wires[0];
                        let left = wire.left.link().destination().unwrap().queue_pair_number;
                        let right = wire.right.link().destination().unwrap().queue_pair_number;
                        assert_eq!(left < right, rank == 0);
                    }
                    // The pair receives the empty tail in a different slot on each rank.
                    // The general ring reuses slot 0 for both passes.
                    let buff = if size == 2 { rank } else { 0 };
                    let id = recv_id(0, buff, RIGHTWARD);
                    let mut data = vec![1_u8; size * FRAME_SIZE];
                    group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
                    let frame = group.wires[0].pool.bytes(id).unwrap();
                    let primed = frame.iter().all(|&b| b != 0);

                    let mut sum = [1_u8];
                    group.all_reduce_in_place(ReduceOp::Sum, &mut sum).unwrap();
                    assert_eq!(usize::from(sum[0]), size);
                    let frame = group.wires[0].pool.bytes(id).unwrap();
                    assert!(primed);
                    assert_eq!(frame.len(), FRAME_SIZE);
                    // Only rank 1 of the three-rank ring receives the sum last.
                    let expected = if size == 3 && rank == 1 { sum[0] } else { 0 };
                    assert_eq!(frame[0], expected);
                    assert!(frame[1..].iter().all(|&b| b == 0));
                });
            }
        });
        // Two reductions of two passes each, with size - 1 steps per pass.
        assert_eq!(fabric.steps(Stage::PostSend), 4 * size * (size - 1));
    }
}
