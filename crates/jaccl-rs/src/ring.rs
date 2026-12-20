//! The ring group (`RingGroup` / `RingImpl`).

use core::mem;
use std::sync::Arc;

use crate::cancel::{Cancellable, Failure};
use crate::config::{StreamWindow, neighbours};
use crate::data::{Pieces, WireSlice, check_len};
use crate::element::{Element, ReduceOp};
use crate::error::{Error, Result};
use crate::link::{self, Backend, Conn, Link, Pool, Schedule};
use crate::memory::{Gather, Sink};
use crate::side_channel::{self, SideChannel};
use crate::split::{self, Workers};
use crate::wire::{
    BUFFER_SIZES, FRAME_SIZE, MAX_BUFFER_SIZE, NUM_BUFFERS, RING_MAX_CONNS, SizeClasses, WorkId,
    WorkKind,
};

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
    /// Extended streaming negotiated on a two-rank ring with all size classes.
    window_enabled: bool,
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
    fn new<T>(
        pool: &mut Pool<impl Link>,
        classes: SizeClasses,
        per_wire: usize,
        schedule: Schedule,
    ) -> Self {
        // A pair of single-frame posts can overlap in the ring pipeline.
        // Keep larger transfers on the multi-frame path.
        let len = per_wire * mem::size_of::<T>();
        let classes =
            if pool.is_sequenced() && len <= PIPELINE * (FRAME_SIZE - pool.trailer_bytes()) {
                SizeClasses::FrameOnly
            } else {
                classes
            };
        let (sz, bytes) = pool.framing(classes, len, schedule);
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
        let schedule = match recv_op {
            RecvOp::Gather(_) => Schedule::RingGather,
            _ => Schedule::RingReduce,
        };
        let framing = Framing::new::<T>(&mut self.pool, self.classes, pass.per_wire, schedule);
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
        let framing = Framing::new::<T>(
            &mut self.pool,
            self.classes,
            geometry.per_wire,
            Schedule::RingReduce,
        );
        if self.size == 2 && framing.n_steps == 1 {
            return self.reduce_pair(out, reduce, &pass, framing);
        }
        self.ring_pass(out, reduce, &mut pass)?;
        self.ring_pass(out, RecvOp::Copy, &mut pass)
    }

    /// Both directions reach the same peer. Prepost the entire exchange
    /// and drain it before reuse, with no forwarding or refill credits.
    fn stream_pair(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        // A single five- to eight-frame send beat two smaller posts
        // in the latency sweep. Count the trailer before splitting.
        let frames = (bytes + self.pool.trailer_bytes()).div_ceil(FRAME_SIZE);
        let dirs = if bytes <= FRAME_SIZE || (5..=8).contains(&frames) {
            1
        } else {
            2
        };
        let width = bytes.div_ceil(dirs);
        let slice = WireSlice::new(bytes, dirs, 1, width, 0);
        let (sz, capacity) = self.pool.framing(self.classes, width, Schedule::Stream);
        debug_assert!(width <= capacity);

        for lr in 0..dirs {
            self.recv_from(sz, 0, lr)?;
        }

        // Consume before giving the slot to the provider. A single
        // destination needs no shared send buffer.
        let links = [&mut self.right, &mut self.left];
        for (lr, conn) in links.into_iter().take(dirs).enumerate() {
            let offset = slice.offset[lr];
            let len = slice.end[lr] - offset;
            let tx = send_id(sz, 0, lr);
            self.pool.produce(tx, offset, len, io)?;
            io.consume(self.rank, offset, &self.pool.bytes(tx)?[..len])?;
            self.pool.send_one(tx, conn, WorkId::send(0, lr))?;
        }

        self.drain_pair(dirs)?;

        // Verify both directions before exposing any remote bytes.
        for lr in 0..dirs {
            let offset = slice.offset[lr];
            let len = slice.end[lr] - offset;
            let rx = self.pool.bytes(recv_id(sz, 0, lr))?;
            io.consume(1 - self.rank, offset, &rx[..len])?;
        }
        Ok(())
    }

    /// Complete and validate every send and receive before remote delivery.
    fn drain_pair(&mut self, posts: usize) -> Result<()> {
        let mut pending = 2 * posts;
        while pending != 0 {
            self.wcs = self.poll_wire(pending)?;
            pending -= self.wcs.len();
        }
        Ok(())
    }

    /// One or two slots per direction. Post all receives before user code,
    /// then overlap transmission with the remaining copies.
    fn stream_window(&mut self, bytes: usize, payload: usize, io: &mut impl Gather) -> Result<()> {
        let posts = 2 * bytes.div_ceil(2 * payload);
        let width = bytes.div_ceil(posts);
        let (sz, capacity) = self.pool.framing(self.classes, width, Schedule::Stream);
        debug_assert!(posts <= 2 * PIPELINE && width <= capacity);

        // Alternate directions in increasing offset order, then reuse
        // the same layout for both local and remote callbacks.
        let slices = (0..posts).map(|i| {
            let offset = i * width;
            (i / 2, i % 2, offset, width.min(bytes - offset))
        });
        for (buff, lr, _, _) in slices.clone() {
            self.recv_from(sz, buff, lr)?;
        }

        for (buff, lr, offset, len) in slices.clone() {
            self.post_stream_slice(sz, buff, lr, offset, len, io)?;
        }

        // Finish reading the source before queuing destination writes.
        // Shared slots remain readable until the completion drain.
        for (buff, lr, offset, len) in slices.clone() {
            let tx = self.pool.sending(send_id(sz, buff, lr))?;
            io.consume(self.rank, offset, &tx[..len])?;
        }
        self.drain_pair(posts)?;

        for (buff, lr, offset, len) in slices {
            let rx = self.pool.bytes(recv_id(sz, buff, lr))?;
            io.consume(1 - self.rank, offset, &rx[..len])?;
        }
        Ok(())
    }

    /// Keep a readable view of a posted slice for the local consumer.
    fn post_stream_slice(
        &mut self,
        sz: usize,
        buff: usize,
        lr: usize,
        offset: usize,
        len: usize,
        io: &mut impl Gather,
    ) -> Result<()> {
        let tx = send_id(sz, buff, lr);
        self.pool.produce(tx, offset, len, io)?;
        let conn = if lr == RIGHTWARD {
            &mut self.right
        } else {
            &mut self.left
        };
        self.pool.send(tx, [(conn, WorkId::send(buff, lr))])
    }

    /// Roll two sends through four preposted receives, alternating directions.
    fn stream_refill(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        const SLOTS: usize = 2 * PIPELINE;
        // Bound time to first delivery while keeping shared send overhead low.
        const MAX_POST: usize = 256 * 1024;

        let (sz, width) = self
            .pool
            .sequenced_framing(self.classes, bytes, MAX_POST)
            .expect("extended streams negotiate sequences");
        let posts = bytes.div_ceil(width);
        debug_assert!(posts > SLOTS);
        for i in 0..SLOTS {
            self.recv_from(sz, i / 2, i % 2)?;
        }

        let mut completed = [0; SLOTS];
        let mut sent = 0;
        for i in 0..posts {
            // Receipt of slice i proves the peer already posted receive i+2.
            // In turn, post receive i+4 before sending i+2. No credit packet
            // or assumption about buffering an early refill is needed.
            while sent < (i + 2).min(posts) {
                let (buff, lr) = (sent / 2 % PIPELINE, sent % 2);
                let offset = sent * width;
                let len = width.min(bytes - offset);
                self.post_stream_slice(sz, buff, lr, offset, len, io)?;
                let tx = self.pool.sending(send_id(sz, buff, lr))?;
                io.consume(self.rank, offset, &tx[..len])?;
                sent += 1;
            }

            // Completions can cross lanes. Retire a slot only after its
            // send and validated receive, in increasing callback order.
            let slot = i % SLOTS;
            while completed[slot] < 2 {
                self.wcs = self.poll_wire(2 * SLOTS)?;
                for work in &self.wcs {
                    completed[2 * work.buff + work.peer] += 1;
                }
            }
            completed[slot] = 0;

            let (buff, lr) = (slot / 2, slot % 2);
            let offset = i * width;
            let len = width.min(bytes - offset);
            let rx = self.pool.bytes(recv_id(sz, buff, lr))?;
            io.consume(1 - self.rank, offset, &rx[..len])?;
            if i + SLOTS < posts {
                self.recv_from(sz, buff, lr)?;
            }
        }
        Ok(())
    }

    /// Prepost the right neighbour's grant before it can reply.
    fn receive_credit(&mut self, buff: usize) -> Result<()> {
        self.pool.credit(
            recv_id(0, buff, LEFTWARD),
            &mut self.right,
            WorkId::recv(buff, LEFTWARD),
        )
    }

    /// Grant one send to the left neighbour only after posting its RX.
    fn grant(&mut self, sz: usize, buff: usize) -> Result<()> {
        self.recv_from(sz, buff, RIGHTWARD)?;
        self.pool.credit(
            send_id(0, buff, LEFTWARD),
            &mut self.left,
            WorkId::send(buff, LEFTWARD),
        )
    }

    /// Exchange slices directly on eligible pairs, otherwise forward data right and credits left.
    /// Each forwarding slot has two completions per direction. The next
    /// slot can complete out of order.
    fn stream_gather(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        if self.size == 2
            && self.pool.is_sequenced()
            && self.classes == SizeClasses::Enabled
            && (1..=64 * 1024).contains(&bytes)
        {
            return self.stream_pair(bytes, io);
        }
        if self.window_enabled && bytes != 0 {
            let payload = MAX_BUFFER_SIZE - self.pool.trailer_bytes();
            if bytes <= 2 * PIPELINE * payload {
                return self.stream_window(bytes, payload, io);
            }
            return self.stream_refill(bytes, io);
        }

        let (sz, n) = self.pool.framing(self.classes, bytes, Schedule::Stream);
        let hops = self.size - 1;
        // The entry point checked bytes × size before any posts.
        let steps = bytes.div_ceil(n) * hops;
        let mut completed = [0; PIPELINE];
        let mut credit = [false; PIPELINE];
        for buff in 0..steps.min(PIPELINE) {
            self.receive_credit(buff)?;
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
                        self.receive_credit(buff)?;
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
            framing: Framing::new::<T>(
                &mut self.pool,
                self.classes,
                geometry.per_wire,
                Schedule::RingReduce,
            ),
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
        let Framing { sz, n, .. } = Framing::new::<u8>(
            &mut self.pool,
            self.classes,
            bytes_per_wire,
            Schedule::RingMessage,
        );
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
        let Framing { sz, n, .. } = Framing::new::<u8>(
            &mut self.pool,
            self.classes,
            bytes_per_wire,
            Schedule::RingMessage,
        );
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
        side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        Self::open(
            backend,
            rank,
            size,
            (left, right),
            StreamWindow::Standard,
            side_channel,
            classes,
        )
    }

    /// Connect a ring with the streaming schedule requested by the group.
    pub(crate) fn open<B: Backend<Link = L>>(
        backend: &mut B,
        rank: usize,
        size: usize,
        (left, right): (&[String], &[String]),
        stream_window: StreamWindow,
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
                window_enabled: false,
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
        let window =
            stream_window == StreamWindow::Extended && size == 2 && classes == SizeClasses::Enabled;
        let sequenced = if window {
            side_channel::confirm(&mut side_channel, side_channel::STREAM_WINDOW)?
        } else {
            side_channel::negotiate(&mut side_channel, classes)?
        };
        if sequenced {
            for wire in &mut wires {
                wire.pool.enable_sequences(2, None);
                wire.window_enabled = window;
            }
        }

        Ok(Self {
            rank,
            size,
            workers,
            wires,
            failure,
            control: Some(side_channel),
        })
    }

    /// Streaming uses the first wire, even on a multi-wire ring.
    pub(crate) fn has_extended_stream_window(&self) -> bool {
        self.wires[0].window_enabled
    }

    /// Whether all ranks agreed to check sequence numbers on data posts.
    pub fn is_sequenced(&self) -> bool {
        self.wires[0].pool.is_sequenced()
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
        // With two ranks both directions reach the same neighbour, so
        // using both queues earlier preserves each element's operand order.
        let (dirs, wires) =
            if self.size == 2 && self.is_sequenced() && (8192..=32768).contains(&n_bytes) {
                (2, 1)
            } else if n_bytes <= 32768 || count < self.size * 2 * conns {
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
    use crate::fake::{Fabric, FakeLink, Stage, offers};

    /// Check the ring message schedule at each split and refill boundary.
    #[test]
    fn sequenced_ring_pipeline_boundary() {
        let mut pool = Pool::<FakeLink>::default();
        pool.enable_sequences(2, None);
        for (len, class, steps) in [
            (4088, 0, 1),
            (4089, 0, 2),
            (8176, 0, 2),
            (8177, 1, 1),
            (15 * 1024 - 1, 2, 1),
            (15 * 1024, 1, 2),
            (32 * 1024, 3, 2),
            (32 * 1024 + 1, 4, 1),
            (96 * 1024 - 1, 5, 1),
            (96 * 1024, 4, 2),
            (128 * 1024 + 4, 5, 2),
            (144 * 1024, 4, 3),
        ] {
            let frame =
                Framing::new::<u8>(&mut pool, SizeClasses::Enabled, len, Schedule::RingMessage);
            assert_eq!((frame.sz, frame.n_steps), (class, steps));
        }
    }

    /// Check the two-rank fast path and the general ring with reused send slots.
    #[test]
    fn empty_ring_slices_clear_reused_slots() {
        for size in [2, 3] {
            for legacy in [true, false] {
                check_ring_padding(size, legacy);
            }
        }
    }

    /// Prime a full frame per rank, then inspect the frames received for a one-byte sum.
    fn check_ring_padding(size: usize, legacy: bool) {
        let fabric = Arc::new(Fabric::default());
        thread::scope(|scope| {
            for (rank, gather) in offers(size, legacy).into_iter().enumerate() {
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
                    let payload = FRAME_SIZE - group.wires[0].pool.trailer_bytes();
                    let mut data = vec![1_u8; size * payload];
                    group.all_reduce_in_place(ReduceOp::Sum, &mut data).unwrap();
                    let frame = group.wires[0].pool.bytes(id).unwrap();
                    let primed = frame[..payload].iter().all(|&b| b != 0);

                    let mut sum = [1_u8];
                    group.all_reduce_in_place(ReduceOp::Sum, &mut sum).unwrap();
                    assert_eq!(usize::from(sum[0]), size);
                    let frame = group.wires[0].pool.bytes(id).unwrap();
                    assert!(primed);
                    assert_eq!(frame.len(), FRAME_SIZE);
                    // Only rank 1 of the three-rank ring receives the sum last.
                    let expected = if size == 3 && rank == 1 { sum[0] } else { 0 };
                    assert_eq!(frame[0], expected);
                    assert_eq!(group.is_sequenced(), !legacy);
                    let end = if legacy {
                        FRAME_SIZE
                    } else {
                        16 - group.wires[0].pool.trailer_bytes()
                    };
                    assert!(frame[1..end].iter().all(|&b| b == 0));
                });
            }
        });
        // Two reductions of two passes each, with size - 1 steps per pass.
        assert_eq!(fabric.steps(Stage::PostSend), 4 * size * (size - 1));
    }
}
