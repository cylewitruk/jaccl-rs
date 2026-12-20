//! The fully connected mesh group (`MeshGroup` / `MeshImpl`).

#[cfg(all(target_arch = "aarch64", target_vendor = "apple", not(miri)))]
use core::arch::asm;
use core::{array, mem};
use std::sync::Arc;

use crate::cancel::{Cancellable, Failure};
use crate::data::{Io, check_len};
use crate::element::{self, Element, ReduceOp};
use crate::error::{Error, Result};
use crate::link::{self, Backend, Conn, Link, Pool, Schedule};
use crate::memory::{Gather, Sink};
use crate::side_channel::{self, SideChannel};
use crate::split::{self, Workers};
#[cfg(all(target_arch = "aarch64", target_vendor = "apple", not(miri)))]
use crate::wire::FRAME_SIZE;
use crate::wire::{
    BUFFER_SIZES, Destination, MESH_MAX_PEERS, MESH_MULTI_WIRE_MIN_BYTES, NUM_BUFFERS, SizeClasses,
    WorkId, WorkKind,
};

/// Pipelined buffers per peer.
const PIPELINE: usize = NUM_BUFFERS;
/// Completions polled at once by collectives.
const WC_NUM: usize = PIPELINE * MESH_MAX_PEERS * 2;
/// Completions polled at once by send and receive.
const P2P_WC_NUM: usize = PIPELINE;
/// Above this many bytes per wire, all-reduce among more than two ranks
/// reduce-scatters and then all-gathers.
const SCATTER_GATHER_MIN_BYTES: usize = 32 * 1024;

/// Buffer indices of one wire's pool.
#[derive(Clone, Copy)]
struct Layout {
    rank: usize,
    size: usize,
}

impl Layout {
    fn mesh(self, sz: usize, buff: usize, rank: usize) -> usize {
        sz * NUM_BUFFERS * self.size + buff * self.size + rank
    }

    /// This rank's send buffer, sent to every peer.
    fn send(self, sz: usize, buff: usize) -> usize {
        self.mesh(sz, buff, self.rank)
    }

    /// The buffer receiving from `rank`.
    fn recv(self, sz: usize, buff: usize, rank: usize) -> usize {
        self.mesh(sz, buff, rank)
    }

    fn scatter_base(self) -> usize {
        BUFFER_SIZES * NUM_BUFFERS * self.size
    }

    /// The scatter buffer sent to `peer`.
    fn scatter_send(self, sz: usize, buff: usize, peer: usize) -> usize {
        self.scatter_base() + sz * NUM_BUFFERS * 2 * self.size + buff * 2 * self.size + peer
    }

    /// The scatter buffer receiving from `peer`.
    fn scatter_recv(self, sz: usize, buff: usize, peer: usize) -> usize {
        self.scatter_send(sz, buff, peer) + self.size
    }
}

/// One wire of the mesh: a connection to every peer and its buffers.
struct MeshWire<L: Link> {
    layout: Layout,
    classes: SizeClasses,
    /// By peer rank; `None` for this rank.
    conns: Vec<Option<Conn<L>>>,
    pool: Pool<L>,
    /// One local chunk for in-place direct reductions on ranks two and up.
    staging: Vec<u64>,
    wcs: Vec<WorkId>,
}

/// Start the fold on rank zero or one, keeping rank zero on the left.
#[inline]
fn reduce_first_pair<T: Element>(
    op: ReduceOp,
    rank: usize,
    input: Option<&[T]>,
    out: &mut [T],
    recv: &[T],
) {
    match (rank, input) {
        (0, Some(local)) => op.reduce_to(out, local, recv),
        (_, Some(local)) => op.reduce_to(out, recv, local),
        (0, None) => op.reduce_into(out, recv),
        (_, None) => element::reduce_rhs(op, recv, out),
    }
}

/// Prefetch the final KiB of the first frame before the two-rank reduction.
#[cfg(all(target_arch = "aarch64", target_vendor = "apple", not(miri)))]
#[inline]
fn prefetch_received(bytes: &[u8]) {
    const LINE_BYTES: usize = 128;
    // Skip the prefix targeted by librdma-rs's receive hints. This is only a tuning choice.
    const PREFIX_LINES: usize = 24;

    let Some(tail) = bytes.get(PREFIX_LINES * LINE_BYTES..) else {
        return;
    };

    for line in tail
        .chunks(LINE_BYTES)
        .take(FRAME_SIZE / LINE_BYTES - PREFIX_LINES)
    {
        // SAFETY: Each chunk is nonempty and belongs to the completed receive.
        // PRFM only hints at a read. It does not modify memory or registers.
        unsafe {
            asm!(
                "prfm pldl1keep, [{ptr}]",
                ptr = in(reg) line.as_ptr(),
                options(nostack, readonly, preserves_flags),
            );
        }
    }
}

impl<L: Link> MeshWire<L> {
    /// Allocates and registers this wire's buffers, as JACCL does: each
    /// receive buffer with its peer's connection, the send buffer with all.
    fn allocate(&mut self) -> Result<()> {
        let Layout { rank, size } = self.layout;
        let links: Vec<Option<&L>> = self
            .conns
            .iter()
            .map(|conn| conn.as_ref().map(Conn::link))
            .collect();
        let all: Vec<&L> = links.iter().flatten().copied().collect();
        // The first link supplies the common fanout slot. Other links
        // either share its registration or submit through their own staging.
        let primary = usize::from(rank == 0);
        let mut slots: Vec<_> = links
            .iter()
            .enumerate()
            .map(|(peer, link)| {
                link.map(|link| {
                    link::Slots::new(link, self.classes, 1 + usize::from(peer == primary), 2)
                })
                .transpose()
            })
            .collect::<Result<_>>()?;
        let mut mesh = Vec::new();
        let mut scatter = Vec::new();
        for k in 0..BUFFER_SIZES {
            for _ in 0..NUM_BUFFERS {
                for (j, link) in links.iter().enumerate() {
                    let owner = if j == rank { primary } else { j };
                    let pipeline = slots[owner]
                        .as_mut()
                        .ok_or_else(|| Error::Config("missing mesh peer".into()))?;
                    mesh.push(match link {
                        None => pipeline.take(k, false, &all)?,
                        Some(link) => pipeline.take(k, true, &[link])?,
                    });
                }
                for receive in [false, true] {
                    for (pipeline, link) in slots.iter_mut().zip(&links) {
                        scatter.push(match (pipeline, link) {
                            (Some(pool), Some(link)) => pool.take(k, receive, &[link])?,
                            _ => None,
                        });
                    }
                }
            }
        }
        debug_assert_eq!(mesh.len(), self.layout.scatter_base());
        debug_assert_eq!(scatter.len(), BUFFER_SIZES * NUM_BUFFERS * 2 * size);
        for buf in mesh.into_iter().chain(scatter) {
            self.pool.push(buf);
        }
        Ok(())
    }

    fn peers(&mut self) -> impl Iterator<Item = (usize, &mut Conn<L>)> {
        self.conns
            .iter_mut()
            .enumerate()
            .filter_map(|(rank, conn)| Some((rank, conn.as_mut()?)))
    }

    fn conn(conns: &mut [Option<Conn<L>>], rank: usize) -> Result<&mut Conn<L>> {
        conns
            .get_mut(rank)
            .and_then(Option::as_mut)
            .ok_or_else(|| Error::InvalidArgument(format!("no connection to rank {rank}")))
    }

    fn post_send_all(&mut self, sz: usize, buff: usize) -> Result<()> {
        if self.layout.size == 2 {
            return self.send_to(sz, 1 - self.layout.rank, buff);
        }
        self.fanout(sz, buff)
    }

    /// Freeze a single shared slot, keeping local read access during sends.
    fn fanout(&mut self, sz: usize, buff: usize) -> Result<()> {
        let id = self.layout.send(sz, buff);
        let Self { conns, pool, .. } = self;
        let targets = conns
            .iter_mut()
            .enumerate()
            .filter_map(|(rank, conn)| Some((conn.as_mut()?, WorkId::send(buff, rank))));
        pool.send(id, targets)
    }

    fn post_recv_all(&mut self, sz: usize, buff: usize) -> Result<()> {
        let layout = self.layout;
        let Self { conns, pool, .. } = self;
        for (rank, conn) in conns.iter_mut().enumerate() {
            if let Some(conn) = conn {
                pool.recv(layout.recv(sz, buff, rank), conn, WorkId::recv(buff, rank))?;
            }
        }
        Ok(())
    }

    fn send_to(&mut self, sz: usize, rank: usize, buff: usize) -> Result<()> {
        let id = self.layout.send(sz, buff);
        let conn = Self::conn(&mut self.conns, rank)?;
        self.pool.send_one(id, conn, WorkId::send(buff, rank))
    }

    fn recv_from(&mut self, sz: usize, rank: usize, buff: usize) -> Result<()> {
        let id = self.layout.recv(sz, buff, rank);
        let conn = Self::conn(&mut self.conns, rank)?;
        self.pool.recv(id, conn, WorkId::recv(buff, rank))
    }

    fn scatter_post_send_all(&mut self, sz: usize, buff: usize) -> Result<()> {
        let layout = self.layout;
        let Self { conns, pool, .. } = self;
        for (rank, conn) in conns.iter_mut().enumerate() {
            if let Some(conn) = conn {
                pool.send_one(
                    layout.scatter_send(sz, buff, rank),
                    conn,
                    WorkId::send(buff, rank),
                )?;
            }
        }
        Ok(())
    }

    fn scatter_post_recv_all(&mut self, sz: usize, buff: usize) -> Result<()> {
        let layout = self.layout;
        let Self { conns, pool, .. } = self;
        for (rank, conn) in conns.iter_mut().enumerate() {
            if let Some(conn) = conn {
                pool.recv(
                    layout.scatter_recv(sz, buff, rank),
                    conn,
                    WorkId::recv(buff, rank),
                )?;
            }
        }
        Ok(())
    }

    fn scatter_recv_from(&mut self, sz: usize, rank: usize, buff: usize) -> Result<()> {
        let id = self.layout.scatter_recv(sz, buff, rank);
        let conn = Self::conn(&mut self.conns, rank)?;
        self.pool.recv(id, conn, WorkId::recv(buff, rank))
    }

    /// Polls every connection; the completed work is in `self.wcs`.
    fn poll_all(&mut self) -> Result<Vec<WorkId>> {
        let mut wcs = mem::take(&mut self.wcs);
        wcs.clear();
        link::poll(
            &mut self.pool,
            self.conns.iter_mut().flatten(),
            WC_NUM,
            &mut wcs,
        )?;
        Ok(wcs)
    }

    /// Polls the connection to `rank` only.
    fn poll_one(&mut self, rank: usize) -> Result<Vec<WorkId>> {
        let mut wcs = mem::take(&mut self.wcs);
        wcs.clear();
        let conn = Self::conn(&mut self.conns, rank)?;
        link::poll(&mut self.pool, [conn], P2P_WC_NUM, &mut wcs)?;
        Ok(wcs)
    }

    /// Reduce a single chunk directly into the caller's output on two ranks.
    /// The outstanding send reads a separate registered copy of the input.
    fn reduce_pair<T: Element>(
        &mut self,
        sz: usize,
        op: ReduceOp,
        io: &mut Io<'_, T>,
    ) -> Result<()> {
        let rank = self.layout.rank;
        let peer = 1 - rank;
        let count = io.len();
        self.recv_from(sz, peer, 0)?;
        self.pool
            .stage(self.layout.send(sz, 0), io.read(0..count))?;
        self.send_to(sz, peer, 0)?;
        let mut pending = 2;
        while pending > 0 {
            let wcs = self.poll_one(peer)?;
            pending -= wcs.len();
            for work in &wcs {
                if work.kind == WorkKind::Recv {
                    let recv = self.pool.view::<T>(self.layout.recv(sz, 0, peer), count)?;
                    #[cfg(all(target_arch = "aarch64", target_vendor = "apple", not(miri)))]
                    prefetch_received(bytemuck::cast_slice(recv));

                    reduce_first_pair(op, rank, io.input(), io.output(), recv);
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Fully connected all-reduce in deterministic rank order.
    fn all_reduce<T: Element>(&mut self, op: ReduceOp, io: &mut Io<'_, T>) -> Result<()> {
        let Layout { rank, size } = self.layout;
        let (sz, buffer_size) =
            self.pool
                .framing(self.classes, io.len() * mem::size_of::<T>(), Schedule::Mesh);
        let n = buffer_size / mem::size_of::<T>();
        let total = io.len();
        let num_peers = size - 1;
        let total_chunks = total.div_ceil(n);
        if size == 2 && total_chunks == 1 {
            return self.reduce_pair(sz, op, io);
        }

        let mut in_flight = 0;
        let mut read_offset = 0;
        let mut completed_send_count = [0; PIPELINE];
        let mut recv_end = [0; MESH_MAX_PEERS];
        // The local contribution is ready once its send has been staged
        // (read_offset). Only remote ranks need receive completions.
        recv_end[rank] = total_chunks;
        let mut reduce_chunk = 0;
        let mut reduce_rank = 0;

        // Prefill the pipeline.
        let mut buff = 0;
        while read_offset < total && buff < PIPELINE {
            self.post_recv_all(sz, buff)?;
            let elems = n.min(total - read_offset);
            let src = io.read(read_offset..read_offset + elems);
            self.pool.stage(self.layout.send(sz, buff), src)?;
            self.post_send_all(sz, buff)?;
            buff += 1;
            in_flight += 2 * num_peers;
            read_offset += n;
        }

        while reduce_chunk < total_chunks {
            let wcs = self.poll_all()?;
            for work in &wcs {
                in_flight -= 1;
                if work.kind == WorkKind::Send && read_offset < total {
                    completed_send_count[work.buff] += 1;
                    if completed_send_count[work.buff] == num_peers {
                        let elems = n.min(total - read_offset);
                        self.pool.stage(
                            self.layout.send(sz, work.buff),
                            io.read(read_offset..read_offset + elems),
                        )?;
                        self.post_send_all(sz, work.buff)?;
                        completed_send_count[work.buff] = 0;
                        in_flight += num_peers;
                        read_offset += n;
                    }
                } else if work.kind == WorkKind::Recv {
                    recv_end[work.peer] += 1;
                }
            }
            self.wcs = wcs;

            // Reduce the received chunks in order.
            while reduce_chunk < total_chunks {
                let w = reduce_chunk * n;
                if w >= read_offset || recv_end[reduce_rank] <= reduce_chunk {
                    break;
                }
                let b = reduce_chunk % PIPELINE;
                let elems = n.min(total - w);
                let next_chunk = reduce_chunk + PIPELINE;
                let input = io.input().map(|src| &src[w..w + elems]);
                let out = io.write(w..w + elems);
                if reduce_rank == rank {
                    // Ranks zero and one fold together on the peer's turn.
                    if rank >= 2 {
                        let local = input.unwrap_or_else(|| {
                            &bytemuck::cast_slice::<u64, T>(&self.staging)[..elems]
                        });
                        op.reduce_into(out, local);
                    }
                } else {
                    let recv = self
                        .pool
                        .view::<T>(self.layout.recv(sz, b, reduce_rank), elems)?;
                    if rank < 2 && reduce_rank < 2 {
                        reduce_first_pair(op, rank, input, out, recv);
                    } else if reduce_rank == 0 {
                        // Only the chunk being folded can lose its local input.
                        if input.is_none() {
                            bytemuck::cast_slice_mut::<u64, T>(&mut self.staging)[..elems]
                                .copy_from_slice(out);
                        }
                        out.copy_from_slice(recv);
                    } else {
                        op.reduce_into(out, recv);
                    }
                    if next_chunk < total_chunks {
                        self.recv_from(sz, reduce_rank, b)?;
                        in_flight += 1;
                    }
                }
                reduce_rank += 1;
                if reduce_rank >= size {
                    reduce_rank = 0;
                    reduce_chunk += 1;
                }
            }
        }

        // Drain the outstanding sends.
        while in_flight > 0 {
            self.wcs = self.poll_all()?;
            in_flight -= self.wcs.len();
        }
        Ok(())
    }

    /// One send at a time bounds peer skew. Lookahead receives may
    /// finish during the current round, so retain their completions.
    fn stream_gather(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        let Layout { rank, size } = self.layout;
        let (sz, n) = self.pool.framing(self.classes, bytes, Schedule::Stream);
        let chunks = bytes.div_ceil(n);
        let mut received = [0; PIPELINE];
        for buff in 0..chunks.min(PIPELINE) {
            self.post_recv_all(sz, buff)?;
        }

        for chunk in 0..chunks {
            let buff = chunk % PIPELINE;
            let offset = chunk * n;
            let len = n.min(bytes - offset);
            let tx = self.layout.send(sz, buff);
            self.pool.produce(tx, offset, len, io)?;
            self.fanout(sz, buff)?;
            io.consume(rank, offset, &self.pool.sending(tx)?[..len])?;

            let mut sent = 0;
            while sent < size - 1 || received[buff] < size - 1 {
                let wcs = self.poll_all()?;
                for work in &wcs {
                    match work.kind {
                        WorkKind::Recv => received[work.buff] += 1,
                        WorkKind::Send => sent += 1,
                    }
                }
                self.wcs = wcs;
            }

            for peer in 0..size {
                if peer != rank {
                    let rx = self.layout.recv(sz, buff, peer);
                    io.consume(peer, offset, &self.pool.bytes(rx)?[..len])?;
                }
            }
            received[buff] = 0;
            if chunk + PIPELINE < chunks {
                self.post_recv_all(sz, buff)?;
            }
        }
        Ok(())
    }

    /// Fully connected all-gather of this wire's slice of every rank's
    /// data. For an in-place gather the local region is the input and
    /// its destination is empty. Never stage a send from unwritten output.
    fn all_gather<T>(&mut self, input: &[u8], regions: &mut [&mut [T]]) -> Result<()>
    where
        [T]: Sink,
    {
        let Layout { rank, size } = self.layout;
        let total = input.len();
        let (sz, n) = self.pool.framing(self.classes, total, Schedule::MeshGather);
        let num_peers = size - 1;

        let mut in_flight = 0;
        let mut read_offset = 0;
        let mut completed_send_count = [0; PIPELINE];
        let mut write_offset = [0; MESH_MAX_PEERS];

        let mut buff = 0;
        while read_offset < total && buff < PIPELINE {
            self.post_recv_all(sz, buff)?;
            let end = total.min(read_offset + n);
            self.pool
                .stage(self.layout.send(sz, buff), &input[read_offset..end])?;
            self.post_send_all(sz, buff)?;
            buff += 1;
            in_flight += 2 * num_peers;
            read_offset += n;
        }

        // The initial sends can progress while we fill our own output.
        if !regions[rank].is_empty() {
            regions[rank].write_from(0, input)?;
        }

        while in_flight > 0 {
            let wcs = self.poll_all()?;
            for work in &wcs {
                in_flight -= 1;
                if work.kind == WorkKind::Send && read_offset < total {
                    completed_send_count[work.buff] += 1;
                    if completed_send_count[work.buff] == num_peers {
                        let end = total.min(read_offset + n);
                        self.pool
                            .stage(self.layout.send(sz, work.buff), &input[read_offset..end])?;
                        self.post_send_all(sz, work.buff)?;
                        completed_send_count[work.buff] = 0;
                        in_flight += num_peers;
                        read_offset += n;
                    }
                } else if work.kind == WorkKind::Recv {
                    let peer = work.peer;
                    let offset = write_offset[peer];
                    let len = n.min(total - offset);
                    let recv = self
                        .pool
                        .view::<u8>(self.layout.recv(sz, work.buff, peer), len)?;
                    regions[peer].write_from(offset, recv)?;
                    write_offset[peer] += n;
                    if write_offset[peer] + n * (PIPELINE - 1) < total {
                        self.recv_from(sz, peer, work.buff)?;
                        in_flight += 1;
                    }
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Fully connected reduce-scatter: sends `chunk(p)` to every peer `p`
    /// and reduces every peer's chunk for this rank into `out`. In place,
    /// `out` already contains the local chunk.
    fn sum_scatter<'c, T: Element>(
        &mut self,
        op: ReduceOp,
        chunk: impl Fn(usize) -> &'c [T],
        local: Option<&[T]>,
        out: &mut [T],
    ) -> Result<()> {
        let Layout { rank, size } = self.layout;
        let total = out.len();
        let (sz, buffer_size) =
            self.pool
                .framing(self.classes, mem::size_of_val(out), Schedule::Mesh);
        let n = buffer_size / mem::size_of::<T>();
        let num_peers = size - 1;

        let mut in_flight = 0;
        let mut read_offset = 0;
        let mut completed_send_count = [0; PIPELINE];
        let mut write_offset = [0; MESH_MAX_PEERS];

        let stage_all = |wire: &mut Self, buff: usize, read_offset: usize| -> Result<()> {
            let elems = n.min(total - read_offset);
            for peer in (0..size).filter(|&peer| peer != rank) {
                let src = &chunk(peer)[read_offset..read_offset + elems];
                wire.pool
                    .stage(wire.layout.scatter_send(sz, buff, peer), src)?;
            }
            Ok(())
        };

        let mut buff = 0;
        while read_offset < total && buff < PIPELINE {
            self.scatter_post_recv_all(sz, buff)?;
            stage_all(self, buff, read_offset)?;
            self.scatter_post_send_all(sz, buff)?;
            buff += 1;
            in_flight += 2 * num_peers;
            read_offset += n;
        }

        if let Some(local) = local {
            out.copy_from_slice(local);
        }

        while in_flight > 0 {
            let wcs = self.poll_all()?;
            for work in &wcs {
                in_flight -= 1;
                if work.kind == WorkKind::Send && read_offset < total {
                    completed_send_count[work.buff] += 1;
                    if completed_send_count[work.buff] == num_peers {
                        stage_all(self, work.buff, read_offset)?;
                        self.scatter_post_send_all(sz, work.buff)?;
                        completed_send_count[work.buff] = 0;
                        in_flight += num_peers;
                        read_offset += n;
                    }
                } else if work.kind == WorkKind::Recv {
                    let peer = work.peer;
                    let offset = write_offset[peer];
                    let elems = n.min(total - offset);
                    let recv = self
                        .pool
                        .view::<T>(self.layout.scatter_recv(sz, work.buff, peer), elems)?;
                    op.reduce_into(&mut out[offset..offset + elems], recv);
                    write_offset[peer] += n;
                    if write_offset[peer] + n * (PIPELINE - 1) < total {
                        self.scatter_recv_from(sz, peer, work.buff)?;
                        in_flight += 1;
                    }
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Bandwidth-optimal all-reduce: reduce-scatter into each rank's shard
    /// of the output, all-gather the shards, then the fully connected
    /// all-reduce for the tail of fewer than `size` elements.
    fn all_reduce_scatter_gather<T: Element>(&mut self, op: ReduceOp, io: Io<'_, T>) -> Result<()> {
        let Layout { rank, size } = self.layout;
        let chunk = io.len() / size;
        let base = chunk * size;
        let (mut head, mut tail) = io.split_at(base);
        if chunk > 0 {
            let input = head.input();
            let mut regions: Vec<&mut [T]> = head.output().chunks_mut(chunk).collect();
            if let Some(input) = input {
                let chunk_of = |peer: usize| &input[peer * chunk..][..chunk];
                self.sum_scatter(op, chunk_of, Some(chunk_of(rank)), regions[rank])?;
            } else {
                // In place: our shard is already seeded; peers' chunks are
                // read from the rest of the output.
                let (before, rest) = regions.split_at_mut(rank);
                let (shard, after) = rest.split_first_mut().expect("rank < size");
                let chunk_of = |peer: usize| -> &[T] {
                    if peer < rank {
                        &*before[peer]
                    } else {
                        &*after[peer - rank - 1]
                    }
                };
                self.sum_scatter(op, chunk_of, None, shard)?;
            }
            let mut bytes: Vec<&mut [u8]> =
                regions.into_iter().map(bytemuck::cast_slice_mut).collect();
            let input = mem::take(&mut bytes[rank]);
            self.all_gather(input, &mut bytes)?;
        }
        if tail.len() > 0 {
            self.all_reduce(op, &mut tail)?;
        }
        Ok(())
    }

    /// Sends `data` to `dst`, two buffers in flight.
    fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        let (sz, n) = self.pool.framing(self.classes, data.len(), Schedule::Mesh);
        let mut in_flight = 0;
        let mut read_offset = 0;
        let mut buff = 0;
        while read_offset < data.len() && buff < PIPELINE {
            let end = data.len().min(read_offset + n);
            self.pool
                .stage(self.layout.send(sz, buff), &data[read_offset..end])?;
            self.send_to(sz, dst, buff)?;
            buff += 1;
            read_offset += n;
            in_flight += 1;
        }
        while in_flight > 0 {
            let wcs = self.poll_one(dst)?;
            for work in &wcs {
                in_flight -= 1;
                if read_offset < data.len() {
                    let end = data.len().min(read_offset + n);
                    self.pool
                        .stage(self.layout.send(sz, work.buff), &data[read_offset..end])?;
                    self.send_to(sz, dst, work.buff)?;
                    read_offset += n;
                    in_flight += 1;
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }

    /// Receives `out.len()` bytes from `src`, two buffers in flight.
    fn recv<T>(&mut self, out: &mut [T], src: usize) -> Result<()>
    where
        [T]: Sink,
    {
        let total = out.len();
        let (sz, n) = self.pool.framing(self.classes, total, Schedule::Mesh);
        let mut in_flight = 0;
        let mut write_offset = 0;
        let mut buff = 0;
        while n * buff < total && buff < PIPELINE {
            self.recv_from(sz, src, buff)?;
            in_flight += 1;
            buff += 1;
        }
        while in_flight > 0 {
            let wcs = self.poll_one(src)?;
            for work in &wcs {
                in_flight -= 1;
                let len = (total - write_offset).min(n);
                let recv = self
                    .pool
                    .view::<u8>(self.layout.recv(sz, work.buff, src), len)?;
                out.write_from(write_offset, recv)?;
                write_offset += n;
                if write_offset + (PIPELINE - 1) * n < total {
                    self.recv_from(sz, src, work.buff)?;
                    in_flight += 1;
                }
            }
            self.wcs = wcs;
        }
        Ok(())
    }
}

/// A JACCL group where every rank connects to every other: lowest latency
/// for small and medium messages. Supports up to 8 ranks.
pub struct MeshGroup<L: Link> {
    rank: usize,
    size: usize,
    wires: Vec<MeshWire<L>>,
    failure: Arc<Failure>,
    workers: Workers,
    /// Kept open for the group's lifetime, as JACCL does.
    pub(crate) control: Option<SideChannel>,
}

impl<L: Link> Cancellable for MeshGroup<L> {
    fn failure(&self) -> &Arc<Failure> {
        &self.failure
    }
}

impl<L: Link> MeshGroup<L> {
    /// Connects rank `rank` of a mesh: `devices[wire][peer]` names the
    /// device to reach each peer on each wire (empty for `rank`).
    ///
    /// Every rank must call this with the same wire count; it exchanges
    /// queue pair addresses over `side_channel` exactly as JACCL does.
    pub fn new<B: Backend<Link = L>>(
        backend: &mut B,
        rank: usize,
        devices: &[Vec<String>],
        mut side_channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        let size = devices.first().map_or(0, Vec::len);
        if size > MESH_MAX_PEERS {
            return Err(Error::Config(format!(
                "the mesh supports up to {MESH_MAX_PEERS} peers but {size} were provided"
            )));
        }
        if size < 2 || rank >= size || devices.iter().any(|names| names.len() != size) {
            return Err(Error::Config("invalid mesh connectivity".into()));
        }
        let failure = Arc::new(Failure::default());
        let layout = Layout { rank, size };
        let (_, direct_chunk) = classes.buffer_for(SCATTER_GATHER_MIN_BYTES);
        let mut wires = devices
            .iter()
            .map(|names| {
                let conns = names
                    .iter()
                    .enumerate()
                    .map(|(peer, name)| {
                        if peer == rank {
                            return Ok(None);
                        }
                        Conn::open(backend, name, &failure, || {
                            let wires = devices.len();
                            let pairs = wires * (size - 1);
                            format!(
                                "mesh, {size} ranks, {wires} wires, {pairs} queue pairs per rank"
                            )
                        })
                        .map(Some)
                    })
                    .collect::<Result<_>>()?;
                Ok(MeshWire {
                    layout,
                    classes,
                    conns,
                    pool: Pool::default(),
                    staging: if rank >= 2 {
                        vec![0; direct_chunk / size_of::<u64>()]
                    } else {
                        Vec::new()
                    },
                    wcs: Vec::with_capacity(WC_NUM),
                })
            })
            .collect::<Result<Vec<_>>>()?;

        for wire in &mut wires {
            wire.allocate()?;
        }
        for wire in &mut wires {
            for (_, conn) in wire.peers() {
                conn.link_mut().init()?;
            }
        }

        // Exchange addresses; this is also a barrier before RTR/RTS.
        let mut local = Vec::new();
        for wire in &wires {
            for conn in &wire.conns {
                local.push(match conn {
                    Some(conn) => conn.link().destination()?,
                    None => Destination::NONE,
                });
            }
        }
        let all = side_channel.all_gather_destinations(&local)?;
        for (w, wire) in wires.iter_mut().enumerate() {
            for (peer, conn) in wire.peers() {
                let remote = all[peer].get(w * size + rank).ok_or_else(|| {
                    Error::Protocol(format!("rank {peer} sent too few destinations"))
                })?;
                conn.link_mut().connect(remote)?;
            }
        }
        // Before the barrier, so a rank that cannot start them fails every
        // rank's setup.
        let workers = Workers::new(wires.len())?;
        if side_channel::negotiate(&mut side_channel, classes)? {
            for wire in &mut wires {
                wire.pool.enable_sequences(size, (size > 2).then_some(rank));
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

    /// JACCL's `split_wires`: one wire below 512 KiB, all at and above.
    fn wires_for(&self, n_bytes: usize) -> usize {
        if n_bytes >= MESH_MULTI_WIRE_MIN_BYTES {
            self.wires.len()
        } else {
            1
        }
    }

    fn run<J: Send>(
        &mut self,
        jobs: Vec<J>,
        f: impl Fn(&mut MeshWire<L>, J) -> Result<()> + Sync,
    ) -> Result<()> {
        self.failure.check()?;
        let jobs: Vec<_> = self.wires.iter_mut().zip(jobs).collect();
        self.workers
            .dispatch(jobs, &self.failure, |(wire, job)| f(wire, job))
    }

    /// Reduces `input` across ranks into `output` (same length).
    ///
    /// With at least three ranks, each wire handling more than 32 KiB uses
    /// the [reduce-scatter order](Self::sum_scatter) followed by all-gather.
    /// All ranks agree within a call. Across calls, the order can affect
    /// floating-point sums and extrema involving NaNs or signed zeros.
    /// Two-rank reductions, wires handling at most 32 KiB and the remainder
    /// after equal sharding use rank order.
    pub fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        output: &mut [T],
    ) -> Result<()> {
        check_len(output.len(), input.len())?;
        self.all_reduce_io(op, Io::new(input, output))
    }

    /// Reduces `data` in place with the same ordering as [`all_reduce`](Self::all_reduce).
    pub fn all_reduce_in_place<T: Element>(&mut self, op: ReduceOp, data: &mut [T]) -> Result<()> {
        self.all_reduce_io(op, Io::in_place(data))
    }

    fn all_reduce_io<T: Element>(&mut self, op: ReduceOp, io: Io<'_, T>) -> Result<()> {
        let wires = self.wires_for(io.len() * mem::size_of::<T>());
        let size = self.size;
        let reduce = |wire: &mut MeshWire<L>, mut io: Io<'_, T>| {
            if size > 2 && io.len() * mem::size_of::<T>() > SCATTER_GATHER_MIN_BYTES {
                wire.all_reduce_scatter_gather(op, io)
            } else {
                wire.all_reduce(op, &mut io)
            }
        };
        if wires == 1 {
            return split::single(&self.failure, || reduce(&mut self.wires[0], io));
        }
        let split = split::even(io.len(), wires);
        let jobs = io.split(split.iter().map(|&(_, len)| len));
        self.run(jobs, reduce)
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
        self.gather_into(input, output)
    }

    /// Gather without reading the destination, including on later pipeline rounds.
    pub(crate) fn gather_into<T: Send>(&mut self, input: &[u8], output: &mut [T]) -> Result<()>
    where
        [T]: Sink,
    {
        let n = input.len();
        check_len(output.len(), n * self.size)?;
        if n == 0 {
            return self.failure.check();
        }
        let rank = self.rank;
        let wires = self.wires_for(n);
        if wires == 1 {
            let mut regions: [&mut [T]; MESH_MAX_PEERS] = array::from_fn(|_| &mut [][..]);
            for (dst, part) in regions.iter_mut().zip(output.chunks_mut(n)) {
                *dst = part;
            }
            return split::single(&self.failure, || {
                self.wires[0].all_gather(input, &mut regions[..self.size])
            });
        }
        let split = split::even(n, wires);
        let mut jobs: Vec<(usize, Vec<&mut [T]>)> = split
            .iter()
            .map(|&(offset, _)| (offset, Vec::with_capacity(self.size)))
            .collect();
        for region in output.chunks_mut(n) {
            for ((_, job), part) in jobs
                .iter_mut()
                .zip(split::split_mut(region, split.iter().map(|&(_, len)| len)))
            {
                job.push(part);
            }
        }
        self.run(jobs, |wire, (offset, mut regions)| {
            let part = &input[offset..][..regions[rank].len()];
            wire.all_gather(part, &mut regions)
        })
    }

    /// Reduce-scatter with a sum: `input` holds `size` chunks of
    /// `output.len()` elements; rank `r` receives the sum of every rank's
    /// chunk `r`.
    ///
    /// Each rank starts with its local chunk and adds peer contributions
    /// in the order it observes receive completions. With three or more
    /// ranks, floating-point sums can vary across calls.
    pub fn sum_scatter<T: Element>(&mut self, input: &[T], output: &mut [T]) -> Result<()> {
        let count = output.len();
        check_len(input.len(), count * self.size)?;
        let rank = self.rank;
        let wires = self.wires_for(mem::size_of_val(output));
        let scatter = |wire: &mut MeshWire<L>, ((offset, len), out): ((usize, usize), &mut [T])| {
            let chunk = |peer: usize| &input[peer * count + offset..][..len];
            wire.sum_scatter(ReduceOp::Sum, chunk, Some(chunk(rank)), out)
        };
        if wires == 1 {
            return split::single(&self.failure, || {
                scatter(&mut self.wires[0], ((0, count), output))
            });
        }
        let split = split::even(count, wires);
        let jobs: Vec<_> = split
            .iter()
            .copied()
            .zip(split::split_mut(output, split.iter().map(|&(_, len)| len)))
            .collect();
        self.run(jobs, scatter)
    }

    /// Fails unless [`send`](Self::send) and [`recv`](Self::recv) can
    /// reach `peer`: any other rank.
    pub fn check_peer(&self, peer: usize) -> Result<()> {
        if peer >= self.size || peer == self.rank {
            return Err(Error::InvalidArgument(format!(
                "no connection to rank {peer} from {} of {}",
                self.rank, self.size
            )));
        }
        Ok(())
    }

    /// Sends `data` to rank `dst`, which must [`recv`](Self::recv) the same
    /// length.
    pub fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        self.check_peer(dst)?;
        let wires = self.wires_for(data.len());
        if wires == 1 {
            return split::single(&self.failure, || self.wires[0].send(data, dst));
        }
        let split = split::even(data.len(), wires);
        let jobs: Vec<_> = split
            .iter()
            .map(|&(offset, len)| &data[offset..offset + len])
            .collect();
        self.run(jobs, |wire, data| wire.send(data, dst))
    }

    /// Receives `out.len()` bytes from rank `src`.
    pub fn recv(&mut self, out: &mut [u8], src: usize) -> Result<()> {
        self.recv_into(out, src)
    }

    /// Receive into initialized bytes or caller-provided uninitialized storage.
    pub(crate) fn recv_into<T: Send>(&mut self, out: &mut [T], src: usize) -> Result<()>
    where
        [T]: Sink,
    {
        self.check_peer(src)?;
        let wires = self.wires_for(out.len());
        if wires == 1 {
            return split::single(&self.failure, || self.wires[0].recv(out, src));
        }
        let split = split::even(out.len(), wires);
        let jobs = split::split_mut(out, split.iter().map(|&(_, len)| len));
        self.run(jobs, |wire, out| wire.recv(out, src))
    }

    /// Waits for every rank: an in-place all-sum of one byte.
    pub fn barrier(&mut self) -> Result<()> {
        self.all_reduce_in_place(ReduceOp::Sum, &mut [0_u8])
    }
}
