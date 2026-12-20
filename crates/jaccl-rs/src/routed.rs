//! Cooperative routing. Only neighbours open queue pairs. Every work item
//! has a known source, destination and size before any data is posted.

mod plan;

use std::mem::{size_of, size_of_val};
use std::sync::Arc;

use crate::cancel::Failure;
use crate::data::check_len;
use crate::element;
use crate::link::{self, Conn, Pool, Slots};
use crate::memory::{Sink, Transfer};
use crate::side_channel;
use crate::split;
use crate::wire::{BUFFER_SIZES, FRAME_SIZE, MAX_BUFFER_SIZE, NUM_BUFFERS, WorkId};
use crate::{
    Backend, Config, Destination, Element, Error, Gather, Link, ReduceOp, Result, SideChannel,
    SizeClasses,
};
pub use plan::Plan;
use plan::{Payload, Tree};

/// Rank-indexed slots in the order allocated below.
#[derive(Clone, Copy)]
struct Batch {
    /// Base of the first edge's send/receive pair.
    base: usize,
    /// Number of edge positions including holes.
    stride: usize,
}

impl Batch {
    /// Select one of two disjoint pipeline stages.
    fn stage(self, index: usize) -> Self {
        Self {
            base: self.base + index % NUM_BUFFERS * self.stride,
            ..self
        }
    }

    /// The peer's outgoing slot.
    fn tx(self, peer: usize) -> usize {
        self.base + 3 * peer
    }

    /// The peer's incoming slot.
    fn rx(self, peer: usize) -> usize {
        self.tx(peer) + 1
    }
}

/// Adjacent chunks in the same class can share one completion drain.
struct Window {
    /// First pair of queue slots in this class.
    batch: Batch,
    /// Byte offset in the logical message.
    offset: usize,
    /// Total logical bytes across both stages.
    len: usize,
    /// Bytes in the first stage.
    width: usize,
}

impl Window {
    /// Stage, application offset and length in wire order.
    fn parts(&self) -> impl Iterator<Item = (Batch, usize, usize)> {
        (0..self.len)
            .step_by(self.width)
            .enumerate()
            .map(|(i, start)| {
                (
                    self.batch.stage(i),
                    self.offset + start,
                    self.width.min(self.len - start),
                )
            })
    }

    /// The number of messages posted per edge.
    fn count(&self) -> usize {
        self.len.div_ceil(self.width)
    }
}

/// The queue pairs and registered slots shared by all schedules.
struct Wire<L: Link> {
    /// Holes for non-neighbours.
    peers: Vec<Option<Conn<L>>>,
    /// Disjoint double-buffered slots per edge.
    pool: Pool<L>,
    /// Whether to reuse receive storage for outgoing sends.
    shared: bool,
    /// Reused completion storage.
    done: Vec<WorkId>,
    /// Common framing negotiated at setup.
    classes: SizeClasses,
}

impl<L: Link> Wire<L> {
    /// Sequenced hops use a balanced pipeline. Legacy peers choose the
    /// largest class fitting the remaining whole frames at each step.
    fn chunks(
        &mut self,
        bytes: usize,
        relayed: bool,
    ) -> impl Iterator<Item = (Batch, usize, usize)> + use<L> {
        let classes = self.classes;
        let stride = self.peers.len() * 3;
        let limit = if relayed { 64 * 1024 } else { MAX_BUFFER_SIZE };
        let fixed = self.pool.sequenced_framing(classes, bytes, limit);
        let mut offset = 0;
        std::iter::from_fn(move || {
            let remaining = bytes - offset;
            if remaining == 0 {
                return None;
            }
            let (class, capacity) = fixed.unwrap_or_else(|| {
                classes.buffer_for(remaining.min(limit).next_multiple_of(FRAME_SIZE))
            });
            let batch = Batch {
                base: class * NUM_BUFFERS * stride,
                stride,
            };
            let len = remaining.min(capacity);
            let start = offset;
            offset += len;
            Some((batch, start, len))
        })
    }

    /// Coalesce up to two adjacent chunks of equal capacity.
    fn windows(&mut self, bytes: usize, relayed: bool) -> impl Iterator<Item = Window> + use<L> {
        let mut chunks = self.chunks(bytes, relayed).peekable();
        std::iter::from_fn(move || {
            let (batch, offset, width) = chunks.next()?;
            let mut len = width;
            for _ in 1..NUM_BUFFERS {
                if let Some((_, _, more)) = chunks.next_if(|(next, _, _)| next.base == batch.base) {
                    len += more;
                } else {
                    break;
                }
            }
            Some(Window {
                batch,
                offset,
                len,
                width,
            })
        })
    }

    /// Reserve mapped storage before INIT. Register ordinary receive slots
    /// on all outgoing links so a relay can transfer ownership without copying.
    fn allocate(&mut self) -> Result<()> {
        let links: Vec<_> = self.peers.iter().flatten().map(Conn::link).collect();
        let mut slots = self
            .peers
            .iter()
            .map(|peer| {
                peer.as_ref()
                    .map(|conn| {
                        Slots::new(
                            conn.link(),
                            self.classes,
                            1,
                            1 + usize::from(links.len() > 1),
                        )
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        for class in 0..BUFFER_SIZES {
            for _ in 0..NUM_BUFFERS {
                for (peer, slots) in self.peers.iter().zip(&mut slots) {
                    if let (Some(peer), Some(slots)) = (peer, slots) {
                        let tx = slots.take(class, false, &[peer.link()])?;
                        let mapped = tx.as_ref().is_some_and(|buf| peer.link().direct_send(buf));
                        self.pool.push(tx);
                        for bank in 0..2 {
                            if bank == 1 && links.len() == 1 {
                                self.pool.push(None);
                                continue;
                            }
                            let rx = slots.take(class, true, &links)?;
                            if let Some(rx) = &rx {
                                // Prefer the local transmit arena to a provider copy.
                                // Ordinary writes already copy, so submit RX directly.
                                self.shared &= links.iter().all(|link| {
                                    link.can_post(rx) && (!mapped || link.direct_send(rx))
                                });
                            }
                            self.pool.push(rx);
                        }
                    } else {
                        self.pool.push(None);
                        self.pool.push(None);
                        self.pool.push(None);
                    }
                }
            }
        }
        Ok(())
    }

    /// Post a known-length receive.
    fn receive(&mut self, peer: usize, slot: usize) -> Result<()> {
        self.pool.recv(
            slot,
            self.peers[peer].as_mut().expect("planned neighbour"),
            WorkId::recv(0, peer),
        )
    }

    /// Move one registered buffer directly to its queue pair.
    fn send(&mut self, peer: usize, slot: usize) -> Result<()> {
        self.pool.send_one(
            slot,
            self.peers[peer].as_mut().expect("planned neighbour"),
            WorkId::send(0, peer),
        )
    }

    /// Drain exactly this local batch. No global barrier or progress thread.
    fn drain(&mut self, count: usize) -> Result<()> {
        self.done.clear();
        while self.done.len() < count {
            link::poll(
                &mut self.pool,
                self.peers.iter_mut().flatten(),
                count - self.done.len(),
                &mut self.done,
            )?;
        }
        Ok(())
    }

    /// Post a full window per edge before waiting for any completion.
    fn reduce<T: Element>(
        &mut self,
        tree: &Tree,
        op: ReduceOp,
        data: &mut [T],
        window: &Window,
        broadcast: bool,
    ) -> Result<()> {
        let width = window.width / size_of::<T>();
        let stages = window.count();
        for (step, _, _) in window.parts() {
            for &peer in &tree.children {
                self.receive(peer, step.rx(peer))?;
            }
        }
        self.drain(stages * tree.children.len())?;
        T::canonicalize(data);
        for ((step, _, _), part) in window.parts().zip(data.chunks_mut(width)) {
            for &peer in &tree.children {
                op.reduce_into(part, self.pool.view(step.rx(peer), part.len())?);
            }
        }

        // At a split center both halves send a partial simultaneously.
        // Else a non-root sends up and receives the final result back.
        if let Some(peer) = tree.exchange.map(|x| x.peer).or(tree.parent) {
            for ((step, _, _), part) in window.parts().zip(data.chunks(width)) {
                if broadcast {
                    self.receive(peer, step.rx(peer))?;
                }
                self.pool.stage(step.tx(peer), part)?;
                self.send(peer, step.tx(peer))?;
            }
            self.drain(stages * (1 + usize::from(broadcast)))?;
            if broadcast {
                for ((step, _, _), part) in window.parts().zip(data.chunks_mut(width)) {
                    let other = self.pool.view(step.rx(peer), part.len())?;
                    match tree.exchange {
                        Some(exchange) if exchange.left => op.reduce_into(part, other),
                        Some(_) => element::reduce_rhs(op, other, part),
                        None => part.copy_from_slice(other),
                    }
                }
            }
        }

        if broadcast {
            for ((step, _, _), part) in window.parts().zip(data.chunks(width)) {
                for &peer in &tree.children {
                    self.pool.stage(step.tx(peer), part)?;
                    self.send(peer, step.tx(peer))?;
                }
            }
            self.drain(stages * tree.children.len())?;
        }
        Ok(())
    }
}

/// A connected graph with cooperative relay and tree collectives.
pub struct Routed<L: Link> {
    /// Local rank.
    rank: usize,
    /// Compiled edge dependencies.
    plan: Plan,
    /// Live transport.
    wire: Wire<L>,
    /// Spill only broadcasts delayed by competing edges.
    saved: Vec<Vec<u8>>,
    /// Aligned accumulator for shards owned elsewhere.
    scratch: Vec<u64>,
    /// Shared deadline and cancellation state.
    failure: Arc<Failure>,
    /// Keep setup connections alive for the lifetime of the group.
    pub(crate) control: Option<SideChannel>,
}

impl<L: Link> Routed<L> {
    /// Open one bidirectional link per neighbour in ascending rank order.
    pub fn new<B: Backend<Link = L>>(
        backend: &mut B,
        config: &Config,
        plan: Plan,
        mut channel: SideChannel,
        classes: SizeClasses,
    ) -> Result<Self> {
        let rank = config.rank();
        let size = config.size();
        let failure = Arc::new(Failure::default());
        // A legacy peer expects a nonnegative destination count here.
        // Negative protocol markers reject mixed groups on both sides.
        let protocol = match classes {
            SizeClasses::Enabled => -2,
            SizeClasses::FrameOnly => -1,
        };
        if channel
            .all_gather_i32(protocol)?
            .iter()
            .any(|&v| v != protocol)
        {
            return Err(Error::Protocol(
                "different routed protocol or size classes".into(),
            ));
        }
        let peers = (0..size)
            .map(|peer| {
                config
                    .device(rank, peer)
                    .map(|name| {
                        Conn::open(backend, name, &failure, || {
                            format!("routed edge {rank} to {peer}")
                        })
                    })
                    .transpose()
            })
            .collect::<Result<Vec<_>>>()?;
        let mut wire = Wire {
            peers,
            pool: Pool::default(),
            shared: true,
            done: Vec::with_capacity(2 * NUM_BUFFERS * size),
            classes,
        };
        wire.allocate()?;
        let mut local = vec![Destination::NONE; size];
        for (peer, conn) in wire.peers.iter_mut().enumerate() {
            if let Some(conn) = conn {
                conn.link_mut().init()?;
                local[peer] = conn.link().destination()?;
            }
        }

        // Every rank checks the complete graph, including non-local edges.
        let all = channel.all_gather_destinations(&local)?;
        for (src, row) in all.iter().enumerate() {
            for (dst, remote) in row.iter().enumerate() {
                if (*remote != Destination::NONE) != config.device(src, dst).is_some() {
                    return Err(Error::Protocol(format!(
                        "different routed edge {src} to {dst}"
                    )));
                }
            }
        }
        for (peer, conn) in wire.peers.iter_mut().enumerate() {
            if let Some(conn) = conn {
                conn.link_mut().connect(&all[peer][rank])?;
            }
        }
        let (_, max) = classes.buffer_for(MAX_BUFFER_SIZE);
        let saved = vec![vec![0; NUM_BUFFERS * max]; plan.saved];
        let scratch = vec![0; NUM_BUFFERS * max / 8];
        if side_channel::negotiate(&mut channel, classes)? {
            wire.pool.enable_sequences(size, None);
        }
        Ok(Self {
            rank,
            plan,
            wire,
            saved,
            scratch,
            failure,
            control: Some(channel),
        })
    }

    /// Local rank.
    pub fn rank(&self) -> usize {
        self.rank
    }
    /// Total participants including relays.
    pub fn size(&self) -> usize {
        self.plan.trees.len()
    }
    /// Shared group failure state.
    pub fn failure(&self) -> &Arc<Failure> {
        &self.failure
    }

    /// Whether all ranks agreed to check sequence numbers on data posts.
    pub fn is_sequenced(&self) -> bool {
        self.wire.pool.is_sequenced()
    }

    /// Reject bad point-to-point endpoints before posting.
    pub fn check_peer(&self, peer: usize) -> Result<()> {
        if peer == self.rank || peer >= self.size() {
            return Err(Error::InvalidArgument(format!(
                "invalid routed peer {peer}"
            )));
        }
        Ok(())
    }

    /// Send to the first hop on the source's tree.
    pub fn send(&mut self, data: &[u8], dst: usize) -> Result<()> {
        self.check_peer(dst)?;
        let peer = self.plan.trees[self.rank].next[dst].expect("reachable destination");
        split::single(&self.failure, || {
            for window in self.wire.windows(data.len(), peer != dst) {
                for (step, start, len) in window.parts() {
                    let slot = step.tx(peer);
                    self.wire.pool.stage(slot, &data[start..][..len])?;
                    self.wire.send(peer, slot)?;
                }
                self.wire.drain(window.count())?;
            }
            Ok(())
        })
    }

    /// Receive from the last hop on the source's tree.
    pub fn recv_into<T>(&mut self, out: &mut [T], src: usize) -> Result<()>
    where
        [T]: Sink,
    {
        self.check_peer(src)?;
        let peer = self.plan.trees[src].parent.expect("reachable source");
        split::single(&self.failure, || {
            for window in self.wire.windows(out.len(), peer != src) {
                for (step, _, _) in window.parts() {
                    self.wire.receive(peer, step.rx(peer))?;
                }
                self.wire.drain(window.count())?;
                for (step, start, len) in window.parts() {
                    out.write_from(start, self.wire.pool.view(step.rx(peer), len)?)?;
                }
            }
            Ok(())
        })
    }

    /// Pipeline the next receive behind the previous transmission.
    pub fn forward(&mut self, src: usize, dst: usize, bytes: usize) -> Result<()> {
        self.check_peer(src)?;
        self.check_peer(dst)?;
        if src == dst {
            return Err(Error::InvalidArgument("identical endpoints".into()));
        }
        let tree = &self.plan.trees[src];
        let Some(next) = tree.next[dst] else {
            return Ok(());
        };
        let prev = tree.parent.expect("relay parent");
        let mut chunks = self.wire.chunks(bytes, true).enumerate();
        split::single(&self.failure, || {
            let mut ready: Option<(Batch, usize)> = None;
            loop {
                let incoming = chunks
                    .next()
                    .map(|(i, (batch, _, len))| (batch.stage(i), len));
                if let Some((step, _)) = incoming {
                    self.wire.receive(prev, step.rx(prev))?;
                }
                if let Some((step, len)) = ready {
                    let slot = if self.wire.shared {
                        step.rx(prev)
                    } else {
                        self.wire.pool.forward(step.rx(prev), step.tx(next), len)?;
                        step.tx(next)
                    };
                    self.wire.send(next, slot)?;
                }
                self.wire
                    .drain(usize::from(incoming.is_some()) + usize::from(ready.is_some()))?;
                if incoming.is_none() {
                    return Ok(());
                }
                ready = incoming;
            }
        })
    }

    /// Broadcast all contributions concurrently along their shortest paths.
    pub fn all_gather_with(&mut self, bytes: usize, io: &mut impl Gather) -> Result<()> {
        let wire = &mut self.wire;
        let windows = wire.windows(bytes, false);
        let primary = self.plan.waves[0].sends[0].peer;
        split::stream(&self.failure, bytes, self.plan.trees.len(), || {
            let result = (|| {
                for window in windows {
                    for (step, offset, len) in window.parts() {
                        let first = step.tx(primary);
                        wire.pool.produce(first, offset, len, io)?;
                        io.consume(self.rank, offset, wire.pool.view(first, len)?)?;
                    }
                    for (i, wave) in self.plan.waves.iter().enumerate() {
                        // An interior rank can still be sending last wave's RX
                        // slots while the next wave fills the other bank.
                        let bank = if self.plan.trees[self.rank].children.len() > 1 {
                            i % 2
                        } else {
                            0
                        };
                        for (step, offset, len) in window.parts() {
                            for hop in &wave.receives {
                                wire.receive(hop.peer, step.rx(hop.peer) + bank)?;
                            }
                            // Submit the primary local slot last, after fan-out copies.
                            for hop in wave.sends.iter().rev() {
                                let tx = step.tx(hop.peer);
                                let mut slot = tx;
                                match self.plan.payloads[hop.origin] {
                                    Payload::Local if hop.peer != primary => {
                                        wire.pool.forward(step.tx(primary), tx, len)?;
                                    }
                                    Payload::Local => (),
                                    Payload::Incoming(peer) => {
                                        let rx = step.rx(peer) + (1 - bank);
                                        if wire.shared
                                            && self.plan.trees[hop.origin].children.len() == 1
                                        {
                                            slot = rx;
                                        } else {
                                            wire.pool.forward(rx, tx, len)?;
                                        }
                                    }
                                    Payload::Saved(index) => {
                                        let start = offset - window.offset;
                                        wire.pool.stage(tx, &self.saved[index][start..][..len])?;
                                    }
                                }
                                wire.send(hop.peer, slot)?;
                            }
                        }
                        wire.drain(window.count() * (wave.sends.len() + wave.receives.len()))?;
                        for (step, offset, len) in window.parts() {
                            for hop in &wave.receives {
                                let data = wire.pool.view(step.rx(hop.peer) + bank, len)?;
                                if let Payload::Saved(index) = self.plan.payloads[hop.origin] {
                                    let start = offset - window.offset;
                                    self.saved[index][start..][..len].copy_from_slice(data);
                                }
                                io.consume(hop.origin, offset, data)?;
                            }
                        }
                    }
                }
                Ok(())
            })();
            result.and(io.finish())
        })
    }

    /// Gather into consecutive rank-major ranges.
    pub fn all_gather<T>(&mut self, mut input: &[u8], output: &mut [T]) -> Result<()>
    where
        [T]: Sink,
    {
        check_len(
            output.len(),
            input
                .len()
                .checked_mul(self.size())
                .ok_or_else(|| Error::InvalidArgument("gather size overflow".into()))?,
        )?;
        let stride = input.len();
        self.all_gather_with(
            stride,
            &mut Transfer {
                source: &mut input,
                destination: output,
                stride,
            },
        )
    }

    /// Reduce up the center tree and broadcast in reverse.
    pub fn all_reduce_in_place<T: Element>(&mut self, op: ReduceOp, data: &mut [T]) -> Result<()> {
        let tree = &self.plan.reduction;
        let width = size_of::<T>();
        split::single(&self.failure, || {
            for window in self.wire.windows(size_of_val(data), false) {
                let chunk = &mut data[window.offset / width..][..window.len / width];
                self.wire.reduce(tree, op, chunk, &window, true)?;
            }
            Ok(())
        })
    }

    /// Preserve the input of an out-of-place reduction.
    pub fn all_reduce<T: Element>(
        &mut self,
        op: ReduceOp,
        input: &[T],
        output: &mut [T],
    ) -> Result<()> {
        check_len(output.len(), input.len())?;
        output.copy_from_slice(input);
        self.all_reduce_in_place(op, output)
    }

    /// Send only each requested shard toward its owner, without rebroadcast.
    pub fn sum_scatter<T: Element>(&mut self, input: &[T], output: &mut [T]) -> Result<()> {
        let count = output.len();
        check_len(
            input.len(),
            count
                .checked_mul(self.size())
                .ok_or_else(|| Error::InvalidArgument("scatter size overflow".into()))?,
        )?;
        if count == 0 {
            return Ok(());
        }
        let width = size_of::<T>();
        split::single(&self.failure, || {
            for (owner, shard) in input.chunks(count).enumerate() {
                for window in self.wire.windows(size_of_val(shard), false) {
                    let offset = window.offset;
                    let chunk = &shard[offset / width..][..window.len / width];
                    let target = if owner == self.rank {
                        &mut output[offset / width..][..chunk.len()]
                    } else {
                        &mut bytemuck::cast_slice_mut(&mut self.scratch)[..chunk.len()]
                    };
                    target.copy_from_slice(chunk);
                    self.wire.reduce(
                        &self.plan.trees[owner],
                        ReduceOp::Sum,
                        target,
                        &window,
                        false,
                    )?;
                }
            }
            Ok(())
        })
    }

    /// Both directions of the reduction tree participate.
    pub fn barrier(&mut self) -> Result<()> {
        self.all_reduce_in_place(ReduceOp::Sum, &mut [0u8])
    }
}
