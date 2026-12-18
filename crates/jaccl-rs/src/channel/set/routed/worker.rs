//! A single poller owns all adjacent channels. Never wait for send credit
//! while polling another direction. The end-to-end window bounds the backlog.

use std::collections::{BTreeMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, PoisonError, mpsc};
use std::{hint, thread};

use super::Initializer;
use super::endpoint::{Endpoint, RoutedLink, SendBuffer};
use crate::channel::Shared;
use crate::routed::Plan;
use crate::wire::MAX_RECV_WR;
use crate::{Channel, Error, FailureDomain, Lease, Link, Result};

/// A hop-only empty packet carries fresh physical credits in its header.
/// It never elicits a response.
const REFRESH: u64 = u64::MAX;

/// Snapshot cumulative grants on one-way streams. TCP grants and
/// nudges still work under backpressure.
struct Grants {
    shared: Arc<Shared<RoutedLink>>,
    unanswered: u64,
    threshold: u64,
    last: (u64, u64),
}

impl Grants {
    /// Let reverse data carry credits first. On a stream leave enough
    /// receive space for another burst during the return trip.
    fn new(channel: &Channel<RoutedLink>) -> Self {
        let last = channel
            .shared
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .credits();
        Self {
            shared: Arc::clone(&channel.shared),
            unanswered: 0,
            threshold: last.0.min(last.1).div_ceil(4),
            last,
        }
    }

    /// Read the same cumulative counters as the channel header. Never
    /// claim an application message or wait for an application lock.
    fn pending(&mut self) -> Option<[u8; 16]> {
        if self.unanswered < self.threshold {
            return None;
        }
        let totals = self.shared.state.try_lock().ok()?.credits();
        if totals == self.last {
            return None;
        }
        self.last = totals;
        self.unanswered = 0;
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&totals.0.to_le_bytes());
        bytes[8..].copy_from_slice(&totals.1.to_le_bytes());
        Some(bytes)
    }
}

/// Origin of the bytes retained until the next hop accepts the packet.
enum Packet<L: Link> {
    /// Originated here, with a work ID to complete.
    Local(u64, SendBuffer),
    /// Retain the physical receive slot through the next post.
    Transit(Lease<L>),
    /// At most one cumulative update per flow in the backlog.
    Grant([u8; 16]),
}

/// A physical output owns one FIFO for all flows sharing it.
struct Port<L: Link> {
    channel: Channel<L>,
    unanswered: u64,
    threshold: u64,
    backlog: VecDeque<(usize, Packet<L>)>,
}

/// Wake blocked callers before the worker drops its physical channels.
struct AbortOnPanic<'a>(&'a FailureDomain);

impl Drop for AbortOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.abort("router panicked");
        }
    }
}

/// Per-rank state of the forwarding worker.
pub struct Worker<L: Link> {
    rank: usize,
    plan: Plan,
    peers: Vec<Option<Arc<Endpoint>>>,
    ports: Vec<Option<Port<L>>>,
    grants: Vec<Option<Grants>>,
    /// Reject transit floods beyond the largest possible logical window.
    queued: Vec<u32>,
}

impl<L: Link> Worker<L> {
    /// Index ports and logical endpoints by rank once.
    pub fn new(
        rank: usize,
        plan: Plan,
        peers: Vec<Option<Arc<Endpoint>>>,
        channels: BTreeMap<u64, Channel<L>>,
        logical: &BTreeMap<u64, Channel<RoutedLink>>,
    ) -> Self {
        let n = peers.len();
        let mut ports: Vec<_> = (0..n).map(|_| None).collect();
        for (peer, channel) in channels {
            let index = usize::try_from(peer).expect("physical rank");
            let depth = channel
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .posted_total();
            ports[index] = Some(Port {
                unanswered: 0,
                threshold: depth.div_ceil(2),
                channel,
                backlog: VecDeque::with_capacity(MAX_RECV_WR as usize),
            });
        }
        Self {
            rank,
            plan,
            peers,
            ports,
            grants: (0..n)
                .map(|i| logical.get(&(i as u64)).map(Grants::new))
                .collect(),
            queued: vec![0; n * n],
        }
    }

    /// Drive local work and relay traffic until all logical channels are drained.
    pub fn run(
        mut self,
        domain: &FailureDomain,
        stop: &AtomicBool,
        startup: Option<(Initializer, mpsc::SyncSender<()>)>,
    ) -> Result<Vec<Channel<L>>> {
        let _guard = AbortOnPanic(domain);
        if let Some((init, started)) = startup {
            init().inspect_err(|error| domain.abort(&error.to_string()))?;
            // The caller holds the receiver until this notification or our exit.
            let _ = started.send(());
        }

        while !stop.load(Ordering::Acquire) {
            if let Err(error) = self.step() {
                domain.abort(&error.to_string());
                return Err(error);
            }
            hint::spin_loop();
        }
        Ok(self
            .ports
            .into_iter()
            .flatten()
            .map(|p| p.channel)
            .collect())
    }

    /// Take one item per input on each pass, even when a different output is full.
    fn step(&mut self) -> Result<()> {
        let n = self.peers.len();
        for peer in 0..n {
            if let Some(port) = &mut self.ports[peer] {
                while let Some((flow, packet)) = port.backlog.pop_front() {
                    if Self::post(port, flow, &packet)? {
                        if !matches!(packet, Packet::Grant(_)) {
                            self.queued[flow] -= 1;
                        }
                        Self::complete(&self.peers, flow, packet);
                    } else {
                        port.backlog.push_front((flow, packet));
                        break;
                    }
                }
                if port.unanswered >= port.threshold && port.backlog.is_empty() {
                    match port.channel.try_send(REFRESH, &[]) {
                        Ok(()) => port.unanswered = 0,
                        Err(Error::WouldBlock) => {}
                        Err(error) => return Err(error),
                    }
                }
                match port.channel.try_serve_lease() {
                    Ok(lease)
                        if lease.tag() == REFRESH
                            && lease.is_empty()
                            && lease.request().is_none() => {}
                    Ok(lease) => {
                        port.unanswered += 1;
                        self.receive(peer, lease)?;
                    }
                    Err(Error::WouldBlock) => {}
                    Err(error) => return Err(error),
                }
            }
            if let Some((tag, buf)) = self.peers[peer].as_ref().and_then(|ep| ep.take()) {
                self.grants[peer].as_mut().expect("local peer").unanswered = 0;
                self.route(self.rank, peer, Packet::Local(tag, buf))?;
            } else if let Some(grant) = self.grants[peer].as_mut().and_then(Grants::pending) {
                self.route(self.rank, peer, Packet::Grant(grant))?;
            }
        }
        Ok(())
    }

    /// The physical tag names a directed pair, independent of application
    /// tags, ticket IDs and the physical channel's message sequence.
    fn receive(&mut self, peer: usize, lease: Lease<L>) -> Result<()> {
        let n = self.peers.len();
        let flow = usize::try_from(lease.tag()).map_err(|_| bad_route())?;
        let (src, dst) = (flow / n, flow % n);
        if src >= n
            || src == dst
            || self.plan.trees[src].parent != Some(peer)
            || lease.request().is_some()
        {
            return Err(bad_route());
        }
        // A cumulative grant is shorter than any logical data header.
        if let Ok(bytes) = <[u8; 16]>::try_from(&*lease) {
            if dst != self.rank {
                return self.route(src, dst, Packet::Grant(bytes));
            }
            let grants = self.grants[src].as_ref().ok_or_else(bad_route)?;
            let posted = u64::from_le_bytes(bytes[..8].try_into().map_err(|_| bad_route())?);
            let inbox = u64::from_le_bytes(bytes[8..].try_into().map_err(|_| bad_route())?);
            grants.shared.peer.grant(posted, inbox);
            return Ok(());
        }
        if dst == self.rank {
            self.grants[src].as_mut().ok_or_else(bad_route)?.unanswered += 1;
            self.peers[src]
                .as_ref()
                .ok_or_else(bad_route)?
                .receive(&lease)
        } else {
            self.route(src, dst, Packet::Transit(lease))
        }
    }

    /// Bypass the backlog on an idle link. Never pass an earlier segment.
    fn route(&mut self, src: usize, dst: usize, packet: Packet<L>) -> Result<()> {
        let flow = src * self.peers.len() + dst;
        let hop = self.plan.trees[src].next[dst].ok_or_else(bad_route)?;
        let port = self.ports[hop].as_mut().ok_or_else(bad_route)?;
        if port.backlog.is_empty() && Self::post(port, flow, &packet)? {
            Self::complete(&self.peers, flow, packet);
        } else if let Packet::Grant(bytes) = packet {
            // Retain a blocked grant at every hop. Newer totals subsume
            // earlier ones, without consuming a data credit or a lease.
            for (id, queued) in port.backlog.iter_mut().rev() {
                if *id == flow
                    && let Packet::Grant(previous) = queued
                {
                    *previous = bytes;
                    return Ok(());
                }
            }
            port.backlog.push_back((flow, packet));
        } else {
            if self.queued[flow] >= MAX_RECV_WR {
                return Err(Error::Protocol("routed window exceeded".into()));
            }
            self.queued[flow] += 1;
            port.backlog.push_back((flow, packet));
        }
        Ok(())
    }

    /// A physical post always fits one slot. Backpressure is local to this egress.
    fn post(port: &mut Port<L>, flow: usize, packet: &Packet<L>) -> Result<bool> {
        let bytes = match packet {
            Packet::Local(_, buf) => buf.packet()?,
            Packet::Transit(lease) => lease,
            Packet::Grant(bytes) => bytes,
        };
        match port.channel.try_send(flow as u64, bytes) {
            Ok(()) => {
                port.unanswered = 0;
                Ok(true)
            }
            Err(Error::WouldBlock) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// A transit lease is reposted on drop. A local send returns its buffer.
    fn complete(peers: &[Option<Arc<Endpoint>>], flow: usize, packet: Packet<L>) {
        if let Packet::Local(tag, buf) = packet {
            peers[flow % peers.len()]
                .as_ref()
                .expect("local sender")
                .sent(tag, buf);
        }
    }
}

/// A packet that does not belong to this node's shortest-path tree.
fn bad_route() -> Error {
    Error::Protocol("invalid routed channel hop".into())
}
