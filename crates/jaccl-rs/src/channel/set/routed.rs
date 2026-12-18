//! Multiplex logical channels over one leased channel per physical edge.
//! A store session covers both setup votes and collective teardown.

mod endpoint;
#[cfg(test)]
mod tests;
mod worker;

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, mpsc};
use std::thread::JoinHandle;
use std::time::Instant;

use super::{ChannelSetBuilder, ConfigSetBuilder};
use crate::Config;
use crate::channel::HEADER_BYTES;
use crate::control::thread_builder;
use crate::routed::Plan;
use crate::store::codec::{In, Out, malformed};
use crate::wire::{FRAME_SIZE, MAX_POSTED_FRAMES, MAX_RECV_WR, MAX_SEND_WR};
use crate::{
    Backend, Channel, ChannelOptions, Error, FailureDomain, Link, Result, ScopedStore,
    SetupContext, Store as _, TcpStore, TcpStoreHost,
};
use endpoint::Endpoint;
pub use endpoint::RoutedLink;
use worker::Worker;

/// Runs once on the router, before the set publishes readiness.
type Initializer = Box<dyn FnOnce() -> Result<()> + Send>;

/// A set of logical channels with a shared forwarding worker. Keep the
/// set alive on every rank, including ranks that only forward. Call
/// [`close`](Self::close) collectively. Dropping a live set aborts it.
pub struct RoutedChannels<L: Link> {
    channels: BTreeMap<u64, Channel<RoutedLink>>,
    domain: FailureDomain,
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<Result<Vec<Channel<L>>>>>,
    store: TcpStore,
    host: Option<TcpStoreHost>,
}

impl ConfigSetBuilder {
    /// Connect the requested logical peers over shortest paths through
    /// the device matrix. Every rank participates, even with no peers.
    /// Use the same graph, generation and coordinator on every rank.
    /// This explicitly selects routing regardless of ring preference.
    /// Every channel shares the set's failure domain. One poller per
    /// rank drives the physical channels until collective close.
    ///
    /// The coordinator stays bound through close. Reserve one frame in
    /// the largest logical slots for the physical header (the effective
    /// logical slot size is at most 1,022 frames). A finite setup deadline
    /// bounds the wait for missing participants.
    ///
    /// Large receive slots reduce the pipeline depth of every flow on a
    /// shared hop. Use smaller slots and segment large messages to keep
    /// several packets in flight. See the routing guide for sizing.
    pub fn connect_routed<B: Backend>(
        self,
        backend: &mut B,
        cx: &SetupContext,
    ) -> Result<RoutedChannels<B::Link>>
    where
        B::Link: 'static,
    {
        self.connect_routed_inner(backend, cx, None)
    }

    /// Like [`connect_routed`](Self::connect_routed), with local thread setup.
    ///
    /// The initializer runs once on this rank's forwarding thread, before
    /// it polls or any rank can finish connecting. Other ranks can use
    /// different initializers or the default. An error fails setup for
    /// the entire set. Keep the initializer short and nonblocking. Like a
    /// backend call, it cannot be interrupted by the setup deadline.
    ///
    /// Use this to apply your scheduler's placement policy. On Linux,
    /// `move || jaccl_rs::affinity::pin_current(cpu)` pins just the router.
    /// No application thread or per-edge driver changes affinity.
    pub fn connect_routed_with_init<B: Backend>(
        self,
        backend: &mut B,
        cx: &SetupContext,
        init: impl FnOnce() -> Result<()> + Send + 'static,
    ) -> Result<RoutedChannels<B::Link>>
    where
        B::Link: 'static,
    {
        self.connect_routed_inner(backend, cx, Some(Box::new(init)))
    }

    /// Keep a single copy of setup per backend regardless of the initializer.
    fn connect_routed_inner<B: Backend>(
        self,
        backend: &mut B,
        cx: &SetupContext,
        init: Option<Initializer>,
    ) -> Result<RoutedChannels<B::Link>>
    where
        B::Link: 'static,
    {
        let rank = self.config.rank();
        let n = self.config.size();
        let plan = Plan::new(&self.config)?;
        let (store, host) = self.join("jaccl-rs/routed-channels/1", cx)?;
        let domain = self.domain.clone().unwrap_or_default();
        let builder = ChannelSetBuilder::new(store.id(), store.roster(), self.generation)
            .advertise(self.advertise.unwrap_or_else(|| store.local_ip()))
            .failure_domain(&domain);
        let mut logical = builder.clone().with_leases(self.leases);
        let mut physical = builder.with_leases(true);

        // A physical packet contains one logical header and its valid
        // bytes. Reserve room for both headers at the provider frame limit.
        let mut widths = vec![0; n];
        let mut peers = vec![None; n];
        for (peer, mut options) in self.peers {
            let Ok(index) = usize::try_from(peer) else {
                physical = physical.local_error("invalid peer rank");
                continue;
            };
            if index >= n {
                physical = physical.local_error("peer outside routing graph");
                continue;
            }
            if let Err(error) = options.validate() {
                physical = physical.local_error(error.to_string());
                continue;
            }
            let slot = options
                .slot_bytes()
                .min((MAX_POSTED_FRAMES - 1) * FRAME_SIZE);
            options.recv_slot_bytes = Some(slot);
            widths[index] = slot.min(HEADER_BYTES + options.max_recv_payload);
            logical = logical.peer(peer, peer.to_string(), options);
            peers[index] = Some(Endpoint::new());
        }
        if let Some(reason) = self.local_error {
            physical = physical.local_error(reason);
        }

        let incoming = incoming_widths(&self.config, &plan, &widths, &store, cx)?;
        for (peer, width) in incoming.into_iter().enumerate() {
            if let Some(device) = self.config.device(rank, peer) {
                physical = physical.peer(peer as u64, device, hop_options(width));
            }
        }
        let edges = physical.connect(backend, &ScopedStore::phase(&store, "physical/"), cx)?;
        let links = logical.connect_with(
            |name| {
                name.parse::<usize>()
                    .ok()
                    .and_then(|i| peers.get(i))
                    .and_then(Clone::clone)
                    .map(RoutedLink)
                    .ok_or_else(|| Error::Config("missing routed endpoint".into()))
            },
            &ScopedStore::phase(&store, "logical/"),
            cx,
        )?;
        let channels = links.into_channels();
        let worker = Worker::new(rank, plan, peers, edges.into_channels(), &channels);
        let stop = Arc::new(AtomicBool::new(false));
        let (startup, ready) = init
            .map(|init| {
                let (started, ready) = mpsc::sync_channel(1);
                ((init, started), ready)
            })
            .unzip();
        let handle = {
            let stop = Arc::clone(&stop);
            let domain = domain.clone();
            thread_builder("jaccl-rs-router")?.spawn(move || worker.run(&domain, &stop, startup))?
        };
        // A failed rank never publishes ready. Dropping its store wakes
        // peers waiting for it, including relay-only ranks.
        if ready.is_some_and(|rx| rx.recv().is_err()) {
            return Err(match handle.join() {
                Ok(Err(error)) => error,
                _ => Error::Transfer("router initializer panicked".into()),
            });
        }
        let set = RoutedChannels {
            channels,
            domain,
            stop,
            worker: Some(handle),
            store,
            host,
        };
        set.barrier("ready", cx)?;
        Ok(set)
    }
}

/// Size each direction for the largest segment actually routed over it.
/// The receiver advertises one logical width per source, including its
/// header. Device names stay local, but the adjacency matrices must agree.
fn incoming_widths(
    config: &Config,
    plan: &Plan,
    widths: &[usize],
    store: &TcpStore,
    cx: &SetupContext,
) -> Result<Vec<usize>> {
    let n = config.size();
    let mut edges = Vec::with_capacity(n * n);
    for src in 0..n {
        for dst in 0..n {
            edges.push(u8::from(config.device(src, dst).is_some()));
        }
    }

    let mut layout = Out::default().bytes(&edges);
    for &width in widths {
        layout = layout.u32(u32::try_from(width).map_err(|_| malformed())?);
    }
    store.set(&format!("layout/{}", store.id()), &layout.0, cx)?;

    let mut incoming = vec![HEADER_BYTES; n];
    for dst in 0..n {
        let data = wait(store, "layout", dst as u64, cx)?;
        let mut remote = In(&data);
        if remote.bytes()? != edges {
            return Err(Error::Config("inconsistent channel routing graph".into()));
        }
        for tree in &plan.trees {
            let width = usize::try_from(remote.u32()?).map_err(|_| malformed())?;
            if width > MAX_POSTED_FRAMES * FRAME_SIZE - HEADER_BYTES {
                return Err(malformed());
            }
            if let Some(peer) = tree.parent
                && (dst == config.rank() || tree.next[dst].is_some())
            {
                incoming[peer] = incoming[peer].max(width);
            }
        }
    }
    Ok(incoming)
}

/// Each hop carries an entire logical segment in a single leased slot.
fn hop_options(width: usize) -> ChannelOptions {
    let frames = (width + HEADER_BYTES).div_ceil(FRAME_SIZE);
    let depth = (MAX_POSTED_FRAMES / frames).min(MAX_RECV_WR as usize);
    ChannelOptions {
        max_recv_payload: width,
        recv_slots: depth,
        send_slots: MAX_SEND_WR as usize,
        inbox: depth,
        ..ChannelOptions::default()
    }
}

/// A missing member must not strand a rank waiting for a phase.
fn wait(store: &TcpStore, phase: &str, peer: u64, cx: &SetupContext) -> Result<Vec<u8>> {
    match store.wait_any(&[&format!("{phase}/{peer}"), &format!("lost/{peer}")], cx)? {
        (0, value) => Ok(value),
        _ => Err(Error::Aborted(format!("lost routed rank {peer}"))),
    }
}

impl<L: Link> RoutedChannels<L> {
    /// A logical peer, including peers reached through intermediate ranks.
    pub fn channel(&self, peer: u64) -> Option<&Channel<RoutedLink>> {
        self.channels.get(&peer)
    }

    /// Configured logical neighbours, in rank order.
    pub fn peers(&self) -> impl Iterator<Item = u64> + '_ {
        self.channels.keys().copied()
    }

    /// Check the entire set, including any transit links.
    pub fn check(&self) -> Result<()> {
        self.domain.check()
    }

    /// Rendezvous without consuming any application credit or messages.
    fn barrier(&self, phase: &str, cx: &SetupContext) -> Result<()> {
        self.check()?;
        self.store
            .set(&format!("{phase}/{}", self.store.id()), &[], cx)?;
        for &peer in self.store.roster() {
            if peer != self.store.id() {
                wait(&self.store, phase, peer, cx)?;
            }
        }
        self.check()
    }

    /// Drain all logical peers before any rank stops forwarding. All ranks
    /// participate. A failure or timeout aborts the set.
    pub fn close(mut self, deadline: Option<Instant>) -> Result<()> {
        let cx = SetupContext::new(deadline, None);
        while let Some((_, channel)) = self.channels.pop_first() {
            channel.close(deadline)?;
        }
        self.barrier("drained", &cx)?;
        self.stop.store(true, Ordering::Release);
        let mut ports = self
            .worker
            .take()
            .ok_or_else(|| Error::Closed("router already stopped".into()))?
            .join()
            .map_err(|_| {
                self.domain.abort("router panicked");
                Error::Transfer("router panicked".into())
            })??;

        // Protect the last credit packet as well as application traffic.
        // Drain without destroying QPs, then release in provider order.
        let release = (|| {
            self.barrier("stopped", &cx)?;
            for port in &mut ports {
                port.drain(deadline)?;
            }
            self.barrier("confirmed", &cx)?;
            if L::CLOSE_FIRST {
                ports.clear();
            }
            self.barrier("released", &cx)?;
            ports.clear();
            self.barrier("closed", &cx)
        })();
        if let Err(error) = release {
            self.domain.abort(&error.to_string());
            return Err(error);
        }
        self.store.leave(true);
        if let Some(host) = self.host.take() {
            host.finish(&cx);
        }
        self.check()
    }
}

impl<L: Link> Drop for RoutedChannels<L> {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            self.domain.abort("routed channels dropped before close");
            self.stop.store(true, Ordering::Release);
            let _ = worker.join();
        }
    }
}
