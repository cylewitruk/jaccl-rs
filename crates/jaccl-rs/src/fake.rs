//! An in-process transport for testing without RDMA hardware (feature
//! `fake`): links with Thunderbolt's UC semantics (sends wait for a
//! receive, matching frame counts, per-queue FIFO completions), and an
//! in-process all-gather.
//!
//! Every rank's [`FakeBackend`] must come from the same [`Fabric`]; pass it
//! to [`Group::new`](crate::Group::new) or
//! [`Group::connect`](crate::Group::connect).

#![allow(
    clippy::unwrap_in_result,
    reason = "test double; poisoned locks are test failures"
)]

use std::collections::{HashMap, VecDeque};
use std::io;
use std::ops::{Deref, DerefMut};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use librdma_rs::Gid;

use crate::error::{Error, Result};
use crate::link::{Backend, Link};
use crate::side_channel::AllGather;
use crate::wire::{Destination, FRAME_SIZE, PSN};

/// An 8-byte aligned buffer, registered with some fake links.
#[derive(Debug)]
pub struct FakeBuf {
    words: Vec<u64>,
    len: usize,
    links: Vec<u32>,
}

impl Deref for FakeBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        &bytemuck::cast_slice(&self.words)[..self.len]
    }
}

impl DerefMut for FakeBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        &mut bytemuck::cast_slice_mut(&mut self.words)[..self.len]
    }
}

enum Done {
    Send(u64),
    /// A receive, with the bytes received (`None`: a length error).
    Recv(u64, FakeBuf, Option<usize>),
}

struct Incoming {
    data: Arc<FakeBuf>,
    tag: u64,
    from: Arc<Endpoint>,
}

#[derive(Default)]
struct EpState {
    recvs: VecDeque<(FakeBuf, u64)>,
    incoming: VecDeque<Incoming>,
    cq: VecDeque<Done>,
    /// Its link was dropped: deliveries are discarded.
    dead: bool,
}

#[derive(Default)]
struct Endpoint(Mutex<EpState>);

impl Endpoint {
    fn lock(&self) -> std::sync::MutexGuard<'_, EpState> {
        self.0.lock().unwrap()
    }
}

/// Copies a message into a receive; fails, like Thunderbolt, unless both
/// span the same number of frames.
fn deliver(data: &FakeBuf, mut into: FakeBuf, tag: u64) -> Done {
    let frames = |len: usize| len.div_ceil(FRAME_SIZE);
    let ok = frames(data.len()) == frames(into.len()) && data.len() <= into.len();
    if ok {
        into[..data.len()].copy_from_slice(data);
    }
    Done::Recv(tag, into, ok.then_some(data.len()))
}

/// A step a fake link can be made to fail at.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Stage {
    /// [`Backend::open`].
    Open,
    /// [`Link::alloc`].
    Alloc,
    /// [`Link::init`].
    Init,
    /// [`Link::connect`].
    Connect,
    /// [`Link::post_recv`].
    PostRecv,
}

/// Shared registry of every fake queue pair.
#[derive(Default)]
pub struct Fabric {
    endpoints: Mutex<HashMap<u32, Arc<Endpoint>>>,
    next_qpn: AtomicU32,
    held: AtomicBool,
    fail: Mutex<Option<(Stage, Injected)>>,
    counts: Mutex<HashMap<Stage, usize>>,
    live: AtomicUsize,
}

/// What an injected step does.
enum Injected {
    Fail,
    Call(Box<dyn FnOnce() + Send>),
}

impl Fabric {
    /// Makes the next `stage` step on this fabric (on any link) fail, once.
    ///
    /// # Panics
    ///
    /// If a thread panicked holding the fabric's lock.
    pub fn fail_next(&self, stage: Stage) {
        self.set_injected(stage, Injected::Fail);
    }

    /// How many `stage` steps ran on this fabric.
    ///
    /// # Panics
    ///
    /// If a thread panicked holding the fabric's lock.
    pub fn steps(&self, stage: Stage) -> usize {
        self.counts
            .lock()
            .unwrap()
            .get(&stage)
            .copied()
            .unwrap_or(0)
    }

    fn set_injected(&self, stage: Stage, injected: Injected) {
        let displaced = self.fail.lock().unwrap().replace((stage, injected));
        // Dropped outside the lock: its captures may reach back in.
        drop(displaced);
    }

    /// Runs `call` at the next `stage` step on this fabric, once, then lets
    /// the step proceed.
    ///
    /// # Panics
    ///
    /// If a thread panicked holding the fabric's lock.
    pub fn call_next(&self, stage: Stage, call: impl FnOnce() + Send + 'static) {
        self.set_injected(stage, Injected::Call(Box::new(call)));
    }

    /// Links open on this fabric.
    pub fn live_links(&self) -> usize {
        self.live.load(Ordering::Acquire)
    }

    fn inject(&self, stage: Stage) -> Result<()> {
        *self.counts.lock().unwrap().entry(stage).or_default() += 1;
        let injected = {
            let mut fail = self.fail.lock().unwrap();
            match fail.take() {
                Some((at, injected)) if at == stage => Some(injected),
                other => {
                    *fail = other;
                    None
                }
            }
        };
        match injected {
            Some(Injected::Fail) => Err(Error::Transfer(format!("injected failure at {stage:?}"))),
            Some(Injected::Call(call)) => {
                call();
                Ok(())
            }
            None => Ok(()),
        }
    }

    /// While `held`, polls on this fabric's links find nothing: completions
    /// stay queued, so a test can build up a backlog.
    pub fn hold_completions(&self, held: bool) {
        self.held.store(held, Ordering::Release);
    }

    /// A backend opening links on this fabric.
    pub fn backend(self: &Arc<Self>) -> FakeBackend {
        FakeBackend(Arc::clone(self))
    }
}

/// Opens [`FakeLink`]s; any device name works.
pub struct FakeBackend(Arc<Fabric>);

impl Backend for FakeBackend {
    type Link = FakeLink;

    fn open(&mut self, _device: &str) -> Result<FakeLink> {
        self.0.inject(Stage::Open)?;
        self.0.live.fetch_add(1, Ordering::AcqRel);
        let qpn = self.0.next_qpn.fetch_add(1, Ordering::Relaxed) + 1;
        let ep = Arc::new(Endpoint::default());
        self.0
            .endpoints
            .lock()
            .unwrap()
            .insert(qpn, Arc::clone(&ep));
        Ok(FakeLink {
            qpn,
            ep,
            peer: None,
            initialised: false,
            fabric: Arc::clone(&self.0),
        })
    }
}

/// An in-process UC queue pair.
pub struct FakeLink {
    qpn: u32,
    ep: Arc<Endpoint>,
    peer: Option<Arc<Endpoint>>,
    initialised: bool,
    fabric: Arc<Fabric>,
}

impl FakeLink {
    fn registered(&self, buf: &FakeBuf) -> Result<()> {
        if buf.links.contains(&self.qpn) {
            Ok(())
        } else {
            Err(Error::Transfer(format!(
                "buffer not registered for qp {}",
                self.qpn
            )))
        }
    }

    fn peer(&self) -> Result<&Arc<Endpoint>> {
        self.peer
            .as_ref()
            .ok_or_else(|| Error::Transfer("not connected".into()))
    }
}

impl Drop for FakeLink {
    fn drop(&mut self) {
        // A tombstone: the address stays registered (a peer may still
        // connect to it, as to a destroyed queue pair on hardware), but its
        // posted buffers and queued work are freed.
        let freed = core::mem::replace(
            &mut *self.ep.lock(),
            EpState {
                dead: true,
                ..EpState::default()
            },
        );
        // Sends queued here complete, as later ones to the dead endpoint
        // do. Outside this lock: a sender's own lock is taken.
        for Incoming { tag, from, .. } in freed.incoming {
            from.lock().cq.push_back(Done::Send(tag));
        }
        self.fabric.live.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Link for FakeLink {
    type Buf = FakeBuf;
    type Frozen = Arc<FakeBuf>;

    fn alloc(links: &[&Self], len: usize) -> Result<FakeBuf> {
        if let Some(link) = links.first() {
            link.fabric.inject(Stage::Alloc)?;
        }
        Ok(FakeBuf {
            words: vec![0; len.div_ceil(8)],
            len,
            links: links.iter().map(|link| link.qpn).collect(),
        })
    }

    fn freeze(buf: FakeBuf) -> Arc<FakeBuf> {
        Arc::new(buf)
    }

    fn try_thaw(frozen: Arc<FakeBuf>) -> Result<FakeBuf, Arc<FakeBuf>> {
        Arc::try_unwrap(frozen)
    }

    fn destination(&self) -> Result<Destination> {
        let mut gid = [0; 16];
        gid[10..12].copy_from_slice(&[0xff, 0xff]);
        gid[12..].copy_from_slice(&self.qpn.to_be_bytes());
        Ok(Destination {
            local_id: 1,
            queue_pair_number: i32::try_from(self.qpn).unwrap(),
            packet_sequence_number: i32::try_from(PSN).unwrap(),
            gid: Gid::from_bytes(gid),
        })
    }

    fn init(&mut self) -> Result<()> {
        self.fabric.inject(Stage::Init)?;
        self.initialised = true;
        Ok(())
    }

    fn connect(&mut self, remote: &Destination) -> Result<()> {
        self.fabric.inject(Stage::Connect)?;
        if !self.initialised || self.peer.is_some() {
            return Err(Error::Transfer("connect outside INIT".into()));
        }
        let qpn = u32::try_from(remote.queue_pair_number)
            .map_err(|_| Error::Protocol("bad qpn".into()))?;
        let peer = self.fabric.endpoints.lock().unwrap().get(&qpn).cloned();
        self.peer = Some(peer.ok_or_else(|| Error::Protocol(format!("no qp {qpn}")))?);
        Ok(())
    }

    fn check(&self) -> Result<()> {
        Ok(())
    }

    fn post_send(&mut self, buf: &Arc<FakeBuf>, tag: u64) -> Result<()> {
        self.registered(buf)?;
        let peer = self.peer()?;
        let matched = {
            let mut state = peer.lock();
            if state.dead {
                // As a UC send to a destroyed queue pair: it completes, and
                // the data is lost.
                true
            } else if let Some((into, recv_tag)) = state.recvs.pop_front() {
                let done = deliver(buf, into, recv_tag);
                state.cq.push_back(done);
                true
            } else {
                state.incoming.push_back(Incoming {
                    data: Arc::clone(buf),
                    tag,
                    from: Arc::clone(&self.ep),
                });
                false
            }
        };
        if matched {
            self.ep.lock().cq.push_back(Done::Send(tag));
        }
        Ok(())
    }

    fn post_recv(&mut self, buf: FakeBuf, tag: u64) -> Result<()> {
        self.fabric.inject(Stage::PostRecv)?;
        self.registered(&buf)?;
        self.peer()?;
        let matched = {
            let mut state = self.ep.lock();
            if let Some(incoming) = state.incoming.pop_front() {
                let done = deliver(&incoming.data, buf, tag);
                state.cq.push_back(done);
                Some(incoming)
            } else {
                state.recvs.push_back((buf, tag));
                None
            }
        };
        if let Some(Incoming { data, tag, from }) = matched {
            drop(data);
            from.lock().cq.push_back(Done::Send(tag));
        }
        Ok(())
    }

    fn poll(
        &mut self,
        max: usize,
        mut on_completion: impl FnMut(u64, Option<(FakeBuf, usize)>),
    ) -> Result<usize> {
        if self.fabric.held.load(Ordering::Acquire) {
            thread::yield_now();
            return Ok(0);
        }
        let done: Vec<Done> = {
            let mut state = self.ep.lock();
            let n = max.min(state.cq.len());
            state.cq.drain(..n).collect()
        };
        if done.is_empty() {
            // Let peers run when ranks outnumber cores.
            thread::yield_now();
        }
        let n = done.len();
        for done in done {
            match done {
                Done::Send(tag) => on_completion(tag, None),
                Done::Recv(tag, buf, Some(len)) => on_completion(tag, Some((buf, len))),
                Done::Recv(tag, ..) => {
                    return Err(Error::Transfer(format!("receive {tag:#x}: length error")));
                }
            }
        }
        Ok(n)
    }
}

/// An in-process all-gather for `size` ranks.
pub fn local_all_gathers(size: usize) -> Vec<impl AllGather + 'static> {
    type Contribution = (Vec<u8>, mpsc::Sender<Vec<u8>>);
    let (to_hub, hub) = mpsc::channel::<(usize, Vec<u8>, mpsc::Sender<Vec<u8>>)>();
    thread::spawn(move || {
        loop {
            let mut round: Vec<Option<Contribution>> = (0..size).map(|_| None).collect();
            for _ in 0..size {
                let Ok((rank, data, reply)) = hub.recv() else {
                    return;
                };
                round[rank] = Some((data, reply));
            }
            let round: Vec<_> = round.into_iter().map(Option::unwrap).collect();
            let all: Vec<u8> = round
                .iter()
                .flat_map(|(data, _)| data.iter().copied())
                .collect();
            for (_, reply) in round {
                let _ = reply.send(all.clone());
            }
        }
    });
    (0..size)
        .map(|rank| {
            let to_hub = to_hub.clone();
            move |src: &[u8], dst: &mut [u8]| {
                let gone = || io::Error::other("all-gather hub gone");
                let (reply, answer) = mpsc::channel();
                to_hub
                    .send((rank, src.to_vec(), reply))
                    .map_err(|_| gone())?;
                dst.copy_from_slice(&answer.recv().map_err(|_| gone())?);
                Ok(())
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A connected pair of fake links on `fabric`.
    fn connected(fabric: &Arc<Fabric>) -> (FakeLink, FakeLink) {
        let mut backend = fabric.backend();
        let (mut a, mut b) = (backend.open("a").unwrap(), backend.open("b").unwrap());
        a.init().unwrap();
        b.init().unwrap();
        let (to_b, to_a) = (b.destination().unwrap(), a.destination().unwrap());
        a.connect(&to_b).unwrap();
        b.connect(&to_a).unwrap();
        (a, b)
    }

    fn sends_completed(link: &mut FakeLink) -> Vec<u64> {
        let mut tags = Vec::new();
        link.poll(16, |tag, buf| {
            if buf.is_none() {
                tags.push(tag);
            }
        })
        .unwrap();
        tags
    }

    #[test]
    fn sends_to_a_dropped_link_complete_whether_queued_before_or_after() {
        let fabric = Arc::new(Fabric::default());
        let (mut a, b) = connected(&fabric);
        let buf = FakeLink::freeze(FakeLink::alloc(&[&a], 64).unwrap());
        // Queued: no receive posted yet.
        a.post_send(&buf, 1).unwrap();
        drop(b);
        a.post_send(&buf, 2).unwrap();
        assert_eq!(sends_completed(&mut a), [1, 2]);
    }
}
