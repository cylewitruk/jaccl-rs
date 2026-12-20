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

#[cfg(feature = "sim")]
pub mod sim;

use crate::host::HostBuf;
use core::ptr::NonNull;
#[cfg(test)]
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::io;

#[cfg(test)]
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread;

use librdma_rs::Gid;

use crate::error::{Error, Result};
use crate::link::{Backend, Link};
use crate::side_channel::AllGather;
use crate::wire::{Destination, FRAME_SIZE, MAX_POSTED_FRAMES, PSN};

#[cfg(test)]
thread_local! {
    /// Release a delayed peer after this thread observes its next receive.
    pub static NEXT_RECV: Cell<Option<Arc<Barrier>>> = const { Cell::new(None) };
}

/// An exclusive range registered with a set of simulated queue pairs.
pub type FakeBuf = HostBuf<Vec<u32>>;

enum Done {
    Send(u64),
    /// A receive, with the bytes received (`None`: a length error).
    Recv(u64, FakeBuf, Option<usize>),
}

struct Incoming {
    data: Arc<FakeBuf>,
    ordinal: u64,
    tag: u64,
    from: Arc<Endpoint>,
}

impl Incoming {
    /// Release the queued read before the sender can reclaim its buffer.
    fn complete(self) {
        drop(self.data);
        self.from.lock().complete_send(self.ordinal, self.tag);
    }
}

#[derive(Default)]
struct EpState {
    recvs: VecDeque<(FakeBuf, u64)>,
    incoming: VecDeque<Incoming>,
    cq: VecDeque<Done>,
    /// Successful sends retire in posting order, even after silent loss.
    next_send: u64,
    early: HashMap<u64, u64>,
    /// Its link was dropped: deliveries are discarded.
    dead: bool,
}

impl EpState {
    /// Hold a local completion behind any earlier sends still waiting for a receive.
    fn complete_send(&mut self, ordinal: u64, tag: u64) {
        if self.dead {
            return;
        }
        if ordinal != self.next_send {
            self.early.insert(ordinal, tag);
            return;
        }
        self.cq.push_back(Done::Send(tag));
        self.next_send += 1;
        while let Some(tag) = self.early.remove(&self.next_send) {
            self.cq.push_back(Done::Send(tag));
            self.next_send += 1;
        }
    }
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
    /// [`Link::post_send`].
    PostSend,
    /// [`Link::register`].
    Register,
    /// [`Link::check`].
    #[cfg(test)]
    Check,
}

/// Shared registry of every fake queue pair.
#[derive(Default)]
pub struct Fabric {
    endpoints: Mutex<HashMap<u32, Arc<Endpoint>>>,
    held: AtomicBool,
    losses: Mutex<HashMap<String, usize>>,
    fail: Mutex<Option<(Stage, Injected)>>,
    counts: Mutex<HashMap<Stage, usize>>,
    /// Allocate an arena per direction for slot-carving tests.
    #[cfg(test)]
    pub mapped: bool,
    /// Protection domains included in buffer allocations, counted per buffer.
    #[cfg(test)]
    pub alloc_registrations: AtomicUsize,
    live: AtomicUsize,
    /// The frames each queue takes posted, if not the default.
    frames: Mutex<Option<(usize, usize)>>,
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

    /// Makes this fabric's links grant `send` and `receive` frames per
    /// queue ([`Link::posted_frames`]).
    ///
    /// # Panics
    ///
    /// If a thread panicked holding the fabric's lock.
    pub fn grant_frames(&self, send: usize, receive: usize) {
        *self.frames.lock().unwrap() = Some((send, receive));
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

    /// Lose the nth valid send to a live peer on `device` from now on (one-based).
    /// The sender completes locally. No receive is consumed. Give each direction
    /// a unique device name. Re-arming a device replaces its pending loss.
    ///
    /// # Panics
    ///
    /// If `nth` is zero or a thread panicked holding the fabric's lock.
    pub fn drop_send(&self, device: &str, nth: usize) {
        assert_ne!(nth, 0);
        self.losses.lock().unwrap().insert(device.to_owned(), nth);
    }

    /// Number of armed losses that have yet to fire.
    ///
    /// # Panics
    ///
    /// If a thread panicked holding the fabric's lock.
    pub fn pending_drops(&self) -> usize {
        self.losses.lock().unwrap().len()
    }

    /// Count a validated send against this direction's loss schedule.
    fn lose_send(&self, device: &str) -> bool {
        let mut losses = self.losses.lock().unwrap();
        let Some(left) = losses.get_mut(device) else {
            return false;
        };
        *left -= 1;
        if *left != 0 {
            return false;
        }
        losses.remove(device);
        true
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

/// Queue pair numbers, unique across fabrics like protection domains: a
/// registration with one link never passes for another's.
static NEXT_QPN: AtomicU32 = AtomicU32::new(1);

/// Opens [`FakeLink`]s; any device name works.
pub struct FakeBackend(Arc<Fabric>);

impl Backend for FakeBackend {
    type Link = FakeLink;

    fn open(&mut self, device: &str) -> Result<FakeLink> {
        self.0.inject(Stage::Open)?;
        self.0.live.fetch_add(1, Ordering::AcqRel);
        let qpn = NEXT_QPN.fetch_add(1, Ordering::Relaxed);
        let ep = Arc::new(Endpoint::default());
        self.0
            .endpoints
            .lock()
            .unwrap()
            .insert(qpn, Arc::clone(&ep));
        Ok(FakeLink {
            device: device.to_owned(),
            posted: 0,
            #[cfg(feature = "sim")]
            simulation: None,
            qpn,
            #[cfg(test)]
            assumed_frame_limits: (false, false),
            ep,
            peer: None,
            initialised: false,
            fabric: Arc::clone(&self.0),
        })
    }
}

/// An in-process UC queue pair.
pub struct FakeLink {
    /// Simulate unavailable queue grants independently of the frame counts.
    #[cfg(test)]
    pub assumed_frame_limits: (bool, bool),
    device: String,
    posted: u64,
    #[cfg(feature = "sim")]
    simulation: Option<sim::Port>,
    qpn: u32,
    ep: Arc<Endpoint>,
    peer: Option<Arc<Endpoint>>,
    initialised: bool,
    fabric: Arc<Fabric>,
}

impl FakeLink {
    /// Drain ready events before invoking any callback.
    fn completions(&self, max: usize) -> Vec<Done> {
        if self.fabric.held.load(Ordering::Acquire) {
            thread::yield_now();
            return Vec::new();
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
        done
    }

    fn registered(&self, buf: &FakeBuf) -> Result<()> {
        if self.can_post(buf) {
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
        for incoming in freed.incoming {
            incoming.complete();
        }
        self.fabric.live.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Link for FakeLink {
    type Buf = FakeBuf;
    type Frozen = Arc<FakeBuf>;

    #[cfg(test)]
    fn arena(&self, bytes: usize, _receive: bool) -> Result<Option<FakeBuf>> {
        self.fabric
            .mapped
            .then(|| Self::alloc(&[self], bytes))
            .transpose()
    }

    fn alloc(links: &[&Self], len: usize) -> Result<FakeBuf> {
        if let Some(link) = links.first() {
            link.fabric.inject(Stage::Alloc)?;
            #[cfg(test)]
            link.fabric
                .alloc_registrations
                .fetch_add(links.len(), Ordering::Relaxed);
        }
        FakeBuf::alloc(len, links.iter().map(|link| link.qpn).collect())
    }

    unsafe fn register<O: Send + 'static>(
        links: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<FakeBuf> {
        let Some(first) = links.first() else {
            return Err(Error::InvalidArgument("no link to register with".into()));
        };
        first.fabric.inject(Stage::Register)?;
        // SAFETY: the link caller transfers exclusive ownership through owner.
        unsafe {
            FakeBuf::register(
                base,
                len,
                owner,
                links.iter().map(|link| link.qpn).collect(),
            )
        }
    }

    fn split(buf: FakeBuf, mid: usize) -> (FakeBuf, FakeBuf) {
        FakeBuf::split(buf, mid)
    }

    fn unsplit(head: FakeBuf, tail: FakeBuf) -> Result<FakeBuf, (FakeBuf, FakeBuf)> {
        FakeBuf::unsplit(head, tail)
    }

    #[cfg(test)]
    fn assumed_frame_limits(&self) -> (bool, bool) {
        self.assumed_frame_limits
    }

    fn posted_frames(&self) -> (usize, usize) {
        self.fabric
            .frames
            .lock()
            .unwrap()
            .unwrap_or((MAX_POSTED_FRAMES, MAX_POSTED_FRAMES))
    }

    fn can_post(&self, buf: &FakeBuf) -> bool {
        buf.domain().contains(&self.qpn)
    }

    fn frozen_bytes(buf: &Self::Frozen) -> &[u8] {
        &buf[..]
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
        #[cfg(feature = "sim")]
        if let Some(port) = &mut self.simulation {
            port.peer = qpn;
        }
        let peer = self.fabric.endpoints.lock().unwrap().get(&qpn).cloned();
        self.peer = Some(peer.ok_or_else(|| Error::Protocol(format!("no qp {qpn}")))?);
        Ok(())
    }

    fn check(&self) -> Result<()> {
        #[cfg(test)]
        self.fabric.inject(Stage::Check)?;
        Ok(())
    }

    fn post_send(&mut self, buf: &Arc<FakeBuf>, tag: u64) -> Result<()> {
        self.fabric.inject(Stage::PostSend)?;
        self.registered(buf)?;
        let peer = self.peer()?;
        #[cfg(feature = "sim")]
        if let Some(port) = &self.simulation {
            return port.send(buf, tag);
        }
        let ordinal = self.posted;
        let matched = {
            let mut state = peer.lock();
            if state.dead || self.fabric.lose_send(&self.device) {
                true
            } else if let Some((into, recv_tag)) = state.recvs.pop_front() {
                let done = deliver(buf, into, recv_tag);
                state.cq.push_back(done);
                true
            } else {
                state.incoming.push_back(Incoming {
                    data: Arc::clone(buf),
                    ordinal,
                    tag,
                    from: Arc::clone(&self.ep),
                });
                false
            }
        };
        self.posted += 1;
        if matched {
            self.ep.lock().complete_send(ordinal, tag);
        }
        Ok(())
    }

    fn post_recv(&mut self, buf: FakeBuf, tag: u64) -> Result<()> {
        self.fabric.inject(Stage::PostRecv)?;
        self.registered(&buf)?;
        self.peer()?;
        #[cfg(feature = "sim")]
        if let Some(port) = &self.simulation {
            return port.receive(buf, tag);
        }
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
        if let Some(incoming) = matched {
            incoming.complete();
        }
        Ok(())
    }

    fn poll(
        &mut self,
        max: usize,
        mut on_completion: impl FnMut(u64, Option<(FakeBuf, usize)>),
    ) -> Result<usize> {
        #[cfg(feature = "sim")]
        let done = match &self.simulation {
            Some(port) => port.poll(max)?,
            None => self.completions(max),
        };
        #[cfg(not(feature = "sim"))]
        let done = self.completions(max);

        let n = done.len();
        for done in done {
            match done {
                Done::Send(tag) => on_completion(tag, None),
                Done::Recv(tag, buf, Some(len)) => {
                    on_completion(tag, Some((buf, len)));
                    #[cfg(test)]
                    if let Some(gate) = NEXT_RECV.take() {
                        gate.wait();
                    }
                }
                Done::Recv(tag, ..) => {
                    return Err(Error::Transfer(format!("receive {tag:#x}: length error")));
                }
            }
        }
        Ok(n)
    }
}

/// Zeroed heap memory to register in tests; counts its drops.
#[cfg(test)]
pub struct TestMemory {
    words: NonNull<[u64]>,
    drops: Arc<AtomicUsize>,
}

// SAFETY: plain heap memory.
#[cfg(test)]
unsafe impl Send for TestMemory {}

#[cfg(test)]
impl TestMemory {
    /// `len` zeroed bytes, counting their drop in `drops`.
    pub fn new(len: usize, drops: &Arc<AtomicUsize>) -> Self {
        Self {
            words: NonNull::from(Box::leak(vec![0_u64; len.div_ceil(8)].into_boxed_slice())),
            drops: Arc::clone(drops),
        }
    }

    /// The memory's start.
    pub fn base(&self) -> NonNull<u8> {
        self.words.cast()
    }
}

#[cfg(test)]
impl Drop for TestMemory {
    fn drop(&mut self) {
        // SAFETY: leaked from a box, freed once.
        drop(unsafe { Box::from_raw(self.words.as_ptr()) });
        self.drops.fetch_add(1, Ordering::AcqRel);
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

/// Rank one can emulate an older peer at the setup barrier.
#[cfg(any(test, feature = "sim"))]
pub(super) fn offers(size: usize, legacy: bool) -> Vec<impl AllGather> {
    use crate::side_channel::{ALL_CLASSES, FRAME_ONLY, STREAM_WINDOW};

    local_all_gathers(size)
        .into_iter()
        .enumerate()
        .map(|(rank, mut gather)| {
            move |src: &[u8], dst: &mut [u8]| {
                let src = if legacy
                    && rank == 1
                    && [ALL_CLASSES, FRAME_ONLY, STREAM_WINDOW]
                        .iter()
                        .any(|offer| src == offer)
                {
                    &[0; 4]
                } else {
                    src
                };
                gather.all_gather(src, dst)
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

    /// `len` bytes of memory registered with `links`.
    fn registered(links: &[&FakeLink], len: usize, drops: &Arc<AtomicUsize>) -> FakeBuf {
        let memory = TestMemory::new(len, drops);
        // SAFETY: the memory lives until its owner is dropped, and is only
        // reached through the buffer.
        unsafe { FakeLink::register(links, memory.base(), len, memory) }.unwrap()
    }

    #[test]
    fn registered_memory_splits_rejoins_and_is_freed_once_unused() {
        let fabric = Arc::new(Fabric::default());
        let (a, b) = connected(&fabric);
        let drops = Arc::new(AtomicUsize::new(0));
        let buf = registered(&[&a], 3 * FRAME_SIZE, &drops);
        assert!(a.can_post(&buf) && !b.can_post(&buf));
        let (head, tail) = FakeLink::split(buf, FRAME_SIZE);
        let (middle, last) = FakeLink::split(tail, FRAME_SIZE);
        // Only neighbours rejoin.
        let (head, last) = FakeLink::unsplit(head, last).unwrap_err();
        let head = FakeLink::unsplit(head, middle).unwrap();
        assert_eq!(head.len(), 2 * FRAME_SIZE);
        drop(head);
        assert_eq!(drops.load(Ordering::Acquire), 0, "a part is still alive");
        drop(last);
        assert_eq!(drops.load(Ordering::Acquire), 1);
    }

    #[test]
    fn receives_take_a_shorter_send_of_the_same_frames_and_report_its_length() {
        let fabric = Arc::new(Fabric::default());
        let (mut a, mut b) = connected(&fabric);
        let drops = Arc::new(AtomicUsize::new(0));
        let slot = registered(&[&b], 3 * FRAME_SIZE, &drops);
        b.post_recv(slot, 7).unwrap();
        let mut send = FakeLink::alloc(&[&a], 2 * FRAME_SIZE + 1).unwrap();
        send.fill(9);
        a.post_send(&FakeLink::freeze(send), 1).unwrap();
        let mut got = None;
        b.poll(4, |tag, buf| got = buf.map(|(buf, len)| (tag, buf, len)))
            .unwrap();
        let (tag, buf, len) = got.unwrap();
        assert_eq!((tag, len), (7, 2 * FRAME_SIZE + 1));
        assert!(buf[..len].iter().all(|&byte| byte == 9));
        // Fewer frames than the receive fails it, as on Thunderbolt.
        b.post_recv(buf, 8).unwrap();
        let short = FakeLink::alloc(&[&a], 2 * FRAME_SIZE).unwrap();
        a.post_send(&FakeLink::freeze(short), 2).unwrap();
        std::assert_matches!(b.poll(4, |_, _| {}), Err(Error::Transfer(_)));
    }

    /// A loss cannot overtake a queued send or consume the next posted slot.
    #[test]
    fn silent_loss_preserves_send_order_and_receive_slots() {
        let fabric = Arc::new(Fabric::default());
        let (mut a, mut b) = connected(&fabric);
        let buf = FakeLink::freeze(FakeLink::alloc(&[&a], 64).unwrap());
        fabric.drop_send("a", 2);
        a.post_send(&buf, 1).unwrap();
        a.post_send(&buf, 2).unwrap();
        assert_eq!(fabric.pending_drops(), 0);
        assert_eq!(sends_completed(&mut a), [] as [u64; 0]);

        b.post_recv(FakeLink::alloc(&[&b], 64).unwrap(), 7).unwrap();
        assert_eq!(sends_completed(&mut a), [1, 2]);
        b.post_recv(FakeLink::alloc(&[&b], 64).unwrap(), 8).unwrap();
        fabric.drop_send("a", 1);
        a.post_send(&buf, 3).unwrap();
        assert_eq!(sends_completed(&mut a), [3]);
        assert_eq!(b.poll(4, |tag, _| assert_eq!(tag, 7)).unwrap(), 1);
        a.post_send(&buf, 4).unwrap();
        assert_eq!(b.poll(4, |tag, _| assert_eq!(tag, 8)).unwrap(), 1);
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
