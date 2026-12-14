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

use core::ptr::NonNull;
use core::{fmt, slice};
#[cfg(test)]
use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::io;
use std::ops::{Deref, DerefMut};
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

/// Memory registered with some fake links: allocated (8-byte aligned) or
/// the caller's.
struct FakeMem {
    base: NonNull<u8>,
    links: Vec<u32>,
    backing: Backing,
}

enum Backing {
    /// Leaked from a `Box<[u64]>`.
    Words(NonNull<[u64]>),
    /// The caller's, released by dropping its owner.
    External(#[allow(dead_code, reason = "dropped for its effect")] Box<dyn Send>),
}

// SAFETY: the memory is only reached through `FakeBuf`s, which own
// disjoint ranges; the rest is immutable metadata.
unsafe impl Send for FakeMem {}
// SAFETY: as for `Send`.
unsafe impl Sync for FakeMem {}

impl Drop for FakeMem {
    fn drop(&mut self) {
        if let Backing::Words(words) = self.backing {
            // SAFETY: leaked from a box, freed once.
            drop(unsafe { Box::from_raw(words.as_ptr()) });
        }
    }
}

/// An exclusively owned range of fake registered memory.
pub struct FakeBuf {
    mem: Arc<FakeMem>,
    offset: usize,
    len: usize,
}

impl FakeBuf {
    fn as_ptr(&self) -> *mut u8 {
        // SAFETY: `offset` is within the memory (`split` checks).
        unsafe { self.mem.base.as_ptr().add(self.offset) }
    }
}

impl fmt::Debug for FakeBuf {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FakeBuf")
            .field("offset", &self.offset)
            .field("len", &self.len)
            .finish_non_exhaustive()
    }
}

impl Deref for FakeBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: in bounds, initialised, and owned exclusively by `self`.
        unsafe { slice::from_raw_parts(self.as_ptr(), self.len) }
    }
}

impl DerefMut for FakeBuf {
    fn deref_mut(&mut self) -> &mut [u8] {
        // SAFETY: as for `deref`, with `&mut self` making it unique.
        unsafe { slice::from_raw_parts_mut(self.as_ptr(), self.len) }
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
    fail: Mutex<Option<(Stage, Injected)>>,
    counts: Mutex<HashMap<Stage, usize>>,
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

    fn open(&mut self, _device: &str) -> Result<FakeLink> {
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
    qpn: u32,
    ep: Arc<Endpoint>,
    peer: Option<Arc<Endpoint>>,
    initialised: bool,
    fabric: Arc<Fabric>,
}

impl FakeLink {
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
            #[cfg(test)]
            link.fabric
                .alloc_registrations
                .fetch_add(links.len(), Ordering::Relaxed);
        }
        let words = NonNull::from(Box::leak(vec![0_u64; len.div_ceil(8)].into_boxed_slice()));
        Ok(FakeBuf {
            mem: Arc::new(FakeMem {
                base: words.cast(),
                links: links.iter().map(|link| link.qpn).collect(),
                backing: Backing::Words(words),
            }),
            offset: 0,
            len,
        })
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
        if len == 0 {
            return Err(Error::InvalidArgument("an empty registration".into()));
        }
        Ok(FakeBuf {
            mem: Arc::new(FakeMem {
                base,
                links: links.iter().map(|link| link.qpn).collect(),
                backing: Backing::External(Box::new(owner)),
            }),
            offset: 0,
            len,
        })
    }

    fn split(buf: FakeBuf, mid: usize) -> (FakeBuf, FakeBuf) {
        assert!(mid <= buf.len, "split at {mid} beyond {}", buf.len);
        let tail = FakeBuf {
            mem: Arc::clone(&buf.mem),
            offset: buf.offset + mid,
            len: buf.len - mid,
        };
        (FakeBuf { len: mid, ..buf }, tail)
    }

    fn unsplit(head: FakeBuf, tail: FakeBuf) -> Result<FakeBuf, (FakeBuf, FakeBuf)> {
        if Arc::ptr_eq(&head.mem, &tail.mem) && head.offset + head.len == tail.offset {
            Ok(FakeBuf {
                len: head.len + tail.len,
                ..head
            })
        } else {
            Err((head, tail))
        }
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
        buf.mem.links.contains(&self.qpn)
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
        #[cfg(test)]
        self.fabric.inject(Stage::Check)?;
        Ok(())
    }

    fn post_send(&mut self, buf: &Arc<FakeBuf>, tag: u64) -> Result<()> {
        self.fabric.inject(Stage::PostSend)?;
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
