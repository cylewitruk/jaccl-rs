//! The hardware facts behind `docs/registered-regions.md`, on raw verbs:
//! sends from, and receives into, caller-owned registered memory between
//! two hosts, with no staging copies. Each result is one JSON line.
//!
//! ```text
//! JACCL_RANK=0 JACCL_IBV_DEVICES=devices.json JACCL_COORDINATOR=10.0.0.1:12345 \
//!     cargo run --release --example region_bench
//! ```
//!
//! Run rank 1 on the other Mac with `JACCL_RANK=1` and the same device file,
//! e.g. `[[null, "rdma_en3"], ["rdma_en3", null]]` (the `MLX_*` names work
//! too).
//!
//! 1. A send into a receive of the same frame count, both ways; then, on a
//!    queue pair of its own, a 3-frame send into a 33-frame receive, which
//!    is expected to fail (TN3205: both need the same frame count).
//! 2. Four messages from different offsets land in four receives posted at
//!    other offsets, in posting order, both ways.
//! 3. Round trips (8 KiB request, 36 KiB reply; 64 B each way) from rank 0,
//!    into rings of pre-posted receives, busy-polling.

use std::alloc::{self, Layout};
use std::collections::VecDeque;
use std::error::Error;
use std::mem::ManuallyDrop;
use std::ptr::{self, NonNull};
use std::time::{Duration, Instant};
use std::{hint, mem, slice};

use jaccl_rs::wire::{self, CQ_ENTRIES, FRAME_SIZE, MAX_SEND_WR, PORT, PSN, SGID_INDEX};
use jaccl_rs::{Config, Destination, SideChannel, TcpAllGather};
use librdma_rs::sys::{
    IBV_SEND_SIGNALED, IBV_WC_RECV, IBV_WC_SUCCESS, IBV_WR_SEND, ibv_recv_wr, ibv_send_wr, ibv_sge,
    ibv_wc,
};
use librdma_rs::{
    AccessFlags, DeviceList, GlobalRoute, InitAttr, MemoryRegion, ProtectionDomain, RtrAttr,
    UnmanagedCompletionQueue, UnmanagedQueuePair,
};

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

/// Bytes per arena, and their alignment.
const ARENA: usize = 1 << 20;
const PAGE: usize = 16 << 10;
/// How long any one completion may take.
const TIMEOUT: Duration = Duration::from_secs(5);
/// Set in the `wr_id` of sends.
const SEND: u64 = 1 << 63;

/// A message: `len` bytes from `send_at` of the sender's arena, into a
/// receive of as many whole frames at `recv_at` of the receiver's.
struct Message {
    send_at: usize,
    len: usize,
    recv_at: usize,
}

const fn message(send_at: usize, len: usize, recv_at: usize) -> Message {
    Message {
        send_at,
        len,
        recv_at,
    }
}

/// Messages sent one way, then the other.
struct Case {
    step: u8,
    name: &'static str,
    messages: &'static [Message],
}

/// Step 1: three frames into three frames.
const EQUAL_FRAMES: Case = Case {
    step: 1,
    name: "equal_frames",
    messages: &[message(0, 3 * FRAME_SIZE, 0)],
};

/// Step 2: posted receive `i` sits in slot `[2, 0, 3, 1][i]`, so where a
/// message lands follows posting order, not addresses.
const IN_ORDER: Case = {
    const BASE: usize = 256 << 10;
    const SLOT: usize = 12 << 10;
    Case {
        step: 2,
        name: "in_order",
        messages: &[
            message(0, 12_288, BASE + 2 * SLOT),
            message(20_480, 4_096, BASE),
            message(40_000, 1_000, BASE + 3 * SLOT),
            message(98_304, 9_000, BASE + SLOT),
        ],
    }
};

/// Step 3: receive rings start here, with this many slots.
const RING_BASE: usize = 512 << 10;
const RING: usize = 8;
const WARMUP: usize = 100;
const ROUNDS: usize = 2_000;

/// Byte `i` of pattern `seed`.
fn pattern(seed: usize, i: usize) -> u8 {
    u8::try_from((i * 131 + seed * 17 + i / FRAME_SIZE) % 251).expect("below 251")
}

/// Zeroed, page-aligned heap memory; freed on drop.
struct Allocation {
    ptr: NonNull<u8>,
    layout: Layout,
}

// SAFETY: it owns plain heap memory, which any thread may free.
unsafe impl Send for Allocation {}

impl Drop for Allocation {
    fn drop(&mut self) {
        // SAFETY: allocated by `alloc_zeroed` with this layout; freed once.
        unsafe { alloc::dealloc(self.ptr.as_ptr(), self.layout) };
    }
}

/// Caller-owned memory, registered once: its base for filling and checking
/// bytes, and the region for posting.
struct Arena {
    base: NonNull<u8>,
    mr: MemoryRegion,
}

impl Arena {
    fn register(pd: &ProtectionDomain) -> Result<Self> {
        let layout = Layout::from_size_align(ARENA, PAGE)?;
        // SAFETY: `layout` has a non-zero size.
        let ptr = NonNull::new(unsafe { alloc::alloc_zeroed(layout) }).ok_or("out of memory")?;
        let owner = Allocation { ptr, layout };
        // SAFETY: the allocation is valid for reads and writes until `owner`
        // is dropped, which the region does only after deregistering it.
        let mr = unsafe {
            MemoryRegion::register_external(pd, ptr, ARENA, AccessFlags::LOCAL_WRITE, owner)?
        };
        Ok(Self { base: ptr, mr })
    }

    /// A scatter/gather entry for `len` bytes at `offset`.
    fn sge(&self, offset: usize, len: usize) -> Result<ibv_sge> {
        if offset + len > ARENA {
            return Err(format!("{len} bytes at {offset} overrun the arena").into());
        }
        Ok(ibv_sge {
            addr: self.mr.addr() + u64::try_from(offset)?,
            length: u32::try_from(len)?,
            lkey: self.mr.lkey(),
        })
    }

    /// Writes pattern `seed` to `len` bytes at `offset`.
    ///
    /// # Safety
    ///
    /// No posted request whose completion is unpolled covers the range.
    unsafe fn fill(&self, offset: usize, len: usize, seed: usize) {
        assert!(offset + len <= ARENA);
        // SAFETY: in bounds; the caller rules out the NIC, and nothing else
        // borrows the arena (`Arena` is neither `Send` nor `Sync`).
        let bytes = unsafe { slice::from_raw_parts_mut(self.base.as_ptr().add(offset), len) };
        for (i, byte) in bytes.iter_mut().enumerate() {
            *byte = pattern(seed, i);
        }
    }

    /// Whether `len` bytes at `offset` hold pattern `seed`, or zeros.
    ///
    /// # Safety
    ///
    /// As for [`fill`](Self::fill).
    unsafe fn holds(&self, offset: usize, len: usize, seed: Option<usize>) -> bool {
        assert!(offset + len <= ARENA);
        // SAFETY: as in `fill`.
        let bytes = unsafe { slice::from_raw_parts(self.base.as_ptr().add(offset), len) };
        let expected = |i| seed.map_or(0, |seed| pattern(seed, i));
        bytes
            .iter()
            .enumerate()
            .all(|(i, &byte)| byte == expected(i))
    }
}

/// One connection with a send and a receive arena registered on it. Fields
/// drop in order: the queue pair goes before the arenas.
struct Link {
    qp: ManuallyDrop<UnmanagedQueuePair>,
    cq: UnmanagedCompletionQueue,
    send: ManuallyDrop<Arena>,
    recv: ManuallyDrop<Arena>,
    /// Sends whose completions are unpolled.
    sends: u32,
    /// Polled, successful receive completions not yet taken.
    received: VecDeque<ibv_wc>,
}

impl Link {
    /// Opens `device` with JACCL's queue pair parameters, in INIT.
    fn open(device: &str) -> Result<Self> {
        let devices = DeviceList::new()?;
        let ctx = devices
            .find(device)
            .ok_or_else(|| format!("no RDMA device {device}"))?
            .open()?;
        let pd = ctx.alloc_pd()?;
        let cq = ctx.create_unmanaged_cq(CQ_ENTRIES)?;
        let mut qp = pd.create_unmanaged_qp(&cq, &cq, &wire::qp_config())?;
        qp.init(&InitAttr {
            port_num: PORT,
            ..InitAttr::default()
        })?;
        // Registered before either is wrapped: a failure frees both.
        let (send, recv) = (Arena::register(&pd)?, Arena::register(&pd)?);
        Ok(Self {
            send: ManuallyDrop::new(send),
            recv: ManuallyDrop::new(recv),
            qp: ManuallyDrop::new(qp),
            cq,
            sends: 0,
            received: VecDeque::new(),
        })
    }

    /// The port's LID, the queue pair number, PSN 7 and the first
    /// IPv4-mapped GID, as `RdmaLink` advertises.
    fn destination(&self) -> Result<Destination> {
        let ctx = self.qp.pd().context();
        let gid = ctx
            .query_gids(PORT)?
            .into_iter()
            .map(|(_, gid)| gid)
            .find(|gid| gid.to_ipv4_mapped().is_some())
            .ok_or("no IPv4-mapped GID: give the Thunderbolt interface an IPv4 address")?;
        Ok(Destination {
            local_id: i32::from(ctx.query_port(PORT)?.lid),
            queue_pair_number: i32::try_from(self.qp.qp_num())?,
            packet_sequence_number: i32::try_from(PSN)?,
            gid,
        })
    }

    /// RTR (routed by GID when the remote has one), then RTS.
    fn connect(&mut self, remote: &Destination) -> Result {
        let mut rtr = RtrAttr::new(
            u32::try_from(remote.queue_pair_number)?,
            u32::try_from(remote.packet_sequence_number)?,
        );
        rtr.port_num = PORT;
        rtr.dlid = u16::try_from(remote.local_id)?;
        if remote.is_global() {
            rtr.global = Some(GlobalRoute {
                dgid: remote.gid,
                sgid_index: SGID_INDEX,
                hop_limit: 1,
                flow_label: 0,
                traffic_class: 0,
            });
        }
        self.qp.ready_to_receive(&rtr)?;
        Ok(self.qp.ready_to_send(PSN)?)
    }

    /// Posts a signalled send of `len` bytes at `offset` of the send arena,
    /// once the send queue has room.
    fn post_send(&mut self, offset: usize, len: usize, id: usize) -> Result {
        self.wait_until(|link| link.sends < MAX_SEND_WR)?;
        let mut sge = self.send.sge(offset, len)?;
        let mut wr = ibv_send_wr {
            wr_id: SEND | u64::try_from(id)?,
            sg_list: &raw mut sge,
            num_sge: 1,
            opcode: IBV_WR_SEND,
            send_flags: IBV_SEND_SIGNALED,
            ..ibv_send_wr::default()
        };
        // SAFETY: the request and its entry outlive the call; the range is
        // registered with this queue pair's PD and outlives it (field
        // order, `close`); it is written only by `fill`, whose callers wait
        // for every send to complete first.
        unsafe { self.qp.post_send(&mut wr) }?;
        self.sends += 1;
        Ok(())
    }

    /// Posts a receive into `len` bytes at `offset` of the receive arena.
    fn post_recv(&mut self, offset: usize, len: usize, id: usize) -> Result {
        let mut sge = self.recv.sge(offset, len)?;
        let mut wr = ibv_recv_wr {
            wr_id: u64::try_from(id)?,
            next: ptr::null_mut(),
            sg_list: &raw mut sge,
            num_sge: 1,
        };
        // SAFETY: as for sends; the arena has local write access, and is
        // read only by `holds`, whose callers polled this receive first.
        unsafe { self.qp.post_recv(&mut wr) }?;
        Ok(())
    }

    /// Polls once: counts send completions, queues receive completions, and
    /// fails on any failed completion.
    fn poll(&mut self) -> Result {
        let mut wcs = [ibv_wc::default(); 8];
        let n = self.cq.poll(&mut wcs)?;
        for wc in &wcs[..n] {
            let is_send = wc.wr_id & SEND != 0;
            let kind = if is_send { "send" } else { "receive" };
            if wc.status != IBV_WC_SUCCESS {
                return Err(format!(
                    "{kind} {} failed: status {}, vendor_err {:#x}",
                    wc.wr_id & !SEND,
                    wc.status,
                    wc.vendor_err
                )
                .into());
            }
            if is_send {
                self.sends -= 1;
            } else if wc.opcode & IBV_WC_RECV == 0 {
                return Err(format!("receive {} has opcode {}", wc.wr_id, wc.opcode).into());
            } else {
                self.received.push_back(*wc);
            }
        }
        Ok(())
    }

    /// Busy-polls until `done` holds, for at most [`TIMEOUT`].
    fn wait_until(&mut self, done: impl Fn(&Self) -> bool) -> Result {
        let deadline = Instant::now() + TIMEOUT;
        let mut spins = 0_u32;
        while !done(self) {
            self.poll()?;
            spins = spins.wrapping_add(1);
            if spins.is_multiple_of(1024) && Instant::now() > deadline {
                return Err("timed out waiting for a completion".into());
            }
            hint::spin_loop();
        }
        Ok(())
    }

    /// The next successful receive completion.
    fn recv(&mut self) -> Result<ibv_wc> {
        self.wait_until(|link| !link.received.is_empty())?;
        self.received
            .pop_front()
            .ok_or_else(|| "no receive completion".into())
    }

    /// Waits for every send to complete.
    fn flush_sends(&mut self) -> Result {
        self.wait_until(|link| link.sends == 0)
    }

    /// The next completion, failed or not, or `None` after [`TIMEOUT`].
    /// Skips the bookkeeping: only for a link about to be closed.
    fn next_completion(&mut self) -> Result<Option<ibv_wc>> {
        let deadline = Instant::now() + TIMEOUT;
        let mut wc = [ibv_wc::default()];
        while Instant::now() < deadline {
            if self.cq.poll(&mut wc)? == 1 {
                return Ok(Some(wc[0]));
            }
            hint::spin_loop();
        }
        Ok(None)
    }
}

impl Drop for Link {
    /// Destroys the queue pair, then frees the arenas; leaks them if that
    /// fails, since the NIC may still use them. Runs on every exit, errors
    /// and unwinding included.
    fn drop(&mut self) {
        // SAFETY: taken once, here; never used again.
        let qp = unsafe { ManuallyDrop::take(&mut self.qp) };
        if let Err((error, qp)) = qp.try_destroy() {
            eprintln!("leaking a queue pair and its arenas: {error}");
            mem::forget(qp);
            return;
        }
        // SAFETY: dropped once, after the queue pair that could use them.
        unsafe {
            ManuallyDrop::drop(&mut self.send);
            ManuallyDrop::drop(&mut self.recv);
        }
    }
}

/// Runs `case` from `sender`: the receiver posts every receive, the sender
/// sends every message, and the receiver checks order, lengths and bytes,
/// and prints the result.
fn transfer(
    link: &mut Link,
    sc: &mut SideChannel,
    rank: usize,
    case: &Case,
    sender: usize,
) -> Result {
    let seed = |i: usize| (usize::from(case.step) * 2 + sender) * 8 + i;
    if rank == sender {
        sc.barrier()?;
        for (i, msg) in case.messages.iter().enumerate() {
            // SAFETY: every earlier send has completed (`flush_sends`).
            unsafe { link.send.fill(msg.send_at, msg.len, seed(i)) };
        }
        for (i, msg) in case.messages.iter().enumerate() {
            link.post_send(msg.send_at, msg.len, i)?;
        }
        return link.flush_sends();
    }
    for (i, msg) in case.messages.iter().enumerate() {
        link.post_recv(msg.recv_at, msg.len.next_multiple_of(FRAME_SIZE), i)?;
    }
    sc.barrier()?;
    let (mut pass, mut lines) = (true, Vec::new());
    for (i, msg) in case.messages.iter().enumerate() {
        let wc = link.recv()?;
        let in_order = wc.wr_id == u64::try_from(i)?;
        let byte_len = usize::try_from(wc.byte_len)?;
        let slot = msg.len.next_multiple_of(FRAME_SIZE);
        let (bytes_ok, tail_ok) = if in_order {
            // SAFETY: in order, receive `i` (this range) has completed, and
            // no later receive covers it.
            unsafe {
                (
                    link.recv.holds(msg.recv_at, msg.len, Some(seed(i))),
                    link.recv.holds(msg.recv_at + msg.len, slot - msg.len, None),
                )
            }
        } else {
            (false, false)
        };
        pass &= in_order && byte_len == msg.len && bytes_ok && tail_ok;
        lines.push(format!(
            r#"{{"posted":{i},"wr_id":{},"recv_at":{},"recv_len":{slot},"sent":{},"byte_len":{byte_len},"bytes_ok":{bytes_ok},"tail_untouched":{tail_ok}}}"#,
            wc.wr_id, msg.recv_at, msg.len
        ));
    }
    println!(
        r#"{{"step":{},"case":"{}","sender":{},"pass":{pass},"messages":[{}]}}"#,
        case.step,
        case.name,
        sender,
        lines.join(",")
    );
    if pass {
        Ok(())
    } else {
        Err(format!("step {} {}: mismatch", case.step, case.name).into())
    }
}

/// Step 1's negative case, on a queue pair of its own (a failure may leave
/// it in an error state): rank 0 sends 3 frames into rank 1's 33-frame
/// receive. Returns whether the receive failed, as TN3205 implies it must
/// (always `true` on rank 0). Closes `probe`.
fn shorter(mut probe: Link, sc: &mut SideChannel, rank: usize) -> Result<bool> {
    const SENT: usize = 3 * FRAME_SIZE;
    const POSTED: usize = 33 * FRAME_SIZE;
    let wc = if rank == 0 {
        sc.barrier()?;
        // SAFETY: nothing has been posted on this link.
        unsafe { probe.send.fill(0, SENT, 1) };
        probe.post_send(0, SENT, 0)?;
        probe.next_completion()?
    } else {
        probe.post_recv(0, POSTED, 0)?;
        sc.barrier()?;
        probe.next_completion()?
    };
    let outcome = match wc {
        None => "no_completion",
        Some(wc) if wc.status == IBV_WC_SUCCESS => "accepted",
        Some(_) => "failed",
    };
    let field =
        |get: fn(&ibv_wc) -> u32| wc.map_or_else(|| "null".into(), |wc| get(&wc).to_string());
    // SAFETY: only read once the receive into this range has completed.
    let bytes_ok =
        rank == 1 && outcome == "accepted" && unsafe { probe.recv.holds(0, SENT, Some(1)) };
    println!(
        r#"{{"step":1,"case":"shorter","role":"{}","sent":{SENT},"recv_len":{POSTED},"expected":"failed","outcome":"{outcome}","status":{},"vendor_err":{},"byte_len":{},"bytes_ok":{bytes_ok}}}"#,
        if rank == 0 { "sender" } else { "receiver" },
        field(|wc| wc.status),
        field(|wc| wc.vendor_err),
        field(|wc| wc.byte_len),
    );
    drop(probe);
    Ok(rank == 0 || outcome == "failed")
}

/// Step 3: `ROUNDS` timed round trips after `WARMUP`, rank 0 sending
/// `request` bytes and rank 1 replying with `reply`, each into a ring of
/// receives of whole frames. Each side posts exactly as many receives as
/// it takes, so none is left posted.
fn latency(
    link: &mut Link,
    sc: &mut SideChannel,
    rank: usize,
    request: usize,
    reply: usize,
) -> Result {
    let (send_len, recv_len) = if rank == 0 {
        (request, reply)
    } else {
        (reply, request)
    };
    let slot = recv_len.next_multiple_of(FRAME_SIZE);
    let total = WARMUP + ROUNDS;
    let post =
        |link: &mut Link, n: usize| link.post_recv(RING_BASE + (n % RING) * slot, slot, n % RING);
    // SAFETY: every earlier send has completed (`flush_sends`).
    unsafe { link.send.fill(0, send_len, 3) };
    let mut posted = 0;
    while posted < RING.min(total) {
        post(link, posted)?;
        posted += 1;
    }
    sc.barrier()?;
    let mut times = Vec::with_capacity(ROUNDS);
    for n in 0..total {
        let start = Instant::now();
        if rank == 0 {
            link.post_send(0, send_len, n)?;
        }
        let wc = link.recv()?;
        if rank == 0 {
            if n >= WARMUP {
                times.push(start.elapsed());
            }
        } else {
            link.post_send(0, send_len, n)?;
        }
        if wc.wr_id != u64::try_from(n % RING)? || usize::try_from(wc.byte_len)? != recv_len {
            return Err(format!(
                "step 3: message {n} landed in slot {} with {} bytes, expected slot {} with {recv_len}",
                wc.wr_id,
                wc.byte_len,
                n % RING
            )
            .into());
        }
        if posted < total {
            post(link, posted)?;
            posted += 1;
        }
    }
    link.flush_sends()?;
    if rank == 0 {
        times.sort_unstable();
        let us = |per_mille: usize| times[(times.len() - 1) * per_mille / 1000].as_secs_f64() * 1e6;
        println!(
            r#"{{"step":3,"request":{request},"reply":{reply},"rounds":{ROUNDS},"median_us":{:.2},"p90_us":{:.2},"p99_us":{:.2},"min_us":{:.2}}}"#,
            us(500),
            us(900),
            us(990),
            us(0)
        );
    }
    Ok(())
}

fn run(link: &mut Link, probe: Link, sc: &mut SideChannel, rank: usize) -> Result {
    for sender in [0, 1] {
        transfer(link, sc, rank, &EQUAL_FRAMES, sender)?;
    }
    let rejected = shorter(probe, sc, rank)?;
    for sender in [0, 1] {
        transfer(link, sc, rank, &IN_ORDER, sender)?;
    }
    latency(link, sc, rank, 8 << 10, 36 << 10)?;
    latency(link, sc, rank, 64, 64)?;
    if rejected {
        Ok(())
    } else {
        Err("step 1: a send shorter than its receive did not fail".into())
    }
}

fn main() -> Result {
    let config = Config::from_env()?;
    if config.size() != 2 {
        return Err("region_bench needs exactly two ranks".into());
    }
    let rank = config.rank();
    let peer = 1 - rank;
    let device = config
        .device(rank, peer)
        .ok_or("no device between the two ranks")?;
    let coordinator = config.coordinator().ok_or("set JACCL_COORDINATOR")?;
    let mut sc = SideChannel::new(2, TcpAllGather::connect(rank, 2, coordinator)?);
    let mut link = Link::open(device)?;
    let mut probe = Link::open(device)?;
    let cap = link.qp.capabilities()?;
    println!(
        r#"{{"rank":{rank},"granted":{{"max_send_wr":{},"max_recv_wr":{},"max_send_sge":{},"max_recv_sge":{}}}}}"#,
        cap.max_send_wr, cap.max_recv_wr, cap.max_send_sge, cap.max_recv_sge
    );
    let remote = sc.all_gather_destinations(&[link.destination()?, probe.destination()?])?;
    let Some([to_link, to_probe]) = remote.get(peer).map(Vec::as_slice) else {
        return Err("the peer sent the wrong number of destinations".into());
    };
    link.connect(to_link)?;
    probe.connect(to_probe)?;
    run(&mut link, probe, &mut sc, rank)
}
