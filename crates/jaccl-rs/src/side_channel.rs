//! The side channel ranks use to exchange queue pair addresses during
//! setup, JACCL's TCP implementation of it, and jaccl-rs's abort channel
//! over the same connections.

use std::io::{self, Read as _, Write as _};
use std::net::{
    Ipv4Addr, Shutdown, SocketAddr, SocketAddrV4, TcpListener, TcpStream, ToSocketAddrs as _,
};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError, TryLockError, Weak};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::cancel::Failure;
use crate::error::{Error, Result};
use crate::wire::Destination;

/// An all-gather across ranks: rank `r`'s `src` lands at
/// `dst[r * src.len()..]` on every rank. Every rank passes the same length.
///
/// JACCL's `AllGatherFn`. Implemented for closures, and by [`TcpAllGather`].
pub trait AllGather: Send {
    /// Gathers `src` from every rank into `dst`, which holds
    /// `size * src.len()` bytes.
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()>;
}

impl<F: FnMut(&[u8], &mut [u8]) -> io::Result<()> + Send> AllGather for F {
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()> {
        self(src, dst)
    }
}

/// JACCL's TCP all-gather (`TCPAllGather`): rank 0 listens at the
/// coordinator address, every other rank connects and sends its rank as a
/// little-endian `i32`. Rank 0 then collects each rank's bytes in rank
/// order and sends the concatenation back to all.
///
/// With a [deadline](Self::set_deadline), connecting, accepting and every
/// read and write fail with [`io::ErrorKind::TimedOut`] once it passes.
#[derive(Debug)]
pub struct TcpAllGather {
    rank: usize,
    /// Rank 0: one stream per rank `1..size`, in order. Others: rank 0.
    streams: Vec<TcpStream>,
    deadline: Option<Instant>,
}

/// Connection attempts before giving up without a deadline, as in JACCL.
const CONNECT_ATTEMPTS: u32 = 4;
/// First delay between attempts; doubled after each.
const CONNECT_WAIT: Duration = Duration::from_millis(1000);
/// Interval between accept attempts while a deadline is set.
const ACCEPT_POLL: Duration = Duration::from_millis(1);
/// Longest pause between connection attempts while a deadline is set: the
/// deadline bounds setup, so there is no need for JACCL's long back-off.
const CONNECT_RETRY: Duration = Duration::from_millis(50);

/// Time left before `deadline`: `None` without one, an error once passed.
fn remaining(deadline: Option<Instant>) -> io::Result<Option<Duration>> {
    let Some(deadline) = deadline else {
        return Ok(None);
    };
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the setup deadline passed",
        ));
    }
    Ok(Some(left))
}

/// Reports a socket timeout (`WouldBlock` on macOS) as `TimedOut`.
fn timed_out(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        io::Error::new(io::ErrorKind::TimedOut, "the setup deadline passed")
    } else {
        error
    }
}

impl TcpAllGather {
    /// Connects rank `rank` of `size` through the coordinator at
    /// `coordinator` (`ip:port`), which rank 0 listens on.
    pub fn connect(rank: usize, size: usize, coordinator: &str) -> Result<Self> {
        Self::connect_until(rank, size, coordinator, None)
    }

    /// As [`connect`](Self::connect), with a deadline (see the type docs).
    /// With one, connection attempts continue until it passes.
    pub fn connect_until(
        rank: usize,
        size: usize,
        coordinator: &str,
        deadline: Option<Instant>,
    ) -> Result<Self> {
        let addr = parse_address(coordinator)?;
        if rank == 0 {
            return Self::serve_until(&TcpListener::bind(addr)?, size, deadline);
        }
        let mut wait = CONNECT_WAIT;
        let mut attempt = 0;
        let stream = loop {
            let connected = match remaining(deadline)? {
                Some(left) => TcpStream::connect_timeout(&addr, left),
                None => TcpStream::connect(addr),
            };
            match connected {
                Ok(stream) => break stream,
                Err(error) if deadline.is_none() && attempt + 1 >= CONNECT_ATTEMPTS => {
                    return Err(error.into());
                }
                Err(_) => {
                    let pause = remaining(deadline)?.map_or(wait, |left| left.min(CONNECT_RETRY));
                    thread::sleep(pause);
                    // JACCL's back-off; with a deadline the retries are
                    // short and unbounded, so it must not overflow.
                    wait = wait.saturating_mul(2);
                    attempt += 1;
                }
            }
        };
        stream.set_nodelay(true)?;
        let mut channel = Self {
            rank,
            streams: Vec::new(),
            deadline,
        };
        channel.write_fully(&stream, &rank_bytes(rank)?)?;
        channel.streams.push(stream);
        Ok(channel)
    }

    /// Rank 0: accepts the other `size - 1` ranks on `listener`.
    pub fn serve(listener: &TcpListener, size: usize) -> Result<Self> {
        Self::serve_until(listener, size, None)
    }

    /// As [`serve`](Self::serve), with a deadline (see the type docs).
    pub fn serve_until(
        listener: &TcpListener,
        size: usize,
        deadline: Option<Instant>,
    ) -> Result<Self> {
        let mut channel = Self {
            rank: 0,
            streams: Vec::new(),
            deadline,
        };
        listener.set_nonblocking(deadline.is_some())?;
        let mut slots: Vec<Option<TcpStream>> = (1..size).map(|_| None).collect();
        for _ in 1..size {
            let stream = loop {
                match listener.accept() {
                    Ok((stream, _)) => break stream,
                    Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                        remaining(deadline)?;
                        thread::sleep(ACCEPT_POLL);
                    }
                    Err(error) => return Err(error.into()),
                }
            };
            stream.set_nonblocking(false)?;
            stream.set_nodelay(true)?;
            let mut rank = [0; 4];
            channel.read_fully(&stream, &mut rank)?;
            let rank = i32::from_le_bytes(rank);
            let slot = usize::try_from(rank)
                .ok()
                .and_then(|rank| slots.get_mut(rank.checked_sub(1)?))
                .filter(|slot| slot.is_none())
                .ok_or_else(|| Error::Protocol(format!("unexpected or repeated rank {rank}")))?;
            *slot = Some(stream);
        }
        channel.streams = slots.into_iter().flatten().collect();
        Ok(channel)
    }

    /// Sets (or with `None` clears) the deadline for later all-gathers.
    pub fn set_deadline(&mut self, deadline: Option<Instant>) -> io::Result<()> {
        self.deadline = deadline;
        if deadline.is_none() {
            for stream in &self.streams {
                stream.set_read_timeout(None)?;
                stream.set_write_timeout(None)?;
            }
        }
        Ok(())
    }

    /// Bounds `stream`'s next reads and writes by the deadline.
    fn arm(&self, stream: &TcpStream) -> io::Result<()> {
        if self.deadline.is_some() {
            let left = remaining(self.deadline)?;
            stream.set_read_timeout(left)?;
            stream.set_write_timeout(left)?;
        }
        Ok(())
    }

    fn read_from(&self, index: usize, dst: &mut [u8]) -> io::Result<()> {
        self.read_fully(&self.streams[index], dst)
    }

    fn write_to(&self, index: usize, src: &[u8]) -> io::Result<()> {
        self.write_fully(&self.streams[index], src)
    }

    /// Fills `dst` from `stream`, re-arming the deadline before each read
    /// so a message arriving in pieces can't outlast it.
    fn read_fully(&self, mut stream: &TcpStream, mut dst: &mut [u8]) -> io::Result<()> {
        while !dst.is_empty() {
            self.arm(stream)?;
            match stream.read(dst) {
                Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
                Ok(n) => dst = &mut dst[n..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(timed_out(error)),
            }
        }
        Ok(())
    }

    /// Writes all of `src` to `stream`, re-arming the deadline before each
    /// write.
    fn write_fully(&self, mut stream: &TcpStream, mut src: &[u8]) -> io::Result<()> {
        while !src.is_empty() {
            self.arm(stream)?;
            match stream.write(src) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => src = &src[n..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(timed_out(error)),
            }
        }
        Ok(())
    }
}

impl AllGather for TcpAllGather {
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()> {
        let n = src.len();
        if self.rank == 0 {
            dst[..n].copy_from_slice(src);
            for (index, chunk) in dst[n..].chunks_exact_mut(n.max(1)).enumerate() {
                if index == self.streams.len() {
                    break;
                }
                self.read_from(index, &mut chunk[..n])?;
            }
            for index in 0..self.streams.len() {
                self.write_to(index, dst)?;
            }
        } else {
            self.write_to(0, src)?;
            self.read_from(0, dst)?;
        }
        Ok(())
    }
}

fn rank_bytes(rank: usize) -> Result<[u8; 4]> {
    i32::try_from(rank)
        .map(i32::to_le_bytes)
        .map_err(|_| Error::InvalidArgument(format!("rank {rank} out of range")))
}

/// Parses `ip:port` (split at the first colon, as JACCL does) to an IPv4
/// socket address.
fn parse_address(ip_port: &str) -> Result<SocketAddr> {
    let invalid = || Error::Config(format!("can't parse address {ip_port}"));
    let (ip, port) = ip_port.split_once(':').ok_or_else(invalid)?;
    let port: u16 = port.parse().map_err(|_| invalid())?;
    if let Ok(ip) = ip.parse::<Ipv4Addr>() {
        return Ok(SocketAddrV4::new(ip, port).into());
    }
    (ip, port)
        .to_socket_addrs()
        .map_err(|_| invalid())?
        .find(SocketAddr::is_ipv4)
        .ok_or_else(invalid)
}

/// Typed collectives over an [`AllGather`], encoded as JACCL's
/// `SideChannel` does.
pub struct SideChannel {
    size: usize,
    inner: Box<dyn AllGather>,
}

impl SideChannel {
    /// Wraps `all_gather` for a group of `size` ranks.
    pub fn new(size: usize, all_gather: impl AllGather + 'static) -> Self {
        Self {
            size,
            inner: Box::new(all_gather),
        }
    }

    /// Gathers one `i32` per rank.
    pub fn all_gather_i32(&mut self, value: i32) -> Result<Vec<i32>> {
        let mut out = vec![0; 4 * self.size];
        self.inner.all_gather(&value.to_le_bytes(), &mut out)?;
        Ok(out
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(i32::from_le_bytes)
            .collect())
    }

    /// Gathers a list of destinations per rank: first every list's length,
    /// then the lists, each padded with zeros to the longest. Every rank
    /// derives its list from the same configuration, so a length other than
    /// `local`'s is a protocol error, reported before anything is allocated.
    pub fn all_gather_destinations(
        &mut self,
        local: &[Destination],
    ) -> Result<Vec<Vec<Destination>>> {
        let len = i32::try_from(local.len())
            .map_err(|_| Error::InvalidArgument("too many destinations".into()))?;
        let lengths = self
            .all_gather_i32(len)?
            .into_iter()
            .map(|len| {
                usize::try_from(len).map_err(|_| Error::Protocol(format!("negative length {len}")))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some((rank, len)) = lengths
            .iter()
            .enumerate()
            .find(|&(_, &len)| len != local.len())
        {
            return Err(Error::Protocol(format!(
                "rank {rank} sent {len} destinations, expected {}",
                local.len()
            )));
        }
        let stride = local.len() * Destination::SIZE;
        let mut src = vec![0; stride];
        for (chunk, dst) in src
            .as_chunks_mut::<{ Destination::SIZE }>()
            .0
            .iter_mut()
            .zip(local)
        {
            *chunk = dst.encode();
        }
        let mut out = vec![0; stride * self.size];
        self.inner.all_gather(&src, &mut out)?;
        Ok(lengths
            .iter()
            .enumerate()
            .map(|(rank, &len)| {
                out[rank * stride..][..len * Destination::SIZE]
                    .as_chunks::<{ Destination::SIZE }>()
                    .0
                    .iter()
                    .map(Destination::decode)
                    .collect()
            })
            .collect())
    }

    /// Waits for every rank: two all-gathers of a zero `i32`, as JACCL does.
    pub fn barrier(&mut self) -> Result<()> {
        self.all_gather_i32(0)?;
        self.all_gather_i32(0)?;
        Ok(())
    }
}

/// Handshake sent by every rank before the abort channel starts.
const ABORT_HELLO: [u8; 8] = *b"jrsabrt\x01";
/// Frame: an abort, followed by a little-endian `u16` length and a reason.
const ABORT_FRAME: u8 = 1;
/// Frame: the sender closed its group normally.
const CLOSE_FRAME: u8 = 2;
/// Frame: a credit grant, two little-endian `u64` cumulative totals.
const CREDIT_FRAME: u8 = 3;
/// Frame (channels): the sender is short of credit at the posted total
/// that follows, a little-endian `u64`.
const NUDGE_FRAME: u8 = 4;
/// Frame (channels): the sender started closing and will send no more than
/// the segment total that follows, a little-endian `u64`.
const DRAIN_FRAME: u8 = 5;
/// Frame (channels): the sender received every segment the peer's drain
/// announced.
const DONE_FRAME: u8 = 6;
/// Longest reason sent in an abort frame.
const MAX_REASON: usize = 1024;
/// Bound on every write to the control connection after setup (credit,
/// abort and close frames), so a peer that stopped reading can't hang a
/// sender or a teardown. Reads stay unbounded: watchers wait for frames.
const CONTROL_WRITE_TIMEOUT: Duration = Duration::from_secs(1);

/// The setup connections, cloned before setup for the abort channel.
pub struct AbortStreams {
    rank: usize,
    size: usize,
    streams: Vec<TcpStream>,
}

impl AbortStreams {
    /// Clones `tcp`'s connections, for a group of `size` ranks.
    pub fn clone_from(tcp: &TcpAllGather, size: usize) -> io::Result<Self> {
        Ok(Self {
            rank: tcp.rank,
            size,
            streams: tcp
                .streams
                .iter()
                .map(TcpStream::try_clone)
                .collect::<io::Result<_>>()?,
        })
    }

    /// Clears the setup deadline's socket timeouts, for when no abort
    /// channel starts.
    pub fn release(self) -> io::Result<()> {
        TcpAllGather {
            rank: self.rank,
            streams: self.streams,
            deadline: None,
        }
        .set_deadline(None)
    }
}

/// What a channel's owner hears from its peers besides aborts.
#[derive(Default)]
pub struct ControlHooks {
    /// A peer granted credit: its cumulative `(posted, inbox)` totals.
    pub credit: Option<Box<dyn Fn(u64, u64) + Send + Sync>>,
    /// A peer closed normally.
    pub close: Option<Box<dyn Fn() + Send + Sync>>,
    /// A peer is short of credit at this posted total.
    pub nudge: Option<Box<dyn Fn(u64) + Send + Sync>>,
    /// A peer started closing, having sent this many segments in total.
    pub drain: Option<Box<dyn Fn(u64) + Send + Sync>>,
    /// A peer received everything this rank's drain announced.
    pub done: Option<Box<dyn Fn() + Send + Sync>>,
}

/// The connections an abort channel writes to.
struct Peers {
    streams: Vec<TcpStream>,
    closing: AtomicBool,
    /// Serializes frames, so a credit frame never interleaves with another.
    writer: Mutex<()>,
}

impl Peers {
    /// Sends `kind` followed by `words` to every peer.
    fn frame(&self, kind: u8, words: &[u64]) -> io::Result<()> {
        let _writer = self.writer.lock().unwrap_or_else(PoisonError::into_inner);
        if self.closing.load(Ordering::Acquire) {
            return Err(io::ErrorKind::NotConnected.into());
        }
        let mut frame = vec![kind];
        for word in words {
            frame.extend_from_slice(&word.to_le_bytes());
        }
        for mut stream in &self.streams {
            stream.write_all(&frame)?;
        }
        Ok(())
    }

    /// Sends `reason` to every peer and closes the connections.
    fn abort(&self, reason: &str) {
        if self.closing.swap(true, Ordering::AcqRel) {
            return;
        }
        let reason = truncate(reason, MAX_REASON);
        let len = u16::try_from(reason.len()).unwrap_or(u16::MAX);
        let mut frame = vec![ABORT_FRAME];
        frame.extend_from_slice(&len.to_le_bytes());
        frame.extend_from_slice(reason.as_bytes());
        self.send_and_close(&frame);
    }

    /// Tells every peer this rank closed normally and closes the
    /// connections.
    fn close(&self) {
        if !self.closing.swap(true, Ordering::AcqRel) {
            self.send_and_close(&[CLOSE_FRAME]);
        }
    }

    /// Sends `frame` to every peer (best effort: a peer may be gone) and
    /// shuts the connections down. If a credit write holds the writer (its
    /// peer may have stopped reading), the frame is skipped rather than
    /// waited for: shutting down ends that write too, and the peer reads
    /// the lost connection as an abort.
    fn send_and_close(&self, frame: &[u8]) {
        let writer = match self.writer.try_lock() {
            Ok(writer) => Some(writer),
            Err(TryLockError::Poisoned(poisoned)) => Some(poisoned.into_inner()),
            Err(TryLockError::WouldBlock) => None,
        };
        for mut stream in &self.streams {
            if writer.is_some() {
                let _ = stream.write_all(frame);
            }
            let _ = stream.shutdown(Shutdown::Both);
        }
    }
}

/// The longest prefix of `text` of at most `max` bytes, on a character
/// boundary.
fn truncate(text: &str, max: usize) -> &str {
    let mut end = text.len().min(max);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    &text[..end]
}

/// jaccl-rs's abort channel: the setup TCP connections stay open after
/// setup, and a fault on any rank (an abort, a timeout, a failed transfer,
/// or its process exiting) aborts every rank. Rank 0 relays between the
/// others. Dropping the channel closes it, aborting the peers only if this
/// rank's group faulted.
pub struct AbortChannel {
    peers: Arc<Peers>,
    failure: Arc<Failure>,
    watchers: Vec<JoinHandle<()>>,
}

impl AbortChannel {
    /// Handshakes with every rank over `streams` (bounded by `deadline`),
    /// then watches them: a peer's abort, or a connection lost before the
    /// peer closed normally, aborts `failure`, and a fault recorded in
    /// `failure` is sent to every peer. Credit grants and normal closes go
    /// to `hooks`.
    pub fn start(
        streams: AbortStreams,
        deadline: Option<Instant>,
        failure: &Arc<Failure>,
        hooks: ControlHooks,
    ) -> Result<Self> {
        let rank = streams.rank;
        let mut tcp = TcpAllGather {
            rank,
            streams: streams.streams,
            deadline,
        };
        let mut all = vec![0; ABORT_HELLO.len() * streams.size];
        tcp.all_gather(&ABORT_HELLO, &mut all)?;
        remaining(deadline)?;
        if all
            .as_chunks::<8>()
            .0
            .iter()
            .any(|hello| *hello != ABORT_HELLO)
        {
            return Err(Error::Protocol(
                "every rank must enable the abort channel".into(),
            ));
        }
        tcp.set_deadline(None)?;
        for stream in &tcp.streams {
            stream.set_write_timeout(Some(CONTROL_WRITE_TIMEOUT))?;
        }
        let mut channel = Self {
            peers: Arc::new(Peers {
                streams: tcp.streams,
                closing: AtomicBool::new(false),
                writer: Mutex::new(()),
            }),
            failure: Arc::clone(failure),
            watchers: Vec::new(),
        };
        if let Err(error) = channel.spawn_watchers(rank, &Arc::new(hooks)) {
            // Peers that finished the handshake must not wait on this rank;
            // dropping the channel then joins the watchers already started.
            channel.peers.abort("its abort channel failed to start");
            return Err(error.into());
        }
        // Weak: an abort handle outliving the group must not keep its
        // connections open.
        let peers = Arc::downgrade(&channel.peers);
        // The fault is latched at once; telling the peers writes to their
        // sockets, which can take up to the write timeout, so it runs on its
        // own thread rather than under whatever lock the faulting caller
        // holds. Dropping the channel also aborts, idempotently.
        failure.on_fault(Box::new(move |reason| {
            let Some(peers) = Weak::upgrade(&peers) else {
                return;
            };
            let reason = reason.to_owned();
            let notifier = thread::Builder::new().name("jaccl-rs-abort".into());
            let notify = Arc::clone(&peers);
            if notifier.spawn(move || notify.abort(&reason)).is_err() {
                peers.abort("could not start the abort thread");
            }
        }));
        Ok(channel)
    }

    /// Sends a credit grant (cumulative totals) to the peers.
    pub fn send_credit(&self, posted: u64, inbox: u64) -> io::Result<()> {
        self.peers.frame(CREDIT_FRAME, &[posted, inbox])
    }

    /// Tells the peers this rank is short of credit at `posted`.
    pub fn send_nudge(&self, posted: u64) -> io::Result<()> {
        self.peers.frame(NUDGE_FRAME, &[posted])
    }

    /// Tells the peers this rank closes, having sent `segments` in total.
    pub fn send_drain(&self, segments: u64) -> io::Result<()> {
        self.peers.frame(DRAIN_FRAME, &[segments])
    }

    /// Tells the peers this rank received everything their drain announced.
    pub fn send_done(&self) -> io::Result<()> {
        self.peers.frame(DONE_FRAME, &[])
    }

    fn spawn_watchers(&mut self, rank: usize, hooks: &Arc<ControlHooks>) -> io::Result<()> {
        for (index, stream) in self.peers.streams.iter().enumerate() {
            let peer = if rank == 0 { index + 1 } else { 0 };
            let (stream, peers, failure, hooks) = (
                stream.try_clone()?,
                Arc::clone(&self.peers),
                Arc::clone(&self.failure),
                Arc::clone(hooks),
            );
            let watcher = thread::Builder::new()
                .name(format!("jaccl-rs-abort-{peer}"))
                .spawn(move || watch(stream, peer, &peers, &failure, &hooks))?;
            self.watchers.push(watcher);
        }
        Ok(())
    }
}

impl Drop for AbortChannel {
    fn drop(&mut self) {
        // After a fault, the peers must hear an abort even if the notifier
        // has not run yet; otherwise a close would end their watch quietly.
        match self.failure.reason() {
            Some(reason) => self.peers.abort(reason),
            None => self.peers.close(),
        }
        for watcher in self.watchers.drain(..) {
            let _ = watcher.join();
        }
    }
}

/// Reads `peer`'s frames until it closes or aborts.
fn watch(
    mut stream: TcpStream,
    peer: usize,
    peers: &Peers,
    failure: &Failure,
    hooks: &ControlHooks,
) {
    let reason = loop {
        let mut kind = [0];
        match stream.read_exact(&mut kind) {
            Ok(()) if kind[0] == CREDIT_FRAME => {
                let mut totals = [0; 16];
                if stream.read_exact(&mut totals).is_err() {
                    break format!("lost the connection to rank {peer}");
                }
                let total = |at: usize| {
                    u64::from_le_bytes(totals[at..at + 8].try_into().unwrap_or_default())
                };
                if let Some(credit) = &hooks.credit {
                    credit(total(0), total(8));
                }
            }
            Ok(()) if kind[0] == NUDGE_FRAME || kind[0] == DRAIN_FRAME => {
                let mut word = [0; 8];
                if stream.read_exact(&mut word).is_err() {
                    break format!("lost the connection to rank {peer}");
                }
                let word = u64::from_le_bytes(word);
                let hook = if kind[0] == NUDGE_FRAME {
                    &hooks.nudge
                } else {
                    &hooks.drain
                };
                if let Some(hook) = hook {
                    hook(word);
                }
            }
            Ok(()) if kind[0] == DONE_FRAME => {
                if let Some(done) = &hooks.done {
                    done();
                }
            }
            Ok(()) if kind[0] == CLOSE_FRAME => {
                if let Some(close) = &hooks.close {
                    close();
                }
                return;
            }
            Ok(()) if kind[0] == ABORT_FRAME => {
                break match read_reason(&mut stream) {
                    Some(reason) => format!("rank {peer} aborted: {reason}"),
                    None => format!("rank {peer} aborted"),
                };
            }
            Ok(()) => {
                break format!(
                    "unexpected abort channel frame {} from rank {peer}",
                    kind[0]
                );
            }
            Err(_) => break format!("lost the connection to rank {peer}"),
        }
    };
    // A connection this rank closed is not the peer's fault.
    if !peers.closing.load(Ordering::Acquire) {
        failure.abort(&reason);
    }
}

fn read_reason(stream: &mut TcpStream) -> Option<String> {
    let mut len = [0; 2];
    stream.read_exact(&mut len).ok()?;
    let len = usize::from(u16::from_le_bytes(len)).min(MAX_REASON);
    let mut reason = vec![0; len];
    stream.read_exact(&mut reason).ok()?;
    Some(String::from_utf8_lossy(&reason).into_owned())
}

#[cfg(test)]
mod tests {
    use librdma_rs::Gid;

    use super::*;

    /// Runs `f(rank, all_gather)` on `size` threads over a loopback
    /// coordinator.
    fn tcp_ranks<T: Send + 'static>(
        size: usize,
        f: impl Fn(usize, TcpAllGather) -> T + Send + Sync + 'static,
    ) -> Vec<T> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let f = std::sync::Arc::new(f);
        let mut handles = Vec::new();
        for rank in 1..size {
            let (f, addr) = (f.clone(), addr.clone());
            handles.push(thread::spawn(move || {
                f(rank, TcpAllGather::connect(rank, size, &addr).unwrap())
            }));
        }
        let first = f(0, TcpAllGather::serve(&listener, size).unwrap());
        std::iter::once(first)
            .chain(handles.into_iter().map(|handle| handle.join().unwrap()))
            .collect()
    }

    #[test]
    fn a_lost_connection_aborts_the_peer() {
        use std::sync::Arc;

        let results = tcp_ranks(2, |rank, tcp| {
            let failure = Arc::new(Failure::default());
            let streams = AbortStreams::clone_from(&tcp, 2).unwrap();
            let channel =
                AbortChannel::start(streams, None, &failure, ControlHooks::default()).unwrap();
            if rank == 1 {
                // As if the process died: the connection ends without a
                // close frame.
                tcp.streams[0].shutdown(Shutdown::Both).unwrap();
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while failure.check().is_ok() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            drop(channel);
            failure.check()
        });
        std::assert_matches!(&results[0], Err(Error::Aborted(reason)) if reason.contains("rank 1"));
    }

    #[test]
    fn dropping_a_faulted_channel_aborts_the_peer() {
        use std::sync::Arc;

        let results = tcp_ranks(2, |rank, tcp| {
            let failure = Arc::new(Failure::default());
            let streams = AbortStreams::clone_from(&tcp, 2).unwrap();
            let channel =
                AbortChannel::start(streams, None, &failure, ControlHooks::default()).unwrap();
            if rank == 1 {
                // The group faulted, but its notifier has not run when the
                // group is freed.
                failure.abort_unnotified("watchdog");
                drop(channel);
                return failure.check();
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while failure.check().is_ok() && Instant::now() < deadline {
                thread::sleep(Duration::from_millis(5));
            }
            drop(channel);
            failure.check()
        });
        std::assert_matches!(
            &results[0],
            Err(Error::Aborted(reason)) if reason == "rank 1 aborted: watchdog"
        );
    }

    #[test]
    fn tcp_all_gather_orders_by_rank() {
        let results = tcp_ranks(4, |rank, mut ag| {
            let src = [u8::try_from(rank).unwrap(); 3];
            let mut dst = [0; 12];
            ag.all_gather(&src, &mut dst).unwrap();
            dst
        });
        for dst in results {
            assert_eq!(dst, [0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3]);
        }
    }

    /// Plays a JACCL rank 1 by hand against our rank 0: the handshake and
    /// one all-gather.
    #[test]
    fn tcp_wire_format() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream.write_all(&1_i32.to_le_bytes()).unwrap();
            stream.write_all(b"BB").unwrap();
            let mut all = [0; 4];
            stream.read_exact(&mut all).unwrap();
            all
        });
        let mut ag = TcpAllGather::serve(&listener, 2).unwrap();
        let mut dst = [0; 4];
        ag.all_gather(b"AA", &mut dst).unwrap();
        assert_eq!(&dst, b"AABB");
        assert_eq!(&peer.join().unwrap(), b"AABB");
    }

    #[test]
    fn addresses_parse() {
        assert_eq!(
            parse_address("10.0.0.1:5000").unwrap(),
            "10.0.0.1:5000".parse().unwrap()
        );
        assert!(parse_address("localhost:1").unwrap().is_ipv4());
        assert!(parse_address("10.0.0.1").is_err());
    }

    fn destinations(rank: usize, count: usize) -> Vec<Destination> {
        (0..count)
            .map(|i| Destination {
                local_id: i32::try_from(rank).unwrap(),
                queue_pair_number: i32::try_from(i).unwrap(),
                packet_sequence_number: 7,
                gid: Gid::from_bytes([u8::try_from(rank).unwrap(); 16]),
            })
            .collect()
    }

    #[test]
    fn destinations_gather() {
        let results = tcp_ranks(3, |rank, ag| {
            let mut channel = SideChannel::new(3, ag);
            let all = channel
                .all_gather_destinations(&destinations(rank, 2))
                .unwrap();
            channel.barrier().unwrap();
            all
        });
        for all in results {
            for (rank, dsts) in all.iter().enumerate() {
                assert_eq!(*dsts, destinations(rank, 2));
            }
        }
    }

    #[test]
    fn mismatched_destination_counts_fail_on_every_rank() {
        let results = tcp_ranks(3, |rank, ag| {
            SideChannel::new(3, ag).all_gather_destinations(&destinations(rank, rank + 1))
        });
        for result in results {
            std::assert_matches!(result, Err(Error::Protocol(_)));
        }
    }
}
