//! [`TcpStore`]: a store one participant hosts ([`TcpStoreHost`]) for one
//! setup attempt, which detects and fences lost participants.
//!
//! Each participant joins over a membership connection, which the host only
//! reads: a disconnect before a clean leave fences the participant and
//! creates `lost/{id}`. Every operation travels on its own connection,
//! presenting the session token from the join, so a pending wait never
//! blocks another thread's write.
//!
//! The protocol (version 1, little-endian): every frame is a `u32` length,
//! a `u8` op and its payload. Strings carry a `u16` length, values a `u32`.
//!
//! | Op | Payload | Reply |
//! | ---- | ---- | ---- |
//! | `JOIN` (1) | magic `JRST`, `u16` version, scope, `u64` generation, `u64` id | `JOINED`: `u64` token, `u32` count, ids |
//! | `ATTACH` (2) | `u64` token; then one operation frame | that operation's reply |
//! | `SET` (3) | key, value | `OK` |
//! | `TRY_GET` (4) | key | `VALUE`: `u8` present, value |
//! | `WAIT_ANY` (5) | `u16` count, keys | `INDEX`: `u16`, value |
//! | `LEAVE` (6) | | none |
//!
//! Any request may be answered `ERROR`: a `u16` code and a message.

use std::collections::HashMap;
use std::collections::hash_map::RandomState;
use std::hash::{BuildHasher as _, Hasher as _};
use std::io::{self, Read as _, Write as _};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use super::Store;
use super::codec::{In, MAX_KEY, MAX_VALUE, Out, malformed};
use crate::cancel::SetupContext;
use crate::control::unless_shut_down;
use crate::error::{Error, Result};

const MAGIC: [u8; 4] = *b"JRST";
const VERSION: u16 = 1;

const JOIN: u8 = 1;
const ATTACH: u8 = 2;
const SET: u8 = 3;
const TRY_GET: u8 = 4;
const WAIT_ANY: u8 = 5;
const LEAVE: u8 = 6;
const JOINED: u8 = 0x10;
const OK: u8 = 0x11;
const VALUE: u8 = 0x12;
const INDEX: u8 = 0x13;
const ERROR: u8 = 0x1F;

const EXISTS_DIFFERENT: u16 = 1;
const FENCED: u16 = 2;
const REJECTED: u16 = 3;
const SHUTDOWN: u16 = 4;
const MALFORMED: u16 = 5;

const MAX_FRAME: usize = MAX_VALUE + 64 * MAX_KEY;

/// How long a pending wait sleeps before checking its connection.
const WAIT_SLICE: Duration = Duration::from_millis(50);
/// How often the host polls for connections.
const ACCEPT_POLL: Duration = Duration::from_millis(2);
/// The longest a connection may take to send its first request.
const FIRST_REQUEST: Duration = Duration::from_secs(30);
/// The longest single connection attempt by a client.
const DIAL_ATTEMPT: Duration = Duration::from_millis(250);
const DIAL_RETRY: Duration = Duration::from_millis(20);
/// Total dial budget for a request on a joined session.
const REQUEST_CONNECT: Duration = Duration::from_secs(1);

/// Time left before `deadline`, or a timeout.
fn left(deadline: Option<Instant>) -> io::Result<Option<Duration>> {
    let Some(deadline) = deadline else {
        return Ok(None);
    };
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(Some(left))
}

/// Sets a timeout on `stream`, ignoring `EINVAL` only where the socket is
/// confirmed shut down (reads and writes then return at once anyway).
fn arm(stream: &TcpStream, set: io::Result<()>) -> io::Result<()> {
    unless_shut_down(set, stream.as_raw_fd())
}

fn write_frame(
    stream: &mut TcpStream,
    op: u8,
    payload: &[u8],
    deadline: Option<Instant>,
) -> io::Result<()> {
    let len = u32::try_from(payload.len() + 1).map_err(|_| io::ErrorKind::InvalidInput)?;
    let mut frame = Vec::with_capacity(payload.len() + 5);
    frame.extend_from_slice(&len.to_le_bytes());
    frame.push(op);
    frame.extend_from_slice(payload);
    let mut sent = 0;
    while sent < frame.len() {
        arm(stream, stream.set_write_timeout(left(deadline)?))?;
        match stream.write(&frame[sent..]) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(n) => sent += n,
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

fn read_exact(
    stream: &mut TcpStream,
    mut buf: &mut [u8],
    deadline: Option<Instant>,
) -> io::Result<()> {
    while !buf.is_empty() {
        arm(stream, stream.set_read_timeout(left(deadline)?))?;
        match stream.read(buf) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => buf = &mut buf[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                return Err(io::ErrorKind::TimedOut.into());
            }
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Reads one frame: its op and payload.
fn read_frame(stream: &mut TcpStream, deadline: Option<Instant>) -> Result<(u8, Vec<u8>)> {
    let mut len = [0; 4];
    read_exact(stream, &mut len, deadline)?;
    let len = usize::try_from(u32::from_le_bytes(len)).map_err(|_| malformed())?;
    if len == 0 || len > MAX_FRAME {
        return Err(malformed());
    }
    let mut frame = vec![0; len];
    read_exact(stream, &mut frame, deadline)?;
    let op = frame.remove(0);
    Ok((op, frame))
}

fn error_frame(code: u16, message: &str) -> (u8, Vec<u8>) {
    (ERROR, Out::default().u16(code).str(message).0)
}

/// Maps an `ERROR` reply to an error.
fn reply_error(payload: &[u8]) -> Error {
    let mut payload = In(payload);
    let (Ok(code), Ok(message)) = (payload.u16(), payload.str()) else {
        return malformed();
    };
    match code {
        EXISTS_DIFFERENT => Error::Protocol(message),
        FENCED | SHUTDOWN => Error::Aborted(format!("store: {message}")),
        REJECTED => Error::Config(format!("store: {message}")),
        _ => Error::Protocol(format!("store: {message}")),
    }
}

/// Whether `stream`'s peer hung up (it sends nothing after a request).
fn hung_up(stream: &TcpStream) -> bool {
    let mut poll = libc::pollfd {
        fd: stream.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: one valid `pollfd`; a zero timeout doesn't block.
    let ready = unsafe { libc::poll(&raw mut poll, 1, 0) };
    ready == 1 && poll.revents & (libc::POLLIN | libc::POLLHUP | libc::POLLERR) != 0
}

/// A live connection the host may need to shut down.
struct Conn {
    stream: TcpStream,
    /// Its request was read in full: a fence answers it rather than
    /// shutting it down.
    parsed: Arc<AtomicBool>,
}

/// A participant, as the host sees it.
#[derive(Default)]
struct Member {
    /// Its session token, once joined.
    token: Option<u64>,
    left: bool,
    lost: bool,
    /// Its live operation connections, by connection id.
    conns: HashMap<u64, Conn>,
}

struct HostState {
    keys: HashMap<String, Vec<u8>>,
    members: HashMap<u64, Member>,
    stopped: bool,
}

struct Host {
    scope: String,
    generation: u64,
    roster: Vec<u64>,
    state: Mutex<HostState>,
    changed: Condvar,
    stop: AtomicBool,
    /// Every live accepted connection, by id, shut down when the host stops.
    conns: Mutex<HashMap<u64, TcpStream>>,
    handlers: Mutex<Vec<JoinHandle<()>>>,
    tokens: RandomState,
    next: AtomicU64,
}

/// Removes a connection from the host's live set when its handler ends.
struct Registered<'a>(&'a Host, u64);

impl Drop for Registered<'_> {
    fn drop(&mut self) {
        self.0
            .conns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.1);
    }
}

/// Removes an operation connection from its member when its request ends.
struct Attached<'a> {
    host: &'a Host,
    member: u64,
    conn: u64,
}

impl Drop for Attached<'_> {
    fn drop(&mut self) {
        if let Some(member) = self.host.lock().members.get_mut(&self.member) {
            member.conns.remove(&self.conn);
        }
    }
}

impl Host {
    fn lock(&self) -> MutexGuard<'_, HostState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The live member `token` belongs to.
    fn member_of(state: &HostState, token: u64) -> Option<u64> {
        state
            .members
            .iter()
            .find(|(_, member)| member.token == Some(token) && !member.lost && !member.left)
            .map(|(&id, _)| id)
    }

    /// Fences `id` in one critical section with every mutation: revokes
    /// its session, creates `lost/{id}` and wakes every waiter (its own
    /// parsed waits answer `FENCED`). Then, outside the lock, shuts down
    /// its connections still reading a request.
    fn fence(&self, id: u64) {
        let partial: Vec<TcpStream> = {
            let mut state = self.lock();
            let Some(member) = state.members.get_mut(&id) else {
                return;
            };
            if member.left || member.lost {
                return;
            }
            member.lost = true;
            // Moved out, not cloned: nothing can fail to be shut down.
            let ids: Vec<u64> = member
                .conns
                .iter()
                .filter(|(_, conn)| !conn.parsed.load(Ordering::Acquire))
                .map(|(&conn, _)| conn)
                .collect();
            let partial = ids
                .iter()
                .filter_map(|conn| member.conns.remove(conn))
                .map(|conn| conn.stream)
                .collect();
            state
                .keys
                .entry(format!("lost/{id}"))
                .or_insert_with(|| b"disconnected".to_vec());
            partial
        };
        self.changed.notify_all();
        for stream in partial {
            let _ = stream.shutdown(Shutdown::Both);
        }
    }

    fn token(&self, id: u64) -> u64 {
        let mut hasher = self.tokens.build_hasher();
        hasher.write_u64(id);
        hasher.write_u64(self.next.fetch_add(1, Ordering::Relaxed));
        hasher.finish() | 1
    }

    /// Serves one connection.
    fn serve(self: &Arc<Self>, mut stream: TcpStream) {
        let first = read_frame(&mut stream, Some(Instant::now() + FIRST_REQUEST));
        let _ = stream.set_read_timeout(None);
        let reply = match first {
            Ok((JOIN, payload)) => return self.membership(stream, &payload),
            Ok((ATTACH, payload)) => self.operation(&mut stream, &payload),
            Ok(_) | Err(_) => Some(error_frame(MALFORMED, "expected JOIN or ATTACH")),
        };
        if let Some((op, payload)) = reply {
            let _ = write_frame(
                &mut stream,
                op,
                &payload,
                Some(Instant::now() + FIRST_REQUEST),
            );
        }
    }

    /// A participant's membership connection: answers the join, then reads
    /// until it leaves (clean) or disconnects (fenced).
    fn membership(self: &Arc<Self>, mut stream: TcpStream, payload: &[u8]) {
        let (reply, id) = match self.join(payload) {
            Ok((token, id)) => {
                let mut out = Out::default()
                    .u64(token)
                    .u32(u32::try_from(self.roster.len()).unwrap_or(u32::MAX));
                for &member in &self.roster {
                    out = out.u64(member);
                }
                ((JOINED, out.0), Some(id))
            }
            Err((code, message)) => (error_frame(code, &message), None),
        };
        let deadline = Some(Instant::now() + FIRST_REQUEST);
        if write_frame(&mut stream, reply.0, &reply.1, deadline).is_err() {
            if let Some(id) = id {
                self.fence(id);
            }
            return;
        }
        let Some(id) = id else {
            return;
        };
        let _ = stream.set_write_timeout(None);
        match read_frame(&mut stream, None) {
            Ok((LEAVE, _)) => {
                if let Some(member) = self.lock().members.get_mut(&id)
                    && !member.lost
                {
                    member.left = true;
                }
                self.changed.notify_all();
            }
            _ => self.fence(id),
        }
    }

    fn join(&self, payload: &[u8]) -> std::result::Result<(u64, u64), (u16, String)> {
        let mut payload = In(payload);
        let parse = (|| {
            let magic = payload.take(4)?.to_vec();
            Ok::<_, Error>((
                magic,
                payload.u16()?,
                payload.str()?,
                payload.u64()?,
                payload.u64()?,
            ))
        })();
        let Ok((magic, version, scope, generation, id)) = parse else {
            return Err((MALFORMED, "a malformed join".into()));
        };
        if magic != MAGIC || version != VERSION {
            return Err((REJECTED, "an incompatible store client".into()));
        }
        if scope != self.scope || generation != self.generation {
            return Err((
                REJECTED,
                format!(
                    "this store serves scope {} generation {}, not {scope} generation {generation}",
                    self.scope, self.generation
                ),
            ));
        }
        if !self.roster.contains(&id) {
            return Err((REJECTED, format!("{id} is not on the roster")));
        }
        let token = self.token(id);
        let mut state = self.lock();
        let member = state.members.entry(id).or_default();
        if member.token.is_some() {
            return Err((REJECTED, format!("{id} already joined")));
        }
        member.token = Some(token);
        Ok((token, id))
    }

    /// An operation connection: one request after `ATTACH`. Returns the
    /// reply to send, if any.
    fn operation(&self, stream: &mut TcpStream, payload: &[u8]) -> Option<(u8, Vec<u8>)> {
        let Ok(token) = In(payload).u64() else {
            return Some(error_frame(MALFORMED, "a malformed attach"));
        };
        let parsed = Arc::new(AtomicBool::new(false));
        let conn = self.next.fetch_add(1, Ordering::Relaxed);
        // Registered with its member while it lives, so a fence can shut a
        // partial request down.
        let member = {
            let mut state = self.lock();
            let Some(id) = Self::member_of(&state, token) else {
                return Some(error_frame(
                    FENCED,
                    "this participant was fenced or never joined",
                ));
            };
            // Unregistered, a partial request would escape a fence: refused.
            let Ok(clone) = stream.try_clone() else {
                return Some(error_frame(
                    SHUTDOWN,
                    "the store couldn't track this request",
                ));
            };
            if let Some(member) = state.members.get_mut(&id) {
                member.conns.insert(
                    conn,
                    Conn {
                        stream: clone,
                        parsed: Arc::clone(&parsed),
                    },
                );
            }
            id
        };
        let _attached = Attached {
            host: self,
            member,
            conn,
        };
        let request = read_frame(stream, Some(Instant::now() + FIRST_REQUEST));
        let _ = stream.set_read_timeout(None);
        let Ok((op, payload)) = request else {
            // Incomplete (a fence may have shut it down): discarded.
            return None;
        };
        parsed.store(true, Ordering::Release);
        let mut payload = In(&payload);
        match op {
            SET => {
                let (Ok(key), Ok(value)) = (payload.str(), payload.bytes()) else {
                    return Some(error_frame(MALFORMED, "a malformed set"));
                };
                Some(self.set(token, key, value))
            }
            TRY_GET => {
                let Ok(key) = payload.str() else {
                    return Some(error_frame(MALFORMED, "a malformed get"));
                };
                let state = self.lock();
                if Self::member_of(&state, token).is_none() {
                    return Some(error_frame(FENCED, "this participant was fenced"));
                }
                Some(match state.keys.get(&key) {
                    Some(value) => (VALUE, Out::default().u8(1).bytes(value).0),
                    None => (VALUE, Out::default().u8(0).bytes(&[]).0),
                })
            }
            WAIT_ANY => {
                let keys = (|| {
                    let count = payload.u16()?;
                    (0..count)
                        .map(|_| payload.str())
                        .collect::<Result<Vec<_>>>()
                })();
                let Ok(keys) = keys else {
                    return Some(error_frame(MALFORMED, "a malformed wait"));
                };
                self.wait_any(token, &keys, stream)
            }
            _ => Some(error_frame(MALFORMED, "an unknown operation")),
        }
    }

    fn set(&self, token: u64, key: String, value: Vec<u8>) -> (u8, Vec<u8>) {
        let mut state = self.lock();
        // Checked under the lock every fence takes: applied before a
        // fence, or rejected after it.
        if Self::member_of(&state, token).is_none() {
            return error_frame(FENCED, "this participant was fenced");
        }
        let reply = match state.keys.get(&key) {
            Some(existing) if *existing == value => (OK, Vec::new()),
            Some(_) => error_frame(
                EXISTS_DIFFERENT,
                &format!("store key {key} exists with a different value"),
            ),
            None => {
                state.keys.insert(key, value);
                (OK, Vec::new())
            }
        };
        drop(state);
        self.changed.notify_all();
        reply
    }

    fn wait_any(&self, token: u64, keys: &[String], stream: &TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut state = self.lock();
        loop {
            // Revocation first: a fenced waiter gets nothing more.
            if Self::member_of(&state, token).is_none() {
                return Some(error_frame(FENCED, "this participant was fenced"));
            }
            if let Some((index, value)) = keys
                .iter()
                .enumerate()
                .find_map(|(index, key)| Some((index, state.keys.get(key)?.clone())))
            {
                let index = u16::try_from(index).unwrap_or(u16::MAX);
                return Some((INDEX, Out::default().u16(index).bytes(&value).0));
            }
            if state.stopped {
                return Some(error_frame(SHUTDOWN, "the store stopped"));
            }
            state = self
                .changed
                .wait_timeout(state, WAIT_SLICE)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
            if hung_up(stream) {
                // The client cancelled: no reply, and the waiter is gone.
                return None;
            }
        }
    }

    /// Whether every member that joined has left or was lost. One that
    /// never joined can't have voted, so it needs nothing from the host.
    fn all_done(&self) -> bool {
        self.lock()
            .members
            .values()
            .filter(|member| member.token.is_some())
            .all(|member| member.left || member.lost)
    }

    /// Joins the handlers that finished.
    fn reap(&self) {
        let mut handlers = self.handlers.lock().unwrap_or_else(PoisonError::into_inner);
        let (done, running): (Vec<_>, Vec<_>) =
            handlers.drain(..).partition(JoinHandle::is_finished);
        *handlers = running;
        drop(handlers);
        for handler in done {
            let _ = handler.join();
        }
    }
}

/// Hosts a [`TcpStore`] for one attempt (a scope, a generation and a fixed
/// roster), until dropped or [finished](Self::finish).
pub struct TcpStoreHost {
    host: Arc<Host>,
    addr: SocketAddr,
    acceptor: Option<JoinHandle<()>>,
}

impl TcpStoreHost {
    /// Serves on `listener` for the participants in `roster`, in `scope`'s
    /// attempt `generation`.
    pub fn bind(
        listener: TcpListener,
        scope: &str,
        generation: u64,
        roster: &[u64],
    ) -> Result<Self> {
        if scope.len() > MAX_KEY {
            return Err(Error::InvalidArgument("the store scope is too long".into()));
        }
        let mut roster = roster.to_vec();
        roster.sort_unstable();
        roster.dedup();
        listener.set_nonblocking(true)?;
        let addr = listener.local_addr()?;
        let host = Arc::new(Host {
            scope: scope.into(),
            generation,
            roster,
            state: Mutex::new(HostState {
                keys: HashMap::new(),
                members: HashMap::new(),
                stopped: false,
            }),
            changed: Condvar::new(),
            stop: AtomicBool::new(false),
            conns: Mutex::new(HashMap::new()),
            handlers: Mutex::new(Vec::new()),
            tokens: RandomState::new(),
            next: AtomicU64::new(0),
        });
        let acceptor = {
            let host = Arc::clone(&host);
            thread::Builder::new()
                .name("jaccl-rs-store".into())
                .spawn(move || accept(&host, &listener))?
        };
        Ok(Self {
            host,
            addr,
            acceptor: Some(acceptor),
        })
    }

    /// The address it serves on.
    pub fn local_addr(&self) -> SocketAddr {
        self.addr
    }

    /// Waits until every member that joined has left or was lost (members
    /// that disappear are detected), or `cx` ends, then stops: nothing of
    /// the host outlives the call. Members that never joined aren't waited
    /// for; one that starts later retries its join until its own deadline,
    /// so give every member a finite one.
    pub fn finish(self, cx: &SetupContext) {
        while !self.host.all_done() && cx.remaining().is_ok() {
            let state = self.host.lock();
            let _ = self.host.changed.wait_timeout(state, WAIT_SLICE);
        }
    }
}

fn accept(host: &Arc<Host>, listener: &TcpListener) {
    while !host.stop.load(Ordering::Acquire) {
        match listener.accept() {
            Ok((stream, _)) => {
                if stream.set_nonblocking(false).is_err() || stream.set_nodelay(true).is_err() {
                    continue;
                }
                let id = host.next.fetch_add(1, Ordering::Relaxed);
                let Ok(clone) = stream.try_clone() else {
                    let _ = stream.shutdown(Shutdown::Both);
                    continue;
                };
                host.conns
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .insert(id, clone);
                let serving = Arc::clone(host);
                let spawned = thread::Builder::new()
                    .name("jaccl-rs-store-conn".into())
                    .spawn(move || {
                        let _registered = Registered(&serving, id);
                        serving.serve(stream);
                    });
                match spawned {
                    Ok(handler) => host
                        .handlers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .push(handler),
                    Err(_) => {
                        // The client sees EOF instead of waiting for a reply.
                        if let Some(stream) = host
                            .conns
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .remove(&id)
                        {
                            let _ = stream.shutdown(Shutdown::Both);
                        }
                    }
                }
                host.reap();
            }
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                host.reap();
                thread::sleep(ACCEPT_POLL);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(_) => thread::sleep(ACCEPT_POLL),
        }
    }
}

impl Drop for TcpStoreHost {
    fn drop(&mut self) {
        self.host.stop.store(true, Ordering::Release);
        self.host.lock().stopped = true;
        self.host.changed.notify_all();
        if let Some(acceptor) = self.acceptor.take() {
            let _ = acceptor.join();
        }
        let live: Vec<TcpStream> = self
            .host
            .conns
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
            .map(|(_, stream)| stream)
            .collect();
        for stream in live {
            let _ = stream.shutdown(Shutdown::Both);
        }
        let handlers = std::mem::take(
            &mut *self
                .host
                .handlers
                .lock()
                .unwrap_or_else(PoisonError::into_inner),
        );
        for handler in handlers {
            let _ = handler.join();
        }
    }
}

/// A participant's connection to a [`TcpStoreHost`]. Dropping it without a
/// clean [`leave`](Store::leave) is a loss.
pub struct TcpStore {
    addr: SocketAddr,
    id: u64,
    generation: u64,
    token: u64,
    roster: Vec<u64>,
    local_ip: IpAddr,
    membership: Mutex<Option<TcpStream>>,
}

impl std::fmt::Debug for TcpStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TcpStore")
            .field("addr", &self.addr)
            .field("id", &self.id)
            .field("generation", &self.generation)
            .finish_non_exhaustive()
    }
}

/// Retry a slow handshake within the caller's budget. Only the initial
/// join can precede the listener, so refusal after joining is terminal.
fn dial(
    cx: &SetupContext,
    joining: bool,
    mut connect: impl FnMut(Duration) -> io::Result<TcpStream>,
) -> Result<TcpStream> {
    loop {
        let left = cx.remaining()?;
        let attempt = left.map_or(DIAL_ATTEMPT, |left| left.min(DIAL_ATTEMPT));
        match connect(attempt) {
            Ok(stream) => {
                cx.remaining()?;
                stream.set_nodelay(true)?;
                return Ok(stream);
            }
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) if !joining && error.kind() != io::ErrorKind::TimedOut => {
                return Err(error.into());
            }
            Err(_) => {
                let left = cx.remaining()?;
                thread::sleep(left.map_or(DIAL_RETRY, |left| left.min(DIAL_RETRY)));
            }
        }
    }
}

/// Runs `body` on `stream` with `cx`'s deadline; cancelling `cx` shuts the
/// stream down.
fn under<T>(
    stream: &mut TcpStream,
    cx: &SetupContext,
    body: impl FnOnce(&mut TcpStream) -> Result<T>,
) -> Result<T> {
    let clone = stream.try_clone()?;
    let registration = cx.on_cancel(Box::new(move || {
        let _ = clone.shutdown(Shutdown::Both);
    }));
    let result = body(stream);
    drop(registration);
    match result {
        // The cancellation, not the shutdown it caused.
        Err(_) if cx.is_cancelled() => Err(Error::Cancelled),
        Err(Error::SideChannel(error)) if error.kind() == io::ErrorKind::TimedOut => {
            cx.remaining()?;
            Err(Error::SideChannel(error))
        }
        other => other,
    }
}

impl TcpStore {
    /// Joins the host at `addr` as `id` in `scope`'s attempt `generation`,
    /// retrying until the host accepts or `cx` ends.
    pub fn join(
        addr: SocketAddr,
        scope: &str,
        generation: u64,
        id: u64,
        cx: &SetupContext,
    ) -> Result<Self> {
        if scope.len() > MAX_KEY {
            return Err(Error::InvalidArgument("the store scope is too long".into()));
        }
        let mut stream = dial(cx, true, |attempt| {
            TcpStream::connect_timeout(&addr, attempt)
        })?;
        let local_ip = stream.local_addr()?.ip();
        let request = Out::default()
            .u8(MAGIC[0])
            .u8(MAGIC[1])
            .u8(MAGIC[2])
            .u8(MAGIC[3])
            .u16(VERSION)
            .str(scope)
            .u64(generation)
            .u64(id);
        let (op, payload) = under(&mut stream, cx, |stream| {
            write_frame(stream, JOIN, &request.0, cx.deadline())?;
            read_frame(stream, cx.deadline())
        })?;
        if op == ERROR {
            return Err(reply_error(&payload));
        }
        if op != JOINED {
            return Err(malformed());
        }
        let mut payload = In(&payload);
        let token = payload.u64()?;
        let count = payload.u32()?;
        let roster = (0..count)
            .map(|_| payload.u64())
            .collect::<Result<Vec<_>>>()?;
        if !roster.is_sorted_by(|a, b| a < b) || !roster.contains(&id) {
            return Err(Error::Protocol(
                "store: the host's roster is malformed or omits this member".into(),
            ));
        }
        stream.set_read_timeout(None)?;
        stream.set_write_timeout(None)?;
        Ok(Self {
            addr,
            id,
            generation,
            token,
            roster,
            local_ip,
            membership: Mutex::new(Some(stream)),
        })
    }

    /// The host's roster: canonical (sorted, deduplicated).
    pub fn roster(&self) -> &[u64] {
        &self.roster
    }

    /// The id this participant joined as.
    pub fn id(&self) -> u64 {
        self.id
    }

    /// The attempt this session belongs to.
    pub fn generation(&self) -> u64 {
        self.generation
    }

    /// The local address of the connection to the host: one other
    /// participants that reach the host can likely reach too.
    pub fn local_ip(&self) -> IpAddr {
        self.local_ip
    }

    /// Retry the connection only before sending any request bytes.
    fn request(&self, op: u8, payload: &[u8], cx: &SetupContext) -> Result<(u8, Vec<u8>)> {
        let budget = cx.bounded(Instant::now() + REQUEST_CONNECT);
        let mut stream = dial(&budget, false, |attempt| {
            TcpStream::connect_timeout(&self.addr, attempt)
        })?;
        let (op, payload) = under(&mut stream, cx, |stream| {
            let attach = Out::default().u64(self.token).0;
            let written = write_frame(stream, ATTACH, &attach, cx.deadline())
                .and_then(|()| write_frame(stream, op, payload, cx.deadline()));
            match written {
                Ok(()) => read_frame(stream, cx.deadline()),
                // The host may have answered (and closed) before reading it
                // all: a rejected session's FENCED reply outranks the write
                // error. Half-closed, and read only briefly.
                Err(error) => {
                    let _ = stream.shutdown(Shutdown::Write);
                    let brief = Instant::now() + REQUEST_CONNECT;
                    let brief = cx.deadline().map_or(brief, |end| end.min(brief));
                    read_frame(stream, Some(brief)).map_err(|_| error.into())
                }
            }
        })?;
        if op == ERROR {
            return Err(reply_error(&payload));
        }
        Ok((op, payload))
    }
}

fn check_key(key: &str) -> Result<()> {
    if key.len() > MAX_KEY {
        return Err(Error::InvalidArgument(format!(
            "store key {key} is too long"
        )));
    }
    Ok(())
}

impl Store for TcpStore {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        check_key(key)?;
        if value.len() > MAX_VALUE {
            return Err(Error::InvalidArgument("store value is too long".into()));
        }
        match self.request(SET, &Out::default().str(key).bytes(value).0, cx)? {
            (OK, _) => Ok(()),
            _ => Err(malformed()),
        }
    }

    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        check_key(key)?;
        match self.request(TRY_GET, &Out::default().str(key).0, cx)? {
            (VALUE, payload) => {
                let mut payload = In(&payload);
                let present = payload.u8()? != 0;
                let value = payload.bytes()?;
                Ok(present.then_some(value))
            }
            _ => Err(malformed()),
        }
    }

    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        let count = u16::try_from(keys.len())
            .map_err(|_| Error::InvalidArgument("too many store keys".into()))?;
        let mut out = Out::default().u16(count);
        for key in keys {
            check_key(key)?;
            out = out.str(key);
        }
        match self.request(WAIT_ANY, &out.0, cx)? {
            (INDEX, payload) => {
                let mut payload = In(&payload);
                let index = usize::from(payload.u16()?);
                let value = payload.bytes()?;
                if index >= keys.len() {
                    return Err(malformed());
                }
                Ok((index, value))
            }
            _ => Err(malformed()),
        }
    }

    fn session(&self) -> Option<(u64, u64)> {
        Some((self.id, self.generation))
    }

    fn leave(&self, clean: bool) {
        let Some(mut stream) = self
            .membership
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
        else {
            return;
        };
        if clean {
            let deadline = Some(Instant::now() + Duration::from_secs(1));
            let _ = write_frame(&mut stream, LEAVE, &[], deadline);
        }
        let _ = stream.shutdown(Shutdown::Both);
    }
}

impl Drop for TcpStore {
    fn drop(&mut self) {
        self.leave(false);
    }
}

#[cfg(test)]
mod tests;
