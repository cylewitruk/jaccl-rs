//! Control connections: the reliable byte stream a [`Channel`](crate::Channel)'s
//! setup and control frames (credit, drain, close, abort) travel over, which
//! callers may supply ([`ControlStream`]), and how one is established
//! ([`Rendezvous`]).

use std::io::{self, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpListener, TcpStream};
use std::os::fd::AsRawFd;
use std::os::unix::net::UnixStream;
use std::panic;
use std::sync::{Arc, Mutex, PoisonError, mpsc};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::cancel::SetupContext;
use crate::error::{Error, Result};

/// A reliable, ordered, full-duplex byte stream between a channel's two
/// ends, which the channel [splits](Self::split) into a reader, a writer and
/// a shutdown handle it uses from different threads.
///
/// Implemented for [`TcpStream`] and [`UnixStream`]. jaccl-rs doesn't
/// authenticate the stream: authenticate or encrypt it (an SSH tunnel, a
/// TLS wrapper) if the network isn't trusted.
///
/// # Contract
///
/// - **Independent progress:** a read blocked on the [`ControlRead`] never
///   holds up a write or flush on the [`ControlWrite`], or the reverse.
/// - **Timeouts:** with a timeout set, a blocked read, write or flush
///   returns once it elapses, with [`io::ErrorKind::TimedOut`] or
///   [`io::ErrorKind::WouldBlock`]; `None` blocks indefinitely.
/// - **Shutdown:** [`ControlShutdown::shutdown`] is idempotent, callable
///   from any thread at any time, and makes pending reads, writes and
///   flushes (and any started later) return promptly with EOF or an error;
///   the peer then reads EOF or an error.
/// - **Errors:** any error other than a timeout or
///   [`io::ErrorKind::Interrupted`] is terminal for its direction.
pub trait ControlStream: Send + 'static {
    /// Splits the stream into its parts.
    fn split(self: Box<Self>) -> io::Result<ControlParts>;
}

/// A [`ControlStream`]'s parts.
pub struct ControlParts {
    /// The receiving direction, owned by one thread at a time.
    pub reader: Box<dyn ControlRead>,
    /// The sending direction, owned by one thread at a time.
    pub writer: Box<dyn ControlWrite>,
    /// Ends the stream from any thread.
    pub shutdown: Arc<dyn ControlShutdown>,
}

/// A [`ControlStream`]'s receiving direction.
pub trait ControlRead: Read + Send {
    /// Bounds later reads (`None`: block indefinitely).
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()>;
}

/// A [`ControlStream`]'s sending direction.
pub trait ControlWrite: Write + Send {
    /// Bounds later writes and flushes (`None`: block indefinitely).
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()>;
}

/// Ends a [`ControlStream`] in both directions.
pub trait ControlShutdown: Send + Sync {
    /// Ends the stream; see the [contract](ControlStream#contract).
    fn shutdown(&self) -> io::Result<()>;
}

/// The socket operations the provided stream implementations need.
trait Socket: AsRawFd + Send + Sync + Sized + 'static
where
    for<'a> &'a Self: Read + Write,
{
    fn duplicate(&self) -> io::Result<Self>;
    fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
    fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()>;
    fn shutdown_both(&self) -> io::Result<()>;
    fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()>;
}

macro_rules! socket {
    ($socket:ty) => {
        impl Socket for $socket {
            fn duplicate(&self) -> io::Result<Self> {
                self.try_clone()
            }
            fn set_read_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
                <$socket>::set_read_timeout(self, timeout)
            }
            fn set_write_timeout(&self, timeout: Option<Duration>) -> io::Result<()> {
                <$socket>::set_write_timeout(self, timeout)
            }
            fn shutdown_both(&self) -> io::Result<()> {
                self.shutdown(Shutdown::Both)
            }
            fn set_nonblocking(&self, nonblocking: bool) -> io::Result<()> {
                <$socket>::set_nonblocking(self, nonblocking)
            }
        }

        impl ControlStream for $socket {
            fn split(self: Box<Self>) -> io::Result<ControlParts> {
                split_socket(*self)
            }
        }
    };
}

socket!(TcpStream);
socket!(UnixStream);

/// Takes the socket over: blocking, no timeouts left from its previous
/// owner, and (on Apple platforms) writes to a closed peer fail with
/// `EPIPE` instead of raising `SIGPIPE`, which would end a C caller's
/// process. Then splits it: the reader on its own descriptor, the writer
/// and shutdown handle sharing one.
fn split_socket<S: Socket>(socket: S) -> io::Result<ControlParts>
where
    for<'a> &'a S: Read + Write,
{
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(None)?;
    socket.set_write_timeout(None)?;
    #[cfg(target_vendor = "apple")]
    no_sigpipe(socket.as_raw_fd())?;
    let reader = socket.duplicate()?;
    let shared = Arc::new(socket);
    Ok(ControlParts {
        reader: Box::new(SocketHalf(Arc::new(reader))),
        writer: Box::new(SocketHalf(Arc::clone(&shared))),
        shutdown: Arc::new(SocketHalf(shared)),
    })
}

#[cfg(target_vendor = "apple")]
fn no_sigpipe(fd: std::os::fd::RawFd) -> io::Result<()> {
    let on: libc::c_int = 1;
    let len = libc::socklen_t::try_from(core::mem::size_of::<libc::c_int>()).unwrap_or(0);
    // SAFETY: `on` is valid for reads of `len` bytes for the call.
    let set = unsafe {
        libc::setsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_NOSIGPIPE,
            (&raw const on).cast(),
            len,
        )
    };
    if set == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// A direction of a socket, or its shutdown handle.
struct SocketHalf<S>(Arc<S>);

impl<S: Socket> Read for SocketHalf<S>
where
    for<'a> &'a S: Read + Write,
{
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        (&*self.0).read(buf)
    }
}

impl<S: Socket> Write for SocketHalf<S>
where
    for<'a> &'a S: Read + Write,
{
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        (&*self.0).write(buf)
    }
    fn flush(&mut self) -> io::Result<()> {
        (&*self.0).flush()
    }
}

/// Apple platforms refuse socket options with `EINVAL` once both
/// directions are shut down, a terminal state in which reads and writes
/// return at once (EOF or an error), so there's nothing left to bound.
/// Ignored only when the socket confirms it (it polls as hung up); any other
/// `EINVAL` is reported.
pub fn unless_shut_down(set: io::Result<()>, fd: std::os::fd::RawFd) -> io::Result<()> {
    match set {
        Err(error)
            if cfg!(target_vendor = "apple")
                && error.raw_os_error() == Some(libc::EINVAL)
                && hung_up(fd) =>
        {
            Ok(())
        }
        other => other,
    }
}

/// Whether `fd` polls as hung up (both directions shut down), without
/// waiting.
fn hung_up(fd: std::os::fd::RawFd) -> bool {
    let mut poll = libc::pollfd {
        fd,
        events: libc::POLLIN | libc::POLLOUT,
        revents: 0,
    };
    // SAFETY: one valid `pollfd`; a zero timeout doesn't block.
    let ready = unsafe { libc::poll(&raw mut poll, 1, 0) };
    ready == 1 && poll.revents & libc::POLLHUP != 0
}

impl<S: Socket> ControlRead for SocketHalf<S>
where
    for<'a> &'a S: Read + Write,
{
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        unless_shut_down(self.0.set_read_timeout(timeout), self.0.as_raw_fd())
    }
}

impl<S: Socket> ControlWrite for SocketHalf<S>
where
    for<'a> &'a S: Read + Write,
{
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        unless_shut_down(self.0.set_write_timeout(timeout), self.0.as_raw_fd())
    }
}

impl<S: Socket> ControlShutdown for SocketHalf<S>
where
    for<'a> &'a S: Read + Write,
{
    fn shutdown(&self) -> io::Result<()> {
        match self.0.shutdown_both() {
            Err(error) if error.kind() == io::ErrorKind::NotConnected => Ok(()),
            other => other,
        }
    }
}

/// Establishes a connected [`ControlStream`] to the peer, within the
/// context's deadline and until it's cancelled.
pub trait Rendezvous: Send {
    /// Connects. Returns promptly once `cx` is cancelled or its deadline
    /// passes.
    fn establish(self: Box<Self>, cx: &SetupContext) -> Result<Box<dyn ControlStream>>;
}

impl<R: Rendezvous + ?Sized> Rendezvous for Box<R> {
    fn establish(self: Box<Self>, cx: &SetupContext) -> Result<Box<dyn ControlStream>> {
        (*self).establish(cx)
    }
}

/// Dials the peer over TCP, retrying until it accepts.
///
/// Each attempt waits at most 250 ms (less near the deadline), so a
/// cancellation is seen within about that long.
#[derive(Clone, Copy, Debug)]
pub struct TcpDial(pub SocketAddr);

/// The longest single connection attempt.
const DIAL_ATTEMPT: Duration = Duration::from_millis(250);
/// The pause between connection attempts.
const DIAL_RETRY: Duration = Duration::from_millis(50);
/// The interval between accept attempts.
const ACCEPT_POLL: Duration = Duration::from_millis(1);

impl Rendezvous for TcpDial {
    fn establish(self: Box<Self>, cx: &SetupContext) -> Result<Box<dyn ControlStream>> {
        loop {
            let left = cx.remaining()?;
            let attempt = left.map_or(DIAL_ATTEMPT, |left| left.min(DIAL_ATTEMPT));
            match TcpStream::connect_timeout(&self.0, attempt) {
                Ok(stream) => {
                    // A connection made as the context ended is dropped.
                    cx.remaining()?;
                    stream.set_nodelay(true)?;
                    return Ok(Box::new(stream));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(_) => {
                    let left = cx.remaining()?;
                    thread::sleep(left.map_or(DIAL_RETRY, |left| left.min(DIAL_RETRY)));
                }
            }
        }
    }
}

/// Accepts one connection on a listener.
///
/// The listener is polled every millisecond, so a cancellation is seen
/// promptly even without a deadline.
#[derive(Debug)]
pub struct TcpAccept(pub TcpListener);

impl Rendezvous for TcpAccept {
    fn establish(self: Box<Self>, cx: &SetupContext) -> Result<Box<dyn ControlStream>> {
        self.0.set_nonblocking(true)?;
        loop {
            let left = cx.remaining()?;
            match self.0.accept() {
                Ok((stream, _)) => {
                    // A connection accepted as the context ended is dropped.
                    cx.remaining()?;
                    stream.set_nonblocking(false)?;
                    stream.set_nodelay(true)?;
                    return Ok(Box::new(stream));
                }
                Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                    thread::sleep(left.map_or(ACCEPT_POLL, |left| left.min(ACCEPT_POLL)));
                }
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(error.into()),
            }
        }
    }
}

/// A stream the caller already connected.
#[derive(Debug)]
pub struct Ready<S>(pub S);

impl<S: ControlStream> Rendezvous for Ready<S> {
    fn establish(self: Box<Self>, cx: &SetupContext) -> Result<Box<dyn ControlStream>> {
        cx.remaining()?;
        Ok(Box::new(self.0))
    }
}

/// Time left before `deadline`, or a timeout once it passed.
fn time_left(deadline: Instant) -> io::Result<Duration> {
    let left = deadline.saturating_duration_since(Instant::now());
    if left.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "the setup deadline passed",
        ));
    }
    Ok(left)
}

/// Whether `error` is an expired timeout.
fn is_timeout(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::TimedOut | io::ErrorKind::WouldBlock
    )
}

/// Reports an expired timeout as [`io::ErrorKind::TimedOut`].
fn timed_out(error: io::Error) -> io::Error {
    if error.kind() == io::ErrorKind::WouldBlock {
        io::Error::new(io::ErrorKind::TimedOut, "the control stream timed out")
    } else {
        error
    }
}

/// A [`ControlWrite`] that writes frames whole: a frame either completes or
/// breaks the writer, so no frame ever follows a fragment.
pub struct FrameWriter {
    inner: Box<dyn ControlWrite>,
    broken: bool,
}

impl FrameWriter {
    pub fn new(inner: Box<dyn ControlWrite>) -> Self {
        Self {
            inner,
            broken: false,
        }
    }

    /// Writes `frame` whole and flushes it: with a `deadline`, every write
    /// and flush is bounded by the time left; without, by the writer's
    /// timeout. A failure after any byte was accepted (a timed-out flush
    /// included, as delivery is then uncertain), or any error but a
    /// timeout, breaks the writer: later frames fail at once. A timeout
    /// before any byte was accepted leaves it usable. The caller shuts the
    /// stream down on an error, after recording why.
    pub fn send(&mut self, frame: &[u8], deadline: Option<Instant>) -> io::Result<()> {
        if self.broken {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                "the control stream broke",
            ));
        }
        let mut accepted = 0;
        let sent = self.write_frame(frame, deadline, &mut accepted);
        if let Err(error) = &sent
            && (accepted > 0 || !is_timeout(error))
        {
            self.broken = true;
        }
        sent
    }

    fn write_frame(
        &mut self,
        frame: &[u8],
        deadline: Option<Instant>,
        accepted: &mut usize,
    ) -> io::Result<()> {
        while *accepted < frame.len() {
            self.arm(deadline)?;
            match self.inner.write(&frame[*accepted..]) {
                Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
                Ok(n) => *accepted += n,
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(timed_out(error)),
            }
        }
        loop {
            self.arm(deadline)?;
            match self.inner.flush() {
                Ok(()) => return Ok(()),
                Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
                Err(error) => return Err(timed_out(error)),
            }
        }
    }

    fn arm(&mut self, deadline: Option<Instant>) -> io::Result<()> {
        if let Some(deadline) = deadline {
            self.inner.set_timeout(Some(time_left(deadline)?))?;
        }
        Ok(())
    }

    /// Bounds later frames sent without a deadline.
    pub fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.inner.set_timeout(timeout)
    }
}

/// Fills `buf` from `reader`: with a `deadline`, every read is bounded by
/// the time left. EOF before it's full is [`io::ErrorKind::UnexpectedEof`].
pub fn read_exact_until(
    reader: &mut dyn ControlRead,
    mut buf: &mut [u8],
    deadline: Option<Instant>,
) -> io::Result<()> {
    while !buf.is_empty() {
        if let Some(deadline) = deadline {
            reader.set_timeout(Some(time_left(deadline)?))?;
        }
        match reader.read(buf) {
            Ok(0) => return Err(io::ErrorKind::UnexpectedEof.into()),
            Ok(n) => buf = &mut buf[n..],
            Err(error) if error.kind() == io::ErrorKind::Interrupted => {}
            Err(error) => return Err(timed_out(error)),
        }
    }
    Ok(())
}

/// A control stream's parts as setup and the abort channel use them.
pub struct Spoke {
    pub reader: Box<dyn ControlRead>,
    pub writer: FrameWriter,
    pub shutdown: Arc<dyn ControlShutdown>,
}

impl Spoke {
    pub fn new(parts: ControlParts) -> Self {
        Self {
            reader: parts.reader,
            writer: FrameWriter::new(parts.writer),
            shutdown: parts.shutdown,
        }
    }

    /// Switches to the runtime timeouts: reads unbounded (the watcher waits
    /// for frames), writes bounded by `write`.
    pub fn runtime_timeouts(&mut self, write: Duration) -> io::Result<()> {
        self.reader.set_timeout(None)?;
        self.writer.set_timeout(Some(write))
    }
}

/// The first failure of a setup, which outranks the errors it causes: an
/// EOF read because this side shut the stream down, say.
#[derive(Default)]
pub struct Origin(Mutex<Option<Error>>);

impl Origin {
    /// Records `error` unless a failure was recorded.
    pub fn record(&self, error: Error) {
        let mut first = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if first.is_none() {
            *first = Some(error);
        }
    }

    /// Records `error` and shuts `shutdown`'s stream down, waking any
    /// direction blocked on it.
    pub fn fail(&self, error: Error, shutdown: &dyn ControlShutdown) {
        self.record(error);
        let _ = shutdown.shutdown();
    }

    /// The first recorded failure, else `error`.
    pub fn take_or(&self, error: Error) -> Error {
        self.0
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take()
            .unwrap_or(error)
    }
}

/// Errors indicating the control connection is gone, whether first
/// observed by the reader or the writer.
pub fn disconnected(error: &io::Error) -> bool {
    matches!(
        error.kind(),
        io::ErrorKind::UnexpectedEof
            | io::ErrorKind::BrokenPipe
            | io::ErrorKind::ConnectionReset
            | io::ErrorKind::ConnectionAborted
            | io::ErrorKind::NotConnected
    )
}

/// Reports loss of an established setup stream as a peer abort.
pub fn setup_error(error: io::Error) -> Error {
    if disconnected(&error) {
        Error::Aborted("the peer stopped during setup".into())
    } else {
        crate::error::during_setup(Error::SideChannel(error))
    }
}

/// Shuts a stream down when dropped, on an error or unwind, unless
/// defused.
pub struct ShutdownGuard<'a> {
    shutdown: &'a dyn ControlShutdown,
    armed: bool,
}

impl<'a> ShutdownGuard<'a> {
    pub fn new(shutdown: &'a dyn ControlShutdown) -> Self {
        Self {
            shutdown,
            armed: true,
        }
    }

    pub fn defuse(mut self) {
        self.armed = false;
    }
}

impl Drop for ShutdownGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.shutdown.shutdown();
        }
    }
}

/// Sends `mine` and reads the peer's `theirs` at once, each direction on
/// its own thread, so neither waits on the other however the stream
/// buffers. A failure in either direction shuts the stream down (waking
/// the other) before the turn returns; the error reported is `origin`'s
/// first.
pub fn turn(
    spoke: &mut Spoke,
    mine: &[u8],
    theirs: &mut [u8],
    deadline: Option<Instant>,
    origin: &Origin,
) -> Result<()> {
    let Spoke {
        reader,
        writer,
        shutdown,
    } = spoke;
    let shutdown: &dyn ControlShutdown = &**shutdown;
    let failed = thread::scope(|scope| {
        let builder = match thread_builder("jaccl-rs-setup") {
            Ok(builder) => builder,
            Err(error) => {
                origin.fail(error.into(), shutdown);
                return true;
            }
        };
        let writing = builder.spawn_scoped(scope, || {
            let guard = ShutdownGuard::new(shutdown);
            let sent = writer.send(mine, deadline);
            match sent {
                Ok(()) => {
                    guard.defuse();
                    true
                }
                Err(error) => {
                    origin.record(setup_error(error));
                    false
                }
            }
        });
        let writing = match writing {
            Ok(writing) => writing,
            Err(error) => {
                origin.fail(error.into(), shutdown);
                return true;
            }
        };
        let guard = ShutdownGuard::new(shutdown);
        let read = match read_exact_until(&mut **reader, theirs, deadline) {
            Ok(()) => {
                guard.defuse();
                true
            }
            Err(error) => {
                origin.record(setup_error(error));
                // Shut down now, before joining: the writer may be blocked.
                drop(guard);
                false
            }
        };
        let wrote = match writing.join() {
            Ok(wrote) => wrote,
            // The writer's guard shut the stream down as it unwound.
            Err(panic) => panic::resume_unwind(panic),
        };
        !(read && wrote)
    });
    if failed {
        return Err(origin.take_or(Error::Aborted("the peer stopped during setup".into())));
    }
    Ok(())
}

/// A thread builder named `name`. Tests can make it fail.
#[cfg_attr(not(test), allow(clippy::unnecessary_wraps, reason = "fails in tests"))]
pub fn thread_builder(name: &str) -> io::Result<thread::Builder> {
    #[cfg(test)]
    if spawn_faults::take() {
        return Err(io::Error::other("injected thread spawn failure"));
    }
    Ok(thread::Builder::new().name(name.into()))
}

/// Fails chosen thread spawns on the current thread, for tests.
#[cfg(test)]
pub mod spawn_faults {
    use std::cell::Cell;

    thread_local! {
        /// Spawns to let through before failing one (`None`: never fail).
        static NEXT: Cell<Option<u32>> = const { Cell::new(None) };
    }

    /// Fails the spawn after `skip` more succeed, on this thread.
    pub fn fail_after(skip: u32) {
        NEXT.with(|next| next.set(Some(skip)));
    }

    /// Whether this spawn fails.
    pub fn take() -> bool {
        NEXT.with(|next| match next.get() {
            Some(0) => {
                next.set(None);
                true
            }
            Some(skip) => {
                next.set(Some(skip - 1));
                false
            }
            None => false,
        })
    }
}

/// A thread started parked: it runs its body with the value
/// [`release`](Self::release) hands it, or exits without running it if
/// dropped first (which also joins it).
pub struct Parked<T> {
    start: Option<mpsc::SyncSender<T>>,
    thread: Option<JoinHandle<()>>,
}

impl<T: Send + 'static> Parked<T> {
    pub fn spawn(name: &str, body: impl FnOnce(T) + Send + 'static) -> io::Result<Self> {
        let (start, started) = mpsc::sync_channel(1);
        let thread = thread_builder(name)?.spawn(move || {
            if let Ok(value) = started.recv() {
                body(value);
            }
        })?;
        Ok(Self {
            start: Some(start),
            thread: Some(thread),
        })
    }

    /// Runs the thread with `value`; returns its handle.
    pub fn release(mut self, value: T) -> Option<JoinHandle<()>> {
        if let Some(start) = self.start.take() {
            // Can't block (capacity 1, sent once) and the thread is parked
            // on it, so it's received.
            let _ = start.send(value);
        }
        self.thread.take()
    }
}

impl<T> Drop for Parked<T> {
    fn drop(&mut self) {
        // Disconnecting wakes the thread, which exits.
        drop(self.start.take());
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

#[cfg(test)]
pub mod test_stream;
#[cfg(test)]
mod tests;
