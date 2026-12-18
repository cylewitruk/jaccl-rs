//! An in-memory [`ControlStream`] pair for tests: choose how it buffers,
//! make it stall partway through, or make its runtime timeouts fail.

use std::collections::VecDeque;
use std::io::{self, Read, Write};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};
use std::time::{Duration, Instant};

use super::{ControlParts, ControlRead, ControlShutdown, ControlStream, ControlWrite};

/// How a write is accepted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Buffering {
    /// Accepted at once.
    #[default]
    Unbounded,
    /// A write returns only once the peer read everything.
    Zero,
    /// Held until a flush, which returns only once the peer read it.
    UntilFlush,
}

/// How a test stream behaves.
#[derive(Clone, Copy, Debug, Default)]
pub struct Behaviour {
    pub buffering: Buffering,
    /// Accept this many bytes in all, then block every write.
    pub stall_after: Option<usize>,
    /// Fail clearing the read timeout (the switch to runtime timeouts).
    pub fail_runtime_timeouts: bool,
    /// Accept one byte per write, after this long.
    pub trickle: Option<Duration>,
    /// Panic in every write.
    pub panic_on_write: bool,
}

#[derive(Default)]
#[allow(clippy::struct_excessive_bools, reason = "independent end states")]
struct Direction {
    data: VecDeque<u8>,
    /// Bytes ever accepted into `data`.
    accepted: usize,
    /// The writer is gone: EOF once drained.
    closed: bool,
    /// The reader is gone: writes fail.
    unread: bool,
    /// The reading end shut down: its reads see EOF at once, writes fail.
    reader_shut: bool,
    /// The writing end shut down: writes fail; the reader drains, then
    /// sees EOF.
    writer_shut: bool,
}

impl Direction {
    fn writable(&self) -> bool {
        !(self.reader_shut || self.writer_shut || self.unread)
    }
}

#[derive(Default)]
struct Pipe {
    state: Mutex<Direction>,
    changed: Condvar,
}

impl Pipe {
    fn lock(&self) -> MutexGuard<'_, Direction> {
        self.state.lock().unwrap()
    }

    /// Waits for a change until `deadline`: `false` once it passed.
    fn wait<'a>(
        &self,
        state: MutexGuard<'a, Direction>,
        deadline: Option<Instant>,
    ) -> (MutexGuard<'a, Direction>, bool) {
        match deadline {
            None => (self.changed.wait(state).unwrap(), true),
            Some(deadline) => {
                let left = deadline.saturating_duration_since(Instant::now());
                if left.is_zero() {
                    return (state, false);
                }
                let (state, _) = self.changed.wait_timeout(state, left).unwrap();
                (state, true)
            }
        }
    }
}

/// One end of a test stream pair.
pub struct TestStream {
    inbound: Arc<Pipe>,
    outbound: Arc<Pipe>,
    behaviour: Behaviour,
}

impl TestStream {
    /// Stop accepting writes from the peer without closing the reverse
    /// direction. Its writer will observe the disconnect before its watcher.
    pub fn disconnect_reader(&self) -> impl FnOnce() + use<> {
        let pipe = Arc::clone(&self.inbound);
        move || {
            pipe.lock().unread = true;
            pipe.changed.notify_all();
        }
    }
}

/// A connected pair, both ends behaving alike.
pub fn pair(behaviour: Behaviour) -> (TestStream, TestStream) {
    pair_with(behaviour, behaviour)
}

/// A connected pair, each end behaving as given.
pub fn pair_with(a_behaviour: Behaviour, b_behaviour: Behaviour) -> (TestStream, TestStream) {
    let (a, b) = (Arc::new(Pipe::default()), Arc::new(Pipe::default()));
    (
        TestStream {
            inbound: Arc::clone(&a),
            outbound: Arc::clone(&b),
            behaviour: a_behaviour,
        },
        TestStream {
            inbound: b,
            outbound: a,
            behaviour: b_behaviour,
        },
    )
}

impl ControlStream for TestStream {
    fn split(self: Box<Self>) -> io::Result<ControlParts> {
        let shutdown = Arc::new(Shutdown([
            Arc::clone(&self.inbound),
            Arc::clone(&self.outbound),
        ]));
        Ok(ControlParts {
            reader: Box::new(Reader {
                pipe: self.inbound,
                timeout: None,
                fail_runtime_timeouts: self.behaviour.fail_runtime_timeouts,
            }),
            writer: Box::new(Writer {
                pipe: self.outbound,
                timeout: None,
                staged: Vec::new(),
                behaviour: self.behaviour,
            }),
            shutdown,
        })
    }
}

fn deadline_of(timeout: Option<Duration>) -> Option<Instant> {
    timeout.map(|timeout| Instant::now() + timeout)
}

fn broken() -> io::Error {
    io::ErrorKind::BrokenPipe.into()
}

struct Reader {
    pipe: Arc<Pipe>,
    timeout: Option<Duration>,
    fail_runtime_timeouts: bool,
}

impl Read for Reader {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let deadline = deadline_of(self.timeout);
        let mut state = self.pipe.lock();
        loop {
            if state.reader_shut {
                return Ok(0);
            }
            if !state.data.is_empty() {
                let n = buf.len().min(state.data.len());
                for (slot, byte) in buf.iter_mut().zip(state.data.drain(..n)) {
                    *slot = byte;
                }
                self.pipe.changed.notify_all();
                return Ok(n);
            }
            if state.closed || state.writer_shut {
                return Ok(0);
            }
            let waited;
            (state, waited) = self.pipe.wait(state, deadline);
            if !waited {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
    }
}

impl ControlRead for Reader {
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        if timeout.is_none() && self.fail_runtime_timeouts {
            return Err(io::Error::other("injected timeout failure"));
        }
        self.timeout = timeout;
        Ok(())
    }
}

impl Drop for Reader {
    fn drop(&mut self) {
        self.pipe.lock().unread = true;
        self.pipe.changed.notify_all();
    }
}

struct Writer {
    pipe: Arc<Pipe>,
    timeout: Option<Duration>,
    staged: Vec<u8>,
    behaviour: Behaviour,
}

impl Writer {
    /// Accepts `bytes` (as many as the stall allows), then, for zero
    /// buffering, waits until they're read.
    fn put(&self, bytes: &[u8], wait_read: bool) -> io::Result<usize> {
        let deadline = deadline_of(self.timeout);
        let mut state = self.pipe.lock();
        if !state.writable() {
            return Err(broken());
        }
        let room = self
            .behaviour
            .stall_after
            .map_or(bytes.len(), |limit| limit.saturating_sub(state.accepted));
        let n = bytes.len().min(room);
        if n == 0 && !bytes.is_empty() {
            // Stalled: block until shut down or timed out.
            loop {
                let waited;
                (state, waited) = self.pipe.wait(state, deadline);
                if !state.writable() {
                    return Err(broken());
                }
                if !waited {
                    return Err(io::ErrorKind::WouldBlock.into());
                }
            }
        }
        state.data.extend(&bytes[..n]);
        state.accepted += n;
        self.pipe.changed.notify_all();
        // Delivered once read, even if the reader went away just after.
        while wait_read && !state.data.is_empty() {
            if !state.writable() {
                return Err(broken());
            }
            let waited;
            (state, waited) = self.pipe.wait(state, deadline);
            if !waited && !state.data.is_empty() {
                return Err(io::ErrorKind::WouldBlock.into());
            }
        }
        Ok(n)
    }
}

impl Write for Writer {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        assert!(!self.behaviour.panic_on_write, "a writer panicked");
        if let Some(delay) = self.behaviour.trickle {
            std::thread::sleep(delay);
            return self.put(&buf[..buf.len().min(1)], false);
        }
        match self.behaviour.buffering {
            Buffering::Unbounded => self.put(buf, false),
            Buffering::Zero => self.put(buf, true),
            Buffering::UntilFlush => {
                if !self.pipe.lock().writable() {
                    return Err(broken());
                }
                self.staged.extend_from_slice(buf);
                Ok(buf.len())
            }
        }
    }

    fn flush(&mut self) -> io::Result<()> {
        if self.behaviour.buffering == Buffering::UntilFlush && !self.staged.is_empty() {
            let staged = std::mem::take(&mut self.staged);
            let n = self.put(&staged, true)?;
            self.staged = staged[n..].to_vec();
        }
        Ok(())
    }
}

impl ControlWrite for Writer {
    fn set_timeout(&mut self, timeout: Option<Duration>) -> io::Result<()> {
        self.timeout = timeout;
        Ok(())
    }
}

impl Drop for Writer {
    fn drop(&mut self) {
        self.pipe.lock().closed = true;
        self.pipe.changed.notify_all();
    }
}

/// This end's inbound and outbound directions.
struct Shutdown([Arc<Pipe>; 2]);

impl ControlShutdown for Shutdown {
    fn shutdown(&self) -> io::Result<()> {
        let [inbound, outbound] = &self.0;
        inbound.lock().reader_shut = true;
        outbound.lock().writer_shut = true;
        for pipe in &self.0 {
            pipe.changed.notify_all();
        }
        Ok(())
    }
}
