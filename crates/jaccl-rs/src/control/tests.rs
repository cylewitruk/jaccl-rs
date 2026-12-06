//! The control layer: the handshake turn on streams that buffer
//! differently, the frame writer, shutdown, cancellation and rendezvous.

use std::os::unix::net::UnixStream;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::mpsc;
use std::thread;
use std::time::{Duration, Instant};

use super::test_stream::{self, Behaviour, Buffering, TestStream};
use super::*;
use crate::cancel::CancelToken;

fn spokes(behaviour: Behaviour) -> (Spoke, Spoke) {
    let (a, b) = test_stream::pair(behaviour);
    let split = |stream: TestStream| Spoke::new(Box::new(stream).split().unwrap());
    (split(a), split(b))
}

/// Runs `f` on another thread; fails the test if it takes over `limit`.
fn within<T: Send + 'static>(limit: Duration, f: impl FnOnce() -> T + Send + 'static) -> T {
    let (done, finished) = mpsc::channel();
    thread::spawn(move || {
        let _ = done.send(f());
    });
    finished
        .recv_timeout(limit)
        .expect("hung past the watchdog")
}

const WATCHDOG: Duration = Duration::from_secs(5);

/// Both ends take a turn with different messages.
fn both_turn(behaviour: Behaviour) -> (Vec<u8>, Vec<u8>) {
    let (mut a, mut b) = spokes(behaviour);
    within(WATCHDOG, move || {
        let other = thread::spawn(move || {
            let mut theirs = [0; 3];
            turn(&mut b, b"bbbbb", &mut theirs, None, &Origin::default()).unwrap();
            theirs.to_vec()
        });
        let mut theirs = [0; 5];
        turn(&mut a, b"aaa", &mut theirs, None, &Origin::default()).unwrap();
        (theirs.to_vec(), other.join().unwrap())
    })
}

#[test]
fn a_turn_completes_however_the_stream_buffers() {
    for buffering in [Buffering::Unbounded, Buffering::Zero, Buffering::UntilFlush] {
        let (at_a, at_b) = both_turn(Behaviour {
            buffering,
            ..Behaviour::default()
        });
        assert_eq!(at_a, b"bbbbb", "{buffering:?}");
        assert_eq!(at_b, b"aaa", "{buffering:?}");
    }
}

#[test]
fn a_stalled_turn_times_out() {
    let (mut a, _b) = spokes(Behaviour {
        stall_after: Some(2),
        ..Behaviour::default()
    });
    let result = within(WATCHDOG, move || {
        let mut theirs = [0; 4];
        let deadline = Some(Instant::now() + Duration::from_millis(100));
        turn(&mut a, b"abcd", &mut theirs, deadline, &Origin::default())
    });
    std::assert_matches!(result, Err(Error::TimedOut(_)));
}

#[test]
fn a_failed_read_wakes_a_writer_blocked_in_flush() {
    // The peer never reads, and drops its writer: this end's read sees EOF
    // while its flush waits. The peer's reader stays open until the turn
    // returns, so only this end's shutdown can free the flush.
    let (mut a, b) = spokes(Behaviour {
        buffering: Buffering::UntilFlush,
        ..Behaviour::default()
    });
    let Spoke { reader, writer, .. } = b;
    let closer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        drop(writer);
    });
    let result = within(WATCHDOG, move || {
        let mut theirs = [0; 4];
        turn(&mut a, b"abcd", &mut theirs, None, &Origin::default())
    });
    closer.join().unwrap();
    drop(reader);
    std::assert_matches!(result, Err(Error::Aborted(reason)) if reason.contains("stopped"));
}

#[test]
fn a_failed_write_wakes_a_blocked_reader() {
    // The peer neither writes nor reads, and drops its reader: this end's
    // write fails while its read waits. The peer's writer stays open until
    // the turn returns.
    let (mut a, b) = spokes(Behaviour {
        buffering: Buffering::Zero,
        ..Behaviour::default()
    });
    let Spoke { reader, writer, .. } = b;
    let closer = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        drop(reader);
    });
    let result = within(WATCHDOG, move || {
        let mut theirs = [0; 4];
        turn(&mut a, b"abcd", &mut theirs, None, &Origin::default())
    });
    closer.join().unwrap();
    drop(writer);
    std::assert_matches!(result, Err(Error::Aborted(reason)) if reason.contains("stopped"));
}

/// A write returning `NotConnected` aborts the exchange while its read is pending.
#[test]
fn a_disconnected_writer_aborts_setup() {
    let (mut a, _peer) = spokes(Behaviour::default());
    a.writer.broken = true;
    let result = within(WATCHDOG, move || {
        let mut theirs = [0; 1];
        turn(&mut a, b"a", &mut theirs, None, &Origin::default())
    });
    std::assert_matches!(result, Err(Error::Aborted(_)));
}

#[test]
fn a_writer_panic_propagates_and_shuts_the_stream_down() {
    let (mut a, mut b) = spokes(Behaviour {
        panic_on_write: true,
        ..Behaviour::default()
    });
    let panicked = within(WATCHDOG, move || {
        panic::catch_unwind(AssertUnwindSafe(|| {
            let mut theirs = [0; 4];
            turn(&mut a, b"abcd", &mut theirs, None, &Origin::default())
        }))
        .is_err()
    });
    assert!(panicked);
    let mut buf = [0; 1];
    assert_eq!(b.reader.read(&mut buf).unwrap(), 0);
}

#[test]
fn a_trickling_frame_is_held_to_one_deadline() {
    let (mut a, _b) = spokes(Behaviour {
        trickle: Some(Duration::from_millis(30)),
        ..Behaviour::default()
    });
    let started = Instant::now();
    let frame = [7; 17];
    let error = a
        .writer
        .send(&frame, Some(started + Duration::from_millis(100)))
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(started.elapsed() < Duration::from_millis(300));
    assert!(a.writer.broken);
}

#[cfg(target_vendor = "apple")]
#[test]
fn a_split_socket_never_raises_sigpipe() {
    use std::os::fd::AsRawFd as _;

    let (a, _b) = UnixStream::pair().unwrap();
    let fd = a.as_raw_fd();
    let parts = Box::new(a).split().unwrap();
    let mut on: libc::c_int = 0;
    let mut len = libc::socklen_t::try_from(core::mem::size_of::<libc::c_int>()).unwrap();
    // SAFETY: `parts` keeps `fd` open; `on` and `len` are writable.
    let got = unsafe {
        libc::getsockopt(
            fd,
            libc::SOL_SOCKET,
            libc::SO_NOSIGPIPE,
            (&raw mut on).cast(),
            &raw mut len,
        )
    };
    assert_eq!((got, on), (0, 1));
    drop(parts);
}

#[test]
fn a_failed_spawn_shuts_the_stream_down() {
    let (mut a, mut b) = spokes(Behaviour::default());
    spawn_faults::fail_after(0);
    let mut theirs = [0; 1];
    let result = turn(&mut a, b"a", &mut theirs, None, &Origin::default());
    std::assert_matches!(result, Err(Error::SideChannel(_)));
    // The peer reads EOF at once.
    let mut buf = [0; 1];
    assert_eq!(b.reader.read(&mut buf).unwrap(), 0);
}

#[test]
fn the_origin_outranks_the_eof_it_causes() {
    let (mut a, _b) = spokes(Behaviour::default());
    let origin = Arc::new(Origin::default());
    let cancel = {
        let (origin, shutdown) = (Arc::clone(&origin), Arc::clone(&a.shutdown));
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(50));
            origin.fail(Error::Cancelled, &*shutdown);
        })
    };
    let result = within(WATCHDOG, move || {
        let mut theirs = [0; 4];
        turn(&mut a, b"abcd", &mut theirs, None, &origin)
    });
    cancel.join().unwrap();
    std::assert_matches!(result, Err(Error::Cancelled));
}

#[test]
fn a_timeout_before_any_byte_leaves_the_writer_usable() {
    let (mut a, mut b) = spokes(Behaviour {
        stall_after: Some(0),
        ..Behaviour::default()
    });
    let past = Some(Instant::now());
    let error = a.writer.send(b"x", past).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(!a.writer.broken);
    // Nothing was shut down.
    b.reader
        .set_timeout(Some(Duration::from_millis(10)))
        .unwrap();
    let mut buf = [0; 1];
    assert_eq!(
        b.reader.read(&mut buf).unwrap_err().kind(),
        io::ErrorKind::WouldBlock
    );
}

#[test]
fn a_flush_timing_out_after_the_bytes_breaks_the_writer() {
    let (mut a, mut b) = spokes(Behaviour {
        buffering: Buffering::UntilFlush,
        ..Behaviour::default()
    });
    let soon = Some(Instant::now() + Duration::from_millis(50));
    // The flush hands the bytes over, then times out waiting for a read.
    let error = a.writer.send(b"frame", soon).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    assert!(a.writer.broken);
    // Broken: the next frame fails at once, without touching the stream.
    let error = a.writer.send(b"next", None).unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::NotConnected);
    let mut buf = [0; 8];
    assert_eq!(b.reader.read(&mut buf).unwrap(), 5);
}

#[test]
fn a_partial_frame_breaks_the_writer() {
    let (mut a, _b) = spokes(Behaviour {
        stall_after: Some(3),
        ..Behaviour::default()
    });
    let soon = Some(Instant::now() + Duration::from_millis(50));
    assert!(a.writer.send(b"frame", soon).is_err());
    assert!(a.writer.broken);
}

#[test]
fn socket_shutdown_wakes_blocked_io_and_is_idempotent() {
    let (a, _b) = UnixStream::pair().unwrap();
    let mut parts = Box::new(a).split().unwrap();
    let shutdown = Arc::clone(&parts.shutdown);
    let waker = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        shutdown.shutdown().unwrap();
        shutdown.shutdown().unwrap();
    });
    let read = within(WATCHDOG, move || {
        let mut buf = [0; 1];
        let read = parts.reader.read(&mut buf);
        // Later I/O fails too.
        let written = parts.writer.write(b"x");
        (read.map_err(|error| error.kind()), written.is_err())
    });
    waker.join().unwrap();
    assert_eq!(read, (Ok(0), true));
}

#[test]
fn cancelling_runs_each_wake_up_once_and_late_ones_at_once() {
    let token = CancelToken::new();
    let cx = SetupContext::new(None, Some(token.clone()));
    let runs = Arc::new(AtomicUsize::new(0));
    let counted = || {
        let runs = Arc::clone(&runs);
        Box::new(move || {
            runs.fetch_add(1, Ordering::SeqCst);
        })
    };
    let registered = cx.on_cancel(counted());
    let disarmed = cx.on_cancel(counted());
    assert!(disarmed.disarm());
    token.cancel();
    token.cancel();
    assert_eq!(runs.load(Ordering::SeqCst), 1);
    assert!(!registered.disarm());
    // Registered after cancelling: runs at once, and cancelling owns it.
    let late = cx.on_cancel(counted());
    assert_eq!(runs.load(Ordering::SeqCst), 2);
    assert!(!late.disarm());
    std::assert_matches!(cx.remaining(), Err(Error::Cancelled));
}

#[test]
fn a_panicking_wake_up_does_not_stop_the_others() {
    let token = CancelToken::new();
    let cx = SetupContext::new(None, Some(token.clone()));
    let woken = Arc::new(AtomicUsize::new(0));
    let _first = cx.on_cancel(Box::new(|| panic!("a caller's wake-up")));
    let _second = {
        let woken = Arc::clone(&woken);
        cx.on_cancel(Box::new(move || {
            woken.fetch_add(1, Ordering::SeqCst);
        }))
    };
    let result = panic::catch_unwind(AssertUnwindSafe(|| token.cancel()));
    assert!(result.is_err(), "the first panic resumes");
    assert_eq!(woken.load(Ordering::SeqCst), 1);
}

#[test]
fn a_wake_up_may_cancel_again_and_drop_registrations() {
    let token = CancelToken::new();
    let cx = SetupContext::new(None, Some(token.clone()));
    let other = Arc::new(Mutex::new(Some(cx.on_cancel(Box::new(|| {})))));
    let _reentrant = {
        let (token, other) = (token.clone(), Arc::clone(&other));
        cx.on_cancel(Box::new(move || {
            token.cancel();
            drop(other.lock().unwrap().take());
        }))
    };
    within(WATCHDOG, move || token.cancel());
}

#[test]
fn disarming_drops_a_wake_up_that_owns_a_registration() {
    let token = CancelToken::new();
    let cx = SetupContext::new(None, Some(token.clone()));
    let inner = cx.on_cancel(Box::new(|| {}));
    let outer = cx.on_cancel(Box::new(move || drop(inner)));
    // Dropping the outer wake-up drops `inner`, which locks the token.
    within(WATCHDOG, move || outer.disarm());
}

#[test]
fn accepting_without_a_deadline_returns_promptly_once_cancelled() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let token = CancelToken::new();
    let cx = SetupContext::new(None, Some(token.clone()));
    let canceller = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        token.cancel();
    });
    let started = Instant::now();
    let result = within(WATCHDOG, move || {
        Box::new(TcpAccept(listener)).establish(&cx).map(|_| ())
    });
    canceller.join().unwrap();
    std::assert_matches!(result, Err(Error::Cancelled));
    assert!(started.elapsed() < Duration::from_millis(500));
}

#[test]
fn dial_and_accept_connect() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let cx = SetupContext::new(Some(Instant::now() + WATCHDOG), None);
    let accepting = {
        let cx = cx.clone();
        thread::spawn(move || Box::new(TcpAccept(listener)).establish(&cx).map(|_| ()))
    };
    Box::new(TcpDial(addr)).establish(&cx).unwrap();
    accepting.join().unwrap().unwrap();
}

#[test]
fn a_parked_thread_runs_only_once_released() {
    let ran = Arc::new(AtomicUsize::new(0));
    let park = || {
        let ran = Arc::clone(&ran);
        Parked::spawn("test", move |by: usize| {
            ran.fetch_add(by, Ordering::SeqCst);
        })
        .unwrap()
    };
    drop(park());
    assert_eq!(ran.load(Ordering::SeqCst), 0);
    park().release(5).unwrap().join().unwrap();
    assert_eq!(ran.load(Ordering::SeqCst), 5);
}
