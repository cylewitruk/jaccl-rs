//! `TcpStore`'s loss detection, fencing and lifecycle.

use std::net::TcpListener;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::cancel::CancelToken;

fn cx() -> SetupContext {
    SetupContext::new(Some(Instant::now() + Duration::from_secs(5)), None)
}

/// A hosted store and two joined members, 1 and 2.
fn hosted() -> (TcpStoreHost, TcpStore, TcpStore) {
    let host = TcpStoreHost::bind(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        "test",
        7,
        &[1, 2],
    )
    .unwrap();
    let addr = host.local_addr();
    let a = TcpStore::join(addr, "test", 7, 1, &cx()).unwrap();
    let b = TcpStore::join(addr, "test", 7, 2, &cx()).unwrap();
    (host, a, b)
}

#[test]
fn a_member_dropping_before_leaving_is_fenced_and_reported_lost() {
    let (_host, a, b) = hosted();
    thread::scope(|scope| {
        let waiting = scope.spawn(|| b.wait_any(&["decision", "lost/1"], &cx()));
        thread::sleep(Duration::from_millis(30));
        drop(a);
        assert_eq!(waiting.join().unwrap().unwrap().0, 1);
    });
    // Operations keep working after a loss.
    b.set("after", b"ok", &cx()).unwrap();
}

#[test]
fn a_clean_leave_is_not_a_loss() {
    let (_host, a, b) = hosted();
    a.leave(true);
    drop(a);
    let soon = SetupContext::new(Some(Instant::now() + Duration::from_millis(100)), None);
    std::assert_matches!(b.wait_any(&["lost/1"], &soon), Err(Error::TimedOut(_)));
}

#[test]
fn a_fenced_member_can_no_longer_write() {
    let (host, a, b) = hosted();
    // Keep a's session token, but end its membership.
    let token = a.token;
    let addr = host.local_addr();
    a.membership
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .shutdown(std::net::Shutdown::Both)
        .unwrap();
    b.wait_any(&["lost/1"], &cx()).unwrap();
    let ghost = TcpStore {
        addr,
        id: 1,
        generation: 7,
        token,
        roster: vec![1, 2],
        local_ip: a.local_ip,
        membership: std::sync::Mutex::new(None),
    };
    std::assert_matches!(ghost.set("late", b"x", &cx()), Err(Error::Aborted(_)));
    assert_eq!(b.try_get("late", &cx()).unwrap(), None);
}

#[test]
fn a_fence_ends_a_stalled_partial_request_while_the_host_stays_up() {
    use std::io::Write as _;
    use std::net::TcpStream;

    let (host, a, b) = hosted();
    let addr = host.local_addr();
    // An operation connection that sends a token and half a frame.
    let mut stalled = TcpStream::connect(addr).unwrap();
    let mut attach = Vec::new();
    attach.extend_from_slice(&9_u32.to_le_bytes());
    attach.push(ATTACH);
    attach.extend_from_slice(&a.token.to_le_bytes());
    attach.extend_from_slice(&100_u32.to_le_bytes());
    stalled.write_all(&attach).unwrap();
    thread::sleep(Duration::from_millis(30));
    a.membership
        .lock()
        .unwrap()
        .take()
        .unwrap()
        .shutdown(std::net::Shutdown::Both)
        .unwrap();
    b.wait_any(&["lost/1"], &cx()).unwrap();
    // The host shut the stalled connection down: reading sees EOF.
    stalled
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut buf = [0; 1];
    assert_eq!(std::io::Read::read(&mut stalled, &mut buf).unwrap(), 0);
    b.set("still", b"up", &cx()).unwrap();
}

#[test]
fn joins_off_the_roster_or_twice_or_for_another_attempt_are_rejected() {
    let (host, _a, _b) = hosted();
    let addr = host.local_addr();
    std::assert_matches!(
        TcpStore::join(addr, "test", 7, 3, &cx()),
        Err(Error::Config(_))
    );
    std::assert_matches!(
        TcpStore::join(addr, "test", 7, 1, &cx()),
        Err(Error::Config(_))
    );
    std::assert_matches!(
        TcpStore::join(addr, "test", 8, 2, &cx()),
        Err(Error::Config(_))
    );
    std::assert_matches!(
        TcpStore::join(addr, "other", 7, 2, &cx()),
        Err(Error::Config(_))
    );
}

#[test]
fn cancelled_waits_leave_no_handlers_behind() {
    let (host, a, _b) = hosted();
    let baseline = host
        .host
        .handlers
        .lock()
        .unwrap()
        .iter()
        .filter(|h| !h.is_finished())
        .count();
    for _ in 0..5 {
        let token = CancelToken::new();
        let cancellable = SetupContext::new(None, Some(token.clone()));
        thread::scope(|scope| {
            scope.spawn(|| {
                thread::sleep(Duration::from_millis(20));
                token.cancel();
            });
            std::assert_matches!(a.wait_any(&["never"], &cancellable), Err(Error::Cancelled));
        });
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    let live = || {
        host.host
            .handlers
            .lock()
            .unwrap()
            .iter()
            .filter(|h| !h.is_finished())
            .count()
    };
    while live() > baseline && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(live(), baseline);
}

#[test]
fn dropping_the_host_wakes_waiters() {
    let (host, a, _b) = hosted();
    let woken = AtomicUsize::new(0);
    thread::scope(|scope| {
        scope.spawn(|| {
            std::assert_matches!(a.wait_any(&["never"], &cx()), Err(_));
            woken.fetch_add(1, Ordering::SeqCst);
        });
        thread::sleep(Duration::from_millis(30));
        drop(host);
    });
    assert_eq!(woken.load(Ordering::SeqCst), 1);
}

#[test]
fn finished_operations_leave_no_connections_registered() {
    let (host, a, b) = hosted();
    for i in 0..20 {
        a.set(&format!("k{i}"), b"v", &cx()).unwrap();
        b.try_get(&format!("k{i}"), &cx()).unwrap();
    }
    let deadline = Instant::now() + Duration::from_secs(2);
    // Only the two membership connections stay.
    let live = || host.host.conns.lock().unwrap().len();
    while live() > 2 && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(live(), 2);
    assert!(
        host.host
            .lock()
            .members
            .values()
            .all(|member| member.conns.is_empty())
    );
}

#[test]
fn a_scope_longer_than_the_limit_is_rejected_before_joining() {
    let (host, _a, _b) = hosted();
    let long = "s".repeat(2000);
    std::assert_matches!(
        TcpStore::join(host.local_addr(), &long, 7, 1, &cx()),
        Err(Error::InvalidArgument(_))
    );
}

/// A lost handshake can retry before ATTACH. A refused connection
/// after joining must still fail immediately.
#[test]
fn request_retries_timeout_but_not_refusal() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let mut attempts = 0;
    let connection = dial(&cx(), false, |timeout| {
        attempts += 1;
        if attempts == 1 {
            return Err(io::ErrorKind::TimedOut.into());
        }
        TcpStream::connect_timeout(&listener.local_addr()?, timeout)
    })
    .unwrap();
    assert_eq!(attempts, 2);
    assert!(connection.nodelay().unwrap());

    let result = dial(&cx(), false, |_| {
        attempts += 1;
        Err(io::ErrorKind::ConnectionRefused.into())
    });
    std::assert_matches!(result,Err(Error::SideChannel(e)) if e.kind()==io::ErrorKind::ConnectionRefused);
    assert_eq!(attempts, 3);
}
