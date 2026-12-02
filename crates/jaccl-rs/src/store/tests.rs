//! The store contract, run against every provided store, plus `TcpStore`'s
//! loss detection, fencing and lifecycle.

use std::net::TcpListener;
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::cancel::CancelToken;

fn cx() -> SetupContext {
    SetupContext::new(Some(Instant::now() + Duration::from_secs(5)), None)
}

/// A store that only implements `set` and `try_get`.
#[derive(Default)]
struct Minimal(MemoryStore);

impl Store for Minimal {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        self.0.set(key, value, cx)
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        self.0.try_get(key, cx)
    }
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

/// The contract, for two handles on one store.
fn contract(a: &dyn Store, b: &dyn Store) {
    a.set("k", b"v", &cx()).unwrap();
    assert_eq!(b.try_get("k", &cx()).unwrap().as_deref(), Some(&b"v"[..]));
    assert_eq!(b.try_get("missing", &cx()).unwrap(), None);
    // Create-only: the same value again is fine, another isn't.
    a.set("k", b"v", &cx()).unwrap();
    std::assert_matches!(b.set("k", b"other", &cx()), Err(Error::Protocol(_)));
    assert_eq!(a.try_get("k", &cx()).unwrap().as_deref(), Some(&b"v"[..]));
    // Waits: a key set before, and one set after.
    assert_eq!(
        b.wait_any(&["none", "k"], &cx()).unwrap(),
        (1, b"v".to_vec())
    );
    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(30));
            a.set("later", b"x", &cx()).unwrap();
        });
        assert_eq!(b.wait_any(&["later"], &cx()).unwrap(), (0, b"x".to_vec()));
    });
    // A deadline, and a cancellation, while blocked.
    let soon = SetupContext::new(Some(Instant::now() + Duration::from_millis(50)), None);
    std::assert_matches!(b.wait_any(&["never"], &soon), Err(Error::TimedOut(_)));
    let token = CancelToken::new();
    let cancellable = SetupContext::new(None, Some(token.clone()));
    thread::scope(|scope| {
        scope.spawn(|| {
            thread::sleep(Duration::from_millis(30));
            token.cancel();
        });
        let started = Instant::now();
        std::assert_matches!(b.wait_any(&["never"], &cancellable), Err(Error::Cancelled));
        assert!(started.elapsed() < Duration::from_secs(1));
    });
    // Scopes don't see each other.
    let (x, y) = (ScopedStore::new(a, "x/"), ScopedStore::new(b, "y/"));
    x.set("k", b"1", &cx()).unwrap();
    y.set("k", b"2", &cx()).unwrap();
    assert_eq!(x.try_get("k", &cx()).unwrap().as_deref(), Some(&b"1"[..]));
}

#[test]
fn a_memory_store_keeps_the_contract() {
    let store = MemoryStore::new();
    contract(&store, &store.clone());
}

#[test]
fn a_set_and_try_get_store_keeps_the_contract_through_the_default_wait() {
    let store = Minimal::default();
    contract(&store, &store);
}

#[test]
fn a_tcp_store_keeps_the_contract() {
    let (_host, a, b) = hosted();
    contract(&a, &b);
}
