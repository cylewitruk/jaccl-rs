//! Channel sets on the fake transport, over in-process and hosted stores.

use std::net::{Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::os::fd::AsRawFd as _;
use std::sync::{Arc, Barrier};
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::cancel::CancelToken;
use crate::control::Rendezvous;
use crate::domain::FailureDomain;
use crate::fake::{Fabric, FakeLink, Stage};
use crate::store::{MemoryStore, ScopedStore};

type Built = Result<ChannelSet<FakeLink>>;
const LOCAL: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

pub fn cx() -> SetupContext {
    SetupContext::new(Some(Instant::now() + Duration::from_secs(10)), None)
}

/// Member `me`'s builder: the edges in `edges` that touch it.
fn member(me: u64, roster: &[u64], generation: u64, edges: &[(u64, u64)]) -> ChannelSetBuilder {
    edges
        .iter()
        .filter_map(|&(a, b)| (a == me).then_some(b).or((b == me).then_some(a)))
        .fold(
            ChannelSetBuilder::new(me, roster, generation).advertise(LOCAL),
            |builder, peer| builder.peer(peer, "rdma_en0", ChannelOptions::default()),
        )
}

/// Runs every builder on its own thread against `store`.
fn run_all(
    fabric: &Arc<Fabric>,
    store: &(impl Store + Clone + 'static),
    builders: Vec<ChannelSetBuilder>,
    cx: fn() -> SetupContext,
) -> Vec<Built> {
    let handles: Vec<_> = builders
        .into_iter()
        .map(|builder| {
            let (fabric, store) = (Arc::clone(fabric), store.clone());
            thread::spawn(move || builder.connect(&mut fabric.backend(), &store, &cx()))
        })
        .collect();
    handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect()
}

fn round_trip(a: &Channel<FakeLink>, b: &Channel<FakeLink>) {
    let soon = Some(Instant::now() + Duration::from_secs(5));
    let ticket = a.submit(1, b"ping", soon).unwrap();
    let request = b.serve(&mut [0; 16], soon).unwrap().request.unwrap();
    b.reply(request, 2, b"pong", soon).unwrap();
    let mut reply = [0; 4];
    a.wait(ticket, &mut reply, soon).unwrap();
    assert_eq!(&reply, b"pong");
}

fn sets(results: Vec<Built>) -> Vec<ChannelSet<FakeLink>> {
    results.into_iter().map(Result::unwrap).collect()
}

#[test]
fn a_triangle_connects_and_every_edge_works() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2), (1, 2)];
    let builders = roster
        .iter()
        .map(|&me| member(me, &roster, 1, &edges))
        .collect();
    let mut sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    for (a, b) in edges {
        let x = sets[usize::try_from(a).unwrap()].take(b).unwrap();
        let y = sets[usize::try_from(b).unwrap()].take(a).unwrap();
        assert_eq!((x.peer_id(), y.peer_id()), (Some(b), Some(a)));
        round_trip(&x, &y);
    }
}

#[test]
fn sparse_sets_and_members_without_peers_connect() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2, 3];
    let edges = [(0, 1), (1, 2)];
    let builders = roster
        .iter()
        .map(|&me| member(me, &roster, 1, &edges))
        .collect();
    let sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let peers: Vec<Vec<u64>> = sets.iter().map(|set| set.peers().collect()).collect();
    assert_eq!(peers, [vec![1], vec![0, 2], vec![1], vec![]]);
    // A single member.
    let alone = member(9, &[9], 1, &[]).connect(&mut fabric.backend(), &MemoryStore::new(), &cx());
    assert_eq!(alone.unwrap().peers().count(), 0);
}

#[test]
fn an_asymmetric_edge_fails_every_member_the_same_way() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]),
        ChannelSetBuilder::new(1, &roster, 1).advertise(LOCAL),
    ];
    let results = run_all(&fabric, &MemoryStore::new(), builders, cx);
    let reasons: Vec<String> = results
        .into_iter()
        .map(|r| r.unwrap_err().to_string())
        .collect();
    assert!(reasons[0].contains("doesn't list"), "{reasons:?}");
    assert_eq!(reasons[0], reasons[1]);
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn one_member_s_invalid_options_fail_every_member() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let invalid = ChannelOptions {
        recv_slots: 0,
        ..ChannelOptions::default()
    };
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]),
        ChannelSetBuilder::new(1, &roster, 1).peer(0, "rdma_en0", invalid),
    ];
    let results = run_all(&fabric, &MemoryStore::new(), builders, cx);
    let reasons: Vec<String> = results
        .into_iter()
        .map(|r| r.unwrap_err().to_string())
        .collect();
    assert!(
        reasons.iter().all(|reason| reason.contains("recv_slots")),
        "{reasons:?}"
    );
    assert_eq!(reasons[0], reasons[1]);
}

#[test]
fn a_failure_at_any_stage_fails_the_set_frees_everything_and_a_retry_works() {
    for (generation, stage) in (1..).zip([
        Stage::Open,
        Stage::Alloc,
        Stage::Init,
        Stage::Connect,
        Stage::PostRecv,
    ]) {
        let fabric = Arc::new(Fabric::default());
        let store = MemoryStore::new();
        let roster = [0, 1, 2];
        let edges = [(0, 1), (0, 2), (1, 2)];
        fabric.fail_next(stage);
        let scoped = |g: u64| ScopedStore::new(store.clone(), format!("{g}/"));
        let builders = roster
            .iter()
            .map(|&me| member(me, &roster, generation, &edges))
            .collect();
        let results = run_all(&fabric, &Shared(Arc::new(scoped(generation))), builders, cx);
        assert!(results.iter().all(Result::is_err), "{stage:?}: {results:?}");
        assert_eq!(fabric.live_links(), 0, "{stage:?}");
        let retry = generation + 100;
        let builders = roster
            .iter()
            .map(|&me| member(me, &roster, retry, &edges))
            .collect();
        sets(run_all(
            &fabric,
            &Shared(Arc::new(scoped(retry))),
            builders,
            cx,
        ));
    }
}

/// A shareable store, for `run_all`.
struct Shared<S>(Arc<S>);

impl<S> Clone for Shared<S> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<S: Store> Store for Shared<S> {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        self.0.set(key, value, cx)
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        self.0.try_get(key, cx)
    }
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        self.0.wait_any(keys, cx)
    }
}

#[test]
fn a_member_that_never_shows_up_fails_the_others_at_their_deadline() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]),
        member(1, &roster, 1, &[(0, 1)]),
    ];
    let short = || SetupContext::new(Some(Instant::now() + Duration::from_millis(300)), None);
    let results = run_all(&fabric, &MemoryStore::new(), builders, short);
    assert!(results.iter().all(Result::is_err), "{results:?}");
    assert_eq!(fabric.live_links(), 0);
}

/// Hosts a store for `roster`; returns the host and its address.
fn host(roster: &[u64], generation: u64) -> (TcpStoreHost, SocketAddr) {
    let host = TcpStoreHost::bind(
        TcpListener::bind("127.0.0.1:0").unwrap(),
        "test",
        generation,
        roster,
    )
    .unwrap();
    let addr = host.local_addr();
    (host, addr)
}

/// Runs `builders` each over its own joined `TcpStore` at `addr`; members
/// in `vanish` join and then disappear (their store dropped unleft).
fn run_hosted(
    fabric: &Arc<Fabric>,
    addr: SocketAddr,
    generation: u64,
    builders: Vec<ChannelSetBuilder>,
    vanish: &[u64],
) -> Vec<Built> {
    for &id in vanish {
        drop(TcpStore::join(addr, "test", generation, id, &cx()).unwrap());
    }
    let handles: Vec<_> = builders
        .into_iter()
        .map(|builder| {
            let fabric = Arc::clone(fabric);
            thread::spawn(move || {
                let store = TcpStore::join(addr, "test", generation, builder.id, &cx()).unwrap();
                // No deadline: a loss must be what ends a wait.
                builder.connect(&mut fabric.backend(), &store, &SetupContext::default())
            })
        })
        .collect();
    handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .collect()
}

#[test]
fn a_hosted_set_connects() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2), (1, 2)];
    let (_host, addr) = host(&roster, 3);
    let builders = roster
        .iter()
        .map(|&me| member(me, &roster, 3, &edges))
        .collect();
    let mut sets = sets(run_hosted(&fabric, addr, 3, builders, &[]));
    round_trip(&sets[0].take(2).unwrap(), &sets[2].take(0).unwrap());
}

#[test]
fn a_lost_member_fails_the_others_promptly_without_a_deadline() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let (_host, addr) = host(&roster, 3);
    let started = Instant::now();
    let builders = vec![
        member(0, &roster, 3, &[(0, 1), (0, 2)]),
        member(1, &roster, 3, &[(0, 1)]),
    ];
    let results = run_hosted(&fabric, addr, 3, builders, &[2]);
    assert!(results.iter().all(Result::is_err), "{results:?}");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn a_lost_leader_fails_the_others_promptly_without_a_deadline() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let (_host, addr) = host(&roster, 3);
    let builders = vec![
        member(1, &roster, 3, &[(1, 2)]),
        member(2, &roster, 3, &[(1, 2)]),
    ];
    let results = run_hosted(&fabric, addr, 3, builders, &[0]);
    for result in &results {
        std::assert_matches!(result, Err(Error::Aborted(reason)) if reason.contains("member 0"), "{results:?}");
    }
}

/// A store whose `decision` reads (and waits, the monitor's included) fail
/// for one member, and whose writes of `decision` lose their
/// acknowledgement.
#[derive(Clone)]
struct Blind {
    inner: MemoryStore,
    lose_ack: bool,
    unreadable: bool,
}

impl Store for Blind {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        self.inner.set(key, value, cx)?;
        if key == "decision" && self.lose_ack {
            return Err(Error::SideChannel(
                std::io::ErrorKind::ConnectionReset.into(),
            ));
        }
        Ok(())
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        if key == "decision" && self.unreadable {
            return Err(Error::SideChannel(
                std::io::ErrorKind::ConnectionReset.into(),
            ));
        }
        self.inner.try_get(key, cx)
    }
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        let found = self.inner.wait_any(keys, cx)?;
        if self.unreadable && keys[found.0] == "decision" {
            // The decision exists, but no wait (the monitor's included) sees it.
            return Err(Error::SideChannel(
                std::io::ErrorKind::ConnectionReset.into(),
            ));
        }
        Ok(found)
    }
}

#[test]
fn a_member_that_voted_ok_but_cannot_learn_the_decision_reports_an_unknown_outcome() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let store = MemoryStore::new();
    let blind = Blind {
        inner: store.clone(),
        lose_ack: false,
        unreadable: true,
    };
    let leader = {
        let (fabric, store) = (Arc::clone(&fabric), store.clone());
        thread::spawn(move || {
            member(0, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &store, &cx())
        })
    };
    let follower = member(1, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &blind, &cx());
    std::assert_matches!(follower, Err(Error::OutcomeUnknown(_)));
    // The leader committed; its channel to the unknown member then faults.
    let mut set = leader.join().unwrap().unwrap();
    let channel = set.take(1).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    while channel.check().is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(5));
    }
    assert!(channel.check().is_err());
}

#[test]
fn a_leader_that_cannot_confirm_its_commit_reports_an_unknown_outcome() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let store = MemoryStore::new();
    let lossy = Blind {
        inner: store.clone(),
        lose_ack: true,
        unreadable: true,
    };
    let follower = {
        let (fabric, store) = (Arc::clone(&fabric), store.clone());
        thread::spawn(move || {
            member(1, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &store, &cx())
        })
    };
    let leader = member(0, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &lossy, &cx());
    std::assert_matches!(leader, Err(Error::OutcomeUnknown(_)));
    // The commit did land: the follower has its channel.
    assert!(follower.join().unwrap().is_ok());
}

#[test]
fn a_member_on_the_winning_roster_with_another_roster_fails_everyone() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let first = member(0, &[0, 1], 1, &[(0, 1)]);
    let leader = {
        let (fabric, store) = (Arc::clone(&fabric), store.clone());
        thread::spawn(move || first.connect(&mut fabric.backend(), &store, &cx()))
    };
    // Let member 0 publish the roster first.
    store.wait_any(&["roster"], &cx()).unwrap();
    let other = member(1, &[0, 1, 2], 1, &[(0, 1)]).connect(&mut fabric.backend(), &store, &cx());
    std::assert_matches!(other, Err(Error::Aborted(_)));
    std::assert_matches!(leader.join().unwrap(), Err(Error::Aborted(_)));
}

#[test]
fn a_disjoint_roster_alone_is_rejected() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    store
        .set("roster", &encode_roster(SET_PROTOCOL, 1, &[0, 1]), &cx())
        .unwrap();
    let outsider = member(5, &[5], 1, &[]).connect(&mut fabric.backend(), &store, &cx());
    std::assert_matches!(outsider, Err(Error::Protocol(_)));
}

#[test]
fn a_member_cancelled_before_its_intent_fails_the_set_without_deadlines() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let roster = [0, 1];
    let leader = {
        let (fabric, store) = (Arc::clone(&fabric), store.clone());
        thread::spawn(move || {
            member(0, &roster, 1, &[(0, 1)]).connect(
                &mut fabric.backend(),
                &store,
                &SetupContext::default(),
            )
        })
    };
    let token = CancelToken::new();
    token.cancel();
    let cancelled = member(1, &roster, 1, &[(0, 1)]).connect(
        &mut fabric.backend(),
        &store,
        &SetupContext::new(None, Some(token)),
    );
    assert!(cancelled.is_err());
    std::assert_matches!(leader.join().unwrap(), Err(Error::Aborted(reason)) if reason.contains("member 1"));
}

#[test]
fn a_set_from_a_config_connects_every_rank() {
    let fabric = Arc::new(Fabric::default());
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let devices =
        r#"[[null, "rdma_en0", "rdma_en1"], ["rdma_en0", null, null], ["rdma_en1", null, null]]"#;
    let handles: Vec<_> = (0..3_usize)
        .map(|rank| {
            let (fabric, addr) = (Arc::clone(&fabric), addr.clone());
            thread::spawn(move || {
                let config = Config::new(rank, Config::parse_devices(devices).unwrap())
                    .unwrap()
                    .with_coordinator(addr);
                let peers: &[u64] = if rank == 0 { &[1, 2] } else { &[0] };
                peers
                    .iter()
                    .fold(ChannelSet::from_config(&config, 1), |builder, &peer| {
                        builder.peer(peer, ChannelOptions::default())
                    })
                    .connect(&mut fabric.backend(), &cx())
            })
        })
        .collect();
    let mut sets: Vec<_> = handles
        .into_iter()
        .map(|h| h.join().unwrap().unwrap())
        .collect();
    round_trip(&sets[0].take(2).unwrap(), &sets[2].take(0).unwrap());
    round_trip(&sets[1].take(0).unwrap(), &sets[0].take(1).unwrap());
}

/// Waits up to 5 s for somebody to dial `listener`, and leaves them there.
fn is_dialled(listener: &TcpListener) -> bool {
    let mut waiting = libc::pollfd {
        fd: listener.as_raw_fd(),
        events: libc::POLLIN,
        revents: 0,
    };
    // SAFETY: `waiting` is one valid pollfd, and `listener` outlives the call.
    let ready = unsafe { libc::poll(&raw mut waiting, 1, 5000) };
    ready == 1 && waiting.revents & libc::POLLIN != 0
}

/// Two sets at once, each on a port that the system chose and that stays
/// bound from then on. The other rank dials before rank 0 hosts anything.
#[test]
fn rank_0_hosts_on_a_listener_that_it_is_given() {
    let fabric = Arc::new(Fabric::default());
    let set = |rank: usize, addr: SocketAddr, generation| {
        let devices = Config::parse_devices(r#"[[null, "rdma_en0"], ["rdma_en0", null]]"#);
        let config = Config::new(rank, devices.unwrap())
            .unwrap()
            .with_coordinator(addr.to_string());
        ChannelSet::from_config(&config, generation)
            .peer(1 - rank as u64, ChannelOptions::default())
    };

    thread::scope(|scope| {
        for generation in [1, 2] {
            let fabric = &fabric;
            scope.spawn(move || {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                let addr = listener.local_addr().unwrap();
                let other = scope
                    .spawn(move || set(1, addr, generation).connect(&mut fabric.backend(), &cx()));
                assert!(is_dialled(&listener), "nobody dialled");

                let own = set(0, addr, generation).listener(listener);
                let mut own = own.connect(&mut fabric.backend(), &cx()).unwrap();
                let mut other = other.join().unwrap().unwrap();
                round_trip(&own.take(1).unwrap(), &other.take(0).unwrap());
                // Nothing of the store outlives connecting.
                TcpListener::bind(addr).unwrap();
            });
        }
    });
}

/// A store with faults injected per key.
struct Hooked<S> {
    inner: S,
    /// For `set`: `Some(applied)` fails it, after applying it if `applied`.
    fail_set: fn(&str) -> Option<bool>,
    /// Fails `try_get`.
    fail_get: fn(&str) -> bool,
    /// Fails `wait_any` (once `decision` exists in the inner store).
    fail_wait: fn(&[&str]) -> bool,
    /// Runs after a successful `wait_any`, with the key returned.
    after_wait: Box<dyn Fn(&str) + Send + Sync>,
    /// Delays `set` by 2 s.
    slow_set: fn(&str) -> bool,
}

impl<S: Store> Hooked<S> {
    fn new(inner: S) -> Self {
        Self {
            inner,
            fail_set: |_| None,
            fail_get: |_| false,
            fail_wait: |_| false,
            after_wait: Box::new(|_| {}),
            slow_set: |_| false,
        }
    }
}

fn reset() -> Error {
    Error::SideChannel(std::io::ErrorKind::ConnectionReset.into())
}

impl<S: Store> Store for Hooked<S> {
    fn set(&self, key: &str, value: &[u8], cx: &SetupContext) -> Result<()> {
        if (self.slow_set)(key) {
            thread::sleep(Duration::from_secs(2));
        }
        match (self.fail_set)(key) {
            None => self.inner.set(key, value, cx),
            Some(applied) => {
                if applied {
                    self.inner.set(key, value, cx)?;
                }
                Err(reset())
            }
        }
    }
    fn try_get(&self, key: &str, cx: &SetupContext) -> Result<Option<Vec<u8>>> {
        if (self.fail_get)(key) {
            return Err(reset());
        }
        self.inner.try_get(key, cx)
    }
    fn wait_any(&self, keys: &[&str], cx: &SetupContext) -> Result<(usize, Vec<u8>)> {
        if (self.fail_wait)(keys) {
            // Fails once the decision exists, so the monitor saw it first.
            self.inner.wait_any(&["decision"], cx)?;
            thread::sleep(Duration::from_millis(100));
            return Err(reset());
        }
        let found = self.inner.wait_any(keys, cx)?;
        (self.after_wait)(keys[found.0]);
        Ok(found)
    }
    fn leave(&self, clean: bool) {
        self.inner.leave(clean);
    }
    fn session(&self) -> Option<(u64, u64)> {
        self.inner.session()
    }
}

/// Runs `leader` and `follower` (each on its own thread) over their stores,
/// with no deadline; fails the test if either takes over 10 s.
fn pair_on<S0: Store + 'static, S1: Store + 'static>(
    fabric: &Arc<Fabric>,
    (leader, leader_cx): (S0, SetupContext),
    follower: S1,
) -> (Built, Built) {
    let roster = [0, 1];
    let (done, finished) = std::sync::mpsc::channel();
    for (id, store, cx) in [
        (0, Box::new(leader) as Box<dyn Store>, leader_cx),
        (1, Box::new(follower), SetupContext::default()),
    ] {
        let (fabric, done) = (Arc::clone(fabric), done.clone());
        thread::spawn(move || {
            let built =
                member(id, &roster, 3, &[(0, 1)]).connect(&mut fabric.backend(), &*store, &cx);
            let _ = done.send((id, built));
        });
    }
    let mut results = [None, None];
    for _ in 0..2 {
        let (id, built) = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a member hung");
        results[usize::try_from(id).unwrap()] = Some(built);
    }
    let [Some(leader), Some(follower)] = results else {
        unreachable!()
    };
    (leader, follower)
}

fn joined(addr: SocketAddr, id: u64) -> TcpStore {
    TcpStore::join(addr, "test", 3, id, &cx()).unwrap()
}

#[test]
fn a_vote_that_never_landed_leaves_the_follower_unknown_and_fails_the_leader_promptly() {
    let fabric = Arc::new(Fabric::default());
    let (_host, addr) = host(&[0, 1], 3);
    let mut follower = Hooked::new(joined(addr, 1));
    follower.fail_set = |key| (key == "vote/1").then_some(false);
    follower.fail_get = |key| key == "vote/1";
    let (leader, follower) = pair_on(
        &fabric,
        (joined(addr, 0), SetupContext::default()),
        follower,
    );
    std::assert_matches!(follower, Err(Error::OutcomeUnknown(_)));
    std::assert_matches!(leader, Err(Error::Aborted(reason)) if reason.contains("member 1"));
}

#[test]
fn a_vote_whose_acknowledgement_was_lost_still_commits() {
    let fabric = Arc::new(Fabric::default());
    let (_host, addr) = host(&[0, 1], 3);
    let mut follower = Hooked::new(joined(addr, 1));
    follower.fail_set = |key| (key == "vote/1").then_some(true);
    let (leader, follower) = pair_on(
        &fabric,
        (joined(addr, 0), SetupContext::default()),
        follower,
    );
    assert!(
        leader.is_ok() && follower.is_ok(),
        "{leader:?} {follower:?}"
    );
}

#[test]
fn a_follower_uses_the_commit_its_monitor_saw_when_its_own_read_fails() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let mut follower = Hooked::new(store.clone());
    follower.fail_wait = |keys| keys.len() == 2 && keys[0] == "decision";
    follower.fail_get = |key| key == "decision";
    let (leader, follower) = pair_on(&fabric, (store, SetupContext::default()), follower);
    assert!(
        leader.is_ok() && follower.is_ok(),
        "{leader:?} {follower:?}"
    );
}

#[test]
fn a_leader_cancelled_after_the_last_vote_decides_fail() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let token = CancelToken::new();
    let mut leader = Hooked::new(store.clone());
    leader.after_wait = {
        let token = token.clone();
        Box::new(move |key| {
            if key == "vote/1" {
                token.cancel();
            }
        })
    };
    let (leader, follower) = pair_on(
        &fabric,
        (leader, SetupContext::new(None, Some(token))),
        store,
    );
    std::assert_matches!(leader, Err(Error::Aborted(_)));
    std::assert_matches!(follower, Err(Error::Aborted(reason)) if reason.contains("cancelled"));
}

#[test]
fn a_store_host_gone_between_requests_fails_members_without_a_deadline() {
    let fabric = Arc::new(Fabric::default());
    let (host, addr) = host(&[0, 1], 3);
    let (a, b) = (joined(addr, 0), joined(addr, 1));
    drop(host);
    let (a, b) = pair_on(&fabric, (a, SetupContext::default()), b);
    assert!(a.is_err() && b.is_err(), "{a:?} {b:?}");
}

#[test]
fn a_later_edge_spawn_failure_stops_an_edge_blocked_in_accept() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2)];
    let (done, finished) = std::sync::mpsc::channel();
    for me in roster {
        let (fabric, store, done) = (Arc::clone(&fabric), store.clone(), done.clone());
        thread::spawn(move || {
            if me == 0 {
                // The monitor, then the edge to 1; the edge to 2 fails.
                crate::control::spawn_faults::fail_after(2);
            }
            let built = member(me, &roster, 1, &edges).connect(
                &mut fabric.backend(),
                &store,
                &SetupContext::default(),
            );
            let _ = done.send(built.map(|_| ()));
        });
    }
    for _ in roster {
        let built = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a member hung");
        assert!(built.is_err());
    }
    assert_eq!(fabric.live_links(), 0);
}

#[test]
fn an_ipv6_advertised_edge_binds_ipv6() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let v6 = IpAddr::V6(Ipv6Addr::LOCALHOST);
    let builders = vec![
        ChannelSetBuilder::new(0, &roster, 1).advertise(v6).peer(
            1,
            "rdma_en0",
            ChannelOptions::default(),
        ),
        member(1, &roster, 1, &[(0, 1)]),
    ];
    let mut sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    round_trip(&sets[0].take(1).unwrap(), &sets[1].take(0).unwrap());
}

#[test]
fn another_member_s_store_session_is_rejected() {
    let fabric = Arc::new(Fabric::default());
    let (_host, addr) = host(&[0, 1], 3);
    let store = joined(addr, 1);
    let built = member(0, &[0, 1], 3, &[(0, 1)]).connect(&mut fabric.backend(), &store, &cx());
    std::assert_matches!(built, Err(Error::InvalidArgument(_)));
}

#[test]
fn a_landed_but_unconfirmed_ok_follows_the_commit_the_monitor_saw() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let mut follower = Hooked::new(store.clone());
    follower.fail_set = |key| (key == "vote/1").then_some(true);
    follower.fail_get = |key| key == "vote/1";
    let (leader, follower) = pair_on(&fabric, (store, SetupContext::default()), follower);
    assert!(
        leader.is_ok() && follower.is_ok(),
        "{leader:?} {follower:?}"
    );
}

#[test]
fn a_member_whose_failure_reports_never_land_departs_and_the_leader_moves_on() {
    let fabric = Arc::new(Fabric::default());
    let (_host, addr) = host(&[0, 1], 3);
    let mut follower = Hooked::new(joined(addr, 1));
    follower.fail_set = |key| (key != "roster").then_some(false);
    follower.fail_get = |key| key != "roster";
    let (leader, follower) = pair_on(
        &fabric,
        (joined(addr, 0), SetupContext::default()),
        follower,
    );
    assert!(follower.is_err(), "{follower:?}");
    std::assert_matches!(leader, Err(Error::Aborted(reason)) if reason.contains("member 1"));
}

#[test]
fn a_leader_cancelled_before_a_missing_vote_decides_fail_at_once() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let token = CancelToken::new();
    let mut leader = Hooked::new(store.clone());
    leader.after_wait = {
        let token = token.clone();
        // The last intent arrived: cancel before any vote is waited for.
        Box::new(move |key| {
            if key.starts_with("intent/") {
                token.cancel();
            }
        })
    };
    let mut follower = Hooked::new(store.clone());
    follower.slow_set = |key| key == "vote/1";
    let started = Instant::now();
    let (leader, follower) = pair_on(
        &fabric,
        (leader, SetupContext::new(None, Some(token))),
        follower,
    );
    assert!(
        leader.is_err() && follower.is_err(),
        "{leader:?} {follower:?}"
    );
    // The leader didn't wait out the slow vote.
    assert!(store.try_get("decision", &cx()).unwrap().is_some());
    assert!(started.elapsed() < Duration::from_secs(10));
}

#[test]
fn a_failed_edge_spawn_is_reported_as_the_cause() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2)];
    let handles: Vec<_> = roster
        .iter()
        .map(|&me| {
            let (fabric, store) = (Arc::clone(&fabric), store.clone());
            thread::spawn(move || {
                if me == 0 {
                    crate::control::spawn_faults::fail_after(2);
                }
                member(me, &roster, 1, &edges).connect(&mut fabric.backend(), &store, &cx())
            })
        })
        .collect();
    let results: Vec<_> = handles.into_iter().map(|h| h.join().unwrap()).collect();
    let reason = results[0].as_ref().unwrap_err().to_string();
    assert!(reason.contains("injected thread spawn failure"), "{reason}");
}

#[test]
fn rank_0_returns_a_failure_without_waiting_for_a_rank_that_never_joined() {
    let fabric = Arc::new(Fabric::default());
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let devices =
        r#"[[null, "rdma_en0", "rdma_en1"], ["rdma_en0", null, null], ["rdma_en1", null, null]]"#;
    let (done, finished) = std::sync::mpsc::channel();
    // Rank 2 never starts; rank 1 fails locally; no deadlines.
    for rank in 0..2_usize {
        let (fabric, addr, done) = (Arc::clone(&fabric), addr.clone(), done.clone());
        thread::spawn(move || {
            let config = Config::new(rank, Config::parse_devices(devices).unwrap())
                .unwrap()
                .with_coordinator(addr);
            let mut builder = ChannelSet::from_config(&config, 1);
            if rank == 1 {
                builder = builder.local_error("rank 1 can't");
            }
            let built = builder.connect(&mut fabric.backend(), &SetupContext::default());
            let _ = done.send(built.map(|_| ()));
        });
    }
    for _ in 0..2 {
        let built = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a rank hung");
        assert!(built.is_err());
    }
}

#[test]
fn a_leader_whose_commit_is_unconfirmed_follows_the_commit_its_monitor_saw() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let store = MemoryStore::new();
    let mut leader = Hooked::new(store.clone());
    leader.fail_set = |key| (key == "decision").then_some(true);
    leader.fail_get = |key| key == "decision";
    let follower = {
        let (fabric, store) = (Arc::clone(&fabric), store.clone());
        thread::spawn(move || {
            member(1, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &store, &cx())
        })
    };
    let leader = member(0, &roster, 1, &[(0, 1)]).connect(&mut fabric.backend(), &leader, &cx());
    assert!(leader.is_ok() && follower.join().unwrap().is_ok());
}

#[test]
fn a_member_whose_fail_signal_never_lands_departs_even_if_its_fail_vote_did() {
    let fabric = Arc::new(Fabric::default());
    let (_host, addr) = host(&[0, 1], 3);
    let mut follower = Hooked::new(joined(addr, 1));
    follower.fail_set = |key| (key == "intent/1" || key == "fail/1").then_some(false);
    follower.fail_get = |key| key == "intent/1" || key == "fail/1";
    let (leader, follower) = pair_on(
        &fabric,
        (joined(addr, 0), SetupContext::default()),
        follower,
    );
    assert!(follower.is_err(), "{follower:?}");
    std::assert_matches!(leader, Err(Error::Aborted(reason)) if reason.contains("member 1"));
}

#[test]
fn a_leader_cancelled_while_waiting_for_a_vote_decides_fail_at_once() {
    let fabric = Arc::new(Fabric::default());
    let store = MemoryStore::new();
    let token = CancelToken::new();
    let mut follower = Hooked::new(store.clone());
    follower.slow_set = |key| key == "vote/1";
    let canceller = {
        let token = token.clone();
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(500));
            token.cancel();
        })
    };
    let started = Instant::now();
    let roster = [0, 1];
    let follower = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || {
            member(1, &roster, 1, &[(0, 1)]).connect(
                &mut fabric.backend(),
                &follower,
                &SetupContext::default(),
            )
        })
    };
    let leader = member(0, &roster, 1, &[(0, 1)]).connect(
        &mut fabric.backend(),
        &store,
        &SetupContext::new(None, Some(token)),
    );
    // Decided before the slow vote (2 s) could arrive.
    assert!(
        started.elapsed() < Duration::from_millis(1800),
        "{:?}",
        started.elapsed()
    );
    std::assert_matches!(leader, Err(Error::Aborted(_)));
    assert!(follower.join().unwrap().is_err());
    canceller.join().unwrap();
}

#[test]
fn a_rank_starting_after_an_early_failure_fails_at_its_deadline_and_a_retry_works() {
    let fabric = Arc::new(Fabric::default());
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let devices =
        r#"[[null, "rdma_en0", "rdma_en1"], ["rdma_en0", null, null], ["rdma_en1", null, null]]"#;
    let attempt = |generation: u64, late: bool, fail: bool| {
        let (done, finished) = std::sync::mpsc::channel();
        let rank_0_returned = Arc::new(Barrier::new(2));
        for rank in 0..3_usize {
            let (fabric, addr, done) = (Arc::clone(&fabric), addr.clone(), done.clone());
            let rank_0_returned = Arc::clone(&rank_0_returned);
            thread::spawn(move || {
                if late && rank == 2 {
                    rank_0_returned.wait();
                }
                let config = Config::new(rank, Config::parse_devices(devices).unwrap())
                    .unwrap()
                    .with_coordinator(addr);
                let peers: &[u64] = if rank == 0 { &[1, 2] } else { &[0] };
                let mut builder = peers
                    .iter()
                    .fold(ChannelSet::from_config(&config, generation), |b, &peer| {
                        b.peer(peer, ChannelOptions::default())
                    });
                if fail && rank == 1 {
                    builder = builder.local_error("rank 1 can't");
                }
                let deadline =
                    SetupContext::new(Some(Instant::now() + Duration::from_secs(2)), None);
                let built = builder.connect(&mut fabric.backend(), &deadline);
                if late && rank == 0 {
                    rank_0_returned.wait();
                }
                let _ = done.send((rank, built.map(|_| ())));
            });
        }
        let mut results: Vec<_> = (0..3)
            .map(|_| {
                finished
                    .recv_timeout(Duration::from_secs(10))
                    .expect("a rank hung")
            })
            .collect();
        results.sort_by_key(|(rank, _)| *rank);
        results
            .into_iter()
            .map(|(_, built)| built)
            .collect::<Vec<_>>()
    };
    // Rank 1 fails at once, so rank 0 returns; rank 2 starts after that and
    // retries its join until its deadline.
    let first = attempt(1, true, true);
    assert!(first[..2].iter().all(Result::is_err), "{first:?}");
    std::assert_matches!(&first[2], Err(Error::TimedOut(_)));
    // The next generation reuses the same coordinator address.
    let retried = attempt(2, false, false);
    assert!(retried.iter().all(Result::is_ok), "{retried:?}");
}

/// Waits up to 5 s for `channel` to fault.
fn faults(channel: &Channel<FakeLink>) -> bool {
    let deadline = Instant::now() + Duration::from_secs(5);
    while channel.check().is_ok() && Instant::now() < deadline {
        thread::sleep(Duration::from_millis(2));
    }
    channel.check().is_err()
}

#[test]
fn a_shared_domain_takes_down_a_member_s_other_channels_and_their_peers_hear() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2), (1, 2)];
    let domain = FailureDomain::new();
    let builders = roster
        .iter()
        .map(|&me| {
            let builder = member(me, &roster, 1, &edges);
            // Only member 0 shares fate across its channels.
            if me == 0 {
                builder.failure_domain(&domain)
            } else {
                builder
            }
        })
        .collect();
    let mut sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let (zero_one, zero_two) = (sets[0].take(1).unwrap(), sets[0].take(2).unwrap());
    let (two_zero, one_two, two_one) = (
        sets[2].take(0).unwrap(),
        sets[1].take(2).unwrap(),
        sets[2].take(1).unwrap(),
    );
    zero_one.abort_handle().abort("test");
    assert!(faults(&zero_two), "member 0's other channel");
    assert!(faults(&two_zero), "its peer heard");
    assert!(domain.check().is_err());
    // Outside the domain, nothing changed.
    round_trip(&one_two, &two_one);
}

#[test]
fn a_failed_set_never_touches_its_domain() {
    let fabric = Arc::new(Fabric::default());
    let domain = FailureDomain::new();
    // A live member of the domain, from an earlier set.
    let roster = [0, 1];
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]).failure_domain(&domain),
        member(1, &roster, 1, &[(0, 1)]),
    ];
    let mut live = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let (a, b) = (live[0].take(1).unwrap(), live[1].take(0).unwrap());
    // A set that fails (an asymmetric edge), joined to the same domain.
    let builders = vec![
        member(0, &roster, 2, &[(0, 1)]).failure_domain(&domain),
        ChannelSetBuilder::new(1, &roster, 2).advertise(LOCAL),
    ];
    assert!(
        run_all(&fabric, &MemoryStore::new(), builders, cx)
            .iter()
            .all(Result::is_err)
    );
    assert!(domain.check().is_ok());
    round_trip(&a, &b);
}

#[test]
fn a_clean_close_leaves_the_domain_and_a_drain_timeout_poisons_it() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let clean = FailureDomain::new();
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]).failure_domain(&clean),
        member(1, &roster, 1, &[(0, 1)]),
    ];
    let mut built = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let (a, b) = (built[0].take(1).unwrap(), built[1].take(0).unwrap());
    let soon = Some(Instant::now() + Duration::from_secs(5));
    let stale = a.abort_handle();
    let closing = thread::spawn(move || b.close(soon));
    a.close(soon).unwrap();
    closing.join().unwrap().unwrap();
    assert!(clean.check().is_ok());
    // A stale handle on the closed channel can't reach the domain.
    stale.abort("late");
    assert!(clean.check().is_ok());

    let poisoned = FailureDomain::new();
    let builders = vec![
        member(0, &roster, 2, &[(0, 1)]).failure_domain(&poisoned),
        member(1, &roster, 2, &[(0, 1)]),
    ];
    let mut built = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let (a, _b) = (built[0].take(1).unwrap(), built[1].take(0).unwrap());
    fabric.hold_completions(true);
    a.try_send(0, b"stuck").unwrap();
    std::assert_matches!(
        a.close(Some(Instant::now() + Duration::from_millis(50))),
        Err(Error::TimedOut(_))
    );
    fabric.hold_completions(false);
    assert!(poisoned.check().is_err());
}

#[test]
fn a_committed_set_joining_a_faulted_domain_returns_faulted_channels() {
    let fabric = Arc::new(Fabric::default());
    let domain = FailureDomain::new();
    domain.abort("already down");
    let roster = [0, 1];
    let builders = vec![
        member(0, &roster, 1, &[(0, 1)]).failure_domain(&domain),
        member(1, &roster, 1, &[(0, 1)]),
    ];
    let mut built = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    let (a, b) = (built[0].take(1).unwrap(), built[1].take(0).unwrap());
    std::assert_matches!(a.check(), Err(Error::Aborted(reason)) if reason.contains("already down"));
    assert!(faults(&b));
}

/// Edges over in-process Unix socket pairs, keyed by edge.
#[allow(clippy::unwrap_in_result, reason = "test double")]
#[derive(Default)]
struct UnixEdges(std::sync::Mutex<std::collections::HashMap<Edge, std::os::unix::net::UnixStream>>);

#[allow(clippy::unwrap_in_result, reason = "test double")]
impl EdgeTransport for UnixEdges {
    fn listen(&self, edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)> {
        let (ours, theirs) = std::os::unix::net::UnixStream::pair()?;
        self.0.lock().unwrap().insert(edge, theirs);
        Ok((
            format!("{}-{}", edge.low, edge.high).into_bytes(),
            Box::new(crate::control::Ready(ours)),
        ))
    }

    fn dial(&self, edge: Edge, address: &[u8]) -> Result<Box<dyn Rendezvous>> {
        assert_eq!(address, format!("{}-{}", edge.low, edge.high).as_bytes());
        let theirs = self
            .0
            .lock()
            .unwrap()
            .remove(&edge)
            .expect("listened first");
        Ok(Box::new(crate::control::Ready(theirs)))
    }
}

#[test]
fn a_custom_edge_transport_connects_a_triangle() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let edges = [(0, 1), (0, 2), (1, 2)];
    let transport = Arc::new(UnixEdges::default());
    let builders = roster
        .iter()
        .map(|&me| {
            let shared = SharedEdges(Arc::clone(&transport));
            ChannelSetBuilder::new(me, &roster, 1)
                .transport(shared)
                .peer_list(me, &edges)
        })
        .collect();
    let mut sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    round_trip(&sets[0].take(2).unwrap(), &sets[2].take(0).unwrap());
    round_trip(&sets[1].take(2).unwrap(), &sets[2].take(1).unwrap());
}

/// One transport shared by the in-process members.
struct SharedEdges<T>(Arc<T>);

impl<T: EdgeTransport> EdgeTransport for SharedEdges<T> {
    fn listen(&self, edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)> {
        self.0.listen(edge)
    }
    fn dial(&self, edge: Edge, address: &[u8]) -> Result<Box<dyn Rendezvous>> {
        self.0.dial(edge, address)
    }
}

trait PeerList {
    fn peer_list(self, me: u64, edges: &[(u64, u64)]) -> Self;
}

impl PeerList for ChannelSetBuilder {
    fn peer_list(self, me: u64, edges: &[(u64, u64)]) -> Self {
        edges
            .iter()
            .filter_map(|&(a, b)| (a == me).then_some(b).or((b == me).then_some(a)))
            .fold(self, |builder, peer| {
                builder.peer(peer, "rdma_en0", ChannelOptions::default())
            })
    }
}

/// The member at the higher end of both its edges: its edge to 0 never
/// connects, and dialling its edge to 1 panics.
struct PanickingDial(TcpListener);

impl EdgeTransport for PanickingDial {
    fn listen(&self, _edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)> {
        Err(Error::InvalidArgument("only dials".into()))
    }
    fn dial(&self, edge: Edge, _address: &[u8]) -> Result<Box<dyn Rendezvous>> {
        assert_ne!(edge.low, 1, "a transport's dial panicked");
        // Waits for a connection nobody makes, until cancelled.
        Ok(Box::new(crate::control::TcpAccept(self.0.try_clone()?)))
    }
}

#[test]
fn a_panicking_dial_stops_a_sibling_waiting_for_its_peer() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1, 2];
    let edges = [(0, 2), (1, 2)];
    let store = MemoryStore::new();
    let (done, finished) = std::sync::mpsc::channel();
    for me in roster {
        let (fabric, store, done) = (Arc::clone(&fabric), store.clone(), done.clone());
        thread::spawn(move || {
            let mut builder = member(me, &roster, 1, &edges);
            if me == 2 {
                let listener = TcpListener::bind("127.0.0.1:0").unwrap();
                builder = builder.transport(PanickingDial(listener));
            }
            let built = builder.connect(&mut fabric.backend(), &store, &SetupContext::default());
            let _ = done.send(built.map(|_| ()));
        });
    }
    for _ in roster {
        let built = finished
            .recv_timeout(Duration::from_secs(10))
            .expect("a member hung");
        assert!(built.is_err());
    }
}

/// Publishes a fixed address, which the dialling end must get unchanged.
struct FixedAddress(UnixEdges, Vec<u8>);

impl EdgeTransport for FixedAddress {
    fn listen(&self, edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)> {
        let (_, rendezvous) = self.0.listen(edge)?;
        Ok((self.1.clone(), rendezvous))
    }
    fn dial(&self, edge: Edge, address: &[u8]) -> Result<Box<dyn Rendezvous>> {
        assert_eq!(address, self.1);
        self.0
            .dial(edge, format!("{}-{}", edge.low, edge.high).as_bytes())
    }
}

#[test]
fn a_transport_s_address_reaches_the_other_end_byte_for_byte() {
    let fabric = Arc::new(Fabric::default());
    let roster = [0, 1];
    let transport = Arc::new(FixedAddress(
        UnixEdges::default(),
        vec![0xFF, 0, 0xC3, 0x28, 1],
    ));
    let builders = roster
        .iter()
        .map(|&me| member(me, &roster, 1, &[(0, 1)]).transport(SharedEdges(Arc::clone(&transport))))
        .collect();
    let mut sets = sets(run_all(&fabric, &MemoryStore::new(), builders, cx));
    round_trip(&sets[0].take(1).unwrap(), &sets[1].take(0).unwrap());
}

#[test]
fn members_of_different_set_protocol_versions_all_fail_without_a_deadline() {
    // Either member publishes the roster first, and either leads. The
    // generation equals the newer version, which must not be confused with it.
    let generation = u64::from(SET_PROTOCOL);
    for first in [0_u64, 1] {
        for old in [0_u64, 1] {
            let fabric = Arc::new(Fabric::default());
            let store = MemoryStore::new();
            let (done, finished) = std::sync::mpsc::channel();
            for me in [first, 1 - first] {
                let (fabric, store, done) = (Arc::clone(&fabric), store.clone(), done.clone());
                thread::spawn(move || {
                    if me != first {
                        store.wait_any(&["roster"], &cx()).unwrap();
                    }
                    let mut builder = member(me, &[0, 1], generation, &[(0, 1)]);
                    if me == old {
                        builder.version = 1;
                    }
                    let built =
                        builder.connect(&mut fabric.backend(), &store, &SetupContext::default());
                    let _ = done.send(built.map(|_| ()));
                });
            }
            for _ in 0..2 {
                let built = finished
                    .recv_timeout(Duration::from_secs(10))
                    .expect("a member hung");
                let reason = built.unwrap_err().to_string();
                assert!(reason.contains("different protocol versions"), "{reason}");
            }
            assert_eq!(fabric.live_links(), 0);
        }
    }
}
