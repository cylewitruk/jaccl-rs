//! Failure domains on bare failure latches.

use std::thread;

use super::*;

fn failure() -> Arc<Failure> {
    Arc::new(Failure::default())
}

#[test]
fn a_member_s_fault_aborts_the_others_once() {
    let domain = FailureDomain::new();
    let (a, b, c) = (failure(), failure(), failure());
    let _members = [
        join(&domain, &a, "peer 1"),
        join(&domain, &b, "peer 2"),
        join(&domain, &c, "peer 3"),
    ];
    a.abort("boom");
    std::assert_matches!(a.check(), Err(Error::Aborted(reason)) if reason == "boom");
    for other in [&b, &c] {
        std::assert_matches!(other.check(), Err(Error::Aborted(reason)) if reason.contains("peer 1 faulted: boom"));
    }
    std::assert_matches!(domain.check(), Err(Error::Aborted(reason)) if reason.contains("peer 1"));
}

#[test]
fn aborting_the_domain_aborts_every_member_and_later_joiners() {
    let domain = FailureDomain::new();
    let a = failure();
    let _member = join(&domain, &a, "peer 1");
    domain.abort("shutting down");
    assert!(a.check().is_err());
    let late = failure();
    let _late = join(&domain, &late, "peer 2");
    std::assert_matches!(late.check(), Err(Error::Aborted(reason)) if reason.contains("shutting down"));
}

#[test]
fn a_fault_from_before_joining_is_replayed() {
    let domain = FailureDomain::new();
    let (early, other) = (failure(), failure());
    let _other = join(&domain, &other, "peer 2");
    early.abort("before");
    let _early = join(&domain, &early, "peer 1");
    std::assert_matches!(other.check(), Err(Error::Aborted(reason)) if reason.contains("peer 1 faulted: before"));
}

#[test]
fn a_member_that_left_cannot_fault_the_domain() {
    let domain = FailureDomain::new();
    let (gone, stays) = (failure(), failure());
    let membership = join(&domain, &gone, "peer 1");
    let _stays = join(&domain, &stays, "peer 2");
    drop(membership);
    // A stale abort handle on the channel that left.
    gone.abort("late");
    assert!(stays.check().is_ok());
    assert!(domain.check().is_ok());
}

#[test]
fn joining_while_another_member_faults_never_misses_the_fault() {
    for _ in 0..200 {
        let domain = FailureDomain::new();
        let first = failure();
        let _first = join(&domain, &first, "peer 1");
        let joiner = failure();
        // Still a member once the abort has run.
        let _joined = thread::scope(|scope| {
            scope.spawn(|| first.abort("race"));
            join(&domain, &joiner, "peer 2")
        });
        assert!(joiner.check().is_err());
    }
}

#[test]
fn a_fault_latched_while_leaving_still_reaches_the_domain() {
    use std::sync::mpsc;

    let domain = FailureDomain::new();
    let (leaving, stays) = (failure(), failure());
    let membership = join(&domain, &leaving, "peer 1");
    let _stays = join(&domain, &stays, "peer 2");
    // The abort's thread latches the fault, then is held up telling the
    // peer, before the domain's hook runs.
    let (latched, wait_latched) = mpsc::channel();
    let (release, wait_release) = mpsc::channel();
    let wait_release = std::sync::Mutex::new(wait_release);
    leaving.on_fault(Box::new(move |_| {
        latched.send(()).unwrap();
        wait_release.lock().unwrap().recv().unwrap();
    }));
    let heard = thread::scope(|scope| {
        scope.spawn(|| leaving.abort("boom"));
        wait_latched.recv().unwrap();
        // The channel closes meanwhile.
        drop(membership);
        let heard = stays.check();
        // Released before anything is asserted, so a failure can't hang.
        release.send(()).unwrap();
        heard
    });
    std::assert_matches!(heard, Err(Error::Aborted(reason)) if reason.contains("peer 1 faulted: boom"));
    std::assert_matches!(domain.check(), Err(Error::Aborted(reason)) if reason.contains("boom"));
}
