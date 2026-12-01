//! Signals to the channel's driver thread, which works independently of
//! callers: it grants owed credit over TCP, sends NUDGEs for callers short
//! of credit, serves the peer's NUDGEs by draining the completion queue, and
//! runs the closing drain.

use std::sync::{Condvar, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};

use crate::cancel::Failure;
use crate::error::{Error, Result};

/// Owed credit not carried by an outgoing segment within this long is
/// granted over TCP, so a sender never waits on credit a quiet receiver
/// holds.
const GRANT_DELAY: Duration = Duration::from_micros(100);
/// How often a waiter for the drain rechecks for faults.
const RECHECK: Duration = Duration::from_millis(10);

pub struct Driver {
    inner: Mutex<Inner>,
    wake: Condvar,
}

struct Inner {
    /// Credit totals last sent to the peer.
    advertised: (u64, u64),
    /// Totals owed and when they are due.
    owed: Option<((u64, u64), Instant)>,
    /// The peer's posted total this rank is short of credit at, and the
    /// last one nudged.
    short_at: u64,
    nudged: u64,
    /// The highest posted total the peer said it is short of credit at.
    peer_short_at: Option<u64>,
    draining: bool,
    drained: bool,
    stop: bool,
}

/// What the driver thread does next.
pub struct Work {
    /// Totals to grant now.
    pub grant: Option<(u64, u64)>,
    /// A NUDGE to send, at this posted total.
    pub nudge: Option<u64>,
    /// Serve the peer's NUDGE at this posted total: drain the completion
    /// queue until this rank has posted more.
    pub serve: Option<u64>,
    /// Advance the closing drain.
    pub drain: bool,
}

impl Driver {
    pub fn new(advertised: (u64, u64)) -> Self {
        Self {
            inner: Mutex::new(Inner {
                advertised,
                owed: None,
                short_at: 0,
                nudged: 0,
                peer_short_at: None,
                draining: false,
                drained: false,
                stop: false,
            }),
            wake: Condvar::new(),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Records that `totals` are owed. They are due now when `waiting` (the
    /// caller is about to wait) or once `halves` (half of each capacity)
    /// are owed, else [`GRANT_DELAY`] after the debt began, unless a
    /// segment carries them first.
    pub fn owe(&self, totals: (u64, u64), waiting: bool, halves: (u64, u64)) {
        let mut inner = self.lock();
        let (posted, inbox) = inner.advertised;
        if totals.0 <= posted && totals.1 <= inbox {
            inner.owed = None;
            return;
        }
        let now = waiting
            || totals.0.saturating_sub(posted) >= halves.0
            || totals.1.saturating_sub(inbox) >= halves.1;
        let at = Instant::now();
        let due = match (inner.owed, now) {
            (_, true) => at,
            (Some((_, due)), false) => due,
            (None, false) => at + GRANT_DELAY,
        };
        let sooner = inner.owed.is_none_or(|(_, before)| due < before);
        inner.owed = Some((totals, due));
        if sooner {
            self.wake.notify_all();
        }
    }

    /// A segment carried `totals` to the peer.
    pub fn carried(&self, totals: (u64, u64)) {
        let mut inner = self.lock();
        inner.advertised = (
            inner.advertised.0.max(totals.0),
            inner.advertised.1.max(totals.1),
        );
        if inner
            .owed
            .is_some_and(|(owed, _)| owed.0 <= inner.advertised.0 && owed.1 <= inner.advertised.1)
        {
            inner.owed = None;
        }
    }

    /// This rank is short of credit at the peer's posted total `at`: NUDGE
    /// the peer, once per total.
    pub fn short_of_credit(&self, at: u64) {
        let mut inner = self.lock();
        if at > inner.short_at.max(inner.nudged) {
            inner.short_at = at;
            self.wake.notify_all();
        }
    }

    /// The peer is short of credit at this rank's posted total `at`.
    pub fn peer_short_of_credit(&self, at: u64) {
        let mut inner = self.lock();
        inner.peer_short_at = Some(inner.peer_short_at.map_or(at, |before| before.max(at)));
        self.wake.notify_all();
    }

    /// This rank has posted more than `at`: a NUDGE at `at` is served.
    pub fn served(&self, at: u64) {
        let mut inner = self.lock();
        inner.peer_short_at = inner.peer_short_at.filter(|&short| short > at);
    }

    /// Starts the closing drain (idempotent).
    pub fn start_drain(&self) {
        self.lock().draining = true;
        self.wake.notify_all();
    }

    /// The drain finished: both sides sent and received DONE.
    pub fn set_drained(&self) {
        self.lock().drained = true;
        self.wake.notify_all();
    }

    /// The channel faulted: active work ends.
    pub fn fault(&self) {
        let mut inner = self.lock();
        inner.peer_short_at = None;
        inner.draining = false;
        self.wake.notify_all();
    }

    /// Wakes the driver thread to look at the drain again.
    pub fn wake(&self) {
        self.wake.notify_all();
    }

    pub fn stop(&self) {
        self.lock().stop = true;
        self.wake.notify_all();
    }

    /// Waits for the next work, or `None` once stopped. Active work (a
    /// NUDGE to serve, a drain under way) returns at once, so the thread
    /// keeps polling until it is done.
    pub fn next(&self) -> Option<Work> {
        let mut inner = self.lock();
        loop {
            if inner.stop {
                return None;
            }
            let now = Instant::now();
            let grant = match inner.owed {
                Some((totals, due)) if now >= due => {
                    inner.owed = None;
                    inner.advertised = totals;
                    Some(totals)
                }
                _ => None,
            };
            let nudge = (inner.short_at > inner.nudged).then(|| {
                inner.nudged = inner.short_at;
                inner.short_at
            });
            let work = Work {
                grant,
                nudge,
                serve: inner.peer_short_at,
                drain: inner.draining && !inner.drained,
            };
            if work.grant.is_some() || work.nudge.is_some() || work.serve.is_some() || work.drain {
                return Some(work);
            }
            inner = match inner.owed {
                Some((_, due)) => {
                    self.wake
                        .wait_timeout(inner, due.saturating_duration_since(now))
                        .unwrap_or_else(PoisonError::into_inner)
                        .0
                }
                None => self
                    .wake
                    .wait(inner)
                    .unwrap_or_else(PoisonError::into_inner),
            };
        }
    }

    /// Waits until the drain finished, the channel faulted or `deadline`
    /// passed.
    pub fn wait_drained(&self, failure: &Failure, deadline: Option<Instant>) -> Result<()> {
        let mut inner = self.lock();
        loop {
            if inner.drained {
                return Ok(());
            }
            failure.check()?;
            let now = Instant::now();
            let wait = match deadline {
                Some(deadline) if now >= deadline => {
                    return Err(Error::TimedOut(
                        "close: the peer did not finish draining in time".into(),
                    ));
                }
                Some(deadline) => (deadline - now).min(RECHECK),
                None => RECHECK,
            };
            inner = self
                .wake
                .wait_timeout(inner, wait)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
    }
}
