//! Signals to the channel's driver thread, which works independently of
//! callers: it grants owed credit over TCP, sends NUDGEs for callers short
//! of credit, serves the peer's NUDGEs by draining the completion queue, and
//! runs the closing drain.

#[cfg(test)]
use std::sync::atomic::{AtomicU64, Ordering};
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
    /// Work handed to the driver thread, and pauses it took.
    #[cfg(test)]
    pub steps: AtomicU64,
    #[cfg(test)]
    pub pauses: AtomicU64,
}

struct Inner {
    /// Credit totals last sent to the peer.
    advertised: (u64, u64),
    /// Totals owed and when they are due.
    owed: Option<((u64, u64), Instant)>,
    /// A timed wait already covers new debts with later deadlines.
    timer: Option<Instant>,
    /// The peer's posted total this rank is short of credit at, and the
    /// last one nudged.
    short_at: u64,
    nudged: u64,
    /// The highest posted total the peer said it is short of credit at,
    /// until served, and ever.
    peer_short_at: Option<u64>,
    peer_short_ever: u64,
    draining: bool,
    drained: bool,
    stop: bool,
    /// Wake-ups so far.
    signals: u64,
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
    /// Wake-ups so far, to [`pause`](Driver::pause) from.
    pub signals: u64,
}

impl Driver {
    pub fn new(advertised: (u64, u64)) -> Self {
        Self {
            inner: Mutex::new(Inner {
                advertised,
                owed: None,
                timer: None,
                short_at: 0,
                nudged: 0,
                peer_short_at: None,
                peer_short_ever: 0,
                draining: false,
                drained: false,
                stop: false,
                signals: 0,
            }),
            wake: Condvar::new(),
            #[cfg(test)]
            steps: AtomicU64::new(0),
            #[cfg(test)]
            pauses: AtomicU64::new(0),
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// While waiting, grant immediately if the peer used its last known
    /// receive or inbox entry. Also grant once half of either capacity is
    /// owed, on a drain or on a peer shortage. Otherwise a segment may
    /// carry the totals before [`GRANT_DELAY`] runs out.
    /// Returns whether the driver has a grant to send immediately.
    pub fn owe(
        &self,
        totals: (u64, u64),
        consumed: Option<(u64, u64)>,
        halves: (u64, u64),
    ) -> bool {
        let mut inner = self.lock();
        let (posted, inbox) = inner.advertised;
        if totals.0 <= posted && totals.1 <= inbox {
            inner.owed = None;
            return false;
        }
        let now = inner.draining
            || consumed.is_some_and(|(rx, entries)| rx >= posted || entries >= inbox)
            || (totals.0 > posted && inner.peer_short_ever >= posted)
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
        if sooner && inner.timer.is_none_or(|at| due < at) {
            self.signal(&mut inner);
        }
        now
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
            self.signal(&mut inner);
        }
    }

    /// The peer is short of credit at this rank's posted total `at`.
    pub fn peer_short_of_credit(&self, at: u64) {
        let mut inner = self.lock();
        inner.peer_short_at = Some(inner.peer_short_at.map_or(at, |before| before.max(at)));
        inner.peer_short_ever = inner.peer_short_ever.max(at);
        self.signal(&mut inner);
    }

    /// This rank has posted more than `at`: a NUDGE at `at` is served.
    pub fn served(&self, at: u64) {
        let mut inner = self.lock();
        inner.peer_short_at = inner.peer_short_at.filter(|&short| short > at);
    }

    /// Starts the closing drain (idempotent).
    pub fn start_drain(&self) {
        let mut inner = self.lock();
        inner.draining = true;
        self.signal(&mut inner);
    }

    /// The drain finished: both sides sent and received DONE.
    pub fn set_drained(&self) {
        let mut inner = self.lock();
        inner.drained = true;
        self.signal(&mut inner);
    }

    /// The channel faulted: active work ends.
    pub fn fault(&self) {
        let mut inner = self.lock();
        inner.peer_short_at = None;
        inner.draining = false;
        self.signal(&mut inner);
    }

    /// Wakes the driver thread to look again: at the drain, or at a NUDGE
    /// it is serving.
    pub fn wake(&self) {
        let mut inner = self.lock();
        self.signal(&mut inner);
    }

    pub fn stop(&self) {
        let mut inner = self.lock();
        inner.stop = true;
        self.signal(&mut inner);
    }

    /// Counts the wake-up and wakes the driver thread, also from a
    /// [`pause`](Self::pause).
    fn signal(&self, inner: &mut Inner) {
        inner.signals = inner.signals.wrapping_add(1);
        self.wake.notify_all();
    }

    /// This rank posted a held slot again: wakes the driver thread if it
    /// serves a NUDGE, which may now be answered.
    pub fn released(&self) {
        let mut inner = self.lock();
        if inner.peer_short_at.is_some() {
            self.signal(&mut inner);
        }
    }

    /// Waits until a wake-up after [`Work::signals`] `seen`, a stop, or
    /// `timeout`.
    pub fn pause(&self, seen: u64, timeout: Duration) {
        #[cfg(test)]
        self.pauses.fetch_add(1, Ordering::Relaxed);
        let inner = self.lock();
        drop(
            self.wake
                .wait_timeout_while(inner, timeout, |inner| inner.signals == seen && !inner.stop)
                .unwrap_or_else(PoisonError::into_inner),
        );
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
                signals: inner.signals,
            };
            if work.grant.is_some() || work.nudge.is_some() || work.serve.is_some() || work.drain {
                #[cfg(test)]
                self.steps.fetch_add(1, Ordering::Relaxed);
                return Some(work);
            }
            inner = match inner.owed {
                Some((_, due)) => {
                    inner.timer = Some(due);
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
            inner.timer = None;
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

#[cfg(test)]
mod tests {
    use super::*;

    /// A single outstanding timer can cover successive piggybacked grants.
    #[test]
    fn carried_credit_reuses_a_wake_until_a_grant_is_urgent() {
        let driver = Driver::new((8, 4));
        assert!(!driver.owe((9, 5), Some((1, 1)), (4, 2)));
        let (_, due) = driver.lock().owed.unwrap();
        driver.lock().timer = Some(due);
        driver.carried((9, 5));
        assert!(driver.lock().owed.is_none());

        driver.owe((10, 5), Some((2, 1)), (4, 2));
        assert_eq!(driver.lock().signals, 1);
        // Model a timer far enough out that scheduling jitter cannot expire it.
        driver.lock().timer = Some(Instant::now() + Duration::from_secs(60));
        driver.lock().owed = None;
        driver.owe((10, 5), Some((9, 1)), (4, 2));
        assert_eq!(driver.lock().signals, 2);
    }

    /// Either exhausted window overrides the piggyback delay.
    #[test]
    fn waiting_grants_the_last_receive_or_inbox_entry() {
        for consumed in [(8, 1), (1, 4)] {
            let driver = Driver::new((8, 4));
            assert!(driver.owe((9, 5), Some(consumed), (4, 2)));
            let (totals, due) = driver.lock().owed.unwrap();
            assert_eq!(totals, (9, 5));
            assert!(due <= Instant::now());
        }
    }
}
