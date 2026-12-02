//! A group's cancellation state: the first fault, which poisons the group,
//! the running operation's deadline, and aborting from other threads. Also
//! setup's deadline and cancellation ([`SetupContext`]).

use core::fmt;
use std::panic::{self, AssertUnwindSafe};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError};
use std::time::{Duration, Instant};

use crate::error::{Error, Result};

/// What stopped a group.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Fault {
    /// A transfer or verbs call failed.
    Failed,
    /// An operation's deadline passed.
    TimedOut,
    /// [`AbortHandle::abort`], or a peer's abort.
    Aborted,
}

impl Fault {
    fn error(self, reason: &str) -> Error {
        let reason = reason.to_owned();
        match self {
            Self::Failed => Error::Failed(reason),
            Self::TimedOut => Error::TimedOut(reason),
            Self::Aborted => Error::Aborted(reason),
        }
    }
}

type Notify = Box<dyn Fn(&str) + Send + Sync>;
/// Called with the first fault's reason, after the peers' notifier.
pub type Hook = Arc<dyn Fn(&str) + Send + Sync>;

/// Shared by a group's connections and abort handles. The first fault wins
/// and poisons the group; later calls fail with it.
pub struct Failure {
    fault: OnceLock<(Fault, String)>,
    /// The running operation's deadline, in nanoseconds after `epoch`; 0
    /// for none.
    deadline: AtomicU64,
    epoch: Instant,
    /// Tells peers about the fault (the abort channel).
    notify: OnceLock<Notify>,
    /// Tells a failure domain; removable.
    hook: Mutex<Option<Hook>>,
}

impl Default for Failure {
    fn default() -> Self {
        Self {
            fault: OnceLock::new(),
            deadline: AtomicU64::new(0),
            epoch: Instant::now(),
            notify: OnceLock::new(),
            hook: Mutex::new(None),
        }
    }
}

impl fmt::Debug for Failure {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Failure")
            .field("fault", &self.fault.get())
            .finish_non_exhaustive()
    }
}

impl Failure {
    /// The first fault's reason, if one was recorded.
    pub fn reason(&self) -> Option<&str> {
        self.fault.get().map(|(_, reason)| reason.as_str())
    }

    /// The recorded abort or timeout, if any: it outranks an operation's
    /// own error, which it may have caused.
    pub fn interruption(&self) -> Option<Error> {
        match self.fault.get() {
            Some((fault @ (Fault::Aborted | Fault::TimedOut), reason)) => Some(fault.error(reason)),
            _ => None,
        }
    }

    /// Fails if a fault was recorded.
    pub fn check(&self) -> Result<()> {
        self.fault
            .get()
            .map_or(Ok(()), |(fault, reason)| Err(fault.error(reason)))
    }

    /// As [`check`](Self::check), also recording a timeout once the
    /// deadline has passed.
    pub fn check_deadline(&self) -> Result<()> {
        self.check()?;
        let deadline = self.deadline.load(Ordering::Relaxed);
        if deadline != 0 && self.nanos(Instant::now()) >= deadline {
            self.latch(Fault::TimedOut, "the operation's deadline passed");
            return self.check();
        }
        Ok(())
    }

    /// Records `error` unless a fault was already recorded; returns it.
    pub fn record(&self, error: Error) -> Error {
        self.latch(Fault::Failed, &error.to_string());
        error
    }

    /// Records an abort for `reason`.
    pub fn abort(&self, reason: &str) {
        self.latch(Fault::Aborted, reason);
    }

    /// Records a timeout for `reason`.
    pub fn time_out(&self, reason: &str) {
        self.latch(Fault::TimedOut, reason);
    }

    /// Records an abort without notifying, as if the notifier had not run
    /// yet.
    #[cfg(test)]
    pub fn abort_unnotified(&self, reason: &str) {
        let _ = self.fault.set((Fault::Aborted, reason.to_owned()));
    }

    /// Sets the running operation's deadline (`None`: none).
    pub fn set_deadline(&self, deadline: Option<Instant>) {
        let nanos = deadline.map_or(0, |deadline| self.nanos(deadline).max(1));
        self.deadline.store(nanos, Ordering::Relaxed);
    }

    /// Sets the running operation's deadline until the guard drops.
    pub fn arm(&self, deadline: Option<Instant>) -> Armed<'_> {
        self.set_deadline(deadline);
        Armed(self)
    }

    /// Calls `notify` with the reason of the first fault: now, if one was
    /// already recorded, else when it is. Only the first `notify` is kept.
    pub fn on_fault(&self, notify: Notify) {
        if self.notify.set(notify).is_ok()
            && let (Some((_, reason)), Some(notify)) = (self.fault.get(), self.notify.get())
        {
            notify(reason);
        }
    }

    /// Installs (or with `None` removes) the hook called after the peers'
    /// notifier on the first fault, without holding the hook's lock (the
    /// caller recording the fault may hold its own); one copied before a
    /// removal may still run once.
    pub fn set_hook(&self, hook: Option<Hook>) {
        *self.hook.lock().unwrap_or_else(PoisonError::into_inner) = hook;
    }

    fn latch(&self, fault: Fault, reason: &str) {
        if self.fault.set((fault, reason.to_owned())).is_err() {
            return;
        }
        if let Some(notify) = self.notify.get() {
            notify(reason);
        }
        let hook = self
            .hook
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone();
        if let Some(hook) = hook {
            hook(reason);
        }
    }

    fn nanos(&self, at: Instant) -> u64 {
        u64::try_from(at.saturating_duration_since(self.epoch).as_nanos()).unwrap_or(u64::MAX)
    }
}

/// Clears an operation's deadline when dropped, even on a panic.
pub struct Armed<'a>(&'a Failure);

impl Drop for Armed<'_> {
    fn drop(&mut self) {
        self.0.set_deadline(None);
    }
}

/// Implemented by the topologies, so [`Group`](crate::Group) reaches their
/// cancellation state.
pub trait Cancellable {
    /// The topology's shared cancellation state.
    fn failure(&self) -> &Arc<Failure>;
}

/// Aborts a [`Group`](crate::Group) from any thread.
///
/// Calls blocked in the group return [`Error::Aborted`], and every later
/// call fails with it. With an [abort channel](crate::Config::with_abort_channel),
/// the other ranks are aborted too. The handle may outlive its group;
/// aborting then has no effect, and never affects another group.
#[derive(Clone, Debug)]
pub struct AbortHandle(Arc<Failure>);

impl AbortHandle {
    /// A handle on `failure`.
    pub fn new(failure: &Arc<Failure>) -> Self {
        Self(Arc::clone(failure))
    }

    /// Aborts the group for `reason`, unless it already stopped.
    pub fn abort(&self, reason: &str) {
        self.0.abort(reason);
    }

    /// Fails if the group stopped, as [`Group::check`](crate::Group::check)
    /// does, without waiting for a running call.
    pub fn check(&self) -> Result<()> {
        self.0.check()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;
    use std::thread;
    use std::time::Duration;

    use super::*;

    #[test]
    fn first_fault_wins() {
        let failure = Failure::default();
        assert!(failure.check().is_ok());
        failure.abort("stop");
        failure.record(Error::Transfer("late".into()));
        std::assert_matches!(failure.check(), Err(Error::Aborted(reason)) if reason == "stop");
    }

    #[test]
    fn only_aborts_and_timeouts_interrupt() {
        let failed = Failure::default();
        failed.record(Error::Transfer("post failed".into()));
        assert!(
            failed.interruption().is_none(),
            "the caller keeps its own error"
        );
        let aborted = Failure::default();
        aborted.abort("watchdog");
        std::assert_matches!(aborted.interruption(), Some(Error::Aborted(_)));
    }

    #[test]
    fn deadline_times_out_once_passed() {
        let failure = Failure::default();
        failure.set_deadline(Some(Instant::now() + Duration::from_secs(60)));
        assert!(failure.check_deadline().is_ok());
        failure.set_deadline(Some(Instant::now()));
        std::assert_matches!(failure.check_deadline(), Err(Error::TimedOut(_)));
        failure.set_deadline(None);
        std::assert_matches!(failure.check(), Err(Error::TimedOut(_)));
    }

    #[test]
    fn an_armed_deadline_clears_when_dropped() {
        let failure = Failure::default();
        {
            let _armed = failure.arm(Some(Instant::now() + Duration::from_millis(50)));
            assert!(failure.check_deadline().is_ok());
        }
        thread::sleep(Duration::from_millis(100));
        assert!(failure.check_deadline().is_ok());
    }

    #[test]
    fn notifies_once_with_the_first_reason() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let failure = Failure::default();
        let sink = Arc::clone(&seen);
        failure.on_fault(Box::new(move |reason| {
            sink.lock().unwrap().push(reason.to_owned());
        }));
        failure.abort("first");
        failure.abort("second");
        assert_eq!(*seen.lock().unwrap(), ["first"]);
    }

    #[test]
    fn notifies_a_fault_recorded_before_registration() {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let failure = Failure::default();
        failure.abort("early");
        let sink = Arc::clone(&seen);
        failure.on_fault(Box::new(move |reason| {
            sink.lock().unwrap().push(reason.to_owned());
        }));
        assert_eq!(*seen.lock().unwrap(), ["early"]);
    }
}

type Wake = Box<dyn FnOnce() + Send>;

/// Cancels the setups whose [`SetupContext`] holds it, from any thread.
/// Clones share one state; cancelling is permanent.
#[derive(Clone, Default)]
pub struct CancelToken(Arc<Mutex<Wakes>>);

#[derive(Default)]
struct Wakes {
    cancelled: bool,
    next: u64,
    pending: Vec<(u64, Wake)>,
}

impl fmt::Debug for CancelToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CancelToken")
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

impl CancelToken {
    /// A token not yet cancelled.
    pub fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> MutexGuard<'_, Wakes> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Cancels: runs every registered wake-up once, on this thread, in
    /// registration order. A wake-up that panics doesn't stop the others;
    /// the first panic resumes once all ran. Later calls do nothing.
    pub fn cancel(&self) {
        let claimed = {
            let mut wakes = self.lock();
            if wakes.cancelled {
                return;
            }
            wakes.cancelled = true;
            core::mem::take(&mut wakes.pending)
        };
        let mut panicked = None;
        for (_, wake) in claimed {
            if let Err(payload) = panic::catch_unwind(AssertUnwindSafe(wake)) {
                panicked.get_or_insert(payload);
            }
        }
        if let Some(payload) = panicked {
            panic::resume_unwind(payload);
        }
    }

    /// Whether it was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.lock().cancelled
    }

    fn register(&self, wake: Wake) -> CancelRegistration {
        let id = {
            let mut wakes = self.lock();
            let id = wakes.next;
            wakes.next += 1;
            if !wakes.cancelled {
                wakes.pending.push((id, wake));
                return CancelRegistration {
                    token: Some(self.clone()),
                    id,
                };
            }
            id
        };
        // Already cancelled: wake now, on this thread, outside the lock.
        wake();
        CancelRegistration {
            token: Some(self.clone()),
            id,
        }
    }
}

/// A wake-up registered with [`SetupContext::on_cancel`]. Dropping it
/// [disarms](Self::disarm) it.
#[derive(Debug)]
#[must_use = "dropping it disarms the wake-up"]
pub struct CancelRegistration {
    token: Option<CancelToken>,
    id: u64,
}

impl CancelRegistration {
    /// Removes the wake-up unless cancelling already claimed it: `true` if
    /// removed (it will never run), `false` if cancelling owns it (it ran,
    /// is running or is about to). Doesn't wait for a running wake-up.
    pub fn disarm(mut self) -> bool {
        self.remove()
    }

    fn remove(&mut self) -> bool {
        let Some(token) = self.token.take() else {
            return true;
        };
        let removed = {
            let mut wakes = token.lock();
            let id = self.id;
            wakes
                .pending
                .iter()
                .position(|(pending, _)| *pending == id)
                .map(|at| wakes.pending.remove(at))
        };
        // Dropped outside the lock: the wake-up may own registrations on
        // this token.
        removed.is_some()
    }
}

impl Drop for CancelRegistration {
    fn drop(&mut self) {
        self.remove();
    }
}

/// A setup's deadline and cancellation, passed to every step that may wait
/// on the network ([`Rendezvous`](crate::Rendezvous), the channel
/// handshake).
///
/// Anything taking one returns promptly with [`Error::Cancelled`] once it's
/// cancelled, or [`Error::TimedOut`] once the deadline passes: by bounded
/// waits that check [`remaining`](Self::remaining), or by registering
/// [`on_cancel`](Self::on_cancel) to unblock a wait (shutting a socket
/// down, say). Calls into the RDMA provider aren't interrupted; both are
/// checked between them.
#[derive(Clone, Debug, Default)]
pub struct SetupContext {
    deadline: Option<Instant>,
    cancel: Option<CancelToken>,
}

impl SetupContext {
    /// A context ending at `deadline` (`None`: never), cancellable through
    /// `cancel`.
    pub fn new(deadline: Option<Instant>, cancel: Option<CancelToken>) -> Self {
        Self { deadline, cancel }
    }

    /// The deadline.
    pub fn deadline(&self) -> Option<Instant> {
        self.deadline
    }

    /// This context, ending no later than `deadline`; cancelled with it.
    #[must_use]
    pub fn bounded(&self, deadline: Instant) -> Self {
        Self {
            deadline: Some(self.deadline.map_or(deadline, |own| own.min(deadline))),
            cancel: self.cancel.clone(),
        }
    }

    /// Whether it was cancelled.
    pub fn is_cancelled(&self) -> bool {
        self.cancel.as_ref().is_some_and(CancelToken::is_cancelled)
    }

    /// Time left: `None` without a deadline; [`Error::Cancelled`] once
    /// cancelled, [`Error::TimedOut`] once the deadline passed.
    pub fn remaining(&self) -> Result<Option<Duration>> {
        if self.is_cancelled() {
            return Err(Error::Cancelled);
        }
        let Some(deadline) = self.deadline else {
            return Ok(None);
        };
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Err(Error::TimedOut("setup: the setup deadline passed".into()));
        }
        Ok(Some(left))
    }

    /// Runs `wake` once if the context is cancelled: on the cancelling
    /// thread, outside any lock, or at once on this thread if it already
    /// was. `wake` must be short and mustn't block; it may cancel again or
    /// drop registrations. Without a token, `wake` never runs.
    pub fn on_cancel(&self, wake: Box<dyn FnOnce() + Send>) -> CancelRegistration {
        match &self.cancel {
            Some(token) => token.register(wake),
            None => CancelRegistration { token: None, id: 0 },
        }
    }
}
