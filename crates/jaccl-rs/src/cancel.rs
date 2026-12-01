//! A group's cancellation state: the first fault, which poisons the group,
//! the running operation's deadline, and aborting from other threads.

use core::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::Instant;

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
}

impl Default for Failure {
    fn default() -> Self {
        Self {
            fault: OnceLock::new(),
            deadline: AtomicU64::new(0),
            epoch: Instant::now(),
            notify: OnceLock::new(),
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

    fn latch(&self, fault: Fault, reason: &str) {
        if self.fault.set((fault, reason.to_owned())).is_ok()
            && let Some(notify) = self.notify.get()
        {
            notify(reason);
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
