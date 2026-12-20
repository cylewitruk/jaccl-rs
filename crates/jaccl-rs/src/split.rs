//! Splitting work across wires and running wires concurrently.

use core::{iter, mem};
use std::panic::{self, AssertUnwindSafe};
use std::sync::mpsc;
use std::thread::{self, JoinHandle};

use crate::cancel::Failure;
use crate::error::{Error, Result};

/// JACCL's even split of `total` into `parts` contiguous ranges, as
/// `(offset, len)`: `ceil(total / parts)` each, the last ones shorter or
/// empty.
pub fn even(total: usize, parts: usize) -> Vec<(usize, usize)> {
    let per = total.div_ceil(parts.max(1));
    (0..parts)
        .map(|part| {
            let offset = total.min(part * per);
            (offset, per.min(total - offset))
        })
        .collect()
}

/// Splits `slice` into consecutive pieces of `lens`, which must not exceed
/// its length in total.
pub fn split_mut<T>(mut slice: &mut [T], lens: impl IntoIterator<Item = usize>) -> Vec<&mut [T]> {
    lens.into_iter()
        .map(|len| {
            let (head, tail) = mem::take(&mut slice).split_at_mut(len);
            slice = tail;
            head
        })
        .collect()
}

/// Poison the group promptly on panic so the other wires can stop polling.
fn guarded(failure: &Failure, run: impl FnOnce() -> Result<()>) -> Outcome {
    panic::catch_unwind(AssertUnwindSafe(run))
        .inspect_err(|_| failure.abort("a wire's thread panicked"))
}

/// Validate before posting. Once the protocol starts even a callback's
/// argument error leaves the group unusable.
pub fn stream(
    failure: &Failure,
    bytes: usize,
    size: usize,
    run: impl FnOnce() -> Result<()>,
) -> Result<()> {
    bytes
        .checked_mul(size)
        .ok_or_else(|| Error::InvalidArgument("gather size overflow".into()))?;
    single(failure, || {
        run().map_err(|error| {
            let error = match error {
                Error::Protocol(_)
                | Error::Transfer(_)
                | Error::Aborted(_)
                | Error::TimedOut(_) => error,
                _ => Error::Transfer(error.to_string()),
            };
            failure.record(error)
        })
    })
}

/// Dispatch directly on the first wire without constructing a job list.
pub fn single(failure: &Failure, run: impl FnOnce() -> Result<()>) -> Result<()> {
    failure.check()?;
    guarded(failure, run).unwrap_or_else(|payload| panic::resume_unwind(payload))
}

/// A wire's job, erased to `'static` for a worker; see [`Workers::dispatch`].
type Task = Box<dyn FnOnce() -> Outcome + Send>;

/// A job's result, or its panic.
type Outcome = thread::Result<Result<()>>;

/// A task, where to report its outcome, and its index.
type Request = (Task, mpsc::Sender<(usize, Outcome)>, usize);

/// Threads kept for a group's lifetime that run all but the last of a
/// collective's per-wire jobs, one per extra wire (JACCL's thread pool).
pub struct Workers {
    queues: Vec<mpsc::Sender<Request>>,
    threads: Vec<JoinHandle<()>>,
}

impl Workers {
    /// One thread for each of `wires` after the first.
    pub fn new(wires: usize) -> Result<Self> {
        let mut workers = Self {
            queues: Vec::new(),
            threads: Vec::new(),
        };
        for wire in 1..wires {
            let (queue, requests) = mpsc::channel::<Request>();
            workers.threads.push(
                thread::Builder::new()
                    .name(format!("jaccl-rs-wire-{wire}"))
                    .spawn(move || {
                        for (task, done, index) in requests {
                            let outcome = task();
                            // The dispatcher waits for every outcome.
                            let _ = done.send((index, outcome));
                        }
                    })?,
            );
            workers.queues.push(queue);
        }
        Ok(workers)
    }

    /// Runs `run` on every job: job `i` on worker `i`, the last inline
    /// (JACCL's `dispatch_wires`). Returns the first error, preferring a
    /// wire's own error to the [`Error::Failed`] the others report once it
    /// latched, after every job finished.
    ///
    /// A panicking job aborts `failure` at once, so jobs blocked on the
    /// other wires stop rather than wait forever; the panic resumes once
    /// every job finished.
    pub fn dispatch<J: Send>(
        &self,
        mut jobs: Vec<J>,
        failure: &Failure,
        run: impl Fn(J) -> Result<()> + Sync,
    ) -> Result<()> {
        let guarded = |job| guarded(failure, || run(job));
        let guarded = &guarded;
        let Some(last) = jobs.pop() else {
            return Ok(());
        };
        if jobs.is_empty() {
            return guarded(last).unwrap_or_else(|payload| panic::resume_unwind(payload));
        }
        let mut outcomes: Vec<Option<Outcome>> = Vec::with_capacity(jobs.len() + 1);
        // Waits for every sent task, also while unwinding.
        let mut outstanding = Outstanding::default();
        for (index, job) in jobs.into_iter().enumerate() {
            outcomes.push(None);
            let Some(queue) = self.queues.get(index) else {
                outcomes[index] = Some(guarded(job));
                continue;
            };
            let task: Box<dyn FnOnce() -> Outcome + Send + '_> = Box::new(move || guarded(job));
            // SAFETY: the task borrows `run`, `failure` and what the jobs
            // borrow, all of which outlive this call. A worker drops the
            // task (its last use of anything borrowed) before sending its
            // outcome. `outstanding` waits for every sent task's outcome,
            // or for every sender (each dropped after its task) to be gone,
            // before this call returns or unwinds.
            let task =
                unsafe { mem::transmute::<Box<dyn FnOnce() -> Outcome + Send + '_>, Task>(task) };
            match queue.send((task, outstanding.sender(), index)) {
                Ok(()) => outstanding.count += 1,
                // The worker is gone (it never is while `self` lives).
                Err(mpsc::SendError((task, _, _))) => outcomes[index] = Some(task()),
            }
        }
        let last = guarded(last);
        outstanding.close();
        while let Some((index, outcome)) = outstanding.next() {
            outcomes[index] = Some(outcome);
        }
        let mut result = Ok(());
        for outcome in iter::once(Some(last)).chain(outcomes) {
            match outcome {
                Some(Ok(joined)) => result = first_cause(result, joined),
                Some(Err(payload)) => panic::resume_unwind(payload),
                None => {
                    result =
                        first_cause(result, Err(Error::Failed("a wire's worker stopped".into())));
                }
            }
        }
        result
    }
}

/// The outcomes of the tasks one dispatch sent to workers.
struct Outstanding {
    done: Option<mpsc::Sender<(usize, Outcome)>>,
    finished: mpsc::Receiver<(usize, Outcome)>,
    count: usize,
}

impl Default for Outstanding {
    fn default() -> Self {
        let (done, finished) = mpsc::channel();
        Self {
            done: Some(done),
            finished,
            count: 0,
        }
    }
}

impl Outstanding {
    /// A sender for one task's outcome; only before [`close`](Self::close).
    fn sender(&self) -> mpsc::Sender<(usize, Outcome)> {
        self.done
            .clone()
            .expect("a sender is only taken before closing")
    }

    /// Drops this end's sender, so waiting ends once every task's sender is
    /// gone.
    fn close(&mut self) {
        self.done = None;
    }

    /// The next outcome, or `None` once every task reported or no worker
    /// can.
    fn next(&mut self) -> Option<(usize, Outcome)> {
        if self.count == 0 {
            return None;
        }
        self.close();
        if let Ok(outcome) = self.finished.recv() {
            self.count -= 1;
            Some(outcome)
        } else {
            self.count = 0;
            None
        }
    }
}

impl Drop for Outstanding {
    fn drop(&mut self) {
        while self.next().is_some() {}
    }
}

impl Drop for Workers {
    fn drop(&mut self) {
        // Closing the queues ends the workers.
        self.queues.clear();
        for thread in self.threads.drain(..) {
            let _ = thread.join();
        }
    }
}

/// `result`'s error if any, else `next`'s; but a wire's own error replaces
/// an [`Error::Failed`] that only reports the latch it caused.
fn first_cause(result: Result<()>, next: Result<()>) -> Result<()> {
    match (result, next) {
        (Err(Error::Failed(_)), Err(cause)) if !matches!(cause, Error::Failed(_)) => Err(cause),
        (Ok(()), next) => next,
        (result, _) => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn even_splits_like_jaccl() {
        assert_eq!(even(10, 3), [(0, 4), (4, 4), (8, 2)]);
        assert_eq!(even(2, 3), [(0, 1), (1, 1), (2, 0)]);
        assert_eq!(even(0, 2), [(0, 0), (0, 0)]);
    }

    #[test]
    fn split_mut_is_consecutive() {
        let mut data = [1, 2, 3, 4, 5];
        let parts = split_mut(&mut data, [2, 0, 3]);
        assert_eq!(
            parts.iter().map(|part| part.to_vec()).collect::<Vec<_>>(),
            [vec![1, 2], vec![], vec![3, 4, 5]]
        );
    }

    #[test]
    fn workers_persist_and_keep_their_wire() {
        let workers = Workers::new(3).unwrap();
        let caller = thread::current().id();
        let mut seen = Vec::new();
        for _ in 0..2 {
            let ran = std::sync::Mutex::new(Vec::new());
            workers
                .dispatch(vec![0, 1, 2], &Failure::default(), |job| {
                    let current = thread::current();
                    ran.lock().unwrap().push((
                        job,
                        current.id(),
                        current.name().map(str::to_owned),
                    ));
                    Ok(())
                })
                .unwrap();
            let mut ran = ran.into_inner().unwrap();
            ran.sort_by_key(|&(job, ..)| job);
            assert_eq!(ran[0].2.as_deref(), Some("jaccl-rs-wire-1"));
            assert_eq!(ran[1].2.as_deref(), Some("jaccl-rs-wire-2"));
            assert_eq!(ran[2].1, caller, "the last job runs inline");
            seen.push((ran[0].1, ran[1].1));
        }
        assert_eq!(seen[0], seen[1], "the same threads serve every dispatch");
    }

    #[test]
    fn unwinding_waits_for_the_workers() {
        let failure = Failure::default();
        failure.on_fault(Box::new(|_| panic!("the fault callback panicked")));
        let finished = std::sync::atomic::AtomicBool::new(false);
        // Alive until the end, so joining it cannot stand in for the wait.
        let workers = Workers::new(2).unwrap();
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            workers.dispatch(vec![0, 1], &failure, |job| {
                if job == 0 {
                    thread::sleep(std::time::Duration::from_millis(50));
                    finished.store(true, std::sync::atomic::Ordering::Relaxed);
                    return Ok(());
                }
                panic!("the inline wire broke")
            })
        }));
        assert!(outcome.is_err(), "the callback's panic unwinds dispatch");
        assert!(
            finished.load(std::sync::atomic::Ordering::Relaxed),
            "the worker finished before dispatch unwound"
        );
    }

    #[test]
    fn a_panicking_wire_stops_the_others() {
        let failure = Failure::default();
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            Workers::new(2)
                .unwrap()
                .dispatch(vec![0, 1], &failure, |job| {
                    assert_ne!(job, 1, "wire 1 broke");
                    // Wire 0 waits as for a receive, until the group fails.
                    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
                    while failure.check().is_ok() && std::time::Instant::now() < deadline {
                        thread::yield_now();
                    }
                    failure.check()
                })
        }));
        assert!(outcome.is_err(), "the panic resumes");
        std::assert_matches!(failure.check(), Err(crate::Error::Aborted(_)));
    }

    #[test]
    fn dispatch_reports_the_failing_wire_s_own_error() {
        // The inline (last) job only sees the latch; job 0 hit the error.
        let result = Workers::new(2)
            .unwrap()
            .dispatch(vec![0, 1], &Failure::default(), |job| {
                Err(if job == 0 {
                    crate::Error::Transfer("the real cause".into())
                } else {
                    crate::Error::Failed("the real cause".into())
                })
            });
        std::assert_matches!(result, Err(crate::Error::Transfer(_)));
    }

    #[test]
    fn dispatch_runs_everything_and_reports_errors() {
        let ran = std::sync::atomic::AtomicUsize::new(0);
        let result = Workers::new(3)
            .unwrap()
            .dispatch(vec![0, 1, 2], &Failure::default(), |job| {
                ran.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if job == 1 {
                    Err(crate::Error::Transfer("boom".into()))
                } else {
                    Ok(())
                }
            });
        assert!(result.is_err());
        assert_eq!(ran.into_inner(), 3);
    }
}
