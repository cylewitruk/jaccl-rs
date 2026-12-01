//! Splitting work across wires and running wires concurrently.

use core::mem;
use std::panic::{self, AssertUnwindSafe};
use std::thread;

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

/// Runs `run` on every job: all but the last on scoped threads, the last
/// inline (JACCL's `dispatch_wires`). Returns the first error, preferring a
/// wire's own error to the [`Error::Failed`] the others report once it
/// latched, after every job finished.
///
/// A panicking job aborts `failure` at once, so jobs blocked on the other
/// wires stop rather than wait forever; the panic resumes once every job
/// finished.
pub fn dispatch<J: Send>(
    mut jobs: Vec<J>,
    failure: &Failure,
    run: impl Fn(J) -> Result<()> + Sync,
) -> Result<()> {
    let guarded = |job| {
        panic::catch_unwind(AssertUnwindSafe(|| run(job)))
            .inspect_err(|_| failure.abort("a wire's thread panicked"))
    };
    let Some(last) = jobs.pop() else {
        return Ok(());
    };
    let outcomes = thread::scope(|scope| {
        let guarded = &guarded;
        let handles: Vec<_> = jobs
            .into_iter()
            .map(|job| scope.spawn(move || guarded(job)))
            .collect();
        let mut outcomes = vec![guarded(last)];
        // Jobs catch their own panics, so joining succeeds.
        outcomes.extend(handles.into_iter().filter_map(|handle| handle.join().ok()));
        outcomes
    });
    let mut result = Ok(());
    for outcome in outcomes {
        match outcome {
            Ok(joined) => result = first_cause(result, joined),
            Err(payload) => panic::resume_unwind(payload),
        }
    }
    result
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
    fn a_panicking_wire_stops_the_others() {
        let failure = Failure::default();
        let outcome = panic::catch_unwind(AssertUnwindSafe(|| {
            dispatch(vec![0, 1], &failure, |job| {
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
        let result = dispatch(vec![0, 1], &Failure::default(), |job| {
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
        let result = dispatch(vec![0, 1, 2], &Failure::default(), |job| {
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
