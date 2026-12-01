//! Splitting work across wires and running wires concurrently.

use core::mem;
use std::panic;
use std::thread;

use crate::error::Result;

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
/// inline (JACCL's `dispatch_wires`). Returns the first error, after every
/// job finished.
pub fn dispatch<J: Send>(mut jobs: Vec<J>, run: impl Fn(J) -> Result<()> + Sync) -> Result<()> {
    let Some(last) = jobs.pop() else {
        return Ok(());
    };
    if jobs.is_empty() {
        return run(last);
    }
    thread::scope(|scope| {
        let run = &run;
        let handles: Vec<_> = jobs
            .into_iter()
            .map(|job| scope.spawn(move || run(job)))
            .collect();
        let mut result = run(last);
        for handle in handles {
            let joined = handle
                .join()
                .unwrap_or_else(|payload| panic::resume_unwind(payload));
            result = result.and(joined);
        }
        result
    })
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
    fn dispatch_runs_everything_and_reports_errors() {
        let ran = std::sync::atomic::AtomicUsize::new(0);
        let result = dispatch(vec![0, 1, 2], |job| {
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
