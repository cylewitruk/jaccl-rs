//! Linux CPU placement for a routed polling thread or an application worker.
//!
//! Query the available IDs before narrowing the calling thread's affinity.
//! New threads inherit the mask of the thread that spawns them.
//! Masks larger than libc's `cpu_set_t` use the kernel CPU limit from sysfs.
//!
//! ```no_run
//! use jaccl_rs::{affinity, ConfigSetBuilder, RdmaBackend, Result, SetupContext};
//!
//! fn serve(builder: ConfigSetBuilder, backend: &mut RdmaBackend, cx: &SetupContext,
//!          router_cpu: usize) -> Result<()> {
//!     let channels = builder.connect_routed_with_init(backend, cx,
//!         move || affinity::pin_current(router_cpu))?;
//!     // Exchange requests, then close collectively.
//!     channels.close(cx.deadline())
//! }
//! ```

use std::{fs, io, mem};

use crate::{Error, Result};

/// A Linux affinity mask has one bit per logical CPU, in native words.
/// The kernel mask can be larger than libc's fixed `cpu_set_t`.
fn current_mask() -> Result<Vec<usize>> {
    let initial = size_of::<libc::cpu_set_t>() / size_of::<usize>();
    let mut mask = vec![0; initial];
    loop {
        let bytes = mem::size_of_val(mask.as_slice());
        // SAFETY: Linux takes a byte length and a writable array of native
        // words. PID zero selects only the calling thread.
        if unsafe { libc::sched_getaffinity(0, bytes, mask.as_mut_ptr().cast()) } == 0 {
            return Ok(mask);
        }
        let error = io::Error::last_os_error();

        // Retry a short buffer once, using the kernel's highest supported
        // ID. A persistent EINVAL must not cause unbounded allocation.
        if error.raw_os_error() == Some(libc::EINVAL)
            && mask.len() == initial
            && let Ok(limit) = fs::read_to_string("/sys/devices/system/cpu/kernel_max")
            && let Ok(last) = limit.trim().parse::<u32>()
            && (last as usize) / BITS >= initial
        {
            mask.resize(last as usize / BITS + 1, 0);
            continue;
        }
        return Err(Error::Config(format!("read CPU affinity: {error}")));
    }
}

/// Logical CPU IDs in the calling thread's current affinity mask, in
/// increasing order. IDs can be sparse and imply no particular topology.
pub fn allowed_cpus() -> Result<Vec<usize>> {
    let mask = current_mask()?;
    Ok(mask
        .iter()
        .enumerate()
        .flat_map(|(index, &word)| {
            (0..BITS).filter_map(move |bit| (word & (1 << bit) != 0).then_some(index * BITS + bit))
        })
        .collect())
}

/// Number of logical CPUs represented by one mask word.
const BITS: usize = usize::BITS as usize;

/// Restrict only the calling thread to a logical CPU in its existing mask.
/// Returns an error if the CPU is unavailable. This does not reserve the
/// CPU against other threads or change their scheduling policy.
pub fn pin_current(cpu: usize) -> Result<()> {
    let mut mask = current_mask()?;
    let bit = 1 << (cpu % BITS);
    if mask.get(cpu / BITS).is_none_or(|word| word & bit == 0) {
        return Err(Error::Config(format!("CPU {cpu} outside current affinity")));
    }

    mask.fill(0);
    mask[cpu / BITS] = bit;
    let bytes = mem::size_of_val(mask.as_slice());
    // SAFETY: the initialized mask covers exactly bytes and remains
    // readable for the call. PID zero changes only this thread.
    if unsafe { libc::sched_setaffinity(0, bytes, mask.as_ptr().cast()) } != 0 {
        let error = io::Error::last_os_error();
        return Err(Error::Config(format!("pin thread to CPU {cpu}: {error}")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::thread;

    use super::*;

    /// Pinning cannot broaden an inherited mask or move the parent.
    #[test]
    fn restrict_one_thread() {
        let original = allowed_cpus().unwrap();
        let cpu = *original.last().unwrap();
        let first = original[0];
        thread::spawn(move || {
            pin_current(cpu).unwrap();
            assert_eq!(allowed_cpus().unwrap(), [cpu]);
            if first != cpu {
                std::assert_matches!(pin_current(first), Err(Error::Config(_)));
            }
            std::assert_matches!(pin_current(usize::MAX), Err(Error::Config(_)));
            assert_eq!(allowed_cpus().unwrap(), [cpu]);
        })
        .join()
        .unwrap();
        assert_eq!(allowed_cpus().unwrap(), original);
    }
}
