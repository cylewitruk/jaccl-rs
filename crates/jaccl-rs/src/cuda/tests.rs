//! CPU-only driver double. A transfer takes effect only at synchronization.
use std::ffi::c_void;
use std::ptr;
use std::sync::OnceLock;

use libloading::os::unix::Library;

use super::{CudaBuffer, Driver, Host, MAX_BUFFER_SIZE, Sink as _, Source as _, Stream};

/// Deferred copies for the test stream.
#[derive(Default)]
struct Queue {
    pending: Vec<(*const u8, *mut u8, usize)>,
    fences: usize,
    fail: bool,
}

/// Stand in for a driver-owned pinned allocation.
unsafe extern "C" fn allocate(out: *mut Host, n: usize) -> i32 {
    // SAFETY: the adapter supplies a writable pointer.
    unsafe { out.write(libc::malloc(n)) };
    0
}

/// Release one test allocation.
unsafe extern "C" fn free(host: Host) -> i32 {
    // SAFETY: allocated by allocate and no longer in use.
    unsafe { libc::free(host) };
    0
}

/// Emulate a device read without touching the destination yet.
unsafe extern "C" fn download(host: Host, device: u64, n: usize, stream: Stream) -> i32 {
    // SAFETY: the test stream points to the live queue.
    let queue = unsafe { &mut *stream.cast::<Queue>() };
    queue.pending.push((device as *const u8, host.cast(), n));
    0
}

/// Emulate a device write without reading the source yet.
unsafe extern "C" fn upload(device: u64, host: *const c_void, n: usize, stream: Stream) -> i32 {
    // SAFETY: the test stream points to the live queue.
    let queue = unsafe { &mut *stream.cast::<Queue>() };
    queue.pending.push((host.cast(), device as *mut u8, n));
    0
}

/// Retire the copy and optionally report a failed fence.
unsafe extern "C" fn sync(stream: Stream) -> i32 {
    // SAFETY: the test stream points to the live queue.
    let queue = unsafe { &mut *stream.cast::<Queue>() };
    for (src, dst, n) in queue.pending.drain(..) {
        // SAFETY: disjoint scratch and live test allocation.
        unsafe { ptr::copy_nonoverlapping(src, dst, n) };
    }
    queue.fences += 1;
    i32::from(queue.fail)
}

/// Exercise chunking, bounds, stream ordering and quarantine on failure.
#[test]
fn staged_transfers() {
    static DRIVER: OnceLock<Driver> = OnceLock::new();
    let driver = DRIVER.get_or_init(|| Driver {
        alloc: allocate,
        free,
        download,
        upload,
        sync,
        _library: Library::this().into(),
    });
    let mut queue = Queue::default();
    let mut memory = vec![0_u8; MAX_BUFFER_SIZE + 13];
    let mut device = CudaBuffer::allocate(
        driver,
        memory.as_mut_ptr() as u64,
        memory.len(),
        (&raw mut queue).cast(),
    )
    .unwrap();
    let data: Vec<_> = (0..memory.len() - 4).map(|i| i.to_le_bytes()[0]).collect();
    device.write_from(3, &data).unwrap();
    let mut out = vec![0; data.len()];
    device.read_into(3, &mut out).unwrap();
    assert_eq!(out, data);
    assert_eq!(queue.fences, 3);
    assert!(device.write_from(usize::MAX, &data).is_err());
    assert_eq!(queue.fences, 3);

    // A scratch half cannot be reused until both outstanding writes finish.
    let mut slot = [1_u8; 3];
    for i in 0..3 {
        slot.fill(i + 1);
        device.enqueue_from(usize::from(i) * 3, &slot).unwrap();
    }
    slot.fill(0);
    assert_eq!(queue.fences, 4);
    device.finish().unwrap();
    assert_eq!(&memory[..9], &[1, 1, 1, 2, 2, 2, 3, 3, 3]);

    let scratch = device.scratch.unwrap();
    queue.fail = true;
    assert!(device.read_into(3, &mut out).is_err());
    assert!(device.scratch.is_none());
    assert!(device.write_from(0, &data).is_err());
    drop(device);
    assert_eq!(queue.fences, 6);
    // SAFETY: this test driver retired the transfer even on the failed fence.
    unsafe { free(scratch.as_ptr()) };
}
