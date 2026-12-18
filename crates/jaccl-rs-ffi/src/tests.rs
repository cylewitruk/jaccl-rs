//! ABI checks on fake groups and an opt-in two-host benchmark.

use std::ffi::CStr;
use std::mem::MaybeUninit;
use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use jaccl_rs::fake::{Fabric, FakeLink, local_all_gathers};
use jaccl_rs::wire::FRAME_SIZE;
use jaccl_rs::{SideChannel, SizeClasses};

use super::*;

const DEVICES: &CStr = c"[[null, \"rdma_en0\"], [\"rdma_en0\", null]]";

/// Measure complete C ABI calls, including any destination initialization.
#[test]
#[ignore = "requires two RDMA hosts"]
fn output_initialization() {
    const TIMEOUT: i64 = 10_000_000_000;
    const WARMUP: usize = 5;
    const SAMPLES: usize = 51;
    let config = Config::from_env()
        .unwrap()
        .with_setup_timeout(Some(Duration::from_secs(30)));
    assert_eq!(config.size(), 2);
    let mut group = Handle::new(jaccl_rs::init(&config).unwrap()).unwrap();
    let rank = group.rank;

    println!("rank,operation,output_bytes,trial,call_ns");
    for len in [64 * 1024, 4 * 1024 * 1024, 32 * 1024 * 1024] {
        // Compare equal output sizes. Each rank receives in turn.
        for receiver in [None, Some(0), Some(1)] {
            let gather = receiver.is_none();
            let sending = receiver.is_some_and(|dst| dst != rank);
            let n = if gather { len / 2 } else { len };
            let input = vec![if rank == 0 { 0x55_u8 } else { 0xaa }; n];
            let mut output = vec![0xcc_u8; len];
            let src = input.as_ptr().cast();
            let mut samples = Vec::with_capacity(SAMPLES);

            for trial in 0..WARMUP + SAMPLES {
                // SAFETY: the group is live throughout the trial.
                let ready = unsafe { jaccl_rs_barrier(&raw mut group, TIMEOUT) };
                assert_eq!(ready, status::OK, "{}", last_error());
                if sending {
                    // SAFETY: input holds n bytes until the send returns.
                    let sent = unsafe { jaccl_rs_send(&raw mut group, src, n, 1 - rank, TIMEOUT) };
                    assert_eq!(sent, status::OK, "{}", last_error());
                    continue;
                }

                let dst = output.as_mut_ptr().cast();
                let start = Instant::now();
                // SAFETY: input and output are disjoint, live and sized for
                // this operation. Only the call accesses output.
                let result = unsafe {
                    if gather {
                        jaccl_rs_all_gather(&raw mut group, src, n, dst, len, TIMEOUT)
                    } else {
                        jaccl_rs_recv(&raw mut group, dst, len, 1 - rank, TIMEOUT)
                    }
                };
                let elapsed = start.elapsed();
                assert_eq!(result, status::OK, "{}", last_error());
                for (i, chunk) in output.chunks_exact(n).enumerate() {
                    let from_zero = if gather { i == 0 } else { rank == 1 };
                    let expected = if from_zero { 0x55 } else { 0xaa };
                    assert!(chunk.iter().all(|&byte| byte == expected));
                }
                if trial >= WARMUP {
                    samples.push(elapsed);
                }
            }

            let op = if gather { "all_gather" } else { "recv" };
            for (trial, call) in samples.into_iter().enumerate() {
                println!("{rank},{op},{len},{trial},{}", call.as_nanos());
            }
        }
    }
}

/// A two-rank mesh of fake handles, in rank order.
fn pair(classes: SizeClasses) -> Vec<Arc<Handle<FakeLink>>> {
    let fabric = Arc::new(Fabric::default());
    let devices = Config::parse_devices(DEVICES.to_str().unwrap()).unwrap();
    let ranks: Vec<_> = local_all_gathers(2)
        .into_iter()
        .enumerate()
        .map(|(rank, gather)| {
            let (fabric, devices) = (Arc::clone(&fabric), devices.clone());
            thread::spawn(move || {
                let config = Config::new(rank, devices).unwrap();
                let channel = SideChannel::new(2, gather);
                let group = Group::new(&mut fabric.backend(), &config, channel, classes).unwrap();
                Arc::new(Handle::new(group).unwrap())
            })
        })
        .collect();
    ranks.into_iter().map(|rank| rank.join().unwrap()).collect()
}

pub fn last_error() -> String {
    // SAFETY: a NUL-terminated string owned by this thread.
    unsafe { CStr::from_ptr(jaccl_rs_last_error()) }
        .to_string_lossy()
        .into_owned()
}

/// A raw handle pointer that can cross threads in tests.
#[derive(Clone, Copy)]
struct Raw(*const Handle<FakeLink>);

// SAFETY: `Handle` is `Sync`; tests keep the handle alive while threads use
// the pointer.
unsafe impl Send for Raw {}

impl Raw {
    fn of(handle: &Arc<Handle<FakeLink>>) -> Self {
        Self(Arc::as_ptr(handle))
    }

    fn recv(self, len: usize, src: i32, timeout_ns: i64) -> i32 {
        let mut out = vec![0_u8; len];
        // SAFETY: a live handle and a buffer of `len` bytes.
        unsafe { recv(self.0, out.as_mut_ptr().cast(), len, src, timeout_ns) }
    }
}

#[test]
fn reports_the_abi_version() {
    assert_eq!(jaccl_rs_abi_version(), 1);
}

#[test]
fn all_gather_and_recv_initialize_c_output() {
    let handles = pair(SizeClasses::FrameOnly);
    let threads: Vec<_> = handles
        .iter()
        .map(|handle| {
            let raw = Raw::of(handle);
            thread::spawn(move || {
                let rank = u8::try_from(raw.recv_rank()).unwrap();
                // Reuse both pipeline slots before a short final frame.
                for len in [4, 3 * FRAME_SIZE + 7] {
                    let input: Vec<_> = (0..len)
                        .map(|i| rank + 1 + u8::try_from(i / FRAME_SIZE).unwrap())
                        .collect();
                    let mut output = vec![MaybeUninit::<u8>::uninit(); 2 * len];

                    // SAFETY: a live handle and disjoint buffers of the given lengths.
                    let status = unsafe {
                        all_gather(
                            raw.0,
                            input.as_ptr().cast(),
                            len,
                            output.as_mut_ptr().cast(),
                            output.len(),
                            -1,
                        )
                    };
                    assert_eq!(status, status::OK);

                    // SAFETY: a successful gather wrote both rank ranges.
                    let bytes = unsafe { output.assume_init_ref() };
                    for (peer, part) in bytes.chunks_exact(len).enumerate() {
                        for (frame, chunk) in part.chunks(FRAME_SIZE).enumerate() {
                            let expected = u8::try_from(peer + frame + 1).unwrap();
                            assert!(chunk.iter().all(|&b| b == expected));
                        }
                    }

                    if rank == 0 {
                        // SAFETY: the handle and input stay live for the send.
                        let sent = unsafe { send(raw.0, input.as_ptr().cast(), len, 1, -1) };
                        assert_eq!(sent, status::OK);
                    } else {
                        let mut received = vec![MaybeUninit::<u8>::uninit(); len];
                        // SAFETY: the handle is live and len bytes are writable.
                        let got = unsafe { recv(raw.0, received.as_mut_ptr().cast(), len, 0, -1) };
                        assert_eq!(got, status::OK);

                        // SAFETY: a successful receive wrote the entire payload.
                        let bytes = unsafe { received.assume_init_ref() };
                        assert!(bytes.iter().zip(&input).all(|(&a, &b)| a + 1 == b));
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
}

impl Raw {
    fn recv_rank(self) -> i32 {
        // SAFETY: a live handle.
        unsafe { &*self.0 }.rank
    }
}

#[test]
fn a_second_call_is_busy_and_an_abort_ends_the_first() {
    let handles = pair(SizeClasses::Enabled);
    let raw = Raw::of(&handles[0]);
    let first = thread::spawn(move || raw.recv(64, 1, -1));
    thread::sleep(Duration::from_millis(50));
    let mut output = [0xaa_u8; 64];
    // SAFETY: a live handle and a 64-byte buffer.
    let busy = unsafe { recv(raw.0, output.as_mut_ptr().cast(), 64, 1, -1) };
    assert_eq!(busy, status::BUSY);
    assert!(last_error().contains("another call"), "{}", last_error());
    let input = [1_u8; 32];
    // SAFETY: the buffers are disjoint and correctly sized for two ranks.
    let busy = unsafe {
        all_gather(
            raw.0,
            input.as_ptr().cast(),
            32,
            output.as_mut_ptr().cast(),
            64,
            -1,
        )
    };
    assert_eq!(busy, status::BUSY);
    assert_eq!(
        output, [0xaa; 64],
        "a rejected call leaves its output untouched"
    );

    // SAFETY: a live handle.
    let abort = unsafe { abort_handle_new(raw.0) };
    // SAFETY: a live abort handle and a NUL-terminated reason.
    let aborted = unsafe { jaccl_rs_abort(abort, c"watchdog".as_ptr()) };
    assert_eq!(aborted, status::OK);
    assert_eq!(first.join().unwrap(), status::ABORTED);
    // SAFETY: a live handle.
    assert_eq!(unsafe { check(raw.0) }, status::ABORTED);
    assert!(last_error().contains("watchdog"), "{}", last_error());
    // SAFETY: allocated above, freed once.
    unsafe { jaccl_rs_abort_handle_free(abort) };
}

/// A zero deadline persists as the group's first failure.
#[test]
fn zero_timeout_barrier_stops_the_group() {
    let handles = pair(SizeClasses::Enabled);
    let raw = Raw::of(&handles[0]);
    // SAFETY: the handles outlive both calls.
    unsafe {
        assert_eq!(barrier(raw.0, 0), status::TIMEOUT);
        assert_eq!(check(raw.0), status::TIMEOUT);
    }
}

#[test]
fn a_timeout_poisons_the_group() {
    let handles = pair(SizeClasses::Enabled);
    let raw = Raw::of(&handles[0]);
    assert_eq!(raw.recv(64, 1, 100_000_000), status::TIMEOUT);
    // SAFETY: a live handle.
    assert_eq!(unsafe { check(raw.0) }, status::TIMEOUT);
    // SAFETY: as above.
    assert_eq!(unsafe { barrier(raw.0, -1) }, status::TIMEOUT);
}

#[test]
fn a_panic_aborts_the_group() {
    let handles = pair(SizeClasses::Enabled);
    let outcome = handles[0].call(
        None,
        |_| Ok(()),
        |_, ()| -> jaccl_rs::Result<()> { panic!("boom") },
    );
    let fail = outcome.unwrap_err();
    assert_eq!(fail.status, status::INTERNAL);
    assert!(fail.message.contains("boom"), "{}", fail.message);
    std::assert_matches!(
        handles[0].check(),
        Err(Fail {
            status: status::ABORTED,
            ..
        })
    );
}

#[test]
fn rejects_invalid_arguments_without_poisoning() {
    let handles = pair(SizeClasses::Enabled);
    let raw = Raw::of(&handles[0]).0;
    let input = [0_u8; 8];
    let mut storage = [0xaa_u8; 16];
    let (input, output) = (input.as_ptr().cast(), storage.as_mut_ptr().cast());
    let expect = |status: i32, message: &str| {
        assert_eq!(status, status::INVALID, "{message}");
        assert!(
            last_error().contains(message),
            "{message}: {}",
            last_error()
        );
    };
    // SAFETY: (here and below) a live handle and buffers at least as
    // long as claimed, or the invalid argument under test, which is
    // rejected before use.
    let small = unsafe { all_gather(raw, input, 8, output, 15, -1) };
    expect(small, "output holds");
    // SAFETY: as above.
    let null_input = unsafe { all_gather(raw, ptr::null(), 8, output, 16, -1) };
    expect(null_input, "input is NULL");
    // SAFETY: as above.
    let overlap = unsafe { all_gather(raw, output, 8, output, 16, -1) };
    expect(overlap, "overlap");
    assert_eq!(storage, [0xaa; 16]);
    // SAFETY: as above.
    let negative = unsafe { send(raw, input, 8, -1, -1) };
    expect(negative, "dst -1");
    // SAFETY: as above.
    let null_group = unsafe { jaccl_rs_all_gather(ptr::null_mut(), input, 8, output, 16, -1) };
    expect(null_group, "group is NULL");
    let mut sentinel = [0xaa_u8; 8];
    // SAFETY: as above.
    let no_peer = unsafe { recv(raw, sentinel.as_mut_ptr().cast(), 8, 2, -1) };
    expect(no_peer, "no connection to rank 2");
    assert_eq!(
        sentinel, [0xaa; 8],
        "an invalid call leaves its output untouched"
    );
    // SAFETY: as above.
    let to_self = unsafe { send(raw, input, 8, 0, -1) };
    expect(to_self, "no connection to rank 0");
    // SAFETY: NULL is allowed.
    assert_eq!(unsafe { jaccl_rs_rank(ptr::null()) }, status::INVALID);
    // SAFETY: a live handle.
    assert_eq!(unsafe { check(raw) }, status::OK);
}

#[test]
fn an_abort_handle_may_outlive_its_group() {
    let handles = pair(SizeClasses::Enabled);
    // SAFETY: a live handle.
    let abort = unsafe { abort_handle_new(Raw::of(&handles[0]).0) };
    drop(handles);
    // SAFETY: a live abort handle; NULL reason allowed.
    assert_eq!(unsafe { jaccl_rs_abort(abort, ptr::null()) }, status::OK);
    // SAFETY: allocated above, freed once.
    unsafe { jaccl_rs_abort_handle_free(abort) };
    // SAFETY: NULL is allowed.
    assert!(unsafe { abort_handle_new::<FakeLink>(ptr::null()) }.is_null());
}

/// Calls `jaccl_rs_init`, starting with a non-NULL `*out`.
fn init(
    rank: i32,
    devices: Option<&CStr>,
    coordinator: Option<&CStr>,
    flags: u32,
    timeout_ns: i64,
) -> (i32, bool) {
    let mut out = ptr::dangling_mut::<jaccl_rs_group>();
    let as_ptr = |text: Option<&CStr>| text.map_or(ptr::null(), CStr::as_ptr);
    // SAFETY: NULL or NUL-terminated strings, and a writable `out`.
    let status = unsafe {
        jaccl_rs_init(
            rank,
            as_ptr(devices),
            as_ptr(coordinator),
            flags,
            timeout_ns,
            &raw mut out,
        )
    };
    if !out.is_null() {
        // SAFETY: a group `jaccl_rs_init` returned.
        unsafe { jaccl_rs_free(out) };
    }
    (status, out.is_null())
}

#[test]
fn init_rejects_invalid_arguments() {
    let coordinator = Some(c"127.0.0.1:1");
    let expect = |(status, cleared): (i32, bool), message: &str| {
        assert_eq!(status, status::INVALID, "{message}");
        assert!(cleared, "{message}: *out not cleared");
        assert!(
            last_error().contains(message),
            "{message}: {}",
            last_error()
        );
    };
    expect(
        init(0, Some(DEVICES), coordinator, 1 << 7, -1),
        "unknown flags",
    );
    expect(init(-1, Some(DEVICES), coordinator, 0, -1), "rank -1");
    expect(init(0, None, coordinator, 0, -1), "devices_json is NULL");
    expect(init(0, Some(DEVICES), None, 0, -1), "coordinator is NULL");
    expect(init(0, Some(c"[[null"), coordinator, 0, -1), "invalid");
    expect(init(5, Some(DEVICES), coordinator, 0, -1), "out of range");
    // SAFETY: NULL `out` is rejected.
    let status = unsafe {
        jaccl_rs_init(
            0,
            DEVICES.as_ptr(),
            c"127.0.0.1:1".as_ptr(),
            0,
            -1,
            ptr::null_mut(),
        )
    };
    assert_eq!(status, status::INVALID);
}

#[test]
fn init_times_out_without_peers() {
    let port = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let coordinator = CString::new(format!("127.0.0.1:{port}")).unwrap();
    let (status, cleared) = init(0, Some(DEVICES), Some(&coordinator), 0, 100_000_000);
    // Without librdma.dylib, init stops before connecting.
    assert!(
        status == status::TIMEOUT || status == status::UNAVAILABLE,
        "{status}: {}",
        last_error()
    );
    assert!(cleared);
}

#[test]
fn a_setup_step_reports_what_failed_in_it() {
    let error = Error::Setup {
        step: "open",
        device: "rdma_en9".into(),
        peer: "the peer".into(),
        source: Box::new(Error::Config("no such device".into())),
    };
    let fail = Fail::from(error);
    assert_eq!(fail.status, status::INVALID);
    assert!(
        fail.message.contains("open on rdma_en9"),
        "{}",
        fail.message
    );

    let requirements = "ring, 2 ranks, 2 wires, 4 queue pairs per rank";
    let fail = Fail::from(Error::CollectiveSetup {
        device: "rdma_en9".into(),
        requirements: requirements.into(),
        source: Box::new(Error::Transfer("queue pair unavailable".into())),
    });
    assert_eq!(fail.status, status::FAILED);
    assert!(fail.message.contains(requirements), "{}", fail.message);
    assert!(
        fail.message.contains("queue pair unavailable"),
        "{}",
        fail.message
    );
}

/// Exercise ownership transfer through the C ABI with a custom all-gather.
#[test]
fn close_consumes_both_handles() {
    let ranks: Vec<_> = pair(SizeClasses::Enabled)
        .into_iter()
        .map(|rank| {
            thread::spawn(move || {
                let handle = Arc::into_inner(rank).unwrap();
                let ptr = Box::into_raw(Box::new(handle));
                // SAFETY: no other user and close takes sole ownership.
                unsafe { close(ptr, 5_000_000_000) }
            })
        })
        .collect();
    for rank in ranks {
        assert_eq!(rank.join().unwrap(), status::OK);
    }
}

/// A timed-out close still owns the handle. Only the independent abort
/// handle can be queried afterwards.
#[test]
fn close_consumes_a_timed_out_handle() {
    let mut handles = pair(SizeClasses::Enabled);
    let first = handles.pop().unwrap();
    let handle = Arc::into_inner(first).unwrap();
    let abort = handle.abort.clone();
    let ptr = Box::into_raw(Box::new(handle));
    // SAFETY: sole owner, consumed here.
    assert_eq!(unsafe { close(ptr, 0) }, status::TIMEOUT);
    std::assert_matches!(abort.check(), Err(Error::TimedOut(_)));
}
