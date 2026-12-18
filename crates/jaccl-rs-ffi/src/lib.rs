//! C ABI for [`jaccl_rs`]: blocking collectives on host buffers, with
//! per-call timeouts and abort, for C callers and Python's `ctypes`.
//!
//! The contract is `include/jaccl_rs.h`; this crate builds
//! `libjaccl_rs_ffi.dylib` on macOS and `libjaccl_rs_ffi.so` on Linux. See the README for a `ctypes` example.

use std::any::Any;
use std::cell::RefCell;
use std::ffi::{CStr, CString, c_char, c_void};
use std::panic::{self, AssertUnwindSafe};
use std::sync::{Mutex, TryLockError};
use std::time::{Duration, Instant};
use std::{ptr, slice};

use jaccl_rs::{
    AbortHandle, Config, Error, Gather, Group, Link, RdmaBackend, RdmaLink, SizeClasses,
};

/// The ABI version (`JACCL_RS_ABI_VERSION`).
pub const ABI_VERSION: u32 = 1;

/// Status codes (`JACCL_RS_OK`, `JACCL_RS_ERR_*`).
pub mod status {
    /// Success.
    pub const OK: i32 = 0;
    /// An argument or the configuration is invalid.
    pub const INVALID: i32 = -1;
    /// A deadline passed.
    pub const TIMEOUT: i32 = -2;
    /// The group was aborted.
    pub const ABORTED: i32 = -3;
    /// A transfer, verbs call or side channel operation failed.
    pub const FAILED: i32 = -4;
    /// Another call is running on the group.
    pub const BUSY: i32 = -5;
    /// A caught panic.
    pub const INTERNAL: i32 = -6;
    /// The native RDMA provider is unavailable.
    pub const UNAVAILABLE: i32 = -7;
    /// Nothing could be done without waiting; nothing was accepted.
    pub const WOULD_BLOCK: i32 = -8;
    /// The output buffer is too small; the message stays queued.
    pub const TRUNCATED: i32 = -9;
    /// The peer closed the channel.
    pub const CLOSED: i32 = -10;
    /// A channel set's member voted to commit but couldn't learn the
    /// decision: the set may have committed.
    pub const OUTCOME_UNKNOWN: i32 = -11;
}

/// `jaccl_rs_init` flag: prefer a ring (`JACCL_RS_PREFER_RING`).
pub const PREFER_RING: u32 = 1 << 0;
/// `jaccl_rs_channel_set_open` flag: the set's channels share their fate
/// (`JACCL_RS_CHANNEL_SET_SHARED_FAILURE`).
pub const CHANNEL_SET_SHARED_FAILURE: u32 = 1 << 0;
/// `jaccl_rs_init` flag: enable the abort channel (`JACCL_RS_ABORT_CHANNEL`).
pub const ABORT_CHANNEL: u32 = 1 << 1;

/// Use mapped transport slots where available.
pub const MAPPED: u32 = 1 << 2;
/// Channel flag reserving the Linux TX arena for staging.
pub const MAPPED_STAGING: u32 = 1 << 3;
/// Select cooperative, shortest-path group routing.
pub const ROUTED: u32 = 1 << 4;

/// Configure one provider for a group or channel.
fn provider(flags: u32) -> Outcome<RdmaBackend> {
    require_provider()?;
    let backend = RdmaBackend::new()?
        .with_mapped_buffers(flags & MAPPED != 0)
        .with_mapped_staging(flags & MAPPED_STAGING != 0);
    Ok(backend)
}

/// A failed call: its status and description.
#[derive(Debug)]
struct Fail {
    status: i32,
    message: String,
}

impl Fail {
    fn new(status: i32, message: impl Into<String>) -> Self {
        Self {
            status,
            message: message.into(),
        }
    }

    fn invalid(message: impl Into<String>) -> Self {
        Self::new(status::INVALID, message)
    }

    fn panicked(payload: &(dyn Any + Send)) -> Self {
        let message = payload
            .downcast_ref::<&str>()
            .map(ToString::to_string)
            .or_else(|| payload.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "a panic".into());
        Self::new(status::INTERNAL, format!("internal error: {message}"))
    }
}

/// Report the native provider failure before entering a rendezvous.
fn require_provider() -> Outcome<()> {
    if jaccl_rs::is_available() {
        return Ok(());
    }
    let message = if cfg!(target_os = "linux") {
        "no Thunderbolt UC service node in /dev"
    } else {
        "librdma.dylib can't be loaded (macOS 26.2 or later is required)"
    };
    Err(Fail::new(status::UNAVAILABLE, message))
}

/// The status for `error`: a setup step's error by what failed in it.
fn status_of(error: &Error) -> i32 {
    match error {
        Error::Setup { source, .. } | Error::CollectiveSetup { source, .. } => status_of(source),
        Error::Config(_) | Error::InvalidArgument(_) => status::INVALID,
        Error::TimedOut(_) => status::TIMEOUT,
        Error::Aborted(_) => status::ABORTED,
        Error::WouldBlock => status::WOULD_BLOCK,
        Error::Truncated { .. } => status::TRUNCATED,
        Error::Closed(_) => status::CLOSED,
        Error::OutcomeUnknown(_) => status::OUTCOME_UNKNOWN,
        _ => status::FAILED,
    }
}

impl From<Error> for Fail {
    fn from(error: Error) -> Self {
        Self::new(status_of(&error), error.to_string())
    }
}

type Outcome<T = ()> = Result<T, Fail>;

thread_local! {
    static LAST_ERROR: RefCell<CString> = RefCell::new(CString::default());
}

fn record(fail: &Fail) {
    let message = CString::new(fail.message.replace('\0', " ")).unwrap_or_default();
    LAST_ERROR.with(|last| *last.borrow_mut() = message);
}

/// Runs `body`, turning failures and panics into a status and recording
/// the failure's description.
fn guard(body: impl FnOnce() -> Outcome) -> i32 {
    let outcome = panic::catch_unwind(AssertUnwindSafe(body))
        .unwrap_or_else(|payload| Err(Fail::panicked(&*payload)));
    match outcome {
        Ok(()) => status::OK,
        Err(fail) => {
            record(&fail);
            fail.status
        }
    }
}

/// A group behind the C ABI: one call at a time, and an abort handle and
/// the group's shape readable without waiting for it.
pub struct Handle<L: Link = RdmaLink> {
    group: Mutex<Group<L>>,
    abort: AbortHandle,
    rank: i32,
    size: i32,
}

/// The C type `jaccl_rs_group`.
#[allow(non_camel_case_types, reason = "C type name")]
pub type jaccl_rs_group = Handle;

/// The C type `jaccl_rs_abort_handle`.
#[allow(non_camel_case_types, reason = "C type name")]
pub struct jaccl_rs_abort_handle(AbortHandle);

impl<L: Link> Handle<L> {
    fn new(group: Group<L>) -> Outcome<Self> {
        let shape = |value: usize| {
            i32::try_from(value).map_err(|_| Fail::invalid("the group is too large"))
        };
        Ok(Self {
            abort: group.abort_handle(),
            rank: shape(group.rank())?,
            size: shape(group.size())?,
            group: Mutex::new(group),
        })
    }

    /// Runs `prepare` (argument checks, then output initialization) and
    /// `op` on the group, unless another call is running. One deadline,
    /// fixed when the call is accepted, covers both. A panic aborts the
    /// group.
    fn call<T, R>(
        &self,
        timeout: Option<Duration>,
        prepare: impl FnOnce(&Group<L>) -> jaccl_rs::Result<T>,
        op: impl FnOnce(&mut Group<L>, T) -> jaccl_rs::Result<R>,
    ) -> Outcome<R> {
        let mut group = match self.group.try_lock() {
            Ok(group) => group,
            Err(TryLockError::WouldBlock) => {
                return Err(Fail::new(
                    status::BUSY,
                    "another call is running on this group",
                ));
            }
            // Only a panic poisons the lock, and it aborted the group.
            Err(TryLockError::Poisoned(_)) => {
                self.check()?;
                return Err(Fail::new(status::INTERNAL, "an earlier call panicked"));
            }
        };
        let deadline = timeout.and_then(|timeout| Instant::now().checked_add(timeout));
        let run = || {
            let prepared = prepare(&group)?;
            group.set_timeout(None);
            group.set_deadline(deadline);
            op(&mut group, prepared)
        };
        match panic::catch_unwind(AssertUnwindSafe(run)) {
            Ok(result) => Ok(result?),
            Err(payload) => {
                self.abort.abort("a jaccl-rs call panicked");
                Err(Fail::panicked(&*payload))
            }
        }
    }

    fn check(&self) -> Outcome {
        Ok(self.abort.check()?)
    }
}

/// A timeout in nanoseconds; negative waits indefinitely.
fn timeout(nanos: i64) -> Option<Duration> {
    u64::try_from(nanos).ok().map(Duration::from_nanos)
}

fn index(value: i32, name: &str) -> Outcome<usize> {
    usize::try_from(value).map_err(|_| Fail::invalid(format!("{name} {value} is negative")))
}

/// # Safety
///
/// `group` is NULL or points to a live handle.
unsafe fn handle<'a, L: Link>(group: *const Handle<L>) -> Outcome<&'a Handle<L>> {
    // SAFETY: the caller guarantees `group` is NULL or live.
    unsafe { group.as_ref() }.ok_or_else(|| Fail::invalid("group is NULL"))
}

/// # Safety
///
/// `text` is NULL or a NUL-terminated string valid for the returned
/// lifetime.
unsafe fn string<'a>(text: *const c_char, name: &str) -> Outcome<&'a str> {
    if text.is_null() {
        return Err(Fail::invalid(format!("{name} is NULL")));
    }
    // SAFETY: the caller guarantees a NUL-terminated string.
    unsafe { CStr::from_ptr(text) }
        .to_str()
        .map_err(|_| Fail::invalid(format!("{name} is not UTF-8")))
}

/// Checks `len` bytes at `ptr` can form a slice: non-NULL unless empty, and
/// at most `isize::MAX` bytes.
fn check_buffer(ptr: *const c_void, len: usize, name: &str) -> Outcome {
    if len > 0 && ptr.is_null() {
        return Err(Fail::invalid(format!("{name} is NULL")));
    }
    if isize::try_from(len).is_err() {
        return Err(Fail::invalid(format!("{name} is too large")));
    }
    Ok(())
}

/// # Safety
///
/// `ptr` is valid for reads of `len` bytes, unchanged for the returned
/// lifetime ([`check_buffer`] passed).
unsafe fn bytes<'a>(ptr: *const c_void, len: usize) -> &'a [u8] {
    if len == 0 {
        return &[];
    }
    // SAFETY: non-NULL, in bounds and valid per the caller.
    unsafe { slice::from_raw_parts(ptr.cast(), len) }
}

/// Zeroes `len` bytes at `ptr` and returns them as a slice. The caller's
/// memory may be uninitialized, which a `&mut [u8]` must not be.
///
/// # Safety
///
/// `ptr` is valid for writes of `len` bytes, unaliased for the returned
/// lifetime ([`check_buffer`] passed).
unsafe fn zeroed<'a>(ptr: *mut c_void, len: usize) -> &'a mut [u8] {
    if len == 0 {
        return &mut [];
    }
    let ptr = ptr.cast::<u8>();
    #[cfg(test)]
    let start = tests::INIT_TIME.get().map(|_| Instant::now());

    // SAFETY: non-NULL, in bounds and exclusive per the caller; zeroing
    // initializes every byte before the slice exists.
    unsafe {
        ptr.write_bytes(0, len);
        #[cfg(test)]
        if let Some(start) = start {
            tests::INIT_TIME.set(Some(start.elapsed()));
        }
        slice::from_raw_parts_mut(ptr, len)
    }
}

/// Fails if two non-empty buffers overlap.
fn check_disjoint(a: *const c_void, a_len: usize, b: *const c_void, b_len: usize) -> Outcome {
    let (a, b) = (a.addr(), b.addr());
    if a_len > 0 && b_len > 0 && a < b.saturating_add(b_len) && b < a.saturating_add(a_len) {
        return Err(Fail::invalid("input and output overlap"));
    }
    Ok(())
}

/// The library's ABI version.
#[unsafe(no_mangle)]
pub extern "C" fn jaccl_rs_abi_version() -> u32 {
    ABI_VERSION
}

/// Forms a group; see `jaccl_rs.h`.
///
/// # Safety
///
/// `devices_json` and `coordinator` are NULL or NUL-terminated strings, and
/// `out` is NULL or valid for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_init(
    rank: i32,
    devices_json: *const c_char,
    coordinator: *const c_char,
    flags: u32,
    setup_timeout_ns: i64,
    out: *mut *mut jaccl_rs_group,
) -> i32 {
    guard(|| {
        if out.is_null() {
            return Err(Fail::invalid("out is NULL"));
        }
        // SAFETY: `out` is valid for writes (caller).
        unsafe { out.write(ptr::null_mut()) };
        if flags & !(PREFER_RING | ABORT_CHANNEL | MAPPED | ROUTED) != 0 {
            return Err(Fail::invalid(format!("unknown flags {flags:#x}")));
        }
        let rank = index(rank, "rank")?;
        // SAFETY: NULL or NUL-terminated (caller).
        let devices = unsafe { string(devices_json, "devices_json") }?;
        // SAFETY: as above.
        let coordinator = unsafe { string(coordinator, "coordinator") }?;
        let config = Config::new(rank, Config::parse_devices(devices)?)?
            .with_coordinator(coordinator)
            .with_prefer_ring(flags & PREFER_RING != 0)
            .with_routing(flags & ROUTED != 0)
            .with_abort_channel(flags & ABORT_CHANNEL != 0)
            .with_setup_timeout(timeout(setup_timeout_ns));
        let mut backend = provider(flags)?;
        let handle = Handle::new(Group::connect(
            &mut backend,
            &config,
            SizeClasses::detect(),
        )?)?;
        // SAFETY: as above.
        unsafe { out.write(Box::into_raw(Box::new(handle))) };
        Ok(())
    })
}

/// This rank, or `JACCL_RS_ERR_INVALID`.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_rank(group: *const jaccl_rs_group) -> i32 {
    // SAFETY: forwarded from the caller.
    let handle = unsafe { handle(group) };
    handle.map_or_else(|fail| guard(|| Err(fail)), |handle| handle.rank)
}

/// The number of ranks, or `JACCL_RS_ERR_INVALID`.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_size(group: *const jaccl_rs_group) -> i32 {
    // SAFETY: forwarded from the caller.
    let handle = unsafe { handle(group) };
    handle.map_or_else(|fail| guard(|| Err(fail)), |handle| handle.size)
}

/// # Safety
///
/// As [`jaccl_rs_all_gather`].
unsafe fn all_gather<L: Link>(
    group: *const Handle<L>,
    input: *const c_void,
    n_bytes: usize,
    output: *mut c_void,
    output_capacity: usize,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(group) }?;
        let total = n_bytes
            .checked_mul(index(handle.size, "size")?)
            .ok_or_else(|| Fail::invalid("size * n_bytes overflows"))?;
        if output_capacity < total {
            return Err(Fail::invalid(format!(
                "output holds {output_capacity} bytes but {total} are needed"
            )));
        }
        check_buffer(input, n_bytes, "input")?;
        check_buffer(output, total, "output")?;
        check_disjoint(input, n_bytes, output, total)?;
        handle.call(
            timeout(timeout_ns),
            // SAFETY: checked above. Formed only once this call holds the
            // group; the caller keeps both valid, and the output exclusive,
            // until it returns.
            |_| Ok(unsafe { (bytes(input, n_bytes), zeroed(output, total)) }),
            |group, (input, output)| group.all_gather(input, output),
        )
    })
}

/// Gathers every rank's bytes; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group; `input` is valid for reads of
/// `n_bytes`, and `output` for writes of `output_capacity` bytes, for the
/// call (NULL only when the length is 0).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_all_gather(
    group: *mut jaccl_rs_group,
    input: *const c_void,
    n_bytes: usize,
    output: *mut c_void,
    output_capacity: usize,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { all_gather(group, input, n_bytes, output, output_capacity, timeout_ns) }
}

/// # Safety
///
/// Synchronous access to one transport slot at a time.
struct Callbacks {
    context: *mut c_void,
    produce: unsafe extern "C" fn(*mut c_void, usize, *mut u8, usize) -> i32,
    consume: unsafe extern "C" fn(*mut c_void, usize, usize, *const u8, usize) -> i32,
}

impl Gather for Callbacks {
    fn produce(&mut self, offset: usize, slot: &mut [u8]) -> jaccl_rs::Result<()> {
        // SAFETY: the C caller guarantees synchronous, non-retaining access.
        let rc = unsafe { (self.produce)(self.context, offset, slot.as_mut_ptr(), slot.len()) };
        if rc != 0 {
            return Err(Error::Transfer(format!("producer failed ({rc})")));
        }
        Ok(())
    }

    fn consume(&mut self, rank: usize, offset: usize, slot: &[u8]) -> jaccl_rs::Result<()> {
        // SAFETY: the slot stays readable until the callback returns.
        let rc = unsafe { (self.consume)(self.context, rank, offset, slot.as_ptr(), slot.len()) };
        if rc != 0 {
            return Err(Error::Transfer(format!("consumer failed ({rc})")));
        }
        Ok(())
    }
}

/// Gather directly through synchronous producer and consumer callbacks.
///
/// # Safety
///
/// The group and context must stay valid and callbacks must respect the
/// access and lifetime rules in `jaccl_rs.h`, including on failure.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_all_gather_with(
    group: *const jaccl_rs_group,
    bytes: usize,
    context: *mut c_void,
    produce: Option<unsafe extern "C" fn(*mut c_void, usize, *mut u8, usize) -> i32>,
    consume: Option<unsafe extern "C" fn(*mut c_void, usize, usize, *const u8, usize) -> i32>,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: live group or NULL (caller).
        let group = unsafe { handle(group) }?;
        let mut io = Callbacks {
            context,
            produce: produce.ok_or_else(|| Fail::invalid("NULL producer"))?,
            consume: consume.ok_or_else(|| Fail::invalid("NULL consumer"))?,
        };
        group.call(
            timeout(timeout_ns),
            |_| Ok(()),
            |group, ()| group.all_gather_with(bytes, &mut io),
        )
    })
}

/// As [`jaccl_rs_send`].
unsafe fn send<L: Link>(
    group: *const Handle<L>,
    data: *const c_void,
    n_bytes: usize,
    dst: i32,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(group) }?;
        let dst = index(dst, "dst")?;
        check_buffer(data, n_bytes, "data")?;
        handle.call(
            timeout(timeout_ns),
            |group| {
                group.check_peer(dst)?;
                // SAFETY: checked above; valid until the call returns
                // (caller).
                Ok(unsafe { bytes(data, n_bytes) })
            },
            |group, data| group.send(data, dst),
        )
    })
}

/// Sends bytes to one rank; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group; `data` is valid for reads of `n_bytes`
/// for the call (NULL only when `n_bytes` is 0).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_send(
    group: *mut jaccl_rs_group,
    data: *const c_void,
    n_bytes: usize,
    dst: i32,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { send(group, data, n_bytes, dst, timeout_ns) }
}

/// # Safety
///
/// As [`jaccl_rs_recv`].
unsafe fn recv<L: Link>(
    group: *const Handle<L>,
    output: *mut c_void,
    n_bytes: usize,
    src: i32,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(group) }?;
        let src = index(src, "src")?;
        check_buffer(output, n_bytes, "output")?;
        handle.call(
            timeout(timeout_ns),
            |group| {
                // Before zeroing: an invalid peer leaves the output untouched.
                group.check_peer(src)?;
                // SAFETY: checked above. Formed only once this call holds
                // the group; the caller keeps it valid and exclusive until
                // it returns.
                Ok(unsafe { zeroed(output, n_bytes) })
            },
            |group, output| group.recv(output, src),
        )
    })
}

/// Receives bytes from one rank; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group; `output` is valid for writes of
/// `n_bytes` for the call (NULL only when `n_bytes` is 0).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_recv(
    group: *mut jaccl_rs_group,
    output: *mut c_void,
    n_bytes: usize,
    src: i32,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { recv(group, output, n_bytes, src, timeout_ns) }
}

/// Relay one routed transfer on an intermediate rank.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_forward(
    group: *mut jaccl_rs_group,
    src: i32,
    dst: i32,
    n_bytes: usize,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(group) }?;
        let src = index(src, "src")?;
        let dst = index(dst, "dst")?;
        handle.call(
            timeout(timeout_ns),
            |_| Ok(()),
            |group, ()| group.forward(src, dst, n_bytes),
        )
    })
}

/// # Safety
///
/// As [`jaccl_rs_barrier`].
unsafe fn barrier<L: Link>(group: *const Handle<L>, timeout_ns: i64) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(group) }?;
        handle.call(timeout(timeout_ns), |_| Ok(()), |group, ()| group.barrier())
    })
}

/// Waits for every rank; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_barrier(group: *mut jaccl_rs_group, timeout_ns: i64) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { barrier(group, timeout_ns) }
}

/// # Safety
///
/// As [`jaccl_rs_check`].
unsafe fn check<L: Link>(group: *const Handle<L>) -> i32 {
    // SAFETY: forwarded from the caller.
    guard(|| unsafe { handle(group) }?.check())
}

/// `JACCL_RS_OK` while the group is usable; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_check(group: *const jaccl_rs_group) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { check(group) }
}

/// # Safety
///
/// As [`jaccl_rs_abort_handle_new`].
unsafe fn abort_handle_new<L: Link>(group: *const Handle<L>) -> *mut jaccl_rs_abort_handle {
    // SAFETY: forwarded from the caller.
    match unsafe { handle(group) } {
        Ok(handle) => Box::into_raw(Box::new(jaccl_rs_abort_handle(handle.abort.clone()))),
        Err(fail) => {
            record(&fail);
            ptr::null_mut()
        }
    }
}

/// A handle that aborts `group` from any thread; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_abort_handle_new(
    group: *const jaccl_rs_group,
) -> *mut jaccl_rs_abort_handle {
    // SAFETY: forwarded from the caller.
    unsafe { abort_handle_new(group) }
}

/// Aborts the handle's group; see `jaccl_rs.h`.
///
/// # Safety
///
/// `handle` is NULL or a live abort handle, and `reason` is NULL or a
/// NUL-terminated string.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_abort(
    handle: *const jaccl_rs_abort_handle,
    reason: *const c_char,
) -> i32 {
    guard(|| {
        // SAFETY: NULL or live (caller).
        let handle = unsafe { handle.as_ref() }.ok_or_else(|| Fail::invalid("handle is NULL"))?;
        let reason = if reason.is_null() {
            "aborted".into()
        } else {
            // SAFETY: NUL-terminated (caller).
            unsafe { CStr::from_ptr(reason) }.to_string_lossy()
        };
        handle.0.abort(&reason);
        Ok(())
    })
}

/// Frees an abort handle.
///
/// # Safety
///
/// `handle` is NULL or a live abort handle, not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_abort_handle_free(handle: *mut jaccl_rs_abort_handle) {
    if !handle.is_null() {
        // SAFETY: from `Box::into_raw`, freed once (caller).
        drop(unsafe { Box::from_raw(handle) });
    }
}

/// # Safety
///
/// As [`jaccl_rs_close`].
unsafe fn close<L: Link>(group: *mut Handle<L>, timeout_ns: i64) -> i32 {
    guard(|| {
        if group.is_null() {
            return Err(Fail::invalid("group is NULL"));
        }
        // SAFETY: sole owner, originally returned by Box::into_raw.
        let Handle { group, .. } = *unsafe { Box::from_raw(group) };
        let mut group = group
            .into_inner()
            .map_err(|_| Fail::new(status::INTERNAL, "an earlier call panicked"))?;
        group.set_deadline(None);
        group.set_timeout(timeout(timeout_ns));
        Ok(group.close()?)
    })
}

/// Acknowledges group shutdown and consumes the handle, even on failure.
///
/// # Safety
///
/// `group` is NULL or a live group with no concurrent use. Never use or
/// free it after this call.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_close(group: *mut jaccl_rs_group, timeout_ns: i64) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { close(group, timeout_ns) }
}

/// # Safety
///
/// As [`jaccl_rs_free`].
unsafe fn free<L: Link>(group: *mut Handle<L>) {
    if !group.is_null() {
        guard(|| {
            // SAFETY: from `Box::into_raw`, freed once, with no call running
            // (caller).
            drop(unsafe { Box::from_raw(group) });
            Ok(())
        });
    }
}

/// Frees a group; see `jaccl_rs.h`.
///
/// # Safety
///
/// `group` is NULL or a live group with no call running, not used
/// afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_free(group: *mut jaccl_rs_group) {
    // SAFETY: forwarded from the caller.
    unsafe { free(group) }
}

/// The most recent failure on this thread, or "".
#[unsafe(no_mangle)]
pub extern "C" fn jaccl_rs_last_error() -> *const c_char {
    LAST_ERROR.with(|last| last.borrow().as_ptr())
}

mod channel;
mod reduce;

#[cfg(test)]
mod tests;
