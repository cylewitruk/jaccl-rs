//! The channel functions of the C ABI; see `jaccl_rs.h`.

use std::ffi::{c_char, c_int, c_void};
use std::io;
use std::net::TcpStream;
use std::os::fd::{AsRawFd as _, FromRawFd as _, OwnedFd};
use std::os::unix::net::UnixStream;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::time::Instant;
mod region;

use std::{mem, ptr};

use jaccl_rs::channel::PROTOCOL_VERSION;
use jaccl_rs::{
    Backend, Channel, ChannelBuilder, ChannelOptions, ChannelSet, Config, Error, Event,
    FailureDomain, Link, RdmaLink, Ready, RequestId, SetupContext, Ticket, ZeroCopy,
};

use super::{
    Fail, MAPPED, MAPPED_STAGING, Outcome, bytes, check_buffer, guard, index,
    jaccl_rs_abort_handle, provider, record, status, string, timeout,
};

/// `jaccl_rs_channel_event` kind: a reply can be claimed.
pub const EVENT_REPLY: u32 = 1;
/// `jaccl_rs_channel_event` kind: an unsolicited message can be served.
pub const EVENT_INCOMING: u32 = 2;

/// A channel behind the C ABI.
pub struct ChannelHandle<L: Link = RdmaLink> {
    channel: Channel<L>,
    /// Stable registration identity, including after handle destruction.
    identity: Arc<()>,
}

/// The C type `jaccl_rs_channel`.
#[allow(non_camel_case_types, reason = "C type name")]
pub type jaccl_rs_channel = ChannelHandle;

/// The C type `jaccl_rs_channel_options`. A zero field takes its default.
#[allow(non_camel_case_types, reason = "C type name")]
#[repr(C)]
#[derive(Clone, Copy, Debug, Default)]
pub struct jaccl_rs_channel_options {
    /// `sizeof(jaccl_rs_channel_options)`.
    pub size: u32,
    /// Receive slots this rank keeps posted (1 to 32, at most 1,023 frames
    /// in all).
    pub recv_slots: u32,
    /// Unsolicited messages held unclaimed at most.
    pub inbox: u32,
    /// Segments in flight at most (1 to 32; fewer if the peer's slots would
    /// exceed 1,023 frames).
    pub send_slots: u32,
    /// Requests awaiting replies at most.
    pub max_outstanding: u32,
    /// Channel transport flags.
    pub reserved: u32,
    /// The largest message this rank receives.
    pub max_recv_payload: u64,
    /// This rank's receive slot size, in whole 4 KiB frames (at most
    /// 1,023); 0 sizes one slot to fit the largest message, up to that.
    /// Added in channel version 2.
    pub recv_slot_bytes: u64,
}

/// `sizeof` the version 1 options, which end before `recv_slot_bytes`.
const OPTIONS_V1_SIZE: usize = mem::offset_of!(jaccl_rs_channel_options, recv_slot_bytes);

/// The C type `jaccl_rs_channel_event`.
#[allow(non_camel_case_types, reason = "C type name")]
#[repr(C)]
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct jaccl_rs_channel_event {
    /// [`EVENT_REPLY`] or [`EVENT_INCOMING`].
    pub kind: u32,
    /// Reserved; zero.
    pub reserved: u32,
    /// The reply's ticket; 0 for an incoming message.
    pub ticket: u64,
    /// The message's tag.
    pub tag: u64,
    /// The message's length.
    pub len: u64,
}

impl From<Event> for jaccl_rs_channel_event {
    fn from(event: Event) -> Self {
        let len = |len: usize| u64::try_from(len).unwrap_or(u64::MAX);
        match event {
            Event::Reply {
                ticket,
                tag,
                len: n,
            } => Self {
                kind: EVENT_REPLY,
                reserved: 0,
                ticket: ticket.id(),
                tag,
                len: len(n),
            },
            Event::Incoming { tag, len: n } => Self {
                kind: EVENT_INCOMING,
                reserved: 0,
                ticket: 0,
                tag,
                len: len(n),
            },
        }
    }
}

/// How long a call may wait: `timeout_ns` 0 doesn't wait, negative waits
/// indefinitely.
#[derive(Clone, Copy)]
enum Wait {
    Try,
    Until(Option<Instant>),
}

impl Wait {
    fn of(timeout_ns: i64) -> Self {
        if timeout_ns == 0 {
            Self::Try
        } else {
            Self::Until(timeout(timeout_ns).and_then(|after| Instant::now().checked_add(after)))
        }
    }
}

impl<L: Link> ChannelHandle<L> {
    fn new(channel: Channel<L>) -> Self {
        Self {
            channel,
            identity: Arc::new(()),
        }
    }

    /// Runs `op` on the channel; a panic aborts the channel.
    fn call<R>(&self, op: impl FnOnce(&Channel<L>) -> jaccl_rs::Result<R>) -> Outcome<R> {
        match panic::catch_unwind(AssertUnwindSafe(|| op(&self.channel))) {
            Ok(result) => Ok(result?),
            Err(payload) => {
                self.channel
                    .abort_handle()
                    .abort("a jaccl-rs call panicked");
                Err(Fail::panicked(&*payload))
            }
        }
    }
}

/// # Safety
///
/// `channel` is NULL or points to a live channel.
unsafe fn handle<'a, L: Link>(channel: *const ChannelHandle<L>) -> Outcome<&'a ChannelHandle<L>> {
    // SAFETY: the caller guarantees `channel` is NULL or live.
    unsafe { channel.as_ref() }.ok_or_else(|| Fail::invalid("channel is NULL"))
}

/// # Safety
///
/// `out` is NULL or valid for writes.
unsafe fn store<T>(out: *mut T, value: T, name: &str) -> Outcome {
    if out.is_null() {
        return Err(Fail::invalid(format!("{name} is NULL")));
    }
    // SAFETY: non-NULL and writable (caller).
    unsafe { out.write(value) };
    Ok(())
}

/// The options `options` describes over the defaults.
///
/// # Safety
///
/// `options` is NULL or valid for reads of its leading `size` field and,
/// if that is the size of a known version of the struct, of that many
/// bytes.
unsafe fn options(options: *const jaccl_rs_channel_options) -> Outcome<(ChannelOptions, u32)> {
    let mut resolved = ChannelOptions::default();
    if options.is_null() {
        return Ok((resolved, 0));
    }
    // SAFETY: the `size` field comes first; readable (caller). Nothing
    // beyond it is read until it names a known version.
    let size = unsafe { options.cast::<u32>().read() };
    let size = usize::try_from(size).unwrap_or(usize::MAX);
    if size != OPTIONS_V1_SIZE && size != mem::size_of::<jaccl_rs_channel_options>() {
        return Err(Fail::invalid(format!(
            "options size {size} is not sizeof(jaccl_rs_channel_options)"
        )));
    }
    let mut given = jaccl_rs_channel_options::default();
    // SAFETY: the caller's struct holds `size` readable bytes, a prefix of
    // ours (a known version's size).
    unsafe {
        ptr::copy_nonoverlapping(options.cast::<u8>(), (&raw mut given).cast::<u8>(), size);
    }
    let set = |value: u32, field: &mut usize| {
        if value != 0 {
            *field = usize::try_from(value).unwrap_or(usize::MAX);
        }
    };
    set(given.recv_slots, &mut resolved.recv_slots);
    set(given.inbox, &mut resolved.inbox);
    set(given.send_slots, &mut resolved.send_slots);
    set(given.max_outstanding, &mut resolved.max_outstanding);
    if given.max_recv_payload != 0 {
        resolved.max_recv_payload = usize::try_from(given.max_recv_payload)
            .map_err(|_| Fail::invalid("max_recv_payload is too large"))?;
    }
    if given.recv_slot_bytes != 0 {
        resolved.recv_slot_bytes = Some(
            usize::try_from(given.recv_slot_bytes)
                .map_err(|_| Fail::invalid("recv_slot_bytes is too large"))?,
        );
    }
    if given.reserved & !(MAPPED | MAPPED_STAGING) != 0 {
        return Err(Fail::invalid("unknown channel flags"));
    }
    Ok((resolved, given.reserved))
}

/// The channel data protocol version, 2 for this library.
#[unsafe(no_mangle)]
pub extern "C" fn jaccl_rs_channel_version() -> u32 {
    u32::from(PROTOCOL_VERSION)
}

/// Opens a channel to the other rank; see `jaccl_rs.h`.
///
/// # Safety
///
/// `devices_json` and `coordinator` are NULL or NUL-terminated strings,
/// `options` is NULL or a valid options struct, and `out` is NULL or valid
/// for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_open(
    rank: i32,
    devices_json: *const c_char,
    coordinator: *const c_char,
    options: *const jaccl_rs_channel_options,
    setup_timeout_ns: i64,
    out: *mut *mut jaccl_rs_channel,
) -> i32 {
    guard(|| {
        // SAFETY: NULL or writable (caller).
        unsafe { store(out, ptr::null_mut(), "out") }?;
        let rank = index(rank, "rank")?;
        // SAFETY: NULL or NUL-terminated (caller).
        let devices = unsafe { string(devices_json, "devices_json") }?;
        // SAFETY: as above.
        let coordinator = unsafe { string(coordinator, "coordinator") }?;
        // SAFETY: NULL or valid (caller).
        let (options, flags) = unsafe { self::options(options) }?;
        let config = Config::new(rank, Config::parse_devices(devices)?)?
            .with_coordinator(coordinator)
            .with_setup_timeout(timeout(setup_timeout_ns));
        let mut backend = provider(flags)?;
        let channel = if flags & MAPPED != 0 {
            Channel::connect_zero_copy(&mut backend, &config, &options, &ZeroCopy::new())?
        } else {
            Channel::connect(&mut backend, &config, &options)?
        };
        let handle = Box::into_raw(Box::new(ChannelHandle::new(channel)));
        // SAFETY: as above.
        unsafe { store(out, handle, "out") }
    })
}

/// An id argument meaning none: anonymous, or no expectation.
const NO_ID: u64 = u64::MAX;

/// Opens a channel over a connected stream socket; see `jaccl_rs.h`.
///
/// # Safety
///
/// `fd` is negative, or an open descriptor the caller exclusively owns and
/// hands over (it's closed on every path); `device` is NULL or a
/// NUL-terminated string; `options` is NULL or a valid options struct; and
/// `out` is NULL or valid for writes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_connect_fd(
    fd: c_int,
    device: *const c_char,
    options: *const jaccl_rs_channel_options,
    local_id: u64,
    expected_peer_id: u64,
    timeout_ns: i64,
    out: *mut *mut jaccl_rs_channel,
) -> i32 {
    let backend = provider;
    // SAFETY: forwarded from the caller.
    unsafe {
        connect_fd(
            backend,
            fd,
            device,
            options,
            (local_id, expected_peer_id),
            timeout_ns,
            out,
        )
    }
}

/// # Safety
///
/// As [`jaccl_rs_channel_connect_fd`].
unsafe fn connect_fd<B: Backend>(
    backend: impl FnOnce(u32) -> Outcome<B>,
    fd: c_int,
    device: *const c_char,
    options: *const jaccl_rs_channel_options,
    (local_id, expected_peer_id): (u64, u64),
    timeout_ns: i64,
    out: *mut *mut ChannelHandle<B::Link>,
) -> i32
where
    B::Link: 'static,
{
    guard(|| {
        if !out.is_null() {
            // SAFETY: non-NULL and writable (caller).
            unsafe { out.write(ptr::null_mut()) };
        }
        // SAFETY: `fd` is negative or owned by the caller (caller).
        let fd = unsafe { adopt(fd) }?;
        if out.is_null() {
            return Err(Fail::invalid("out is NULL"));
        }
        let stream = Stream::of(fd)?;
        // SAFETY: NULL or NUL-terminated (caller).
        let device = unsafe { string(device, "device") }?;
        // SAFETY: NULL or valid (caller).
        let (options, flags) = unsafe { self::options(options) }?;
        let mut builder = ChannelBuilder::new(device, options);
        if flags & MAPPED != 0 {
            builder = builder.zero_copy(ZeroCopy::new());
        }
        if local_id != NO_ID {
            builder = builder.local_id(local_id);
        }
        if expected_peer_id != NO_ID {
            builder = builder.expect_peer(expected_peer_id);
        }
        let cx = SetupContext::new(
            timeout(timeout_ns).and_then(|timeout| Instant::now().checked_add(timeout)),
            None,
        );
        let mut backend = backend(flags)?;
        let channel = match stream {
            Stream::Tcp(stream) => builder.connect(&mut backend, Ready(stream), &cx),
            Stream::Unix(stream) => builder.connect(&mut backend, Ready(stream), &cx),
        }?;
        let handle = Box::into_raw(Box::new(ChannelHandle::new(channel)));
        // SAFETY: checked non-NULL above; writable (caller).
        unsafe { store(out, handle, "out") }
    })
}

/// Opens this rank's channels to `peers` as one set; see `jaccl_rs.h`.
///
/// # Safety
///
/// `devices_json` and `coordinator` are NULL or NUL-terminated; `peers` is
/// NULL or valid for `n_peers` reads; `options` is NULL or valid for
/// `n_peers` reads of pointers, each NULL or a valid options struct;
/// `advertise` is NULL or NUL-terminated; `out` is NULL or valid for
/// `n_peers` writes.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments, reason = "mirrors the C signature")]
pub unsafe extern "C" fn jaccl_rs_channel_set_open(
    rank: i32,
    devices_json: *const c_char,
    coordinator: *const c_char,
    generation: u64,
    n_peers: u32,
    peers: *const i32,
    options: *const *const jaccl_rs_channel_options,
    advertise: *const c_char,
    flags: u32,
    timeout_ns: i64,
    out: *mut *mut jaccl_rs_channel,
) -> i32 {
    let backend = || provider(flags);
    // SAFETY: forwarded from the caller.
    unsafe {
        set_open(
            backend,
            (rank, devices_json, coordinator, generation),
            (n_peers, peers, options),
            advertise,
            flags,
            timeout_ns,
            out,
        )
    }
}

/// # Safety
///
/// As [`jaccl_rs_channel_set_open`].
unsafe fn set_open<B: Backend>(
    backend: impl FnOnce() -> Outcome<B>,
    (rank, devices_json, coordinator, generation): (i32, *const c_char, *const c_char, u64),
    (n_peers, peers, options): (u32, *const i32, *const *const jaccl_rs_channel_options),
    advertise: *const c_char,
    flags: u32,
    timeout_ns: i64,
    out: *mut *mut ChannelHandle<B::Link>,
) -> i32
where
    B::Link: 'static,
{
    guard(|| {
        let n = usize::try_from(n_peers).map_err(|_| Fail::invalid("n_peers is too large"))?;
        if !out.is_null() {
            for i in 0..n {
                // SAFETY: valid for `n_peers` writes (caller).
                unsafe { out.add(i).write(ptr::null_mut()) };
            }
        }
        // Errors that keep this rank from joining: returned at once.
        let rank = index(rank, "rank")?;
        // SAFETY: NULL or NUL-terminated (caller).
        let devices = unsafe { string(devices_json, "devices_json") }?;
        // SAFETY: as above.
        let coordinator = unsafe { string(coordinator, "coordinator") }?;
        let config =
            Config::new(rank, Config::parse_devices(devices)?)?.with_coordinator(coordinator);
        // Everything else fails the set collectively, the backend starting
        // included (only for this rank's first edge).
        let mut builder =
            ChannelSet::from_config(&config, generation).with_leases(flags & MAPPED != 0);
        let mut ids = Vec::with_capacity(n);
        if n > 0 && peers.is_null() {
            builder = builder.local_error("peers is NULL");
        }
        if n > 0 && out.is_null() {
            builder = builder.local_error("out is NULL");
        }
        if flags & !(super::CHANNEL_SET_SHARED_FAILURE | MAPPED | MAPPED_STAGING) != 0 {
            builder = builder.local_error(format!("unknown flags {flags:#x}"));
        }
        // Kept alive by its members: no handle needed.
        if flags & super::CHANNEL_SET_SHARED_FAILURE != 0 {
            builder = builder.failure_domain(&FailureDomain::new());
        }
        if !advertise.is_null() {
            // SAFETY: NUL-terminated (caller).
            match unsafe { string(advertise, "advertise") }.map(str::parse) {
                Ok(Ok(ip)) => builder = builder.advertise(ip),
                _ => builder = builder.local_error("advertise is not an IP address"),
            }
        }
        if !peers.is_null() {
            for i in 0..n {
                // SAFETY: valid for `n_peers` reads (caller).
                let peer = unsafe { peers.add(i).read() };
                let element = if options.is_null() {
                    ptr::null()
                } else {
                    // SAFETY: valid for `n_peers` reads (caller).
                    unsafe { options.add(i).read() }
                };
                // SAFETY: NULL or a valid options struct (caller).
                let resolved = unsafe { self::options(element) };
                match (u64::try_from(peer), resolved) {
                    (Ok(peer), Ok((resolved, requested))) => {
                        if requested & !flags != 0 {
                            builder =
                                builder.local_error("set mapping flags on the whole channel set");
                        }
                        ids.push(peer);
                        builder = builder.peer(peer, resolved);
                    }
                    (Err(_), _) => {
                        builder = builder.local_error(format!("peer {peer} is negative"));
                    }
                    (_, Err(fail)) => {
                        builder = builder.local_error(format!("options[{i}]: {}", fail.message));
                    }
                }
            }
        }
        let cx = SetupContext::new(
            timeout(timeout_ns).and_then(|timeout| Instant::now().checked_add(timeout)),
            None,
        );
        let mut init = Some(backend);
        let mut started: Option<B> = None;
        let open = |device: &str| -> jaccl_rs::Result<B::Link> {
            if started.is_none()
                && let Some(init) = init.take()
            {
                started = Some(init().map_err(|fail| Error::Config(fail.message))?);
            }
            match started.as_mut() {
                Some(backend) => backend.open(device),
                None => Err(Error::Config("the RDMA backend didn't start".into())),
            }
        };
        let mut set = builder.connect_with(open, &cx)?;
        // Every handle staged before any is published.
        let handles: Vec<_> = ids
            .iter()
            .map(|peer| set.take(*peer).map(ChannelHandle::new))
            .collect::<Option<_>>()
            .ok_or_else(|| Fail::new(status::INTERNAL, "a committed set lacks a channel"))?;
        for (i, handle) in handles.into_iter().enumerate() {
            // SAFETY: non-NULL (a NULL `out` failed the set) and valid for
            // `n_peers` writes (caller).
            unsafe { out.add(i).write(Box::into_raw(Box::new(handle))) };
        }
        Ok(())
    })
}

/// Takes ownership of `fd`: `INVALID` without consuming it if it's
/// negative or not open (`EBADF`, a diagnostic for a caller error).
///
/// # Safety
///
/// `fd` is negative, or an open descriptor the caller exclusively owns.
unsafe fn adopt(fd: c_int) -> Outcome<OwnedFd> {
    if fd < 0 {
        return Err(Fail::invalid(format!("fd {fd} is negative")));
    }
    loop {
        // SAFETY: F_GETFD only reads the descriptor's flags.
        if unsafe { libc::fcntl(fd, libc::F_GETFD) } != -1 {
            break;
        }
        let error = io::Error::last_os_error();
        match error.raw_os_error() {
            Some(libc::EINTR) => {}
            Some(libc::EBADF) => {
                return Err(Fail::invalid(format!("fd {fd} is not open: {error}")));
            }
            // Open but unreadable: owned all the same.
            _ => break,
        }
    }
    // SAFETY: open, and exclusively owned and handed over (caller).
    Ok(unsafe { OwnedFd::from_raw_fd(fd) })
}

/// A connected stream socket handed over by the caller.
enum Stream {
    Tcp(TcpStream),
    Unix(UnixStream),
}

impl Stream {
    /// Checks `fd` is a connected stream socket (TCP or Unix), and readies
    /// it: close-on-exec, blocking. Anything else is closed and rejected.
    fn of(fd: OwnedFd) -> Outcome<Self> {
        let raw = fd.as_raw_fd();
        let invalid = |what: &str| {
            Fail::invalid(format!(
                "fd {raw} is not a connected stream socket: {what}: {}",
                io::Error::last_os_error()
            ))
        };
        let mut kind: c_int = 0;
        let mut len = libc::socklen_t::try_from(mem::size_of::<c_int>()).unwrap_or(0);
        // SAFETY: `kind` and `len` are valid for writes of their sizes.
        let got = unsafe {
            libc::getsockopt(
                raw,
                libc::SOL_SOCKET,
                libc::SO_TYPE,
                (&raw mut kind).cast(),
                &raw mut len,
            )
        };
        if got != 0 {
            return Err(invalid("not a socket"));
        }
        if kind != libc::SOCK_STREAM {
            return Err(Fail::invalid(format!(
                "fd {raw} is not a connected stream socket: socket type {kind}"
            )));
        }
        // SAFETY: zeroed storage is a valid `sockaddr_storage`.
        let mut addr: libc::sockaddr_storage = unsafe { mem::zeroed() };
        let mut len =
            libc::socklen_t::try_from(mem::size_of::<libc::sockaddr_storage>()).unwrap_or(0);
        // SAFETY: `addr` and `len` are valid for writes of their sizes.
        if unsafe { libc::getsockname(raw, (&raw mut addr).cast(), &raw mut len) } != 0 {
            return Err(invalid("getsockname failed"));
        }
        let family = c_int::from(addr.ss_family);
        let mut peer: libc::sockaddr_storage = addr;
        let mut len =
            libc::socklen_t::try_from(mem::size_of::<libc::sockaddr_storage>()).unwrap_or(0);
        // SAFETY: as above.
        if unsafe { libc::getpeername(raw, (&raw mut peer).cast(), &raw mut len) } != 0 {
            return Err(invalid("not connected"));
        }
        // SAFETY: flag changes on an owned descriptor.
        let readied = unsafe {
            let descriptor = libc::fcntl(raw, libc::F_GETFD);
            let status = libc::fcntl(raw, libc::F_GETFL);
            descriptor != -1
                && status != -1
                && libc::fcntl(raw, libc::F_SETFD, descriptor | libc::FD_CLOEXEC) != -1
                && libc::fcntl(raw, libc::F_SETFL, status & !libc::O_NONBLOCK) != -1
        };
        if !readied {
            return Err(invalid("can't set its flags"));
        }
        match family {
            libc::AF_INET | libc::AF_INET6 => Ok(Self::Tcp(TcpStream::from(fd))),
            libc::AF_UNIX => Ok(Self::Unix(UnixStream::from(fd))),
            _ => Err(Fail::invalid(format!(
                "fd {raw} is not a TCP or Unix socket (family {family})"
            ))),
        }
    }
}

/// # Safety
///
/// As [`jaccl_rs_channel_submit`].
unsafe fn submit<L: Link>(
    channel: *const ChannelHandle<L>,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    timeout_ns: i64,
    ticket: *mut u64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if ticket.is_null() {
            return Err(Fail::invalid("ticket is NULL"));
        }
        check_buffer(data, n_bytes, "data")?;
        // SAFETY: checked above; valid and unchanged until return (caller).
        let data = unsafe { bytes(data, n_bytes) };
        let posted = handle.call(|channel| match Wait::of(timeout_ns) {
            Wait::Try => channel.try_submit(tag, data),
            Wait::Until(deadline) => channel.submit(tag, data, deadline),
        })?;
        // SAFETY: checked non-NULL above; writable (caller).
        unsafe { store(ticket, posted.id(), "ticket") }
    })
}

/// Submits a request; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live, `data` is valid for reads of `n_bytes` (NULL
/// only when 0), and `ticket` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_submit(
    channel: *mut jaccl_rs_channel,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    timeout_ns: i64,
    ticket: *mut u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { submit(channel, tag, data, n_bytes, timeout_ns, ticket) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_submit_into`].
#[allow(clippy::too_many_arguments, reason = "mirrors the C signature")]
unsafe fn submit_into<L: Link>(
    channel: *const ChannelHandle<L>,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    ticket: *mut u64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if ticket.is_null() {
            return Err(Fail::invalid("ticket is NULL"));
        }
        check_buffer(data, n_bytes, "data")?;
        check_buffer(out, capacity, "out")?;
        // SAFETY: checked above; valid and unchanged until return (caller).
        let data = unsafe { bytes(data, n_bytes) };
        let posted = handle.call(|channel| match Wait::of(timeout_ns) {
            // SAFETY: `out` is the caller's destination, under the
            // contract in `jaccl_rs.h`.
            Wait::Try => unsafe { channel.try_submit_into(tag, data, out.cast(), capacity) },
            // SAFETY: as above.
            Wait::Until(deadline) => unsafe {
                channel.submit_into(tag, data, out.cast(), capacity, deadline)
            },
        })?;
        // SAFETY: checked non-NULL above; writable (caller).
        unsafe { store(ticket, posted.id(), "ticket") }
    })
}

/// Submits a request whose reply is written into `out`; see `jaccl_rs.h`.
///
/// # Safety
///
/// As [`jaccl_rs_channel_submit`], and `out` is NULL (only when `capacity`
/// is 0) or valid for reads and writes of `capacity` bytes, untouched by
/// others until the release `jaccl_rs.h` describes.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments, reason = "the C signature")]
pub unsafe extern "C" fn jaccl_rs_channel_submit_into(
    channel: *mut jaccl_rs_channel,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    ticket: *mut u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe {
        submit_into(
            channel, tag, data, n_bytes, out, capacity, timeout_ns, ticket,
        )
    }
}

/// # Safety
///
/// As [`jaccl_rs_channel_detach`].
unsafe fn detach<L: Link>(channel: *const ChannelHandle<L>, ticket: u64) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        handle.call(|channel| channel.detach(Ticket::from_id(ticket)))
    })
}

/// Releases a ticket's destination without claiming; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_detach(
    channel: *mut jaccl_rs_channel,
    ticket: u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { detach(channel, ticket) }
}

/// Sends a one-way message, or (with `request` non-zero) a reply.
///
/// # Safety
///
/// As [`jaccl_rs_channel_send`].
unsafe fn send<L: Link>(
    channel: *const ChannelHandle<L>,
    request: u64,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        check_buffer(data, n_bytes, "data")?;
        // SAFETY: checked above; valid and unchanged until return (caller).
        let data = unsafe { bytes(data, n_bytes) };
        let request = (request != 0).then(|| RequestId::from_id(request));
        handle.call(|channel| match (request, Wait::of(timeout_ns)) {
            (None, Wait::Try) => channel.try_send(tag, data),
            (None, Wait::Until(deadline)) => channel.send(tag, data, deadline),
            (Some(request), Wait::Try) => channel.try_reply(request, tag, data),
            (Some(request), Wait::Until(deadline)) => channel.reply(request, tag, data, deadline),
        })
    })
}

/// Sends a one-way message; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live, and `data` is valid for reads of `n_bytes`
/// (NULL only when 0).
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_send(
    channel: *mut jaccl_rs_channel,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { send(channel, 0, tag, data, n_bytes, timeout_ns) }
}

/// Replies to a request; see `jaccl_rs.h`.
///
/// # Safety
///
/// As [`jaccl_rs_channel_send`].
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_reply(
    channel: *mut jaccl_rs_channel,
    request_id: u64,
    tag: u64,
    data: *const c_void,
    n_bytes: usize,
    timeout_ns: i64,
) -> i32 {
    if request_id == 0 {
        return guard(|| Err(Fail::invalid("request_id 0 is not a request")));
    }
    // SAFETY: forwarded from the caller.
    unsafe { send(channel, request_id, tag, data, n_bytes, timeout_ns) }
}

/// Claims `ticket`'s reply into `out`, storing its length (or, when
/// truncated, the length needed) and tag.
///
/// # Safety
///
/// `out` is valid for writes of `capacity` bytes and untouched by others
/// until return ([`check_buffer`] passed); `len` and `tag` are non-NULL and
/// writable.
#[allow(clippy::too_many_arguments, reason = "the claim and its outputs")]
unsafe fn claim_reply<L: Link>(
    handle: &ChannelHandle<L>,
    ticket: Ticket,
    out: *mut c_void,
    capacity: usize,
    wait: bool,
    deadline: Option<Instant>,
    len: *mut usize,
    tag: *mut u64,
) -> Outcome {
    let mut truncated = None;
    let result = handle.call(|channel| {
        // SAFETY: forwarded from the caller.
        let claimed = unsafe { channel.recv_raw(ticket, out.cast(), capacity, wait, deadline) };
        if let Err(Error::Truncated { needed }) = &claimed {
            truncated = Some(*needed);
        }
        claimed
    });
    if let Some(needed) = truncated {
        // SAFETY: non-NULL and writable (caller).
        unsafe { len.write(needed) };
    }
    let received = result?;
    // SAFETY: as above.
    unsafe {
        len.write(received.len);
        tag.write(received.tag);
    }
    Ok(())
}

/// # Safety
///
/// As [`jaccl_rs_channel_recv`].
unsafe fn recv<L: Link>(
    channel: *const ChannelHandle<L>,
    ticket: u64,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    len: *mut usize,
    tag: *mut u64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if len.is_null() || tag.is_null() {
            return Err(Fail::invalid("len and tag must not be NULL"));
        }
        check_buffer(out, capacity, "out")?;
        let (wait, deadline) = match Wait::of(timeout_ns) {
            Wait::Try => (false, None),
            Wait::Until(deadline) => (true, deadline),
        };
        let ticket = Ticket::from_id(ticket);
        // SAFETY: checked above; valid and exclusive until return (caller).
        unsafe { claim_reply(handle, ticket, out, capacity, wait, deadline, len, tag) }
    })
}

/// Claims a request's reply; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live, `out` is valid for writes of `capacity`
/// bytes (NULL only when 0) and untouched by others until return, and
/// `len` and `tag` are NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_recv(
    channel: *mut jaccl_rs_channel,
    ticket: u64,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    len: *mut usize,
    tag: *mut u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { recv(channel, ticket, out, capacity, timeout_ns, len, tag) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_serve`].
unsafe fn serve<L: Link>(
    channel: *const ChannelHandle<L>,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    len: *mut usize,
    tag: *mut u64,
    request_id: *mut u64,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if len.is_null() || tag.is_null() || request_id.is_null() {
            return Err(Fail::invalid("len, tag and request_id must not be NULL"));
        }
        check_buffer(out, capacity, "out")?;
        let (wait, deadline) = match Wait::of(timeout_ns) {
            Wait::Try => (false, None),
            Wait::Until(deadline) => (true, deadline),
        };
        let mut truncated = None;
        let result = handle.call(|channel| {
            // SAFETY: checked above; writable and exclusive until return
            // (caller).
            let claimed = unsafe { channel.serve_raw(out.cast(), capacity, wait, deadline) };
            if let Err(Error::Truncated { needed }) = &claimed {
                truncated = Some(*needed);
            }
            claimed
        });
        if let Some(needed) = truncated {
            // SAFETY: checked non-NULL above; writable (caller).
            unsafe { len.write(needed) };
        }
        let incoming = result?;
        // SAFETY: as above.
        unsafe {
            len.write(incoming.len);
            tag.write(incoming.tag);
        }
        let id = incoming.request.map_or(0, RequestId::id);
        // SAFETY: as above.
        unsafe { store(request_id, id, "request_id") }
    })
}

/// Claims the next unsolicited message; see `jaccl_rs.h`.
///
/// # Safety
///
/// As [`jaccl_rs_channel_recv`], and `request_id` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_serve(
    channel: *mut jaccl_rs_channel,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    len: *mut usize,
    tag: *mut u64,
    request_id: *mut u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { serve(channel, out, capacity, timeout_ns, len, tag, request_id) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_exchange`].
#[allow(clippy::too_many_arguments, reason = "mirrors the C signature")]
unsafe fn exchange<L: Link>(
    channel: *const ChannelHandle<L>,
    tag: u64,
    request: *const c_void,
    request_len: usize,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    ticket: *mut u64,
    len: *mut usize,
    reply_tag: *mut u64,
) -> i32 {
    guard(|| {
        if ticket.is_null() {
            return Err(Fail::invalid("ticket must not be NULL"));
        }
        // Before any other check: 0 until something is posted.
        // SAFETY: non-NULL and writable (caller).
        unsafe { ticket.write(0) };
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if len.is_null() || reply_tag.is_null() {
            return Err(Fail::invalid("len and reply_tag must not be NULL"));
        }
        if timeout_ns == 0 {
            return Err(Fail::invalid(
                "exchange waits for its reply: use submit and recv to try without waiting",
            ));
        }
        // Everything is checked before posting, so a failure that leaves
        // `*ticket` 0 posted nothing.
        check_buffer(request, request_len, "request")?;
        check_buffer(out, capacity, "out")?;
        // One absolute deadline covers both halves.
        let deadline = timeout(timeout_ns).and_then(|after| Instant::now().checked_add(after));
        // SAFETY: checked above; valid and unchanged until return (caller).
        let request = unsafe { bytes(request, request_len) };
        let (posted, received) = handle.call(|channel| {
            // SAFETY: checked above; valid and exclusive until return
            // (caller).
            unsafe { channel.exchange_raw(tag, request, out.cast(), capacity, deadline) }
        })?;
        // Once anything was sent, even if the exchange then failed.
        // SAFETY: as above.
        unsafe { ticket.write(posted.id()) };
        match received {
            Ok(received) => {
                // SAFETY: checked non-NULL above; writable (caller).
                unsafe {
                    len.write(received.len);
                    reply_tag.write(received.tag);
                }
                Ok(())
            }
            Err(Error::Truncated { needed }) => {
                // SAFETY: as above.
                unsafe { len.write(needed) };
                Err(Error::Truncated { needed }.into())
            }
            Err(error) => Err(error.into()),
        }
    })
}

/// Submits a request and claims its reply; see `jaccl_rs.h`.
///
/// # Safety
///
/// As [`jaccl_rs_channel_submit`] for the request and
/// [`jaccl_rs_channel_recv`] for the reply.
#[unsafe(no_mangle)]
#[allow(clippy::too_many_arguments, reason = "the C signature")]
pub unsafe extern "C" fn jaccl_rs_channel_exchange(
    channel: *mut jaccl_rs_channel,
    tag: u64,
    request: *const c_void,
    request_len: usize,
    out: *mut c_void,
    capacity: usize,
    timeout_ns: i64,
    ticket: *mut u64,
    len: *mut usize,
    reply_tag: *mut u64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe {
        exchange(
            channel,
            tag,
            request,
            request_len,
            out,
            capacity,
            timeout_ns,
            ticket,
            len,
            reply_tag,
        )
    }
}

/// # Safety
///
/// As [`jaccl_rs_channel_poll`].
unsafe fn poll<L: Link>(
    channel: *const ChannelHandle<L>,
    events: *mut jaccl_rs_channel_event,
    max: u32,
    count: *mut u32,
) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        if count.is_null() || (max > 0 && events.is_null()) {
            return Err(Fail::invalid("events and count must not be NULL"));
        }
        let max = usize::try_from(max).unwrap_or(usize::MAX);
        let mut arrived = Vec::with_capacity(max.min(64));
        let n = handle.call(|channel| channel.poll(&mut arrived, max))?;
        for (i, event) in arrived.into_iter().enumerate() {
            // SAFETY: `events` holds `max >= n` entries (caller).
            unsafe { events.add(i).write(event.into()) };
        }
        // SAFETY: checked non-NULL above; writable (caller).
        unsafe { store(count, u32::try_from(n).unwrap_or(u32::MAX), "count") }
    })
}

/// Reports the messages that arrived; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live, `events` is valid for writes of `max`
/// entries (NULL only when 0), and `count` is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_poll(
    channel: *mut jaccl_rs_channel,
    events: *mut jaccl_rs_channel_event,
    max: u32,
    count: *mut u32,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { poll(channel, events, max, count) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_check`].
unsafe fn check<L: Link>(channel: *const ChannelHandle<L>) -> i32 {
    // SAFETY: forwarded from the caller.
    guard(|| Ok(unsafe { handle(channel) }?.channel.check()?))
}

/// `JACCL_RS_OK` while the channel is usable; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_check(channel: *const jaccl_rs_channel) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { check(channel) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_abort_handle_new`].
unsafe fn abort_handle_new<L: Link>(
    channel: *const ChannelHandle<L>,
) -> *mut jaccl_rs_abort_handle {
    // SAFETY: forwarded from the caller.
    match unsafe { handle(channel) } {
        Ok(handle) => Box::into_raw(Box::new(jaccl_rs_abort_handle(
            handle.channel.abort_handle(),
        ))),
        Err(fail) => {
            record(&fail);
            ptr::null_mut()
        }
    }
}

/// A handle that aborts the channel from any thread; free it with
/// `jaccl_rs_abort_handle_free`.
///
/// # Safety
///
/// `channel` is NULL or live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_abort_handle_new(
    channel: *const jaccl_rs_channel,
) -> *mut jaccl_rs_abort_handle {
    // SAFETY: forwarded from the caller.
    unsafe { abort_handle_new(channel) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_flush`].
unsafe fn flush<L: Link>(channel: *const ChannelHandle<L>, timeout_ns: i64) -> i32 {
    guard(|| {
        // SAFETY: forwarded from the caller.
        let handle = unsafe { handle(channel) }?;
        handle.call(|channel| match Wait::of(timeout_ns) {
            Wait::Try => channel.try_flush(),
            Wait::Until(deadline) => channel.flush(deadline),
        })
    })
}

/// Waits for the channel's sends to complete; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_flush(
    channel: *mut jaccl_rs_channel,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { flush(channel, timeout_ns) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_close`].
unsafe fn close<L: Link>(channel: *mut ChannelHandle<L>, timeout_ns: i64) -> i32 {
    guard(|| {
        if channel.is_null() {
            return Err(Fail::invalid("channel is NULL"));
        }
        // SAFETY: from `Box::into_raw`, freed once, with no call running
        // (caller).
        let ChannelHandle { channel, .. } = *unsafe { Box::from_raw(channel) };
        let deadline = match Wait::of(timeout_ns) {
            Wait::Try => Some(Instant::now()),
            Wait::Until(deadline) => deadline,
        };
        Ok(channel.close(deadline)?)
    })
}

/// Closes a channel, waiting for both sides to confirm delivery, and frees
/// it; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live with no call running, not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_close(
    channel: *mut jaccl_rs_channel,
    timeout_ns: i64,
) -> i32 {
    // SAFETY: forwarded from the caller.
    unsafe { close(channel, timeout_ns) }
}

/// # Safety
///
/// As [`jaccl_rs_channel_free`].
unsafe fn free<L: Link>(channel: *mut ChannelHandle<L>) {
    if !channel.is_null() {
        guard(|| {
            // SAFETY: from `Box::into_raw`, freed once, with no call running
            // (caller).
            drop(unsafe { Box::from_raw(channel) });
            Ok(())
        });
    }
}

/// Closes and frees a channel; see `jaccl_rs.h`.
///
/// # Safety
///
/// `channel` is NULL or live with no call running, not used afterwards.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_channel_free(channel: *mut jaccl_rs_channel) {
    // SAFETY: forwarded from the caller.
    unsafe { free(channel) }
}

#[cfg(test)]
mod tests;
