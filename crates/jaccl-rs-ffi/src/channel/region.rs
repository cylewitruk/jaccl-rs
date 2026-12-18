//! Reusable channel send regions and receive leases for C callers.

use std::sync::Arc;

use std::{mem, ptr};

use jaccl_rs::channel::HEADER_BYTES;
use jaccl_rs::wire::FRAME_SIZE;
use jaccl_rs::{Error, Lease, Link, RdmaLink, RequestId, Sent, Ticket};

use super::{Fail, Wait, guard, handle, jaccl_rs_channel, status, store};

/// A range belongs to its opening channel. A pending send owns the
/// whole registration, including the header and any unsent tail.
pub struct Region {
    owner: Arc<()>,
    capacity: usize,
    state: State,
}

/// Exclusive storage state. A panic during a move leaves the handle inert.
enum State {
    Idle(<RdmaLink as Link>::Buf),
    Pending(Sent),
    Moving,
}

/// Allocate a batch from one registration or Linux mapping.
///
/// # Safety
///
/// The channel is live. Output has room for count disjoint handles.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_regions_new(
    channel: *const jaccl_rs_channel,
    capacity: usize,
    count: usize,
    out: *mut *mut Region,
) -> i32 {
    guard(|| {
        if out.is_null() || count == 0 {
            return Err(Fail::invalid("invalid region array"));
        }
        // SAFETY: the caller provides count writable pointer entries.
        unsafe { out.write_bytes(0, count) };
        // SAFETY: caller keeps channel live.
        let handle = unsafe { handle(channel) }?;
        if capacity > handle.channel.max_send_payload() {
            return Err(Fail::invalid("invalid region array or capacity"));
        }
        let minimum = handle
            .channel
            .region_bytes(capacity)
            .unwrap_or_else(|| capacity.saturating_add(HEADER_BYTES));
        let stride = minimum
            .checked_next_multiple_of(FRAME_SIZE)
            .ok_or_else(|| Fail::invalid("region size overflow"))?;
        let total = stride
            .checked_mul(count)
            .filter(|n| isize::try_from(*n).is_ok())
            .ok_or_else(|| Fail::invalid("arena size overflow"))?;
        let mut arena = handle.call(|ch| ch.allocate_region(total))?;
        for i in (0..count).rev() {
            let (rest, buf) = RdmaLink::split(arena, stride * i);
            arena = rest;
            let region = Region {
                owner: handle.identity.clone(),
                capacity,
                state: State::Idle(buf),
            };
            // SAFETY: count writable output handles (caller).
            unsafe { out.add(i).write(Box::into_raw(Box::new(region))) };
        }
        Ok(())
    })
}

/// Borrow the payload until the next operation on the region.
///
/// # Safety
///
/// Any non-NULL region is exclusive. A non-NULL output is writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_region_data(
    region: Option<&mut Region>,
    out: *mut *mut u8,
) -> i32 {
    guard(|| {
        // SAFETY: caller provides a writable pointer or NULL.
        unsafe { store(out, ptr::null_mut(), "out") }?;
        let region = region.ok_or_else(|| Fail::invalid("NULL region"))?;
        let State::Idle(buf) = &mut region.state else {
            return Err(Fail::new(status::BUSY, "reclaim the region first"));
        };
        // SAFETY: the caller provides a writable output. The payload
        // stays exclusive until the next operation on the region.
        unsafe { store(out, buf[HEADER_BYTES..].as_mut_ptr(), "out") }
    })
}

/// Post a request (ticket out), a reply (request ID) or a one-way send.
///
/// # Safety
///
/// Channel is live. Caller owns region exclusively and relinquishes its
/// data pointer on entry. Ticket is NULL or writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_region_post(
    channel: *const jaccl_rs_channel,
    region: Option<&mut Region>,
    len: usize,
    tag: u64,
    request: u64,
    ticket: *mut u64,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: caller keeps channel live.
        let handle = unsafe { handle(channel) }?;
        let region = region.ok_or_else(|| Fail::invalid("NULL region"))?;
        if len > region.capacity
            || !Arc::ptr_eq(&region.owner, &handle.identity)
            || (request != 0 && !ticket.is_null())
        {
            return Err(Fail::invalid("wrong channel, length or post kind"));
        }
        if !matches!(region.state, State::Idle(_)) {
            return Err(Fail::new(status::BUSY, "reclaim the region first"));
        }
        let wait = Wait::of(timeout_ns);
        handle.call(|ch| {
            let State::Idle(buf) = mem::replace(&mut region.state, State::Moving) else {
                unreachable!()
            };
            let posted = if !ticket.is_null() {
                match wait {
                    Wait::Try => ch.try_submit_region(tag, buf, len),
                    Wait::Until(deadline) => ch.submit_region(tag, buf, len, deadline),
                }
                .map(|(id, sent)| {
                    // SAFETY: caller provided the output for this request.
                    unsafe { ticket.write(id.id()) };
                    sent
                })
            } else if request != 0 {
                let request = RequestId::from_id(request);
                match wait {
                    Wait::Try => ch.try_reply_region(request, tag, buf, len),
                    Wait::Until(deadline) => ch.reply_region(request, tag, buf, len, deadline),
                }
            } else {
                match wait {
                    Wait::Try => ch.try_send_region(tag, buf, len),
                    Wait::Until(deadline) => ch.send_region(tag, buf, len, deadline),
                }
            };
            match posted {
                Ok(sent) => {
                    region.state = State::Pending(sent);
                    Ok(())
                }
                Err(failure) => {
                    region.state = State::Pending(failure.sent);
                    Err(failure.error)
                }
            }
        })
    })
}

/// Regain exclusive access once every posted frame retires.
///
/// # Safety
///
/// Channel is live and the region is exclusive.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_region_reclaim(
    channel: *const jaccl_rs_channel,
    region: Option<&mut Region>,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: caller keeps channel live.
        let handle = unsafe { handle(channel) }?;
        let region = region.ok_or_else(|| Fail::invalid("NULL region"))?;
        if !Arc::ptr_eq(&region.owner, &handle.identity) {
            return Err(Fail::invalid("wrong channel"));
        }
        if matches!(region.state, State::Idle(_)) {
            return Ok(());
        }
        handle.call(|ch| {
            let State::Pending(sent) = mem::replace(&mut region.state, State::Moving) else {
                return Err(Error::Transfer("unavailable region".into()));
            };
            let result = match Wait::of(timeout_ns) {
                Wait::Try => sent.try_reclaim().or_else(|sent| {
                    let progress = ch.try_flush();
                    sent.try_reclaim()
                        .map_err(|sent| (sent, progress.err().unwrap_or(Error::WouldBlock)))
                }),
                Wait::Until(deadline) => ch.reclaim(sent, deadline).map_err(|e| (e.sent, e.error)),
            };
            match result {
                Ok(buf) => {
                    region.state = State::Idle(buf);
                    Ok(())
                }
                Err((sent, error)) => {
                    region.state = State::Pending(sent);
                    Err(error)
                }
            }
        })
    })
}

/// Drop the application's ownership. Pending transport references survive.
///
/// # Safety
///
/// Region is NULL or an exclusive live handle, never used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_region_free(region: *mut Region) {
    if !region.is_null() {
        // SAFETY: one matching allocation, uniquely owned.
        unsafe { drop(Box::from_raw(region)) };
    }
}

/// Reusable lease storage, independent of the lifetime of the channel.
pub struct Receiver(Option<Lease>);

/// One borrowed message. The pointer expires at release or free.
#[repr(C)]
pub struct View {
    /// Logical payload without framing.
    data: *const u8,
    /// Logical byte length.
    len: usize,
    /// Sender tag.
    tag: u64,
    /// Request to reply to, or zero.
    request: u64,
    /// One if the message is still in a posted receive slot.
    in_slot: u32,
}

/// Allocate empty lease storage once.
#[unsafe(no_mangle)]
pub extern "C" fn jaccl_rs_lease_new() -> *mut Receiver {
    Box::into_raw(Box::new(Receiver(None)))
}

/// Claim a ticketed reply, or serve an unsolicited message for ticket zero.
///
/// # Safety
///
/// Channel is live, lease exclusive and out writable.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_lease_take(
    channel: *const jaccl_rs_channel,
    receiver: Option<&mut Receiver>,
    ticket: u64,
    out: *mut View,
    timeout_ns: i64,
) -> i32 {
    guard(|| {
        // SAFETY: caller keeps channel live.
        let handle = unsafe { handle(channel) }?;
        let receiver = receiver.ok_or_else(|| Fail::invalid("NULL lease"))?;
        if out.is_null() {
            return Err(Fail::invalid("NULL view"));
        }
        if receiver.0.is_some() {
            return Err(Fail::new(status::BUSY, "release the lease first"));
        }
        let lease = handle.call(|ch| match (ticket, Wait::of(timeout_ns)) {
            (0, Wait::Try) => ch.try_serve_lease(),
            (0, Wait::Until(deadline)) => ch.serve_lease(deadline),
            (id, Wait::Try) => ch.try_recv_lease(Ticket::from_id(id)),
            (id, Wait::Until(deadline)) => ch.wait_lease(Ticket::from_id(id), deadline),
        })?;
        let lease = receiver.0.insert(lease);
        let view = View {
            data: lease.as_ptr(),
            len: lease.len(),
            tag: lease.tag(),
            request: lease.request().map_or(0, RequestId::id),
            in_slot: u32::from(lease.in_slot()),
        };
        // SAFETY: caller provided output, receiver now owns the lease.
        unsafe { out.write(view) };
        Ok(())
    })
}

/// End access to the view and return storage to the channel.
///
/// # Safety
///
/// The lease is exclusive with no live views.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_lease_release(receiver: Option<&mut Receiver>) {
    if let Some(receiver) = receiver {
        receiver.0 = None;
    }
}

/// Destroy lease storage, releasing any outstanding view.
///
/// # Safety
///
/// Receiver is NULL or an exclusive live handle, never used again.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jaccl_rs_lease_free(receiver: *mut Receiver) {
    if !receiver.is_null() {
        // SAFETY: one matching allocation, uniquely owned.
        unsafe { drop(Box::from_raw(receiver)) };
    }
}
