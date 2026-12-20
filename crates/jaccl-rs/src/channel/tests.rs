//! Channels between two in-process ranks on fake links, over a loopback
//! TCP coordinator.

use std::net::TcpListener;
use std::panic::{self, AssertUnwindSafe};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::Config;
use crate::fake::{Fabric, FakeLink, Stage};

const DEVICES: &str = r#"[[null, "0/1"], ["1/0", null]]"#;

/// A connected pair of channels, rank 0 first.
fn pair(options: [ChannelOptions; 2]) -> (Channel<FakeLink>, Channel<FakeLink>) {
    pair_on(&Arc::new(Fabric::default()), options)
}

/// As [`pair`], on `fabric`.
fn pair_on(
    fabric: &Arc<Fabric>,
    options: [ChannelOptions; 2],
) -> (Channel<FakeLink>, Channel<FakeLink>) {
    let addr = TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .to_string();
    let mut ranks = (0..2).map(|rank| {
        let (fabric, addr) = (Arc::clone(fabric), addr.clone());
        let options = options[rank];
        thread::spawn(move || {
            let config = Config::new(rank, Config::parse_devices(DEVICES).unwrap())
                .unwrap()
                .with_coordinator(addr)
                .with_setup_timeout(Some(Duration::from_secs(10)));
            Channel::connect(&mut fabric.backend(), &config, &options).unwrap()
        })
    });
    let (zero, one) = (ranks.next().unwrap(), ranks.next().unwrap());
    (zero.join().unwrap(), one.join().unwrap())
}

/// Makes the second send posted on `fabric` from now on panic, once.
fn panic_at_the_second_send(fabric: &Arc<Fabric>) {
    let again = Arc::clone(fabric);
    fabric.call_next(Stage::PostSend, move || {
        again.call_next(Stage::PostSend, || panic!("injected"));
    });
}

/// Whether `channel` still holds `ticket`'s destination (or reply).
fn holds(channel: &Channel<FakeLink>, ticket: u64) -> bool {
    let mut held = false;
    channel.with_lock(|state| held = state.awaiting(Ticket(ticket)));
    held
}

#[test]
fn an_unwind_after_commit_under_the_lock_releases_the_destination() {
    let fabric = Arc::new(Fabric::default());
    let small = ChannelOptions {
        recv_slot_bytes: Some(8192),
        ..ChannelOptions::default()
    };
    let (max, pro) = pair_on(&fabric, [ChannelOptions::default(), small]);
    // Two segments: the first commits, the second's post panics.
    let request = bytes(1, 10_000);
    panic_at_the_second_send(&fabric);
    let mut out = vec![0_u8; 64];
    let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: `out` outlives the channel's use of it, which this test
        // checks ends with the unwind.
        unsafe { max.try_submit_into(0, &request, out.as_mut_ptr(), out.len()) }
    }));
    assert!(unwound.is_err());
    assert!(!holds(&max, 1), "the destination is released");
    assert!(max.check().is_err());
    // The buffer is the caller's again; later traffic can't reach it.
    out.fill(7);
    let _ = pro.try_send(0, b"late");
    std::assert_matches!(max.try_serve(&mut [0; 8]), Err(_));
    assert!(out.iter().all(|&byte| byte == 7));
}

#[test]
fn an_unwind_after_commit_outside_the_lock_releases_the_destination() {
    let options = ChannelOptions {
        recv_slots: 1,
        recv_slot_bytes: Some(8192),
        ..ChannelOptions::default()
    };
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [ChannelOptions::default(), options]);
    // Two segments, one slot at the peer, which never posts it again: the
    // first commits, then the deadline passes while streaming, and the
    // fault hook panics as the fault is latched, outside the state lock.
    fabric.hold_completions(true);
    max.shared
        .failure
        .set_hook(Some(Arc::new(|_| panic!("injected"))));
    let request = bytes(2, 10_000);
    let mut out = vec![0_u8; 64];
    let deadline = Some(Instant::now() + Duration::from_millis(50));
    let unwound = panic::catch_unwind(AssertUnwindSafe(|| {
        // SAFETY: as above.
        unsafe { max.submit_into(0, &request, out.as_mut_ptr(), out.len(), deadline) }
    }));
    assert!(unwound.is_err());
    assert!(!holds(&max, 1), "the destination is released");
    assert!(max.check().is_err());
    out.fill(7);
    drop(pro);
    assert!(out.iter().all(|&byte| byte == 7));
}

#[allow(clippy::unnecessary_wraps, reason = "the deadline parameters' type")]
fn soon() -> Option<Instant> {
    Some(Instant::now() + Duration::from_secs(5))
}

fn bytes(seed: u8, len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from((i * 31 + usize::from(seed)) % 251).unwrap())
        .collect()
}

#[test]
fn a_request_gets_its_reply() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(7, &bytes(1, 100)).unwrap();
    let mut request = vec![0; 1000];
    let incoming = pro.serve(&mut request, soon()).unwrap();
    assert_eq!((incoming.tag, incoming.len), (7, 100));
    assert_eq!(request[..100], bytes(1, 100));
    pro.reply(incoming.request.unwrap(), 8, &bytes(2, 3000), soon())
        .unwrap();
    let mut reply = vec![0; 4000];
    let received = max.wait(ticket, &mut reply, soon()).unwrap();
    assert_eq!(received, Received { tag: 8, len: 3000 });
    assert_eq!(reply[..3000], bytes(2, 3000));
}

#[test]
fn replies_out_of_order_reach_their_tickets() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let first = max.try_submit(1, b"first").unwrap();
    let second = max.try_submit(1, b"second").unwrap();
    let mut buf = [0; 64];
    let requests: Vec<_> = (0..2)
        .map(|_| pro.serve(&mut buf, soon()).unwrap().request.unwrap())
        .collect();
    pro.reply(requests[1], 2, b"to second", soon()).unwrap();
    pro.reply(requests[0], 2, b"to first", soon()).unwrap();
    let len = max.wait(first, &mut buf, soon()).unwrap().len;
    assert_eq!(&buf[..len], b"to first");
    let len = max.wait(second, &mut buf, soon()).unwrap().len;
    assert_eq!(&buf[..len], b"to second");
}

#[test]
fn a_truncated_reply_stays_claimable() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"request").unwrap();
    let request = pro.serve(&mut [0; 16], soon()).unwrap().request.unwrap();
    pro.reply(request, 0, &bytes(3, 500), soon()).unwrap();
    std::assert_matches!(
        max.wait(ticket, &mut [0; 100], soon()),
        Err(Error::Truncated { needed: 500 })
    );
    let mut reply = vec![0; 500];
    assert_eq!(max.wait(ticket, &mut reply, soon()).unwrap().len, 500);
    assert_eq!(reply, bytes(3, 500));
    assert!(max.check().is_ok());
}

#[test]
fn an_oversized_message_is_rejected_before_posting() {
    let options = ChannelOptions {
        max_recv_payload: 1000,
        ..ChannelOptions::default()
    };
    let (max, pro) = pair([ChannelOptions::default(), options]);
    // Exactly the announced maximum, though the slot rounds up to 4 KiB.
    assert_eq!(max.max_send_payload(), 1000);
    std::assert_matches!(max.try_send(0, &[0; 1001]), Err(Error::InvalidArgument(_)));
    max.try_send(0, &[7; 1000]).unwrap();
    assert_eq!(pro.serve(&mut [0; 1000], soon()).unwrap().len, 1000);
}

#[test]
fn a_full_inbox_blocks_unsolicited_messages_but_not_replies() {
    let small_inbox = ChannelOptions {
        inbox: 1,
        ..ChannelOptions::default()
    };
    let (max, pro) = pair([small_inbox, ChannelOptions::default()]);
    let ticket = max.try_submit(0, b"request").unwrap();
    let request = pro.serve(&mut [0; 16], soon()).unwrap().request.unwrap();
    // Max's single inbox entry takes one unsolicited message...
    pro.try_send(1, b"note").unwrap();
    std::assert_matches!(pro.try_send(1, b"more"), Err(Error::WouldBlock));
    // ...but the reply uses the entry its request reserved.
    pro.reply(request, 2, b"reply", soon()).unwrap();
    let mut buf = [0; 16];
    assert_eq!(max.wait(ticket, &mut buf, soon()).unwrap().tag, 2);
    // Claiming the note grants the entry back.
    assert_eq!(max.try_serve(&mut buf).unwrap().tag, 1);
    let granted = thread::spawn(move || {
        // Max keeps making progress (and granting) while Pro waits.
        for _ in 0..1000 {
            let _ = max.try_serve(&mut [0; 16]);
            thread::sleep(Duration::from_millis(1));
        }
    });
    pro.send(1, b"more", soon()).unwrap();
    granted.join().unwrap();
}

#[test]
fn sends_wait_for_posted_receives() {
    let few_slots = ChannelOptions {
        recv_slots: 2,
        inbox: 8,
        ..ChannelOptions::default()
    };
    let (max, pro) = pair([ChannelOptions::default(), few_slots]);
    max.try_send(0, b"one").unwrap();
    max.try_send(0, b"two").unwrap();
    std::assert_matches!(max.try_send(0, b"three"), Err(Error::WouldBlock));
    // Pro's progress re-posts the two slots and grants them.
    let mut events = Vec::new();
    while events.len() < 2 {
        pro.poll(&mut events, usize::MAX).unwrap();
    }
    max.send(0, b"three", soon()).unwrap();
}

#[test]
fn poll_reports_each_message_once() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    max.try_send(5, b"hello").unwrap();
    let mut events = Vec::new();
    while events.is_empty() {
        pro.poll(&mut events, usize::MAX).unwrap();
    }
    assert_eq!(events, [Event::Incoming { tag: 5, len: 5 }]);
    events.clear();
    pro.poll(&mut events, usize::MAX).unwrap();
    assert_eq!(events, []);
    assert_eq!(pro.try_serve(&mut [0; 8]).unwrap().tag, 5);
}

#[test]
fn claimed_messages_are_not_reported_again() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    max.try_send(1, b"claimed").unwrap();
    pro.serve(&mut [0; 8], soon()).unwrap();
    max.try_send(2, b"news").unwrap();
    let mut events = Vec::new();
    while events.is_empty() {
        pro.poll(&mut events, usize::MAX).unwrap();
    }
    assert_eq!(events, [Event::Incoming { tag: 2, len: 4 }]);
}

/// Serving or waiting for credit can depend on a runnable driver thread.
#[test]
fn ordinary_waits_still_yield_after_a_short_spin() {
    let mut window = PollWindow::for_wait(Expiry::Benign);
    let no_clock = || panic!("ordinary waits need no timer");

    for _ in 1..SPINS {
        assert!(window.spin_again(no_clock));
    }
    assert!(!window.spin_again(no_clock));
    assert!(!window.spin_again(no_clock));
}

/// The driver may have to return credits before the next reply segment arrives.
#[test]
fn an_urgent_grant_ends_only_the_reply_window() {
    let mut reply = PollWindow::for_wait(Expiry::Fatal(Ticket(1)));
    assert!(reply.spin_again(Instant::now));
    reply.grant_due();
    assert!(!reply.spin_again(Instant::now));
    assert!(!reply.spin_again(Instant::now));

    let mut ordinary = PollWindow::for_wait(Expiry::Benign);
    ordinary.grant_due();
    assert!(ordinary.spin_again(Instant::now));
}

/// A fast provider may poll many times within one active window.
#[test]
fn polling_uses_one_time_budget_per_wait() {
    let mut window = PollWindow::for_wait(Expiry::Fatal(Ticket(1)));
    let start = Instant::now();

    for micros in 0..1_000 {
        assert!(window.spin_again(|| start + Duration::from_micros(micros)));
    }

    let end = start + Duration::from_millis(1);
    // Recheck the completion queue once before yielding, even after a long gap.
    assert!(window.spin_again(|| end));
    assert!(!window.spin_again(|| end));
    assert!(!window.spin_again(|| end + Duration::from_millis(1)));
    assert!(PollWindow::for_wait(Expiry::Fatal(Ticket(1))).spin_again(|| end));
}

#[test]
fn an_idle_serve_times_out_without_poisoning() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let deadline = Some(Instant::now() + Duration::from_millis(50));
    std::assert_matches!(pro.serve(&mut [0; 8], deadline), Err(Error::TimedOut(_)));
    assert!(pro.check().is_ok());
    max.try_send(0, b"later").unwrap();
    assert_eq!(pro.serve(&mut [0; 8], soon()).unwrap().len, 5);
}

/// A peer disconnect is distinct from a local write fault. Neither can
/// displace a more specific cause already recorded by the watcher.
#[test]
fn control_write_errors_preserve_the_first_cause() {
    for kind in [
        io::ErrorKind::BrokenPipe,
        io::ErrorKind::ConnectionReset,
        io::ErrorKind::ConnectionAborted,
        io::ErrorKind::NotConnected,
        io::ErrorKind::UnexpectedEof,
    ] {
        std::assert_matches!(control::setup_error(kind.into()), Error::Aborted(_));

        let failure = Failure::default();
        report_write_error(&failure, "rank 1", kind.into());
        std::assert_matches!(failure.check(), Err(Error::Aborted(reason)) if reason.contains("rank 1"));
    }

    let failure = Failure::default();
    report_write_error(&failure, "the peer", io::ErrorKind::TimedOut.into());
    std::assert_matches!(failure.check(), Err(Error::Failed(_)));

    let failure = Failure::default();
    failure.abort("peer 0 aborted: watchdog");
    report_write_error(&failure, "peer 0", io::ErrorKind::BrokenPipe.into());
    std::assert_matches!(failure.check(), Err(Error::Aborted(reason)) if reason == "peer 0 aborted: watchdog");
}

#[test]
fn a_timed_out_wait_poisons_and_aborts_the_peer() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"never answered").unwrap();
    let deadline = Some(Instant::now() + Duration::from_millis(100));
    std::assert_matches!(
        max.wait(ticket, &mut [0; 8], deadline),
        Err(Error::TimedOut(_))
    );
    std::assert_matches!(max.check(), Err(Error::TimedOut(_)));
    let start = Instant::now();
    while pro.check().is_ok() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    std::assert_matches!(pro.check(), Err(Error::Aborted(_)));
}

#[test]
fn a_peer_closing_ends_a_wait() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"request").unwrap();
    pro.serve(&mut [0; 16], soon()).unwrap();
    drop(pro);
    std::assert_matches!(max.wait(ticket, &mut [0; 8], soon()), Err(Error::Closed(_)));
}

#[test]
fn an_abort_wakes_a_wait() {
    let (max, _pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"request").unwrap();
    let handle = max.abort_handle();
    let watchdog = thread::spawn(move || {
        thread::sleep(Duration::from_millis(50));
        handle.abort("watchdog");
    });
    std::assert_matches!(
        max.wait(ticket, &mut [0; 8], None),
        Err(Error::Aborted(reason)) if reason == "watchdog"
    );
    watchdog.join().unwrap();
}

#[test]
fn exchange_returns_its_ticket_with_a_truncated_reply() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let server = thread::spawn(move || {
        let request = pro.serve(&mut [0; 16], soon()).unwrap().request.unwrap();
        pro.reply(request, 3, &bytes(4, 200), soon()).unwrap();
        pro
    });
    let (ticket, reply) = max.exchange(0, b"request", &mut [0; 10], soon()).unwrap();
    std::assert_matches!(reply, Err(Error::Truncated { needed: 200 }));
    let mut buf = vec![0; 200];
    assert_eq!(max.wait(ticket, &mut buf, soon()).unwrap().tag, 3);
    assert_eq!(buf, bytes(4, 200));
    drop(server.join().unwrap());
}

#[test]
fn rejects_invalid_options() {
    for options in [
        ChannelOptions {
            recv_slots: 33,
            ..ChannelOptions::default()
        },
        ChannelOptions {
            max_recv_payload: usize::MAX,
            ..ChannelOptions::default()
        },
        ChannelOptions {
            max_recv_payload: 0,
            ..ChannelOptions::default()
        },
        // 32 × 33 frames: beyond what the provider accepts posted.
        ChannelOptions {
            recv_slot_bytes: Some(135_168),
            recv_slots: 32,
            ..ChannelOptions::default()
        },
        // The default slot for a 16 MiB message caps at 1,023 frames: two
        // of them exceed the limit.
        ChannelOptions {
            max_recv_payload: 16 << 20,
            recv_slots: 2,
            ..ChannelOptions::default()
        },
        ChannelOptions {
            recv_slot_bytes: Some(4097),
            ..ChannelOptions::default()
        },
    ] {
        std::assert_matches!(options.validate(), Err(Error::InvalidArgument(_)));
    }
}

#[test]
fn send_slots_stay_within_the_posted_frame_limit() {
    let peer = |slot_bytes| Hello {
        flags: 0,
        slot_bytes,
        max_message: 1,
        recv_slots: 1,
        inbox: 1,
    };
    let options = ChannelOptions {
        send_slots: 32,
        ..ChannelOptions::default()
    };
    assert_eq!(send_slots(&options, &peer(135_168)), 31);
    assert_eq!(send_slots(&options, &peer(69_632)), 32);
}

#[test]
fn a_claim_alone_returns_credit_to_a_waiting_sender() {
    let inbox_of_four = ChannelOptions {
        inbox: 4,
        ..ChannelOptions::default()
    };
    let (max, pro) = pair([ChannelOptions::default(), inbox_of_four]);
    for _ in 0..4 {
        max.try_send(0, b"fill").unwrap();
    }
    std::assert_matches!(max.try_send(0, b"more"), Err(Error::WouldBlock));
    pro.serve(&mut [0; 8], soon()).unwrap();
    // Pro only polls from now on: one entry owed, below half the inbox.
    let sender = thread::spawn(move || max.send(0, b"more", soon()).map(|()| max));
    let start = Instant::now();
    while !sender.is_finished() && start.elapsed() < Duration::from_secs(5) {
        let _ = pro.poll(&mut Vec::new(), 0);
    }
    assert!(sender.join().unwrap().is_ok());
}

#[test]
fn poll_hands_out_events_up_to_max_and_keeps_their_identity() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    max.try_send(1, b"a").unwrap();
    let mut events = Vec::new();
    while events.is_empty() {
        pro.poll(&mut events, 1).unwrap();
    }
    assert_eq!(events, [Event::Incoming { tag: 1, len: 1 }]);
    max.try_send(2, b"b").unwrap();
    // Claiming a (already reported) must not drop b's pending event.
    assert_eq!(pro.serve(&mut [0; 8], soon()).unwrap().tag, 1);
    events.clear();
    while events.is_empty() {
        pro.poll(&mut events, 1).unwrap();
    }
    assert_eq!(events, [Event::Incoming { tag: 2, len: 1 }]);
}

#[test]
fn check_and_poll_report_a_closed_peer() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"request").unwrap();
    pro.serve(&mut [0; 16], soon()).unwrap();
    drop(pro);
    let start = Instant::now();
    while max.check().is_ok() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    std::assert_matches!(max.check(), Err(Error::Closed(_)));
    std::assert_matches!(max.poll(&mut Vec::new(), 8), Err(Error::Closed(_)));
    std::assert_matches!(max.try_recv(ticket, &mut [0; 8]), Err(Error::Closed(_)));
}

#[test]
fn a_passed_deadline_posts_nothing() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let past = Some(Instant::now());
    std::assert_matches!(max.submit(0, b"late", past), Err(Error::TimedOut(_)));
    assert!(max.check().is_ok(), "not posted, so not fatal");
    std::assert_matches!(pro.try_serve(&mut [0; 8]), Err(Error::WouldBlock));
}

#[test]
fn a_quiet_receiver_still_returns_credit() {
    // Four re-posts stay below half of 16 slots, and one claimed entry below
    // half of the inbox: only the delayed grant returns the credit.
    let inbox_of_four = ChannelOptions {
        inbox: 4,
        recv_slots: 16,
        ..ChannelOptions::default()
    };
    let (max, pro) = pair([ChannelOptions::default(), inbox_of_four]);
    for _ in 0..4 {
        max.try_send(0, b"fill").unwrap();
    }
    pro.serve(&mut [0; 8], soon()).unwrap();
    // Pro makes no further calls: its driver thread returns the entry.
    max.send(0, b"more", soon()).unwrap();
    drop(pro);
}

#[test]
fn a_late_wait_on_a_claimed_ticket_does_not_poison() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let ticket = max.try_submit(0, b"request").unwrap();
    let request = pro.serve(&mut [0; 16], soon()).unwrap().request.unwrap();
    pro.reply(request, 0, b"reply", soon()).unwrap();
    max.wait(ticket, &mut [0; 8], soon()).unwrap();
    let past = Some(Instant::now());
    std::assert_matches!(
        max.wait(ticket, &mut [0; 8], past),
        Err(Error::InvalidArgument(_))
    );
    assert!(max.check().is_ok());
}

#[test]
fn closed_is_reported_only_once_every_announced_segment_arrived() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [ChannelOptions::default(); 2]);
    fabric.hold_completions(true);
    pro.try_send(9, b"last").unwrap();
    let closer = thread::spawn(move || drop(pro));
    // Max hears the drain, but the arrival is still queued: not closed.
    let start = Instant::now();
    while max.check().is_ok() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(1));
    }
    std::assert_matches!(max.check(), Err(Error::Closed(_)));
    let mut events = Vec::new();
    assert_eq!(max.poll(&mut events, 8).unwrap(), 0);
    fabric.hold_completions(false);
    let error = loop {
        if let Err(error) = max.poll(&mut events, 8) {
            break error;
        }
    };
    std::assert_matches!(error, Error::Closed(_));
    assert_eq!(events, [Event::Incoming { tag: 9, len: 4 }]);
    closer.join().unwrap();
}

/// A local completion says nothing about the remote closing count.
#[test]
fn silent_loss_of_the_last_segment_prevents_close() {
    let fabric = Arc::new(Fabric::default());
    let (src, dst) = pair_on(&fabric, [segmented(4); 2]);
    fabric.drop_send("0/1", 2);
    src.try_send(1, &bytes(1, SEGMENT + 1)).unwrap();
    src.flush(soon()).unwrap();
    assert_eq!(fabric.pending_drops(), 0);
    std::assert_matches!(dst.try_serve(&mut [0; 8]), Err(Error::WouldBlock));

    std::assert_matches!(src.close(in_ms(100)), Err(Error::TimedOut(_)));
    std::assert_matches!(dst.close(soon()), Err(Error::Aborted(_)));
    assert_eq!(fabric.live_links(), 0);
}

/// Detect first-message loss even after a clean close on the same fabric.
#[test]
fn silent_loss_of_the_first_message_after_reopen_faults_on_the_next() {
    let fabric = Arc::new(Fabric::default());
    let (src, dst) = pair_on(&fabric, [segmented(4); 2]);
    src.try_send(1, b"old").unwrap();
    dst.serve(&mut [0; 3], soon()).unwrap();
    src.close(soon()).unwrap();
    dst.close(soon()).unwrap();

    let (src, dst) = pair_on(&fabric, [segmented(4); 2]);
    fabric.drop_send("0/1", 1);
    src.try_send(1, b"lost").unwrap();
    src.try_send(1, b"next").unwrap();
    assert_eq!(fabric.pending_drops(), 0);
    let mut out = [0; 4];
    std::assert_matches!(dst.serve(&mut out, soon()), Err(Error::Protocol(_)));
    assert_eq!(out, [0; 4]);
    std::assert_matches!(dst.check(), Err(Error::Failed(reason)) if reason.contains("message id"));
}

/// One missing continuation cannot be supplied by another message's segment.
#[test]
fn silent_loss_in_the_middle_does_not_splice_messages() {
    let fabric = Arc::new(Fabric::default());
    let (src, dst) = pair_on(&fabric, [segmented(8); 2]);
    let len = 2 * SEGMENT + 1;
    fabric.drop_send("0/1", 2);
    src.try_send(1, &bytes(1, len)).unwrap();
    src.try_send(2, &bytes(2, len)).unwrap();
    assert_eq!(fabric.pending_drops(), 0);

    let mut out = vec![0; len];
    // The intact message stays behind the incomplete one in the inbox.
    std::assert_matches!(dst.serve(&mut out, in_ms(50)), Err(Error::TimedOut(_)));
    assert_eq!(out, vec![0; len]);
    std::assert_matches!(dst.close(in_ms(100)), Err(Error::TimedOut(_)));
    std::assert_matches!(src.close(soon()), Err(Error::Aborted(_)));
}

/// Losing the only credit blocks admission. Only a committed timeout poisons.
#[test]
fn silent_loss_with_one_credit_bounds_the_next_send() {
    let fabric = Arc::new(Fabric::default());
    let (src, dst) = pair_on(&fabric, [segmented(1); 2]);
    fabric.drop_send("0/1", 1);
    src.try_send(1, b"lost").unwrap();
    src.flush(soon()).unwrap();
    assert_eq!(fabric.pending_drops(), 0);
    std::assert_matches!(src.send(2, b"next", in_ms(100)), Err(Error::TimedOut(_)));
    src.check().unwrap();
    std::assert_matches!(dst.try_serve(&mut [0; 4]), Err(Error::WouldBlock));
    src.abort_handle().abort("lost credit");
    std::assert_matches!(dst.close(soon()), Err(Error::Aborted(_)));
}

/// Payload bytes per segment with one-frame slots.
const SEGMENT: usize = FRAME_SIZE - HEADER_BYTES;

/// One-frame slots, so a few kilobytes span several segments.
fn segmented(recv_slots: usize) -> ChannelOptions {
    ChannelOptions {
        max_recv_payload: 1 << 20,
        recv_slot_bytes: Some(FRAME_SIZE),
        recv_slots,
        inbox: 4,
        send_slots: 32,
        max_outstanding: 4,
    }
}

#[allow(clippy::unnecessary_wraps, reason = "the deadline parameters' type")]
fn in_ms(ms: u64) -> Option<Instant> {
    Some(Instant::now() + Duration::from_millis(ms))
}

#[test]
fn messages_of_every_length_arrive_whole() {
    let (max, pro) = pair([segmented(8); 2]);
    for len in [
        0,
        1,
        SEGMENT - 1,
        SEGMENT,
        SEGMENT + 1,
        3 * SEGMENT,
        7 * SEGMENT + 5,
    ] {
        let ticket = max.submit(1, &bytes(1, len), soon()).unwrap();
        let mut buf = vec![0; len];
        let incoming = pro.serve(&mut buf, soon()).unwrap();
        assert_eq!((incoming.len, &buf), (len, &bytes(1, len)));
        pro.reply(incoming.request.unwrap(), 2, &bytes(2, len), soon())
            .unwrap();
        let mut reply = vec![0; len];
        let received = max.wait(ticket, &mut reply, soon()).unwrap();
        assert_eq!((received.len, &reply), (len, &bytes(2, len)));
    }
}

#[test]
fn a_message_beyond_the_window_streams_to_an_idle_receiver() {
    // Four one-frame slots: 100 segments get through only as Pro's driver
    // answers NUDGEs, since Pro makes no call until the send returned.
    let (max, pro) = pair([segmented(4); 2]);
    let message = bytes(3, 100 * SEGMENT);
    max.send(5, &message, soon()).unwrap();
    let mut buf = vec![0; message.len()];
    let incoming = pro.serve(&mut buf, soon()).unwrap();
    assert_eq!(
        (incoming.tag, incoming.len, buf),
        (5, message.len(), message)
    );
}

#[test]
fn both_sides_stream_while_neither_receives() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [segmented(4); 2]);
    let (max, pro) = (Arc::new(max), Arc::new(pro));
    // The NUDGEs arrive before any completion is visible.
    fabric.hold_completions(true);
    let senders: Vec<_> = [(Arc::clone(&max), 1), (Arc::clone(&pro), 2)]
        .into_iter()
        .map(|(channel, seed)| {
            thread::spawn(move || channel.send(0, &bytes(seed, 40 * SEGMENT), soon()))
        })
        .collect();
    thread::sleep(Duration::from_millis(20));
    fabric.hold_completions(false);
    for sender in senders {
        sender.join().unwrap().unwrap();
    }
    for (channel, seed) in [(&max, 2), (&pro, 1)] {
        let mut buf = vec![0; 40 * SEGMENT];
        channel.serve(&mut buf, soon()).unwrap();
        assert_eq!(buf, bytes(seed, 40 * SEGMENT));
    }
}

#[test]
fn a_try_send_short_of_credit_nudges_an_idle_receiver() {
    let (max, pro) = pair([segmented(4); 2]);
    let message = bytes(4, 3 * SEGMENT);
    max.try_send(0, &message).unwrap();
    // One credit is left and the next message needs three. Pro makes no
    // calls: its driver answers the NUDGE.
    let start = Instant::now();
    loop {
        match max.try_send(0, &message) {
            Ok(()) => break,
            Err(Error::WouldBlock) if start.elapsed() < Duration::from_secs(5) => {
                thread::yield_now();
            }
            other => panic!("{other:?}"),
        }
    }
    for _ in 0..2 {
        let mut buf = vec![0; message.len()];
        pro.serve(&mut buf, soon()).unwrap();
        assert_eq!(buf, message);
    }
}

#[test]
fn a_try_send_beyond_the_window_is_rejected() {
    let (max, _pro) = pair([segmented(4); 2]);
    std::assert_matches!(
        max.try_send(0, &bytes(0, 5 * SEGMENT)),
        Err(Error::InvalidArgument(_))
    );
    assert!(max.check().is_ok());
}

#[test]
fn unsolicited_messages_are_served_in_the_order_they_started() {
    let (max, pro) = pair([segmented(4); 2]);
    let max = Arc::new(max);
    let long = bytes(1, 30 * SEGMENT);
    let streaming = {
        let (max, long) = (Arc::clone(&max), long.clone());
        thread::spawn(move || max.send(1, &long, soon()))
    };
    thread::sleep(Duration::from_millis(1));
    max.send(2, b"short", soon()).unwrap();
    streaming.join().unwrap().unwrap();
    let mut buf = vec![0; long.len()];
    let first = pro.serve(&mut buf, soon()).unwrap();
    let second = pro.serve(&mut buf, soon()).unwrap();
    assert_eq!((first.tag, second.tag), (1, 2));
}

#[test]
fn two_multi_segment_replies_reach_their_tickets() {
    let (max, pro) = pair([segmented(16); 2]);
    let first = max.submit(1, b"a", soon()).unwrap();
    let second = max.submit(2, b"b", soon()).unwrap();
    for _ in 0..2 {
        let incoming = pro.serve(&mut [0; 8], soon()).unwrap();
        let seed = u8::try_from(incoming.tag).unwrap();
        pro.reply(
            incoming.request.unwrap(),
            incoming.tag,
            &bytes(seed, 6 * SEGMENT),
            soon(),
        )
        .unwrap();
    }
    for (ticket, seed) in [(second, 2), (first, 1)] {
        let mut buf = vec![0; 6 * SEGMENT];
        max.wait(ticket, &mut buf, soon()).unwrap();
        assert_eq!(buf, bytes(seed, 6 * SEGMENT));
    }
}

#[test]
fn a_truncated_multi_segment_reply_stays_claimable() {
    let (max, pro) = pair([segmented(8); 2]);
    let ticket = max.submit(0, b"q", soon()).unwrap();
    let request = pro.serve(&mut [0; 8], soon()).unwrap().request.unwrap();
    let reply = bytes(9, 3 * SEGMENT);
    pro.reply(request, 0, &reply, soon()).unwrap();
    std::assert_matches!(
        max.wait(ticket, &mut [0; 16], soon()),
        Err(Error::Truncated { needed }) if needed == reply.len()
    );
    let mut buf = vec![0; reply.len()];
    max.wait(ticket, &mut buf, soon()).unwrap();
    assert_eq!(buf, reply);
}

#[test]
fn an_exchange_returns_its_ticket_once_anything_was_sent() {
    let fabric = Arc::new(Fabric::default());
    let (max, _pro) = pair_on(&fabric, [segmented(4); 2]);
    let request = bytes(0, 10 * SEGMENT);
    // Before anything is sent: no ticket, nothing in doubt.
    std::assert_matches!(
        max.exchange(0, &request, &mut [0; 8], Some(Instant::now())),
        Err(Error::TimedOut(_))
    );
    assert!(max.check().is_ok());
    // Pro can't re-post, so the request stops after four segments and the
    // deadline passes mid-stream.
    fabric.hold_completions(true);
    let (ticket, result) = max.exchange(0, &request, &mut [0; 8], in_ms(50)).unwrap();
    assert_ne!(ticket.id(), 0);
    std::assert_matches!(result, Err(Error::TimedOut(_)));
    std::assert_matches!(max.check(), Err(Error::TimedOut(_)));
    fabric.hold_completions(false);
}

#[test]
fn closing_completes_while_the_peer_is_idle() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [ChannelOptions::default(); 2]);
    // The last message's completion is visible only after the drain began.
    fabric.hold_completions(true);
    max.try_send(3, b"last").unwrap();
    let release = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            fabric.hold_completions(false);
        })
    };
    max.close(soon()).unwrap();
    release.join().unwrap();
    let mut buf = [0; 8];
    assert_eq!(pro.serve(&mut buf, soon()).unwrap().tag, 3);
    std::assert_matches!(pro.serve(&mut buf, soon()), Err(Error::Closed(_)));
}

#[test]
fn simultaneous_closes_with_traffic_both_ways() {
    let (max, pro) = pair([segmented(4); 2]);
    let sent = Arc::new(std::sync::Barrier::new(2));
    let closers: Vec<_> = [(max, 1), (pro, 2)]
        .into_iter()
        .map(|(channel, seed)| {
            let sent = Arc::clone(&sent);
            thread::spawn(move || {
                channel.send(0, &bytes(seed, 30 * SEGMENT), soon())?;
                // Both sends are posted, with segments still in flight.
                sent.wait();
                channel.close(soon())
            })
        })
        .collect();
    for closer in closers {
        closer.join().unwrap().unwrap();
    }
}

#[test]
fn closing_lets_the_peer_finish_a_send_short_of_credit() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [segmented(4); 2]);
    // Pro's send stops after four segments: Max can't re-post yet.
    fabric.hold_completions(true);
    let sender = thread::spawn(move || pro.send(0, &bytes(1, 20 * SEGMENT), soon()));
    thread::sleep(Duration::from_millis(20));
    let release = {
        let fabric = Arc::clone(&fabric);
        thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            fabric.hold_completions(false);
        })
    };
    // The drain keeps credit flowing, so the committed send finishes.
    max.close(soon()).unwrap();
    sender.join().unwrap().unwrap();
    release.join().unwrap();
}

#[test]
fn a_close_the_peer_never_confirms_times_out_and_aborts() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [ChannelOptions::default(); 2]);
    fabric.hold_completions(true);
    max.try_send(0, b"stuck").unwrap();
    std::assert_matches!(max.close(in_ms(50)), Err(Error::TimedOut(_)));
    let start = Instant::now();
    while !matches!(pro.check(), Err(Error::Aborted(_))) {
        assert!(
            start.elapsed() < Duration::from_secs(5),
            "{:?}",
            pro.check()
        );
        thread::sleep(Duration::from_millis(1));
    }
    fabric.hold_completions(false);
}

#[test]
fn flush_waits_for_sends_to_complete() {
    let fabric = Arc::new(Fabric::default());
    let (max, _pro) = pair_on(&fabric, [ChannelOptions::default(); 2]);
    fabric.hold_completions(true);
    max.try_send(0, b"x").unwrap();
    std::assert_matches!(max.flush(in_ms(20)), Err(Error::TimedOut(_)));
    assert!(max.check().is_ok(), "a flush timeout doesn't poison");
    fabric.hold_completions(false);
    max.flush(soon()).unwrap();
}

#[test]
fn try_flush_reports_sends_in_flight_without_waiting() {
    let fabric = Arc::new(Fabric::default());
    let (max, _pro) = pair_on(&fabric, [ChannelOptions::default(); 2]);
    max.try_flush().unwrap();
    fabric.hold_completions(true);
    max.try_send(0, b"x").unwrap();
    std::assert_matches!(max.try_flush(), Err(Error::WouldBlock));
    fabric.hold_completions(false);
    max.flush(soon()).unwrap();
    max.try_flush().unwrap();
}

#[test]
fn claims_after_the_peer_closed_return_no_credit_to_it() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    for tag in 0..4 {
        max.try_send(tag, b"queued").unwrap();
    }
    max.close(soon()).unwrap();
    // Each claim frees an inbox entry; granting it to the closed peer
    // would fail and poison the channel before the rest are claimed.
    for tag in 0..4 {
        assert_eq!(pro.serve(&mut [0; 8], soon()).unwrap().tag, tag);
        thread::sleep(Duration::from_millis(1));
    }
    std::assert_matches!(pro.serve(&mut [0; 8], soon()), Err(Error::Closed(_)));
}

/// Serves one request on `pro`, replying with `reply`.
fn answer(pro: &Channel<FakeLink>, reply: &[u8]) {
    let request = pro.serve(&mut [0; 64], soon()).unwrap().request.unwrap();
    pro.reply(request, 7, reply, soon()).unwrap();
}

#[test]
fn a_reply_lands_in_its_destination() {
    let (max, pro) = pair([segmented(8); 2]);
    let reply = bytes(5, 5 * SEGMENT + 3);
    let mut dest = vec![0_u8; reply.len()];
    // SAFETY: `dest` outlives the claim below and isn't touched until then.
    let ticket =
        unsafe { max.submit_into(0, b"q", dest.as_mut_ptr(), dest.len(), soon()) }.unwrap();
    answer(&pro, &reply);
    let received = max.wait(ticket, &mut [], soon()).unwrap();
    assert_eq!((received.len, received.tag), (reply.len(), 7));
    assert_eq!(dest, reply);
}

#[test]
fn a_reply_too_large_for_its_destination_is_kept() {
    let (max, pro) = pair([segmented(8); 2]);
    let reply = bytes(6, 3 * SEGMENT);
    let mut dest = vec![0xEE_u8; SEGMENT];
    // SAFETY: as above.
    let ticket =
        unsafe { max.submit_into(0, b"q", dest.as_mut_ptr(), dest.len(), soon()) }.unwrap();
    answer(&pro, &reply);
    std::assert_matches!(
        max.wait(ticket, &mut [], soon()),
        Err(Error::Truncated { needed }) if needed == reply.len()
    );
    let mut buf = vec![0; reply.len()];
    max.wait(ticket, &mut buf, soon()).unwrap();
    assert_eq!(buf, reply);
    assert!(
        dest.iter().all(|&b| b == 0xEE),
        "the destination was never written"
    );
}

#[test]
fn exchange_writes_a_segmented_reply_in_place() {
    let (max, pro) = pair([segmented(8); 2]);
    let reply = bytes(8, 4 * SEGMENT + 1);
    let server = thread::spawn(move || {
        answer(&pro, &reply);
        pro
    });
    let mut out = vec![0; 5 * SEGMENT];
    let (_, received) = max.exchange(0, b"q", &mut out, soon()).unwrap();
    let pro = server.join().unwrap();
    let reply = bytes(8, 4 * SEGMENT + 1);
    assert_eq!(&out[..received.unwrap().len], &reply[..]);
    drop(pro);
}

/// Only the delivered segments may touch a direct destination before timeout.
#[test]
fn silent_loss_in_a_direct_reply_releases_the_destination() {
    let fabric = Arc::new(Fabric::default());
    let mut out = vec![0xee; 3 * SEGMENT];
    let (client, server) = pair_on(&fabric, [segmented(4); 2]);
    // SAFETY: the destination outlives the channel and stays exclusive until wait returns.
    let ticket =
        unsafe { client.submit_into(0, b"q", out.as_mut_ptr(), out.len(), soon()) }.unwrap();
    let request = server.serve(&mut [0; 1], soon()).unwrap().request.unwrap();
    fabric.drop_send("1/0", 2);
    server
        .reply(request, 0, &vec![7; 3 * SEGMENT], soon())
        .unwrap();
    server.flush(soon()).unwrap();
    assert_eq!(fabric.pending_drops(), 0);

    std::assert_matches!(
        client.wait(ticket, &mut [], in_ms(100)),
        Err(Error::TimedOut(_))
    );
    assert_eq!(&out[..SEGMENT], &[7; SEGMENT]);
    assert_eq!(&out[SEGMENT..2 * SEGMENT], &[0xee; SEGMENT]);
    assert_eq!(&out[2 * SEGMENT..], &[7; SEGMENT]);
    assert!(!holds(&client, ticket.0));
    std::assert_matches!(server.close(soon()), Err(Error::Aborted(_)));
}

#[test]
fn a_claim_that_faults_releases_its_destination() {
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [segmented(4); 2]);
    let mut dest = vec![0xEE_u8; 12 * SEGMENT];
    // SAFETY: released by the claim below, before `dest` is read.
    let ticket =
        unsafe { max.submit_into(0, b"q", dest.as_mut_ptr(), dest.len(), soon()) }.unwrap();
    let request = pro.serve(&mut [0; 8], soon()).unwrap().request.unwrap();
    let pro = Arc::new(pro);
    let replier = {
        let pro = Arc::clone(&pro);
        thread::spawn(move || pro.reply(request, 0, &bytes(1, 12 * SEGMENT), soon()))
    };
    // Some segments arrive, then the wait gives up and faults.
    thread::sleep(Duration::from_millis(5));
    fabric.hold_completions(true);
    std::assert_matches!(
        max.wait(ticket, &mut [], in_ms(20)),
        Err(Error::TimedOut(_))
    );
    let snapshot = dest.clone();
    fabric.hold_completions(false);
    thread::sleep(Duration::from_millis(50));
    assert_eq!(dest, snapshot, "nothing written after the claim returned");
    // Released: the faulted channel forgot it, so there's nothing to detach.
    std::assert_matches!(max.detach(ticket), Err(_));
    let _ = replier.join();
}

#[test]
fn detach_keeps_the_reply_and_frees_the_destination() {
    let (max, pro) = pair([segmented(8); 2]);
    let reply = bytes(3, 3 * SEGMENT);
    let mut dest = vec![0xEE_u8; reply.len()];
    // SAFETY: released by `detach`, before `dest` is read.
    let ticket =
        unsafe { max.submit_into(0, b"q", dest.as_mut_ptr(), dest.len(), soon()) }.unwrap();
    max.detach(ticket).unwrap();
    answer(&pro, &reply);
    let mut buf = vec![0; reply.len()];
    max.wait(ticket, &mut buf, soon()).unwrap();
    assert_eq!(buf, reply);
    assert!(dest.iter().all(|&b| b == 0xEE));
    std::assert_matches!(max.detach(ticket), Err(Error::InvalidArgument(_)));
}

#[test]
fn another_buffer_claims_a_delivered_reply_by_copy() {
    let (max, pro) = pair([segmented(8); 2]);
    let reply = bytes(4, 2 * SEGMENT);
    let mut dest = vec![0_u8; reply.len()];
    // SAFETY: released by the claims below.
    let ticket =
        unsafe { max.submit_into(0, b"q", dest.as_mut_ptr(), dest.len(), soon()) }.unwrap();
    answer(&pro, &reply);
    // Too short: kept (moved out of the destination) for a retry.
    std::assert_matches!(
        max.wait(ticket, &mut [0; 16], soon()),
        Err(Error::Truncated { needed }) if needed == reply.len()
    );
    let mut buf = vec![0; reply.len()];
    max.wait(ticket, &mut buf, soon()).unwrap();
    assert_eq!(buf, reply);
}
