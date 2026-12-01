//! Channels between two in-process ranks on fake links, over a loopback
//! TCP coordinator.

use std::net::TcpListener;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use super::*;
use crate::fake::{Fabric, FakeLink};

const DEVICES: &str = r#"[[null, "rdma_en0"], ["rdma_en0", null]]"#;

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

#[test]
fn an_idle_serve_times_out_without_poisoning() {
    let (max, pro) = pair([ChannelOptions::default(); 2]);
    let deadline = Some(Instant::now() + Duration::from_millis(50));
    std::assert_matches!(pro.serve(&mut [0; 8], deadline), Err(Error::TimedOut(_)));
    assert!(pro.check().is_ok());
    max.try_send(0, b"later").unwrap();
    assert_eq!(pro.serve(&mut [0; 8], soon()).unwrap().len, 5);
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
    ] {
        std::assert_matches!(options.validate(), Err(Error::InvalidArgument(_)));
    }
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
    // Pro makes no further calls: its granting thread returns the entry.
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
fn closed_is_reported_only_after_queued_completions() {
    let roomy = ChannelOptions {
        recv_slots: 32,
        inbox: 32,
        send_slots: 32,
        ..ChannelOptions::default()
    };
    let fabric = Arc::new(Fabric::default());
    let (max, pro) = pair_on(&fabric, [roomy; 2]);
    // Sixteen send completions queue ahead of the last arrival.
    fabric.hold_completions(true);
    for _ in 0..16 {
        max.try_send(0, b"x").unwrap();
    }
    pro.try_send(9, b"last").unwrap();
    fabric.hold_completions(false);
    drop(pro);
    let start = Instant::now();
    while max.check().is_ok() && start.elapsed() < Duration::from_secs(5) {
        thread::sleep(Duration::from_millis(5));
    }
    // The first poll handles a full batch of sends: no events, and not
    // closed, as the arrival is still queued.
    let mut events = Vec::new();
    assert_eq!(max.poll(&mut events, 8).unwrap(), 0);
    let error = loop {
        if let Err(error) = max.poll(&mut events, 8) {
            break error;
        }
    };
    std::assert_matches!(error, Error::Closed(_));
    assert_eq!(events, [Event::Incoming { tag: 9, len: 4 }]);
}
