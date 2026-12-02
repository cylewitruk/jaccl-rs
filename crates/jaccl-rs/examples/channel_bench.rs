//! Times a [`Channel`] between two hosts, from 64-byte pings to 134 MB
//! replies: rank 1 serves, replying with as many bytes as each request's
//! tag asks for, and rank 0 measures.
//!
//! ```text
//! MLX_RANK=0 MLX_IBV_DEVICES=devices.json MLX_JACCL_COORDINATOR=10.0.0.1:12345 \
//!     cargo run --release --example channel_bench
//! ```
//!
//! `JACCL_CHANNEL_SLOTS=<rank 0>,<rank 1>` sets each rank's receive slot
//! size in bytes (default `135168,69632`: a 1 MiB reply in 8 segments, a
//! 129 KiB request in 2). Both ranks must agree on it.
//! `JACCL_CHANNEL_DEPTH` sets the receive slots per rank (default 31, the
//! most 132 KiB slots Apple's provider accepts posted at once).

#![allow(clippy::cast_precision_loss, reason = "rates are only reported")]

use std::env;
use std::error::Error;
use std::time::{Duration, Instant};

use jaccl_rs::{Channel, ChannelOptions, Config, RdmaBackend, Ticket};

/// The largest reply and request.
const MAX_REPLY: usize = 134_283_392;
const MAX_REQUEST: usize = 16_908_416;
/// A medium request and reply (about 129 KiB and 1 MiB).
const MEDIUM_REQUEST: usize = 132_224;
const MEDIUM_REPLY: usize = 1_049_216;
/// The tag of the one-way message that stops the server.
const STOP: u64 = u64::MAX;

type Result<T = ()> = std::result::Result<T, Box<dyn Error>>;

fn main() -> Result {
    let config = Config::from_env()?;
    let rank = config.rank();
    let slots: Vec<usize> = env::var("JACCL_CHANNEL_SLOTS")
        .unwrap_or_else(|_| "135168,69632".into())
        .split(',')
        .map(str::parse)
        .collect::<std::result::Result<_, _>>()?;
    let depth = env::var("JACCL_CHANNEL_DEPTH").map_or(Ok(31), |depth| depth.parse())?;
    let options = ChannelOptions {
        max_recv_payload: if rank == 0 { MAX_REPLY } else { MAX_REQUEST },
        recv_slot_bytes: Some(
            *slots
                .get(rank)
                .ok_or("JACCL_CHANNEL_SLOTS needs two sizes")?,
        ),
        recv_slots: depth,
        inbox: 4,
        send_slots: 32,
        max_outstanding: 4,
    };
    let channel = Channel::connect(&mut RdmaBackend::new()?, &config, &options)?;
    if rank == 1 {
        serve(&channel)?;
    } else {
        println!(
            "slots: rank 0 {} B, rank 1 {} B, {depth} each",
            slots[0], slots[1]
        );
        measure(&channel)?;
    }
    channel.close(Some(Instant::now() + Duration::from_secs(10)))?;
    Ok(())
}

fn serve(channel: &Channel) -> Result {
    let mut request = vec![0; MAX_REQUEST];
    let reply = vec![7; MAX_REPLY];
    loop {
        let incoming = channel.serve(&mut request, None)?;
        if incoming.tag == STOP {
            return Ok(());
        }
        let len = usize::try_from(incoming.tag)?;
        let id = incoming.request.ok_or("a request")?;
        channel.reply(id, 0, &reply[..len], None)?;
    }
}

/// Submits `request` asking for a `reply`-byte answer, and waits for it:
/// written straight into `out` when `direct`, else copied out on claim.
fn exchange(
    channel: &Channel,
    request: &[u8],
    reply: usize,
    out: &mut [u8],
    direct: bool,
) -> Result<Duration> {
    let start = Instant::now();
    let tag = u64::try_from(reply)?;
    let received = if direct {
        // SAFETY: `out` is released by the claim before it's used again.
        let ticket =
            unsafe { channel.submit_into(tag, request, out.as_mut_ptr(), out.len(), None) }?;
        channel.wait(ticket, &mut [], None)?
    } else {
        let ticket = channel.submit(tag, request, None)?;
        channel.wait(ticket, out, None)?
    };
    if received.len != reply {
        return Err(format!("a {}-byte reply, expected {reply}", received.len).into());
    }
    Ok(start.elapsed())
}

fn report(name: &str, bytes: usize, mut samples: Vec<Duration>) {
    samples.sort();
    let us = |d: Duration| d.as_secs_f64() * 1e6;
    // Index at percentile `pct`.
    let at = |pct: usize| samples[(samples.len() - 1) * pct / 100];
    let median = at(50);
    println!(
        "{name:<34} p50 {:>9.1} us  p99 {:>9.1} us  min {:>9.1} us  {:>6.2} GB/s",
        us(median),
        us(at(99)),
        us(samples[0]),
        bytes as f64 / median.as_secs_f64() / 1e9
    );
}

/// Times `iters` sequential exchanges after 5 warm-ups.
fn sequential(
    channel: &Channel,
    name: &str,
    request: usize,
    reply: usize,
    iters: usize,
    buffers: (&[u8], &mut [u8]),
    direct: bool,
) -> Result {
    let (payload, out) = buffers;
    let mut samples = Vec::with_capacity(iters);
    for i in 0..iters + 5 {
        let time = exchange(channel, &payload[..request], reply, out, direct)?;
        if i >= 5 {
            samples.push(time);
        }
    }
    let name = if direct {
        format!("{name}, into")
    } else {
        name.into()
    };
    report(&name, request + reply, samples);
    Ok(())
}

/// Detaches the tickets still holding destinations when dropped, so an
/// early return frees them before the buffers are.
struct Detach<'a>(&'a Channel, [Option<Ticket>; 2]);

impl Drop for Detach<'_> {
    fn drop(&mut self) {
        for ticket in self.1.iter().flatten() {
            let _ = self.0.detach(*ticket);
        }
    }
}

/// Two medium exchanges in flight: each round claims one's reply,
/// "computes" for `compute`, and submits it again, as a pipeline overlapping
/// transfers with work would. With `direct`, each reply lands in its own
/// destination.
fn pipelined(
    channel: &Channel,
    compute: Duration,
    rounds: usize,
    payload: &[u8],
    direct: bool,
) -> Result {
    let request = &payload[..MEDIUM_REQUEST];
    let reply = u64::try_from(MEDIUM_REPLY)?;
    let mut dests = [vec![0_u8; MEDIUM_REPLY], vec![0_u8; MEDIUM_REPLY]];
    let mut out = vec![0_u8; MEDIUM_REPLY];
    // Declared after the buffers: dropped (detaching) before them.
    let mut live = Detach(channel, [None, None]);
    // Submits exchange `batch`; returns when it was submitted.
    let mut submit = |batch: usize, live: &mut Detach<'_>| -> Result<Instant> {
        let ticket = if direct {
            let dest = &mut dests[batch];
            // SAFETY: the destination is released by its claim, or by
            // `live` on an early return, before it's reused or dropped.
            unsafe { channel.submit_into(reply, request, dest.as_mut_ptr(), dest.len(), None) }?
        } else {
            channel.submit(reply, request, None)?
        };
        live.1[batch] = Some(ticket);
        Ok(Instant::now())
    };
    let mut submitted = [submit(0, &mut live)?, submit(1, &mut live)?];
    let mut claim = |batch: usize, live: &mut Detach<'_>| -> Result {
        // Guarded until the claim returns (which releases the destination).
        if let Some(ticket) = live.1[batch] {
            channel.wait(ticket, if direct { &mut [] } else { &mut out }, None)?;
            live.1[batch] = None;
        }
        Ok(())
    };
    let mut samples = Vec::with_capacity(2 * rounds);
    let start = Instant::now();
    for _ in 0..rounds {
        for (batch, at) in submitted.iter_mut().enumerate() {
            claim(batch, &mut live)?;
            samples.push(at.elapsed());
            let until = Instant::now() + compute;
            while Instant::now() < until {
                std::hint::spin_loop();
            }
            *at = submit(batch, &mut live)?;
        }
    }
    let elapsed = start.elapsed();
    claim(0, &mut live)?;
    claim(1, &mut live)?;
    let into = if direct { ", into" } else { "" };
    report(
        &format!("2 in flight, {} us compute{into}", compute.as_micros()),
        MEDIUM_REQUEST + MEDIUM_REPLY,
        samples,
    );
    println!(
        "{:<34} {:.0} exchanges/s",
        "",
        (2 * rounds) as f64 / elapsed.as_secs_f64()
    );
    Ok(())
}

fn measure(channel: &Channel) -> Result {
    let payload = vec![1; MAX_REQUEST];
    let mut out = vec![0; MAX_REPLY];
    for direct in [false, true] {
        sequential(
            channel,
            "ping 64 B / 64 B",
            64,
            64,
            2000,
            (&payload, &mut out),
            direct,
        )?;
        sequential(
            channel,
            "129 KiB / 1 MiB",
            MEDIUM_REQUEST,
            MEDIUM_REPLY,
            1000,
            (&payload, &mut out),
            direct,
        )?;
        for compute in [0, 100, 300] {
            pipelined(
                channel,
                Duration::from_micros(compute),
                500,
                &payload,
                direct,
            )?;
        }
    }
    sequential(
        channel,
        "request 16.9 MB / 64 B",
        MAX_REQUEST,
        64,
        10,
        (&payload, &mut out),
        false,
    )?;
    for direct in [false, true] {
        sequential(
            channel,
            "reply 64 B / 134 MB",
            64,
            MAX_REPLY,
            5,
            (&payload, &mut out),
            direct,
        )?;
    }
    channel.send(STOP, &[], None)?;
    Ok(())
}
