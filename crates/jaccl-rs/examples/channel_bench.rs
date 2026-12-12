//! Compare copied, caller-directed and registered transfers on a two-rank
//! [`Channel`]. Rank 0 requests and measures. Rank 1 replies.
//!
//! ```bash
//! MLX_RANK=0 MLX_IBV_DEVICES=devices.json MLX_JACCL_COORDINATOR="$RANK0_IP:12345" \
//!     cargo run --release --locked --example channel_bench
//! ```
//!
//! `JACCL_CHANNEL_SLOTS=<rank 0>,<rank 1>` sets each rank's receive slot
//! size in bytes (default `135168,69632`: a 1 MiB reply in 8 segments, a
//! 129 KiB request in 2). Both ranks must agree on it.
//! `JACCL_CHANNEL_DEPTH` sets the receive slots per rank (default 31, the
//! most 132 KiB slots Apple's provider accepts posted at once).
//! `JACCL_CHANNEL_ZERO_COPY=1` on both ranks adds registered sends and
//! leased receives. Each rank checks the payload address against its
//! receive arena and counts in-slot and staged deliveries.
//! `JACCL_CHANNEL_PAIR=request_bytes,reply_bytes,iters` runs only that
//! exchange in six rounds with rotating path order.

#![allow(clippy::cast_precision_loss, reason = "rates are only reported")]

#[path = "support/channel.rs"]
mod channel;

use std::time::{Duration, Instant};
use std::{env, hint};

use jaccl_rs::{Channel, Config, RdmaBackend, Ticket, ZeroCopy};

use channel::{Held, Result, Slots, registered};

/// The largest reply and request.
const MAX_REPLY: usize = 134_283_392;
const MAX_REQUEST: usize = 16_908_416;
/// A medium request and reply (about 129 KiB and 1 MiB).
const MEDIUM_REQUEST: usize = 132_224;
const MEDIUM_REPLY: usize = 1_049_216;
/// The tag of the one-way message that stops the server.
const STOP: u64 = u64::MAX;
/// Tag bit asking for a reply from registered memory.
const REGION: u64 = 1 << 62;
/// Request a payload check during warm-up.
const VERIFY: u64 = 1 << 61;

fn main() -> Result {
    let config = Config::from_env()?;
    let rank = config.rank();
    let limit = if rank == 0 { MAX_REPLY } else { MAX_REQUEST };
    let (options, slots) = channel::options(rank, limit, [135_168, 69_632], 31)?;
    let depth = options.recv_slots;
    let backend = &mut RdmaBackend::new()?;
    let mut arena = Slots::default();
    let channel = if env::var_os("JACCL_CHANNEL_ZERO_COPY").is_some() {
        // The receive slots in this process's own memory.
        let bytes = depth
            .checked_mul(slots[rank])
            .ok_or("receive arena too large")?;
        let (ptr, memory) = channel::allocate(bytes)?;
        arena = Slots::new(ptr, slots[rank], bytes);
        // SAFETY: the memory is valid until its owner is dropped, after the
        // registration, and only the channel reaches it.
        let zero_copy = unsafe { ZeroCopy::new().recv_arena(ptr, bytes, memory) };
        Channel::connect_zero_copy(backend, &config, &options, &zero_copy)?
    } else {
        Channel::connect(backend, &config, &options)?
    };
    if rank == 1 {
        serve(&channel, &mut arena)?;
    } else {
        println!(
            "slots: rank 0 {} B, rank 1 {} B, {depth} each{}",
            slots[0],
            slots[1],
            if channel.is_zero_copy() {
                ", zero-copy mode"
            } else {
                ""
            }
        );
        measure(&channel, &mut arena)?;
    }
    if channel.is_zero_copy() {
        println!(
            "rank {rank} region deliveries: {} in slot, {} staged",
            arena.direct, arena.staged
        );
    }
    channel.close(Some(Instant::now() + Duration::from_secs(10)))?;
    Ok(())
}

fn serve(channel: &Channel, arena: &mut Slots) -> Result {
    let mut request = vec![0; MAX_REQUEST];
    let reply = vec![7; MAX_REPLY];
    // Reclaim the registered buffer on the next registered reply.
    let mut region = if channel.is_zero_copy() {
        Some(Held::Idle(registered(channel, MAX_REPLY, 7)?))
    } else {
        None
    };
    loop {
        if channel.is_zero_copy() {
            let incoming = channel.serve_lease(None)?;
            if incoming.tag() == STOP {
                return Ok(());
            }
            let id = incoming.request().ok_or("a request")?;
            let len = usize::try_from(incoming.tag() & !(REGION | VERIFY))?;
            if incoming.tag() & VERIFY != 0 && !incoming.iter().all(|&b| b == 1) {
                return Err("incorrect request".into());
            }
            if incoming.tag() & REGION == 0 {
                request[..incoming.len()].copy_from_slice(&incoming);
                hint::black_box(&request[..incoming.len()]);
                drop(incoming);
                channel.reply(id, 0, &reply[..len], None)?;
            } else {
                arena.observe(&incoming)?;
                drop(incoming);
                let buf = region.take().ok_or("no reply buffer")?.take(channel)?;
                region = Some(Held::Sending(channel.reply_region(id, 0, buf, len, None)?));
            }
            continue;
        }
        let incoming = channel.serve(&mut request, None)?;
        if incoming.tag == STOP {
            return Ok(());
        }
        if incoming.tag & VERIFY != 0 && !request[..incoming.len].iter().all(|&b| b == 1) {
            return Err("incorrect request".into());
        }
        let len = usize::try_from(incoming.tag & !VERIFY)?;
        let id = incoming.request.ok_or("a request")?;
        channel.reply(id, 0, &reply[..len], None)?;
    }
}

/// How an exchange moves its bytes.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Path {
    /// Copied in when sent, and out when claimed.
    Copied,
    /// Copied in; the reply written straight into the caller's buffer as it
    /// arrives (`submit_into`).
    Into,
    /// Sent from registered memory, the reply claimed in its slot.
    Region,
}

impl Path {
    fn label(self) -> &'static str {
        match self {
            Self::Copied => "",
            Self::Into => ", into",
            Self::Region => ", region",
        }
    }
}

/// Rank 0's buffers.
struct Client<'a> {
    channel: &'a Channel,
    /// Receive slot checks for registered replies.
    arena: &'a mut Slots,
    /// Validate both payloads during the first warm-up of each series.
    verify: bool,
    payload: Vec<u8>,
    out: Vec<u8>,
    /// Registered request buffers (zero-copy mode), one per exchange in
    /// flight.
    regions: [Option<Held>; 2],
}

impl Client<'_> {
    /// Submits a `request`-byte request for a `reply`-byte answer, on
    /// `path`; with [`Path::Region`], from request buffer `slot`.
    fn submit(&mut self, request: usize, reply: usize, path: Path, slot: usize) -> Result<Ticket> {
        let tag = u64::try_from(reply)? | if self.verify { VERIFY } else { 0 };
        let channel = self.channel;
        Ok(match path {
            Path::Copied => channel.submit(tag, &self.payload[..request], None)?,
            Path::Into => {
                // SAFETY: `out` is released by the ticket's claim before it
                // is used again; a failure here ends the benchmark.
                unsafe {
                    channel.submit_into(
                        tag,
                        &self.payload[..request],
                        self.out.as_mut_ptr(),
                        self.out.len(),
                        None,
                    )
                }?
            }
            Path::Region => {
                let buf = self.regions[slot]
                    .take()
                    .ok_or("no request buffer")?
                    .take(channel)?;
                let (ticket, sent) = channel.submit_region(tag | REGION, buf, request, None)?;
                self.regions[slot] = Some(Held::Sending(sent));
                ticket
            }
        })
    }

    /// Claims `ticket`'s reply; returns its length.
    fn claim(&mut self, ticket: Ticket, path: Path) -> Result<usize> {
        let len = match path {
            Path::Copied => self.channel.wait(ticket, &mut self.out, None)?.len,
            Path::Into => self.channel.wait(ticket, &mut [], None)?.len,
            Path::Region => {
                let lease = self.channel.wait_lease(ticket, None)?;
                self.arena.observe(&lease)?;
                if self.verify && !lease.iter().all(|&b| b == 7) {
                    return Err("incorrect registered reply".into());
                }
                return Ok(lease.len());
            }
        };
        if self.verify && !self.out[..len].iter().all(|&b| b == 7) {
            return Err("incorrect reply".into());
        }
        Ok(len)
    }

    /// One exchange, timed.
    fn exchange(&mut self, request: usize, reply: usize, path: Path) -> Result<Duration> {
        let start = Instant::now();
        let ticket = self.submit(request, reply, path, 0)?;
        let len = self.claim(ticket, path)?;
        if len != reply {
            return Err(format!("a {len}-byte reply, expected {reply}").into());
        }
        Ok(start.elapsed())
    }

    /// Times `iters` sequential exchanges after 5 warm-ups.
    fn sequential(
        &mut self,
        name: &str,
        (request, reply): (usize, usize),
        iters: usize,
        path: Path,
    ) -> Result {
        let mut samples = Vec::with_capacity(iters);
        for i in 0..iters + 5 {
            self.verify = i == 0;
            let time = self.exchange(request, reply, path)?;
            if i >= 5 {
                samples.push(time);
            }
        }
        report(&format!("{name}{}", path.label()), request + reply, samples);
        Ok(())
    }

    /// Keep two exchanges in flight with a simulated compute interval
    /// between each claim and resubmission. Each [`Path::Into`] request
    /// has a separate reply destination.
    fn pipelined(&mut self, compute: Duration, rounds: usize, path: Path) -> Result {
        let mut dests = [vec![0_u8; MEDIUM_REPLY], vec![0_u8; MEDIUM_REPLY]];
        // Declared after the buffers: dropped (detaching) before them.
        let mut live = Detach(self.channel, [None, None]);
        let mut submit = |client: &mut Self,
                          batch: usize,
                          live: &mut Detach<'_>|
         -> Result<Instant> {
            let ticket = if path == Path::Into {
                let dest = &mut dests[batch];
                let request = &client.payload[..MEDIUM_REQUEST];
                let reply = u64::try_from(MEDIUM_REPLY)?;
                // SAFETY: the destination is released by its claim, or by
                // `live` on an early return, before it's reused or dropped.
                unsafe {
                    client
                        .channel
                        .submit_into(reply, request, dest.as_mut_ptr(), dest.len(), None)
                }?
            } else {
                client.submit(MEDIUM_REQUEST, MEDIUM_REPLY, path, batch)?
            };
            live.1[batch] = Some(ticket);
            Ok(Instant::now())
        };
        let mut submitted = [submit(self, 0, &mut live)?, submit(self, 1, &mut live)?];
        let claim = |client: &mut Self, batch: usize, live: &mut Detach<'_>| -> Result {
            // Guarded until the claim returns (which releases the destination).
            if let Some(ticket) = live.1[batch] {
                client.claim(ticket, path)?;
                live.1[batch] = None;
            }
            Ok(())
        };
        let mut samples = Vec::with_capacity(2 * rounds);
        let start = Instant::now();
        for _ in 0..rounds {
            for (batch, at) in submitted.iter_mut().enumerate() {
                claim(self, batch, &mut live)?;
                samples.push(at.elapsed());
                let until = Instant::now() + compute;
                while Instant::now() < until {
                    hint::spin_loop();
                }
                *at = submit(self, batch, &mut live)?;
            }
        }
        let elapsed = start.elapsed();
        claim(self, 0, &mut live)?;
        claim(self, 1, &mut live)?;
        report(
            &format!(
                "2 in flight, {} us compute{}",
                compute.as_micros(),
                path.label()
            ),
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

fn measure(channel: &Channel, arena: &mut Slots) -> Result {
    let regions = if channel.is_zero_copy() {
        [
            Some(Held::Idle(registered(channel, MAX_REQUEST, 1)?)),
            Some(Held::Idle(registered(channel, MAX_REQUEST, 1)?)),
        ]
    } else {
        [None, None]
    };
    let mut client = Client {
        channel,
        arena,
        verify: false,
        payload: vec![1; MAX_REQUEST],
        out: vec![0; MAX_REPLY],
        regions,
    };
    let paths: &[Path] = if channel.is_zero_copy() {
        &[Path::Copied, Path::Into, Path::Region]
    } else {
        &[Path::Copied, Path::Into]
    };
    if let Some([request, reply, iters]) = channel::sizes("JACCL_CHANNEL_PAIR")? {
        if request > MAX_REQUEST || reply > MAX_REPLY || iters == 0 {
            return Err("invalid size or iteration count".into());
        }
        let mut order = paths.to_vec();
        for round in 0..6 {
            for &path in &order {
                client.sequential(
                    &format!("round {round} {request}/{reply}"),
                    (request, reply),
                    iters,
                    path,
                )?;
            }
            order.reverse();
            if round % 2 == 1 {
                order.rotate_left(1);
            }
        }
        channel.send(STOP, &[], None)?;
        return Ok(());
    }
    for &path in paths {
        client.sequential("ping 64 B / 64 B", (64, 64), 2000, path)?;
        client.sequential("8 KiB / 36 KiB", (8192, 36_864), 2000, path)?;
        client.sequential(
            "129 KiB / 1 MiB",
            (MEDIUM_REQUEST, MEDIUM_REPLY),
            1000,
            path,
        )?;
        for compute in [0, 100, 300] {
            client.pipelined(Duration::from_micros(compute), 500, path)?;
        }
    }
    for &path in paths.iter().filter(|&&path| path != Path::Into) {
        client.sequential("request 16.9 MB / 64 B", (MAX_REQUEST, 64), 10, path)?;
    }
    for &path in paths {
        client.sequential("reply 64 B / 134 MB", (64, MAX_REPLY), 5, path)?;
    }
    channel.send(STOP, &[], None)?;
    Ok(())
}
