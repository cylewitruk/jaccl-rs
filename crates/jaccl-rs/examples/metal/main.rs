//! Compare a GPU read from a leased receive slot with a CPU copy to shared
//! Metal storage. Run `cargo run --release --example metal` on both ranks.
//! See docs/registered-regions.md for the two-rank environment and case sizes.

#[path = "../support/channel.rs"]
mod channel;
mod gpu;
#[path = "../support/stats.rs"]
mod stats;

use std::array;
use std::time::{Duration, Instant};

use jaccl_rs::channel::HEADER_BYTES;
use jaccl_rs::{Channel, Config, RdmaBackend};

use channel::{Held, Result};
use gpu::Reader;

/// One-way message ending the responder loop.
const STOP: u64 = u64::MAX;
/// Pairs excluded from each round.
const WARMUP: usize = 100;
/// Independent sets of paired timings per process.
const ROUNDS: usize = 6;

/// Connect both ranks with shared Metal receive slots.
fn main() -> Result {
    let config = Config::from_env()?;
    let rank = config.rank();
    let [request, reply, pairs] =
        channel::sizes("JACCL_CHANNEL_PAIR")?.unwrap_or([16_448, 32_768, 800]);
    let limit = if rank == 0 { reply } else { request };
    let (options, slots) = channel::options(rank, limit, [36_864, 20_480], 32)?;
    if reply < 8 || !reply.is_multiple_of(4) || pairs == 0 {
        return Err("expected at least two whole u32 reply words and a positive pair count".into());
    }
    if reply > slots[0].saturating_sub(HEADER_BYTES)
        || request > slots[1].saturating_sub(HEADER_BYTES)
        || options.recv_slots < 2
    {
        return Err(
            "each payload and header must fit one slot, with at least two slots per rank".into(),
        );
    }
    let (mut reader, mode) = Reader::new(slots[rank], options.recv_slots, reply)?;
    let channel = Channel::connect_zero_copy(&mut RdmaBackend::new()?, &config, &options, &mode)?;
    if rank == 0 {
        println!(
            "request {request} B, reply {reply} B, slots {slots:?}, {} slots per rank, {pairs} pairs per round",
            options.recv_slots
        );
        measure(&channel, &mut reader, request, pairs)?;
        channel.send(STOP, &[], None)?;
    } else {
        serve(&channel, &mut reader, reply)?;
    }
    channel.close(Some(Instant::now() + Duration::from_secs(10)))?;
    Ok(())
}

/// Use the same staged reply for both paths, marking its ends with the request sequence.
fn serve(channel: &Channel, reader: &mut Reader, len: usize) -> Result {
    let mut reply = vec![7u8; len];
    loop {
        let msg = channel.serve_lease(None)?;
        if msg.tag() == STOP {
            return Ok(());
        }
        reader.offset(&msg)?;
        let serial = u32::try_from(msg.tag())?.to_ne_bytes();
        reply[..4].copy_from_slice(&serial);
        reply[len - 4..].copy_from_slice(&serial);
        let id = msg.request().ok_or("expected a request")?;
        drop(msg);
        channel.reply(id, 0, &reply, None)?;
    }
}

/// Alternate the first arm in each pair and report the median of round medians.
fn measure(channel: &Channel, reader: &mut Reader, request: usize, pairs: usize) -> Result {
    let bytes = channel
        .region_bytes(request)
        .ok_or("request needs staging")?;
    let mut buf = Held::Idle(channel::registered(channel, bytes - HEADER_BYTES, 1)?);
    let mut serial = 0u32;
    let mut medians = [[0.0; ROUNDS]; 4];
    println!("round ready_copy_us ready_lease_us gpu_copy_us gpu_lease_us");
    for round in 0..ROUNDS {
        let mut samples: [Vec<f64>; 4] = array::from_fn(|_| Vec::with_capacity(pairs));
        for i in 0..pairs + WARMUP {
            let copy_first = (round + i).is_multiple_of(2);
            for copied in [copy_first, !copy_first] {
                serial = serial.wrapping_add(1);
                let start = Instant::now();
                let (ticket, sent) =
                    channel.submit_region(u64::from(serial), buf.take(channel)?, request, None)?;
                buf = Held::Sending(sent);
                let lease = channel.wait_lease(ticket, None)?;
                let [ready, done] = reader.consume(&lease, serial, copied, start)?;
                drop(lease);
                if i >= WARMUP {
                    let arm = usize::from(!copied);
                    samples[arm].push(ready);
                    samples[arm + 2].push(done);
                }
            }
        }
        print!("{}", round + 1);
        for (series, values) in medians.iter_mut().zip(&mut samples) {
            series[round] = stats::median(values);
            print!(" {:.4}", series[round]);
        }
        println!();
    }
    print!("median");
    for series in &mut medians {
        print!(" {:.4}", stats::median(series));
    }
    println!();
    Ok(())
}
