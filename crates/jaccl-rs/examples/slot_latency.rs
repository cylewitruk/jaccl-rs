//! Measure registered or staged channel round trips with fixed or right-sized slots.
//! Both ranks set `JACCL_PAYLOADS` to request,reply bytes. Set
//! `JACCL_CHANNEL_SLOTS` to reply,request slot bytes to override sizing.

#[path = "support/channel.rs"]
#[allow(
    dead_code,
    reason = "only the configuration and payload holder are shared"
)]
mod channel;
#[path = "support/provider.rs"]
mod provider;

use std::time::{Duration, Instant};

use channel::{Held, Result};
use jaccl_rs::channel::HEADER_BYTES;
use jaccl_rs::wire::FRAME_SIZE;
use jaccl_rs::{Channel, Config, ZeroCopy};

/// Smallest slot covering the header and payload.
fn slot(len: usize) -> Result<usize> {
    len.checked_add(HEADER_BYTES)
        .and_then(|n| n.checked_next_multiple_of(FRAME_SIZE))
        .ok_or_else(|| "slot length overflow".into())
}

/// Separate storage preparation and verification from the measured exchange.
fn main() -> Result {
    let config = Config::from_env()?;
    if config.size() != 2 {
        return Err("slot latency requires two ranks".into());
    }
    let rank = config.rank();
    let [req, reply] = channel::sizes("JACCL_PAYLOADS")?.unwrap_or([8192, 32768]);
    let sizes = [reply, req];
    let (opts, slots) = channel::options(rank, sizes[rank], [slot(reply)?, slot(req)?], 8)?;
    let mut backend =
        provider::provider()?.with_mapped_staging(std::env::var_os("JACCL_STAGE_DMA").is_some());
    let channel = Channel::connect_zero_copy(&mut backend, &config, &opts, &ZeroCopy::new())?;
    let payload = sizes[1 - rank];
    let receive = sizes[rank];
    let bytes = slots[1 - rank].max(slot(payload)?);
    let staged = std::env::var_os("JACCL_STAGED").is_some();
    let buf = if staged {
        channel::registered(&channel, payload, 0)?
    } else {
        channel.allocate_region(bytes)?
    };
    let direct = !staged && channel.direct_send(&buf)? && channel.region_bytes(payload).is_some();
    let mut held = Held::Idle(buf);
    let mut leased = 0;
    let [warm, rounds] = channel::sizes("JACCL_TRIALS")?.unwrap_or([32, 512]);

    let mut samples = Vec::with_capacity(rounds);
    for i in 0..warm.checked_add(rounds).ok_or("trial overflow")? {
        let until = Some(Instant::now() + Duration::from_secs(5));
        let mut buf = held.take(&channel)?;
        let tag = u64::try_from(i)?;
        let salt = tag.to_le_bytes()[0];
        let value = if rank == 0 { salt } else { !salt };
        buf[HEADER_BYTES..][..payload].fill(value);
        let start = Instant::now();
        let (lease, sent, posted) = if rank == 0 {
            let (ticket, sent) = if staged {
                let ticket = channel.submit(tag, &buf[HEADER_BYTES..][..payload], until)?;
                (ticket, Held::Idle(buf))
            } else {
                let (ticket, sent) = channel.submit_region(tag, buf, payload, until)?;
                (ticket, Held::Sending(sent))
            };
            let posted = start.elapsed();
            (channel.wait_lease(ticket, until)?, sent, posted)
        } else {
            let lease = channel.serve_lease(until)?;
            let incoming = Instant::now();
            let id = lease.request().ok_or("expected request")?;
            let sent = if staged {
                channel.reply(id, lease.tag(), &buf[HEADER_BYTES..][..payload], until)?;
                Held::Idle(buf)
            } else {
                Held::Sending(channel.reply_region(id, lease.tag(), buf, payload, until)?)
            };
            (lease, sent, incoming.elapsed())
        };
        let elapsed = start.elapsed();
        held = sent;
        if lease.tag() != tag || lease.len() != receive || lease.iter().any(|b| *b != !value) {
            return Err(format!("invalid message on trial {i}").into());
        }
        if i >= warm {
            leased += usize::from(lease.in_slot());
            samples.push((elapsed.as_nanos(), posted.as_nanos()));
        }
    }
    drop(held.take(&channel)?);
    channel.close(Some(Instant::now() + Duration::from_secs(5)))?;
    println!(
        "rank={rank} slots={slots:?} staged={staged} direct_tx={direct} leased={leased}/{rounds}"
    );
    let columns = if rank == 0 {
        "rtt_ns submit_ns"
    } else {
        "wait_and_reply_ns reply_ns"
    };
    println!("# {columns}");
    for (elapsed, post) in samples {
        println!("{elapsed} {post}");
    }
    Ok(())
}
