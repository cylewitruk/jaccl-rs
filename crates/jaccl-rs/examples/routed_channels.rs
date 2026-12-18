//! Compare the same asynchronous request/reply workload on direct and routed
//! channels. Set `JACCL_RS_ROUTED` for a line ordered from rank zero to the last
//! rank. Intermediate applications enter collective close immediately.

#[path = "support/pattern.rs"]
mod pattern;
#[path = "support/provider.rs"]
mod provider;
#[path = "support/stats.rs"]
mod stats;

use std::env;
use std::time::{Duration, Instant};

use jaccl_rs::{Channel, ChannelOptions, ChannelSet, Config, Link, SetupContext, ZeroCopy};
#[cfg(target_os = "linux")]
use jaccl_rs::{Error, affinity};

/// Bound both endpoint work and the time a relay spends waiting for it.
const LIMIT: Duration = Duration::from_secs(30);

/// The clients and servers run exactly the same payload sizes and windows.
fn exchange<L: Link>(
    channel: &Channel<L>,
    rank: usize,
    len: usize,
) -> Result<(), Box<dyn std::error::Error>> {
    let deadline = Some(Instant::now() + LIMIT);
    let mut payload = pattern::pattern(0, len);
    for window in [1, 8] {
        let mut tickets = Vec::with_capacity(window);
        let mut samples = Vec::with_capacity(64);
        let mut total = Duration::ZERO;
        for batch in 0..72_u64 {
            let first = batch * u64::try_from(window)?;
            if rank != 0 {
                for _ in 0..window {
                    let request = channel.serve_lease(deadline)?;
                    channel.reply(
                        request.request().ok_or("expected a request")?,
                        request.tag(),
                        &request,
                        deadline,
                    )?;
                }
                continue;
            }

            payload[0] = batch.to_le_bytes()[0];
            let start = Instant::now();
            for index in 0..window {
                let tag = first + u64::try_from(index)?;
                tickets.push((tag, channel.submit(tag, &payload, deadline)?));
            }
            for (tag, ticket) in tickets.drain(..) {
                let reply = channel.wait_lease(ticket, deadline)?;
                assert_eq!((reply.tag(), reply.len(), reply[0]), (tag, len, payload[0]));
                if batch < 8 {
                    assert_eq!(&*reply, payload);
                }
            }
            if batch >= 8 {
                let elapsed = start.elapsed();
                samples.push(elapsed.as_secs_f64() * 1e6);
                total += elapsed;
            }
        }
        if rank == 0 {
            let median = stats::median(&mut samples);
            let bytes = f64::from(u32::try_from(len)?)
                * f64::from(u32::try_from(window)?)
                * 2.0
                * f64::from(u32::try_from(samples.len())?);
            println!(
                "batch bytes={len} window={window} p50_us={median:.2} p95_us={:.2} payload_GBps={:.3}",
                samples[(samples.len() * 95).div_ceil(100) - 1],
                bytes / total.as_secs_f64() / 1e9
            );
        }
    }
    // A one-way burst exposes credit stalls that replies would hide.
    let start = Instant::now();
    for tag in 0..256_u64 {
        if rank == 0 {
            channel.send(tag, &payload, deadline)?;
        } else {
            let item = channel.serve_lease(deadline)?;
            assert_eq!((item.tag(), item.len(), item.request()), (tag, len, None));
        }
    }
    if rank == 0 {
        let ack = channel.serve_lease(deadline)?;
        assert_eq!((ack.len(), ack.tag()), (0, 256));
        let elapsed = start.elapsed().as_secs_f64();
        let rate = f64::from(u32::try_from(len)?) * 256.0 / elapsed / 1e9;
        println!("stream bytes={len} count=256 payload_GBps={rate:.3}");
    } else {
        channel.send(256, &[], deadline)?;
    }
    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let config = Config::from_env()?.with_setup_timeout(Some(LIMIT));
    let rank = config.rank();
    let last = config.size() - 1;
    let len = env::args()
        .nth(1)
        .map_or(Ok(8192), |s| s.parse::<usize>())?;
    if len == 0 || last == 0 {
        return Err("supply a nonempty payload and at least two ranks".into());
    }
    let options = ChannelOptions {
        max_recv_payload: len,
        inbox: 16,
        recv_slots: 16,
        send_slots: 16,
        max_outstanding: 16,
        ..ChannelOptions::default()
    };
    let mut backend =
        provider::provider()?.with_mapped_staging(env::var_os("JACCL_STAGE_DMA").is_some());
    if config.routed() {
        let mut builder = ChannelSet::from_config(&config, 1).with_leases(true);
        let peer = u64::try_from(last - rank)?;
        if rank == 0 || rank == last {
            builder = builder.peer(peer, options);
        }
        let cx = SetupContext::new(Some(Instant::now() + LIMIT), None);
        #[cfg(target_os = "linux")]
        let set = if let Some(value) = env::var_os("JACCL_ROUTER_CPU") {
            builder.connect_routed_with_init(&mut backend, &cx, move || {
                let cpu = value.to_str().and_then(|s| s.parse().ok()).ok_or_else(|| {
                    Error::Config("expected a logical CPU ID in JACCL_ROUTER_CPU".into())
                })?;
                affinity::pin_current(cpu)
            })?
        } else {
            builder.connect_routed(&mut backend, &cx)?
        };
        #[cfg(not(target_os = "linux"))]
        let set = builder.connect_routed(&mut backend, &cx)?;
        if let Some(channel) = set.channel(peer) {
            exchange(channel, rank, len)?;
        }
        set.close(Some(Instant::now() + LIMIT))?;
    } else {
        let channel =
            Channel::connect_zero_copy(&mut backend, &config, &options, &ZeroCopy::new())?;
        exchange(&channel, rank, len)?;
        channel.close(Some(Instant::now() + LIMIT))?;
    }
    println!("PASS rank {rank}");
    Ok(())
}
