//! Verify a configured group or channel over real providers, without benchmarking.
//! Run the same mode on every rank with the standard JACCL environment.

#[path = "support/channel.rs"]
mod channel;
#[path = "support/pattern.rs"]
mod pattern;
#[path = "support/provider.rs"]
mod provider;

#[cfg(target_os = "linux")]
use std::ptr::NonNull;
use std::time::{Duration, Instant};
use std::{env, fs, thread};

use channel::{Held, Result, Slots};
use jaccl_rs::channel::HEADER_BYTES;
use jaccl_rs::{
    Backend, Channel, ChannelOptions, ChannelSet, Config, FailureDomain, Group, RdmaBackend,
    RdmaLink, ReduceOp, SetupContext, SizeClasses, StreamWindow, TcpAllGather, ZeroCopy,
};

use pattern::pattern;
use provider::provider;

const LIMIT: Duration = Duration::from_secs(8);

/// A separate bound for each blocking operation.
fn deadline() -> Instant {
    Instant::now() + LIMIT
}

/// One pre-opened shared cable endpoint, plus ordinary links for other devices.
struct Reserved {
    endpoint: Option<(String, RdmaLink)>,
    backend: RdmaBackend,
}

impl Backend for Reserved {
    type Link = RdmaLink;

    fn open(&mut self, device: &str) -> jaccl_rs::Result<RdmaLink> {
        if let Some((_, link)) = self.endpoint.take_if(|(name, _)| name == device) {
            return Ok(link);
        }
        self.backend.open(device)
    }
}

/// When several ranks share a cable, reserve in the remote rank's opening
/// order before running rendezvous concurrently. Other devices open normally.
fn local_ranks(mode: &str, peer: &str, ranks: impl Iterator<Item = String>) -> Result {
    let devices = Config::parse_devices(&fs::read_to_string(env::var("JACCL_IBV_DEVICES")?)?)?;
    let mut jobs = Vec::new();
    for rank in ranks {
        let rank = rank.parse()?;
        let config = Config::new(rank, devices.clone())?
            .with_coordinator(env::var("JACCL_COORDINATOR")?)
            .with_prefer_ring(env::var_os("JACCL_RING").is_some())
            .with_routing(env::var_os("JACCL_RS_ROUTED").is_some())
            .with_setup_timeout(Some(LIMIT));
        let mut backend = provider()?;
        // On a folded ring, each remote opens its left edge first.
        let first = if peer == "right" {
            (rank + 1) % config.size()
        } else {
            peer.parse()?
        };
        let endpoint = match config.device(rank, first) {
            Some(device) => Some((device.to_owned(), backend.open(device)?)),
            None => None,
        };
        jobs.push((config, Reserved { endpoint, backend }));
    }
    if jobs.is_empty() {
        return Err("supply at least one local rank".into());
    }
    thread::scope(|scope| {
        let handles: Vec<_> = jobs
            .into_iter()
            .map(|(config, mut backend)| {
                scope.spawn(move || {
                    let result = match mode {
                        "channels" => channels(&config, &mut backend),
                        "group" | "smoke" => Group::connect(
                            &mut backend,
                            &config.clone().with_abort_channel(true),
                            SizeClasses::detect(),
                        )
                        .map_err(Into::into)
                        .and_then(|group| collectives(&config, group, mode == "smoke")),
                        _ => Err("local ranks support group, smoke or channels".into()),
                    };
                    result.map_err(|error| format!("rank {}: {error}", config.rank()))?;
                    assert!(backend.endpoint.is_none());
                    println!("PASS {mode} rank {}", config.rank());
                    Ok::<_, String>(())
                })
            })
            .collect();
        for handle in handles {
            handle.join().map_err(|_| "local rank panicked")??;
        }
        Ok(())
    })
}

/// Exercise both staging pipelines and the large multi-wire paths.
fn collectives(config: &Config, mut group: Group, smoke: bool) -> Result {
    let (rank, size) = (config.rank(), config.size());
    assert_eq!(group.rank(), rank);
    assert_eq!(group.size(), size);
    assert_eq!(
        group.is_ring(),
        !config.routed() && (config.prefer_ring() || !config.is_valid_mesh())
    );
    group.set_timeout(Some(LIMIT));
    println!(
        "rank {rank}/{size} connected ring={} routed={} sequenced={}",
        group.is_ring(),
        group.is_routed(),
        group.is_sequenced()
    );
    for len in [
        0, 1, 4088, 4089, 4096, 4097, 8192, 16_384, 32_768, 65_536, 65_537, 524_280, 524_288,
        1_048_593, 16_773_121,
    ] {
        if smoke && len > 65_537 {
            break;
        }
        let mut out = vec![0; len * size];
        group.all_gather(&pattern(rank, len), &mut out)?;
        let mut streamed = vec![0; len * size];
        group.all_gather_memory(&mut pattern(rank, len)[..], &mut streamed[..])?;
        assert!(streamed == out, "streaming gather len={len}");
        for peer in 0..size {
            assert!(
                out[peer * len..][..len] == pattern(peer, len),
                "all-gather {peer}"
            );
        }
        println!("rank {rank} gathered {len}");
    }
    let id = i32::try_from(rank)?;
    let count = i32::try_from(size)?;
    let sum = count * (count - 1) / 2;
    for len in [17, if smoke { 1025 } else { 262_147 }] {
        let data: Vec<_> = (0..len).map(|i| id + i).collect();
        for (op, base, step) in [
            (ReduceOp::Sum, sum, count),
            (ReduceOp::Min, 0, 1),
            (ReduceOp::Max, count - 1, 1),
        ] {
            let expected: Vec<_> = (0..len).map(|i| base + i * step).collect();
            let mut out = vec![0; data.len()];
            group.all_reduce(op, &data, &mut out)?;
            assert_eq!(out, expected);
            let mut in_place = data.clone();
            group.all_reduce_in_place(op, &mut in_place)?;
            assert_eq!(in_place, expected);
        }
        let input: Vec<_> = (0..len * count).map(|i| i + id).collect();
        let mut chunk = vec![0; data.len()];
        group.sum_scatter(&input, &mut chunk)?;
        assert!(
            chunk
                .iter()
                .copied()
                .eq((0..len).map(|i| sum + (id * len + i) * count))
        );
        println!("rank {rank} reduced and scattered {len}");
    }
    let mut floats =
        vec![f32::from(u16::try_from(rank)?) + 0.25; if smoke { 1025 } else { 131_073 }];
    group.all_reduce_in_place(ReduceOp::Sum, &mut floats)?;
    let expected = f32::from(u16::try_from(sum)?) + 0.25 * f32::from(u16::try_from(size)?);
    assert!(floats.iter().all(|v| v.to_bits() == expected.to_bits()));
    // Pass a multi-slot message around the ring of neighbours in both directions.
    for step in [1, size - 1] {
        let send = pattern(rank, if smoke { 8193 } else { 1_048_583 });
        let mut received = vec![0; send.len()];
        let dst = (rank + step) % size;
        let src = (rank + size - step) % size;
        if group.is_routed() {
            for from in 0..size {
                let to = (from + step) % size;
                if rank == from {
                    group.send(&send, to)?;
                } else if rank == to {
                    group.recv(&mut received, from)?;
                    assert!(received == pattern(from, send.len()));
                } else {
                    group.forward(from, to, send.len())?;
                }
            }
            group.barrier()?;
            continue;
        }
        if rank == 0 {
            group.send(&send, dst)?;
        }
        group.recv(&mut received, src)?;
        assert!(received == pattern(src, send.len()));
        if rank != 0 {
            group.send(&send, dst)?;
        }
        group.barrier()?;
    }
    group.close()?;
    Ok(())
}

/// Relay a tagged payload across a line of ranks.
/// Every hop receives and forwards the actual bytes, in both directions.
fn relay(config: &Config) -> Result {
    let (rank, size) = (config.rank(), config.size());
    if size < 2 {
        return Err("a relay needs at least two ranks".into());
    }
    let mut builder = ChannelSet::from_config(config, 1);
    for peer in 0..size {
        if rank.abs_diff(peer) == 1 {
            builder = builder.peer(
                u64::try_from(peer)?,
                ChannelOptions {
                    max_recv_payload: 1_048_583,
                    recv_slot_bytes: Some(36_864),
                    ..ChannelOptions::default()
                },
            );
        }
    }
    let cx = SetupContext::new(Some(deadline()), None);
    let links = builder.connect(&mut provider()?, &cx)?.into_channels();
    for (round, len) in [1, 4033, 8192, 32_768, 131_073, 1_048_583]
        .into_iter()
        .enumerate()
    {
        for src in [0, size - 1] {
            let position = rank.abs_diff(src);
            let seed = round * size + src;
            let tag = u64::try_from(seed)?;
            let mut payload = if rank == src {
                pattern(seed, len)
            } else {
                vec![0; len]
            };
            if position > 0 {
                let from = src.abs_diff(position - 1);
                let got = links[&u64::try_from(from)?].serve(&mut payload, Some(deadline()))?;
                assert_eq!((got.request, got.tag, got.len), (None, tag, len));
                assert!(payload == pattern(seed, len));
            }
            if position + 1 < size {
                let to = src.abs_diff(position + 1);
                links[&u64::try_from(to)?].send(tag, &payload, Some(deadline()))?;
            }
        }
    }
    for link in links.into_values() {
        link.close(Some(deadline()))?;
    }
    Ok(())
}

/// Verify an all-peer channel set, including simultaneous messages to every peer.
fn channels(config: &Config, backend: &mut impl Backend<Link = RdmaLink>) -> Result {
    let cx = SetupContext::new(Some(deadline()), None);
    let domain = FailureDomain::new();
    let mut builder = ChannelSet::from_config(config, 1).failure_domain(&domain);
    for peer in 0..config.size() {
        if peer != config.rank() {
            builder = builder.peer(
                u64::try_from(peer)?,
                ChannelOptions {
                    max_recv_payload: 131_073,
                    recv_slot_bytes: Some(8192),
                    ..ChannelOptions::default()
                },
            );
        }
    }
    if config.routed() {
        let set = builder.with_leases(true).connect_routed(backend, &cx)?;
        let peers = set
            .peers()
            .map(|peer| (peer, set.channel(peer).expect("configured peer")))
            .collect::<Vec<_>>();
        check_channels(config, &peers)?;
        set.close(Some(deadline()))?;
        return Ok(());
    }

    let channels = builder.connect(backend, &cx)?.into_channels();
    let peers = channels
        .iter()
        .map(|(&peer, ch)| (peer, ch))
        .collect::<Vec<_>>();
    check_channels(config, &peers)?;
    domain.check()?;
    for channel in channels.into_values() {
        channel.close(Some(deadline()))?;
    }
    Ok(())
}

/// Exchange multi-slot messages, then issue simultaneous requests to all ranks.
fn check_channels<L: jaccl_rs::Link>(config: &Config, channels: &[(u64, &Channel<L>)]) -> Result {
    assert_eq!(channels.len(), config.size() - 1);
    let tag = u64::try_from(config.rank())?;
    for &(_, channel) in channels {
        channel.send(tag, &pattern(config.rank(), 131_073), Some(deadline()))?;
    }
    for &(peer, channel) in channels {
        let mut output = vec![0; 131_073];
        let got = channel.serve(&mut output, Some(deadline()))?;
        assert_eq!((got.len, got.tag, got.request), (output.len(), peer, None));
        assert!(output == pattern(usize::try_from(peer)?, output.len()));
    }
    let mut tickets = Vec::new();
    for &(peer, channel) in channels {
        tickets.push((
            peer,
            channel,
            channel.submit(tag, &pattern(config.rank(), 8192), Some(deadline()))?,
        ));
    }
    let mut scratch = vec![0; 8192];
    for &(peer, channel) in channels.iter().rev() {
        let request = channel.serve(&mut scratch, Some(deadline()))?;
        assert_eq!((request.tag, request.len), (peer, 8192));
        assert_eq!(scratch, pattern(usize::try_from(peer)?, 8192));
        channel.reply(
            request.request.ok_or("missing request")?,
            tag,
            &scratch,
            Some(deadline()),
        )?;
    }
    for (peer, channel, ticket) in tickets {
        let reply = channel.wait(ticket, &mut scratch, Some(deadline()))?;
        assert_eq!((reply.tag, reply.len), (peer, 8192));
        assert_eq!(scratch, pattern(config.rank(), 8192));
    }
    Ok(())
}

/// Exercise registered storage with the smallest final frames and reassembly.
fn regions(config: &Config) -> Result {
    let rank = config.rank();
    let (options, slots) = channel::options(rank, 32_769, [8192; 2], 8)?;
    let bytes = options.recv_slots * slots[rank];
    let mut backend = Reserved {
        backend: provider()?,
        endpoint: None,
    };
    let allocated = || -> Result<_> {
        let (ptr, owner) = channel::allocate(bytes)?;
        // SAFETY: the aligned allocation is exclusively owned by this arena.
        Ok((ptr, unsafe {
            ZeroCopy::new().recv_arena(ptr, bytes, owner)
        }))
    };
    #[cfg(target_os = "linux")]
    let (ptr, mode) = if env::var_os("JACCL_MAP_RECV").is_some() {
        let device = config.device(rank, 1 - rank).ok_or("missing device")?;
        let link = backend.open(device)?;
        let mut buf = link.map_recv(bytes)?;
        backend.endpoint = Some((device.to_owned(), link));
        (
            NonNull::from(&mut buf[..]).cast(),
            ZeroCopy::new().recv_buffer(buf),
        )
    } else {
        allocated()?
    };
    #[cfg(not(target_os = "linux"))]
    let (ptr, mode) = allocated()?;
    let mut arena = Slots::new(ptr, slots[rank], bytes);
    let channel = Channel::connect_zero_copy(&mut backend, config, &options, &mode)?;
    let mut held = Held::Idle({
        #[cfg(target_os = "linux")]
        if env::var_os("JACCL_MAP_SEND").is_some() {
            channel.map_send(
                channel
                    .region_bytes(32_769)
                    .unwrap_or(HEADER_BYTES + 32_769),
            )?
        } else {
            channel::registered(&channel, 32_769, 0)?
        }
        #[cfg(not(target_os = "linux"))]
        channel::registered(&channel, 32_769, 0)?
    });
    // Keep a direct slot leased while its peers return and recycle credits.
    let mut retained = None;
    for len in [0, 1, 4032, 4033, 4044, 4045, 8128, 8129, 32_769] {
        let mut buf = held.take(&channel)?;
        channel.fill_region(&mut buf, &mut pattern(rank, len)[..])?;
        let tag = u64::try_from(len)?;
        let (lease, sent) = if rank == 0 {
            let (ticket, sent) = channel.submit_region(tag, buf, len, Some(deadline()))?;
            (channel.wait_lease(ticket, Some(deadline()))?, sent)
        } else {
            let lease = channel.serve_lease(Some(deadline()))?;
            let sent = channel.reply_region(
                lease.request().ok_or("expected request")?,
                tag,
                buf,
                len,
                Some(deadline()),
            )?;
            (lease, sent)
        };
        assert_eq!(lease.tag(), tag);
        let mut copied = vec![0; len];
        lease.copy_to(&mut copied[..], 0)?;
        assert!(copied == pattern(1 - rank, len));
        assert_eq!(
            arena.observe(&lease)?.is_some(),
            len + HEADER_BYTES <= slots[rank]
        );
        if len == 1 && lease.in_slot() && options.recv_slots > 2 {
            retained = Some(lease);
        }
        held = Held::Sending(sent);
    }
    if let Some(lease) = retained {
        assert_eq!(lease[..], pattern(1 - rank, 1));
    }
    drop(held.take(&channel)?);
    println!(
        "rank {rank} verified {} direct leases and {} reassemblies",
        arena.direct, arena.staged
    );
    channel.flush(Some(deadline()))?;
    channel.close(Some(deadline()))?;
    Ok(())
}

fn main() -> Result {
    let config = Config::from_env()?.with_setup_timeout(Some(LIMIT));
    let mode = env::args().nth(1).unwrap_or_else(|| "group".into());
    let mut args = env::args().skip(2);
    if let Some(peer) = args.next() {
        return local_ranks(&mode, &peer, args);
    }
    let rank = config.rank();
    match mode.as_str() {
        "window" => {
            let config = config
                .with_prefer_ring(true)
                .with_stream_window(StreamWindow::Extended)
                .with_abort_channel(true);
            let mut group = Group::connect(&mut provider()?, &config, SizeClasses::detect())?;
            if !group.has_extended_stream_window() {
                return Err(
                    "window requires two sequenced ring ranks with all size classes".into(),
                );
            }
            group.set_timeout(Some(LIMIT));
            println!("rank {} negotiated extended streaming", config.rank());
            for len in [
                65_536, 65_537, 524_288, 1_048_560, 1_048_561, 1_048_576, 2_097_120, 2_097_121,
                2_097_152, 4_194_304, 8_388_609, 65_537,
            ] {
                let input = pattern(config.rank(), len);
                let mut out = vec![0; len * 2];
                if matches!(len, 2_097_120 | 4_194_304) {
                    group.barrier()?;
                    if rank == 1 {
                        thread::sleep(Duration::from_millis(10));
                    }
                }
                group.all_gather_memory(&mut &input[..], &mut out[..])?;
                for (rank, part) in out.chunks_exact(len).enumerate() {
                    assert!(part == pattern(rank, len), "window gather {rank} len={len}");
                }
            }
            group.close()?;
        }
        "group" | "smoke" | "custom" => {
            let group = if mode == "custom" {
                let tcp = TcpAllGather::connect_until(
                    config.rank(),
                    config.size(),
                    config.coordinator().ok_or("missing coordinator")?,
                    Some(deadline()),
                )?;
                jaccl_rs::init_with(&config, tcp)?
            } else {
                Group::connect(
                    &mut provider()?,
                    &config.clone().with_abort_channel(true),
                    SizeClasses::detect(),
                )?
            };
            collectives(&config, group, mode == "smoke")?;
        }
        "channels" => channels(
            &config,
            &mut provider()?.with_mapped_staging(env::var_os("JACCL_STAGE_DMA").is_some()),
        )?,
        "relay" => relay(&config)?,
        "regions" => regions(&config)?,
        _ => return Err("select group, window, smoke, custom, channels, relay or regions".into()),
    }
    println!("PASS {mode} rank {rank}");
    Ok(())
}
