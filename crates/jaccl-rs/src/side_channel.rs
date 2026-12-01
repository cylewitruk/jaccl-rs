//! The side channel ranks use to exchange queue pair addresses during
//! setup, and JACCL's TCP implementation of it.

use std::io::{self, Read as _, Write as _};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener, TcpStream, ToSocketAddrs as _};
use std::thread;
use std::time::Duration;

use crate::error::{Error, Result};
use crate::wire::Destination;

/// An all-gather across ranks: rank `r`'s `src` lands at
/// `dst[r * src.len()..]` on every rank. Every rank passes the same length.
///
/// JACCL's `AllGatherFn`. Implemented for closures, and by [`TcpAllGather`].
pub trait AllGather: Send {
    /// Gathers `src` from every rank into `dst`, which holds
    /// `size * src.len()` bytes.
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()>;
}

impl<F: FnMut(&[u8], &mut [u8]) -> io::Result<()> + Send> AllGather for F {
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()> {
        self(src, dst)
    }
}

/// JACCL's TCP all-gather (`TCPAllGather`): rank 0 listens at the
/// coordinator address, every other rank connects and sends its rank as a
/// little-endian `i32`. Rank 0 then collects each rank's bytes in rank
/// order and sends the concatenation back to all.
#[derive(Debug)]
pub struct TcpAllGather {
    rank: usize,
    /// Rank 0: one stream per rank `1..size`, in order. Others: rank 0.
    streams: Vec<TcpStream>,
}

/// Connection attempts before giving up, as in JACCL.
const CONNECT_ATTEMPTS: u32 = 4;
/// First delay between attempts; doubled after each.
const CONNECT_WAIT: Duration = Duration::from_millis(1000);

impl TcpAllGather {
    /// Connects rank `rank` of `size` through the coordinator at
    /// `coordinator` (`ip:port`), which rank 0 listens on.
    pub fn connect(rank: usize, size: usize, coordinator: &str) -> Result<Self> {
        let addr = parse_address(coordinator)?;
        if rank == 0 {
            return Self::serve(&TcpListener::bind(addr)?, size);
        }
        let mut wait = CONNECT_WAIT;
        let mut attempt = 0;
        let mut stream = loop {
            match TcpStream::connect(addr) {
                Ok(stream) => break stream,
                Err(error) if attempt + 1 >= CONNECT_ATTEMPTS => return Err(error.into()),
                Err(_) => {
                    thread::sleep(wait);
                    wait *= 2;
                    attempt += 1;
                }
            }
        };
        stream.set_nodelay(true)?;
        stream.write_all(&rank_bytes(rank)?)?;
        Ok(Self {
            rank,
            streams: vec![stream],
        })
    }

    /// Rank 0: accepts the other `size - 1` ranks on `listener`.
    pub fn serve(listener: &TcpListener, size: usize) -> Result<Self> {
        let mut slots: Vec<Option<TcpStream>> = (1..size).map(|_| None).collect();
        for _ in 1..size {
            let (mut stream, _) = listener.accept()?;
            stream.set_nodelay(true)?;
            let mut rank = [0; 4];
            stream.read_exact(&mut rank)?;
            let rank = i32::from_le_bytes(rank);
            let slot = usize::try_from(rank)
                .ok()
                .and_then(|rank| slots.get_mut(rank.checked_sub(1)?))
                .filter(|slot| slot.is_none())
                .ok_or_else(|| Error::Protocol(format!("unexpected or repeated rank {rank}")))?;
            *slot = Some(stream);
        }
        Ok(Self {
            rank: 0,
            streams: slots.into_iter().flatten().collect(),
        })
    }
}

impl AllGather for TcpAllGather {
    fn all_gather(&mut self, src: &[u8], dst: &mut [u8]) -> io::Result<()> {
        let n = src.len();
        if self.rank == 0 {
            dst[..n].copy_from_slice(src);
            for (stream, chunk) in self
                .streams
                .iter_mut()
                .zip(dst[n..].chunks_exact_mut(n.max(1)))
            {
                stream.read_exact(&mut chunk[..n])?;
            }
            for stream in &mut self.streams {
                stream.write_all(dst)?;
            }
        } else {
            let stream = &mut self.streams[0];
            stream.write_all(src)?;
            stream.read_exact(dst)?;
        }
        Ok(())
    }
}

fn rank_bytes(rank: usize) -> Result<[u8; 4]> {
    i32::try_from(rank)
        .map(i32::to_le_bytes)
        .map_err(|_| Error::InvalidArgument(format!("rank {rank} out of range")))
}

/// Parses `ip:port` (split at the first colon, as JACCL does) to an IPv4
/// socket address.
fn parse_address(ip_port: &str) -> Result<SocketAddr> {
    let invalid = || Error::Config(format!("can't parse address {ip_port}"));
    let (ip, port) = ip_port.split_once(':').ok_or_else(invalid)?;
    let port: u16 = port.parse().map_err(|_| invalid())?;
    if let Ok(ip) = ip.parse::<Ipv4Addr>() {
        return Ok(SocketAddrV4::new(ip, port).into());
    }
    (ip, port)
        .to_socket_addrs()
        .map_err(|_| invalid())?
        .find(SocketAddr::is_ipv4)
        .ok_or_else(invalid)
}

/// Typed collectives over an [`AllGather`], encoded as JACCL's
/// `SideChannel` does.
pub struct SideChannel {
    size: usize,
    inner: Box<dyn AllGather>,
}

impl SideChannel {
    /// Wraps `all_gather` for a group of `size` ranks.
    pub fn new(size: usize, all_gather: impl AllGather + 'static) -> Self {
        Self {
            size,
            inner: Box::new(all_gather),
        }
    }

    /// Gathers one `i32` per rank.
    pub fn all_gather_i32(&mut self, value: i32) -> Result<Vec<i32>> {
        let mut out = vec![0; 4 * self.size];
        self.inner.all_gather(&value.to_le_bytes(), &mut out)?;
        Ok(out
            .as_chunks::<4>()
            .0
            .iter()
            .copied()
            .map(i32::from_le_bytes)
            .collect())
    }

    /// Gathers a list of destinations per rank: first every list's length,
    /// then the lists, each padded with zeros to the longest. Every rank
    /// derives its list from the same configuration, so a length other than
    /// `local`'s is a protocol error, reported before anything is allocated.
    pub fn all_gather_destinations(
        &mut self,
        local: &[Destination],
    ) -> Result<Vec<Vec<Destination>>> {
        let len = i32::try_from(local.len())
            .map_err(|_| Error::InvalidArgument("too many destinations".into()))?;
        let lengths = self
            .all_gather_i32(len)?
            .into_iter()
            .map(|len| {
                usize::try_from(len).map_err(|_| Error::Protocol(format!("negative length {len}")))
            })
            .collect::<Result<Vec<_>>>()?;
        if let Some((rank, len)) = lengths
            .iter()
            .enumerate()
            .find(|&(_, &len)| len != local.len())
        {
            return Err(Error::Protocol(format!(
                "rank {rank} sent {len} destinations, expected {}",
                local.len()
            )));
        }
        let stride = local.len() * Destination::SIZE;
        let mut src = vec![0; stride];
        for (chunk, dst) in src
            .as_chunks_mut::<{ Destination::SIZE }>()
            .0
            .iter_mut()
            .zip(local)
        {
            *chunk = dst.encode();
        }
        let mut out = vec![0; stride * self.size];
        self.inner.all_gather(&src, &mut out)?;
        Ok(lengths
            .iter()
            .enumerate()
            .map(|(rank, &len)| {
                out[rank * stride..][..len * Destination::SIZE]
                    .as_chunks::<{ Destination::SIZE }>()
                    .0
                    .iter()
                    .map(Destination::decode)
                    .collect()
            })
            .collect())
    }

    /// Waits for every rank: two all-gathers of a zero `i32`, as JACCL does.
    pub fn barrier(&mut self) -> Result<()> {
        self.all_gather_i32(0)?;
        self.all_gather_i32(0)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use librdma_rs::Gid;

    use super::*;

    /// Runs `f(rank, all_gather)` on `size` threads over a loopback
    /// coordinator.
    fn tcp_ranks<T: Send + 'static>(
        size: usize,
        f: impl Fn(usize, TcpAllGather) -> T + Send + Sync + 'static,
    ) -> Vec<T> {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let f = std::sync::Arc::new(f);
        let mut handles = Vec::new();
        for rank in 1..size {
            let (f, addr) = (f.clone(), addr.clone());
            handles.push(thread::spawn(move || {
                f(rank, TcpAllGather::connect(rank, size, &addr).unwrap())
            }));
        }
        let first = f(0, TcpAllGather::serve(&listener, size).unwrap());
        std::iter::once(first)
            .chain(handles.into_iter().map(|handle| handle.join().unwrap()))
            .collect()
    }

    #[test]
    fn tcp_all_gather_orders_by_rank() {
        let results = tcp_ranks(4, |rank, mut ag| {
            let src = [u8::try_from(rank).unwrap(); 3];
            let mut dst = [0; 12];
            ag.all_gather(&src, &mut dst).unwrap();
            dst
        });
        for dst in results {
            assert_eq!(dst, [0, 0, 0, 1, 1, 1, 2, 2, 2, 3, 3, 3]);
        }
    }

    /// Plays a JACCL rank 1 by hand against our rank 0: the handshake and
    /// one all-gather.
    #[test]
    fn tcp_wire_format() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let peer = thread::spawn(move || {
            let mut stream = TcpStream::connect(addr).unwrap();
            stream.write_all(&1_i32.to_le_bytes()).unwrap();
            stream.write_all(b"BB").unwrap();
            let mut all = [0; 4];
            stream.read_exact(&mut all).unwrap();
            all
        });
        let mut ag = TcpAllGather::serve(&listener, 2).unwrap();
        let mut dst = [0; 4];
        ag.all_gather(b"AA", &mut dst).unwrap();
        assert_eq!(&dst, b"AABB");
        assert_eq!(&peer.join().unwrap(), b"AABB");
    }

    #[test]
    fn addresses_parse() {
        assert_eq!(
            parse_address("10.0.0.1:5000").unwrap(),
            "10.0.0.1:5000".parse().unwrap()
        );
        assert!(parse_address("localhost:1").unwrap().is_ipv4());
        assert!(parse_address("10.0.0.1").is_err());
    }

    fn destinations(rank: usize, count: usize) -> Vec<Destination> {
        (0..count)
            .map(|i| Destination {
                local_id: i32::try_from(rank).unwrap(),
                queue_pair_number: i32::try_from(i).unwrap(),
                packet_sequence_number: 7,
                gid: Gid::from_bytes([u8::try_from(rank).unwrap(); 16]),
            })
            .collect()
    }

    #[test]
    fn destinations_gather() {
        let results = tcp_ranks(3, |rank, ag| {
            let mut channel = SideChannel::new(3, ag);
            let all = channel
                .all_gather_destinations(&destinations(rank, 2))
                .unwrap();
            channel.barrier().unwrap();
            all
        });
        for all in results {
            for (rank, dsts) in all.iter().enumerate() {
                assert_eq!(*dsts, destinations(rank, 2));
            }
        }
    }

    #[test]
    fn mismatched_destination_counts_fail_on_every_rank() {
        let results = tcp_ranks(3, |rank, ag| {
            SideChannel::new(3, ag).all_gather_destinations(&destinations(rank, rank + 1))
        });
        for result in results {
            std::assert_matches!(result, Err(Error::Protocol(_)));
        }
    }
}
