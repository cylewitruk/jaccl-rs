//! JACCL's wire-level constants and encodings: message sizes, local work
//! request ids and the queue pair address exchanged over the side channel.

use std::sync::OnceLock;

use librdma_rs::{Gid, QpConfig};

/// Bytes per Thunderbolt frame, and the smallest staging buffer.
pub const FRAME_SIZE: usize = 4096;
/// Number of buffer size classes: `FRAME_SIZE << k` for `k` in `0..8`.
pub const BUFFER_SIZES: usize = 8;
/// Pipeline depth: staging buffers per size class, direction and peer.
pub const NUM_BUFFERS: usize = 2;
/// Largest staging buffer (512 KiB), i.e. the largest message JACCL posts.
pub const MAX_BUFFER_SIZE: usize = FRAME_SIZE << (BUFFER_SIZES - 1);
/// Send queue depth.
pub const MAX_SEND_WR: u32 = 32;
/// Receive queue depth.
pub const MAX_RECV_WR: u32 = 32;
/// Maximum number of 4 KiB frames in flight per send or receive queue.
pub const MAX_POSTED_FRAMES: usize = 1023;
/// Completion queue depth of every connection.
pub const CQ_ENTRIES: u32 = MAX_SEND_WR + MAX_RECV_WR;
/// Packet sequence number every JACCL queue pair starts at.
pub const PSN: u32 = 7;
/// Port every JACCL queue pair uses.
pub const PORT: u8 = 1;
/// Local GID index JACCL routes from (link-local on Thunderbolt), whatever
/// GID it advertises.
pub const SGID_INDEX: u8 = 1;
/// Most peers of a mesh.
pub const MESH_MAX_PEERS: usize = 8;
/// Messages from this size on are split across all mesh wires.
pub const MESH_MULTI_WIRE_MIN_BYTES: usize = 512 * 1024;
/// Most connections per ring direction.
pub const RING_MAX_CONNS: usize = 4;

/// JACCL's queue pair parameters: 32 send and receive requests, one
/// scatter/gather entry each.
pub const fn qp_config() -> QpConfig {
    QpConfig {
        max_send_wr: MAX_SEND_WR,
        max_recv_wr: MAX_RECV_WR,
        max_send_sge: 1,
        max_recv_sge: 1,
    }
}

/// How messages map to staging buffer sizes.
///
/// JACCL uses the larger size classes only on macOS 26.3 and later
/// (`__builtin_available`), so peers on older systems frame every message
/// in 4 KiB buffers. Both ends must agree, or receives fail.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum SizeClasses {
    /// Buffers of 4 KiB up to 512 KiB (macOS 26.3+).
    Enabled,
    /// 4 KiB buffers only (before macOS 26.3).
    FrameOnly,
}

impl SizeClasses {
    /// What JACCL picks on this host: [`Enabled`](Self::Enabled) from macOS
    /// 26.3 on and on the Linux UC service.
    pub fn detect() -> Self {
        static DETECTED: OnceLock<SizeClasses> = OnceLock::new();
        *DETECTED.get_or_init(|| {
            if cfg!(target_os = "linux") || os_version().is_some_and(|version| version >= (26, 3)) {
                Self::Enabled
            } else {
                Self::FrameOnly
            }
        })
    }

    /// The size class index and buffer size in bytes for a message of
    /// `msg` bytes (`buffer_size_from_message`): the largest class not
    /// exceeding the message, at least one frame.
    pub fn buffer_for(self, msg: usize) -> (usize, usize) {
        if self == Self::Enabled {
            for k in (1..BUFFER_SIZES).rev() {
                if msg >= FRAME_SIZE << k {
                    return (k, FRAME_SIZE << k);
                }
            }
        }
        (0, FRAME_SIZE)
    }
}

/// The running macOS version as `(major, minor)`.
#[cfg(target_os = "macos")]
fn os_version() -> Option<(u32, u32)> {
    let mut buf = [0_u8; 32];
    let mut len = buf.len();
    // SAFETY: the name is NUL-terminated; `buf` is writable for `len` bytes.
    let ret = unsafe {
        libc::sysctlbyname(
            c"kern.osproductversion".as_ptr(),
            buf.as_mut_ptr().cast(),
            &raw mut len,
            core::ptr::null_mut(),
            0,
        )
    };
    if ret != 0 {
        return None;
    }
    let version = core::str::from_utf8(buf.get(..len)?).ok()?;
    parse_version(version.trim_end_matches('\0'))
}

/// No macOS version is available on other providers.
#[cfg(not(target_os = "macos"))]
fn os_version() -> Option<(u32, u32)> {
    None
}

#[cfg_attr(
    not(any(target_os = "macos", test)),
    allow(dead_code, reason = "macOS only")
)]
fn parse_version(version: &str) -> Option<(u32, u32)> {
    let mut parts = version.split('.');
    let major = parts.next()?.parse().ok()?;
    let minor = parts.next().map_or(Some(0), |minor| minor.parse().ok())?;
    Some((major, minor))
}

/// Kind of a work request, as encoded in its id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum WorkKind {
    /// A send (`SEND_WR`).
    Send,
    /// A receive (`RECV_WR`).
    Recv,
}

/// JACCL's local work request id: `kind << 16 | buffer << 8 | peer`, where
/// `peer` is a rank (mesh) or a direction (ring). Never sent on the wire.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct WorkId {
    /// Send or receive.
    pub kind: WorkKind,
    /// Pipeline buffer.
    pub buff: usize,
    /// Peer rank or ring direction.
    pub peer: usize,
}

const SEND_WR: u32 = 1;
const RECV_WR: u32 = 2;

impl WorkId {
    /// A send of `buff` to `peer`.
    pub const fn send(buff: usize, peer: usize) -> Self {
        Self {
            kind: WorkKind::Send,
            buff,
            peer,
        }
    }

    /// A receive into `buff` from `peer`.
    pub const fn recv(buff: usize, peer: usize) -> Self {
        Self {
            kind: WorkKind::Recv,
            buff,
            peer,
        }
    }

    /// The encoded ID keeps the low byte of each index. Routed groups
    /// select the sequence counter before encoding and identify completed
    /// slots independently of the peer byte.
    #[allow(
        clippy::cast_possible_truncation,
        reason = "mesh and ring indices fit, routed completions ignore the peer byte"
    )]
    pub const fn encode(self) -> u32 {
        let kind = match self.kind {
            WorkKind::Send => SEND_WR,
            WorkKind::Recv => RECV_WR,
        };
        kind << 16 | (self.buff as u32 & 0xff) << 8 | (self.peer as u32 & 0xff)
    }

    /// Decodes an id made by [`encode`](Self::encode).
    pub const fn decode(id: u32) -> Option<Self> {
        let kind = match id >> 16 {
            SEND_WR => WorkKind::Send,
            RECV_WR => WorkKind::Recv,
            _ => return None,
        };
        Some(Self {
            kind,
            buff: ((id >> 8) & 0xff) as usize,
            peer: (id & 0xff) as usize,
        })
    }
}

/// A queue pair's address (`jaccl::Destination`), exchanged over the side
/// channel.
///
/// On the wire it is the C struct's in-memory layout on Apple silicon:
/// three little-endian `int`s (LID, QP number, PSN), 4 padding bytes (the
/// GID union is 8-byte aligned), then the 16-byte GID. 32 bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Destination {
    /// LID, or -1 for "no connection" (a mesh rank's own slot).
    pub local_id: i32,
    /// Queue pair number.
    pub queue_pair_number: i32,
    /// First packet sequence number.
    pub packet_sequence_number: i32,
    /// GID (IPv4-mapped on Thunderbolt).
    pub gid: Gid,
}

impl Destination {
    /// Encoded size in bytes.
    pub const SIZE: usize = 32;

    /// The placeholder JACCL sends for a slot without a connection. JACCL
    /// leaves its other fields uninitialised; they are zero here.
    pub const NONE: Self = Self {
        local_id: -1,
        queue_pair_number: 0,
        packet_sequence_number: 0,
        gid: Gid::from_bytes([0; 16]),
    };

    /// Encodes to the wire layout.
    pub fn encode(&self) -> [u8; Self::SIZE] {
        let mut out = [0; Self::SIZE];
        out[0..4].copy_from_slice(&self.local_id.to_le_bytes());
        out[4..8].copy_from_slice(&self.queue_pair_number.to_le_bytes());
        out[8..12].copy_from_slice(&self.packet_sequence_number.to_le_bytes());
        out[16..32].copy_from_slice(self.gid.as_bytes());
        out
    }

    /// Decodes the wire layout; padding is ignored.
    pub fn decode(bytes: &[u8; Self::SIZE]) -> Self {
        let int = |at: usize| {
            i32::from_le_bytes([bytes[at], bytes[at + 1], bytes[at + 2], bytes[at + 3]])
        };
        let mut gid = [0; 16];
        gid.copy_from_slice(&bytes[16..32]);
        Self {
            local_id: int(0),
            queue_pair_number: int(4),
            packet_sequence_number: int(8),
            gid: Gid::from_bytes(gid),
        }
    }

    /// Whether JACCL routes to this destination with a global route header:
    /// when the GID's interface id (its last 8 bytes) is non-zero.
    pub fn is_global(&self) -> bool {
        self.gid.as_bytes()[8..].iter().any(|&byte| byte != 0)
    }
}

#[cfg(test)]
mod tests {
    use proptest::prelude::*;

    use super::*;

    #[test]
    fn size_classes_match_jaccl() {
        let on = SizeClasses::Enabled;
        assert_eq!(on.buffer_for(0), (0, 4096));
        assert_eq!(on.buffer_for(8191), (0, 4096));
        assert_eq!(on.buffer_for(8192), (1, 8192));
        assert_eq!(on.buffer_for(512 * 1024 - 1), (6, 256 * 1024));
        assert_eq!(on.buffer_for(512 * 1024), (7, 512 * 1024));
        assert_eq!(on.buffer_for(64 << 20), (7, MAX_BUFFER_SIZE));
        assert_eq!(SizeClasses::FrameOnly.buffer_for(64 << 20), (0, 4096));
    }

    #[test]
    fn versions_parse() {
        assert_eq!(parse_version("26.3"), Some((26, 3)));
        assert_eq!(parse_version("27.2.1"), Some((27, 2)));
        assert_eq!(parse_version("27"), Some((27, 0)));
        assert_eq!(parse_version("x"), None);
        assert_eq!(os_version().is_some(), cfg!(target_os = "macos"));
    }

    #[test]
    fn destination_layout_matches_c_struct() {
        let mut gid = [0_u8; 16];
        gid[10] = 0xff;
        gid[11] = 0xff;
        gid[12..].copy_from_slice(&[172, 31, 251, 1]);
        let dst = Destination {
            local_id: 1,
            queue_pair_number: 0x0102_0304,
            packet_sequence_number: 7,
            gid: Gid::from_bytes(gid),
        };
        let bytes = dst.encode();
        assert_eq!(&bytes[..12], &[1, 0, 0, 0, 4, 3, 2, 1, 7, 0, 0, 0]);
        assert_eq!(&bytes[12..16], &[0; 4]);
        assert_eq!(&bytes[16..], &gid);
        assert!(dst.is_global());
        assert!(!Destination::NONE.is_global());
        assert_eq!(Destination::NONE.encode()[..4], (-1_i32).to_le_bytes());
    }

    proptest! {
        #[test]
        fn work_ids_round_trip(send: bool, buff in 0_usize..256, peer in 0_usize..256) {
            let id = if send { WorkId::send(buff, peer) } else { WorkId::recv(buff, peer) };
            let encoded = id.encode();
            prop_assert_eq!(encoded >> 16, if send { 1 } else { 2 });
            prop_assert_eq!(WorkId::decode(encoded), Some(id));
        }

        #[test]
        fn destinations_round_trip(lid: i32, qpn: i32, psn: i32, gid: [u8; 16], pad: [u8; 4]) {
            let dst = Destination {
                local_id: lid,
                queue_pair_number: qpn,
                packet_sequence_number: psn,
                gid: Gid::from_bytes(gid),
            };
            let mut bytes = dst.encode();
            bytes[12..16].copy_from_slice(&pad);
            prop_assert_eq!(Destination::decode(&bytes), dst);
        }

        #[test]
        fn buffers_never_exceed_the_message_beyond_one_frame(msg in 0_usize..(64 << 20)) {
            let (k, size) = SizeClasses::Enabled.buffer_for(msg);
            prop_assert_eq!(size, FRAME_SIZE << k);
            prop_assert!(size <= msg.max(FRAME_SIZE));
            prop_assert!(k == BUFFER_SIZES - 1 || msg < size * 2);
        }
    }
}
