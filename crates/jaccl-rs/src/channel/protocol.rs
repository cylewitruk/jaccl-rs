//! The channel's wire format: segment headers and the setup hello.

use crate::error::{Error, Result};
use crate::wire::FRAME_SIZE;
pub use crate::wire::MAX_POSTED_FRAMES;

/// The channel protocol version, exchanged at setup.
pub const PROTOCOL_VERSION: u16 = 2;
/// Bytes of the header at the start of every slot.
pub const HEADER_BYTES: usize = 64;
/// Bytes of the hello each rank announces at setup.
pub const HELLO_BYTES: usize = 24;
/// Hello flag: this rank accepts a segment shorter than its slot, as long
/// as it spans the slot's frames ([`sent_len`]). Older peers with neither
/// short-send flag receive full slots.
pub const SHORT_SEGMENTS: u8 = 1;
/// Accept short sends padded to at least 13 bytes in the final frame.
/// Advertise this instead of `SHORT_SEGMENTS` so older senders use full slots.
pub const PAD_FINAL_FRAME: u8 = 2;

/// Negotiated layout for in-place sends.
#[derive(Clone, Copy, Debug)]
pub enum Padding {
    /// Send the complete slot.
    Full,
    /// Span every posted frame.
    Short,
    /// Avoid the tiny final transfers lost by the Linux UC receiver.
    Padded,
}

const MAGIC: [u8; 4] = *b"JRCH";

/// The largest message: its length travels as a `u32`.
pub fn max_message() -> usize {
    usize::try_from(u32::MAX).unwrap_or(usize::MAX)
}

/// The number of segments a `len`-byte message takes in slots carrying
/// `payload` bytes each: at least one, so an empty message is sent too.
pub fn segments(len: usize, payload: usize) -> usize {
    len.div_ceil(payload).max(1)
}

/// The bytes a segment carrying `payload` bytes is sent as into a
/// `slot`-byte receive (whole frames), shorter than the slot: its header
/// and payload, padded to span the slot's frames, since Thunderbolt fails a
/// receive spanning more frames than its send.
pub fn sent_len(payload: usize, slot: usize) -> usize {
    debug_assert!(slot.is_multiple_of(FRAME_SIZE));
    (HEADER_BYTES + payload).max(slot.saturating_sub(FRAME_SIZE) + 1)
}

/// The bytes a `len`-byte message is sent as in place, from registered
/// memory, into the peer's `slot`-byte receive: [`sent_len`] to a peer
/// that takes short segments, else the whole slot. `None` if the message
/// takes more than one slot.
pub fn in_place_len(len: usize, slot: usize, padding: Padding) -> Option<usize> {
    (HEADER_BYTES.checked_add(len)? <= slot).then(|| match padding {
        Padding::Full => slot,
        Padding::Short => sent_len(len, slot),
        Padding::Padded => sent_len(len, slot).max(slot - FRAME_SIZE + 13),
    })
}

/// The payload bytes segment `index` of a `len`-byte message carries.
pub fn segment_len(len: usize, payload: usize, index: usize) -> usize {
    len.saturating_sub(index.saturating_mul(payload))
        .min(payload)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Request = 1,
    Reply = 2,
    OneWay = 3,
}

/// The fixed header at the start of every slot (little-endian).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Header {
    pub kind: Kind,
    /// This segment's payload bytes.
    pub segment_len: usize,
    pub index: usize,
    pub message_id: u64,
    pub reply_to: u64,
    pub tag: u64,
    pub posted_total: u64,
    pub inbox_total: u64,
    /// The whole message's length.
    pub message_len: usize,
}

impl Header {
    pub fn encode(&self, out: &mut [u8]) {
        let word32 = |value: usize| u32::try_from(value).unwrap_or(u32::MAX).to_le_bytes();
        out[..HEADER_BYTES].fill(0);
        out[0..4].copy_from_slice(&MAGIC);
        out[4..6].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        out[6] = self.kind as u8;
        out[8..12].copy_from_slice(&word32(self.segment_len));
        out[12..16].copy_from_slice(&word32(self.index));
        for (at, value) in [
            (16, self.message_id),
            (24, self.reply_to),
            (32, self.tag),
            (40, self.posted_total),
            (48, self.inbox_total),
            (56, u64::try_from(self.message_len).unwrap_or(u64::MAX)),
        ] {
            out[at..at + 8].copy_from_slice(&value.to_le_bytes());
        }
    }

    pub fn decode(slot: &[u8]) -> Result<Self> {
        let protocol = |what: &str| Error::Protocol(format!("channel slot: {what}"));
        if slot.len() < HEADER_BYTES || slot[0..4] != MAGIC {
            return Err(protocol("bad magic"));
        }
        if u16::from_le_bytes([slot[4], slot[5]]) != PROTOCOL_VERSION {
            return Err(protocol("unsupported version"));
        }
        let kind = match slot[6] {
            1 => Kind::Request,
            2 => Kind::Reply,
            3 => Kind::OneWay,
            other => return Err(protocol(&format!("unknown kind {other}"))),
        };
        let word32 = |at: usize| {
            usize::try_from(u32::from_le_bytes(
                slot[at..at + 4].try_into().unwrap_or_default(),
            ))
            .map_err(|_| protocol("bad length"))
        };
        let word = |at: usize| u64::from_le_bytes(slot[at..at + 8].try_into().unwrap_or_default());
        let segment_len = word32(8)?;
        if segment_len > slot.len() - HEADER_BYTES {
            return Err(protocol("length beyond the slot"));
        }
        Ok(Self {
            kind,
            segment_len,
            index: word32(12)?,
            message_id: word(16),
            reply_to: word(24),
            tag: word(32),
            posted_total: word(40),
            inbox_total: word(48),
            message_len: usize::try_from(word(56)).map_err(|_| protocol("bad length"))?,
        })
    }
}

/// What each rank announces at setup.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Hello {
    pub slot_bytes: usize,
    pub max_message: usize,
    pub recv_slots: u64,
    pub inbox: u64,
    /// [`SHORT_SEGMENTS`] or [`PAD_FINAL_FRAME`]. Unknown bits are ignored.
    pub flags: u8,
}

impl Hello {
    pub fn encode(&self) -> [u8; HELLO_BYTES] {
        let word32 = |value: u64| u32::try_from(value).unwrap_or(u32::MAX).to_le_bytes();
        let size = |value: usize| u64::try_from(value).unwrap_or(u64::MAX);
        let mut out = [0; HELLO_BYTES];
        out[0..4].copy_from_slice(&MAGIC);
        out[4..6].copy_from_slice(&PROTOCOL_VERSION.to_le_bytes());
        out[6] = self.flags;
        out[8..12].copy_from_slice(&word32(size(self.slot_bytes)));
        out[12..16].copy_from_slice(&word32(self.recv_slots));
        out[16..20].copy_from_slice(&word32(self.inbox));
        out[20..24].copy_from_slice(&word32(size(self.max_message)));
        out
    }

    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let protocol = |what: &str| Error::Protocol(format!("channel setup: {what}"));
        if bytes[0..4] != MAGIC {
            return Err(protocol("the peer did not open a channel"));
        }
        if u16::from_le_bytes([bytes[4], bytes[5]]) != PROTOCOL_VERSION {
            return Err(protocol("the peer runs another channel protocol version"));
        }
        let word = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap_or_default());
        let slot_bytes = usize::try_from(word(8)).map_err(|_| protocol("bad slot size"))?;
        if !(FRAME_SIZE..=MAX_POSTED_FRAMES * FRAME_SIZE).contains(&slot_bytes)
            || !slot_bytes.is_multiple_of(FRAME_SIZE)
        {
            return Err(protocol("bad slot size"));
        }
        let max_message = usize::try_from(word(20)).map_err(|_| protocol("bad message size"))?;
        let (recv_slots, inbox) = (u64::from(word(12)), u64::from(word(16)));
        if max_message == 0 || recv_slots == 0 || inbox == 0 {
            return Err(protocol("bad sizes"));
        }
        Ok(Self {
            slot_bytes,
            max_message,
            recv_slots,
            inbox,
            flags: bytes[6],
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The two short layouts differ only at the start of the final frame.
    #[test]
    fn registered_lengths_follow_the_receiving_provider() {
        for frames in [1, 2, 33, MAX_POSTED_FRAMES] {
            let slot = frames * FRAME_SIZE;
            let prefix = slot - FRAME_SIZE;
            for tail in 0..=14 {
                let payload = (prefix + tail).saturating_sub(HEADER_BYTES);
                let message = payload + HEADER_BYTES;
                assert_eq!(
                    in_place_len(payload, slot, Padding::Padded),
                    Some(message.max(prefix + 13))
                );
                assert_eq!(
                    in_place_len(payload, slot, Padding::Short),
                    Some(message.max(prefix + 1))
                );
                assert_eq!(in_place_len(payload, slot, Padding::Full), Some(slot));
            }
            assert_eq!(
                in_place_len(slot - HEADER_BYTES, slot, Padding::Padded),
                Some(slot)
            );
            assert_eq!(
                in_place_len(slot - HEADER_BYTES + 1, slot, Padding::Padded),
                None
            );
            assert_eq!(in_place_len(usize::MAX, slot, Padding::Padded), None);
        }
    }

    #[test]
    fn segment_arithmetic() {
        assert_eq!(segments(0, 100), 1);
        assert_eq!(segments(100, 100), 1);
        assert_eq!(segments(101, 100), 2);
        assert_eq!(segment_len(0, 100, 0), 0);
        assert_eq!(segment_len(250, 100, 1), 100);
        assert_eq!(segment_len(250, 100, 2), 50);
        assert_eq!(segment_len(250, 100, 3), 0);
    }

    #[test]
    fn sent_lengths_span_the_slot_s_frames() {
        let frames = |len: usize| len.div_ceil(FRAME_SIZE);
        for slot in [FRAME_SIZE, 3 * FRAME_SIZE, 33 * FRAME_SIZE] {
            for payload in [0, 1, 100, slot - HEADER_BYTES - 1, slot - HEADER_BYTES] {
                let len = sent_len(payload, slot);
                assert_eq!(frames(len), frames(slot), "{payload} into {slot}");
                assert!(len >= HEADER_BYTES + payload);
            }
        }
        assert_eq!(sent_len(8192, 3 * FRAME_SIZE), HEADER_BYTES + 8192);
        assert_eq!(sent_len(64, 3 * FRAME_SIZE), 2 * FRAME_SIZE + 1);
    }

    #[test]
    fn a_hello_slot_must_fit_the_posted_frame_limit() {
        let hello = |frames: usize| Hello {
            slot_bytes: frames * FRAME_SIZE,
            max_message: 1,
            recv_slots: 1,
            inbox: 1,
            flags: SHORT_SEGMENTS,
        };
        assert_eq!(Hello::decode(&hello(1023).encode()).unwrap(), hello(1023));
        std::assert_matches!(
            Hello::decode(&hello(1024).encode()),
            Err(Error::Protocol(_))
        );
    }

    #[test]
    fn headers_round_trip() {
        let header = Header {
            kind: Kind::Reply,
            segment_len: 4000,
            index: 7,
            message_id: 9,
            reply_to: 3,
            tag: u64::MAX,
            posted_total: 11,
            inbox_total: 12,
            message_len: 1 << 30,
        };
        let mut slot = vec![0; FRAME_SIZE];
        header.encode(&mut slot);
        assert_eq!(Header::decode(&slot).unwrap(), header);
    }
}
