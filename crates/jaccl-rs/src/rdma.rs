//! The real transport: JACCL connections on `librdma-rs`.

use core::num::NonZeroUsize;
use core::ptr::NonNull;

use librdma_rs::{
    AccessFlags, CompletionQueue, Context, DeviceList, FrozenBuf, GlobalRoute, InitAttr,
    ProtectionDomain, QpState, QueuePair, RegisteredBuf, RtrAttr,
};

use crate::error::{Error, Result};
use crate::link::{Backend, Link};
use crate::wire::{
    self, CQ_ENTRIES, Destination, MAX_POSTED_FRAMES, MAX_RECV_WR, MAX_SEND_WR, PORT, PSN,
    SGID_INDEX,
};

/// Opens [`RdmaLink`]s on this host's RDMA devices.
pub struct RdmaBackend {
    devices: DeviceList,
    sgid_index: u8,
}

impl RdmaBackend {
    /// Lists the devices (`librdma.dylib` must load).
    pub fn new() -> Result<Self> {
        Ok(Self {
            devices: DeviceList::new()?,
            sgid_index: SGID_INDEX,
        })
    }

    /// Apple already registers collective buffers and channel receive slots.
    /// This Linux allocation preference has no effect on macOS.
    #[must_use]
    pub fn with_mapped_buffers(self, _enabled: bool) -> Self {
        self
    }

    /// Apple already registers channel staging slots. This Linux allocation
    /// preference has no effect on macOS.
    #[must_use]
    pub fn with_mapped_staging(self, _enabled: bool) -> Self {
        self
    }

    /// Routes from local GID `index` instead of JACCL's fixed index 1
    /// (link-local on Thunderbolt). Not visible to the peer beyond the
    /// packets' source GID.
    #[must_use]
    pub fn with_sgid_index(mut self, index: u8) -> Self {
        self.sgid_index = index;
        self
    }
}

/// A zero queue depth gives no usable information about the grant.
fn frame_grant(depth: u32) -> Option<NonZeroUsize> {
    NonZeroUsize::new(usize::try_from(depth).ok()?.min(MAX_POSTED_FRAMES))
}

impl Backend for RdmaBackend {
    type Link = RdmaLink;

    /// Opens a context on `device` with its own protection domain,
    /// completion queue (64 entries) and UC queue pair (32 send and receive
    /// requests, one scatter/gather entry), as JACCL does.
    fn open(&mut self, device: &str) -> Result<RdmaLink> {
        let found = self.devices.find(device).ok_or_else(|| {
            Error::Config(format!(
                "could not find device {device} ({} available)",
                self.devices.len()
            ))
        })?;
        let ctx = found.open()?;
        let pd = ctx.alloc_pd()?;
        let cq = ctx.create_cq(CQ_ENTRIES)?;
        let qp = pd.create_qp(&cq, &cq, &wire::qp_config())?;
        let frames = qp.capabilities().map_or((None, None), |cap| {
            (frame_grant(cap.max_send_wr), frame_grant(cap.max_recv_wr))
        });
        Ok(RdmaLink {
            ctx,
            pd,
            cq,
            qp,
            sgid_index: self.sgid_index,
            frames,
        })
    }
}

/// A JACCL connection: one context, protection domain, completion queue
/// and UC queue pair.
pub struct RdmaLink {
    ctx: Context,
    pd: ProtectionDomain,
    cq: CompletionQueue,
    qp: QueuePair,
    sgid_index: u8,
    /// Reported frame grants (send, receive), absent for failed queries or zeros.
    frames: (Option<NonZeroUsize>, Option<NonZeroUsize>),
}

impl Link for RdmaLink {
    type Buf = RegisteredBuf;
    type Frozen = FrozenBuf;

    fn alloc(links: &[&Self], len: usize) -> Result<RegisteredBuf> {
        Ok(RegisteredBuf::alloc_in(
            links.iter().map(|link| &link.pd),
            len,
        )?)
    }

    /// Registers with local write access only, as Apple advises (TN3205).
    unsafe fn register<O: Send + 'static>(
        links: &[&Self],
        base: NonNull<u8>,
        len: usize,
        owner: O,
    ) -> Result<RegisteredBuf> {
        // SAFETY: forwarded caller contract; local access only, so no peer
        // reaches the memory.
        Ok(unsafe {
            RegisteredBuf::register_external(
                links.iter().map(|link| &link.pd),
                base,
                len,
                AccessFlags::LOCAL_WRITE,
                owner,
            )
        }?)
    }

    fn split(buf: RegisteredBuf, mid: usize) -> (RegisteredBuf, RegisteredBuf) {
        buf.split_at(mid)
    }

    fn unsplit(
        head: RegisteredBuf,
        tail: RegisteredBuf,
    ) -> Result<RegisteredBuf, (RegisteredBuf, RegisteredBuf)> {
        head.unsplit(tail)
    }

    fn direct_send(&self, buf: &Self::Buf) -> bool {
        self.can_post(buf)
    }

    fn can_post(&self, buf: &RegisteredBuf) -> bool {
        buf.region_for(&self.pd).is_some()
    }

    fn posted_frames(&self) -> (usize, usize) {
        // Without a usable grant assume only the requested queue depth.
        (
            self.frames
                .0
                .map_or(MAX_SEND_WR as usize, NonZeroUsize::get),
            self.frames
                .1
                .map_or(MAX_RECV_WR as usize, NonZeroUsize::get),
        )
    }

    fn assumed_frame_limits(&self) -> (bool, bool) {
        (self.frames.0.is_none(), self.frames.1.is_none())
    }

    fn frozen_bytes(buf: &FrozenBuf) -> &[u8] {
        &buf[..]
    }

    fn freeze(buf: RegisteredBuf) -> FrozenBuf {
        buf.freeze()
    }

    fn try_thaw(frozen: FrozenBuf) -> Result<RegisteredBuf, FrozenBuf> {
        frozen.try_thaw()
    }

    /// The port's LID, the queue pair number, PSN 7 and the first
    /// IPv4-mapped GID.
    fn destination(&self) -> Result<Destination> {
        let lid = self.ctx.query_port(PORT)?.lid;
        let (_, gid) = self
            .ctx
            .query_gids(PORT)?
            .into_iter()
            .find(|(_, gid)| gid.to_ipv4_mapped().is_some())
            .ok_or_else(|| {
                Error::Config(format!(
                    "no IPv4-mapped GID on {}: Thunderbolt RDMA ports only publish one once the interface has an \
                     IPv4 address; assign a link-local one, e.g. `ifconfig <interface> inet 169.254.0.1 netmask \
                     255.255.0.0 alias`",
                    self.ctx.device_name().to_string_lossy()
                ))
            })?;
        let int = |value: u32| {
            i32::try_from(value).map_err(|_| Error::Protocol(format!("{value} exceeds an int")))
        };
        Ok(Destination {
            local_id: i32::from(lid),
            queue_pair_number: int(self.qp.qp_num())?,
            packet_sequence_number: int(PSN)?,
            gid,
        })
    }

    fn init(&mut self) -> Result<()> {
        Ok(self.qp.init(&InitAttr {
            port_num: PORT,
            ..InitAttr::default()
        })?)
    }

    /// RTR with a 1024-byte MTU, routed by GID when the remote has one;
    /// then RTS.
    fn connect(&mut self, remote: &Destination) -> Result<()> {
        let field = |name: &str, value: i32| {
            u32::try_from(value)
                .map_err(|_| Error::Protocol(format!("invalid remote {name} {value}")))
        };
        let mut rtr = RtrAttr::new(
            field("queue pair number", remote.queue_pair_number)?,
            field("packet sequence number", remote.packet_sequence_number)?,
        );
        rtr.port_num = PORT;
        // JACCL truncates the LID to its 16-bit field.
        #[allow(
            clippy::cast_possible_truncation,
            clippy::cast_sign_loss,
            reason = "C conversion to uint16_t"
        )]
        {
            rtr.dlid = remote.local_id as u16;
        }
        if remote.is_global() {
            rtr.global = Some(GlobalRoute {
                dgid: remote.gid,
                sgid_index: self.sgid_index,
                hop_limit: 1,
                flow_label: 0,
                traffic_class: 0,
            });
        }
        self.qp.ready_to_receive(&rtr)?;
        Ok(self.qp.ready_to_send(PSN)?)
    }

    fn check(&self) -> Result<()> {
        match self.qp.state() {
            Ok(QpState::Error | QpState::Sqe) => Err(Error::Transfer(format!(
                "queue pair {} is in an error state",
                self.qp.qp_num()
            ))),
            // JACCL ignores failed queries.
            _ => Ok(()),
        }
    }

    fn post_send(&mut self, buf: &FrozenBuf, tag: u64) -> Result<()> {
        Ok(self.qp.post_send_shared(buf, tag)?)
    }

    /// The tracked queue returns the original buffer with the completion.
    fn post_send_single(&mut self, buf: RegisteredBuf, tag: u64) -> Result<Option<FrozenBuf>> {
        self.qp
            .post_send(buf, tag)
            .map(|()| None)
            .map_err(|error| error.into_parts().0.into())
    }

    fn post_recv(&mut self, buf: RegisteredBuf, tag: u64) -> Result<()> {
        self.qp
            .post_recv(buf, tag)
            .map_err(|error| error.into_parts().0.into())
    }

    /// Fails with the worst failed completion: an error before a flush.
    fn poll(
        &mut self,
        max: usize,
        mut on_completion: impl FnMut(u64, Option<(RegisteredBuf, usize)>),
    ) -> Result<usize> {
        let mut failed: Option<(bool, String)> = None;
        let n = self.cq.poll(max, |completion| {
            let status = completion.status();
            if status.is_success() {
                let (tag, len) = (completion.tag(), completion.byte_len());
                let buf = completion.into_buffers().into_one().ok();
                on_completion(tag, buf.map(|buf| (buf, len)));
            } else if failed
                .as_ref()
                .is_none_or(|(flush, _)| *flush && !status.is_flush())
            {
                failed = Some((
                    status.is_flush(),
                    format!(
                        "work completion failed with status {status} (qp {}, tag {:#x}, {:?})",
                        completion.qp_num(),
                        completion.tag(),
                        completion.kind()
                    ),
                ));
            }
        })?;
        match failed {
            Some((_, reason)) => Err(Error::Transfer(reason)),
            None => Ok(n),
        }
    }
}

/// Whether the Apple verbs library loads.
pub fn is_available() -> bool {
    librdma_rs::sys::LibRdma::get().is_ok()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Only a usable provider depth counts as an explicit grant.
    #[test]
    fn frame_grants_preserve_the_requested_depth_and_cap_large_queues() {
        assert_eq!(frame_grant(0), None);
        assert_eq!(frame_grant(32), NonZeroUsize::new(32));
        assert_eq!(frame_grant(u32::MAX), NonZeroUsize::new(MAX_POSTED_FRAMES));
    }
}
