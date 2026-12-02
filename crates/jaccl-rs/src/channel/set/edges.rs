//! How a channel set makes each edge's control stream: [`EdgeTransport`],
//! with TCP ([`TcpEdges`]) by default.

use std::collections::HashMap;
use std::fmt;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, TcpListener};
use std::sync::Arc;

use crate::control::{Rendezvous, TcpAccept, TcpDial};
use crate::error::{Error, Result};

/// An edge of a channel set: the ids of its two ends, `low < high`. The
/// lower end listens, and the higher end dials what it published.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Edge {
    /// The listening end.
    pub low: u64,
    /// The dialling end.
    pub high: u64,
}

/// Makes an edge's control stream: the lower end listens (during local
/// preparation, so an address can be published) and the higher end dials.
///
/// [`TcpEdges`] is the default. Implement it for Unix sockets on one host,
/// a TLS-wrapped stream, or sockets a launcher already made. The streams
/// it yields are phase 1's [`ControlStream`](crate::ControlStream)s, and
/// the channel's handshake checks each end's identity over them.
///
/// Both methods must return promptly: waiting for the peer belongs in the
/// [`Rendezvous`] they return, whose
/// [`establish`](Rendezvous::establish) is given the deadline and
/// cancellation.
pub trait EdgeTransport: Send + Sync {
    /// The lower end: starts listening for `edge`; returns the address to
    /// publish (any bytes the higher end's [`dial`](Self::dial) reads) and
    /// the rendezvous that accepts the peer.
    fn listen(&self, edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)>;

    /// The higher end: the rendezvous for the peer's published `address`.
    fn dial(&self, edge: Edge, address: &[u8]) -> Result<Box<dyn Rendezvous>>;
}

/// TCP edges: each listener on its own ephemeral port.
#[derive(Clone, Debug)]
pub struct TcpEdges {
    bind: IpAddr,
    advertise: Option<IpAddr>,
    advertise_to: HashMap<u64, IpAddr>,
}

impl Default for TcpEdges {
    fn default() -> Self {
        Self {
            bind: IpAddr::V4(Ipv4Addr::UNSPECIFIED),
            advertise: None,
            advertise_to: HashMap::new(),
        }
    }
}

impl TcpEdges {
    /// Listening on every interface, advertising nothing yet.
    pub fn new() -> Self {
        Self::default()
    }

    /// The address listeners bind (default: every interface, in the
    /// advertised address's family).
    #[must_use]
    pub fn bind(mut self, ip: IpAddr) -> Self {
        self.bind = ip;
        self
    }

    /// The address peers dial (required to listen, unless set per peer).
    #[must_use]
    pub fn advertise(mut self, ip: IpAddr) -> Self {
        self.advertise = Some(ip);
        self
    }

    /// The address `peer` dials, overriding [`advertise`](Self::advertise)
    /// (multi-homed hosts).
    #[must_use]
    pub fn advertise_to(mut self, peer: u64, ip: IpAddr) -> Self {
        self.advertise_to.insert(peer, ip);
        self
    }
}

impl EdgeTransport for TcpEdges {
    fn listen(&self, edge: Edge) -> Result<(Vec<u8>, Box<dyn Rendezvous>)> {
        let peer = edge.high;
        let ip = self
            .advertise_to
            .get(&peer)
            .copied()
            .or(self.advertise)
            .ok_or_else(|| {
                Error::InvalidArgument(format!(
                    "no address to advertise for the edge to peer {peer}"
                ))
            })?;
        if ip.is_unspecified() {
            return Err(Error::InvalidArgument(format!(
                "the address advertised to peer {peer} is unspecified"
            )));
        }
        let bind = match (self.bind, ip) {
            (bind, IpAddr::V6(_)) if bind == IpAddr::V4(Ipv4Addr::UNSPECIFIED) => {
                IpAddr::V6(Ipv6Addr::UNSPECIFIED)
            }
            (bind, ip) if bind.is_ipv4() != ip.is_ipv4() => {
                return Err(Error::InvalidArgument(format!(
                    "the bind address {bind} and the address {ip} advertised to peer {peer} differ in family"
                )));
            }
            (bind, _) => bind,
        };
        let listener = TcpListener::bind((bind, 0))?;
        let address = SocketAddr::new(ip, listener.local_addr()?.port());
        Ok((
            address.to_string().into_bytes(),
            Box::new(TcpAccept(listener)),
        ))
    }

    fn dial(&self, edge: Edge, address: &[u8]) -> Result<Box<dyn Rendezvous>> {
        let address: SocketAddr = std::str::from_utf8(address)
            .ok()
            .and_then(|text| text.parse().ok())
            .ok_or_else(|| {
                Error::Protocol(format!(
                    "peer {} published an address that isn't ip:port",
                    edge.low
                ))
            })?;
        Ok(Box::new(TcpDial(address)))
    }
}

/// A set's edge transport, shareable and debuggable.
#[derive(Clone)]
pub struct Transport(pub Arc<dyn EdgeTransport>);

impl fmt::Debug for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("EdgeTransport")
    }
}
