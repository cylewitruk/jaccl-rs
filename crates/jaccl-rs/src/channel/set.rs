//! Channel sets: a process's channels to several peers, opened as one
//! operation with one agreed outcome, through a bootstrap [`Store`].
//!
//! Every member of a set (its roster) calls [`ChannelSetBuilder::connect`]
//! with the same roster and generation. Over the store they agree on the
//! roster, publish what they intend to connect, validate everyone's intent,
//! connect their edges (each on its own control stream, concurrently),
//! vote, and follow the decision of the leader (the lowest id). Every member
//! that learns the decision returns the same outcome; one that voted to
//! commit but can't learn it returns [`Error::OutcomeUnknown`].
//!
//! Each edge's control stream comes from an [`EdgeTransport`] ([`TcpEdges`]
//! by default). Committed channels can join a
//! [`FailureDomain`](crate::FailureDomain) to share their fate.

use std::collections::{BTreeMap, HashMap};
use std::net::{IpAddr, TcpListener};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

mod edges;
mod routed;

pub use routed::{RoutedChannels, RoutedLink};

pub use self::edges::{Edge, EdgeTransport, TcpEdges};

use self::edges::Transport;
use super::{Channel, ChannelBuilder, ChannelOptions, ZeroCopy};
use crate::cancel::{CancelToken, SetupContext};
use crate::config::Config;
use crate::control::{Rendezvous, thread_builder};
use crate::domain::FailureDomain;
use crate::error::{Error, Result};
use crate::link::{Backend, Link};
use crate::rdma::RdmaLink;
use crate::side_channel::parse_address;
use crate::store::codec::{In, Out, malformed};
use crate::store::{Store, TcpStore, TcpStoreHost};

/// How long reporting may continue once the caller cancelled.
const GRACE: Duration = Duration::from_secs(1);
/// How long a failed publish is retried (within the context).
const PUBLISH_RETRY: Duration = Duration::from_secs(1);
const PUBLISH_PAUSE: Duration = Duration::from_millis(10);
/// The scope `from_config` sets use on their `TcpStore`.
const CONFIG_SCOPE: &str = "jaccl-rs/channels";

/// One peer of a set.
#[derive(Clone, Debug)]
struct PeerSpec {
    id: u64,
    device: Option<String>,
    options: ChannelOptions,
}

/// Opens a [`ChannelSet`]: this member's channels to its peers, with one
/// outcome agreed by every member of the roster.
///
/// ```no_run
/// # use std::time::{Duration, Instant};
/// use jaccl_rs::{ChannelOptions, ChannelSetBuilder, MemoryStore, RdmaBackend, SetupContext};
///
/// # fn main() -> jaccl_rs::Result<()> {
/// # let store = MemoryStore::new();
/// let cx = SetupContext::new(Some(Instant::now() + Duration::from_secs(30)), None);
/// let mut set = ChannelSetBuilder::new(0, &[0, 1, 2], 1)
///     .peer(1, "<device-to-rank-1>", ChannelOptions::default())
///     .peer(2, "<device-to-rank-2>", ChannelOptions::default())
///     .advertise("192.0.2.1".parse().unwrap())
///     .connect(&mut RdmaBackend::new()?, &store, &cx)?;
/// let to_1 = set.take(1).unwrap();
/// # Ok(())
/// # }
/// ```
#[derive(Clone, Debug)]
pub struct ChannelSetBuilder {
    id: u64,
    roster: Vec<u64>,
    generation: u64,
    peers: Vec<PeerSpec>,
    edges: TcpEdges,
    transport: Option<Transport>,
    domain: Option<FailureDomain>,
    local_error: Option<String>,
    /// Lease eligible single-segment receives on every edge.
    leases: bool,
    /// The set protocol version it speaks.
    version: u8,
}

/// A member's channels to its peers, by peer id.
pub struct ChannelSet<L: Link = RdmaLink> {
    channels: BTreeMap<u64, Channel<L>>,
}

impl<L: Link> std::fmt::Debug for ChannelSet<L> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_map().entries(&self.channels).finish()
    }
}

impl<L: Link> ChannelSet<L> {
    /// Takes the channel to `peer`.
    pub fn take(&mut self, peer: u64) -> Option<Channel<L>> {
        self.channels.remove(&peer)
    }

    /// Every channel left, by peer id.
    pub fn into_channels(self) -> BTreeMap<u64, Channel<L>> {
        self.channels
    }

    /// The peers whose channels are left.
    pub fn peers(&self) -> impl Iterator<Item = u64> + '_ {
        self.channels.keys().copied()
    }
}

impl ChannelSet<RdmaLink> {
    /// A builder for member `id` of `roster`, in attempt `generation`.
    pub fn builder(id: u64, roster: &[u64], generation: u64) -> ChannelSetBuilder {
        ChannelSetBuilder::new(id, roster, generation)
    }

    /// A builder preset from a JACCL `config`: every rank is a member, rank
    /// 0 hosts a [`TcpStore`] at the coordinator address, and devices come
    /// from the config. `generation` must differ between attempts.
    pub fn from_config(config: &Config, generation: u64) -> ConfigSetBuilder {
        ConfigSetBuilder::new(config, generation)
    }
}

impl ChannelSetBuilder {
    /// Enable default receive leases on every local edge.
    #[must_use]
    pub fn with_leases(mut self, enabled: bool) -> Self {
        self.leases = enabled;
        self
    }

    /// A builder for member `id` of `roster` (every member, including this
    /// one), in attempt `generation`. Every member passes the same roster
    /// and generation.
    pub fn new(id: u64, roster: &[u64], generation: u64) -> Self {
        Self {
            id,
            roster: roster.to_vec(),
            generation,
            peers: Vec::new(),
            edges: TcpEdges::new(),
            transport: None,
            domain: None,
            local_error: None,
            leases: false,
            version: SET_PROTOCOL,
        }
    }

    /// Adds a channel to `peer`, over the local RDMA `device` that reaches
    /// it, sized by `options`. The peer must add this member too.
    #[must_use]
    pub fn peer(mut self, peer: u64, device: impl Into<String>, options: ChannelOptions) -> Self {
        self.peers.push(PeerSpec {
            id: peer,
            device: Some(device.into()),
            options,
        });
        self
    }

    /// With the default TCP edges: the address listeners bind (default:
    /// every interface); see [`TcpEdges::bind`].
    #[must_use]
    pub fn bind(mut self, ip: IpAddr) -> Self {
        self.edges = self.edges.bind(ip);
        self
    }

    /// With the default TCP edges: the address peers dial for this member's
    /// edges (it listens for the edges to higher ids); see
    /// [`TcpEdges::advertise`].
    #[must_use]
    pub fn advertise(mut self, ip: IpAddr) -> Self {
        self.edges = self.edges.advertise(ip);
        self
    }

    /// With the default TCP edges: the address `peer` dials; see
    /// [`TcpEdges::advertise_to`].
    #[must_use]
    pub fn advertise_to(mut self, peer: u64, ip: IpAddr) -> Self {
        self.edges = self.edges.advertise_to(peer, ip);
        self
    }

    /// Makes each edge's control stream with `transport` instead of the
    /// default TCP edges (whose `bind` and `advertise` settings it then
    /// ignores).
    #[must_use]
    pub fn transport(mut self, transport: impl EdgeTransport + 'static) -> Self {
        self.transport = Some(Transport(Arc::new(transport)));
        self
    }

    /// Joins the set's channels to `domain` once the set commits, so a
    /// fault on any of them (or another member of the domain) aborts the
    /// rest. A failed set's channels never join.
    #[must_use]
    pub fn failure_domain(mut self, domain: &FailureDomain) -> Self {
        self.domain = Some(domain.clone());
        self
    }

    /// Reports a failure this member found in its own inputs through the
    /// set, so every member fails together instead of this one returning
    /// before the others hear from it.
    #[must_use]
    pub fn local_error(mut self, reason: impl Into<String>) -> Self {
        self.local_error.get_or_insert_with(|| reason.into());
        self
    }

    /// Connects, through `store`: this member's own session or scope for
    /// this attempt. A store bound to a session ([`Store::session`], a
    /// [`TcpStore`]) must be this member's, for this generation.
    ///
    /// `cx` bounds and can cancel every wait. Without loss detection in the
    /// store, a member that disappears is noticed only at its deadline.
    ///
    /// Returns the channels if every member voted to commit. Otherwise:
    /// [`Error::Aborted`] with the leader's reason once the decision was
    /// read, this member's own failure if it voted to fail and couldn't
    /// read the decision, or [`Error::OutcomeUnknown`] if it voted to
    /// commit and couldn't learn the decision (the set may have committed;
    /// its channels were faulted, so its peers' channels fault).
    pub fn connect<B: Backend>(
        self,
        backend: &mut B,
        store: &dyn Store,
        cx: &SetupContext,
    ) -> Result<ChannelSet<B::Link>>
    where
        B::Link: 'static,
    {
        self.connect_with(|device| backend.open(device), store, cx)
    }

    /// As [`connect`](Self::connect), opening links through `open` (with a
    /// device name), called only for this member's edges: a member without
    /// peers never needs a backend, and one whose backend can't start
    /// reports it to the set from `open`.
    pub fn connect_with<L: Link + 'static>(
        self,
        open: impl FnMut(&str) -> Result<L>,
        store: &dyn Store,
        cx: &SetupContext,
    ) -> Result<ChannelSet<L>> {
        if let Some((id, generation)) = store.session()
            && (id != self.id || generation != self.generation)
        {
            return Err(Error::InvalidArgument(format!(
                "the store session is member {id}'s in generation {generation}, not member {}'s in generation {}",
                self.id, self.generation
            )));
        }
        let mut roster = self.roster.clone();
        roster.sort_unstable();
        roster.dedup();
        if !roster.contains(&self.id) {
            store.leave(false);
            return Err(Error::InvalidArgument(format!(
                "member {} is not on its own roster",
                self.id
            )));
        }
        Attempt::new(&self, store, cx).run(open, roster)
    }
}

/// A [`ChannelSetBuilder`] preset from a JACCL config; see
/// [`ChannelSet::from_config`].
#[derive(Clone, Debug)]
pub struct ConfigSetBuilder {
    config: Config,
    generation: u64,
    peers: Vec<(u64, ChannelOptions)>,
    advertise: Option<IpAddr>,
    listener: Option<Arc<TcpListener>>,
    domain: Option<FailureDomain>,
    local_error: Option<String>,
    /// Lease eligible single-segment receives on every edge.
    leases: bool,
}

impl ConfigSetBuilder {
    /// Enable default receive leases on every local edge.
    #[must_use]
    pub fn with_leases(mut self, enabled: bool) -> Self {
        self.leases = enabled;
        self
    }

    fn new(config: &Config, generation: u64) -> Self {
        Self {
            config: config.clone(),
            generation,
            peers: Vec::new(),
            advertise: None,
            listener: None,
            domain: None,
            local_error: None,
            leases: false,
        }
    }

    /// As [`ChannelSetBuilder::failure_domain`].
    #[must_use]
    pub fn failure_domain(mut self, domain: &FailureDomain) -> Self {
        self.domain = Some(domain.clone());
        self
    }

    /// Adds a channel to rank `peer`, over the config's first device to
    /// it, sized by `options`.
    #[must_use]
    pub fn peer(mut self, peer: u64, options: ChannelOptions) -> Self {
        self.peers.push((peer, options));
        self
    }

    /// The address peers dial for this rank's edges (default: this rank's
    /// address towards the coordinator).
    #[must_use]
    pub fn advertise(mut self, ip: IpAddr) -> Self {
        self.advertise = Some(ip);
        self
    }

    /// Hosts the coordinator's store on `listener`, which is bound already,
    /// instead of binding the config's coordinator address: its port can be
    /// one that the system chose, and is never free in between. The
    /// coordinator address must still lead to it, from rank 0 as from every
    /// other rank. Ranks that dial it early wait for the store.
    ///
    /// Only rank 0 hosts: another's listener is held until it has connected,
    /// and not used. Clones of this builder share the listener. They keep its
    /// port bound, and must not host at the same time.
    #[must_use]
    pub fn listener(mut self, listener: TcpListener) -> Self {
        self.listener = Some(Arc::new(listener));
        self
    }

    /// As [`ChannelSetBuilder::local_error`].
    #[must_use]
    pub fn local_error(mut self, reason: impl Into<String>) -> Self {
        self.local_error.get_or_insert_with(|| reason.into());
        self
    }

    /// Join the control network once for all phases of a set.
    fn join(&self, scope: &str, cx: &SetupContext) -> Result<(TcpStore, Option<TcpStoreHost>)> {
        let rank = self.config.rank();
        let roster: Vec<u64> = (0..self.config.size())
            .map(|rank| u64::try_from(rank).unwrap_or(u64::MAX))
            .collect();
        let id = roster[rank];
        let coordinator = self.config.coordinator().ok_or_else(|| {
            Error::Config("no coordinator (JACCL_COORDINATOR/MLX_JACCL_COORDINATOR)".into())
        })?;
        let addr = parse_address(coordinator)?;
        let host = if rank == 0 {
            let listener = match &self.listener {
                Some(listener) => listener.try_clone()?,
                None => TcpListener::bind(addr)?,
            };
            Some(TcpStoreHost::bind(
                listener,
                scope,
                self.generation,
                &roster,
            )?)
        } else {
            None
        };
        let store = TcpStore::join(addr, scope, self.generation, id, cx)?;
        Ok((store, host))
    }

    /// Joins (rank 0: hosts, then joins) the coordinator's store and
    /// connects; see [`ChannelSetBuilder::connect`]. The coordinator
    /// address must be free, unless rank 0 brings its
    /// [`listener`](Self::listener): not while a [`Group`](crate::Group) is
    /// being set up through it. Rank 0 keeps hosting until every rank that
    /// joined departed (members that disappear are detected), within `cx`;
    /// nothing outlives the call, so the next generation can bind the same
    /// address, unless a clone of this builder still holds a listener.
    /// Give every rank a finite deadline: one that starts after rank 0
    /// returned retries its join until then.
    pub fn connect<B: Backend>(
        self,
        backend: &mut B,
        cx: &SetupContext,
    ) -> Result<ChannelSet<B::Link>>
    where
        B::Link: 'static,
    {
        self.connect_with(|device| backend.open(device), cx)
    }

    /// As [`connect`](Self::connect), opening links through `open`; see
    /// [`ChannelSetBuilder::connect_with`].
    pub fn connect_with<L: Link + 'static>(
        self,
        open: impl FnMut(&str) -> Result<L>,
        cx: &SetupContext,
    ) -> Result<ChannelSet<L>> {
        let (store, host) = self.join(CONFIG_SCOPE, cx)?;
        let rank = self.config.rank();
        let id = store.id();
        let mut builder = ChannelSetBuilder::new(id, store.roster(), self.generation)
            .with_leases(self.leases)
            .advertise(self.advertise.unwrap_or_else(|| store.local_ip()));
        if let Some(reason) = self.local_error {
            builder = builder.local_error(reason);
        }
        if let Some(domain) = &self.domain {
            builder = builder.failure_domain(domain);
        }
        for (peer, options) in self.peers {
            let device = usize::try_from(peer)
                .ok()
                .and_then(|peer| self.config.device(rank, peer));
            match device {
                Some(device) => builder = builder.peer(peer, device, options),
                None => {
                    builder = builder.local_error(format!("no device from rank {rank} to {peer}"));
                }
            }
        }
        let set = builder.connect_with(open, &store, cx);
        drop(store);
        if let Some(host) = host {
            host.finish(cx);
        }
        set
    }
}

/// Whether a failure is this member's own, or caused by another's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Kind {
    Local = 0,
    Induced = 1,
}

/// A failure, as members publish it.
#[derive(Clone, Debug)]
struct Fault {
    kind: Kind,
    reason: String,
}

impl Fault {
    fn local(reason: impl Into<String>) -> Self {
        Self {
            kind: Kind::Local,
            reason: reason.into(),
        }
    }

    fn induced(reason: impl Into<String>) -> Self {
        Self {
            kind: Kind::Induced,
            reason: reason.into(),
        }
    }
}

fn encode_status(status: Option<&Fault>) -> Out {
    match status {
        None => Out::default().u8(0),
        Some(fault) => Out::default()
            .u8(1)
            .u8(fault.kind as u8)
            .bytes(fault.reason.as_bytes()),
    }
}

fn decode_status(input: &mut In<'_>) -> Result<Option<Fault>> {
    Ok(match input.u8()? {
        0 => None,
        1 => {
            let kind = if input.u8()? == 0 {
                Kind::Local
            } else {
                Kind::Induced
            };
            let reason = String::from_utf8_lossy(&input.bytes()?).into_owned();
            Some(Fault { kind, reason })
        }
        _ => return Err(malformed()),
    })
}

/// The set protocol's version, last in the roster value (absent: version
/// 1). Version 2 publishes edge addresses as bytes. The rest of the value
/// keeps version 1's layout, so either version reads the other's roster and
/// fails with it.
const SET_PROTOCOL: u8 = 2;

fn encode_roster(version: u8, generation: u64, roster: &[u64]) -> Vec<u8> {
    let mut out = Out::default()
        .u64(generation)
        .u32(u32::try_from(roster.len()).unwrap_or(u32::MAX));
    for id in roster {
        out = out.u64(*id);
    }
    if version > 1 {
        out = out.u8(version);
    }
    out.0
}

/// A published roster: its version, generation and members.
fn decode_roster(bytes: &[u8]) -> Result<(u8, u64, Vec<u64>)> {
    let mut input = In(bytes);
    let generation = input.u64()?;
    let count = input.u32()?;
    let roster = (0..count).map(|_| input.u64()).collect::<Result<_>>()?;
    let version = if input.0.is_empty() { 1 } else { input.u8()? };
    Ok((version, generation, roster))
}

/// What a member intends.
struct Intent {
    status: Option<Fault>,
    peers: Vec<u64>,
    /// For each edge it listens for: the peer, and the address it dials.
    addresses: Vec<(u64, Vec<u8>)>,
}

impl Intent {
    fn encode(&self) -> Vec<u8> {
        let mut out = encode_status(self.status.as_ref())
            .u32(u32::try_from(self.peers.len()).unwrap_or(u32::MAX));
        for peer in &self.peers {
            out = out.u64(*peer);
        }
        out = out.u32(u32::try_from(self.addresses.len()).unwrap_or(u32::MAX));
        for (peer, address) in &self.addresses {
            out = out.u64(*peer).bytes(address);
        }
        out.0
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = In(bytes);
        let status = decode_status(&mut input)?;
        let peers = (0..input.u32()?)
            .map(|_| input.u64())
            .collect::<Result<_>>()?;
        let addresses = (0..input.u32()?)
            .map(|_| {
                let peer = input.u64()?;
                Ok((peer, input.bytes()?))
            })
            .collect::<Result<_>>()?;
        Ok(Self {
            status,
            peers,
            addresses,
        })
    }
}

/// The leader's decision.
enum Decision {
    Commit,
    Fail(String),
}

impl Decision {
    fn encode(&self) -> Vec<u8> {
        match self {
            Self::Commit => Out::default().u8(0).0,
            Self::Fail(reason) => Out::default().u8(1).bytes(reason.as_bytes()).0,
        }
    }

    fn decode(bytes: &[u8]) -> Result<Self> {
        let mut input = In(bytes);
        Ok(match input.u8()? {
            0 => Self::Commit,
            1 => Self::Fail(String::from_utf8_lossy(&input.bytes()?).into_owned()),
            _ => return Err(malformed()),
        })
    }
}

/// A stop key that appeared, or the store failing.
#[derive(Clone, Debug)]
enum Stop {
    Failed(u64, String),
    Lost(u64),
    Decided(Vec<u8>),
    StoreLost(String),
}

impl Stop {
    fn cause(&self) -> String {
        match self {
            Self::Failed(id, reason) => format!("member {id} failed: {reason}"),
            Self::Lost(id) => format!("member {id} was lost"),
            Self::Decided(bytes) => match Decision::decode(bytes) {
                Ok(Decision::Fail(reason)) => reason,
                _ => "the set was decided".into(),
            },
            Self::StoreLost(reason) => format!("the store was lost: {reason}"),
        }
    }
}

/// The stop keys this member watches: every other member's `fail/` and
/// `lost/`, and `decision`.
fn stop_keys(roster: &[u64], me: u64) -> Vec<String> {
    let mut keys: Vec<String> = roster
        .iter()
        .filter(|&&id| id != me)
        .flat_map(|id| [format!("fail/{id}"), format!("lost/{id}")])
        .collect();
    keys.push("decision".into());
    keys
}

fn stop_of(key: &str, value: Vec<u8>) -> Stop {
    let id = |prefix: &str| {
        key.strip_prefix(prefix)
            .and_then(|id| id.parse().ok())
            .unwrap_or(u64::MAX)
    };
    if key == "decision" {
        Stop::Decided(value)
    } else if key.starts_with("fail/") {
        Stop::Failed(id("fail/"), String::from_utf8_lossy(&value).into_owned())
    } else {
        Stop::Lost(id("lost/"))
    }
}

/// What this member attempted to vote (acknowledged or not).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Voted {
    No,
    TriedOk,
    TriedFail,
}

/// How a member's run ends.
enum Outcome {
    Commit,
    /// The decision's failure, with its reason.
    Fail(String),
    /// This member's own failure, no decision read.
    Own(Error),
    Unknown(String),
}

/// Waits for the next of `needed`, or a stop key.
enum Next {
    Key(usize, Vec<u8>),
    Stop(Stop),
}

/// What the monitor observed.
#[derive(Default)]
struct Observed {
    /// The first stop key, or the store failing.
    stop: Option<Stop>,
    /// The decision, once seen.
    decision: Option<Vec<u8>>,
}

/// Cancels a token when dropped (an unwind included).
struct CancelOnDrop(CancelToken);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

/// Leaves the store when dropped: cleanly only once the leader can finish
/// without this member.
struct Departure<'a> {
    store: &'a dyn Store,
    clean: bool,
}

impl Drop for Departure<'_> {
    fn drop(&mut self) {
        self.store.leave(self.clean);
    }
}

fn is_commit(bytes: &[u8]) -> bool {
    matches!(Decision::decode(bytes), Ok(Decision::Commit))
}

/// One member's run of the set protocol.
struct Attempt<'a> {
    builder: &'a ChannelSetBuilder,
    store: &'a dyn Store,
    cx: &'a SetupContext,
    /// Cancels local preparation and edge work.
    work: CancelToken,
    work_cx: SetupContext,
    /// Wakes protocol waits (normal phase: also the caller's cancel), and
    /// those of the grace budget, when the store fails.
    wake: CancelToken,
    wake_grace: CancelToken,
    grace: OnceLock<Instant>,
    observed: Arc<Mutex<Observed>>,
    voted: Voted,
    vote_confirmed: bool,
    /// This member's first own failure.
    fault: Option<Fault>,
    fail_published: bool,
    departure: Departure<'a>,
}

impl<'a> Attempt<'a> {
    fn new(builder: &'a ChannelSetBuilder, store: &'a dyn Store, cx: &'a SetupContext) -> Self {
        let work = CancelToken::new();
        Self {
            builder,
            store,
            cx,
            work_cx: SetupContext::new(cx.deadline(), Some(work.clone())),
            work,
            wake: CancelToken::new(),
            wake_grace: CancelToken::new(),
            grace: OnceLock::new(),
            observed: Arc::default(),
            voted: Voted::No,
            vote_confirmed: false,
            fault: None,
            fail_published: false,
            departure: Departure {
                store,
                clean: false,
            },
        }
    }

    /// The edge transport: the builder's, or its TCP edges.
    fn transport(&self) -> &dyn EdgeTransport {
        match &self.builder.transport {
            Some(Transport(transport)) => &**transport,
            None => &self.builder.edges,
        }
    }

    fn observed(&self) -> std::sync::MutexGuard<'_, Observed> {
        self.observed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The context for protocol waits: the caller's (woken if the store
    /// fails), or once the caller cancelled, a grace budget of 1 s that
    /// never outlasts its deadline.
    fn phase(&self) -> SetupContext {
        if self.cx.is_cancelled() {
            SetupContext::new(Some(self.grace_end()), Some(self.wake_grace.clone()))
        } else {
            SetupContext::new(self.cx.deadline(), Some(self.wake.clone()))
        }
    }

    /// The context for publishing: fresh, so a store failure seen by the
    /// monitor (which wakes waits) doesn't stop failure reporting. The
    /// caller's, or once it cancelled, the grace budget.
    fn report(&self) -> SetupContext {
        if self.cx.is_cancelled() {
            SetupContext::new(Some(self.grace_end()), None)
        } else {
            self.cx.clone()
        }
    }

    fn grace_end(&self) -> Instant {
        *self.grace.get_or_init(|| {
            let grace = Instant::now() + GRACE;
            self.cx
                .deadline()
                .map_or(grace, |deadline| deadline.min(grace))
        })
    }

    /// Whether this member may start a new commitment (an `OK` vote, or a
    /// `COMMIT` decision): not cancelled, before its deadline, and no stop
    /// observed.
    fn may_commit(&self) -> bool {
        !self.cx.is_cancelled() && self.cx.remaining().is_ok() && self.observed().stop.is_none()
    }

    /// Why it may not.
    fn why_not(&self) -> Fault {
        if let Some(stop) = &self.observed().stop {
            return Fault::induced(stop.cause());
        }
        if self.cx.is_cancelled() {
            Fault::local("cancelled")
        } else {
            Fault::local("the deadline passed")
        }
    }

    /// Publishes `key`: retries the same bytes, or reads them back, so a
    /// lost acknowledgement isn't ambiguous. `Ok` once confirmed; gives up
    /// after 1 s of failures (or when the phase ends).
    fn publish(&self, key: &str, value: &[u8]) -> Result<()> {
        let retry_until = Instant::now() + PUBLISH_RETRY;
        loop {
            let cx = self.report().bounded(retry_until);
            let error = match self.store.set(key, value, &cx) {
                Ok(()) => return Ok(()),
                Err(error) => error,
            };
            // Fresh: a cancellation during `set` moves the read-back into
            // the grace budget instead of ending it.
            let cx = self.report().bounded(retry_until);
            match self.store.try_get(key, &cx) {
                Ok(Some(stored)) if stored == value => return Ok(()),
                Ok(Some(_)) => {
                    return Err(Error::Protocol(format!(
                        "store key {key} exists with a different value"
                    )));
                }
                _ => {}
            }
            if cx.remaining().is_err() {
                return Err(error);
            }
            thread::sleep(PUBLISH_PAUSE);
        }
    }

    /// Waits for the next of `needed`, or one of `stops`.
    /// Pre-decision waits run under the caller's context (woken if the
    /// store fails), never the grace budget, which is kept for reporting.
    fn next(&self, needed: &[String], stops: &[String]) -> Result<Next> {
        let keys: Vec<&str> = needed.iter().chain(stops).map(String::as_str).collect();
        let cx = SetupContext::new(self.cx.deadline(), Some(self.wake.clone()));
        let (index, value) = self.store.wait_any(&keys, &cx)?;
        Ok(if index < needed.len() {
            Next::Key(index, value)
        } else {
            Next::Stop(stop_of(keys[index], value))
        })
    }

    /// Records this member's own failure (a `Local` one outranks an
    /// `Induced` one) and stops its work.
    fn fail(&mut self, fault: Fault) {
        if self
            .fault
            .as_ref()
            .is_none_or(|old| old.kind == Kind::Induced && fault.kind == Kind::Local)
        {
            self.fault = Some(fault);
        }
        self.work.cancel();
    }

    /// A failure during work: caused by the monitor's stop, the caller, or
    /// this member itself.
    fn classify(&self, error: &Error) -> Fault {
        if self.work.is_cancelled()
            && let Some(stop) = &self.observed().stop
        {
            return Fault::induced(stop.cause());
        }
        if self.cx.is_cancelled() {
            return Fault::local("cancelled");
        }
        Fault::local(error.to_string())
    }

    /// Publishes `fail/{me}`, then a `FAIL` vote, unless a vote was
    /// already attempted.
    fn vote_fail(&mut self, me: u64) {
        if self.voted != Voted::No {
            return;
        }
        let fault = self
            .fault
            .clone()
            .unwrap_or_else(|| Fault::induced("the set stopped"));
        self.fail_published = self
            .publish(&format!("fail/{me}"), fault.reason.as_bytes())
            .is_ok();
        self.voted = Voted::TriedFail;
        self.vote_confirmed = self
            .publish(&format!("vote/{me}"), &encode_status(Some(&fault)).0)
            .is_ok();
    }

    fn run<L: Link + 'static>(
        mut self,
        mut open: impl FnMut(&str) -> Result<L>,
        roster: Vec<u64>,
    ) -> Result<ChannelSet<L>> {
        let me = self.builder.id;
        if let Some(reason) = &self.builder.local_error {
            self.fault = Some(Fault::local(reason.clone()));
        }
        let _cancel_links = [
            {
                let work = self.work.clone();
                self.cx.on_cancel(Box::new(move || work.cancel()))
            },
            {
                let wake = self.wake.clone();
                self.cx.on_cancel(Box::new(move || wake.cancel()))
            },
        ];
        let roster = self.agree_roster(me, roster)?;
        let stops = stop_keys(&roster, me);
        let monitor_token = CancelToken::new();
        let store = self.store;
        let outcome = thread::scope(|scope| {
            // Cancelled before the scope joins the monitor, unwinds included.
            let _stop_monitor = CancelOnDrop(monitor_token.clone());
            let spawned = {
                let observed = Arc::clone(&self.observed);
                let (work, wake, wake_grace) = (
                    self.work.clone(),
                    self.wake.clone(),
                    self.wake_grace.clone(),
                );
                let monitor_cx = SetupContext::new(self.cx.deadline(), Some(monitor_token.clone()));
                let token = monitor_token.clone();
                let stops = stops.clone();
                thread_builder("jaccl-rs-set-monitor").and_then(|builder| {
                    builder.spawn_scoped(scope, move || {
                        monitor(
                            store,
                            &stops,
                            &monitor_cx,
                            &token,
                            &observed,
                            [&work, &wake, &wake_grace],
                        );
                    })
                })
            };
            if let Err(error) = spawned {
                self.fail(Fault::local(format!(
                    "could not start the monitor: {error}"
                )));
            }
            self.protocol(&mut open, &roster, &stops)
        });
        // The monitor is joined: its last observation is final.
        self.conclude(outcome.0, outcome.1)
    }

    /// Step 0: the roster, agreed through a create-only key.
    fn agree_roster(&mut self, me: u64, roster: Vec<u64>) -> Result<Vec<u64>> {
        let ours = encode_roster(self.builder.version, self.builder.generation, &roster);
        match self.publish("roster", &ours) {
            Ok(()) => Ok(roster),
            Err(error) => {
                let Ok(Some(winning)) = self.store.try_get("roster", &self.report()) else {
                    return Err(error);
                };
                let (version, generation, winning) = decode_roster(&winning)?;
                if winning.contains(&me) && generation == self.builder.generation {
                    // On the winning roster: fail with everyone on it.
                    self.fail(Fault::local(if version == self.builder.version {
                        "this member's roster differs from the set's".to_owned()
                    } else {
                        format!(
                            "the set's members run different protocol versions ({version} and {})",
                            self.builder.version
                        )
                    }));
                    Ok(winning)
                } else {
                    Err(Error::Protocol(format!(
                        "member {me} isn't on the set's roster (generation {generation}): {winning:?}"
                    )))
                }
            }
        }
    }

    fn protocol<L: Link + 'static>(
        &mut self,
        open: &mut impl FnMut(&str) -> Result<L>,
        roster: &[u64],
        stops: &[String],
    ) -> (Outcome, BTreeMap<u64, Channel<L>>) {
        let me = self.builder.id;
        let leader = roster[0];
        // Step 1: local preparation.
        let mut prepared = Prepared::default();
        if self.fault.is_none()
            && let Err(error) = self.prepare(open, &mut prepared)
        {
            let fault = self.classify(&error);
            self.fail(fault);
        }
        if self.fault.is_none() && self.cx.is_cancelled() {
            self.fail(Fault::local("cancelled"));
        }

        // Step 2: intent. A failure already known is reported without
        // waiting for the others' intents.
        let intent = Intent {
            status: self.fault.clone(),
            peers: prepared.specs.keys().copied().collect(),
            addresses: prepared.addresses.clone(),
        };
        if let Err(error) = self.publish(&format!("intent/{me}"), &intent.encode()) {
            self.fail(Fault::local(error.to_string()));
        }
        let mut channels = BTreeMap::new();
        if self.fault.is_none() {
            match self.intents(roster, stops) {
                Err(fault) => self.fail(fault),
                Ok(intents) => {
                    let dial: HashMap<u64, Vec<u8>> = intents
                        .iter()
                        .zip(roster)
                        .filter_map(|(intent, &id)| {
                            intent
                                .addresses
                                .iter()
                                .find(|(peer, _)| *peer == me)
                                .map(|(_, address)| (id, address.clone()))
                        })
                        .collect();
                    // Step 3: edges.
                    match self.edges(me, prepared, &dial) {
                        Ok(built) => channels = built,
                        Err(fault) => self.fail(fault),
                    }
                }
            }
        }

        // Step 4: vote. A new OK only at a checked boundary.
        if self.fault.is_none() && !self.may_commit() {
            let fault = self.why_not();
            self.fail(fault);
        }
        if self.fault.is_none() {
            self.voted = Voted::TriedOk;
            self.vote_confirmed = self
                .publish(&format!("vote/{me}"), &encode_status(None).0)
                .is_ok();
        } else {
            self.vote_fail(me);
        }

        // Step 5: decision.
        let outcome = if me == leader {
            self.decide(roster, stops)
        } else {
            self.follow(leader)
        };
        (outcome, channels)
    }

    /// Ends the run: an unknown outcome is reconciled with a decision the
    /// monitor saw (until it was joined) before anything is discarded.
    fn conclude<L: Link>(
        &mut self,
        outcome: Outcome,
        channels: BTreeMap<u64, Channel<L>>,
    ) -> Result<ChannelSet<L>> {
        let seen = self.observed().decision.clone();
        let outcome = match (outcome, seen) {
            (Outcome::Unknown(_), Some(bytes)) => self.decided(&bytes),
            (outcome, _) => outcome,
        };
        match outcome {
            Outcome::Commit => {
                // Committed: only now do the channels join the domain.
                let mut channels = channels;
                if let Some(domain) = &self.builder.domain {
                    for channel in channels.values_mut() {
                        channel.join_domain(domain);
                    }
                }
                Ok(ChannelSet { channels })
            }
            Outcome::Fail(reason) => {
                discard(channels, &reason);
                Err(Error::Aborted(format!("channel set failed: {reason}")))
            }
            Outcome::Own(error) => {
                discard(channels, &error.to_string());
                Err(error)
            }
            Outcome::Unknown(reason) => {
                discard(channels, &reason);
                Err(Error::OutcomeUnknown(reason))
            }
        }
    }

    /// Step 2's wait: every member's intent, validated; or why not.
    fn intents(&self, roster: &[u64], stops: &[String]) -> std::result::Result<Vec<Intent>, Fault> {
        let mut needed: Vec<(u64, String)> = roster
            .iter()
            .map(|id| (*id, format!("intent/{id}")))
            .collect();
        let mut found: BTreeMap<u64, Vec<u8>> = BTreeMap::new();
        while !needed.is_empty() {
            let keys: Vec<String> = needed.iter().map(|(_, key)| key.clone()).collect();
            match self.next(&keys, stops) {
                Err(error) => return Err(Fault::local(error.to_string())),
                Ok(Next::Stop(stop)) => return Err(Fault::induced(stop.cause())),
                Ok(Next::Key(index, value)) => {
                    let (id, _) = needed.remove(index);
                    found.insert(id, value);
                }
            }
        }
        let intents = roster
            .iter()
            .map(|id| Intent::decode(&found[id]))
            .collect::<Result<Vec<_>>>()
            .map_err(|error| Fault::local(error.to_string()))?;
        match first_error(roster, &intents) {
            Some(reason) => Err(Fault::induced(reason)),
            None => Ok(intents),
        }
    }

    /// Step 1: validates the peers and options, opens each link, and binds
    /// each accepted edge's listener (in the advertised address's family).
    fn prepare<L>(
        &self,
        open: &mut impl FnMut(&str) -> Result<L>,
        prepared: &mut Prepared<L>,
    ) -> Result<()> {
        let me = self.builder.id;
        for spec in &self.builder.peers {
            if spec.id == me {
                return Err(Error::InvalidArgument(format!(
                    "member {me} lists itself as a peer"
                )));
            }
            if prepared.specs.insert(spec.id, spec.clone()).is_some() {
                return Err(Error::InvalidArgument(format!(
                    "peer {} is listed twice",
                    spec.id
                )));
            }
            spec.options.validate()?;
        }
        for spec in prepared.specs.values() {
            self.work_cx.remaining()?;
            let device = spec
                .device
                .as_deref()
                .ok_or_else(|| Error::Config(format!("no device to peer {}", spec.id)))?;
            let link = open(device).map_err(|source| Error::Setup {
                step: "open",
                device: device.into(),
                peer: format!("peer {}", spec.id),
                source: Box::new(source),
            })?;
            prepared.links.insert(spec.id, link);
            if me < spec.id {
                let (address, rendezvous) = self.transport().listen(Edge {
                    low: me,
                    high: spec.id,
                })?;
                prepared.addresses.push((spec.id, address));
                prepared.listeners.insert(spec.id, rendezvous);
            }
        }
        Ok(())
    }

    /// Step 3: every edge at once, each on its own thread with its own link.
    /// The first failure is this member's own (unless the monitor or the
    /// caller stopped the work first); later ones are induced by it.
    fn edges<L: Link + 'static>(
        &self,
        me: u64,
        mut prepared: Prepared<L>,
        dial: &HashMap<u64, Vec<u8>>,
    ) -> std::result::Result<BTreeMap<u64, Channel<L>>, Fault> {
        let (work, work_cx) = (&self.work, &self.work_cx);
        let first = Mutex::new(false);
        let own = |stopped_by_others: bool| {
            let mut first = first.lock().unwrap_or_else(PoisonError::into_inner);
            let was_first = !*first;
            *first = true;
            was_first && !stopped_by_others
        };
        let stopped_by_others = || self.observed().stop.is_some() || self.cx.is_cancelled();
        let claim_panic = || own(false);
        let results: Vec<(u64, Result<Channel<L>>, bool)> = thread::scope(|scope| {
            let workers: Vec<_> = prepared
                .specs
                .values()
                .map(|spec| {
                    let link = prepared.links.remove(&spec.id);
                    let listener = prepared.listeners.remove(&spec.id);
                    let address = dial.get(&spec.id);
                    let transport = self.transport();
                    let builder =
                        ChannelBuilder::new(spec.device.clone().unwrap_or_default(), spec.options)
                            .local_id(me)
                            .expect_peer(spec.id);
                    let builder = if self.builder.leases {
                        builder.zero_copy(ZeroCopy::new())
                    } else {
                        builder
                    };
                    let peer = spec.id;
                    let panicked_first = Arc::new(AtomicBool::new(false));
                    let (own, stopped_by_others, claim_panic) =
                        (&own, &stopped_by_others, &claim_panic);
                    let claimed = Arc::clone(&panicked_first);
                    let spawned =
                        thread_builder(&format!("jaccl-rs-set-edge-{peer}")).and_then(|threads| {
                            threads.spawn_scoped(scope, move || {
                                let _stop_siblings = CancelOnPanic {
                                    token: work,
                                    claim: claim_panic,
                                    claimed: &claimed,
                                };
                                let result = match (link, listener, address) {
                                    (Some(link), Some(listener), _) => {
                                        builder.connect_opened(link, listener, work_cx)
                                    }
                                    // The higher end dials what the lower
                                    // end published.
                                    (Some(link), None, Some(address)) => transport
                                        .dial(
                                            Edge {
                                                low: peer,
                                                high: me,
                                            },
                                            address,
                                        )
                                        .and_then(|rendezvous| {
                                            builder.connect_opened(link, rendezvous, work_cx)
                                        }),
                                    _ => Err(Error::Protocol(format!(
                                        "no address to dial for the edge to peer {peer}"
                                    ))),
                                };
                                let is_own = result.is_err() && own(stopped_by_others());
                                if result.is_err() {
                                    work.cancel();
                                }
                                (peer, result, is_own)
                            })
                        });
                    // A failed spawn claims the cause before waking the
                    // edges already started.
                    let spawned = spawned.map_err(|error| {
                        let is_own = own(false);
                        work.cancel();
                        (error, is_own)
                    });
                    (peer, spawned, panicked_first)
                })
                .collect();
            workers
                .into_iter()
                .map(|(peer, spawned, panicked_first)| match spawned {
                    Ok(worker) => worker.join().unwrap_or_else(|_| {
                        (
                            peer,
                            Err(Error::Protocol("an edge worker panicked".into())),
                            panicked_first.load(Ordering::Acquire),
                        )
                    }),
                    Err((error, is_own)) => (peer, Err(Error::from(error)), is_own),
                })
                .collect()
        });
        self.settle(results)
    }

    /// The edges' results: the channels, or the failure (its own first).
    fn settle<L: Link>(
        &self,
        results: Vec<(u64, Result<Channel<L>>, bool)>,
    ) -> std::result::Result<BTreeMap<u64, Channel<L>>, Fault> {
        let mut channels = BTreeMap::new();
        let (mut own_reason, mut induced) = (None, None);
        for (peer, result, is_own) in results {
            match result {
                Ok(channel) => {
                    channels.insert(peer, channel);
                }
                Err(error) => {
                    let reason = format!("the edge to peer {peer}: {error}");
                    if is_own {
                        own_reason.get_or_insert(reason);
                    } else {
                        induced.get_or_insert(reason);
                    }
                }
            }
        }
        if own_reason.is_none() && induced.is_none() {
            return Ok(channels);
        }
        discard(channels, "the set failed");
        Err(match own_reason {
            Some(reason) => Fault::local(reason),
            None => self.observed().stop.as_ref().map_or_else(
                || Fault::induced(induced.unwrap_or_default()),
                |stop| Fault::induced(stop.cause()),
            ),
        })
    }

    /// Step 5, the leader: every vote (its own included), acting on the
    /// first failure at once; then the decision.
    fn decide(&mut self, roster: &[u64], stops: &[String]) -> Outcome {
        let me = self.builder.id;
        let decision = if let Some(fault) = &self.fault {
            Decision::Fail(format!("member {me} failed: {}", fault.reason))
        } else if !self.vote_confirmed {
            Decision::Fail(format!("member {me} couldn't confirm its vote"))
        } else {
            // The leader's own `decision` key isn't a stop for it.
            let stops: Vec<String> = stops
                .iter()
                .filter(|key| *key != "decision")
                .cloned()
                .collect();
            let mut needed: Vec<(u64, String)> = roster
                .iter()
                .filter(|&&id| id != me)
                .map(|id| (*id, format!("vote/{id}")))
                .collect();
            let mut failed = None;
            while failed.is_none() && !needed.is_empty() {
                // Cancelled (or a stop seen): decide FAIL now, inside the
                // grace budget, rather than spend it waiting for a vote.
                if !self.may_commit() {
                    failed = Some(self.why_not().reason);
                    break;
                }
                let keys: Vec<String> = needed.iter().map(|(_, key)| key.clone()).collect();
                match self.next(&keys, &stops) {
                    Ok(Next::Key(index, vote)) => {
                        let (id, _) = needed.remove(index);
                        failed = match decode_status(&mut In(&vote)) {
                            Ok(None) => None,
                            Ok(Some(fault)) => {
                                Some(format!("member {id} failed: {}", fault.reason))
                            }
                            Err(_) => Some(format!("member {id} sent a malformed vote")),
                        };
                    }
                    Ok(Next::Stop(stop)) => failed = Some(stop.cause()),
                    Err(error) => {
                        // No decision attempted yet: nothing was committed.
                        if self.cx.deadline().is_some_and(|end| Instant::now() >= end) {
                            return Outcome::Own(error);
                        }
                        failed = Some(format!("the leader couldn't collect the votes: {error}"));
                    }
                }
            }
            match failed {
                Some(reason) => Decision::Fail(reason),
                // A new COMMIT only at a checked boundary.
                None if !self.may_commit() => Decision::Fail(self.why_not().reason),
                None => Decision::Commit,
            }
        };
        let written = self.publish("decision", &decision.encode());
        // Confirmed: the followers can finish without the leader.
        self.departure.clean = written.is_ok();
        match (decision, written) {
            (Decision::Commit, Ok(())) => Outcome::Commit,
            (Decision::Commit, Err(error)) => {
                Outcome::Unknown(format!("the leader couldn't confirm its commit: {error}"))
            }
            (Decision::Fail(reason), _) => Outcome::Fail(reason),
        }
    }

    /// Step 5, a follower: the leader's decision, or the leader's loss.
    fn follow(&mut self, leader: u64) -> Outcome {
        let seen = self.observed().decision.clone();
        if let Some(bytes) = seen {
            return self.decided(&bytes);
        }
        if self.voted == Voted::TriedFail && !self.fail_published {
            // The leader may never hear of this failure (it watches `fail/`,
            // and may still be collecting intents): look the decision up
            // once (bounded), then depart uncleanly so a store that detects
            // loss fences this member and the leader moves on.
            let lookup = self.report().bounded(Instant::now() + GRACE);
            return match self.store.try_get("decision", &lookup) {
                Ok(Some(bytes)) => self.decided(&bytes),
                Ok(None) | Err(_) => self.undecided(&Error::Aborted(
                    "couldn't report this member's failure".into(),
                )),
            };
        }
        if self.voted == Voted::TriedOk && !self.vote_confirmed {
            // Its OK may or may not have landed. It departs uncleanly, so a
            // store that detects loss fences it and the leader fails the
            // set, unless the leader already committed.
            return Outcome::Unknown("couldn't confirm this member's vote".into());
        }
        // Clean once this member's failure is confirmed (the leader watches
        // `fail/`); otherwise only once the decision or the leader's fenced
        // loss is read.
        self.departure.clean = self.fail_published;
        let keys = ["decision".to_owned(), format!("lost/{leader}")];
        let keys: Vec<&str> = keys.iter().map(String::as_str).collect();
        let read = match self.store.wait_any(&keys, &self.phase()) {
            Ok((0, bytes)) => Ok(Some(bytes)),
            // Fenced: one read of `decision` is final.
            Ok(_) => self.store.try_get("decision", &self.phase()),
            Err(error) => Err(error),
        };
        match read {
            Ok(Some(bytes)) => self.decided(&bytes),
            Ok(None) => {
                self.departure.clean = true;
                Outcome::Fail(format!("the leader (member {leader}) was lost"))
            }
            Err(error) => {
                let seen = self.observed().decision.clone();
                match seen {
                    // The monitor saw it before the store failed.
                    Some(bytes) => self.decided(&bytes),
                    None => self.undecided(&error),
                }
            }
        }
    }

    fn decided(&mut self, bytes: &[u8]) -> Outcome {
        match Decision::decode(bytes) {
            Ok(decision) => {
                self.departure.clean = true;
                match decision {
                    Decision::Commit => Outcome::Commit,
                    Decision::Fail(reason) => Outcome::Fail(reason),
                }
            }
            Err(error) => self.undecided(&error),
        }
    }

    /// The decision can't be learned.
    fn undecided(&self, error: &Error) -> Outcome {
        match self.voted {
            Voted::TriedOk => Outcome::Unknown(format!("couldn't learn the decision: {error}")),
            Voted::No | Voted::TriedFail => Outcome::Own(Error::Aborted(format!(
                "channel set failed: {}",
                self.fault
                    .as_ref()
                    .map_or_else(|| error.to_string(), |fault| fault.reason.clone())
            ))),
        }
    }
}

/// On a panic: claims the first failure (so the panic, not a sibling's
/// resulting cancellation, is the cause), then cancels the token.
struct CancelOnPanic<'a> {
    token: &'a CancelToken,
    claim: &'a (dyn Fn() -> bool + Sync),
    claimed: &'a AtomicBool,
}

impl Drop for CancelOnPanic<'_> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.claimed.store((self.claim)(), Ordering::Release);
            self.token.cancel();
        }
    }
}

/// Watches the stop keys: the first stops work (unless it's a COMMIT); a
/// store failure also wakes the protocol's waits. Then keeps watching for
/// the decision, which a follower uses if its own read fails.
fn monitor(
    store: &dyn Store,
    stops: &[String],
    cx: &SetupContext,
    token: &CancelToken,
    observed: &Mutex<Observed>,
    [work, wake, wake_grace]: [&CancelToken; 3],
) {
    let lock = || observed.lock().unwrap_or_else(PoisonError::into_inner);
    let mut keys: Vec<&str> = stops.iter().map(String::as_str).collect();
    loop {
        match store.wait_any(&keys, cx) {
            Ok((index, value)) => {
                let key = keys[index];
                if key == "decision" {
                    let commit = is_commit(&value);
                    let mut observed = lock();
                    if !commit && observed.stop.is_none() {
                        observed.stop = Some(Stop::Decided(value.clone()));
                    }
                    observed.decision = Some(value);
                    drop(observed);
                    if !commit {
                        work.cancel();
                    }
                    return;
                }
                lock().stop.get_or_insert(stop_of(key, value));
                work.cancel();
                // Only the decision is left to watch for.
                keys = vec!["decision"];
            }
            Err(_) if token.is_cancelled() => return,
            Err(error) => {
                lock()
                    .stop
                    .get_or_insert(Stop::StoreLost(error.to_string()));
                for token in [work, wake, wake_grace] {
                    token.cancel();
                }
                return;
            }
        }
    }
}

/// What local preparation built.
struct Prepared<L> {
    specs: BTreeMap<u64, PeerSpec>,
    links: BTreeMap<u64, L>,
    listeners: BTreeMap<u64, Box<dyn Rendezvous>>,
    addresses: Vec<(u64, Vec<u8>)>,
}

impl<L> Default for Prepared<L> {
    fn default() -> Self {
        Self {
            specs: BTreeMap::new(),
            links: BTreeMap::new(),
            listeners: BTreeMap::new(),
            addresses: Vec::new(),
        }
    }
}

/// Faults then drops `channels`: no drain, and their peers hear it.
fn discard<L: Link>(channels: BTreeMap<u64, Channel<L>>, reason: &str) {
    for channel in channels.into_values() {
        channel.abort_handle().abort(reason);
    }
}

/// The first error in every member's intent, in (rank, peer) order: a
/// member's own failure, then an asymmetric edge.
fn first_error(roster: &[u64], intents: &[Intent]) -> Option<String> {
    let by_id: BTreeMap<u64, &Intent> = roster.iter().copied().zip(intents).collect();
    for (id, intent) in &by_id {
        if let Some(fault) = &intent.status {
            return Some(format!("member {id} failed: {}", fault.reason));
        }
    }
    for (id, intent) in &by_id {
        for peer in &intent.peers {
            let Some(theirs) = by_id.get(peer) else {
                return Some(format!("member {id} lists {peer}, who isn't on the roster"));
            };
            if !theirs.peers.contains(id) {
                return Some(format!(
                    "member {id} lists {peer}, but {peer} doesn't list {id}"
                ));
            }
        }
    }
    None
}

#[cfg(test)]
mod tests;
