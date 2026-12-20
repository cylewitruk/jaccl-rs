//! Deterministic collective scenarios on a single machine.
//!
//! [`Scenario::run`] executes the actual group protocols. Each rank advances
//! at transport calls and explicit delays. Wall time and setup are excluded.
//!
//! # Example
//!
//! ```rust
//! use jaccl_rs::fake::sim::{Fault, Profile, Scenario, Topology};
//!
//! let line = Topology::Routed(vec![(0, 1), (1, 2), (2, 3)]);
//! let mut s = Scenario::new(4, line, Profile::new(40, 800));
//! s.links.insert((1, 2), Profile::new(80, 400));
//! s.faults.insert((2, 3, 1), Fault::Delay(5_000));
//! s.deadline_ns = Some(100_000);
//!
//! let run = s.run(|group, rank| {
//!     if group.rank() == 1 {
//!         rank.delay(500)?;
//!     }
//!     let mut out = [0; 4];
//!     group.all_gather(&[group.rank() as u8], &mut out)?;
//!     Ok(out)
//! }).unwrap();
//!
//! for output in run.results {
//!     assert_eq!(output.unwrap(), [0, 1, 2, 3]);
//! }
//! assert!(run.posts.iter().any(|p| p.fault.is_some()));
//! ```

mod engine;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::{panic, thread};

use super::{Fabric, FakeBackend, FakeLink, offers};
use crate::memory::Transfer;
use crate::wire::MAX_POSTED_FRAMES;
use crate::{
    Backend, Config, Error, Gather, Group, Result, SideChannel, SizeClasses, StreamWindow,
};
use engine::Clock;
pub(super) use engine::Port;

/// Costs for a single directed link. Values are inputs to a model.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Profile {
    /// Effective serialization rate in decimal gigabits per second.
    pub gbps: u64,
    /// Delay from the last transmitted byte to both completions.
    pub latency_ns: u64,
    /// Submission cost at both ends of this direction, charged per post.
    pub post_ns: u64,
    /// Reject a post above this outstanding frame count per queue.
    /// Applies to the sender's TX and receiver's RX until polled.
    pub frames: usize,
}

impl Profile {
    /// A link with zero submission cost and the standard frame budget.
    pub const fn new(gbps: u64, latency_ns: u64) -> Self {
        Self {
            gbps,
            latency_ns,
            post_ns: 0,
            frames: MAX_POSTED_FRAMES,
        }
    }
}

/// One device per neighbouring pair. Ring peers use both queue pairs.
#[derive(Clone, Debug)]
pub enum Topology {
    /// All peers directly connected.
    Mesh,
    /// Rank order, with the last rank adjacent to the first.
    Ring,
    /// Undirected edges interpreted by the routed collective planner.
    Routed(Vec<(usize, usize)>),
}

/// One selected send on a directed edge, including control traffic.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Fault {
    /// Complete locally without consuming a receive.
    Drop,
    /// Stall the serializer before this send, in nanoseconds.
    Delay(u64),
}

/// A single send, recorded in submission order. Times are virtual nanoseconds.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Post {
    /// Originating rank.
    pub from: usize,
    /// Receiving neighbour.
    pub to: usize,
    /// One-based send index on this directed edge across queue pairs.
    pub ordinal: usize,
    /// Wire bytes including credits, padding and trailers.
    pub bytes: usize,
    /// Start of the submission.
    pub posted: u64,
    /// When the matching receive became ready, absent for unmatched or dropped sends.
    pub receive_ready: Option<u64>,
    /// Start of serialization, absent for unmatched sends.
    pub start: Option<u64>,
    /// Scheduled completion, possibly past the deadline. None until matched.
    pub completion: Option<u64>,
    /// Injected action, if any.
    pub fault: Option<Fault>,
}

/// Rank outcomes and transport evidence, including partially failed calls.
#[derive(Debug)]
pub struct Run<T> {
    /// One result per rank in rank order.
    pub results: Vec<Result<T>>,
    /// Each rank's final virtual time in nanoseconds.
    pub finish_ns: Vec<u64>,
    /// All data and credit sends in deterministic submission order.
    pub posts: Vec<Post>,
}

/// Reusable setup for independent runs, with one execution thread per rank.
#[derive(Clone, Debug)]
pub struct Scenario {
    size: usize,
    topology: Topology,
    default: Profile,
    /// Directed cost overrides by (source, destination).
    pub links: BTreeMap<(usize, usize), Profile>,
    /// Faults keyed by (source, destination, one-based send ordinal).
    pub faults: BTreeMap<(usize, usize, usize), Fault>,
    /// Optional inclusive time limit for the entire run, in virtual nanoseconds.
    pub deadline_ns: Option<u64>,
    /// Advertise a legacy peer during the real setup handshake.
    pub legacy: bool,
    /// Streaming schedule to offer on two-rank rings.
    pub stream_window: StreamWindow,
    /// Payload size classes advertised at setup.
    pub classes: SizeClasses,
}

impl Scenario {
    /// Use the same profile for every direction until overridden.
    pub fn new(size: usize, topology: Topology, profile: Profile) -> Self {
        Self {
            size,
            topology,
            default: profile,
            links: BTreeMap::new(),
            faults: BTreeMap::new(),
            deadline_ns: None,
            legacy: false,
            stream_window: StreamWindow::Standard,
            classes: SizeClasses::Enabled,
        }
    }

    /// Build the same device matrix used by live groups.
    fn configs(&self) -> Result<Vec<Config>> {
        let n = self.size;
        if n < 2 {
            return Err(Error::Config("a scenario needs at least two ranks".into()));
        }
        let mut devices = vec![vec![Vec::new(); n]; n];
        let mut pair = |a: usize, b: usize| {
            devices[a][b] = vec![format!("{a}/{b}")];
            devices[b][a] = vec![format!("{b}/{a}")];
        };
        match &self.topology {
            Topology::Mesh => {
                for a in 0..n {
                    for b in 0..a {
                        pair(a, b);
                    }
                }
            }
            Topology::Ring => {
                for a in 0..n {
                    pair(a, (a + 1) % n);
                }
            }
            Topology::Routed(edges) => {
                for &(a, b) in edges {
                    if a >= n || b >= n || a == b {
                        return Err(Error::Config(format!("invalid edge {a}/{b}")));
                    }
                    pair(a, b);
                }
            }
        }

        for p in self.links.values().chain([&self.default]) {
            if p.gbps == 0 || !(1..=MAX_POSTED_FRAMES).contains(&p.frames) {
                return Err(Error::Config("invalid link rate or frame budget".into()));
            }
        }
        let missing = |&(a, b): &(usize, usize)| a >= n || b >= n || devices[a][b].is_empty();
        if self.links.keys().any(missing)
            || self
                .faults
                .keys()
                .any(|&(a, b, i)| i == 0 || missing(&(a, b)))
        {
            return Err(Error::Config("unknown edge or invalid send ordinal".into()));
        }

        (0..n)
            .map(|rank| {
                Ok(Config::new(rank, devices.clone())?
                    .with_stream_window(self.stream_window)
                    .with_prefer_ring(matches!(self.topology, Topology::Ring))
                    .with_routing(matches!(self.topology, Topology::Routed(_))))
            })
            .collect()
    }

    /// Run one workload on all ranks. Return setup errors directly and
    /// retain per-rank errors in the report. A stalled transport returns
    /// [`Error::TimedOut`] if no completion can wake any rank or the next
    /// event would exceed [`Self::deadline_ns`].
    ///
    /// Use only group data operations and local computation in the callback.
    /// External blocking, cross-thread synchronization and wall-clock timeouts
    /// are outside the virtual clock. Control barriers and explicit group
    /// close require a separate control channel and are outside this model.
    ///
    /// # Panics
    ///
    /// Propagates panics from the workload after waking the other ranks.
    pub fn run<T: Send>(
        &self,
        work: impl Fn(&mut Group<FakeLink>, &Rank) -> Result<T> + Sync,
    ) -> Result<Run<T>> {
        let configs = self.configs()?;
        let clock = Clock::new(self);
        let fabric = Arc::new(Fabric::default());
        let work = &work;
        let results = thread::scope(|scope| {
            let jobs = configs
                .into_iter()
                .zip(offers(self.size, self.legacy))
                .map(|(config, gather)| {
                    let rank = Rank {
                        id: config.rank(),
                        clock: Arc::clone(&clock),
                    };
                    let backend = fabric.backend();
                    scope.spawn(move || {
                        let mut backend = SimBackend {
                            backend,
                            rank: &rank,
                        };
                        let channel = SideChannel::new(self.size, gather);
                        let mut group = Group::new(&mut backend, &config, channel, self.classes)?;

                        let result = work(&mut group, &rank);
                        let finish = rank.clock.finish(rank.id);
                        Ok(result.and_then(|value| finish.map(|()| value)))
                    })
                })
                .collect::<Vec<_>>();
            jobs.into_iter()
                .map(|job| {
                    job.join()
                        .unwrap_or_else(|payload| panic::resume_unwind(payload))
                })
                .collect::<Result<Vec<_>>>()
        })?;
        Ok(clock.report(results))
    }
}

/// Rank-local provider using the fake's registered storage and setup.
struct SimBackend<'a> {
    backend: FakeBackend,
    rank: &'a Rank,
}

impl Backend for SimBackend<'_> {
    type Link = FakeLink;

    fn open(&mut self, device: &str) -> Result<FakeLink> {
        let mut link = self.backend.open(device)?;
        link.simulation = Some(self.rank.clock.port(self.rank.id, link.qpn));
        Ok(link)
    }
}

/// A rank's virtual clock, supplied by [`Scenario::run`].
pub struct Rank {
    id: usize,
    clock: Arc<Clock>,
}

impl Rank {
    /// Advance local time without sleeping. Other ranks and links can progress.
    pub fn delay(&self, ns: u64) -> Result<()> {
        self.clock.delay(self.id, ns)
    }

    /// Run streaming gather with a modeled host copy rate (decimal GB/s)
    /// on each producer and consumer callback.
    pub fn stream(
        &self,
        group: &mut Group<FakeLink>,
        mut input: &[u8],
        output: &mut [u8],
        copy_gb_per_second: u64,
    ) -> Result<()> {
        let stride = input.len();
        if copy_gb_per_second == 0
            || stride
                .checked_mul(group.size())
                .is_none_or(|n| n > output.len())
        {
            return Err(Error::InvalidArgument(
                "invalid copy rate or output capacity".into(),
            ));
        }
        let transfer = Transfer {
            source: &mut input,
            destination: output,
            stride,
        };
        group.all_gather_with(
            stride,
            &mut Copies {
                rank: self,
                transfer,
                rate: copy_gb_per_second,
            },
        )
    }
}

/// Charge the actual callback lengths without changing the copies.
struct Copies<'a, G> {
    rank: &'a Rank,
    transfer: G,
    rate: u64,
}

impl<G: Gather> Gather for Copies<'_, G> {
    fn produce(&mut self, offset: usize, slot: &mut [u8]) -> Result<()> {
        self.transfer.produce(offset, slot)?;
        self.rank.delay((slot.len() as u64).div_ceil(self.rate))
    }

    fn consume(&mut self, rank: usize, offset: usize, slot: &[u8]) -> Result<()> {
        self.transfer.consume(rank, offset, slot)?;
        self.rank.delay((slot.len() as u64).div_ceil(self.rate))
    }

    fn finish(&mut self) -> Result<()> {
        self.transfer.finish()
    }
}
