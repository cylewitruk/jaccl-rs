//! Conservative event scheduling. Only the earliest runnable rank may
//! change transport state. Equal virtual times break ties in rank order.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::mem;
use std::sync::{Arc, Condvar, Mutex};

use super::super::{Done, FakeBuf, deliver};
use super::{Fault, Post, Profile, Rank, Run, Scenario};
use crate::wire::FRAME_SIZE;
use crate::{Error, Result};

/// One clock per scenario run. Never hold the lock across user code.
pub struct Clock {
    state: Mutex<State>,
    changed: Condvar,
}

/// Virtual time is local to each rank. Completed transfers can accumulate
/// while the rank is copying bytes or polling a different queue.
#[derive(Default)]
struct Actor {
    now: u64,
    empty: HashSet<u32>,
    waiting: bool,
    finished: bool,
    events: Vec<Event>,
}

impl Actor {
    /// An empty poll cycle sleeps until a later completion on any local queue.
    fn ready(&self) -> Option<u64> {
        if self.finished {
            None
        } else if self.waiting {
            self.events.iter().find(|e| e.at > self.now).map(|e| e.at)
        } else {
            Some(self.now)
        }
    }

    /// Keep equal-time completions in submission order.
    fn schedule(&mut self, event: Event) {
        let i = self.events.partition_point(|e| e.at <= event.at);
        self.events.insert(i, event);
    }
}

/// A completion becomes observable at its delivery time.
struct Event {
    at: u64,
    qp: u32,
    frames: usize,
    done: Done,
}

/// One full-duplex cable has two independent serializers. Queue pairs
/// going in the same direction share the same serializer.
#[derive(Default)]
struct Direction {
    available: u64,
    count: usize,
}

/// Outstanding work on one directed queue pair, keyed by the sending end.
#[derive(Default)]
struct Pipe {
    sends: VecDeque<(usize, Arc<FakeBuf>, u64)>,
    receives: VecDeque<(u64, FakeBuf, u64)>,
    tx_frames: usize,
    rx_frames: usize,
}

/// All identifiers exposed in reports are ranks, never process-global QP IDs.
struct State {
    actors: Vec<Actor>,
    owners: HashMap<u32, usize>,
    pipes: HashMap<u32, Pipe>,
    directions: BTreeMap<(usize, usize), Direction>,
    scenario: Scenario,
    posts: Vec<Post>,
    turn: Option<usize>,
    expired: bool,
}

impl Clock {
    /// Rank zero starts. Setup uses only the fake side channel.
    pub fn new(scenario: &Scenario) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(State {
                actors: (0..scenario.size).map(|_| Actor::default()).collect(),
                owners: HashMap::new(),
                pipes: HashMap::new(),
                directions: BTreeMap::new(),
                scenario: scenario.clone(),
                posts: Vec::new(),
                turn: Some(0),
                expired: false,
            }),
            changed: Condvar::new(),
        })
    }

    /// Each operation yields to the next event, skipping idle simulated time.
    fn step<T>(&self, id: usize, poll: bool, f: impl FnOnce(&mut State) -> Result<T>) -> Result<T> {
        let state = self.state.lock().expect("clock poisoned");

        // Sleeping skips the rest of a busy-poll loop. A protocol that
        // does other work after another empty poll needs a different clock.
        if state.actors[id].waiting && !poll {
            return Err(Error::Transfer(
                "expected another poll after parking".into(),
            ));
        }

        let mut state = self
            .changed
            .wait_while(state, |s| s.turn.is_some_and(|r| r != id))
            .expect("clock poisoned");
        if state.turn.is_none() {
            let reason = if state.expired {
                "scenario exceeded its virtual deadline"
            } else {
                "simulation stalled without a future completion"
            };
            return Err(Error::TimedOut(reason.into()));
        }

        state.actors[id].waiting = false;
        let result = f(&mut state);
        state.advance();
        if state.turn != Some(id) {
            self.changed.notify_all();
        }
        result
    }

    /// Delay this rank while other ranks and transfers keep running.
    pub fn delay(&self, id: usize, ns: u64) -> Result<()> {
        self.step(id, false, |s| {
            let actor = &mut s.actors[id];
            actor.now = actor.now.checked_add(ns).ok_or_else(overflow)?;
            actor.empty.clear();
            Ok(())
        })
    }

    /// Collect the trace after joining all ranks.
    pub fn report<T>(&self, results: Vec<Result<T>>) -> Run<T> {
        let mut state = self.state.lock().expect("clock poisoned");
        Run {
            results,
            finish_ns: state.actors.iter().map(|a| a.now).collect(),
            posts: mem::take(&mut state.posts),
        }
    }

    /// Associate a newly allocated endpoint with its logical rank.
    pub fn port(self: &Arc<Self>, id: usize, qp: u32) -> Port {
        self.state
            .lock()
            .expect("clock poisoned")
            .owners
            .insert(qp, id);
        Port {
            id,
            clock: Arc::clone(self),
            qp,
            peer: 0,
        }
    }

    /// Hand off the turn even when the workload returns an error.
    pub fn finish(&self, id: usize) -> Result<()> {
        self.step(id, false, |s| {
            s.actors[id].finished = true;
            Ok(())
        })
    }
}

impl Drop for Rank {
    fn drop(&mut self) {
        // A panic or setup failure must not strand waiters.
        let mut state = self
            .clock
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.actors[self.id].finished {
            state.turn = None;
            self.clock.changed.notify_all();
        }
    }
}

/// A simulated endpoint on a fake link.
pub struct Port {
    id: usize,
    clock: Arc<Clock>,
    qp: u32,
    /// Remote queue pair after the standard destination exchange.
    pub peer: u32,
}

impl Port {
    /// Submit one local send, including loss and stall injection.
    pub fn send(&self, data: &Arc<FakeBuf>, tag: u64) -> Result<()> {
        self.clock.step(self.id, false, |s| {
            let edge = (self.id, s.owners[&self.peer]);
            let p = s.profile(edge);
            let frames = data.len().div_ceil(FRAME_SIZE);
            let pipe = s.pipes.entry(self.qp).or_default();
            reserve(&mut pipe.tx_frames, frames, p.frames)?;

            let dir = s.directions.entry(edge).or_default();
            dir.count += 1;
            let ordinal = dir.count;
            let fault = s.scenario.faults.get(&(edge.0, edge.1, ordinal)).copied();

            let actor = &mut s.actors[self.id];
            let posted = actor.now;
            actor.now = posted.checked_add(p.post_ns).ok_or_else(overflow)?;
            actor.empty.clear();
            pipe.sends.push_back((s.posts.len(), Arc::clone(data), tag));
            s.posts.push(Post {
                from: edge.0,
                to: edge.1,
                ordinal,
                bytes: data.len(),
                posted,
                receive_ready: None,
                start: None,
                completion: None,
                fault,
            });
            s.pair(self.qp, self.peer, edge, p)
        })
    }

    /// A receive can unblock older sends on this queue pair.
    pub fn receive(&self, buf: FakeBuf, tag: u64) -> Result<()> {
        self.clock.step(self.id, false, |s| {
            let edge = (s.owners[&self.peer], self.id);
            let p = s.profile(edge);
            let pipe = s.pipes.entry(self.peer).or_default();
            reserve(
                &mut pipe.rx_frames,
                buf.len().div_ceil(FRAME_SIZE),
                p.frames,
            )?;

            let actor = &mut s.actors[self.id];
            actor.now = actor.now.checked_add(p.post_ns).ok_or_else(overflow)?;
            actor.empty.clear();
            pipe.receives.push_back((actor.now, buf, tag));
            s.pair(self.peer, self.qp, edge, p)
        })
    }

    /// Permit one full sweep of empty queues before parking. Polling one
    /// queue must never prevent a completion on another from being observed.
    pub fn poll(&self, max: usize) -> Result<Vec<Done>> {
        self.clock.step(self.id, true, |s| {
            let actor = &mut s.actors[self.id];
            let mut ready = Vec::new();
            while ready.len() < max {
                let Some(i) = actor
                    .events
                    .iter()
                    .position(|e| e.at <= actor.now && e.qp == self.qp)
                else {
                    break;
                };
                let e = actor.events.remove(i);
                match e.done {
                    Done::Send(_) => {
                        s.pipes.get_mut(&self.qp).expect("send pipe").tx_frames -= e.frames;
                    }
                    Done::Recv(..) => {
                        s.pipes.get_mut(&self.peer).expect("receive pipe").rx_frames -= e.frames;
                    }
                }
                ready.push(e.done);
            }
            if ready.is_empty() {
                actor.waiting = !actor.empty.insert(self.qp);
            } else {
                actor.empty.clear();
            }
            Ok(ready)
        })
    }
}

/// Charge until the application consumes the completion.
fn reserve(used: &mut usize, frames: usize, limit: usize) -> Result<()> {
    if frames > limit - *used {
        return Err(Error::Transfer(
            "simulation queue frame budget exhausted".into(),
        ));
    }
    *used += frames;
    Ok(())
}

/// Reject unrepresentable schedules instead of wrapping the clock.
fn overflow() -> Error {
    Error::InvalidArgument("virtual time overflow".into())
}

impl State {
    /// Resolve overrides independently for each direction.
    fn profile(&self, edge: (usize, usize)) -> Profile {
        self.scenario
            .links
            .get(&edge)
            .copied()
            .unwrap_or(self.scenario.default)
    }

    /// Choose a unique successor regardless of OS thread scheduling.
    fn advance(&mut self) {
        let next = self
            .actors
            .iter()
            .enumerate()
            .filter_map(|(i, a)| Some((a.ready()?, i)))
            .min();
        let Some((at, id)) = next else {
            self.turn = None;
            return;
        };

        if let Some(limit) = self.scenario.deadline_ns
            && at > limit
        {
            self.expired = true;
            self.turn = None;
            for actor in &mut self.actors {
                if !actor.finished {
                    // now can be the end of a proposed delay. Only
                    // the interval through the deadline actually elapses.
                    actor.now = limit;
                }
            }
            return;
        }

        self.turn = Some(id);
        let actor = &mut self.actors[id];
        if actor.waiting {
            // Keep the parked flag until the rank re-enters poll.
            actor.now = at;
            actor.empty.clear();
        }
    }

    /// Match FIFO posts. A drop uses bandwidth and retires in send order,
    /// but leaves the remote receive available for the next send.
    fn pair(&mut self, tx: u32, rx: u32, edge: (usize, usize), p: Profile) -> Result<()> {
        let pipe = self.pipes.entry(tx).or_default();
        let dir = self.directions.entry(edge).or_default();
        while let Some(&(index, _, _)) = pipe.sends.front() {
            let post = &mut self.posts[index];
            let drop_send = post.fault == Some(Fault::Drop);
            let mut start = dir
                .available
                .max(post.posted.checked_add(p.post_ns).ok_or_else(overflow)?);
            if !drop_send {
                let Some(&(at, _, _)) = pipe.receives.front() else {
                    break;
                };
                post.receive_ready = Some(at);
                start = start.max(at);
            }

            if let Some(Fault::Delay(ns)) = post.fault {
                start = start.checked_add(ns).ok_or_else(overflow)?;
            }

            // Data and credit posts always include at least one frame.
            debug_assert_ne!(post.bytes, 0);
            let bits = (post.bytes as u64).checked_mul(8).ok_or_else(overflow)?;
            dir.available = start
                .checked_add(bits.div_ceil(p.gbps))
                .ok_or_else(overflow)?;
            let at = dir
                .available
                .checked_add(p.latency_ns)
                .ok_or_else(overflow)?;
            post.start = Some(start);
            post.completion = Some(at);

            let (_, data, tag) = pipe.sends.pop_front().expect("queued send");
            self.actors[edge.0].schedule(Event {
                at,
                qp: tx,
                frames: data.len().div_ceil(FRAME_SIZE),
                done: Done::Send(tag),
            });
            if !drop_send {
                let (_, buf, tag) = pipe.receives.pop_front().expect("matched receive");
                self.actors[edge.1].schedule(Event {
                    at,
                    qp: rx,
                    frames: buf.len().div_ceil(FRAME_SIZE),
                    done: deliver(&data, buf, tag),
                });
            }
        }
        Ok(())
    }
}

/// A future poll loop that tries to submit work after parking must
/// report the violated scheduling assumption instead of skewing time.
#[test]
fn parked_rank_must_poll_again() {
    let scenario = Scenario::new(2, super::Topology::Ring, Profile::new(40, 100));
    let clock = Clock::new(&scenario);
    let port = clock.port(0, 1);
    assert!(port.poll(1).unwrap().is_empty());
    assert!(port.poll(1).unwrap().is_empty());
    std::assert_matches!(clock.delay(0, 1), Err(Error::Transfer(_)));
}
