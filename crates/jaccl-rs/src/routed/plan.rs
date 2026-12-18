//! Compile graph dependencies into per-rank work, with no wire headers.

use std::collections::VecDeque;

use crate::{Config, Error, Result};

/// Local edges of one breadth-first tree.
#[derive(Clone, Default)]
pub struct Tree {
    /// Upstream rank, absent at the root.
    pub parent: Option<usize>,
    /// Downstream peers in rank order, also the local fold order.
    pub children: Vec<usize>,
    /// Optional simultaneous exchange across the central edge. Both
    /// ends evaluate the center's half first, even for floating-point ties.
    pub exchange: Option<Exchange>,
    /// First downstream hop for each reachable descendant.
    pub next: Vec<Option<usize>>,
}

/// The last two partials of an edge-centered reduction.
#[derive(Clone, Copy)]
pub struct Exchange {
    /// Opposite endpoint.
    pub peer: usize,
    /// Whether this endpoint owns the first operand.
    pub left: bool,
}

/// One directed edge of a source's broadcast tree.
#[derive(Clone, Copy)]
pub struct Hop {
    /// Rank that contributed the bytes.
    pub origin: usize,
    /// Other end of this edge.
    pub peer: usize,
}

/// One send and receive at most per neighbour. Receives in this wave
/// may feed sends starting in the next wave.
#[derive(Default)]
pub struct Wave {
    /// Outgoing broadcasts.
    pub sends: Vec<Hop>,
    /// Incoming broadcasts.
    pub receives: Vec<Hop>,
}

/// Where an outgoing broadcast can read the original payload.
#[derive(Clone, Copy)]
pub enum Payload {
    /// Produced once into the first outgoing slot.
    Local,
    /// Still in the previous wave's receive slot.
    Incoming(usize),
    /// Slower branches need the bytes after the receive slot is recycled.
    Saved(usize),
}

/// A rank's schedule, built before any queue pair is opened.
pub struct Plan {
    /// One tree per possible source or reduction owner.
    pub trees: Vec<Tree>,
    /// Centered all-reduce tree.
    pub reduction: Tree,
    /// Headerless all-gather schedule.
    pub waves: Vec<Wave>,
    /// Storage per broadcast origin.
    pub payloads: Vec<Payload>,
    /// Number of spill buffers for contended branches.
    pub saved: usize,
}

/// Parent and depth of every rank, visiting equal-cost neighbours by rank.
fn traverse(edges: &[Vec<usize>], root: usize) -> Result<(Vec<usize>, Vec<usize>)> {
    let mut parent = vec![usize::MAX; edges.len()];
    let mut depth = vec![0; edges.len()];
    let mut queue = VecDeque::from([root]);
    parent[root] = root;
    while let Some(node) = queue.pop_front() {
        for &peer in &edges[node] {
            if parent[peer] == usize::MAX {
                parent[peer] = node;
                depth[peer] = depth[node] + 1;
                queue.push_back(peer);
            }
        }
    }
    if parent.contains(&usize::MAX) {
        return Err(Error::Config("disconnected routing graph".into()));
    }
    Ok((parent, depth))
}

/// If every deepest leaf is under the same child, cutting that edge
/// saves a hop. Both halves finish after one full-duplex exchange.
fn reduction_tree(
    edges: &[Vec<usize>],
    trees: &[Tree],
    rank: usize,
    (radius, root): (usize, usize),
) -> Result<Tree> {
    let (parent, depth) = traverse(edges, root)?;
    let mut branches =
        depth
            .iter()
            .enumerate()
            .filter(|&(_, d)| *d == radius)
            .map(|(mut node, _)| {
                while parent[node] != root {
                    node = parent[node];
                }
                node
            });
    let mut tree = trees[root].clone();
    let child = branches.next().expect("nonempty tree");
    if branches.all(|node| node == child) {
        if rank == root {
            tree.children.retain(|&peer| peer != child);
            tree.exchange = Some(Exchange {
                peer: child,
                left: true,
            });
        } else if rank == child {
            tree.parent = None;
            tree.exchange = Some(Exchange {
                peer: root,
                left: false,
            });
        }
    }
    Ok(tree)
}

impl Plan {
    /// Schedule every directed edge in increasing depth, then origin order.
    /// Each depth starts after the busiest edge at the previous depth.
    pub fn new(config: &Config) -> Result<Self> {
        let n = config.size();
        let rank = config.rank();
        let mut edges = vec![Vec::new(); n];
        for (src, row) in edges.iter_mut().enumerate() {
            for dst in 0..n {
                if config.device(src, dst).is_some() {
                    if src == dst || config.device(dst, src).is_none() {
                        return Err(Error::Config(
                            "routing needs symmetric edges without loops".into(),
                        ));
                    }
                    row.push(dst);
                }
            }
        }
        if n < 2 {
            return Err(Error::Config("routing needs at least two ranks".into()));
        }

        let mut trees = Vec::with_capacity(n);
        let mut center = (usize::MAX, 0);
        let mut levels = vec![Vec::new(); n - 1];
        for root in 0..n {
            let (parent, depth) = traverse(&edges, root)?;
            center = center.min((depth.iter().copied().max().unwrap_or(0), root));
            let mut tree = Tree {
                parent: (rank != root).then_some(parent[rank]),
                next: vec![None; n],
                ..Tree::default()
            };
            for dst in 0..n {
                if dst == root {
                    continue;
                }
                levels[depth[dst] - 1].push((root, parent[dst], dst));
                if parent[dst] == rank {
                    tree.children.push(dst);
                }
                let mut node = dst;
                while depth[node] > depth[rank] + 1 {
                    node = parent[node];
                }
                if parent[node] == rank {
                    tree.next[dst] = Some(node);
                }
            }
            trees.push(tree);
        }

        let mut waves = Vec::new();
        let mut positions = vec![0; n];
        let mut last = vec![0; n];
        let mut free = vec![vec![0; n]; n];
        for level in levels {
            let start = waves.len();
            for (origin, src, dst) in level {
                let index = start.max(free[src][dst]);
                free[src][dst] = index + 1;
                if index == waves.len() {
                    waves.push(Wave::default());
                }
                if src == rank {
                    waves[index].sends.push(Hop { origin, peer: dst });
                    last[origin] = index;
                } else if dst == rank {
                    waves[index].receives.push(Hop { origin, peer: src });
                    positions[origin] = index;
                }
            }
        }
        let mut saved = 0;
        let payloads = trees
            .iter()
            .enumerate()
            .map(|(origin, tree)| match tree.parent {
                None => Payload::Local,
                Some(peer) if last[origin] <= positions[origin] + 1 => Payload::Incoming(peer),
                Some(_) => {
                    saved += 1;
                    Payload::Saved(saved - 1)
                }
            })
            .collect();
        let reduction = reduction_tree(&edges, &trees, rank, center)?;
        Ok(Self {
            trees,
            reduction,
            waves,
            payloads,
            saved,
        })
    }
}
