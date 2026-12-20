//! Group configuration: rank, device connectivity and coordinator, as
//! JACCL reads them.

use std::time::Duration;
use std::{env, fs};

use serde_json::Value;

use crate::error::{Error, Result};

/// The device connectivity matrix: `devices[src][dst]` lists the RDMA
/// devices rank `src` reaches rank `dst` through (empty on the diagonal).
pub type Devices = Vec<Vec<Vec<String>>>;

/// Credit-free streaming schedule offered by a two-rank ring with all size classes.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum StreamWindow {
    /// Prepost the whole exchange through 64 KiB per rank.
    #[default]
    Standard,
    /// Experimental. Use both slots per direction for up to 2,097,120 bytes per rank.
    Extended,
}

/// How to form a group.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Config {
    rank: usize,
    devices: Devices,
    coordinator: Option<String>,
    prefer_ring: bool,
    routed: bool,
    stream_window: StreamWindow,
    setup_timeout: Option<Duration>,
    abort_channel: bool,
}

/// The first set variable of `names`.
fn var(names: [&str; 2]) -> Option<String> {
    names.into_iter().find_map(|name| env::var(name).ok())
}

impl Config {
    /// Rank `rank` of a group with connectivity `devices`, which must be
    /// square.
    pub fn new(rank: usize, devices: Devices) -> Result<Self> {
        let size = devices.len();
        if let Some((row, cols)) = devices
            .iter()
            .enumerate()
            .find(|(_, row)| row.len() != size)
        {
            return Err(Error::Config(format!(
                "the full connectivity matrix should be provided but there are {size} rows and row {row} has {} columns",
                cols.len()
            )));
        }
        if rank >= size {
            return Err(Error::Config(format!(
                "rank {rank} out of range for {size} ranks"
            )));
        }
        Ok(Self {
            rank,
            devices,
            coordinator: None,
            prefer_ring: false,
            routed: false,
            stream_window: StreamWindow::Standard,
            setup_timeout: None,
            abort_channel: false,
        })
    }

    /// Reads JACCL's environment variables:
    ///
    /// - `JACCL_RANK` / `MLX_RANK`: this rank (default 0);
    /// - `JACCL_IBV_DEVICES` / `MLX_IBV_DEVICES`: path to the device JSON
    ///   (see [`parse_devices`](Self::parse_devices));
    /// - `JACCL_COORDINATOR` / `MLX_JACCL_COORDINATOR`: rank 0's `ip:port`;
    /// - `JACCL_RING` / `MLX_JACCL_RING`: if set, prefer a ring;
    /// - `JACCL_RS_ROUTED`: if set, use the sparse, jaccl-rs-only protocol.
    pub fn from_env() -> Result<Self> {
        let rank = match var(["JACCL_RANK", "MLX_RANK"]) {
            Some(rank) => rank
                .trim()
                .parse()
                .map_err(|_| Error::Config(format!("invalid rank {rank:?}")))?,
            None => 0,
        };
        let path = var(["JACCL_IBV_DEVICES", "MLX_IBV_DEVICES"]).ok_or_else(|| {
            Error::Config("no device file (JACCL_IBV_DEVICES/MLX_IBV_DEVICES)".into())
        })?;
        let json =
            fs::read_to_string(&path).map_err(|error| Error::Config(format!("{path}: {error}")))?;
        let mut config = Self::new(rank, Self::parse_devices(&json)?)?;
        config.coordinator = var(["JACCL_COORDINATOR", "MLX_JACCL_COORDINATOR"]);
        config.prefer_ring = var(["JACCL_RING", "MLX_JACCL_RING"]).is_some();
        config.routed = env::var_os("JACCL_RS_ROUTED").is_some();
        Ok(config)
    }

    /// Parses JACCL's device file: an array with one array per rank, whose
    /// entry `dst` is `null`, a device name or an array of names.
    pub fn parse_devices(json: &str) -> Result<Devices> {
        let invalid = |what: &str| Error::Config(format!("device file: {what}"));
        let root: Value =
            serde_json::from_str(json).map_err(|error| invalid(&error.to_string()))?;
        let rows = root
            .as_array()
            .ok_or_else(|| invalid("should start with an array"))?;
        rows.iter()
            .enumerate()
            .map(|(rank, row)| {
                let row = row
                    .as_array()
                    .ok_or_else(|| invalid("should have an array of arrays"))?;
                if row.len() != rows.len() {
                    return Err(invalid(&format!(
                        "rank {rank} lists {} of {} ranks",
                        row.len(),
                        rows.len()
                    )));
                }
                row.iter()
                    .map(|names| match names {
                        Value::Null => Ok(Vec::new()),
                        Value::String(name) => Ok(vec![name.clone()]),
                        Value::Array(names) => names
                            .iter()
                            .map(|name| name.as_str().map(str::to_owned))
                            .collect::<Option<_>>()
                            .ok_or_else(|| invalid("device names should be strings")),
                        _ => Err(invalid(
                            "device names should be null, a string or an array of strings",
                        )),
                    })
                    .collect()
            })
            .collect()
    }

    /// Sets rank 0's `ip:port` for the TCP side channel.
    #[must_use]
    pub fn with_coordinator(mut self, coordinator: impl Into<String>) -> Self {
        self.coordinator = Some(coordinator.into());
        self
    }

    /// Prefers a ring to a mesh when the devices form both.
    #[must_use]
    pub fn with_prefer_ring(mut self, prefer: bool) -> Self {
        self.prefer_ring = prefer;
        self
    }

    /// Select the streaming schedule for a two-rank ring with all size classes.
    /// Use [`with_prefer_ring(true)`](Self::with_prefer_ring) to select a ring
    /// over a mesh. Both sequenced peers must agree. Legacy peers retain credits.
    #[must_use]
    pub fn with_stream_window(mut self, window: StreamWindow) -> Self {
        self.stream_window = window;
        self
    }

    /// Streaming schedule to offer at setup.
    pub fn stream_window(&self) -> StreamWindow {
        self.stream_window
    }

    /// Select cooperative shortest-path routing on a connected, symmetric
    /// device matrix. Overrides ring preference. All ranks must opt in.
    #[must_use]
    pub fn with_routing(mut self, enabled: bool) -> Self {
        self.routed = enabled;
        self
    }

    /// Whether to plan routes and sparse collectives at setup.
    pub fn routed(&self) -> bool {
        self.routed
    }

    /// Bounds [`init`](crate::init): connecting to the coordinator, the
    /// address exchange and the abort channel handshake fail with
    /// [`Error::TimedOut`] once `timeout` has passed. By default, as in
    /// JACCL, setup waits for every rank.
    #[must_use]
    pub fn with_setup_timeout(mut self, timeout: Option<Duration>) -> Self {
        self.setup_timeout = timeout;
        self
    }

    /// Keeps the TCP side channel open after [`init`](crate::init) to
    /// carry aborts: a rank's abort, timeout or failure, or its process
    /// exiting, aborts every rank, waking calls blocked in collectives.
    ///
    /// A jaccl-rs extension: every rank must enable it, so it can't be used
    /// with MLX ranks. Setup then waits for every rank's handshake, bounded
    /// by the [setup timeout](Self::with_setup_timeout).
    #[must_use]
    pub fn with_abort_channel(mut self, enabled: bool) -> Self {
        self.abort_channel = enabled;
        self
    }

    /// This rank.
    pub fn rank(&self) -> usize {
        self.rank
    }

    /// Number of ranks.
    pub fn size(&self) -> usize {
        self.devices.len()
    }

    /// Rank 0's side channel address, if set.
    pub fn coordinator(&self) -> Option<&str> {
        self.coordinator.as_deref()
    }

    /// Whether a ring is preferred.
    pub fn prefer_ring(&self) -> bool {
        self.prefer_ring
    }

    /// The bound on setup, if any.
    pub fn setup_timeout(&self) -> Option<Duration> {
        self.setup_timeout
    }

    /// Whether the abort channel is enabled.
    pub fn abort_channel(&self) -> bool {
        self.abort_channel
    }

    /// Whether every pair of ranks is connected.
    pub fn is_valid_mesh(&self) -> bool {
        let size = self.size();
        size >= 2
            && (0..size)
                .all(|src| (0..size).all(|dst| (src == dst) == self.devices[src][dst].is_empty()))
    }

    /// Whether every rank reaches both ring neighbours through the same
    /// number of devices (at least one).
    pub fn is_valid_ring(&self) -> bool {
        let size = self.size();
        if size < 2 {
            return false;
        }
        let conns = self.devices[0][1].len();
        conns > 0
            && (0..size).all(|src| {
                let (left, right) = neighbours(src, size);
                self.devices[src][left].len() == conns && self.devices[src][right].len() == conns
            })
    }

    /// The first device rank `src` reaches rank `dst` through, if any.
    pub fn device(&self, src: usize, dst: usize) -> Option<&str> {
        self.devices.get(src)?.get(dst)?.first().map(String::as_str)
    }

    /// This rank's mesh devices: `[wire][peer]`, empty for this rank. The
    /// wire count is the fewest devices between any pair.
    pub fn mesh_connectivity(&self) -> Result<Vec<Vec<String>>> {
        if !self.is_valid_mesh() {
            return Err(Error::Config("the devices do not form a valid mesh".into()));
        }
        let size = self.size();
        let wires = (0..size)
            .flat_map(|src| {
                (0..size)
                    .filter(move |&dst| dst != src)
                    .map(move |dst| (src, dst))
            })
            .map(|(src, dst)| self.devices[src][dst].len())
            .min()
            .unwrap_or(0);
        Ok((0..wires)
            .map(|wire| {
                (0..size)
                    .map(|dst| {
                        if dst == self.rank {
                            String::new()
                        } else {
                            self.devices[self.rank][dst][wire].clone()
                        }
                    })
                    .collect()
            })
            .collect())
    }

    /// This rank's ring devices: towards the left and the right neighbour.
    pub fn ring_connectivity(&self) -> Result<(Vec<String>, Vec<String>)> {
        if !self.is_valid_ring() {
            return Err(Error::Config("the devices do not form a valid ring".into()));
        }
        let (left, right) = neighbours(self.rank, self.size());
        Ok((
            self.devices[self.rank][left].clone(),
            self.devices[self.rank][right].clone(),
        ))
    }
}

/// The left and right neighbours of `rank` in a ring of `size`.
pub fn neighbours(rank: usize, size: usize) -> (usize, usize) {
    ((rank + size - 1) % size, (rank + 1) % size)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TWO: &str = r#"[[null, "rdma_en1"], [["rdma_en2", "rdma_en3"], null]]"#;

    #[test]
    fn parses_jaccl_device_files() {
        let devices = Config::parse_devices(TWO).unwrap();
        assert_eq!(devices[0][1], ["rdma_en1"]);
        assert_eq!(devices[1][0], ["rdma_en2", "rdma_en3"]);
        assert_eq!(devices[0][0], Vec::<String>::new());
        assert!(Config::parse_devices("{}").is_err());
        assert!(Config::parse_devices("[[null]]").is_ok());
        assert!(Config::parse_devices("[[null, 1], [null, null]]").is_err());
        assert!(Config::parse_devices("[[null], [null, null]]").is_err());
    }

    #[test]
    fn mesh_uses_the_fewest_wires() {
        let config = Config::new(1, Config::parse_devices(TWO).unwrap()).unwrap();
        assert!(config.is_valid_mesh());
        assert_eq!(config.mesh_connectivity().unwrap(), [["rdma_en2", ""]]);
        // Rank 0 lists one device for rank 1 and rank 1 two for rank 0.
        assert!(!config.is_valid_ring());
    }

    #[test]
    fn rings_need_matching_neighbours() {
        let d = |names: &[&str]| {
            names
                .iter()
                .map(|&name| name.to_owned())
                .collect::<Vec<_>>()
        };
        let devices = vec![
            vec![d(&[]), d(&["a"]), d(&["b"])],
            vec![d(&["c"]), d(&[]), d(&["e"])],
            vec![d(&["f"]), d(&["g"]), d(&[])],
        ];
        let config = Config::new(1, devices).unwrap();
        assert!(config.is_valid_ring());
        assert_eq!(config.ring_connectivity().unwrap(), (d(&["c"]), d(&["e"])));
        assert!(Config::new(3, Vec::new()).is_err());
    }
}
