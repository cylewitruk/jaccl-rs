//! Unofficial Rust-native port of MLX's JACCL: collective communication
//! (all-reduce, all-gather, send/recv) for Apple silicon Macs over RDMA on
//! Thunderbolt 5 (macOS 26.2+), wire-compatible with JACCL. Not affiliated
//! with Apple or MLX.
//!
//! Built on [`librdma-rs`](https://github.com/cylewitruk/librdma-rs), which provides the verbs bindings and buffer
//! ownership; this crate adds JACCL's connection setup, message framing and
//! collective algorithms.
//!
//! **Status:** scaffold only; nothing is implemented yet.
