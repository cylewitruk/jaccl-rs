# jaccl-rs

Unofficial Rust-native port of MLX's JACCL: collective communication (all-reduce, all-gather,
send/recv) for Apple silicon Macs over RDMA on Thunderbolt 5 (macOS 26.2+). Wire-compatible with
JACCL, built on [librdma-rs](https://github.com/cylewitruk/librdma-rs), with zero-copy buffer
handling and no C++ toolchain.

> **Unofficial.** Not affiliated with, endorsed by or supported by Apple or the MLX project.

**Status:** scaffold; nothing is implemented yet.

## Requirements

- macOS 26.2 or later on Apple silicon, with Thunderbolt 5 RDMA enabled between the hosts. See
  Apple's [TN3205][tn3205].
- Rust 1.100.1 (pinned in `rust-toolchain.toml`).

## Building

`librdma-rs` is a path dependency until it is published, so check it out next to this
repository:

```text
.
├── jaccl-rs/
└── librdma-rs/
```

```bash
cargo nextest run
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option.

jaccl-rs is derived from MLX's JACCL, which is MIT-licensed; see [NOTICE](NOTICE).

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion
in the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above,
without any additional terms or conditions.

[tn3205]: https://developer.apple.com/documentation/technotes/tn3205-low-latency-communication-with-rdma-over-thunderbolt
