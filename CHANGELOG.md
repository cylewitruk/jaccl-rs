# Changelog

Changes to `jaccl-rs` and `jaccl-rs-ffi`, which are released together.

## [Unreleased]

## [0.4.0-rc.2](https://github.com/cylewitruk/jaccl-rs/compare/v0.4.0-rc.1...v0.4.0-rc.2) - 2026-12-25

### Added

- host a channel set's coordinator on a bound listener ([#70](https://github.com/cylewitruk/jaccl-rs/pull/70))

### Documentation

- select matching prerelease versions and retain stable upgrade notes ([#68](https://github.com/cylewitruk/jaccl-rs/pull/68))

### Breaking changes

- Custom `Link` implementations now require `frozen_bytes`. On Linux, `RdmaLink` no longer implements `UnwindSafe` or `RefUnwindSafe`. With the `fake` feature, `fake::FakeBuf` is now a type alias. Its import path is unchanged. ([#55](https://github.com/cylewitruk/jaccl-rs/pull/55))

### Upgrade notes

- If you pinned a release candidate, update every rank to the same stable version when promoting and build the C library and header from that tag. ([#68](https://github.com/cylewitruk/jaccl-rs/pull/68))

- [#55](https://github.com/cylewitruk/jaccl-rs/pull/55)

  - Implement `fn frozen_bytes(buf: &Self::Frozen) -> &[u8]` on custom providers. Return the entire frozen buffer as a read-only slice, including while a send is in flight. Built-in providers already do this.
  - If you catch panics on Linux, keep the link outside the closure or create and drop it inside the closure. Avoid reusing a link after a panic.
  - For mixed Linux and macOS groups, upgrade all ranks together and install the [compatible Linux driver](https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536) on each Linux host.
## [0.4.0-rc.1](https://github.com/cylewitruk/jaccl-rs/compare/v0.3.1...v0.4.0-rc.1) - 2026-12-20

### Added

- receive and gather directly into uninitialized output buffers ([#50](https://github.com/cylewitruk/jaccl-rs/pull/50))
- route collectives and cooperative transfers over sparse graphs ([#47](https://github.com/cylewitruk/jaccl-rs/pull/47))
- expose registered channels, streaming gather and typed reductions in C ([#46](https://github.com/cylewitruk/jaccl-rs/pull/46))
- support Linux Thunderbolt RDMA over the tb_uc service ([#44](https://github.com/cylewitruk/jaccl-rs/pull/44))
- acknowledge collective shutdown and retry TCP store connections ([#42](https://github.com/cylewitruk/jaccl-rs/pull/42))
- simulate collective transfers with deterministic virtual time ([#62](https://github.com/cylewitruk/jaccl-rs/pull/62))
- negotiate sequencing to detect lost collective transfers ([#61](https://github.com/cylewitruk/jaccl-rs/pull/61))
- route asynchronous channels and support local router placement ([#48](https://github.com/cylewitruk/jaccl-rs/pull/48))
- [**breaking**] stream all-gather through registered slots and support device memory ([#45](https://github.com/cylewitruk/jaccl-rs/pull/45))

### Changed

- remove the credit fallback for large two-rank streaming gathers ([#64](https://github.com/cylewitruk/jaccl-rs/pull/64))
- extend credit-free streaming all-gather on two-rank rings ([#63](https://github.com/cylewitruk/jaccl-rs/pull/63))
- reuse channel buffers and bound reply polling ([#43](https://github.com/cylewitruk/jaccl-rs/pull/43))
- avoid redundant local copies in mesh all-reduce ([#38](https://github.com/cylewitruk/jaccl-rs/pull/38))

### Documentation

- install the Linux driver and include upgrade notes in releases ([#55](https://github.com/cylewitruk/jaccl-rs/pull/55))

### Fixed

- detect dropped channel messages and add a collective control barrier ([#60](https://github.com/cylewitruk/jaccl-rs/pull/60))
- restore default macOS builds and verify release packages ([#52](https://github.com/cylewitruk/jaccl-rs/pull/52))
- report peer disconnects consistently across channel control threads ([#51](https://github.com/cylewitruk/jaccl-rs/pull/51))

### Breaking changes

- Custom `Link` implementations now require `frozen_bytes`. On Linux, `RdmaLink` no longer implements `UnwindSafe` or `RefUnwindSafe`. With the `fake` feature, `fake::FakeBuf` is now a type alias. Its import path is unchanged. ([#55](https://github.com/cylewitruk/jaccl-rs/pull/55))

### Upgrade notes

- [#55](https://github.com/cylewitruk/jaccl-rs/pull/55)

  - Implement `fn frozen_bytes(buf: &Self::Frozen) -> &[u8]` on custom providers. Return the entire frozen buffer as a read-only slice, including while a send is in flight. Built-in providers already do this.
  - If you catch panics on Linux, keep the link outside the closure or create and drop it inside the closure. Avoid reusing a link after a panic.
  - For mixed Linux and macOS groups, upgrade all ranks together and install the [compatible Linux driver](https://github.com/cylewitruk/linux-thunderbolt-rdma/tree/726369b51582ef615c213479f34f714142706536) on each Linux host.

## [0.3.1](https://github.com/cylewitruk/jaccl-rs/compare/v0.3.0...v0.3.1) - 2026-12-16

### Changed

- reduce channel and collective allocations and clarify setup errors ([#33](https://github.com/cylewitruk/jaccl-rs/pull/33))
- eliminate single-frame ring allocations and expand benchmark coverage and documentation ([#32](https://github.com/cylewitruk/jaccl-rs/pull/32))
- streamline mesh and ring collectives and benchmark against MLX ([#28](https://github.com/cylewitruk/jaccl-rs/pull/28))
- prefetch the tail of two-rank mesh receives and balance benchmark trials ([#35](https://github.com/cylewitruk/jaccl-rs/pull/35))
- Validate collective receive lengths and clear empty ring slices ([#31](https://github.com/cylewitruk/jaccl-rs/pull/31))
- query the queue pair after a stall on the next empty poll, not in the poll that delivers ([#11](https://github.com/cylewitruk/jaccl-rs/pull/11))

### Fixed

- keep the fake queue-pair check stage test-only ([#14](https://github.com/cylewitruk/jaccl-rs/pull/14))

## [0.3.0](https://github.com/cylewitruk/jaccl-rs/compare/v0.2.1...v0.3.0) - 2026-12-04

### Added

- [**breaking**] zero-copy channel messages over registered memory ([#7](https://github.com/cylewitruk/jaccl-rs/pull/7))
- add pluggable edge transports and shared failure domains for channels
- open channels to several peers as one agreed set through a pluggable bootstrap store
- connect channels between any two processes over a pluggable control stream
- write channel replies straight into the caller's buffer
- [**breaking**] send channel messages of any size as segments, with a confirmed close
- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate

## [0.2.1](https://github.com/cylewitruk/jaccl-rs/compare/v0.2.0...v0.2.1) - 2026-12-01

### Added

- write channel replies straight into the caller's buffer
- [**breaking**] send channel messages of any size as segments, with a confirmed close
- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate

## [0.2.0](https://github.com/cylewitruk/jaccl-rs/compare/v0.1.2...v0.2.0) - 2026-12-01

### Added

- [**breaking**] send channel messages of any size as segments, with a confirmed close
- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate

## [0.1.2](https://github.com/cylewitruk/jaccl-rs/compare/v0.1.1...v0.1.2) - 2026-12-01

### Added

- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate

### Changed

- run extra wires on persistent workers and split the gather copy per wire

## [0.1.1](https://github.com/cylewitruk/jaccl-rs/compare/v0.1.0...v0.1.1) - 2026-12-01

### Added

- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate

## [0.1.0](https://github.com/cylewitruk/jaccl-rs/releases/tag/v0.1.0) - 2026-12-01

### Added

- add a point-to-point message channel with credit-based flow control
- add cancellation, the abort channel and a C ABI crate
- add benchmark example and MLX counterpart
- add hardware smoke example and MLX peer script
- port JACCL mesh and ring collectives on librdma-rs
- add JACCL wire format, TCP side channel, config and element types

### Changed

- Initial commit

### Fixed

- address review findings in staging, ring splits, setup and init
