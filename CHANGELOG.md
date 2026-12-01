# Changelog

Changes to `jaccl-rs` and `jaccl-rs-ffi`, which are released together.

## [Unreleased]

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
