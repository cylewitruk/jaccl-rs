//! Compare a GPU read from a leased receive slot with a CPU copy to shared
//! Metal storage. See `docs/benchmarking.md` for setup and payload sizes.

#[cfg(not(target_os = "macos"))]
fn main() {
    eprintln!("This example requires Metal on macOS");
}

#[cfg(target_os = "macos")]
include!("run.rs");
