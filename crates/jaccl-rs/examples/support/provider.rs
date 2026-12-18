//! Allocation policy for hardware runs.
use jaccl_rs::RdmaBackend;

use std::env;

/// Select the allocation mode independently on each rank.
pub fn provider() -> jaccl_rs::Result<RdmaBackend> {
    Ok(RdmaBackend::new()?.with_mapped_buffers(env::var_os("JACCL_MAPPED").is_some()))
}
