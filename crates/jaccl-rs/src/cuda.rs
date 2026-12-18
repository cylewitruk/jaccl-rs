//! Stream-ordered transfers through reusable CUDA page-locked host memory.

use std::ffi::c_void;
use std::ptr::{self, NonNull};
use std::sync::OnceLock;

use libloading::Library;

use crate::wire::MAX_BUFFER_SIZE;
use crate::{Error, Result, Sink, Source};

type Stream = *mut c_void;
type Host = *mut c_void;

/// Loaded once. CUDA is optional at runtime and absent on CPU-only machines.
struct Driver {
    alloc: unsafe extern "C" fn(*mut Host, usize) -> i32,
    free: unsafe extern "C" fn(Host) -> i32,
    download: unsafe extern "C" fn(Host, u64, usize, Stream) -> i32,
    upload: unsafe extern "C" fn(u64, *const c_void, usize, Stream) -> i32,
    sync: unsafe extern "C" fn(Stream) -> i32,
    _library: Library,
}

impl Driver {
    /// Resolve the 64-bit Driver API, with the library retained for all symbols.
    unsafe fn load() -> std::result::Result<Self, libloading::Error> {
        // SAFETY: caller provides a trusted NVIDIA driver. Signatures match
        // cuda.h on 64-bit Linux, including the versioned size_t entry points.
        unsafe {
            let library = Library::new("libcuda.so.1")?;
            Ok(Self {
                alloc: *library.get(b"cuMemAllocHost_v2")?,
                free: *library.get(b"cuMemFreeHost")?,
                download: *library.get(b"cuMemcpyDtoHAsync_v2")?,
                upload: *library.get(b"cuMemcpyHtoDAsync_v2")?,
                sync: *library.get(b"cuStreamSynchronize")?,
                _library: library,
            })
        }
    }
}

/// Experimental CUDA adapter for a borrowed device address and stream.
///
/// Construct once and reuse on the CUDA context thread. Transfers use
/// pinned host memory and require no `PCIe` peer access. The adapter
/// never converts a GPU address to a host reference.
///
/// Tests use a CPU stand-in for the CUDA driver. GPU validation is pending.
pub struct CudaBuffer {
    driver: &'static Driver,
    device: u64,
    bytes: usize,
    stream: Stream,
    scratch: Option<NonNull<c_void>>,
    chunk: usize,
    /// Number of scratch halves still referenced by queued uploads.
    pending: usize,
}

impl CudaBuffer {
    /// Wrap an existing CUDA allocation. The driver and context must already
    /// be initialized. The pinned allocation is bounded by two maximum slots.
    ///
    /// # Safety
    ///
    /// Load only a trusted CUDA driver. Keep this context current, the
    /// stream valid and the device range allocated until drop. Order all
    /// access on this stream, including producer work before a read. Read
    /// only initialized bytes. On a CUDA failure, stop using the affected
    /// allocation until the context is known quiescent.
    pub unsafe fn from_raw(device: u64, bytes: usize, stream: Stream) -> Result<Self> {
        static DRIVER: OnceLock<std::result::Result<Driver, libloading::Error>> = OnceLock::new();
        if device == 0 || bytes == 0 || device.checked_add(bytes as u64).is_none() {
            return Err(Error::InvalidArgument("invalid CUDA range".into()));
        }
        // SAFETY: the caller guarantees the driver's provenance.
        let driver = DRIVER
            .get_or_init(|| unsafe { Driver::load() })
            .as_ref()
            .map_err(|e| Error::Config(format!("CUDA driver: {e}")))?;
        Self::allocate(driver, device, bytes, stream)
    }

    /// Keep two disjoint pinned chunks alive across all transfers.
    fn allocate(
        driver: &'static Driver,
        device: u64,
        bytes: usize,
        stream: Stream,
    ) -> Result<Self> {
        let chunk = bytes.min(MAX_BUFFER_SIZE);
        let mut host = ptr::null_mut();
        // SAFETY: the caller owns the current context and host is writable.
        let rc = unsafe { (driver.alloc)(&raw mut host, 2 * chunk) };
        let scratch = NonNull::new(host)
            .filter(|_| rc == 0)
            .ok_or_else(|| Error::Transfer(format!("cuMemAllocHost failed ({rc})")))?;
        Ok(Self {
            driver,
            device,
            bytes,
            stream,
            scratch: Some(scratch),
            chunk,
            pending: 0,
        })
    }

    /// Check the entire operation before scheduling its first chunk.
    fn range(&self, offset: usize, len: usize) -> Result<NonNull<c_void>> {
        if offset.checked_add(len).is_none_or(|end| end > self.bytes) {
            return Err(Error::InvalidArgument("transfer outside CUDA range".into()));
        }
        self.scratch
            .ok_or_else(|| Error::Transfer("CUDA stream failed".into()))
    }

    /// A failed fence cannot establish that the driver released the pages.
    fn fence(&mut self, posted: i32) -> Result<()> {
        // SAFETY: the caller keeps the stream and context alive.
        let synced = unsafe { (self.driver.sync)(self.stream) };
        self.pending = 0;
        if synced != 0 || posted != 0 {
            if synced != 0 {
                self.scratch = None;
            }
            return Err(Error::Transfer(format!(
                "CUDA transfer failed (post {posted}, sync {synced})"
            )));
        }
        Ok(())
    }
}

impl Source for CudaBuffer {
    fn byte_len(&self) -> usize {
        self.bytes
    }

    fn read_into(&mut self, offset: usize, dst: &mut [u8]) -> Result<()> {
        self.finish()?;
        let host = self.range(offset, dst.len())?;
        for (i, part) in dst.chunks_mut(self.chunk).enumerate() {
            let device = self.device + (offset + i * self.chunk) as u64;
            // SAFETY: both ranges cover part.len() and the stream is live.
            let rc =
                unsafe { (self.driver.download)(host.as_ptr(), device, part.len(), self.stream) };
            self.fence(rc)?;
            // SAFETY: completion initialized this disjoint pinned source.
            unsafe {
                ptr::copy_nonoverlapping(host.as_ptr().cast(), part.as_mut_ptr(), part.len());
            };
        }
        Ok(())
    }
}

impl Sink for CudaBuffer {
    fn capacity_bytes(&self) -> usize {
        self.bytes
    }

    fn write_from(&mut self, offset: usize, src: &[u8]) -> Result<()> {
        self.enqueue_from(offset, src)?;
        self.finish()
    }

    fn enqueue_from(&mut self, offset: usize, src: &[u8]) -> Result<()> {
        let base = self.range(offset, src.len())?;
        for (i, part) in src.chunks(self.chunk).enumerate() {
            if self.pending == 2 {
                self.fence(0)?;
            }
            // SAFETY: each pending transfer owns a different half. A
            // successful fence releases both before either is reused.
            let host = unsafe { base.as_ptr().byte_add(self.pending * self.chunk) };
            // SAFETY: the source is disjoint from the private scratch.
            unsafe { ptr::copy_nonoverlapping(part.as_ptr(), host.cast(), part.len()) };
            let device = self.device + (offset + i * self.chunk) as u64;
            // SAFETY: both ranges cover part.len() and the stream is live.
            let rc = unsafe { (self.driver.upload)(device, host, part.len(), self.stream) };
            if rc != 0 {
                return self.fence(rc);
            }
            self.pending += 1;
        }
        Ok(())
    }

    fn finish(&mut self) -> Result<()> {
        if self.pending != 0 {
            self.fence(0)?;
        }
        Ok(())
    }
}

impl Drop for CudaBuffer {
    fn drop(&mut self) {
        let _ = self.finish();
        if let Some(host) = self.scratch {
            // SAFETY: only quiescent scratch survives finish.
            unsafe { (self.driver.free)(host.as_ptr()) };
        }
    }
}

#[cfg(test)]
mod tests;
