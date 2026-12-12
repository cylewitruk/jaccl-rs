//! Synchronous consumption of a leased reply in a shared Metal buffer.

use std::mem::size_of_val;
use std::ptr::NonNull;
use std::time::Instant;

use jaccl_rs::{Lease, ZeroCopy};
use objc2::rc::{Retained, autoreleasepool};
use objc2::runtime::ProtocolObject;
use objc2_foundation::NSString;
use objc2_metal::{
    MTLBuffer, MTLCommandBuffer as _, MTLCommandBufferStatus, MTLCommandEncoder as _,
    MTLCommandQueue, MTLComputeCommandEncoder as _, MTLComputePipelineState,
    MTLCreateSystemDefaultDevice, MTLDevice as _, MTLLibrary as _, MTLResourceOptions, MTLSize,
};

use super::channel::{Result, Slots};

/// CPU-addressable storage owned by Metal.
type Buffer = Retained<ProtocolObject<dyn MTLBuffer>>;

/// One extra retain for the registration. The channel can only drop it.
struct Registration {
    /// Keep the storage alive even if the reader drops before deregistration.
    _buffer: Buffer,
}

// SAFETY: this private owner only releases a system Metal buffer created
// with shared storage. Its reference count can be released on any thread.
// The channel never calls Metal methods through this handle. All encoding
// and CPU access stay with the non-Send reader on the submitting thread.
unsafe impl Send for Registration {}

/// A shared receive arena and a second input buffer for the copy comparison.
pub struct Reader {
    /// Registered once, with one slot per posted receive.
    arena: Buffer,
    /// Separate destination of the CPU copy.
    copy: Buffer,
    /// GPU mismatch count, read only after command completion.
    errors: Buffer,
    /// Command queue for synchronous validation.
    queue: Retained<ProtocolObject<dyn MTLCommandQueue>>,
    /// Compiled verification kernel.
    pipeline: Retained<ProtocolObject<dyn MTLComputePipelineState>>,
    /// Slot layout and delivery counters.
    slots: Slots,
}

impl Reader {
    /// Allocate the arena and transfer a retain to the channel's registration.
    pub fn new(stride: usize, depth: usize, reply: usize) -> Result<(Self, ZeroCopy)> {
        let bytes = stride.checked_mul(depth).ok_or("receive arena too large")?;
        let device = MTLCreateSystemDefaultDevice().ok_or("no Metal device")?;
        let buffer = |len| {
            device
                .newBufferWithLength_options(len, MTLResourceOptions::StorageModeShared)
                .ok_or("could not allocate shared Metal buffer")
        };
        let arena = buffer(bytes)?;
        let copy = buffer(reply)?;
        let errors = buffer(size_of::<u32>())?;
        let queue = device.newCommandQueue().ok_or("no Metal command queue")?;
        let library = device
            .newLibraryWithSource_options_error(
                &NSString::from_str(include_str!("verify.metal")),
                None,
            )
            .map_err(|e| e.to_string())?;
        let function = library
            .newFunctionWithName(&NSString::from_str("verify"))
            .ok_or("missing verify kernel")?;
        let pipeline = device
            .newComputePipelineStateWithFunction_error(&function)
            .map_err(|e| e.to_string())?;
        let ptr = arena.contents().cast::<u8>();
        let slots = Slots::new(ptr, stride, bytes);
        // SAFETY: fresh shared allocations, with no pending GPU or RDMA access.
        unsafe {
            ptr.as_ptr().write_bytes(0, bytes);
            errors.contents().cast::<u32>().as_ptr().write(0);
        }
        let owner = Registration {
            _buffer: arena.clone(),
        };
        // SAFETY: the retained buffer stays valid through deregistration. The
        // only other use of its contents is a read of a live lease below.
        let mode = unsafe { ZeroCopy::new().recv_arena(ptr, bytes, owner) };
        Ok((
            Self {
                arena,
                copy,
                errors,
                queue,
                pipeline,
                slots,
            },
            mode,
        ))
    }

    /// Check that a lease occupies exactly one registered payload range.
    pub fn offset(&mut self, lease: &Lease) -> Result<usize> {
        self.slots
            .observe(lease)?
            .ok_or_else(|| "staged message: increase the receive slot size".into())
    }

    /// Measure from request submission to GPU input readiness and completion in µs.
    pub fn consume(
        &mut self,
        lease: &Lease,
        serial: u32,
        copied: bool,
        start: Instant,
    ) -> Result<[f64; 2]> {
        let offset = self.offset(lease)?;
        if lease.len() != self.copy.length() {
            return Err("wrong reply length".into());
        }
        let (input, at) = if copied {
            // SAFETY: this separate buffer has exactly lease.len() bytes.
            // Every previous dispatch has completed and the ranges are disjoint.
            unsafe {
                self.copy
                    .contents()
                    .cast::<u8>()
                    .as_ptr()
                    .copy_from_nonoverlapping(lease.as_ptr(), lease.len());
            }
            (&self.copy, 0)
        } else {
            (&self.arena, offset)
        };
        let ready = start.elapsed();
        autoreleasepool(|_| self.verify(input, at, serial))?;
        Ok([
            ready.as_secs_f64() * 1e6,
            start.elapsed().as_secs_f64() * 1e6,
        ])
    }

    /// Submit one thread per word and finish all reads before releasing the lease.
    fn verify(&self, input: &Buffer, offset: usize, serial: u32) -> Result {
        let command = self.queue.commandBuffer().ok_or("no command buffer")?;
        let encoder = command
            .computeCommandEncoder()
            .ok_or("no compute encoder")?;
        let words = self.copy.length() / size_of::<u32>();
        let meta = [serial, u32::try_from(words)?];
        encoder.setComputePipelineState(&self.pipeline);
        // SAFETY: the kernel reads exactly 'words' aligned u32 values at the
        // checked offset and only writes the separate atomic counter. Metal
        // copies both metadata words during encoding. All buffers stay live
        // through completion and the caller retains the receive lease.
        unsafe {
            encoder.setBuffer_offset_atIndex(Some(input), offset, 0);
            encoder.setBuffer_offset_atIndex(Some(&self.errors), 0, 1);
            encoder.setBytes_length_atIndex(NonNull::from(&meta).cast(), size_of_val(&meta), 2);
        }
        let size = |width| MTLSize {
            width,
            height: 1,
            depth: 1,
        };
        encoder.dispatchThreads_threadsPerThreadgroup(size(words), size(128));
        encoder.endEncoding();
        command.commit();
        command.waitUntilCompleted();
        if command.status() != MTLCommandBufferStatus::Completed {
            return Err("Metal verification failed".into());
        }
        // SAFETY: the GPU has completed all writes to the shared u32.
        if unsafe { self.errors.contents().cast::<u32>().as_ptr().read() } != 0 {
            return Err(format!("GPU read incorrect data in exchange {serial}").into());
        }
        Ok(())
    }
}

/// Verify that the kernel checks interior words even when both tags match.
#[test]
#[ignore = "requires a Metal device"]
fn detects_changed_payload() -> Result {
    let (reader, _mode) = Reader::new(4096, 2, 12)?;
    let words = reader.copy.contents().cast::<[u32; 3]>().as_ptr();
    // SAFETY: this 12-byte shared buffer is separate from the receive arena.
    // No dispatch is pending before either write. verify waits for completion.
    unsafe { words.write([42, 0x0707_0707, 42]) };
    reader.verify(&reader.copy, 0, 42)?;
    // SAFETY: the previous dispatch has finished reading the same buffer.
    unsafe { words.write([42, 0, 42]) };
    let err = reader
        .verify(&reader.copy, 0, 42)
        .expect_err("wrong payload");
    assert!(err.to_string().contains("GPU read incorrect data"));
    Ok(())
}
