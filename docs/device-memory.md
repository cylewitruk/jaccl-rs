# Device memory and direct transport

A transfer has two separate owners. The producer owns its application
allocation, which may be opaque device memory. The link owns its posted
ranges until completion. Only a CPU-accessible range provides a Rust slice.

## Contract

- A source fills a bounded destination range. A sink consumes a bounded
  source range. Both finish using the borrowed range before returning,
  including on failure. Device implementations order these operations
  after producer work and before subsequent consumers on the device stream.
- A host-visible transport slot holds framing and payload. The link decides
  whether each slot can be posted directly. Host visibility, device identity
  and direct DMA eligibility are separate properties.
- Linux maps RX before activation, submits explicit receives and recycles
  only completed slots. TX slots stay frozen until every reader finishes.
  Check direct eligibility per link.

## Discrete GPUs

A stream-ordered copy through pinned host memory works without a peer DMA
route. Use reusable staging allocations. A controller mapping is not proof
of a CUDA registration. A direct GPU path would additionally require a
device-specific peer mapping, revocation synchronized with pending work,
and ordering between GPU work and external DMA. Keep that path unadvertised
until hardware demonstrates those properties.

The Linux service currently allocates coherent system RAM for the
Thunderbolt controller. It has no import path for a GPU allocation.
A [DMA-BUF importer](https://docs.kernel.org/driver-api/dma-buf.html)
would need to attach the export to the controller's actual DMA device,
map its scatterlist and verify controller reachability and frame alignment.
It must quiesce in-flight descriptors before detaching, including on link
loss. Both directions need explicit [CUDA ordering](https://docs.nvidia.com/cuda/gpudirect-rdma/index.html#synchronization-and-memory-ordering).
Never pass a device pointer to a host registration function.

On Linux, wrap live allocations with `CudaBuffer::from_raw` on their
context thread. Use `Channel::fill_region`
and `Lease::copy_to`. The caller retains the device allocation and
stream. Each wrapper owns up to 1 MiB of page-locked scratch.
Downloads fence before host access. Two private chunks share one fence before reuse or return.
A failed fence quarantines the wrapper and leaks its scratch because
completion is unknown. The borrowed
transport slot is never the target of an outstanding CUDA operation.
The CPU driver double tests the protocol. Real GPU validation remains open.
