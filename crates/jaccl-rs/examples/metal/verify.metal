#include <metal_stdlib>
using namespace metal;

// Check every word. The first and last identify this particular exchange.
kernel void verify(device const uint* payload [[buffer(0)]],
                   device atomic_uint* errors [[buffer(1)]],
                   constant uint2& meta [[buffer(2)]],
                   uint i [[thread_position_in_grid]]) {
    uint expected = (i == 0 || i + 1 == meta.y) ? meta.x : 0x07070707u;
    if (payload[i] != expected) {
        atomic_fetch_add_explicit(errors, 1u, memory_order_relaxed);
    }
}
