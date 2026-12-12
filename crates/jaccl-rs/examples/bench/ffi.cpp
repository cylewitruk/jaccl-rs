// C ABI for the Rust benchmark. No C++ exception may unwind into Rust.
#include <cstdint>
#include <cstdio>
#include <exception>

#include "peer.h"

/// Transfer ownership of a connected pair's local endpoint to Rust.
extern "C" void* bench_connect(bool ring, int rank, const char* address,
                               const char* const* devices, size_t count) noexcept try {
  return new Peer(ring ? "ring" : "mesh", rank, address, {devices, count});
} catch (const std::exception& e) {
  std::fprintf(stderr, "MLX setup: %s\n", e.what());
  return nullptr;
} catch (...) {
  return nullptr;
}

/// Free the peer after the final synchronous operation.
extern "C" void bench_drop(void* peer) noexcept {
  delete static_cast<Peer*>(peer);
}

/// Run one MLX operation. A null reduction input selects an in-place call.
extern "C" bool bench_call(void* peer, uint8_t op, const uint8_t* src,
                           uint8_t* dst, size_t bytes) noexcept try {
  auto& group = *static_cast<Peer*>(peer)->group;
  using jaccl::Dtype::Float32;
  switch (op) {
    case 'b': group.barrier(); break;
    case 'g': group.all_gather(src, dst, bytes); break;
    case 'c': group.sum_scatter(src, dst, bytes, Float32); break;
    case '+': group.all_sum(src ? src : dst, dst, bytes, Float32); break;
    case '<': group.all_min(src ? src : dst, dst, bytes, Float32); break;
    case '>': group.all_max(src ? src : dst, dst, bytes, Float32); break;
    case 's': group.send(src, bytes, 1 - group.rank()); break;
    case 'r': group.recv(dst, bytes, 1 - group.rank()); break;
    default: return false;
  }
  return true;
} catch (const std::exception& e) {
  std::fprintf(stderr, "MLX operation: %s\n", e.what());
  return false;
} catch (...) {
  return false;
}
