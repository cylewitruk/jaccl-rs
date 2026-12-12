// Shared connection setup for both native MLX benchmark drivers.
#pragma once

#include <functional>
#include <memory>
#include <span>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <jaccl/mesh.h>
#include <jaccl/ring.h>

namespace {

/// Use the same cable order in a mesh and opposite left/right order in a ring.
std::unique_ptr<jaccl::Group> connect_group(std::string_view mode, int rank,
                                          std::span<const char* const> devices,
                                          jaccl::SideChannel side) {
  using Names = std::vector<std::string>;
  if (mode == "mesh") {
    std::vector<Names> wires(devices.size(), Names(2));
    for (size_t i = 0; i < devices.size(); ++i) {
      wires[i][1 - rank] = devices[i];
    }
    return std::make_unique<jaccl::MeshGroup>(rank, wires, std::move(side));
  }
  Names left{devices[rank % devices.size()]};
  Names right{devices[(1 - rank) % devices.size()]};
  return std::make_unique<jaccl::RingGroup>(rank, 2, left, right, std::move(side));
}

/// Keep the TCP coordinator alive until after the group has been destroyed.
struct Peer {
  jaccl::TCPAllGather tcp;               ///< Initial connection handshake.
  std::unique_ptr<jaccl::Group> group;   ///< Native JACCL collective group.

  /// Connect one of two ranks with the driver's cable assignment.
  Peer(std::string_view mode, int rank, const char* address,
       std::span<const char* const> devices)
      : tcp(rank, 2, address),
        group(connect_group(mode, rank, devices,
                            jaccl::SideChannel(rank, 2, std::ref(tcp)))) {}
};

} // namespace
