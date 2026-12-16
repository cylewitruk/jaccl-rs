// Native MLX JACCL peer for the Rust benchmark runner's --cpp option.
#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <iostream>
#include <limits>
#include <memory>
#include <span>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>
#include <unistd.h>

#include "peer.h"

namespace {

using Clock = std::chrono::steady_clock;
using Values = std::span<const float>;

/// One verified call in the runner's raw sample format.
struct Sample {
  int kib;                 ///< Input size per rank, zero for barriers.
  int trial;               ///< Measured trial number after warm-up.
  std::string_view name;   ///< Operation identifier shared with measure.rs.
  int64_t ns;              ///< Time spent inside the operation.
};

/// Synchronize outside the timer and retain only measured samples.
template <class Call>
void measure(jaccl::Group& group, std::vector<Sample>& results, int kib,
             int trial, std::string_view name, Call call) {
  group.barrier();
  auto start = Clock::now();
  call();
  auto elapsed = Clock::now() - start;
  if (trial >= 0) {
    auto ns = std::chrono::duration_cast<std::chrono::nanoseconds>(elapsed);
    results.push_back({kib, trial, name, ns.count()});
  }
}

/// Match operation_index in measure.rs, including the mirrored second block.
constexpr int operation_index(int trial, int step) {
  constexpr int offsets[] = {0, 1, 8, 2, 7, 3, 6, 4, 5};
  const int shift = (trial / 9) % 2 == 0 ? offsets[step] : 9 - offsets[step];
  return (trial + shift) % 9;
}

static_assert(operation_index(0, 1) == 1 && operation_index(9, 1) == 8);
static_assert(operation_index(2000, 8) == 7 && operation_index(2018, 8) == 7);

/// Compare all operations in the Rust driver's order on matching inputs.
void payload(jaccl::Group& group, std::vector<Sample>& results,
             int kib, int warmup, int trials, bool batch) {
  const int rank = group.rank();
  const size_t n = size_t(kib) * 1024 / sizeof(float);
  std::vector<float> rows(2 * n), sum(n), low(n), high(n), out(2 * n);
  for (size_t i = 0; i < n; ++i) {
    float a = rows[i] = float(i % 251);
    float b = rows[n + i] = float((2 * i + 17) % 251);
    sum[i] = a + b;
    low[i] = std::min(a, b);
    high[i] = std::max(a, b);
  }
  const Values input = Values(rows).subspan(rank * n, n);
  const Values peer = Values(rows).subspan((1 - rank) * n, n);
  const Values shard = Values(sum).subspan(rank * (n / 2), n / 2);
  using jaccl::Dtype::Float32;
  const size_t bytes = input.size_bytes();
  auto add = [&](auto src, auto dst) { group.all_sum(src, dst, bytes, Float32); };
  auto min = [&](auto src, auto dst) { group.all_min(src, dst, bytes, Float32); };
  auto max = [&](auto src, auto dst) { group.all_max(src, dst, bytes, Float32); };
  auto scatter = [&](auto src, auto dst) {
    group.sum_scatter(src, dst, shard.size_bytes(), Float32);
  };
  auto gather = [&](auto src, auto dst) { group.all_gather(src, dst, bytes); };
  auto exchange = [&](auto src, auto dst) {
    if (rank == 0) {
      group.send(src, bytes, 1);
      group.recv(dst, bytes, 1);
    } else {
      group.recv(dst, bytes, 0);
      group.send(src, bytes, 0);
    }
  };
  auto dispatch = [&](int index, auto run) {
    switch (index) {
      case 0: run("in_place", sum, true, add); break;
      case 1: run("out_of_place", sum, false, add); break;
      case 2: run("sum_scatter", shard, false, scatter); break;
      case 3: run("all_gather", rows, false, gather); break;
      case 4: run("min_in_place", low, true, min); break;
      case 5: run("min", low, false, min); break;
      case 6: run("max_in_place", high, true, max); break;
      case 7: run("max", high, false, max); break;
      case 8: run("send_recv", peer, false, exchange); break;
    }
  };
  auto prepare = [&](std::span<float> dst, bool in_place) {
    if (in_place) {
      std::copy(input.begin(), input.end(), dst.begin());
    } else {
      std::fill(dst.begin(), dst.end(), std::numeric_limits<float>::quiet_NaN());
    }
  };
  auto check = [&](Values dst, Values expected, std::string_view name, int trial) {
    if (!std::equal(dst.begin(), dst.end(), expected.begin())) {
      throw std::runtime_error(std::string(name) + " mismatch on rank " +
                               std::to_string(rank) + " at " + std::to_string(kib) +
                               " KiB, trial " + std::to_string(trial));
    }
  };
  if (batch) {
    // All destinations remain distinct until the entire batch has been checked.
    constexpr int count = 9;
    out.resize(count * 2 * n);
    for (bool trips : {false, true}) {
      for (int i = 0; i < warmup + trials; ++i) {
        auto visit = [&](auto action) {
          for (int step = 0; step < count; ++step) {
            dispatch(trips ? 8 : (i + step) % count,
                     [&](auto name, Values expected, bool in_place, auto op) {
              auto dst = std::span(out).subspan(step * 2 * n, expected.size());
              action(name, expected, in_place, op, dst);
            });
          }
        };
        visit([&](auto, auto, bool in_place, auto, auto dst) { prepare(dst, in_place); });
        measure(group, results, kib, i - warmup, trips ? "round_trips_9" : "mixed_9", [&] {
          visit([&](auto, auto, bool in_place, auto op, auto dst) {
            op(in_place ? dst.data() : input.data(), dst.data());
          });
        });
        visit([&](auto name, auto expected, bool, auto, auto dst) {
          check(dst, expected, name, i - warmup);
        });
      }
    }
    return;
  }
  for (int i = 0; i < warmup + trials; ++i) {
    for (int step = 0; step < 9; ++step) {
      dispatch(operation_index(i, step), [&](auto name, Values expected, bool in_place, auto op) {
        auto dst = std::span(out).first(expected.size());
        prepare(dst, in_place);
        const float* src = in_place ? dst.data() : input.data();
        measure(group, results, kib, i - warmup, name, [&] { op(src, dst.data()); });
        check(dst, expected, name, i - warmup);
      });
    }
  }
}

} // namespace

/// Run one rank with the coordinator, schedule and local devices from bench.
int main(int argc, char** argv) try {
  auto args = std::span(argv, argc);
  auto split = std::find(args.begin(), args.end(), std::string_view("--"));
  if (split == args.end() || split - args.begin() < 8 ||
      (split - args.begin()) % 2 || split + 1 == args.end()) {
    throw std::invalid_argument("launch via bench mesh|ring ... --cpp BINARY");
  }
  alarm(60);
  const int rank = std::stoi(argv[2]);
  const int warmup = std::stoi(argv[4]);
  const int barriers = std::stoi(argv[5]);
  std::string_view mode(argv[1]);
  const bool batch = mode.starts_with("batch-");
  if (batch) mode.remove_prefix(6);
  if ((rank != 0 && rank != 1) || (mode != "mesh" && mode != "ring")) {
    throw std::invalid_argument("expected mesh or ring and rank 0 or 1");
  }
  Peer peer(mode, rank, argv[3], {split + 1, args.end()});
  auto& group = peer.group;
  std::vector<Sample> results;
  for (int i = -warmup; i < barriers; ++i) {
    measure(*group, results, 0, i, "barrier", [&] { group->barrier(); });
  }
  for (auto it = args.begin() + 6; it != split; it += 2) {
    payload(*group, results, std::stoi(it[0]), warmup, std::stoi(it[1]), batch);
  }
  group->barrier();
  for (auto& sample : results) {
    std::cout << sample.kib << ' ' << sample.trial << ' ' << sample.name
              << ' ' << sample.ns << '\n';
  }
  return 0;
} catch (const std::exception& e) {
  std::cerr << "JACCL benchmark: " << e.what() << '\n';
  return 1;
}
