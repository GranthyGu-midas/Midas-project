#pragma once

#include "shared_data/runtime/io.hpp"
#include "shared_data/orders/protocol.h"

#include <filesystem>

namespace midas::strategy {
// Optional local coordinator input. It carries lifecycle/time only, never trading signals.
class ReplayControl {
 public:
  explicit ReplayControl(std::filesystem::path path);
  void poll(marketlab::runtime::Deadline now, marketlab::Timestamp wall_time);
  bool enabled() const;
  bool complete() const;
  std::uint64_t source_time() const;
  marketlab::Timestamp market_after() const;

 private:
  std::filesystem::path path_;
  marketlab::runtime::Deadline next_{};
  bool enabled_ = true;
  bool complete_ = false;
  std::uint64_t source_time_ = 0;
  marketlab::Timestamp market_after_ = 0;
};
}  // namespace midas::strategy
