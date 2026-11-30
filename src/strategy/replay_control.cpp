#include "strategy/replay_control.hpp"

#include <fstream>
#include <utility>

namespace midas::strategy {
ReplayControl::ReplayControl(std::filesystem::path path)
    : path_(std::move(path)), enabled_(path_.empty()) {
}

void ReplayControl::poll(marketlab::runtime::Deadline now, marketlab::Timestamp wall_time) {
  if (path_.empty() || now < next_)
    return;
  next_ = now + std::chrono::milliseconds(20);
  enabled_ = false;
  complete_ = false;
  std::ifstream input(path_);
  std::string magic;
  unsigned version = 0;
  unsigned enabled = 0;
  unsigned complete = 0;
  marketlab::Timestamp written = 0;
  marketlab::Timestamp market_after = 0;
  std::uint64_t source = 0;
  if (!(input >> magic >> version >> written >> enabled >> complete >> source >> market_after) ||
      magic != "MIDAS_REPLAY" || version != 1 || enabled > 1 || complete > 1 ||
      written > wall_time || wall_time - written > 1500000000ULL)
    return;
  enabled_ = enabled && !complete;
  complete_ = complete;
  source_time_ = source;
  market_after_ = market_after;
}

bool ReplayControl::enabled() const {
  return enabled_;
}

bool ReplayControl::complete() const {
  return complete_;
}

std::uint64_t ReplayControl::source_time() const {
  return source_time_;
}

marketlab::Timestamp ReplayControl::market_after() const {
  return market_after_;
}
}  // namespace midas::strategy
