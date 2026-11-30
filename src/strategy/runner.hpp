#pragma once

#include "strategy/config.hpp"
#include "shared_data/market_data/config.hpp"

#include <atomic>
#include <filesystem>

namespace midas::strategy {
struct RunOptions {
  std::filesystem::path output;
  std::filesystem::path performance_directory;
  std::filesystem::path replay_control;
  std::uint64_t duration_seconds = 0;
};

int run(const Config& config,
        const marketlab::md::Config& market,
        const std::string& password,
        const RunOptions& options,
        const std::atomic_bool& stop);
}  // namespace midas::strategy
