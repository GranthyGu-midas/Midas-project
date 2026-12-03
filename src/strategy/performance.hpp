#pragma once

#include "strategy/account.hpp"

#include <filesystem>
#include <fstream>

namespace midas::strategy {
struct PerformanceValue {
  bool initialized = false;
  bool valid = false;
  long double initial_equity = 0;
  long double equity = 0;
  long double net_pnl = 0;
  long double hold_pnl = 0;
  long double fees = 0;
  std::size_t carried_trades = 0;
};

// Mark-to-market accounting uses only this account and fresh Publisher mid prices.
class Performance {
 public:
  Performance(const Config& config, const std::filesystem::path& directory);
  void update(const Account& account, const std::map<std::string, long double>& marks,
              bool ready, Timestamp wall_time, std::uint64_t source_time, bool force = false,
              double speed = 1);
  const PerformanceValue& value() const;

 private:
  void load_baseline();
  void save_baseline();
  Config config_;
  std::filesystem::path directory_;
  std::ofstream curve_;
  PerformanceValue value_;
  long double starting_cash_ = 0;
  long double starting_fees_ = 0;
  std::map<std::string, std::pair<Quantity, long double>> initial_;
  Timestamp next_sample_ = 0;
};
}  // namespace midas::strategy
