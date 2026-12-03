#include "strategy/performance.hpp"
#include "shared_data/runtime/replay_speed.hpp"
#include "shared_data/orders/decimal.hpp"

#include <cmath>
#include <iomanip>
#include <limits>
#include <stdexcept>

namespace midas::strategy {
namespace {
// A killed writer can leave an unfinished CSV row. Keep the complete prefix on resume.
void trim_partial_row(const std::filesystem::path& path) {
  if (!std::filesystem::exists(path))
    return;
  auto size = std::filesystem::file_size(path);
  std::ifstream input(path, std::ios::binary);
  const auto original = size;
  while (size) {
    input.seekg(static_cast<std::streamoff>(size - 1));
    if (input.get() == '\n')
      break;
    --size;
  }
  input.close();
  if (size != original)
    std::filesystem::resize_file(path, size);
}
}  // namespace

Performance::Performance(const Config& config, const std::filesystem::path& directory)
    : config_(config), directory_(directory) {
  if (directory_.empty())
    return;
  std::filesystem::create_directories(directory_);
  load_baseline();
  const auto path = directory_ / "equity.csv";
  trim_partial_row(path);
  const bool header = !std::filesystem::exists(path) || std::filesystem::file_size(path) == 0;
  curve_.open(path, std::ios::app);
  if (!curve_)
    throw std::runtime_error("Cannot open performance curve");
  curve_ << std::setprecision(std::numeric_limits<long double>::max_digits10);
  if (header)
    curve_ << "timestamp_ms,source_ms,valid,initial_equity,equity,net_pnl,hold_pnl,fees,trades,carried_trades\n";
  curve_.flush();
}

void Performance::load_baseline() {
  const auto path = directory_ / "baseline.txt";
  if (!std::filesystem::exists(path))
    return;
  std::ifstream input(path);
  std::string magic, user, strategy;
  unsigned version = 0;
  long double configured_cash = 0;
  long double fee_bps = 0;
  if (!(input >> magic >> version >> std::quoted(user) >> std::quoted(strategy)
        >> configured_cash >> fee_bps >> starting_cash_ >> starting_fees_ >> value_.carried_trades) ||
      magic != "MIDAS_PERFORMANCE" || version != 1 || user != config_.user ||
      strategy != config_.strategy || configured_cash != config_.initial_cash || fee_bps != config_.fee_bps)
    throw std::runtime_error("Performance baseline does not match the strategy account");
  value_.initial_equity = starting_cash_;
  for (const auto& product : config_.products) {
    std::string symbol;
    Quantity configured = 0;
    Quantity position = 0;
    long double price = 0;
    if (!(input >> std::quoted(symbol) >> configured >> position >> price) ||
        symbol != product.symbol || configured != product.initial_position ||
        !std::isfinite(price) || price <= 0)
      throw std::runtime_error("Invalid performance baseline product");
    initial_[symbol] = {position, price};
    value_.initial_equity += static_cast<long double>(position) / decimal_scale * price;
  }
  value_.initialized = true;
}

void Performance::save_baseline() {
  const auto temporary = directory_ / "baseline.tmp";
  std::ofstream output(temporary);
  output << std::setprecision(std::numeric_limits<long double>::max_digits10)
         << "MIDAS_PERFORMANCE 1 " << std::quoted(config_.user) << ' '
         << std::quoted(config_.strategy) << ' ' << config_.initial_cash << ' ' << config_.fee_bps
         << ' ' << starting_cash_ << ' ' << starting_fees_ << ' ' << value_.carried_trades << '\n';
  for (const auto& product : config_.products) {
    const auto& [quantity, price] = initial_.at(product.symbol);
    output << std::quoted(product.symbol) << ' ' << product.initial_position << ' '
           << quantity << ' ' << price << '\n';
  }
  output.close();
  if (!output)
    throw std::runtime_error("Cannot write performance baseline");
  std::filesystem::rename(temporary, directory_ / "baseline.txt");
}

void Performance::update(const Account& account, const std::map<std::string, long double>& marks,
                         bool ready, Timestamp wall_time, std::uint64_t source_time, bool force,
                         double speed) {
  if (directory_.empty())
    return;
  for (const auto& product : config_.products) {
    const auto it = marks.find(product.symbol);
    ready = ready && it != marks.end() && std::isfinite(it->second) && it->second > 0;
  }
  const bool changed = value_.valid != ready;
  value_.valid = ready;
  if (!value_.initialized && ready) {
    starting_cash_ = account.cash();
    starting_fees_ = account.fees();
    value_.carried_trades = account.trade_count();
    value_.initial_equity = starting_cash_;
    for (const auto& product : config_.products) {
      const auto position = account.holding(product.symbol).position;
      const auto price = marks.at(product.symbol);
      initial_[product.symbol] = {position, price};
      value_.initial_equity += static_cast<long double>(position) / decimal_scale * price;
    }
    save_baseline();
    value_.initialized = true;
  }
  if (!value_.initialized)
    return;
  if (ready) {
    value_.equity = account.cash();
    auto hold_equity = starting_cash_;
    for (const auto& product : config_.products) {
      const auto price = marks.at(product.symbol);
      value_.equity += static_cast<long double>(account.holding(product.symbol).position) /
                       decimal_scale * price;
      hold_equity += static_cast<long double>(initial_.at(product.symbol).first) / decimal_scale * price;
    }
    value_.net_pnl = value_.equity - value_.initial_equity;
    value_.hold_pnl = hold_equity - value_.initial_equity;
    value_.fees = account.fees() - starting_fees_;
  }
  if (!force && !changed && wall_time < next_sample_)
    return;
  next_sample_ = wall_time + marketlab::runtime::replay_interval(
      std::chrono::milliseconds(200), speed).count();
  curve_ << wall_time / 1000000 << ',' << source_time / 1000000 << ',' << (ready ? 1 : 0)
         << ',' << value_.initial_equity << ',' << value_.equity << ',' << value_.net_pnl
         << ',' << value_.hold_pnl << ',' << value_.fees << ',' << account.trade_count()
         << ',' << value_.carried_trades << '\n';
  curve_.flush();
  if (!curve_)
    throw std::runtime_error("Performance curve write failed");
}

const PerformanceValue& Performance::value() const {
  return value_;
}
}  // namespace midas::strategy
