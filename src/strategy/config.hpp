#pragma once

#include "shared_data/orders/protocol.h"

#include <cstdint>
#include <string>
#include <vector>

namespace midas::strategy {
using namespace marketlab;

struct ProductConfig {
  std::uint16_t id = 0;
  std::string symbol;
  Quantity order_quantity = 0;
  Quantity initial_position = 0;
  Quantity max_position = 0;
  Quantity twap_target = 0;
};

struct Config {
  std::string strategy = "maker";
  std::string user = "alice";
  // Credentials can be supplied through this environment variable or a prompt.
  std::string password_env = "MIDAS_STRATEGY_PASSWORD";
  std::string gateway_host = "127.0.0.1";
  std::uint16_t gateway_port = 7001;
  long double initial_cash = 100000;
  long double fee_bps = 0;
  int decision_ms = 1000;
  int twap_interval_ms = 10000;
  int cooldown_ms = 1000;
  int max_hold_ms = 10000;
  int stale_ms = 1500;
  int request_timeout_ms = 5000;
  int reconnect_ms = 200;
  int shutdown_timeout_ms = 5000;
  double imbalance_entry = 0.3;
  double imbalance_exit = 0;
  std::vector<ProductConfig> products;
};

Config load_config(const std::string& path);
void validate(const Config& config);
std::uint64_t integer(const std::string& value, std::uint64_t maximum);
}  // namespace midas::strategy
