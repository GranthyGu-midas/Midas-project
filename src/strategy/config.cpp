#include "strategy/config.hpp"

#include "shared_data/orders/decimal.hpp"

#include <charconv>
#include <cmath>
#include <fstream>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>

namespace midas::strategy {
namespace {
std::string trim(const std::string& value) {
  const auto first = value.find_first_not_of(" \t\r\n");
  if (first == std::string::npos)
    return {};
  return value.substr(first, value.find_last_not_of(" \t\r\n") - first + 1);
}

double real(const std::string& value) {
  std::size_t used = 0;
  const auto result = std::stod(value, &used);
  if (used != value.size() || !std::isfinite(result))
    throw std::runtime_error("Expected a finite number: " + value);
  return result;
}
}  // namespace

std::uint64_t integer(const std::string& value, std::uint64_t maximum) {
  std::uint64_t result = 0;
  const auto [end, error] = std::from_chars(value.data(), value.data() + value.size(), result);
  if (value.empty() || error != std::errc{} || end != value.data() + value.size() ||
      result > maximum)
    throw std::runtime_error("Invalid nonnegative integer: " + value);
  return result;
}

void validate(const Config& config) {
  if (config.strategy != "twap" && config.strategy != "maker" && config.strategy != "imbalance")
    throw std::runtime_error("Strategy must be twap, maker or imbalance");
  if (config.user.empty() || config.user.size() >= sizeof(Username) ||
      config.password_env.empty() || !config.gateway_port || config.gateway_host.empty())
    throw std::runtime_error("Invalid account or Gateway configuration");
  if (!std::isfinite(config.initial_cash) || config.initial_cash < 0 ||
      !std::isfinite(config.fee_bps) || config.fee_bps < 0 || config.fee_bps > 1000)
    throw std::runtime_error("Invalid initial cash or fee_bps");
  for (const auto value : {config.decision_ms, config.twap_interval_ms, config.cooldown_ms,
                           config.max_hold_ms, config.stale_ms, config.request_timeout_ms,
                           config.reconnect_ms, config.shutdown_timeout_ms}) {
    if (value <= 0 || value > 3600000)
      throw std::runtime_error("Time intervals must be in 1..3600000 milliseconds");
  }
  if (!std::isfinite(config.imbalance_entry) || !std::isfinite(config.imbalance_exit) ||
      config.imbalance_entry <= 0 || config.imbalance_entry >= 1 ||
      config.imbalance_exit < -1 || config.imbalance_exit >= config.imbalance_entry)
    throw std::runtime_error("Require -1 <= imbalance_exit < imbalance_entry < 1 and entry > 0");
  std::set<std::string> symbols;
  std::set<std::uint16_t> ids;
  if (config.products.empty())
    throw std::runtime_error("At least one product is required");
  for (const auto& product : config.products) {
    if (!product.id || product.symbol.empty() || product.symbol.size() >= sizeof(SymbolName) ||
        !symbols.insert(product.symbol).second || !ids.insert(product.id).second ||
        product.order_quantity <= 0 || product.initial_position < 0 ||
        product.max_position < product.initial_position || product.max_position <= 0 ||
        product.twap_target <= 0 ||
        product.order_quantity > product.max_position ||
        product.twap_target > std::numeric_limits<Quantity>::max() - product.initial_position)
      throw std::runtime_error("Invalid or duplicate product: " + product.symbol);
  }
}

Config load_config(const std::string& path) {
  std::ifstream input(path);
  if (!input)
    throw std::runtime_error("Cannot read strategy config: " + path);
  Config result;
  std::set<std::string> seen;
  std::string line;
  unsigned line_number = 0;
  while (std::getline(input, line)) {
    ++line_number;
    line = trim(line.substr(0, line.find('#')));
    if (line.empty())
      continue;
    try {
      const auto equal = line.find('=');
      if (equal == std::string::npos)
        throw std::runtime_error("Expected key=value");
      const auto key = trim(line.substr(0, equal));
      const auto value = trim(line.substr(equal + 1));
      if (key != "product" && !seen.insert(key).second)
        throw std::runtime_error("Duplicate key: " + key);
      const auto milliseconds = [&] {
        return static_cast<int>(integer(value, 3600000));
      };
      if (key == "strategy")
        result.strategy = value;
      else if (key == "user")
        result.user = value;
      else if (key == "password_env")
        result.password_env = value;
      else if (key == "gateway_host")
        result.gateway_host = value;
      else if (key == "gateway_port")
        result.gateway_port = static_cast<std::uint16_t>(integer(value, 65535));
      else if (key == "initial_cash")
        result.initial_cash = static_cast<long double>(parse_decimal(value)) / decimal_scale;
      else if (key == "fee_bps")
        result.fee_bps = real(value);
      else if (key == "decision_ms")
        result.decision_ms = milliseconds();
      else if (key == "twap_interval_ms")
        result.twap_interval_ms = milliseconds();
      else if (key == "cooldown_ms")
        result.cooldown_ms = milliseconds();
      else if (key == "max_hold_ms")
        result.max_hold_ms = milliseconds();
      else if (key == "stale_ms")
        result.stale_ms = milliseconds();
      else if (key == "request_timeout_ms")
        result.request_timeout_ms = milliseconds();
      else if (key == "reconnect_ms")
        result.reconnect_ms = milliseconds();
      else if (key == "shutdown_timeout_ms")
        result.shutdown_timeout_ms = milliseconds();
      else if (key == "imbalance_entry")
        result.imbalance_entry = real(value);
      else if (key == "imbalance_exit")
        result.imbalance_exit = real(value);
      else if (key == "product") {
        std::vector<std::string> fields;
        std::istringstream stream(value);
        for (std::string field; std::getline(stream, field, ',');)
          fields.push_back(trim(field));
        if (fields.size() != 6)
          throw std::runtime_error("product=id,symbol,order_qty,initial_position,max_position,twap_target");
        result.products.push_back({
            static_cast<std::uint16_t>(integer(fields[0], 65535)), fields[1],
            parse_decimal(fields[2]), parse_decimal(fields[3]),
            parse_decimal(fields[4]), parse_decimal(fields[5])});
      } else
        throw std::runtime_error("Unknown key: " + key);
    } catch (const std::exception& error) {
      throw std::runtime_error(path + ":" + std::to_string(line_number) + ": " + error.what());
    }
  }
  validate(result);
  return result;
}
}  // namespace midas::strategy
