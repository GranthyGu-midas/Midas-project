#pragma once

#include "strategy/account.hpp"
#include "shared_data/market_data/market_data.hpp"
#include "shared_data/runtime/io.hpp"

#include <memory>
#include <optional>

namespace midas::strategy {
enum class ActionKind { New, Cancel, Reduce };

struct Action {
  ActionKind kind = ActionKind::New;
  std::string symbol;
  Side side = Side::Buy;
  Price price = 0;
  Quantity quantity = 0;  // NEW size or REDUCE new total including fills.
  TimeInForce tif = TimeInForce::GTC;
  OrderId order_id = 0;
  std::string reason;
};

struct Quote {
  Price bid = 0;
  Price ask = 0;
  long double bid_quantity = 0;
  long double ask_quantity = 0;
  double imbalance = 0;
};

std::optional<Quote> quote(const marketlab::md::Message& message);

struct Context {
  const Config& config;
  const Holding& holding;
  const Account& account;
  Quote market;
  marketlab::runtime::Deadline now;
  Timestamp unix_time;
  // Runner supplies replay-adjusted age; direct strategy tests can use wall time.
  std::optional<std::chrono::nanoseconds> holding_age = std::nullopt;
};

class Strategy {
 public:
  virtual ~Strategy() = default;
  virtual std::optional<Action> decide(const Context& context) = 0;
};

std::unique_ptr<Strategy> make_strategy(const std::string& name);
std::unique_ptr<Strategy> make_twap();
std::unique_ptr<Strategy> make_maker();
std::unique_ptr<Strategy> make_imbalance();
Action cancel(const OrderState& order, const std::string& reason);
}  // namespace midas::strategy
