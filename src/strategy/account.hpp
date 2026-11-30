#pragma once

#include "strategy/config.hpp"

#include <deque>
#include <map>
#include <unordered_set>

namespace midas::strategy {
struct Holding {
  ProductConfig config;
  Quantity position = 0;
  Quantity bought = 0;
  Quantity sold = 0;
  Timestamp last_buy_time = 0;
  Price price_tick = 0;
  Quantity quantity_step = 0;
};

// Only this account's authenticated Gateway records may enter the ledger.
// Fixed-point prices/quantities stay exact. Virtual USD is long double.
class Account {
 public:
  explicit Account(const Config& config);
  void reset();
  void instrument(const InstrumentInfo& info);
  void order(const OrderState& state);
  bool fill(const Trade& trade);
  bool fill(const TradeHistoryRecord& trade);
  const Holding& holding(const std::string& symbol) const;
  const std::map<std::string, Holding>& holdings() const;
  const std::map<OrderId, OrderState>& orders() const;
  const std::deque<Trade>& recent_fills() const;
  Quantity capacity(const std::string& symbol, Side side, Price price,
                    OrderId exclude = 0) const;
  long double reserved_cash(OrderId exclude = 0) const;
  long double cash() const;
  long double fees() const;
  std::size_t trade_count() const;
  bool has_ioc(const std::string& symbol) const;

 private:
  Config config_;
  std::map<std::string, Holding> holdings_;
  std::map<OrderId, OrderState> orders_;
  std::unordered_set<TradeId> trades_;
  std::deque<Trade> recent_fills_;
  long double cash_ = 0;
  long double fees_ = 0;
};

long double notional(Price price, Quantity quantity);
}  // namespace midas::strategy
