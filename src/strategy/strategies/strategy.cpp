#include "strategy/strategies/strategy.hpp"

#include "shared_data/orders/engine_link.hpp"

#include <algorithm>
#include <stdexcept>

namespace midas::strategy {
std::optional<Quote> quote(const marketlab::md::Message& message) {
  Quote result;
  for (const auto& level : message.levels) {
    if (level.price <= 0 || !level.quantity)
      continue;
    if (level.side == marketlab::md::Side::Buy) {
      result.bid = std::max(result.bid, level.price);
      result.bid_quantity += level.quantity;
    } else {
      if (!result.ask || level.price < result.ask)
        result.ask = level.price;
      result.ask_quantity += level.quantity;
    }
  }
  if (!result.bid || !result.ask || result.bid >= result.ask)
    return {};
  result.imbalance = static_cast<double>(
      (result.bid_quantity - result.ask_quantity) / (result.bid_quantity + result.ask_quantity));
  return result;
}

std::unique_ptr<Strategy> make_strategy(const std::string& name) {
  if (name == "twap")
    return make_twap();
  if (name == "maker")
    return make_maker();
  if (name == "imbalance")
    return make_imbalance();
  throw std::runtime_error("Unknown strategy: " + name);
}

Action cancel(const OrderState& order, const std::string& reason) {
  Action action;
  action.kind = ActionKind::Cancel;
  action.symbol = marketlab::orders::fixed_string(order.symbol);
  action.order_id = order.orderId;
  action.side = order.side;
  action.reason = reason;
  return action;
}
}  // namespace midas::strategy
