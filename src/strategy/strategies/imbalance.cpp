#include "strategy/strategies/strategy.hpp"

#include <algorithm>

namespace midas::strategy {
namespace {
class Imbalance final : public Strategy {
 public:
  std::optional<Action> decide(const Context& context) override {
    const auto& product = context.holding.config;
    if (context.now < next_ || context.account.has_ioc(product.symbol))
      return {};
    const Quantity exposure = context.holding.position > product.initial_position
        ? context.holding.position - product.initial_position
        : 0;
    const auto last_buy = context.holding.last_buy_time;
    const auto age = context.holding_age.value_or(std::chrono::nanoseconds(
        context.unix_time >= last_buy ? context.unix_time - last_buy : 0));
    const bool expired = last_buy && age >= std::chrono::milliseconds(context.config.max_hold_ms);
    Side side = Side::Buy;
    Quantity quantity = 0;
    std::string reason;
    if (exposure > 0 && (context.market.imbalance <= context.config.imbalance_exit || expired)) {
      side = Side::Sell;
      quantity = exposure;
      reason = expired ? "holding_time_limit" : "imbalance_exit";
    } else if (exposure <= 0 && context.market.imbalance >= context.config.imbalance_entry) {
      quantity = product.order_quantity;
      reason = "imbalance_entry";
    } else
      return {};
    next_ = context.now + std::chrono::milliseconds(context.config.cooldown_ms);
    const auto price = side == Side::Buy ? context.market.ask : context.market.bid;
    quantity = std::min(quantity, context.account.capacity(product.symbol, side, price));
    quantity -= quantity % context.holding.quantity_step;
    if (!quantity)
      return {};
    return Action{ActionKind::New, product.symbol, side, price, quantity,
                  TimeInForce::IOC, 0, reason};
  }

 private:
  marketlab::runtime::Deadline next_{};
};
}  // namespace

std::unique_ptr<Strategy> make_imbalance() {
  return std::make_unique<Imbalance>();
}
}  // namespace midas::strategy
