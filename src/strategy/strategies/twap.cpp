#include "strategy/strategies/strategy.hpp"

#include <algorithm>

namespace midas::strategy {
namespace {
class Twap final : public Strategy {
 public:
  std::optional<Action> decide(const Context& context) override {
    const auto& product = context.holding.config;
    if (context.now < next_ || context.holding.bought >= product.twap_target ||
        context.account.has_ioc(product.symbol))
      return {};
    // A missed slot is skipped; recovery never produces a catch-up burst.
    next_ = context.now + std::chrono::milliseconds(context.config.twap_interval_ms);
    auto quantity = std::min(product.order_quantity, product.twap_target - context.holding.bought);
    quantity = std::min(quantity,
                        context.account.capacity(product.symbol, Side::Buy, context.market.ask));
    quantity -= quantity % context.holding.quantity_step;
    if (!quantity)
      return {};
    return Action{ActionKind::New, product.symbol, Side::Buy, context.market.ask,
                  quantity, TimeInForce::IOC, 0, "scheduled_buy"};
  }

 private:
  marketlab::runtime::Deadline next_{};
};
}  // namespace

std::unique_ptr<Strategy> make_twap() {
  return std::make_unique<Twap>();
}
}  // namespace midas::strategy
