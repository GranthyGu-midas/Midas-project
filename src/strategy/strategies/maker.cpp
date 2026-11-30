#include "strategy/strategies/strategy.hpp"

#include "shared_data/orders/engine_link.hpp"

#include <algorithm>
#include <array>

namespace midas::strategy {
namespace {
class Maker final : public Strategy {
 public:
  std::optional<Action> decide(const Context& context) override {
    if (context.now < next_)
      return {};
    next_ = context.now + std::chrono::milliseconds(context.config.decision_ms);
    const auto& product = context.holding.config;
    std::array<const OrderState*, 2> working{};
    for (const auto& [id, order] : context.account.orders()) {
      (void)id;
      if (marketlab::orders::fixed_string(order.symbol) != product.symbol)
        continue;
      const auto index = order.side == Side::Buy ? 0 : 1;
      if (working[index])
        return cancel(order, "remove_duplicate_quote");
      working[index] = &order;
    }
    // Reconcile existing quotes before adding any new exposure.
    for (const auto* order : working) {
      if (!order)
        continue;
      const auto price = order->side == Side::Buy ? context.market.bid : context.market.ask;
      const auto quantity = std::min(product.order_quantity,
          context.account.capacity(product.symbol, order->side, price, order->orderId));
      if (order->price != price || !quantity)
        return cancel(*order, !quantity ? "inventory_or_cash_limit" : "quote_price_changed");
      if (order->remainingQuantity > quantity) {
        return Action{ActionKind::Reduce, product.symbol, order->side, order->price,
                      order->filledQuantity + quantity, TimeInForce::GTC,
                      order->orderId, "shrink_quote_keep_priority"};
      }
    }
    for (const auto side : {Side::Buy, Side::Sell}) {
      if (working[side == Side::Buy ? 0 : 1])
        continue;
      const auto price = side == Side::Buy ? context.market.bid : context.market.ask;
      const auto quantity = std::min(product.order_quantity,
          context.account.capacity(product.symbol, side, price));
      if (quantity > 0) {
        return Action{ActionKind::New, product.symbol, side, price, quantity,
                      TimeInForce::GTC, 0, "join_best_quote"};
      }
    }
    return {};
  }

 private:
  marketlab::runtime::Deadline next_{};
};
}  // namespace

std::unique_ptr<Strategy> make_maker() {
  return std::make_unique<Maker>();
}
}  // namespace midas::strategy
