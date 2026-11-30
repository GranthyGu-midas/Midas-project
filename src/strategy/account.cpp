#include "strategy/account.hpp"

#include "shared_data/orders/decimal.hpp"
#include "shared_data/orders/engine_link.hpp"

#include <algorithm>
#include <cmath>
#include <limits>
#include <stdexcept>

namespace midas::strategy {
long double notional(Price price, Quantity quantity) {
  return (static_cast<long double>(price) / decimal_scale) *
         (static_cast<long double>(quantity) / decimal_scale);
}

Account::Account(const Config& config)
    : config_(config) {
  reset();
}

void Account::reset() {
  holdings_.clear();
  for (const auto& product : config_.products) {
    Holding holding;
    holding.config = product;
    holding.position = product.initial_position;
    holdings_.emplace(product.symbol, holding);
  }
  orders_.clear();
  trades_.clear();
  recent_fills_.clear();
  cash_ = config_.initial_cash;
  fees_ = 0;
}

void Account::instrument(const InstrumentInfo& info) {
  auto& holding = holdings_.at(marketlab::orders::fixed_string(info.symbol));
  if (info.priceTick <= 0 || info.quantityStep <= 0)
    throw std::runtime_error("Invalid instrument increments");
  for (const auto quantity : {holding.config.order_quantity, holding.config.initial_position,
                              holding.config.max_position, holding.config.twap_target}) {
    if (quantity % info.quantityStep)
      throw std::runtime_error("Configured quantity is off step: " + holding.config.symbol);
  }
  holding.price_tick = info.priceTick;
  holding.quantity_step = info.quantityStep;
}

void Account::order(const OrderState& state) {
  const auto symbol = marketlab::orders::fixed_string(state.symbol);
  const OrderId id = state.orderId;
  if (!holdings_.contains(symbol))
    throw std::runtime_error("Account contains an unconfigured product: " + symbol);
  if (!state.orderId || state.originalQuantity <= 0 || state.price <= 0 ||
      state.filledQuantity < 0 || state.remainingQuantity < 0 || state.canceledQuantity < 0 ||
      state.filledQuantity > state.originalQuantity ||
      state.canceledQuantity > state.originalQuantity - state.filledQuantity ||
      state.remainingQuantity != state.originalQuantity - state.filledQuantity - state.canceledQuantity)
    throw std::runtime_error("Invalid order quantities in Gateway response");
  const bool active = state.status == OrderStatus::Accepted ||
                      state.status == OrderStatus::PartiallyFilled;
  if (active && state.remainingQuantity)
    orders_[id] = state;
  else
    orders_.erase(id);
}

bool Account::fill(const Trade& trade) {
  if (!trade.tradeId || !trade.orderId || trade.price <= 0 || trade.quantity <= 0 ||
      (trade.side != Side::Buy && trade.side != Side::Sell))
    throw std::runtime_error("Invalid fill");
  const auto symbol = marketlab::orders::fixed_string(trade.symbol);
  if (!holdings_.contains(symbol))
    throw std::runtime_error("Trade history contains an unconfigured product: " + symbol);
  // Packed wire fields must be copied before binding STL key/reference parameters.
  const TradeId id = trade.tradeId;
  const Timestamp timestamp = trade.timestamp;
  if (!trades_.insert(id).second)
    return false;
  auto& holding = holdings_.at(symbol);
  const auto max = std::numeric_limits<Quantity>::max();
  if (trade.side == Side::Buy) {
    if (holding.position > max - trade.quantity || holding.bought > max - trade.quantity)
      throw std::runtime_error("Position overflow");
    holding.position += trade.quantity;
    holding.bought += trade.quantity;
    holding.last_buy_time = std::max(holding.last_buy_time, timestamp);
  } else {
    if (holding.position < std::numeric_limits<Quantity>::min() + trade.quantity ||
        holding.sold > max - trade.quantity)
      throw std::runtime_error("Position overflow");
    holding.position -= trade.quantity;
    holding.sold += trade.quantity;
  }
  const auto value = notional(trade.price, trade.quantity);
  const auto fee = value * config_.fee_bps / 10000;
  cash_ += (trade.side == Side::Buy ? -value : value) - fee;
  fees_ += fee;
  // History pages from different shards need not arrive in execution-time order.
  const auto position = std::upper_bound(recent_fills_.begin(), recent_fills_.end(), trade,
      [](const Trade& left, const Trade& right) {
        return left.timestamp < right.timestamp ||
               (left.timestamp == right.timestamp && left.tradeId < right.tradeId);
      });
  recent_fills_.insert(position, trade);
  if (recent_fills_.size() > 64)
    recent_fills_.pop_front();
  return true;
}

bool Account::fill(const TradeHistoryRecord& record) {
  const bool buy = marketlab::orders::fixed_string(record.buyer) == config_.user;
  const bool sell = marketlab::orders::fixed_string(record.seller) == config_.user;
  if (buy == sell)
    throw std::runtime_error("History ownership mismatch or unexpected self trade");
  Trade trade{};
  trade.timestamp = record.timestamp;
  trade.tradeId = record.tradeId;
  trade.orderId = buy ? record.buyOrderId : record.sellOrderId;
  std::copy(std::begin(record.symbol), std::end(record.symbol), trade.symbol);
  trade.side = buy ? Side::Buy : Side::Sell;
  trade.price = record.price;
  trade.quantity = record.quantity;
  return fill(trade);
}

long double Account::reserved_cash(OrderId exclude) const {
  long double result = 0;
  for (const auto& [id, order] : orders_) {
    if (id != exclude && order.side == Side::Buy)
      result += notional(order.price, order.remainingQuantity) * (1 + config_.fee_bps / 10000);
  }
  return result;
}

Quantity Account::capacity(const std::string& symbol, Side side, Price price, OrderId exclude) const {
  const auto& item = holding(symbol);
  if (price <= 0 || item.quantity_step <= 0)
    return 0;
  long double available = side == Side::Buy
      ? static_cast<long double>(item.config.max_position) - item.position
      : static_cast<long double>(item.position);
  for (const auto& [id, order] : orders_) {
    if (id != exclude && marketlab::orders::fixed_string(order.symbol) == symbol &&
        order.side == side)
      available -= order.remainingQuantity;
  }
  if (side == Side::Buy) {
    const auto funds = std::max(0.0L, cash_ - reserved_cash(exclude));
    const auto affordable = funds / (static_cast<long double>(price) / decimal_scale) *
                            decimal_scale / (1 + config_.fee_bps / 10000);
    available = std::min(available, affordable);
  }
  available = std::clamp(available, 0.0L,
                         static_cast<long double>(std::numeric_limits<Quantity>::max()));
  const auto units = static_cast<Quantity>(std::floor(available));
  return units - units % item.quantity_step;
}

const Holding& Account::holding(const std::string& symbol) const {
  return holdings_.at(symbol);
}

const std::map<std::string, Holding>& Account::holdings() const {
  return holdings_;
}

const std::map<OrderId, OrderState>& Account::orders() const {
  return orders_;
}

const std::deque<Trade>& Account::recent_fills() const {
  return recent_fills_;
}

long double Account::cash() const {
  return cash_;
}

long double Account::fees() const {
  return fees_;
}

std::size_t Account::trade_count() const {
  return trades_.size();
}

bool Account::has_ioc(const std::string& symbol) const {
  return std::any_of(orders_.begin(), orders_.end(), [&](const auto& entry) {
    return marketlab::orders::fixed_string(entry.second.symbol) == symbol &&
           entry.second.timeInForce == TimeInForce::IOC;
  });
}
}  // namespace midas::strategy
