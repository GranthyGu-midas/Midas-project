#include "strategy/gateway.hpp"

#include "shared_data/orders/decimal.hpp"

#include <sys/socket.h>

#include <array>
#include <cerrno>
#include <cstring>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace midas::strategy {
namespace {
using namespace marketlab::orders;
using namespace marketlab::runtime;

class Disconnected : public std::runtime_error {
 public:
  using std::runtime_error::runtime_error;
};

std::string order_text(const OrderState& order) {
  std::ostringstream text;
  text << "symbol=" << fixed_string(order.symbol) << " order=" << order.orderId
       << " side=" << (order.side == Side::Buy ? "BUY" : "SELL")
       << " price=" << format_decimal(order.price)
       << " original=" << format_decimal(order.originalQuantity)
       << " filled=" << format_decimal(order.filledQuantity)
       << " remaining=" << format_decimal(order.remainingQuantity)
       << " canceled=" << format_decimal(order.canceledQuantity)
       << " status=" << static_cast<unsigned>(order.status);
  return text.str();
}
}  // namespace

Gateway::Gateway(const Config& config, std::string password, Account& account, Emit emit)
    : config_(config),
      password_(std::move(password)),
      account_(account),
      emit_(std::move(emit)) {
}

RequestId Gateway::request_id() {
  if (next_request_ == std::numeric_limits<RequestId>::max())
    throw std::runtime_error("Gateway request IDs exhausted");
  return next_request_++;
}

void Gateway::send(std::span<const std::uint8_t> frame, RequestId id, bool business) {
  pending_ = id;
  business_pending_ = business;
  deadline_ = Clock::now() + std::chrono::milliseconds(config_.request_timeout_ms);
  try {
    send_all(socket_.get(), frame, Clock::now() + std::chrono::milliseconds(200));
  } catch (const std::exception& error) {
    throw Disconnected(error.what());
  }
}

void Gateway::connect() {
  try {
    socket_ = connect_tcp(config_.gateway_host, config_.gateway_port,
                          Clock::now() + std::chrono::milliseconds(200));
  } catch (const std::exception& error) {
    throw Disconnected(error.what());
  }
  account_.reset();
  login_accepted_ = false;
  instrument_index_ = 0;
  pages_.clear();
  page_counts_.clear();
  history_last_.clear();
  phase_ = Phase::Login;
  LoginRequest login{};
  login.header = {MessageType::LoginRequest, sizeof(login), request_id()};
  put_string(login.username, config_.user);
  put_string(login.password, password_);
  send(record_bytes(login), login.header.requestId);
}

void Gateway::disconnected(const std::string& reason) {
  if (!outage_notice_) {
    emit_("DISCONNECTED", reason + (business_pending_
        ? "; pending request outcome unknown; never replaying it"
        : "; decisions paused until orders and fills are reconciled"));
    outage_notice_ = true;
  }
  socket_.reset();
  input_.clear();
  phase_ = Phase::Offline;
  pending_ = 0;
  business_pending_ = false;
  settling_ioc_ = 0;
  retry_at_ = Clock::now() + std::chrono::milliseconds(config_.reconnect_ms);
}

void Gateway::tick() {
  try {
    if (!socket_) {
      if (Clock::now() < retry_at_)
        return;
      connect();
    }
    receive();
    if (busy() && Clock::now() >= deadline_)
      throw Disconnected("Gateway response timeout");
  } catch (const Disconnected& error) {
    disconnected(error.what());
  }
}

void Gateway::receive() {
  // Bound every drain so order traffic cannot starve strategy timers or signals.
  for (unsigned budget = 0; budget < 16; ++budget) {
    std::array<std::uint8_t, 4096> buffer{};
    const auto length = recv(socket_.get(), buffer.data(), buffer.size(), MSG_DONTWAIT);
    if (length < 0 && errno == EINTR)
      continue;
    if (length < 0 && (errno == EAGAIN || errno == EWOULDBLOCK))
      return;
    if (length <= 0)
      throw Disconnected("Gateway TCP connection closed");
    input_.insert(input_.end(), buffer.begin(), buffer.begin() + length);
    std::size_t used = 0;
    while (input_.size() - used >= sizeof(Header)) {
      const auto header = copy_record<Header>(std::span(input_).subspan(used, sizeof(Header)));
      if (header.messageLength < sizeof(Header) || header.messageLength > max_client_frame)
        throw std::runtime_error("Invalid Gateway frame length");
      if (input_.size() - used < header.messageLength)
        break;
      const auto frame = std::span<const std::uint8_t>(input_).subspan(used, header.messageLength);
      if (!valid_client_record(frame, false))
        throw std::runtime_error("Invalid Gateway record");
      message(header, frame);
      used += header.messageLength;
    }
    input_.erase(input_.begin(), input_.begin() + static_cast<std::ptrdiff_t>(used));
  }
}

void Gateway::start_history() {
  phase_ = Phase::History;
  history_fanout_ = true;
  history_request_ = {};
  history_request_.header = {MessageType::TradeHistoryRequest, sizeof(history_request_), request_id()};
  history_request_.limit = trade_history_page_limit;
  send(record_bytes(history_request_), history_request_.header.requestId);
}

void Gateway::next_history() {
  history_fanout_ = false;
  if (pages_.empty()) {
    phase_ = Phase::Instruments;
    next_instrument();
    return;
  }
  const auto page = pages_.front();
  pages_.pop_front();
  history_request_ = {};
  history_request_.header = {MessageType::TradeHistoryRequest, sizeof(history_request_), request_id()};
  history_request_.shard = page.shard;
  history_request_.limit = trade_history_page_limit;
  history_request_.afterOffset = page.nextOffset;
  history_request_.throughOffset = page.throughOffset;
  send(record_bytes(history_request_), history_request_.header.requestId);
}

void Gateway::next_instrument() {
  if (instrument_index_ == config_.products.size()) {
    phase_ = Phase::Ready;
    pending_ = 0;
    business_pending_ = false;
    if (was_ready_)
      ++reconnects_;
    was_ready_ = true;
    outage_notice_ = false;
    std::ostringstream text;
    text << "account=" << config_.user << " orders=" << account_.orders().size()
         << " trades=" << account_.trade_count() << " cash=" << account_.cash()
         << " reconnects=" << reconnects_;
    emit_("READY", text.str());
    return;
  }
  InstrumentRequest request{};
  request.header = {MessageType::InstrumentRequest, sizeof(request), request_id()};
  put_string(request.symbol, config_.products[instrument_index_].symbol);
  send(record_bytes(request), request.header.requestId);
}

void Gateway::message(const Header& header, std::span<const std::uint8_t> frame) {
  if (header.messageType == MessageType::Trade) {
    const auto trade = copy_record<Trade>(frame);
    if (account_.fill(trade)) {
      emit_("FILL", "symbol=" + fixed_string(trade.symbol) +
          " trade=" + std::to_string(trade.tradeId) +
          " order=" + std::to_string(trade.orderId) +
          " side=" + (trade.side == Side::Buy ? "BUY" : "SELL") +
          " price=" + format_decimal(trade.price) +
          " quantity=" + format_decimal(trade.quantity));
    }
    return;
  }
  if (header.messageType == MessageType::OrderUpdate) {
    const auto update = copy_record<OrderUpdate>(frame);
    account_.order(update.order);
    emit_("ORDER", order_text(update.order) + " reason=" + std::to_string(static_cast<unsigned>(update.reason)));
    if (header.requestId) {
      if (header.requestId != pending_ || !business_pending_)
        throw std::runtime_error("Unexpected order acknowledgement");
      pending_ = 0;
      business_pending_ = false;
      if (update.order.timeInForce == TimeInForce::IOC && update.order.remainingQuantity)
        settling_ioc_ = update.order.orderId;
    }
    if (update.order.orderId == settling_ioc_ && !update.order.remainingQuantity)
      settling_ioc_ = 0;
    return;
  }
  if (header.requestId != pending_)
    throw std::runtime_error("Unexpected Gateway response request ID");
  if (header.messageType == MessageType::RequestRejected) {
    const auto reason = copy_record<RequestRejected>(frame).reason;
    emit_("REJECTED", "request=" + std::to_string(header.requestId) +
          " reason=" + std::to_string(static_cast<unsigned>(reason)));
    if (reason == RejectReason::InvalidCredentials)
      throw std::runtime_error("Strategy login credentials rejected");
    if (business_pending_) {
      pending_ = 0;
      business_pending_ = false;
      if (reason == RejectReason::CancelFailed || reason == RejectReason::ReduceFailed)
        throw Disconnected("Reconcile after an order ended during cancellation/reduction");
      return;
    }
    if (phase_ == Phase::History)
      throw Disconnected("Own trade history is temporarily unavailable");
    throw std::runtime_error("Gateway rejected session initialization");
  }
  if (header.messageType == MessageType::LoginAccepted && phase_ == Phase::Login) {
    if (copy_record<LoginAccepted>(frame).version != protocol_version)
      throw std::runtime_error("Unsupported Gateway protocol");
    login_accepted_ = true;
    return;
  }
  if (header.messageType == MessageType::ActiveOrderSnapshot && phase_ == Phase::Login) {
    if (!login_accepted_)
      throw std::runtime_error("Order snapshot arrived before login acknowledgement");
    const auto snapshot = copy_record<ActiveOrderSnapshot>(frame);
    if (snapshot.isEnd)
      start_history();
    else
      account_.order(snapshot.order);
    return;
  }
  if (header.messageType == MessageType::TradeHistoryRecord && phase_ == Phase::History) {
    const auto trade = copy_record<TradeHistoryRecord>(frame);
    const auto shard = static_cast<std::uint16_t>(trade.tradeId >> 48);
    if ((!history_fanout_ && shard != history_request_.shard) ||
        trade.tradeId <= history_last_[shard] ||
        ++page_counts_[shard] > trade_history_page_limit)
      throw std::runtime_error("Invalid or repeated trade history page");
    history_last_[shard] = trade.tradeId;
    account_.fill(trade);
    return;
  }
  if (header.messageType == MessageType::TradeHistoryEnd && phase_ == Phase::History) {
    const auto end = copy_record<TradeHistoryEnd>(frame);
    if (!end.shard) {
      if (!history_fanout_ || end.flags != history_all_shards)
        throw std::runtime_error("Invalid all-shards history marker");
      next_history();
    } else {
      const std::uint16_t shard = end.shard;
      if ((!history_fanout_ && shard != history_request_.shard) ||
          end.flags & ~history_more || end.count != page_counts_[shard] ||
          end.nextOffset > end.throughOffset)
        throw std::runtime_error("Invalid history page boundary");
      page_counts_[shard] = 0;
      if (end.flags & history_more) {
        if (!end.count || end.nextOffset <= history_request_.afterOffset)
          throw std::runtime_error("Trade history cursor did not advance");
        pages_.push_back(end);
      }
      if (!history_fanout_)
        next_history();
    }
    return;
  }
  if (header.messageType == MessageType::InstrumentInfo && phase_ == Phase::Instruments) {
    const auto instrument = copy_record<InstrumentInfo>(frame);
    if (fixed_string(instrument.symbol) != config_.products[instrument_index_].symbol)
      throw std::runtime_error("Instrument response does not match the request");
    account_.instrument(instrument);
    ++instrument_index_;
    next_instrument();
    return;
  }
  throw std::runtime_error("Unexpected Gateway message for the current session state");
}

void Gateway::submit(const Action& action) {
  if (!ready() || busy())
    throw std::runtime_error("Cannot submit before reconciliation or while a request is pending");
  const auto id = request_id();
  emit_("SEND", "request=" + std::to_string(id) + " symbol=" + action.symbol +
        " action=" + (action.kind == ActionKind::New ? "NEW" :
                       action.kind == ActionKind::Cancel ? "CANCEL" : "REDUCE") +
        " side=" + (action.side == Side::Buy ? "BUY" : "SELL") +
        " price=" + format_decimal(action.price) +
        " quantity=" + format_decimal(action.quantity) +
        " order=" + std::to_string(action.order_id) + " reason=" + action.reason);
  try {
    if (action.kind == ActionKind::New) {
      NewOrderRequest request{};
      request.header = {MessageType::NewOrderRequest, sizeof(request), id};
      put_string(request.symbol, action.symbol);
      request.side = action.side;
      request.price = action.price;
      request.quantity = action.quantity;
      request.timeInForce = action.tif;
      send(record_bytes(request), id, true);
    } else if (action.kind == ActionKind::Cancel) {
      CancelRequest request{};
      request.header = {MessageType::CancelRequest, sizeof(request), id};
      request.orderId = action.order_id;
      send(record_bytes(request), id, true);
    } else {
      ReduceRequest request{};
      request.header = {MessageType::ReduceRequest, sizeof(request), id};
      request.orderId = action.order_id;
      request.newTotalQuantity = action.quantity;
      send(record_bytes(request), id, true);
    }
  } catch (const Disconnected& error) {
    disconnected(error.what());
  }
}

bool Gateway::ready() const {
  return phase_ == Phase::Ready;
}

bool Gateway::busy() const {
  return pending_ != 0 || settling_ioc_ != 0;
}

bool Gateway::connected() const {
  return static_cast<bool>(socket_);
}

std::uint64_t Gateway::reconnects() const {
  return reconnects_;
}
}  // namespace midas::strategy
