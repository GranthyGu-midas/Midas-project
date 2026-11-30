#pragma once

#include "strategy/account.hpp"
#include "strategy/strategies/strategy.hpp"
#include "shared_data/orders/engine_link.hpp"

#include <deque>
#include <functional>
#include <span>

namespace midas::strategy {
using Emit = std::function<void(const std::string&, const std::string&)>;

class Gateway {
 public:
  Gateway(const Config& config, std::string password, Account& account, Emit emit);
  void tick();
  void submit(const Action& action);
  bool ready() const;
  bool busy() const;
  bool connected() const;
  std::uint64_t reconnects() const;

 private:
  enum class Phase { Offline, Login, History, Instruments, Ready };
  Config config_;
  std::string password_;
  Account& account_;
  Emit emit_;
  marketlab::runtime::Fd socket_;
  marketlab::orders::Bytes input_;
  Phase phase_ = Phase::Offline;
  RequestId next_request_ = 1;
  RequestId pending_ = 0;
  bool business_pending_ = false;
  OrderId settling_ioc_ = 0;
  bool login_accepted_ = false;
  bool history_fanout_ = false;
  bool was_ready_ = false;
  bool outage_notice_ = false;
  std::size_t instrument_index_ = 0;
  std::uint64_t reconnects_ = 0;
  marketlab::runtime::Deadline deadline_{};
  marketlab::runtime::Deadline retry_at_{};
  std::deque<TradeHistoryEnd> pages_;
  std::map<std::uint16_t, std::uint32_t> page_counts_;
  std::map<std::uint16_t, TradeId> history_last_;
  TradeHistoryRequest history_request_{};

  void connect();
  void disconnected(const std::string& reason);
  void receive();
  void message(const Header& header, std::span<const std::uint8_t> frame);
  void send(std::span<const std::uint8_t> frame, RequestId id, bool business = false);
  RequestId request_id();
  void start_history();
  void next_history();
  void next_instrument();
};
}  // namespace midas::strategy
