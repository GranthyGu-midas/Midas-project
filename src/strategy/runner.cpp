#include "strategy/runner.hpp"

#include "strategy/feed/subscriber.hpp"
#include "strategy/gateway.hpp"
#include "strategy/performance.hpp"
#include "strategy/replay_control.hpp"
#include "shared_data/runtime/thread.hpp"
#include "shared_data/runtime/replay_speed.hpp"
#include "shared_data/orders/decimal.hpp"

#include <unistd.h>

#include <fstream>
#include <cstdlib>
#include <iomanip>
#include <iostream>
#include <mutex>
#include <sstream>
#include <thread>

namespace midas::strategy {
namespace {
using namespace marketlab::runtime;

std::string json(const std::string& text) {
  std::string result = "\"";
  for (const unsigned char c : text) {
    if (c == '"' || c == '\\') {
      result += '\\';
      result += static_cast<char>(c);
    } else if (c == '\n')
      result += "\\n";
    else if (c == '\r')
      result += "\\r";
    else if (c == '\t')
      result += "\\t";
    else if (c < 32)
      result += '?';
    else
      result += static_cast<char>(c);
  }
  return result + '"';
}

std::string decimal(Quantity quantity) {
  std::ostringstream out;
  out << std::fixed << std::setprecision(8)
      << static_cast<long double>(quantity) / marketlab::decimal_scale;
  return out.str();
}

class Log {
 public:
  explicit Log(const std::filesystem::path& output)
      : colors_(isatty(STDOUT_FILENO) && !std::getenv("NO_COLOR")) {
    std::filesystem::create_directories(output);
    file_.open(output / "events.jsonl", std::ios::app);
    if (!file_)
      throw std::runtime_error("Cannot create strategy event log");
  }

  void write(const std::string& event, const std::string& detail) {
    const auto timestamp = marketlab::orders::unix_ns();
    const char* color = "\033[36m";
    if (event == "FILL" || event == "READY")
      color = "\033[32m";
    else if (event == "DISCONNECTED" || event == "ERROR" || event == "UNCLEAN_STOP")
      color = "\033[31m";
    else if (event == "PAUSED" || event == "REJECTED" || event == "STOPPING")
      color = "\033[33m";
    std::cout << (colors_ ? color : "") << event << ' ' << detail
              << (colors_ ? "\033[0m" : "") << std::endl;
    file_ << "{\"timestamp_ns\":" << timestamp << ",\"event\":" << json(event)
          << ",\"detail\":" << json(detail) << "}\n";
    file_.flush();
    if (!file_)
      throw std::runtime_error("Strategy event log write failed");
  }

 private:
  std::ofstream file_;
  bool colors_;
};

struct Observed {
  marketlab::md::MarketView view;
  Deadline advanced{};
};

class Feed {
 public:
  explicit Feed(const marketlab::md::Config& config)
      : thread_([this, config](const std::atomic_bool& stop) {
          try {
            marketlab::md::receive_market(config, 0, stop,
                [this](std::string_view, std::uint16_t id, const auto& view) {
                  std::lock_guard lock(mutex_);
                  auto& observed = views_[id];
                  if (view.snapshot &&
                      (!observed.view.snapshot ||
                       observed.view.snapshot->epoch != view.snapshot->epoch ||
                       observed.view.snapshot->index != view.snapshot->index))
                    observed.advanced = Clock::now();
                  observed.view = view;
                });
          } catch (const std::exception& error) {
            std::lock_guard lock(mutex_);
            error_ = error.what();
          }
        }) {
  }

  std::map<std::uint16_t, Observed> views() {
    std::lock_guard lock(mutex_);
    if (!error_.empty())
      throw std::runtime_error("Market subscriber failed: " + error_);
    return views_;
  }

 private:
  std::mutex mutex_;
  std::map<std::uint16_t, Observed> views_;
  std::string error_;
  StopThread thread_;
};

bool fresh(const Observed& observed, const Config& config, Deadline now, Timestamp unix_time,
           double speed) {
  // Slow replay still publishes healthy books less often. Fast replay never shortens
  // the wall-time network failure budget.
  const auto limit = replay_interval(std::chrono::milliseconds(config.stale_ms), std::min(1.0, speed));
  if (observed.view.status != marketlab::md::SyncStatus::Synced || !observed.view.snapshot ||
      now - observed.advanced >= limit)
    return false;
  const auto stamp = observed.view.snapshot->timestamp;
  // Publisher timestamps are wall time; local monotonic age also guards clock changes.
  return stamp <= unix_time && unix_time - stamp < static_cast<std::uint64_t>(limit.count());
}

std::string summary(const Config& config, const Account& account, bool ready,
                    bool clean, std::uint64_t reconnects, const ReplayControl& replay,
                    const PerformanceValue& performance, double speed) {
  std::ostringstream out;
  out << std::setprecision(18)
      << "{\"strategy\":" << json(config.strategy) << ",\"user\":" << json(config.user)
      << ",\"reconciled\":" << (ready ? "true" : "false")
      << ",\"clean_stop\":" << (clean ? "true" : "false")
      << ",\"timestamp_ms\":" << marketlab::orders::unix_ns() / 1000000
      << ",\"cash\":" << account.cash() << ",\"fees\":" << account.fees()
      << ",\"reserved_cash\":" << account.reserved_cash()
      << ",\"replay_enabled\":" << (replay.enabled() ? "true" : "false")
      << ",\"source_ms\":" << replay.source_time() / 1000000
      << ",\"replay_speed\":" << speed
      << ",\"performance\":{\"initialized\":" << (performance.initialized ? "true" : "false")
      << ",\"valid\":" << (performance.valid ? "true" : "false")
      << ",\"initial_equity\":" << performance.initial_equity
      << ",\"equity\":" << performance.equity << ",\"net_pnl\":" << performance.net_pnl
      << ",\"hold_pnl\":" << performance.hold_pnl << ",\"fees\":" << performance.fees
      << ",\"carried_trades\":" << performance.carried_trades << '}'
      << ",\"trades\":" << account.trade_count()
      << ",\"open_orders\":" << account.orders().size()
      << ",\"reconnects\":" << reconnects << ",\"products\":{";
  bool first = true;
  for (const auto& [symbol, holding] : account.holdings()) {
    out << (first ? "" : ",") << json(symbol)
        << ":{\"position\":" << json(decimal(holding.position))
        << ",\"bought\":" << json(decimal(holding.bought))
        << ",\"sold\":" << json(decimal(holding.sold)) << '}';
    first = false;
  }
  out << "},\"orders\":[";
  first = true;
  for (const auto& [id, order] : account.orders()) {
    out << (first ? "" : ",") << "{\"id\":" << json(std::to_string(id))
        << ",\"symbol\":" << json(marketlab::orders::fixed_string(order.symbol))
        << ",\"side\":" << json(order.side == Side::Buy ? "buy" : "sell")
        << ",\"tif\":" << json(order.timeInForce == TimeInForce::IOC ? "IOC" : "GTC")
        << ",\"price\":" << json(decimal(order.price))
        << ",\"original\":" << json(decimal(order.originalQuantity))
        << ",\"filled\":" << json(decimal(order.filledQuantity))
        << ",\"remaining\":" << json(decimal(order.remainingQuantity))
        << ",\"canceled\":" << json(decimal(order.canceledQuantity)) << '}';
    first = false;
  }
  out << "],\"recent_fills\":[";
  first = true;
  for (auto it = account.recent_fills().rbegin(); it != account.recent_fills().rend(); ++it) {
    const auto& trade = *it;
    out << (first ? "" : ",") << "{\"id\":" << json(std::to_string(trade.tradeId))
        << ",\"order_id\":" << json(std::to_string(trade.orderId))
        << ",\"timestamp_ms\":" << trade.timestamp / 1000000
        << ",\"symbol\":" << json(marketlab::orders::fixed_string(trade.symbol))
        << ",\"side\":" << json(trade.side == Side::Buy ? "buy" : "sell")
        << ",\"price\":" << json(decimal(trade.price))
        << ",\"quantity\":" << json(decimal(trade.quantity)) << '}';
    first = false;
  }
  out << "]}";
  return out.str();
}

void save_summary(const std::filesystem::path& output, const std::string& text) {
  const auto temporary = output / "summary.json.tmp";
  {
    std::ofstream file(temporary);
    file << text << '\n';
    file.close();
    if (!file)
      throw std::runtime_error("Cannot write strategy summary");
  }
  std::filesystem::rename(temporary, output / "summary.json");
}
}  // namespace

int run(const Config& config,
        const marketlab::md::Config& market,
        const std::string& password,
        const RunOptions& options,
        const std::atomic_bool& stop) {
  Log log(options.output);
  Account account(config);
  Gateway gateway(config, password, account, [&](const auto& event, const auto& detail) {
    log.write(event, detail);
  });
  Feed feed(market);
  ReplayControl replay(options.replay_control);
  ReplaySpeed speed(market.replay_speed_file);
  Performance performance(config, options.performance_directory);
  std::map<std::string, long double> marks;
  std::map<std::string, std::unique_ptr<Strategy>> strategies;
  std::map<std::uint16_t, bool> available;
  for (const auto& product : config.products)
    strategies.emplace(product.symbol, make_strategy(config.strategy));
  const auto started = Clock::now();
  const auto business_start = marketlab::orders::unix_ns();
  Deadline business_now{};
  auto report_at = started;
  Deadline stop_deadline{};
  bool stopping = false;
  bool clean = false;
  bool failed = false;
  std::size_t next_product = 0;
  log.write("START", "strategy=" + config.strategy + " user=" + config.user +
      " gateway=" + config.gateway_host + ":" + std::to_string(config.gateway_port) +
      " feed=UDP+TCP output=" + options.output.string() +
      "; awaiting own order snapshot, trade history and instrument increments");
  try {
    for (;;) {
      gateway.tick();
      replay.poll(Clock::now());
      // Copy the feed before reading the clocks. A concurrent update must not
      // appear to come from the future relative to the start of this iteration.
      const auto observations = feed.views();
      const auto now = Clock::now();
      const auto wall_time = marketlab::orders::unix_ns();
      if (speed.refresh(now))
        log.write("REPLAY_SPEED", "speed=" + std::to_string(speed.value()));
      business_now = std::max(business_now, Deadline(speed.elapsed(business_start, wall_time)));
      std::map<std::uint16_t, std::optional<Quote>> quotes;
      marks.clear();
      for (const auto& product : config.products) {
        const auto found = observations.find(product.id);
        const auto observed = found == observations.end() ? Observed{} : found->second;
        auto prices = observed.view.snapshot ? quote(*observed.view.snapshot) : std::nullopt;
        if (!fresh(observed, config, now, wall_time, speed.value()) ||
            (observed.view.snapshot && observed.view.snapshot->timestamp < replay.market_after()))
          prices.reset();
        quotes[product.id] = prices;
        if (prices)
          marks[product.symbol] = (static_cast<long double>(prices->bid) + prices->ask) /
                                 (2 * static_cast<long double>(decimal_scale));
      }
      performance.update(account, marks, gateway.ready() &&
                         (replay.enabled() || performance.value().initialized), wall_time,
                         replay.source_time(), false, speed.value());
      if (!stopping && (stop.load() || replay.complete() ||
          (options.duration_seconds && now - started >= std::chrono::seconds(options.duration_seconds)))) {
        stopping = true;
        stop_deadline = now + std::chrono::milliseconds(config.shutdown_timeout_ms);
        log.write("STOPPING", "No new exposure; canceling this account's remaining orders");
      }
      if (stopping) {
        if (gateway.ready() && !gateway.busy()) {
          if (account.orders().empty()) {
            clean = true;
            break;
          }
          gateway.submit(cancel(account.orders().begin()->second, "strategy_shutdown"));
        }
        if (now >= stop_deadline)
          break;
      } else {
        for (std::size_t offset = 0; offset < config.products.size(); ++offset) {
          const auto index = (next_product + offset) % config.products.size();
          const auto& product = config.products[index];
          const auto& prices = quotes.at(product.id);
          const bool usable = prices.has_value();
          const bool tradable = usable && gateway.ready() && replay.enabled() &&
                               (options.performance_directory.empty() || performance.value().initialized);
          if (!available.contains(product.id) || available[product.id] != tradable) {
            available[product.id] = tradable;
            log.write(tradable ? "MARKET_READY" : "PAUSED", "symbol=" + product.symbol +
                (tradable ? " fresh synchronized five-level book" :
                 " waiting for replay, a usable book and a reconciled Gateway session"));
          }
          if (!gateway.ready() || gateway.busy())
            continue;
          std::optional<Action> action;
          // Cancel stale quotes even when the strategy's ordinary timer is not due.
          for (const auto& [id, order] : account.orders()) {
            (void)id;
            if (marketlab::orders::fixed_string(order.symbol) == product.symbol &&
                order.timeInForce == TimeInForce::GTC &&
                (!usable || !replay.enabled() || config.strategy != "maker")) {
              action = cancel(order, !replay.enabled() ? "replay_paused" :
                              usable ? "remove_previous_strategy_quote" : "stale_market");
              break;
            }
          }
          if (!action && tradable && !account.has_ioc(product.symbol)) {
            const auto& holding = account.holding(product.symbol);
            action = strategies.at(product.symbol)->decide(
                {config, holding, account, *prices, business_now, wall_time,
                 speed.elapsed(holding.last_buy_time, wall_time)});
          }
          if (!action)
            continue;
          if (action->kind == ActionKind::New) {
            const auto& holding = account.holding(product.symbol);
            if (action->quantity <= 0 || action->price <= 0 ||
                action->price % holding.price_tick || action->quantity % holding.quantity_step ||
                action->quantity > account.capacity(product.symbol, action->side, action->price))
              throw std::runtime_error("Strategy generated an invalid or unreserved order");
          }
          gateway.submit(*action);
          next_product = (index + 1) % config.products.size();
          break;
        }
      }
      if (now >= report_at) {
        const auto text = summary(config, account, gateway.ready(), false, gateway.reconnects(),
                                  replay, performance.value(), speed.value());
        log.write("ACCOUNT", text);
        save_summary(options.output, text);
        report_at = now + std::chrono::seconds(1);
      }
      std::this_thread::sleep_for(replay_interval(std::chrono::milliseconds(5), speed.value()));
    }
  } catch (const std::exception& error) {
    failed = true;
    log.write("ERROR", error.what());
  }
  performance.update(account, marks, gateway.ready() && performance.value().valid,
                     marketlab::orders::unix_ns(), replay.source_time(), true);
  const auto text = summary(config, account, gateway.ready(), clean, gateway.reconnects(),
                            replay, performance.value(), speed.value());
  save_summary(options.output, text);
  log.write(clean ? "STOPPED" : "UNCLEAN_STOP",
      clean ? "All known working orders canceled; positions retained; " + text :
      "Could not confirm a complete shutdown; inspect/reconcile this account before reusing it; " + text);
  return failed ? 1 : clean ? 0 : 2;
}
}  // namespace midas::strategy
