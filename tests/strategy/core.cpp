#include "strategy/account.hpp"
#include "strategy/performance.hpp"
#include "strategy/replay_control.hpp"
#include "strategy/strategies/strategy.hpp"
#include "strategy/feed/recovery.hpp"
#include "shared_data/orders/decimal.hpp"
#include "shared_data/orders/engine_link.hpp"
#include "shared_data/runtime/replay_speed.hpp"
#include "harness.hpp"

#include <cmath>
#include <fstream>
#include <limits>

namespace {
using namespace midas::strategy;
using namespace marketlab::orders;
using namespace std::chrono_literals;

Quantity units(const std::string& value) {
  return parse_decimal(value);
}

Config configuration() {
  Config config;
  config.initial_cash = 1000;
  config.products = {
      {1, "BTC", units("0.1"), units("1"), units("2"), units("0.3")},
      {2, "ETH", units("1"), units("2"), units("10"), units("3")}};
  return config;
}

void instruments(Account& account) {
  for (const auto& [symbol, holding] : account.holdings()) {
    (void)holding;
    InstrumentInfo info{};
    put_string(info.symbol, symbol);
    info.priceTick = units("0.01");
    info.quantityStep = 1;
    account.instrument(info);
  }
}

Trade fill(TradeId id, Side side, const std::string& quantity, Timestamp timestamp = 1000000000) {
  Trade trade{};
  trade.tradeId = id;
  trade.orderId = 10;
  put_string(trade.symbol, "BTC");
  trade.side = side;
  trade.price = units("100");
  trade.quantity = units(quantity);
  trade.timestamp = timestamp;
  return trade;
}

OrderState order(OrderId id, Side side, const std::string& price, const std::string& quantity) {
  OrderState result{};
  result.orderId = id;
  put_string(result.symbol, "BTC");
  result.side = side;
  result.price = units(price);
  result.originalQuantity = result.remainingQuantity = units(quantity);
  result.status = OrderStatus::Accepted;
  result.timeInForce = TimeInForce::GTC;
  return result;
}

Context context(const Config& config, const Account& account, int elapsed_ms, double imbalance = 0) {
  return {config, account.holding("BTC"), account,
          {units("99"), units("101"), 8, 2, imbalance},
          marketlab::runtime::Deadline{} + std::chrono::milliseconds(elapsed_ms),
          1000000000ULL + static_cast<Timestamp>(elapsed_ms) * 1000000};
}
}  // namespace

int main(int argc, char** argv) {
  demo::Suite suite(argc > 1 ? argv[1] : "/tmp/midas-strategy-core");
  const auto evidence = std::filesystem::path(argc > 1 ? argv[1] : "/tmp/midas-strategy-core");
  suite.test("Replay speed scales business time and preserves holding age across changes", [&] {
    using namespace marketlab::runtime;
    demo::require(replay_interval(200ms, 5) == 40ms && replay_interval(200ms, 0.5) == 400ms &&
                  replay_interval(200ms, 1) == 200ms, "Incorrect publication period scaling");
    for (const double invalid : {0.0, -1.0, 0.001, 1001.0,
                                std::numeric_limits<double>::infinity(),
                                std::numeric_limits<double>::quiet_NaN()}) {
      bool rejected = false;
      try {
        replay_interval(200ms, invalid);
      } catch (const std::exception&) {
        rejected = true;
      }
      demo::require(rejected, "Invalid replay speed accepted");
    }
    const auto path = evidence / ("speed-" + std::to_string(unix_ns()));
    {
      std::ofstream file(path);
      file << "MIDAS_REPLAY_SPEED 1\n1000000000 5\n3000000000 0.5\n7000000000 2\n";
    }
    ReplaySpeed speed(path);
    speed.refresh(Deadline{});
    demo::require(speed.value() == 2 && speed.elapsed(2000000000, 8000000000) == 9s &&
                  speed.elapsed(0, 8000000000) == 15s && speed.elapsed(8, 7) == 0ns,
                  "Speed changes retroactively changed elapsed holding time");
    ReplaySpeed restored(path);
    restored.refresh(Deadline{});
    demo::require(restored.elapsed(2000000000, 8000000000) == 9s,
                  "Restart lost the speed timeline");
    auto config = configuration();
    config.twap_interval_ms = 1000;
    config.decision_ms = 1000;
    config.max_hold_ms = 1000;
    Account account(config);
    instruments(account);
    for (const auto* name : {"maker", "twap"}) {
      auto strategy = make_strategy(name);
      auto observation = context(config, account, 0);
      demo::require(strategy->decide(observation).has_value(), "Initial action missing");
      observation.now = Deadline(speed.elapsed(1000000000, 1199999999));
      demo::require(!strategy->decide(observation), "Business timer fired early");
      observation.now = Deadline(speed.elapsed(1000000000, 1200000000));
      demo::require(strategy->decide(observation).has_value(), "5x business timer did not accelerate");
    }
    account.fill(fill(1, Side::Buy, "0.1"));
    auto observation = context(config, account, 200, 0.6);
    observation.holding_age = speed.elapsed(1000000000, 1199999999);
    demo::require(!make_imbalance()->decide(observation), "Holding limit fired early");
    observation.holding_age = speed.elapsed(1000000000, 1200000000);
    const auto exit = make_imbalance()->decide(observation);
    demo::require(exit && exit->reason == "holding_time_limit", "Holding limit ignored replay time");
    const auto published = evidence / ("published-speed-" + std::to_string(unix_ns()));
    publish_replay_speed(published, 5);
    ReplaySpeed reader(published);
    reader.refresh(Deadline{});
    demo::require(reader.value() == 5, "Speed publication was not readable");
  });
  suite.test("Slow replay extends quote freshness without scaling socket timeouts", [] {
    using namespace marketlab;
    md::MarketRecovery recovery({{1, "BTC"}}, {}, runtime::Deadline{});
    recovery.set_replay_speed(0.1);
    const md::Message snapshot{
        md::Kind::Snapshot, {}, 1, 0, 1,
        {{md::Side::Buy, units("99"), 1, 1}, {md::Side::Sell, units("101"), 1, 1}}};
    recovery.udp(snapshot, runtime::Deadline{});
    const auto request = recovery.next_request(runtime::Deadline{});
    demo::require(request.has_value(), "Initial quote did not request epoch confirmation");
    recovery.complete(*request, snapshot, runtime::Deadline{});
    recovery.tick(runtime::Deadline{} + 2s);
    demo::require(recovery.view(1).status == md::SyncStatus::Synced,
                  "Slow Publisher cadence was mistaken for a feed outage");
    recovery.tick(runtime::Deadline{} + 16s);
    demo::require(recovery.view(1).status != md::SyncStatus::Synced,
                  "Slow replay disabled feed freshness checks entirely");
  });
  suite.test("PnL sampling follows replay speed", [&] {
    const auto config = configuration();
    Account account(config);
    instruments(account);
    const auto directory = evidence / ("fast-performance-" + std::to_string(unix_ns()));
    Performance performance(config, directory);
    const std::map<std::string, long double> marks{{"BTC", 100}, {"ETH", 50}};
    performance.update(account, marks, true, 1000000000, 0, false, 5);
    performance.update(account, marks, true, 1039999999, 0, false, 5);
    performance.update(account, marks, true, 1040000000, 0, false, 5);
    std::ifstream input(directory / "equity.csv");
    std::size_t lines = 0;
    for (std::string line; std::getline(input, line);)
      ++lines;
    demo::require(lines == 3, "5x PnL sampling did not retain a 200ms replay interval");
  });
  suite.test("PnL includes starting inventory and fees without double-counting reserved cash", [&] {
    auto config = configuration();
    config.fee_bps = 10;
    Account account(config);
    instruments(account);
    const auto directory = evidence / ("performance-" + std::to_string(unix_ns()));
    Performance performance(config, directory);
    std::map<std::string, long double> marks{{"BTC", 100}, {"ETH", 50}};
    performance.update(account, marks, true, 1000000000, 10000000000);
    demo::require(performance.value().initial_equity == 1200 && performance.value().net_pnl == 0,
                  "Starting crypto inventory was omitted from the baseline");
    account.order(order(10, Side::Buy, "100", "0.2"));
    performance.update(account, marks, true, 1200000000, 10200000000);
    demo::require(performance.value().net_pnl == 0, "Reserved cash was subtracted twice");
    account.fill(fill(1, Side::Buy, "0.1"));
    marks["BTC"] = 110;
    performance.update(account, marks, true, 1400000000, 10400000000);
    demo::require(std::abs(performance.value().net_pnl - 10.99L) < 1e-9L &&
                  performance.value().hold_pnl == 10, "Incorrect fee-inclusive mark-to-market PnL");
    Performance resumed(config, directory);
    resumed.update(account, marks, true, 1600000000, 10600000000);
    demo::require(std::abs(resumed.value().net_pnl - 10.99L) < 1e-9L &&
                  resumed.value().initial_equity == 1200, "Resume reset the PnL baseline");
    marks.erase("ETH");
    resumed.update(account, marks, true, 1800000000, 10800000000);
    demo::require(!resumed.value().valid, "Missing quote produced a valid portfolio mark");
  });
  suite.test("Replay lifecycle rejects missing or stale heartbeats and preserves source time", [&] {
    const auto path = evidence / ("control-" + std::to_string(unix_ns()));
    ReplayControl control(path);
    const auto now = marketlab::runtime::Deadline{};
    control.poll(now, 1000000000);
    demo::require(!control.enabled(), "Missing coordinator enabled trading");
    {
      std::ofstream output(path);
      output << "MIDAS_REPLAY 1 1000000000 1 0 123456789 1000000000\n";
    }
    control.poll(now + 100ms, 1100000000);
    demo::require(control.enabled() && control.source_time() == 123456789,
                  "Active replay was not enabled");
    control.poll(now + 2s, 3000000000);
    demo::require(!control.enabled(), "Stale coordinator kept trading enabled");
    {
      std::ofstream output(path);
      output << "MIDAS_REPLAY 1 3100000000 0 1 223456789 1000000000\n";
    }
    control.poll(now + 2100ms, 3100000000);
    demo::require(control.complete() && !control.enabled(), "Replay completion did not stop decisions");
    {
      std::ofstream output(path);
      output << "MIDAS_REPLAY 1 " << unix_ns() << " 1 0 323456789 1000000000\n";
    }
    ReplayControl live(path);
    live.poll(marketlab::runtime::Clock::now());
    demo::require(live.enabled() && live.source_time() == 323456789,
                  "Fresh heartbeat was rejected by the live clock check");
    {
      std::ofstream output(path);
      output << "MIDAS_REPLAY 1 4100000001 1 0 423456789 1000000000\n";
    }
    control.poll(now + 3100ms, 4100000000);
    demo::require(!control.enabled(), "A genuinely future heartbeat enabled decisions");
  });
  suite.test("Own fills drive inventory; history overlap is deduplicated", [] {
    const auto config = configuration();
    Account account(config);
    instruments(account);
    account.order(order(10, Side::Buy, "100", "0.2"));
    demo::require(account.holding("BTC").position == units("1"), "Sending changed inventory");
    auto trade = fill(123, Side::Buy, "0.05");
    demo::require(account.fill(trade), "First fill ignored");
    demo::require(!account.fill(trade), "Duplicate live fill applied");
    TradeHistoryRecord historical{};
    historical.tradeId = trade.tradeId;
    historical.timestamp = trade.timestamp;
    historical.buyOrderId = trade.orderId;
    historical.sellOrderId = 20;
    put_string(historical.symbol, "BTC");
    put_string(historical.buyer, "alice");
    put_string(historical.seller, "background");
    historical.price = trade.price;
    historical.quantity = trade.quantity;
    demo::require(!account.fill(historical), "History/live overlap counted twice");
    demo::require(account.cash() == 995 && account.holding("BTC").position == units("1.05"),
                  "Incorrect cash/position");
    account.reset();
    instruments(account);
    demo::require(account.fill(historical), "History reconstruction failed");
    demo::require(account.cash() == 995 && account.trade_count() == 1, "Reconnect doubled assets");
  });
  suite.test("Recent own fills are bounded, time ordered and rebuilt without duplicates", [] {
    Account account(configuration());
    for (TradeId id = 1; id <= 70; ++id)
      account.fill(fill(id, Side::Buy, "0.001", (100 - id) * 1000000));
    const auto& recent = account.recent_fills();
    demo::require(recent.size() == 64 && account.trade_count() == 70, "Bounded view lost total count");
    demo::require(recent.front().tradeId == 64 && recent.back().tradeId == 1,
                  "Out-of-order history did not retain the newest fills");
    demo::require(!account.fill(fill(1, Side::Buy, "0.001")), "Recent fill repeated");
    account.reset();
    demo::require(account.recent_fills().empty() && account.trade_count() == 0,
                  "Reconnect retained old view before history rebuild");
  });
  suite.test("Open orders reserve shared cash and inventory; fees are charged once", [] {
    auto config = configuration();
    config.initial_cash = 100;
    config.fee_bps = 10;
    Account account(config);
    instruments(account);
    account.order(order(10, Side::Buy, "100", "0.5"));
    const auto remaining = account.capacity("ETH", Side::Buy, units("100"));
    demo::require(remaining == units("0.49900099"), "Cash was not reserved across products");
    account.order(order(20, Side::Sell, "101", "0.7"));
    demo::require(account.capacity("BTC", Side::Sell, units("99")) == units("0.3"),
                  "Sell orders can overspend inventory");
    account.fill(fill(1, Side::Buy, "0.1"));
    demo::require(std::abs(account.cash() - 89.99L) < 1e-9L, "Fee/cash mismatch");
    demo::require(std::abs(account.fees() - 0.01L) < 1e-9L, "Fee mismatch");
  });
  suite.test("Maker keeps queue priority and cancels before repricing", [] {
    const auto config = configuration();
    Account account(config);
    instruments(account);
    auto strategy = make_strategy("maker");
    auto action = strategy->decide(context(config, account, 0));
    demo::require(action && action->side == Side::Buy && action->price == units("99"), "Initial bid");
    auto bid = order(10, Side::Buy, "99", "0.1");
    account.order(bid);
    action = strategy->decide(context(config, account, 1000));
    demo::require(action && action->side == Side::Sell && action->price == units("101"), "Initial ask");
    account.order(order(20, Side::Sell, "101", "0.1"));
    demo::require(!strategy->decide(context(config, account, 2000)), "Unchanged quote was requeued");
    auto changed = context(config, account, 3000);
    changed.market.bid = units("100");
    action = strategy->decide(changed);
    demo::require(action && action->kind == ActionKind::Cancel && action->order_id == 10,
                  "Price change did not cancel the old bid first");
    bid.status = OrderStatus::Canceled;
    bid.canceledQuantity = bid.remainingQuantity;
    bid.remainingQuantity = 0;
    account.order(bid);
    changed.now += 1000ms;
    action = strategy->decide(changed);
    demo::require(action && action->kind == ActionKind::New && action->price == units("100"),
                  "Replacement quote missing");
  });
  suite.test("Maker reduction uses filled plus desired remaining; partial fills are not topped up", [] {
    auto config = configuration();
    config.products[0].max_position = units("1.1");
    Account account(config);
    instruments(account);
    auto bid = order(10, Side::Buy, "99", "0.1");
    bid.filledQuantity = units("0.02");
    bid.remainingQuantity = units("0.08");
    bid.status = OrderStatus::PartiallyFilled;
    account.order(bid);
    account.order(order(20, Side::Sell, "101", "0.1"));
    account.fill(fill(1, Side::Buy, "0.02"));
    auto strategy = make_strategy("maker");
    demo::require(!strategy->decide(context(config, account, 0)), "Partial fill unnecessarily replaced");
    account.fill(fill(2, Side::Buy, "0.05"));
    auto action = strategy->decide(context(config, account, 1000));
    demo::require(action && action->kind == ActionKind::Reduce &&
                  action->quantity == units("0.05") && action->order_id == 10,
                  "Reduction target must include 0.02 filled plus 0.03 remaining");
  });
  suite.test("TWAP targets actual cumulative buys, skips missed slots and never catches up in a burst", [] {
    const auto config = configuration();
    Account account(config);
    instruments(account);
    auto strategy = make_strategy("twap");
    auto action = strategy->decide(context(config, account, 0));
    demo::require(action && action->tif == TimeInForce::IOC &&
                  action->quantity == units("0.1") && action->price == units("101"), "Initial TWAP");
    account.fill(fill(1, Side::Buy, "0.04"));
    demo::require(!strategy->decide(context(config, account, 9999)), "Early slice");
    action = strategy->decide(context(config, account, 100000));
    demo::require(action && action->quantity == units("0.1"), "Missed intervals caused a large catch-up");
    demo::require(!strategy->decide(context(config, account, 100001)), "Repeated catch-up slice");
    account.fill(fill(2, Side::Buy, "0.21"));
    action = strategy->decide(context(config, account, 110000));
    demo::require(action && action->quantity == units("0.05"), "Target overshoot");
    account.fill(fill(3, Side::Buy, "0.05"));
    demo::require(!make_strategy("twap")->decide(context(config, account, 120000)),
                  "Recreated strategy forgot cumulative target");
  });
  suite.test("Five-level imbalance entry, cooldown, partial exit and timeout use only owned exposure", [] {
    const auto config = configuration();
    Account account(config);
    instruments(account);
    auto strategy = make_strategy("imbalance");
    demo::require(!strategy->decide(context(config, account, 0, 0.2)), "Weak signal entered");
    auto action = strategy->decide(context(config, account, 10, 0.6));
    demo::require(action && action->side == Side::Buy, "Strong signal failed to enter");
    account.fill(fill(1, Side::Buy, "0.04", 1010000000));
    demo::require(!strategy->decide(context(config, account, 500, -0.5)), "Cooldown ignored");
    action = strategy->decide(context(config, account, 1010, -0.5));
    demo::require(action && action->side == Side::Sell && action->quantity == units("0.04"),
                  "Sold initial inventory instead of strategy exposure");
    account.fill(fill(2, Side::Sell, "0.02", 2010000000));
    action = strategy->decide(context(config, account, 11000, 0.6));
    demo::require(action && action->quantity == units("0.02") &&
                  action->reason == "holding_time_limit", "Timeout did not exit partial remainder");
  });
  suite.test("Book signal consumes only visible levels and rejects empty/crossed books", [] {
    marketlab::md::Message book{};
    book.levels = {{marketlab::md::Side::Buy, units("99"), 6, 1},
                   {marketlab::md::Side::Buy, units("98"), 2, 1},
                   {marketlab::md::Side::Sell, units("101"), 2, 1}};
    auto value = quote(book);
    demo::require(value && std::abs(value->imbalance - 0.6) < 1e-12 &&
                  value->bid == units("99"), "Visible-depth signal incorrect");
    book.levels.back().price = units("99");
    demo::require(!quote(book), "Crossed quote was usable");
    book.levels.clear();
    demo::require(!quote(book), "Empty quote was usable");
  });
  suite.test("Configuration and instrument validation reject unsupported values", [] {
    auto config = configuration();
    validate(config);
    config.products[1].id = 1;
    bool rejected = false;
    try {
      validate(config);
    } catch (const std::exception&) {
      rejected = true;
    }
    demo::require(rejected, "Duplicate publisher symbol accepted");
    config = configuration();
    config.products[0].order_quantity = 1;
    Account account(config);
    InstrumentInfo info{};
    put_string(info.symbol, "BTC");
    info.priceTick = units("0.01");
    info.quantityStep = units("0.001");
    rejected = false;
    try {
      account.instrument(info);
    } catch (const std::exception&) {
      rejected = true;
    }
    demo::require(rejected, "Off-step size accepted");
  });
  return suite.finish();
}
