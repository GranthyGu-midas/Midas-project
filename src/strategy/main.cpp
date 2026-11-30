#include "strategy/runner.hpp"

#include "shared_data/orders/config.hpp"
#include "shared_data/orders/decimal.hpp"
#include "shared_data/orders/engine_link.hpp"
#include "shared_data/paths.hpp"
#include "shared_data/runtime/thread.hpp"

#include <termios.h>
#include <unistd.h>

#include <csignal>
#include <cstdlib>
#include <iostream>
#include <map>
#include <set>

namespace {
volatile std::sig_atomic_t interrupted = 0;

void on_signal(int) {
  interrupted = 1;
}

std::string password(const std::string& variable) {
  if (const auto* value = std::getenv(variable.c_str())) {
    if (*value)
      return value;
  }
  if (!isatty(STDIN_FILENO))
    throw std::runtime_error("Set " + variable + " or launch from a terminal for password entry");
  termios original{};
  if (tcgetattr(STDIN_FILENO, &original) != 0)
    throw std::runtime_error("Cannot read terminal attributes");
  auto hidden = original;
  hidden.c_lflag &= ~ECHO;
  std::cout << "Gateway password: " << std::flush;
  if (tcsetattr(STDIN_FILENO, TCSAFLUSH, &hidden) != 0)
    throw std::runtime_error("Cannot disable terminal echo");
  std::string value;
  std::getline(std::cin, value);
  tcsetattr(STDIN_FILENO, TCSAFLUSH, &original);
  std::cout << '\n';
  return value;
}

void help() {
  std::cout
      << "StrategyRunner: test strategies using own Gateway reports and Publisher quotes\n"
         "market_strategy [options]\n"
         "  --strategy maker|twap|imbalance   Select one strategy for all configured products\n"
         "  --config PATH                    Strategy/account parameters (src/config/strategy.conf)\n"
         "  --publisher-config PATH          Publisher multicast and TCP recovery configuration\n"
         "  --exchange-config PATH           Read the Gateway endpoint from an exchange config\n"
         "  --demo-session PATH              Use PATH/config/{exchange,publisher}.conf\n"
         "  --gateway-host IPv4              Override Gateway address\n"
         "  --gateway-port PORT              Override Gateway port\n"
         "  --user NAME                      Dedicated strategy account (default alice)\n"
         "  --initial-cash USD               Override virtual starting USD balance\n"
         "  --output PATH                    Event JSONL and account summary directory\n"
         "  --performance-dir PATH           Persistent equity baseline and PnL CSV directory\n"
         "  --replay-control PATH            Optional local replay lifecycle/time heartbeat\n"
         "  --duration SECONDS               Stop after this wall-clock duration; 0 = Ctrl-C\n"
         "  --verify-only                    Validate local configs without connecting\n"
         "Password: MIDAS_STRATEGY_PASSWORD, configurable password_env, or hidden prompt.\n"
         "Ctrl-C/SIGTERM stops decisions and attempts to cancel own orders before exit.\n";
}
}  // namespace

int main(int argc, char** argv) {
  std::signal(SIGINT, on_signal);
  std::signal(SIGTERM, on_signal);
  std::signal(SIGPIPE, SIG_IGN);
  try {
    using namespace midas::strategy;
    std::map<std::string, std::string> args;
    bool verify = false;
    const std::set<std::string> options{
        "--strategy", "--config", "--publisher-config", "--exchange-config", "--demo-session",
        "--gateway-host", "--gateway-port", "--user", "--initial-cash", "--output", "--duration",
        "--performance-dir", "--replay-control"};
    for (int i = 1; i < argc; ++i) {
      const std::string flag = argv[i];
      if (flag == "--help") {
        help();
        return 0;
      }
      if (flag == "--verify-only") {
        verify = true;
        continue;
      }
      if (!options.contains(flag) || ++i == argc || !args.emplace(flag, argv[i]).second)
        throw std::runtime_error("Unknown, duplicate or incomplete option: " + flag);
    }
    const auto config_path = args.contains("--config") ? args.at("--config")
        : std::string(MARKETLAB_SOURCE_DIR) + "/config/strategy.conf";
    auto config = load_config(config_path);
    std::string market_path = marketlab::default_market_config;
    std::string exchange_path;
    if (args.contains("--demo-session")) {
      const std::filesystem::path session(args.at("--demo-session"));
      exchange_path = (session / "config/exchange.conf").string();
      market_path = (session / "config/publisher.conf").string();
    }
    if (args.contains("--exchange-config"))
      exchange_path = args.at("--exchange-config");
    if (!exchange_path.empty()) {
      const auto exchange = marketlab::orders::load_order_config(exchange_path);
      config.gateway_host = exchange.gateway_listen.host;
      config.gateway_port = exchange.gateway_listen.port;
    }
    if (args.contains("--publisher-config"))
      market_path = args.at("--publisher-config");
    if (args.contains("--strategy"))
      config.strategy = args.at("--strategy");
    if (args.contains("--user"))
      config.user = args.at("--user");
    if (args.contains("--gateway-host"))
      config.gateway_host = args.at("--gateway-host");
    if (args.contains("--gateway-port"))
      config.gateway_port = static_cast<std::uint16_t>(integer(args.at("--gateway-port"), 65535));
    if (args.contains("--initial-cash")) {
      config.initial_cash = static_cast<long double>(marketlab::parse_decimal(args.at("--initial-cash"))) /
                            marketlab::decimal_scale;
    }
    validate(config);
    const auto market = marketlab::md::load_config(market_path);
    for (const auto& product : config.products) {
      if (!market.symbols.contains(product.id) || market.symbols.at(product.id) != product.symbol)
        throw std::runtime_error("Strategy symbol mapping differs from Publisher: " + product.symbol);
    }
    RunOptions run_options;
    run_options.output = args.contains("--output") ? args.at("--output")
        : "build/strategy/run-" + std::to_string(marketlab::orders::unix_ns()) +
          "-" + std::to_string(getpid());
    if (args.contains("--duration"))
      run_options.duration_seconds = integer(args.at("--duration"), 604800);
    if (args.contains("--performance-dir"))
      run_options.performance_directory = args.at("--performance-dir");
    if (args.contains("--replay-control"))
      run_options.replay_control = args.at("--replay-control");
    if (verify) {
      std::cout << "STRATEGY_CONFIG_READY strategy=" << config.strategy
                << " products=" << config.products.size() << " initial_cash=" << config.initial_cash
                << " gateway=" << config.gateway_host << ':' << config.gateway_port
                << " publisher=" << market_path << '\n';
      return 0;
    }
    const auto secret = password(config.password_env);
    if (secret.empty() || secret.size() >= sizeof(marketlab::Password))
      throw std::runtime_error("Gateway password must contain 1..31 bytes");
    std::atomic_bool stop{false};
    marketlab::runtime::StopThread signals([&](const std::atomic_bool& cancelled) {
      while (!cancelled.load() && !interrupted)
        std::this_thread::sleep_for(std::chrono::milliseconds(20));
      stop.store(true);
    });
    return run(config, market, secret, run_options, stop);
  } catch (const std::exception& error) {
    std::cerr << "STRATEGY_ERROR " << error.what() << '\n';
    return 1;
  }
}
