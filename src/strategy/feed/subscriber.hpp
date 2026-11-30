#pragma once

#include "shared_data/market_data/transport.hpp"
#include "strategy/feed/recovery.hpp"

namespace marketlab::md {
// Raw diagnostics remain available separately from the default stateful client.
void observe_udp(const Endpoint& endpoint, std::size_t count, const std::atomic_bool& stop);
void observe_multicast(const MulticastConfig& config,
                       std::size_t count,
                       const std::atomic_bool& stop);
void observe_market(const Config& config, std::size_t count, const std::atomic_bool& stop);
// The callback runs on the subscribing thread after each state/book transition.
void receive_market(const Config& config,
                    std::size_t count,
                    const std::atomic_bool& stop,
                    MarketRecovery::Emit emit);
Message query_snapshot(const Endpoint& endpoint, std::uint16_t symbol, int timeout_ms);
}  // namespace marketlab::md
