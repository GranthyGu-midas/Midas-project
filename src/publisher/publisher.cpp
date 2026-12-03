#include "shared_data/runtime/log.hpp"
#include "shared_data/runtime/thread.hpp"
#include "shared_data/runtime/io.hpp"
#include "publisher/publisher.hpp"
#include "shared_data/runtime/availability.hpp"
#include "shared_data/runtime/replay_speed.hpp"

#include <algorithm>
#include <future>
#include <iostream>
#include <limits>
#include <thread>

namespace marketlab::md {
Publisher::Publisher(Config config)
    : config_(std::move(config)),
      sender_(config_) {
  for (const auto& shard : config_.shards)
    sources_.push_back(make_source(shard, config_.shm_max_age_ms));
  set_latest(nullptr);
}

void Publisher::sample_loop(const std::atomic_bool& stop, const std::atomic_bool& cancelled) {
  std::vector<Epoch> previous_sources;
  runtime::AvailabilityNotice availability("PUBLISHER");
  runtime::ReplaySpeed speed(config_.replay_speed_file);
  auto period = runtime::replay_interval(publication_period, 1);
  bool first = true;
  auto next = runtime::Clock::now();
  while (!stop.load() && !cancelled.load()) {
    const auto round_started = runtime::Clock::now();
    try {
      const bool changed = speed.refresh(round_started);
      if (first || changed) {
        period = runtime::replay_interval(publication_period, speed.value());
        next = round_started;
        first = false;
        runtime::Log(std::cout) << "PUBLISHER_SPEED speed=" << speed.value()
                               << " period_ns=" << period.count() << '\n';
      }
      if (round_started < next) {
        runtime::sleep_until_or_stop(
            std::min(next, round_started + std::chrono::milliseconds(20)), stop, cancelled);
        continue;
      }
      const auto deadline = round_started + std::chrono::milliseconds(config_.source_timeout_ms);
      std::vector<std::future<ShardView>> pending;
      pending.reserve(sources_.size());
      // One asynchronous operation per shard; all share the same round deadline.
      for (auto& source : sources_) {
        auto* ptr = source.get();
        pending.push_back(std::async(std::launch::async, [ptr, deadline] {
          return ptr->read(deadline);
        }));
      }
      std::vector<Epoch> epochs;
      std::map<std::uint16_t, Book> books;
      std::exception_ptr failure;
      for (auto& task : pending) {
        try {
          auto view = task.get();
          epochs.push_back(view.epoch);
          books.merge(view.books);
          if (!view.books.empty())
            throw std::runtime_error("Overlapping shard symbols");
        } catch (...) {
          if (!failure)
            failure = std::current_exception();
        }
      }
      if (failure)
        std::rethrow_exception(failure);
      if (books.size() != config_.symbols.size())
        throw std::runtime_error("Incomplete round");
      const auto before = latest();
      const bool reset = !before || epochs != previous_sources;
      if (!reset && before->index == std::numeric_limits<std::uint64_t>::max())
        throw std::runtime_error("Batch index exhausted");
      auto batch = std::make_shared<Batch>();
      batch->epoch = reset ? new_epoch() : before->epoch;
      batch->index = reset ? 0 : before->index + 1;
      batch->timestamp = unix_ns();
      batch->books = std::move(books);
      std::vector<Bytes> outgoing;
      for (const auto& [id, book] : batch->books) {
        auto snapshot =
            encode({Kind::Snapshot, batch->epoch, id, batch->index, batch->timestamp, book.levels});
        batch->snapshots.emplace(id, snapshot);
        if (reset || batch->index % config_.snapshot_every == 0) {
          outgoing.push_back(std::move(snapshot));
        } else {
          auto delta = encode({Kind::Delta,
                               batch->epoch,
                               id,
                               batch->index,
                               batch->timestamp,
                               difference(before->books.at(id), book)});
          // Send exactly one record per symbol. Keep equal-size and empty deltas.
          outgoing.push_back(delta.size() > snapshot.size() ? std::move(snapshot)
                                                            : std::move(delta));
        }
      }
      // Commit the complete batch before exposing its UDP records to receivers.
      set_latest(batch);
      previous_sources = std::move(epochs);
      const auto retries_before = sender_.submission_retries();
      // Transport budgets remain wall time, even when a publication round overruns.
      const auto submission_deadline = runtime::Clock::now() + std::chrono::milliseconds(200);
      for (const auto& message : outgoing)
        sender_.send(message, submission_deadline);
      availability.recovered();
      runtime::Log(std::cout) << console::cyan << "Published index=" << batch->index
                     << " symbols=" << batch->books.size() << " packets=" << outgoing.size()
                     << console::reset << console::dim << " sample_us="
                     << std::chrono::duration_cast<std::chrono::microseconds>(runtime::Clock::now() -
                                                                              round_started)
                            .count()
                     << " udp_submission_retries=" << sender_.submission_retries() - retries_before
                     << console::reset << '\n';
    } catch (const std::exception& e) {
      set_latest(nullptr);
      previous_sources.clear();
      // All asynchronous operations have joined before connections are reset.
      for (auto& source : sources_)
        source->disconnect();
      availability.unavailable(std::string("Source unavailable; publication/query paused: ") +
                               e.what());
    }
    next += period;
    if (runtime::Clock::now() > next) {
      if (!availability.active())
        runtime::Log(std::cerr) << console::Label{"WARNING", console::yellow}
                       << " Publication deadline missed; no synthetic catch-up batches generated\n";
      next = runtime::Clock::now() + period;
    }
  }
}

void Publisher::run(const std::atomic_bool& stop) {
  auto listener = runtime::listen_tcp(config_.query.host, config_.query.port);
  runtime::Log(std::cout) << "Snapshot TCP " << config_.query.host << ':' << config_.query.port << '\n';
  if (config_.multicast) {
    const auto& multicast = *config_.multicast;
    runtime::Log(std::cout) << "Market data UDP multicast " << multicast.group.host << ':'
                   << multicast.group.port
                   << " interface=" << multicast.interface << " ttl=" << multicast.ttl
                   << " loopback=" << multicast.loopback << " (one datagram per message)\n";
  }
  runtime::StopThread sampler([&](const std::atomic_bool& cancelled) {
    sample_loop(stop, cancelled);
  });
  runtime::serve_requests(
      std::move(listener),
      2,
      2 + max_snapshot_size,
      config_.query_timeout_ms,
      config_.max_query_connections,
      [this](std::span<const std::uint8_t> request) {
        std::size_t offset = 0;
        const auto id = static_cast<std::uint16_t>(read_uint(request, offset, 2));
        const auto batch = latest();
        if (!batch || !batch->snapshots.contains(id))
          return Bytes{};
        const auto& snapshot = batch->snapshots.at(id);
        Bytes response;
        append_uint(response, snapshot.size(), 2);
        response.insert(response.end(), snapshot.begin(), snapshot.end());
        return response;
      },
      stop);
}

}  // namespace marketlab::md
