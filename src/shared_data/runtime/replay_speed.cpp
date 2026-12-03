#include "shared_data/runtime/replay_speed.hpp"

#include <unistd.h>

#include <algorithm>
#include <cmath>
#include <fstream>
#include <iomanip>
#include <limits>
#include <stdexcept>
#include <utility>

namespace marketlab::runtime {
void validate_replay_speed(double speed) {
  if (!std::isfinite(speed) || speed < 0.01 || speed > 1000)
    throw std::runtime_error("Replay speed must be finite and within 0.01..1000");
}

std::chrono::nanoseconds replay_interval(std::chrono::nanoseconds interval, double speed) {
  validate_replay_speed(speed);
  const auto scaled = static_cast<long double>(interval.count()) / speed;
  if (interval.count() <= 0 || scaled > std::numeric_limits<std::int64_t>::max())
    throw std::runtime_error("Replay interval outside supported range");
  return std::chrono::nanoseconds(std::max<std::int64_t>(1, static_cast<std::int64_t>(scaled)));
}

std::filesystem::path replay_speed_path(const std::string& config, const std::string& value) {
  if (value.empty())
    throw std::runtime_error("replay_speed_file must not be empty");
  return std::filesystem::absolute(std::filesystem::path(config).parent_path() / value)
      .lexically_normal();
}

ReplaySpeed::ReplaySpeed(std::filesystem::path path)
    : path_(std::move(path)) {
}

void ReplaySpeed::read() {
  if (path_.empty() || !std::filesystem::exists(path_))
    return;
  std::ifstream input(path_);
  std::string magic;
  unsigned version = 0;
  if (!(input >> magic >> version) || magic != "MIDAS_REPLAY_SPEED" || version != 1)
    throw std::runtime_error("Invalid replay speed file: " + path_.string());
  std::vector<Change> changes;
  while (input >> std::ws && input.peek() != std::char_traits<char>::eof()) {
    Change change{};
    if (!(input >> change.time >> change.speed) || !change.time ||
        (!changes.empty() && change.time <= changes.back().time))
      throw std::runtime_error("Invalid replay speed timeline: " + path_.string());
    validate_replay_speed(change.speed);
    changes.push_back(change);
  }
  if (input.bad() || changes.empty())
    throw std::runtime_error("Cannot read replay speed timeline: " + path_.string());
  changes_ = std::move(changes);
}

bool ReplaySpeed::refresh(Deadline now) {
  if (now < next_)
    return false;
  next_ = now + std::chrono::milliseconds(20);
  const auto before = value();
  read();
  return value() != before;
}

double ReplaySpeed::value() const {
  return changes_.empty() ? 1 : changes_.back().speed;
}

std::chrono::nanoseconds ReplaySpeed::elapsed(std::uint64_t from, std::uint64_t to) const {
  if (to <= from)
    return std::chrono::nanoseconds::zero();
  long double total = 0;
  double speed = 1;
  auto cursor = from;
  for (const auto& change : changes_) {
    if (change.time > to)
      break;
    if (change.time > cursor) {
      total += static_cast<long double>(change.time - cursor) * speed;
      cursor = change.time;
    }
    speed = change.speed;
  }
  total += static_cast<long double>(to - cursor) * speed;
  return std::chrono::nanoseconds(static_cast<std::int64_t>(
      std::min(total, static_cast<long double>(std::numeric_limits<std::int64_t>::max()))));
}

void publish_replay_speed(const std::filesystem::path& path, double speed) {
  validate_replay_speed(speed);
  if (path.empty())
    return;
  ReplaySpeed previous(path);
  previous.read();
  if (!previous.changes_.empty() && previous.value() == speed)
    return;
  const auto now = static_cast<std::uint64_t>(std::chrono::duration_cast<std::chrono::nanoseconds>(
      std::chrono::system_clock::now().time_since_epoch()).count());
  if (!previous.changes_.empty() && now <= previous.changes_.back().time)
    throw std::runtime_error("Wall clock moved backwards while changing replay speed");
  previous.changes_.push_back({now, speed});
  if (!path.parent_path().empty())
    std::filesystem::create_directories(path.parent_path());
  const auto temporary = path.string() + ".tmp-" + std::to_string(getpid());
  std::ofstream output(temporary);
  output << "MIDAS_REPLAY_SPEED 1\n" << std::setprecision(17);
  for (const auto& change : previous.changes_)
    output << change.time << ' ' << change.speed << '\n';
  output.close();
  if (!output)
    throw std::runtime_error("Cannot write replay speed file: " + path.string());
  std::filesystem::rename(temporary, path);
}
}  // namespace marketlab::runtime
