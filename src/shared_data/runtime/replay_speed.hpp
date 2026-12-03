#pragma once

#include "shared_data/runtime/io.hpp"

#include <cstdint>
#include <filesystem>
#include <string>
#include <vector>

namespace marketlab::runtime {
// Business time runs at replay speed. Socket deadlines and durability stay on Clock.
void validate_replay_speed(double speed);
std::chrono::nanoseconds replay_interval(std::chrono::nanoseconds interval, double speed);
std::filesystem::path replay_speed_path(const std::string& config, const std::string& value);
void publish_replay_speed(const std::filesystem::path& path, double speed);

class ReplaySpeed {
 public:
  explicit ReplaySpeed(std::filesystem::path path);
  bool refresh(Deadline now);
  double value() const;
  std::chrono::nanoseconds elapsed(std::uint64_t from, std::uint64_t to) const;

 private:
  struct Change {
    std::uint64_t time;
    double speed;
  };

  std::filesystem::path path_;
  Deadline next_{};
  std::vector<Change> changes_;
  void read();
  friend void publish_replay_speed(const std::filesystem::path&, double);
};
}  // namespace marketlab::runtime
