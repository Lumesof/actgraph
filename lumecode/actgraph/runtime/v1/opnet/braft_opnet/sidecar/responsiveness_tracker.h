#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Responsiveness state for operator liveness tracking.
 */
enum class ResponsivenessState {
  kUnknown = 0,
  kRunning = 1,
  kNotResponsive = 2,
};

/**
 * Point-in-time snapshot of responsiveness and work availability.
 */
struct ResponsivenessSnapshot {
  ResponsivenessState state = ResponsivenessState::kUnknown;
  bool hasWork = false;
  int64_t lastActivityUnixMillis = 0;
  bool hasRecordedActivity = false;
  std::string message;
};

/**
 * Tracks operator activity and computes responsiveness from work-aware policy.
 *
 * Responsibilities:
 * - Record operator activity timestamps.
 * - Track whether the node currently has work outstanding.
 * - Derive running/not-responsive transitions based on timeout and has-work.
 *
 * Thread safety:
 * - Thread-safe for concurrent activity recording, work updates, and snapshots.
 */
class ResponsivenessTracker final {
 public:
  using NowMillisFn = std::function<int64_t()>;

  /**
   * Create tracker with responsiveness timeout and optional clock.
   */
  explicit ResponsivenessTracker(
      int64_t nonResponsiveTimeoutMillis,
      NowMillisFn nowMillisFn = {});

  /**
   * Record operator activity at current time.
   */
  void recordOperatorActivity();

  /**
   * Update whether work is currently outstanding.
   */
  void setHasWork(bool hasWork);

  /**
   * Recompute responsiveness state from current policy inputs.
   */
  void refresh();

  /**
   * Return current snapshot.
   */
  ResponsivenessSnapshot snapshot() const;

 private:
  int64_t _nowUnixMillis() const;

  int64_t nonResponsiveTimeoutMillis_;
  NowMillisFn nowMillisFn_;

  mutable std::mutex mutex_;
  ResponsivenessSnapshot snapshot_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
