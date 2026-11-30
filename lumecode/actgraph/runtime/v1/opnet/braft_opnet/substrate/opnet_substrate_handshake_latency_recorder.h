#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * Records how long the node stream client takes to reach a substrate replica,
 * per attempt, and logs an INFO summary of it per window.
 *
 * One attempt is one target dialled: the channel connect, then the stream
 * start and hello together (the handshake). The summary reports count, p50,
 * p90, p99 and max of both phases by outcome, split by whether the attempt was
 * a reconnect after a failure or a client's first open. It exists so the
 * reconnect attempt deadline (the shape's
 * `spec.opnet.timing.reconnectAttemptDeadline`) is set from measured
 * handshake latency under failover, not guessed: a deadline below the slow
 * tail times out healthy handshakes.
 *
 * A window opens at its first attempt and is summarized once it is
 * `summaryInterval` old, by a periodic flush rather than by the next attempt,
 * so a quiet process still reports it; and at the end of every reconnect
 * after a failure (flush()), so a failover is reported when it ends instead
 * of merged into the next window. An attempt arriving after its window is
 * due goes into the next window, not the due one.
 *
 * Lifecycle: one process-wide instance (`instance()`), whose periodic flush
 * runs for the life of the process; tests build their own.
 *
 * Thread safety: every method is thread-safe.
 */
class OpNetSubstrateHandshakeLatencyRecorder final {
 public:
  using Clock = std::chrono::steady_clock;

  /** How one attempt ended. */
  enum class Outcome {
    kOk,
    kRedirect,
    kConnectTimeout,
    kConnectFailed,
    kStartFailed,
    kHelloTimeout,
    kHelloFailed,
  };

  /** One attempt; a phase not reached has a negative duration. */
  struct Attempt {
    std::string target;
    bool afterFailure = false;
    Outcome outcome = Outcome::kOk;
    std::chrono::milliseconds connect{-1};
    std::chrono::milliseconds handshake{-1};
  };

  /**
   * @param summaryInterval Shortest time between two summaries.
   * @param maxSamplesPerSummary Samples kept for one summary's percentiles;
   *     later attempts in the same window are counted but not kept.
   */
  OpNetSubstrateHandshakeLatencyRecorder(
      std::chrono::milliseconds summaryInterval,
      size_t maxSamplesPerSummary);

  /** Stops the periodic flush, if one was started. */
  ~OpNetSubstrateHandshakeLatencyRecorder();

  OpNetSubstrateHandshakeLatencyRecorder(
      const OpNetSubstrateHandshakeLatencyRecorder&) = delete;
  OpNetSubstrateHandshakeLatencyRecorder& operator=(
      const OpNetSubstrateHandshakeLatencyRecorder&) = delete;

  /** The process-wide recorder, with the flag-configured summary interval. */
  static OpNetSubstrateHandshakeLatencyRecorder& instance();

  static absl::string_view outcomeName(Outcome outcome);

  /**
   * Records one attempt. A window already due is summarized (logged) first,
   * and the attempt opens the next one.
   */
  void record(const Attempt& attempt);

  /**
   * Like record(), with the time it happened given, for tests.
   * @return The summary line logged, or empty when none was due.
   */
  std::string recordAt(const Attempt& attempt, Clock::time_point now);

  /**
   * Logs the summary of the current window, whatever its age, when it has
   * attempts, and closes it. Called at the end of a reconnect after a
   * failure.
   */
  void flush();

  /**
   * Like flush(), with the time given, for tests.
   * @return The summary line, or empty when the window has no attempts.
   */
  std::string flushAt(Clock::time_point now);

  /**
   * Summarizes and closes the current window when it is at least the
   * summary interval old; what the periodic flush runs.
   * @return The summary line, or empty when none was due.
   */
  std::string flushIfDueAt(Clock::time_point now);

  /**
   * Starts a thread that, after each return of `waitForTick`, writes the
   * summary of a due window (flushIfDueAt(now())) to `sink`. It stops when
   * `waitForTick` returns false or this recorder is destroyed (checked after
   * each tick). At most one per recorder; instance() starts its own, ticking
   * once a second and logging at INFO.
   */
  void startPeriodicFlush(
      std::function<bool()> waitForTick,
      std::function<Clock::time_point()> now,
      std::function<void(const std::string&)> sink);

 private:
  struct Window {
    Clock::time_point start;
    uint64_t attempts = 0;
    std::map<std::string, uint64_t> countByKey;
    std::vector<int64_t> connectMillis;
    std::vector<int64_t> handshakeMillis;
    std::vector<int64_t> reconnectHandshakeMillis;
  };

  std::string _summaryLine(const Window& window, Clock::time_point now) const;
  // Closes the current window when it has attempts and, unless `force`, is
  // due; returns its summary or empty. Requires mutex_.
  std::string _closeWindowLocked(Clock::time_point now, bool force);

  const std::chrono::milliseconds summaryInterval_;
  const size_t maxSamplesPerSummary_;
  std::mutex mutex_;
  bool windowStarted_ = false;
  Window window_;
  std::atomic<bool> stopping_{false};
  std::thread periodicFlushThread_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
