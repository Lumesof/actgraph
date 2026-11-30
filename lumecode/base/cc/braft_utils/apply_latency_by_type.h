#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <mutex>
#include <string>
#include <thread>

#include "absl/strings/string_view.h"
#include "absl/time/time.h"
#include <bvar/latency_recorder.h>

namespace lumesof::braft_utils {

/**
 * Apply latency per command type (BRAFT_UTILS_DESIGN.md §10).
 *
 * DeterministicStateMachineAdapter records each applied entry's latency here
 * under the entry's command type name (ICommandCodec::commandTypeName). Each
 * type gets one `bvar::LatencyRecorder` with a 60 s window, exposed on first
 * use as `<prefix>_<type>` (brpc `/vars` then serves `<prefix>_<type>_latency`,
 * `_count`, `_latency_99`, `_max_latency`, ...; bvar lowercases and
 * underscores the name). If exposing fails (the name is taken), the recorder
 * still records and is simply not served.
 *
 * Summary: one INFO line per window, written by a periodic flush:
 * `[braft_utils][event=apply_latency_summary] window_s=<n>` followed by
 * ` <type>:n=<count>,mean_us=<mean>,p99_us=<p99>,max_us=<max>` for each type
 * seen in the window, in sorted type order. `n`, `mean_us` and `max_us`
 * cover the summary window: the count, sum and max of a type in the current
 * window are kept here (three integers per type, no samples). `p99_us` is
 * read from the type's bvar recorder when the line is built, and is bvar's
 * estimate over its own trailing 60 s of per-second samples, not the summary
 * window: a type seen only in the window's first seconds can report
 * `p99_us=0`. A window
 * opens at its first entry and is due once it is `summaryInterval` old; a
 * window with no entries logs nothing.
 *
 * Lifecycle: one process-wide instance (`instance()`), never destroyed, whose
 * periodic flush runs for the life of the process, so its recorders live as
 * long as the process (bvar's sampler thread references them). Tests build
 * their own instance with a test-unique prefix.
 *
 * Thread safety: every method is thread-safe. record() runs on braft's apply
 * thread and the flush on its own thread; one mutex guards the per-type map.
 */
class ApplyLatencyByType final {
 public:
  using Clock = std::chrono::steady_clock;

  /** Prefix of the process-wide instance's exposed bvar names. */
  static constexpr absl::string_view kDefaultPrefix =
      "braft_utils_apply_latency";

  /** Shortest time between two summaries of the process-wide instance. */
  static constexpr std::chrono::seconds kDefaultSummaryInterval{60};

  /**
   * @param prefix Prefix of each type's exposed bvar name; must be unique in
   *     the process for the names to be served.
   * @param summaryInterval Shortest time between two summaries.
   */
  explicit ApplyLatencyByType(
      std::string prefix,
      std::chrono::milliseconds summaryInterval = kDefaultSummaryInterval);

  /** Stops the periodic flush, if one was started. */
  ~ApplyLatencyByType();

  ApplyLatencyByType(const ApplyLatencyByType&) = delete;
  ApplyLatencyByType& operator=(const ApplyLatencyByType&) = delete;

  /**
   * The process-wide registry, prefix `braft_utils_apply_latency`, summary
   * every 60 s, logged at INFO by a flush thread ticking once a second.
   */
  static ApplyLatencyByType& instance();

  /** Records one entry of `type` that took `latency` to apply. */
  void record(absl::string_view type, absl::Duration latency);

  /**
   * Like record(), with the time it happened given, for tests. An entry
   * arriving after its window is due joins that window; the next flush
   * reports it.
   */
  void recordAt(
      absl::string_view type,
      absl::Duration latency,
      Clock::time_point now);

  /**
   * Builds the summary of the current window and closes it when the window
   * has entries and is at least the summary interval old; what the periodic
   * flush runs.
   * @return The summary line, or empty when none was due.
   */
  std::string flushIfDueAt(Clock::time_point now);

  /**
   * Starts a thread that, after each return of `waitForTick`, writes the
   * summary of a due window (flushIfDueAt(now())) to `sink`. It stops when
   * `waitForTick` returns false or this registry is destroyed (checked after
   * each tick). At most one per registry.
   */
  void startPeriodicFlush(
      std::function<bool()> waitForTick,
      std::function<Clock::time_point()> now,
      std::function<void(const std::string&)> sink);

  /** Entries of `type` recorded in the current window; 0 for an unseen type. */
  int64_t windowCount(absl::string_view type) const;

  /**
   * The bvar recorder of `type`, or null when no entry of `type` was ever
   * recorded. Owned by this registry and valid for its lifetime.
   */
  const bvar::LatencyRecorder* recorder(absl::string_view type) const;

 private:
  struct TypeStats {
    std::unique_ptr<bvar::LatencyRecorder> recorder;
    int64_t windowCount = 0;
    int64_t windowSumMicros = 0;
    int64_t windowMaxMicros = 0;
  };

  const std::string prefix_;
  const std::chrono::milliseconds summaryInterval_;
  mutable std::mutex mutex_;
  bool windowStarted_ = false;
  Clock::time_point windowStart_;
  // Sorted, so the summary lists types in order; std::less<> lets a
  // string_view find an entry without building a string.
  std::map<std::string, TypeStats, std::less<>> statsByType_;
  std::atomic<bool> stopping_{false};
  std::thread periodicFlushThread_;
};

}  // namespace lumesof::braft_utils
