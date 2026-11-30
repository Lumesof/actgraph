#pragma once

#include <chrono>
#include <cstdint>
#include <mutex>
#include <optional>
#include <random>
#include <string>
#include <vector>

#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {

/**
 * Where a proposal's time goes on a replica that just became leader, logged
 * at INFO for a bounded window after each leader start.
 *
 * A leader kill used to cost seconds per proposal for the new leader's first
 * 10-20 s while braft sat idle, and nothing at INFO showed where the time
 * went. For `window` after onLeaderStart() this records, per proposal:
 * - queue wait: how long the request waited for a request worker thread;
 * - lock wait: how long the write waited for the service lock;
 * - commit: from handing the entry to braft to its apply starting
 *   (braft's queue, replication and commit);
 * - apply: the state machine's apply of the entry;
 * and every read by kind, with its lock wait and its build time. Every
 * `reportInterval` it logs one line for that period; when the window ends
 * (or leadership is lost) it logs one line for the whole window. Outside a
 * window, and on a replica that is not leader, it records and logs nothing.
 *
 * Lifecycle: one process-wide instance (`instance()`); tests build their own
 * and pass times explicitly.
 *
 * Thread safety: every method is thread-safe.
 */
class LeaderStartLatencyStats final {
 public:
  using Clock = std::chrono::steady_clock;

  /** Which read a recordRead() call measured; each kind is counted apart. */
  enum class ReadKind {
    /** A read snapshot of the replica's local state, no read fence. */
    kLocalSnapshot,
    /** A read snapshot taken after a read fence (linearizable). */
    kLinearizableSnapshot,
    /** The substrate's point read of one connection's binding. */
    kConnectionBinding,
    /** The substrate's count of a gatherer's tickets. */
    kTicketCount,
  };

  /** How long a window lasts, how often it logs, and how much it keeps. */
  struct Options {
    // How long after a leader start the stats record; 0 or less disables
    // recording.
    std::chrono::milliseconds window{60000};
    // How often a period line is logged within the window.
    std::chrono::milliseconds reportInterval{5000};
    // Samples kept per metric for one period's or one window's percentiles:
    // a uniform random sample (reservoir) of every value recorded in it, so
    // a busy leader's summary covers its whole window. Up to this many
    // values the percentiles are exact; the count and the max always are.
    // 0 keeps none: the lines then report only the count and the max.
    size_t maxSamples = 16384;
  };

  explicit LeaderStartLatencyStats(Options options);

  /** The process-wide instance, its window and interval from flags. */
  static LeaderStartLatencyStats& instance();

  /** The name a log line uses for `kind`, e.g. "local_snapshot". */
  static absl::string_view readKindName(ReadKind kind);

  /**
   * Opens a window for `term`, called by BraftNode::onLeaderStart on braft's
   * state machine thread. A window still open (a missed stop) is closed first
   * and its summary logged. Does nothing when Options::window is not
   * positive.
   */
  void onLeaderStart(int64_t term);
  /**
   * Closes the open window and logs its summary, called by
   * BraftNode::onLeaderStop on braft's state machine thread. Does nothing
   * when no window is open.
   */
  void onLeaderStop();

  // The record methods below are called on the threads that do the work
  // measured. Each first logs any period or window line that is due, then
  // keeps the value only if a window is open: a value recorded outside a
  // window (a follower, or after the window ended) is dropped.

  /**
   * A request's wait for a substrate node-service worker thread, from the
   * request executor's task observer on the worker that dequeued it.
   */
  void recordQueueWait(std::chrono::nanoseconds wait);
  /**
   * A write's wait for ReplicatedStateMachineService's lock, on the thread
   * that proposes it.
   */
  void recordWriteLockWait(std::chrono::nanoseconds wait);
  /**
   * One proposal's time from BraftNode handing it to braft to its apply
   * starting, on the proposing thread once the apply is done. Each call
   * counts one proposal.
   */
  void recordCommit(std::chrono::nanoseconds commit);
  /**
   * One proposal's apply by the state machine, on the proposing thread once
   * the apply is done.
   */
  void recordApply(std::chrono::nanoseconds apply);
  /**
   * One read of `kind`: its wait for the state machine's lock and the time
   * to build its result, on the thread that served it.
   */
  void recordRead(
      ReadKind kind,
      std::chrono::nanoseconds lockWait,
      std::chrono::nanoseconds build);

  // The same, at an explicit time instead of Clock::now(); each also returns
  // the lines it logged. Used by tests.
  std::vector<std::string> onLeaderStartAt(int64_t term, Clock::time_point now);
  std::vector<std::string> onLeaderStopAt(Clock::time_point now);
  std::vector<std::string> recordQueueWaitAt(
      std::chrono::nanoseconds wait, Clock::time_point now);
  std::vector<std::string> recordWriteLockWaitAt(
      std::chrono::nanoseconds wait, Clock::time_point now);
  std::vector<std::string> recordCommitAt(
      std::chrono::nanoseconds commit, Clock::time_point now);
  std::vector<std::string> recordApplyAt(
      std::chrono::nanoseconds apply, Clock::time_point now);
  std::vector<std::string> recordReadAt(
      ReadKind kind,
      std::chrono::nanoseconds lockWait,
      std::chrono::nanoseconds build,
      Clock::time_point now);

 private:
  // One metric over one period or window: every value counted, the largest
  // kept, and at most Options::maxSamples of them kept for the percentiles,
  // each recorded value equally likely to be among them.
  struct Reservoir {
    std::vector<int64_t> kept;
    uint64_t count = 0;
    int64_t max = 0;
  };

  struct Samples {
    Reservoir queueWaitMicros;
    Reservoir writeLockWaitMicros;
    Reservoir commitMicros;
    Reservoir applyMicros;
    Reservoir readLockWaitMicros;
    Reservoir readBuildMicros;
    uint64_t readsByKind[4] = {0, 0, 0, 0};
    uint64_t proposals = 0;
  };

  enum class Metric { kQueueWait, kWriteLockWait, kCommit, kApply };

  std::vector<std::string> _recordMetricAt(
      Metric metric, std::chrono::nanoseconds value, Clock::time_point now);
  // With mutex_ held: logs and returns what is due at `now`.
  std::vector<std::string> _dueLinesLocked(Clock::time_point now);
  static std::string _distribution(const Reservoir& reservoir);
  std::string _lineLocked(
      absl::string_view event,
      const Samples& samples,
      Clock::time_point now,
      std::chrono::nanoseconds span) const;
  // With mutex_ held.
  void _addSampleLocked(Reservoir* reservoir, int64_t value);
  static void _emit(const std::vector<std::string>& lines);

  const Options options_;
  std::mutex mutex_;
  bool active_ = false;
  int64_t term_ = 0;
  Clock::time_point windowStart_;
  Clock::time_point periodStart_;
  Samples period_;
  Samples window_;
  // Picks which values a full reservoir keeps; guarded by mutex_. Fixed
  // seed: only spreads the kept values over the window.
  std::mt19937_64 reservoirRandom_{0x5eed};
};

}  // namespace lumesof::braft_utils
