#pragma once

#include <array>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <mutex>
#include <optional>
#include <thread>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * The substrate's replicated cluster time (substrate design §7.1).
 *
 * T is this node's monotonic clock (steady_clock); C is the replicated
 * last-fenced cluster time, read from applied state through `fencedTimeFn`.
 * Every millisecond the sampler reads C. On each increase of C it computes
 * the velocity v = dC / dT over the last kVelocitySpanIncreases increases (no
 * v until that many have followed a baseline). A live fence carries the
 * leader's clock, so between live fences C advances at T's rate: v = 1 up to
 * the change in replication lag over the span (about 1%). It records
 * S = C - T, in a window of the last kSampleWindow samples, only for a good
 * increase:
 * - the node is not leader;
 * - the replica is caught up (applied index at commit index) at this increase
 *   and was at the previous one;
 * - v exists and |v - 1| <= kVelocityTolerancePercent / 100.
 * A backlog applied faster than 1.05x real time (log replay after a restart,
 * a backlog after a partition, even one fence per AppendEntries chunk, where
 * braft's commit-index clamp makes the replica read caught up between
 * chunks) is rejected, as is a span over a partition or pause. A replay
 * slower than 1.05x is accepted, with samples low by the replica's lag at
 * the time; live samples evict them within one window. A follower that sees
 * C increase for kStarvationWarnAfterMicros without one sample logs a
 * WARNING, at most once per kStarvationWarnPeriodMicros.
 *
 * On becoming leader the node is confident when the window holds at least
 * kConfidentSamples samples and the latest increase's v was good; it then
 * freezes S_frozen = average(window), and otherwise seeds S_frozen = wall -
 * monotonic. It stamps max(T + S_frozen, C) until it loses leadership, when
 * it resumes sampling into the same window.
 *
 * A C that arrives by snapshot restore, or is present when sampling starts
 * (clearSamples), is a baseline: the window is emptied and nothing is
 * recorded. After a baseline, and after a leader start or stop, the gate
 * starts over: its increase history is cleared, so v restarts.
 *
 * Lifecycle:
 * - Construct, then startSampler() to run the 1 ms sampling thread, or call
 *   sampleOnce() directly (tests).
 * - onLeaderStart()/onLeaderStop() on each leadership transition, after the
 *   new leader has applied every entry before its term.
 * - stopSampler() or destruction joins the thread.
 *
 * Thread safety:
 * - Thread-safe. `fencedTimeFn`, `caughtUpFn` and the clocks are called
 *   without the internal mutex held and must be safe to call from any thread.
 */
class LogSynchronizedTimeSource final {
 public:
  using ClockFn = std::function<int64_t()>;

  /**
   * The applied last-fenced time C (Unix microseconds, 0 before any time
   * fence tick) and the number of snapshot restores so far. A change in
   * `restoreCount` means C was replaced by a snapshot, not advanced by a
   * fence. The two must be read consistently (the adapter reads them as a
   * seqlock).
   */
  struct FencedTime {
    int64_t unixMicros = 0;
    uint64_t restoreCount = 0;
  };
  using FencedTimeFn = std::function<FencedTime()>;
  // Whether the replica's applied index has reached its commit index. Called
  // only when C has increased (about ten times a second). Unset: always.
  using CaughtUpFn = std::function<bool()>;

  /**
   * The node's clocks, in microseconds. Unset members use the real clocks:
   * system_clock for the wall clock (Unix epoch) and steady_clock for the
   * monotonic clock.
   */
  struct Clocks {
    ClockFn wallUnixMicros;
    ClockFn monotonicMicros;
  };

  /**
   * Why a leader start was not confident and seeded from the wall clock.
   */
  enum class NotConfidentReason {
    kNoSamples,
    kTooFewSamples,
    kNoVelocityYet,
    kLatestSpanNotRealTime,
  };
  static const char* notConfidentReasonName(NotConfidentReason reason);

  /**
   * What a leader start froze: the samples in the window, whether it was
   * confident (froze their average) or seeded from the wall clock and why,
   * the latest increase's velocity, and the wall clock and C at the start.
   */
  struct Freeze {
    size_t sampleCount = 0;
    bool confident = false;
    std::optional<NotConfidentReason> notConfidentReason;
    std::optional<double> velocity;
    int64_t wallUnixMicros = 0;
    int64_t fencedUnixMicros = 0;
  };

  static constexpr size_t kSampleWindow = 1000;
  static constexpr int64_t kSamplePeriodMicros = 1000;
  // Increases spanned by the velocity: about one second of live fences,
  // long enough that one fence's lag jitter moves v by about 1%.
  static constexpr size_t kVelocitySpanIncreases = 10;
  // |v - 1| allowed for a good sample, in percent: five times the live
  // jitter, and below any catch-up faster than 1.05x real time.
  static constexpr int64_t kVelocityTolerancePercent = 5;
  // Good samples a leader start needs to trust the window's average.
  static constexpr size_t kConfidentSamples = 10;
  static constexpr int64_t kStarvationWarnAfterMicros = 30'000'000;
  static constexpr int64_t kStarvationWarnPeriodMicros = 60'000'000;

  /**
   * `fenceIntervalMicros` is the leader loop's configured fence tick
   * interval; the starvation warning uses it to tell a silence (T moved more
   * than one interval beyond C) from a rejected increase.
   */
  LogSynchronizedTimeSource(
      FencedTimeFn fencedTimeFn,
      int64_t fenceIntervalMicros,
      Clocks clocks = {},
      CaughtUpFn caughtUpFn = nullptr);
  ~LogSynchronizedTimeSource();

  LogSynchronizedTimeSource(const LogSynchronizedTimeSource&) = delete;
  LogSynchronizedTimeSource& operator=(const LogSynchronizedTimeSource&) =
      delete;

  /**
   * The cluster time to stamp a command with. On the leader,
   * max(T + S_frozen, C). Before onLeaderStart (a node braft already calls
   * leader but whose leader start has not run, or a follower) it is the
   * value a leader start at this instant would give, without freezing.
   */
  int64_t sampleServerUnixMicros();

  /**
   * One read of C. Records S = C - T only for an increase that passes the
   * gate in the class comment. A snapshot restore or the first read after
   * clearSamples() empties the window and records nothing.
   */
  void sampleOnce();

  /**
   * Empties the window; the next read is a baseline. The adapter calls it at
   * start, so C as restored from disk is not taken for an increase.
   */
  void clearSamples();

  /**
   * Freezes S_frozen (the window's average when confident, else wall -
   * monotonic) and switches to stamping, for `leaderEpoch`. Returns what it
   * froze, or nullopt when ignored: that
   * epoch has already stopped (a leader start read before a stop that has
   * since run) or is already frozen.
   */
  std::optional<Freeze> onLeaderStart(uint64_t leaderEpoch);

  /**
   * Ends the leadership of `leaderEpoch` (and any earlier one) and resumes
   * sampling into the kept window. The gate starts over (v restarts), so
   * the node's own fences still in flight are not samples.
   */
  void onLeaderStop(uint64_t leaderEpoch);

  // The samples in the window now.
  size_t sampleCount() const;
  // How many starvation WARNINGs it has logged.
  uint64_t starvationWarningCount() const;

  void startSampler();
  void stopSampler();

  static int64_t currentUnixMicros();
  static int64_t currentMonotonicMicros();

 private:
  int64_t _wallUnixMicros() const;
  int64_t _monotonicMicros() const;
  // average(window), or wall - monotonic with no samples. Requires mutex_.
  int64_t _leaderOffsetLocked(int64_t wallUnixMicros, int64_t monotonicMicros)
      const;
  void _clearWindowLocked();
  void _resetGateLocked();
  void _runSampler();

  const FencedTimeFn fencedTimeFn_;
  const int64_t fenceIntervalMicros_;
  const Clocks clocks_;
  const CaughtUpFn caughtUpFn_;

  mutable std::mutex mutex_;
  bool leader_ = false;
  uint64_t leaderEpoch_ = 0;
  std::optional<uint64_t> lastStoppedEpoch_;
  int64_t frozenOffsetMicros_ = 0;
  // The previous read of C and the restore count it came with; unset until
  // the first read after construction or clearSamples().
  std::optional<FencedTime> lastRead_;
  // The gate's memory since the last baseline, leader start or stop: whether
  // the replica was caught up at the previous increase, C and T at the last
  // kVelocitySpanIncreases + 1 increases, and the latest velocity.
  struct Increase {
    int64_t fencedUnixMicros = 0;
    int64_t monotonicMicros = 0;
  };
  bool caughtUpAtLastIncrease_ = false;
  std::deque<Increase> increases_;
  std::optional<double> lastVelocity_;
  bool lastVelocityGood_ = false;
  // T at the first increase since the last sample (starvation warning) and
  // at the last warning.
  std::optional<int64_t> firstUnsampledIncreaseMicros_;
  std::optional<int64_t> lastStarvationWarningMicros_;
  uint64_t starvationWarningCount_ = 0;
  // Ring buffer of the last kSampleWindow samples of C - T.
  std::array<int64_t, kSampleWindow> samples_{};
  size_t sampleCount_ = 0;
  size_t nextSample_ = 0;

  std::mutex samplerMutex_;
  std::condition_variable samplerStopped_;
  bool samplerStopRequested_ = false;
  std::thread samplerThread_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
