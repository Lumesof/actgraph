#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

#include "absl/status/status.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/responsiveness_tracker.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Serialized heartbeat payload sent to OpNet control plane.
 */
struct HeartbeatPayload {
  std::string nodeId;
  int64_t sentUnixMillis = 0;
  bool hasWork = false;
  int32_t operatorStatusCode = -1;
  ResponsivenessState responsivenessState = ResponsivenessState::kUnknown;
  std::string statusMessage;
};

struct HeartbeatOperatorStatus {
  int32_t statusCode = -1;
  std::string message;
};

/**
 * Transport for heartbeat requests to OpNet manager/controller.
 *
 * Thread safety:
 * - Implementations must be thread-safe.
 */
class IHeartbeatTransport {
 public:
  virtual ~IHeartbeatTransport() = default;

  /**
   * Send one heartbeat payload.
   */
  virtual absl::Status sendHeartbeat(const HeartbeatPayload& payload) = 0;
};

/**
 * Consecutive heartbeat failures tolerated before the sidecar treats the
 * upstream control plane as lost.
 *
 * This is also the readiness failure budget consumed by the sidecar health
 * service: readiness is the reversible, diagnostic signal for upstream loss,
 * and liveness deliberately ignores it. Both must read the same number, so it
 * lives here with the component that counts the failures.
 */
constexpr int32_t kSidecarUpstreamFailureBudget = 3;

/**
 * Runtime configuration for heartbeat loop behavior.
 */
struct HeartbeatReporterConfig {
  std::string nodeId;
  int64_t heartbeatIntervalMillis = 30000;
  int64_t initialBackoffMillis = 250;
  int64_t maxBackoffMillis = 5000;
  int32_t maxConsecutiveFailures = kSidecarUpstreamFailureBudget;
  // Length of one heartbeat log summary window. Normal sends are not logged one
  // by one; they are counted and written once per window.
  int64_t logSummaryIntervalMillis = 300000;
};

/**
 * Counts of heartbeat sends over one log summary window.
 *
 * A summary is produced only for a window that holds at least one send or
 * failure, either when the window has run for `logSummaryIntervalMillis` or
 * when the reporter stops.
 */
struct HeartbeatLogSummary {
  int64_t windowStartUnixMillis = 0;
  int64_t windowEndUnixMillis = 0;
  int64_t sentCount = 0;
  int64_t failedCount = 0;
  // Operator status code and responsiveness state of the last heartbeat in the
  // window, as text (for example "code=1 state=RUNNING").
  std::string lastOperatorStatus;
};

/**
 * Reports heartbeats with bounded retry/backoff and responsiveness state.
 *
 * Responsibilities:
 * - Build heartbeat payload from current responsiveness snapshot.
 * - Send heartbeats through transport.
 * - Retry failures with exponential backoff up to configured threshold.
 * - Log heartbeats without a line per send: successful sends and failures are
 *   counted into one summary per `logSummaryIntervalMillis` window, while each
 *   operator status change is logged on its own. Each failed send below
 *   `maxConsecutiveFailures` is logged on its own with the backoff it sleeps;
 *   the send that reaches the threshold writes no line here, because the
 *   returned `UnavailableError` is logged by the caller. Every failure is
 *   counted into the summary either way.
 *
 * Thread safety:
 * - Thread-safe for concurrent stop requests and counters/snapshot reads.
 * - The summary sink is never called with the internal mutex held.
 * - `requestStop()` flushes the pending window. A send in flight when stop
 *   lands is counted in a new window, which the destructor flushes, so one
 *   more summary can follow the stop.
 * - The summary sink can be called concurrently from the thread calling
 *   `requestStop()` and the thread running `runIterations()`, so it must be
 *   thread-safe.
 */
class HeartbeatReporter final {
 public:
  using SleepFn = std::function<void(int64_t sleepMillis)>;
  using NowMillisFn = std::function<int64_t()>;
  using OperatorStatusProviderFn =
      std::function<HeartbeatOperatorStatus(const ResponsivenessSnapshot&)>;
  using LogSummarySinkFn = std::function<void(const HeartbeatLogSummary&)>;

  /**
   * Construct reporter with transport, tracker, config, and optional hooks.
   *
   * `summarySink` receives each heartbeat log summary. When empty, each
   * summary is written as one INFO log line.
   */
  HeartbeatReporter(
      HeartbeatReporterConfig config,
      IHeartbeatTransport* transport,
      ResponsivenessTracker* responsivenessTracker,
      OperatorStatusProviderFn operatorStatusProvider = {},
      SleepFn sleepFn = {},
      NowMillisFn nowMillisFn = {},
      LogSummarySinkFn summarySink = {});

  /**
   * Flush a non-empty pending log summary window through the sink.
   */
  ~HeartbeatReporter();

  HeartbeatReporter(const HeartbeatReporter&) = delete;
  HeartbeatReporter& operator=(const HeartbeatReporter&) = delete;

  /**
   * Run bounded heartbeat iterations (useful for tests and controlled loops).
   */
  absl::Status runIterations(int32_t iterationCount);

  /**
   * Request loop termination and flush a non-empty pending log summary
   * window through the sink. A send already in flight is counted in a new
   * window that the destructor flushes.
   */
  void requestStop();

  /**
   * Number of consecutive heartbeat failures currently tracked.
   */
  int32_t consecutiveFailureCount() const;

  /**
   * Current retry backoff delay that will be used on next failure.
   */
  int64_t currentBackoffMillis() const;

 private:
  int64_t _nowUnixMillis() const;
  void _sleepMillis(int64_t sleepMillis) const;
  absl::Status _runOneIteration();
  void _logStatusTransition(const HeartbeatPayload& payload);
  void _flushPendingSummary();
  void _emitSummary(const HeartbeatLogSummary& summary) const;

  HeartbeatReporterConfig config_;
  IHeartbeatTransport* transport_;
  ResponsivenessTracker* responsivenessTracker_;
  OperatorStatusProviderFn operatorStatusProvider_;
  SleepFn sleepFn_;
  NowMillisFn nowMillisFn_;
  LogSummarySinkFn summarySink_;

  mutable std::mutex mutex_;
  bool stopRequested_ = false;
  int32_t consecutiveFailureCount_ = 0;
  int64_t currentBackoffMillis_ = 0;
  // Log summary window state. `windowStarted_` is false until the first send
  // after construction or after a flush.
  bool windowStarted_ = false;
  int64_t windowStartUnixMillis_ = 0;
  int64_t windowSentCount_ = 0;
  int64_t windowFailedCount_ = 0;
  std::string lastOperatorStatus_;
  // Status text of the previous iteration; empty before the first iteration.
  std::string previousStatusText_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
