#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/heartbeat_reporter.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <mutex>
#include <string>
#include <thread>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

int64_t defaultNowUnixMillis() {
  using Clock = std::chrono::system_clock;
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             Clock::now().time_since_epoch())
      .count();
}

void defaultSleep(const int64_t sleepMillis) {
  if (sleepMillis <= 0) {
    return;
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(sleepMillis));
}

const char* responsivenessStateName(const ResponsivenessState state) {
  switch (state) {
    case ResponsivenessState::kUnknown:
      return "UNKNOWN";
    case ResponsivenessState::kRunning:
      return "RUNNING";
    case ResponsivenessState::kNotResponsive:
      return "NOT_RESPONSIVE";
  }
  return "INVALID";
}

std::string statusText(const HeartbeatPayload& payload) {
  return absl::StrCat(
      "code=",
      payload.operatorStatusCode,
      " state=",
      responsivenessStateName(payload.responsivenessState));
}

}  // namespace

HeartbeatReporter::HeartbeatReporter(
    HeartbeatReporterConfig config,
    IHeartbeatTransport* transport,
    ResponsivenessTracker* responsivenessTracker,
    OperatorStatusProviderFn operatorStatusProvider,
    SleepFn sleepFn,
    NowMillisFn nowMillisFn,
    LogSummarySinkFn summarySink)
    : config_(std::move(config)),
      transport_(transport),
      responsivenessTracker_(responsivenessTracker),
      operatorStatusProvider_(std::move(operatorStatusProvider)),
      sleepFn_(std::move(sleepFn)),
      nowMillisFn_(std::move(nowMillisFn)),
      summarySink_(std::move(summarySink)),
      currentBackoffMillis_(std::max<int64_t>(config_.initialBackoffMillis, 1)) {
  config_.heartbeatIntervalMillis = std::max<int64_t>(config_.heartbeatIntervalMillis, 1);
  config_.initialBackoffMillis = std::max<int64_t>(config_.initialBackoffMillis, 1);
  config_.maxBackoffMillis =
      std::max<int64_t>(config_.maxBackoffMillis, config_.initialBackoffMillis);
  config_.maxConsecutiveFailures = std::max<int32_t>(config_.maxConsecutiveFailures, 1);
  config_.logSummaryIntervalMillis =
      std::max<int64_t>(config_.logSummaryIntervalMillis, 1);
}

HeartbeatReporter::~HeartbeatReporter() {
  _flushPendingSummary();
}

absl::Status HeartbeatReporter::runIterations(const int32_t iterationCount) {
  if (iterationCount <= 0) {
    return absl::InvalidArgumentError("iterationCount must be > 0");
  }
  if (transport_ == nullptr) {
    return absl::FailedPreconditionError("heartbeat transport must be provided");
  }
  if (responsivenessTracker_ == nullptr) {
    return absl::FailedPreconditionError("responsiveness tracker must be provided");
  }
  if (config_.nodeId.empty()) {
    return absl::InvalidArgumentError("nodeId must not be empty");
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopRequested_ = false;
  }

  for (int32_t i = 0; i < iterationCount; ++i) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (stopRequested_) {
        return absl::OkStatus();
      }
    }

    const absl::Status iterationStatus = _runOneIteration();
    if (!iterationStatus.ok()) {
      return iterationStatus;
    }
  }
  return absl::OkStatus();
}

void HeartbeatReporter::requestStop() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    stopRequested_ = true;
  }
  _flushPendingSummary();
}

int32_t HeartbeatReporter::consecutiveFailureCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return consecutiveFailureCount_;
}

int64_t HeartbeatReporter::currentBackoffMillis() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return currentBackoffMillis_;
}

absl::Status HeartbeatReporter::_runOneIteration() {
  responsivenessTracker_->refresh();
  const ResponsivenessSnapshot responsiveness = responsivenessTracker_->snapshot();

  HeartbeatPayload payload;
  payload.nodeId = config_.nodeId;
  payload.sentUnixMillis = _nowUnixMillis();
  payload.hasWork = responsiveness.hasWork;
  payload.responsivenessState = responsiveness.state;
  if (operatorStatusProvider_) {
    const HeartbeatOperatorStatus statusOverride =
        operatorStatusProvider_(responsiveness);
    payload.operatorStatusCode = statusOverride.statusCode;
    payload.statusMessage = statusOverride.message;
  } else {
    payload.statusMessage = responsiveness.message;
  }

  _logStatusTransition(payload);

  const absl::Status sendStatus = transport_->sendHeartbeat(payload);
  const int64_t nowMillis = _nowUnixMillis();

  int32_t failureCount = 0;
  int64_t sleepMillis = config_.heartbeatIntervalMillis;
  bool summaryDue = false;
  HeartbeatLogSummary summary;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (sendStatus.ok()) {
      consecutiveFailureCount_ = 0;
      currentBackoffMillis_ = config_.initialBackoffMillis;
    } else {
      ++consecutiveFailureCount_;
      failureCount = consecutiveFailureCount_;
      sleepMillis = currentBackoffMillis_;
      currentBackoffMillis_ =
          std::min<int64_t>(currentBackoffMillis_ * 2, config_.maxBackoffMillis);
    }

    if (!windowStarted_) {
      windowStarted_ = true;
      windowStartUnixMillis_ = payload.sentUnixMillis;
    }
    if (sendStatus.ok()) {
      ++windowSentCount_;
    } else {
      ++windowFailedCount_;
    }
    lastOperatorStatus_ = statusText(payload);

    if (nowMillis - windowStartUnixMillis_ >= config_.logSummaryIntervalMillis) {
      summaryDue = true;
      summary = HeartbeatLogSummary{
          .windowStartUnixMillis = windowStartUnixMillis_,
          .windowEndUnixMillis = nowMillis,
          .sentCount = windowSentCount_,
          .failedCount = windowFailedCount_,
          .lastOperatorStatus = lastOperatorStatus_,
      };
      windowStartUnixMillis_ = nowMillis;
      windowSentCount_ = 0;
      windowFailedCount_ = 0;
    }
  }

  if (summaryDue) {
    _emitSummary(summary);
  }

  if (!sendStatus.ok() && failureCount >= config_.maxConsecutiveFailures) {
    // No "send failed" line on the threshold branch: the caller logs the
    // returned error. The failure is already counted in the summary window.
    return absl::UnavailableError(
        absl::StrCat(
            "heartbeat failure threshold exceeded for node_id=",
            config_.nodeId,
            " failures=",
            failureCount,
            " status=",
            sendStatus));
  }

  if (!sendStatus.ok()) {
    // Below the threshold: log each failure with the backoff it sleeps.
    ABSL_LOG(WARNING) << "sidecar heartbeat send failed node_id=" << config_.nodeId
                      << " consecutive_failures=" << failureCount
                      << " backoff_ms=" << sleepMillis
                      << " status=" << sendStatus;
  }
  _sleepMillis(sleepMillis);
  return absl::OkStatus();
}

void HeartbeatReporter::_logStatusTransition(const HeartbeatPayload& payload) {
  const std::string currentStatus = statusText(payload);
  std::string previousStatus;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (previousStatusText_ == currentStatus) {
      return;
    }
    previousStatus = previousStatusText_.empty() ? "none" : previousStatusText_;
    previousStatusText_ = currentStatus;
  }
  ABSL_LOG(INFO) << "sidecar heartbeat status change node_id=" << config_.nodeId
                 << " from=" << previousStatus << " to=" << currentStatus
                 << " message=" << payload.statusMessage;
}

void HeartbeatReporter::_flushPendingSummary() {
  const int64_t nowMillis = _nowUnixMillis();
  HeartbeatLogSummary summary;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!windowStarted_ || (windowSentCount_ == 0 && windowFailedCount_ == 0)) {
      return;
    }
    summary = HeartbeatLogSummary{
        .windowStartUnixMillis = windowStartUnixMillis_,
        .windowEndUnixMillis = nowMillis,
        .sentCount = windowSentCount_,
        .failedCount = windowFailedCount_,
        .lastOperatorStatus = lastOperatorStatus_,
    };
    windowStarted_ = false;
    windowSentCount_ = 0;
    windowFailedCount_ = 0;
  }
  _emitSummary(summary);
}

void HeartbeatReporter::_emitSummary(const HeartbeatLogSummary& summary) const {
  if (summarySink_) {
    summarySink_(summary);
    return;
  }
  ABSL_LOG(INFO) << "sidecar heartbeat summary node_id=" << config_.nodeId
                 << " sent=" << summary.sentCount
                 << " failed=" << summary.failedCount
                 << " window_ms="
                 << (summary.windowEndUnixMillis - summary.windowStartUnixMillis)
                 << " last_status=" << summary.lastOperatorStatus;
}

int64_t HeartbeatReporter::_nowUnixMillis() const {
  if (!nowMillisFn_) {
    return defaultNowUnixMillis();
  }
  return nowMillisFn_();
}

void HeartbeatReporter::_sleepMillis(const int64_t sleepMillis) const {
  if (!sleepFn_) {
    defaultSleep(sleepMillis);
    return;
  }
  sleepFn_(sleepMillis);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
