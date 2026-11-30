#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_handshake_latency_recorder.h"

#include <algorithm>
#include <thread>
#include <utility>

#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"
#include <gflags/gflags.h>

DEFINE_int64(
    opnet_substrate_stream_handshake_summary_interval_ms,
    60000,
    "Shortest time in milliseconds between two INFO summaries of the node "
    "stream client's connect and handshake latency.");

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

// Enough for a summary window's percentiles at any reconnect rate a sidecar
// sees; bounds the memory of a window during a reconnect storm.
constexpr size_t kDefaultMaxSamplesPerSummary = 4096;

// How often the process-wide recorder checks whether its window is due: a
// due window is logged at most this late. Cheap (one wakeup), and short next
// to the summary interval.
constexpr std::chrono::seconds kPeriodicFlushTick{1};

// The nearest-rank percentile of sorted `values`; -1 when there are none.
int64_t percentile(const std::vector<int64_t>& sortedValues, const int pct) {
  if (sortedValues.empty()) {
    return -1;
  }
  const size_t rank = (sortedValues.size() * static_cast<size_t>(pct) + 99) / 100;
  return sortedValues[std::max<size_t>(rank, 1) - 1];
}

std::string distribution(std::vector<int64_t> values) {
  if (values.empty()) {
    return "n=0";
  }
  std::sort(values.begin(), values.end());
  return absl::StrCat(
      "n=", values.size(),
      " p50=", percentile(values, 50),
      " p90=", percentile(values, 90),
      " p99=", percentile(values, 99),
      " max=", values.back());
}

}  // namespace

OpNetSubstrateHandshakeLatencyRecorder::OpNetSubstrateHandshakeLatencyRecorder(
    const std::chrono::milliseconds summaryInterval,
    const size_t maxSamplesPerSummary)
    : summaryInterval_(summaryInterval),
      maxSamplesPerSummary_(maxSamplesPerSummary) {}

OpNetSubstrateHandshakeLatencyRecorder::~OpNetSubstrateHandshakeLatencyRecorder() {
  stopping_.store(true);
  if (periodicFlushThread_.joinable()) {
    periodicFlushThread_.join();
  }
}

OpNetSubstrateHandshakeLatencyRecorder&
OpNetSubstrateHandshakeLatencyRecorder::instance() {
  // Never destroyed: its periodic flush runs for the life of the process.
  static auto* recorder = [] {
    auto* created = new OpNetSubstrateHandshakeLatencyRecorder(
        std::chrono::milliseconds(
            std::max<int64_t>(
                FLAGS_opnet_substrate_stream_handshake_summary_interval_ms, 0)),
        kDefaultMaxSamplesPerSummary);
    created->startPeriodicFlush(
        [] {
          std::this_thread::sleep_for(kPeriodicFlushTick);
          return true;
        },
        [] { return Clock::now(); },
        [](const std::string& summary) { ABSL_LOG(INFO) << summary; });
    return created;
  }();
  return *recorder;
}

absl::string_view OpNetSubstrateHandshakeLatencyRecorder::outcomeName(
    const Outcome outcome) {
  switch (outcome) {
    case Outcome::kOk:
      return "ok";
    case Outcome::kRedirect:
      return "redirect";
    case Outcome::kConnectTimeout:
      return "connect_timeout";
    case Outcome::kConnectFailed:
      return "connect_failed";
    case Outcome::kStartFailed:
      return "start_failed";
    case Outcome::kHelloTimeout:
      return "hello_timeout";
    case Outcome::kHelloFailed:
      return "hello_failed";
  }
  return "unknown";
}

void OpNetSubstrateHandshakeLatencyRecorder::record(const Attempt& attempt) {
  const std::string summary = recordAt(attempt, Clock::now());
  if (!summary.empty()) {
    ABSL_LOG(INFO) << summary;
  }
}

void OpNetSubstrateHandshakeLatencyRecorder::flush() {
  const std::string summary = flushAt(Clock::now());
  if (!summary.empty()) {
    ABSL_LOG(INFO) << summary;
  }
}

std::string OpNetSubstrateHandshakeLatencyRecorder::flushAt(
    const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  return _closeWindowLocked(now, true);
}

std::string OpNetSubstrateHandshakeLatencyRecorder::flushIfDueAt(
    const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  return _closeWindowLocked(now, false);
}

void OpNetSubstrateHandshakeLatencyRecorder::startPeriodicFlush(
    std::function<bool()> waitForTick,
    std::function<Clock::time_point()> now,
    std::function<void(const std::string&)> sink) {
  periodicFlushThread_ = std::thread(
      [this,
       waitForTick = std::move(waitForTick),
       now = std::move(now),
       sink = std::move(sink)] {
        while (waitForTick() && !stopping_.load()) {
          const std::string summary = flushIfDueAt(now());
          if (!summary.empty()) {
            sink(summary);
          }
        }
      });
}

std::string OpNetSubstrateHandshakeLatencyRecorder::_closeWindowLocked(
    const Clock::time_point now,
    const bool force) {
  if (!windowStarted_ || window_.attempts == 0 ||
      (!force && now - window_.start < summaryInterval_)) {
    return "";
  }
  const Window finished = std::exchange(window_, Window{});
  windowStarted_ = false;
  return _summaryLine(finished, now);
}

std::string OpNetSubstrateHandshakeLatencyRecorder::recordAt(
    const Attempt& attempt,
    const Clock::time_point now) {
  std::string summary;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // A window already due is reported before this attempt, which opens the
    // next one: an attempt of a later failover never joins the window before.
    summary = _closeWindowLocked(now, false);
    if (!windowStarted_) {
      windowStarted_ = true;
      window_.start = now;
    }
    ++window_.attempts;
    ++window_.countByKey[absl::StrCat(
        attempt.afterFailure ? "reconnect" : "first_open", "/",
        outcomeName(attempt.outcome))];
    if (window_.connectMillis.size() < maxSamplesPerSummary_) {
      if (attempt.connect.count() >= 0) {
        window_.connectMillis.push_back(attempt.connect.count());
      }
      if (attempt.handshake.count() >= 0) {
        window_.handshakeMillis.push_back(attempt.handshake.count());
        if (attempt.afterFailure) {
          window_.reconnectHandshakeMillis.push_back(attempt.handshake.count());
        }
      }
    }
  }
  return summary;
}

std::string OpNetSubstrateHandshakeLatencyRecorder::_summaryLine(
    const Window& window,
    const Clock::time_point now) const {
  std::string outcomes;
  for (const auto& [key, count] : window.countByKey) {
    absl::StrAppend(&outcomes, outcomes.empty() ? "" : ",", key, "=", count);
  }
  return absl::StrCat(
      "OpNetSubstrateNodeStreamClient handshake latency summary window_ms=",
      std::chrono::duration_cast<std::chrono::milliseconds>(now - window.start)
          .count(),
      " attempts=", window.attempts,
      " outcomes=", outcomes,
      " connect_ms[", distribution(window.connectMillis), "]",
      " handshake_ms[", distribution(window.handshakeMillis), "]",
      " reconnect_handshake_ms[",
      distribution(window.reconnectHandshakeMillis), "]");
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
