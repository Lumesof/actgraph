#include "lumecode/base/cc/braft_utils/apply_latency_by_type.h"

#include <algorithm>
#include <ctime>
#include <memory>
#include <string>
#include <thread>
#include <utility>

#include "absl/base/no_destructor.h"
#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"
#include "absl/time/clock.h"

namespace lumesof::braft_utils {
namespace {

// Window of each type's bvar recorder (its /vars latency, percentiles and
// max), fixed by the design (§10) to match the summary interval.
constexpr time_t kRecorderWindowSeconds = 60;

// How often the process-wide registry checks whether its window is due: a
// due window is logged at most this late. One wakeup, short next to the
// summary interval.
constexpr std::chrono::seconds kPeriodicFlushTick{1};

// The percentile the summary line reports.
constexpr double kSummaryPercentile = 0.99;

}  // namespace

ApplyLatencyByType::ApplyLatencyByType(
    std::string prefix,
    const std::chrono::milliseconds summaryInterval)
    : prefix_(std::move(prefix)), summaryInterval_(summaryInterval) {}

ApplyLatencyByType::~ApplyLatencyByType() {
  stopping_.store(true);
  if (periodicFlushThread_.joinable()) {
    periodicFlushThread_.join();
  }
}

ApplyLatencyByType& ApplyLatencyByType::instance() {
  // Never destroyed: its periodic flush and its bvar recorders live for the
  // life of the process.
  static absl::NoDestructor<ApplyLatencyByType> registry(
      std::string(kDefaultPrefix), kDefaultSummaryInterval);
  static const bool flushStarted = [] {
    registry->startPeriodicFlush(
        [] {
          std::this_thread::sleep_for(kPeriodicFlushTick);
          return true;
        },
        [] { return Clock::now(); },
        [](const std::string& summary) { ABSL_LOG(INFO) << summary; });
    return true;
  }();
  static_cast<void>(flushStarted);
  return *registry;
}

void ApplyLatencyByType::record(
    const absl::string_view type,
    const absl::Duration latency) {
  recordAt(type, latency, Clock::now());
}

void ApplyLatencyByType::recordAt(
    const absl::string_view type,
    const absl::Duration latency,
    const Clock::time_point now) {
  const int64_t micros =
      std::max<int64_t>(absl::ToInt64Microseconds(latency), 0);
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = statsByType_.find(type);
  if (it == statsByType_.end()) {
    TypeStats stats;
    stats.recorder =
        std::make_unique<bvar::LatencyRecorder>(kRecorderWindowSeconds);
    const std::string exposedPrefix = absl::StrCat(prefix_, "_", type);
    if (stats.recorder->expose(exposedPrefix) != 0) {
      ABSL_LOG(WARNING)
          << "[braft_utils][event=apply_latency_expose_failure] name="
          << exposedPrefix
          << " reason=bvar expose failed; the type is recorded but not served";
    }
    it = statsByType_.emplace(std::string(type), std::move(stats)).first;
  }
  if (!windowStarted_) {
    windowStarted_ = true;
    windowStart_ = now;
  }
  TypeStats& stats = it->second;
  *stats.recorder << micros;
  ++stats.windowCount;
  stats.windowSumMicros += micros;
  stats.windowMaxMicros = std::max(stats.windowMaxMicros, micros);
}

std::string ApplyLatencyByType::flushIfDueAt(const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (!windowStarted_ || now - windowStart_ < summaryInterval_) {
    return "";
  }
  std::string line;
  for (auto& [type, stats] : statsByType_) {
    if (stats.windowCount == 0) {
      continue;
    }
    absl::StrAppend(
        &line, " ", type, ":n=", stats.windowCount,
        ",mean_us=", stats.windowSumMicros / stats.windowCount,
        ",p99_us=", stats.recorder->latency_percentile(kSummaryPercentile),
        ",max_us=", stats.windowMaxMicros);
    stats.windowCount = 0;
    stats.windowSumMicros = 0;
    stats.windowMaxMicros = 0;
  }
  const auto windowSeconds =
      std::chrono::duration_cast<std::chrono::seconds>(now - windowStart_)
          .count();
  windowStarted_ = false;
  if (line.empty()) {
    return "";
  }
  return absl::StrCat(
      "[braft_utils][event=apply_latency_summary] window_s=", windowSeconds,
      line);
}

void ApplyLatencyByType::startPeriodicFlush(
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

int64_t ApplyLatencyByType::windowCount(const absl::string_view type) const {
  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = statsByType_.find(type);
  return it == statsByType_.end() ? 0 : it->second.windowCount;
}

const bvar::LatencyRecorder* ApplyLatencyByType::recorder(
    const absl::string_view type) const {
  std::lock_guard<std::mutex> lock(mutex_);
  const auto it = statsByType_.find(type);
  return it == statsByType_.end() ? nullptr : it->second.recorder.get();
}

}  // namespace lumesof::braft_utils
