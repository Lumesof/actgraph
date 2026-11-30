#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"

#include <algorithm>
#include <utility>

#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"
#include <gflags/gflags.h>

DEFINE_int64(
    braft_utils_leader_start_latency_window_ms,
    60000,
    "How long after a replica becomes leader it logs where proposal time "
    "goes (queue wait, lock wait, commit, apply, reads by kind) at INFO.");
DEFINE_int64(
    braft_utils_leader_start_latency_report_interval_ms,
    5000,
    "How often, within the leader-start window, the proposal latency line is "
    "logged.");

namespace lumesof::braft_utils {
namespace {

constexpr int kReadKindCount = 4;

int64_t toMicros(const std::chrono::nanoseconds value) {
  return std::chrono::duration_cast<std::chrono::microseconds>(value).count();
}

int64_t percentile(const std::vector<int64_t>& sortedValues, const int pct) {
  const size_t rank =
      (sortedValues.size() * static_cast<size_t>(pct) + 99) / 100;
  return sortedValues[std::max<size_t>(rank, 1) - 1];
}

}  // namespace

std::string LeaderStartLatencyStats::_distribution(const Reservoir& reservoir) {
  if (reservoir.count == 0) {
    return "n=0";
  }
  if (reservoir.kept.empty()) {
    // Options::maxSamples == 0 keeps no value: no percentiles to report.
    return absl::StrCat("n=", reservoir.count, " max=", reservoir.max);
  }
  std::vector<int64_t> values = reservoir.kept;
  std::sort(values.begin(), values.end());
  return absl::StrCat(
      "n=", reservoir.count,
      " p50=", percentile(values, 50),
      " p90=", percentile(values, 90),
      " p99=", percentile(values, 99),
      " max=", reservoir.max);
}

LeaderStartLatencyStats::LeaderStartLatencyStats(Options options)
    : options_(std::move(options)) {}

LeaderStartLatencyStats& LeaderStartLatencyStats::instance() {
  static auto* stats = new LeaderStartLatencyStats(Options{
      .window = std::chrono::milliseconds(
          std::max<int64_t>(FLAGS_braft_utils_leader_start_latency_window_ms, 0)),
      .reportInterval = std::chrono::milliseconds(std::max<int64_t>(
          FLAGS_braft_utils_leader_start_latency_report_interval_ms, 1)),
  });
  return *stats;
}

absl::string_view LeaderStartLatencyStats::readKindName(const ReadKind kind) {
  switch (kind) {
    case ReadKind::kLocalSnapshot:
      return "local_snapshot";
    case ReadKind::kLinearizableSnapshot:
      return "linearizable_snapshot";
    case ReadKind::kConnectionBinding:
      return "connection_binding";
    case ReadKind::kTicketCount:
      return "ticket_count";
  }
  return "unknown";
}

void LeaderStartLatencyStats::_emit(const std::vector<std::string>& lines) {
  for (const std::string& line : lines) {
    ABSL_LOG(INFO) << line;
  }
}

void LeaderStartLatencyStats::onLeaderStart(const int64_t term) {
  _emit(onLeaderStartAt(term, Clock::now()));
}

void LeaderStartLatencyStats::onLeaderStop() {
  _emit(onLeaderStopAt(Clock::now()));
}

void LeaderStartLatencyStats::recordQueueWait(
    const std::chrono::nanoseconds wait) {
  _emit(recordQueueWaitAt(wait, Clock::now()));
}

void LeaderStartLatencyStats::recordWriteLockWait(
    const std::chrono::nanoseconds wait) {
  _emit(recordWriteLockWaitAt(wait, Clock::now()));
}

void LeaderStartLatencyStats::recordCommit(
    const std::chrono::nanoseconds commit) {
  _emit(recordCommitAt(commit, Clock::now()));
}

void LeaderStartLatencyStats::recordApply(const std::chrono::nanoseconds apply) {
  _emit(recordApplyAt(apply, Clock::now()));
}

void LeaderStartLatencyStats::recordRead(
    const ReadKind kind,
    const std::chrono::nanoseconds lockWait,
    const std::chrono::nanoseconds build) {
  _emit(recordReadAt(kind, lockWait, build, Clock::now()));
}

std::vector<std::string> LeaderStartLatencyStats::onLeaderStartAt(
    const int64_t term,
    const Clock::time_point now) {
  std::vector<std::string> lines;
  std::lock_guard<std::mutex> lock(mutex_);
  if (active_) {
    lines.push_back(_lineLocked(
        "leader_start_latency_window", window_, now, now - windowStart_));
  }
  if (options_.window.count() <= 0) {
    active_ = false;
    return lines;
  }
  active_ = true;
  term_ = term;
  windowStart_ = now;
  periodStart_ = now;
  period_ = Samples{};
  window_ = Samples{};
  return lines;
}

std::vector<std::string> LeaderStartLatencyStats::onLeaderStopAt(
    const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (!active_) {
    return {};
  }
  active_ = false;
  return {_lineLocked(
      "leader_start_latency_window", window_, now, now - windowStart_)};
}

void LeaderStartLatencyStats::_addSampleLocked(
    Reservoir* reservoir, const int64_t value) {
  reservoir->max = reservoir->count == 0 ? value : std::max(reservoir->max, value);
  ++reservoir->count;
  if (reservoir->kept.size() < options_.maxSamples) {
    reservoir->kept.push_back(value);
    return;
  }
  // Algorithm R: the n-th value replaces a kept one with probability
  // maxSamples / n, which keeps every value recorded so far equally likely
  // to be kept.
  std::uniform_int_distribution<uint64_t> slot(0, reservoir->count - 1);
  const uint64_t index = slot(reservoirRandom_);
  if (index < reservoir->kept.size()) {
    reservoir->kept[index] = value;
  }
}

std::vector<std::string> LeaderStartLatencyStats::_recordMetricAt(
    const Metric metric,
    const std::chrono::nanoseconds value,
    const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<std::string> lines = _dueLinesLocked(now);
  if (!active_) {
    return lines;
  }
  const int64_t micros = toMicros(value);
  for (Samples* samples : {&period_, &window_}) {
    switch (metric) {
      case Metric::kQueueWait:
        _addSampleLocked(&samples->queueWaitMicros, micros);
        break;
      case Metric::kWriteLockWait:
        _addSampleLocked(&samples->writeLockWaitMicros, micros);
        break;
      case Metric::kCommit:
        ++samples->proposals;
        _addSampleLocked(&samples->commitMicros, micros);
        break;
      case Metric::kApply:
        _addSampleLocked(&samples->applyMicros, micros);
        break;
    }
  }
  return lines;
}

std::vector<std::string> LeaderStartLatencyStats::recordQueueWaitAt(
    const std::chrono::nanoseconds wait,
    const Clock::time_point now) {
  return _recordMetricAt(Metric::kQueueWait, wait, now);
}

std::vector<std::string> LeaderStartLatencyStats::recordWriteLockWaitAt(
    const std::chrono::nanoseconds wait,
    const Clock::time_point now) {
  return _recordMetricAt(Metric::kWriteLockWait, wait, now);
}

std::vector<std::string> LeaderStartLatencyStats::recordCommitAt(
    const std::chrono::nanoseconds commit,
    const Clock::time_point now) {
  return _recordMetricAt(Metric::kCommit, commit, now);
}

std::vector<std::string> LeaderStartLatencyStats::recordApplyAt(
    const std::chrono::nanoseconds apply,
    const Clock::time_point now) {
  return _recordMetricAt(Metric::kApply, apply, now);
}

std::vector<std::string> LeaderStartLatencyStats::recordReadAt(
    const ReadKind kind,
    const std::chrono::nanoseconds lockWait,
    const std::chrono::nanoseconds build,
    const Clock::time_point now) {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<std::string> lines = _dueLinesLocked(now);
  if (!active_) {
    return lines;
  }
  for (Samples* samples : {&period_, &window_}) {
    ++samples->readsByKind[static_cast<int>(kind)];
    _addSampleLocked(&samples->readLockWaitMicros, toMicros(lockWait));
    _addSampleLocked(&samples->readBuildMicros, toMicros(build));
  }
  return lines;
}

std::vector<std::string> LeaderStartLatencyStats::_dueLinesLocked(
    const Clock::time_point now) {
  std::vector<std::string> lines;
  if (!active_) {
    return lines;
  }
  const Clock::time_point windowEnd = windowStart_ + options_.window;
  if (now - periodStart_ >= options_.reportInterval || now >= windowEnd) {
    lines.push_back(_lineLocked(
        "leader_start_latency", period_, std::min(now, windowEnd),
        std::min(now, windowEnd) - periodStart_));
    period_ = Samples{};
    periodStart_ = std::min(now, windowEnd);
  }
  if (now >= windowEnd) {
    lines.push_back(_lineLocked(
        "leader_start_latency_window", window_, windowEnd, options_.window));
    active_ = false;
  }
  return lines;
}

std::string LeaderStartLatencyStats::_lineLocked(
    const absl::string_view event,
    const Samples& samples,
    const Clock::time_point now,
    const std::chrono::nanoseconds span) const {
  std::string reads;
  for (int kind = 0; kind < kReadKindCount; ++kind) {
    absl::StrAppend(
        &reads, kind == 0 ? "" : ",",
        readKindName(static_cast<ReadKind>(kind)), "=",
        samples.readsByKind[kind]);
  }
  return absl::StrCat(
      "[braft_utils][event=", event, "] term=", term_,
      " since_leader_start_ms=",
      std::chrono::duration_cast<std::chrono::milliseconds>(now - windowStart_)
          .count(),
      " span_ms=",
      std::chrono::duration_cast<std::chrono::milliseconds>(span).count(),
      " proposals=", samples.proposals,
      " queue_wait_us[", _distribution(samples.queueWaitMicros), "]",
      " lock_wait_us[", _distribution(samples.writeLockWaitMicros), "]",
      " commit_us[", _distribution(samples.commitMicros), "]",
      " apply_us[", _distribution(samples.applyMicros), "]",
      " reads=", reads,
      " read_lock_wait_us[", _distribution(samples.readLockWaitMicros), "]",
      " read_build_us[", _distribution(samples.readBuildMicros), "]");
}

}  // namespace lumesof::braft_utils
