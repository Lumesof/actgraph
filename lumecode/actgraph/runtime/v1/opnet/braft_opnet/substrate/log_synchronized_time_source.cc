#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/log_synchronized_time_source.h"

#include <algorithm>
#include <chrono>
#include <cstdlib>
#include <utility>

#include "absl/log/absl_log.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

LogSynchronizedTimeSource::LogSynchronizedTimeSource(
    FencedTimeFn fencedTimeFn,
    const int64_t fenceIntervalMicros,
    Clocks clocks,
    CaughtUpFn caughtUpFn)
    : fencedTimeFn_(std::move(fencedTimeFn)),
      fenceIntervalMicros_(fenceIntervalMicros),
      clocks_(std::move(clocks)),
      caughtUpFn_(std::move(caughtUpFn)) {}

LogSynchronizedTimeSource::~LogSynchronizedTimeSource() {
  stopSampler();
}

int64_t LogSynchronizedTimeSource::sampleServerUnixMicros() {
  const int64_t fencedUnixMicros =
      fencedTimeFn_ ? fencedTimeFn_().unixMicros : 0;
  const int64_t wallUnixMicros = _wallUnixMicros();
  const int64_t monotonicMicros = _monotonicMicros();
  std::lock_guard<std::mutex> lock(mutex_);
  const int64_t offsetMicros = leader_
      ? frozenOffsetMicros_
      : _leaderOffsetLocked(wallUnixMicros, monotonicMicros);
  return std::max(monotonicMicros + offsetMicros, fencedUnixMicros);
}

void LogSynchronizedTimeSource::sampleOnce() {
  const FencedTime fenced = fencedTimeFn_ ? fencedTimeFn_() : FencedTime{};
  const int64_t monotonicMicros = _monotonicMicros();
  std::optional<FencedTime> previous;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!lastRead_.has_value() ||
        lastRead_->restoreCount != fenced.restoreCount) {
      // A baseline: C as found at start or as a snapshot replaced it.
      _clearWindowLocked();
      _resetGateLocked();
      lastRead_ = fenced;
      return;
    }
    if (fenced.unixMicros <= lastRead_->unixMicros) {
      lastRead_ = fenced;
      return;
    }
    previous = lastRead_;
  }
  // C increased. The executor's status read stays outside the mutex.
  const bool caughtUp = caughtUpFn_ ? caughtUpFn_() : true;
  std::lock_guard<std::mutex> lock(mutex_);
  if (!lastRead_.has_value() ||
      lastRead_->restoreCount != previous->restoreCount ||
      lastRead_->unixMicros != previous->unixMicros) {
    // clearSamples() ran meanwhile; this read belongs to the old baseline.
    return;
  }
  lastRead_ = fenced;
  // The gap test for the starvation warning: T moved more than one interval
  // beyond C since the previous increase (a partition or pause), so this
  // increase says nothing about the silence before it.
  const bool arming = increases_.empty();
  const bool afterGap = !arming &&
      (monotonicMicros - increases_.back().monotonicMicros) -
              (fenced.unixMicros - increases_.back().fencedUnixMicros) >
          fenceIntervalMicros_;
  increases_.push_back(Increase{
      .fencedUnixMicros = fenced.unixMicros,
      .monotonicMicros = monotonicMicros,
  });
  if (increases_.size() > kVelocitySpanIncreases + 1) {
    increases_.pop_front();
  }
  // v = dC / dT over the last kVelocitySpanIncreases increases; none until
  // that many have followed the baseline.
  std::optional<double> velocity;
  bool velocityGood = false;
  if (increases_.size() == kVelocitySpanIncreases + 1) {
    const int64_t deltaC =
        fenced.unixMicros - increases_.front().fencedUnixMicros;
    const int64_t deltaT = monotonicMicros - increases_.front().monotonicMicros;
    if (deltaT > 0) {
      velocity = static_cast<double>(deltaC) / static_cast<double>(deltaT);
      // |v - 1| <= kVelocityTolerancePercent / 100, in integers.
      velocityGood = std::llabs(deltaC - deltaT) * 100 <=
          kVelocityTolerancePercent * deltaT;
    }
  }
  lastVelocity_ = velocity;
  lastVelocityGood_ = velocityGood;
  const bool live = caughtUp && caughtUpAtLastIncrease_ && velocityGood;
  caughtUpAtLastIncrease_ = caughtUp;
  // While leader C advances by this node's own fences, which say nothing
  // about its offset; it keeps tracking C so the first read after stepping
  // down is not taken for an increase.
  if (leader_) {
    return;
  }
  if (live) {
    samples_[nextSample_] = fenced.unixMicros - monotonicMicros;
    nextSample_ = (nextSample_ + 1) % kSampleWindow;
    sampleCount_ = std::min(sampleCount_ + 1, kSampleWindow);
    firstUnsampledIncreaseMicros_.reset();
    return;
  }
  // A follower that sees fences but never samples one keeps the offset it
  // last froze from (or the wall seed); say so, at most once a minute. An
  // arming increase, or the first after a gap, does not start such a run: it
  // says nothing about the silence before it.
  if (!firstUnsampledIncreaseMicros_.has_value()) {
    if (!arming && !afterGap) {
      firstUnsampledIncreaseMicros_ = monotonicMicros;
    }
    return;
  }
  const int64_t unsampledMicros =
      monotonicMicros - *firstUnsampledIncreaseMicros_;
  if (unsampledMicros > kStarvationWarnAfterMicros &&
      (!lastStarvationWarningMicros_.has_value() ||
       monotonicMicros - *lastStarvationWarningMicros_ >=
           kStarvationWarnPeriodMicros)) {
    lastStarvationWarningMicros_ = monotonicMicros;
    ++starvationWarningCount_;
    ABSL_LOG(WARNING) << "replicated time: C has increased for "
                      << unsampledMicros / 1000
                      << " ms without a sample (no increase caught up with "
                         "C advancing at T's rate over the last "
                      << kVelocitySpanIncreases
                      << " increases); window samples="
                      << sampleCount_;
  }
}

void LogSynchronizedTimeSource::clearSamples() {
  std::lock_guard<std::mutex> lock(mutex_);
  _clearWindowLocked();
  _resetGateLocked();
  lastRead_.reset();
}

std::optional<LogSynchronizedTimeSource::Freeze>
LogSynchronizedTimeSource::onLeaderStart(const uint64_t leaderEpoch) {
  const int64_t fencedUnixMicros =
      fencedTimeFn_ ? fencedTimeFn_().unixMicros : 0;
  const int64_t wallUnixMicros = _wallUnixMicros();
  const int64_t monotonicMicros = _monotonicMicros();
  std::lock_guard<std::mutex> lock(mutex_);
  if (lastStoppedEpoch_.has_value() && leaderEpoch <= *lastStoppedEpoch_) {
    return std::nullopt;
  }
  if (leader_ && leaderEpoch <= leaderEpoch_) {
    return std::nullopt;
  }
  std::optional<NotConfidentReason> notConfidentReason;
  if (sampleCount_ == 0) {
    notConfidentReason = NotConfidentReason::kNoSamples;
  } else if (sampleCount_ < kConfidentSamples) {
    notConfidentReason = NotConfidentReason::kTooFewSamples;
  } else if (!lastVelocity_.has_value()) {
    notConfidentReason = NotConfidentReason::kNoVelocityYet;
  } else if (!lastVelocityGood_) {
    notConfidentReason = NotConfidentReason::kLatestSpanNotRealTime;
  }
  const bool confident = !notConfidentReason.has_value();
  frozenOffsetMicros_ = confident
      ? _leaderOffsetLocked(wallUnixMicros, monotonicMicros)
      : wallUnixMicros - monotonicMicros;
  const Freeze freeze{
      .sampleCount = sampleCount_,
      .confident = confident,
      .notConfidentReason = notConfidentReason,
      .velocity = lastVelocity_,
      .wallUnixMicros = wallUnixMicros,
      .fencedUnixMicros = fencedUnixMicros,
  };
  leaderEpoch_ = leaderEpoch;
  leader_ = true;
  _resetGateLocked();
  return freeze;
}

void LogSynchronizedTimeSource::onLeaderStop(const uint64_t leaderEpoch) {
  std::lock_guard<std::mutex> lock(mutex_);
  lastStoppedEpoch_ = std::max(lastStoppedEpoch_.value_or(0), leaderEpoch);
  if (leader_ && leaderEpoch_ <= leaderEpoch) {
    leader_ = false;
    // Its own fences still in flight apply after this; they are not samples.
    _resetGateLocked();
  }
}

const char* LogSynchronizedTimeSource::notConfidentReasonName(
    const NotConfidentReason reason) {
  switch (reason) {
    case NotConfidentReason::kNoSamples:
      return "no_samples";
    case NotConfidentReason::kTooFewSamples:
      return "too_few_samples";
    case NotConfidentReason::kNoVelocityYet:
      return "no_velocity_yet";
    case NotConfidentReason::kLatestSpanNotRealTime:
      return "latest_span_not_real_time";
  }
  return "unknown";
}

size_t LogSynchronizedTimeSource::sampleCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return sampleCount_;
}

uint64_t LogSynchronizedTimeSource::starvationWarningCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return starvationWarningCount_;
}

void LogSynchronizedTimeSource::startSampler() {
  std::lock_guard<std::mutex> lock(samplerMutex_);
  if (samplerThread_.joinable()) {
    return;
  }
  samplerStopRequested_ = false;
  samplerThread_ = std::thread([this]() { _runSampler(); });
}

void LogSynchronizedTimeSource::stopSampler() {
  std::thread thread;
  {
    std::lock_guard<std::mutex> lock(samplerMutex_);
    samplerStopRequested_ = true;
    thread = std::move(samplerThread_);
  }
  samplerStopped_.notify_all();
  if (thread.joinable()) {
    thread.join();
  }
}

int64_t LogSynchronizedTimeSource::currentUnixMicros() {
  const auto now = std::chrono::system_clock::now().time_since_epoch();
  return std::chrono::duration_cast<std::chrono::microseconds>(now).count();
}

int64_t LogSynchronizedTimeSource::currentMonotonicMicros() {
  const auto now = std::chrono::steady_clock::now().time_since_epoch();
  return std::chrono::duration_cast<std::chrono::microseconds>(now).count();
}

int64_t LogSynchronizedTimeSource::_wallUnixMicros() const {
  if (clocks_.wallUnixMicros != nullptr) {
    return clocks_.wallUnixMicros();
  }
  return currentUnixMicros();
}

int64_t LogSynchronizedTimeSource::_monotonicMicros() const {
  if (clocks_.monotonicMicros != nullptr) {
    return clocks_.monotonicMicros();
  }
  return currentMonotonicMicros();
}

int64_t LogSynchronizedTimeSource::_leaderOffsetLocked(
    const int64_t wallUnixMicros,
    const int64_t monotonicMicros) const {
  if (sampleCount_ == 0) {
    // Bootstrap: no fence observed advancing while following (a fresh
    // cluster, a full-cluster restart's first leader, a node that led ever
    // since it started, or fence ticks disabled).
    return wallUnixMicros - monotonicMicros;
  }
  // Summed relative to one sample so 1000 offsets near 1.7e15 cannot
  // overflow.
  const int64_t base = samples_[0];
  int64_t deltaSum = 0;
  for (size_t index = 0; index < sampleCount_; ++index) {
    deltaSum += samples_[index] - base;
  }
  return base + deltaSum / static_cast<int64_t>(sampleCount_);
}

void LogSynchronizedTimeSource::_clearWindowLocked() {
  sampleCount_ = 0;
  nextSample_ = 0;
}

void LogSynchronizedTimeSource::_resetGateLocked() {
  caughtUpAtLastIncrease_ = false;
  increases_.clear();
  lastVelocity_.reset();
  lastVelocityGood_ = false;
  firstUnsampledIncreaseMicros_.reset();
}

void LogSynchronizedTimeSource::_runSampler() {
  std::unique_lock<std::mutex> lock(samplerMutex_);
  while (!samplerStopRequested_) {
    samplerStopped_.wait_for(
        lock, std::chrono::microseconds(kSamplePeriodMicros));
    if (samplerStopRequested_) {
      break;
    }
    lock.unlock();
    sampleOnce();
    lock.lock();
  }
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
