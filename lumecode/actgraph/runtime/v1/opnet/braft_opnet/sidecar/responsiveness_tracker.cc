#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/responsiveness_tracker.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

int64_t defaultNowUnixMillis() {
  using Clock = std::chrono::system_clock;
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             Clock::now().time_since_epoch())
      .count();
}

}  // namespace

ResponsivenessTracker::ResponsivenessTracker(
    const int64_t nonResponsiveTimeoutMillis,
    NowMillisFn nowMillisFn)
    : nonResponsiveTimeoutMillis_(
          std::max<int64_t>(nonResponsiveTimeoutMillis, 1)),
      nowMillisFn_(std::move(nowMillisFn)) {}

void ResponsivenessTracker::recordOperatorActivity() {
  std::lock_guard<std::mutex> lock(mutex_);
  snapshot_.lastActivityUnixMillis = _nowUnixMillis();
  snapshot_.hasRecordedActivity = true;
  snapshot_.state = ResponsivenessState::kRunning;
  snapshot_.message.clear();
}

void ResponsivenessTracker::setHasWork(const bool hasWork) {
  std::lock_guard<std::mutex> lock(mutex_);
  snapshot_.hasWork = hasWork;
}

void ResponsivenessTracker::refresh() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (!snapshot_.hasRecordedActivity) {
    snapshot_.state = ResponsivenessState::kUnknown;
    snapshot_.message = "operator activity has not been observed yet";
    return;
  }

  const int64_t nowMillis = _nowUnixMillis();
  const int64_t idleMillis =
      std::max<int64_t>(nowMillis - snapshot_.lastActivityUnixMillis, 0);

  if (snapshot_.hasWork && idleMillis > nonResponsiveTimeoutMillis_) {
    snapshot_.state = ResponsivenessState::kNotResponsive;
    snapshot_.message = "operator exceeded responsiveness timeout while work exists";
    return;
  }

  snapshot_.state = ResponsivenessState::kRunning;
  snapshot_.message.clear();
}

ResponsivenessSnapshot ResponsivenessTracker::snapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return snapshot_;
}

int64_t ResponsivenessTracker::_nowUnixMillis() const {
  if (!nowMillisFn_) {
    return defaultNowUnixMillis();
  }
  return nowMillisFn_();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
