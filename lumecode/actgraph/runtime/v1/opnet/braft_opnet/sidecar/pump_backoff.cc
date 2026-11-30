#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/pump_backoff.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <utility>

#include "absl/status/status.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

PumpBackoff::PumpBackoff(PumpBackoffPolicy policy)
    : policy_(std::move(policy)) {}

PumpPollOutcome PumpBackoff::classify(
    const absl::Status& status,
    const std::chrono::milliseconds pollElapsed,
    const std::chrono::milliseconds longPollExpiryMin) {
  switch (status.code()) {
    case absl::StatusCode::kOk:
      return PumpPollOutcome::kDelivered;
    case absl::StatusCode::kNotFound:
      return pollElapsed >= longPollExpiryMin
          ? PumpPollOutcome::kLongPollExpired
          : PumpPollOutcome::kFastNotFound;
    case absl::StatusCode::kResourceExhausted:
    case absl::StatusCode::kUnavailable:
    case absl::StatusCode::kDeadlineExceeded:
    case absl::StatusCode::kCancelled:
      return PumpPollOutcome::kTransientError;
    default:
      return PumpPollOutcome::kOtherError;
  }
}

PumpBackoffDecision PumpBackoff::recordPoll(
    const absl::Status& status,
    const std::chrono::milliseconds pollElapsed) {
  const PumpPollOutcome outcome =
      classify(status, pollElapsed, policy_.longPollExpiryMin);
  if (outcome != runOutcome_) {
    runOutcome_ = outcome;
    runLength_ = 0;
  }
  ++runLength_;

  PumpBackoffDecision decision;
  decision.outcome = outcome;
  if (policy_.cap.count() <= 0) {
    return decision;
  }
  switch (outcome) {
    case PumpPollOutcome::kFastNotFound:
      // The first fast NOT_FOUND re-polls at once; only a run of them waits.
      if (runLength_ >= 2) {
        decision.delay =
            _doubledDelay(policy_.fastNotFoundInitial, runLength_ - 2);
      }
      break;
    case PumpPollOutcome::kTransientError:
      decision.delay = _doubledDelay(policy_.transientInitial, runLength_ - 1);
      break;
    case PumpPollOutcome::kDelivered:
    case PumpPollOutcome::kLongPollExpired:
    case PumpPollOutcome::kOtherError:
      break;
  }
  return decision;
}

std::chrono::milliseconds PumpBackoff::_doubledDelay(
    const std::chrono::milliseconds initial,
    const int64_t doublings) const {
  std::chrono::milliseconds delay = std::min(initial, policy_.cap);
  for (int64_t step = 0; step < doublings && delay < policy_.cap; ++step) {
    delay = std::min(delay * 2, policy_.cap);
  }
  return delay;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
