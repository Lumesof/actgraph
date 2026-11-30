#pragma once

#include <chrono>
#include <cstdint>

#include "absl/status/status.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * How one delivery-pump or gather-loop poll of the substrate ended.
 */
enum class PumpPollOutcome {
  // The poll returned a delivery.
  kDelivered,
  // NOT_FOUND after the substrate held the poll for its long-poll window: the
  // queue was idle for that long, which is the normal idle outcome.
  kLongPollExpired,
  // NOT_FOUND that came back without waiting, so the substrate did not hold
  // the poll at all.
  kFastNotFound,
  // RESOURCE_EXHAUSTED, UNAVAILABLE, DEADLINE_EXCEEDED, or CANCELLED.
  kTransientError,
  // Any other failure.
  kOtherError,
};

/**
 * Timing policy for PumpBackoff.
 */
struct PumpBackoffPolicy {
  // Longest wait between polls. Zero or less disables every wait.
  std::chrono::milliseconds cap{100};
  // A NOT_FOUND poll that lasted at least this long is a long-poll expiry.
  std::chrono::milliseconds longPollExpiryMin{
      substrate::internal::OpNetSubstrateNodeStreamClient::
          kLongPollExpiryMinMillis};
  // First non-zero wait in a run of fast NOT_FOUNDs. Fixed: it only has to
  // keep a substrate that answers NOT_FOUND at once from being polled hot.
  std::chrono::milliseconds fastNotFoundInitial{5};
  // First wait in a run of transient errors. Fixed for the same reason.
  std::chrono::milliseconds transientInitial{10};
};

/**
 * What PumpBackoff decided after one poll.
 */
struct PumpBackoffDecision {
  PumpPollOutcome outcome = PumpPollOutcome::kDelivered;
  // How long the loop waits before its next poll; zero re-polls at once.
  std::chrono::milliseconds delay{0};
};

/**
 * Chooses how long a substrate poll loop waits before polling again.
 *
 * Shared by the sidecar's delivery pump loop and its gather loop. A delivery
 * or an expired long poll re-polls at once: the substrate already held the
 * poll while the queue was idle, so waiting again would only open a window in
 * which a new message sits undelivered. A NOT_FOUND that came back fast
 * re-polls at once the first time, then waits fastNotFoundInitial doubling up
 * to the cap while fast NOT_FOUNDs continue. Transient errors wait
 * transientInitial doubling up to the cap. A different outcome restarts the
 * doubling. Other errors re-poll at once.
 *
 * Lifecycle: one instance per poll loop, living as long as the loop.
 *
 * Thread safety: not thread-safe; owned and used by one loop thread.
 */
class PumpBackoff final {
 public:
  /**
   * Construct with the timing policy.
   */
  explicit PumpBackoff(PumpBackoffPolicy policy);

  /**
   * Classify one poll's result.
   *
   * @param status The poll's status.
   * @param pollElapsed How long the poll call took.
   * @param longPollExpiryMin Shortest NOT_FOUND poll that is an expiry.
   */
  static PumpPollOutcome classify(
      const absl::Status& status,
      std::chrono::milliseconds pollElapsed,
      std::chrono::milliseconds longPollExpiryMin);

  /**
   * Record one poll's result and decide how long to wait before the next.
   *
   * @param status The poll's status.
   * @param pollElapsed How long the poll call took.
   * @return The poll's outcome and the wait before the next poll.
   */
  PumpBackoffDecision recordPoll(
      const absl::Status& status,
      std::chrono::milliseconds pollElapsed);

 private:
  std::chrono::milliseconds _doubledDelay(
      std::chrono::milliseconds initial,
      int64_t doublings) const;

  PumpBackoffPolicy policy_;
  PumpPollOutcome runOutcome_ = PumpPollOutcome::kDelivered;
  // Consecutive polls that ended with runOutcome_, including the latest.
  int64_t runLength_ = 0;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
