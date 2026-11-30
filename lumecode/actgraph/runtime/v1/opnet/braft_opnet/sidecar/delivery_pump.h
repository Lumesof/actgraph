#pragma once

#include <cstdint>
#include <functional>
#include <mutex>
#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Per-consumer dequeue loop counters tracked by DeliveryPump.
 */
struct ConsumerDeliveryPumpState {
  uint64_t dequeueSuccessCount = 0;
  uint64_t dequeueFailureCount = 0;
  // Stream reconnect generation this consumer last accounted for; see
  // DeliveryPump::co_pumpConsumerOnce.
  uint64_t observedReconnectGeneration = 0;
  // nackAll calls made because the stream reconnected.
  uint64_t reconnectReleaseCount = 0;
  // Times a release waited for the consumer's acks and nacks to reach the
  // substrate first.
  uint64_t reconnectReleaseWaitsForAckForwards = 0;
  // A release asked for by requestRelease() and not yet done.
  bool releaseRequested = false;
};

/**
 * What DeliveryPump::co_pumpConsumerOnce returns, without dequeuing, when its
 * dequeue hold is set at the moment it would send a dequeue.
 */
absl::Status dequeueHeldStatus();

/**
 * Whether `status` is dequeueHeldStatus().
 */
bool isDequeueHeld(const absl::Status& status);

/**
 * Drives dequeue operations from substrate into DeliveryBuffer.
 *
 * Responsibilities:
 * - Run dequeue attempts for registered consumers.
 * - Dequeue only when DeliveryBuffer has room: nothing queued and fewer than
 *   its maxInFlight deliveries in flight (one for every port but SERVICE).
 * - Retry dequeue on transient transport failures.
 * - After the substrate stream reconnects, nackAll the consumer before its
 *   next dequeue when the sidecar holds nothing for it (nothing queued or in
 *   flight, no ack or nack still being forwarded), so a delivery whose
 *   dequeue reply was lost with the old stream is redelivered at once rather
 *   than after its ack window. A consumer with deliveries in flight (a
 *   SERVICE port's, which dequeues up to maxInFlight at once) defers the
 *   release to the first dequeue at which it has drained. While that nackAll
 *   fails with a retryable status the pump does not dequeue: the pump call
 *   returns the failure, so the caller backs off as for any transient
 *   failure, and the next pump tries the release again first.
 * - Send each dequeue only on the stream generation the release accounted
 *   for. A reconnect usually happens inside a dequeue (the stream breaks
 *   under its long poll); the dequeue then returns instead of parking on the
 *   new stream, and the pump releases at once and dequeues again, rather
 *   than after the substrate's long-poll window.
 * - With a dequeue hold set (the sidecar's operator is away, sidecar design
 *   §8.4), check it right before every dequeue, after waiting for room: a
 *   pump parked behind a delivery the operator held wakes when the stream
 *   reset releases it, and must not dequeue it again for nobody. The pump
 *   call then returns dequeueHeldStatus().
 * - Track per-consumer dequeue success/failure counters.
 *
 * Thread safety:
 * - Thread-safe for concurrent register/unregister/state reads.
 * - Coroutine dequeue calls are safe for concurrent invocation.
 */
class DeliveryPump final {
 public:
  /**
   * Construct with required session, buffer, and ack router dependencies.
   * `ackRouter` releases the consumer's deliveries after a reconnect and must
   * route through the same session and buffer.
   */
  DeliveryPump(
      OpNetSubstrateDataPlaneSession* session,
      DeliveryBuffer* deliveryBuffer,
      AckRouter* ackRouter);

  /**
   * Set the dequeue hold: while `isHeld` returns true no dequeue is sent.
   * Call before the first pump.
   */
  void setDequeueHold(std::function<bool()> isHeld);

  /**
   * Register one consumer handle for dequeue pumping.
   */
  absl::Status registerConsumer(std::string consumerHandle);

  /**
   * Unregister one consumer handle.
   */
  void unregisterConsumer(absl::string_view consumerHandle);

  /**
   * Ask for a release (nackAll) of the consumer before its next dequeue, under
   * the same rule as a release after a reconnect: a stream reset whose
   * nackAll failed leaves the release to the pump.
   */
  void requestRelease(absl::string_view consumerHandle);

  /**
   * Whether a requestRelease() is still outstanding for the consumer.
   */
  bool isReleaseRequested(absl::string_view consumerHandle) const;

  /**
   * Run an outstanding requested release now, without dequeuing. OK when none
   * is outstanding or it was done; the nackAll's retryable failure otherwise.
   */
  folly::coro::Task<absl::Status> co_releaseIfRequested(
      const std::string& consumerHandle);

  /**
   * Pump one dequeue attempt for a consumer.
   */
  folly::coro::Task<absl::Status> co_pumpConsumerOnce(
      const std::string& consumerHandle);

  /**
   * Pump with bounded retry attempts on retryable dequeue failures.
   */
  folly::coro::Task<absl::Status> co_pumpConsumerWithRetry(
      const std::string& consumerHandle,
      int maxAttempts);

  /**
   * Whether a pump retries `status` (UNAVAILABLE, DEADLINE_EXCEEDED,
   * CANCELLED).
   */
  static bool isRetryableStatus(const absl::Status& status) {
    return _isRetryable(status);
  }

  /**
   * Read current per-consumer dequeue counters.
   */
  absl::StatusOr<ConsumerDeliveryPumpState> getConsumerState(
      absl::string_view consumerHandle) const;

 private:
  // What _co_releaseAfterReconnect did. A pump dequeues after every outcome
  // but kPending.
  enum class ReconnectRelease {
    // No reconnect since the consumer's last release, or the consumer is gone.
    kNotNeeded,
    // The sidecar still holds something for the consumer, or is shutting
    // down; the release is retried before the next dequeue.
    kDeferred,
    // nackAll succeeded, or refused for good, for this reconnect generation.
    kReleased,
    // nackAll failed with a retryable status; carries that status.
    kPending,
  };

  struct ReconnectReleaseResult {
    ReconnectRelease outcome = ReconnectRelease::kNotNeeded;
    absl::Status status;
    // The stream reconnect generation this outcome holds for: the next
    // dequeue is sent only on a stream of this generation.
    uint64_t generation = 0;
  };

  static bool _isRetryable(const absl::Status& status);

  bool _isDequeueHeld() const;

  folly::coro::Task<ReconnectReleaseResult> _co_releaseAfterReconnect(
      const std::string& consumerHandle);

  OpNetSubstrateDataPlaneSession* session_;
  DeliveryBuffer* deliveryBuffer_;
  AckRouter* ackRouter_;

  mutable std::mutex mutex_;
  std::function<bool()> dequeueHold_;
  absl::flat_hash_map<std::string, ConsumerDeliveryPumpState>
      consumerStatesByHandle_;
};

/**
 * Drives one gatherer consumer's gathers and, after the gather stream
 * reconnects, releases (nackAll) what the old stream may have stranded.
 *
 * A gather the substrate handed out just before its stream broke has no
 * reply, so nothing in the sidecar holds it, but the substrate keeps it
 * pending for the consumer until its lease runs out. The release returns it at
 * once, under the same rule as DeliveryPump's: only while the sidecar holds no
 * gather of the consumer that it received and that is not yet acked or
 * nacked (`heldGatherCount`: queued for the operator or handed to it) and no
 * ack or nack of one is still on its way to the substrate
 * (`ackForwardBuffer`). While it holds one, the release is deferred to the
 * next gather at which it holds none. Each gather is sent only on the stream
 * generation its release check accounted for, so a reconnect under the
 * gather's long poll ends it and the release runs at once.
 *
 * Thread safety: one caller at a time (the consumer's gather loop); state
 * reads are thread-safe.
 */
class GatherPump final {
 public:
  /**
   * @param gatherSession gathers; its reconnect generation is the one watched.
   * @param ackRouter releases the consumer: the router its acks go through.
   * @param ackForwardBuffer counts the consumer's acks and nacks in transit.
   * @param heldGatherCount the consumer's gathers received and not yet acked
   *     or nacked by the operator, queued or handed out.
   */
  GatherPump(
      std::string consumerHandle,
      OpNetSubstrateDataPlaneSession* gatherSession,
      AckRouter* ackRouter,
      DeliveryBuffer* ackForwardBuffer,
      std::function<size_t()> heldGatherCount);

  /**
   * Release after a reconnect when the rule above allows, then gather once.
   * A retryable failure of that release is returned without gathering, so the
   * caller backs off and the next call releases first.
   */
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gatherOnce();

  /**
   * nackAll calls this pump made because the gather stream reconnected.
   */
  uint64_t reconnectReleaseCount() const;

  /**
   * Times a release was deferred because the sidecar held a gather.
   */
  uint64_t reconnectReleaseDeferredCount() const;

 private:
  struct ReleaseResult {
    // True when the release failed with a retryable status: no gather.
    bool pending = false;
    absl::Status status;
    // The gather is sent only on a stream of this generation.
    uint64_t generation = 0;
  };

  folly::coro::Task<ReleaseResult> _co_releaseAfterReconnect();

  const std::string consumerHandle_;
  OpNetSubstrateDataPlaneSession* gatherSession_;
  AckRouter* ackRouter_;
  DeliveryBuffer* ackForwardBuffer_;
  std::function<size_t()> heldGatherCount_;

  mutable std::mutex mutex_;
  uint64_t observedReconnectGeneration_ = 0;
  uint64_t reconnectReleaseCount_ = 0;
  uint64_t reconnectReleaseDeferredCount_ = 0;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
