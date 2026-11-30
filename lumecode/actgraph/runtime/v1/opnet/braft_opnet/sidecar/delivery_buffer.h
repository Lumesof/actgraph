#pragma once

#include <cstddef>
#include <cstdint>
#include <deque>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Baton.h>
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Buffered delivery item produced by DeliveryPump and consumed by the
 * operator-facing stream layer.
 */
struct BufferedDelivery {
  std::string consumerHandle;
  state_machine::QueueMessage message;
  // Set by DeliveryBuffer::push(): its place in the order of every push.
  uint64_t pushSequence = 0;
};

/**
 * Statistics describing how many deliveries were removed for one consumer.
 */
struct ConsumerDropStats {
  size_t droppedQueued = 0;
  size_t droppedInFlight = 0;
  // Queued deliveries pushed after the bound dropConsumer() was given: taken
  // out of the buffer and returned, not dropped.
  std::vector<BufferedDelivery> queuedAfterBound;
};

/**
 * Thread-safe delivery buffer with per-consumer in-flight tracking.
 *
 * Responsibilities:
 * - Hold at most one queued delivery.
 * - Hand out at most maxInFlight deliveries at once (1 by default; a SERVICE
 *   port's consumer uses its maxConcurrency, sidecar design §13.1).
 * - Track which message IDs are currently in-flight for each consumer, with
 *   a count per id: a call redelivered at a new epoch while its first
 *   delivery is still in flight takes a second slot (sidecar design §13.1).
 * - Drop all queued/in-flight deliveries for a consumer during reset paths.
 *
 * Thread safety:
 * - Thread-safe for concurrent producers and consumers.
 */
class DeliveryBuffer final {
 public:
  /**
   * @param maxInFlight most deliveries popped and not yet completed; values
   *     below 1 are taken as 1.
   */
  explicit DeliveryBuffer(size_t maxInFlight = 1);

  /**
   * Enqueue one delivery if no other delivery is queued.
   */
  absl::Status push(BufferedDelivery delivery);

  /**
   * Dequeue one delivery and mark it in-flight for the consumer.
   */
  absl::StatusOr<BufferedDelivery> pop();

  /**
   * Wait until no delivery is queued or in flight. Returns Cancelled after
   * shutdownWaiters().
   */
  folly::coro::Task<absl::Status> co_waitForIdle();

  /**
   * Number of times a co_waitForIdle() or co_waitForRoom() caller found the
   * buffer busy and parked. Diagnostics, and lets a test know a pump is
   * waiting.
   */
  uint64_t idleWaitParkCount() const;

  /**
   * Record that an ack or nack for one of the consumer's deliveries completed
   * locally and is on its way to the substrate. Called before markCompleted()
   * so the count is visible before the buffer goes idle.
   */
  void beginAckForward(absl::string_view consumerHandle);

  /**
   * Record that an ack or nack begun with beginAckForward() has returned
   * from the substrate (either way) or will not be sent. Never goes below 0.
   */
  void endAckForward(absl::string_view consumerHandle);

  /**
   * Number of the consumer's acks and nacks begun and not yet ended.
   */
  size_t ackForwardsInTransitForConsumer(absl::string_view consumerHandle) const;

  /**
   * Wait until the consumer has no ack or nack in transit. Returns Cancelled
   * after shutdownWaiters().
   */
  folly::coro::Task<absl::Status> co_waitForNoAckForwards(
      std::string consumerHandle);

  /**
   * Wait until nothing is queued and fewer than maxInFlight deliveries are in
   * flight, so one more dequeue can be handed out at once. The same as
   * co_waitForIdle when maxInFlight is 1. Returns Cancelled after
   * shutdownWaiters().
   */
  folly::coro::Task<absl::Status> co_waitForRoom();

  /**
   * Mark one delivery as completed (acked or nacked). Frees one slot of the
   * message id; an id popped twice stays in flight until completed twice.
   */
  absl::Status markCompleted(
      absl::string_view consumerHandle,
      absl::string_view messageId);

  /**
   * Sequence number of the latest push(), or 0 before the first.
   */
  uint64_t lastPushSequence() const;

  /**
   * Drop the consumer's in-flight deliveries and the queued ones pushed at
   * or before `pushedUpToSequence` (a lastPushSequence() value). Queued
   * deliveries pushed after it are taken out of the buffer and returned in
   * `queuedAfterBound`, so the caller can nack them: a nackAll sent at the
   * bound did not cover them.
   */
  ConsumerDropStats dropConsumer(
      absl::string_view consumerHandle,
      uint64_t pushedUpToSequence);

  /**
   * Remove the consumer's queued deliveries (never handed out) and return
   * them, so the caller can nack them; they can no longer be popped.
   */
  std::vector<BufferedDelivery> takeQueuedForConsumer(
      absl::string_view consumerHandle);

  /**
   * Number of queued deliveries.
   */
  size_t queuedSize() const;

  /**
   * Number of queued deliveries for one consumer.
   */
  size_t queuedSizeForConsumer(absl::string_view consumerHandle) const;

  /**
   * Number of in-flight deliveries across all consumers.
   */
  size_t inFlightSize() const;

  /**
   * Number of in-flight deliveries for one consumer.
   */
  size_t inFlightSizeForConsumer(absl::string_view consumerHandle) const;

  /**
   * Return true when the message was popped for the consumer and has not
   * been marked completed or dropped since.
   */
  bool isInFlight(
      absl::string_view consumerHandle,
      absl::string_view messageId) const;

  /**
   * How many deliveries of the message are in flight for the consumer: more
   * than one when it was redelivered at a new epoch while the first was
   * still in flight.
   */
  size_t inFlightCountForMessage(
      absl::string_view consumerHandle,
      absl::string_view messageId) const;

  /**
   * Unblock idle waiters during runtime shutdown.
   */
  void shutdownWaiters();

 private:
  void _notifyWaitersLocked();
  bool _isIdleLocked() const;
  bool _hasRoomLocked() const;
  size_t _inFlightTotalLocked() const;
  static size_t _countLocked(
      const absl::flat_hash_map<std::string, size_t>& countByMessageId);

  const size_t maxInFlight_;
  mutable std::mutex mutex_;
  std::deque<BufferedDelivery> queued_;
  uint64_t lastPushSequence_ = 0;
  // Per consumer: in-flight deliveries by message id, with how many of that
  // id are in flight.
  absl::flat_hash_map<std::string, absl::flat_hash_map<std::string, size_t>>
      inFlightMessageIdsByConsumer_;
  absl::flat_hash_map<std::string, size_t> ackForwardsByConsumer_;
  uint64_t idleWaitParkCount_ = 0;
  std::shared_ptr<folly::coro::Baton> waiterBaton_;
  bool waitersShutdown_ = false;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
