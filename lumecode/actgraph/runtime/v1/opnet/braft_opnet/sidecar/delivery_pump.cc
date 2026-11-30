#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_pump.h"

#include <cstdint>
#include <functional>
#include <string>
#include <utility>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/cord.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

namespace {

constexpr absl::string_view kDequeueHeldPayloadUrl =
    "type.lumesof.dev/braft_opnet.sidecar.DequeueHeld";

}  // namespace

absl::Status dequeueHeldStatus() {
  absl::Status status =
      absl::AbortedError("dequeue held: the operator is away");
  status.SetPayload(kDequeueHeldPayloadUrl, absl::Cord("1"));
  return status;
}

bool isDequeueHeld(const absl::Status& status) {
  return status.code() == absl::StatusCode::kAborted &&
      status.GetPayload(kDequeueHeldPayloadUrl).has_value();
}

DeliveryPump::DeliveryPump(
    OpNetSubstrateDataPlaneSession* session,
    DeliveryBuffer* deliveryBuffer,
    AckRouter* ackRouter)
    : session_(session),
      deliveryBuffer_(deliveryBuffer),
      ackRouter_(ackRouter) {}

void DeliveryPump::setDequeueHold(std::function<bool()> isHeld) {
  std::lock_guard<std::mutex> lock(mutex_);
  dequeueHold_ = std::move(isHeld);
}

bool DeliveryPump::_isDequeueHeld() const {
  std::function<bool()> isHeld;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    isHeld = dequeueHold_;
  }
  return isHeld && isHeld();
}

absl::Status DeliveryPump::registerConsumer(std::string consumerHandle) {
  if (session_ == nullptr) {
    return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }
  if (ackRouter_ == nullptr) {
    return absl::FailedPreconditionError("ackRouter must be provided");
  }

  const absl::Status consumerStatus =
      state_machine::validateUuidField("consumer_handle", consumerHandle);
  if (!consumerStatus.ok()) {
    return consumerStatus;
  }

  // A consumer registered now has nothing outstanding from an earlier stream.
  const uint64_t reconnectGeneration = session_->streamReconnectGeneration();
  std::lock_guard<std::mutex> lock(mutex_);
  ConsumerDeliveryPumpState state;
  state.observedReconnectGeneration = reconnectGeneration;
  consumerStatesByHandle_.try_emplace(std::move(consumerHandle), state);
  return absl::OkStatus();
}

void DeliveryPump::unregisterConsumer(const absl::string_view consumerHandle) {
  std::lock_guard<std::mutex> lock(mutex_);
  consumerStatesByHandle_.erase(std::string(consumerHandle));
}

folly::coro::Task<absl::Status> DeliveryPump::co_pumpConsumerOnce(
    const std::string& consumerHandle) {
  ABSL_VLOG(1) << "sidecar dequeue start consumer_handle=" << common::secretFingerprint(consumerHandle);
  if (session_ == nullptr) {
    co_return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    co_return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!consumerStatesByHandle_.contains(consumerHandle)) {
      co_return absl::NotFoundError("consumer is not registered");
    }
  }

  absl::StatusOr<state_machine::QueueMessage> dequeueResult =
      absl::UnavailableError("dequeue not attempted");
  // Each pass waits for room, releases after a reconnect, and dequeues on the
  // generation the release accounted for. A pass ends early only when the
  // stream reconnected before its dequeue was (re)sent, so the passes are
  // bounded by the reconnects.
  for (;;) {
    // Dequeue only when the buffer has room for one more delivery in flight
    // (one, except on a SERVICE port). A message dequeued early would wait
    // behind the running handlers while its ack window runs down.
    ABSL_VLOG(1) << "sidecar dequeue waiting for buffer room consumer_handle="
                 << common::secretFingerprint(consumerHandle);
    const absl::Status waitStatus = co_await deliveryBuffer_->co_waitForRoom();
    if (!waitStatus.ok()) {
      co_return waitStatus;
    }

    const ReconnectReleaseResult release =
        co_await _co_releaseAfterReconnect(consumerHandle);
    if (release.outcome == ReconnectRelease::kPending) {
      // A delivery stranded on the old stream must be released before
      // anything new is dequeued, or it would wait behind that delivery.
      // Return the retryable failure so the caller backs off and the next
      // pump retries the release first.
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = consumerStatesByHandle_.find(consumerHandle);
      if (it != consumerStatesByHandle_.end()) {
        ++it->second.dequeueFailureCount;
      }
      co_return release.status;
    }

    // Checked after the wait for room and right before the send: a pump
    // parked behind a delivery the operator held wakes when the stream
    // reset releases that delivery, and the operator is away by then.
    if (_isDequeueHeld()) {
      ABSL_VLOG(1) << "sidecar dequeue held: the operator is away"
                   << " consumer_handle="
                   << common::secretFingerprint(consumerHandle);
      co_return dequeueHeldStatus();
    }

    // Sent only on the stream generation the release accounted for: a
    // reconnect under this dequeue's long poll ends it, so the next pass
    // releases at once instead of after the long-poll window.
    dequeueResult =
        co_await session_->co_dequeue(consumerHandle, release.generation);
    if (!substrate::internal::isStreamReconnectedBeforeSend(
            dequeueResult.status())) {
      break;
    }
    ABSL_LOG(INFO) << "sidecar dequeue ended by a substrate reconnect;"
                   << " releasing before dequeuing again consumer_handle="
                   << common::secretFingerprint(consumerHandle)
                   << " released_generation=" << release.generation
                   << " stream_generation="
                   << session_->streamReconnectGeneration();
  }
  if (!dequeueResult.ok()) {
    ABSL_VLOG(1) << "sidecar dequeue failed consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " status=" << dequeueResult.status();
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = consumerStatesByHandle_.find(consumerHandle);
    if (it != consumerStatesByHandle_.end()) {
      ++it->second.dequeueFailureCount;
    }
    co_return dequeueResult.status();
  }

  BufferedDelivery delivery;
  delivery.consumerHandle = consumerHandle;
  delivery.message = *dequeueResult;

  const absl::Status pushStatus = deliveryBuffer_->push(std::move(delivery));
  if (!pushStatus.ok()) {
    absl::Status nackStatus = absl::OkStatus();
    if (pushStatus.code() == absl::StatusCode::kResourceExhausted &&
        !dequeueResult->message_id().empty()) {
      nackStatus = co_await session_->co_nack(
          consumerHandle, dequeueResult->message_id());
    }
    ABSL_VLOG(1) << "sidecar dequeue push failed consumer_handle="
                 << common::secretFingerprint(consumerHandle)
                 << " message_id=" << dequeueResult->message_id()
                 << " status=" << pushStatus
                 << " nack_status=" << nackStatus;
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = consumerStatesByHandle_.find(consumerHandle);
    if (it != consumerStatesByHandle_.end()) {
      ++it->second.dequeueFailureCount;
    }
    if (!nackStatus.ok()) {
      co_return absl::InternalError(
          absl::StrCat(
              "dequeue push failed and nack failed: push_status=",
              pushStatus,
              " nack_status=",
              nackStatus));
    }
    co_return pushStatus;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  auto it = consumerStatesByHandle_.find(consumerHandle);
  if (it != consumerStatesByHandle_.end()) {
    ++it->second.dequeueSuccessCount;
  }
  ABSL_VLOG(1) << "sidecar dequeue completed consumer_handle="
               << common::secretFingerprint(consumerHandle)
               << " message_id=" << dequeueResult->message_id();
  co_return absl::OkStatus();
}

void DeliveryPump::requestRelease(const absl::string_view consumerHandle) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = consumerStatesByHandle_.find(std::string(consumerHandle));
  if (it != consumerStatesByHandle_.end()) {
    it->second.releaseRequested = true;
  }
}

bool DeliveryPump::isReleaseRequested(const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = consumerStatesByHandle_.find(std::string(consumerHandle));
  return it != consumerStatesByHandle_.end() && it->second.releaseRequested;
}

folly::coro::Task<absl::Status> DeliveryPump::co_releaseIfRequested(
    const std::string& consumerHandle) {
  if (!isReleaseRequested(consumerHandle)) {
    co_return absl::OkStatus();
  }
  const ReconnectReleaseResult release =
      co_await _co_releaseAfterReconnect(consumerHandle);
  if (release.outcome == ReconnectRelease::kPending) {
    co_return release.status;
  }
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> DeliveryPump::co_pumpConsumerWithRetry(
    const std::string& consumerHandle,
    const int maxAttempts) {
  if (maxAttempts <= 0) {
    co_return absl::InvalidArgumentError("maxAttempts must be > 0");
  }

  for (int attempt = 0; attempt < maxAttempts; ++attempt) {
    const absl::Status status =
        co_await co_pumpConsumerOnce(consumerHandle);
    if (status.ok()) {
      co_return status;
    }
    ABSL_VLOG(1) << "sidecar dequeue retry consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " attempt=" << (attempt + 1) << "/" << maxAttempts
                 << " status=" << status;
    if (!_isRetryable(status) || attempt + 1 >= maxAttempts) {
      co_return status;
    }
  }

  co_return absl::UnavailableError("dequeue retries exhausted");
}

absl::StatusOr<ConsumerDeliveryPumpState> DeliveryPump::getConsumerState(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = consumerStatesByHandle_.find(std::string(consumerHandle));
  if (it == consumerStatesByHandle_.end()) {
    return absl::NotFoundError("consumer is not registered");
  }
  return it->second;
}

folly::coro::Task<DeliveryPump::ReconnectReleaseResult>
DeliveryPump::_co_releaseAfterReconnect(
    const std::string& consumerHandle) {
  const uint64_t reconnectGeneration = session_->streamReconnectGeneration();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = consumerStatesByHandle_.find(consumerHandle);
    if (it == consumerStatesByHandle_.end() ||
        (it->second.observedReconnectGeneration == reconnectGeneration &&
         !it->second.releaseRequested)) {
      co_return ReconnectReleaseResult{
          .outcome = ReconnectRelease::kNotNeeded,
          .generation = reconnectGeneration};
    }
  }

  // nackAll releases every delivery the substrate holds for this consumer,
  // including one the operator is processing, so it runs only while the
  // sidecar holds nothing for the consumer: nothing queued, nothing in
  // flight, and no ack or nack still on its way to the substrate. The last
  // matters because the operator stream completes a delivery locally (the
  // buffer goes idle and wakes this pump) before its ack is forwarded; a
  // nackAll that overtook that ack would return the delivery to ready and it
  // would be processed twice. Only this pump dequeues for the consumer, so
  // nothing new can arrive before the nackAll.
  //
  // On a SERVICE port (maxInFlight > 1) the pump dequeues while deliveries
  // are in flight, so the release is deferred, not skipped: it runs before
  // the first dequeue at which the consumer has drained. Until then a
  // delivery whose reply was lost waits as it would without the release, at
  // most its ack window.
  const size_t queued = deliveryBuffer_->queuedSizeForConsumer(consumerHandle);
  const size_t inFlight = deliveryBuffer_->inFlightSizeForConsumer(consumerHandle);
  if (queued != 0 || inFlight != 0) {
    // Retried before the next dequeue.
    ABSL_VLOG(1) << "sidecar reconnect release deferred consumer_handle="
                 << common::secretFingerprint(consumerHandle) << " queued=" << queued
                 << " in_flight=" << inFlight;
    co_return ReconnectReleaseResult{
        .outcome = ReconnectRelease::kDeferred,
        .generation = reconnectGeneration};
  }
  const size_t ackForwards =
      deliveryBuffer_->ackForwardsInTransitForConsumer(consumerHandle);
  if (ackForwards != 0) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = consumerStatesByHandle_.find(consumerHandle);
      if (it != consumerStatesByHandle_.end()) {
        ++it->second.reconnectReleaseWaitsForAckForwards;
      }
    }
    ABSL_LOG(INFO) << "sidecar reconnect release waiting for ack forwards"
                   << " consumer_handle=" << common::secretFingerprint(consumerHandle)
                   << " ack_forwards_in_transit=" << ackForwards;
    const absl::Status waitStatus =
        co_await deliveryBuffer_->co_waitForNoAckForwards(consumerHandle);
    if (!waitStatus.ok()) {
      // Shutting down; the teardown nackAll releases the consumer.
      co_return ReconnectReleaseResult{
          .outcome = ReconnectRelease::kDeferred,
          .generation = reconnectGeneration};
    }
  }

  const absl::Status nackAllStatus =
      co_await ackRouter_->co_routeNackAll(consumerHandle);
  if (!nackAllStatus.ok() && _isRetryable(nackAllStatus)) {
    // No dequeue until it succeeds; the pump retries it after its backoff.
    ABSL_LOG(WARNING) << "sidecar reconnect release failed consumer_handle="
                      << common::secretFingerprint(consumerHandle)
                      << " reconnect_generation=" << reconnectGeneration
                      << " status=" << nackAllStatus;
    co_return ReconnectReleaseResult{
        .outcome = ReconnectRelease::kPending,
        .status = nackAllStatus,
        .generation = reconnectGeneration};
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = consumerStatesByHandle_.find(consumerHandle);
    if (it != consumerStatesByHandle_.end()) {
      it->second.observedReconnectGeneration = reconnectGeneration;
      it->second.releaseRequested = false;
      if (nackAllStatus.ok()) {
        ++it->second.reconnectReleaseCount;
      }
    }
  }
  if (!nackAllStatus.ok()) {
    // A non-retryable refusal (for example an unknown connection) would fail
    // the same way on every pump, so this generation is consumed without a
    // release: a delivery whose reply was lost waits out its ack window.
    ABSL_LOG(WARNING) << "sidecar reconnect release refused consumer_handle="
                      << common::secretFingerprint(consumerHandle)
                      << " reconnect_generation=" << reconnectGeneration
                      << " status=" << nackAllStatus;
    co_return ReconnectReleaseResult{
        .outcome = ReconnectRelease::kReleased,
        .generation = reconnectGeneration};
  }
  ABSL_LOG(INFO) << "sidecar released deliveries after substrate reconnect"
                 << " consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " reconnect_generation=" << reconnectGeneration;
  co_return ReconnectReleaseResult{
      .outcome = ReconnectRelease::kReleased,
      .generation = reconnectGeneration};
}

bool DeliveryPump::_isRetryable(const absl::Status& status) {
  return status.code() == absl::StatusCode::kUnavailable ||
      status.code() == absl::StatusCode::kDeadlineExceeded ||
      status.code() == absl::StatusCode::kCancelled;
}

GatherPump::GatherPump(
    std::string consumerHandle,
    OpNetSubstrateDataPlaneSession* gatherSession,
    AckRouter* ackRouter,
    DeliveryBuffer* ackForwardBuffer,
    std::function<size_t()> heldGatherCount)
    : consumerHandle_(std::move(consumerHandle)),
      gatherSession_(gatherSession),
      ackRouter_(ackRouter),
      ackForwardBuffer_(ackForwardBuffer),
      heldGatherCount_(std::move(heldGatherCount)),
      // A pump made now has nothing outstanding from an earlier stream.
      observedReconnectGeneration_(
          gatherSession == nullptr ? 0
                                   : gatherSession->streamReconnectGeneration()) {}

uint64_t GatherPump::reconnectReleaseCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return reconnectReleaseCount_;
}

uint64_t GatherPump::reconnectReleaseDeferredCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return reconnectReleaseDeferredCount_;
}

folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
GatherPump::co_gatherOnce() {
  if (gatherSession_ == nullptr) {
    co_return absl::FailedPreconditionError("gather session must be provided");
  }
  // Each pass releases after a reconnect and gathers on the generation the
  // release accounted for; a pass ends early only when the stream reconnected
  // before its gather was (re)sent, so the passes are bounded by reconnects.
  for (;;) {
    const ReleaseResult release = co_await _co_releaseAfterReconnect();
    if (release.pending) {
      co_return release.status;
    }
    absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gathered =
        co_await gatherSession_->co_gather(consumerHandle_, release.generation);
    if (!substrate::internal::isStreamReconnectedBeforeSend(gathered.status())) {
      co_return gathered;
    }
    ABSL_LOG(INFO) << "sidecar gather ended by a substrate reconnect;"
                   << " releasing before gathering again consumer_handle="
                   << common::secretFingerprint(consumerHandle_)
                   << " released_generation=" << release.generation
                   << " stream_generation="
                   << gatherSession_->streamReconnectGeneration();
  }
}

folly::coro::Task<GatherPump::ReleaseResult>
GatherPump::_co_releaseAfterReconnect() {
  const uint64_t generation = gatherSession_->streamReconnectGeneration();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (observedReconnectGeneration_ == generation) {
      co_return ReleaseResult{.generation = generation};
    }
  }
  if (ackRouter_ == nullptr) {
    co_return ReleaseResult{.generation = generation};
  }
  // nackAll releases every gather the substrate holds for the consumer,
  // including one the operator is handling, so it runs only while the
  // sidecar holds none. Only this pump gathers for the consumer, so nothing
  // new can arrive before the nackAll.
  const size_t held = heldGatherCount_ ? heldGatherCount_() : 0;
  if (held != 0) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      ++reconnectReleaseDeferredCount_;
    }
    ABSL_VLOG(1) << "sidecar gather reconnect release deferred consumer_handle="
                 << common::secretFingerprint(consumerHandle_)
                 << " held_gathers=" << held;
    co_return ReleaseResult{.generation = generation};
  }
  if (ackForwardBuffer_ != nullptr &&
      ackForwardBuffer_->ackForwardsInTransitForConsumer(consumerHandle_) != 0) {
    ABSL_LOG(INFO) << "sidecar gather reconnect release waiting for ack forwards"
                   << " consumer_handle=" << common::secretFingerprint(consumerHandle_);
    const absl::Status waitStatus =
        co_await ackForwardBuffer_->co_waitForNoAckForwards(consumerHandle_);
    if (!waitStatus.ok()) {
      // Shutting down; the teardown nackAll releases the consumer.
      co_return ReleaseResult{.generation = generation};
    }
  }

  const absl::Status nackAllStatus =
      co_await ackRouter_->co_routeNackAll(consumerHandle_);
  if (!nackAllStatus.ok() && DeliveryPump::isRetryableStatus(nackAllStatus)) {
    ABSL_LOG(WARNING) << "sidecar gather reconnect release failed consumer_handle="
                      << common::secretFingerprint(consumerHandle_)
                      << " reconnect_generation=" << generation
                      << " status=" << nackAllStatus;
    co_return ReleaseResult{
        .pending = true, .status = nackAllStatus, .generation = generation};
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    observedReconnectGeneration_ = generation;
    if (nackAllStatus.ok()) {
      ++reconnectReleaseCount_;
    }
  }
  if (!nackAllStatus.ok()) {
    // Refused for good: a gather whose reply was lost waits out its lease.
    ABSL_LOG(WARNING) << "sidecar gather reconnect release refused consumer_handle="
                      << common::secretFingerprint(consumerHandle_)
                      << " reconnect_generation=" << generation
                      << " status=" << nackAllStatus;
  } else {
    ABSL_LOG(INFO) << "sidecar released gathers after substrate reconnect"
                   << " consumer_handle=" << common::secretFingerprint(consumerHandle_)
                   << " reconnect_generation=" << generation;
  }
  co_return ReleaseResult{.generation = generation};
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
