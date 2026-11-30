#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"

#include <cstdint>
#include <string>
#include <vector>

#include "absl/container/flat_hash_set.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

AckRouter::AckRouter(
    OpNetSubstrateDataPlaneSession* session,
    DeliveryBuffer* deliveryBuffer)
    : session_(session), deliveryBuffer_(deliveryBuffer) {}

folly::coro::Task<absl::Status> AckRouter::co_routeAck(
    const std::string& consumerHandle,
    const std::string& messageId) {
  ABSL_VLOG(1) << "sidecar ack start consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  if (session_ == nullptr) {
    co_return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    co_return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }

  const absl::Status validationStatus =
      _validateHandles(consumerHandle, messageId);
  if (!validationStatus.ok()) {
    co_return validationStatus;
  }

  const absl::Status ackStatus = co_await session_->co_ack(
      consumerHandle,
      messageId);
  if (!ackStatus.ok()) {
    ABSL_VLOG(1) << "sidecar ack failed consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " message_id=" << messageId
                 << " status=" << ackStatus;
    co_return ackStatus;
  }
  ABSL_VLOG(1) << "sidecar ack completed consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> AckRouter::co_routeExtendAck(
    const std::string& consumerHandle,
    const std::string& messageId) {
  ABSL_VLOG(1) << "sidecar extend_ack start consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  if (session_ == nullptr) {
    co_return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    co_return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }

  const absl::Status validationStatus =
      _validateHandles(consumerHandle, messageId);
  if (!validationStatus.ok()) {
    co_return validationStatus;
  }

  const absl::Status extendStatus = co_await session_->co_extendAck(
      consumerHandle,
      messageId);
  if (!extendStatus.ok()) {
    ABSL_VLOG(1) << "sidecar extend_ack failed consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " message_id=" << messageId
                 << " status=" << extendStatus;
    co_return extendStatus;
  }
  ABSL_VLOG(1) << "sidecar extend_ack completed consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> AckRouter::co_routeNack(
    const std::string& consumerHandle,
    const std::string& messageId) {
  ABSL_VLOG(1) << "sidecar nack start consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  if (session_ == nullptr) {
    co_return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    co_return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }

  const absl::Status validationStatus =
      _validateHandles(consumerHandle, messageId);
  if (!validationStatus.ok()) {
    co_return validationStatus;
  }

  const absl::Status nackStatus = co_await session_->co_nack(
      consumerHandle,
      messageId);
  if (!nackStatus.ok()) {
    ABSL_VLOG(1) << "sidecar nack failed consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " message_id=" << messageId
                 << " status=" << nackStatus;
    co_return nackStatus;
  }
  ABSL_VLOG(1) << "sidecar nack completed consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId;
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> AckRouter::co_routeNackAll(
    const std::string& consumerHandle,
    const std::optional<std::chrono::steady_clock::time_point> deadline) {
  ABSL_VLOG(1) << "sidecar nack_all start consumer_handle=" << common::secretFingerprint(consumerHandle);
  if (session_ == nullptr) {
    co_return absl::FailedPreconditionError("session must be provided");
  }
  if (deliveryBuffer_ == nullptr) {
    co_return absl::FailedPreconditionError("deliveryBuffer must be provided");
  }

  const absl::Status consumerStatus =
      state_machine::validateUuidField("consumer_handle", consumerHandle);
  if (!consumerStatus.ok()) {
    co_return consumerStatus;
  }

  // What the buffer holds up to here was handed out before the nackAll is
  // sent, so the nackAll releases it. A delivery pushed later (a dequeue
  // parked on the substrate answered with what the nackAll just released)
  // is a new hand-out the nackAll does not cover: it is nacked below, not
  // dropped, or the substrate would hold it for this consumer until its
  // lease ran out.
  const uint64_t coveredPushSequence = deliveryBuffer_->lastPushSequence();
  const absl::Status nackAllStatus =
      co_await session_->co_nackAll(consumerHandle, deadline);
  if (!nackAllStatus.ok()) {
    ABSL_VLOG(1) << "sidecar nack_all failed consumer_handle=" << common::secretFingerprint(consumerHandle)
                 << " status=" << nackAllStatus;
    co_return nackAllStatus;
  }

  ConsumerDropStats dropped =
      deliveryBuffer_->dropConsumer(consumerHandle, coveredPushSequence);
  for (const BufferedDelivery& delivery : dropped.queuedAfterBound) {
    const std::string& messageId = delivery.message.message_id();
    const absl::Status nackStatus =
        messageId.empty() ? absl::OkStatus()
                          : co_await session_->co_nack(consumerHandle, messageId);
    if (nackStatus.ok()) {
      ABSL_LOG(INFO) << "sidecar nack_all released a delivery pushed after it"
                     << " consumer_handle=" << common::secretFingerprint(consumerHandle)
                     << " message_id=" << messageId;
    } else {
      // Its lease returns it instead.
      ABSL_LOG(WARNING) << "sidecar nack of a delivery pushed after nack_all"
                        << " failed consumer_handle="
                        << common::secretFingerprint(consumerHandle)
                        << " message_id=" << messageId
                        << " status=" << nackStatus;
    }
  }
  ABSL_VLOG(1) << "sidecar nack_all completed consumer_handle=" << common::secretFingerprint(consumerHandle);
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> AckRouter::co_handleStreamReset(
    const std::vector<std::string>& impactedConsumerHandles,
    const std::optional<std::chrono::steady_clock::time_point> deadline,
    std::vector<std::string>* const unreleasedConsumers) {
  // The operator is gone: what it held is no longer in flight here, whether
  // or not the nackAll reached the substrate. Left in the buffer, a slot
  // nothing will ever ack keeps the port from dequeuing after it returns.
  const auto dropUnreleased = [this, unreleasedConsumers](
                                  const std::string& consumerHandle) {
    static_cast<void>(
        deliveryBuffer_->dropConsumer(consumerHandle, UINT64_MAX));
    if (unreleasedConsumers != nullptr) {
      unreleasedConsumers->push_back(consumerHandle);
    }
  };
  ABSL_VLOG(1) << "sidecar ack stream reset impacted_consumer_count="
               << impactedConsumerHandles.size();
  absl::flat_hash_set<std::string> uniqueConsumers;
  for (const std::string& consumerHandle : impactedConsumerHandles) {
    if (!consumerHandle.empty()) {
      uniqueConsumers.insert(consumerHandle);
    }
  }

  absl::Status firstFailure = absl::OkStatus();
  for (const std::string& consumerHandle : uniqueConsumers) {
    if (deadline.has_value() && std::chrono::steady_clock::now() >= *deadline) {
      ABSL_LOG(WARNING) << "sidecar ack stream reset deadline passed; not"
                        << " nacking consumer_handle="
                        << common::secretFingerprint(consumerHandle);
      if (firstFailure.ok()) {
        firstFailure = absl::DeadlineExceededError(
            "stream reset nackAll deadline passed before every consumer");
      }
      dropUnreleased(consumerHandle);
      continue;
    }
    const absl::Status status =
        co_await co_routeNackAll(consumerHandle, deadline);
    if (!status.ok()) {
      dropUnreleased(consumerHandle);
      if (firstFailure.ok()) {
        firstFailure = status;
      }
    }
  }

  if (!firstFailure.ok()) {
    ABSL_VLOG(1) << "sidecar ack stream reset failed status=" << firstFailure;
    co_return absl::InternalError(
        absl::StrCat(
            "stream reset nackAll handling failed: ",
            firstFailure));
  }
  ABSL_VLOG(1) << "sidecar ack stream reset completed unique_consumer_count="
               << uniqueConsumers.size();
  co_return absl::OkStatus();
}

absl::Status AckRouter::_validateHandles(
    const absl::string_view consumerHandle,
    const absl::string_view messageId) {
  const absl::Status consumerStatus =
      state_machine::validateUuidField("consumer_handle", consumerHandle);
  if (!consumerStatus.ok()) {
    return consumerStatus;
  }
  return state_machine::validateUuidField("message_id", messageId);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
