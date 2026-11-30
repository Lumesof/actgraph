#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"

#include <algorithm>
#include <cstddef>
#include <deque>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

namespace {

// The buffer holds one delivery so the pump never dequeues a message whose ack
// window would run while it waits behind another handler.
constexpr size_t kCapacity = 1;

}  // namespace

DeliveryBuffer::DeliveryBuffer(const size_t maxInFlight)
    : maxInFlight_(std::max<size_t>(maxInFlight, 1)),
      waiterBaton_(std::make_shared<folly::coro::Baton>()) {}

absl::Status DeliveryBuffer::push(BufferedDelivery delivery) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (queued_.size() >= kCapacity) {
    ABSL_VLOG(1) << "delivery buffer push rejected full consumer_handle="
                 << common::secretFingerprint(delivery.consumerHandle)
                 << " message_id=" << delivery.message.message_id()
                 << " queued_size=" << queued_.size();
    return absl::ResourceExhaustedError("delivery buffer is full");
  }
  const std::string messageId = delivery.message.message_id();
  const std::string consumerHandle = delivery.consumerHandle;
  delivery.pushSequence = ++lastPushSequence_;
  queued_.push_back(std::move(delivery));
  ABSL_VLOG(1) << "delivery buffer push consumer_handle=" << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId
               << " queued_size=" << queued_.size()
               << " in_flight_size=" << _inFlightTotalLocked();
  return absl::OkStatus();
}

absl::StatusOr<BufferedDelivery> DeliveryBuffer::pop() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (queued_.empty()) {
    return absl::NotFoundError("delivery buffer is empty");
  }
  if (_inFlightTotalLocked() >= maxInFlight_) {
    return absl::FailedPreconditionError(
        "delivery buffer head is blocked waiting for ack/nack");
  }

  BufferedDelivery next = std::move(queued_.front());
  queued_.pop_front();

  if (!next.message.message_id().empty()) {
    // Counted, not set: the same id redelivered at a new epoch while its
    // first delivery is in flight takes its own slot.
    ++inFlightMessageIdsByConsumer_[next.consumerHandle][next.message.message_id()];
  }
  // A delivery without a message id is not tracked, so the buffer may be idle.
  _notifyWaitersLocked();
  ABSL_VLOG(1) << "delivery buffer pop consumer_handle=" << common::secretFingerprint(next.consumerHandle)
               << " message_id=" << next.message.message_id()
               << " queued_size=" << queued_.size()
               << " in_flight_consumer_size="
               << _countLocked(inFlightMessageIdsByConsumer_[next.consumerHandle]);
  return next;
}

folly::coro::Task<absl::Status> DeliveryBuffer::co_waitForIdle() {
  while (true) {
    std::shared_ptr<folly::coro::Baton> waiter;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (waitersShutdown_) {
        co_return absl::CancelledError("delivery buffer waiters shutting down");
      }
      if (_isIdleLocked()) {
        co_return absl::OkStatus();
      }
      ++idleWaitParkCount_;
      waiter = waiterBaton_;
    }
    co_await *waiter;
  }
}

uint64_t DeliveryBuffer::idleWaitParkCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return idleWaitParkCount_;
}

void DeliveryBuffer::beginAckForward(const absl::string_view consumerHandle) {
  std::lock_guard<std::mutex> lock(mutex_);
  ++ackForwardsByConsumer_[std::string(consumerHandle)];
}

void DeliveryBuffer::endAckForward(const absl::string_view consumerHandle) {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = ackForwardsByConsumer_.find(std::string(consumerHandle));
  if (it == ackForwardsByConsumer_.end()) {
    return;
  }
  if (--it->second == 0) {
    ackForwardsByConsumer_.erase(it);
  }
  _notifyWaitersLocked();
}

size_t DeliveryBuffer::ackForwardsInTransitForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = ackForwardsByConsumer_.find(std::string(consumerHandle));
  return it == ackForwardsByConsumer_.end() ? 0 : it->second;
}

folly::coro::Task<absl::Status> DeliveryBuffer::co_waitForNoAckForwards(
    std::string consumerHandle) {
  while (true) {
    std::shared_ptr<folly::coro::Baton> waiter;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (waitersShutdown_) {
        co_return absl::CancelledError("delivery buffer waiters shutting down");
      }
      if (!ackForwardsByConsumer_.contains(consumerHandle)) {
        co_return absl::OkStatus();
      }
      waiter = waiterBaton_;
    }
    co_await *waiter;
  }
}

folly::coro::Task<absl::Status> DeliveryBuffer::co_waitForRoom() {
  while (true) {
    std::shared_ptr<folly::coro::Baton> waiter;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (waitersShutdown_) {
        co_return absl::CancelledError("delivery buffer waiters shutting down");
      }
      if (_hasRoomLocked()) {
        co_return absl::OkStatus();
      }
      ++idleWaitParkCount_;
      waiter = waiterBaton_;
    }
    co_await *waiter;
  }
}

absl::Status DeliveryBuffer::markCompleted(
    const absl::string_view consumerHandle,
    const absl::string_view messageId) {
  std::lock_guard<std::mutex> lock(mutex_);

  auto consumerIt = inFlightMessageIdsByConsumer_.find(std::string(consumerHandle));
  if (consumerIt == inFlightMessageIdsByConsumer_.end()) {
    return absl::NotFoundError("consumer has no in-flight deliveries");
  }
  auto messageIt = consumerIt->second.find(std::string(messageId));
  if (messageIt == consumerIt->second.end()) {
    return absl::NotFoundError("message_id was not tracked as in-flight");
  }
  if (--messageIt->second == 0) {
    consumerIt->second.erase(messageIt);
  }
  if (consumerIt->second.empty()) {
    inFlightMessageIdsByConsumer_.erase(consumerIt);
  }
  _notifyWaitersLocked();
  ABSL_VLOG(1) << "delivery buffer markCompleted consumer_handle="
               << common::secretFingerprint(consumerHandle)
               << " message_id=" << messageId
               << " remaining_in_flight_consumers="
               << inFlightMessageIdsByConsumer_.size();
  return absl::OkStatus();
}

uint64_t DeliveryBuffer::lastPushSequence() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return lastPushSequence_;
}

ConsumerDropStats DeliveryBuffer::dropConsumer(
    const absl::string_view consumerHandle,
    const uint64_t pushedUpToSequence) {
  std::lock_guard<std::mutex> lock(mutex_);

  ConsumerDropStats stats;
  std::deque<BufferedDelivery> kept;
  for (BufferedDelivery& delivery : queued_) {
    if (delivery.consumerHandle != consumerHandle) {
      kept.push_back(std::move(delivery));
    } else if (delivery.pushSequence <= pushedUpToSequence) {
      ++stats.droppedQueued;
    } else {
      stats.queuedAfterBound.push_back(std::move(delivery));
    }
  }
  queued_ = std::move(kept);

  auto inFlightIt = inFlightMessageIdsByConsumer_.find(std::string(consumerHandle));
  if (inFlightIt != inFlightMessageIdsByConsumer_.end()) {
    stats.droppedInFlight = _countLocked(inFlightIt->second);
    inFlightMessageIdsByConsumer_.erase(inFlightIt);
  }
  _notifyWaitersLocked();
  ABSL_VLOG(1) << "delivery buffer dropConsumer consumer_handle="
               << common::secretFingerprint(consumerHandle)
               << " dropped_queued=" << stats.droppedQueued
               << " dropped_in_flight=" << stats.droppedInFlight
               << " queued_after_bound=" << stats.queuedAfterBound.size()
               << " queued_size=" << queued_.size();

  return stats;
}

std::vector<BufferedDelivery> DeliveryBuffer::takeQueuedForConsumer(
    const absl::string_view consumerHandle) {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<BufferedDelivery> taken;
  std::deque<BufferedDelivery> kept;
  for (BufferedDelivery& delivery : queued_) {
    if (delivery.consumerHandle == consumerHandle) {
      taken.push_back(std::move(delivery));
    } else {
      kept.push_back(std::move(delivery));
    }
  }
  queued_ = std::move(kept);
  if (!taken.empty()) {
    _notifyWaitersLocked();
  }
  return taken;
}

size_t DeliveryBuffer::queuedSize() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return queued_.size();
}

size_t DeliveryBuffer::queuedSizeForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return static_cast<size_t>(std::count_if(
      queued_.begin(),
      queued_.end(),
      [consumerHandle](const BufferedDelivery& delivery) {
        return delivery.consumerHandle == consumerHandle;
      }));
}

size_t DeliveryBuffer::inFlightSize() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return _inFlightTotalLocked();
}

size_t DeliveryBuffer::inFlightSizeForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = inFlightMessageIdsByConsumer_.find(std::string(consumerHandle));
  if (it == inFlightMessageIdsByConsumer_.end()) {
    return 0;
  }
  return _countLocked(it->second);
}

bool DeliveryBuffer::isInFlight(
    const absl::string_view consumerHandle,
    const absl::string_view messageId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = inFlightMessageIdsByConsumer_.find(std::string(consumerHandle));
  if (it == inFlightMessageIdsByConsumer_.end()) {
    return false;
  }
  return it->second.contains(std::string(messageId));
}

size_t DeliveryBuffer::inFlightCountForMessage(
    const absl::string_view consumerHandle,
    const absl::string_view messageId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = inFlightMessageIdsByConsumer_.find(std::string(consumerHandle));
  if (it == inFlightMessageIdsByConsumer_.end()) {
    return 0;
  }
  auto messageIt = it->second.find(std::string(messageId));
  return messageIt == it->second.end() ? 0 : messageIt->second;
}

void DeliveryBuffer::shutdownWaiters() {
  std::lock_guard<std::mutex> lock(mutex_);
  waitersShutdown_ = true;
  _notifyWaitersLocked();
}

bool DeliveryBuffer::_isIdleLocked() const {
  return queued_.empty() && inFlightMessageIdsByConsumer_.empty();
}

bool DeliveryBuffer::_hasRoomLocked() const {
  return queued_.empty() && _inFlightTotalLocked() < maxInFlight_;
}

size_t DeliveryBuffer::_inFlightTotalLocked() const {
  size_t total = 0;
  for (const auto& [consumerHandle, countByMessageId] : inFlightMessageIdsByConsumer_) {
    (void)consumerHandle;
    total += _countLocked(countByMessageId);
  }
  return total;
}

size_t DeliveryBuffer::_countLocked(
    const absl::flat_hash_map<std::string, size_t>& countByMessageId) {
  size_t total = 0;
  for (const auto& [messageId, count] : countByMessageId) {
    (void)messageId;
    total += count;
  }
  return total;
}

void DeliveryBuffer::_notifyWaitersLocked() {
  const std::shared_ptr<folly::coro::Baton> waiter = waiterBaton_;
  waiterBaton_ = std::make_shared<folly::coro::Baton>();
  if (waiter != nullptr) {
    waiter->post();
  }
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
