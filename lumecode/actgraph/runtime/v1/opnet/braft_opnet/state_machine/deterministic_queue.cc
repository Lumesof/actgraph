#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_queue.h"

#include <algorithm>
#include <cstdint>
#include <deque>
#include <limits>
#include <set>
#include <string>
#include <utility>
#include <vector>

#include "absl/container/btree_set.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

// Substrate design §16: logs and errors carry a fingerprint of a connection
// ID, never the ID.
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common::
    secretFingerprint;
namespace {

uint32_t tombstoneEpochCapacityFromFlag() {
  const int32_t configuredCapacity =
      FLAGS_braft_opnet_state_machine_message_id_tombstore_capacity;
  return configuredCapacity > 0 ? static_cast<uint32_t>(configuredCapacity) : 1U;
}

}  // namespace

DeterministicQueue::DeterministicQueue(
    const int64_t pendingAckMaxDurationMillis, std::string label)
    : tombstoneEpochCapacity_(tombstoneEpochCapacityFromFlag()),
      pendingAckMaxDurationMillis_(pendingAckMaxDurationMillis),
      label_(std::move(label)) {}

absl::Status DeterministicQueue::canEnqueue(const Message& message) const {
  const absl::Status messageStatus = _validateMessage(message);
  if (!messageStatus.ok()) {
    return messageStatus;
  }
  if (messagesById_.contains(message.messageId)) {
    return absl::AlreadyExistsError(
        absl::StrFormat("message_id already exists: %s", message.messageId));
  }
  if (_isInTombstones(message.messageId)) {
    return absl::AlreadyExistsError(
        absl::StrFormat("message_id already tombstoned: %s", message.messageId));
  }
  return absl::OkStatus();
}

absl::Status DeterministicQueue::enqueue(const Message& message) {
  const absl::Status enqueueableStatus = canEnqueue(message);
  if (!enqueueableStatus.ok()) {
    return enqueueableStatus;
  }

  Message storedMessage = message;
  storedMessage.attemptCount = 0;
  _indexReady(storedMessage);
  messagesById_.insert({message.messageId, std::move(storedMessage)});
  readyOrder_.push_back(message.messageId);
  return absl::OkStatus();
}

absl::StatusOr<DeterministicQueue::Message> DeterministicQueue::dequeue(
    const absl::string_view connectionId,
    const int64_t currentTimeUnixMicros,
    const int32_t maxDeliveryAttempts,
    std::vector<std::string>* const droppedMessageIds) {
  const absl::Status connectionStatus = _validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    return connectionStatus;
  }
  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "max_delivery_attempts must be >= 0: %d", maxDeliveryAttempts));
  }

  const absl::StatusOr<int64_t> autoNackAfterUnixMicros =
      _computeAutoNackAfterUnixMicros(currentTimeUnixMicros);
  if (!autoNackAfterUnixMicros.ok()) {
    return autoNackAfterUnixMicros.status();
  }

  std::string messageId;
  std::map<std::string, Message>::iterator messageIt;
  while (true) {
    if (readyOrder_.empty()) {
      return absl::NotFoundError("queue is empty");
    }

    messageId = readyOrder_.front();
    readyOrder_.pop_front();

    messageIt = messagesById_.find(messageId);
    if (messageIt == messagesById_.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "ready queue referenced missing message_id=%s", messageId));
    }
    _unindexReady(messageIt->second);
    if (_deadlinePassed(messageIt->second, currentTimeUnixMicros)) {
      const absl::Status dropStatus = _dropMessage(
          messageId,
          currentTimeUnixMicros,
          DropReason::kDeadlinePassed,
          droppedMessageIds);
      if (!dropStatus.ok()) {
        return dropStatus;
      }
      continue;
    }
    if (maxDeliveryAttempts > 0 &&
        messageIt->second.attemptCount >=
            static_cast<uint32_t>(maxDeliveryAttempts)) {
      const absl::Status dropStatus = _dropMessage(
          messageId,
          currentTimeUnixMicros,
          DropReason::kAttemptCap,
          droppedMessageIds);
      if (!dropStatus.ok()) {
        return dropStatus;
      }
      continue;
    }
    ++messageIt->second.attemptCount;
    break;
  }

  const auto [pendingIt, inserted] =
      pendingByMessageId_.insert(
          {messageId,
           PendingMessageState{
               .connectionId = std::string(connectionId),
               .autoNackAfterUnixMicros = *autoNackAfterUnixMicros,
           }});
  if (!inserted) {
    return absl::InternalError(
        absl::StrFormat("message_id already pending: %s", pendingIt->first));
  }

  auto& pendingMessageIds =
      pendingMessageIdsByAutoNackAfter_[*autoNackAfterUnixMicros];
  const auto [_, pendingIndexInserted] = pendingMessageIds.insert(messageId);
  if (!pendingIndexInserted) {
    pendingByMessageId_.erase(pendingIt);
    return absl::InternalError(
        absl::StrFormat(
            "message_id already present in auto-nack index: %s", messageId));
  }

  return messageIt->second;
}

absl::Status DeterministicQueue::ack(
    const absl::string_view connectionId,
    const absl::string_view messageId) {
  const absl::Status idStatus =
      _validateConnectionAndMessageIds(connectionId, messageId);
  if (!idStatus.ok()) {
    return idStatus;
  }

  const auto pendingIt = pendingByMessageId_.find(std::string(messageId));
  if (pendingIt == pendingByMessageId_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("message_id is not pending: %s", messageId));
  }
  if (pendingIt->second.connectionId != connectionId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "message_id=%s is owned by connection_id=%s, not connection_id=%s",
            messageId,
            secretFingerprint(pendingIt->second.connectionId),
            secretFingerprint(connectionId)));
  }

  const absl::Status erasePendingIndexStatus =
      _eraseFromAutoNackIndex(messageId, pendingIt->second.autoNackAfterUnixMicros);
  if (!erasePendingIndexStatus.ok()) {
    return erasePendingIndexStatus;
  }

  pendingByMessageId_.erase(pendingIt);
  const auto erased = messagesById_.erase(std::string(messageId));
  if (erased != 1) {
    return absl::InternalError(
        absl::StrFormat("pending message missing from catalog: %s", messageId));
  }
  return _recordAckTombstone(messageId);
}

absl::Status DeterministicQueue::extendAck(
    const absl::string_view connectionId,
    const absl::string_view messageId,
    const int64_t currentTimeUnixMicros) {
  const absl::Status idStatus =
      _validateConnectionAndMessageIds(connectionId, messageId);
  if (!idStatus.ok()) {
    return idStatus;
  }

  const auto pendingIt = pendingByMessageId_.find(std::string(messageId));
  if (pendingIt == pendingByMessageId_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("message_id is not pending: %s", messageId));
  }
  if (pendingIt->second.connectionId != connectionId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "message_id=%s is owned by connection_id=%s, not connection_id=%s",
            messageId,
            secretFingerprint(pendingIt->second.connectionId),
            secretFingerprint(connectionId)));
  }

  const absl::StatusOr<int64_t> newAutoNackAfterUnixMicros =
      _computeAutoNackAfterUnixMicros(currentTimeUnixMicros);
  if (!newAutoNackAfterUnixMicros.ok()) {
    return newAutoNackAfterUnixMicros.status();
  }
  if (*newAutoNackAfterUnixMicros <= pendingIt->second.autoNackAfterUnixMicros) {
    return absl::OkStatus();
  }

  const absl::Status eraseStatus =
      _eraseFromAutoNackIndex(messageId, pendingIt->second.autoNackAfterUnixMicros);
  if (!eraseStatus.ok()) {
    return eraseStatus;
  }
  pendingIt->second.autoNackAfterUnixMicros = *newAutoNackAfterUnixMicros;
  const auto [_, inserted] =
      pendingMessageIdsByAutoNackAfter_[*newAutoNackAfterUnixMicros].insert(
          std::string(messageId));
  if (!inserted) {
    return absl::InternalError(
        absl::StrFormat(
            "message_id already present in auto-nack index: %s", messageId));
  }
  return absl::OkStatus();
}

absl::Status DeterministicQueue::nack(
    const absl::string_view connectionId,
    const absl::string_view messageId) {
  const absl::Status idStatus =
      _validateConnectionAndMessageIds(connectionId, messageId);
  if (!idStatus.ok()) {
    return idStatus;
  }

  const auto pendingIt = pendingByMessageId_.find(std::string(messageId));
  if (pendingIt == pendingByMessageId_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("message_id is not pending: %s", messageId));
  }
  if (pendingIt->second.connectionId != connectionId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "message_id=%s is owned by connection_id=%s, not connection_id=%s",
            messageId,
            secretFingerprint(pendingIt->second.connectionId),
            secretFingerprint(connectionId)));
  }
  if (!messagesById_.contains(std::string(messageId))) {
    return absl::InternalError(
        absl::StrFormat("pending message missing from catalog: %s", messageId));
  }

  const absl::Status erasePendingIndexStatus =
      _eraseFromAutoNackIndex(messageId, pendingIt->second.autoNackAfterUnixMicros);
  if (!erasePendingIndexStatus.ok()) {
    return erasePendingIndexStatus;
  }

  pendingByMessageId_.erase(pendingIt);
  readyOrder_.push_front(std::string(messageId));
  _indexReady(messagesById_.at(std::string(messageId)));
  return absl::OkStatus();
}

absl::Status DeterministicQueue::nackAll(const absl::string_view connectionId) {
  const absl::Status connectionStatus = _validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    return connectionStatus;
  }

  std::vector<std::string> messageIdsToNack;
  messageIdsToNack.reserve(pendingByMessageId_.size());
  for (const auto& [messageId, pending] : pendingByMessageId_) {
    if (pending.connectionId == connectionId) {
      messageIdsToNack.push_back(messageId);
    }
  }

  // Push-front requeue while preserving ascending message_id order at the front.
  std::reverse(messageIdsToNack.begin(), messageIdsToNack.end());
  for (const std::string& pendingMessageId : messageIdsToNack) {
    const auto pendingIt = pendingByMessageId_.find(pendingMessageId);
    if (pendingIt == pendingByMessageId_.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "message_id disappeared during nackAll: %s", pendingMessageId));
    }
    if (!messagesById_.contains(pendingMessageId)) {
      return absl::InternalError(
          absl::StrFormat("pending message missing from catalog: %s", pendingMessageId));
    }
    const absl::Status erasePendingIndexStatus =
        _eraseFromAutoNackIndex(
            pendingMessageId, pendingIt->second.autoNackAfterUnixMicros);
    if (!erasePendingIndexStatus.ok()) {
      return erasePendingIndexStatus;
    }
    pendingByMessageId_.erase(pendingIt);
    readyOrder_.push_front(pendingMessageId);
    _indexReady(messagesById_.at(pendingMessageId));
  }

  return absl::OkStatus();
}

absl::StatusOr<uint64_t> DeterministicQueue::graceLeases(
    const int64_t leaderStartUnixMicros) {
  if (pendingByMessageId_.empty()) {
    return 0;
  }
  const absl::StatusOr<int64_t> gracedAutoNackAfterUnixMicros =
      _computeAutoNackAfterUnixMicros(leaderStartUnixMicros);
  if (!gracedAutoNackAfterUnixMicros.ok()) {
    return gracedAutoNackAfterUnixMicros.status();
  }

  // Every pending message whose auto-nack time is before the graced one, in
  // index order: (auto-nack time, message id).
  std::vector<std::string> gracedMessageIds;
  for (auto indexIt = pendingMessageIdsByAutoNackAfter_.begin();
       indexIt != pendingMessageIdsByAutoNackAfter_.end() &&
       indexIt->first < *gracedAutoNackAfterUnixMicros;
       ++indexIt) {
    for (const std::string& messageId : indexIt->second) {
      gracedMessageIds.push_back(messageId);
    }
  }

  for (const std::string& messageId : gracedMessageIds) {
    const auto pendingIt = pendingByMessageId_.find(messageId);
    if (pendingIt == pendingByMessageId_.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "message_id missing from pending during graceLeases: %s", messageId));
    }
    const absl::Status eraseStatus =
        _eraseFromAutoNackIndex(messageId, pendingIt->second.autoNackAfterUnixMicros);
    if (!eraseStatus.ok()) {
      return eraseStatus;
    }
    pendingIt->second.autoNackAfterUnixMicros = *gracedAutoNackAfterUnixMicros;
    const auto [_, inserted] =
        pendingMessageIdsByAutoNackAfter_[*gracedAutoNackAfterUnixMicros].insert(
            messageId);
    if (!inserted) {
      return absl::InternalError(
          absl::StrFormat(
              "message_id already present in auto-nack index: %s", messageId));
    }
  }
  return static_cast<uint64_t>(gracedMessageIds.size());
}

absl::StatusOr<uint64_t> DeterministicQueue::nackExpired(
    const int64_t currentTimeUnixMicros,
    std::vector<std::string>* const droppedMessageIds) {
  const absl::Status currentTimeStatus =
      _validateCurrentTimeUnixMicros(currentTimeUnixMicros);
  if (!currentTimeStatus.ok()) {
    return currentTimeStatus;
  }

  std::vector<std::string> expiredMessageIds;
  for (auto indexIt = pendingMessageIdsByAutoNackAfter_.begin();
       indexIt != pendingMessageIdsByAutoNackAfter_.end() &&
       indexIt->first <= currentTimeUnixMicros;
       ++indexIt) {
    for (const std::string& messageId : indexIt->second) {
      expiredMessageIds.push_back(messageId);
    }
  }

  std::reverse(expiredMessageIds.begin(), expiredMessageIds.end());
  uint64_t nackCount = 0;
  for (const std::string& messageId : expiredMessageIds) {
    const auto pendingIt = pendingByMessageId_.find(messageId);
    if (pendingIt == pendingByMessageId_.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "message_id missing from pending during nackExpired: %s", messageId));
    }
    if (!messagesById_.contains(messageId)) {
      return absl::InternalError(
          absl::StrFormat("pending message missing from catalog: %s", messageId));
    }

    const absl::Status erasePendingIndexStatus =
        _eraseFromAutoNackIndex(messageId, pendingIt->second.autoNackAfterUnixMicros);
    if (!erasePendingIndexStatus.ok()) {
      return erasePendingIndexStatus;
    }

    pendingByMessageId_.erase(pendingIt);
    if (_deadlinePassed(messagesById_.at(messageId), currentTimeUnixMicros)) {
      const absl::Status dropStatus = _dropMessage(
          messageId,
          currentTimeUnixMicros,
          DropReason::kDeadlinePassed,
          droppedMessageIds);
      if (!dropStatus.ok()) {
        return dropStatus;
      }
      continue;
    }
    readyOrder_.push_front(messageId);
    _indexReady(messagesById_.at(messageId));
    ++nackCount;
  }

  return nackCount;
}

absl::StatusOr<uint64_t> DeterministicQueue::dropExpiredReady(
    const int64_t currentTimeUnixMicros,
    const uint64_t maxDrops,
    std::vector<std::string>* const droppedMessageIds) {
  const absl::Status currentTimeStatus =
      _validateCurrentTimeUnixMicros(currentTimeUnixMicros);
  if (!currentTimeStatus.ok()) {
    return currentTimeStatus;
  }

  // The expired ready messages in (deadline, message id) order, up to the
  // limit.
  std::vector<std::string> expiredMessageIds;
  std::set<std::string> expiredSet;
  for (auto indexIt = readyMessageIdsByDeadline_.begin();
       indexIt != readyMessageIdsByDeadline_.end() &&
       indexIt->first <= currentTimeUnixMicros &&
       (maxDrops == 0 || expiredMessageIds.size() < maxDrops);
       ++indexIt) {
    for (const std::string& messageId : indexIt->second) {
      if (maxDrops != 0 && expiredMessageIds.size() >= maxDrops) {
        break;
      }
      expiredMessageIds.push_back(messageId);
      expiredSet.insert(messageId);
    }
  }
  if (expiredMessageIds.empty()) {
    return 0;
  }

  // One pass removes them from the ready order, which keeps its order.
  std::erase_if(readyOrder_, [&expiredSet](const std::string& messageId) {
    return expiredSet.contains(messageId);
  });
  for (const std::string& messageId : expiredMessageIds) {
    const auto messageIt = messagesById_.find(messageId);
    if (messageIt == messagesById_.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "ready-deadline index referenced missing message_id=%s",
              messageId));
    }
    _unindexReady(messageIt->second);
    const absl::Status dropStatus = _dropMessage(
        messageId,
        currentTimeUnixMicros,
        DropReason::kDeadlinePassed,
        droppedMessageIds);
    if (!dropStatus.ok()) {
      return dropStatus;
    }
  }
  ABSL_VLOG(1) << "queue=" << label_ << " swept expired ready messages count="
               << expiredMessageIds.size() << " max_drops=" << maxDrops
               << " now=" << currentTimeUnixMicros;
  return expiredMessageIds.size();
}

bool DeterministicQueue::empty() const {
  return messagesById_.empty();
}

std::optional<std::string> DeterministicQueue::pendingConnectionId(
    const absl::string_view messageId) const {
  const auto pendingIt = pendingByMessageId_.find(std::string(messageId));
  if (pendingIt == pendingByMessageId_.end()) {
    return std::nullopt;
  }
  return pendingIt->second.connectionId;
}

bool DeterministicQueue::contains(const absl::string_view messageId) const {
  return messagesById_.contains(std::string(messageId));
}

void DeterministicQueue::forEachMessage(
    const std::function<void(
        const std::string& messageId,
        const std::optional<std::string>& pendingConnectionId)>& visit) const {
  for (const auto& [messageId, unusedMessage] : messagesById_) {
    const auto pendingIt = pendingByMessageId_.find(messageId);
    visit(
        messageId,
        pendingIt == pendingByMessageId_.end()
            ? std::nullopt
            : std::optional<std::string>(pendingIt->second.connectionId));
  }
}

DeterministicQueue::QueueStats DeterministicQueue::stats() const {
  return QueueStats{
      .readyCount = readyOrder_.size(),
      .pendingCount = pendingByMessageId_.size(),
      .totalTrackedCount = messagesById_.size(),
      .expiredDropCount = expiredDropCount_,
      .attemptCapDropCount = attemptCapDropCount_,
  };
}

std::optional<int64_t> DeterministicQueue::earliestAutoNackAfterUnixMicros()
    const {
  if (pendingMessageIdsByAutoNackAfter_.empty()) {
    return std::nullopt;
  }
  return pendingMessageIdsByAutoNackAfter_.begin()->first;
}

std::optional<int64_t> DeterministicQueue::earliestReadyDeadlineUnixMicros()
    const {
  if (readyMessageIdsByDeadline_.empty()) {
    return std::nullopt;
  }
  return readyMessageIdsByDeadline_.begin()->first;
}

int64_t DeterministicQueue::pendingAckMaxDurationMillis() const {
  return pendingAckMaxDurationMillis_;
}

folly::coro::Task<QueueSnapshotState> DeterministicQueue::co_buildSnapshotState()
    const {
  QueueSnapshotState snapshot;
  for (const std::string& messageId : readyOrder_) {
    snapshot.add_ready_order_message_ids(messageId);
  }
  for (const auto& [messageId, message] : messagesById_) {
    QueueMessage* snapshotMessage = snapshot.add_messages_sorted_by_id();
    snapshotMessage->set_message_id(messageId);
    snapshotMessage->set_payload(message.payload);
    if (message.traceId.has_value()) {
      snapshotMessage->set_trace_id(*message.traceId);
    }
    if (message.deadlineUnixMicros.has_value()) {
      snapshotMessage->set_deadline_unix_micros(*message.deadlineUnixMicros);
    }
    snapshotMessage->set_attempt_count(message.attemptCount);
  }
  for (const auto& [messageId, pending] : pendingByMessageId_) {
    QueueSnapshotPendingEntry* pendingEntry =
        snapshot.add_pending_sorted_by_message_id();
    pendingEntry->set_message_id(messageId);
    pendingEntry->set_connection_id(pending.connectionId);
    pendingEntry->set_auto_nack_after_unix_micros(
        pending.autoNackAfterUnixMicros);
  }
  for (const PackedUuid& messageId : currentEpochTombstones_) {
    snapshot.add_current_epoch_tombstones_sorted_message_id(
        messageId.toString());
  }
  for (const PackedUuid& messageId : previousEpochTombstones_) {
    snapshot.add_previous_epoch_tombstones_sorted_message_id(
        messageId.toString());
  }
  snapshot.set_current_epoch_tombstone_count(currentEpochTombstoneCount_);
  snapshot.set_pending_ack_max_duration_millis(pendingAckMaxDurationMillis_);
  snapshot.set_expired_drop_count(expiredDropCount_);
  snapshot.set_attempt_cap_drop_count(attemptCapDropCount_);
  co_return snapshot;
}

folly::coro::Task<absl::Status> DeterministicQueue::co_restoreSnapshotState(
    const QueueSnapshotState& snapshotState) {
  std::map<std::string, Message> candidateMessagesById;
  std::deque<std::string> candidateReadyOrder;
  std::map<std::string, PendingMessageState> candidatePendingByMessageId;
  std::map<int64_t, std::set<std::string>> candidatePendingByAutoNackAfter;
  absl::btree_set<PackedUuid> candidateCurrentEpochTombstones;
  absl::btree_set<PackedUuid> candidatePreviousEpochTombstones;

  if (!snapshotState.has_pending_ack_max_duration_millis()) {
    co_return absl::InvalidArgumentError(
        "snapshot missing pending_ack_max_duration_millis");
  }
  const int64_t candidatePendingAckMaxDurationMillis =
      snapshotState.pending_ack_max_duration_millis();

  for (const QueueMessage& snapshotMessage : snapshotState.messages_sorted_by_id()) {
    const absl::Status messageIdStatus =
        validateUuidField("message_id", snapshotMessage.message_id());
    if (!messageIdStatus.ok()) {
      co_return absl::Status(
          messageIdStatus.code(),
          absl::StrFormat(
              "snapshot contains invalid message_id=%s: %s",
              snapshotMessage.message_id(),
              messageIdStatus.message()));
    }

    Message message{
        .messageId = snapshotMessage.message_id(),
        .payload = snapshotMessage.payload(),
        .deadlineUnixMicros = std::nullopt,
        .traceId = std::nullopt,
        .attemptCount = snapshotMessage.attempt_count(),
    };
    if (snapshotMessage.has_trace_id()) {
      message.traceId = snapshotMessage.trace_id();
    }
    if (snapshotMessage.has_deadline_unix_micros()) {
      if (snapshotMessage.deadline_unix_micros() < 0) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot message has negative deadline_unix_micros for message_id=%s",
                snapshotMessage.message_id()));
      }
      message.deadlineUnixMicros = snapshotMessage.deadline_unix_micros();
    }

    const auto [_, inserted] =
        candidateMessagesById.insert({snapshotMessage.message_id(), message});
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate message_id in catalog: %s",
              snapshotMessage.message_id()));
    }
  }

  std::set<std::string> readySet;
  for (const std::string& messageId : snapshotState.ready_order_message_ids()) {
    const absl::Status messageIdStatus = validateUuidField("message_id", messageId);
    if (!messageIdStatus.ok()) {
      co_return absl::Status(
          messageIdStatus.code(),
          absl::StrFormat(
              "snapshot ready order contains invalid message_id=%s: %s",
              messageId,
              messageIdStatus.message()));
    }
    if (!candidateMessagesById.contains(messageId)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot ready order references unknown message_id=%s",
              messageId));
    }
    const auto [_, inserted] = readySet.insert(messageId);
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot ready order contains duplicate message_id=%s",
              messageId));
    }
    candidateReadyOrder.push_back(messageId);
  }

  for (const QueueSnapshotPendingEntry& pendingEntry :
       snapshotState.pending_sorted_by_message_id()) {
    const absl::Status messageIdStatus =
        validateUuidField("message_id", pendingEntry.message_id());
    if (!messageIdStatus.ok()) {
      co_return absl::Status(
          messageIdStatus.code(),
          absl::StrFormat(
              "snapshot pending entry has invalid message_id=%s: %s",
              pendingEntry.message_id(),
              messageIdStatus.message()));
    }
    const absl::Status connectionIdStatus =
        validateUuidField("connection_id", pendingEntry.connection_id());
    if (!connectionIdStatus.ok()) {
      co_return absl::Status(
          connectionIdStatus.code(),
          absl::StrFormat(
              "snapshot pending entry has invalid connection_id for message_id=%s: %s",
              pendingEntry.message_id(),
              connectionIdStatus.message()));
    }
    if (!pendingEntry.has_auto_nack_after_unix_micros()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot pending entry missing auto_nack_after_unix_micros for message_id=%s",
              pendingEntry.message_id()));
    }
    if (pendingEntry.auto_nack_after_unix_micros() < 0) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot pending entry has negative auto_nack_after_unix_micros for message_id=%s",
              pendingEntry.message_id()));
    }
    if (!candidateMessagesById.contains(pendingEntry.message_id())) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot pending references unknown message_id=%s",
              pendingEntry.message_id()));
    }
    if (readySet.contains(pendingEntry.message_id())) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot message_id appears in both ready and pending sets: %s",
              pendingEntry.message_id()));
    }

    const auto [_, inserted] = candidatePendingByMessageId.insert(
        {pendingEntry.message_id(),
         PendingMessageState{
             .connectionId = pendingEntry.connection_id(),
             .autoNackAfterUnixMicros =
                 pendingEntry.auto_nack_after_unix_micros(),
         }});
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot pending contains duplicate message_id=%s",
              pendingEntry.message_id()));
    }

    candidatePendingByAutoNackAfter[pendingEntry.auto_nack_after_unix_micros()]
        .insert(pendingEntry.message_id());
  }

  for (const std::string& messageId :
       snapshotState.current_epoch_tombstones_sorted_message_id()) {
    const absl::StatusOr<PackedUuid> packedMessageId =
        PackedUuid::parse(messageId);
    if (!packedMessageId.ok()) {
      co_return absl::Status(
          packedMessageId.status().code(),
          absl::StrFormat(
              "snapshot current tombstones contain invalid message_id=%s: %s",
              messageId,
              packedMessageId.status().message()));
    }
    const auto [_, inserted] =
        candidateCurrentEpochTombstones.insert(*packedMessageId);
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot current tombstones contain duplicate message_id=%s",
              messageId));
    }
  }

  for (const std::string& messageId :
       snapshotState.previous_epoch_tombstones_sorted_message_id()) {
    const absl::StatusOr<PackedUuid> packedMessageId =
        PackedUuid::parse(messageId);
    if (!packedMessageId.ok()) {
      co_return absl::Status(
          packedMessageId.status().code(),
          absl::StrFormat(
              "snapshot previous tombstones contain invalid message_id=%s: %s",
              messageId,
              packedMessageId.status().message()));
    }
    const auto [_, inserted] =
        candidatePreviousEpochTombstones.insert(*packedMessageId);
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot previous tombstones contain duplicate message_id=%s",
              messageId));
    }
  }

  for (const PackedUuid& messageId : candidateCurrentEpochTombstones) {
    if (candidatePreviousEpochTombstones.contains(messageId)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot message_id appears in both tombstone epochs: %s",
              messageId.toString()));
    }
  }

  const uint32_t candidateCurrentEpochTombstoneCount =
      snapshotState.current_epoch_tombstone_count();

  const absl::Status invariantStatus = _validateInvariants(
      candidateReadyOrder,
      candidateMessagesById,
      candidatePendingByMessageId,
      candidatePendingByAutoNackAfter,
      candidateCurrentEpochTombstones,
      candidatePreviousEpochTombstones,
      candidateCurrentEpochTombstoneCount,
      candidatePendingAckMaxDurationMillis);
  if (!invariantStatus.ok()) {
    co_return invariantStatus;
  }

  readyOrder_ = std::move(candidateReadyOrder);
  messagesById_ = std::move(candidateMessagesById);
  readyMessageIdsByDeadline_.clear();
  for (const std::string& messageId : readyOrder_) {
    _indexReady(messagesById_.at(messageId));
  }
  pendingByMessageId_ = std::move(candidatePendingByMessageId);
  pendingMessageIdsByAutoNackAfter_ = std::move(candidatePendingByAutoNackAfter);
  currentEpochTombstones_ = std::move(candidateCurrentEpochTombstones);
  previousEpochTombstones_ = std::move(candidatePreviousEpochTombstones);
  currentEpochTombstoneCount_ = candidateCurrentEpochTombstoneCount;
  pendingAckMaxDurationMillis_ = candidatePendingAckMaxDurationMillis;
  expiredDropCount_ = snapshotState.expired_drop_count();
  attemptCapDropCount_ = snapshotState.attempt_cap_drop_count();
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> DeterministicQueue::co_deleteQueueState() {
  readyOrder_.clear();
  messagesById_.clear();
  pendingByMessageId_.clear();
  pendingMessageIdsByAutoNackAfter_.clear();
  readyMessageIdsByDeadline_.clear();
  currentEpochTombstones_.clear();
  previousEpochTombstones_.clear();
  currentEpochTombstoneCount_ = 0;
  pendingAckMaxDurationMillis_ = 0;
  expiredDropCount_ = 0;
  attemptCapDropCount_ = 0;
  co_return absl::OkStatus();
}

absl::Status DeterministicQueue::_validateMessage(const Message& message) const {
  const absl::Status messageIdStatus =
      validateUuidField("message_id", message.messageId);
  if (!messageIdStatus.ok()) {
    return messageIdStatus;
  }
  if (message.deadlineUnixMicros.has_value() && *message.deadlineUnixMicros < 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "deadline_unix_micros must be >= 0 for message_id=%s",
            message.messageId));
  }
  return absl::OkStatus();
}

absl::Status DeterministicQueue::_validateConnectionId(
    const absl::string_view connectionId) const {
  return validateUuidField("connection_id", connectionId);
}

absl::Status DeterministicQueue::_validateCurrentTimeUnixMicros(
    const int64_t currentTimeUnixMicros) const {
  if (currentTimeUnixMicros < 0) {
    return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }
  return absl::OkStatus();
}

absl::Status DeterministicQueue::_validateConnectionAndMessageIds(
    const absl::string_view connectionId,
    const absl::string_view messageId) const {
  const absl::Status connectionStatus = _validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    return connectionStatus;
  }
  return validateUuidField("message_id", messageId);
}

absl::StatusOr<int64_t> DeterministicQueue::_computeAutoNackAfterUnixMicros(
    const int64_t currentTimeUnixMicros) const {
  const absl::Status currentTimeStatus =
      _validateCurrentTimeUnixMicros(currentTimeUnixMicros);
  if (!currentTimeStatus.ok()) {
    return currentTimeStatus;
  }
  if (pendingAckMaxDurationMillis_ <= 0) {
    return absl::FailedPreconditionError(
        "pending_ack_max_duration_millis must be > 0");
  }

  constexpr int64_t kMicrosPerMilli = 1000;
  if (pendingAckMaxDurationMillis_ >
      std::numeric_limits<int64_t>::max() / kMicrosPerMilli) {
    return std::numeric_limits<int64_t>::max();
  }
  const int64_t pendingAckMaxDurationMicros =
      pendingAckMaxDurationMillis_ * kMicrosPerMilli;

  if (currentTimeUnixMicros >
      std::numeric_limits<int64_t>::max() - pendingAckMaxDurationMicros) {
    return std::numeric_limits<int64_t>::max();
  }
  return currentTimeUnixMicros + pendingAckMaxDurationMicros;
}

absl::Status DeterministicQueue::_eraseFromAutoNackIndex(
    const absl::string_view messageId,
    const int64_t autoNackAfterUnixMicros) {
  const auto indexIt =
      pendingMessageIdsByAutoNackAfter_.find(autoNackAfterUnixMicros);
  if (indexIt == pendingMessageIdsByAutoNackAfter_.end()) {
    return absl::InternalError(
        absl::StrFormat(
            "missing auto-nack index entry for message_id=%s auto_nack_after=%d",
            messageId,
            autoNackAfterUnixMicros));
  }

  const size_t erased = indexIt->second.erase(std::string(messageId));
  if (erased != 1) {
    return absl::InternalError(
        absl::StrFormat(
            "message_id=%s missing from auto-nack index for auto_nack_after=%d",
            messageId,
            autoNackAfterUnixMicros));
  }

  if (indexIt->second.empty()) {
    pendingMessageIdsByAutoNackAfter_.erase(indexIt);
  }

  return absl::OkStatus();
}

void DeterministicQueue::_indexReady(const Message& message) {
  if (message.deadlineUnixMicros.has_value()) {
    readyMessageIdsByDeadline_[*message.deadlineUnixMicros].insert(
        message.messageId);
  }
}

void DeterministicQueue::_unindexReady(const Message& message) {
  if (!message.deadlineUnixMicros.has_value()) {
    return;
  }
  const auto indexIt =
      readyMessageIdsByDeadline_.find(*message.deadlineUnixMicros);
  if (indexIt == readyMessageIdsByDeadline_.end()) {
    return;
  }
  indexIt->second.erase(message.messageId);
  if (indexIt->second.empty()) {
    readyMessageIdsByDeadline_.erase(indexIt);
  }
}

bool DeterministicQueue::_isInTombstones(const absl::string_view messageId) const {
  const absl::StatusOr<PackedUuid> packedMessageId =
      PackedUuid::parse(messageId);
  return packedMessageId.ok() &&
      (currentEpochTombstones_.contains(*packedMessageId) ||
       previousEpochTombstones_.contains(*packedMessageId));
}

absl::Status DeterministicQueue::_recordAckTombstone(
    const absl::string_view messageId) {
  const absl::StatusOr<PackedUuid> packedMessageId =
      PackedUuid::parse(messageId);
  if (!packedMessageId.ok()) {
    return packedMessageId.status();
  }
  const auto [_, inserted] =
      currentEpochTombstones_.insert(*packedMessageId);
  if (inserted) {
    ++currentEpochTombstoneCount_;
  }

  if (currentEpochTombstoneCount_ < tombstoneEpochCapacity_) {
    return absl::OkStatus();
  }

  previousEpochTombstones_.clear();
  previousEpochTombstones_.swap(currentEpochTombstones_);
  currentEpochTombstones_.clear();
  currentEpochTombstoneCount_ = 0;
  return absl::OkStatus();
}

bool DeterministicQueue::_deadlinePassed(
    const Message& message,
    const int64_t currentTimeUnixMicros) {
  return message.deadlineUnixMicros.has_value() &&
      *message.deadlineUnixMicros <= currentTimeUnixMicros;
}

// The caller has already removed `messageId` from the ready order or from the
// pending set and auto-nack index. This removes it from the catalog, counts it
// by reason, and records a tombstone so a replayed enqueue of the same id is
// rejected as a duplicate.
absl::Status DeterministicQueue::_dropMessage(
    const std::string& messageId,
    const int64_t currentTimeUnixMicros,
    const DropReason reason,
    std::vector<std::string>* const droppedMessageIds) {
  const auto messageIt = messagesById_.find(messageId);
  if (messageIt == messagesById_.end()) {
    return absl::InternalError(
        absl::StrFormat("dropped message missing from catalog: %s", messageId));
  }
  const bool deadlinePassed = reason == DropReason::kDeadlinePassed;
  ABSL_VLOG(1) << "queue=" << label_ << " dropped message reason="
               << (deadlinePassed ? "deadline_passed" : "attempt_cap")
               << " message_id=" << messageId
               << " trace_id=" << messageIt->second.traceId.value_or("-")
               << " deadline_unix_micros="
               << messageIt->second.deadlineUnixMicros.value_or(0)
               << " attempt_count=" << messageIt->second.attemptCount
               << " now=" << currentTimeUnixMicros;
  messagesById_.erase(messageIt);
  if (deadlinePassed) {
    ++expiredDropCount_;
  } else {
    ++attemptCapDropCount_;
  }
  if (droppedMessageIds != nullptr) {
    droppedMessageIds->push_back(messageId);
  }
  return _recordAckTombstone(messageId);
}

absl::Status DeterministicQueue::_validateInvariants(
    const std::deque<std::string>& readyOrder,
    const std::map<std::string, Message>& messagesById,
    const std::map<std::string, PendingMessageState>& pendingByMessageId,
    const std::map<int64_t, std::set<std::string>>& autoNackIndex,
    const absl::btree_set<PackedUuid>& currentEpochTombstones,
    const absl::btree_set<PackedUuid>& previousEpochTombstones,
    const uint32_t currentEpochTombstoneCount,
    const int64_t pendingAckMaxDurationMillis) const {
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }

  std::set<std::string> readySet;
  for (const std::string& messageId : readyOrder) {
    if (!messagesById.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "ready order references unknown message_id=%s",
              messageId));
    }
    const auto [_, inserted] = readySet.insert(messageId);
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "ready order contains duplicate message_id=%s",
              messageId));
    }
  }

  for (const auto& [messageId, pending] : pendingByMessageId) {
    if (!messagesById.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "pending contains unknown message_id=%s",
              messageId));
    }
    const absl::Status connectionIdStatus =
        validateUuidField("connection_id", pending.connectionId);
    if (!connectionIdStatus.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "pending contains invalid connection_id for message_id=%s: %s",
              messageId,
              connectionIdStatus.message()));
    }
    if (pending.autoNackAfterUnixMicros < 0) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "pending contains negative auto_nack_after for message_id=%s",
              messageId));
    }
    if (readySet.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "message_id appears in both ready and pending sets: %s",
              messageId));
    }
  }

  size_t autoNackIndexEntryCount = 0;
  std::set<std::string> indexedPendingMessageIds;
  for (const auto& [autoNackAfterUnixMicros, messageIds] : autoNackIndex) {
    if (autoNackAfterUnixMicros < 0) {
      return absl::InvalidArgumentError("auto-nack index contains negative deadline");
    }
    for (const std::string& messageId : messageIds) {
      const auto pendingIt = pendingByMessageId.find(messageId);
      if (pendingIt == pendingByMessageId.end()) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "auto-nack index references non-pending message_id=%s",
                messageId));
      }
      if (pendingIt->second.autoNackAfterUnixMicros != autoNackAfterUnixMicros) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "auto-nack index deadline mismatch for message_id=%s",
                messageId));
      }
      const auto [_, inserted] = indexedPendingMessageIds.insert(messageId);
      if (!inserted) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "auto-nack index contains duplicate message_id=%s",
                messageId));
      }
      ++autoNackIndexEntryCount;
    }
  }

  if (autoNackIndexEntryCount != pendingByMessageId.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "auto-nack index size mismatch: index_count=%d pending_count=%d",
            autoNackIndexEntryCount,
            pendingByMessageId.size()));
  }

  for (const auto& [messageId, _] : pendingByMessageId) {
    if (!indexedPendingMessageIds.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "pending message missing from auto-nack index: %s",
              messageId));
    }
  }

  absl::btree_set<PackedUuid> liveMessageIds;
  for (const auto& [messageId, message] : messagesById) {
    static_cast<void>(message);
    const absl::StatusOr<PackedUuid> packedMessageId =
        PackedUuid::parse(messageId);
    if (!packedMessageId.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "live state contains invalid message_id=%s: %s",
              messageId,
              packedMessageId.status().message()));
    }
    liveMessageIds.insert(*packedMessageId);
  }

  for (const PackedUuid& messageId : currentEpochTombstones) {
    if (liveMessageIds.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "live message_id appears in current tombstones: %s",
              messageId.toString()));
    }
  }

  for (const PackedUuid& messageId : previousEpochTombstones) {
    if (currentEpochTombstones.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "message_id appears in both tombstone epochs: %s",
              messageId.toString()));
    }
    if (liveMessageIds.contains(messageId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "live message_id appears in previous tombstones: %s",
              messageId.toString()));
    }
  }

  if (currentEpochTombstoneCount != currentEpochTombstones.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "current epoch tombstone count mismatch: count=%u size=%u",
            currentEpochTombstoneCount,
            static_cast<uint32_t>(currentEpochTombstones.size())));
  }

  if (currentEpochTombstoneCount > tombstoneEpochCapacity_) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "current epoch tombstone count exceeds capacity: count=%u capacity=%u",
            currentEpochTombstoneCount,
            tombstoneEpochCapacity_));
  }

  for (const auto& [messageId, _] : messagesById) {
    if (readySet.contains(messageId)) {
      continue;
    }
    if (pendingByMessageId.contains(messageId)) {
      continue;
    }
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "message_id exists in catalog but not in ready or pending: %s",
            messageId));
  }

  return absl::OkStatus();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
