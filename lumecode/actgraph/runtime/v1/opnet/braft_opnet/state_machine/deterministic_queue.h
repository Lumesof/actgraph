#pragma once

#include <cstdint>
#include <deque>
#include <functional>
#include <map>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "absl/container/btree_set.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * Deterministic single-queue core used by the future OpNet replicated FSM.
 *
 * Thread safety:
 * - This class is not thread-safe.
 * - Callers must serialize all public calls.
 * - Coroutine methods must be awaited sequentially (no overlapping execution).
 *
 * Lifecycle:
 * - Long-lived queue state holder.
 * - Snapshot APIs export/import typed queue state only.
 */
class DeterministicQueue final {
 public:
  // label names the queue in log lines; the multi-queue passes its formatted
  // queue key.
  explicit DeterministicQueue(
      int64_t pendingAckMaxDurationMillis = 0, std::string label = "");

  struct QueueStats {
    uint64_t readyCount = 0;
    uint64_t pendingCount = 0;
    uint64_t totalTrackedCount = 0;
    // Messages dropped because their deadline passed.
    uint64_t expiredDropCount = 0;
    // Messages dropped because they reached the delivery attempt cap.
    uint64_t attemptCapDropCount = 0;
  };

  struct Message {
    std::string messageId;
    std::string payload;
    // Unix time in microseconds. A message whose deadline is at or before the
    // current time is dropped instead of delivered. Unset means no deadline.
    std::optional<int64_t> deadlineUnixMicros;
    std::optional<std::string> traceId;
    // Deliveries attempted so far. The queue owns this value; enqueue resets
    // it to 0.
    uint32_t attemptCount = 0;
  };

  struct PendingMessageState {
    std::string connectionId;
    int64_t autoNackAfterUnixMicros = 0;
  };

  absl::Status enqueue(const Message& message);
  /**
   * Returns OkStatus when `enqueue(message)` would succeed, without mutating
   * queue state. Lets callers preflight a multi-message operation so an
   * expected duplicate cannot leave the operation half applied.
   */
  absl::Status canEnqueue(const Message& message) const;
  /**
   * Hands the front ready message to `connectionId` and marks it pending.
   * Ready messages whose deadline is at or before `currentTimeUnixMicros` are
   * dropped first, as if acked, and counted in `expiredDropCount`. Each
   * dequeue adds one to the message's `attemptCount`; a message whose count
   * would exceed `maxDeliveryAttempts` is dropped the same way and counted in
   * `attemptCapDropCount`. The cap comes from the replicated command so every
   * replica applies the same value; 0 means no cap and a negative value is
   * InvalidArgument. Returns NotFound when no live message remains.
   *
   * When `droppedMessageIds` is not null, the id of every message dropped
   * during the call is appended to it in drop order. Drops happen and are
   * reported even when the call then returns NotFound.
   */
  absl::StatusOr<Message> dequeue(
      absl::string_view connectionId,
      int64_t currentTimeUnixMicros,
      int32_t maxDeliveryAttempts,
      std::vector<std::string>* droppedMessageIds);
  absl::Status ack(absl::string_view connectionId, absl::string_view messageId);
  absl::Status nack(absl::string_view connectionId, absl::string_view messageId);
  /**
   * Moves the auto-nack time of a pending message to one ack window after
   * `currentTimeUnixMicros`, so a handler that is still running is not
   * redelivered. A new time at or before the current one leaves the message
   * unchanged. Returns NotFound when the message is not pending and
   * FailedPrecondition when another connection owns it. The attempt count
   * does not change.
   */
  absl::Status extendAck(
      absl::string_view connectionId,
      absl::string_view messageId,
      int64_t currentTimeUnixMicros);
  absl::Status nackAll(absl::string_view connectionId);
  /**
   * Moves the auto-nack time of every pending message to at least one ack
   * window after `leaderStartUnixMicros` (substrate design §7.1, "Leases across
   * a leader change"). A later auto-nack time is kept. Changes neither the
   * owner nor the attempt count. Returns the number of messages moved.
   */
  absl::StatusOr<uint64_t> graceLeases(int64_t leaderStartUnixMicros);
  /**
   * Returns to the front of the ready order every pending message whose
   * auto-nack time is at or before `currentTimeUnixMicros`. A message whose
   * own deadline has also passed is dropped instead, as if acked, and counted
   * in `expiredDropCount`. Returns the number of messages requeued; dropped
   * messages are not included. When `droppedMessageIds` is not null, the id
   * of every dropped message is appended to it in drop order.
   */
  absl::StatusOr<uint64_t> nackExpired(
      int64_t currentTimeUnixMicros,
      std::vector<std::string>* droppedMessageIds);
  /**
   * Drops every ready message whose deadline is at or before
   * `currentTimeUnixMicros`, in (deadline, message id) order, at most
   * `maxDrops` of them; 0 means no limit. Pending messages are left to their
   * ack window. Each drop goes through the ordinary drop path, as if acked,
   * and is counted in `expiredDropCount`; when `droppedMessageIds` is not
   * null, each dropped id is appended to it in drop order. Finding the
   * expired messages costs O(expired) through the ready-deadline index
   * (multi-queue design §7 item 7). Returns the number dropped.
   */
  absl::StatusOr<uint64_t> dropExpiredReady(
      int64_t currentTimeUnixMicros,
      uint64_t maxDrops,
      std::vector<std::string>* droppedMessageIds);
  bool empty() const;
  /** Returns true when the message is ready or waiting for its ack. */
  bool contains(absl::string_view messageId) const;
  /**
   * Calls `visit` once per tracked message, ready or pending, in message id
   * order, with the connection a pending message is handed out to (nullopt
   * for a ready one). Changes nothing.
   */
  void forEachMessage(
      const std::function<void(
          const std::string& messageId,
          const std::optional<std::string>& pendingConnectionId)>& visit) const;
  /**
   * Returns the connection a pending message is handed out to, or nullopt
   * when the message is not pending. Changes nothing.
   */
  std::optional<std::string> pendingConnectionId(
      absl::string_view messageId) const;
  QueueStats stats() const;
  int64_t pendingAckMaxDurationMillis() const;
  /**
   * The earliest auto-nack time of any pending message, or nullopt when no
   * message is pending. `nackExpired` changes nothing before this time, so
   * the multi-queue's queue expiry index keys each queue by it (multi-queue
   * design §5). Changes nothing.
   */
  std::optional<int64_t> earliestAutoNackAfterUnixMicros() const;
  /**
   * The earliest deadline of any ready message, or nullopt when no ready
   * message has one: the first key of the ready-deadline index (multi-queue
   * design §7 item 7). `dropExpiredReady` drops nothing before this time, so
   * the multi-queue's Promise ready owner set keys each task and call queue
   * by it (Promise state design §4). Changes nothing.
   */
  std::optional<int64_t> earliestReadyDeadlineUnixMicros() const;

  folly::coro::Task<QueueSnapshotState> co_buildSnapshotState() const;
  folly::coro::Task<absl::Status> co_restoreSnapshotState(
      const QueueSnapshotState& snapshotState);
  folly::coro::Task<absl::Status> co_deleteQueueState();

 private:
  enum class DropReason { kDeadlinePassed, kAttemptCap };

  absl::Status _validateMessage(const Message& message) const;
  absl::Status _validateConnectionId(absl::string_view connectionId) const;
  absl::Status _validateCurrentTimeUnixMicros(int64_t currentTimeUnixMicros) const;
  absl::Status _validateConnectionAndMessageIds(
      absl::string_view connectionId,
      absl::string_view messageId) const;
  absl::StatusOr<int64_t> _computeAutoNackAfterUnixMicros(
      int64_t currentTimeUnixMicros) const;
  absl::Status _eraseFromAutoNackIndex(
      absl::string_view messageId,
      int64_t autoNackAfterUnixMicros);
  /** Adds a message that just became ready to the ready-deadline index. */
  void _indexReady(const Message& message);
  /** Removes a message that just left the ready order from that index. */
  void _unindexReady(const Message& message);
  bool _isInTombstones(absl::string_view messageId) const;
  absl::Status _recordAckTombstone(absl::string_view messageId);
  static bool _deadlinePassed(
      const Message& message,
      int64_t currentTimeUnixMicros);
  absl::Status _dropMessage(
      const std::string& messageId,
      int64_t currentTimeUnixMicros,
      DropReason reason,
      std::vector<std::string>* droppedMessageIds);
  absl::Status _validateInvariants(
      const std::deque<std::string>& readyOrder,
      const std::map<std::string, Message>& messagesById,
      const std::map<std::string, PendingMessageState>& pendingByMessageId,
      const std::map<int64_t, std::set<std::string>>& autoNackIndex,
      const absl::btree_set<PackedUuid>& currentEpochTombstones,
      const absl::btree_set<PackedUuid>& previousEpochTombstones,
      uint32_t currentEpochTombstoneCount,
      int64_t pendingAckMaxDurationMillis)
      const;

  std::deque<std::string> readyOrder_;
  std::map<std::string, Message> messagesById_;
  std::map<std::string, PendingMessageState> pendingByMessageId_;
  std::map<int64_t, std::set<std::string>> pendingMessageIdsByAutoNackAfter_;
  // Derived from the ready order: every ready message with a deadline, by
  // deadline (multi-queue design §7 item 7). Never serialized; rebuilt on
  // restore.
  std::map<int64_t, std::set<std::string>> readyMessageIdsByDeadline_;
  absl::btree_set<PackedUuid> currentEpochTombstones_;
  absl::btree_set<PackedUuid> previousEpochTombstones_;
  uint32_t currentEpochTombstoneCount_ = 0;
  uint32_t tombstoneEpochCapacity_ = 1024;
  int64_t pendingAckMaxDurationMillis_ = 0;
  uint64_t expiredDropCount_ = 0;
  uint64_t attemptCapDropCount_ = 0;
  std::string label_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
