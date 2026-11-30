#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_queue.h"

#include <cstdint>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "third_party/folly/AsyncTestHelpers.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kMicrosPerMilli = 1000;
constexpr int64_t kNowUnixMicros = 1000000;

absl::StatusOr<std::string> serializeDeterministic(
    const google::protobuf::Message& message) {
  const size_t size = message.ByteSizeLong();
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream outputStream(bytes.data(), size);
  google::protobuf::io::CodedOutputStream codedStream(&outputStream);
  codedStream.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&codedStream)) {
    return absl::InternalError("failed to serialize proto");
  }
  if (codedStream.HadError()) {
    return absl::InternalError("coded stream reported error");
  }
  return bytes;
}

DeterministicQueue::Message buildMessage(
    const std::string& messageId,
    const std::string& payload) {
  return DeterministicQueue::Message{
      .messageId = messageId,
      .payload = payload,
      .deadlineUnixMicros = std::nullopt,
      .traceId = std::nullopt,
  };
}

DeterministicQueue::Message buildMessageWithDeadline(
    const std::string& messageId,
    const std::string& payload,
    const int64_t deadlineUnixMicros) {
  DeterministicQueue::Message message = buildMessage(messageId, payload);
  message.deadlineUnixMicros = deadlineUnixMicros;
  return message;
}

std::string buildBinaryPayload() {
  return std::string("\x00\x01\x02\x03payload\x00\xff", 13);
}

class ScopedTombstoneCapacity final {
 public:
  explicit ScopedTombstoneCapacity(const int32_t capacity)
      : oldCapacity_(FLAGS_braft_opnet_state_machine_message_id_tombstore_capacity) {
    FLAGS_braft_opnet_state_machine_message_id_tombstore_capacity = capacity;
  }

  ~ScopedTombstoneCapacity() {
    FLAGS_braft_opnet_state_machine_message_id_tombstore_capacity = oldCapacity_;
  }

 private:
  int32_t oldCapacity_ = 0;
};

TEST(DeterministicQueueTest, test_enqueueDequeueAckRemovesMessage) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());

  const absl::StatusOr<DeterministicQueue::Message> first =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, "40000000-0000-4000-8000-000000000001");

  EXPECT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());

  const absl::StatusOr<DeterministicQueue::Message> second =
      queue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0, nullptr);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->messageId, "40000000-0000-4000-8000-000000000002");
}

TEST(DeterministicQueueTest, test_nackMovesMessageToFront) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());

  const absl::StatusOr<DeterministicQueue::Message> first =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, "40000000-0000-4000-8000-000000000001");

  EXPECT_TRUE(queue.nack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());

  const absl::StatusOr<DeterministicQueue::Message> redelivery =
      queue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0, nullptr);
  ASSERT_TRUE(redelivery.ok()) << redelivery.status();
  EXPECT_EQ(redelivery->messageId, "40000000-0000-4000-8000-000000000001");
}

TEST(DeterministicQueueTest, test_enqueueRejectsDuplicateMessageId) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());

  const absl::Status status = queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000002"));
  EXPECT_EQ(status.code(), absl::StatusCode::kAlreadyExists);
}

TEST(DeterministicQueueTest, test_enqueueRejectsAckedMessageIdWithinTombstoneWindow) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());
  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());

  const absl::Status status = queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000002"));
  EXPECT_EQ(status.code(), absl::StatusCode::kAlreadyExists);
}

TEST(DeterministicQueueTest, test_defaultTombstoneEpochCapacityIsExpanded) {
  EXPECT_EQ(
      FLAGS_braft_opnet_state_machine_message_id_tombstore_capacity,
      8192);
}

TEST(DeterministicQueueTest, test_tombstoneEpochRotationDropsOldPreviousEpoch) {
  ScopedTombstoneCapacity scopedCapacity(2);
  DeterministicQueue queue(kPendingAckMaxDurationMillis);

  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());
  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 1, 0, nullptr).ok());
  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000002").ok());

  // m1 is in previous epoch after first rotation, so retry is still blocked.
  EXPECT_EQ(
      queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "new-p1")).code(),
      absl::StatusCode::kAlreadyExists);

  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000003", "50000000-0000-4000-8000-000000000003")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 2, 0, nullptr).ok());
  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000003").ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000004", "50000000-0000-4000-8000-000000000004")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 3, 0, nullptr).ok());
  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000004").ok());

  // Second rotation dropped prior previous epoch; m1 is allowed again.
  EXPECT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "new-p1")).ok());
}

TEST(DeterministicQueueTest, test_ackRejectsWrongConnectionId) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());

  const absl::Status status = queue.ack("50000000-0000-4000-8000-000000000102", "40000000-0000-4000-8000-000000000001");
  EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicQueueTest, test_dequeueReturnsNotFoundWhenQueueIsEmpty) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);

  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  ASSERT_FALSE(dequeued.ok());
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound);
}

TEST(DeterministicQueueTest, test_statsAndEmptyTrackStateTransitions) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  EXPECT_TRUE(queue.empty());
  DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.readyCount, 0);
  EXPECT_EQ(stats.pendingCount, 0);
  EXPECT_EQ(stats.totalTrackedCount, 0);

  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  EXPECT_FALSE(queue.empty());
  stats = queue.stats();
  EXPECT_EQ(stats.readyCount, 2);
  EXPECT_EQ(stats.pendingCount, 0);
  EXPECT_EQ(stats.totalTrackedCount, 2);

  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());
  stats = queue.stats();
  EXPECT_EQ(stats.readyCount, 1);
  EXPECT_EQ(stats.pendingCount, 1);
  EXPECT_EQ(stats.totalTrackedCount, 2);

  ASSERT_TRUE(queue.ack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());
  stats = queue.stats();
  EXPECT_EQ(stats.readyCount, 1);
  EXPECT_EQ(stats.pendingCount, 0);
  EXPECT_EQ(stats.totalTrackedCount, 1);
}

TEST(DeterministicQueueTest, test_nackAllRequeuesConnectionPendingInDeterministicOrder) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000003", "50000000-0000-4000-8000-000000000003")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000004", "50000000-0000-4000-8000-000000000004")).ok());

  // c1 owns m1 and m3, c2 owns m2.
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());  // m1
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0, nullptr).ok());  // m2
  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 2, 0, nullptr).ok());  // m3

  ASSERT_TRUE(queue.nackAll("50000000-0000-4000-8000-000000000101").ok());

  const absl::StatusOr<DeterministicQueue::Message> first =
      queue.dequeue("50000000-0000-4000-8000-000000000109", kNowUnixMicros + 3, 0, nullptr);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, "40000000-0000-4000-8000-000000000001");

  const absl::StatusOr<DeterministicQueue::Message> second =
      queue.dequeue("50000000-0000-4000-8000-000000000109", kNowUnixMicros + 4, 0, nullptr);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->messageId, "40000000-0000-4000-8000-000000000003");

  const absl::StatusOr<DeterministicQueue::Message> third =
      queue.dequeue("50000000-0000-4000-8000-000000000109", kNowUnixMicros + 5, 0, nullptr);
  ASSERT_TRUE(third.ok()) << third.status();
  EXPECT_EQ(third->messageId, "40000000-0000-4000-8000-000000000004");

  // m2 remains pending for c2, so queue has no ready items now.
  const absl::StatusOr<DeterministicQueue::Message> emptyRead =
      queue.dequeue("50000000-0000-4000-8000-000000000109", kNowUnixMicros + 6, 0, nullptr);
  ASSERT_FALSE(emptyRead.ok());
  EXPECT_EQ(emptyRead.status().code(), absl::StatusCode::kNotFound);
}

TEST(DeterministicQueueTest, test_nackExpiredRequeuesOnlyExpiredMessages) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());

  ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());  // expires at +1000ms
  ASSERT_TRUE(
      queue.dequeue(
          "50000000-0000-4000-8000-000000000102",
          kNowUnixMicros + (200 * kMicrosPerMilli), 0, nullptr)
          .ok());  // expires later

  const absl::StatusOr<uint64_t> earlyNacked =
      queue.nackExpired(kNowUnixMicros + (900 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(earlyNacked.ok()) << earlyNacked.status();
  EXPECT_EQ(*earlyNacked, 0);

  const absl::StatusOr<uint64_t> firstSweepNacked =
      queue.nackExpired(kNowUnixMicros + (1000 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(firstSweepNacked.ok()) << firstSweepNacked.status();
  EXPECT_EQ(*firstSweepNacked, 1);

  const absl::StatusOr<DeterministicQueue::Message> firstReady =
      queue.dequeue(
          "50000000-0000-4000-8000-000000000103",
          kNowUnixMicros + (1001 * kMicrosPerMilli), 0, nullptr);
  ASSERT_TRUE(firstReady.ok()) << firstReady.status();
  EXPECT_EQ(firstReady->messageId, "40000000-0000-4000-8000-000000000001");
}

CO_TEST(DeterministicQueueTest, SnapshotRoundTripPreservesPendingAndReadyState) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  CO_ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  CO_ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  CO_ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000003", "50000000-0000-4000-8000-000000000003")).ok());

  const absl::StatusOr<DeterministicQueue::Message> first =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  CO_ASSERT_TRUE(first.ok());
  CO_ASSERT_TRUE(queue.nack("50000000-0000-4000-8000-000000000101", "40000000-0000-4000-8000-000000000001").ok());
  const absl::StatusOr<DeterministicQueue::Message> second =
      queue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0, nullptr);
  CO_ASSERT_TRUE(second.ok());

  const QueueSnapshotState snapshot = co_await queue.co_buildSnapshotState();

  DeterministicQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicQueue::Message> restoredFirst =
      restored.dequeue("50000000-0000-4000-8000-000000000103", kNowUnixMicros + 2, 0, nullptr);
  CO_ASSERT_TRUE(restoredFirst.ok()) << restoredFirst.status();
  CO_ASSERT_EQ(restoredFirst->messageId, "40000000-0000-4000-8000-000000000002");

  const absl::StatusOr<DeterministicQueue::Message> restoredSecond =
      restored.dequeue("50000000-0000-4000-8000-000000000104", kNowUnixMicros + 3, 0, nullptr);
  CO_ASSERT_TRUE(restoredSecond.ok()) << restoredSecond.status();
  CO_ASSERT_EQ(restoredSecond->messageId, "40000000-0000-4000-8000-000000000003");

  CO_ASSERT_TRUE(restored.nack("50000000-0000-4000-8000-000000000102", "40000000-0000-4000-8000-000000000001").ok());

  const absl::StatusOr<DeterministicQueue::Message> restoredThird =
      restored.dequeue("50000000-0000-4000-8000-000000000105", kNowUnixMicros + 4, 0, nullptr);
  CO_ASSERT_TRUE(restoredThird.ok()) << restoredThird.status();
  CO_ASSERT_EQ(restoredThird->messageId, "40000000-0000-4000-8000-000000000001");
}

CO_TEST(DeterministicQueueTest, SnapshotDeterministicSerializationIsStable) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  CO_ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "payload-1")).ok());
  CO_ASSERT_TRUE(queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000002", "payload-2")).ok());
  CO_ASSERT_TRUE(queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());

  const QueueSnapshotState first = co_await queue.co_buildSnapshotState();
  const QueueSnapshotState second = co_await queue.co_buildSnapshotState();

  const absl::StatusOr<std::string> firstBytes = serializeDeterministic(first);
  CO_ASSERT_TRUE(firstBytes.ok()) << firstBytes.status();
  const absl::StatusOr<std::string> secondBytes = serializeDeterministic(second);
  CO_ASSERT_TRUE(secondBytes.ok()) << secondBytes.status();

  CO_ASSERT_EQ(*firstBytes, *secondBytes);
}

CO_TEST(DeterministicQueueTest, SnapshotRoundTripPreservesBinaryPayloadBytes) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string binaryPayload = buildBinaryPayload();
  CO_ASSERT_TRUE(
      queue.enqueue(
               buildMessage("40000000-0000-4000-8000-000000000001", binaryPayload))
          .ok());

  const QueueSnapshotState snapshot = co_await queue.co_buildSnapshotState();

  DeterministicQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      restored.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 1, 0, nullptr);
  CO_ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  CO_ASSERT_EQ(dequeued->payload, binaryPayload);
}

CO_TEST(DeterministicQueueTest, RestoreRejectsOrphanCatalogMessage) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  QueueMessage* message = snapshot.add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_payload("payload");

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status status = co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(DeterministicQueueTest, RestoreRejectsPendingReadyOverlap) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.add_ready_order_message_ids("40000000-0000-4000-8000-000000000001");

  QueueMessage* message = snapshot.add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_payload("payload");

  QueueSnapshotPendingEntry* pending =
      snapshot.add_pending_sorted_by_message_id();
  pending->set_message_id("40000000-0000-4000-8000-000000000001");
  pending->set_connection_id("50000000-0000-4000-8000-0000000001aa");
  pending->set_auto_nack_after_unix_micros(kNowUnixMicros + 1);

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status status = co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(DeterministicQueueTest, RestoreAcceptsEmptyPreviousEpochTombstones) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.add_current_epoch_tombstones_sorted_message_id("40000000-0000-4000-8000-000000000001");
  snapshot.set_current_epoch_tombstone_count(1);

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status restoreStatus = co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::Status enqueueStatus =
      queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "payload"));
  CO_ASSERT_EQ(enqueueStatus.code(), absl::StatusCode::kAlreadyExists);
}

CO_TEST(
    DeterministicQueueTest,
    RestoreRejectsCaseEquivalentTombstonesInOneEpoch) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.add_current_epoch_tombstones_sorted_message_id(
      "40000000-0000-4000-8000-00000000000a");
  snapshot.add_current_epoch_tombstones_sorted_message_id(
      "40000000-0000-4000-8000-00000000000A");
  snapshot.set_current_epoch_tombstone_count(2);

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status restoreStatus =
      co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicQueueTest,
    RestoreRejectsCaseEquivalentLiveMessageAndTombstone) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.add_ready_order_message_ids(
      "40000000-0000-4000-8000-00000000000a");
  QueueMessage* message = snapshot.add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-00000000000a");
  message->set_payload("payload");
  snapshot.add_current_epoch_tombstones_sorted_message_id(
      "40000000-0000-4000-8000-00000000000A");
  snapshot.set_current_epoch_tombstone_count(1);

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status restoreStatus =
      co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicQueueTest,
    RestoreAcceptsAndCanonicalizesUppercaseTombstone) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.add_current_epoch_tombstones_sorted_message_id(
      "40000000-0000-4000-8000-00000000000A");
  snapshot.set_current_epoch_tombstone_count(1);

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status restoreStatus =
      co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const QueueSnapshotState canonical = co_await queue.co_buildSnapshotState();
  CO_ASSERT_EQ(canonical.current_epoch_tombstones_sorted_message_id_size(), 1);
  CO_ASSERT_EQ(
      canonical.current_epoch_tombstones_sorted_message_id(0),
      "40000000-0000-4000-8000-00000000000a");
}

TEST(DeterministicQueueTest, test_dequeueDropsExpiredMessageAndReturnsNextLive) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis, "j:q");
  const std::string expiredId = "40000000-0000-4000-8000-000000000001";
  const std::string noDeadlineId = "40000000-0000-4000-8000-000000000002";
  const std::string futureId = "40000000-0000-4000-8000-000000000003";
  ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(expiredId, "a", kNowUnixMicros - 1))
          .ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(noDeadlineId, "b")).ok());
  ASSERT_TRUE(
      queue
          .enqueue(buildMessageWithDeadline(
              futureId, "c", kNowUnixMicros + (1000 * kMicrosPerMilli)))
          .ok());

  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->messageId, noDeadlineId);

  const DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.expiredDropCount, 1);
  EXPECT_EQ(stats.totalTrackedCount, 2);
  EXPECT_EQ(stats.readyCount, 1);
  EXPECT_EQ(stats.pendingCount, 1);

  const absl::Status replay = queue.enqueue(buildMessage(expiredId, "a"));
  EXPECT_EQ(replay.code(), absl::StatusCode::kAlreadyExists) << replay;
}

TEST(DeterministicQueueTest, test_dequeueReturnsNotFoundWhenEveryReadyMessageIsExpired) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(
      queue
          .enqueue(buildMessageWithDeadline(
              "40000000-0000-4000-8000-000000000001", "a", kNowUnixMicros - 1))
          .ok());
  ASSERT_TRUE(
      queue
          .enqueue(buildMessageWithDeadline(
              "40000000-0000-4000-8000-000000000002", "b", kNowUnixMicros))
          .ok());

  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound);

  const DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.expiredDropCount, 2);
  EXPECT_EQ(stats.totalTrackedCount, 0);
  EXPECT_TRUE(queue.empty());
}

TEST(DeterministicQueueTest, test_nackExpiredDropsPendingMessagePastDeadline) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string deadlineId = "40000000-0000-4000-8000-000000000001";
  const std::string noDeadlineId = "40000000-0000-4000-8000-000000000002";
  ASSERT_TRUE(
      queue
          .enqueue(buildMessageWithDeadline(
              deadlineId, "a", kNowUnixMicros + (500 * kMicrosPerMilli)))
          .ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(noDeadlineId, "b")).ok());
  ASSERT_TRUE(
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr).ok());
  ASSERT_TRUE(
      queue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros, 0, nullptr).ok());

  const absl::StatusOr<uint64_t> requeued = queue.nackExpired(
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(requeued.ok()) << requeued.status();
  EXPECT_EQ(*requeued, 1);

  const DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.expiredDropCount, 1);
  EXPECT_EQ(stats.totalTrackedCount, 1);
  EXPECT_EQ(stats.pendingCount, 0);
  EXPECT_EQ(stats.readyCount, 1);

  const absl::StatusOr<DeterministicQueue::Message> redelivered = queue.dequeue(
      "50000000-0000-4000-8000-000000000103",
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli), 0, nullptr);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->messageId, noDeadlineId);
}

TEST(DeterministicQueueTest, test_enqueueRejectsNegativeDeadline) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status status = queue.enqueue(buildMessageWithDeadline(
      "40000000-0000-4000-8000-000000000001", "a", -1));
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_TRUE(queue.empty());

  const absl::Status zeroStatus = queue.enqueue(buildMessageWithDeadline(
      "40000000-0000-4000-8000-000000000002", "b", 0));
  EXPECT_TRUE(zeroStatus.ok()) << zeroStatus;
}

CO_TEST(DeterministicQueueTest, SnapshotRoundTripPreservesDeadlineAndDropCount) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string droppedId = "40000000-0000-4000-8000-000000000001";
  const std::string deadlineId = "40000000-0000-4000-8000-000000000002";
  const int64_t deadlineUnixMicros = kNowUnixMicros + (500 * kMicrosPerMilli);
  CO_ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(droppedId, "a", kNowUnixMicros))
          .ok());
  CO_ASSERT_TRUE(
      queue
          .enqueue(buildMessageWithDeadline(deadlineId, "b", deadlineUnixMicros))
          .ok());
  // Drops the first message, hands out the second, then puts it back.
  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0, nullptr);
  CO_ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  CO_ASSERT_EQ(dequeued->messageId, deadlineId);
  CO_ASSERT_TRUE(
      queue.nack("50000000-0000-4000-8000-000000000101", deadlineId).ok());
  CO_ASSERT_EQ(queue.stats().expiredDropCount, 1);

  const QueueSnapshotState snapshot = co_await queue.co_buildSnapshotState();
  CO_ASSERT_EQ(snapshot.messages_sorted_by_id_size(), 1);
  CO_ASSERT_EQ(
      snapshot.messages_sorted_by_id(0).deadline_unix_micros(),
      deadlineUnixMicros);

  DeterministicQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;
  CO_ASSERT_EQ(restored.stats().expiredDropCount, 1);

  const QueueSnapshotState restoredSnapshot =
      co_await restored.co_buildSnapshotState();
  const absl::StatusOr<std::string> originalBytes =
      serializeDeterministic(snapshot);
  CO_ASSERT_TRUE(originalBytes.ok()) << originalBytes.status();
  const absl::StatusOr<std::string> restoredBytes =
      serializeDeterministic(restoredSnapshot);
  CO_ASSERT_TRUE(restoredBytes.ok()) << restoredBytes.status();
  CO_ASSERT_EQ(*originalBytes, *restoredBytes);

  const absl::StatusOr<DeterministicQueue::Message> afterDeadline =
      restored.dequeue(
          "50000000-0000-4000-8000-000000000102", deadlineUnixMicros, 0, nullptr);
  CO_ASSERT_EQ(afterDeadline.status().code(), absl::StatusCode::kNotFound);
  CO_ASSERT_EQ(restored.stats().expiredDropCount, 2);
}

CO_TEST(DeterministicQueueTest, RestoreRejectsNegativeDeadline) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  QueueMessage* message = snapshot.add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_deadline_unix_micros(-1);
  snapshot.add_ready_order_message_ids("40000000-0000-4000-8000-000000000001");

  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const absl::Status restoreStatus =
      co_await queue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

TEST(DeterministicQueueTest, test_dequeueDropsMessageAfterMaxDeliveryAttempts) {
  const int32_t maxDeliveryAttempts = 2;
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());

  for (uint32_t attempt = 1; attempt <= 2; ++attempt) {
    const absl::StatusOr<DeterministicQueue::Message> dequeued =
        queue.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr);
    ASSERT_TRUE(dequeued.ok()) << dequeued.status();
    EXPECT_EQ(dequeued->attemptCount, attempt);
    ASSERT_TRUE(queue.nack(connectionId, messageId).ok());
  }

  const absl::StatusOr<DeterministicQueue::Message> third =
      queue.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr);
  EXPECT_EQ(third.status().code(), absl::StatusCode::kNotFound) << third.status();

  const DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.attemptCapDropCount, 1);
  EXPECT_EQ(stats.expiredDropCount, 0);
  EXPECT_EQ(stats.totalTrackedCount, 0);
  EXPECT_TRUE(queue.empty());

  const absl::Status replay = queue.enqueue(buildMessage(messageId, "a"));
  EXPECT_EQ(replay.code(), absl::StatusCode::kAlreadyExists) << replay;
}

TEST(DeterministicQueueTest, test_dequeueWithNoCapNeverDropsForAttempts) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());

  for (int cycle = 0; cycle < 5; ++cycle) {
    ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr).ok());
    ASSERT_TRUE(queue.nack(connectionId, messageId).ok());
  }

  const absl::StatusOr<DeterministicQueue::Message> sixth =
      queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr);
  ASSERT_TRUE(sixth.ok()) << sixth.status();
  EXPECT_EQ(sixth->messageId, messageId);
  EXPECT_EQ(sixth->attemptCount, 6);
  EXPECT_EQ(queue.stats().attemptCapDropCount, 0);
}

TEST(DeterministicQueueTest, test_dequeueRejectsNegativeMaxDeliveryAttempts) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(
      queue.enqueue(buildMessage("40000000-0000-4000-8000-000000000001", "a"))
          .ok());
  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, -1, nullptr);
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(queue.stats().readyCount, 1);
}

TEST(DeterministicQueueTest, test_enqueueResetsCallerAttemptCount) {
  const int32_t maxDeliveryAttempts = 2;
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  DeterministicQueue::Message message =
      buildMessage("40000000-0000-4000-8000-000000000001", "a");
  message.attemptCount = 7;
  ASSERT_TRUE(queue.enqueue(message).ok());

  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, maxDeliveryAttempts, nullptr);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->attemptCount, 1);
}

TEST(DeterministicQueueTest, test_nackExpiredDoesNotCountAnAttempt) {
  const int32_t maxDeliveryAttempts = 2;
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());
  const absl::StatusOr<DeterministicQueue::Message> first =
      queue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, maxDeliveryAttempts, nullptr);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->attemptCount, 1);

  const int64_t afterAckWindow =
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli);
  const absl::StatusOr<uint64_t> requeued = queue.nackExpired(afterAckWindow, nullptr);
  ASSERT_TRUE(requeued.ok()) << requeued.status();
  ASSERT_EQ(*requeued, 1);

  const absl::StatusOr<DeterministicQueue::Message> second = queue.dequeue(
      "50000000-0000-4000-8000-000000000102", afterAckWindow, maxDeliveryAttempts, nullptr);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->messageId, messageId);
  EXPECT_EQ(second->attemptCount, 2);
  EXPECT_EQ(queue.stats().attemptCapDropCount, 0);
}

CO_TEST(
    DeterministicQueueTest,
    SnapshotRoundTripPreservesAttemptCountAndCapDropCount) {
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  const std::string cappedId = "40000000-0000-4000-8000-000000000001";
  const std::string retriedId = "40000000-0000-4000-8000-000000000002";
  QueueSnapshotState snapshot;
  {
    const int32_t maxDeliveryAttempts = 2;
    DeterministicQueue queue(kPendingAckMaxDurationMillis);
    CO_ASSERT_TRUE(queue.enqueue(buildMessage(cappedId, "a")).ok());
    for (int cycle = 0; cycle < 2; ++cycle) {
      CO_ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr).ok());
      CO_ASSERT_TRUE(queue.nack(connectionId, cappedId).ok());
    }
    CO_ASSERT_EQ(
        queue.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr).status().code(),
        absl::StatusCode::kNotFound);
    CO_ASSERT_EQ(queue.stats().attemptCapDropCount, 1);

    CO_ASSERT_TRUE(queue.enqueue(buildMessage(retriedId, "b")).ok());
    for (int cycle = 0; cycle < 2; ++cycle) {
      CO_ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr).ok());
      CO_ASSERT_TRUE(queue.nack(connectionId, retriedId).ok());
    }
    snapshot = co_await queue.co_buildSnapshotState();
  }
  CO_ASSERT_EQ(snapshot.messages_sorted_by_id_size(), 1);
  CO_ASSERT_EQ(snapshot.messages_sorted_by_id(0).attempt_count(), 2);
  CO_ASSERT_EQ(snapshot.attempt_cap_drop_count(), 1);

  {
    const int32_t maxDeliveryAttempts = 3;
    DeterministicQueue restored;
    const absl::Status restoreStatus =
        co_await restored.co_restoreSnapshotState(snapshot);
    CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;
    CO_ASSERT_EQ(restored.stats().attemptCapDropCount, 1);
    CO_ASSERT_EQ(restored.stats().expiredDropCount, 0);
    CO_ASSERT_EQ(restored.stats().readyCount, 1);

    const absl::StatusOr<DeterministicQueue::Message> third =
        restored.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr);
    CO_ASSERT_TRUE(third.ok()) << third.status();
    CO_ASSERT_EQ(third->messageId, retriedId);
    CO_ASSERT_EQ(third->attemptCount, 3);
  }

  {
    const int32_t maxDeliveryAttempts = 2;
    DeterministicQueue restored;
    const absl::Status restoreStatus =
        co_await restored.co_restoreSnapshotState(snapshot);
    CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

    const absl::StatusOr<DeterministicQueue::Message> third =
        restored.dequeue(connectionId, kNowUnixMicros, maxDeliveryAttempts, nullptr);
    CO_ASSERT_EQ(third.status().code(), absl::StatusCode::kNotFound);
    CO_ASSERT_EQ(restored.stats().attemptCapDropCount, 2);
  }
}

TEST(DeterministicQueueTest, test_extendAckMovesAutoNackDeadline) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());
  const absl::StatusOr<DeterministicQueue::Message> dequeued =
      queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->attemptCount, 1);

  const absl::Status extendStatus = queue.extendAck(
      connectionId, messageId, kNowUnixMicros + (800 * kMicrosPerMilli));
  ASSERT_TRUE(extendStatus.ok()) << extendStatus;

  const absl::StatusOr<uint64_t> atOldDeadline =
      queue.nackExpired(kNowUnixMicros + (1000 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(atOldDeadline.ok()) << atOldDeadline.status();
  EXPECT_EQ(*atOldDeadline, 0);

  const absl::StatusOr<uint64_t> atNewDeadline =
      queue.nackExpired(kNowUnixMicros + (1800 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(atNewDeadline.ok()) << atNewDeadline.status();
  EXPECT_EQ(*atNewDeadline, 1);

  // The extend did not count as a delivery attempt.
  const absl::StatusOr<DeterministicQueue::Message> redelivered = queue.dequeue(
      connectionId, kNowUnixMicros + (1800 * kMicrosPerMilli), 0, nullptr);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->attemptCount, 2);
}

TEST(DeterministicQueueTest, test_extendAckRejectsNotPendingAndWrongConnection) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  const std::string otherConnectionId = "50000000-0000-4000-8000-000000000102";
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());

  EXPECT_EQ(
      queue.extendAck(connectionId, messageId, kNowUnixMicros).code(),
      absl::StatusCode::kNotFound);

  ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr).ok());
  EXPECT_EQ(
      queue.extendAck(otherConnectionId, messageId, kNowUnixMicros).code(),
      absl::StatusCode::kFailedPrecondition);

  ASSERT_TRUE(queue.ack(connectionId, messageId).ok());
  EXPECT_EQ(
      queue.extendAck(connectionId, messageId, kNowUnixMicros).code(),
      absl::StatusCode::kNotFound);
}

TEST(DeterministicQueueTest, test_extendAckNeverShortensDeadline) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  const std::string messageId = "40000000-0000-4000-8000-000000000001";
  ASSERT_TRUE(queue.enqueue(buildMessage(messageId, "a")).ok());
  ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr).ok());

  const absl::Status extendStatus = queue.extendAck(
      connectionId, messageId, kNowUnixMicros - (500 * kMicrosPerMilli));
  ASSERT_TRUE(extendStatus.ok()) << extendStatus;

  const absl::StatusOr<uint64_t> beforeDeadline =
      queue.nackExpired(kNowUnixMicros + (999 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(beforeDeadline.ok()) << beforeDeadline.status();
  EXPECT_EQ(*beforeDeadline, 0);

  const absl::StatusOr<uint64_t> atDeadline =
      queue.nackExpired(kNowUnixMicros + (1000 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(atDeadline.ok()) << atDeadline.status();
  EXPECT_EQ(*atDeadline, 1);
}


TEST(DeterministicQueueTest, test_graceLeasesGivesEveryPendingMessageALeaseFromTheLeaderStart) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  const std::string connectionId = "50000000-0000-4000-8000-000000000101";
  const std::string staleId = "40000000-0000-4000-8000-000000000001";
  const std::string freshId = "40000000-0000-4000-8000-000000000002";
  const std::string readyId = "40000000-0000-4000-8000-000000000003";
  ASSERT_TRUE(queue.enqueue(buildMessage(staleId, "a")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(freshId, "b")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(readyId, "c")).ok());
  // Leases end at 1.0 s and 3.0 s; the third message stays ready.
  ASSERT_TRUE(queue.dequeue(connectionId, kNowUnixMicros, 0, nullptr).ok());
  ASSERT_TRUE(queue
                  .dequeue(
                      connectionId,
                      kNowUnixMicros + (2000 * kMicrosPerMilli),
                      0,
                      nullptr)
                  .ok());

  // A leader starting at 1.5 s, after the first lease ended unswept: that
  // lease moves to 2.5 s; the later one (3.0 s) is kept.
  const absl::StatusOr<uint64_t> graced =
      queue.graceLeases(kNowUnixMicros + (1500 * kMicrosPerMilli));
  ASSERT_TRUE(graced.ok()) << graced.status();
  EXPECT_EQ(*graced, 1U);

  // The graced delivery keeps its owner: another connection can neither
  // renew nor ack it, its holder can (a renewal to the graced time itself,
  // which leaves it unchanged).
  const std::string otherConnectionId = "50000000-0000-4000-8000-000000000102";
  EXPECT_EQ(
      queue
          .extendAck(
              otherConnectionId, staleId, kNowUnixMicros + (1500 * kMicrosPerMilli))
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_FALSE(queue.ack(otherConnectionId, staleId).ok());
  ASSERT_TRUE(queue
                  .extendAck(
                      connectionId,
                      staleId,
                      kNowUnixMicros + (1500 * kMicrosPerMilli))
                  .ok());

  const absl::StatusOr<uint64_t> beforeGrace =
      queue.nackExpired(kNowUnixMicros + (2499 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(beforeGrace.ok()) << beforeGrace.status();
  EXPECT_EQ(*beforeGrace, 0U);
  const absl::StatusOr<uint64_t> atGrace =
      queue.nackExpired(kNowUnixMicros + (2500 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(atGrace.ok()) << atGrace.status();
  EXPECT_EQ(*atGrace, 1U);
  const absl::StatusOr<uint64_t> atKept =
      queue.nackExpired(kNowUnixMicros + (3000 * kMicrosPerMilli), nullptr);
  ASSERT_TRUE(atKept.ok()) << atKept.status();
  EXPECT_EQ(*atKept, 1U);

  // A grace does not change the attempt count. Each requeue goes to the
  // front: the kept delivery (requeued last) comes back first, then the
  // graced one, each on its second attempt.
  const absl::StatusOr<DeterministicQueue::Message> keptAgain = queue.dequeue(
      connectionId, kNowUnixMicros + (3000 * kMicrosPerMilli), 0, nullptr);
  ASSERT_TRUE(keptAgain.ok()) << keptAgain.status();
  EXPECT_EQ(keptAgain->messageId, freshId);
  EXPECT_EQ(keptAgain->attemptCount, 2U);
  const absl::StatusOr<DeterministicQueue::Message> gracedAgain = queue.dequeue(
      connectionId, kNowUnixMicros + (3000 * kMicrosPerMilli), 0, nullptr);
  ASSERT_TRUE(gracedAgain.ok()) << gracedAgain.status();
  EXPECT_EQ(gracedAgain->messageId, staleId);
  EXPECT_EQ(gracedAgain->attemptCount, 2U);
}

TEST(DeterministicQueueTest, test_droppedMessageIdsListsEveryDropInDropOrder) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  constexpr char kCapped[] = "40000000-0000-4000-8000-000000000a01";
  constexpr char kExpiredFirst[] = "40000000-0000-4000-8000-000000000a02";
  constexpr char kExpiredSecond[] = "40000000-0000-4000-8000-000000000a03";
  constexpr char kLive[] = "40000000-0000-4000-8000-000000000a04";
  constexpr char kPendingExpired[] = "40000000-0000-4000-8000-000000000a05";
  constexpr char kConnection[] = "50000000-0000-4000-8000-000000000a01";
  const int64_t deadline = kNowUnixMicros + 10;

  // kCapped reaches the cap of one delivery and is nacked back to the front.
  ASSERT_TRUE(queue.enqueue(buildMessage(kCapped, "cap")).ok());
  ASSERT_TRUE(queue.dequeue(kConnection, kNowUnixMicros, 1, nullptr).ok());
  ASSERT_TRUE(queue.nack(kConnection, kCapped).ok());
  ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kExpiredFirst, "e1", deadline)).ok());
  ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kExpiredSecond, "e2", deadline)).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(kLive, "live")).ok());

  std::vector<std::string> droppedMessageIds;
  const absl::StatusOr<DeterministicQueue::Message> live =
      queue.dequeue(kConnection, deadline, 1, &droppedMessageIds);
  ASSERT_TRUE(live.ok()) << live.status();
  EXPECT_EQ(live->messageId, kLive);
  EXPECT_EQ(
      droppedMessageIds,
      (std::vector<std::string>{kCapped, kExpiredFirst, kExpiredSecond}));

  // A pending message past its deadline is dropped by nackExpired.
  ASSERT_TRUE(queue.enqueue(buildMessageWithDeadline(
                                kPendingExpired, "p", deadline + 20))
                  .ok());
  ASSERT_TRUE(queue.dequeue(kConnection, deadline, 0, nullptr).ok());
  std::vector<std::string> nackDropped;
  const absl::StatusOr<uint64_t> nacked = queue.nackExpired(
      deadline + (kPendingAckMaxDurationMillis * kMicrosPerMilli), &nackDropped);
  ASSERT_TRUE(nacked.ok()) << nacked.status();
  EXPECT_EQ(*nacked, 1);
  EXPECT_EQ(nackDropped, (std::vector<std::string>{kPendingExpired}));
}

TEST(DeterministicQueueTest, test_droppedMessageIdsReportedWhenDequeueFindsNothingLive) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  constexpr char kExpired[] = "40000000-0000-4000-8000-000000000b01";
  ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kExpired, "e", kNowUnixMicros)).ok());
  std::vector<std::string> droppedMessageIds;
  const absl::StatusOr<DeterministicQueue::Message> dequeued = queue.dequeue(
      "50000000-0000-4000-8000-000000000b01", kNowUnixMicros, 0, &droppedMessageIds);
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound);
  EXPECT_EQ(droppedMessageIds, (std::vector<std::string>{kExpired}));
}

TEST(DeterministicQueueTest, test_dropWithNullDroppedMessageIdsStillDropsAndCounts) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis);
  ASSERT_TRUE(queue
                  .enqueue(buildMessageWithDeadline(
                      "40000000-0000-4000-8000-000000000c01", "e", kNowUnixMicros))
                  .ok());
  const absl::StatusOr<DeterministicQueue::Message> dequeued = queue.dequeue(
      "50000000-0000-4000-8000-000000000c01", kNowUnixMicros, 0, nullptr);
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound);
  EXPECT_EQ(queue.stats().expiredDropCount, 1);
  EXPECT_TRUE(queue.empty());
}

// Multi-queue design §7 item 7, Promise state design §6: the sweep drops
// only ready messages at or past their deadline, in (deadline, id) order,
// within its limit, through the ordinary drop path.
TEST(DeterministicQueueTest, test_dropExpiredReadyDropsReadyMessagesInDeadlineOrderWithinTheLimit) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis, "sweep");
  constexpr char kLate[] = "40000000-0000-4000-8000-000000000d01";
  constexpr char kEarlyB[] = "40000000-0000-4000-8000-000000000d02";
  constexpr char kEarlyA[] = "40000000-0000-4000-8000-000000000d03";
  constexpr char kNoDeadline[] = "40000000-0000-4000-8000-000000000d04";
  constexpr char kFuture[] = "40000000-0000-4000-8000-000000000d05";
  constexpr char kPending[] = "40000000-0000-4000-8000-000000000d06";
  constexpr char kConnection[] = "50000000-0000-4000-8000-000000000d01";
  const int64_t early = kNowUnixMicros + 10;
  const int64_t late = kNowUnixMicros + 20;

  // A pending message past its deadline is left to its ack window.
  ASSERT_TRUE(queue.enqueue(buildMessageWithDeadline(kPending, "p", early)).ok());
  ASSERT_TRUE(queue.dequeue(kConnection, kNowUnixMicros, 0, nullptr).ok());
  ASSERT_TRUE(queue.enqueue(buildMessageWithDeadline(kLate, "l", late)).ok());
  ASSERT_TRUE(queue.enqueue(buildMessageWithDeadline(kEarlyB, "b", early)).ok());
  ASSERT_TRUE(queue.enqueue(buildMessage(kNoDeadline, "n")).ok());
  ASSERT_TRUE(queue.enqueue(buildMessageWithDeadline(kEarlyA, "a", early)).ok());
  ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kFuture, "f", late + 1000)).ok());

  // Nothing is due before the earliest deadline.
  std::vector<std::string> dropped;
  absl::StatusOr<uint64_t> count = queue.dropExpiredReady(early - 1, 0, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(*count, 0u);
  EXPECT_TRUE(dropped.empty());

  // A limit of two takes the two earliest, ids breaking the deadline tie.
  count = queue.dropExpiredReady(late, 2, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(*count, 2u);
  EXPECT_EQ(dropped, (std::vector<std::string>{kEarlyB, kEarlyA}));
  // No limit takes the rest that is due; the deadline itself is due.
  count = queue.dropExpiredReady(late, 0, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(*count, 1u);
  EXPECT_EQ(dropped, (std::vector<std::string>{kEarlyB, kEarlyA, kLate}));

  const DeterministicQueue::QueueStats stats = queue.stats();
  EXPECT_EQ(stats.expiredDropCount, 3u);
  EXPECT_EQ(stats.readyCount, 2u);
  EXPECT_EQ(stats.pendingCount, 1u);
  // The ready order keeps the survivors in order, and the dropped ids are
  // tombstoned like any drop.
  const absl::StatusOr<DeterministicQueue::Message> next =
      queue.dequeue(kConnection, late, 0, nullptr);
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_EQ(next->messageId, kNoDeadline);
  EXPECT_EQ(
      queue.enqueue(buildMessageWithDeadline(kEarlyA, "a", early)).code(),
      absl::StatusCode::kAlreadyExists);
  EXPECT_TRUE(queue.contains(kPending));
}

// The index follows every way a message leaves or re-enters the ready order:
// a dequeue takes it out, a nack, nackAll, or expired nack puts it back.
TEST(DeterministicQueueTest, test_dropExpiredReadyFollowsDequeueAndEveryRequeue) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis, "sweep");
  constexpr char kNacked[] = "40000000-0000-4000-8000-000000000e01";
  constexpr char kNackedAll[] = "40000000-0000-4000-8000-000000000e02";
  constexpr char kAckExpired[] = "40000000-0000-4000-8000-000000000e03";
  constexpr char kConnection[] = "50000000-0000-4000-8000-000000000e01";
  const int64_t deadline = kNowUnixMicros + 5000000;
  for (const char* messageId : {kNacked, kNackedAll, kAckExpired}) {
    ASSERT_TRUE(
        queue.enqueue(buildMessageWithDeadline(messageId, "m", deadline)).ok());
    ASSERT_TRUE(queue.dequeue(kConnection, kNowUnixMicros, 0, nullptr).ok());
  }
  // All three are pending: the sweep finds none.
  std::vector<std::string> dropped;
  absl::StatusOr<uint64_t> count = queue.dropExpiredReady(deadline, 0, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(*count, 0u);

  ASSERT_TRUE(queue.nack(kConnection, kNacked).ok());
  count = queue.dropExpiredReady(deadline, 0, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(dropped, (std::vector<std::string>{kNacked}));

  ASSERT_TRUE(queue.nackAll(kConnection).ok());
  count = queue.dropExpiredReady(deadline, 0, &dropped);
  ASSERT_TRUE(count.ok()) << count.status();
  EXPECT_EQ(dropped, (std::vector<std::string>{kNacked, kNackedAll, kAckExpired}));
  EXPECT_TRUE(queue.empty());
}

CO_TEST(DeterministicQueueTest, test_dropExpiredReadyIndexIsRebuiltOnRestore) {
  DeterministicQueue queue(kPendingAckMaxDurationMillis, "sweep");
  constexpr char kExpired[] = "40000000-0000-4000-8000-000000000f01";
  constexpr char kPending[] = "40000000-0000-4000-8000-000000000f02";
  constexpr char kConnection[] = "50000000-0000-4000-8000-000000000f01";
  const int64_t deadline = kNowUnixMicros + 10;
  CO_ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kPending, "p", deadline)).ok());
  CO_ASSERT_TRUE(queue.dequeue(kConnection, kNowUnixMicros, 0, nullptr).ok());
  CO_ASSERT_TRUE(
      queue.enqueue(buildMessageWithDeadline(kExpired, "e", deadline)).ok());

  DeterministicQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(co_await queue.co_buildSnapshotState());
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  // Both replicas sweep the same message and reach the same bytes.
  for (DeterministicQueue* replica : {&queue, &restored}) {
    std::vector<std::string> dropped;
    const absl::StatusOr<uint64_t> count =
        replica->dropExpiredReady(deadline, 0, &dropped);
    CO_ASSERT_TRUE(count.ok()) << count.status();
    EXPECT_EQ(dropped, (std::vector<std::string>{kExpired}));
  }
  const absl::StatusOr<std::string> sourceBytes =
      serializeDeterministic(co_await queue.co_buildSnapshotState());
  const absl::StatusOr<std::string> restoredBytes =
      serializeDeterministic(co_await restored.co_buildSnapshotState());
  CO_ASSERT_TRUE(sourceBytes.ok());
  CO_ASSERT_TRUE(restoredBytes.ok());
  EXPECT_EQ(*sourceBytes, *restoredBytes);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
