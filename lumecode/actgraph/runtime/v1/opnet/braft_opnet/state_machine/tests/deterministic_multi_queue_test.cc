#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <set>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_capability_id.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "third_party/folly/AsyncTestHelpers.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kTestConnectionIdKey =
    "0123456789abcdef0123456789abcdef";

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

TEST(DeterministicMultiQueueTest, test_queueLifecycleAndStats) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000041", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000042", "10000000-0000-4000-8000-000000000001").ok());

  const absl::StatusOr<bool> empty = multiQueue.isQueueEmpty("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(empty.ok()) << empty.status();
  EXPECT_TRUE(*empty);

  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000011",
                    "30000000-0000-4000-8000-000000000041",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000021",
                    "30000000-0000-4000-8000-000000000042",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000011", buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000011", buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());

  absl::StatusOr<DeterministicMultiQueue::QueueStats> stats =
      multiQueue.getQueueStats("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->readyCount, 2);
  EXPECT_EQ(stats->pendingCount, 0);
  EXPECT_EQ(stats->totalTrackedCount, 2);

  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000021", kNowUnixMicros, 0);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, "40000000-0000-4000-8000-000000000001");

  stats = multiQueue.getQueueStats("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->readyCount, 1);
  EXPECT_EQ(stats->pendingCount, 1);
  EXPECT_EQ(stats->totalTrackedCount, 2);

  ASSERT_TRUE(multiQueue.ack("50000000-0000-4000-8000-000000000021", "40000000-0000-4000-8000-000000000001").ok());
  stats = multiQueue.getQueueStats("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->readyCount, 1);
  EXPECT_EQ(stats->pendingCount, 0);
  EXPECT_EQ(stats->totalTrackedCount, 1);

  ASSERT_TRUE(multiQueue.deleteQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.deleteQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001").ok());
  const absl::StatusOr<bool> emptyAfterDelete =
      multiQueue.isQueueEmpty("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001");
  ASSERT_FALSE(emptyAfterDelete.ok());
  EXPECT_EQ(emptyAfterDelete.status().code(), absl::StatusCode::kNotFound);
  EXPECT_TRUE(
      folly::coro::blockingWait(
          multiQueue.co_deleteNodeId("30000000-0000-4000-8000-000000000041", false))
          .ok());
  EXPECT_TRUE(
      folly::coro::blockingWait(
          multiQueue.co_deleteNodeId("30000000-0000-4000-8000-000000000042", false))
          .ok());

  const absl::Status deleteJobStatus =
      folly::coro::blockingWait(multiQueue.co_deleteJobId("10000000-0000-4000-8000-000000000001", false));
  EXPECT_TRUE(deleteJobStatus.ok()) << deleteJobStatus;
}

TEST(DeterministicMultiQueueTest, test_createConnectionIsIdempotentOrConflict) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000002", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());

  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000001",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000001",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());

  const absl::Status queueConflict = multiQueue.createConnection(
      "50000000-0000-4000-8000-000000000101",
      "30000000-0000-4000-8000-000000000001",
      "10000000-0000-4000-8000-000000000001",
      "20000000-0000-4000-8000-000000000002",
      DeterministicMultiQueue::ConnectionType::kProducer);
  EXPECT_EQ(queueConflict.code(), absl::StatusCode::kFailedPrecondition);

  const absl::Status typeConflict = multiQueue.createConnection(
      "50000000-0000-4000-8000-000000000101",
      "30000000-0000-4000-8000-000000000001",
      "10000000-0000-4000-8000-000000000001",
      "20000000-0000-4000-8000-000000000001",
      DeterministicMultiQueue::ConnectionType::kConsumer);
  EXPECT_EQ(typeConflict.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_typeAuthorizationEnforced) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000011",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000021",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  const absl::Status producerDequeue =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000001", kNowUnixMicros, 0).status();
  EXPECT_EQ(producerDequeue.code(), absl::StatusCode::kFailedPrecondition);

  const absl::Status consumerEnqueue =
      multiQueue.enqueue("50000000-0000-4000-8000-000000000101", buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001"));
  EXPECT_EQ(consumerEnqueue.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_deleteConnectionAutoNacksPending) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000011",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000021",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000102",
                    "30000000-0000-4000-8000-000000000022",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000003", "50000000-0000-4000-8000-000000000003")).ok());

  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());  // m1
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0).ok());  // m2
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 2, 0).ok());  // m3

  ASSERT_TRUE(multiQueue.deleteConnection("50000000-0000-4000-8000-000000000101").ok());

  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 3, 0);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, "40000000-0000-4000-8000-000000000001");

  const absl::StatusOr<DeterministicQueue::Message> second =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 4, 0);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->messageId, "40000000-0000-4000-8000-000000000003");
}

TEST(DeterministicMultiQueueTest, test_nackAllRequeuesPendingForConnection) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000011",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000021",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000102",
                    "30000000-0000-4000-8000-000000000022",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());  // m1
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0).ok());  // m2

  ASSERT_TRUE(multiQueue.nackAll("50000000-0000-4000-8000-000000000101").ok());

  const absl::StatusOr<DeterministicQueue::Message> redelivered =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 2, 0);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->messageId, "40000000-0000-4000-8000-000000000001");
}

TEST(DeterministicMultiQueueTest, test_deleteQueuePrunesBindings) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000011",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());

  ASSERT_TRUE(multiQueue.deleteQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001").ok());
  const absl::Status status =
      multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "payload"));
  EXPECT_EQ(status.code(), absl::StatusCode::kNotFound);
  EXPECT_TRUE(multiQueue.deleteConnection("50000000-0000-4000-8000-000000000001").ok());
}

TEST(DeterministicMultiQueueTest, test_createNodeIdIsIdempotentOrConflict) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000002", kTestConnectionIdKey).ok());

  EXPECT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());
  EXPECT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());

  const absl::Status conflict = multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000002");
  EXPECT_EQ(conflict.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_createConnectionRequiresNodeJobMatch) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000002", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000002", "10000000-0000-4000-8000-000000000002").ok());

  const absl::Status status = multiQueue.createConnection(
      "50000000-0000-4000-8000-000000000101",
      "30000000-0000-4000-8000-000000000002",
      "10000000-0000-4000-8000-000000000001",
      "20000000-0000-4000-8000-000000000001",
      DeterministicMultiQueue::ConnectionType::kProducer);
  EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_deleteNodeIdCascadeFalseRejectsOwnedConnections) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000101",
              "30000000-0000-4000-8000-000000000001",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());

  const absl::Status deleteStatus =
      folly::coro::blockingWait(multiQueue.co_deleteNodeId("30000000-0000-4000-8000-000000000001", false));
  EXPECT_EQ(deleteStatus.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_deleteNodeIdCascadeTrueRemovesOwnedConnections) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000031", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000032", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000033", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              "30000000-0000-4000-8000-000000000031",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000101",
              "30000000-0000-4000-8000-000000000032",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000102",
              "30000000-0000-4000-8000-000000000033",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002")).ok());
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());  // m1 owned by c1

  const absl::Status deleteStatus =
      folly::coro::blockingWait(multiQueue.co_deleteNodeId("30000000-0000-4000-8000-000000000032", true));
  EXPECT_TRUE(deleteStatus.ok()) << deleteStatus;

  EXPECT_EQ(
      multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 1, 0).status().code(),
      absl::StatusCode::kNotFound);

  const absl::StatusOr<DeterministicQueue::Message> redelivered =
      multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 2, 0);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->messageId, "40000000-0000-4000-8000-000000000001");
}

TEST(DeterministicMultiQueueTest, test_deleteJobIdCascadeFalseRejectsOwnedState) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000001",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());

  const absl::Status deleteJobStatus =
      folly::coro::blockingWait(multiQueue.co_deleteJobId("10000000-0000-4000-8000-000000000001", false));
  EXPECT_EQ(deleteJobStatus.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_deleteJobIdCascadeTrueRemovesOwnedState) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000002", kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000012", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000001").ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000001",
                    "30000000-0000-4000-8000-000000000011",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000101",
                    "30000000-0000-4000-8000-000000000021",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000001",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000002",
                    "30000000-0000-4000-8000-000000000012",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000002",
                    DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue.createConnection(
                    "50000000-0000-4000-8000-000000000102",
                    "30000000-0000-4000-8000-000000000022",
                    "10000000-0000-4000-8000-000000000001",
                    "20000000-0000-4000-8000-000000000002",
                    DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "q1-m1")).ok());
  ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000002", buildMessage("40000000-0000-4000-8000-000000000002", "q2-m2")).ok());
  ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());  // m1 pending

  const absl::Status deleteJobStatus =
      folly::coro::blockingWait(multiQueue.co_deleteJobId("10000000-0000-4000-8000-000000000001", true));
  EXPECT_TRUE(deleteJobStatus.ok()) << deleteJobStatus;

  EXPECT_EQ(
      multiQueue.isQueueEmpty("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001").status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000003", "payload")).code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 1, 0).status().code(),
      absl::StatusCode::kNotFound);
}

TEST(DeterministicMultiQueueTest, test_createQueueRejectsDurationMismatchOnIdempotentCall) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());

  const absl::Status mismatchedDurationStatus =
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis + 1);
  EXPECT_EQ(
      mismatchedDurationStatus.code(), absl::StatusCode::kFailedPrecondition);
}

TEST(DeterministicMultiQueueTest, test_scattererGathererModelConstructionValidation) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());

  const DeterministicMultiQueue::GathererKey gathererKey{
      .jobId = "10000000-0000-4000-8000-000000000001",
      .gathererId = "24000000-0000-4000-8000-000000000001",
  };
  ASSERT_TRUE(
      multiQueue
          .createGatherer(
              gathererKey,
              {"alpha", "beta"},
              2500,
              kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createGatherer(
              gathererKey,
              {"alpha", "beta"},
              2500,
              kPendingAckMaxDurationMillis)
          .ok());

  const absl::Status gathererConflict =
      multiQueue.createGatherer(
          gathererKey, {"alpha", "beta"}, 2501, kPendingAckMaxDurationMillis);
  EXPECT_EQ(gathererConflict.code(), absl::StatusCode::kFailedPrecondition);

  const DeterministicMultiQueue::ScattererKey scattererKey{
      .jobId = "10000000-0000-4000-8000-000000000001",
      .scattererId = "23000000-0000-4000-8000-000000000001",
  };
  const std::vector<DeterministicMultiQueue::ScatterSubportBinding> bindings{
      DeterministicMultiQueue::ScatterSubportBinding{
          .subportName = "alpha",
          .childLinkRef = "braft://group/25000000-0000-4000-8000-000000000001/alpha",
      },
      DeterministicMultiQueue::ScatterSubportBinding{
          .subportName = "beta",
          .childLinkRef = "braft://group/25000000-0000-4000-8000-000000000001/beta",
      },
  };
  ASSERT_TRUE(multiQueue.createScatterer(scattererKey, gathererKey, bindings, 1200).ok());
  ASSERT_TRUE(multiQueue.createScatterer(scattererKey, gathererKey, bindings, 1200).ok());

  const absl::Status scattererConflict = multiQueue.createScatterer(
      scattererKey,
      gathererKey,
      {
          DeterministicMultiQueue::ScatterSubportBinding{
              .subportName = "alpha",
              .childLinkRef = "braft://group/25000000-0000-4000-8000-000000000001/alpha",
          },
      },
      1200);
  EXPECT_EQ(scattererConflict.code(), absl::StatusCode::kInvalidArgument);

  const absl::StatusOr<DeterministicMultiQueue::GathererSubportRef>
      parsedSubportRef = DeterministicMultiQueue::parseGathererSubportRef(
          "braft://group/25000000-0000-4000-8000-000000000001/alpha");
  ASSERT_TRUE(parsedSubportRef.ok()) << parsedSubportRef.status();
  EXPECT_EQ(
      parsedSubportRef->gathererLinkRef,
      "braft://group/25000000-0000-4000-8000-000000000001");
  EXPECT_EQ(parsedSubportRef->subportName, "alpha");

  EXPECT_EQ(
      DeterministicMultiQueue::parseGathererSubportRef("missing-subport").status().code(),
      absl::StatusCode::kInvalidArgument);
}

TEST(DeterministicMultiQueueTest, test_gathererTicketPrimitiveConstruction) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());

  const DeterministicMultiQueue::GathererKey gathererKey{
      .jobId = "10000000-0000-4000-8000-000000000001",
      .gathererId = "24000000-0000-4000-8000-000000000001",
  };
  ASSERT_TRUE(
      multiQueue
          .createGatherer(
              gathererKey,
              {"left", "right"},
              2500,
              kPendingAckMaxDurationMillis)
          .ok());

  DeterministicQueue::Message masterContext = buildMessage(
      "40000000-0000-4000-8000-000000000100", "master");
  masterContext.traceId = "70000000-0000-4000-8000-000000000100";

  ASSERT_TRUE(
      multiQueue
          .createGathererParentTicket(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              {"left", "right"},
              masterContext,
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createGathererChildTicket(
              gathererKey,
              "71000000-0000-4000-8000-000000000001",
              "70000000-0000-4000-8000-000000000100",
              "left",
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createGathererChildTicket(
              gathererKey,
              "71000000-0000-4000-8000-000000000002",
              "70000000-0000-4000-8000-000000000100",
              "right",
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(gathererKey);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 1);
  EXPECT_EQ(stats->childTicketCount, 2);

  DeterministicQueue::Message leftMessage = buildMessage(
      "40000000-0000-4000-8000-000000000101", "left-payload");
  leftMessage.traceId = "71000000-0000-4000-8000-000000000001";
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              "left",
              leftMessage)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              "left",
              leftMessage)
          .ok());

  DeterministicQueue::Message conflictingLeftMessage = buildMessage(
      "40000000-0000-4000-8000-000000000102", "other");
  conflictingLeftMessage.traceId = "71000000-0000-4000-8000-000000000001";
  const absl::Status conflictingFillStatus =
      multiQueue.fillGathererParentSubportSlot(
          gathererKey,
          "70000000-0000-4000-8000-000000000100",
          "left",
          conflictingLeftMessage);
  EXPECT_EQ(
      conflictingFillStatus.code(), absl::StatusCode::kFailedPrecondition);
}

CO_TEST(DeterministicMultiQueueTest, CoNackExpiredRequeuesExpiredAcrossQueues) {
  DeterministicMultiQueue multiQueue;
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000002", kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  CO_ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000002", "20000000-0000-4000-8000-000000000002", kPendingAckMaxDurationMillis).ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000012", "10000000-0000-4000-8000-000000000002").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000002").ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              "30000000-0000-4000-8000-000000000011",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000101",
              "30000000-0000-4000-8000-000000000021",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              "30000000-0000-4000-8000-000000000012",
              "10000000-0000-4000-8000-000000000002",
              "20000000-0000-4000-8000-000000000002",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000102",
              "30000000-0000-4000-8000-000000000022",
              "10000000-0000-4000-8000-000000000002",
              "20000000-0000-4000-8000-000000000002",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  CO_ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "q1-m1")).ok());
  CO_ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000002", buildMessage("40000000-0000-4000-8000-000000000002", "q2-m2")).ok());
  CO_ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());
  CO_ASSERT_TRUE(
      multiQueue
          .dequeue(
              "50000000-0000-4000-8000-000000000102",
              kNowUnixMicros + (200 * kMicrosPerMilli), 0)
          .ok());

  const absl::StatusOr<uint64_t> noneExpired =
      co_await multiQueue.co_nackExpired(kNowUnixMicros + (900 * kMicrosPerMilli));
  CO_ASSERT_TRUE(noneExpired.ok()) << noneExpired.status();
  CO_ASSERT_EQ(*noneExpired, 0);

  const absl::StatusOr<uint64_t> oneExpired =
      co_await multiQueue.co_nackExpired(kNowUnixMicros + (1000 * kMicrosPerMilli));
  CO_ASSERT_TRUE(oneExpired.ok()) << oneExpired.status();
  CO_ASSERT_EQ(*oneExpired, 1);

  const absl::StatusOr<DeterministicQueue::Message> firstRedelivery =
      multiQueue.dequeue(
          "50000000-0000-4000-8000-000000000101",
          kNowUnixMicros + (1001 * kMicrosPerMilli), 0);
  CO_ASSERT_TRUE(firstRedelivery.ok()) << firstRedelivery.status();
  CO_ASSERT_EQ(firstRedelivery->messageId, "40000000-0000-4000-8000-000000000001");
}

CO_TEST(DeterministicMultiQueueTest, SnapshotRoundTripPreservesState) {
  DeterministicMultiQueue multiQueue;
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000002", kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000001", "20000000-0000-4000-8000-000000000001", kPendingAckMaxDurationMillis).ok());
  CO_ASSERT_TRUE(
      multiQueue.createQueue("10000000-0000-4000-8000-000000000002", "20000000-0000-4000-8000-000000000002", kPendingAckMaxDurationMillis).ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000011", "10000000-0000-4000-8000-000000000001").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000021", "10000000-0000-4000-8000-000000000001").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000012", "10000000-0000-4000-8000-000000000002").ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000022", "10000000-0000-4000-8000-000000000002").ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              "30000000-0000-4000-8000-000000000011",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000101",
              "30000000-0000-4000-8000-000000000021",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              "30000000-0000-4000-8000-000000000012",
              "10000000-0000-4000-8000-000000000002",
              "20000000-0000-4000-8000-000000000002",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000102",
              "30000000-0000-4000-8000-000000000022",
              "10000000-0000-4000-8000-000000000002",
              "20000000-0000-4000-8000-000000000002",
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());

  CO_ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000001", "q1-m1")).ok());
  CO_ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000001", buildMessage("40000000-0000-4000-8000-000000000002", "q1-m2")).ok());
  CO_ASSERT_TRUE(multiQueue.enqueue("50000000-0000-4000-8000-000000000002", buildMessage("40000000-0000-4000-8000-000000000003", "q2-m3")).ok());
  CO_ASSERT_TRUE(multiQueue.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros, 0).ok());  // m1 pending

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  const absl::StatusOr<std::string> firstBytes = serializeDeterministic(snapshot);
  CO_ASSERT_TRUE(firstBytes.ok()) << firstBytes.status();
  const absl::StatusOr<std::string> secondBytes =
      serializeDeterministic(snapshot);
  CO_ASSERT_TRUE(secondBytes.ok()) << secondBytes.status();
  CO_ASSERT_EQ(*firstBytes, *secondBytes);

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicQueue::Message> q1Ready =
      restored.dequeue("50000000-0000-4000-8000-000000000101", kNowUnixMicros + 1, 0);
  CO_ASSERT_TRUE(q1Ready.ok()) << q1Ready.status();
  CO_ASSERT_EQ(q1Ready->messageId, "40000000-0000-4000-8000-000000000002");

  const absl::StatusOr<DeterministicQueue::Message> q2Ready =
      restored.dequeue("50000000-0000-4000-8000-000000000102", kNowUnixMicros + 2, 0);
  CO_ASSERT_TRUE(q2Ready.ok()) << q2Ready.status();
  CO_ASSERT_EQ(q2Ready->messageId, "40000000-0000-4000-8000-000000000003");
}

CO_TEST(DeterministicMultiQueueTest, SnapshotRoundTripPreservesReturnTokens) {
  DeterministicMultiQueue multiQueue;
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createQueue(
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              kPendingAckMaxDurationMillis,
              DeterministicMultiQueue::QueueKind::kDeterministic)
          .ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId("30000000-0000-4000-8000-000000000001", "10000000-0000-4000-8000-000000000001").ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              "30000000-0000-4000-8000-000000000001",
              "10000000-0000-4000-8000-000000000001",
              "20000000-0000-4000-8000-000000000001",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  const MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  CO_ASSERT_TRUE((co_await restored.co_restoreSnapshotState(snapshot)).ok());
}

CO_TEST(
    DeterministicMultiQueueTest,
    SnapshotRoundTripPreservesScattererGathererTicketState) {
  DeterministicMultiQueue multiQueue;
  CO_ASSERT_TRUE(multiQueue.createJobId("10000000-0000-4000-8000-000000000001", kTestConnectionIdKey).ok());

  const DeterministicMultiQueue::GathererKey gathererKey{
      .jobId = "10000000-0000-4000-8000-000000000001",
      .gathererId = "24000000-0000-4000-8000-000000000001",
  };
  const DeterministicMultiQueue::ScattererKey scattererKey{
      .jobId = "10000000-0000-4000-8000-000000000001",
      .scattererId = "23000000-0000-4000-8000-000000000001",
  };

  CO_ASSERT_TRUE(
      multiQueue
          .createGatherer(
              gathererKey,
              {"left", "right"},
              2500,
              kPendingAckMaxDurationMillis)
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createScatterer(
              scattererKey,
              gathererKey,
              {
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "left",
                      .childLinkRef = "braft://group/25000000-0000-4000-8000-000000000001/left",
                  },
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "right",
                      .childLinkRef = "braft://group/25000000-0000-4000-8000-000000000001/right",
                  },
              },
              1200)
          .ok());

  DeterministicQueue::Message masterContext = buildMessage(
      "40000000-0000-4000-8000-000000000100", "master");
  masterContext.traceId = "70000000-0000-4000-8000-000000000100";
  CO_ASSERT_TRUE(
      multiQueue
          .createGathererParentTicket(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              {"left", "right"},
              masterContext,
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createGathererChildTicket(
              gathererKey,
              "71000000-0000-4000-8000-000000000001",
              "70000000-0000-4000-8000-000000000100",
              "left",
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createGathererChildTicket(
              gathererKey,
              "71000000-0000-4000-8000-000000000002",
              "70000000-0000-4000-8000-000000000100",
              "right",
              kNowUnixMicros + (500 * kMicrosPerMilli))
          .ok());

  DeterministicQueue::Message leftMessage = buildMessage(
      "40000000-0000-4000-8000-000000000101", "left");
  leftMessage.traceId = "71000000-0000-4000-8000-000000000001";
  CO_ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              "left",
              leftMessage)
          .ok());

  const MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  CO_ASSERT_TRUE((co_await restored.co_restoreSnapshotState(snapshot)).ok());

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      restored.getGathererTicketStats(gathererKey);
  CO_ASSERT_TRUE(stats.ok()) << stats.status();
  CO_ASSERT_EQ(stats->parentTicketCount, 1);
  CO_ASSERT_EQ(stats->childTicketCount, 2);

  DeterministicQueue::Message rightMessage = buildMessage(
      "40000000-0000-4000-8000-000000000102", "right");
  rightMessage.traceId = "71000000-0000-4000-8000-000000000002";
  CO_ASSERT_TRUE(
      restored
          .fillGathererParentSubportSlot(
              gathererKey,
              "70000000-0000-4000-8000-000000000100",
              "right",
              rightMessage)
          .ok());
}

CO_TEST(DeterministicMultiQueueTest, RestoreRejectsDanglingBinding) {
  MultiQueueSnapshotState snapshot;
  snapshot.add_job_ids_sorted("10000000-0000-4000-8000-000000000001");
  MultiQueueJobKeyEntry* keyEntry = snapshot.add_job_keys_sorted_by_job_id();
  keyEntry->set_job_id("10000000-0000-4000-8000-000000000001");
  keyEntry->set_connection_id_key(std::string(kTestConnectionIdKey));
  MultiQueueNodeBinding* nodeEntry = snapshot.add_nodes_sorted_by_node_id();
  nodeEntry->set_node_id("30000000-0000-4000-8000-000000000001");
  nodeEntry->set_job_id("10000000-0000-4000-8000-000000000001");
  MultiQueueQueueEntry* queueEntry =
      snapshot.add_queues_sorted_by_job_id_and_queue_id();
  queueEntry->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  queueEntry->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  queueEntry->mutable_queue_snapshot_state()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  MultiQueueConnectionBinding* binding =
      snapshot.add_connections_sorted_by_connection_id();
  binding->set_connection_id("50000000-0000-4000-8000-000000000101");
  binding->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  binding->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000002");
  binding->set_connection_type(MultiQueueConnectionType::PRODUCER);
  binding->set_node_id("30000000-0000-4000-8000-000000000001");

  DeterministicMultiQueue multiQueue;
  const absl::Status restoreStatus =
      co_await multiQueue.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

// ---------------------------------------------------------------------------
// Scatter identity: parent tickets are keyed by the scatter master message ID.
// ---------------------------------------------------------------------------

constexpr const char* kScatterJobId = "10000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterNodeId = "30000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterGathererId = "26000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterScattererId = "27000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterLeftQueueId = "20000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterRightQueueId = "20000000-0000-4000-8000-0000000002a2";
constexpr const char* kScatterScattererConnectionId = "50000000-0000-4000-8000-0000000002a1";
constexpr const char* kScatterDeliveryConnectionId = "50000000-0000-4000-8000-0000000002a2";
constexpr const char* kScatterLeftReplyConnectionId =
    "50000000-0000-4000-8000-0000000002a7";
constexpr const char* kScatterRightReplyConnectionId =
    "50000000-0000-4000-8000-0000000002a8";

// One trace id shared by both scatters, mirroring an operator that inherits a
// single trace from its ingress delivery and then issues two async_scatter() calls.
constexpr const char* kSharedTraceId = "70000000-0000-4000-8000-0000000002aa";

DeterministicMultiQueue::GathererKey scatterGathererKey() {
  return DeterministicMultiQueue::GathererKey{
      .jobId = kScatterJobId,
      .gathererId = kScatterGathererId,
  };
}

DeterministicMultiQueue::ScattererKey scatterScattererKey() {
  return DeterministicMultiQueue::ScattererKey{
      .jobId = kScatterJobId,
      .scattererId = kScatterScattererId,
  };
}

/**
 * Builds a job with a two-subport gatherer, a scatterer whose children land in two
 * plain queues, a scatterer connection, and a consumer connection on the gatherer
 * delivery queue.
 */
void buildScatterGatherTopology(DeterministicMultiQueue* multiQueue) {
  ASSERT_TRUE(multiQueue->createJobId(kScatterJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue->createNodeId(kScatterNodeId, kScatterJobId).ok());
  ASSERT_TRUE(
      multiQueue
          ->createQueue(kScatterJobId, kScatterLeftQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createQueue(kScatterJobId, kScatterRightQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createGatherer(
              scatterGathererKey(),
              {"left", "right"},
              1200,
              kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createScatterer(
              scatterScattererKey(),
              scatterGathererKey(),
              {
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "left",
                      .childLinkRef = kScatterLeftQueueId,
                  },
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "right",
                      .childLinkRef = kScatterRightQueueId,
                  },
              },
              1200)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createScattererConnection(
              kScatterScattererConnectionId,
              kScatterNodeId,
              scatterScattererKey())
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createConnection(
              kScatterDeliveryConnectionId,
              kScatterNodeId,
              kScatterJobId,
              DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
                  scatterGathererKey()),
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createGathererSubportConnection(
              kScatterLeftReplyConnectionId,
              kScatterNodeId,
              std::string(kScatterJobId) + "/" + kScatterGathererId + "/left",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createGathererSubportConnection(
              kScatterRightReplyConnectionId,
              kScatterNodeId,
              std::string(kScatterJobId) + "/" + kScatterGathererId + "/right",
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
}

/**
 * Builds the master context for one scatter. The trace id is shared across scatters on
 * purpose; the message id is what distinguishes them.
 */
DeterministicQueue::Message buildMasterContext(const std::string& messageId) {
  DeterministicQueue::Message masterContext = buildMessage(messageId, "master");
  masterContext.traceId = kSharedTraceId;
  return masterContext;
}

/**
 * Builds the two child messages for one scatter. Child correlation tokens are
 * distinct per scatter, mirroring the sidecar deriving them from the master message
 * id rather than from the inherited trace.
 */
std::vector<DeterministicMultiQueue::ScatterSubportMessage> buildChildMessages(
    const std::string& leftMessageId,
    const std::string& leftToken,
    const std::string& rightMessageId,
    const std::string& rightToken) {
  DeterministicQueue::Message leftMessage = buildMessage(leftMessageId, "left");
  leftMessage.traceId = leftToken;
  DeterministicQueue::Message rightMessage = buildMessage(rightMessageId, "right");
  rightMessage.traceId = rightToken;
  return {
      DeterministicMultiQueue::ScatterSubportMessage{
          .subportName = "left",
          .message = leftMessage,
      },
      DeterministicMultiQueue::ScatterSubportMessage{
          .subportName = "right",
          .message = rightMessage,
      },
  };
}

TEST(DeterministicMultiQueueTest, test_scatterKeysParentTicketsByMasterMessageId) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  // Two scatters that share one trace id but carry distinct master message ids.
  // Keying parent tickets on the trace id would collapse these into a single
  // fanout; keying on the master message id keeps them independent.
  const absl::Status firstScatterStatus = multiQueue.scatter(
      kScatterScattererConnectionId,
      buildChildMessages(
          "41000000-0000-4000-8000-0000000002a1",
          "71000000-0000-4000-8000-0000000002a1",
          "41000000-0000-4000-8000-0000000002a2",
          "71000000-0000-4000-8000-0000000002a2"),
      buildMasterContext("40000000-0000-4000-8000-0000000002a1"),
      0,
      kNowUnixMicros);
  ASSERT_TRUE(firstScatterStatus.ok()) << firstScatterStatus;

  const absl::Status secondScatterStatus = multiQueue.scatter(
      kScatterScattererConnectionId,
      buildChildMessages(
          "41000000-0000-4000-8000-0000000002b1",
          "71000000-0000-4000-8000-0000000002b1",
          "41000000-0000-4000-8000-0000000002b2",
          "71000000-0000-4000-8000-0000000002b2"),
      buildMasterContext("40000000-0000-4000-8000-0000000002a2"),
      0,
      kNowUnixMicros);
  ASSERT_TRUE(secondScatterStatus.ok()) << secondScatterStatus;

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 2);
  EXPECT_EQ(stats->childTicketCount, 4);
}

TEST(DeterministicMultiQueueTest, test_gatherDeliveryPreservesApplicationTraceId) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  const std::string masterMessageId = "40000000-0000-4000-8000-0000000002a1";
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002a1",
                  "71000000-0000-4000-8000-0000000002a1",
                  "41000000-0000-4000-8000-0000000002a2",
                  "71000000-0000-4000-8000-0000000002a2"),
              buildMasterContext(masterMessageId),
              0,
              kNowUnixMicros)
          .ok());

  // Parent slots are addressed by the master message id, not the trace id.
  DeterministicQueue::Message leftReply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  leftReply.traceId = "71000000-0000-4000-8000-0000000002a1";
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), masterMessageId, "left", leftReply)
          .ok());
  DeterministicQueue::Message rightReply =
      buildMessage("42000000-0000-4000-8000-0000000002a2", "right-reply");
  rightReply.traceId = "71000000-0000-4000-8000-0000000002a2";
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), masterMessageId, "right", rightReply)
          .ok());

  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
      multiQueue.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();

  // The grouped delivery is identified by the master message id, while the
  // application trace id remains intact as observability metadata.
  EXPECT_EQ(delivery->masterMessageContext.messageId, masterMessageId);
  ASSERT_TRUE(delivery->masterMessageContext.traceId.has_value());
  EXPECT_EQ(*delivery->masterMessageContext.traceId, kSharedTraceId);
  EXPECT_EQ(delivery->subportMessages.size(), 2);
}

// Multi-queue design §6.3 item 4: a gatherer's delivery queue is removed only
// with its job; deleteQueue refuses it and changes nothing.
TEST(DeterministicMultiQueueTest, test_deleteQueueRefusesAGathererDeliveryQueue) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  const std::string deliveryQueueId =
      DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(scatterGathererKey());
  const absl::StatusOr<MultiQueueSnapshotState> before =
      folly::coro::blockingWait(multiQueue.co_buildSnapshotState());
  ASSERT_TRUE(before.ok()) << before.status();
  const absl::StatusOr<std::string> beforeBytes = serializeDeterministic(*before);
  ASSERT_TRUE(beforeBytes.ok()) << beforeBytes.status();

  const absl::Status refused = multiQueue.deleteQueue(kScatterJobId, deliveryQueueId);
  EXPECT_EQ(refused.code(), absl::StatusCode::kFailedPrecondition) << refused;
  EXPECT_NE(refused.message().find("removed only by DeleteJobId"), std::string::npos)
      << refused;

  // The queue, its binding and every byte of the snapshot are unchanged.
  const absl::StatusOr<bool> empty =
      multiQueue.isQueueEmpty(kScatterJobId, deliveryQueueId);
  ASSERT_TRUE(empty.ok()) << empty.status();
  EXPECT_TRUE(*empty);
  EXPECT_TRUE(multiQueue.findConnectionBinding(kScatterDeliveryConnectionId).ok());
  const absl::StatusOr<MultiQueueSnapshotState> after =
      folly::coro::blockingWait(multiQueue.co_buildSnapshotState());
  ASSERT_TRUE(after.ok()) << after.status();
  const absl::StatusOr<std::string> afterBytes = serializeDeterministic(*after);
  ASSERT_TRUE(afterBytes.ok()) << afterBytes.status();
  EXPECT_EQ(*afterBytes, *beforeBytes);

  // The gatherer still gathers through it.
  const std::string masterMessageId = "40000000-0000-4000-8000-0000000002f1";
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002f1",
                  "71000000-0000-4000-8000-0000000002f1",
                  "41000000-0000-4000-8000-0000000002f2",
                  "71000000-0000-4000-8000-0000000002f2"),
              buildMasterContext(masterMessageId),
              0,
              kNowUnixMicros)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(),
              masterMessageId,
              "left",
              buildMessage("42000000-0000-4000-8000-0000000002f1", "left-reply"))
          .ok());
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(),
              masterMessageId,
              "right",
              buildMessage("42000000-0000-4000-8000-0000000002f2", "right-reply"))
          .ok());
  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
      multiQueue.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_EQ(delivery->masterMessageContext.messageId, masterMessageId);
  EXPECT_TRUE(multiQueue.checkExpiryIndexesForTest().ok());

  // Deleting the job removes the queue with the gatherer.
  const absl::Status deleted =
      folly::coro::blockingWait(multiQueue.co_deleteJobId(kScatterJobId, true));
  ASSERT_TRUE(deleted.ok()) << deleted;
  EXPECT_EQ(
      multiQueue.isQueueEmpty(kScatterJobId, deliveryQueueId).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.getGathererTicketStats(scatterGathererKey()).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.findConnectionBinding(kScatterDeliveryConnectionId).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_TRUE(multiQueue.checkExpiryIndexesForTest().ok());
}

CO_TEST(DeterministicMultiQueueTest, SnapshotRoundTripPreservesScatterTicketKeys) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  const std::string masterMessageId = "40000000-0000-4000-8000-0000000002a1";
  CO_ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002a1",
                  "71000000-0000-4000-8000-0000000002a1",
                  "41000000-0000-4000-8000-0000000002a2",
                  "71000000-0000-4000-8000-0000000002a2"),
              buildMasterContext(masterMessageId),
              0,
              kNowUnixMicros)
          .ok());

  DeterministicQueue::Message leftReply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  leftReply.traceId = "71000000-0000-4000-8000-0000000002a1";
  CO_ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), masterMessageId, "left", leftReply)
          .ok());

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      restored.getGathererTicketStats(scatterGathererKey());
  CO_ASSERT_TRUE(stats.ok()) << stats.status();
  CO_ASSERT_EQ(stats->parentTicketCount, 1);

  // Correlation survives the round trip: the remaining slot is still reachable
  // through the master message id, and the grouped delivery still materializes.
  DeterministicQueue::Message rightReply =
      buildMessage("42000000-0000-4000-8000-0000000002a2", "right-reply");
  rightReply.traceId = "71000000-0000-4000-8000-0000000002a2";
  const absl::Status fillStatus = restored.fillGathererParentSubportSlot(
      scatterGathererKey(), masterMessageId, "right", rightReply);
  CO_ASSERT_TRUE(fillStatus.ok()) << fillStatus;

  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
      restored.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0);
  CO_ASSERT_TRUE(delivery.ok()) << delivery.status();
  CO_ASSERT_EQ(delivery->masterMessageContext.messageId, masterMessageId);
}

CO_TEST(DeterministicMultiQueueTest, GatherDeliveryInheritsMasterDeadline) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  const std::string masterMessageId = "40000000-0000-4000-8000-0000000002a1";
  const int64_t deadlineUnixMicros = kNowUnixMicros + 500000;
  DeterministicQueue::Message masterContext = buildMasterContext(masterMessageId);
  masterContext.deadlineUnixMicros = deadlineUnixMicros;
  CO_ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002a1",
                  "71000000-0000-4000-8000-0000000002a1",
                  "41000000-0000-4000-8000-0000000002a2",
                  "71000000-0000-4000-8000-0000000002a2"),
              masterContext,
              0,
              kNowUnixMicros)
          .ok());
  DeterministicQueue::Message leftReply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  leftReply.traceId = "71000000-0000-4000-8000-0000000002a1";
  CO_ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), masterMessageId, "left", leftReply)
          .ok());
  DeterministicQueue::Message rightReply =
      buildMessage("42000000-0000-4000-8000-0000000002a2", "right-reply");
  rightReply.traceId = "71000000-0000-4000-8000-0000000002a2";
  CO_ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), masterMessageId, "right", rightReply)
          .ok());

  // The first gather creates the delivery and hands it out before the
  // deadline; the nack puts it back on the gatherer delivery queue.
  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
      multiQueue.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0);
  CO_ASSERT_TRUE(delivery.ok()) << delivery.status();
  CO_ASSERT_EQ(delivery->masterMessageContext.messageId, masterMessageId);
  CO_ASSERT_TRUE(
      multiQueue.nack(kScatterDeliveryConnectionId, masterMessageId).ok());

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(snapshot.gatherers_sorted_by_job_id_and_gatherer_id_size(), 1);
  const QueueSnapshotState& deliveryQueueState =
      snapshot.gatherers_sorted_by_job_id_and_gatherer_id(0)
          .gatherer_delivery_queue_snapshot_state();
  CO_ASSERT_EQ(deliveryQueueState.messages_sorted_by_id_size(), 1);
  const QueueMessage& deliveryMessage =
      deliveryQueueState.messages_sorted_by_id(0);
  CO_ASSERT_EQ(deliveryMessage.message_id(), masterMessageId);
  CO_ASSERT_TRUE(deliveryMessage.has_deadline_unix_micros());
  CO_ASSERT_EQ(deliveryMessage.deadline_unix_micros(), deadlineUnixMicros);

  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> expired =
      multiQueue.gather(kScatterDeliveryConnectionId, deadlineUnixMicros, 0);
  CO_ASSERT_EQ(expired.status().code(), absl::StatusCode::kNotFound)
      << expired.status();
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> deliveryStats =
      multiQueue.getQueueStats(
          kScatterJobId,
          DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
              scatterGathererKey()));
  CO_ASSERT_TRUE(deliveryStats.ok()) << deliveryStats.status();
  CO_ASSERT_EQ(deliveryStats->expiredDropCount, 1);
  CO_ASSERT_EQ(deliveryStats->totalTrackedCount, 0);
}

// ---------------------------------------------------------------------------
// Scatter replay: a repeated master message ID is one atomic logical operation.
// ---------------------------------------------------------------------------

/**
 * Restores a gflag on scope exit so one test's capacity override cannot leak
 * into the rest of the suite.
 */
class ScopedScatterReceiptCapacity {
 public:
  explicit ScopedScatterReceiptCapacity(const int32_t capacity)
      : previousCapacity_(FLAGS_braft_opnet_state_machine_scatter_receipt_capacity) {
    FLAGS_braft_opnet_state_machine_scatter_receipt_capacity = capacity;
  }
  ~ScopedScatterReceiptCapacity() {
    FLAGS_braft_opnet_state_machine_scatter_receipt_capacity = previousCapacity_;
  }
  ScopedScatterReceiptCapacity(const ScopedScatterReceiptCapacity&) = delete;
  ScopedScatterReceiptCapacity& operator=(const ScopedScatterReceiptCapacity&) = delete;

 private:
  int32_t previousCapacity_;
};

/** Restores gatherer child outcome capacity after one bounded-retention test. */
class ScopedGathererChildOutcomeCapacity {
 public:
  explicit ScopedGathererChildOutcomeCapacity(const int32_t capacity)
      : previousCapacity_(
            FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity) {
    FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity = capacity;
  }
  ~ScopedGathererChildOutcomeCapacity() {
    FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity =
        previousCapacity_;
  }
  ScopedGathererChildOutcomeCapacity(
      const ScopedGathererChildOutcomeCapacity&) = delete;
  ScopedGathererChildOutcomeCapacity& operator=(
      const ScopedGathererChildOutcomeCapacity&) = delete;

 private:
  int32_t previousCapacity_;
};

TEST(
    DeterministicMultiQueueTest,
    test_defaultScatterReceiptEpochCapacityIsExpanded) {
  EXPECT_EQ(FLAGS_braft_opnet_state_machine_scatter_receipt_capacity, 8192);
}

TEST(
    DeterministicMultiQueueTest,
    test_defaultGathererChildOutcomeEpochCapacityIsExpanded) {
  EXPECT_EQ(
      FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity,
      8192);
}

constexpr const char* kReplayMasterMessageId =
    "40000000-0000-4000-8000-0000000002a1";
constexpr const char* kReplayLeftChildMessageId =
    "41000000-0000-4000-8000-0000000002a1";
constexpr const char* kReplayLeftChildToken =
    "71000000-0000-4000-8000-0000000002a1";
constexpr const char* kReplayRightChildMessageId =
    "41000000-0000-4000-8000-0000000002a2";
constexpr const char* kReplayRightChildToken =
    "71000000-0000-4000-8000-0000000002a2";

std::vector<DeterministicMultiQueue::ScatterSubportMessage> buildReplayChildren() {
  return buildChildMessages(
      kReplayLeftChildMessageId,
      kReplayLeftChildToken,
      kReplayRightChildMessageId,
      kReplayRightChildToken);
}

absl::Status applyReplayMap(
    DeterministicMultiQueue* multiQueue,
    const int64_t currentTimeUnixMicros) {
  return multiQueue->scatter(
      kScatterScattererConnectionId,
      buildReplayChildren(),
      buildMasterContext(kReplayMasterMessageId),
      0,
      currentTimeUnixMicros);
}

DeterministicQueue::Message buildLeftReply() {
  DeterministicQueue::Message reply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  reply.traceId = kReplayLeftChildToken;
  return reply;
}

TEST(
    DeterministicMultiQueueTest,
    test_completedGathererChildReplyReplayIsAlreadyExists) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  const DeterministicQueue::Message reply = buildLeftReply();
  ASSERT_TRUE(multiQueue.enqueue(kScatterLeftReplyConnectionId, reply).ok());
  EXPECT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, reply).code(),
      absl::StatusCode::kAlreadyExists);
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats> stats =
      multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->completedRecordedCount, 1);
  EXPECT_EQ(stats->completedReplayHitCount, 1);
}

CO_TEST(
    DeterministicMultiQueueTest,
    ExpiredGathererChildReplyIsDeadlineExceeded) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  const absl::StatusOr<uint64_t> expired = co_await multiQueue.co_nackExpired(
      kNowUnixMicros + (1201 * kMicrosPerMilli));
  CO_ASSERT_TRUE(expired.ok()) << expired.status();

  CO_ASSERT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).code(),
      absl::StatusCode::kDeadlineExceeded);
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats> stats =
      multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  CO_ASSERT_TRUE(stats.ok()) << stats.status();
  CO_ASSERT_EQ(stats->expiredRecordedCount, 2);
  CO_ASSERT_EQ(stats->expiredLateReplyCount, 1);
}

TEST(
    DeterministicMultiQueueTest,
    test_completedGathererChildReplyRejectsIdentityAndSubportMismatch) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());

  DeterministicQueue::Message differentIdentity = buildMessage(
      "42000000-0000-4000-8000-0000000002ff", "different-reply");
  differentIdentity.traceId = kReplayLeftChildToken;
  EXPECT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, differentIdentity).code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue.enqueue(kScatterRightReplyConnectionId, buildLeftReply()).code(),
      absl::StatusCode::kFailedPrecondition);
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats> stats =
      multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->identityConflictCount, 2);
}

TEST(
    DeterministicMultiQueueTest,
    test_completedGathererChildReplySurvivesParentMaterialization) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  const DeterministicQueue::Message leftReply = buildLeftReply();
  ASSERT_TRUE(multiQueue.enqueue(kScatterLeftReplyConnectionId, leftReply).ok());
  DeterministicQueue::Message rightReply =
      buildMessage("42000000-0000-4000-8000-0000000002a2", "right-reply");
  rightReply.traceId = kReplayRightChildToken;
  ASSERT_TRUE(multiQueue.enqueue(kScatterRightReplyConnectionId, rightReply).ok());
  ASSERT_TRUE(
      multiQueue.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0).ok());

  EXPECT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, leftReply).code(),
      absl::StatusCode::kAlreadyExists);
}

TEST(DeterministicMultiQueueTest, test_unknownGathererChildReplyRemainsNotFound) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  DeterministicQueue::Message reply = buildLeftReply();
  reply.traceId = "71000000-0000-4000-8000-0000000002ff";
  EXPECT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, reply).code(),
      absl::StatusCode::kNotFound);
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats> stats =
      multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->unknownChildTokenCount, 1);
}

CO_TEST(
    DeterministicMultiQueueTest,
    CompletedGathererChildReplyIsRecognizedAfterSnapshotRestore) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  CO_ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats>
      outcomeStats = restored.getGathererChildOutcomeStats(scatterGathererKey());
  CO_ASSERT_TRUE(outcomeStats.ok()) << outcomeStats.status();
  CO_ASSERT_EQ(outcomeStats->currentEpochCount, 1);
  CO_ASSERT_EQ(outcomeStats->completedRecordedCount, 1);
  CO_ASSERT_EQ(
      restored.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).code(),
      absl::StatusCode::kAlreadyExists);
}

CO_TEST(
    DeterministicMultiQueueTest,
    ExpiredGathererChildReplyIsRecognizedAfterSnapshotRestore) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  const absl::StatusOr<uint64_t> expired = co_await multiQueue.co_nackExpired(
      kNowUnixMicros + (1201 * kMicrosPerMilli));
  CO_ASSERT_TRUE(expired.ok()) << expired.status();

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;
  CO_ASSERT_EQ(
      restored.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).code(),
      absl::StatusCode::kDeadlineExceeded);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsChildOutcomeDuplicatedAcrossEpochs) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  CO_ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());
  MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(snapshot.gatherers_sorted_by_job_id_and_gatherer_id_size(), 1);
  MultiQueueGathererEntry* gathererEntry =
      snapshot.mutable_gatherers_sorted_by_job_id_and_gatherer_id(0);
  CO_ASSERT_EQ(gathererEntry->current_epoch_child_outcomes_sorted_size(), 1);
  *gathererEntry->add_previous_epoch_child_outcomes_sorted() =
      gathererEntry->current_epoch_child_outcomes_sorted(0);

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsCaseEquivalentChildOutcomesInOneEpoch) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  CO_ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());

  MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  MultiQueueGathererEntry* gathererEntry =
      snapshot.mutable_gatherers_sorted_by_job_id_and_gatherer_id(0);
  MultiQueueGathererChildOutcomeEntry duplicate =
      gathererEntry->current_epoch_child_outcomes_sorted(0);
  duplicate.set_child_token("71000000-0000-4000-8000-0000000002A1");
  *gathererEntry->add_current_epoch_child_outcomes_sorted() = duplicate;
  gathererEntry->set_current_epoch_child_outcome_count(2);

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsCaseEquivalentActiveAndTerminalChildToken) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  MultiQueueGathererEntry* gathererEntry =
      snapshot.mutable_gatherers_sorted_by_job_id_and_gatherer_id(0);
  MultiQueueGathererChildOutcomeEntry* outcome =
      gathererEntry->add_current_epoch_child_outcomes_sorted();
  outcome->set_child_token("71000000-0000-4000-8000-0000000002A1");
  outcome->set_parent_message_id(kReplayMasterMessageId);
  outcome->set_subport_name("left");
  outcome->set_disposition(
      MultiQueueGathererChildOutcomeDisposition::
          MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_COMPLETED);
  outcome->set_accepted_output_message_id(
      "42000000-0000-4000-8000-0000000002a1");
  gathererEntry->set_current_epoch_child_outcome_count(1);

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreCanonicalizesUppercaseChildOutcomeUuids) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  CO_ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());

  MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  MultiQueueGathererChildOutcomeEntry* outcome =
      snapshot.mutable_gatherers_sorted_by_job_id_and_gatherer_id(0)
          ->mutable_current_epoch_child_outcomes_sorted(0);
  outcome->set_child_token("71000000-0000-4000-8000-0000000002A1");
  outcome->set_parent_message_id("40000000-0000-4000-8000-0000000002A1");
  outcome->set_accepted_output_message_id(
      "42000000-0000-4000-8000-0000000002A1");

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const MultiQueueSnapshotState canonical =
      (co_await restored.co_buildSnapshotState()).value();
  const MultiQueueGathererChildOutcomeEntry& canonicalOutcome =
      canonical.gatherers_sorted_by_job_id_and_gatherer_id(0)
          .current_epoch_child_outcomes_sorted(0);
  CO_ASSERT_EQ(canonicalOutcome.child_token(), kReplayLeftChildToken);
  CO_ASSERT_EQ(canonicalOutcome.parent_message_id(), kReplayMasterMessageId);
  CO_ASSERT_EQ(
      canonicalOutcome.accepted_output_message_id(),
      "42000000-0000-4000-8000-0000000002a1");
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsExpiredOutcomeWithAcceptedOutputIdentity) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  const absl::StatusOr<uint64_t> expired = co_await multiQueue.co_nackExpired(
      kNowUnixMicros + (1201 * kMicrosPerMilli));
  CO_ASSERT_TRUE(expired.ok()) << expired.status();
  MultiQueueSnapshotState snapshot = (co_await multiQueue.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(snapshot.gatherers_sorted_by_job_id_and_gatherer_id_size(), 1);
  MultiQueueGathererEntry* gathererEntry =
      snapshot.mutable_gatherers_sorted_by_job_id_and_gatherer_id(0);
  CO_ASSERT_GT(gathererEntry->current_epoch_child_outcomes_sorted_size(), 0);
  gathererEntry->mutable_current_epoch_child_outcomes_sorted(0)
      ->set_accepted_output_message_id(
          "42000000-0000-4000-8000-0000000002ff");

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

TEST(
    DeterministicMultiQueueTest,
    test_gathererChildOutcomeRotationEvictsOldestEpoch) {
  const ScopedGathererChildOutcomeCapacity capacity(2);
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  const std::vector<std::string> parentIds = {
      "40000000-0000-4000-8000-000000000301",
      "40000000-0000-4000-8000-000000000302",
      "40000000-0000-4000-8000-000000000303",
      "40000000-0000-4000-8000-000000000304",
      "40000000-0000-4000-8000-000000000305",
  };
  const std::vector<std::string> childTokens = {
      "71000000-0000-4000-8000-000000000301",
      "71000000-0000-4000-8000-000000000302",
      "71000000-0000-4000-8000-000000000303",
      "71000000-0000-4000-8000-000000000304",
      "71000000-0000-4000-8000-000000000305",
  };
  const std::vector<std::string> outputIds = {
      "42000000-0000-4000-8000-000000000301",
      "42000000-0000-4000-8000-000000000302",
      "42000000-0000-4000-8000-000000000303",
      "42000000-0000-4000-8000-000000000304",
      "42000000-0000-4000-8000-000000000305",
  };
  for (size_t index = 0; index < parentIds.size(); ++index) {
    ASSERT_TRUE(
        multiQueue
            .createGathererParentTicket(
                scatterGathererKey(),
                parentIds[index],
                {"left"},
                buildMasterContext(parentIds[index]),
                kNowUnixMicros + (1200 * kMicrosPerMilli))
            .ok());
    ASSERT_TRUE(
        multiQueue
            .createGathererChildTicket(
                scatterGathererKey(),
                childTokens[index],
                parentIds[index],
                "left",
                kNowUnixMicros + (1200 * kMicrosPerMilli))
            .ok());
    DeterministicQueue::Message reply =
        buildMessage(outputIds[index], "reply");
    reply.traceId = childTokens[index];
    ASSERT_TRUE(multiQueue.enqueue(kScatterLeftReplyConnectionId, reply).ok());
  }

  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats> stats =
      multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->currentEpochCount, 1);
  EXPECT_EQ(stats->previousEpochCount, 2);
  EXPECT_EQ(stats->epochCapacity, 2);
  EXPECT_EQ(stats->completedRecordedCount, 5);
  EXPECT_EQ(stats->rotationCount, 2);
  EXPECT_EQ(stats->evictionCount, 2);

  DeterministicQueue::Message evictedReply =
      buildMessage(outputIds.front(), "reply");
  evictedReply.traceId = childTokens.front();
  EXPECT_EQ(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, evictedReply).code(),
      absl::StatusCode::kNotFound);
}

TEST(
    DeterministicMultiQueueTest,
    test_scatterPreflightRejectsRetainedChildOutcomeWithoutMutation) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  ASSERT_TRUE(
      multiQueue.enqueue(kScatterLeftReplyConnectionId, buildLeftReply()).ok());

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> before =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(before.ok()) << before.status();
  const absl::Status conflict = multiQueue.scatter(
      kScatterScattererConnectionId,
      buildChildMessages(
          "41000000-0000-4000-8000-0000000003a1",
          kReplayLeftChildToken,
          "41000000-0000-4000-8000-0000000003a2",
          "71000000-0000-4000-8000-0000000003a2"),
      buildMasterContext("40000000-0000-4000-8000-0000000003a1"),
      0,
      kNowUnixMicros);
  EXPECT_EQ(conflict.code(), absl::StatusCode::kAlreadyExists);

  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> after =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(after.ok()) << after.status();
  EXPECT_EQ(after->parentTicketCount, before->parentTicketCount);
  EXPECT_EQ(after->childTicketCount, before->childTicketCount);
  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> receipts =
      multiQueue.getScatterReceiptStats(scatterScattererKey());
  ASSERT_TRUE(receipts.ok()) << receipts.status();
  EXPECT_EQ(receipts->currentEpochCount, 1);
}

TEST(DeterministicMultiQueueTest, test_scatterReplayWhileParentTicketOpenIsDuplicate) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  const absl::Status replayStatus = applyReplayMap(&multiQueue, kNowUnixMicros);
  EXPECT_EQ(replayStatus.code(), absl::StatusCode::kAlreadyExists);

  // No new fanout: ticket counts and child queue depths are untouched.
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 1);
  EXPECT_EQ(stats->childTicketCount, 2);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> leftStats =
      multiQueue.getQueueStats(kScatterJobId, kScatterLeftQueueId);
  ASSERT_TRUE(leftStats.ok()) << leftStats.status();
  EXPECT_EQ(leftStats->totalTrackedCount, 1);
}

TEST(DeterministicMultiQueueTest, test_scatterReplayAfterPartialBranchProgressIsDuplicate) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  DeterministicQueue::Message leftReply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  leftReply.traceId = kReplayLeftChildToken;
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), kReplayMasterMessageId, "left", leftReply)
          .ok());

  EXPECT_EQ(
      applyReplayMap(&multiQueue, kNowUnixMicros).code(),
      absl::StatusCode::kAlreadyExists);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 1);
}

TEST(DeterministicMultiQueueTest, test_scatterReplayAfterGroupedDeliveryIsDuplicate) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  DeterministicQueue::Message leftReply =
      buildMessage("42000000-0000-4000-8000-0000000002a1", "left-reply");
  leftReply.traceId = kReplayLeftChildToken;
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), kReplayMasterMessageId, "left", leftReply)
          .ok());
  DeterministicQueue::Message rightReply =
      buildMessage("42000000-0000-4000-8000-0000000002a2", "right-reply");
  rightReply.traceId = kReplayRightChildToken;
  ASSERT_TRUE(
      multiQueue
          .fillGathererParentSubportSlot(
              scatterGathererKey(), kReplayMasterMessageId, "right", rightReply)
          .ok());

  // Materializing the grouped delivery erases both tickets, so only the receipt
  // is left to recognize a replay by. This is the case receipts exist for.
  const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
      multiQueue.gather(kScatterDeliveryConnectionId, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> drained =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(drained.ok()) << drained.status();
  ASSERT_EQ(drained->parentTicketCount, 0);

  EXPECT_EQ(
      applyReplayMap(&multiQueue, kNowUnixMicros).code(),
      absl::StatusCode::kAlreadyExists);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> afterReplay =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(afterReplay.ok()) << afterReplay.status();
  EXPECT_EQ(afterReplay->parentTicketCount, 0);
  EXPECT_EQ(afterReplay->childTicketCount, 0);
}

TEST(DeterministicMultiQueueTest, test_scatterReplayWithDifferentPayloadBytesIsDuplicate) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  // Same identities, entirely different bytes: an operator that called a
  // nondeterministic model and produced a different answer on replay.
  DeterministicQueue::Message differentMaster =
      buildMessage(kReplayMasterMessageId, "master-second-attempt");
  differentMaster.traceId = kSharedTraceId;
  DeterministicQueue::Message differentLeft =
      buildMessage(kReplayLeftChildMessageId, "left-second-attempt");
  differentLeft.traceId = kReplayLeftChildToken;
  DeterministicQueue::Message differentRight =
      buildMessage(kReplayRightChildMessageId, "right-second-attempt");
  differentRight.traceId = kReplayRightChildToken;

  const absl::Status replayStatus = multiQueue.scatter(
      kScatterScattererConnectionId,
      {
          DeterministicMultiQueue::ScatterSubportMessage{
              .subportName = "left",
              .message = differentLeft,
          },
          DeterministicMultiQueue::ScatterSubportMessage{
              .subportName = "right",
              .message = differentRight,
          },
      },
      differentMaster,
      0,
      kNowUnixMicros);
  EXPECT_EQ(replayStatus.code(), absl::StatusCode::kAlreadyExists);
}

CO_TEST(DeterministicMultiQueueTest, ScatterReplayDoesNotExtendGathererDeadline) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  const auto readParentExpiry =
      [](const MultiQueueSnapshotState& snapshot) -> int64_t {
    for (const MultiQueueGathererEntry& gathererEntry :
         snapshot.gatherers_sorted_by_job_id_and_gatherer_id()) {
      for (const MultiQueueGathererParentTicketEntry& parentEntry :
           gathererEntry.parent_tickets_sorted()) {
        if (parentEntry.master_message_id() == kReplayMasterMessageId) {
          return parentEntry.expires_at_unix_micros();
        }
      }
    }
    return -1;
  };

  const int64_t originalExpiry =
      readParentExpiry((co_await multiQueue.co_buildSnapshotState()).value());
  CO_ASSERT_GT(originalExpiry, 0);

  // The adapter samples a fresh server time on every attempt, including retries.
  // A recognized replay must not resample the deadline from it.
  const int64_t muchLaterUnixMicros = kNowUnixMicros + (600 * kMicrosPerMilli);
  CO_ASSERT_EQ(
      applyReplayMap(&multiQueue, muchLaterUnixMicros).code(),
      absl::StatusCode::kAlreadyExists);

  const int64_t expiryAfterReplay =
      readParentExpiry((co_await multiQueue.co_buildSnapshotState()).value());
  CO_ASSERT_EQ(expiryAfterReplay, originalExpiry);
}

CO_TEST(DeterministicMultiQueueTest, ScatterReplayIsRecognizedAfterSnapshotRestore) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  const MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> receiptStats =
      restored.getScatterReceiptStats(scatterScattererKey());
  CO_ASSERT_TRUE(receiptStats.ok()) << receiptStats.status();
  CO_ASSERT_EQ(receiptStats->currentEpochCount, 1);

  CO_ASSERT_EQ(
      applyReplayMap(&restored, kNowUnixMicros).code(),
      absl::StatusCode::kAlreadyExists);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsCaseEquivalentScatterReceiptsInOneEpoch) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(snapshot.scatterers_sorted_by_job_id_and_scatterer_id_size(), 1);
  MultiQueueScattererEntry* scattererEntry =
      snapshot.mutable_scatterers_sorted_by_job_id_and_scatterer_id(0);
  scattererEntry->add_current_epoch_scatter_receipts_sorted(
      "40000000-0000-4000-8000-0000000002A1");
  scattererEntry->set_current_epoch_scatter_receipt_count(2);

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreRejectsCaseEquivalentScatterReceiptsAcrossEpochs) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(snapshot.scatterers_sorted_by_job_id_and_scatterer_id_size(), 1);
  MultiQueueScattererEntry* scattererEntry =
      snapshot.mutable_scatterers_sorted_by_job_id_and_scatterer_id(0);
  scattererEntry->add_previous_epoch_scatter_receipts_sorted(
      "40000000-0000-4000-8000-0000000002A1");

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_EQ(restoreStatus.code(), absl::StatusCode::kInvalidArgument);
}

CO_TEST(
    DeterministicMultiQueueTest,
    RestoreAcceptsAndCanonicalizesUppercaseScatterReceipt) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  CO_ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());

  MultiQueueSnapshotState snapshot =
      (co_await multiQueue.co_buildSnapshotState()).value();
  MultiQueueScattererEntry* scattererEntry =
      snapshot.mutable_scatterers_sorted_by_job_id_and_scatterer_id(0);
  scattererEntry->set_current_epoch_scatter_receipts_sorted(
      0,
      "40000000-0000-4000-8000-0000000002A1");

  DeterministicMultiQueue restored;
  const absl::Status restoreStatus =
      co_await restored.co_restoreSnapshotState(snapshot);
  CO_ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;

  const MultiQueueSnapshotState canonical =
      (co_await restored.co_buildSnapshotState()).value();
  CO_ASSERT_EQ(canonical.scatterers_sorted_by_job_id_and_scatterer_id_size(), 1);
  CO_ASSERT_EQ(
      canonical.scatterers_sorted_by_job_id_and_scatterer_id(0)
          .current_epoch_scatter_receipts_sorted(0),
      kReplayMasterMessageId);
}

TEST(DeterministicMultiQueueTest, test_distinctMasterMessageIdCreatesDistinctScatter) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002b1",
                  "71000000-0000-4000-8000-0000000002b1",
                  "41000000-0000-4000-8000-0000000002b2",
                  "71000000-0000-4000-8000-0000000002b2"),
              buildMasterContext("40000000-0000-4000-8000-0000000002a2"),
              0,
              kNowUnixMicros)
          .ok());

  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> receiptStats =
      multiQueue.getScatterReceiptStats(scatterScattererKey());
  ASSERT_TRUE(receiptStats.ok()) << receiptStats.status();
  EXPECT_EQ(receiptStats->currentEpochCount, 2);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 2);
  EXPECT_EQ(stats->childTicketCount, 4);
}

TEST(DeterministicMultiQueueTest, test_conflictingScatterLeavesNoPartialFanout) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  // Occupy the right child's message ID in its target queue so the second
  // subport's enqueue is guaranteed to be rejected. Subports are visited in
  // sorted order, so "left" is processed first and would already have been
  // mutated if the fanout were applied incrementally.
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-0000000002a3",
              kScatterNodeId,
              kScatterJobId,
              kScatterRightQueueId,
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .enqueue(
              "50000000-0000-4000-8000-0000000002a3",
              buildMessage(kReplayRightChildMessageId, "squatter"))
          .ok());

  EXPECT_EQ(
      applyReplayMap(&multiQueue, kNowUnixMicros).code(),
      absl::StatusCode::kAlreadyExists);

  // Nothing was materialized: no tickets, no receipt, and the left child queue
  // never received its message.
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 0);
  EXPECT_EQ(stats->childTicketCount, 0);
  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> receiptStats =
      multiQueue.getScatterReceiptStats(scatterScattererKey());
  ASSERT_TRUE(receiptStats.ok()) << receiptStats.status();
  EXPECT_EQ(receiptStats->currentEpochCount, 0);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> leftStats =
      multiQueue.getQueueStats(kScatterJobId, kScatterLeftQueueId);
  ASSERT_TRUE(leftStats.ok()) << leftStats.status();
  EXPECT_EQ(leftStats->totalTrackedCount, 0);
}

TEST(DeterministicMultiQueueTest, test_scatterThenDequeueReplayYieldsNoDequeuedMessages) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-0000000002a4",
              kScatterNodeId,
              kScatterJobId,
              kScatterLeftQueueId,
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-0000000002a5",
              kScatterNodeId,
              kScatterJobId,
              kScatterRightQueueId,
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  const std::vector<std::string> dequeueConnectionIds = {
      "50000000-0000-4000-8000-0000000002a4",
      "50000000-0000-4000-8000-0000000002a5",
  };

  const absl::StatusOr<std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
      firstMerged = multiQueue.scatterThenDequeueToConsumers(
          kScatterScattererConnectionId,
          buildReplayChildren(),
          buildMasterContext(kReplayMasterMessageId),
          0,
          kNowUnixMicros,
          dequeueConnectionIds, 0);
  ASSERT_TRUE(firstMerged.ok()) << firstMerged.status();
  EXPECT_EQ(firstMerged->size(), 2);

  const absl::StatusOr<std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
      replayMerged = multiQueue.scatterThenDequeueToConsumers(
          kScatterScattererConnectionId,
          buildReplayChildren(),
          buildMasterContext(kReplayMasterMessageId),
          0,
          kNowUnixMicros,
          dequeueConnectionIds, 0);
  EXPECT_EQ(replayMerged.status().code(), absl::StatusCode::kAlreadyExists);
}

TEST(DeterministicMultiQueueTest, test_scatterReceiptsRotateAtConfiguredCapacity) {
  const ScopedScatterReceiptCapacity scopedCapacity(2);
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);

  // Two scatters fill the current epoch and trigger a rotation, so both are now
  // held in the previous epoch and remain recognized.
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002b1",
                  "71000000-0000-4000-8000-0000000002b1",
                  "41000000-0000-4000-8000-0000000002b2",
                  "71000000-0000-4000-8000-0000000002b2"),
              buildMasterContext("40000000-0000-4000-8000-0000000002a2"),
              0,
              kNowUnixMicros)
          .ok());

  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> afterRotation =
      multiQueue.getScatterReceiptStats(scatterScattererKey());
  ASSERT_TRUE(afterRotation.ok()) << afterRotation.status();
  EXPECT_EQ(afterRotation->currentEpochCount, 0);
  EXPECT_EQ(afterRotation->previousEpochCount, 2);
  EXPECT_EQ(afterRotation->epochCapacity, 2);

  // Still inside the horizon, so the rejection comes from the receipt store.
  const absl::Status recognizedReplay =
      applyReplayMap(&multiQueue, kNowUnixMicros);
  EXPECT_EQ(recognizedReplay.code(), absl::StatusCode::kAlreadyExists);
  EXPECT_NE(
      recognizedReplay.message().find("scatter already accepted"),
      absl::string_view::npos);

  // Two further scatters rotate again, which discards the original epoch. The first
  // master ID is then past the horizon and is no longer recognized, which is
  // exactly the bounded-recognition limit the design documents.
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002c1",
                  "71000000-0000-4000-8000-0000000002c1",
                  "41000000-0000-4000-8000-0000000002c2",
                  "71000000-0000-4000-8000-0000000002c2"),
              buildMasterContext("40000000-0000-4000-8000-0000000002a3"),
              0,
              kNowUnixMicros)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .scatter(
              kScatterScattererConnectionId,
              buildChildMessages(
                  "41000000-0000-4000-8000-0000000002d1",
                  "71000000-0000-4000-8000-0000000002d1",
                  "41000000-0000-4000-8000-0000000002d2",
                  "71000000-0000-4000-8000-0000000002d2"),
              buildMasterContext("40000000-0000-4000-8000-0000000002a4"),
              0,
              kNowUnixMicros)
          .ok());

  const absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats> afterSecond =
      multiQueue.getScatterReceiptStats(scatterScattererKey());
  ASSERT_TRUE(afterSecond.ok()) << afterSecond.status();
  EXPECT_EQ(afterSecond->previousEpochCount, 2);

  // Past the horizon the scatter is no longer recognized as a replay. It is still
  // rejected, but by the child queue's own message-ID dedup rather than by the
  // receipt store, which is what "bounded recognition" actually costs: the scatter
  // layer has forgotten this fanout and is relying on a lower layer.
  const absl::Status forgottenReplay =
      applyReplayMap(&multiQueue, kNowUnixMicros);
  EXPECT_EQ(forgottenReplay.code(), absl::StatusCode::kAlreadyExists);
  EXPECT_EQ(
      forgottenReplay.message().find("scatter already accepted"),
      absl::string_view::npos);
}

TEST(
    DeterministicMultiQueueTest,
    test_enqueueThenDequeueRejectsNegativeCapBeforeEnqueue) {
  constexpr const char* kJobId = "10000000-0000-4000-8000-0000000003b1";
  constexpr const char* kQueueId = "20000000-0000-4000-8000-0000000003b1";
  constexpr const char* kNodeId = "30000000-0000-4000-8000-0000000003b1";
  constexpr const char* kProducerId = "50000000-0000-4000-8000-0000000003b1";
  constexpr const char* kConsumerId = "50000000-0000-4000-8000-0000000003b2";
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId(kJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(
      multiQueue.createQueue(kJobId, kQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(multiQueue.createNodeId(kNodeId, kJobId).ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              kProducerId,
              kNodeId,
              kJobId,
              kQueueId,
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              kConsumerId,
              kNodeId,
              kJobId,
              kQueueId,
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  const DeterministicQueue::Message message =
      buildMessage("40000000-0000-4000-8000-0000000003b1", "payload");

  const absl::StatusOr<DeterministicQueue::Message> rejected =
      multiQueue.enqueueThenDequeueToConsumer(
          kProducerId, kConsumerId, message, kNowUnixMicros, -1);
  ASSERT_FALSE(rejected.ok());
  EXPECT_EQ(rejected.status().code(), absl::StatusCode::kInvalidArgument);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> stats =
      multiQueue.getQueueStats(kJobId, kQueueId);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->totalTrackedCount, 0);

  // The rejected call left no tombstone, so the same message is still new.
  const absl::StatusOr<DeterministicQueue::Message> accepted =
      multiQueue.enqueueThenDequeueToConsumer(
          kProducerId, kConsumerId, message, kNowUnixMicros, 0);
  ASSERT_TRUE(accepted.ok()) << accepted.status();
  EXPECT_EQ(accepted->messageId, message.messageId);
}

TEST(
    DeterministicMultiQueueTest,
    test_enqueueTryGatherRejectsNegativeCapBeforeEnqueue) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(applyReplayMap(&multiQueue, kNowUnixMicros).ok());
  const DeterministicQueue::Message reply = buildLeftReply();

  const absl::StatusOr<std::optional<DeterministicMultiQueue::GatherDelivery>>
      rejected = multiQueue.enqueueTryGather(
          kScatterLeftReplyConnectionId,
          reply,
          kScatterDeliveryConnectionId,
          kNowUnixMicros,
          -1);
  ASSERT_FALSE(rejected.ok());
  EXPECT_EQ(rejected.status().code(), absl::StatusCode::kInvalidArgument);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats>
      ticketStats = multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(ticketStats.ok()) << ticketStats.status();
  EXPECT_EQ(ticketStats->childTicketCount, 2);
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats>
      outcomeStats = multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(outcomeStats.ok()) << outcomeStats.status();
  EXPECT_EQ(outcomeStats->completedRecordedCount, 0);

  // The rejected call did not complete the child, so the same reply still
  // completes it.
  const absl::StatusOr<std::optional<DeterministicMultiQueue::GatherDelivery>>
      accepted = multiQueue.enqueueTryGather(
          kScatterLeftReplyConnectionId,
          reply,
          kScatterDeliveryConnectionId,
          kNowUnixMicros,
          0);
  ASSERT_TRUE(accepted.ok()) << accepted.status();
  const absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats>
      afterStats = multiQueue.getGathererChildOutcomeStats(scatterGathererKey());
  ASSERT_TRUE(afterStats.ok()) << afterStats.status();
  EXPECT_EQ(afterStats->completedRecordedCount, 1);
}

TEST(
    DeterministicMultiQueueTest,
    test_scatterThenDequeueRejectsNegativeCapBeforeFanout) {
  DeterministicMultiQueue multiQueue;
  buildScatterGatherTopology(&multiQueue);
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-0000000003c1",
              kScatterNodeId,
              kScatterJobId,
              kScatterLeftQueueId,
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              "50000000-0000-4000-8000-0000000003c2",
              kScatterNodeId,
              kScatterJobId,
              kScatterRightQueueId,
              DeterministicMultiQueue::ConnectionType::kConsumer)
          .ok());
  const std::vector<std::string> dequeueConnectionIds = {
      "50000000-0000-4000-8000-0000000003c1",
      "50000000-0000-4000-8000-0000000003c2",
  };

  const absl::StatusOr<std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
      rejected = multiQueue.scatterThenDequeueToConsumers(
          kScatterScattererConnectionId,
          buildReplayChildren(),
          buildMasterContext(kReplayMasterMessageId),
          0,
          kNowUnixMicros,
          dequeueConnectionIds,
          -1);
  ASSERT_FALSE(rejected.ok());
  EXPECT_EQ(rejected.status().code(), absl::StatusCode::kInvalidArgument);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 0);
  EXPECT_EQ(stats->childTicketCount, 0);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> leftStats =
      multiQueue.getQueueStats(kScatterJobId, kScatterLeftQueueId);
  ASSERT_TRUE(leftStats.ok()) << leftStats.status();
  EXPECT_EQ(leftStats->totalTrackedCount, 0);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> rightStats =
      multiQueue.getQueueStats(kScatterJobId, kScatterRightQueueId);
  ASSERT_TRUE(rightStats.ok()) << rightStats.status();
  EXPECT_EQ(rightStats->totalTrackedCount, 0);

  // The rejected call left no scatter receipt, so the same scatter is still new.
  const absl::StatusOr<std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
      accepted = multiQueue.scatterThenDequeueToConsumers(
          kScatterScattererConnectionId,
          buildReplayChildren(),
          buildMasterContext(kReplayMasterMessageId),
          0,
          kNowUnixMicros,
          dequeueConnectionIds,
          0);
  ASSERT_TRUE(accepted.ok()) << accepted.status();
  EXPECT_EQ(accepted->size(), 2);
}


constexpr char kPromiseJobId[] = "10000000-0000-4000-8000-0000000000a1";
constexpr char kOtherJobId[] = "10000000-0000-4000-8000-0000000000a2";
constexpr char kNodeA1[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kNodeA2[] = "30000000-0000-4000-8000-0000000000a2";
constexpr char kNodeB1[] = "30000000-0000-4000-8000-0000000000b1";
constexpr char kNodeLoose[] = "30000000-0000-4000-8000-0000000000c1";
constexpr char kNodeOtherJob[] = "30000000-0000-4000-8000-0000000000d1";
constexpr char kConnectionA1[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kConnectionA2[] = "50000000-0000-4000-8000-0000000000a2";
constexpr char kConnectionB1[] = "50000000-0000-4000-8000-0000000000b1";
constexpr char kConnectionLoose[] = "50000000-0000-4000-8000-0000000000c1";
constexpr char kPlainQueueId[] = "20000000-0000-4000-8000-0000000000a1";
const PromiseNamespaceKey kNamespaceA{
    .jobId = kPromiseJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000a1",
};
const PromiseNamespaceKey kNamespaceB{
    .jobId = kPromiseJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000b1",
};

// One job with namespace A (nodes A1, A2), namespace B (node B1), and a node
// with no namespace. Each node has a consumer connection: A1, A2 and B1 on
// their namespace task queue, the loose node on a plain queue.
void buildPromiseTopology(DeterministicMultiQueue* multiQueue) {
  ASSERT_TRUE(multiQueue->createJobId(kPromiseJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue->createJobId(kOtherJobId, kTestConnectionIdKey).ok());
  for (const char* nodeId : {kNodeA1, kNodeA2, kNodeB1, kNodeLoose}) {
    ASSERT_TRUE(multiQueue->createNodeId(nodeId, kPromiseJobId).ok());
  }
  ASSERT_TRUE(multiQueue->createNodeId(kNodeOtherJob, kOtherJobId).ok());
  ASSERT_TRUE(
      multiQueue
          ->createPromiseNamespace(
              kNamespaceA, {kNodeA1, kNodeA2}, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createPromiseNamespace(kNamespaceB, {kNodeB1}, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createQueue(kPromiseJobId, kPlainQueueId, kPendingAckMaxDurationMillis)
          .ok());
  const auto connect = [multiQueue](
                           const char* connectionId,
                           const char* nodeId,
                           const std::string& queueId) {
    ASSERT_TRUE(
        multiQueue
            ->createConnection(
                connectionId,
                nodeId,
                kPromiseJobId,
                queueId,
                DeterministicMultiQueue::ConnectionType::kConsumer)
            .ok());
  };
  connect(kConnectionA1, kNodeA1, PromiseArena::taskQueueIdFromKey(kNamespaceA));
  connect(kConnectionA2, kNodeA2, PromiseArena::taskQueueIdFromKey(kNamespaceA));
  connect(kConnectionB1, kNodeB1, PromiseArena::taskQueueIdFromKey(kNamespaceB));
  connect(kConnectionLoose, kNodeLoose, kPlainQueueId);
}

const PromiseNode& promiseNode(
    const DeterministicMultiQueue& multiQueue,
    const PromiseNamespaceKey& namespaceKey,
    const std::string& rootId) {
  const PromiseArena* arena = multiQueue.findPromiseArena(namespaceKey);
  return arena->rootsById().at(*PackedUuid::parse(rootId)).node;
}

DeterministicMultiQueue::QueueStats taskQueueStats(
    const DeterministicMultiQueue& multiQueue,
    const PromiseNamespaceKey& namespaceKey) {
  return *multiQueue.getQueueStats(
      namespaceKey.jobId, PromiseArena::taskQueueIdFromKey(namespaceKey));
}

MultiQueuePromiseOutcome promiseValue(const std::string& bytes) {
  MultiQueuePromiseOutcome outcome;
  outcome.set_inline_bytes(bytes);
  return outcome;
}

TEST(DeterministicMultiQueueTest, test_createPromiseNamespaceRegistersTaskQueueUnderDerivedId) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const std::string expectedQueueId = deriveDeterministicCapabilityId(
      "promise_task_queue_v1",
      "job_id=10000000-0000-4000-8000-0000000000a1|"
      "namespace_id=60000000-0000-4000-8000-0000000000a1");
  EXPECT_EQ(PromiseArena::taskQueueIdFromKey(kNamespaceA), expectedQueueId);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> stats =
      multiQueue.getQueueStats(kPromiseJobId, expectedQueueId);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->totalTrackedCount, 0);
  const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
      multiQueue.resolvePromiseTaskQueueKey(kConnectionA2);
  ASSERT_TRUE(queueKey.ok()) << queueKey.status();
  EXPECT_EQ(queueKey->queueId, expectedQueueId);
}

TEST(DeterministicMultiQueueTest, test_createPromiseNamespaceIsIdempotentAndAddsNodes) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  constexpr char kReplacementNode[] = "30000000-0000-4000-8000-0000000000a3";
  ASSERT_TRUE(multiQueue.createNodeId(kReplacementNode, kPromiseJobId).ok());

  ASSERT_TRUE(
      multiQueue
          .createPromiseNamespace(
              kNamespaceA, {kReplacementNode}, kPendingAckMaxDurationMillis)
          .ok());
  EXPECT_EQ(
      multiQueue.findPromiseArena(kNamespaceA)->nodeIds(),
      (std::set<std::string>{kNodeA1, kNodeA2, kReplacementNode}));

  EXPECT_EQ(
      multiQueue
          .createPromiseNamespace(
              kNamespaceA, {kNodeA1}, kPendingAckMaxDurationMillis + 1)
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .createPromiseNamespace(kNamespaceA, {kNodeB1}, kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .createPromiseNamespace(
              kNamespaceA, {kNodeOtherJob}, kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .createPromiseNamespace(
              kNamespaceA,
              {"30000000-0000-4000-8000-0000000000ff"},
              kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.findPromiseArena(kNamespaceB)->nodeIds(),
      (std::set<std::string>{kNodeB1}));
}

TEST(DeterministicMultiQueueTest, test_promiseRootOfAnotherNamespaceIsNotFound) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_EQ(
      created->rootId,
      PromiseArena::rootIdFor(kNamespaceA, "activation-1", 0));

  // A replica of the same operator shares the namespace.
  const absl::StatusOr<PromiseResultData> replica = multiQueue.createPromise(
      kConnectionA2, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(replica.ok()) << replica.status();
  EXPECT_TRUE(replica->replayed);

  EXPECT_EQ(
      multiQueue.cancelFuture(kConnectionB1, created->rootId, "x").status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue.resolvePromiseNode(kConnectionB1, created->rootId, 0, 0)
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      multiQueue
          .createPromise(
              kConnectionLoose, "activation-1", 0, "task", std::nullopt,
              kNowUnixMicros, {})
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceA).totalTrackedCount, 1);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceB).totalTrackedCount, 0);
}

CO_TEST(DeterministicMultiQueueTest, test_deleteNodeIdRemovesNodeFromPromiseNamespace) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::Status deleted = co_await multiQueue.co_deleteNodeId(kNodeA2, true);
  CO_ASSERT_TRUE(deleted.ok()) << deleted;
  EXPECT_EQ(
      multiQueue.findPromiseArena(kNamespaceA)->nodeIds(),
      (std::set<std::string>{kNodeA1}));

  // The node id is free again: a new node with that id joins namespace B.
  CO_ASSERT_TRUE(multiQueue.createNodeId(kNodeA2, kPromiseJobId).ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createPromiseNamespace(kNamespaceB, {kNodeA2}, kPendingAckMaxDurationMillis)
          .ok());
  EXPECT_EQ(
      multiQueue.findPromiseArena(kNamespaceB)->nodeIds(),
      (std::set<std::string>{kNodeA2, kNodeB1}));

  // A namespace with no nodes stays until its job is deleted.
  CO_ASSERT_TRUE((co_await multiQueue.co_deleteNodeId(kNodeA1, true)).ok());
  CO_ASSERT_TRUE(multiQueue.findPromiseArena(kNamespaceA) != nullptr);
  EXPECT_TRUE(multiQueue.findPromiseArena(kNamespaceA)->nodeIds().empty());
}

CO_TEST(DeterministicMultiQueueTest, test_deleteJobIdDeletesPromiseNamespaces) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  CO_ASSERT_TRUE((co_await multiQueue.co_deleteJobId(kPromiseJobId, true)).ok());
  EXPECT_EQ(multiQueue.findPromiseArena(kNamespaceA), nullptr);
  EXPECT_EQ(multiQueue.findPromiseArena(kNamespaceB), nullptr);

  // The node ids no longer map to a namespace once recreated in a new job.
  CO_ASSERT_TRUE(multiQueue.createJobId(kPromiseJobId, kTestConnectionIdKey).ok());
  CO_ASSERT_TRUE(multiQueue.createNodeId(kNodeA1, kPromiseJobId).ok());
  CO_ASSERT_TRUE(
      multiQueue
          .createPromiseNamespace(kNamespaceB, {kNodeA1}, kPendingAckMaxDurationMillis)
          .ok());
}

TEST(DeterministicMultiQueueTest, test_dequeueOfTaskDeliverySetsNodeDeliveryEpoch) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();

  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue(kConnectionA1, kNowUnixMicros, 0);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(
      first->messageId, PromiseArena::taskDeliveryMessageId(created->rootId, 0));
  EXPECT_EQ(first->attemptCount, 1);
  MultiQueuePromiseTaskDelivery payload;
  ASSERT_TRUE(payload.ParseFromString(first->payload));
  EXPECT_EQ(payload.root_id(), created->rootId);
  EXPECT_EQ(payload.index(), 0);
  EXPECT_EQ(payload.task_spec(), "task");
  EXPECT_EQ(promiseNode(multiQueue, kNamespaceA, created->rootId).deliveryEpoch, 1);

  // Handler A is presumed lost; the delivery goes to handler B.
  ASSERT_TRUE(multiQueue.nack(kConnectionA1, first->messageId).ok());
  const absl::StatusOr<DeterministicQueue::Message> second =
      multiQueue.dequeue(kConnectionA2, kNowUnixMicros + 1, 0);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->attemptCount, 2);
  EXPECT_EQ(promiseNode(multiQueue, kNamespaceA, created->rootId).deliveryEpoch, 2);

  EXPECT_EQ(
      multiQueue
          .fulfillPromise(
              kConnectionA1, created->rootId, 0, 1, promiseValue("a"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  const absl::StatusOr<PromiseResultData> accepted = multiQueue.fulfillPromise(
      kConnectionA2, created->rootId, 0, 2, promiseValue("b"), {});
  ASSERT_TRUE(accepted.ok()) << accepted.status();
  EXPECT_TRUE(accepted->accepted);
}

TEST(DeterministicMultiQueueTest, test_dequeuedTaskPayloadCarriesItsRootAndTask) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kConnectionA1, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_EQ(
      delivery->messageId, PromiseArena::taskDeliveryMessageId(created->rootId, 0));
  MultiQueuePromiseTaskDelivery payload;
  ASSERT_TRUE(payload.ParseFromString(delivery->payload));
  EXPECT_EQ(payload.root_id(), created->rootId);
  EXPECT_EQ(payload.index(), 0);
  EXPECT_EQ(payload.task_spec(), "task");
}

TEST(DeterministicMultiQueueTest, test_lostAckRedeliveryOfFulfilledNodeStillReplays) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue(kConnectionA1, kNowUnixMicros, 0);
  ASSERT_TRUE(first.ok()) << first.status();
  const absl::StatusOr<PromiseResultData> accepted = multiQueue.fulfillPromise(
      kConnectionA1, created->rootId, 0, 1, promiseValue("a"), {});
  ASSERT_TRUE(accepted.ok()) << accepted.status();
  EXPECT_TRUE(accepted->accepted);

  // Handler A's ack is lost; the delivery goes to handler B.
  ASSERT_TRUE(multiQueue.nack(kConnectionA1, first->messageId).ok());
  const absl::StatusOr<DeterministicQueue::Message> second =
      multiQueue.dequeue(kConnectionA2, kNowUnixMicros + 1, 0);
  ASSERT_TRUE(second.ok()) << second.status();
  EXPECT_EQ(second->attemptCount, 2);
  EXPECT_EQ(promiseNode(multiQueue, kNamespaceA, created->rootId).deliveryEpoch, 1);

  // Handler A retries after a lost response and is told it was replayed.
  const absl::StatusOr<PromiseResultData> retried = multiQueue.fulfillPromise(
      kConnectionA1, created->rootId, 0, 1, promiseValue("a"), {});
  ASSERT_TRUE(retried.ok()) << retried.status();
  EXPECT_FALSE(retried->accepted);
  EXPECT_TRUE(retried->replayed);
  const absl::StatusOr<PromiseResultData> fromB = multiQueue.fulfillPromise(
      kConnectionA2, created->rootId, 0, 2, promiseValue("b"), {});
  ASSERT_TRUE(fromB.ok()) << fromB.status();
  EXPECT_FALSE(fromB->accepted);
  EXPECT_TRUE(fromB->replayed);
  EXPECT_EQ(
      promiseNode(multiQueue, kNamespaceA, created->rootId).outcome->inline_bytes(),
      "a");
}

TEST(DeterministicMultiQueueTest, test_deleteQueueRejectsPromiseNamespaceTaskQueue) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(kNamespaceA);
  const absl::Status deleted = multiQueue.deleteQueue(kPromiseJobId, taskQueueId);
  EXPECT_EQ(deleted.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(deleted.message().find(kNamespaceA.namespaceId), std::string::npos)
      << deleted;
  EXPECT_TRUE(multiQueue.getQueueStats(kPromiseJobId, taskQueueId).ok());
  EXPECT_NE(multiQueue.findPromiseArena(kNamespaceA), nullptr);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  EXPECT_TRUE(created.ok()) << created.status();

  // A plain queue of the same job is still deleted.
  EXPECT_TRUE(multiQueue.deleteQueue(kPromiseJobId, kPlainQueueId).ok());
  EXPECT_EQ(
      multiQueue.getQueueStats(kPromiseJobId, kPlainQueueId).status().code(),
      absl::StatusCode::kNotFound);
}

CO_TEST(DeterministicMultiQueueTest, test_deadlineDropFailsOnlyPendingPromiseRoots) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const int64_t deadline = kNowUnixMicros + 10;
  const absl::StatusOr<PromiseResultData> fulfilledRoot = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", deadline, kNowUnixMicros, {});
  CO_ASSERT_TRUE(fulfilledRoot.ok()) << fulfilledRoot.status();
  const absl::StatusOr<PromiseResultData> pendingRoot = multiQueue.createPromise(
      kConnectionA1, "activation-2", 0, "task", deadline, kNowUnixMicros, {});
  CO_ASSERT_TRUE(pendingRoot.ok()) << pendingRoot.status();

  // The first root is handed out and fulfilled; its delivery is not acked.
  const absl::StatusOr<DeterministicQueue::Message> rootDelivery =
      multiQueue.dequeue(kConnectionA1, kNowUnixMicros, 0);
  CO_ASSERT_TRUE(rootDelivery.ok()) << rootDelivery.status();
  CO_ASSERT_TRUE(
      multiQueue
          .fulfillPromise(
              kConnectionA1, fulfilledRoot->rootId, 0, 1, promiseValue("v"), {})
          .ok());

  // Past the deadline: the dequeue drops the second root.
  const absl::StatusOr<DeterministicQueue::Message> late =
      multiQueue.dequeue(kConnectionA1, deadline, 0);
  EXPECT_EQ(late.status().code(), absl::StatusCode::kNotFound);
  const PromiseNode& droppedRoot =
      promiseNode(multiQueue, kNamespaceA, pendingRoot->rootId);
  EXPECT_EQ(droppedRoot.state, PromiseNodeState::kFulfilledError);
  CO_ASSERT_TRUE(droppedRoot.outcome.has_value());
  EXPECT_EQ(droppedRoot.outcome->error_kind(), MultiQueuePromiseErrorKind::DROPPED);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceA).expiredDropCount, 1);

  // The fulfilled root's own delivery expires in nackExpired and is dropped,
  // but the root already made its one transition.
  const std::string before =
      multiQueue.findPromiseArena(kNamespaceA)->debugString();
  const absl::StatusOr<uint64_t> nacked = co_await multiQueue.co_nackExpired(
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli));
  CO_ASSERT_TRUE(nacked.ok()) << nacked.status();
  EXPECT_EQ(*nacked, 0);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceA).expiredDropCount, 2);
  EXPECT_EQ(multiQueue.findPromiseArena(kNamespaceA)->debugString(), before);
  EXPECT_EQ(
      promiseNode(multiQueue, kNamespaceA, fulfilledRoot->rootId).state,
      PromiseNodeState::kFulfilledValue);
  const absl::StatusOr<PromiseResultData> resolved = multiQueue.resolvePromiseNode(
      kConnectionA2, fulfilledRoot->rootId, 0, 1);
  CO_ASSERT_TRUE(resolved.ok()) << resolved.status();
  EXPECT_TRUE(resolved->ready);
}

TEST(DeterministicMultiQueueTest, test_attemptCapDropFailsPendingRoot) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  constexpr int32_t kCap = 1;
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue(kConnectionA2, kNowUnixMicros + 1, kCap);
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->messageId, PromiseArena::taskDeliveryMessageId(created->rootId, 0));
  ASSERT_TRUE(multiQueue.nack(kConnectionA2, first->messageId).ok());

  // The redelivery is over the cap: the root fails in the same call, and the
  // queue has nothing live to hand out.
  const absl::StatusOr<DeterministicQueue::Message> capped =
      multiQueue.dequeue(kConnectionA2, kNowUnixMicros + 2, kCap);
  EXPECT_EQ(capped.status().code(), absl::StatusCode::kNotFound);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceA).readyCount, 0);
  const PromiseNode& root = promiseNode(multiQueue, kNamespaceA, created->rootId);
  EXPECT_EQ(root.state, PromiseNodeState::kFulfilledError);
  EXPECT_EQ(root.outcome->error_kind(), MultiQueuePromiseErrorKind::DROPPED);
  EXPECT_EQ(root.deliveryEpoch, 1);
  EXPECT_EQ(taskQueueStats(multiQueue, kNamespaceA).attemptCapDropCount, 1);
}

TEST(DeterministicMultiQueueTest, test_parallelCompletionInTwoOrdersYieldsSameArena) {
  const auto runInOrder = [](const std::vector<uint32_t>& completionOrder) {
    DeterministicMultiQueue multiQueue;
    buildPromiseTopology(&multiQueue);
    std::vector<std::string> rootIds;
    for (uint32_t ordinal = 0; ordinal < 3; ++ordinal) {
      const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
          kConnectionA1,
          "activation-1",
          ordinal,
          absl::StrCat("task-", ordinal),
          std::nullopt,
          kNowUnixMicros,
          {});
      EXPECT_TRUE(created.ok()) << created.status();
      rootIds.push_back(created->rootId);
    }
    for (int i = 0; i < 3; ++i) {
      EXPECT_TRUE(multiQueue.dequeue(kConnectionA2, kNowUnixMicros + 1 + i, 0).ok());
    }
    for (const uint32_t ordinal : completionOrder) {
      const absl::StatusOr<PromiseResultData> fulfilled = multiQueue.fulfillPromise(
          kConnectionA2,
          rootIds[ordinal],
          0,
          1,
          promiseValue(absl::StrCat("value-", ordinal)),
          {});
      EXPECT_TRUE(fulfilled.ok()) << fulfilled.status();
    }
    const DeterministicMultiQueue::QueueStats stats =
        taskQueueStats(multiQueue, kNamespaceA);
    return absl::StrCat(
        multiQueue.findPromiseArena(kNamespaceA)->debugString(),
        "queue tracked=",
        stats.totalTrackedCount,
        " ready=",
        stats.readyCount);
  };
  const std::string forward = runInOrder({0, 1, 2});
  const std::string reversed = runInOrder({2, 0, 1});
  EXPECT_EQ(forward, reversed);
  EXPECT_NE(forward.find("queue tracked=3 ready=0"), std::string::npos) << forward;
}

constexpr char kTaskQueueProducer[] = "50000000-0000-4000-8000-0000000000e1";

TEST(DeterministicMultiQueueTest, test_createConnectionRejectsProducerOnPromiseTaskQueue) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const absl::Status rejected = multiQueue.createConnection(
      kTaskQueueProducer,
      kNodeLoose,
      kPromiseJobId,
      PromiseArena::taskQueueIdFromKey(kNamespaceA),
      DeterministicMultiQueue::ConnectionType::kProducer);
  EXPECT_EQ(rejected.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(rejected.message().find(kNamespaceA.namespaceId), std::string::npos)
      << rejected;
  EXPECT_FALSE(multiQueue.resolveConnectionQueueKey(kTaskQueueProducer).ok());

  // A producer on a plain queue of the same job is still bound.
  EXPECT_TRUE(
      multiQueue
          .createConnection(
              kTaskQueueProducer,
              kNodeLoose,
              kPromiseJobId,
              kPlainQueueId,
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());
}

TEST(DeterministicMultiQueueTest, test_createPromiseNamespaceRefusesTaskQueueIdInUse) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const PromiseNamespaceKey namespaceC{
      .jobId = kPromiseJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000000c1",
  };
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(namespaceC);
  // A plain queue with the derived id gets a producer before namespace C is
  // created.
  ASSERT_TRUE(
      multiQueue
          .createQueue(kPromiseJobId, taskQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createConnection(
              kTaskQueueProducer,
              kNodeLoose,
              kPromiseJobId,
              taskQueueId,
              DeterministicMultiQueue::ConnectionType::kProducer)
          .ok());

  const absl::Status refused = multiQueue.createPromiseNamespace(
      namespaceC, {kNodeLoose}, kPendingAckMaxDurationMillis);
  EXPECT_EQ(refused.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(refused.message().find("already in use"), std::string::npos)
      << refused;
  EXPECT_EQ(multiQueue.findPromiseArena(namespaceC), nullptr);
  EXPECT_EQ(
      multiQueue
          .createPromise(
              kConnectionLoose, "activation-1", 0, "task", std::nullopt,
              kNowUnixMicros, {})
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  // The queue is still a plain queue: its producer enqueues.
  const std::string messageId = "40000000-0000-4000-8000-0000000000c1";
  EXPECT_TRUE(
      multiQueue.enqueue(kTaskQueueProducer, buildMessage(messageId, "plain"))
          .ok());

  // A repeat call for an existing namespace still finds its own queue.
  EXPECT_TRUE(
      multiQueue
          .createPromiseNamespace(
              kNamespaceA, {kNodeA1}, kPendingAckMaxDurationMillis)
          .ok());
}

TEST(DeterministicMultiQueueTest, test_createPromiseNamespaceRequiresLowercaseNamespaceId) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const PromiseNamespaceKey namespaceC{
      .jobId = kPromiseJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000000c1",
  };

  // Job and node ids get the createJobId and createNodeId check: text that is
  // not a UUID is InvalidArgument.
  const absl::Status badNode = multiQueue.createPromiseNamespace(
      namespaceC, {"not-a-uuid"}, kPendingAckMaxDurationMillis);
  EXPECT_EQ(badNode.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_NE(badNode.message().find("node_id"), std::string::npos) << badNode;
  EXPECT_EQ(multiQueue.findPromiseArena(namespaceC), nullptr);
  const absl::Status badJob = multiQueue.createPromiseNamespace(
      PromiseNamespaceKey{
          .jobId = "not-a-uuid",
          .namespaceId = namespaceC.namespaceId,
      },
      {kNodeLoose},
      kPendingAckMaxDurationMillis);
  EXPECT_EQ(badJob.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_NE(badJob.message().find("job_id"), std::string::npos) << badJob;

  // A job and node registered in uppercase can form a namespace, as
  // createJobId and createNodeId accept them.
  const std::string upperJobId = "10000000-0000-4000-8000-0000000000A3";
  const std::string upperNodeId = "30000000-0000-4000-8000-0000000000E1";
  ASSERT_TRUE(multiQueue.createJobId(upperJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createNodeId(upperNodeId, upperJobId).ok());
  const PromiseNamespaceKey upperJobNamespace{
      .jobId = upperJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000000e1",
  };
  const absl::Status upperJobAndNode = multiQueue.createPromiseNamespace(
      upperJobNamespace, {upperNodeId}, kPendingAckMaxDurationMillis);
  ASSERT_TRUE(upperJobAndNode.ok()) << upperJobAndNode;
  EXPECT_EQ(
      multiQueue.findPromiseArena(upperJobNamespace)->nodeIds(),
      (std::set<std::string>{upperNodeId}));

  const absl::Status upperNamespace = multiQueue.createPromiseNamespace(
      PromiseNamespaceKey{
          .jobId = kPromiseJobId,
          .namespaceId = "60000000-0000-4000-8000-0000000000C1",
      },
      {kNodeLoose},
      kPendingAckMaxDurationMillis);
  EXPECT_EQ(upperNamespace.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_NE(upperNamespace.message().find("namespace_id"), std::string::npos)
      << upperNamespace;
  EXPECT_EQ(multiQueue.findPromiseArena(namespaceC), nullptr);

  const absl::Status lower = multiQueue.createPromiseNamespace(
      namespaceC, {kNodeLoose}, kPendingAckMaxDurationMillis);
  ASSERT_TRUE(lower.ok()) << lower;
  EXPECT_EQ(
      multiQueue.findPromiseArena(namespaceC)->nodeIds(),
      (std::set<std::string>{kNodeLoose}));
}

TEST(DeterministicMultiQueueTest, test_scatterRefusesChildTargetThatIsPromiseTaskQueue) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId(kScatterJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createNodeId(kScatterNodeId, kScatterJobId).ok());
  const PromiseNamespaceKey namespaceKey{
      .jobId = kScatterJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000002a1",
  };
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(namespaceKey);
  ASSERT_TRUE(
      multiQueue
          .createQueue(kScatterJobId, kScatterRightQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createGatherer(
              scatterGathererKey(),
              {"left", "right"},
              1200,
              kPendingAckMaxDurationMillis)
          .ok());
  // The scatterer names the task queue id before the namespace exists, so
  // createScatterer cannot refuse it; the scatter is refused.
  ASSERT_TRUE(
      multiQueue
          .createScatterer(
              scatterScattererKey(),
              scatterGathererKey(),
              {
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "left",
                      .childLinkRef = taskQueueId,
                  },
                  DeterministicMultiQueue::ScatterSubportBinding{
                      .subportName = "right",
                      .childLinkRef = kScatterRightQueueId,
                  },
              },
              1200)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createPromiseNamespace(
              namespaceKey, {kScatterNodeId}, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createScattererConnection(kScatterScattererConnectionId, kScatterNodeId, scatterScattererKey())
          .ok());

  const absl::Status mapped = multiQueue.scatter(
      kScatterScattererConnectionId,
      buildChildMessages(
          "41000000-0000-4000-8000-0000000002a1",
          "71000000-0000-4000-8000-0000000002a1",
          "41000000-0000-4000-8000-0000000002a2",
          "71000000-0000-4000-8000-0000000002a2"),
      buildMasterContext("40000000-0000-4000-8000-0000000002a1"),
      0,
      kNowUnixMicros);
  EXPECT_EQ(mapped.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(mapped.message().find(namespaceKey.namespaceId), std::string::npos)
      << mapped;
  EXPECT_EQ(taskQueueStats(multiQueue, namespaceKey).totalTrackedCount, 0);
  EXPECT_EQ(
      multiQueue.getQueueStats(kScatterJobId, kScatterRightQueueId)->totalTrackedCount,
      0);
  const absl::StatusOr<DeterministicMultiQueue::GathererTicketStats> stats =
      multiQueue.getGathererTicketStats(scatterGathererKey());
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->parentTicketCount, 0);
  EXPECT_EQ(stats->childTicketCount, 0);
}

TEST(DeterministicMultiQueueTest, test_createConnectionRequiresNamespaceNodeForTaskQueueConsumer) {
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(kNamespaceA);
  constexpr char kLooseConsumer[] = "50000000-0000-4000-8000-0000000000e2";
  constexpr char kB1Consumer[] = "50000000-0000-4000-8000-0000000000e3";

  // A node of the same job with no namespace cannot consume task deliveries.
  const absl::Status loose = multiQueue.createConnection(
      kLooseConsumer,
      kNodeLoose,
      kPromiseJobId,
      taskQueueId,
      DeterministicMultiQueue::ConnectionType::kConsumer);
  EXPECT_EQ(loose.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(loose.message().find(kNamespaceA.namespaceId), std::string::npos)
      << loose;
  EXPECT_FALSE(multiQueue.resolveConnectionQueueKey(kLooseConsumer).ok());

  // A node of another namespace of the same job cannot either.
  const absl::Status otherNamespace = multiQueue.createConnection(
      kB1Consumer,
      kNodeB1,
      kPromiseJobId,
      taskQueueId,
      DeterministicMultiQueue::ConnectionType::kConsumer);
  EXPECT_EQ(otherNamespace.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_FALSE(multiQueue.resolveConnectionQueueKey(kB1Consumer).ok());

  // A node of the namespace can, and takes the task delivery.
  const absl::Status member = multiQueue.createConnection(
      kLooseConsumer,
      kNodeA2,
      kPromiseJobId,
      taskQueueId,
      DeterministicMultiQueue::ConnectionType::kConsumer);
  ASSERT_TRUE(member.ok()) << member;
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kLooseConsumer, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_EQ(
      delivery->messageId,
      PromiseArena::taskDeliveryMessageId(created->rootId, 0));
}

TEST(DeterministicMultiQueueTest, test_createScattererRefusesChildLinkThatIsPromiseTaskQueue) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(multiQueue.createJobId(kScatterJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue.createNodeId(kScatterNodeId, kScatterJobId).ok());
  const PromiseNamespaceKey namespaceKey{
      .jobId = kScatterJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000002b1",
  };
  ASSERT_TRUE(
      multiQueue
          .createPromiseNamespace(
              namespaceKey, {kScatterNodeId}, kPendingAckMaxDurationMillis)
          .ok());
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(namespaceKey);
  ASSERT_TRUE(
      multiQueue
          .createQueue(kScatterJobId, kScatterRightQueueId, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          .createGatherer(
              scatterGathererKey(),
              {"left", "right"},
              1200,
              kPendingAckMaxDurationMillis)
          .ok());
  const auto bindings = [](const std::string& leftChildLinkRef) {
    return std::vector<DeterministicMultiQueue::ScatterSubportBinding>{
        DeterministicMultiQueue::ScatterSubportBinding{
            .subportName = "left",
            .childLinkRef = leftChildLinkRef,
        },
        DeterministicMultiQueue::ScatterSubportBinding{
            .subportName = "right",
            .childLinkRef = kScatterRightQueueId,
        },
    };
  };

  const absl::Status refused = multiQueue.createScatterer(
      scatterScattererKey(), scatterGathererKey(), bindings(taskQueueId), 1200);
  EXPECT_EQ(refused.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(refused.message().find("only the namespace enqueues on it"), std::string::npos)
      << refused;
  EXPECT_NE(refused.message().find(namespaceKey.namespaceId), std::string::npos)
      << refused;
  // The scatterer was not created: a scatterer connection to it is NotFound.
  EXPECT_FALSE(
      multiQueue
          .createScattererConnection(kScatterScattererConnectionId, kScatterNodeId, scatterScattererKey())
          .ok());

  // The same scatterer with a plain queue as its child link is created.
  ASSERT_TRUE(
      multiQueue
          .createQueue(kScatterJobId, kScatterLeftQueueId, kPendingAckMaxDurationMillis)
          .ok());
  const absl::Status created = multiQueue.createScatterer(
      scatterScattererKey(), scatterGathererKey(), bindings(kScatterLeftQueueId), 1200);
  EXPECT_TRUE(created.ok()) << created;
}

/** Restores the reclaimed root tombstone capacity after one test. */
class ScopedReclaimedRootCapacity {
 public:
  explicit ScopedReclaimedRootCapacity(const int32_t capacity)
      : previousCapacity_(
            FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity) {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = capacity;
  }
  ~ScopedReclaimedRootCapacity() {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity =
        previousCapacity_;
  }
  ScopedReclaimedRootCapacity(const ScopedReclaimedRootCapacity&) = delete;
  ScopedReclaimedRootCapacity& operator=(const ScopedReclaimedRootCapacity&) =
      delete;

 private:
  int32_t previousCapacity_;
};

// Retires and reclaims a root of namespace A. The multi-queue has no reclaim
// command yet, so this calls the arena directly; the multi-queue owns the
// arena as a non-const value.
void retireAndReclaimInNamespaceA(
    DeterministicMultiQueue* multiQueue,
    const std::string& rootId) {
  ASSERT_TRUE(multiQueue->retireFuture(kConnectionA1, rootId).ok());
  PromiseArena* const arena =
      const_cast<PromiseArena*>(multiQueue->findPromiseArena(kNamespaceA));
  const absl::Status reclaimed = arena->reclaimRoot(rootId);
  ASSERT_TRUE(reclaimed.ok()) << reclaimed;
}

// Runs a root with no task to completion and reclaims it. With a reclaimed
// root capacity of 1, this removes the root reclaimed before it from the
// arena tombstones, while the task queue tombstones still hold its ids.
void pushPastReclaimedRootHorizon(
    DeterministicMultiQueue* multiQueue,
    const std::string& activationId) {
  const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
      kConnectionA1, activationId, 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_TRUE(
      multiQueue
          ->fulfillPromise(
              kConnectionA1, created->rootId, 0, 0, promiseValue("v"), {})
          .ok());
  retireAndReclaimInNamespaceA(multiQueue, created->rootId);
}

// Hands out the next task of namespace A to the A2 handler, which completes
// the node and acks the delivery. The acked id stays in the queue tombstones.
void runNextTaskInNamespaceA(
    DeterministicMultiQueue* multiQueue,
    const std::string& rootId,
    const uint32_t expectedIndex,
    const int64_t nowUnixMicros) {
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue->dequeue(kConnectionA2, nowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  ASSERT_EQ(
      delivery->messageId,
      PromiseArena::taskDeliveryMessageId(rootId, expectedIndex));
  const absl::StatusOr<PromiseResultData> fulfilled = multiQueue->fulfillPromise(
      kConnectionA2, rootId, expectedIndex, 1, promiseValue("earlier"), {});
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  ASSERT_TRUE(fulfilled->accepted);
  ASSERT_TRUE(multiQueue->ack(kConnectionA2, delivery->messageId).ok());
}

// First incarnation of root ("activation-1", 0): its root task is delivered,
// run, and acked, and the root is reclaimed and forgotten by the arena.
void runAndForgetRootTaskOfActivation1(DeterministicMultiQueue* multiQueue) {
  const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  runNextTaskInNamespaceA(multiQueue, created->rootId, 0, kNowUnixMicros);
  retireAndReclaimInNamespaceA(multiQueue, created->rootId);
  pushPastReclaimedRootHorizon(multiQueue, "horizon-1");
  ASSERT_EQ(
      multiQueue->retireFuture(kConnectionA1, created->rootId).status().code(),
      absl::StatusCode::kNotFound);
  // The arena has neither the root nor its tombstone.
  const PromiseArena* const arena = multiQueue->findPromiseArena(kNamespaceA);
  ASSERT_FALSE(
      arena->rootsById().contains(*PackedUuid::parse(created->rootId)));
  ASSERT_EQ(arena->debugString().find(created->rootId), std::string::npos)
      << arena->debugString();
}

TEST(DeterministicMultiQueueTest, test_createWithUsedTaskIdIsObsoleteAndChangesNothing) {
  const ScopedReclaimedRootCapacity capacity(1);
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  runAndForgetRootTaskOfActivation1(&multiQueue);
  const std::string rootId =
      PromiseArena::rootIdFor(kNamespaceA, "activation-1", 0);
  const std::string before =
      multiQueue.findPromiseArena(kNamespaceA)->debugString();
  const uint64_t trackedBefore =
      taskQueueStats(multiQueue, kNamespaceA).totalTrackedCount;

  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros, {});
  EXPECT_TRUE(multiQueue.findPromiseArena(kNamespaceA)->rootsById().empty());
  EXPECT_EQ(multiQueue.findPromiseArena(kNamespaceA)->debugString(), before);
  EXPECT_EQ(
      taskQueueStats(multiQueue, kNamespaceA).totalTrackedCount, trackedBefore);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_TRUE(created->obsolete);
  EXPECT_EQ(created->rootId, rootId);
}

TEST(DeterministicMultiQueueTest, test_createWithUsedTaskIdAtQuotaIsObsoleteNotExhausted) {
  const ScopedReclaimedRootCapacity capacity(1);
  DeterministicMultiQueue multiQueue;
  buildPromiseTopology(&multiQueue);
  runAndForgetRootTaskOfActivation1(&multiQueue);
  const PromiseLimits oneLiveRoot{.maxLiveRootsPerNamespace = 1};
  ASSERT_TRUE(
      multiQueue
          .createPromise(
              kConnectionA1, "activation-2", 0, "", std::nullopt,
              kNowUnixMicros, oneLiveRoot)
          .ok());
  ASSERT_EQ(
      multiQueue
          .createPromise(
              kConnectionA1, "activation-3", 0, "", std::nullopt,
              kNowUnixMicros, oneLiveRoot)
          .status()
          .code(),
      absl::StatusCode::kResourceExhausted);
  const std::string before =
      multiQueue.findPromiseArena(kNamespaceA)->debugString();

  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA1, "activation-1", 0, "task", std::nullopt, kNowUnixMicros,
      oneLiveRoot);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_TRUE(created->obsolete);
  EXPECT_EQ(multiQueue.findPromiseArena(kNamespaceA)->debugString(), before);
}

// ---------------------------------------------------------------------------
// Changed roots collected from flagged arenas only (Promise state design §4,
// §7). The job has many namespaces, each with one node and one task
// consumer; the tests count the arenas a collection visits, never time.
// A second job, built the same way, is the one that survives a delete.

constexpr char kManyJobId[] = "10000000-0000-4000-8000-0000000000f1";
constexpr char kSecondJobId[] = "10000000-0000-4000-8000-0000000000f2";
constexpr int kManyNamespaceCount = 60;
// Ids of the second job's namespaces, nodes and connections start here.
constexpr int kSecondJobIdOffset = 1000;

const char* manyJobId(const int job) {
  return job == 0 ? kManyJobId : kSecondJobId;
}

PromiseNamespaceKey manyNamespace(const int i, const int job = 0) {
  return PromiseNamespaceKey{
      .jobId = manyJobId(job),
      .namespaceId = absl::StrFormat(
          "60000000-0000-4000-8000-%012d", i + job * kSecondJobIdOffset),
  };
}

std::string manyNode(const int i, const int job = 0) {
  return absl::StrFormat(
      "30000000-0000-4000-8000-%012d", i + job * kSecondJobIdOffset);
}

std::string manyConnection(const int i, const int job = 0) {
  return absl::StrFormat(
      "50000000-0000-4000-8000-%012d", i + job * kSecondJobIdOffset);
}

void buildManyNamespaces(
    DeterministicMultiQueue* multiQueue,
    const int job = 0) {
  const char* const jobId = manyJobId(job);
  ASSERT_TRUE(multiQueue->createJobId(jobId, kTestConnectionIdKey).ok());
  for (int i = 0; i < kManyNamespaceCount; ++i) {
    ASSERT_TRUE(multiQueue->createNodeId(manyNode(i, job), jobId).ok());
    ASSERT_TRUE(multiQueue
                    ->createPromiseNamespace(
                        manyNamespace(i, job),
                        {manyNode(i, job)},
                        kPendingAckMaxDurationMillis)
                    .ok());
    ASSERT_TRUE(multiQueue
                    ->createConnection(
                        manyConnection(i, job),
                        manyNode(i, job),
                        jobId,
                        PromiseArena::taskQueueIdFromKey(manyNamespace(i, job)),
                        DeterministicMultiQueue::ConnectionType::kConsumer)
                    .ok());
  }
  // Creating namespaces changes no root.
  EXPECT_TRUE(multiQueue->takeChangedPromiseRootIds().empty());
  EXPECT_EQ(multiQueue->lastChangedRootArenaVisitCount(), 0);
}

std::string createManyRoot(
    DeterministicMultiQueue* multiQueue,
    const int i,
    const std::string& activationId,
    const int job = 0) {
  const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
      manyConnection(i, job), activationId, 0, "task", std::nullopt,
      kNowUnixMicros, PromiseLimits{});
  EXPECT_TRUE(created.ok()) << created.status();
  EXPECT_FALSE(created->replayed);
  return created->rootId;
}

std::vector<std::string> sortedIds(std::vector<std::string> ids) {
  std::sort(ids.begin(), ids.end());
  return ids;
}

// The second job, with roots in some of its namespaces, collected.
void buildSurvivingJob(DeterministicMultiQueue* multiQueue) {
  buildManyNamespaces(multiQueue, 1);
  for (const int i : {4, 17, 44}) {
    createManyRoot(multiQueue, i, "activation-1", 1);
  }
  multiQueue->takeChangedPromiseRootIds();
}

// Every arena of the second job is still in the multi-queue.
void expectSurvivingJobArenas(const DeterministicMultiQueue& multiQueue) {
  for (int i = 0; i < kManyNamespaceCount; ++i) {
    EXPECT_NE(multiQueue.findPromiseArena(manyNamespace(i, 1)), nullptr) << i;
  }
}

TEST(DeterministicMultiQueueTest, test_changedRootsVisitOnlyTheFlaggedArenas) {
  DeterministicMultiQueue multiQueue;
  buildManyNamespaces(&multiQueue);

  // An entry that changes a root in one arena of sixty visits one.
  const std::string rootId = createManyRoot(&multiQueue, 7, "activation-1");
  EXPECT_EQ(
      multiQueue.takeChangedPromiseRootIds(),
      std::vector<std::string>{rootId});
  EXPECT_EQ(multiQueue.lastChangedRootArenaVisitCount(), 1);

  // An entry that changes roots in two arenas visits two: CreateCall makes
  // the CALL root in the caller namespace and the SERVICE root in the
  // callee namespace. The ordinal is picked so that the caller, flagged
  // first, sorts after the callee: the result is sorted, not flag order.
  const PromiseNamespaceKey caller = manyNamespace(3);
  const PromiseNamespaceKey callee = manyNamespace(40);
  ASSERT_TRUE(multiQueue
                  .registerCallLink(
                      kManyJobId,
                      "caller.ask->callee.svc",
                      callee.namespaceId,
                      "svc",
                      {caller.namespaceId},
                      kPendingAckMaxDurationMillis)
                  .ok());
  constexpr char kCallerProducer[] = "50000000-0000-4000-8000-0000000000c3";
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      kCallerProducer,
                      manyNode(3),
                      kManyJobId,
                      PromiseArena::callQueueIdFor(callee, "svc"),
                      DeterministicMultiQueue::ConnectionType::kProducer)
                  .ok());
  EXPECT_TRUE(multiQueue.takeChangedPromiseRootIds().empty());
  uint32_t ordinal = 0;
  while (PromiseArena::callRootIdFor(caller, "activation-call", ordinal) <
         PromiseArena::serviceRootIdFor(
             callee,
             PromiseArena::callRootIdFor(caller, "activation-call", ordinal))) {
    ++ordinal;
  }
  const absl::StatusOr<PromiseResultData> called = multiQueue.createCall(
      kCallerProducer, "activation-call", ordinal, "request", std::nullopt,
      kNowUnixMicros, PromiseLimits{});
  ASSERT_TRUE(called.ok()) << called.status();
  const std::string callerRootId = called->rootId;
  const std::string calleeRootId =
      PromiseArena::serviceRootIdFor(callee, callerRootId);
  EXPECT_EQ(
      multiQueue.takeChangedPromiseRootIds(),
      (std::vector<std::string>{calleeRootId, callerRootId}));
  EXPECT_EQ(multiQueue.lastChangedRootArenaVisitCount(), 2);

  // An entry that touches no root visits none: a replayed create.
  const absl::StatusOr<PromiseResultData> replayed = multiQueue.createPromise(
      manyConnection(7), "activation-1", 0, "task", std::nullopt,
      kNowUnixMicros, PromiseLimits{});
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_TRUE(multiQueue.takeChangedPromiseRootIds().empty());
  EXPECT_EQ(multiQueue.lastChangedRootArenaVisitCount(), 0);
}

TEST(DeterministicMultiQueueTest, test_deletedJobReportsEveryRootOnceAndSorted) {
  DeterministicMultiQueue multiQueue;
  buildManyNamespaces(&multiQueue);
  buildSurvivingJob(&multiQueue);
  std::vector<std::string> rootIds;
  for (const int i : {2, 11, 29, 58}) {
    for (const char* activationId : {"activation-1", "activation-2"}) {
      rootIds.push_back(createManyRoot(&multiQueue, i, activationId));
    }
  }
  multiQueue.takeChangedPromiseRootIds();

  // DeleteJobId flags each arena with roots and deletes it in the same
  // entry: every root is reported once, sorted, and none of the second
  // job's surviving arenas is visited.
  ASSERT_TRUE(
      folly::coro::blockingWait(multiQueue.co_deleteJobId(kManyJobId, true))
          .ok());
  EXPECT_EQ(multiQueue.takeChangedPromiseRootIds(), sortedIds(rootIds));
  expectSurvivingJobArenas(multiQueue);
  EXPECT_EQ(multiQueue.lastChangedRootArenaVisitCount(), 0);
  EXPECT_TRUE(multiQueue.takeChangedPromiseRootIds().empty());
}

TEST(DeterministicMultiQueueTest, test_rootFlaggedThenDeletedIsReportedOnce) {
  DeterministicMultiQueue multiQueue;
  buildManyNamespaces(&multiQueue);
  buildSurvivingJob(&multiQueue);
  const std::string kept = createManyRoot(&multiQueue, 5, "activation-1");
  multiQueue.takeChangedPromiseRootIds();

  // The arena is flagged by a new root, then its job is deleted before the
  // roots are collected: both roots once, the flagged arena not visited.
  const std::string flagged = createManyRoot(&multiQueue, 5, "activation-2");
  ASSERT_TRUE(
      folly::coro::blockingWait(multiQueue.co_deleteJobId(kManyJobId, true))
          .ok());
  EXPECT_EQ(
      multiQueue.takeChangedPromiseRootIds(),
      sortedIds({kept, flagged}));
  expectSurvivingJobArenas(multiQueue);
  EXPECT_EQ(multiQueue.lastChangedRootArenaVisitCount(), 0);
}

TEST(DeterministicMultiQueueTest, test_restoredArenasFlagTheirChangedRoots) {
  DeterministicMultiQueue source;
  buildManyNamespaces(&source);
  createManyRoot(&source, 12, "activation-1");
  source.takeChangedPromiseRootIds();
  const MultiQueueSnapshotState snapshot =
      folly::coro::blockingWait(source.co_buildSnapshotState()).value();

  DeterministicMultiQueue restored;
  ASSERT_TRUE(
      folly::coro::blockingWait(restored.co_restoreSnapshotState(snapshot))
          .ok());
  EXPECT_TRUE(restored.takeChangedPromiseRootIds().empty());
  EXPECT_EQ(restored.lastChangedRootArenaVisitCount(), 0);

  const std::string rootId = createManyRoot(&restored, 33, "activation-1");
  EXPECT_EQ(
      restored.takeChangedPromiseRootIds(),
      std::vector<std::string>{rootId});
  EXPECT_EQ(restored.lastChangedRootArenaVisitCount(), 1);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
