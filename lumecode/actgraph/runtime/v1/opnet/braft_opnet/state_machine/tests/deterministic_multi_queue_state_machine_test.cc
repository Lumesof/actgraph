#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <tuple>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kTestConnectionIdKey =
    "0123456789abcdef0123456789abcdef";

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kMicrosPerMilli = 1000;
constexpr int64_t kNowUnixMicros = 1000000;
std::string gathererDeliveryQueueIdFromKey(
    const std::string& jobId,
    const std::string& gathererId) {
  return DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
      DeterministicMultiQueue::GathererKey{
          .jobId = jobId,
          .gathererId = gathererId,
      });
}

absl::StatusOr<MultiQueueResult> applyAndGetResult(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
      stateMachine->apply(command, 0);
  if (!applied.ok()) {
    return applied.status();
  }
  const auto* typedResult = dynamic_cast<const MultiQueueResult*>(applied->get());
  if (typedResult == nullptr) {
    return absl::InternalError("apply returned non-MultiQueueResult payload");
  }
  return *typedResult;
}

void createGathererDeliveryConsumer(
    DeterministicMultiQueueStateMachine* stateMachine,
    const std::string& nodeId,
    const std::string& connectionId,
    const std::string& jobId,
    const std::string& gathererId) {
  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id(nodeId);
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id(jobId);
  ASSERT_TRUE(applyAndGetResult(stateMachine, createConsumerNodeCommand).ok());

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id(connectionId);
  createConsumerCommand.mutable_create_connection()->set_node_id(nodeId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      jobId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      gathererDeliveryQueueIdFromKey(jobId, gathererId));
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(stateMachine, createConsumerCommand).ok());
}

void createScattererConnection(
    DeterministicMultiQueueStateMachine* stateMachine,
    const std::string& nodeId,
    const std::string& connectionId,
    const std::string& jobId,
    const std::string& scattererId) {
  MultiQueueCommand createScattererConnectionCommand;
  createScattererConnectionCommand.mutable_create_connection()->set_connection_id(
      connectionId);
  createScattererConnectionCommand.mutable_create_connection()->set_node_id(nodeId);
  createScattererConnectionCommand.mutable_create_connection()->mutable_scatterer_key()->set_job_id(
      jobId);
  createScattererConnectionCommand.mutable_create_connection()->mutable_scatterer_key()->set_scatterer_id(
      scattererId);
  createScattererConnectionCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::SCATTERER);
  const absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(stateMachine, createScattererConnectionCommand);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
}

QueueMessage buildQueueMessage(
    const std::string& messageId,
    const std::string& payload) {
  QueueMessage message;
  message.set_message_id(messageId);
  message.set_payload(payload);
  return message;
}

std::string serializedSnapshot(const DeterministicMultiQueueStateMachine& stateMachine) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  if (!snapshot.ok()) {
    return "";
  }
  std::string bytes;
  EXPECT_TRUE((*snapshot)->SerializeToString(&bytes));
  return bytes;
}

// AbortCall (Promise state design §5) for a namespace that does not exist,
// or one named in a spelling creation never accepts, changes nothing. The
// call paths are tested in call_state_test.cc.
TEST(DeterministicMultiQueueStateMachineTest, test_applyAbortCallForNoNamespaceIsRefusedUnchanged) {
  DeterministicMultiQueueStateMachine stateMachine;
  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_EQ(
      applyAndGetResult(&stateMachine, createJobCommand)->code(), MultiQueueResult::OK);
  const std::string before = serializedSnapshot(stateMachine);

  MultiQueueCommand abortCall;
  abortCall.mutable_abort_call()->set_job_id("10000000-0000-4000-8000-000000000001");
  abortCall.mutable_abort_call()->set_namespace_id("tool");
  abortCall.mutable_abort_call()->set_root_id("70000000-0000-4000-8000-000000000001");
  abortCall.mutable_abort_call()->set_kind(MultiQueuePromiseErrorKind::DEADLOCK);

  absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(&stateMachine, abortCall);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->code(), MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_NE(result->message().find("canonical lowercase"), std::string::npos)
      << result->message();
  EXPECT_FALSE(result->has_promise());

  abortCall.mutable_abort_call()->set_namespace_id(
      "60000000-0000-4000-8000-000000000001");
  result = applyAndGetResult(&stateMachine, abortCall);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->code(), MultiQueueResult::NOT_FOUND) << result->message();
  EXPECT_FALSE(result->has_promise());
  EXPECT_EQ(serializedSnapshot(stateMachine), before);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyQueueAndConnectionLifecycle) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  const absl::StatusOr<MultiQueueResult> createJobResult =
      applyAndGetResult(&stateMachine, createJobCommand);
  ASSERT_TRUE(createJobResult.ok()) << createJobResult.status();
  EXPECT_EQ(createJobResult->code(), MultiQueueResult::OK);

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  const absl::StatusOr<MultiQueueResult> createQueueResult =
      applyAndGetResult(&stateMachine, createQueueCommand);
  ASSERT_TRUE(createQueueResult.ok()) << createQueueResult.status();
  EXPECT_EQ(createQueueResult->code(), MultiQueueResult::OK);

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNodeCommand).ok());

  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  const absl::StatusOr<MultiQueueResult> createProducerResult =
      applyAndGetResult(&stateMachine, createProducerCommand);
  ASSERT_TRUE(createProducerResult.ok()) << createProducerResult.status();
  EXPECT_EQ(createProducerResult->code(), MultiQueueResult::OK);

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000101");
  createConsumerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  const absl::StatusOr<MultiQueueResult> createConsumerResult =
      applyAndGetResult(&stateMachine, createConsumerCommand);
  ASSERT_TRUE(createConsumerResult.ok()) << createConsumerResult.status();
  EXPECT_EQ(createConsumerResult->code(), MultiQueueResult::OK);

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  const absl::StatusOr<MultiQueueResult> enqueueResult =
      applyAndGetResult(&stateMachine, enqueueCommand);
  ASSERT_TRUE(enqueueResult.ok()) << enqueueResult.status();
  EXPECT_EQ(enqueueResult->code(), MultiQueueResult::OK);

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000101");
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> dequeueResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
  EXPECT_EQ(dequeueResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(dequeueResult->dequeued_message().message_id(), "40000000-0000-4000-8000-000000000001");

  MultiQueueCommand ackCommand;
  ackCommand.mutable_ack()->set_connection_id("50000000-0000-4000-8000-000000000101");
  ackCommand.mutable_ack()->set_message_id("40000000-0000-4000-8000-000000000001");
  const absl::StatusOr<MultiQueueResult> ackResult =
      applyAndGetResult(&stateMachine, ackCommand);
  ASSERT_TRUE(ackResult.ok()) << ackResult.status();
  EXPECT_EQ(ackResult->code(), MultiQueueResult::OK);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyEnqueueThenDequeueToConsumerAndLegacyPathStillWorks) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id(
      "30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNodeCommand).ok());

  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id(
      "30000000-0000-4000-8000-000000000021");
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id(
      "50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id(
      "30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerCommand).ok());

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id(
      "50000000-0000-4000-8000-000000000101");
  createConsumerCommand.mutable_create_connection()->set_node_id(
      "30000000-0000-4000-8000-000000000021");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerCommand).ok());

  MultiQueueCommand enqueueThenDequeueCommand;
  enqueueThenDequeueCommand.mutable_enqueue_then_dequeue_to_consumer()
      ->set_enqueue_connection_id("50000000-0000-4000-8000-000000000001");
  enqueueThenDequeueCommand.mutable_enqueue_then_dequeue_to_consumer()
      ->set_dequeue_connection_id("50000000-0000-4000-8000-000000000101");
  *enqueueThenDequeueCommand.mutable_enqueue_then_dequeue_to_consumer()
       ->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  enqueueThenDequeueCommand.mutable_enqueue_then_dequeue_to_consumer()
      ->set_server_time_unix_micros(kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> enqueueThenDequeueResult =
      applyAndGetResult(&stateMachine, enqueueThenDequeueCommand);
  ASSERT_TRUE(enqueueThenDequeueResult.ok()) << enqueueThenDequeueResult.status();
  EXPECT_EQ(enqueueThenDequeueResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(
      enqueueThenDequeueResult->dequeued_message().message_id(),
      "40000000-0000-4000-8000-000000000001");

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id(
      "50000000-0000-4000-8000-000000000001");
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000002", "payload-2");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, enqueueCommand).ok());

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id(
      "50000000-0000-4000-8000-000000000101");
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros + 1);
  const absl::StatusOr<MultiQueueResult> dequeueResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
  EXPECT_EQ(dequeueResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(
      dequeueResult->dequeued_message().message_id(),
      "40000000-0000-4000-8000-000000000002");
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyDequeueDropsMessageWhoseDeadlinePassed) {
  DeterministicMultiQueueStateMachine stateMachine;
  const std::string jobId = "10000000-0000-4000-8000-000000000001";
  const std::string queueId = "20000000-0000-4000-8000-000000000001";
  const std::string producerNodeId = "30000000-0000-4000-8000-000000000011";
  const std::string consumerNodeId = "30000000-0000-4000-8000-000000000021";
  const std::string producerId = "50000000-0000-4000-8000-000000000001";
  const std::string consumerId = "50000000-0000-4000-8000-000000000101";
  const int64_t deadlineUnixMicros = kNowUnixMicros + 1;

  const auto applyOk = [&stateMachine](const MultiQueueCommand& command) {
    const absl::StatusOr<MultiQueueResult> result =
        applyAndGetResult(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  };

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id(jobId);
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(createJobCommand);

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id(jobId);
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id(queueId);
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  applyOk(createQueueCommand);

  for (const std::string& nodeId : {producerNodeId, consumerNodeId}) {
    MultiQueueCommand createNodeCommand;
    createNodeCommand.mutable_create_node_id()->set_node_id(nodeId);
    createNodeCommand.mutable_create_node_id()->set_job_id(jobId);
    applyOk(createNodeCommand);
  }

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id(producerId);
  createProducerCommand.mutable_create_connection()->set_node_id(producerNodeId);
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(jobId);
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      queueId);
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  applyOk(createProducerCommand);

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id(consumerId);
  createConsumerCommand.mutable_create_connection()->set_node_id(consumerNodeId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(jobId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      queueId);
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  applyOk(createConsumerCommand);

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id(producerId);
  QueueMessage message =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  message.set_deadline_unix_micros(deadlineUnixMicros);
  *enqueueCommand.mutable_enqueue()->mutable_message() = message;
  applyOk(enqueueCommand);

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id(consumerId);
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(
      deadlineUnixMicros + 1);
  const absl::StatusOr<MultiQueueResult> dequeueResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
  EXPECT_EQ(dequeueResult->code(), MultiQueueResult::NOT_FOUND)
      << dequeueResult->message();
  EXPECT_FALSE(dequeueResult->has_dequeued_message());
  ASSERT_EQ(dequeueResult->impacted_queues_size(), 1);
  EXPECT_EQ(dequeueResult->impacted_queues(0).queue_stats().ready_count(), 0);
  EXPECT_EQ(
      dequeueResult->impacted_queues(0).queue_stats().expired_drop_count(), 1);

  MultiQueueCommand statsCommand;
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_job_id(jobId);
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_queue_id(queueId);
  const absl::StatusOr<MultiQueueResult> statsResult =
      applyAndGetResult(&stateMachine, statsCommand);
  ASSERT_TRUE(statsResult.ok()) << statsResult.status();
  ASSERT_EQ(statsResult->code(), MultiQueueResult::OK) << statsResult->message();
  EXPECT_EQ(statsResult->queue_stats().expired_drop_count(), 1);
  EXPECT_EQ(statsResult->queue_stats().total_tracked_count(), 0);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyDequeueDropsMessageAfterMaxDeliveryAttempts) {
  DeterministicMultiQueueStateMachine stateMachine;
  const std::string jobId = "10000000-0000-4000-8000-000000000001";
  const std::string queueId = "20000000-0000-4000-8000-000000000001";
  const std::string producerNodeId = "30000000-0000-4000-8000-000000000011";
  const std::string consumerNodeId = "30000000-0000-4000-8000-000000000021";
  const std::string producerId = "50000000-0000-4000-8000-000000000001";
  const std::string consumerId = "50000000-0000-4000-8000-000000000101";
  const std::string messageId = "40000000-0000-4000-8000-000000000001";

  const auto applyOk = [&stateMachine](const MultiQueueCommand& command) {
    const absl::StatusOr<MultiQueueResult> result =
        applyAndGetResult(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  };

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id(jobId);
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(createJobCommand);

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id(jobId);
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id(queueId);
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  applyOk(createQueueCommand);

  for (const std::string& nodeId : {producerNodeId, consumerNodeId}) {
    MultiQueueCommand createNodeCommand;
    createNodeCommand.mutable_create_node_id()->set_node_id(nodeId);
    createNodeCommand.mutable_create_node_id()->set_job_id(jobId);
    applyOk(createNodeCommand);
  }

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id(producerId);
  createProducerCommand.mutable_create_connection()->set_node_id(producerNodeId);
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(jobId);
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      queueId);
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  applyOk(createProducerCommand);

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id(consumerId);
  createConsumerCommand.mutable_create_connection()->set_node_id(consumerNodeId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(jobId);
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      queueId);
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  applyOk(createConsumerCommand);

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id(producerId);
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage(messageId, "payload-1");
  applyOk(enqueueCommand);

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id(consumerId);
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  dequeueCommand.mutable_dequeue()->set_max_delivery_attempts(2);
  MultiQueueCommand nackCommand;
  nackCommand.mutable_nack()->set_connection_id(consumerId);
  nackCommand.mutable_nack()->set_message_id(messageId);
  for (uint32_t attempt = 1; attempt <= 2; ++attempt) {
    const absl::StatusOr<MultiQueueResult> dequeueResult =
        applyAndGetResult(&stateMachine, dequeueCommand);
    ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
    ASSERT_EQ(dequeueResult->code(), MultiQueueResult::OK)
        << dequeueResult->message();
    EXPECT_EQ(dequeueResult->dequeued_message().attempt_count(), attempt);
    applyOk(nackCommand);
  }

  const absl::StatusOr<MultiQueueResult> cappedResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(cappedResult.ok()) << cappedResult.status();
  EXPECT_EQ(cappedResult->code(), MultiQueueResult::NOT_FOUND)
      << cappedResult->message();
  EXPECT_FALSE(cappedResult->has_dequeued_message());
  ASSERT_EQ(cappedResult->impacted_queues_size(), 1);
  EXPECT_EQ(
      cappedResult->impacted_queues(0).queue_stats().attempt_cap_drop_count(), 1);

  MultiQueueCommand statsCommand;
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_job_id(jobId);
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_queue_id(queueId);
  const absl::StatusOr<MultiQueueResult> statsResult =
      applyAndGetResult(&stateMachine, statsCommand);
  ASSERT_TRUE(statsResult.ok()) << statsResult.status();
  ASSERT_EQ(statsResult->code(), MultiQueueResult::OK) << statsResult->message();
  EXPECT_EQ(statsResult->queue_stats().attempt_cap_drop_count(), 1);
  EXPECT_EQ(statsResult->queue_stats().expired_drop_count(), 0);
  EXPECT_EQ(statsResult->queue_stats().total_tracked_count(), 0);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyDequeueUsesCapFromEachCommand) {
  DeterministicMultiQueueStateMachine stateMachine;
  const std::string jobId = "10000000-0000-4000-8000-000000000001";
  const std::string queueId = "20000000-0000-4000-8000-000000000001";
  const std::string producerNodeId = "30000000-0000-4000-8000-000000000011";
  const std::string consumerNodeId = "30000000-0000-4000-8000-000000000021";
  const std::string producerId = "50000000-0000-4000-8000-000000000001";
  const std::string consumerId = "50000000-0000-4000-8000-000000000101";
  const std::string messageId = "40000000-0000-4000-8000-000000000001";

  const auto applyOk = [&stateMachine](const MultiQueueCommand& command) {
    const absl::StatusOr<MultiQueueResult> result =
        applyAndGetResult(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  };

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id(jobId);
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(createJobCommand);

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id(
      jobId);
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id(
      queueId);
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  applyOk(createQueueCommand);

  for (const std::string& nodeId : {producerNodeId, consumerNodeId}) {
    MultiQueueCommand createNodeCommand;
    createNodeCommand.mutable_create_node_id()->set_node_id(nodeId);
    createNodeCommand.mutable_create_node_id()->set_job_id(jobId);
    applyOk(createNodeCommand);
  }

  const auto createConnection =
      [&applyOk, &jobId, &queueId](
          const std::string& connectionId,
          const std::string& nodeId,
          const MultiQueueConnectionType connectionType) {
        MultiQueueCommand command;
        command.mutable_create_connection()->set_connection_id(connectionId);
        command.mutable_create_connection()->set_node_id(nodeId);
        command.mutable_create_connection()->mutable_queue_key()->set_job_id(
            jobId);
        command.mutable_create_connection()->mutable_queue_key()->set_queue_id(
            queueId);
        command.mutable_create_connection()->set_connection_type(
            connectionType);
        applyOk(command);
      };
  createConnection(
      producerId, producerNodeId, MultiQueueConnectionType::PRODUCER);
  createConnection(
      consumerId, consumerNodeId, MultiQueueConnectionType::CONSUMER);

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id(producerId);
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage(messageId, "payload-1");
  applyOk(enqueueCommand);

  const auto buildDequeue = [&consumerId](const int32_t maxDeliveryAttempts) {
    MultiQueueCommand command;
    command.mutable_dequeue()->set_connection_id(consumerId);
    command.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
    command.mutable_dequeue()->set_max_delivery_attempts(maxDeliveryAttempts);
    return command;
  };
  MultiQueueCommand nackCommand;
  nackCommand.mutable_nack()->set_connection_id(consumerId);
  nackCommand.mutable_nack()->set_message_id(messageId);

  // Cap 1 delivers the first attempt.
  const absl::StatusOr<MultiQueueResult> first =
      applyAndGetResult(&stateMachine, buildDequeue(1));
  ASSERT_TRUE(first.ok()) << first.status();
  ASSERT_EQ(first->code(), MultiQueueResult::OK) << first->message();
  EXPECT_EQ(first->dequeued_message().attempt_count(), 1);
  applyOk(nackCommand);

  // Cap 0 on the next command delivers a second attempt.
  const absl::StatusOr<MultiQueueResult> second =
      applyAndGetResult(&stateMachine, buildDequeue(0));
  ASSERT_TRUE(second.ok()) << second.status();
  ASSERT_EQ(second->code(), MultiQueueResult::OK) << second->message();
  EXPECT_EQ(second->dequeued_message().attempt_count(), 2);
  applyOk(nackCommand);

  // Cap 1 on the third command drops the message.
  const absl::StatusOr<MultiQueueResult> third =
      applyAndGetResult(&stateMachine, buildDequeue(1));
  ASSERT_TRUE(third.ok()) << third.status();
  EXPECT_EQ(third->code(), MultiQueueResult::NOT_FOUND) << third->message();
  ASSERT_EQ(third->impacted_queues_size(), 1);
  EXPECT_EQ(
      third->impacted_queues(0).queue_stats().attempt_cap_drop_count(), 1);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyGatherDropsDeliveryAfterMaxDeliveryAttempts) {
  DeterministicMultiQueueStateMachine stateMachine;
  const std::string jobId = "10000000-0000-4000-8000-000000000001";
  const std::string gathererId = "24000000-0000-4000-8000-000000000001";
  const std::string scattererId = "23000000-0000-4000-8000-000000000001";
  const std::string scatterNodeId = "30000000-0000-4000-8000-000000000001";
  const std::string scatterConnectionId = "50000000-0000-4000-8000-000000000031";
  const std::string gatherNodeId = "30000000-0000-4000-8000-000000000021";
  const std::string gatherConnectionId = "50000000-0000-4000-8000-000000000021";
  const std::string masterMessageId = "40000000-0000-4000-8000-000000000100";

  const auto applyOk = [&stateMachine](const MultiQueueCommand& command) {
    const absl::StatusOr<MultiQueueResult> result =
        applyAndGetResult(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  };

  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(jobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(createJob);

  MultiQueueCommand createGatherer;
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_job_id(
      jobId);
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_gatherer_id(
      gathererId);
  createGatherer.mutable_create_gatherer()->add_subport_names("alpha");
  createGatherer.mutable_create_gatherer()->set_default_timeout_millis(5000);
  createGatherer.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  applyOk(createGatherer);

  MultiQueueCommand createScatterer;
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_job_id(jobId);
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_scatterer_id(
      scattererId);
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_job_id(
      jobId);
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_gatherer_id(
      gathererId);
  createScatterer.mutable_create_scatterer()->set_default_timeout_millis(5000);
  MultiQueueScatterSubportBinding* alphaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  alphaBinding->set_subport_name("alpha");
  alphaBinding->set_child_link_ref(
      jobId + "/" + gathererId + "/alpha");
  applyOk(createScatterer);

  MultiQueueCommand createScatterNode;
  createScatterNode.mutable_create_node_id()->set_node_id(scatterNodeId);
  createScatterNode.mutable_create_node_id()->set_job_id(jobId);
  applyOk(createScatterNode);
  createScattererConnection(
      &stateMachine, scatterNodeId, scatterConnectionId, jobId, scattererId);

  MultiQueueCommand scatterCommand;
  scatterCommand.mutable_scatter()->set_connection_id(scatterConnectionId);
  scatterCommand.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros);
  scatterCommand.mutable_scatter()->set_timeout_millis_override(5000);
  QueueMessage* masterContext =
      scatterCommand.mutable_scatter()->mutable_master_message_context();
  masterContext->set_message_id(masterMessageId);
  masterContext->set_payload("master");
  MultiQueueScatterSubportMessage* alphaMessage =
      scatterCommand.mutable_scatter()->add_subport_messages();
  alphaMessage->set_subport_name("alpha");
  *alphaMessage->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000101", "alpha");
  applyOk(scatterCommand);

  createGathererDeliveryConsumer(
      &stateMachine, gatherNodeId, gatherConnectionId, jobId, gathererId);

  MultiQueueCommand gatherCommand;
  gatherCommand.mutable_gather()->set_connection_id(gatherConnectionId);
  gatherCommand.mutable_gather()->set_server_time_unix_micros(
      kNowUnixMicros + 1);
  gatherCommand.mutable_gather()->set_max_delivery_attempts(1);
  const absl::StatusOr<MultiQueueResult> firstGather =
      applyAndGetResult(&stateMachine, gatherCommand);
  ASSERT_TRUE(firstGather.ok()) << firstGather.status();
  ASSERT_EQ(firstGather->code(), MultiQueueResult::OK)
      << firstGather->message();
  ASSERT_TRUE(firstGather->has_gather_delivery());

  MultiQueueCommand nackCommand;
  nackCommand.mutable_nack()->set_connection_id(gatherConnectionId);
  nackCommand.mutable_nack()->set_message_id(
      firstGather->gather_delivery().gather_message_id());
  applyOk(nackCommand);

  const absl::StatusOr<MultiQueueResult> secondGather =
      applyAndGetResult(&stateMachine, gatherCommand);
  ASSERT_TRUE(secondGather.ok()) << secondGather.status();
  EXPECT_EQ(secondGather->code(), MultiQueueResult::NOT_FOUND)
      << secondGather->message();
  EXPECT_FALSE(secondGather->has_gather_delivery());

  MultiQueueCommand statsCommand;
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_job_id(jobId);
  statsCommand.mutable_get_queue_stats()->mutable_queue_key()->set_queue_id(
      gathererDeliveryQueueIdFromKey(jobId, gathererId));
  const absl::StatusOr<MultiQueueResult> statsResult =
      applyAndGetResult(&stateMachine, statsCommand);
  ASSERT_TRUE(statsResult.ok()) << statsResult.status();
  ASSERT_EQ(statsResult->code(), MultiQueueResult::OK)
      << statsResult->message();
  EXPECT_EQ(statsResult->queue_stats().attempt_cap_drop_count(), 1);
  EXPECT_EQ(statsResult->queue_stats().total_tracked_count(), 0);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_getConnectionBindingMatchesTheReadSnapshotEntry) {
  DeterministicMultiQueueStateMachine stateMachine;
  constexpr char kJobId[] = "10000000-0000-4000-8000-000000000001";
  constexpr char kQueueId[] = "20000000-0000-4000-8000-000000000001";
  constexpr char kNodeId[] = "30000000-0000-4000-8000-000000000021";
  constexpr char kConnectionId[] = "50000000-0000-4000-8000-000000000101";
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJob).ok());
  MultiQueueCommand createQueue;
  createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id(kJobId);
  createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id(kQueueId);
  createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueue).ok());
  MultiQueueCommand createNode;
  createNode.mutable_create_node_id()->set_node_id(kNodeId);
  createNode.mutable_create_node_id()->set_job_id(kJobId);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createNode).ok());
  MultiQueueCommand createConsumer;
  createConsumer.mutable_create_connection()->set_connection_id(kConnectionId);
  createConsumer.mutable_create_connection()->set_node_id(kNodeId);
  createConsumer.mutable_create_connection()->mutable_queue_key()->set_job_id(kJobId);
  createConsumer.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      kQueueId);
  createConsumer.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  const absl::StatusOr<MultiQueueResult> created =
      applyAndGetResult(&stateMachine, createConsumer);
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), MultiQueueResult::OK);

  EXPECT_TRUE(stateMachine.readSnapshotsAreAtomicWithApply());
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildReadSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* state = dynamic_cast<const MultiQueueSnapshotState*>(snapshot->get());
  ASSERT_NE(state, nullptr);
  ASSERT_EQ(state->connections_sorted_by_connection_id_size(), 1);

  const absl::StatusOr<MultiQueueConnectionBinding> binding =
      stateMachine.getConnectionBinding(kConnectionId);
  ASSERT_TRUE(binding.ok()) << binding.status();
  EXPECT_EQ(binding->SerializeAsString(),
            state->connections_sorted_by_connection_id(0).SerializeAsString());
  EXPECT_EQ(binding->queue_key().queue_id(), kQueueId);
  EXPECT_EQ(binding->connection_type(), MultiQueueConnectionType::CONSUMER);

  EXPECT_EQ(
      stateMachine.getConnectionBinding("50000000-0000-4000-8000-000000000999")
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(stateMachine.gathererTicketCount(), 0);
}

// buildReadSnapshot runs on request threads while the Raft apply thread
// applies entries; its lock_guard on the mutex apply holds is what makes the
// copy the state between two entries. Here one thread enqueues, dequeues and
// acks messages while another builds read snapshots, and every snapshot must
// satisfy what each entry preserves: every tracked message is ready or
// pending, and at most one is tracked. Without the lock the copy races the
// apply (an unsynchronized container read beside a write): the snapshot
// breaks the invariant or the process crashes. The thread sanitizer would
// flag the race on every run; CI has no such configuration, so the test
// relies on the race showing up across many overlapping copies.
TEST(
    DeterministicMultiQueueStateMachineTest,
    test_readSnapshotsBesideAppliesAreStatesBetweenEntries) {
  DeterministicMultiQueueStateMachine stateMachine;
  constexpr char kJobId[] = "10000000-0000-4000-8000-000000000001";
  constexpr char kQueueId[] = "20000000-0000-4000-8000-000000000001";
  constexpr char kProducerNodeId[] = "30000000-0000-4000-8000-000000000011";
  constexpr char kConsumerNodeId[] = "30000000-0000-4000-8000-000000000021";
  constexpr char kProducerId[] = "50000000-0000-4000-8000-000000000001";
  constexpr char kConsumerId[] = "50000000-0000-4000-8000-000000000101";
  constexpr int kCycles = 5000;
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJob).ok());
  MultiQueueCommand createQueue;
  createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id(kJobId);
  createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id(kQueueId);
  createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueue).ok());
  for (const char* nodeId : {kProducerNodeId, kConsumerNodeId}) {
    MultiQueueCommand createNode;
    createNode.mutable_create_node_id()->set_node_id(nodeId);
    createNode.mutable_create_node_id()->set_job_id(kJobId);
    ASSERT_TRUE(applyAndGetResult(&stateMachine, createNode).ok());
  }
  for (const auto& [connectionId, nodeId, type] :
       {std::tuple(kProducerId, kProducerNodeId, MultiQueueConnectionType::PRODUCER),
        std::tuple(kConsumerId, kConsumerNodeId, MultiQueueConnectionType::CONSUMER)}) {
    MultiQueueCommand createConnection;
    createConnection.mutable_create_connection()->set_connection_id(connectionId);
    createConnection.mutable_create_connection()->set_node_id(nodeId);
    createConnection.mutable_create_connection()->mutable_queue_key()->set_job_id(
        kJobId);
    createConnection.mutable_create_connection()->mutable_queue_key()->set_queue_id(
        kQueueId);
    createConnection.mutable_create_connection()->set_connection_type(type);
    const absl::StatusOr<MultiQueueResult> created =
        applyAndGetResult(&stateMachine, createConnection);
    ASSERT_TRUE(created.ok()) << created.status();
    ASSERT_EQ(created->code(), MultiQueueResult::OK) << created->message();
  }

  // Each snapshot's violation, if any; the reader never asserts off the main
  // thread.
  std::atomic<bool> writerDone{false};
  std::atomic<int> readCount{0};
  std::mutex violationMutex;
  std::string violation;
  std::thread reader([&stateMachine, &writerDone, &readCount, &violationMutex,
                      &violation, kQueueId]() {
    while (!writerDone.load()) {
      const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
          stateMachine.buildReadSnapshot();
      readCount.fetch_add(1);
      std::string found;
      const auto* state = snapshot.ok()
          ? dynamic_cast<const MultiQueueSnapshotState*>(snapshot->get())
          : nullptr;
      if (state == nullptr) {
        found = absl::StrCat("read snapshot failed: ", snapshot.status().ToString());
      } else {
        for (const MultiQueueQueueEntry& queue :
             state->queues_sorted_by_job_id_and_queue_id()) {
          if (queue.queue_key().queue_id() != kQueueId) {
            continue;
          }
          const auto& queueState = queue.queue_snapshot_state();
          const int tracked = queueState.messages_sorted_by_id_size();
          const int ready = queueState.ready_order_message_ids_size();
          const int pending = queueState.pending_sorted_by_message_id_size();
          if (tracked > 1 || tracked != ready + pending) {
            found = absl::StrCat(
                "tracked=", tracked, " ready=", ready, " pending=", pending);
          }
        }
      }
      if (!found.empty()) {
        std::lock_guard<std::mutex> lock(violationMutex);
        if (violation.empty()) {
          violation = found;
        }
      }
    }
  });
  // The writer starts once the reader is copying, so the two overlap.
  while (readCount.load() == 0) {
    std::this_thread::yield();
  }
  absl::Status writerStatus = absl::OkStatus();
  for (int cycle = 0; cycle < kCycles && writerStatus.ok(); ++cycle) {
    const std::string messageId =
        absl::StrFormat("40000000-0000-4000-8000-%012d", cycle + 1);
    MultiQueueCommand enqueue;
    enqueue.mutable_enqueue()->set_connection_id(kProducerId);
    *enqueue.mutable_enqueue()->mutable_message() =
        buildQueueMessage(messageId, "payload");
    MultiQueueCommand dequeue;
    dequeue.mutable_dequeue()->set_connection_id(kConsumerId);
    dequeue.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros + cycle);
    MultiQueueCommand ack;
    ack.mutable_ack()->set_connection_id(kConsumerId);
    ack.mutable_ack()->set_message_id(messageId);
    for (const MultiQueueCommand* command : {&enqueue, &dequeue, &ack}) {
      const absl::StatusOr<MultiQueueResult> result =
          applyAndGetResult(&stateMachine, *command);
      if (!result.ok()) {
        writerStatus = result.status();
      } else if (result->code() != MultiQueueResult::OK) {
        writerStatus = absl::InternalError(result->message());
      }
    }
  }
  writerDone.store(true);
  reader.join();

  ASSERT_TRUE(writerStatus.ok()) << writerStatus;
  EXPECT_GT(readCount.load(), 0);
  std::lock_guard<std::mutex> lock(violationMutex);
  EXPECT_TRUE(violation.empty()) << violation;
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyTypeAuthorizationFailure) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerCommand).ok());

  MultiQueueCommand dequeueFromProducerCommand;
  dequeueFromProducerCommand.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  dequeueFromProducerCommand.mutable_dequeue()->set_server_time_unix_micros(
      kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(&stateMachine, dequeueFromProducerCommand);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->code(), MultiQueueResult::FAILED_PRECONDITION);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyUnsetOperationIsInvalidArgument) {
  DeterministicMultiQueueStateMachine stateMachine;
  MultiQueueCommand command;

  const absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(&stateMachine, command);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->code(), MultiQueueResult::INVALID_ARGUMENT);
}

TEST(DeterministicMultiQueueStateMachineTest, test_buildAndRestoreSnapshotRoundTrip) {
  DeterministicMultiQueueStateMachine source;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&source, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&source, createQueueCommand).ok());

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&source, createProducerNodeCommand).ok());

  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&source, createConsumerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&source, createProducerCommand).ok());

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000101");
  createConsumerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&source, createConsumerCommand).ok());

  MultiQueueCommand enqueueM1;
  enqueueM1.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueM1.mutable_enqueue()->mutable_message() = buildQueueMessage("40000000-0000-4000-8000-000000000001", "50000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&source, enqueueM1).ok());

  MultiQueueCommand enqueueM2;
  enqueueM2.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueM2.mutable_enqueue()->mutable_message() = buildQueueMessage("40000000-0000-4000-8000-000000000002", "50000000-0000-4000-8000-000000000002");
  ASSERT_TRUE(applyAndGetResult(&source, enqueueM2).ok());

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000101");
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> dequeued =
      applyAndGetResult(&source, dequeueCommand);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->dequeued_message().message_id(), "40000000-0000-4000-8000-000000000001");

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshotMessage =
      source.buildSnapshot();
  ASSERT_TRUE(snapshotMessage.ok()) << snapshotMessage.status();
  const auto* snapshot =
      dynamic_cast<const MultiQueueSnapshotState*>(snapshotMessage->get());
  ASSERT_NE(snapshot, nullptr);

  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(*snapshot).ok());

  const absl::StatusOr<MultiQueueResult> restoredDequeued =
      applyAndGetResult(&restored, dequeueCommand);
  ASSERT_TRUE(restoredDequeued.ok()) << restoredDequeued.status();
  EXPECT_EQ(restoredDequeued->code(), MultiQueueResult::OK);
  EXPECT_EQ(restoredDequeued->dequeued_message().message_id(), "40000000-0000-4000-8000-000000000002");
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyDeleteJobIdWithCascadeFlag) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createNodeCommand;
  createNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  createNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createNodeCommand).ok());

  MultiQueueCommand deleteWithoutCascade;
  deleteWithoutCascade.mutable_delete_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  deleteWithoutCascade.mutable_delete_job_id()->set_cascade(false);
  const absl::StatusOr<MultiQueueResult> noCascadeResult =
      applyAndGetResult(&stateMachine, deleteWithoutCascade);
  ASSERT_TRUE(noCascadeResult.ok()) << noCascadeResult.status();
  EXPECT_EQ(noCascadeResult->code(), MultiQueueResult::FAILED_PRECONDITION);

  MultiQueueCommand deleteWithCascade;
  deleteWithCascade.mutable_delete_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  deleteWithCascade.mutable_delete_job_id()->set_cascade(true);
  const absl::StatusOr<MultiQueueResult> cascadeResult =
      applyAndGetResult(&stateMachine, deleteWithCascade);
  ASSERT_TRUE(cascadeResult.ok()) << cascadeResult.status();
  EXPECT_EQ(cascadeResult->code(), MultiQueueResult::OK);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyDeleteNodeIdWithCascadeFlag) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createNodeCommand;
  createNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  createNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerCommand).ok());

  MultiQueueCommand deleteWithoutCascade;
  deleteWithoutCascade.mutable_delete_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  deleteWithoutCascade.mutable_delete_node_id()->set_cascade(false);
  const absl::StatusOr<MultiQueueResult> noCascadeResult =
      applyAndGetResult(&stateMachine, deleteWithoutCascade);
  ASSERT_TRUE(noCascadeResult.ok()) << noCascadeResult.status();
  EXPECT_EQ(noCascadeResult->code(), MultiQueueResult::FAILED_PRECONDITION);

  MultiQueueCommand deleteWithCascade;
  deleteWithCascade.mutable_delete_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  deleteWithCascade.mutable_delete_node_id()->set_cascade(true);
  const absl::StatusOr<MultiQueueResult> cascadeResult =
      applyAndGetResult(&stateMachine, deleteWithCascade);
  ASSERT_TRUE(cascadeResult.ok()) << cascadeResult.status();
  EXPECT_EQ(cascadeResult->code(), MultiQueueResult::OK);
}

TEST(DeterministicMultiQueueStateMachineTest, test_restoreRejectsWrongSnapshotType) {
  DeterministicMultiQueueStateMachine stateMachine;
  QueueSnapshotState wrongTypeSnapshot;
  const absl::Status status = stateMachine.restoreSnapshot(wrongTypeSnapshot);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyNackExpiredReturnsCount) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNodeCommand).ok());

  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerCommand).ok());

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000101");
  createConsumerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerCommand).ok());

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, enqueueCommand).ok());

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000101");
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> dequeueResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
  ASSERT_EQ(dequeueResult->code(), MultiQueueResult::OK);

  MultiQueueCommand nackExpiredCommand;
  nackExpiredCommand.mutable_nack_expired()->set_server_time_unix_micros(
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli) - 1);
  const absl::StatusOr<MultiQueueResult> noExpiryResult =
      applyAndGetResult(&stateMachine, nackExpiredCommand);
  ASSERT_TRUE(noExpiryResult.ok()) << noExpiryResult.status();
  EXPECT_EQ(noExpiryResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(noExpiryResult->expired_nack_count(), 0);

  nackExpiredCommand.mutable_nack_expired()->set_server_time_unix_micros(
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli));
  const absl::StatusOr<MultiQueueResult> oneExpiryResult =
      applyAndGetResult(&stateMachine, nackExpiredCommand);
  ASSERT_TRUE(oneExpiryResult.ok()) << oneExpiryResult.status();
  EXPECT_EQ(oneExpiryResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(oneExpiryResult->expired_nack_count(), 1);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyExtendAckMovesAutoNackDeadline) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createProducerNodeCommand;
  createProducerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNodeCommand).ok());

  MultiQueueCommand createConsumerNodeCommand;
  createConsumerNodeCommand.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerNodeCommand.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNodeCommand).ok());

  MultiQueueCommand createProducerCommand;
  createProducerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerCommand).ok());

  MultiQueueCommand createConsumerCommand;
  createConsumerCommand.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000101");
  createConsumerCommand.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumerCommand.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerCommand).ok());

  MultiQueueCommand enqueueCommand;
  enqueueCommand.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueCommand.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, enqueueCommand).ok());

  MultiQueueCommand dequeueCommand;
  dequeueCommand.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000101");
  dequeueCommand.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  const absl::StatusOr<MultiQueueResult> dequeueResult =
      applyAndGetResult(&stateMachine, dequeueCommand);
  ASSERT_TRUE(dequeueResult.ok()) << dequeueResult.status();
  ASSERT_EQ(dequeueResult->code(), MultiQueueResult::OK);

  const int64_t extendAtUnixMicros =
      kNowUnixMicros + (800 * kMicrosPerMilli);
  MultiQueueCommand extendAckCommand;
  extendAckCommand.mutable_extend_ack()->set_connection_id(
      "50000000-0000-4000-8000-000000000101");
  extendAckCommand.mutable_extend_ack()->set_message_id(
      "40000000-0000-4000-8000-000000000001");
  extendAckCommand.mutable_extend_ack()->set_server_time_unix_micros(
      extendAtUnixMicros);
  const absl::StatusOr<MultiQueueResult> extendResult =
      applyAndGetResult(&stateMachine, extendAckCommand);
  ASSERT_TRUE(extendResult.ok()) << extendResult.status();
  ASSERT_EQ(extendResult->code(), MultiQueueResult::OK) << extendResult->message();
  ASSERT_EQ(extendResult->impacted_queues_size(), 1);
  EXPECT_EQ(extendResult->impacted_queues(0).queue_stats().pending_count(), 1);

  MultiQueueCommand nackExpiredCommand;
  nackExpiredCommand.mutable_nack_expired()->set_server_time_unix_micros(
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli));
  const absl::StatusOr<MultiQueueResult> oldDeadlineResult =
      applyAndGetResult(&stateMachine, nackExpiredCommand);
  ASSERT_TRUE(oldDeadlineResult.ok()) << oldDeadlineResult.status();
  EXPECT_EQ(oldDeadlineResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(oldDeadlineResult->expired_nack_count(), 0);

  nackExpiredCommand.mutable_nack_expired()->set_server_time_unix_micros(
      extendAtUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli));
  const absl::StatusOr<MultiQueueResult> newDeadlineResult =
      applyAndGetResult(&stateMachine, nackExpiredCommand);
  ASSERT_TRUE(newDeadlineResult.ok()) << newDeadlineResult.status();
  EXPECT_EQ(newDeadlineResult->code(), MultiQueueResult::OK);
  EXPECT_EQ(newDeadlineResult->expired_nack_count(), 1);
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyNackAllRequeuesOwnedPending) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJobCommand;
  createJobCommand.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJobCommand.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJobCommand).ok());

  MultiQueueCommand createQueueCommand;
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000001");
  createQueueCommand.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueCommand).ok());

  MultiQueueCommand createProducerNode;
  createProducerNode.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducerNode.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducerNode).ok());

  MultiQueueCommand createConsumerNode1;
  createConsumerNode1.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumerNode1.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNode1).ok());

  MultiQueueCommand createConsumerNode2;
  createConsumerNode2.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000022");
  createConsumerNode2.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumerNode2).ok());

  MultiQueueCommand createProducer;
  createProducer.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000001");
  createProducer.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000011");
  createProducer.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createProducer.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createProducer.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createProducer).ok());

  MultiQueueCommand createConsumer1;
  createConsumer1.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000101");
  createConsumer1.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000021");
  createConsumer1.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumer1.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumer1.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumer1).ok());

  MultiQueueCommand createConsumer2;
  createConsumer2.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-000000000102");
  createConsumer2.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000022");
  createConsumer2.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createConsumer2.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createConsumer2.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createConsumer2).ok());

  MultiQueueCommand enqueueM1;
  enqueueM1.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueM1.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000001", "payload-1");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, enqueueM1).ok());

  MultiQueueCommand enqueueM2;
  enqueueM2.mutable_enqueue()->set_connection_id("50000000-0000-4000-8000-000000000001");
  *enqueueM2.mutable_enqueue()->mutable_message() =
      buildQueueMessage("40000000-0000-4000-8000-000000000002", "payload-2");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, enqueueM2).ok());

  MultiQueueCommand dequeueC1;
  dequeueC1.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000101");
  dequeueC1.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, dequeueC1).ok());

  MultiQueueCommand dequeueC2;
  dequeueC2.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000102");
  dequeueC2.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros + 1);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, dequeueC2).ok());

  MultiQueueCommand nackAll;
  nackAll.mutable_nack_all()->set_connection_id("50000000-0000-4000-8000-000000000101");
  const absl::StatusOr<MultiQueueResult> nackAllResult =
      applyAndGetResult(&stateMachine, nackAll);
  ASSERT_TRUE(nackAllResult.ok()) << nackAllResult.status();
  EXPECT_EQ(nackAllResult->code(), MultiQueueResult::OK);

  MultiQueueCommand dequeueAgain;
  dequeueAgain.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000102");
  dequeueAgain.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros + 2);
  const absl::StatusOr<MultiQueueResult> dequeued =
      applyAndGetResult(&stateMachine, dequeueAgain);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->code(), MultiQueueResult::OK);
  EXPECT_EQ(dequeued->dequeued_message().message_id(), "40000000-0000-4000-8000-000000000001");
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyScatterGatherLifecycleAndDuplicateChildReplay) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJob).ok());

  MultiQueueCommand createGatherer;
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->add_subport_names("alpha");
  createGatherer.mutable_create_gatherer()->add_subport_names("beta");
  createGatherer.mutable_create_gatherer()->set_default_timeout_millis(5000);
  createGatherer.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createGatherer).ok());

  MultiQueueCommand createScatterer;
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_scatterer_id(
      "23000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->set_default_timeout_millis(5000);
  MultiQueueScatterSubportBinding* alphaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  alphaBinding->set_subport_name("alpha");
  alphaBinding->set_child_link_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/alpha");
  MultiQueueScatterSubportBinding* betaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  betaBinding->set_subport_name("beta");
  betaBinding->set_child_link_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/beta");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createScatterer).ok());
  MultiQueueCommand createScatterNode;
  createScatterNode.mutable_create_node_id()->set_node_id(
      "30000000-0000-4000-8000-000000000001");
  createScatterNode.mutable_create_node_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createScatterNode).ok());
  createScattererConnection(
      &stateMachine,
      "30000000-0000-4000-8000-000000000001",
      "50000000-0000-4000-8000-000000000031",
      "10000000-0000-4000-8000-000000000001",
      "23000000-0000-4000-8000-000000000001");

  MultiQueueCommand scatterCommand;
  scatterCommand.mutable_scatter()->set_connection_id(
      "50000000-0000-4000-8000-000000000031");
  scatterCommand.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros);
  scatterCommand.mutable_scatter()->set_timeout_millis_override(5000);
  QueueMessage* masterContext = scatterCommand.mutable_scatter()->mutable_master_message_context();
  masterContext->set_message_id("40000000-0000-4000-8000-000000000100");
  masterContext->set_payload("master");
  masterContext->set_trace_id("70000000-0000-4000-8000-000000000100");
  MultiQueueScatterSubportMessage* alphaMessage =
      scatterCommand.mutable_scatter()->add_subport_messages();
  alphaMessage->set_subport_name("alpha");
  alphaMessage->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000101");
  alphaMessage->mutable_message()->set_payload("alpha");
  alphaMessage->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000001");
  MultiQueueScatterSubportMessage* betaMessage =
      scatterCommand.mutable_scatter()->add_subport_messages();
  betaMessage->set_subport_name("beta");
  betaMessage->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000102");
  betaMessage->mutable_message()->set_payload("beta");
  betaMessage->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000002");

  const absl::StatusOr<MultiQueueResult> scatterResult =
      applyAndGetResult(&stateMachine, scatterCommand);
  ASSERT_TRUE(scatterResult.ok()) << scatterResult.status();
  EXPECT_EQ(scatterResult->code(), MultiQueueResult::OK) << scatterResult->message();
  EXPECT_GT(scatterResult->impacted_queues_size(), 0);

  // Replaying the identical scatter command must be reported as a duplicate and must
  // carry no operation impact. The impact list is what wakes long-poll waiters,
  // so a replay that reported impacted queues would spuriously wake consumers
  // for messages that were never enqueued. A later server time is used to prove
  // the replay is not admitted just because the deadline moved.
  MultiQueueCommand replayScatterCommand = scatterCommand;
  replayScatterCommand.mutable_scatter()->set_server_time_unix_micros(
      kNowUnixMicros + 5000);
  const absl::StatusOr<MultiQueueResult> replayScatterResult =
      applyAndGetResult(&stateMachine, replayScatterCommand);
  ASSERT_TRUE(replayScatterResult.ok()) << replayScatterResult.status();
  EXPECT_EQ(replayScatterResult->code(), MultiQueueResult::ALREADY_EXISTS)
      << replayScatterResult->message();
  EXPECT_EQ(replayScatterResult->impacted_queues_size(), 0);
  EXPECT_FALSE(replayScatterResult->has_gather_delivery());

  createGathererDeliveryConsumer(
      &stateMachine,
      "30000000-0000-4000-8000-000000000021",
      "50000000-0000-4000-8000-000000000021",
      "10000000-0000-4000-8000-000000000001",
      "24000000-0000-4000-8000-000000000001");
  MultiQueueCommand gatherCommand;
  gatherCommand.mutable_gather()->set_connection_id(
      "50000000-0000-4000-8000-000000000021");
  gatherCommand.mutable_gather()->set_server_time_unix_micros(kNowUnixMicros + 1);
  const absl::StatusOr<MultiQueueResult> gatherResult =
      applyAndGetResult(&stateMachine, gatherCommand);
  ASSERT_TRUE(gatherResult.ok()) << gatherResult.status();
  EXPECT_EQ(gatherResult->code(), MultiQueueResult::OK) << gatherResult->message();
  ASSERT_TRUE(gatherResult->has_gather_delivery());
  EXPECT_EQ(gatherResult->gather_delivery().subport_messages_size(), 2);

  MultiQueueCommand createReplayNode;
  createReplayNode.mutable_create_node_id()->set_node_id(
      "30000000-0000-4000-8000-000000000901");
  createReplayNode.mutable_create_node_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createReplayNode).ok());

  MultiQueueCommand createReplayProducer;
  createReplayProducer.mutable_create_connection()->set_connection_id(
      "50000000-0000-4000-8000-000000000901");
  createReplayProducer.mutable_create_connection()->set_node_id(
      "30000000-0000-4000-8000-000000000901");
  createReplayProducer.mutable_create_connection()->set_gatherer_subport_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/alpha");
  createReplayProducer.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createReplayProducer).ok());

  MultiQueueCommand duplicateChildReplay;
  duplicateChildReplay.mutable_enqueue()->set_connection_id(
      "50000000-0000-4000-8000-000000000901");
  QueueMessage* duplicateReplayMessage = duplicateChildReplay.mutable_enqueue()->mutable_message();
  duplicateReplayMessage->set_message_id("40000000-0000-4000-8000-000000000101");
  duplicateReplayMessage->set_payload("duplicate");
  duplicateReplayMessage->set_trace_id("71000000-0000-4000-8000-000000000001");
  const absl::StatusOr<MultiQueueResult> duplicateReplayResult =
      applyAndGetResult(&stateMachine, duplicateChildReplay);
  ASSERT_TRUE(duplicateReplayResult.ok()) << duplicateReplayResult.status();
  EXPECT_EQ(duplicateReplayResult->code(), MultiQueueResult::ALREADY_EXISTS);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyGatherReadinessAndExpiryCleanup) {
  DeterministicMultiQueueStateMachine stateMachine;

  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createJob).ok());

  MultiQueueCommand createGatherer;
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->add_subport_names("alpha");
  createGatherer.mutable_create_gatherer()->add_subport_names("beta");
  createGatherer.mutable_create_gatherer()->set_default_timeout_millis(5000);
  createGatherer.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createGatherer).ok());

  MultiQueueCommand createQueue;
  createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueue).ok());

  MultiQueueCommand createNode;
  createNode.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  createNode.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createNode).ok());

  MultiQueueCommand createQueueProducer;
  createQueueProducer.mutable_create_connection()->set_connection_id(
      "50000000-0000-4000-8000-000000000001");
  createQueueProducer.mutable_create_connection()->set_node_id(
      "30000000-0000-4000-8000-000000000001");
  createQueueProducer.mutable_create_connection()->mutable_queue_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createQueueProducer.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      "20000000-0000-4000-8000-000000000001");
  createQueueProducer.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createQueueProducer).ok());

  MultiQueueCommand createGathererSubportProducer;
  createGathererSubportProducer.mutable_create_connection()->set_connection_id(
      "50000000-0000-4000-8000-000000000002");
  createGathererSubportProducer.mutable_create_connection()->set_node_id(
      "30000000-0000-4000-8000-000000000001");
  createGathererSubportProducer.mutable_create_connection()->set_gatherer_subport_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/beta");
  createGathererSubportProducer.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createGathererSubportProducer).ok());

  MultiQueueCommand createScatterer;
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_scatterer_id(
      "23000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->set_default_timeout_millis(5000);
  MultiQueueScatterSubportBinding* alphaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  alphaBinding->set_subport_name("alpha");
  alphaBinding->set_child_link_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/alpha");
  MultiQueueScatterSubportBinding* betaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  betaBinding->set_subport_name("beta");
  betaBinding->set_child_link_ref("50000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, createScatterer).ok());
  createScattererConnection(
      &stateMachine,
      "30000000-0000-4000-8000-000000000001",
      "50000000-0000-4000-8000-000000000032",
      "10000000-0000-4000-8000-000000000001",
      "23000000-0000-4000-8000-000000000001");

  MultiQueueCommand initialMap;
  initialMap.mutable_scatter()->set_connection_id(
      "50000000-0000-4000-8000-000000000032");
  initialMap.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros);
  initialMap.mutable_scatter()->set_timeout_millis_override(5000);
  QueueMessage* initialMaster = initialMap.mutable_scatter()->mutable_master_message_context();
  initialMaster->set_message_id("40000000-0000-4000-8000-000000000200");
  initialMaster->set_payload("master-1");
  initialMaster->set_trace_id("70000000-0000-4000-8000-000000000200");
  MultiQueueScatterSubportMessage* initialAlpha =
      initialMap.mutable_scatter()->add_subport_messages();
  initialAlpha->set_subport_name("alpha");
  initialAlpha->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000201");
  initialAlpha->mutable_message()->set_payload("alpha-1");
  initialAlpha->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000201");
  MultiQueueScatterSubportMessage* initialBeta =
      initialMap.mutable_scatter()->add_subport_messages();
  initialBeta->set_subport_name("beta");
  initialBeta->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000202");
  initialBeta->mutable_message()->set_payload("beta-1");
  initialBeta->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000202");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, initialMap).ok());

  createGathererDeliveryConsumer(
      &stateMachine,
      "30000000-0000-4000-8000-000000000022",
      "50000000-0000-4000-8000-000000000022",
      "10000000-0000-4000-8000-000000000001",
      "24000000-0000-4000-8000-000000000001");
  MultiQueueCommand gatherCommand;
  gatherCommand.mutable_gather()->set_connection_id(
      "50000000-0000-4000-8000-000000000022");
  gatherCommand.mutable_gather()->set_server_time_unix_micros(kNowUnixMicros + 1);
  const absl::StatusOr<MultiQueueResult> notReadyGather =
      applyAndGetResult(&stateMachine, gatherCommand);
  ASSERT_TRUE(notReadyGather.ok()) << notReadyGather.status();
  EXPECT_EQ(notReadyGather->code(), MultiQueueResult::NOT_FOUND);

  MultiQueueCommand delayedBetaEnqueue;
  delayedBetaEnqueue.mutable_enqueue()->set_connection_id(
      "50000000-0000-4000-8000-000000000002");
  QueueMessage* delayedBetaMessage = delayedBetaEnqueue.mutable_enqueue()->mutable_message();
  delayedBetaMessage->set_message_id("40000000-0000-4000-8000-000000000203");
  delayedBetaMessage->set_payload("beta-late");
  delayedBetaMessage->set_trace_id("71000000-0000-4000-8000-000000000202");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, delayedBetaEnqueue).ok());

  const absl::StatusOr<MultiQueueResult> nowReadyGather =
      applyAndGetResult(&stateMachine, gatherCommand);
  ASSERT_TRUE(nowReadyGather.ok()) << nowReadyGather.status();
  EXPECT_EQ(nowReadyGather->code(), MultiQueueResult::OK);
  ASSERT_TRUE(nowReadyGather->has_gather_delivery());

  MultiQueueCommand expiringMap;
  expiringMap.mutable_scatter()->set_connection_id(
      "50000000-0000-4000-8000-000000000032");
  expiringMap.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros + 5000);
  expiringMap.mutable_scatter()->set_timeout_millis_override(1);
  QueueMessage* expiringMaster = expiringMap.mutable_scatter()->mutable_master_message_context();
  expiringMaster->set_message_id("40000000-0000-4000-8000-000000000300");
  expiringMaster->set_payload("master-2");
  expiringMaster->set_trace_id("70000000-0000-4000-8000-000000000300");
  MultiQueueScatterSubportMessage* expiringAlpha =
      expiringMap.mutable_scatter()->add_subport_messages();
  expiringAlpha->set_subport_name("alpha");
  expiringAlpha->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000301");
  expiringAlpha->mutable_message()->set_payload("alpha-2");
  expiringAlpha->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000301");
  MultiQueueScatterSubportMessage* expiringBeta =
      expiringMap.mutable_scatter()->add_subport_messages();
  expiringBeta->set_subport_name("beta");
  expiringBeta->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000302");
  expiringBeta->mutable_message()->set_payload("beta-2");
  expiringBeta->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000302");
  ASSERT_TRUE(applyAndGetResult(&stateMachine, expiringMap).ok());

  MultiQueueCommand nackExpired;
  nackExpired.mutable_nack_expired()->set_server_time_unix_micros(
      kNowUnixMicros + 7000);
  ASSERT_TRUE(applyAndGetResult(&stateMachine, nackExpired).ok());

  MultiQueueCommand expiredReplay;
  expiredReplay.mutable_enqueue()->set_connection_id(
      "50000000-0000-4000-8000-000000000002");
  QueueMessage* expiredReplayMessage = expiredReplay.mutable_enqueue()->mutable_message();
  expiredReplayMessage->set_message_id("40000000-0000-4000-8000-000000000303");
  expiredReplayMessage->set_payload("beta-expired");
  expiredReplayMessage->set_trace_id("71000000-0000-4000-8000-000000000302");
  const absl::StatusOr<MultiQueueResult> expiredReplayResult =
      applyAndGetResult(&stateMachine, expiredReplay);
  ASSERT_TRUE(expiredReplayResult.ok()) << expiredReplayResult.status();
  EXPECT_EQ(
      expiredReplayResult->code(), MultiQueueResult::DEADLINE_EXCEEDED);
}

TEST(
    DeterministicMultiQueueStateMachineTest,
    test_applyScatterGatherSnapshotReplayDeterminism) {
  DeterministicMultiQueueStateMachine source;

  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id("10000000-0000-4000-8000-000000000001");
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  ASSERT_TRUE(applyAndGetResult(&source, createJob).ok());

  MultiQueueCommand createGatherer;
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->add_subport_names("alpha");
  createGatherer.mutable_create_gatherer()->add_subport_names("beta");
  createGatherer.mutable_create_gatherer()->set_default_timeout_millis(5000);
  createGatherer.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(applyAndGetResult(&source, createGatherer).ok());

  MultiQueueCommand createScatterer;
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_scatterer_key()->set_scatterer_id(
      "23000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->mutable_gatherer_key()->set_gatherer_id(
      "24000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->set_default_timeout_millis(5000);
  MultiQueueScatterSubportBinding* alphaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  alphaBinding->set_subport_name("alpha");
  alphaBinding->set_child_link_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/alpha");
  MultiQueueScatterSubportBinding* betaBinding =
      createScatterer.mutable_create_scatterer()->add_subport_bindings();
  betaBinding->set_subport_name("beta");
  betaBinding->set_child_link_ref(
      "10000000-0000-4000-8000-000000000001/24000000-0000-4000-8000-000000000001/beta");
  ASSERT_TRUE(applyAndGetResult(&source, createScatterer).ok());
  MultiQueueCommand createScatterNode;
  createScatterNode.mutable_create_node_id()->set_node_id(
      "30000000-0000-4000-8000-000000000001");
  createScatterNode.mutable_create_node_id()->set_job_id(
      "10000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(applyAndGetResult(&source, createScatterNode).ok());
  createScattererConnection(
      &source,
      "30000000-0000-4000-8000-000000000001",
      "50000000-0000-4000-8000-000000000033",
      "10000000-0000-4000-8000-000000000001",
      "23000000-0000-4000-8000-000000000001");

  MultiQueueCommand scatterCommand;
  scatterCommand.mutable_scatter()->set_connection_id(
      "50000000-0000-4000-8000-000000000033");
  scatterCommand.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros);
  scatterCommand.mutable_scatter()->set_timeout_millis_override(5000);
  QueueMessage* master = scatterCommand.mutable_scatter()->mutable_master_message_context();
  master->set_message_id("40000000-0000-4000-8000-000000000400");
  master->set_payload("master");
  master->set_trace_id("70000000-0000-4000-8000-000000000400");
  MultiQueueScatterSubportMessage* alpha = scatterCommand.mutable_scatter()->add_subport_messages();
  alpha->set_subport_name("alpha");
  alpha->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000401");
  alpha->mutable_message()->set_payload("alpha");
  alpha->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000401");
  MultiQueueScatterSubportMessage* beta = scatterCommand.mutable_scatter()->add_subport_messages();
  beta->set_subport_name("beta");
  beta->mutable_message()->set_message_id("40000000-0000-4000-8000-000000000402");
  beta->mutable_message()->set_payload("beta");
  beta->mutable_message()->set_trace_id("71000000-0000-4000-8000-000000000402");
  ASSERT_TRUE(applyAndGetResult(&source, scatterCommand).ok());
  createGathererDeliveryConsumer(
      &source,
      "30000000-0000-4000-8000-000000000023",
      "50000000-0000-4000-8000-000000000023",
      "10000000-0000-4000-8000-000000000001",
      "24000000-0000-4000-8000-000000000001");

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshotMessage =
      source.buildSnapshot();
  ASSERT_TRUE(snapshotMessage.ok()) << snapshotMessage.status();
  const auto* snapshot =
      dynamic_cast<const MultiQueueSnapshotState*>(snapshotMessage->get());
  ASSERT_NE(snapshot, nullptr);

  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(*snapshot).ok());

  MultiQueueCommand gatherCommand;
  gatherCommand.mutable_gather()->set_connection_id(
      "50000000-0000-4000-8000-000000000023");
  gatherCommand.mutable_gather()->set_server_time_unix_micros(kNowUnixMicros + 1);
  const absl::StatusOr<MultiQueueResult> gatherResult =
      applyAndGetResult(&restored, gatherCommand);
  ASSERT_TRUE(gatherResult.ok()) << gatherResult.status();
  EXPECT_EQ(gatherResult->code(), MultiQueueResult::OK) << gatherResult->message();
  ASSERT_TRUE(gatherResult->has_gather_delivery());
  EXPECT_EQ(gatherResult->gather_delivery().subport_messages_size(), 2);
}


constexpr char kPromiseJobId[] = "10000000-0000-4000-8000-0000000000e1";
constexpr char kPromiseNamespaceId[] = "60000000-0000-4000-8000-0000000000e1";
constexpr char kPromiseNodeId[] = "30000000-0000-4000-8000-0000000000e1";
constexpr char kPromiseConnectionId[] = "50000000-0000-4000-8000-0000000000e1";

std::string promiseTaskQueueId() {
  return PromiseArena::taskQueueIdFromKey(
      PromiseNamespaceKey{.jobId = kPromiseJobId, .namespaceId = kPromiseNamespaceId});
}

MultiQueueResult applyOk(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(stateMachine, command);
  EXPECT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  return *result;
}

MultiQueueResult dequeuePromiseTask(
    DeterministicMultiQueueStateMachine* stateMachine,
    const int64_t serverTimeUnixMicros) {
  MultiQueueCommand command;
  command.mutable_dequeue()->set_connection_id(kPromiseConnectionId);
  command.mutable_dequeue()->set_server_time_unix_micros(serverTimeUnixMicros);
  return applyOk(stateMachine, command);
}

void buildPromiseNamespace(DeterministicMultiQueueStateMachine* stateMachine) {
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kPromiseJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(stateMachine, createJob);
  MultiQueueCommand createNode;
  createNode.mutable_create_node_id()->set_node_id(kPromiseNodeId);
  createNode.mutable_create_node_id()->set_job_id(kPromiseJobId);
  applyOk(stateMachine, createNode);

  MultiQueueCommand createNamespace;
  MultiQueueCreatePromiseNamespaceCommand* namespaceCommand =
      createNamespace.mutable_create_promise_namespace();
  namespaceCommand->set_job_id(kPromiseJobId);
  namespaceCommand->set_namespace_id(kPromiseNamespaceId);
  namespaceCommand->add_node_ids(kPromiseNodeId);
  namespaceCommand->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  const MultiQueueResult namespaceResult = applyOk(stateMachine, createNamespace);
  ASSERT_EQ(namespaceResult.impacted_queues_size(), 1);
  EXPECT_EQ(
      namespaceResult.impacted_queues(0).queue_key().queue_id(),
      promiseTaskQueueId());

  MultiQueueCommand createConnection;
  createConnection.mutable_create_connection()->set_connection_id(
      kPromiseConnectionId);
  createConnection.mutable_create_connection()->set_node_id(kPromiseNodeId);
  createConnection.mutable_create_connection()->mutable_queue_key()->set_job_id(
      kPromiseJobId);
  createConnection.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      promiseTaskQueueId());
  createConnection.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  applyOk(stateMachine, createConnection);
}

MultiQueueCommand createPromiseCommand(const std::string& activationId) {
  MultiQueueCommand command;
  command.mutable_create_promise()->set_connection_id(kPromiseConnectionId);
  command.mutable_create_promise()->set_activation_id(activationId);
  command.mutable_create_promise()->set_ordinal(0);
  command.mutable_create_promise()->set_task_spec("root-task");
  command.mutable_create_promise()->set_server_time_unix_micros(kNowUnixMicros);
  return command;
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyRunsEveryPromiseCommand) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildPromiseNamespace(&stateMachine);

  const MultiQueueResult created =
      applyOk(&stateMachine, createPromiseCommand("activation-1"));
  const std::string rootId = created.promise().root_id();
  EXPECT_FALSE(rootId.empty());
  EXPECT_FALSE(created.promise().replayed());
  ASSERT_EQ(created.impacted_queues_size(), 1);
  EXPECT_EQ(created.impacted_queues(0).queue_stats().ready_count(), 1);
  EXPECT_TRUE(
      applyOk(&stateMachine, createPromiseCommand("activation-1")).promise().replayed());

  const MultiQueueResult rootDelivery =
      dequeuePromiseTask(&stateMachine, kNowUnixMicros);
  EXPECT_EQ(rootDelivery.dequeued_message().attempt_count(), 1);

  MultiQueueResolvePromiseNodeRequest resolveRoot;
  resolveRoot.set_connection_id(kPromiseConnectionId);
  resolveRoot.set_root_id(rootId);
  resolveRoot.set_index(0);
  resolveRoot.set_epoch(1);
  const MultiQueueResult pending = stateMachine.resolvePromiseNode(resolveRoot);
  EXPECT_EQ(pending.code(), MultiQueueResult::OK) << pending.message();
  EXPECT_EQ(pending.promise().node_state(), MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  EXPECT_EQ(pending.promise().delivery_epoch(), 1);
  EXPECT_FALSE(pending.promise().cancelled());

  MultiQueueCommand fulfillCommand;
  fulfillCommand.mutable_fulfill_promise()->set_connection_id(kPromiseConnectionId);
  fulfillCommand.mutable_fulfill_promise()->set_root_id(rootId);
  fulfillCommand.mutable_fulfill_promise()->set_index(0);
  fulfillCommand.mutable_fulfill_promise()->set_epoch(1);
  fulfillCommand.mutable_fulfill_promise()->mutable_value()->set_inline_bytes("v");
  EXPECT_TRUE(applyOk(&stateMachine, fulfillCommand).promise().accepted());

  const MultiQueueResult ready = stateMachine.resolvePromiseNode(resolveRoot);
  EXPECT_EQ(ready.promise().node_state(), MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_TRUE(ready.promise().ready());

  const std::string failedRootId =
      applyOk(&stateMachine, createPromiseCommand("activation-3")).promise().root_id();
  EXPECT_EQ(
      dequeuePromiseTask(&stateMachine, kNowUnixMicros + 1)
          .dequeued_message()
          .message_id(),
      PromiseArena::taskDeliveryMessageId(failedRootId, 0));
  MultiQueueCommand failCommand;
  failCommand.mutable_fail_promise()->set_connection_id(kPromiseConnectionId);
  failCommand.mutable_fail_promise()->set_root_id(failedRootId);
  failCommand.mutable_fail_promise()->set_index(0);
  failCommand.mutable_fail_promise()->set_epoch(1);
  failCommand.mutable_fail_promise()->mutable_error()->set_inline_bytes("e");
  EXPECT_TRUE(applyOk(&stateMachine, failCommand).promise().accepted());

  const std::string secondRootId =
      applyOk(&stateMachine, createPromiseCommand("activation-2")).promise().root_id();
  MultiQueueCommand cancelCommand;
  cancelCommand.mutable_cancel_future()->set_connection_id(kPromiseConnectionId);
  cancelCommand.mutable_cancel_future()->set_root_id(secondRootId);
  cancelCommand.mutable_cancel_future()->set_reason("user");
  const MultiQueueResult cancelled = applyOk(&stateMachine, cancelCommand);
  EXPECT_TRUE(cancelled.promise().cancelled());
  EXPECT_FALSE(cancelled.promise().obsolete());

  MultiQueueCommand retireCommand;
  retireCommand.mutable_retire_future()->set_connection_id(kPromiseConnectionId);
  retireCommand.mutable_retire_future()->set_root_id(secondRootId);
  EXPECT_FALSE(applyOk(&stateMachine, retireCommand).promise().obsolete());

  MultiQueueCommand tickCommand;
  tickCommand.mutable_promise_maintenance_tick()
      ->mutable_limits()
      ->set_maintenance_budget_per_tick(4);
  EXPECT_EQ(
      applyOk(&stateMachine, tickCommand).promise().reclaimed_root_count(), 0);
}

std::string stateMachineSnapshotBytes(
    const DeterministicMultiQueueStateMachine& stateMachine) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  return snapshot.ok() ? (*snapshot)->SerializeAsString() : std::string();
}

// The bytes of a CreatePromiseNamespace entry as a state machine with thread
// heads wrote it: `thread_driver` (now reserved field 5) set to
// `threadDriver`, or absent when it is nullopt.
MultiQueueCommand legacyCreatePromiseNamespaceCommand(
    const std::optional<uint64_t> threadDriver) {
  MultiQueueCommand command;
  MultiQueueCreatePromiseNamespaceCommand* create =
      command.mutable_create_promise_namespace();
  create->set_job_id(kPromiseJobId);
  create->set_namespace_id(kPromiseNamespaceId);
  create->add_node_ids(kPromiseNodeId);
  create->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  if (threadDriver.has_value()) {
    create->GetReflection()->MutableUnknownFields(create)->AddVarint(
        5, *threadDriver);
  }
  MultiQueueCommand parsed;
  EXPECT_TRUE(parsed.ParseFromString(command.SerializeAsString()));
  return parsed;
}

// Multi-queue design §8 item 7: an old CreatePromiseNamespace entry that asks
// for a thread driver is refused on every replica and changes nothing, as a
// snapshot holding a thread driver is refused; one that does not applies.
TEST(DeterministicMultiQueueStateMachineTest, test_aCreateNamespaceAskingForAThreadDriverIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kPromiseJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(&stateMachine, createJob);
  MultiQueueCommand createNode;
  createNode.mutable_create_node_id()->set_node_id(kPromiseNodeId);
  createNode.mutable_create_node_id()->set_job_id(kPromiseJobId);
  applyOk(&stateMachine, createNode);
  const std::string before = stateMachineSnapshotBytes(stateMachine);

  const absl::StatusOr<MultiQueueResult> refused =
      applyAndGetResult(&stateMachine, legacyCreatePromiseNamespaceCommand(1));
  ASSERT_TRUE(refused.ok()) << refused.status();
  EXPECT_EQ(refused->code(), MultiQueueResult::INVALID_ARGUMENT) << refused->message();
  EXPECT_NE(refused->message().find("thread driver"), std::string::npos)
      << refused->message();
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);

  applyOk(&stateMachine, legacyCreatePromiseNamespaceCommand(0));
  EXPECT_NE(stateMachineSnapshotBytes(stateMachine), before);
  applyOk(&stateMachine, legacyCreatePromiseNamespaceCommand(std::nullopt));
}

// Promise state design §4: a root is one node, at index 0. A fulfil or fail
// at another index is NOT_FOUND through apply and changes nothing.
TEST(DeterministicMultiQueueStateMachineTest, test_completionAtANonZeroIndexIsNotFound) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildPromiseNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createPromiseCommand("activation-1")).promise().root_id();
  dequeuePromiseTask(&stateMachine, kNowUnixMicros);
  const std::string before = stateMachineSnapshotBytes(stateMachine);

  MultiQueueCommand fulfill;
  fulfill.mutable_fulfill_promise()->set_connection_id(kPromiseConnectionId);
  fulfill.mutable_fulfill_promise()->set_root_id(rootId);
  fulfill.mutable_fulfill_promise()->set_index(1);
  fulfill.mutable_fulfill_promise()->set_epoch(1);
  fulfill.mutable_fulfill_promise()->mutable_value()->set_inline_bytes("v");
  const absl::StatusOr<MultiQueueResult> fulfilled =
      applyAndGetResult(&stateMachine, fulfill);
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_EQ(fulfilled->code(), MultiQueueResult::NOT_FOUND) << fulfilled->message();

  MultiQueueCommand fail;
  fail.mutable_fail_promise()->set_connection_id(kPromiseConnectionId);
  fail.mutable_fail_promise()->set_root_id(rootId);
  fail.mutable_fail_promise()->set_index(1);
  fail.mutable_fail_promise()->set_epoch(1);
  fail.mutable_fail_promise()->mutable_error()->set_inline_bytes("e");
  const absl::StatusOr<MultiQueueResult> failed = applyAndGetResult(&stateMachine, fail);
  ASSERT_TRUE(failed.ok()) << failed.status();
  EXPECT_EQ(failed->code(), MultiQueueResult::NOT_FOUND) << failed->message();
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

// An entry written before expansion and thread heads were removed carries an
// operation whose oneof number is reserved now (ExpandPromise 29,
// BeginThreadInvocation 35). Every replica parses it as an entry with no
// operation, refuses it, and changes nothing.
TEST(DeterministicMultiQueueStateMachineTest, test_aRemovedCommandAppliesAsNoOperation) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildPromiseNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createPromiseCommand("activation-1")).promise().root_id();
  dequeuePromiseTask(&stateMachine, kNowUnixMicros);
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> before =
      stateMachine.buildSnapshot();
  ASSERT_TRUE(before.ok()) << before.status();

  for (const int removedFieldNumber : {29, 35}) {
    google::protobuf::UnknownFieldSet removed;
    google::protobuf::UnknownFieldSet body;
    body.AddLengthDelimited(1, kPromiseConnectionId);
    body.AddLengthDelimited(2, rootId);
    std::string bodyBytes;
    ASSERT_TRUE(body.SerializeToString(&bodyBytes));
    removed.AddLengthDelimited(removedFieldNumber, bodyBytes);
    std::string bytes;
    ASSERT_TRUE(removed.SerializeToString(&bytes));
    MultiQueueCommand command;
    ASSERT_TRUE(command.ParseFromString(bytes));
    ASSERT_EQ(command.operation_case(), MultiQueueCommand::OPERATION_NOT_SET);

    const absl::StatusOr<MultiQueueResult> result =
        applyAndGetResult(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(result->code(), MultiQueueResult::INVALID_ARGUMENT)
        << "field=" << removedFieldNumber;
  }
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> after =
      stateMachine.buildSnapshot();
  ASSERT_TRUE(after.ok()) << after.status();
  EXPECT_EQ((*after)->SerializeAsString(), (*before)->SerializeAsString());
}

TEST(DeterministicMultiQueueStateMachineTest, test_applyMapsPromiseErrorsToResultCodes) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildPromiseNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createPromiseCommand("activation-1")).promise().root_id();
  dequeuePromiseTask(&stateMachine, kNowUnixMicros);

  MultiQueueCommand overQuota = createPromiseCommand("activation-2");
  overQuota.mutable_create_promise()->mutable_limits()->set_max_live_roots_per_namespace(1);
  const absl::StatusOr<MultiQueueResult> rejected =
      applyAndGetResult(&stateMachine, overQuota);
  ASSERT_TRUE(rejected.ok()) << rejected.status();
  EXPECT_EQ(rejected->code(), MultiQueueResult::RESOURCE_EXHAUSTED);
  EXPECT_FALSE(rejected->has_promise());

  MultiQueueCommand staleFulfill;
  staleFulfill.mutable_fulfill_promise()->set_connection_id(kPromiseConnectionId);
  staleFulfill.mutable_fulfill_promise()->set_root_id(rootId);
  staleFulfill.mutable_fulfill_promise()->set_index(0);
  staleFulfill.mutable_fulfill_promise()->set_epoch(0);
  const absl::StatusOr<MultiQueueResult> stale =
      applyAndGetResult(&stateMachine, staleFulfill);
  ASSERT_TRUE(stale.ok()) << stale.status();
  EXPECT_EQ(stale->code(), MultiQueueResult::FAILED_PRECONDITION);

  MultiQueueResolvePromiseNodeRequest unknownRoot;
  unknownRoot.set_connection_id(kPromiseConnectionId);
  unknownRoot.set_root_id("70000000-0000-4000-8000-0000000000e1");
  EXPECT_EQ(
      stateMachine.resolvePromiseNode(unknownRoot).code(),
      MultiQueueResult::NOT_FOUND);
}

constexpr absl::string_view kKeyedJobA = "10000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kKeyedJobB = "10000000-0000-4000-8000-0000000000b1";

MultiQueueCommand createJobWithKey(
    const absl::string_view jobId,
    const std::string& connectionIdKey) {
  MultiQueueCommand command;
  command.mutable_create_job_id()->set_job_id(std::string(jobId));
  command.mutable_create_job_id()->set_connection_id_key(connectionIdKey);
  return command;
}

// MQ §13 item 11, §6.1: CreateJobId rejects a key that is not 32 bytes and
// keeps the first key on a repeat; DeleteJobId deletes the key with the job.
TEST(
    DeterministicMultiQueueStateMachineTest,
    test_createJobIdRejectsABadKeyAndKeepsTheFirstKey) {
  DeterministicMultiQueueStateMachine stateMachine;
  for (const std::string& badKey :
       {std::string(), std::string(31, 'k'), std::string(33, 'k')}) {
    const absl::StatusOr<MultiQueueResult> rejected =
        applyAndGetResult(&stateMachine, createJobWithKey(kKeyedJobA, badKey));
    ASSERT_TRUE(rejected.ok()) << rejected.status();
    EXPECT_EQ(rejected->code(), MultiQueueResult::INVALID_ARGUMENT)
        << badKey.size();
    EXPECT_EQ(
        stateMachine.getConnectionIdKey(kKeyedJobA).status().code(),
        absl::StatusCode::kNotFound);
  }

  const std::string firstKey(32, '\x11');
  const std::string secondKey(32, '\x22');
  ASSERT_EQ(
      applyAndGetResult(&stateMachine, createJobWithKey(kKeyedJobA, firstKey))
          ->code(),
      MultiQueueResult::OK);
  ASSERT_EQ(
      applyAndGetResult(&stateMachine, createJobWithKey(kKeyedJobA, secondKey))
          ->code(),
      MultiQueueResult::OK);
  const absl::StatusOr<std::string> applied =
      stateMachine.getConnectionIdKey(kKeyedJobA);
  ASSERT_TRUE(applied.ok()) << applied.status();
  EXPECT_EQ(*applied, firstKey);
  // A repeat with a bad key is still refused: the key is checked first.
  EXPECT_EQ(
      applyAndGetResult(
          &stateMachine, createJobWithKey(kKeyedJobA, std::string(5, 'k')))
          ->code(),
      MultiQueueResult::INVALID_ARGUMENT);

  MultiQueueCommand deleteJob;
  deleteJob.mutable_delete_job_id()->set_job_id(std::string(kKeyedJobA));
  ASSERT_EQ(applyAndGetResult(&stateMachine, deleteJob)->code(), MultiQueueResult::OK);
  EXPECT_EQ(
      stateMachine.getConnectionIdKey(kKeyedJobA).status().code(),
      absl::StatusCode::kNotFound);
}

// MQ §8 item 9: one key entry per job in field 12, sorted by job id, and a
// restored machine holds the same keys and snapshots to the same bytes.
TEST(DeterministicMultiQueueStateMachineTest, test_snapshotRoundTripKeepsJobKeys) {
  DeterministicMultiQueueStateMachine source;
  const std::string keyA(32, '\x0a');
  const std::string keyB(32, '\x0b');
  // Created out of order; the snapshot is sorted.
  ASSERT_EQ(
      applyAndGetResult(&source, createJobWithKey(kKeyedJobB, keyB))->code(),
      MultiQueueResult::OK);
  ASSERT_EQ(
      applyAndGetResult(&source, createJobWithKey(kKeyedJobA, keyA))->code(),
      MultiQueueResult::OK);

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      source.buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto& typed = dynamic_cast<const MultiQueueSnapshotState&>(**snapshot);
  ASSERT_EQ(typed.job_keys_sorted_by_job_id_size(), 2);
  EXPECT_EQ(typed.job_keys_sorted_by_job_id(0).job_id(), kKeyedJobA);
  EXPECT_EQ(typed.job_keys_sorted_by_job_id(0).connection_id_key(), keyA);
  EXPECT_EQ(typed.job_keys_sorted_by_job_id(1).job_id(), kKeyedJobB);
  EXPECT_EQ(typed.job_keys_sorted_by_job_id(1).connection_id_key(), keyB);

  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(**snapshot).ok());
  EXPECT_EQ(*restored.getConnectionIdKey(kKeyedJobA), keyA);
  EXPECT_EQ(*restored.getConnectionIdKey(kKeyedJobB), keyB);
  EXPECT_EQ(serializedSnapshot(restored), serializedSnapshot(source));
}

// MQ §8 restore rejection 6: a job without exactly one key entry, a key entry
// for an unknown job, or a key that is not 32 bytes. Each refusal leaves the
// target unchanged and its error does not carry the key.
TEST(DeterministicMultiQueueStateMachineTest, test_restoreRejectsInvalidJobKeys) {
  DeterministicMultiQueueStateMachine source;
  ASSERT_EQ(
      applyAndGetResult(
          &source, createJobWithKey(kKeyedJobA, std::string(32, '\x0a')))
          ->code(),
      MultiQueueResult::OK);
  ASSERT_EQ(
      applyAndGetResult(
          &source, createJobWithKey(kKeyedJobB, std::string(32, '\x0b')))
          ->code(),
      MultiQueueResult::OK);
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> built =
      source.buildSnapshot();
  ASSERT_TRUE(built.ok()) << built.status();
  const MultiQueueSnapshotState valid =
      dynamic_cast<const MultiQueueSnapshotState&>(**built);

  DeterministicMultiQueueStateMachine target;
  ASSERT_EQ(
      applyAndGetResult(
          &target, createJobWithKey(kKeyedJobA, std::string(32, '\x77')))
          ->code(),
      MultiQueueResult::OK);
  const std::string before = serializedSnapshot(target);

  struct Case {
    std::string name;
    MultiQueueSnapshotState snapshot;
    std::string expectedMessage;
  };
  std::vector<Case> cases;
  {
    Case missing{"job without a key entry", valid, "has no key entry"};
    missing.snapshot.mutable_job_keys_sorted_by_job_id()->RemoveLast();
    cases.push_back(missing);
  }
  {
    Case none{"no key entries", valid, "has no key entry"};
    none.snapshot.clear_job_keys_sorted_by_job_id();
    cases.push_back(none);
  }
  {
    Case duplicate{"two key entries for a job", valid, "more than one key entry"};
    *duplicate.snapshot.add_job_keys_sorted_by_job_id() =
        valid.job_keys_sorted_by_job_id(0);
    cases.push_back(duplicate);
  }
  {
    Case unknown{"key entry for an unknown job", valid, "unknown job_id"};
    MultiQueueJobKeyEntry* entry = unknown.snapshot.add_job_keys_sorted_by_job_id();
    entry->set_job_id("10000000-0000-4000-8000-0000000000c1");
    entry->set_connection_id_key(std::string(32, '\x0c'));
    cases.push_back(unknown);
  }
  for (const size_t badSize : {0U, 31U, 33U}) {
    Case shortKey{absl::StrCat("key of ", badSize, " bytes"), valid, "must be 32 bytes"};
    shortKey.snapshot.mutable_job_keys_sorted_by_job_id(1)->set_connection_id_key(
        std::string(badSize, '\x0b'));
    cases.push_back(shortKey);
  }

  for (const Case& testCase : cases) {
    const absl::Status status = target.restoreSnapshot(testCase.snapshot);
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument)
        << testCase.name << ": " << status;
    EXPECT_NE(status.message().find(testCase.expectedMessage), std::string::npos)
        << testCase.name << ": " << status;
    for (const MultiQueueJobKeyEntry& entry :
         valid.job_keys_sorted_by_job_id()) {
      EXPECT_EQ(status.message().find(entry.connection_id_key()), std::string::npos)
          << testCase.name;
    }
    EXPECT_EQ(serializedSnapshot(target), before) << testCase.name;
  }
  // The unmodified snapshot restores.
  EXPECT_TRUE(target.restoreSnapshot(valid).ok());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
