#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"

#include <chrono>
#include <cstdint>
#include <future>
#include <map>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/descriptor.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-000000000001";
constexpr absl::string_view kProducerNodeId =
    "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kConsumerNodeId1 =
    "30000000-0000-4000-8000-000000000002";
constexpr absl::string_view kConsumerNodeId2 =
    "30000000-0000-4000-8000-000000000003";
constexpr absl::string_view kScattererId = "35000000-0000-4000-8000-000000000001";
constexpr absl::string_view kGathererId = "36000000-0000-4000-8000-000000000001";
constexpr absl::string_view kMessageId1 = "40000000-0000-4000-8000-000000000001";
constexpr absl::string_view kMessageId2 = "40000000-0000-4000-8000-000000000002";
constexpr absl::string_view kScatterMasterMessageId =
    "40000000-0000-4000-8000-000000000010";
constexpr absl::string_view kScatterLeftMessageId =
    "40000000-0000-4000-8000-000000000011";
constexpr absl::string_view kScatterRightMessageId =
    "40000000-0000-4000-8000-000000000012";

state_machine::QueueMessage buildMessage(
    const std::string& messageId,
    const std::string& payload) {
  state_machine::QueueMessage message;
  message.set_message_id(messageId);
  message.set_payload(payload);
  return message;
}

std::string buildBinaryPayload() {
  return std::string("\x00\x11\x22\x33payload\x00\xff", 14);
}

state_machine::MultiQueueQueueKey buildQueueKey() {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(std::string(kQueueId));
  return queueKey;
}

state_machine::MultiQueueQueueKey buildReturnQueueKey() {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id("20000000-0000-4000-8000-000000000002");
  return queueKey;
}

state_machine::MultiQueueScattererKey buildScattererKey() {
  state_machine::MultiQueueScattererKey scattererKey;
  scattererKey.set_job_id(std::string(kJobId));
  scattererKey.set_scatterer_id(std::string(kScattererId));
  return scattererKey;
}

state_machine::MultiQueueGathererKey buildGathererKey() {
  state_machine::MultiQueueGathererKey gathererKey;
  gathererKey.set_job_id(std::string(kJobId));
  gathererKey.set_gatherer_id(std::string(kGathererId));
  return gathererKey;
}

constexpr absl::string_view kHibernationId = "hibernation-h1";
constexpr uint64_t kGeneration = 1;

state_machine::MultiQueueCommand buildMutationFenceCommand(
    const state_machine::MultiQueueMutationFenceCommand::Mode mode) {
  state_machine::MultiQueueCommand command;
  command.mutable_mutation_fence()->set_hibernation_id(
      std::string(kHibernationId));
  command.mutable_mutation_fence()->set_generation(kGeneration);
  command.mutable_mutation_fence()->set_mode(mode);
  return command;
}

void expectFenced(const absl::Status& status) {
  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  EXPECT_EQ(status.message(), state_machine::kMutationFencedMessage) << status;
}

std::string buildCycleUuid(const uint32_t prefix, const uint64_t suffix) {
  return absl::StrFormat(
      "%08x-0000-4000-8000-%012x",
      prefix,
      suffix & 0xFFFFFFFFFFFFULL);
}

TEST(OpNetSubstrateStateMachineAdapterTest, test_dataPlaneLifecycleAndReads) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              std::string(kProducerNodeId),
              queueKey,
              state_machine::MultiQueueConnectionType::PRODUCER)
          .ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              std::string(kConsumerNodeId1),
              queueKey,
              state_machine::MultiQueueConnectionType::CONSUMER)
          .ok());

  ASSERT_TRUE(
      adapter
          .enqueue(
              "50000000-0000-4000-8000-000000000001",
              buildMessage(std::string(kMessageId1), "payload-1"))
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      adapter.dequeue("50000000-0000-4000-8000-000000000002");
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), kMessageId1);

  ASSERT_TRUE(
      adapter.ack(
          "50000000-0000-4000-8000-000000000002", std::string(kMessageId1))
          .ok());

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueEmptyReadResult>
      queueEmpty =
          adapter.isQueueEmpty(queueKey);
  ASSERT_TRUE(queueEmpty.ok()) << queueEmpty.status();
  EXPECT_TRUE(queueEmpty->queueEmpty);
  EXPECT_GE(queueEmpty->readMetadata.lastAppliedIndex, 1);

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueStatsReadResult>
      queueStats = adapter.getQueueStats(queueKey);
  ASSERT_TRUE(queueStats.ok()) << queueStats.status();
  EXPECT_EQ(queueStats->queueStats.ready_count(), 0);
  EXPECT_EQ(queueStats->queueStats.pending_count(), 0);
  EXPECT_EQ(queueStats->queueStats.total_tracked_count(), 0);
  EXPECT_GE(queueStats->readMetadata.lastAppliedIndex, 1);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(OpNetSubstrateStateMachineAdapterTest, test_garbageCollectRequeuesExpiredPending) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId2), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              std::string(kProducerNodeId),
              queueKey,
              state_machine::MultiQueueConnectionType::PRODUCER)
          .ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              std::string(kConsumerNodeId1),
              queueKey,
              state_machine::MultiQueueConnectionType::CONSUMER)
          .ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000003",
              std::string(kConsumerNodeId2),
              queueKey,
              state_machine::MultiQueueConnectionType::CONSUMER)
          .ok());

  ASSERT_TRUE(
      adapter
          .enqueue(
              "50000000-0000-4000-8000-000000000001",
              buildMessage(std::string(kMessageId1), "payload-1"))
          .ok());
  ASSERT_TRUE(
      adapter.dequeue("50000000-0000-4000-8000-000000000002").ok());

  const absl::StatusOr<uint64_t> preExpirySweep = adapter.garbageCollect();
  ASSERT_TRUE(preExpirySweep.ok()) << preExpirySweep.status();
  EXPECT_EQ(*preExpirySweep, 0);

  std::this_thread::sleep_for(
      std::chrono::milliseconds(2 * kPendingAckMaxDurationMillis));

  const absl::StatusOr<uint64_t> expiredSweep = adapter.garbageCollect();
  ASSERT_TRUE(expiredSweep.ok()) << expiredSweep.status();
  EXPECT_EQ(*expiredSweep, 1);

  const absl::StatusOr<state_machine::QueueMessage> redelivered =
      adapter.dequeue("50000000-0000-4000-8000-000000000003");
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->message_id(), kMessageId1);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(OpNetSubstrateStateMachineAdapterTest, test_buildDiagnosticsSnapshotReportsQueueState) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              std::string(kProducerNodeId),
              queueKey,
              state_machine::MultiQueueConnectionType::PRODUCER)
          .ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              std::string(kConsumerNodeId1),
              queueKey,
              state_machine::MultiQueueConnectionType::CONSUMER)
          .ok());
  ASSERT_TRUE(
      adapter
          .enqueue(
              "50000000-0000-4000-8000-000000000001",
              buildMessage(std::string(kMessageId1), "payload-1"))
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      adapter.dequeue("50000000-0000-4000-8000-000000000002");
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), kMessageId1);

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::DiagnosticsSnapshot>
      diagnostics = adapter.buildDiagnosticsSnapshot();
  ASSERT_TRUE(diagnostics.ok()) << diagnostics.status();
  EXPECT_TRUE(diagnostics->isLeader);
  EXPECT_EQ(diagnostics->jobCount, 1);
  EXPECT_EQ(diagnostics->queueCount, 1);
  EXPECT_EQ(diagnostics->connectionCount, 2);
  EXPECT_EQ(diagnostics->nodeCount, 2);
  EXPECT_EQ(diagnostics->scattererCount, 0);
  EXPECT_EQ(diagnostics->gathererCount, 0);
  EXPECT_EQ(diagnostics->readyMessageCount, 0);
  EXPECT_EQ(diagnostics->trackedMessageCount, 1);
  EXPECT_EQ(diagnostics->pendingAckCount, 1);
  EXPECT_GE(diagnostics->readMetadata.lastAppliedIndex, 1);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(OpNetSubstrateStateMachineAdapterTest, test_bindApiIdempotencyAndValidation) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandleFirst = adapter.addProducer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kQueueId),
      "producer-port");
  ASSERT_TRUE(producerHandleFirst.ok()) << producerHandleFirst.status();
  const absl::StatusOr<std::string> producerHandleSecond = adapter.addProducer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kQueueId),
      "producer-port");
  ASSERT_TRUE(producerHandleSecond.ok()) << producerHandleSecond.status();
  EXPECT_EQ(*producerHandleFirst, *producerHandleSecond);

  const absl::StatusOr<std::string> consumerHandleFirst = adapter.addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      2);
  ASSERT_TRUE(consumerHandleFirst.ok()) << consumerHandleFirst.status();
  const absl::StatusOr<std::string> consumerHandleSecond = adapter.addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      2);
  ASSERT_TRUE(consumerHandleSecond.ok()) << consumerHandleSecond.status();
  EXPECT_EQ(*consumerHandleFirst, *consumerHandleSecond);

  // AddConsumer's max_concurrency is replicated in the consumer's binding,
  // where a new leader's deadlock detector reads it (multi-queue design
  // §6.4); a producer binding carries 0.
  const absl::StatusOr<state_machine::MultiQueueConnectionBinding> consumerBinding =
      adapter.getConnectionBinding(
          *consumerHandleFirst,
          OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
  ASSERT_TRUE(consumerBinding.ok()) << consumerBinding.status();
  EXPECT_EQ(consumerBinding->max_concurrency(), 2);
  const absl::StatusOr<state_machine::MultiQueueConnectionBinding> producerBinding =
      adapter.getConnectionBinding(
          *producerHandleFirst,
          OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
  ASSERT_TRUE(producerBinding.ok()) << producerBinding.status();
  EXPECT_EQ(producerBinding->max_concurrency(), 0);

  const absl::StatusOr<std::string> invalidLinkRef =
      adapter.addProducer(
          std::string(kProducerNodeId),
          std::string(kJobId),
          "link-ref",
          "producer-port");
  ASSERT_FALSE(invalidLinkRef.ok());
  EXPECT_EQ(invalidLinkRef.status().code(), absl::StatusCode::kInvalidArgument);

  const absl::StatusOr<std::string> invalidMaxConcurrency = adapter.addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      0);
  ASSERT_FALSE(invalidMaxConcurrency.ok());
  EXPECT_EQ(
      invalidMaxConcurrency.status().code(), absl::StatusCode::kInvalidArgument);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(OpNetSubstrateStateMachineAdapterTest, test_binaryPayloadRoundTrip) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = adapter.addProducer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kQueueId),
      "producer-port");
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = adapter.addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      1);
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  const std::string binaryPayload = buildBinaryPayload();
  ASSERT_TRUE(
      adapter
          .enqueue(
              *producerHandle,
              buildMessage(std::string(kMessageId1), binaryPayload))
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      adapter.dequeue(*consumerHandle);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->payload(), binaryPayload);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_enqueueThenDequeueToConsumerAndLegacyPathStillWorks) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000001",
              std::string(kProducerNodeId),
              queueKey,
              state_machine::MultiQueueConnectionType::PRODUCER)
          .ok());
  ASSERT_TRUE(
      adapter
          .createConnection(
              "50000000-0000-4000-8000-000000000002",
              std::string(kConsumerNodeId1),
              queueKey,
              state_machine::MultiQueueConnectionType::CONSUMER)
          .ok());

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::EnqueueThenDequeueOutcome>
      mergedPathDequeued =
      adapter.enqueueThenDequeueToConsumer(
          "50000000-0000-4000-8000-000000000001",
          "50000000-0000-4000-8000-000000000002",
          buildMessage(std::string(kMessageId1), "payload-1"));
  ASSERT_TRUE(mergedPathDequeued.ok()) << mergedPathDequeued.status();
  EXPECT_TRUE(mergedPathDequeued->status.ok());
  EXPECT_EQ(mergedPathDequeued->dequeuedMessage.message_id(), kMessageId1);

  ASSERT_TRUE(
      adapter
          .enqueue(
              "50000000-0000-4000-8000-000000000001",
              buildMessage(std::string(kMessageId2), "payload-2"))
          .ok());
  const absl::StatusOr<state_machine::QueueMessage> legacyPathDequeued =
      adapter.dequeue("50000000-0000-4000-8000-000000000002");
  ASSERT_TRUE(legacyPathDequeued.ok()) << legacyPathDequeued.status();
  EXPECT_EQ(legacyPathDequeued->message_id(), kMessageId2);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_scatterGatherLifecycleWithScattererGathererHandles) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());

  const state_machine::MultiQueueScattererKey scattererKey = buildScattererKey();
  const state_machine::MultiQueueGathererKey gathererKey = buildGathererKey();

  google::protobuf::RepeatedPtrField<std::string> gathererSubports;
  gathererSubports.Add("left");
  gathererSubports.Add("right");
  const absl::StatusOr<std::string> gathererId = adapter.createGatherer(
      gathererKey,
      gathererSubports,
      /*defaultTimeoutMillis=*/5000,
      kPendingAckMaxDurationMillis);
  ASSERT_TRUE(gathererId.ok()) << gathererId.status();
  EXPECT_TRUE(state_machine::validateUuidField("gatherer_id", *gathererId).ok());

  google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
      scatterBindings;
  state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
  leftBinding->set_subport_name("left");
  leftBinding->set_child_link_ref(absl::StrCat(kJobId, "/", kGathererId, "/left"));
  state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
  rightBinding->set_subport_name("right");
  rightBinding->set_child_link_ref(absl::StrCat(kJobId, "/", kGathererId, "/right"));

  const absl::Status createScattererStatus = adapter.createScatterer(
      scattererKey, gathererKey, scatterBindings, /*defaultTimeoutMillis=*/5000);
  ASSERT_TRUE(createScattererStatus.ok()) << createScattererStatus;

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::ScattererAttachResult>
      attachedScatterer = adapter.addScatterer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kScattererId),
      "scatter-port");
  ASSERT_TRUE(attachedScatterer.ok()) << attachedScatterer.status();
  EXPECT_TRUE(
      state_machine::validateUuidField(
          "connection_id", attachedScatterer->connectionId)
          .ok());
  EXPECT_TRUE(attachedScatterer->queueBackedSubportBindings.empty());

  const absl::StatusOr<std::string> attachedGathererHandle = adapter.addGatherer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kGathererId),
      "gather-port",
      1);
  ASSERT_TRUE(attachedGathererHandle.ok()) << attachedGathererHandle.status();
  EXPECT_TRUE(
      state_machine::validateUuidField(
          "consumer_handle", *attachedGathererHandle)
          .ok());

  state_machine::QueueMessage masterMessageContext =
      buildMessage(std::string(kScatterMasterMessageId), "master");
  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      scatterSubportMessages;
  OpNetSubstrateScatterSubportMessage* leftMessage = scatterSubportMessages.Add();
  leftMessage->set_subport_name("left");
  *leftMessage->mutable_message() =
      buildMessage(std::string(kScatterLeftMessageId), "left-payload");
  OpNetSubstrateScatterSubportMessage* rightMessage = scatterSubportMessages.Add();
  rightMessage->set_subport_name("right");
  *rightMessage->mutable_message() =
      buildMessage(std::string(kScatterRightMessageId), "right-payload");

  ASSERT_TRUE(
      adapter
          .scatter(
              attachedScatterer->connectionId,
              scatterSubportMessages,
              masterMessageContext,
              /*timeoutMillisOverride=*/0)
          .ok());

  const absl::StatusOr<OpNetSubstrateGatherDelivery> delivery = adapter.gather(
      *attachedGathererHandle);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_EQ(delivery->gather_message_id(), kScatterMasterMessageId);
  EXPECT_EQ(delivery->master_message_context().message_id(), kScatterMasterMessageId);
  EXPECT_EQ(delivery->master_message_context().payload(), "master");
  ASSERT_EQ(delivery->subport_messages_size(), 2);
  std::map<std::string, std::string> payloadBySubport;
  for (const OpNetSubstrateGatheredSubportMessage& subportMessage :
       delivery->subport_messages()) {
    payloadBySubport[subportMessage.subport_name()] =
        subportMessage.message().payload();
  }
  EXPECT_EQ(payloadBySubport["left"], "left-payload");
  EXPECT_EQ(payloadBySubport["right"], "right-payload");

  const absl::StatusOr<OpNetSubstrateGatherDelivery> secondGatherBeforeNack =
      adapter.gather(*attachedGathererHandle);
  ASSERT_FALSE(secondGatherBeforeNack.ok());
  EXPECT_EQ(secondGatherBeforeNack.status().code(), absl::StatusCode::kNotFound);

  EXPECT_TRUE(
      adapter
          .nack(
              *attachedGathererHandle,
              delivery->gather_message_id())
          .ok());
  const absl::StatusOr<OpNetSubstrateGatherDelivery> redelivered =
      adapter.gather(*attachedGathererHandle);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->gather_message_id(), delivery->gather_message_id());

  EXPECT_TRUE(
      adapter
          .ack(
              *attachedGathererHandle,
              redelivered->gather_message_id())
          .ok());
  const absl::StatusOr<OpNetSubstrateGatherDelivery> secondGatherAfterAck =
      adapter.gather(*attachedGathererHandle);
  ASSERT_FALSE(secondGatherAfterAck.ok());
  EXPECT_EQ(secondGatherAfterAck.status().code(), absl::StatusCode::kNotFound);

  // Replay the original scatter after its grouped delivery has already been
  // produced and acked. Both tickets are long gone by now, so only the scatter
  // receipt can recognize this, and the adapter samples a fresh server time for
  // the retry. It must be reported as a duplicate and must not produce a second
  // fanout or a second gather delivery.
  const absl::Status replayedScatter = adapter.scatter(
      attachedScatterer->connectionId,
      scatterSubportMessages,
      masterMessageContext,
      /*timeoutMillisOverride=*/0);
  EXPECT_EQ(replayedScatter.code(), absl::StatusCode::kAlreadyExists);
  const absl::StatusOr<OpNetSubstrateGatherDelivery> gatherAfterReplay =
      adapter.gather(*attachedGathererHandle);
  ASSERT_FALSE(gatherAfterReplay.ok());
  EXPECT_EQ(gatherAfterReplay.status().code(), absl::StatusCode::kNotFound);

  const OpNetSubstrateStateMachineAdapter::ScatterGatherTelemetrySnapshot telemetry =
      adapter.scatterGatherTelemetrySnapshotForTest();
  EXPECT_EQ(telemetry.createScattererCount, 1);
  EXPECT_EQ(telemetry.createGathererCount, 1);
  EXPECT_EQ(telemetry.scatterRequestCount, 2);
  EXPECT_EQ(telemetry.gatherRequestCount, 5);
  EXPECT_EQ(telemetry.gatherDeliveryCount, 2);
  // Still one accepted fanout, even though scatter() was called twice.
  EXPECT_EQ(telemetry.gathererParentTicketCreatedCount, 1);
  EXPECT_EQ(telemetry.gathererChildTicketCreatedCount, 2);
  EXPECT_EQ(telemetry.gathererParentTicketFulfilledCount, 2);
  EXPECT_EQ(telemetry.gathererChildTicketFulfilledCount, 4);
  EXPECT_EQ(telemetry.scatterReplayHitCount, 1);
  EXPECT_EQ(telemetry.scatterReplayConflictCount, 0);

  ASSERT_TRUE(adapter.stop().ok());
}

TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_scatterGatherLifecycleDiagnosticsRemainFlatAfterAckedCycles) {
  constexpr int kCycleCount = 1024;

  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());

  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());

  const state_machine::MultiQueueScattererKey scattererKey = buildScattererKey();
  const state_machine::MultiQueueGathererKey gathererKey = buildGathererKey();

  google::protobuf::RepeatedPtrField<std::string> gathererSubports;
  gathererSubports.Add("left");
  gathererSubports.Add("right");
  ASSERT_TRUE(
      adapter
          .createGatherer(
              gathererKey,
              gathererSubports,
              /*defaultTimeoutMillis=*/5000,
              kPendingAckMaxDurationMillis)
          .ok());

  google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
      scatterBindings;
  state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
  leftBinding->set_subport_name("left");
  leftBinding->set_child_link_ref(absl::StrCat(kJobId, "/", kGathererId, "/left"));
  state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
  rightBinding->set_subport_name("right");
  rightBinding->set_child_link_ref(absl::StrCat(kJobId, "/", kGathererId, "/right"));
  ASSERT_TRUE(
      adapter.createScatterer(
          scattererKey, gathererKey, scatterBindings, /*defaultTimeoutMillis=*/5000)
          .ok());

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::ScattererAttachResult>
      attachedScatterer = adapter.addScatterer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kScattererId),
      "scatter-port");
  ASSERT_TRUE(attachedScatterer.ok()) << attachedScatterer.status();

  const absl::StatusOr<std::string> attachedGathererHandle = adapter.addGatherer(
      std::string(kProducerNodeId),
      std::string(kJobId),
      std::string(kGathererId),
      "gather-port",
      1);
  ASSERT_TRUE(attachedGathererHandle.ok()) << attachedGathererHandle.status();

  for (int cycleIndex = 0; cycleIndex < kCycleCount; ++cycleIndex) {
    state_machine::QueueMessage masterMessageContext;
    masterMessageContext.set_message_id(
        buildCycleUuid(0x40000000, static_cast<uint64_t>(cycleIndex) + 1));
    masterMessageContext.set_payload(absl::StrCat("master-", cycleIndex));

    google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
        scatterSubportMessages;
    OpNetSubstrateScatterSubportMessage* leftMessage = scatterSubportMessages.Add();
    leftMessage->set_subport_name("left");
    leftMessage->mutable_message()->set_message_id(
        buildCycleUuid(0x41000000, static_cast<uint64_t>(cycleIndex) * 2 + 1));
    leftMessage->mutable_message()->set_payload(
        absl::StrCat("left-", cycleIndex));
    OpNetSubstrateScatterSubportMessage* rightMessage = scatterSubportMessages.Add();
    rightMessage->set_subport_name("right");
    rightMessage->mutable_message()->set_message_id(
        buildCycleUuid(0x42000000, static_cast<uint64_t>(cycleIndex) * 2 + 2));
    rightMessage->mutable_message()->set_payload(
        absl::StrCat("right-", cycleIndex));

    ASSERT_TRUE(
        adapter
            .scatter(
                attachedScatterer->connectionId,
                scatterSubportMessages,
                masterMessageContext,
                /*timeoutMillisOverride=*/0)
            .ok())
        << "cycle_index=" << cycleIndex;

    const absl::StatusOr<OpNetSubstrateGatherDelivery> delivery = adapter.gather(
        *attachedGathererHandle);
    ASSERT_TRUE(delivery.ok()) << delivery.status() << " cycle_index=" << cycleIndex;
    EXPECT_EQ(delivery->gather_message_id(), masterMessageContext.message_id());
    EXPECT_EQ(delivery->subport_messages_size(), 2);

    ASSERT_TRUE(
        adapter
            .ack(
                *attachedGathererHandle,
                delivery->gather_message_id())
            .ok())
        << "cycle_index=" << cycleIndex;
  }

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::DiagnosticsSnapshot>
      diagnostics = adapter.buildDiagnosticsSnapshot();
  ASSERT_TRUE(diagnostics.ok()) << diagnostics.status();
  EXPECT_TRUE(diagnostics->isLeader);
  EXPECT_EQ(diagnostics->jobCount, 1);
  EXPECT_EQ(diagnostics->nodeCount, 1);
  EXPECT_EQ(diagnostics->scattererCount, 1);
  EXPECT_EQ(diagnostics->gathererCount, 1);
  EXPECT_EQ(diagnostics->readyMessageCount, 0);
  EXPECT_EQ(diagnostics->trackedMessageCount, 0);
  EXPECT_EQ(diagnostics->pendingAckCount, 0);
  EXPECT_EQ(diagnostics->gathererParentTicketCount, 0);
  EXPECT_EQ(diagnostics->gathererChildTicketCount, 0);
  EXPECT_EQ(diagnostics->gathererDeliveryReadyMessageCount, 0);
  EXPECT_EQ(diagnostics->gathererDeliveryTrackedMessageCount, 0);
  EXPECT_EQ(diagnostics->gathererDeliveryPendingAckCount, 0);

  const OpNetSubstrateStateMachineAdapter::ScatterGatherTelemetrySnapshot telemetry =
      adapter.scatterGatherTelemetrySnapshotForTest();
  EXPECT_EQ(telemetry.scatterRequestCount, kCycleCount);
  EXPECT_EQ(telemetry.gatherDeliveryCount, kCycleCount);
  EXPECT_EQ(telemetry.gathererParentTicketCreatedCount, kCycleCount);
  EXPECT_EQ(telemetry.gathererParentTicketFulfilledCount, kCycleCount);
  EXPECT_EQ(telemetry.gathererChildTicketCreatedCount, 2 * kCycleCount);
  EXPECT_EQ(telemetry.gathererChildTicketFulfilledCount, 2 * kCycleCount);

  ASSERT_TRUE(adapter.stop().ok());
}

// Substrate design §5.3: SET answers the log index at which its entry
// applied, and a replay answers its own later index (multi-queue design
// §11.1).
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_setMutationFenceAnswersTheIndexItAppliedAt) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  EXPECT_FALSE(adapter.appliedFence().has_value());

  executor.setLogTerm(7);
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
      fenced = adapter.setMutationFence(std::string(kHibernationId), kGeneration);
  ASSERT_TRUE(fenced.ok()) << fenced.status();
  EXPECT_FALSE(fenced->replayed);
  EXPECT_EQ(fenced->fenceIndex, executor.appliedIndexInfo().lastAppliedIndex);
  EXPECT_EQ(fenced->fenceIndex, 2);
  // The term of the entry the SET applied at.
  EXPECT_EQ(fenced->fenceTerm, 7);
  ASSERT_TRUE(adapter.appliedFence().has_value());
  EXPECT_EQ(adapter.appliedFence()->hibernationId, kHibernationId);
  EXPECT_EQ(adapter.appliedFence()->generation, kGeneration);

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
      replayed =
          adapter.setMutationFence(std::string(kHibernationId), kGeneration);
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_EQ(replayed->fenceIndex, 3);
  EXPECT_EQ(replayed->fenceTerm, 7);

  // A replay in a later term answers its own entry's term.
  executor.setLogTerm(9);
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
      laterTerm =
          adapter.setMutationFence(std::string(kHibernationId), kGeneration);
  ASSERT_TRUE(laterTerm.ok()) << laterTerm.status();
  EXPECT_EQ(laterTerm->fenceIndex, 4);
  EXPECT_EQ(laterTerm->fenceTerm, 9);

  ASSERT_TRUE(adapter.stop().ok());
}

// Substrate design §14.1: once the fence has applied, the leader refuses a
// mutation before it reaches the log. A follower still answers "write
// requires leader", and the periodic commands are left to the leader's loop.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_fencedLeaderRefusesMutationsBeforeReplication) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.setMutationFence(std::string(kHibernationId), kGeneration).ok());
  const size_t entriesAfterFence = executor.replicatedCommands().size();

  expectFenced(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)));
  expectFenced(adapter.createQueue(buildQueueKey(), kPendingAckMaxDurationMillis));
  expectFenced(adapter.deleteJobId(std::string(kJobId), true));
  EXPECT_EQ(executor.replicatedCommands().size(), entriesAfterFence);

  // The periodic garbage collect is not refused at submission: it reaches the
  // log, and the state machine rejects it.
  const absl::StatusOr<uint64_t> collected = adapter.garbageCollect();
  ASSERT_FALSE(collected.ok());
  expectFenced(collected.status());
  EXPECT_EQ(executor.replicatedCommands().size(), entriesAfterFence + 1);

  executor.setLeader(false);
  const absl::Status followerStatus =
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId));
  EXPECT_EQ(followerStatus.code(), absl::StatusCode::kUnavailable);
  EXPECT_NE(
      followerStatus.message().find("write requires leader"),
      absl::string_view::npos)
      << followerStatus;
  executor.setLeader(true);

  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome>
      cleared =
          adapter.clearMutationFence(std::string(kHibernationId), kGeneration);
  ASSERT_TRUE(cleared.ok()) << cleared.status();
  EXPECT_FALSE(cleared->replayed);
  // The log index at which the CLEAR applied.
  EXPECT_EQ(cleared->clearIndex, executor.appliedIndexInfo().lastAppliedIndex);
  EXPECT_GT(cleared->clearIndex, 0);
  EXPECT_FALSE(adapter.appliedFence().has_value());
  EXPECT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());

  // A repeated CLEAR answers its own, later, entry's index.
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome>
      repeated =
          adapter.clearMutationFence(std::string(kHibernationId), kGeneration);
  ASSERT_TRUE(repeated.ok()) << repeated.status();
  EXPECT_TRUE(repeated->replayed);
  EXPECT_EQ(
      repeated->clearIndex, executor.appliedIndexInfo().lastAppliedIndex);
  EXPECT_GT(repeated->clearIndex, cleared->clearIndex);

  ASSERT_TRUE(adapter.stop().ok());
}

// Substrate design §8: a mutation that passes the submission check and is
// then rejected by the fence at apply (the fence applied in between) reaches
// the caller as Unavailable "fenced, retry after resume", never Internal.
// The commit path applies to a second, fenced state machine, so the
// adapter's own (unfenced) state lets the command through to the log.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_fenceRejectionAtApplyIsUnavailable) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  state_machine::DeterministicMultiQueueStateMachine committedStateMachine;
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> fenceResult =
      committedStateMachine.apply(
          buildMutationFenceCommand(
              state_machine::MultiQueueMutationFenceCommand::SET),
          0);
  ASSERT_TRUE(fenceResult.ok()) << fenceResult.status();
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), &committedStateMachine);
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  ASSERT_FALSE(adapter.appliedFence().has_value());

  const absl::Status status = adapter.createJobId(std::string(kJobId));
  expectFenced(status);
  EXPECT_EQ(status.message(), state_machine::kMutationFencedMessage);
  EXPECT_EQ(executor.replicatedCommands().size(), 1);

  ASSERT_TRUE(adapter.stop().ok());
}

// Captures the leader-start WARNINGs (substrate design §7.1) while alive.
class LeaderStartWarningCapture final : public absl::LogSink {
 public:
  LeaderStartWarningCapture() { absl::AddLogSink(this); }
  ~LeaderStartWarningCapture() override { absl::RemoveLogSink(this); }

  void Send(const absl::LogEntry& entry) override {
    if (entry.log_severity() != absl::LogSeverity::kWarning ||
        entry.text_message().find(
            OpNetSubstrateStateMachineAdapter::kLeaderStartWithoutSamplesMessage) ==
            absl::string_view::npos) {
      return;
    }
    std::lock_guard<std::mutex> lock(mutex_);
    messages_.emplace_back(entry.text_message());
  }

  std::vector<std::string> takeMessages() {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> messages;
    messages.swap(messages_);
    return messages;
  }

 private:
  std::mutex mutex_;
  std::vector<std::string> messages_;
};

// Substrate design §7.1 through the real adapter, state machine and
// leadership observer, with injected clocks and the sampler driven by hand.
struct ReplicatedTimeFixture {
  static constexpr int64_t kMillisecond = 1000;
  static constexpr int64_t kSecond = 1000 * kMillisecond;

  int64_t wall = 1'790'000'000LL * kSecond;
  int64_t monotonic = 50 * kSecond;
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter{
      &executor,
      std::make_unique<state_machine::DeterministicMultiQueueStateMachine>(),
      std::make_unique<OpNetSubstrateCommandCodecAdapter>(),
      std::make_unique<OpNetSubstrateSnapshotCodecAdapter>(),
      OpNetSubstrateStateMachineAdapter::TimeSourceOptions{
          .clocks =
              {
                  .wallUnixMicros = [this]() { return wall; },
                  .monotonicMicros = [this]() { return monotonic; },
              },
          .runSampler = false,
      }};

  ReplicatedTimeFixture() {
    executor.bindCommitApplyPath(
        adapter.commandCodecForTest(), adapter.stateMachineForTest());
  }

  state_machine::DeterministicMultiQueueStateMachine* stateMachine() {
    return adapter.stateMachineForTest();
  }

  int64_t appliedFence() { return stateMachine()->appliedFencedTime().unixMicros; }

  // Another replica leads at cluster time monotonic + clusterMinusMonotonic:
  // its fences apply here every 100 ms while this replica reads C every 1 ms.
  void followFor(const int millis, const int64_t clusterMinusMonotonic) {
    for (int elapsed = 1; elapsed <= millis; ++elapsed) {
      monotonic += kMillisecond;
      wall += kMillisecond;
      if (elapsed % 100 == 0) {
        state_machine::MultiQueueCommand fenceTick;
        fenceTick.mutable_time_fence_tick()->set_fenced_unix_micros(
            monotonic + clusterMinusMonotonic);
        ASSERT_TRUE(stateMachine()->apply(fenceTick, 0).ok());
      }
      adapter.timeSourceForTest()->sampleOnce();
    }
  }
};

TEST(OpNetSubstrateStateMachineAdapterTest,
     test_replicatedTimeFreezesFromAppliedFencesAtLeaderStart) {
  ReplicatedTimeFixture fixture;
  constexpr int64_t kSecond = ReplicatedTimeFixture::kSecond;

  LeaderStartWarningCapture warnings;
  // The fake executor leads from the start: no samples, so the bootstrap
  // seeds wall - monotonic, and the fence tick commits that time. No fence
  // had committed, so it is not a WARNING.
  ASSERT_TRUE(fixture.adapter.start().ok());
  EXPECT_TRUE(warnings.takeMessages().empty());
  EXPECT_EQ(fixture.appliedFence(), 0);
  ASSERT_TRUE(fixture.adapter.publishTimeFenceTick().ok());
  EXPECT_EQ(fixture.appliedFence(), fixture.wall);
  const int64_t clusterMinusMonotonic = fixture.wall - fixture.monotonic;

  // Another replica leads, continuing this one's time; this one samples
  // each applied fence once ten have given it a velocity (3 s: twenty
  // samples, enough to be confident).
  fixture.executor.setLeader(false);
  fixture.followFor(3000, clusterMinusMonotonic);
  EXPECT_EQ(
      fixture.appliedFence(), fixture.monotonic + clusterMinusMonotonic);

  // No leader for 5 s, and the wall clock steps an hour. The executor's
  // leader start freezes the window's offset, so the next fence continues
  // cluster time with the gap counted.
  fixture.monotonic += 5 * kSecond;
  fixture.wall += 3600 * kSecond;
  for (int read = 0; read < 100; ++read) {
    fixture.adapter.timeSourceForTest()->sampleOnce();
  }
  fixture.executor.setLeader(true);
  ASSERT_TRUE(fixture.adapter.publishTimeFenceTick().ok());
  EXPECT_EQ(
      fixture.appliedFence(), fixture.monotonic + clusterMinusMonotonic);
  // A confident start is not a WARNING.
  EXPECT_TRUE(warnings.takeMessages().empty());

  // Stepping down and leading again at once: the stop cleared the increase
  // history, so there is no velocity yet and the start seeds from the wall
  // clock, with a WARNING (a fence has committed).
  fixture.executor.setLeader(false);
  fixture.executor.setLeader(true);
  const std::vector<std::string> quick = warnings.takeMessages();
  ASSERT_EQ(quick.size(), 1U);
  EXPECT_NE(quick[0].find(" reason=no_velocity_yet "), std::string::npos)
      << quick[0];
  EXPECT_NE(quick[0].find(" v=none "), std::string::npos) << quick[0];
  EXPECT_NE(quick[0].find(" wall_seed_minus_last_fence_micros="), std::string::npos)
      << quick[0];

  ASSERT_TRUE(fixture.adapter.stop().ok());
}

// G3 (substrate design §7.1): a leader change must not expire leases its
// holders could not renew while there was no leader. The new leader rebases
// every pending lease to a full lease from its start, through the replicated
// `lease_grace` command, before its first expiry sweep.
TEST(OpNetSubstrateStateMachineAdapterTest,
     test_aLeaderChangeGivesHeldDeliveriesAFullLeaseBeforeExpiringThem) {
  ReplicatedTimeFixture fixture;
  constexpr int64_t kSecond = ReplicatedTimeFixture::kSecond;
  constexpr int64_t kLeaseMillis = 10'000;
  const std::string producer = "50000000-0000-4000-8000-000000000001";
  const std::string holder = "50000000-0000-4000-8000-000000000002";
  const std::string other = "50000000-0000-4000-8000-000000000003";
  OpNetSubstrateStateMachineAdapter& adapter = fixture.adapter;

  ASSERT_TRUE(adapter.start().ok());
  ASSERT_TRUE(adapter.publishTimeFenceTick().ok());
  const int64_t clusterMinusMonotonic = fixture.wall - fixture.monotonic;
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId2), std::string(kJobId)).ok());
  ASSERT_TRUE(adapter.createQueue(queueKey, kLeaseMillis).ok());
  ASSERT_TRUE(adapter
                  .createConnection(
                      producer,
                      std::string(kProducerNodeId),
                      queueKey,
                      state_machine::MultiQueueConnectionType::PRODUCER)
                  .ok());
  ASSERT_TRUE(adapter
                  .createConnection(
                      holder,
                      std::string(kConsumerNodeId1),
                      queueKey,
                      state_machine::MultiQueueConnectionType::CONSUMER)
                  .ok());
  ASSERT_TRUE(adapter
                  .createConnection(
                      other,
                      std::string(kConsumerNodeId2),
                      queueKey,
                      state_machine::MultiQueueConnectionType::CONSUMER)
                  .ok());
  ASSERT_TRUE(
      adapter.enqueue(producer, buildMessage(std::string(kMessageId1), "work")).ok());
  const absl::StatusOr<state_machine::QueueMessage> held = adapter.dequeue(holder);
  ASSERT_TRUE(held.ok()) << held.status();
  ASSERT_EQ(held->message_id(), kMessageId1);

  // The holder extends 3 s later, then the leader is lost (another replica
  // leads 3 s, so this one has samples), and nobody leads for 15 s: no extend
  // can land, and the lease (extend + 10 s) passes during the outage.
  fixture.monotonic += 3 * kSecond;
  fixture.wall += 3 * kSecond;
  ASSERT_TRUE(adapter.extendAck(holder, std::string(kMessageId1)).ok());
  fixture.executor.setLeader(false);
  fixture.followFor(3000, clusterMinusMonotonic);
  fixture.monotonic += 15 * kSecond;
  fixture.wall += 15 * kSecond;
  for (int read = 0; read < 100; ++read) {
    fixture.adapter.timeSourceForTest()->sampleOnce();
  }
  fixture.executor.setLeader(true);

  // The new leader's first sweep finds the lease rebased, not expired.
  const absl::StatusOr<uint64_t> firstSweep = adapter.garbageCollect();
  ASSERT_TRUE(firstSweep.ok()) << firstSweep.status();
  EXPECT_EQ(*firstSweep, 0U);
  EXPECT_FALSE(adapter.dequeue(other).ok());

  // The holder resumes extending: its delivery stays its own.
  for (int renewal = 0; renewal < 4; ++renewal) {
    fixture.monotonic += 3 * kSecond;
    fixture.wall += 3 * kSecond;
    ASSERT_TRUE(adapter.extendAck(holder, std::string(kMessageId1)).ok());
    const absl::StatusOr<uint64_t> sweep = adapter.garbageCollect();
    ASSERT_TRUE(sweep.ok()) << sweep.status();
    EXPECT_EQ(*sweep, 0U);
  }

  // The grace is one lease, not a pass: a holder that stops extending loses
  // the delivery one lease after its last extend.
  fixture.monotonic += 11 * kSecond;
  fixture.wall += 11 * kSecond;
  const absl::StatusOr<uint64_t> expired = adapter.garbageCollect();
  ASSERT_TRUE(expired.ok()) << expired.status();
  EXPECT_EQ(*expired, 1U);
  const absl::StatusOr<state_machine::QueueMessage> redelivered = adapter.dequeue(other);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->message_id(), kMessageId1);

  ASSERT_TRUE(adapter.stop().ok());
}

// The three G3 consumers and a delivery the holder took 10 s before its
// leader was lost: another replica leads 3 s, then nobody leads for 15 s, so
// the lease (dequeue + 10 s) ends in the gap. Leaves this replica a follower.
struct LeaseGraceFixture {
  static constexpr int64_t kSecond = ReplicatedTimeFixture::kSecond;
  static constexpr int64_t kLeaseMillis = 10'000;
  const std::string producer = "50000000-0000-4000-8000-000000000001";
  const std::string holder = "50000000-0000-4000-8000-000000000002";
  const std::string other = "50000000-0000-4000-8000-000000000003";
  ReplicatedTimeFixture time;

  void holdADeliveryAcrossALeaderlessGap() {
    OpNetSubstrateStateMachineAdapter& adapter = time.adapter;
    ASSERT_TRUE(adapter.start().ok());
    ASSERT_TRUE(adapter.publishTimeFenceTick().ok());
    const int64_t clusterMinusMonotonic = time.wall - time.monotonic;
    const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
    ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
    ASSERT_TRUE(
        adapter.createNodeId(std::string(kProducerNodeId), std::string(kJobId))
            .ok());
    ASSERT_TRUE(
        adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
            .ok());
    ASSERT_TRUE(
        adapter.createNodeId(std::string(kConsumerNodeId2), std::string(kJobId))
            .ok());
    ASSERT_TRUE(adapter.createQueue(queueKey, kLeaseMillis).ok());
    ASSERT_TRUE(adapter
                    .createConnection(
                        producer,
                        std::string(kProducerNodeId),
                        queueKey,
                        state_machine::MultiQueueConnectionType::PRODUCER)
                    .ok());
    ASSERT_TRUE(adapter
                    .createConnection(
                        holder,
                        std::string(kConsumerNodeId1),
                        queueKey,
                        state_machine::MultiQueueConnectionType::CONSUMER)
                    .ok());
    ASSERT_TRUE(adapter
                    .createConnection(
                        other,
                        std::string(kConsumerNodeId2),
                        queueKey,
                        state_machine::MultiQueueConnectionType::CONSUMER)
                    .ok());
    ASSERT_TRUE(
        adapter.enqueue(producer, buildMessage(std::string(kMessageId1), "work"))
            .ok());
    const absl::StatusOr<state_machine::QueueMessage> held =
        adapter.dequeue(holder);
    ASSERT_TRUE(held.ok()) << held.status();
    ASSERT_EQ(held->message_id(), kMessageId1);

    time.executor.setLeader(false);
    time.followFor(3000, clusterMinusMonotonic);
    time.monotonic += 15 * kSecond;
    time.wall += 15 * kSecond;
    for (int read = 0; read < 100; ++read) {
      adapter.timeSourceForTest()->sampleOnce();
    }
  }

  // The last entry this replica appended, decoded.
  state_machine::MultiQueueCommand lastAppended() {
    const std::vector<std::string>& commands = time.executor.replicatedCommands();
    EXPECT_FALSE(commands.empty());
    state_machine::MultiQueueCommand command;
    if (commands.empty()) {
      return command;
    }
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        time.adapter.commandCodecForTest()->decodeCommand(commands.back());
    EXPECT_TRUE(decoded.ok()) << decoded.status();
    if (decoded.ok()) {
      command.CopyFrom(**decoded);
    }
    return command;
  }
};

// G3: a `lease_grace` that fails to commit stops the sweep (the lease it
// would have saved stays held), and the next run appends it before sweeping.
TEST(OpNetSubstrateStateMachineAdapterTest,
     test_aFailedLeaseGraceStopsTheSweepAndIsRetried) {
  LeaseGraceFixture fixture;
  fixture.holdADeliveryAcrossALeaderlessGap();
  OpNetSubstrateStateMachineAdapter& adapter = fixture.time.adapter;
  fixture.time.executor.setLeader(true);

  // The grace fails; a sweep after it would succeed and requeue the delivery.
  fixture.time.executor.failNextReplicates(
      1, absl::UnavailableError("quorum lost"));
  const size_t entriesBefore = fixture.time.executor.replicatedCommands().size();
  const absl::StatusOr<uint64_t> failed = adapter.garbageCollect();
  ASSERT_FALSE(failed.ok()) << "swept " << *failed;
  EXPECT_NE(failed.status().message().find("quorum lost"), absl::string_view::npos)
      << failed.status();
  EXPECT_EQ(fixture.time.executor.replicatedCommands().size(), entriesBefore);
  EXPECT_FALSE(adapter.dequeue(fixture.other).ok());

  const absl::StatusOr<uint64_t> retried = adapter.garbageCollect();
  ASSERT_TRUE(retried.ok()) << retried.status();
  EXPECT_EQ(*retried, 0U);
  EXPECT_FALSE(adapter.dequeue(fixture.other).ok());

  ASSERT_TRUE(adapter.stop().ok());
}

// G3: while the mutation fence is set the state machine refuses the
// `lease_grace` at apply, and no sweep follows it into the log; the grace is
// still owed once the fence clears, and lands before the first sweep.
TEST(OpNetSubstrateStateMachineAdapterTest,
     test_aLeaseGraceRefusedWhileFencedIsOwedAfterTheFenceClears) {
  LeaseGraceFixture fixture;
  fixture.holdADeliveryAcrossALeaderlessGap();
  OpNetSubstrateStateMachineAdapter& adapter = fixture.time.adapter;
  fixture.time.executor.setLeader(true);
  ASSERT_TRUE(
      adapter.setMutationFence(std::string(kHibernationId), kGeneration).ok());

  const size_t entriesBefore = fixture.time.executor.replicatedCommands().size();
  const absl::StatusOr<uint64_t> fenced = adapter.garbageCollect();
  ASSERT_FALSE(fenced.ok()) << "swept " << *fenced;
  expectFenced(fenced.status());
  EXPECT_EQ(
      fixture.time.executor.replicatedCommands().size(), entriesBefore + 1);
  EXPECT_TRUE(fixture.lastAppended().has_lease_grace());

  ASSERT_TRUE(
      adapter.clearMutationFence(std::string(kHibernationId), kGeneration).ok());
  const absl::StatusOr<uint64_t> afterClear = adapter.garbageCollect();
  ASSERT_TRUE(afterClear.ok()) << afterClear.status();
  EXPECT_EQ(*afterClear, 0U);
  EXPECT_FALSE(adapter.dequeue(fixture.other).ok());

  ASSERT_TRUE(adapter.stop().ok());
}

// G3: a term that ends with its grace uncommitted leaves nothing behind: the
// next term sweeps only after its own leader start, and its grace carries its
// own start time, not the dropped one. Before that start (braft already
// reports the leader role) the sweep appends nothing.
TEST(OpNetSubstrateStateMachineAdapterTest,
     test_leaderStopDropsAnUncommittedLeaseGraceAndTheNextTermWaitsForItsOwn) {
  LeaseGraceFixture fixture;
  fixture.holdADeliveryAcrossALeaderlessGap();
  OpNetSubstrateStateMachineAdapter& adapter = fixture.time.adapter;
  FakeReplicatedExecutor& executor = fixture.time.executor;
  executor.setLeader(true);
  const int64_t droppedStart =
      adapter.timeSourceForTest()->sampleServerUnixMicros();

  executor.failNextReplicates(1, absl::UnavailableError("quorum lost"));
  const absl::StatusOr<uint64_t> failed = adapter.garbageCollect();
  ASSERT_FALSE(failed.ok()) << "swept " << *failed;
  EXPECT_FALSE(adapter.dequeue(fixture.other).ok());

  // The term ends; 5 s later this replica wins again, and braft reports it
  // leader before calling on_leader_start.
  executor.setLeader(false);
  fixture.time.monotonic += 5 * LeaseGraceFixture::kSecond;
  fixture.time.wall += 5 * LeaseGraceFixture::kSecond;
  for (int read = 0; read < 100; ++read) {
    adapter.timeSourceForTest()->sampleOnce();
  }
  executor.becomeLeaderBeforeLeaderStart();
  ASSERT_TRUE(adapter.isLeader());
  const size_t entriesBefore = executor.replicatedCommands().size();
  const absl::StatusOr<uint64_t> early = adapter.garbageCollect();
  ASSERT_FALSE(early.ok()) << "swept " << *early;
  EXPECT_EQ(early.status().code(), absl::StatusCode::kUnavailable);
  EXPECT_EQ(executor.replicatedCommands().size(), entriesBefore);

  executor.completeLeaderStart();
  const int64_t ownStart = adapter.timeSourceForTest()->sampleServerUnixMicros();
  ASSERT_GT(ownStart, droppedStart);
  const absl::StatusOr<uint64_t> swept = adapter.garbageCollect();
  ASSERT_TRUE(swept.ok()) << swept.status();
  EXPECT_EQ(*swept, 0U);
  EXPECT_FALSE(adapter.dequeue(fixture.other).ok());
  // Exactly one grace committed across both terms: this term's own.
  int graceCount = 0;
  int64_t gracedStart = 0;
  for (const std::string& bytes : executor.replicatedCommands()) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        adapter.commandCodecForTest()->decodeCommand(bytes);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    const auto* command =
        dynamic_cast<const state_machine::MultiQueueCommand*>(decoded->get());
    ASSERT_NE(command, nullptr);
    if (command->has_lease_grace()) {
      ++graceCount;
      gracedStart = command->lease_grace().leader_start_unix_micros();
    }
  }
  EXPECT_EQ(graceCount, 1);
  EXPECT_EQ(gracedStart, ownStart);

  ASSERT_TRUE(adapter.stop().ok());
}

// A snapshot restored into the real state machine is a baseline: the window
// empties, so a leader start right after it seeds from the wall clock rather
// than from the restored (older) C.
TEST(OpNetSubstrateStateMachineAdapterTest,
     test_replicatedTimeSnapshotRestoreEmptiesTheWindow) {
  ReplicatedTimeFixture fixture;
  constexpr int64_t kSecond = ReplicatedTimeFixture::kSecond;

  ASSERT_TRUE(fixture.adapter.start().ok());
  fixture.executor.setLeader(false);
  const int64_t clusterMinusMonotonic =
      fixture.wall - fixture.monotonic - 30 * kSecond;
  fixture.followFor(1000, clusterMinusMonotonic);
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> oldSnapshot =
      fixture.stateMachine()->buildSnapshot();
  ASSERT_TRUE(oldSnapshot.ok()) << oldSnapshot.status();
  fixture.followFor(1000, clusterMinusMonotonic);

  LeaderStartWarningCapture warnings;
  ASSERT_TRUE(fixture.stateMachine()->restoreSnapshot(**oldSnapshot).ok());
  EXPECT_EQ(fixture.stateMachine()->appliedFencedTime().restoreCount, 1U);
  fixture.adapter.timeSourceForTest()->sampleOnce();
  fixture.executor.setLeader(true);
  ASSERT_TRUE(fixture.adapter.publishTimeFenceTick().ok());
  EXPECT_EQ(fixture.appliedFence(), fixture.wall);
  // Restored, then elected with an empty window while a fence has committed:
  // one WARNING, reason no_samples, the wall seed 30 s and more past C.
  const std::vector<std::string> restored = warnings.takeMessages();
  ASSERT_EQ(restored.size(), 1U);
  EXPECT_NE(restored[0].find(" reason=no_samples "), std::string::npos)
      << restored[0];
  EXPECT_NE(restored[0].find(" samples=0 "), std::string::npos) << restored[0];

  ASSERT_TRUE(fixture.adapter.stop().ok());
}

// The connection-ID keys the adapter replicated in CreateJobId entries, in
// log order.
std::vector<std::string> replicatedJobKeys(
    const FakeReplicatedExecutor& executor,
    const OpNetSubstrateStateMachineAdapter& adapter,
    const absl::string_view jobId) {
  std::vector<std::string> keys;
  for (const std::string& commandBytes : executor.replicatedCommands()) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        adapter.commandCodecForTest()->decodeCommand(commandBytes);
    EXPECT_TRUE(decoded.ok()) << decoded.status();
    if (!decoded.ok()) {
      continue;
    }
    const auto* command =
        dynamic_cast<const state_machine::MultiQueueCommand*>(decoded->get());
    if (command != nullptr && command->has_create_job_id() &&
        command->create_job_id().job_id() == jobId) {
      keys.push_back(command->create_job_id().connection_id_key());
    }
  }
  return keys;
}

// Creates the job, the node and the queue, and binds a producer.
absl::StatusOr<std::string> bindProducerInNewJob(
    OpNetSubstrateStateMachineAdapter* adapter,
    const absl::string_view jobId,
    const absl::string_view nodeId) {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(jobId));
  queueKey.set_queue_id(std::string(kQueueId));
  if (absl::Status status = adapter->createJobId(std::string(jobId));
      !status.ok()) {
    return status;
  }
  if (absl::Status status =
          adapter->createNodeId(std::string(nodeId), std::string(jobId));
      !status.ok()) {
    return status;
  }
  if (absl::Status status =
          adapter->createQueue(queueKey, kPendingAckMaxDurationMillis);
      !status.ok()) {
    return status;
  }
  return adapter->addProducer(
      std::string(nodeId), std::string(jobId), std::string(kQueueId), "out");
}

// MQ §6.1: the leader generates a fresh 32-byte key into each CreateJobId
// command; apply keeps the first key on a repeat, so the job's derived values
// do not change.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_createJobIdReplicatesAFreshKeyAndApplyKeepsTheFirst) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());
  const absl::StatusOr<std::string> tokenBefore = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(tokenBefore.ok()) << tokenBefore.status();
  ASSERT_TRUE(adapter.createJobId(std::string(kJobId)).ok());

  const std::vector<std::string> keys =
      replicatedJobKeys(executor, adapter, kJobId);
  ASSERT_EQ(keys.size(), 2U);
  EXPECT_EQ(keys[0].size(), 32U);
  EXPECT_EQ(keys[1].size(), 32U);
  EXPECT_NE(keys[0], keys[1]);

  const absl::StatusOr<std::string> appliedKey =
      adapter.stateMachineForTest()->getConnectionIdKey(kJobId);
  ASSERT_TRUE(appliedKey.ok()) << appliedKey.status();
  EXPECT_EQ(*appliedKey, keys[0]);

  const absl::StatusOr<std::string> tokenAfter = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(tokenAfter.ok()) << tokenAfter.status();
  EXPECT_EQ(*tokenAfter, *tokenBefore);
  const absl::StatusOr<std::string> expectedToken =
      deriveNodeBindToken(keys[0], kJobId, kProducerNodeId);
  ASSERT_TRUE(expectedToken.ok());
  EXPECT_EQ(*tokenAfter, *expectedToken);

  ASSERT_TRUE(adapter.stop().ok());
}

// MQ §6.4: every bind RPC derives its connection ID from the job's K_conn,
// the IDs are UUIDs the token validator refuses, and the node bind token is
// an opnb1_ value the connection-ID validator refuses.
TEST(OpNetSubstrateStateMachineAdapterTest, test_bindsDeriveKeyedConnectionIds) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const absl::StatusOr<std::string> producerId =
      bindProducerInNewJob(&adapter, kJobId, kProducerNodeId);
  ASSERT_TRUE(producerId.ok()) << producerId.status();
  ASSERT_TRUE(
      adapter.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  const absl::StatusOr<std::string> consumerId = adapter.addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "in",
      3);
  ASSERT_TRUE(consumerId.ok()) << consumerId.status();

  const std::vector<std::string> keys =
      replicatedJobKeys(executor, adapter, kJobId);
  ASSERT_EQ(keys.size(), 1U);
  const absl::StatusOr<std::string> expectedProducerId = deriveConnectionId(
      keys[0],
      kJobId,
      kProducerNodeId,
      kQueueId,
      "out",
      state_machine::MultiQueueConnectionType::PRODUCER,
      0);
  const absl::StatusOr<std::string> expectedConsumerId = deriveConnectionId(
      keys[0],
      kJobId,
      kConsumerNodeId1,
      kQueueId,
      "in",
      state_machine::MultiQueueConnectionType::CONSUMER,
      3);
  ASSERT_TRUE(expectedProducerId.ok() && expectedConsumerId.ok());
  EXPECT_EQ(*producerId, *expectedProducerId);
  EXPECT_EQ(*consumerId, *expectedConsumerId);

  // The binding the bind created is the derived ID, and data flows through it.
  ASSERT_TRUE(
      adapter.enqueue(*producerId, buildMessage(std::string(kMessageId1), "p"))
          .ok());
  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      adapter.dequeue(*consumerId);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), kMessageId1);

  const absl::StatusOr<std::string> token = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(token.ok()) << token.status();
  EXPECT_TRUE(validateNodeBindToken(*token).ok());
  EXPECT_FALSE(validateNodeBindToken(*producerId).ok());
  EXPECT_TRUE(validateConnectionId(*producerId).ok());
  EXPECT_FALSE(validateConnectionId(*token).ok());
  // Every data-plane call validates its connection ID as one: a token is
  // refused before anything is replicated.
  const size_t entriesBefore = executor.replicatedCommands().size();
  const absl::Status tokenAsConnection =
      adapter.enqueue(*token, buildMessage(std::string(kMessageId2), "p"));
  EXPECT_EQ(tokenAsConnection.code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(tokenAsConnection.message().find(*token), absl::string_view::npos);
  EXPECT_EQ(executor.replicatedCommands().size(), entriesBefore);

  // A bind for a job that does not exist has no key to derive from.
  const absl::StatusOr<std::string> unknownJob = adapter.addProducer(
      std::string(kProducerNodeId),
      "10000000-0000-4000-8000-0000000000ff",
      std::string(kQueueId),
      "out");
  EXPECT_EQ(unknownJob.status().code(), absl::StatusCode::kNotFound);

  // A follower answers a bind as it answers any write.
  executor.setLeader(false);
  const absl::StatusOr<std::string> followerBind = adapter.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  EXPECT_EQ(followerBind.status().code(), absl::StatusCode::kUnavailable);
  EXPECT_NE(
      followerBind.status().message().find("write requires leader"),
      absl::string_view::npos)
      << followerBind.status();
  // Even for a job it has not applied yet, so the caller follows the leader
  // hint rather than taking NOT_FOUND.
  const absl::StatusOr<std::string> laggingFollowerBind = adapter.addProducer(
      std::string(kProducerNodeId),
      "10000000-0000-4000-8000-0000000000ff",
      std::string(kQueueId),
      "out");
  EXPECT_EQ(laggingFollowerBind.status().code(), absl::StatusCode::kUnavailable)
      << laggingFollowerBind.status();

  ASSERT_TRUE(adapter.stop().ok());
}

// MQ §13 item 11: the same binding tuple yields different connection IDs, and
// the same node different bind tokens, in two jobs; the key ends with its job,
// so a job recreated under the same ID derives new values.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_sameTupleInTwoJobsDerivesDifferentIdsAndTokens) {
  constexpr absl::string_view kOtherJobId =
      "10000000-0000-4000-8000-000000000002";
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);

  const absl::StatusOr<std::string> firstId =
      bindProducerInNewJob(&adapter, kJobId, kProducerNodeId);
  ASSERT_TRUE(firstId.ok()) << firstId.status();
  const absl::StatusOr<std::string> firstToken = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(firstToken.ok()) << firstToken.status();

  ASSERT_TRUE(adapter.deleteJobId(std::string(kJobId), true).ok());
  EXPECT_EQ(
      adapter.stateMachineForTest()->getConnectionIdKey(kJobId).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      adapter
          .deriveNodeBindToken(std::string(kJobId), std::string(kProducerNodeId))
          .status()
          .code(),
      absl::StatusCode::kNotFound);

  // The same node, link and port in another job.
  const absl::StatusOr<std::string> otherJobId =
      bindProducerInNewJob(&adapter, kOtherJobId, kProducerNodeId);
  ASSERT_TRUE(otherJobId.ok()) << otherJobId.status();
  const absl::StatusOr<std::string> otherJobToken = adapter.deriveNodeBindToken(
      std::string(kOtherJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(otherJobToken.ok()) << otherJobToken.status();
  EXPECT_NE(*otherJobId, *firstId);
  EXPECT_NE(*otherJobToken, *firstToken);

  // The first job recreated under its old ID gets a new key.
  ASSERT_TRUE(adapter.deleteJobId(std::string(kOtherJobId), true).ok());
  const absl::StatusOr<std::string> recreatedId =
      bindProducerInNewJob(&adapter, kJobId, kProducerNodeId);
  ASSERT_TRUE(recreatedId.ok()) << recreatedId.status();
  const absl::StatusOr<std::string> recreatedToken = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(recreatedToken.ok()) << recreatedToken.status();
  EXPECT_NE(*recreatedId, *firstId);
  EXPECT_NE(*recreatedToken, *firstToken);

  ASSERT_TRUE(adapter.stop().ok());
}

// MQ §8 item 9: the key travels in the snapshot, so a replica restored from
// it derives the same connection IDs and tokens, and a repeated bind there is
// idempotent.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_restoredReplicaDerivesTheSameIdsAndTokens) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  const absl::StatusOr<std::string> producerId =
      bindProducerInNewJob(&adapter, kJobId, kProducerNodeId);
  ASSERT_TRUE(producerId.ok()) << producerId.status();
  const absl::StatusOr<std::string> token = adapter.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(token.ok()) << token.status();

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter.stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();

  FakeReplicatedExecutor restoredExecutor;
  OpNetSubstrateStateMachineAdapter restored(&restoredExecutor);
  restoredExecutor.bindCommitApplyPath(
      restored.commandCodecForTest(), restored.stateMachineForTest());
  ASSERT_TRUE(restored.start().ok());
  ASSERT_TRUE(
      restored.stateMachineForTest()->restoreSnapshot(*snapshot->get()).ok());
  restoredExecutor.setLeader(true);

  const absl::StatusOr<std::string> restoredToken = restored.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(restoredToken.ok()) << restoredToken.status();
  EXPECT_EQ(*restoredToken, *token);
  const absl::StatusOr<std::string> rebound = restored.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  ASSERT_TRUE(rebound.ok()) << rebound.status();
  EXPECT_EQ(*rebound, *producerId);

  ASSERT_TRUE(restored.stop().ok());
  ASSERT_TRUE(adapter.stop().ok());
}

// A new leader may not yet have applied entries the previous leader
// committed (braft's `is_leader()` turns true before `on_leader_start`). Until
// it has, a bind and the token read answer Unavailable, which the client
// retries, rather than NOT_FOUND for a job that exists; once the entries are
// applied and the leader has started, both derive the values the old leader
// derived.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_newLeaderAnswersUnavailableUntilItHasAppliedItsTerm) {
  FakeReplicatedExecutor oldLeaderExecutor;
  OpNetSubstrateStateMachineAdapter oldLeader(&oldLeaderExecutor);
  oldLeaderExecutor.bindCommitApplyPath(
      oldLeader.commandCodecForTest(), oldLeader.stateMachineForTest());
  ASSERT_TRUE(oldLeader.start().ok());
  oldLeaderExecutor.setLeader(true);
  const absl::StatusOr<std::string> producerId =
      bindProducerInNewJob(&oldLeader, kJobId, kProducerNodeId);
  ASSERT_TRUE(producerId.ok()) << producerId.status();
  const absl::StatusOr<std::string> token = oldLeader.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(token.ok()) << token.status();

  FakeReplicatedExecutor newLeaderExecutor;
  OpNetSubstrateStateMachineAdapter newLeader(&newLeaderExecutor);
  newLeaderExecutor.bindCommitApplyPath(
      newLeader.commandCodecForTest(), newLeader.stateMachineForTest());
  ASSERT_TRUE(newLeader.start().ok());
  newLeaderExecutor.setLeader(false);
  newLeaderExecutor.becomeLeaderBeforeLeaderStart();
  ASSERT_TRUE(newLeader.isLeader());

  const absl::StatusOr<std::string> earlyBind = newLeader.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  EXPECT_EQ(earlyBind.status().code(), absl::StatusCode::kUnavailable)
      << earlyBind.status();
  const absl::StatusOr<std::string> earlyToken = newLeader.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  EXPECT_EQ(earlyToken.status().code(), absl::StatusCode::kUnavailable)
      << earlyToken.status();
  EXPECT_TRUE(newLeaderExecutor.replicatedCommands().empty());

  // braft applies the previous leader's committed entries, then starts the
  // leader.
  for (const std::string& commandBytes : oldLeaderExecutor.replicatedCommands()) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        newLeader.commandCodecForTest()->decodeCommand(commandBytes);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    // 0: this replay stands outside the new leader executor's log.
    ASSERT_TRUE(newLeader.stateMachineForTest()->apply(**decoded, 0).ok());
  }
  newLeaderExecutor.completeLeaderStart();

  const absl::StatusOr<std::string> lateToken = newLeader.deriveNodeBindToken(
      std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(lateToken.ok()) << lateToken.status();
  EXPECT_EQ(*lateToken, *token);
  const absl::StatusOr<std::string> lateBind = newLeader.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  ASSERT_TRUE(lateBind.ok()) << lateBind.status();
  EXPECT_EQ(*lateBind, *producerId);

  // Re-elected in a later term before the FSM caller has delivered the old
  // term's leader stop: the leadership state still says leader, but for the
  // old term, so it proves nothing about this term's apply.
  newLeaderExecutor.reelectBeforeLeaderStart();
  ASSERT_TRUE(newLeader.leadershipStateSnapshot().isLeader);
  ASSERT_NE(
      newLeader.leadershipStateSnapshot().term,
      newLeaderExecutor.currentRaftTerm());
  const absl::StatusOr<std::string> reelectedBind = newLeader.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  EXPECT_EQ(reelectedBind.status().code(), absl::StatusCode::kUnavailable)
      << reelectedBind.status();
  const absl::StatusOr<std::string> reelectedToken =
      newLeader.deriveNodeBindToken(
          std::string(kJobId), std::string(kProducerNodeId));
  EXPECT_EQ(reelectedToken.status().code(), absl::StatusCode::kUnavailable)
      << reelectedToken.status();
  newLeaderExecutor.completeLeaderStart();
  const absl::StatusOr<std::string> restartedBind = newLeader.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  ASSERT_TRUE(restartedBind.ok()) << restartedBind.status();
  EXPECT_EQ(*restartedBind, *producerId);
  const absl::StatusOr<std::string> restartedToken =
      newLeader.deriveNodeBindToken(
          std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(restartedToken.ok()) << restartedToken.status();
  EXPECT_EQ(*restartedToken, *token);

  // A leader that cannot commit refuses the bind, a log entry. The token of
  // a job it has applied still derives: a job's key never changes, and the
  // bind the token authorizes is that same refused entry.
  newLeaderExecutor.setReplicateStatus(
      absl::UnavailableError("no quorum: the leader is partitioned"));
  const absl::StatusOr<std::string> partitionedBind = newLeader.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "out");
  EXPECT_EQ(partitionedBind.status().code(), absl::StatusCode::kUnavailable)
      << partitionedBind.status();
  const absl::StatusOr<std::string> partitionedToken =
      newLeader.deriveNodeBindToken(
          std::string(kJobId), std::string(kProducerNodeId));
  ASSERT_TRUE(partitionedToken.ok()) << partitionedToken.status();
  EXPECT_EQ(*partitionedToken, *token);

  ASSERT_TRUE(newLeader.stop().ok());
  ASSERT_TRUE(oldLeader.stop().ok());
}

// A queue with one producer and one consumer connection, on a started
// leader adapter whose executor applies on the caller's thread.
void setUpProducerAndConsumer(
    OpNetSubstrateStateMachineAdapter* adapter,
    const std::string& producerId,
    const std::string& consumerId) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
  ASSERT_TRUE(adapter->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      adapter->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      adapter->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(adapter->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  ASSERT_TRUE(adapter
                  ->createConnection(
                      producerId,
                      std::string(kProducerNodeId),
                      queueKey,
                      state_machine::MultiQueueConnectionType::PRODUCER)
                  .ok());
  ASSERT_TRUE(adapter
                  ->createConnection(
                      consumerId,
                      std::string(kConsumerNodeId1),
                      queueKey,
                      state_machine::MultiQueueConnectionType::CONSUMER)
                  .ok());
}

// The local binding read is a point read beside the service, so it checks
// the local-read readiness the service's snapshot reads check: a replica
// replaying its log answers UNAVAILABLE, which the stream client retries,
// not NOT_FOUND for a connection it has not applied yet.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_localBindingReadAnswersUnavailableWhenNotReadyForLocalReads) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  const std::string producerId = "50000000-0000-4000-8000-000000000001";
  const std::string consumerId = "50000000-0000-4000-8000-000000000002";
  setUpProducerAndConsumer(&adapter, producerId, consumerId);
  const std::string unknownId = "50000000-0000-4000-8000-000000000099";
  constexpr auto kLocal = OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal;

  executor.setReadinessStatus(absl::UnavailableError("node is replaying log"));
  for (const std::string& connectionId : {consumerId, unknownId}) {
    const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
        adapter.getConnectionBinding(connectionId, kLocal);
    EXPECT_EQ(binding.status().code(), absl::StatusCode::kUnavailable)
        << binding.status();
  }

  executor.setReadinessStatus(absl::OkStatus());
  const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
      adapter.getConnectionBinding(consumerId, kLocal);
  ASSERT_TRUE(binding.ok()) << binding.status();
  EXPECT_EQ(binding->connection_type(),
            state_machine::MultiQueueConnectionType::CONSUMER);
  EXPECT_EQ(adapter.getConnectionBinding(unknownId, kLocal).status().code(),
            absl::StatusCode::kNotFound);
  ASSERT_TRUE(adapter.stop().ok());
}

// Between winning an election and applying its term's first entry a leader
// passes the leader check and the read fence while entries the previous
// leader committed may not be applied here yet. A linearizable read answers
// UNAVAILABLE until the leader has started for its term.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_linearizableReadOnANewLeaderWaitsUntilItHasAppliedItsTerm) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  setUpProducerAndConsumer(
      &adapter,
      "50000000-0000-4000-8000-000000000001",
      "50000000-0000-4000-8000-000000000002");
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  executor.setLeader(false);
  executor.becomeLeaderBeforeLeaderStart();
  ASSERT_TRUE(adapter.isLeader());
  EXPECT_EQ(adapter.isQueueEmpty(queueKey).status().code(),
            absl::StatusCode::kUnavailable);
  EXPECT_EQ(adapter.getQueueStats(queueKey).status().code(),
            absl::StatusCode::kUnavailable);

  executor.completeLeaderStart();
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueEmptyReadResult>
      queueEmpty = adapter.isQueueEmpty(queueKey);
  ASSERT_TRUE(queueEmpty.ok()) << queueEmpty.status();
  EXPECT_TRUE(queueEmpty->queueEmpty);
  ASSERT_TRUE(adapter.stop().ok());
}

// Replays the first `count` entries `source` replicated into `target`'s state
// machine, as braft applies a leader's committed entries on another replica.
void replayEntries(
    const FakeReplicatedExecutor& source,
    OpNetSubstrateStateMachineAdapter* target,
    const size_t begin,
    const size_t end) {
  for (size_t index = begin; index < end; ++index) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        target->commandCodecForTest()->decodeCommand(
            source.replicatedCommands()[index]);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    // 0: this replay stands outside the target executor's log.
    ASSERT_TRUE(target->stateMachineForTest()->apply(**decoded, 0).ok());
  }
}

// GKE stress run 7: a call's resolve was answered by a replica still
// replaying its log, NOT_FOUND "root does not exist" for a root committed
// 3 s before, and the sidecar took NOT_FOUND as final and handed the call
// over as obsolete without running it. A replica that has not applied every
// committed entry (a follower, or a new leader before its term's first entry
// applies) answers the Promise reads and a binding lookup UNAVAILABLE, never
// NOT_FOUND; once it leads with its term applied it answers from the root.
// The binding lookup and a local queue read follow the same rule.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_aReplicaBehindOnApplyNeverAnswersNotFoundForACommittedRoot) {
  constexpr absl::string_view kNamespaceId =
      "60000000-0000-4000-8000-000000000001";
  FakeReplicatedExecutor oldLeaderExecutor;
  OpNetSubstrateStateMachineAdapter oldLeader(&oldLeaderExecutor);
  oldLeaderExecutor.bindCommitApplyPath(
      oldLeader.commandCodecForTest(), oldLeader.stateMachineForTest());
  ASSERT_TRUE(oldLeader.start().ok());
  oldLeaderExecutor.setLeader(true);
  ASSERT_TRUE(oldLeader.createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      oldLeader.createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  const absl::StatusOr<std::string> taskQueueId =
      oldLeader.createPromiseNamespace(
          std::string(kJobId),
          std::string(kNamespaceId),
          {std::string(kConsumerNodeId1)},
          kPendingAckMaxDurationMillis);
  ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
  const absl::StatusOr<std::string> consumer = oldLeader.addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), *taskQueueId,
      "tasks", 1);
  ASSERT_TRUE(consumer.ok()) << consumer.status();
  const size_t entriesBeforeRoot = oldLeaderExecutor.replicatedCommands().size();
  OpNetSubstrateCreatePromiseRequest create;
  create.set_connection_id(*consumer);
  create.set_activation_id("activation-1");
  create.set_ordinal(0);
  create.set_task_spec("root-task");
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
      created = oldLeader.createPromise(create);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->promise.root_id();
  ASSERT_FALSE(rootId.empty());

  // The other replica has applied the binding but not the root.
  FakeReplicatedExecutor replicaExecutor;
  OpNetSubstrateStateMachineAdapter replica(&replicaExecutor);
  replicaExecutor.bindCommitApplyPath(
      replica.commandCodecForTest(), replica.stateMachineForTest());
  ASSERT_TRUE(replica.start().ok());
  replicaExecutor.setLeader(false);
  replayEntries(oldLeaderExecutor, &replica, 0, entriesBeforeRoot);
  OpNetSubstrateResolvePromiseNodeRequest resolve;
  resolve.set_connection_id(*consumer);
  resolve.set_root_id(rootId);
  resolve.set_index(0);
  resolve.set_epoch(0);
  const std::string unappliedConnectionId =
      "50000000-0000-4000-8000-0000000000ff";
  state_machine::MultiQueueQueueKey unappliedQueueKey;
  unappliedQueueKey.set_job_id(std::string(kJobId));
  unappliedQueueKey.set_queue_id("20000000-0000-4000-8000-0000000000ff");
  const auto expectNoFinalAnswer = [&](const absl::string_view when) {
    const absl::StatusOr<state_machine::MultiQueuePromiseResult> resolved =
        replica.resolvePromiseNode(resolve);
    EXPECT_EQ(resolved.status().code(), absl::StatusCode::kUnavailable)
        << when << ": " << resolved.status();
    const absl::StatusOr<state_machine::MultiQueuePromiseResult> future =
        replica.readFuture(*consumer, rootId);
    EXPECT_EQ(future.status().code(), absl::StatusCode::kUnavailable)
        << when << ": " << future.status();
    const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
        replica.getConnectionBinding(
            unappliedConnectionId,
            OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
    EXPECT_EQ(binding.status().code(), absl::StatusCode::kUnavailable)
        << when << ": " << binding.status();
    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueStatsReadResult>
        stats = replica.getQueueStats(unappliedQueueKey);
    EXPECT_EQ(stats.status().code(), absl::StatusCode::kUnavailable)
        << when << ": " << stats.status();
  };

  // A follower behind on apply: Unavailable with the leader hint, which the
  // node service turns into a redirect.
  expectNoFinalAnswer("follower");
  const absl::StatusOr<state_machine::MultiQueuePromiseResult> followerRead =
      replica.resolvePromiseNode(resolve);
  EXPECT_TRUE(absl::StartsWith(
      followerRead.status().message(), "write requires leader"))
      << followerRead.status();

  // Elected, but still applying the previous leader's entries.
  replicaExecutor.becomeLeaderBeforeLeaderStart();
  ASSERT_TRUE(replica.isLeader());
  expectNoFinalAnswer("new leader before its term applied");

  // braft applies the rest, then starts the leader.
  replayEntries(
      oldLeaderExecutor, &replica, entriesBeforeRoot,
      oldLeaderExecutor.replicatedCommands().size());
  replicaExecutor.completeLeaderStart();
  const absl::StatusOr<state_machine::MultiQueuePromiseResult> resolved =
      replica.resolvePromiseNode(resolve);
  ASSERT_TRUE(resolved.ok()) << resolved.status();
  EXPECT_EQ(
      resolved->node_state(),
      state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  const absl::StatusOr<state_machine::MultiQueuePromiseResult> future =
      replica.readFuture(*consumer, rootId);
  ASSERT_TRUE(future.ok()) << future.status();
  EXPECT_FALSE(future->ready());
  // A connection that does not exist is NOT_FOUND once the leader can tell.
  EXPECT_EQ(
      replica
          .getConnectionBinding(
              unappliedConnectionId,
              OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal)
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      replica
          .getQueueStats(unappliedQueueKey)
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  ASSERT_TRUE(replica.stop().ok());
  ASSERT_TRUE(oldLeader.stop().ok());
}

// A started leader adapter with a namespace, its task consumer and one
// committed root; returns the consumer and the root.
struct CommittedRoot {
  std::string consumer;
  std::string rootId;
};
absl::StatusOr<CommittedRoot> commitRoot(OpNetSubstrateStateMachineAdapter* adapter) {
  constexpr absl::string_view kNamespaceId =
      "60000000-0000-4000-8000-000000000002";
  if (absl::Status status = adapter->createJobId(std::string(kJobId));
      !status.ok()) {
    return status;
  }
  if (absl::Status status = adapter->createNodeId(
          std::string(kConsumerNodeId1), std::string(kJobId));
      !status.ok()) {
    return status;
  }
  const absl::StatusOr<std::string> taskQueueId =
      adapter->createPromiseNamespace(
          std::string(kJobId),
          std::string(kNamespaceId),
          {std::string(kConsumerNodeId1)},
          kPendingAckMaxDurationMillis);
  if (!taskQueueId.ok()) {
    return taskQueueId.status();
  }
  const absl::StatusOr<std::string> consumer = adapter->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), *taskQueueId,
      "tasks", 1);
  if (!consumer.ok()) {
    return consumer.status();
  }
  OpNetSubstrateCreatePromiseRequest create;
  create.set_connection_id(*consumer);
  create.set_activation_id("activation-1");
  create.set_ordinal(0);
  create.set_task_spec("root-task");
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
      created = adapter->createPromise(create);
  if (!created.ok()) {
    return created.status();
  }
  return CommittedRoot{
      .consumer = *consumer,
      .rootId = created->promise.root_id(),
  };
}

// The read barrier entries (MultiQueueCommand.read_barrier) `executor` has
// appended from index `from` on.
size_t countReadBarriers(
    const OpNetSubstrateStateMachineAdapter& adapter,
    const FakeReplicatedExecutor& executor,
    const size_t from) {
  size_t barriers = 0;
  for (size_t index = from; index < executor.replicatedCommands().size();
       ++index) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        adapter.commandCodecForTest()->decodeCommand(
            executor.replicatedCommands()[index]);
    if (!decoded.ok()) {
      continue;
    }
    const auto* command =
        dynamic_cast<const state_machine::MultiQueueCommand*>(decoded->get());
    if (command != nullptr && command->has_read_barrier()) {
      ++barriers;
    }
  }
  return barriers;
}

// A leader cut off from its quorum (partitioned, or deposed without knowing
// it) still reports the leader role, its term's leader start and a passing
// read fence. It must answer no read with data: the read barrier's no-op
// cannot commit, so every read answers UNAVAILABLE.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_aLeaderThatCannotCommitAnswersNoRead) {
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  const absl::StatusOr<CommittedRoot> root = commitRoot(&adapter);
  ASSERT_TRUE(root.ok()) << root.status();

  executor.setReplicateStatus(
      absl::UnavailableError("no quorum: the leader is partitioned"));
  ASSERT_TRUE(adapter.isLeader());
  ASSERT_TRUE(adapter.ensureLeaderForRequest().ok());
  OpNetSubstrateResolvePromiseNodeRequest resolve;
  resolve.set_connection_id(root->consumer);
  resolve.set_root_id(root->rootId);
  EXPECT_EQ(adapter.resolvePromiseNode(resolve).status().code(),
            absl::StatusCode::kUnavailable);
  EXPECT_EQ(adapter.readFuture(root->consumer, root->rootId).status().code(),
            absl::StatusCode::kUnavailable);
  EXPECT_EQ(
      adapter
          .getPromiseNamespaceForNode(
              std::string(kJobId), std::string(kConsumerNodeId1))
          .status()
          .code(),
      absl::StatusCode::kUnavailable);
  EXPECT_EQ(
      adapter
          .getConnectionBinding(
              "50000000-0000-4000-8000-0000000000fe",
              OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal)
          .status()
          .code(),
      absl::StatusCode::kUnavailable);
  EXPECT_EQ(adapter.getQueueStats(buildQueueKey()).status().code(),
            absl::StatusCode::kUnavailable);

  // Once it can commit again, it answers.
  executor.setReplicateStatus(absl::OkStatus());
  const absl::StatusOr<state_machine::MultiQueuePromiseResult> resolved =
      adapter.resolvePromiseNode(resolve);
  ASSERT_TRUE(resolved.ok()) << resolved.status();
  EXPECT_EQ(resolved->root_id(), root->rootId);
  ASSERT_TRUE(adapter.stop().ok());
}

// Reads share the read barrier: a read waits for the first round that starts
// after it arrived, so the reads that arrive while one round is in flight
// all ride the next one. Three reads, the last two arriving while the first
// one's no-op is still uncommitted, cost two no-op entries.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_concurrentReadsShareOneReadBarrierRound) {
  constexpr auto kHangGuard = std::chrono::seconds(30);
  FakeReplicatedExecutor executor;
  OpNetSubstrateStateMachineAdapter adapter(&executor);
  executor.bindCommitApplyPath(
      adapter.commandCodecForTest(), adapter.stateMachineForTest());
  ASSERT_TRUE(adapter.start().ok());
  executor.setLeader(true);
  const absl::StatusOr<CommittedRoot> root = commitRoot(&adapter);
  ASSERT_TRUE(root.ok()) << root.status();
  OpNetSubstrateResolvePromiseNodeRequest resolve;
  resolve.set_connection_id(root->consumer);
  resolve.set_root_id(root->rootId);
  const size_t entriesBefore = executor.replicatedCommands().size();
  const uint64_t roundsBefore = adapter.readBarrierStatsForTest().roundsStarted;

  const auto read = [&adapter, &resolve]() {
    return adapter.resolvePromiseNode(resolve).status();
  };
  executor.holdNextReplicate();
  std::future<absl::Status> first = std::async(std::launch::async, read);
  ASSERT_TRUE(executor.waitForHeldReplicate(kHangGuard))
      << "the first read never proposed its no-op";
  std::future<absl::Status> second = std::async(std::launch::async, read);
  std::future<absl::Status> third = std::async(std::launch::async, read);
  const auto guardEnd = std::chrono::steady_clock::now() + kHangGuard;
  while (adapter.readBarrierStatsForTest().readsWaiting < 2 &&
         std::chrono::steady_clock::now() < guardEnd) {
    std::this_thread::yield();
  }
  const uint64_t readsWaiting = adapter.readBarrierStatsForTest().readsWaiting;
  // Released before any assertion can return, so no read stays parked.
  executor.releaseHeldReplicate();
  EXPECT_EQ(readsWaiting, 2u);

  for (std::future<absl::Status>* result : {&first, &second, &third}) {
    ASSERT_EQ(result->wait_for(kHangGuard), std::future_status::ready);
    EXPECT_TRUE(result->get().ok());
  }
  EXPECT_EQ(adapter.readBarrierStatsForTest().roundsStarted - roundsBefore, 2u);
  EXPECT_EQ(countReadBarriers(adapter, executor, entriesBefore), 2u);
  ASSERT_TRUE(adapter.stop().ok());
}

// The OpNet command codec names a command by the set case of its
// `operation` oneof, for every case, as the braft_utils adapter asks it after
// decoding an entry: the kv_* cases, which share one message type, get
// distinct names, and a command with no operation is `operation_not_set`.
TEST(
    OpNetSubstrateStateMachineAdapterTest,
    test_commandCodecNamesEveryOperationCase) {
  const OpNetSubstrateCommandCodecAdapter codec;
  const google::protobuf::OneofDescriptor* operation =
      state_machine::MultiQueueCommand::descriptor()->FindOneofByName(
          "operation");
  ASSERT_NE(operation, nullptr);
  ASSERT_GT(operation->field_count(), 0);

  std::set<std::string> names;
  for (int i = 0; i < operation->field_count(); ++i) {
    const google::protobuf::FieldDescriptor* field = operation->field(i);
    state_machine::MultiQueueCommand command;
    command.GetReflection()->MutableMessage(&command, field);
    const absl::StatusOr<std::string> bytes = codec.encodeCommand(command);
    ASSERT_TRUE(bytes.ok()) << bytes.status();
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
        codec.decodeCommand(*bytes);
    ASSERT_TRUE(decoded.ok()) << decoded.status();
    const std::string name = codec.commandTypeName(**decoded);
    EXPECT_EQ(name, field->name());
    names.insert(name);
  }
  EXPECT_EQ(names.size(), static_cast<size_t>(operation->field_count()));
  EXPECT_TRUE(names.contains("kv_create_if_absent"));
  EXPECT_TRUE(names.contains("kv_compare_and_set"));
  EXPECT_TRUE(names.contains("kv_delete"));

  EXPECT_EQ(
      codec.commandTypeName(state_machine::MultiQueueCommand()),
      "operation_not_set");
  EXPECT_EQ(
      codec.commandTypeName(state_machine::QueueMessage()), "QueueMessage");
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
