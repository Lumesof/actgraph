// The mutation fence of multi-queue design §11.1, driven through the real
// DeterministicMultiQueueStateMachine and its real DeterministicMultiQueue.
// "No change" is checked by comparing the deterministic bytes of a snapshot
// taken before and after the entry.

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"

#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/snapshot_harness.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kTestConnectionIdKey =
    "0123456789abcdef0123456789abcdef";

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kMicrosPerMilli = 1000;
constexpr int64_t kNowUnixMicros = 1000000;

constexpr char kJobId[] = "10000000-0000-4000-8000-000000000001";
constexpr char kQueueId[] = "20000000-0000-4000-8000-000000000001";
constexpr char kProducerNodeId[] = "30000000-0000-4000-8000-000000000011";
constexpr char kConsumerNodeId[] = "30000000-0000-4000-8000-000000000021";
constexpr char kProducerConnectionId[] =
    "50000000-0000-4000-8000-000000000001";
constexpr char kConsumerConnectionId[] =
    "50000000-0000-4000-8000-000000000101";

// Hibernation ids H; each hibernation of a cluster carries the next G.
constexpr char kHibernation1[] = "a0000000-0000-4000-8000-000000000001";
constexpr char kHibernation2[] = "a0000000-0000-4000-8000-000000000002";
constexpr char kHibernation3[] = "a0000000-0000-4000-8000-000000000003";

absl::StatusOr<MultiQueueResult> applyAndGetResult(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
      stateMachine->apply(command, 0);
  if (!applied.ok()) {
    return applied.status();
  }
  const auto* typedResult =
      dynamic_cast<const MultiQueueResult*>(applied->get());
  if (typedResult == nullptr) {
    return absl::InternalError("apply returned non-MultiQueueResult payload");
  }
  return *typedResult;
}

// Every rejection is a domain outcome: apply itself must succeed, or the braft
// adapter would treat the entry as a determinism breach.
MultiQueueResult applyEntry(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<MultiQueueResult> result =
      applyAndGetResult(stateMachine, command);
  EXPECT_TRUE(result.ok()) << result.status();
  if (!result.ok()) {
    return MultiQueueResult();
  }
  return *result;
}

MultiQueueResult applyOk(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const MultiQueueResult result = applyEntry(stateMachine, command);
  EXPECT_EQ(result.code(), MultiQueueResult::OK) << result.message();
  return result;
}

MultiQueueCommand fenceCommand(
    const std::string& hibernationId,
    const uint64_t generation,
    const MultiQueueMutationFenceCommand::Mode mode) {
  MultiQueueCommand command;
  command.mutable_mutation_fence()->set_hibernation_id(hibernationId);
  command.mutable_mutation_fence()->set_generation(generation);
  command.mutable_mutation_fence()->set_mode(mode);
  return command;
}

MultiQueueCommand setFence(
    const std::string& hibernationId,
    const uint64_t generation) {
  return fenceCommand(
      hibernationId, generation, MultiQueueMutationFenceCommand::SET);
}

MultiQueueCommand clearFence(
    const std::string& hibernationId,
    const uint64_t generation) {
  return fenceCommand(
      hibernationId, generation, MultiQueueMutationFenceCommand::CLEAR);
}

std::string serializeDeterministic(const google::protobuf::Message& message) {
  std::string bytes;
  google::protobuf::io::StringOutputStream outputStream(&bytes);
  google::protobuf::io::CodedOutputStream codedStream(&outputStream);
  codedStream.SetSerializationDeterministic(true);
  EXPECT_TRUE(message.SerializeToCodedStream(&codedStream));
  codedStream.Trim();
  return bytes;
}

MultiQueueSnapshotState snapshotOf(
    const DeterministicMultiQueueStateMachine& stateMachine) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  if (!snapshot.ok()) {
    return MultiQueueSnapshotState();
  }
  const auto* typedSnapshot =
      dynamic_cast<const MultiQueueSnapshotState*>(snapshot->get());
  EXPECT_NE(typedSnapshot, nullptr);
  if (typedSnapshot == nullptr) {
    return MultiQueueSnapshotState();
  }
  return *typedSnapshot;
}

std::string snapshotBytes(
    const DeterministicMultiQueueStateMachine& stateMachine) {
  return serializeDeterministic(snapshotOf(stateMachine));
}

void expectFencePair(
    const MultiQueueFencePair& pair,
    const std::string& hibernationId,
    const uint64_t generation) {
  EXPECT_EQ(pair.hibernation_id(), hibernationId);
  EXPECT_EQ(pair.generation(), generation);
}

// Applies `command` and expects the given refusal with no change to state.
void expectRefusedWithNoChange(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command,
    const MultiQueueResult::Code expectedCode,
    const std::string& expectedMessagePrefix) {
  const std::string before = snapshotBytes(*stateMachine);
  const MultiQueueResult result = applyEntry(stateMachine, command);
  EXPECT_EQ(result.code(), expectedCode) << result.message();
  EXPECT_TRUE(absl::StartsWith(result.message(), expectedMessagePrefix))
      << result.message();
  EXPECT_FALSE(result.has_mutation_fence());
  EXPECT_EQ(result.changed_promise_root_ids_size(), 0);
  EXPECT_EQ(result.impacted_queues_size(), 0);
  EXPECT_EQ(snapshotBytes(*stateMachine), before);
}

void expectMutationFenced(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  expectRefusedWithNoChange(
      stateMachine,
      command,
      MultiQueueResult::UNAVAILABLE,
      std::string(kMutationFencedMessage));
}

// Applies a fence command that must succeed, returning whether it replayed.
// A replay changes nothing.
bool applyFenceOk(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const std::string before = snapshotBytes(*stateMachine);
  const MultiQueueResult result = applyOk(stateMachine, command);
  EXPECT_TRUE(result.has_mutation_fence());
  if (result.mutation_fence().replayed()) {
    EXPECT_EQ(snapshotBytes(*stateMachine), before);
  }
  return result.mutation_fence().replayed();
}

MultiQueueCommand enqueueCommand(const std::string& messageId) {
  MultiQueueCommand command;
  command.mutable_enqueue()->set_connection_id(kProducerConnectionId);
  command.mutable_enqueue()->mutable_message()->set_message_id(messageId);
  command.mutable_enqueue()->mutable_message()->set_payload("payload");
  return command;
}

MultiQueueCommand dequeueCommand(const int64_t serverTimeUnixMicros) {
  MultiQueueCommand command;
  command.mutable_dequeue()->set_connection_id(kConsumerConnectionId);
  command.mutable_dequeue()->set_server_time_unix_micros(serverTimeUnixMicros);
  return command;
}

MultiQueueCommand nackExpiredCommand(const int64_t serverTimeUnixMicros) {
  MultiQueueCommand command;
  command.mutable_nack_expired()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  return command;
}

MultiQueueCommand timeFenceTickCommand(const int64_t fencedUnixMicros) {
  MultiQueueCommand command;
  command.mutable_time_fence_tick()->set_fenced_unix_micros(fencedUnixMicros);
  command.mutable_time_fence_tick()->set_leader_wall_unix_micros(
      fencedUnixMicros);
  return command;
}

MultiQueueCommand promiseMaintenanceTickCommand(
    const int64_t serverTimeUnixMicros) {
  MultiQueueCommand command;
  command.mutable_promise_maintenance_tick()
      ->mutable_limits()
      ->set_maintenance_budget_per_tick(4);
  command.mutable_promise_maintenance_tick()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  return command;
}

std::vector<MultiQueueCommand> queueSetupCommands() {
  std::vector<MultiQueueCommand> commands;

  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  commands.push_back(createJob);

  MultiQueueCommand createQueue;
  createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id(kJobId);
  createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id(
      kQueueId);
  createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  commands.push_back(createQueue);

  for (const char* nodeId : {kProducerNodeId, kConsumerNodeId}) {
    MultiQueueCommand createNode;
    createNode.mutable_create_node_id()->set_node_id(nodeId);
    createNode.mutable_create_node_id()->set_job_id(kJobId);
    commands.push_back(createNode);
  }

  const struct {
    const char* connectionId;
    const char* nodeId;
    MultiQueueConnectionType type;
  } connections[] = {
      {kProducerConnectionId, kProducerNodeId, MultiQueueConnectionType::PRODUCER},
      {kConsumerConnectionId, kConsumerNodeId, MultiQueueConnectionType::CONSUMER},
  };
  for (const auto& connection : connections) {
    MultiQueueCommand createConnection;
    createConnection.mutable_create_connection()->set_connection_id(
        connection.connectionId);
    createConnection.mutable_create_connection()->set_node_id(connection.nodeId);
    createConnection.mutable_create_connection()
        ->mutable_queue_key()
        ->set_job_id(kJobId);
    createConnection.mutable_create_connection()
        ->mutable_queue_key()
        ->set_queue_id(kQueueId);
    createConnection.mutable_create_connection()->set_connection_type(
        connection.type);
    commands.push_back(createConnection);
  }
  return commands;
}

// A job with one queue, a producer and a consumer.
void buildQueue(DeterministicMultiQueueStateMachine* stateMachine) {
  for (const MultiQueueCommand& command : queueSetupCommands()) {
    applyOk(stateMachine, command);
  }
}

// --- §11.1 table: SET ---

TEST(MutationFenceTest, test_setWithNoFenceSetsTheFence) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);

  EXPECT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  const MultiQueueSnapshotState snapshot = snapshotOf(stateMachine);
  ASSERT_TRUE(snapshot.has_fence());
  expectFencePair(snapshot.fence(), kHibernation1, 1);
  EXPECT_FALSE(snapshot.has_last_cleared_fence());
  expectMutationFenced(&stateMachine, enqueueCommand(
      "40000000-0000-4000-8000-000000000001"));
}

TEST(MutationFenceTest, test_setOfTheFenceAlreadySetIsAReplay) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  const std::string fenced = snapshotBytes(stateMachine);
  EXPECT_TRUE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  EXPECT_EQ(snapshotBytes(stateMachine), fenced);
}

TEST(MutationFenceTest, test_setOfAnotherPairWhileFencedIsMutationFenced) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  expectMutationFenced(&stateMachine, setFence(kHibernation2, 2));
  expectMutationFenced(&stateMachine, setFence(kHibernation1, 2));
  expectMutationFenced(&stateMachine, setFence(kHibernation2, 1));

  // The fence is still (H1, 1).
  expectFencePair(snapshotOf(stateMachine).fence(), kHibernation1, 1);
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
}

TEST(MutationFenceTest, test_staleSetWithNoFenceIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 2)));

  // G equal to and below the last cleared G, for its own H and another.
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation1, 2),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation2, 2),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation2, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  EXPECT_FALSE(snapshotOf(stateMachine).has_fence());
}

TEST(MutationFenceTest, test_staleSetWhileFencedIsRefusedByGeneration) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation2, 2)));

  // Refused by generation, not by the fence: FAILED_PRECONDITION.
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation3, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  expectFencePair(snapshotOf(stateMachine).fence(), kHibernation2, 2);
}

// --- §11.1 table: CLEAR with no fence set ---

TEST(MutationFenceTest, test_clearOfTheLastClearedPairIsAReplay) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));

  EXPECT_TRUE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  EXPECT_TRUE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
}

TEST(MutationFenceTest, test_clearAboveTheLastClearedWithNoFenceRecordsIt) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);

  // No last cleared pair yet.
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  MultiQueueSnapshotState snapshot = snapshotOf(stateMachine);
  EXPECT_FALSE(snapshot.has_fence());
  ASSERT_TRUE(snapshot.has_last_cleared_fence());
  expectFencePair(snapshot.last_cleared_fence(), kHibernation1, 1);

  // Above the last cleared G.
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation2, 3)));
  snapshot = snapshotOf(stateMachine);
  EXPECT_FALSE(snapshot.has_fence());
  expectFencePair(snapshot.last_cleared_fence(), kHibernation2, 3);

  // Not fenced: mutations apply.
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
}

TEST(MutationFenceTest, test_otherClearWithNoFenceIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 2)));

  // Below the last cleared G, and the same G with another H.
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation2, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation2, 2),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectFencePair(
      snapshotOf(stateMachine).last_cleared_fence(), kHibernation1, 2);
}

// --- §11.1 table: CLEAR with the fence set ---

TEST(MutationFenceTest, test_clearOfTheFenceSetClearsItAndRecordsIt) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));

  const MultiQueueSnapshotState snapshot = snapshotOf(stateMachine);
  EXPECT_FALSE(snapshot.has_fence());
  ASSERT_TRUE(snapshot.has_last_cleared_fence());
  expectFencePair(snapshot.last_cleared_fence(), kHibernation1, 1);
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
}

TEST(MutationFenceTest, test_clearOfAnotherPairWhileFencedIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation2, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation1, 2),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation2, 2),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");

  // Still fenced.
  expectMutationFenced(
      &stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
}

// --- §11.1 table: any other command while fenced ---

TEST(MutationFenceTest, test_everyOtherCommandWhileFencedIsRejectedUnchanged) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  const std::string before = snapshotBytes(stateMachine);

  // Every arm of the operation oneof but mutation_fence and read_barrier, by
  // reflection, so an arm added later is covered without editing this test.
  // read_barrier changes nothing and answers OK while fenced (§6.6).
  const google::protobuf::OneofDescriptor* operation =
      MultiQueueCommand::descriptor()->FindOneofByName("operation");
  ASSERT_NE(operation, nullptr);
  int armsChecked = 0;
  for (int i = 0; i < operation->field_count(); ++i) {
    const google::protobuf::FieldDescriptor* arm = operation->field(i);
    if (arm->name() == "mutation_fence") {
      continue;
    }
    SCOPED_TRACE(arm->name());
    if (arm->name() == "read_barrier") {
      MultiQueueCommand barrier;
      barrier.mutable_read_barrier();
      applyOk(&stateMachine, barrier);
      ++armsChecked;
      continue;
    }
    MultiQueueCommand command;
    command.GetReflection()->MutableMessage(&command, arm);
    ASSERT_EQ(static_cast<int>(command.operation_case()), arm->number());
    expectMutationFenced(&stateMachine, command);
    ++armsChecked;
  }
  EXPECT_EQ(armsChecked, operation->field_count() - 1);

  // And an entry with no operation set.
  expectMutationFenced(&stateMachine, MultiQueueCommand());
  EXPECT_EQ(snapshotBytes(stateMachine), before);

  // Real mutations, rejected while fenced, apply and change state after the
  // resume.
  expectMutationFenced(
      &stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000002"));
  expectMutationFenced(&stateMachine, dequeueCommand(kNowUnixMicros));
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  const std::string resumed = snapshotBytes(stateMachine);
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000002"));
  const MultiQueueResult dequeued =
      applyOk(&stateMachine, dequeueCommand(kNowUnixMicros));
  EXPECT_EQ(
      dequeued.dequeued_message().message_id(),
      "40000000-0000-4000-8000-000000000001");
  EXPECT_NE(snapshotBytes(stateMachine), resumed);
}

// A message of the wrong type is a failed apply while fenced, as without a
// fence, and changes nothing.
TEST(MutationFenceTest, test_wrongMessageTypeWhileFencedFailsApplyUnchanged) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  const std::string before = snapshotBytes(stateMachine);

  const MultiQueueSnapshotState notACommand;
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
      stateMachine.apply(notACommand, 0);
  EXPECT_FALSE(applied.ok());
  EXPECT_EQ(applied.status().code(), absl::StatusCode::kInvalidArgument)
      << applied.status();
  EXPECT_EQ(snapshotBytes(stateMachine), before);
}

TEST(MutationFenceTest, test_periodicTicksWhileFencedAreRejectedUnchanged) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
  applyOk(&stateMachine, dequeueCommand(kNowUnixMicros));
  // The dequeued message's ack deadline has passed at this time.
  const int64_t expiredUnixMicros =
      kNowUnixMicros + (kPendingAckMaxDurationMillis * kMicrosPerMilli);
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));

  const std::string before = snapshotBytes(stateMachine);
  expectMutationFenced(&stateMachine, timeFenceTickCommand(expiredUnixMicros));
  expectMutationFenced(
      &stateMachine, promiseMaintenanceTickCommand(expiredUnixMicros));
  // The garbage collect pass is a nack_expired entry.
  expectMutationFenced(&stateMachine, nackExpiredCommand(expiredUnixMicros));
  EXPECT_EQ(snapshotBytes(stateMachine), before);

  // After the resume each tick applies; the two that had work to do change
  // state.
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  const MultiQueueSnapshotState resumed = snapshotOf(stateMachine);
  applyOk(&stateMachine, timeFenceTickCommand(expiredUnixMicros));
  EXPECT_EQ(
      snapshotOf(stateMachine).last_fenced_unix_micros(), expiredUnixMicros);
  EXPECT_NE(resumed.last_fenced_unix_micros(), expiredUnixMicros);
  applyOk(&stateMachine, promiseMaintenanceTickCommand(expiredUnixMicros));
  EXPECT_EQ(
      applyOk(&stateMachine, nackExpiredCommand(expiredUnixMicros))
          .expired_nack_count(),
      1);
}

// --- Validation, before the table ---

TEST(MutationFenceTest, test_malformedFenceCommandIsInvalidArgument) {
  const MultiQueueCommand malformed[] = {
      setFence("", 1),
      clearFence("", 1),
      setFence(kHibernation1, 0),
      clearFence(kHibernation1, 0),
      fenceCommand(
          kHibernation1, 1, MultiQueueMutationFenceCommand::MODE_UNSPECIFIED),
      fenceCommand(
          kHibernation1,
          1,
          static_cast<MultiQueueMutationFenceCommand::Mode>(7)),
  };

  DeterministicMultiQueueStateMachine unfenced;
  DeterministicMultiQueueStateMachine fenced;
  ASSERT_FALSE(applyFenceOk(&fenced, setFence(kHibernation1, 1)));
  for (const MultiQueueCommand& command : malformed) {
    SCOPED_TRACE(command.ShortDebugString());
    expectRefusedWithNoChange(
        &unfenced, command, MultiQueueResult::INVALID_ARGUMENT, "mutation fence");
    expectRefusedWithNoChange(
        &fenced, command, MultiQueueResult::INVALID_ARGUMENT, "mutation fence");
  }
  EXPECT_FALSE(snapshotOf(unfenced).has_fence());
  EXPECT_FALSE(snapshotOf(unfenced).has_last_cleared_fence());
  expectFencePair(snapshotOf(fenced).fence(), kHibernation1, 1);
}

// --- A16 and A17 sequences ---

TEST(MutationFenceTest, test_abortBeforeTheFenceRefusesTheDelayedSet) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);

  // The abort's CLEAR applies before its SET (A17).
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");

  // The cluster was never fenced and keeps serving.
  EXPECT_FALSE(snapshotOf(stateMachine).has_fence());
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
  // The resume is answered the same when retried.
  EXPECT_TRUE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
}

TEST(MutationFenceTest, test_setClearThenARetriedSetIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);

  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  expectRefusedWithNoChange(
      &stateMachine,
      setFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));
}

TEST(MutationFenceTest, test_twoGenerationsBackToBack) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildQueue(&stateMachine);

  EXPECT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000001"));

  EXPECT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation2, 2)));
  EXPECT_TRUE(applyFenceOk(&stateMachine, setFence(kHibernation2, 2)));
  expectMutationFenced(
      &stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000002"));
  EXPECT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation2, 2)));

  const MultiQueueSnapshotState snapshot = snapshotOf(stateMachine);
  EXPECT_FALSE(snapshot.has_fence());
  expectFencePair(snapshot.last_cleared_fence(), kHibernation2, 2);
  applyOk(&stateMachine, enqueueCommand("40000000-0000-4000-8000-000000000002"));
}

TEST(MutationFenceTest, test_strayClearOfAnOlderGenerationIsRefused) {
  DeterministicMultiQueueStateMachine stateMachine;
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&stateMachine, setFence(kHibernation2, 2)));

  // While the newer fence is set.
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");

  // And after it is cleared: no longer the last cleared pair.
  ASSERT_FALSE(applyFenceOk(&stateMachine, clearFence(kHibernation2, 2)));
  expectRefusedWithNoChange(
      &stateMachine,
      clearFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_CLEAR_REFUSED");
  expectFencePair(
      snapshotOf(stateMachine).last_cleared_fence(), kHibernation2, 2);
}

// --- Snapshot and restore ---

TEST(MutationFenceTest, test_fencedSnapshotRestoresFencedWithTheLastCleared) {
  DeterministicMultiQueueStateMachine source;
  buildQueue(&source);
  ASSERT_FALSE(applyFenceOk(&source, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&source, clearFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&source, setFence(kHibernation2, 2)));

  const MultiQueueSnapshotState snapshot = snapshotOf(source);
  ASSERT_TRUE(snapshot.has_fence());
  expectFencePair(snapshot.fence(), kHibernation2, 2);
  ASSERT_TRUE(snapshot.has_last_cleared_fence());
  expectFencePair(snapshot.last_cleared_fence(), kHibernation1, 1);

  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(snapshot).ok());
  EXPECT_EQ(snapshotBytes(restored), serializeDeterministic(snapshot));

  // Comes up fenced, and answers the fence commands as the source does.
  expectMutationFenced(
      &restored, enqueueCommand("40000000-0000-4000-8000-000000000001"));
  expectMutationFenced(&restored, timeFenceTickCommand(kNowUnixMicros));
  EXPECT_TRUE(applyFenceOk(&restored, setFence(kHibernation2, 2)));
  expectRefusedWithNoChange(
      &restored,
      setFence(kHibernation1, 1),
      MultiQueueResult::FAILED_PRECONDITION,
      "FENCE_GENERATION_STALE");
  EXPECT_FALSE(applyFenceOk(&restored, clearFence(kHibernation2, 2)));
  EXPECT_TRUE(applyFenceOk(&restored, clearFence(kHibernation2, 2)));
  applyOk(&restored, enqueueCommand("40000000-0000-4000-8000-000000000001"));
}

// Through the braft_utils snapshot harness: a replica restored from a fenced
// snapshot answers every later entry byte for byte as a full replay does.
TEST(MutationFenceTest, test_restoreFromAFencedSnapshotMatchesFullReplay) {
  std::vector<MultiQueueCommand> commands = queueSetupCommands();
  commands.push_back(enqueueCommand("40000000-0000-4000-8000-000000000001"));
  commands.push_back(setFence(kHibernation1, 1));
  commands.push_back(clearFence(kHibernation1, 1));
  commands.push_back(setFence(kHibernation2, 2));
  const size_t snapshotCommandCount = commands.size();
  // The tail, applied after the restore.
  commands.push_back(enqueueCommand("40000000-0000-4000-8000-000000000002"));
  commands.push_back(dequeueCommand(kNowUnixMicros));
  commands.push_back(timeFenceTickCommand(kNowUnixMicros));
  commands.push_back(setFence(kHibernation1, 1));
  commands.push_back(setFence(kHibernation2, 2));
  commands.push_back(clearFence(kHibernation1, 1));
  commands.push_back(clearFence(kHibernation2, 2));
  commands.push_back(enqueueCommand("40000000-0000-4000-8000-000000000002"));
  commands.push_back(dequeueCommand(kNowUnixMicros));

  std::vector<const google::protobuf::Message*> commandPointers;
  for (const MultiQueueCommand& command : commands) {
    commandPointers.push_back(&command);
  }
  DeterministicMultiQueueStateMachine snapshotSource;
  DeterministicMultiQueueStateMachine snapshotRestore;
  DeterministicMultiQueueStateMachine fullReplay;
  const lumesof::braft_utils::SnapshotHarness harness;
  const absl::StatusOr<lumesof::braft_utils::SnapshotReplayResult> verified =
      harness.verifySnapshotAndReplay(
          &snapshotSource,
          &snapshotRestore,
          &fullReplay,
          commandPointers,
          snapshotCommandCount);
  ASSERT_TRUE(verified.ok()) << verified.status();
  EXPECT_EQ(verified->snapshotPlusTailBytes, verified->fullReplayBytes);

  // The tail's time fence tick, applied while fenced, changed nothing on
  // either replica.
  MultiQueueSnapshotState finalState;
  ASSERT_TRUE(finalState.ParseFromString(verified->snapshotPlusTailBytes));
  EXPECT_FALSE(finalState.has_fence());
  expectFencePair(finalState.last_cleared_fence(), kHibernation2, 2);
  EXPECT_EQ(finalState.last_fenced_unix_micros(), 0);
}

TEST(MutationFenceTest, test_restoreRejectsEmptyHibernationIdOrZeroGeneration) {
  DeterministicMultiQueueStateMachine source;
  ASSERT_FALSE(applyFenceOk(&source, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&source, clearFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(&source, setFence(kHibernation2, 2)));
  const MultiQueueSnapshotState valid = snapshotOf(source);

  MultiQueueSnapshotState emptyFenceId = valid;
  emptyFenceId.mutable_fence()->clear_hibernation_id();
  MultiQueueSnapshotState zeroFenceGeneration = valid;
  zeroFenceGeneration.mutable_fence()->set_generation(0);
  MultiQueueSnapshotState emptyLastClearedId = valid;
  emptyLastClearedId.mutable_last_cleared_fence()->clear_hibernation_id();
  MultiQueueSnapshotState zeroLastClearedGeneration = valid;
  zeroLastClearedGeneration.mutable_last_cleared_fence()->set_generation(0);

  for (const MultiQueueSnapshotState& invalid :
       {emptyFenceId,
        zeroFenceGeneration,
        emptyLastClearedId,
        zeroLastClearedGeneration}) {
    SCOPED_TRACE(invalid.ShortDebugString());
    DeterministicMultiQueueStateMachine restored;
    const absl::Status status = restored.restoreSnapshot(invalid);
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
    // A refused restore leaves the replica as it was: not fenced.
    EXPECT_FALSE(snapshotOf(restored).has_fence());
  }

  DeterministicMultiQueueStateMachine restored;
  EXPECT_TRUE(restored.restoreSnapshot(valid).ok());
}

// A machine fenced at (H2, 2) whose last cleared pair is (H1, 1), with a time
// fence recorded.
void buildFencedTarget(DeterministicMultiQueueStateMachine* stateMachine) {
  applyOk(stateMachine, timeFenceTickCommand(kNowUnixMicros));
  ASSERT_FALSE(applyFenceOk(stateMachine, setFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(stateMachine, clearFence(kHibernation1, 1)));
  ASSERT_FALSE(applyFenceOk(stateMachine, setFence(kHibernation2, 2)));
}

TEST(MutationFenceTest, test_restoreReplacesTheFenceStateOfAFencedMachine) {
  // (a) A snapshot never fenced: the restored machine is not fenced and has
  // no last cleared pair.
  DeterministicMultiQueueStateMachine neverFenced;
  buildQueue(&neverFenced);
  const MultiQueueSnapshotState neverFencedSnapshot = snapshotOf(neverFenced);
  ASSERT_FALSE(neverFencedSnapshot.has_fence());
  ASSERT_FALSE(neverFencedSnapshot.has_last_cleared_fence());
  {
    DeterministicMultiQueueStateMachine target;
    buildFencedTarget(&target);
    ASSERT_TRUE(target.restoreSnapshot(neverFencedSnapshot).ok());
    EXPECT_EQ(
        snapshotBytes(target), serializeDeterministic(neverFencedSnapshot));
    applyOk(&target, enqueueCommand("40000000-0000-4000-8000-000000000001"));
    // No last cleared pair survives: a SET of the old one is not stale.
    EXPECT_FALSE(applyFenceOk(&target, setFence(kHibernation1, 1)));
  }

  // (b) A snapshot fenced at another pair with another last cleared pair.
  DeterministicMultiQueueStateMachine otherFence;
  buildQueue(&otherFence);
  ASSERT_FALSE(applyFenceOk(&otherFence, clearFence(kHibernation2, 4)));
  ASSERT_FALSE(applyFenceOk(&otherFence, setFence(kHibernation3, 5)));
  const MultiQueueSnapshotState otherFenceSnapshot = snapshotOf(otherFence);
  {
    DeterministicMultiQueueStateMachine target;
    buildFencedTarget(&target);
    ASSERT_TRUE(target.restoreSnapshot(otherFenceSnapshot).ok());
    EXPECT_EQ(
        snapshotBytes(target), serializeDeterministic(otherFenceSnapshot));
    const MultiQueueSnapshotState restored = snapshotOf(target);
    expectFencePair(restored.fence(), kHibernation3, 5);
    expectFencePair(restored.last_cleared_fence(), kHibernation2, 4);
    // The restored pairs decide, not the target's old ones.
    expectMutationFenced(
        &target, enqueueCommand("40000000-0000-4000-8000-000000000001"));
    EXPECT_TRUE(applyFenceOk(&target, setFence(kHibernation3, 5)));
    expectRefusedWithNoChange(
        &target,
        clearFence(kHibernation2, 2),
        MultiQueueResult::FAILED_PRECONDITION,
        "FENCE_CLEAR_REFUSED");
  }
}

TEST(MutationFenceTest, test_snapshotTheMultiQueueRefusesLeavesTheFenceState) {
  DeterministicMultiQueueStateMachine target;
  buildQueue(&target);
  buildFencedTarget(&target);
  const std::string before = snapshotBytes(target);

  // A valid fence pair, a different time fence, and a duplicate job id the
  // multi-queue refuses.
  MultiQueueSnapshotState refused;
  refused.add_job_ids_sorted("10000000-0000-4000-8000-000000000009");
  refused.add_job_ids_sorted("10000000-0000-4000-8000-000000000009");
  refused.set_last_fenced_unix_micros(kNowUnixMicros + 1);
  refused.mutable_fence()->set_hibernation_id(kHibernation3);
  refused.mutable_fence()->set_generation(5);
  refused.mutable_last_cleared_fence()->set_hibernation_id(kHibernation2);
  refused.mutable_last_cleared_fence()->set_generation(4);

  const absl::Status status = target.restoreSnapshot(refused);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_EQ(snapshotBytes(target), before);
  const MultiQueueSnapshotState after = snapshotOf(target);
  expectFencePair(after.fence(), kHibernation2, 2);
  expectFencePair(after.last_cleared_fence(), kHibernation1, 1);
  EXPECT_EQ(after.last_fenced_unix_micros(), kNowUnixMicros);
}

TEST(MutationFenceTest, test_neverFencedSnapshotCarriesNoFenceFields) {
  DeterministicMultiQueueStateMachine source;
  buildQueue(&source);
  applyOk(&source, enqueueCommand("40000000-0000-4000-8000-000000000001"));
  applyOk(&source, timeFenceTickCommand(kNowUnixMicros));

  const MultiQueueSnapshotState snapshot = snapshotOf(source);
  EXPECT_FALSE(snapshot.has_fence());
  EXPECT_FALSE(snapshot.has_last_cleared_fence());

  // Clearing fields 10 and 11 changes no byte: they were never written.
  MultiQueueSnapshotState withoutFenceFields = snapshot;
  withoutFenceFields.clear_fence();
  withoutFenceFields.clear_last_cleared_fence();
  EXPECT_EQ(
      serializeDeterministic(snapshot),
      serializeDeterministic(withoutFenceFields));

  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(snapshot).ok());
  EXPECT_EQ(snapshotBytes(restored), serializeDeterministic(snapshot));
  applyOk(&restored, enqueueCommand("40000000-0000-4000-8000-000000000002"));
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
