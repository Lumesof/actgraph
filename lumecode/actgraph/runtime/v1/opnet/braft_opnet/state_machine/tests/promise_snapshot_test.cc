// Promise snapshot, restore, limits, and reclamation (Promise state design
// §8, §9, §10). Every test runs against the real multi-queue, its real task
// queues, and, where the command path matters, the real state machine.

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>
#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kTestConnectionIdKey =
    "0123456789abcdef0123456789abcdef";

using ::testing::HasSubstr;

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kNowUnixMicros = 1000000;
constexpr int64_t kDeadlineUnixMicros = 9000000000;
constexpr char kJobId[] = "10000000-0000-4000-8000-0000000000f1";
constexpr char kUnknownJobId[] = "10000000-0000-4000-8000-0000000000f9";
constexpr char kNodeA[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kNodeB[] = "30000000-0000-4000-8000-0000000000b1";
constexpr char kUnknownNodeId[] = "30000000-0000-4000-8000-0000000000ff";
constexpr char kConnectionA[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kConnectionB[] = "50000000-0000-4000-8000-0000000000b1";
const PromiseNamespaceKey kNamespaceA{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000a1",
};
const PromiseNamespaceKey kNamespaceB{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000b1",
};

class ReclaimedRootCapacityOverride final {
 public:
  explicit ReclaimedRootCapacityOverride(const int32_t capacity)
      : previous_(FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity) {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = capacity;
  }
  ~ReclaimedRootCapacityOverride() {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = previous_;
  }

 private:
  int32_t previous_;
};

MultiQueuePromiseOutcome inlineOutcome(const std::string& bytes) {
  MultiQueuePromiseOutcome outcome;
  outcome.set_inline_bytes(bytes);
  return outcome;
}

// ---------------------------------------------------------------------------
// Multi-queue helpers.

// One job with namespace A (node A, consumer connection A) and namespace B
// (node B, consumer connection B).
void buildNamespaces(DeterministicMultiQueue* multiQueue) {
  ASSERT_TRUE(multiQueue->createJobId(kJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(multiQueue->createNodeId(kNodeA, kJobId).ok());
  ASSERT_TRUE(multiQueue->createNodeId(kNodeB, kJobId).ok());
  ASSERT_TRUE(
      multiQueue
          ->createPromiseNamespace(kNamespaceA, {kNodeA}, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(
      multiQueue
          ->createPromiseNamespace(kNamespaceB, {kNodeB}, kPendingAckMaxDurationMillis)
          .ok());
  ASSERT_TRUE(multiQueue
                  ->createConnection(
                      kConnectionA,
                      kNodeA,
                      kJobId,
                      PromiseArena::taskQueueIdFromKey(kNamespaceA),
                      DeterministicMultiQueue::ConnectionType::kConsumer)
                  .ok());
}

// The roots of `buildRootsInFlight`, in creation order.
struct RootsInFlight {
  // FULFILLED_VALUE at epoch 1, its delivery acked.
  std::string done;
  // PENDING at epoch 1, its delivery dequeued and not acked.
  std::string running;
  // PENDING, its delivery ready in the task queue.
  std::string queued;
};

// Builds three roots of one activation in namespace A, one in each state a
// task delivery passes through.
RootsInFlight buildRootsInFlight(DeterministicMultiQueue* multiQueue) {
  RootsInFlight roots;
  std::string* const rootIds[] = {&roots.done, &roots.running, &roots.queued};
  for (uint32_t ordinal = 0; ordinal < 3; ++ordinal) {
    const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
        kConnectionA,
        "activation-1",
        ordinal,
        "task-" + std::to_string(ordinal),
        kDeadlineUnixMicros,
        kNowUnixMicros,
        {});
    EXPECT_TRUE(created.ok()) << created.status();
    *rootIds[ordinal] = created->rootId;
  }
  const absl::StatusOr<DeterministicQueue::Message> doneDelivery =
      multiQueue->dequeue(kConnectionA, kNowUnixMicros + 1, 0);
  EXPECT_TRUE(doneDelivery.ok()) << doneDelivery.status();
  EXPECT_EQ(
      doneDelivery->messageId, PromiseArena::taskDeliveryMessageId(roots.done, 0));
  EXPECT_TRUE(multiQueue
                  ->fulfillPromise(
                      kConnectionA, roots.done, 0, 1, inlineOutcome("one"), {})
                  .ok());
  EXPECT_TRUE(multiQueue->ack(kConnectionA, doneDelivery->messageId).ok());

  const absl::StatusOr<DeterministicQueue::Message> runningDelivery =
      multiQueue->dequeue(kConnectionA, kNowUnixMicros + 2, 0);
  EXPECT_TRUE(runningDelivery.ok()) << runningDelivery.status();
  EXPECT_EQ(
      runningDelivery->messageId,
      PromiseArena::taskDeliveryMessageId(roots.running, 0));
  return roots;
}

MultiQueueSnapshotState buildSnapshot(const DeterministicMultiQueue& multiQueue) {
  return folly::coro::blockingWait(multiQueue.co_buildSnapshotState()).value();
}

absl::Status restoreInto(
    DeterministicMultiQueue* multiQueue,
    const MultiQueueSnapshotState& snapshot) {
  return folly::coro::blockingWait(multiQueue->co_restoreSnapshotState(snapshot));
}

// A snapshot of the roots in flight, with its namespace A entry first.
MultiQueueSnapshotState rootsInFlightSnapshot(RootsInFlight* roots = nullptr) {
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  const RootsInFlight built = buildRootsInFlight(&source);
  if (roots != nullptr) {
    *roots = built;
  }
  return buildSnapshot(source);
}

MultiQueuePromiseNamespaceEntry* namespaceEntry(
    MultiQueueSnapshotState* snapshot,
    const PromiseNamespaceKey& key) {
  for (MultiQueuePromiseNamespaceEntry& entry :
       *snapshot->mutable_promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (entry.namespace_key().job_id() == key.jobId &&
        entry.namespace_key().namespace_id() == key.namespaceId) {
      return &entry;
    }
  }
  ADD_FAILURE() << "namespace entry missing: " << key.namespaceId;
  return nullptr;
}

MultiQueuePromiseRootEntry* rootEntry(
    MultiQueueSnapshotState* snapshot,
    const std::string& rootId) {
  for (MultiQueuePromiseRootEntry& entry :
       *namespaceEntry(snapshot, kNamespaceA)->mutable_roots_sorted_by_root_id()) {
    if (entry.root_id() == rootId) {
      return &entry;
    }
  }
  ADD_FAILURE() << "root entry missing: " << rootId;
  return nullptr;
}

// The one node of a root of namespace A.
MultiQueuePromiseNodeRecord* nodeRecord(
    MultiQueueSnapshotState* snapshot,
    const std::string& rootId) {
  return rootEntry(snapshot, rootId)->mutable_nodes(0);
}

MultiQueueQueueEntry* taskQueueEntry(
    MultiQueueSnapshotState* snapshot,
    const PromiseNamespaceKey& key) {
  for (MultiQueueQueueEntry& entry :
       *snapshot->mutable_queues_sorted_by_job_id_and_queue_id()) {
    if (entry.queue_key().queue_id() == PromiseArena::taskQueueIdFromKey(key)) {
      return &entry;
    }
  }
  ADD_FAILURE() << "task queue entry missing: " << key.namespaceId;
  return nullptr;
}

// Restores a corrupt snapshot into a fresh multi-queue and checks it is
// rejected for the expected reason with nothing restored.
void expectRestoreRejected(
    const MultiQueueSnapshotState& snapshot,
    const std::string& expectedMessage) {
  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_THAT(status.message(), HasSubstr(expectedMessage));
  EXPECT_EQ(target.findPromiseArena(kNamespaceA), nullptr);
  EXPECT_EQ(target.findPromiseArena(kNamespaceB), nullptr);
}

// Creates a root in namespace A, runs its task to a value, and acks the
// delivery. A root with no task is fulfilled at epoch 0.
std::string createFinishedRoot(
    DeterministicMultiQueue* multiQueue,
    const std::string& connectionId,
    const std::string& activationId,
    const std::string& taskSpec) {
  const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
      connectionId, activationId, 0, taskSpec, std::nullopt, kNowUnixMicros, {});
  EXPECT_TRUE(created.ok()) << created.status();
  uint32_t epoch = 0;
  std::optional<std::string> messageId;
  if (!taskSpec.empty()) {
    const absl::StatusOr<DeterministicQueue::Message> delivery =
        multiQueue->dequeue(connectionId, kNowUnixMicros, 0);
    EXPECT_TRUE(delivery.ok()) << delivery.status();
    epoch = delivery->attemptCount;
    messageId = delivery->messageId;
  }
  const absl::StatusOr<PromiseResultData> fulfilled = multiQueue->fulfillPromise(
      connectionId, created->rootId, 0, epoch, inlineOutcome("v"), {});
  EXPECT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_TRUE(fulfilled->accepted);
  if (messageId.has_value()) {
    EXPECT_TRUE(multiQueue->ack(connectionId, *messageId).ok());
  }
  return created->rootId;
}

// Same as createFinishedRoot, and then retires the root.
std::string createFinishedRetiredRoot(
    DeterministicMultiQueue* multiQueue,
    const std::string& connectionId,
    const std::string& activationId,
    const std::string& taskSpec) {
  const std::string rootId =
      createFinishedRoot(multiQueue, connectionId, activationId, taskSpec);
  EXPECT_TRUE(multiQueue->retireFuture(connectionId, rootId).ok());
  return rootId;
}

// Creates `count` finished roots in namespace A that are not retired yet and
// returns their ids in root id order.
std::vector<std::string> createSortedFinishedRoots(
    DeterministicMultiQueue* multiQueue,
    const int count) {
  std::vector<PackedUuid> packedIds;
  for (int i = 0; i < count; ++i) {
    packedIds.push_back(*PackedUuid::parse(createFinishedRoot(
        multiQueue, kConnectionA, "root-" + std::to_string(i), "")));
  }
  std::sort(packedIds.begin(), packedIds.end());
  std::vector<std::string> rootIds;
  for (const PackedUuid& packedId : packedIds) {
    rootIds.push_back(packedId.toString());
  }
  return rootIds;
}

void retire(DeterministicMultiQueue* multiQueue, const std::string& rootId) {
  EXPECT_TRUE(multiQueue->retireFuture(kConnectionA, rootId).ok());
}

uint64_t tick(
    DeterministicMultiQueue* multiQueue,
    const uint32_t budget,
    const int64_t serverTimeUnixMicros = 0) {
  const absl::StatusOr<PromiseResultData> result = multiQueue->promiseMaintenanceTick(
      PromiseLimits{.maintenanceBudgetPerTick = budget}, serverTimeUnixMicros);
  EXPECT_TRUE(result.ok()) << result.status();
  return result->reclaimedRootCount;
}

bool hasRoot(
    const DeterministicMultiQueue& multiQueue,
    const PromiseNamespaceKey& key,
    const std::string& rootId) {
  return multiQueue.findPromiseArena(key)->rootsById().contains(
      *PackedUuid::parse(rootId));
}

// ---------------------------------------------------------------------------
// State machine helpers.

MultiQueueResult apply(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
      stateMachine->apply(command, 0);
  EXPECT_TRUE(applied.ok()) << applied.status();
  const auto* result = dynamic_cast<const MultiQueueResult*>(applied->get());
  EXPECT_NE(result, nullptr);
  return *result;
}

MultiQueueResult applyOk(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  MultiQueueResult result = apply(stateMachine, command);
  EXPECT_EQ(result.code(), MultiQueueResult::OK) << result.message();
  return result;
}

void buildStateMachineNamespace(DeterministicMultiQueueStateMachine* stateMachine) {
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(stateMachine, createJob);
  MultiQueueCommand createNode;
  createNode.mutable_create_node_id()->set_node_id(kNodeA);
  createNode.mutable_create_node_id()->set_job_id(kJobId);
  applyOk(stateMachine, createNode);
  MultiQueueCommand createNamespace;
  createNamespace.mutable_create_promise_namespace()->set_job_id(kJobId);
  createNamespace.mutable_create_promise_namespace()->set_namespace_id(
      kNamespaceA.namespaceId);
  createNamespace.mutable_create_promise_namespace()->add_node_ids(kNodeA);
  createNamespace.mutable_create_promise_namespace()
      ->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  applyOk(stateMachine, createNamespace);
  MultiQueueCommand createConnection;
  createConnection.mutable_create_connection()->set_connection_id(kConnectionA);
  createConnection.mutable_create_connection()->set_node_id(kNodeA);
  createConnection.mutable_create_connection()->mutable_queue_key()->set_job_id(
      kJobId);
  createConnection.mutable_create_connection()->mutable_queue_key()->set_queue_id(
      PromiseArena::taskQueueIdFromKey(kNamespaceA));
  createConnection.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);
  applyOk(stateMachine, createConnection);
}

MultiQueueCommand createCommand(
    const std::string& activationId,
    const std::string& taskSpec,
    const MultiQueuePromiseLimits& limits = {}) {
  MultiQueueCommand command;
  MultiQueueCreatePromiseCommand* create = command.mutable_create_promise();
  create->set_connection_id(kConnectionA);
  create->set_activation_id(activationId);
  create->set_ordinal(0);
  create->set_task_spec(taskSpec);
  create->set_deadline_unix_micros(kDeadlineUnixMicros);
  create->set_server_time_unix_micros(kNowUnixMicros);
  *create->mutable_limits() = limits;
  return command;
}

MultiQueueCommand dequeueCommand(const int64_t serverTimeUnixMicros) {
  MultiQueueCommand command;
  command.mutable_dequeue()->set_connection_id(kConnectionA);
  command.mutable_dequeue()->set_server_time_unix_micros(serverTimeUnixMicros);
  return command;
}

MultiQueueCommand ackCommand(const std::string& messageId) {
  MultiQueueCommand command;
  command.mutable_ack()->set_connection_id(kConnectionA);
  command.mutable_ack()->set_message_id(messageId);
  return command;
}

MultiQueueCommand nackCommand(const std::string& messageId) {
  MultiQueueCommand command;
  command.mutable_nack()->set_connection_id(kConnectionA);
  command.mutable_nack()->set_message_id(messageId);
  return command;
}

MultiQueueCommand fulfillCommand(
    const std::string& rootId,
    const uint32_t index,
    const uint32_t epoch,
    const std::string& value,
    const MultiQueuePromiseLimits& limits = {}) {
  MultiQueueCommand command;
  MultiQueueFulfillPromiseCommand* fulfill = command.mutable_fulfill_promise();
  fulfill->set_connection_id(kConnectionA);
  fulfill->set_root_id(rootId);
  fulfill->set_index(index);
  fulfill->set_epoch(epoch);
  fulfill->mutable_value()->set_inline_bytes(value);
  *fulfill->mutable_limits() = limits;
  return command;
}

MultiQueueResult resolve(
    const DeterministicMultiQueueStateMachine& stateMachine,
    const std::string& rootId,
    const uint32_t index) {
  MultiQueueResolvePromiseNodeRequest request;
  request.set_connection_id(kConnectionA);
  request.set_root_id(rootId);
  request.set_index(index);
  return stateMachine.resolvePromiseNode(request);
}

std::string snapshotBytes(const DeterministicMultiQueueStateMachine& stateMachine) {
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  std::string bytes;
  EXPECT_TRUE((*snapshot)->SerializeToString(&bytes));
  return bytes;
}

// ---------------------------------------------------------------------------
// Snapshot during a partial fanout (design §13, Promise durability).

TEST(PromiseSnapshotTest, test_restoreWithRootsInFlightContinuesWithSameState) {
  DeterministicMultiQueueStateMachine original;
  buildStateMachineNamespace(&original);
  const std::string done =
      applyOk(&original, createCommand("activation-1", "task-1"))
          .promise()
          .root_id();
  const std::string running =
      applyOk(&original, createCommand("activation-2", "task-2"))
          .promise()
          .root_id();
  const std::string queued =
      applyOk(&original, createCommand("activation-3", "task-3"))
          .promise()
          .root_id();

  // The first delivery is redelivered once, so its epoch is 2, then
  // fulfilled.
  const std::string doneDelivery =
      applyOk(&original, dequeueCommand(kNowUnixMicros + 1))
          .dequeued_message()
          .message_id();
  ASSERT_EQ(doneDelivery, PromiseArena::taskDeliveryMessageId(done, 0));
  applyOk(&original, nackCommand(doneDelivery));
  const MultiQueueResult doneAgain =
      applyOk(&original, dequeueCommand(kNowUnixMicros + 2));
  ASSERT_EQ(doneAgain.dequeued_message().message_id(), doneDelivery);
  ASSERT_EQ(doneAgain.dequeued_message().attempt_count(), 2);
  EXPECT_TRUE(
      applyOk(&original, fulfillCommand(done, 0, 2, "one")).promise().accepted());
  applyOk(&original, ackCommand(doneDelivery));

  // The second root's delivery stays unacked; the third stays ready.
  const std::string runningDelivery =
      applyOk(&original, dequeueCommand(kNowUnixMicros + 3))
          .dequeued_message()
          .message_id();
  ASSERT_EQ(runningDelivery, PromiseArena::taskDeliveryMessageId(running, 0));

  const std::string bytesBefore = snapshotBytes(original);
  MultiQueueSnapshotState snapshot;
  ASSERT_TRUE(snapshot.ParseFromString(bytesBefore));
  DeterministicMultiQueueStateMachine restored;
  const absl::Status restoreStatus = restored.restoreSnapshot(snapshot);
  ASSERT_TRUE(restoreStatus.ok()) << restoreStatus;
  EXPECT_EQ(snapshotBytes(restored), bytesBefore);

  for (const std::string& rootId : {done, running, queued}) {
    const MultiQueueResult expected = resolve(original, rootId, 0);
    const MultiQueueResult actual = resolve(restored, rootId, 0);
    EXPECT_EQ(actual.SerializeAsString(), expected.SerializeAsString())
        << "root_id=" << rootId << " expected=" << expected.ShortDebugString()
        << " actual=" << actual.ShortDebugString();
  }
  EXPECT_EQ(resolve(restored, done, 0).promise().delivery_epoch(), 2);
  EXPECT_EQ(resolve(restored, running, 0).promise().delivery_epoch(), 1);
  EXPECT_EQ(
      resolve(restored, queued, 0).promise().node_state(),
      MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);

  // A stale completion of the first root is still rejected after restore.
  EXPECT_EQ(
      apply(&restored, fulfillCommand(done, 0, 1, "one")).code(),
      MultiQueueResult::FAILED_PRECONDITION);

  // The two deliveries still in the queue count against the outstanding
  // task quota.
  MultiQueuePromiseLimits outstanding;
  outstanding.set_max_outstanding_tasks_per_namespace(2);
  EXPECT_EQ(
      apply(&restored, createCommand("activation-4", "t", outstanding)).code(),
      MultiQueueResult::RESOURCE_EXHAUSTED);

  // Both replicas run the rest and give the same results.
  int64_t now = kNowUnixMicros + 10;
  const auto applyBoth = [&](const MultiQueueCommand& command) {
    const MultiQueueResult expected = apply(&original, command);
    const MultiQueueResult actual = apply(&restored, command);
    EXPECT_EQ(actual.SerializeAsString(), expected.SerializeAsString())
        << "expected=" << expected.ShortDebugString()
        << " actual=" << actual.ShortDebugString();
    EXPECT_EQ(actual.code(), MultiQueueResult::OK) << actual.message();
    return actual;
  };
  applyBoth(fulfillCommand(running, 0, 1, "two"));
  applyBoth(ackCommand(runningDelivery));
  const MultiQueueResult queuedDelivery = applyBoth(dequeueCommand(now++));
  EXPECT_EQ(
      queuedDelivery.dequeued_message().message_id(),
      PromiseArena::taskDeliveryMessageId(queued, 0));
  EXPECT_EQ(
      queuedDelivery.dequeued_message().deadline_unix_micros(),
      kDeadlineUnixMicros);
  applyBoth(fulfillCommand(queued, 0, 1, "three"));
  applyBoth(ackCommand(queuedDelivery.dequeued_message().message_id()));

  for (const std::string& rootId : {done, running, queued}) {
    const MultiQueueResult root = resolve(restored, rootId, 0);
    EXPECT_EQ(
        root.promise().node_state(), MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
    EXPECT_TRUE(root.promise().ready());
  }
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(original));
}

TEST(PromiseSnapshotTest, test_restoredArenaEqualsOriginal) {
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  buildRootsInFlight(&source);
  createFinishedRetiredRoot(&source, kConnectionA, "reclaimed", "");
  ASSERT_EQ(tick(&source, 0), 1);
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);

  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(
      target.findPromiseArena(kNamespaceA)->debugString(),
      source.findPromiseArena(kNamespaceA)->debugString());
  EXPECT_EQ(
      target.findPromiseArena(kNamespaceB)->debugString(),
      source.findPromiseArena(kNamespaceB)->debugString());
  EXPECT_EQ(
      buildSnapshot(target).SerializeAsString(), snapshot.SerializeAsString());
  // The node-to-namespace index is rebuilt: a new connection of node B
  // reaches namespace B.
  ASSERT_TRUE(target
                  .createConnection(
                      kConnectionB,
                      kNodeB,
                      kJobId,
                      PromiseArena::taskQueueIdFromKey(kNamespaceB),
                      DeterministicMultiQueue::ConnectionType::kConsumer)
                  .ok());
  EXPECT_TRUE(target
                  .createPromise(
                      kConnectionB, "b", 0, "t", std::nullopt, kNowUnixMicros, {})
                  .ok());
}

// ---------------------------------------------------------------------------
// Restore rejects (design §10), one test per row.

TEST(PromiseSnapshotTest, test_restoreRejectsNamespaceWithUnknownJobOrNodeOrSharedNode) {
  MultiQueueSnapshotState unknownJob = rootsInFlightSnapshot();
  MultiQueuePromiseNamespaceEntry* entryB = namespaceEntry(&unknownJob, kNamespaceB);
  entryB->mutable_namespace_key()->set_job_id(kUnknownJobId);
  expectRestoreRejected(unknownJob, "references unknown job");

  MultiQueueSnapshotState unknownNode = rootsInFlightSnapshot();
  namespaceEntry(&unknownNode, kNamespaceA)->add_node_ids_sorted(kUnknownNodeId);
  expectRestoreRejected(unknownNode, "which is not a node of the job");

  MultiQueueSnapshotState sharedNode = rootsInFlightSnapshot();
  MultiQueuePromiseNamespaceEntry* sharedEntry =
      namespaceEntry(&sharedNode, kNamespaceB);
  sharedEntry->clear_node_ids_sorted();
  sharedEntry->add_node_ids_sorted(kNodeA);
  sharedEntry->add_node_ids_sorted(kNodeB);
  expectRestoreRejected(sharedNode, "also belongs to namespace_id");

  // A namespace with no nodes is valid.
  MultiQueueSnapshotState noNodes = rootsInFlightSnapshot();
  namespaceEntry(&noNodes, kNamespaceB)->clear_node_ids_sorted();
  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, noNodes);
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_TRUE(target.findPromiseArena(kNamespaceB)->nodeIds().empty());
}

TEST(PromiseSnapshotTest, test_restoreAcceptsUppercaseNodeIdText) {
  // Job and node ids may be UUID text in any case and are kept as given.
  const std::string upperJobId = "10000000-0000-4000-8000-0000000000F2";
  const std::string upperNodeId = "30000000-0000-4000-8000-0000000000C1";
  const PromiseNamespaceKey key{
      .jobId = upperJobId,
      .namespaceId = "60000000-0000-4000-8000-0000000000c1",
  };
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(key);
  DeterministicMultiQueue source;
  ASSERT_TRUE(source.createJobId(upperJobId, kTestConnectionIdKey).ok());
  ASSERT_TRUE(source.createNodeId(upperNodeId, upperJobId).ok());
  const absl::Status created = source.createPromiseNamespace(
      key, {upperNodeId}, kPendingAckMaxDurationMillis);
  ASSERT_TRUE(created.ok()) << created;
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);
  ASSERT_EQ(
      snapshot.promise_namespaces_sorted_by_job_id_and_namespace_id(0)
          .node_ids_sorted(0),
      upperNodeId);

  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  ASSERT_TRUE(status.ok()) << status;
  const PromiseArena* arena = target.findPromiseArena(key);
  ASSERT_NE(arena, nullptr);
  EXPECT_THAT(arena->nodeIds(), ::testing::ElementsAre(upperNodeId));
  // A consumer on the task queue requires the node to be in the namespace.
  const absl::Status connected = target.createConnection(
      kConnectionA,
      upperNodeId,
      upperJobId,
      taskQueueId,
      DeterministicMultiQueue::ConnectionType::kConsumer);
  EXPECT_TRUE(connected.ok()) << connected;
}

TEST(PromiseSnapshotTest, test_restoreRejectsNonCanonicalNamespaceId) {
  MultiQueueSnapshotState snapshot = rootsInFlightSnapshot();
  MultiQueuePromiseNamespaceEntry* entryB = namespaceEntry(&snapshot, kNamespaceB);
  entryB->mutable_namespace_key()->set_namespace_id(
      "60000000-0000-4000-8000-0000000000B1");
  expectRestoreRejected(
      snapshot,
      "namespace_id must be canonical lowercase UUID text, "
      "got=60000000-0000-4000-8000-0000000000B1");
}

TEST(PromiseSnapshotTest, test_restoreRejectsDuplicateOrUnsortedIds) {
  MultiQueueSnapshotState duplicateNamespace = rootsInFlightSnapshot();
  *duplicateNamespace.add_promise_namespaces_sorted_by_job_id_and_namespace_id() =
      *namespaceEntry(&duplicateNamespace, kNamespaceB);
  expectRestoreRejected(duplicateNamespace, "is a duplicate or out of order");

  MultiQueueSnapshotState unsortedNamespaces = rootsInFlightSnapshot();
  unsortedNamespaces.mutable_promise_namespaces_sorted_by_job_id_and_namespace_id()
      ->SwapElements(0, 1);
  expectRestoreRejected(unsortedNamespaces, "is a duplicate or out of order");

  MultiQueueSnapshotState duplicateRoot = rootsInFlightSnapshot();
  MultiQueuePromiseNamespaceEntry* entryA = namespaceEntry(&duplicateRoot, kNamespaceA);
  *entryA->add_roots_sorted_by_root_id() = entryA->roots_sorted_by_root_id(0);
  expectRestoreRejected(duplicateRoot, "duplicate or unsorted root_id");

  const std::string lowTombstone = "70000000-0000-4000-8000-0000000000a1";
  const std::string highTombstone = "70000000-0000-4000-8000-0000000000b1";
  MultiQueueSnapshotState duplicateTombstone = rootsInFlightSnapshot();
  MultiQueuePromiseNamespaceEntry* tombstoneEntry =
      namespaceEntry(&duplicateTombstone, kNamespaceA);
  tombstoneEntry->add_current_epoch_reclaimed_root_ids_sorted(lowTombstone);
  tombstoneEntry->add_current_epoch_reclaimed_root_ids_sorted(
      "70000000-0000-4000-8000-0000000000A1");
  tombstoneEntry->set_current_epoch_reclaimed_root_count(2);
  expectRestoreRejected(duplicateTombstone, "duplicate or unsorted");

  MultiQueueSnapshotState unsortedTombstone = rootsInFlightSnapshot();
  namespaceEntry(&unsortedTombstone, kNamespaceA)
      ->add_previous_epoch_reclaimed_root_ids_sorted(highTombstone);
  namespaceEntry(&unsortedTombstone, kNamespaceA)
      ->add_previous_epoch_reclaimed_root_ids_sorted(lowTombstone);
  expectRestoreRejected(unsortedTombstone, "duplicate or unsorted");

  MultiQueueSnapshotState bothEpochs = rootsInFlightSnapshot();
  namespaceEntry(&bothEpochs, kNamespaceA)
      ->add_current_epoch_reclaimed_root_ids_sorted(lowTombstone);
  namespaceEntry(&bothEpochs, kNamespaceA)->set_current_epoch_reclaimed_root_count(1);
  namespaceEntry(&bothEpochs, kNamespaceA)
      ->add_previous_epoch_reclaimed_root_ids_sorted(lowTombstone);
  expectRestoreRejected(bothEpochs, "is in both tombstone epochs");
}

TEST(PromiseSnapshotTest, test_restoreRejectsUnknownRecordVersionOrNodeState) {
  MultiQueueSnapshotState version = rootsInFlightSnapshot();
  namespaceEntry(&version, kNamespaceA)
      ->mutable_roots_sorted_by_root_id(0)
      ->set_record_version(2);
  expectRestoreRejected(version, "unknown record_version=2");

  RootsInFlight roots;
  MultiQueueSnapshotState state = rootsInFlightSnapshot(&roots);
  nodeRecord(&state, roots.done)->set_state(MULTI_QUEUE_PROMISE_NODE_STATE_UNSPECIFIED);
  expectRestoreRejected(state, "unknown node state=0");
}

// A snapshot written before expansion was removed (design §10): an EXPANDED
// node, value 2, is an unknown state, and does not restore.
TEST(PromiseSnapshotTest, test_restoreRejectsAnExpandedNode) {
  RootsInFlight roots;
  MultiQueueSnapshotState snapshot = rootsInFlightSnapshot(&roots);
  nodeRecord(&snapshot, roots.running)
      ->set_state(static_cast<MultiQueuePromiseNodeState>(2));
  expectRestoreRejected(snapshot, "unknown node state=2");
}

// A root is one node (design §4, §10): a root expanded before expansion was
// removed holds more than one, and does not restore.
TEST(PromiseSnapshotTest, test_restoreRejectsARootWithMoreThanOneNode) {
  RootsInFlight roots;
  MultiQueueSnapshotState twoNodes = rootsInFlightSnapshot(&roots);
  MultiQueuePromiseNodeRecord* child =
      rootEntry(&twoNodes, roots.running)->add_nodes();
  child->set_state(MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  expectRestoreRejected(twoNodes, "has 2 nodes; a root holds exactly one");

  MultiQueueSnapshotState noNode = rootsInFlightSnapshot(&roots);
  rootEntry(&noNode, roots.queued)->clear_nodes();
  expectRestoreRejected(noNode, "has 0 nodes; a root holds exactly one");
}

TEST(PromiseSnapshotTest, test_restoreRejectsOutcomeOnPendingNode) {
  RootsInFlight roots;
  MultiQueueSnapshotState snapshot = rootsInFlightSnapshot(&roots);
  *nodeRecord(&snapshot, roots.queued)->mutable_outcome() = inlineOutcome("early");
  expectRestoreRejected(snapshot, "is PENDING but has an outcome");
}

TEST(PromiseSnapshotTest, test_restoreRejectsNamespaceWhoseTaskQueueIsMissing) {
  MultiQueueSnapshotState snapshot = rootsInFlightSnapshot();
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(kNamespaceB);
  auto* queues = snapshot.mutable_queues_sorted_by_job_id_and_queue_id();
  for (int i = 0; i < queues->size(); ++i) {
    if (queues->Get(i).queue_key().queue_id() == taskQueueId) {
      queues->DeleteSubrange(i, 1);
      break;
    }
  }
  expectRestoreRejected(snapshot, "is missing from the job's queues");
}

TEST(PromiseSnapshotTest, test_restoreRejectsTaskQueueMessageOfNoNode) {
  MultiQueueSnapshotState snapshot = rootsInFlightSnapshot();
  const std::string orphanId = "80000000-0000-4000-8000-0000000000a1";
  QueueSnapshotState* queue =
      taskQueueEntry(&snapshot, kNamespaceB)->mutable_queue_snapshot_state();
  QueueMessage* message = queue->add_messages_sorted_by_id();
  message->set_message_id(orphanId);
  message->set_payload("orphan");
  queue->add_ready_order_message_ids(orphanId);
  expectRestoreRejected(snapshot, "is not the task delivery of a node");
}

// ---------------------------------------------------------------------------
// The reserved thread tables field (multi-queue design §8 item 7).

// The bytes a state machine with thread heads wrote for one entry of
// snapshot field 9: {1: namespace_key, 2: next_generation, 3: thread_driver,
// 4: heads}.
std::string legacyThreadTableEntry(
    const PromiseNamespaceKey& key,
    const bool threadDriver,
    const bool withHead) {
  MultiQueuePromiseNamespaceKey namespaceKey;
  namespaceKey.set_job_id(key.jobId);
  namespaceKey.set_namespace_id(key.namespaceId);
  google::protobuf::UnknownFieldSet entry;
  entry.AddLengthDelimited(1, namespaceKey.SerializeAsString());
  entry.AddVarint(2, 1);
  if (threadDriver) {
    entry.AddVarint(3, 1);
  }
  if (withHead) {
    google::protobuf::UnknownFieldSet head;
    head.AddLengthDelimited(1, "thread-1/");
    head.AddLengthDelimited(3, "thread-1");
    std::string headBytes;
    EXPECT_TRUE(head.SerializeToString(&headBytes));
    entry.AddLengthDelimited(4, headBytes);
  }
  std::string bytes;
  EXPECT_TRUE(entry.SerializeToString(&bytes));
  return bytes;
}

// Parses a snapshot from the bytes `snapshot` serializes to followed by one
// field 9 entry, as a snapshot file written before the removal reads now.
MultiQueueSnapshotState withLegacyThreadTable(
    const MultiQueueSnapshotState& snapshot,
    const std::string& entryBytes) {
  google::protobuf::UnknownFieldSet field;
  field.AddLengthDelimited(9, entryBytes);
  std::string fieldBytes;
  EXPECT_TRUE(field.SerializeToString(&fieldBytes));
  MultiQueueSnapshotState parsed;
  EXPECT_TRUE(parsed.ParseFromString(snapshot.SerializeAsString() + fieldBytes));
  return parsed;
}

TEST(PromiseSnapshotTest, test_restoreIgnoresAnEmptyLegacyThreadTable) {
  RootsInFlight roots;
  const MultiQueueSnapshotState plain = rootsInFlightSnapshot(&roots);
  const MultiQueueSnapshotState legacy = withLegacyThreadTable(
      plain,
      legacyThreadTableEntry(kNamespaceA, /*threadDriver=*/false, /*withHead=*/false));
  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, legacy);
  ASSERT_TRUE(status.ok()) << status;
  // Nothing of the table is kept: the restored state writes the snapshot
  // the table-less state does.
  EXPECT_EQ(buildSnapshot(target).SerializeAsString(), plain.SerializeAsString());
  EXPECT_TRUE(hasRoot(target, kNamespaceA, roots.running));
}

TEST(PromiseSnapshotTest, test_restoreRejectsALegacyThreadTableWithADriver) {
  const MultiQueueSnapshotState legacy = withLegacyThreadTable(
      rootsInFlightSnapshot(),
      legacyThreadTableEntry(kNamespaceA, /*threadDriver=*/true, /*withHead=*/false));
  expectRestoreRejected(legacy, "holds a thread driver in the reserved thread tables");
}

TEST(PromiseSnapshotTest, test_restoreRejectsALegacyThreadTableWithAHead) {
  const MultiQueueSnapshotState legacy = withLegacyThreadTable(
      rootsInFlightSnapshot(),
      legacyThreadTableEntry(kNamespaceA, /*threadDriver=*/false, /*withHead=*/true));
  expectRestoreRejected(legacy, "holds a thread head in the reserved thread tables");
}

// ---------------------------------------------------------------------------
// Reclamation (design §8).

TEST(PromiseSnapshotTest, test_tickReclaimsOnlyRetiredSettledRoots) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const std::string retiredDone =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "done", "task-done");

  // Terminal but still referenced.
  const absl::StatusOr<PromiseResultData> held = multiQueue.createPromise(
      kConnectionA, "held", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(held.ok()) << held.status();
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(kConnectionA, held->rootId, 0, 0, inlineOutcome("h"), {})
                  .ok());

  // Retired but still running.
  const absl::StatusOr<PromiseResultData> running = multiQueue.createPromise(
      kConnectionA, "running", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(running.ok()) << running.status();
  ASSERT_TRUE(multiQueue.retireFuture(kConnectionA, running->rootId).ok());

  ASSERT_TRUE(hasRoot(multiQueue, kNamespaceA, retiredDone));
  EXPECT_EQ(tick(&multiQueue, 10), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retiredDone));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, held->rootId));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, running->rootId));

  // The reclaimed id is tombstoned: late commands and a replayed create are
  // obsolete and change nothing.
  const absl::StatusOr<PromiseResultData> lateFulfill = multiQueue.fulfillPromise(
      kConnectionA, retiredDone, 0, 1, inlineOutcome("late"), {});
  ASSERT_TRUE(lateFulfill.ok()) << lateFulfill.status();
  EXPECT_TRUE(lateFulfill->obsolete);
  const absl::StatusOr<PromiseResultData> replayedCreate = multiQueue.createPromise(
      kConnectionA, "done", 0, "task-done", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(replayedCreate.ok()) << replayedCreate.status();
  EXPECT_EQ(replayedCreate->rootId, retiredDone);
  EXPECT_TRUE(replayedCreate->obsolete);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retiredDone));

  // A fulfill after retire is accepted, and the root is reclaimed once it
  // finishes.
  const absl::StatusOr<PromiseResultData> runningDone = multiQueue.fulfillPromise(
      kConnectionA, running->rootId, 0, 0, inlineOutcome("r"), {});
  ASSERT_TRUE(runningDone.ok()) << runningDone.status();
  EXPECT_TRUE(runningDone->accepted);
  EXPECT_EQ(tick(&multiQueue, 10), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, running->rootId));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, held->rootId));
}

TEST(PromiseSnapshotTest, test_tickWaitsForTaskDeliveriesToLeaveTheQueue) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
      kConnectionA, "cancelled", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_TRUE(multiQueue.cancelFuture(kConnectionA, created->rootId, "user").ok());
  ASSERT_TRUE(multiQueue.retireFuture(kConnectionA, created->rootId).ok());

  // The cancelled root's delivery is still queued, so the root stays and a
  // snapshot taken now restores.
  EXPECT_EQ(tick(&multiQueue, 10), 0);
  DeterministicMultiQueue restored;
  const absl::Status restoreStatus = restoreInto(&restored, buildSnapshot(multiQueue));
  EXPECT_TRUE(restoreStatus.ok()) << restoreStatus;

  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kConnectionA, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_EQ(tick(&multiQueue, 10), 0);
  ASSERT_TRUE(multiQueue.ack(kConnectionA, delivery->messageId).ok());
  EXPECT_EQ(tick(&multiQueue, 10), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, created->rootId));
}

TEST(PromiseSnapshotTest, test_tickBudgetReclaimsInRootIdOrderFromTheCursor) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  std::vector<PackedUuid> rootIds;
  for (const std::string activation : {"r1", "r2", "r3"}) {
    rootIds.push_back(*PackedUuid::parse(
        createFinishedRetiredRoot(&multiQueue, kConnectionA, activation, "")));
  }
  std::sort(rootIds.begin(), rootIds.end());

  EXPECT_EQ(tick(&multiQueue, 2), 2);
  const PromiseArena* arena = multiQueue.findPromiseArena(kNamespaceA);
  ASSERT_EQ(arena->rootsById().size(), 1);
  EXPECT_TRUE(arena->rootsById().contains(rootIds[2]));
  EXPECT_EQ(arena->maintenanceCursor(), rootIds[2]);

  EXPECT_EQ(tick(&multiQueue, 2), 1);
  EXPECT_TRUE(arena->rootsById().empty());
  EXPECT_EQ(tick(&multiQueue, 2), 0);
}

TEST(PromiseSnapshotTest, test_tickPastTheLastRootWrapsToTheStart) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const std::vector<std::string> roots = createSortedFinishedRoots(&multiQueue, 3);
  retire(&multiQueue, roots[1]);
  retire(&multiQueue, roots[2]);
  ASSERT_EQ(tick(&multiQueue, 1), 1);
  const PromiseArena* arena = multiQueue.findPromiseArena(kNamespaceA);
  ASSERT_EQ(arena->maintenanceCursor(), *PackedUuid::parse(roots[2]));
  // The budget is not spent, so the scan wraps past roots[0] without stopping
  // and the cursor stays on the reclaimed roots[2].
  ASSERT_EQ(tick(&multiQueue, 2), 1);
  // Only roots[0] is left, and it sorts before the cursor.
  ASSERT_EQ(arena->rootsById().size(), 1);
  ASSERT_EQ(arena->maintenanceCursor(), *PackedUuid::parse(roots[2]));

  retire(&multiQueue, roots[0]);
  EXPECT_EQ(tick(&multiQueue, 1), 1);
  EXPECT_TRUE(arena->rootsById().empty());
}

TEST(PromiseSnapshotTest, test_snapshotKeepsTheCursorAndTheNextTickResumesThere) {
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  const std::vector<std::string> roots = createSortedFinishedRoots(&source, 4);
  retire(&source, roots[1]);
  retire(&source, roots[2]);
  retire(&source, roots[3]);
  ASSERT_EQ(tick(&source, 1), 1);
  ASSERT_FALSE(hasRoot(source, kNamespaceA, roots[1]));
  retire(&source, roots[0]);
  MultiQueueSnapshotState snapshot = buildSnapshot(source);
  ASSERT_EQ(
      namespaceEntry(&snapshot, kNamespaceA)->maintenance_cursor_root_id(),
      roots[2]);

  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(
      target.findPromiseArena(kNamespaceA)->maintenanceCursor(),
      *PackedUuid::parse(roots[2]));
  EXPECT_EQ(
      buildSnapshot(target).SerializeAsString(), snapshot.SerializeAsString());

  // The tick starts at the cursor, so roots[2] goes before roots[0].
  EXPECT_EQ(tick(&target, 1), 1);
  EXPECT_FALSE(hasRoot(target, kNamespaceA, roots[2]));
  EXPECT_TRUE(hasRoot(target, kNamespaceA, roots[0]));
  EXPECT_TRUE(hasRoot(target, kNamespaceA, roots[3]));
}

TEST(PromiseSnapshotTest, test_cursorOnAReclaimedRootResumesAtTheNextRoot) {
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  const std::vector<std::string> roots = createSortedFinishedRoots(&source, 4);
  retire(&source, roots[1]);
  retire(&source, roots[2]);
  ASSERT_EQ(tick(&source, 1), 1);
  // This tick reclaims roots[2], finds nothing else within its budget, and
  // leaves the cursor on the reclaimed id.
  ASSERT_EQ(tick(&source, 2), 1);
  ASSERT_FALSE(hasRoot(source, kNamespaceA, roots[2]));
  ASSERT_EQ(
      source.findPromiseArena(kNamespaceA)->maintenanceCursor(),
      *PackedUuid::parse(roots[2]));
  retire(&source, roots[0]);
  retire(&source, roots[3]);

  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, buildSnapshot(source));
  ASSERT_TRUE(status.ok()) << status;
  const PromiseArena* arena = target.findPromiseArena(kNamespaceA);
  EXPECT_EQ(tick(&target, 1), 1);
  EXPECT_FALSE(hasRoot(target, kNamespaceA, roots[3]));
  EXPECT_TRUE(hasRoot(target, kNamespaceA, roots[0]));
  EXPECT_EQ(arena->maintenanceCursor(), *PackedUuid::parse(roots[0]));
  EXPECT_EQ(tick(&target, 1), 1);
  EXPECT_TRUE(arena->rootsById().empty());
}

TEST(PromiseSnapshotTest, test_tickBudgetIsSharedAcrossNamespaces) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      kConnectionB,
                      kNodeB,
                      kJobId,
                      PromiseArena::taskQueueIdFromKey(kNamespaceB),
                      DeterministicMultiQueue::ConnectionType::kConsumer)
                  .ok());
  const std::string rootA =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "a", "");
  const std::string rootB =
      createFinishedRetiredRoot(&multiQueue, kConnectionB, "b", "");

  EXPECT_EQ(tick(&multiQueue, 1), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, rootA));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceB, rootB));
  EXPECT_EQ(tick(&multiQueue, 1), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceB, rootB));
}

// With capacity C, a reclaimed id is forgotten between C and 2C - 1 later
// reclaims, depending on its position in its tombstone epoch.
TEST(PromiseSnapshotTest, test_reclaimedRootIsForgottenPastTheHorizon) {
  const ReclaimedRootCapacityOverride capacity(2);
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const std::string noTask =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "no-task", "");
  const std::string withTask =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "with-task", "task");
  ASSERT_EQ(tick(&multiQueue, 0), 2);
  createFinishedRetiredRoot(&multiQueue, kConnectionA, "filler-1", "");
  ASSERT_EQ(tick(&multiQueue, 0), 1);

  // Inside the horizon a replayed create is obsolete.
  const absl::StatusOr<PromiseResultData> inside = multiQueue.createPromise(
      kConnectionA, "no-task", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(inside.ok()) << inside.status();
  EXPECT_TRUE(inside->obsolete);

  createFinishedRetiredRoot(&multiQueue, kConnectionA, "filler-2", "");
  ASSERT_EQ(tick(&multiQueue, 0), 1);

  // Past the horizon the ids are unknown: a late fulfill is NOT_FOUND, a
  // create with no task makes a new root, and a create whose root task was
  // already delivered is stopped by the task queue's own tombstone.
  EXPECT_EQ(
      multiQueue
          .fulfillPromise(kConnectionA, withTask, 0, 1, inlineOutcome("late"), {})
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  const absl::StatusOr<PromiseResultData> recreated = multiQueue.createPromise(
      kConnectionA, "no-task", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(recreated.ok()) << recreated.status();
  EXPECT_FALSE(recreated->obsolete);
  EXPECT_FALSE(recreated->replayed);
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, noTask));
  const absl::StatusOr<PromiseResultData> taskReplay = multiQueue.createPromise(
      kConnectionA, "with-task", 0, "task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(taskReplay.ok()) << taskReplay.status();
  EXPECT_TRUE(taskReplay->obsolete);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, withTask));
}

TEST(PromiseSnapshotTest, test_tickResultCarriesReclaimedRootCount) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildStateMachineNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createCommand("activation-1", "")).promise().root_id();
  applyOk(&stateMachine, fulfillCommand(rootId, 0, 0, "v"));
  MultiQueueCommand retire;
  retire.mutable_retire_future()->set_connection_id(kConnectionA);
  retire.mutable_retire_future()->set_root_id(rootId);
  applyOk(&stateMachine, retire);

  MultiQueueCommand tickCommand;
  tickCommand.mutable_promise_maintenance_tick()
      ->mutable_limits()
      ->set_maintenance_budget_per_tick(4);
  EXPECT_EQ(
      applyOk(&stateMachine, tickCommand).promise().reclaimed_root_count(), 1);
  EXPECT_EQ(
      applyOk(&stateMachine, tickCommand).promise().reclaimed_root_count(), 0);
  EXPECT_TRUE(resolve(stateMachine, rootId, 0).promise().obsolete());
}

// ---------------------------------------------------------------------------
// Deadline reclaim (design §4, §8, §10).

// Creates a root in namespace A with `deadline` and returns its id.
std::string createRootWithDeadline(
    DeterministicMultiQueue* multiQueue,
    const std::string& activationId,
    const std::string& taskSpec,
    const int64_t deadlineUnixMicros) {
  const absl::StatusOr<PromiseResultData> created = multiQueue->createPromise(
      kConnectionA, activationId, 0, taskSpec, deadlineUnixMicros, kNowUnixMicros, {});
  EXPECT_TRUE(created.ok()) << created.status();
  return created->rootId;
}

TEST(PromiseSnapshotTest, test_restoreRebuildsTheDeadlineIndex) {
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  const std::string pending =
      createRootWithDeadline(&source, "taskless-pending", "", kDeadlineUnixMicros);
  const std::string settled =
      createRootWithDeadline(&source, "taskless-settled", "", kDeadlineUnixMicros + 1);
  ASSERT_TRUE(source
                  .fulfillPromise(kConnectionA, settled, 0, 0, inlineOutcome("v"), {})
                  .ok());
  const std::string withTask =
      createRootWithDeadline(&source, "with-task", "task", kDeadlineUnixMicros);
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);

  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  ASSERT_TRUE(status.ok()) << status;
  // The index is not in the snapshot: the restored replica writes the same
  // bytes.
  EXPECT_EQ(
      buildSnapshot(target).SerializeAsString(), snapshot.SerializeAsString());

  // Not yet past either deadline.
  EXPECT_EQ(tick(&target, 0, kDeadlineUnixMicros - 1), 0);
  // The restored replica reclaims the task-less roots, and only those.
  EXPECT_EQ(tick(&target, 0, kDeadlineUnixMicros + 1), 2);
  EXPECT_FALSE(hasRoot(target, kNamespaceA, pending));
  EXPECT_FALSE(hasRoot(target, kNamespaceA, settled));
  EXPECT_TRUE(hasRoot(target, kNamespaceA, withTask));
  const absl::StatusOr<PromiseResultData> read =
      target.readFuture(kConnectionA, pending);
  ASSERT_TRUE(read.ok()) << read.status();
  EXPECT_TRUE(read->obsolete);

  // The original, applying the same ticks, reaches the same arena.
  EXPECT_EQ(tick(&source, 0, kDeadlineUnixMicros - 1), 0);
  EXPECT_EQ(tick(&source, 0, kDeadlineUnixMicros + 1), 2);
  EXPECT_TRUE(hasRoot(source, kNamespaceA, withTask));
  EXPECT_EQ(
      target.findPromiseArena(kNamespaceA)->debugString(),
      source.findPromiseArena(kNamespaceA)->debugString());
  EXPECT_EQ(
      buildSnapshot(target).SerializeAsString(),
      buildSnapshot(source).SerializeAsString());
}

TEST(PromiseSnapshotTest, test_deadlineBudgetIsSharedAcrossNamespaces) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      kConnectionB,
                      kNodeB,
                      kJobId,
                      PromiseArena::taskQueueIdFromKey(kNamespaceB),
                      DeterministicMultiQueue::ConnectionType::kConsumer)
                  .ok());
  const std::string inA =
      createRootWithDeadline(&multiQueue, "a", "", kDeadlineUnixMicros);
  const absl::StatusOr<PromiseResultData> inB = multiQueue.createPromise(
      kConnectionB, "b", 0, "", kDeadlineUnixMicros, kNowUnixMicros, {});
  ASSERT_TRUE(inB.ok()) << inB.status();

  EXPECT_EQ(tick(&multiQueue, 1, kDeadlineUnixMicros), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, inA));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceB, inB->rootId));
  EXPECT_EQ(tick(&multiQueue, 1, kDeadlineUnixMicros), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceB, inB->rootId));
}


TEST(PromiseSnapshotTest, test_tickExpiresEveryNamespaceBeforeAnyRetiredScan) {
  // Namespace A sorts before namespace B, so a per-arena order would spend
  // the budget on A's retired roots and leave B's expired ones.
  ASSERT_LT(kNamespaceA, kNamespaceB);
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      kConnectionB,
                      kNodeB,
                      kJobId,
                      PromiseArena::taskQueueIdFromKey(kNamespaceB),
                      DeterministicMultiQueue::ConnectionType::kConsumer)
                  .ok());
  const std::string retiredA1 =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "retired-a1", "");
  const std::string retiredA2 =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "retired-a2", "");
  std::vector<std::string> expiredB;
  for (const std::string& activationId : {"expired-b1", "expired-b2"}) {
    const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
        kConnectionB, activationId, 0, "", kDeadlineUnixMicros, kNowUnixMicros, {});
    ASSERT_TRUE(created.ok()) << created.status();
    expiredB.push_back(created->rootId);
  }

  // Budget 2: the deadline phase of every namespace runs first and spends it.
  EXPECT_EQ(tick(&multiQueue, 2, kDeadlineUnixMicros), 2);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceB, expiredB[0]));
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceB, expiredB[1]));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, retiredA1));
  EXPECT_TRUE(hasRoot(multiQueue, kNamespaceA, retiredA2));

  // Nothing left to expire: the retired scan gets the budget.
  EXPECT_EQ(tick(&multiQueue, 2, kDeadlineUnixMicros), 2);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retiredA1));
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retiredA2));
}

TEST(PromiseSnapshotTest, test_retiredScanGetsWhatExpiryLeavesOfTheBudget) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const std::string expired =
      createRootWithDeadline(&multiQueue, "expired", "", kDeadlineUnixMicros);
  const std::string retired1 =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "retired-1", "");
  const std::string retired2 =
      createFinishedRetiredRoot(&multiQueue, kConnectionA, "retired-2", "");

  // Budget 2: expiry spends 1, so the retired scan gets only the other 1.
  EXPECT_EQ(tick(&multiQueue, 2, kDeadlineUnixMicros), 2);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, expired));
  EXPECT_EQ(
      static_cast<int>(hasRoot(multiQueue, kNamespaceA, retired1)) +
          static_cast<int>(hasRoot(multiQueue, kNamespaceA, retired2)),
      1);

  EXPECT_EQ(tick(&multiQueue, 2, kDeadlineUnixMicros), 1);
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retired1));
  EXPECT_FALSE(hasRoot(multiQueue, kNamespaceA, retired2));
}

TEST(PromiseSnapshotTest, test_tickCommandCarriesServerTimeToDeadlineReclaim) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildStateMachineNamespace(&stateMachine);
  // createCommand gives every root kDeadlineUnixMicros.
  const std::string tasklessRoot =
      applyOk(&stateMachine, createCommand("taskless", "")).promise().root_id();
  const std::string taskRoot =
      applyOk(&stateMachine, createCommand("with-task", "root-task"))
          .promise()
          .root_id();

  MultiQueueCommand tickCommand;
  tickCommand.mutable_promise_maintenance_tick()
      ->mutable_limits()
      ->set_maintenance_budget_per_tick(4);
  // Unset server time: no expiry.
  EXPECT_EQ(
      applyOk(&stateMachine, tickCommand).promise().reclaimed_root_count(), 0);
  tickCommand.mutable_promise_maintenance_tick()->set_server_time_unix_micros(
      kDeadlineUnixMicros - 1);
  EXPECT_EQ(
      applyOk(&stateMachine, tickCommand).promise().reclaimed_root_count(), 0);

  tickCommand.mutable_promise_maintenance_tick()->set_server_time_unix_micros(
      kDeadlineUnixMicros);
  const MultiQueueResult reclaimed = applyOk(&stateMachine, tickCommand);
  EXPECT_EQ(reclaimed.promise().reclaimed_root_count(), 1);
  // The entry reports both roots, so the leader wakes their waiters: the
  // task-less root is reclaimed, and the root with a task is not, but the
  // expired-ready sweep (design §6) drops its undelivered task, failing it.
  std::vector<std::string> expectedChanged = {tasklessRoot, taskRoot};
  std::sort(expectedChanged.begin(), expectedChanged.end());
  EXPECT_THAT(
      reclaimed.changed_promise_root_ids(),
      ::testing::ElementsAreArray(expectedChanged));
  EXPECT_TRUE(resolve(stateMachine, tasklessRoot, 0).promise().obsolete());
  const MultiQueueResult taskResolve = resolve(stateMachine, taskRoot, 0);
  EXPECT_FALSE(taskResolve.promise().obsolete());
  EXPECT_EQ(
      taskResolve.promise().node_state(),
      MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
}

TEST(PromiseSnapshotTest, test_tickWithNegativeServerTimeIsInvalidArgument) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildStateMachineNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createCommand("taskless", "")).promise().root_id();
  MultiQueueCommand tickCommand;
  tickCommand.mutable_promise_maintenance_tick()->set_server_time_unix_micros(-1);
  const MultiQueueResult result = apply(&stateMachine, tickCommand);
  EXPECT_EQ(result.code(), MultiQueueResult::INVALID_ARGUMENT) << result.message();
  EXPECT_FALSE(resolve(stateMachine, rootId, 0).promise().obsolete());
}

// ---------------------------------------------------------------------------
// Limits from the command (design §9): each accepts at N and rejects at N+1.

class PromiseLimitsTest : public ::testing::Test {
 protected:
  void SetUp() override { buildStateMachineNamespace(&stateMachine_); }

  // Creates a root and hands out its delivery; returns the root id.
  std::string createDeliveredRoot(const std::string& activationId) {
    const std::string rootId =
        applyOk(&stateMachine_, createCommand(activationId, "root-task"))
            .promise()
            .root_id();
    applyOk(&stateMachine_, dequeueCommand(now_++));
    return rootId;
  }

  DeterministicMultiQueueStateMachine stateMachine_;
  int64_t now_ = kNowUnixMicros;
};

TEST_F(PromiseLimitsTest, test_liveRootLimit) {
  MultiQueuePromiseLimits limits;
  limits.set_max_live_roots_per_namespace(2);
  applyOk(&stateMachine_, createCommand("a1", "t", limits));
  applyOk(&stateMachine_, createCommand("a2", "t", limits));
  EXPECT_EQ(
      apply(&stateMachine_, createCommand("a3", "t", limits)).code(),
      MultiQueueResult::RESOURCE_EXHAUSTED);
}

TEST_F(PromiseLimitsTest, test_outstandingTaskLimitOnCreate) {
  MultiQueuePromiseLimits limits;
  limits.set_max_outstanding_tasks_per_namespace(2);
  applyOk(&stateMachine_, createCommand("a1", "t", limits));
  applyOk(&stateMachine_, createCommand("a2", "t", limits));
  EXPECT_EQ(
      apply(&stateMachine_, createCommand("a3", "t", limits)).code(),
      MultiQueueResult::RESOURCE_EXHAUSTED);
  // A delivery handed out and not acked still counts.
  applyOk(&stateMachine_, dequeueCommand(now_++));
  EXPECT_EQ(
      apply(&stateMachine_, createCommand("a3", "t", limits)).code(),
      MultiQueueResult::RESOURCE_EXHAUSTED);
  limits.set_max_outstanding_tasks_per_namespace(3);
  applyOk(&stateMachine_, createCommand("a3", "t", limits));
}

TEST_F(PromiseLimitsTest, test_inlineOutcomeLimit) {
  const std::string rootId = createDeliveredRoot("a1");
  MultiQueuePromiseLimits limits;
  limits.set_max_inline_outcome_bytes(3);
  EXPECT_EQ(
      apply(&stateMachine_, fulfillCommand(rootId, 0, 1, "four", limits)).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  limits.set_max_inline_outcome_bytes(4);
  EXPECT_TRUE(applyOk(&stateMachine_, fulfillCommand(rootId, 0, 1, "four", limits))
                  .promise()
                  .accepted());
}

// ---------------------------------------------------------------------------
// DeleteJobId (design §3, §6).

TEST(PromiseSnapshotTest, test_deleteJobIdRemovesArenasAndTaskQueues) {
  DeterministicMultiQueueStateMachine stateMachine;
  buildStateMachineNamespace(&stateMachine);
  const std::string rootId =
      applyOk(&stateMachine, createCommand("activation-1", "root-task"))
          .promise()
          .root_id();
  applyOk(&stateMachine, dequeueCommand(kNowUnixMicros));
  EXPECT_FALSE(rootId.empty());

  MultiQueueCommand deleteJob;
  deleteJob.mutable_delete_job_id()->set_job_id(kJobId);
  deleteJob.mutable_delete_job_id()->set_cascade(true);
  applyOk(&stateMachine, deleteJob);

  MultiQueueCommand stats;
  stats.mutable_get_queue_stats()->mutable_queue_key()->set_job_id(kJobId);
  stats.mutable_get_queue_stats()->mutable_queue_key()->set_queue_id(
      PromiseArena::taskQueueIdFromKey(kNamespaceA));
  EXPECT_EQ(apply(&stateMachine, stats).code(), MultiQueueResult::NOT_FOUND);
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typed = dynamic_cast<const MultiQueueSnapshotState*>(snapshot->get());
  ASSERT_NE(typed, nullptr);
  EXPECT_EQ(typed->promise_namespaces_sorted_by_job_id_and_namespace_id_size(), 0);
  EXPECT_EQ(typed->queues_sorted_by_job_id_and_queue_id_size(), 0);

  // The job can be recreated and the namespace starts empty.
  buildStateMachineNamespace(&stateMachine);
  const MultiQueueResult created =
      applyOk(&stateMachine, createCommand("activation-1", "root-task"));
  EXPECT_FALSE(created.promise().replayed());
  EXPECT_FALSE(created.promise().obsolete());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
