// Cross-operator calls (Promise state design §3-§6, §8, §10, §13 call rows;
// multi-queue design §6.4, §13 item 12): creation and binding, linked
// completion, the cancel cascade, AbortCall, typed error kinds, the
// expired-ready sweep, the joint reclaim of a call's two roots, and the
// replicated consumer max_concurrency. Every test runs against the real
// multi-queue, its real queues and arenas, and, where the command path
// matters, the real state machine applying protobuf entries.

#include <algorithm>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/message.h>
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

using ::testing::ElementsAre;
using ::testing::HasSubstr;
using ConnectionType = DeterministicMultiQueue::ConnectionType;

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kTestConnectionIdKey =
    "0123456789abcdef0123456789abcdef";
constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kNowUnixMicros = 1000000;
constexpr int64_t kDeadlineUnixMicros = 9000000000;
constexpr char kJobId[] = "10000000-0000-4000-8000-0000000000c1";

// Nodes: one per namespace, a second node of the callee, and a node in no
// namespace.
constexpr char kAgentNode[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kToolNode[] = "30000000-0000-4000-8000-0000000000b1";
constexpr char kToolNode2[] = "30000000-0000-4000-8000-0000000000b2";
constexpr char kSearchNode[] = "30000000-0000-4000-8000-0000000000c1";
constexpr char kBystanderNode[] = "30000000-0000-4000-8000-0000000000d1";
constexpr char kLooseNode[] = "30000000-0000-4000-8000-0000000000e1";

// The agent calls the tool's SERVICE port "svc"; the tool calls search's
// SERVICE port "svc"; the bystander is in the job but no call link names it.
const PromiseNamespaceKey kAgent{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000a1",
};
const PromiseNamespaceKey kTool{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000b1",
};
const PromiseNamespaceKey kSearch{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000c1",
};
const PromiseNamespaceKey kBystander{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000d1",
};
constexpr char kServicePort[] = "svc";
constexpr char kAgentToTool[] = "agent.ask->tool.svc";
constexpr char kToolToSearch[] = "tool.lookup->search.svc";

// Connections.
constexpr char kAgentCall[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kAgentTask[] = "50000000-0000-4000-8000-0000000000a2";
constexpr char kToolService[] = "50000000-0000-4000-8000-0000000000b1";
constexpr char kToolService2[] = "50000000-0000-4000-8000-0000000000b2";
constexpr char kToolTask[] = "50000000-0000-4000-8000-0000000000b3";
constexpr char kToolCall[] = "50000000-0000-4000-8000-0000000000b4";
constexpr char kSearchService[] = "50000000-0000-4000-8000-0000000000c1";

const std::string& toolCallQueueId() {
  static const std::string id = PromiseArena::callQueueIdFor(kTool, kServicePort);
  return id;
}

const std::string& searchCallQueueId() {
  static const std::string id =
      PromiseArena::callQueueIdFor(kSearch, kServicePort);
  return id;
}

MultiQueuePromiseOutcome inlineOutcome(const std::string& bytes) {
  MultiQueuePromiseOutcome outcome;
  outcome.set_inline_bytes(bytes);
  return outcome;
}

MultiQueueSnapshotState buildSnapshot(const DeterministicMultiQueue& multiQueue) {
  return folly::coro::blockingWait(multiQueue.co_buildSnapshotState()).value();
}

absl::Status restoreInto(
    DeterministicMultiQueue* multiQueue,
    const MultiQueueSnapshotState& snapshot) {
  return folly::coro::blockingWait(multiQueue->co_restoreSnapshotState(snapshot));
}

std::string snapshotBytes(const DeterministicMultiQueue& multiQueue) {
  std::string bytes;
  EXPECT_TRUE(buildSnapshot(multiQueue).SerializeToString(&bytes));
  return bytes;
}

// The job, its four namespaces, and the loose node, with no call link.
void buildNamespaces(DeterministicMultiQueue* multiQueue) {
  ASSERT_TRUE(multiQueue->createJobId(kJobId, kTestConnectionIdKey).ok());
  for (const char* node :
       {kAgentNode, kToolNode, kToolNode2, kSearchNode, kBystanderNode, kLooseNode}) {
    ASSERT_TRUE(multiQueue->createNodeId(node, kJobId).ok());
  }
  ASSERT_TRUE(multiQueue
                  ->createPromiseNamespace(
                      kAgent, {kAgentNode}, kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  ->createPromiseNamespace(
                      kTool,
                      {kToolNode, kToolNode2},
                      kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  ->createPromiseNamespace(
                      kSearch, {kSearchNode}, kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  ->createPromiseNamespace(
                      kBystander,
                      {kBystanderNode},
                      kPendingAckMaxDurationMillis)
                  .ok());
}

void registerLinks(DeterministicMultiQueue* multiQueue) {
  ASSERT_TRUE(multiQueue
                  ->registerCallLink(
                      kJobId,
                      kAgentToTool,
                      kTool.namespaceId,
                      kServicePort,
                      {kAgent.namespaceId},
                      kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  ->registerCallLink(
                      kJobId,
                      kToolToSearch,
                      kSearch.namespaceId,
                      kServicePort,
                      {kTool.namespaceId},
                      kPendingAckMaxDurationMillis)
                  .ok());
}

void bindConnections(DeterministicMultiQueue* multiQueue) {
  const auto bind = [&](const char* connectionId,
                        const char* nodeId,
                        const std::string& queueId,
                        const ConnectionType type) {
    const absl::Status status =
        multiQueue->createConnection(connectionId, nodeId, kJobId, queueId, type);
    ASSERT_TRUE(status.ok()) << connectionId << ": " << status;
  };
  bind(kAgentCall, kAgentNode, toolCallQueueId(), ConnectionType::kProducer);
  bind(kAgentTask, kAgentNode, PromiseArena::taskQueueIdFromKey(kAgent),
       ConnectionType::kConsumer);
  bind(kToolService, kToolNode, toolCallQueueId(), ConnectionType::kConsumer);
  bind(kToolService2, kToolNode2, toolCallQueueId(), ConnectionType::kConsumer);
  bind(kToolTask, kToolNode, PromiseArena::taskQueueIdFromKey(kTool),
       ConnectionType::kConsumer);
  bind(kToolCall, kToolNode, searchCallQueueId(), ConnectionType::kProducer);
  bind(kSearchService, kSearchNode, searchCallQueueId(), ConnectionType::kConsumer);
}

void buildCallGraph(DeterministicMultiQueue* multiQueue) {
  buildNamespaces(multiQueue);
  registerLinks(multiQueue);
  bindConnections(multiQueue);
}

const PromiseRoot& rootOf(
    const DeterministicMultiQueue& multiQueue,
    const PromiseNamespaceKey& key,
    const std::string& rootId) {
  const PromiseArena* const arena = multiQueue.findPromiseArena(key);
  EXPECT_NE(arena, nullptr);
  const auto rootIt = arena->rootsById().find(*PackedUuid::parse(rootId));
  EXPECT_NE(rootIt, arena->rootsById().end()) << rootId;
  return rootIt->second;
}

std::string calleeRootIdOf(const std::string& callerRootId) {
  return PromiseArena::serviceRootIdFor(kTool, callerRootId);
}

absl::StatusOr<PromiseResultData> agentCalls(
    DeterministicMultiQueue* multiQueue,
    const std::string& activationId,
    const uint32_t ordinal,
    const PromiseLimits& limits = {}) {
  return multiQueue->createCall(
      kAgentCall,
      activationId,
      ordinal,
      "request-bytes",
      kDeadlineUnixMicros,
      kNowUnixMicros,
      limits);
}

DeterministicMultiQueue::QueueStats toolCallQueueStats(
    const DeterministicMultiQueue& multiQueue) {
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> stats =
      multiQueue.getQueueStats(kJobId, toolCallQueueId());
  EXPECT_TRUE(stats.ok()) << stats.status();
  return stats.value_or(DeterministicMultiQueue::QueueStats{});
}

// ---------------------------------------------------------------------------
// The full path through the state machine: one protobuf entry each.

absl::StatusOr<MultiQueueResult> applyEntry(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
      stateMachine->apply(command, 0);
  if (!applied.ok()) {
    return applied.status();
  }
  return *static_cast<const MultiQueueResult*>(applied->get());
}

void applyOk(
    DeterministicMultiQueueStateMachine* stateMachine,
    const MultiQueueCommand& command) {
  const absl::StatusOr<MultiQueueResult> result = applyEntry(stateMachine, command);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK)
      << command.operation_case() << ": " << result->message();
}

std::string stateMachineSnapshotBytes(
    const DeterministicMultiQueueStateMachine& stateMachine) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  std::string bytes;
  EXPECT_TRUE((*snapshot)->SerializeToString(&bytes));
  return bytes;
}

MultiQueueSnapshotState stateMachineSnapshot(
    const DeterministicMultiQueueStateMachine& stateMachine) {
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine.buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  return *static_cast<const MultiQueueSnapshotState*>(snapshot->get());
}

MultiQueueCommand registerCallLinkCommand(
    const std::string& callLink,
    const PromiseNamespaceKey& callee,
    const std::vector<std::string>& producers) {
  MultiQueueCommand command;
  MultiQueueRegisterCallLinkCommand* registration =
      command.mutable_register_call_link();
  registration->set_job_id(kJobId);
  registration->set_call_link(callLink);
  registration->set_callee_namespace_id(callee.namespaceId);
  registration->set_service_port(kServicePort);
  for (const std::string& producer : producers) {
    registration->add_producer_namespace_ids(producer);
  }
  registration->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  return command;
}

MultiQueueCommand createConnectionCommand(
    const std::string& connectionId,
    const std::string& nodeId,
    const std::string& queueId,
    const MultiQueueConnectionType type) {
  MultiQueueCommand command;
  MultiQueueCreateConnectionCommand* create = command.mutable_create_connection();
  create->set_connection_id(connectionId);
  create->set_node_id(nodeId);
  create->mutable_queue_key()->set_job_id(kJobId);
  create->mutable_queue_key()->set_queue_id(queueId);
  create->set_connection_type(type);
  return command;
}

MultiQueueCommand createCallCommand(
    const std::string& activationId,
    const uint32_t ordinal,
    const int64_t deadlineUnixMicros) {
  MultiQueueCommand command;
  MultiQueueCreateCallCommand* create = command.mutable_create_call();
  create->set_connection_id(kAgentCall);
  create->set_activation_id(activationId);
  create->set_ordinal(ordinal);
  create->set_request("request-bytes");
  create->set_deadline_unix_micros(deadlineUnixMicros);
  create->set_server_time_unix_micros(kNowUnixMicros);
  return command;
}

// Applies the entries that set up the agent and tool namespaces, the call
// link, and its bindings, as the OpNet server and the sidecars would. Without
// `bindCallConsumer`, no consumer of the call queue exists.
void applyCallSetup(
    DeterministicMultiQueueStateMachine* stateMachine,
    const bool bindCallConsumer = true) {
  MultiQueueCommand createJob;
  createJob.mutable_create_job_id()->set_job_id(kJobId);
  createJob.mutable_create_job_id()->set_connection_id_key(
      std::string(kTestConnectionIdKey));
  applyOk(stateMachine, createJob);
  for (const char* node : {kAgentNode, kToolNode}) {
    MultiQueueCommand createNode;
    createNode.mutable_create_node_id()->set_node_id(node);
    createNode.mutable_create_node_id()->set_job_id(kJobId);
    applyOk(stateMachine, createNode);
  }
  for (const auto& [key, node] :
       {std::pair{kAgent, kAgentNode}, std::pair{kTool, kToolNode}}) {
    MultiQueueCommand createNamespace;
    createNamespace.mutable_create_promise_namespace()->set_job_id(key.jobId);
    createNamespace.mutable_create_promise_namespace()->set_namespace_id(
        key.namespaceId);
    createNamespace.mutable_create_promise_namespace()->add_node_ids(node);
    createNamespace.mutable_create_promise_namespace()
        ->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
    applyOk(stateMachine, createNamespace);
  }
  applyOk(
      stateMachine,
      registerCallLinkCommand(kAgentToTool, kTool, {kAgent.namespaceId}));
  applyOk(
      stateMachine,
      createConnectionCommand(
          kAgentCall, kAgentNode, toolCallQueueId(), MultiQueueConnectionType::PRODUCER));
  if (bindCallConsumer) {
    applyOk(
        stateMachine,
        createConnectionCommand(
            kToolService,
            kToolNode,
            toolCallQueueId(),
            MultiQueueConnectionType::CONSUMER));
  }
}

TEST(CallStateTest, test_createCallEntryCreatesLinkedRootsAndOneDelivery) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);

  const absl::StatusOr<MultiQueueResult> result =
      applyEntry(&stateMachine, createCallCommand("activation-1", 3, kDeadlineUnixMicros));
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  const std::string callerRootId =
      PromiseArena::callRootIdFor(kAgent, "activation-1", 3);
  const std::string calleeRootId = calleeRootIdOf(callerRootId);
  EXPECT_EQ(result->promise().root_id(), callerRootId);
  EXPECT_FALSE(result->promise().replayed());
  EXPECT_FALSE(result->promise().obsolete());
  EXPECT_EQ(result->promise().deadline_unix_micros(), kDeadlineUnixMicros);
  // Both roots changed in this one entry, and the call queue's consumers wake.
  std::vector<std::string> expectedChanged = {callerRootId, calleeRootId};
  std::sort(expectedChanged.begin(), expectedChanged.end());
  EXPECT_THAT(
      std::vector<std::string>(
          result->changed_promise_root_ids().begin(),
          result->changed_promise_root_ids().end()),
      ::testing::ElementsAreArray(expectedChanged));
  ASSERT_EQ(result->impacted_queues_size(), 1);
  EXPECT_EQ(result->impacted_queues(0).queue_key().queue_id(), toolCallQueueId());
  EXPECT_EQ(result->impacted_queues(0).queue_stats().ready_count(), 1u);

  // The entry's effect, as a replica would serialize it.
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  const MultiQueuePromiseRootEntry* callerEntry = nullptr;
  const MultiQueuePromiseRootEntry* calleeEntry = nullptr;
  for (const MultiQueuePromiseNamespaceEntry& namespaceEntry :
       snapshot.promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    for (const MultiQueuePromiseRootEntry& rootEntry :
         namespaceEntry.roots_sorted_by_root_id()) {
      if (rootEntry.root_id() == callerRootId) {
        EXPECT_EQ(namespaceEntry.namespace_key().namespace_id(), kAgent.namespaceId);
        callerEntry = &rootEntry;
      }
      if (rootEntry.root_id() == calleeRootId) {
        EXPECT_EQ(namespaceEntry.namespace_key().namespace_id(), kTool.namespaceId);
        calleeEntry = &rootEntry;
      }
    }
    if (namespaceEntry.namespace_key().namespace_id() == kTool.namespaceId) {
      ASSERT_EQ(namespaceEntry.call_links_sorted_by_name_size(), 1);
      EXPECT_EQ(namespaceEntry.call_links_sorted_by_name(0).call_link(), kAgentToTool);
      EXPECT_EQ(namespaceEntry.call_links_sorted_by_name(0).service_port(), kServicePort);
      EXPECT_THAT(
          namespaceEntry.call_links_sorted_by_name(0).producer_namespace_ids_sorted(),
          ElementsAre(kAgent.namespaceId));
    }
  }
  ASSERT_NE(callerEntry, nullptr);
  ASSERT_NE(calleeEntry, nullptr);
  EXPECT_EQ(callerEntry->kind(), MultiQueuePromiseRootKind::CALL);
  EXPECT_TRUE(callerEntry->lifetime_ref());
  EXPECT_EQ(callerEntry->activation_id(), "activation-1");
  EXPECT_EQ(callerEntry->call_link(), kAgentToTool);
  EXPECT_EQ(callerEntry->linked_namespace_id(), kTool.namespaceId);
  EXPECT_EQ(callerEntry->linked_root_id(), calleeRootId);
  EXPECT_EQ(callerEntry->deadline_unix_micros(), kDeadlineUnixMicros);
  ASSERT_EQ(callerEntry->nodes_size(), 1);
  EXPECT_EQ(callerEntry->nodes(0).state(), MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  EXPECT_TRUE(callerEntry->nodes(0).task_spec().empty());

  EXPECT_EQ(calleeEntry->kind(), MultiQueuePromiseRootKind::SERVICE);
  EXPECT_FALSE(calleeEntry->lifetime_ref());
  EXPECT_TRUE(calleeEntry->activation_id().empty());
  EXPECT_TRUE(calleeEntry->call_link().empty());
  EXPECT_EQ(calleeEntry->linked_namespace_id(), kAgent.namespaceId);
  EXPECT_EQ(calleeEntry->linked_root_id(), callerRootId);
  EXPECT_EQ(calleeEntry->deadline_unix_micros(), kDeadlineUnixMicros);
  ASSERT_EQ(calleeEntry->nodes_size(), 1);
  EXPECT_EQ(calleeEntry->nodes(0).state(), MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);

  // One call delivery carrying the request, id derived from the callee root,
  // with the callee root's deadline.
  const QueueSnapshotState* callQueue = nullptr;
  for (const MultiQueueQueueEntry& queueEntry :
       snapshot.queues_sorted_by_job_id_and_queue_id()) {
    if (queueEntry.queue_key().queue_id() == toolCallQueueId()) {
      callQueue = &queueEntry.queue_snapshot_state();
    }
  }
  ASSERT_NE(callQueue, nullptr);
  ASSERT_EQ(callQueue->messages_sorted_by_id_size(), 1);
  const QueueMessage& delivery = callQueue->messages_sorted_by_id(0);
  EXPECT_EQ(delivery.message_id(), PromiseArena::callDeliveryMessageId(calleeRootId));
  EXPECT_EQ(delivery.deadline_unix_micros(), kDeadlineUnixMicros);
  MultiQueuePromiseCallDelivery payload;
  ASSERT_TRUE(payload.ParseFromString(delivery.payload()));
  EXPECT_EQ(payload.callee_root_id(), calleeRootId);
  EXPECT_EQ(payload.request(), "request-bytes");
}

TEST(CallStateTest, test_createCallReplayReturnsSameCallerRootAndNoSecondDelivery) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  applyOk(&stateMachine, createCallCommand("activation-1", 0, kDeadlineUnixMicros));
  const std::string before = stateMachineSnapshotBytes(stateMachine);

  // A replay with another deadline and request changes nothing and reports
  // the stored deadline.
  MultiQueueCommand replay = createCallCommand("activation-1", 0, kDeadlineUnixMicros + 7);
  replay.mutable_create_call()->set_request("other-request");
  const absl::StatusOr<MultiQueueResult> result = applyEntry(&stateMachine, replay);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  EXPECT_TRUE(result->promise().replayed());
  EXPECT_FALSE(result->promise().obsolete());
  EXPECT_EQ(
      result->promise().root_id(),
      PromiseArena::callRootIdFor(kAgent, "activation-1", 0));
  EXPECT_EQ(result->promise().deadline_unix_micros(), kDeadlineUnixMicros);
  EXPECT_EQ(result->changed_promise_root_ids_size(), 0);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

TEST(CallStateTest, test_twoReplicasApplyingTheSameCallEntriesReachTheSameBytes) {
  DeterministicMultiQueueStateMachine first;
  DeterministicMultiQueueStateMachine second;
  for (DeterministicMultiQueueStateMachine* replica : {&first, &second}) {
    applyCallSetup(replica);
    applyOk(replica, createCallCommand("activation-1", 0, kDeadlineUnixMicros));
    applyOk(replica, createCallCommand("activation-1", 1, kDeadlineUnixMicros));
    MultiQueueCommand dequeue;
    dequeue.mutable_dequeue()->set_connection_id(kToolService);
    dequeue.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);
    applyOk(replica, dequeue);
  }
  EXPECT_EQ(stateMachineSnapshotBytes(first), stateMachineSnapshotBytes(second));

  // A replica restored from the snapshot reaches the same bytes too.
  DeterministicMultiQueueStateMachine restored;
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      first.buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  ASSERT_TRUE(restored.restoreSnapshot(**snapshot).ok());
  EXPECT_EQ(stateMachineSnapshotBytes(restored), stateMachineSnapshotBytes(first));
}

// ---------------------------------------------------------------------------
// RegisterCallLink (design §5).

TEST(CallStateTest, test_registerCallLinkCreatesTheCallQueueAndRepeatsIdempotently) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  const std::string before = stateMachineSnapshotBytes(stateMachine);

  // The same link again, with its producers repeated, is a no-op.
  MultiQueueCommand repeat = registerCallLinkCommand(
      kAgentToTool, kTool, {kAgent.namespaceId, kAgent.namespaceId});
  applyOk(&stateMachine, repeat);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);

  // A repeat that differs in any field is refused and changes nothing.
  MultiQueueCommand otherPort =
      registerCallLinkCommand(kAgentToTool, kTool, {kAgent.namespaceId});
  otherPort.mutable_register_call_link()->set_service_port("other");
  MultiQueueCommand otherProducers =
      registerCallLinkCommand(kAgentToTool, kTool, {kTool.namespaceId});
  MultiQueueCommand otherCallee =
      registerCallLinkCommand(kAgentToTool, kAgent, {kAgent.namespaceId});
  MultiQueueCommand otherAckWindow =
      registerCallLinkCommand(kAgentToTool, kTool, {kAgent.namespaceId});
  otherAckWindow.mutable_register_call_link()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis + 1);
  for (const MultiQueueCommand& command :
       {otherPort, otherProducers, otherCallee, otherAckWindow}) {
    const absl::StatusOr<MultiQueueResult> result = applyEntry(&stateMachine, command);
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(result->code(), MultiQueueResult::FAILED_PRECONDITION)
        << command.DebugString() << result->message();
  }
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

TEST(CallStateTest, test_registerCallLinkRefusesUnknownOrMalformedNamespaces) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  const std::string before = snapshotBytes(multiQueue);
  const std::string unknownNamespace = "60000000-0000-4000-8000-0000000000ff";

  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              kJobId, kAgentToTool, unknownNamespace, kServicePort,
              {kAgent.namespaceId}, kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              kJobId, kAgentToTool, kTool.namespaceId, kServicePort,
              {kAgent.namespaceId, unknownNamespace}, kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              "10000000-0000-4000-8000-0000000000ff", kAgentToTool,
              kTool.namespaceId, kServicePort, {kAgent.namespaceId},
              kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kNotFound);
  // Namespace ids are hashed into derived ids, so only canonical text names
  // one.
  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              kJobId, kAgentToTool, "60000000-0000-4000-8000-0000000000B1",
              kServicePort, {kAgent.namespaceId}, kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              kJobId, "", kTool.namespaceId, kServicePort, {kAgent.namespaceId},
              kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      multiQueue
          .registerCallLink(
              kJobId, kAgentToTool, kTool.namespaceId, kServicePort, {},
              kPendingAckMaxDurationMillis)
          .code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_registerCallLinkRefusesACallQueueIdAlreadyInUse) {
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .createQueue(kJobId, toolCallQueueId(), kPendingAckMaxDurationMillis)
                  .ok());
  const absl::Status status = multiQueue.registerCallLink(
      kJobId, kAgentToTool, kTool.namespaceId, kServicePort,
      {kAgent.namespaceId}, kPendingAckMaxDurationMillis);
  EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition) << status;
  EXPECT_TRUE(multiQueue.findPromiseArena(kTool)->callLinksByName().empty());
}

TEST(CallStateTest, test_twoCallLinksToOneServicePortShareItsCallQueue) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  // The bystander gets its own call edge to the tool's SERVICE port.
  ASSERT_TRUE(multiQueue
                  .registerCallLink(
                      kJobId, "bystander.ask->tool.svc", kTool.namespaceId,
                      kServicePort, {kBystander.namespaceId},
                      kPendingAckMaxDurationMillis)
                  .ok());
  EXPECT_EQ(multiQueue.findPromiseArena(kTool)->callLinksByName().size(), 2u);
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      "50000000-0000-4000-8000-0000000000d1", kBystanderNode,
                      kJobId, toolCallQueueId(), ConnectionType::kProducer)
                  .ok());
  const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
      "50000000-0000-4000-8000-0000000000d1", "bystander-activation", 0, "r",
      std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(call.ok()) << call.status();
  EXPECT_EQ(
      rootOf(multiQueue, kBystander, call->rootId).callLink,
      "bystander.ask->tool.svc");
  EXPECT_EQ(toolCallQueueStats(multiQueue).readyCount, 1u);
}

// ---------------------------------------------------------------------------
// Call queue bindings (multi-queue design §6.4 item 6, §13 item 12).

TEST(CallStateTest, test_callQueueProducerBindingRefusedOutsideTheLinkProducerNamespaces) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  for (const char* node : {kBystanderNode, kLooseNode}) {
    MultiQueueCommand createNode;
    createNode.mutable_create_node_id()->set_node_id(node);
    createNode.mutable_create_node_id()->set_job_id(kJobId);
    applyOk(&stateMachine, createNode);
  }
  MultiQueueCommand createBystander;
  createBystander.mutable_create_promise_namespace()->set_job_id(kJobId);
  createBystander.mutable_create_promise_namespace()->set_namespace_id(
      kBystander.namespaceId);
  createBystander.mutable_create_promise_namespace()->add_node_ids(kBystanderNode);
  createBystander.mutable_create_promise_namespace()
      ->set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  applyOk(&stateMachine, createBystander);
  const std::string before = stateMachineSnapshotBytes(stateMachine);

  // A node of another namespace, a node in no namespace, and a node of the
  // callee itself are not producers of the link.
  for (const char* node : {kBystanderNode, kLooseNode, kToolNode}) {
    const absl::StatusOr<MultiQueueResult> result = applyEntry(
        &stateMachine,
        createConnectionCommand(
            "50000000-0000-4000-8000-0000000000f1", node, toolCallQueueId(),
            MultiQueueConnectionType::PRODUCER));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(result->code(), MultiQueueResult::FAILED_PRECONDITION)
        << node << ": " << result->message();
  }
  // A consumer binding only for a node of the callee namespace.
  for (const char* node : {kAgentNode, kBystanderNode, kLooseNode}) {
    const absl::StatusOr<MultiQueueResult> result = applyEntry(
        &stateMachine,
        createConnectionCommand(
            "50000000-0000-4000-8000-0000000000f2", node, toolCallQueueId(),
            MultiQueueConnectionType::CONSUMER));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(result->code(), MultiQueueResult::FAILED_PRECONDITION)
        << node << ": " << result->message();
  }
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

TEST(CallStateTest, test_callQueueAcceptsNoEnqueueAndNoDeleteQueue) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  // The producer binding's only write is CreateCall.
  const absl::Status enqueueStatus = multiQueue.enqueue(
      kAgentCall,
      DeterministicQueue::Message{
          .messageId = "70000000-0000-4000-8000-000000000001",
          .payload = "forged",
      });
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kFailedPrecondition)
      << enqueueStatus;
  const absl::Status deleteStatus = multiQueue.deleteQueue(kJobId, toolCallQueueId());
  EXPECT_EQ(deleteStatus.code(), absl::StatusCode::kFailedPrecondition)
      << deleteStatus;
  EXPECT_EQ(toolCallQueueStats(multiQueue).totalTrackedCount, 0u);
}

// ---------------------------------------------------------------------------
// CreateCall (design §5).

TEST(CallStateTest, test_createCallRefusedOnAnyConnectionButAProducerBindingOfACallQueue) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .createQueue(kJobId, "20000000-0000-4000-8000-000000000001",
                               kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createConnection(
                      "50000000-0000-4000-8000-0000000000a9", kAgentNode, kJobId,
                      "20000000-0000-4000-8000-000000000001",
                      ConnectionType::kProducer)
                  .ok());
  const std::string before = snapshotBytes(multiQueue);

  // The agent's task consumer, a plain queue producer of the agent, and the
  // tool's call queue consumer.
  for (const char* connection :
       {kAgentTask, "50000000-0000-4000-8000-0000000000a9", kToolService}) {
    const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
        connection, "activation-1", 0, "r", std::nullopt, kNowUnixMicros, {});
    EXPECT_EQ(call.status().code(), absl::StatusCode::kFailedPrecondition)
        << connection << ": " << call.status();
  }
  const absl::StatusOr<PromiseResultData> unknown = multiQueue.createCall(
      "50000000-0000-4000-8000-0000000000ff", "activation-1", 0, "r",
      std::nullopt, kNowUnixMicros, {});
  EXPECT_EQ(unknown.status().code(), absl::StatusCode::kNotFound);
  const absl::StatusOr<PromiseResultData> emptyActivation =
      agentCalls(&multiQueue, "", 0);
  EXPECT_EQ(emptyActivation.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_callerAndCreateRootsOfOneActivationShareTheOrdinalButNotTheId) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  // Ordinal 0 of one activation as a Promise and as a call: the kind is in
  // the derivation, so both exist.
  const absl::StatusOr<PromiseResultData> promise = multiQueue.createPromise(
      kAgentTask, "activation-1", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(promise.ok()) << promise.status();
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  EXPECT_NE(promise->rootId, call->rootId);
  EXPECT_EQ(rootOf(multiQueue, kAgent, promise->rootId).kind, PromiseRootKind::kCreate);
  EXPECT_EQ(rootOf(multiQueue, kAgent, promise->rootId).activationId, "activation-1");
  EXPECT_EQ(rootOf(multiQueue, kAgent, call->rootId).kind, PromiseRootKind::kCall);
}

// A snapshot of one finished call whose two roots were dropped from the
// arenas, as reclamation past the replay horizon would leave them; the call
// delivery id stays in the call queue's tombstones.
MultiQueueSnapshotState snapshotWithForgottenCall(const std::string& activationId) {
  DeterministicMultiQueue source;
  buildCallGraph(&source);
  EXPECT_TRUE(agentCalls(&source, activationId, 0).ok());
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      source.dequeue(kToolService, kNowUnixMicros, 0);
  EXPECT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_TRUE(source.ack(kToolService, delivery->messageId).ok());
  MultiQueueSnapshotState snapshot = buildSnapshot(source);
  for (MultiQueuePromiseNamespaceEntry& namespaceEntry :
       *snapshot.mutable_promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    namespaceEntry.clear_roots_sorted_by_root_id();
  }
  return snapshot;
}

TEST(CallStateTest, test_createCallWhoseDeliveryIdIsUsedIsObsolete) {
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(restoreInto(&multiQueue, snapshotWithForgottenCall("activation-1")).ok());
  const std::string before = snapshotBytes(multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  EXPECT_TRUE(call->obsolete);
  EXPECT_FALSE(call->replayed);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_createCallForATombstonedCallerRootIsObsolete) {
  MultiQueueSnapshotState snapshot = snapshotWithForgottenCall("activation-1");
  for (MultiQueuePromiseNamespaceEntry& namespaceEntry :
       *snapshot.mutable_promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (namespaceEntry.namespace_key().namespace_id() == kAgent.namespaceId) {
      namespaceEntry.add_current_epoch_reclaimed_root_ids_sorted(
          PromiseArena::callRootIdFor(kAgent, "activation-2", 0));
      namespaceEntry.set_current_epoch_reclaimed_root_count(1);
    }
  }
  DeterministicMultiQueue multiQueue;
  ASSERT_TRUE(restoreInto(&multiQueue, snapshot).ok());
  const std::string before = snapshotBytes(multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-2", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  EXPECT_TRUE(call->obsolete);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_createFromASettledCalleeActivationIsObsolete) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "agent-activation", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  // The callee activation's id is its call delivery's message id (design §3).
  const std::string calleeActivation = delivery->messageId;

  // While its SERVICE root is pending, the callee activation makes a call
  // and a Promise.
  const absl::StatusOr<PromiseResultData> nestedCall = multiQueue.createCall(
      kToolCall, calleeActivation, 0, "nested", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(nestedCall.ok()) << nestedCall.status();
  EXPECT_FALSE(nestedCall->obsolete);
  const absl::StatusOr<PromiseResultData> nestedPromise = multiQueue.createPromise(
      kToolTask, calleeActivation, 1, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(nestedPromise.ok()) << nestedPromise.status();
  EXPECT_FALSE(nestedPromise->obsolete);

  // Once it is fulfilled, its new creates are obsolete; replays still answer.
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(
                      kToolService, calleeRootIdOf(call->rootId), 0,
                      delivery->attemptCount, inlineOutcome("answer"), {})
                  .ok());
  const std::string before = snapshotBytes(multiQueue);
  const absl::StatusOr<PromiseResultData> lateCall = multiQueue.createCall(
      kToolCall, calleeActivation, 2, "late", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(lateCall.ok()) << lateCall.status();
  EXPECT_TRUE(lateCall->obsolete);
  const absl::StatusOr<PromiseResultData> latePromise = multiQueue.createPromise(
      kToolTask, calleeActivation, 3, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(latePromise.ok()) << latePromise.status();
  EXPECT_TRUE(latePromise->obsolete);
  const absl::StatusOr<PromiseResultData> replayedCall = multiQueue.createCall(
      kToolCall, calleeActivation, 0, "nested", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(replayedCall.ok()) << replayedCall.status();
  EXPECT_TRUE(replayedCall->replayed);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_createFromACancelledCalleeActivationIsObsolete) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "agent-activation", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeActivation =
      PromiseArena::callDeliveryMessageId(calleeRootIdOf(call->rootId));
  ASSERT_TRUE(multiQueue
                  .cancelFuture(kToolTask, calleeRootIdOf(call->rootId), "test")
                  .ok());
  const absl::StatusOr<PromiseResultData> lateCall = multiQueue.createCall(
      kToolCall, calleeActivation, 0, "late", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(lateCall.ok()) << lateCall.status();
  EXPECT_TRUE(lateCall->obsolete);
}

TEST(CallStateTest, test_createCallLimitsRejectAtNPlusOneAndAcceptAtN) {
  // Live roots in the caller namespace: the agent already holds one root.
  {
    DeterministicMultiQueue multiQueue;
    buildCallGraph(&multiQueue);
    ASSERT_TRUE(multiQueue
                    .createPromise(kAgentTask, "a", 0, "", std::nullopt,
                                   kNowUnixMicros, {})
                    .ok());
    EXPECT_EQ(
        agentCalls(&multiQueue, "b", 0, {.maxLiveRootsPerNamespace = 1})
            .status()
            .code(),
        absl::StatusCode::kResourceExhausted);
    EXPECT_TRUE(agentCalls(&multiQueue, "b", 0, {.maxLiveRootsPerNamespace = 2}).ok());
  }
  // Live roots in the callee namespace: the tool already holds two roots.
  {
    DeterministicMultiQueue multiQueue;
    buildCallGraph(&multiQueue);
    for (uint32_t ordinal = 0; ordinal < 2; ++ordinal) {
      ASSERT_TRUE(multiQueue
                      .createPromise(kToolTask, "t", ordinal, "", std::nullopt,
                                     kNowUnixMicros, {})
                      .ok());
    }
    EXPECT_EQ(
        agentCalls(&multiQueue, "b", 0, {.maxLiveRootsPerNamespace = 2})
            .status()
            .code(),
        absl::StatusCode::kResourceExhausted);
    EXPECT_TRUE(agentCalls(&multiQueue, "b", 0, {.maxLiveRootsPerNamespace = 3}).ok());
  }
  // Outstanding calls: CALL roots that are not terminal. A cancelled one no
  // longer counts.
  {
    DeterministicMultiQueue multiQueue;
    buildCallGraph(&multiQueue);
    const absl::StatusOr<PromiseResultData> first = agentCalls(&multiQueue, "b", 0);
    ASSERT_TRUE(first.ok()) << first.status();
    ASSERT_TRUE(agentCalls(&multiQueue, "b", 1).ok());
    const std::string before = snapshotBytes(multiQueue);
    EXPECT_EQ(
        agentCalls(&multiQueue, "b", 2, {.maxOutstandingCallsPerNamespace = 2})
            .status()
            .code(),
        absl::StatusCode::kResourceExhausted);
    EXPECT_EQ(snapshotBytes(multiQueue), before);
    ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, first->rootId, "test").ok());
    EXPECT_TRUE(
        agentCalls(&multiQueue, "b", 2, {.maxOutstandingCallsPerNamespace = 2}).ok());
  }
}

TEST(CallStateTest, test_outstandingCallCountFollowsEveryTransitionAndSurvivesRestore) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const auto outstanding = [](const DeterministicMultiQueue& replica) {
    return replica.findPromiseArena(kAgent)->outstandingCallCount();
  };
  EXPECT_EQ(outstanding(multiQueue), 0u);
  const absl::StatusOr<PromiseResultData> completed = agentCalls(&multiQueue, "a", 0);
  ASSERT_TRUE(completed.ok()) << completed.status();
  const absl::StatusOr<PromiseResultData> dropped = multiQueue.createCall(
      kAgentCall, "a", 1, "r", kNowUnixMicros + 10, kNowUnixMicros, {});
  ASSERT_TRUE(dropped.ok()) << dropped.status();
  const absl::StatusOr<PromiseResultData> cancelled = agentCalls(&multiQueue, "a", 2);
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  EXPECT_EQ(outstanding(multiQueue), 3u);
  // Replaying activation a's ordinal-0 call create is answered replayed and
  // adds nothing.
  ASSERT_TRUE(agentCalls(&multiQueue, "a", 0)->replayed);
  EXPECT_EQ(outstanding(multiQueue), 3u);

  // The callee's completion and a drop settle the caller root too (linked
  // completion), so each call stops being outstanding.
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(kToolService, calleeRootIdOf(completed->rootId), 0,
                                  1, inlineOutcome("v"), {})
                  .ok());
  // This dequeue drops the expired delivery and hands out the next one.
  const absl::StatusOr<DeterministicQueue::Message> next =
      multiQueue.dequeue(kToolService, kNowUnixMicros + 11, 0);
  ASSERT_TRUE(next.ok()) << next.status();
  EXPECT_EQ(
      next->messageId,
      PromiseArena::callDeliveryMessageId(calleeRootIdOf(cancelled->rootId)));
  EXPECT_EQ(
      rootOf(multiQueue, kTool, calleeRootIdOf(dropped->rootId)).node.state,
      PromiseNodeState::kFulfilledError);
  EXPECT_EQ(outstanding(multiQueue), 1u);

  // A cancel makes a caller root terminal; a second cancel changes nothing.
  ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, cancelled->rootId, "test").ok());
  ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, cancelled->rootId, "again").ok());
  EXPECT_EQ(outstanding(multiQueue), 0u);
  ASSERT_TRUE(agentCalls(&multiQueue, "a", 3).ok());
  ASSERT_TRUE(agentCalls(&multiQueue, "a", 4).ok());
  EXPECT_EQ(outstanding(multiQueue), 2u);

  // Restore rebuilds the count.
  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  EXPECT_EQ(outstanding(restored), 2u);

  // The quota reads the count: two outstanding reject at 2 and accept at 3.
  for (DeterministicMultiQueue* replica : {&multiQueue, &restored}) {
    EXPECT_EQ(
        agentCalls(replica, "a", 5, {.maxOutstandingCallsPerNamespace = 2})
            .status()
            .code(),
        absl::StatusCode::kResourceExhausted);
    EXPECT_TRUE(
        agentCalls(replica, "a", 5, {.maxOutstandingCallsPerNamespace = 3}).ok());
    EXPECT_EQ(outstanding(*replica), 3u);
  }
}

// A call link whose producers include its own callee namespace: an operator
// calls its own SERVICE port, so both roots of the call live in one arena.
TEST(CallStateTest, test_selfCallKeepsBothRootsInOneArena) {
  constexpr char kSelfLink[] = "tool.self->tool.svc";
  constexpr char kToolSelfCall[] = "50000000-0000-4000-8000-0000000000b5";
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .registerCallLink(kJobId, kSelfLink, kTool.namespaceId,
                                    kServicePort, {kTool.namespaceId},
                                    kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createConnection(kToolSelfCall, kToolNode, kJobId,
                                    toolCallQueueId(), ConnectionType::kProducer)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createConnection(kToolService, kToolNode2, kJobId,
                                    toolCallQueueId(), ConnectionType::kConsumer)
                  .ok());
  // The tool already holds one root of its own.
  ASSERT_TRUE(multiQueue
                  .createConnection(kToolTask, kToolNode, kJobId,
                                    PromiseArena::taskQueueIdFromKey(kTool),
                                    ConnectionType::kConsumer)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createPromise(kToolTask, "own", 0, "", std::nullopt,
                                 kNowUnixMicros, {})
                  .ok());
  const auto selfCall = [&](const uint32_t ordinal, const PromiseLimits& limits) {
    return multiQueue.createCall(
        kToolSelfCall, "self-activation", ordinal, "r", kDeadlineUnixMicros,
        kNowUnixMicros, limits);
  };

  // A self call adds two roots to the one arena: 1 + 2 = 3 rejects at 2 and
  // is accepted at 3.
  const std::string before = snapshotBytes(multiQueue);
  EXPECT_EQ(
      selfCall(0, {.maxLiveRootsPerNamespace = 2}).status().code(),
      absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
  const absl::StatusOr<PromiseResultData> call =
      selfCall(0, {.maxLiveRootsPerNamespace = 3});
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = PromiseArena::serviceRootIdFor(kTool, call->rootId);
  EXPECT_EQ(call->rootId, PromiseArena::callRootIdFor(kTool, "self-activation", 0));
  const PromiseRoot& caller = rootOf(multiQueue, kTool, call->rootId);
  EXPECT_EQ(caller.kind, PromiseRootKind::kCall);
  EXPECT_EQ(caller.callLink, kSelfLink);
  EXPECT_EQ(caller.linkedRoot->namespaceId, kTool.namespaceId);
  const PromiseRoot& callee = rootOf(multiQueue, kTool, calleeRootId);
  EXPECT_EQ(callee.kind, PromiseRootKind::kService);
  EXPECT_EQ(callee.linkedRoot->namespaceId, kTool.namespaceId);
  EXPECT_EQ(multiQueue.findPromiseArena(kTool)->rootsById().size(), 3u);
  EXPECT_EQ(toolCallQueueStats(multiQueue).readyCount, 1u);

  // Replay creates nothing.
  const std::string created = snapshotBytes(multiQueue);
  const absl::StatusOr<PromiseResultData> replay = selfCall(0, {});
  ASSERT_TRUE(replay.ok()) << replay.status();
  EXPECT_TRUE(replay->replayed);
  EXPECT_EQ(replay->rootId, call->rootId);
  EXPECT_EQ(snapshotBytes(multiQueue), created);

  // Completion through the call queue consumer, then a snapshot round trip
  // that runs on identically.
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const absl::StatusOr<PromiseResultData> fulfilled = multiQueue.fulfillPromise(
      kToolService, calleeRootId, 0, 1, inlineOutcome("self"), {});
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_TRUE(fulfilled->accepted);
  ASSERT_TRUE(multiQueue.ack(kToolService, delivery->messageId).ok());
  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
  EXPECT_EQ(
      restored.findPromiseArena(kTool)->debugString(),
      multiQueue.findPromiseArena(kTool)->debugString());
  for (DeterministicMultiQueue* replica : {&multiQueue, &restored}) {
    const absl::StatusOr<PromiseResultData> next = replica->createCall(
        kToolSelfCall, "self-activation", 1, "r", kDeadlineUnixMicros,
        kNowUnixMicros, {.maxLiveRootsPerNamespace = 5});
    ASSERT_TRUE(next.ok()) << next.status();
  }
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
}

// ---------------------------------------------------------------------------
// Callee completion (design §3, §5, §6 Epoch).

TEST(CallStateTest, test_serviceRootCompletesOnlyThroughItsCallQueueConsumerAtTheCurrentEpochAndCompletesItsCaller) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);

  // Before its delivery, no epoch is valid: the call delivery is its task.
  EXPECT_EQ(
      multiQueue
          .fulfillPromise(kToolService, calleeRootId, 0, 0, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  ASSERT_EQ(delivery->attemptCount, 1u);
  EXPECT_EQ(rootOf(multiQueue, kTool, calleeRootId).node.deliveryEpoch, 1u);
  const std::string before = snapshotBytes(multiQueue);

  // The tool's task consumer is in the right namespace but is not a binding
  // on the call queue; the search consumer is in another namespace.
  EXPECT_EQ(
      multiQueue
          .fulfillPromise(kToolTask, calleeRootId, 0, 1, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .failPromise(kToolTask, calleeRootId, 0, 1, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .fulfillPromise(kSearchService, calleeRootId, 0, 1, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  // A stale or future epoch on the right binding.
  for (const uint32_t epoch : {0u, 2u}) {
    EXPECT_EQ(
        multiQueue
            .fulfillPromise(kToolService, calleeRootId, 0, epoch, inlineOutcome("x"), {})
            .status()
            .code(),
        absl::StatusCode::kFailedPrecondition)
        << epoch;
  }
  EXPECT_EQ(snapshotBytes(multiQueue), before);

  multiQueue.takeChangedPromiseRootIds();
  const absl::StatusOr<PromiseResultData> fulfilled = multiQueue.fulfillPromise(
      kToolService, calleeRootId, 0, 1, inlineOutcome("answer"), {});
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_TRUE(fulfilled->accepted);
  EXPECT_EQ(
      rootOf(multiQueue, kTool, calleeRootId).node.state,
      PromiseNodeState::kFulfilledValue);
  // Linked completion (design §5): the caller root has the same outcome, in
  // the same call, and an await of it answers that outcome.
  EXPECT_EQ(
      rootOf(multiQueue, kAgent, call->rootId).node.state,
      PromiseNodeState::kFulfilledValue);
  const absl::StatusOr<PromiseResultData> awaited =
      multiQueue.readFuture(kAgentTask, call->rootId);
  ASSERT_TRUE(awaited.ok()) << awaited.status();
  EXPECT_TRUE(awaited->ready);
  ASSERT_TRUE(awaited->outcome.has_value());
  EXPECT_EQ(awaited->outcome->inline_bytes(), "answer");
  std::vector<std::string> expectedChanged = {call->rootId, calleeRootId};
  std::sort(expectedChanged.begin(), expectedChanged.end());
  EXPECT_EQ(multiQueue.takeChangedPromiseRootIds(), expectedChanged);

  // A replay at the completion epoch, from any connection, is OK.
  const absl::StatusOr<PromiseResultData> replayed = multiQueue.fulfillPromise(
      kToolTask, calleeRootId, 0, 1, inlineOutcome("answer"), {});
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_FALSE(replayed->accepted);
}

TEST(CallStateTest, test_serviceRootFulfilAfterRequeueIsAcceptedOnlyOnTheNewEpoch) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);
  const absl::StatusOr<DeterministicQueue::Message> first =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(first.ok()) << first.status();
  ASSERT_TRUE(multiQueue.nack(kToolService, first->messageId).ok());
  const absl::StatusOr<DeterministicQueue::Message> second =
      multiQueue.dequeue(kToolService2, kNowUnixMicros + 1, 0);
  ASSERT_TRUE(second.ok()) << second.status();
  ASSERT_EQ(second->attemptCount, 2u);

  // The first handler is stale, though its binding is still a consumer of
  // the queue; the redelivered one, on another consumer binding, completes.
  EXPECT_EQ(
      multiQueue
          .failPromise(kToolService, calleeRootId, 0, 1, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  MultiQueuePromiseOutcome error;
  error.set_error_kind(MultiQueuePromiseErrorKind::APPLICATION);
  error.set_error_type("ValueError");
  error.set_error_message("bad input");
  const absl::StatusOr<PromiseResultData> failed =
      multiQueue.failPromise(kToolService2, calleeRootId, 0, 2, error, {});
  ASSERT_TRUE(failed.ok()) << failed.status();
  EXPECT_TRUE(failed->accepted);
  const PromiseRoot& calleeRoot = rootOf(multiQueue, kTool, calleeRootId);
  EXPECT_EQ(calleeRoot.node.state, PromiseNodeState::kFulfilledError);
  EXPECT_EQ(calleeRoot.node.outcome->error_type(), "ValueError");
  EXPECT_EQ(calleeRoot.node.deliveryEpoch, 2u);
}

TEST(CallStateTest, test_callerRootIsNotCompletedByItsCaller) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string before = snapshotBytes(multiQueue);
  EXPECT_EQ(
      multiQueue
          .fulfillPromise(kAgentTask, call->rootId, 0, 0, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      multiQueue
          .failPromise(kAgentCall, call->rootId, 0, 0, inlineOutcome("x"), {})
          .status()
          .code(),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

TEST(CallStateTest, test_droppedCallDeliveryFailsBothRootsDroppedInTheDequeueEntry) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
      kAgentCall, "activation-1", 0, "r", kNowUnixMicros + 10, kNowUnixMicros, {});
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);
  multiQueue.takeChangedPromiseRootIds();

  // A dequeue past the deadline drops the delivery in this same entry.
  const absl::StatusOr<DeterministicQueue::Message> late =
      multiQueue.dequeue(kToolService, kNowUnixMicros + 11, 0);
  EXPECT_EQ(late.status().code(), absl::StatusCode::kNotFound) << late.status();
  const PromiseRoot& calleeRoot = rootOf(multiQueue, kTool, calleeRootId);
  EXPECT_EQ(calleeRoot.node.state, PromiseNodeState::kFulfilledError);
  EXPECT_EQ(
      calleeRoot.node.outcome->error_kind(), MultiQueuePromiseErrorKind::DROPPED);
  std::vector<std::string> expectedChanged = {call->rootId, calleeRootId};
  std::sort(expectedChanged.begin(), expectedChanged.end());
  EXPECT_EQ(multiQueue.takeChangedPromiseRootIds(), expectedChanged);
  const PromiseRoot& callerRoot = rootOf(multiQueue, kAgent, call->rootId);
  EXPECT_EQ(callerRoot.node.state, PromiseNodeState::kFulfilledError);
  EXPECT_EQ(
      callerRoot.node.outcome->error_kind(), MultiQueuePromiseErrorKind::DROPPED);
}

TEST(CallStateTest, test_callRootsNeverExpireByDeadlineAndAreReclaimedTogetherOnlyWhenBothMayGo) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(kToolService, calleeRootId, 0, 1,
                                  inlineOutcome("answer"), {})
                  .ok());
  // Linked completion settled the call.
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 0u);
  // Neither root of a call is in the deadline index (design §8).
  EXPECT_TRUE(multiQueue.findPromiseArena(kAgent)->promiseRootIdsByDeadline().empty());
  EXPECT_TRUE(multiQueue.findPromiseArena(kTool)->promiseRootIdsByDeadline().empty());

  // Both settled, past the deadline, but the caller is not retired: nothing.
  absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, kDeadlineUnixMicros + 1);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick->reclaimedRootCount, 0u);
  // Retired, but the call delivery is still in the call queue: nothing.
  ASSERT_TRUE(multiQueue.retireFuture(kAgentTask, call->rootId).ok());
  tick = multiQueue.promiseMaintenanceTick({}, kDeadlineUnixMicros + 1);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick->reclaimedRootCount, 0u);
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->rootsById().size(), 1u);
  EXPECT_EQ(multiQueue.findPromiseArena(kTool)->rootsById().size(), 1u);

  // Once the delivery is acked, one tick reclaims both in one entry, even
  // with a budget of one: the pair is never split. A replica restored from a
  // snapshot taken before the tick does the same.
  ASSERT_TRUE(multiQueue.ack(kToolService, delivery->messageId).ok());
  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  for (DeterministicMultiQueue* replica : {&multiQueue, &restored}) {
    replica->takeChangedPromiseRootIds();
    tick = replica->promiseMaintenanceTick({.maintenanceBudgetPerTick = 1}, kNowUnixMicros);
    ASSERT_TRUE(tick.ok()) << tick.status();
    EXPECT_EQ(tick->reclaimedRootCount, 2u);
    EXPECT_TRUE(replica->findPromiseArena(kAgent)->rootsById().empty());
    EXPECT_TRUE(replica->findPromiseArena(kTool)->rootsById().empty());
    EXPECT_EQ(replica->findPromiseArena(kAgent)->outstandingCallCount(), 0u);
    EXPECT_TRUE(replica->findPromiseArena(kAgent)->isReclaimedRootId(
        *PackedUuid::parse(call->rootId)));
    EXPECT_TRUE(replica->findPromiseArena(kTool)->isReclaimedRootId(
        *PackedUuid::parse(calleeRootId)));
    std::vector<std::string> expectedChanged = {call->rootId, calleeRootId};
    std::sort(expectedChanged.begin(), expectedChanged.end());
    EXPECT_EQ(replica->takeChangedPromiseRootIds(), expectedChanged);
  }
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
  // The snapshot after the reclaim restores: no half of the call is left.
  DeterministicMultiQueue afterReclaim;
  ASSERT_TRUE(restoreInto(&afterReclaim, buildSnapshot(multiQueue)).ok());
  // Late commands on either id are obsolete, and the call is not made again.
  const absl::StatusOr<PromiseResultData> lateFulfil = multiQueue.fulfillPromise(
      kToolService, calleeRootId, 0, 1, inlineOutcome("again"), {});
  ASSERT_TRUE(lateFulfil.ok()) << lateFulfil.status();
  EXPECT_TRUE(lateFulfil->obsolete);
  const absl::StatusOr<PromiseResultData> replay = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(replay.ok()) << replay.status();
  EXPECT_TRUE(replay->obsolete);
}

TEST(CallStateTest, test_deleteJobForgetsItsCallLinks) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  ASSERT_TRUE(agentCalls(&multiQueue, "activation-1", 0).ok());
  ASSERT_TRUE(folly::coro::blockingWait(multiQueue.co_deleteJobId(kJobId, true)).ok());
  // The job comes back under the same id: its link registers afresh, with a
  // different SERVICE port.
  buildNamespaces(&multiQueue);
  const absl::Status status = multiQueue.registerCallLink(
      kJobId, kAgentToTool, kTool.namespaceId, "other-port", {kAgent.namespaceId},
      kPendingAckMaxDurationMillis);
  EXPECT_TRUE(status.ok()) << status;
}

// ---------------------------------------------------------------------------
// Snapshot and restore (design §10).

// A call graph with one call delivered and fulfilled, one delivered and in
// flight, and one ready.
void buildCallsInEveryState(DeterministicMultiQueue* multiQueue) {
  buildCallGraph(multiQueue);
  ASSERT_TRUE(multiQueue
                  ->createPromise(kToolTask, "tool-own", 0, "", std::nullopt,
                                  kNowUnixMicros, {})
                  .ok());
  const absl::StatusOr<PromiseResultData> done = agentCalls(multiQueue, "activation-1", 0);
  ASSERT_TRUE(done.ok()) << done.status();
  const absl::StatusOr<DeterministicQueue::Message> doneDelivery =
      multiQueue->dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(doneDelivery.ok()) << doneDelivery.status();
  ASSERT_TRUE(multiQueue
                  ->fulfillPromise(kToolService, calleeRootIdOf(done->rootId), 0, 1,
                                   inlineOutcome("answer"), {})
                  .ok());
  ASSERT_TRUE(multiQueue->ack(kToolService, doneDelivery->messageId).ok());
  ASSERT_TRUE(agentCalls(multiQueue, "activation-1", 1).ok());
  ASSERT_TRUE(multiQueue->dequeue(kToolService, kNowUnixMicros, 0).ok());
  ASSERT_TRUE(agentCalls(multiQueue, "activation-1", 2).ok());
}

MultiQueueSnapshotState callsSnapshot() {
  DeterministicMultiQueue source;
  buildCallsInEveryState(&source);
  return buildSnapshot(source);
}

MultiQueuePromiseNamespaceEntry* namespaceEntry(
    MultiQueueSnapshotState* snapshot,
    const PromiseNamespaceKey& key) {
  for (MultiQueuePromiseNamespaceEntry& entry :
       *snapshot->mutable_promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (entry.namespace_key().namespace_id() == key.namespaceId) {
      return &entry;
    }
  }
  ADD_FAILURE() << "namespace entry missing: " << key.namespaceId;
  return nullptr;
}

MultiQueuePromiseRootEntry* rootEntry(
    MultiQueueSnapshotState* snapshot,
    const PromiseNamespaceKey& key,
    const std::string& rootId) {
  for (MultiQueuePromiseRootEntry& entry :
       *namespaceEntry(snapshot, key)->mutable_roots_sorted_by_root_id()) {
    if (entry.root_id() == rootId) {
      return &entry;
    }
  }
  ADD_FAILURE() << "root entry missing: " << rootId;
  return nullptr;
}

void eraseRootEntry(
    MultiQueueSnapshotState* snapshot,
    const PromiseNamespaceKey& key,
    const std::string& rootId) {
  auto* roots = namespaceEntry(snapshot, key)->mutable_roots_sorted_by_root_id();
  for (int i = 0; i < roots->size(); ++i) {
    if (roots->Get(i).root_id() == rootId) {
      roots->DeleteSubrange(i, 1);
      return;
    }
  }
  ADD_FAILURE() << "root entry missing: " << rootId;
}

void expectRestoreRejected(
    const MultiQueueSnapshotState& snapshot,
    const std::string& expectedMessage) {
  DeterministicMultiQueue target;
  const absl::Status status = restoreInto(&target, snapshot);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_THAT(status.message(), HasSubstr(expectedMessage));
  EXPECT_EQ(target.findPromiseArena(kAgent), nullptr);
  EXPECT_EQ(target.findPromiseArena(kTool), nullptr);
}

std::string callerRoot(const uint32_t ordinal) {
  return PromiseArena::callRootIdFor(kAgent, "activation-1", ordinal);
}

TEST(CallStateTest, test_snapshotRoundTripKeepsLinksTablesAndEpochsAndRunsOn) {
  DeterministicMultiQueue source;
  buildCallsInEveryState(&source);
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);

  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, snapshot).ok());
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(source));
  for (const PromiseNamespaceKey& key : {kAgent, kTool, kSearch, kBystander}) {
    EXPECT_EQ(
        restored.findPromiseArena(key)->debugString(),
        source.findPromiseArena(key)->debugString())
        << key.namespaceId;
  }

  // Both replicas run on identically: the in-flight call completes at its
  // epoch, the ready one is delivered, a replay is recognized, and a new call
  // is admitted on the restored binding.
  for (DeterministicMultiQueue* replica : {&source, &restored}) {
    ASSERT_TRUE(replica
                    ->fulfillPromise(kToolService, calleeRootIdOf(callerRoot(1)), 0, 1,
                                     inlineOutcome("second"), {})
                    .ok());
    const absl::StatusOr<DeterministicQueue::Message> ready =
        replica->dequeue(kToolService2, kNowUnixMicros + 1, 0);
    ASSERT_TRUE(ready.ok()) << ready.status();
    EXPECT_EQ(
        ready->messageId,
        PromiseArena::callDeliveryMessageId(calleeRootIdOf(callerRoot(2))));
    const absl::StatusOr<PromiseResultData> replay = agentCalls(replica, "activation-1", 0);
    ASSERT_TRUE(replay.ok()) << replay.status();
    EXPECT_TRUE(replay->replayed);
    ASSERT_TRUE(agentCalls(replica, "activation-1", 3).ok());
    // The callee activation index survives restore.
    const absl::StatusOr<PromiseResultData> late = replica->createCall(
        kToolCall,
        PromiseArena::callDeliveryMessageId(calleeRootIdOf(callerRoot(0))),
        0, "late", std::nullopt, kNowUnixMicros, {});
    ASSERT_TRUE(late.ok()) << late.status();
    EXPECT_TRUE(late->obsolete);
  }
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(source));
}

TEST(CallStateTest, test_restoreRejectsACallRootWhoseLinkedRootIsMissing) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  eraseRootEntry(&snapshot, kAgent, callerRoot(0));
  expectRestoreRejected(snapshot, "is missing, is not the other kind of a call");
}

TEST(CallStateTest, test_restoreRejectsALinkedRootOfTheWrongKind) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  rootEntry(&snapshot, kAgent, callerRoot(0))
      ->set_linked_root_id(PromiseArena::rootIdFor(kTool, "tool-own", 0));
  expectRestoreRejected(snapshot, "is missing, is not the other kind of a call");
}

TEST(CallStateTest, test_restoreRejectsALinkedRootThatDoesNotLinkBack) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  rootEntry(&snapshot, kTool, calleeRootIdOf(callerRoot(0)))
      ->set_linked_root_id(callerRoot(1));
  expectRestoreRejected(snapshot, "does not link back");
}

TEST(CallStateTest, test_restoreRejectsACallRootOnAnUnregisteredCallLink) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  rootEntry(&snapshot, kAgent, callerRoot(0))->set_call_link("unregistered");
  expectRestoreRejected(snapshot, "call_link=unregistered is unregistered");
}

TEST(CallStateTest, test_restoreRejectsACallRootWhoseLinkNamesAnotherCallee) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  rootEntry(&snapshot, kAgent, callerRoot(0))->set_call_link(kToolToSearch);
  expectRestoreRejected(snapshot, "callee namespace does not hold the linked root");
}

TEST(CallStateTest, test_restoreRejectsACallLinkNamingAnUnknownNamespace) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  namespaceEntry(&snapshot, kTool)
      ->mutable_call_links_sorted_by_name(0)
      ->add_producer_namespace_ids_sorted("60000000-0000-4000-8000-0000000000ff");
  expectRestoreRejected(snapshot, "names unknown producer namespace_id");
}

TEST(CallStateTest, test_restoreRejectsACallLinkWhoseCallQueueIsMissing) {
  // No call, no binding: only the registration holds the call queue.
  DeterministicMultiQueue source;
  buildNamespaces(&source);
  registerLinks(&source);
  MultiQueueSnapshotState snapshot = buildSnapshot(source);
  auto* queues = snapshot.mutable_queues_sorted_by_job_id_and_queue_id();
  for (int i = 0; i < queues->size(); ++i) {
    if (queues->Get(i).queue_key().queue_id() == toolCallQueueId()) {
      queues->DeleteSubrange(i, 1);
      break;
    }
  }
  expectRestoreRejected(snapshot, "is missing from the job's queues");
}

TEST(CallStateTest, test_restoreRejectsACallQueueMessageOfNoServiceRoot) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  // The ready call's two roots are gone; its delivery is an orphan.
  eraseRootEntry(&snapshot, kAgent, callerRoot(2));
  eraseRootEntry(&snapshot, kTool, calleeRootIdOf(callerRoot(2)));
  expectRestoreRejected(snapshot, "is not the call delivery of a SERVICE root");
}

TEST(CallStateTest, test_restoreRejectsACallLinkRegisteredTwiceInOneJob) {
  MultiQueueSnapshotState snapshot = callsSnapshot();
  MultiQueuePromiseCallLinkEntry duplicate =
      namespaceEntry(&snapshot, kTool)->call_links_sorted_by_name(0);
  *namespaceEntry(&snapshot, kBystander)->add_call_links_sorted_by_name() = duplicate;
  expectRestoreRejected(snapshot, "is also registered by namespace_id");
}

TEST(CallStateTest, test_restoreRejectsUnsortedCallLinksAndUnknownRootKinds) {
  {
    MultiQueueSnapshotState snapshot = callsSnapshot();
    MultiQueuePromiseNamespaceEntry* tool = namespaceEntry(&snapshot, kTool);
    MultiQueuePromiseCallLinkEntry first = tool->call_links_sorted_by_name(0);
    *tool->add_call_links_sorted_by_name() = first;
    expectRestoreRejected(snapshot, "duplicate or unsorted call_link");
  }
  {
    MultiQueueSnapshotState snapshot = callsSnapshot();
    rootEntry(&snapshot, kAgent, callerRoot(0))
        ->set_kind(MultiQueuePromiseRootKind::PROMISE_ROOT_KIND_UNSPECIFIED);
    expectRestoreRejected(snapshot, "unknown root kind=0");
  }
  {
    MultiQueueSnapshotState snapshot = callsSnapshot();
    rootEntry(&snapshot, kTool, calleeRootIdOf(callerRoot(0)))->set_lifetime_ref(true);
    expectRestoreRejected(snapshot, "SERVICE root with an activation id");
  }
}

// ---------------------------------------------------------------------------
// Entries for completion, cancellation, aborts, and ticks.

MultiQueueCommand dequeueCommand(const std::string& connectionId, const int64_t now) {
  MultiQueueCommand command;
  command.mutable_dequeue()->set_connection_id(connectionId);
  command.mutable_dequeue()->set_server_time_unix_micros(now);
  return command;
}

MultiQueueCommand failCommand(
    const std::string& connectionId,
    const std::string& rootId,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& error) {
  MultiQueueCommand command;
  MultiQueueFailPromiseCommand* fail = command.mutable_fail_promise();
  fail->set_connection_id(connectionId);
  fail->set_root_id(rootId);
  fail->set_index(0);
  fail->set_epoch(epoch);
  *fail->mutable_error() = error;
  return command;
}

MultiQueueCommand cancelCommand(const std::string& connectionId, const std::string& rootId) {
  MultiQueueCommand command;
  command.mutable_cancel_future()->set_connection_id(connectionId);
  command.mutable_cancel_future()->set_root_id(rootId);
  command.mutable_cancel_future()->set_reason("test");
  return command;
}

MultiQueueCommand abortCommand(
    const std::string& namespaceId,
    const std::string& rootId,
    const MultiQueuePromiseErrorKind kind) {
  MultiQueueCommand command;
  MultiQueueAbortCallCommand* abort = command.mutable_abort_call();
  abort->set_job_id(kJobId);
  abort->set_namespace_id(namespaceId);
  abort->set_root_id(rootId);
  abort->set_kind(kind);
  return command;
}

MultiQueueCommand tickCommand(const int64_t now, const uint32_t budget = 0) {
  MultiQueueCommand command;
  command.mutable_promise_maintenance_tick()->set_server_time_unix_micros(now);
  command.mutable_promise_maintenance_tick()
      ->mutable_limits()
      ->set_maintenance_budget_per_tick(budget);
  return command;
}

MultiQueuePromiseOutcome errorOf(
    const MultiQueuePromiseErrorKind kind,
    const std::string& type = "",
    const std::string& message = "") {
  MultiQueuePromiseOutcome outcome;
  outcome.set_error_kind(kind);
  outcome.set_error_type(type);
  outcome.set_error_message(message);
  return outcome;
}

std::vector<std::string> sorted(std::vector<std::string> ids) {
  std::sort(ids.begin(), ids.end());
  return ids;
}

std::vector<std::string> changedRootIdsOf(const MultiQueueResult& result) {
  return std::vector<std::string>(
      result.changed_promise_root_ids().begin(),
      result.changed_promise_root_ids().end());
}

const MultiQueuePromiseRootEntry* findRootEntry(
    const MultiQueueSnapshotState& snapshot,
    const std::string& rootId) {
  for (const MultiQueuePromiseNamespaceEntry& namespaceEntry :
       snapshot.promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    for (const MultiQueuePromiseRootEntry& entry : namespaceEntry.roots_sorted_by_root_id()) {
      if (entry.root_id() == rootId) {
        return &entry;
      }
    }
  }
  return nullptr;
}

const QueueSnapshotState* findQueue(
    const MultiQueueSnapshotState& snapshot,
    const std::string& queueId) {
  for (const MultiQueueQueueEntry& queueEntry :
       snapshot.queues_sorted_by_job_id_and_queue_id()) {
    if (queueEntry.queue_key().queue_id() == queueId) {
      return &queueEntry.queue_snapshot_state();
    }
  }
  return nullptr;
}

void expectOutcome(
    const PromiseNode& node,
    const PromiseNodeState state,
    const MultiQueuePromiseErrorKind kind) {
  EXPECT_EQ(node.state, state);
  ASSERT_TRUE(node.outcome.has_value());
  EXPECT_EQ(node.outcome->error_kind(), kind);
}

// ---------------------------------------------------------------------------
// Linked completion and typed error kinds (design §5; model §7.4).

TEST(CallStateTest, test_calleeFulfilEntryCompletesTheCallerRootInTheSameEntry) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  applyOk(&stateMachine, createCallCommand("activation-1", 0, kDeadlineUnixMicros));
  const std::string callerRootId = callerRoot(0);
  const std::string calleeRootId = calleeRootIdOf(callerRootId);
  applyOk(&stateMachine, dequeueCommand(kToolService, kNowUnixMicros));

  MultiQueueCommand fulfil;
  MultiQueueFulfillPromiseCommand* fulfill = fulfil.mutable_fulfill_promise();
  fulfill->set_connection_id(kToolService);
  fulfill->set_root_id(calleeRootId);
  fulfill->set_index(0);
  fulfill->set_epoch(1);
  *fulfill->mutable_value() = inlineOutcome("answer");
  const absl::StatusOr<MultiQueueResult> result = applyEntry(&stateMachine, fulfil);
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  EXPECT_TRUE(result->promise().accepted());
  // Both roots changed in this one entry, so the caller's waiters wake.
  EXPECT_EQ(changedRootIdsOf(*result), sorted({callerRootId, calleeRootId}));
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  const MultiQueuePromiseRootEntry* caller = findRootEntry(snapshot, callerRootId);
  ASSERT_NE(caller, nullptr);
  EXPECT_EQ(caller->nodes(0).state(), MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_EQ(caller->nodes(0).outcome().inline_bytes(), "answer");
  // The callee never ran a command in the caller's namespace: the caller root
  // keeps its delivery epoch 0.
  EXPECT_EQ(caller->nodes(0).delivery_epoch(), 0u);

  // A replayed fulfil changes nothing in either namespace.
  const std::string before = stateMachineSnapshotBytes(stateMachine);
  const absl::StatusOr<MultiQueueResult> replay = applyEntry(&stateMachine, fulfil);
  ASSERT_TRUE(replay.ok()) << replay.status();
  EXPECT_TRUE(replay->promise().replayed());
  EXPECT_EQ(replay->changed_promise_root_ids_size(), 0);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

TEST(CallStateTest, test_calleeFailKeepsKindTypeAndMessageThroughLinkedCompletionAndTheAwait) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  // Each callee fail and the outcome the caller and its await must see.
  struct Case {
    MultiQueuePromiseOutcome fail;
    MultiQueuePromiseOutcome expected;
  };
  const std::vector<Case> cases = {
      // An uncaught exception.
      {errorOf(MultiQueuePromiseErrorKind::APPLICATION, "ValueError", "bad input"),
       errorOf(MultiQueuePromiseErrorKind::APPLICATION, "ValueError", "bad input")},
      // A fail that names no kind is APPLICATION.
      {errorOf(MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED,
               "KeyError", "missing"),
       errorOf(MultiQueuePromiseErrorKind::APPLICATION, "KeyError", "missing")},
      // A re-raised PromiseFailedError keeps kind, type, and message.
      {errorOf(MultiQueuePromiseErrorKind::DEADLOCK, "CallDeadlockError", "cycle"),
       errorOf(MultiQueuePromiseErrorKind::DEADLOCK, "CallDeadlockError", "cycle")},
  };
  for (uint32_t ordinal = 0; ordinal < cases.size(); ++ordinal) {
    const absl::StatusOr<PromiseResultData> call =
        agentCalls(&multiQueue, "activation-1", ordinal);
    ASSERT_TRUE(call.ok()) << call.status();
    const absl::StatusOr<DeterministicQueue::Message> delivery =
        multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
    ASSERT_TRUE(delivery.ok()) << delivery.status();
    const std::string calleeRootId = calleeRootIdOf(call->rootId);
    const absl::StatusOr<PromiseResultData> failed = multiQueue.failPromise(
        kToolService, calleeRootId, 0, 1, cases[ordinal].fail, {});
    ASSERT_TRUE(failed.ok()) << failed.status();
    EXPECT_TRUE(failed->accepted);
    for (const auto& [key, rootId] :
         {std::pair{kTool, calleeRootId}, std::pair{kAgent, call->rootId}}) {
      const PromiseNode& node = rootOf(multiQueue, key, rootId).node;
      EXPECT_EQ(node.state, PromiseNodeState::kFulfilledError) << ordinal;
      ASSERT_TRUE(node.outcome.has_value());
      EXPECT_EQ(node.outcome->SerializeAsString(),
                cases[ordinal].expected.SerializeAsString())
          << ordinal;
    }
    const absl::StatusOr<PromiseResultData> awaited =
        multiQueue.readFuture(kAgentTask, call->rootId);
    ASSERT_TRUE(awaited.ok()) << awaited.status();
    EXPECT_TRUE(awaited->ready);
    EXPECT_EQ(awaited->nodeState, PromiseNodeState::kFulfilledError);
    ASSERT_TRUE(awaited->outcome.has_value());
    EXPECT_EQ(awaited->outcome->error_kind(), cases[ordinal].expected.error_kind());
    EXPECT_EQ(awaited->outcome->error_type(), cases[ordinal].expected.error_type());
    EXPECT_EQ(
        awaited->outcome->error_message(), cases[ordinal].expected.error_message());
    EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 0u);
  }

  // An unknown kind is refused and changes nothing.
  const absl::StatusOr<PromiseResultData> call =
      agentCalls(&multiQueue, "activation-1", static_cast<uint32_t>(cases.size()));
  ASSERT_TRUE(call.ok()) << call.status();
  ASSERT_TRUE(multiQueue.dequeue(kToolService, kNowUnixMicros, 0).ok());
  const std::string before = snapshotBytes(multiQueue);
  MultiQueuePromiseOutcome unknown;
  unknown.set_error_kind(static_cast<MultiQueuePromiseErrorKind>(99));
  EXPECT_EQ(
      multiQueue.failPromise(kToolService, calleeRootIdOf(call->rootId), 0, 1, unknown, {})
          .status()
          .code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

// ---------------------------------------------------------------------------
// The cancel cascade (design §8).

TEST(CallStateTest, test_cancelOfACallerRootReachesItsCalleeRootAndEveryRootTheCalleeActivationMade) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "agent-activation", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string toolServiceRoot = calleeRootIdOf(call->rootId);
  const absl::StatusOr<DeterministicQueue::Message> toolDelivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(toolDelivery.ok()) << toolDelivery.status();
  const std::string toolActivation = toolDelivery->messageId;

  // The callee activation makes a Promise with a task and a nested call; the
  // nested callee activation makes a Promise of its own.
  const absl::StatusOr<PromiseResultData> toolPromise = multiQueue.createPromise(
      kToolTask, toolActivation, 0, "tool-task", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(toolPromise.ok()) << toolPromise.status();
  const absl::StatusOr<PromiseResultData> nested = multiQueue.createCall(
      kToolCall, toolActivation, 1, "nested", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(nested.ok()) << nested.status();
  const std::string searchServiceRoot =
      PromiseArena::serviceRootIdFor(kSearch, nested->rootId);
  const absl::StatusOr<DeterministicQueue::Message> searchDelivery =
      multiQueue.dequeue(kSearchService, kNowUnixMicros, 0);
  ASSERT_TRUE(searchDelivery.ok()) << searchDelivery.status();
  const absl::StatusOr<PromiseResultData> searchPromise = multiQueue.createPromise(
      kSearchService, searchDelivery->messageId, 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(searchPromise.ok()) << searchPromise.status();

  // Roots outside the chain below the call: the caller activation's own
  // Promise, and another activation's Promise in the callee namespace.
  const absl::StatusOr<PromiseResultData> agentOwn = multiQueue.createPromise(
      kAgentTask, "agent-activation", 1, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(agentOwn.ok()) << agentOwn.status();
  const absl::StatusOr<PromiseResultData> toolOwn = multiQueue.createPromise(
      kToolTask, "tool-own", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(toolOwn.ok()) << toolOwn.status();
  multiQueue.takeChangedPromiseRootIds();

  const absl::StatusOr<PromiseResultData> cancelled =
      multiQueue.cancelFuture(kAgentTask, call->rootId, "caller gave up");
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  EXPECT_TRUE(cancelled->cancelled);

  const std::vector<std::pair<PromiseNamespaceKey, std::string>> chain = {
      {kAgent, call->rootId},
      {kTool, toolServiceRoot},
      {kTool, toolPromise->rootId},
      {kTool, nested->rootId},
      {kSearch, searchServiceRoot},
      {kSearch, searchPromise->rootId},
  };
  std::vector<std::string> chainIds;
  for (const auto& [key, rootId] : chain) {
    const PromiseRoot& root = rootOf(multiQueue, key, rootId);
    EXPECT_TRUE(root.cancelled) << rootId;
    expectOutcome(
        root.node, PromiseNodeState::kCancelled, MultiQueuePromiseErrorKind::CANCELLED);
    chainIds.push_back(rootId);
  }
  for (const auto& [key, rootId] :
       {std::pair{kAgent, agentOwn->rootId}, std::pair{kTool, toolOwn->rootId}}) {
    const PromiseRoot& root = rootOf(multiQueue, key, rootId);
    EXPECT_FALSE(root.cancelled) << rootId;
    EXPECT_EQ(root.node.state, PromiseNodeState::kPending) << rootId;
  }
  // Agent's call and the tool's nested call are settled.
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 0u);
  EXPECT_EQ(multiQueue.findPromiseArena(kTool)->outstandingCallCount(), 0u);
  // Every cancelled root changed in this one call.
  EXPECT_EQ(multiQueue.takeChangedPromiseRootIds(), sorted(chainIds));

  // Queued deliveries stay; a repeat cancel changes nothing; the cancelled
  // activations' later creates are obsolete.
  EXPECT_TRUE(multiQueue.findPromiseArena(kTool) != nullptr);
  const std::string before = snapshotBytes(multiQueue);
  ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, call->rootId, "again").ok());
  EXPECT_EQ(snapshotBytes(multiQueue), before);
  const absl::StatusOr<PromiseResultData> late = multiQueue.createPromise(
      kToolTask, toolActivation, 2, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(late.ok()) << late.status();
  EXPECT_TRUE(late->obsolete);
  const absl::StatusOr<PromiseResultData> lateNested = multiQueue.createCall(
      kToolCall, toolActivation, 3, "late", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(lateNested.ok()) << lateNested.status();
  EXPECT_TRUE(lateNested->obsolete);
}

TEST(CallStateTest, test_calleeCancellingItsServiceRootCompletesTheCallerCancelled) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);
  ASSERT_TRUE(multiQueue.cancelFuture(kToolTask, calleeRootId, "callee gave up").ok());
  expectOutcome(
      rootOf(multiQueue, kTool, calleeRootId).node,
      PromiseNodeState::kCancelled,
      MultiQueuePromiseErrorKind::CANCELLED);
  // The caller root answers what an await of the callee root answers; the
  // callee does not set the caller's cancelled flag.
  const PromiseRoot& caller = rootOf(multiQueue, kAgent, call->rootId);
  expectOutcome(
      caller.node, PromiseNodeState::kCancelled, MultiQueuePromiseErrorKind::CANCELLED);
  EXPECT_FALSE(caller.cancelled);
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 0u);
  const absl::StatusOr<PromiseResultData> awaited =
      multiQueue.readFuture(kAgentTask, call->rootId);
  ASSERT_TRUE(awaited.ok()) << awaited.status();
  EXPECT_TRUE(awaited->ready);
  EXPECT_EQ(awaited->nodeState, PromiseNodeState::kCancelled);
  EXPECT_EQ(awaited->outcome->error_kind(), MultiQueuePromiseErrorKind::CANCELLED);
}

// ---------------------------------------------------------------------------
// AbortCall (design §5; model §7.5).

TEST(CallStateTest, test_abortCallEntryFailsAReadyCalleeRootAndItsCallerDeadlock) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  applyOk(&stateMachine, createCallCommand("activation-1", 0, kDeadlineUnixMicros));
  const std::string callerRootId = callerRoot(0);
  const std::string calleeRootId = calleeRootIdOf(callerRootId);

  const absl::StatusOr<MultiQueueResult> result = applyEntry(
      &stateMachine,
      abortCommand(kTool.namespaceId, calleeRootId, MultiQueuePromiseErrorKind::DEADLOCK));
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  EXPECT_TRUE(result->promise().accepted());
  EXPECT_EQ(result->promise().root_id(), calleeRootId);
  EXPECT_EQ(changedRootIdsOf(*result), sorted({callerRootId, calleeRootId}));
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  for (const std::string& rootId : {callerRootId, calleeRootId}) {
    const MultiQueuePromiseRootEntry* entry = findRootEntry(snapshot, rootId);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->nodes(0).state(), MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
    EXPECT_EQ(entry->nodes(0).outcome().error_kind(), MultiQueuePromiseErrorKind::DEADLOCK);
  }
  // The call delivery stays ready; a consumer acks it after resolve.
  const QueueSnapshotState* callQueue = findQueue(snapshot, toolCallQueueId());
  ASSERT_NE(callQueue, nullptr);
  EXPECT_EQ(callQueue->ready_order_message_ids_size(), 1);

  // A second, stale proposal changes nothing.
  const std::string before = stateMachineSnapshotBytes(stateMachine);
  const absl::StatusOr<MultiQueueResult> stale = applyEntry(
      &stateMachine,
      abortCommand(kTool.namespaceId, calleeRootId, MultiQueuePromiseErrorKind::DEADLOCK));
  ASSERT_TRUE(stale.ok()) << stale.status();
  ASSERT_EQ(stale->code(), MultiQueueResult::OK) << stale->message();
  EXPECT_FALSE(stale->promise().accepted());
  EXPECT_EQ(stale->changed_promise_root_ids_size(), 0);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);
}

TEST(CallStateTest, test_abortCallChangesNothingForAPendingTerminalCancelledOrTombstonedRoot) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  std::vector<std::string> callers;
  for (uint32_t ordinal = 0; ordinal < 5; ++ordinal) {
    const absl::StatusOr<PromiseResultData> call =
        agentCalls(&multiQueue, "activation-1", ordinal);
    ASSERT_TRUE(call.ok()) << call.status();
    callers.push_back(call->rootId);
  }
  // Call deliveries leave the queue in call order unless nacked.
  const auto deliver = [&](const char* connectionId, const uint32_t ordinal) {
    const absl::StatusOr<DeterministicQueue::Message> delivery =
        multiQueue.dequeue(connectionId, kNowUnixMicros, 0);
    EXPECT_TRUE(delivery.ok()) << delivery.status();
    EXPECT_EQ(
        delivery.value_or(DeterministicQueue::Message{}).messageId,
        PromiseArena::callDeliveryMessageId(calleeRootIdOf(callers[ordinal])));
    return delivery.value_or(DeterministicQueue::Message{});
  };
  // 0: dequeued and in flight.
  deliver(kToolService, 0);
  // 1: delivered, fulfilled, acked, its caller retired, and the pair
  // reclaimed: tombstoned.
  const DeterministicQueue::Message done = deliver(kToolService2, 1);
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(kToolService2, calleeRootIdOf(callers[1]), 0,
                                  done.attemptCount, inlineOutcome("done"), {})
                  .ok());
  ASSERT_TRUE(multiQueue.ack(kToolService2, done.messageId).ok());
  ASSERT_TRUE(multiQueue.retireFuture(kAgentTask, callers[1]).ok());
  const absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, kNowUnixMicros);
  ASSERT_TRUE(tick.ok()) << tick.status();
  ASSERT_EQ(tick->reclaimedRootCount, 2u);
  // 2: cancelled by its caller; its delivery is taken and acked.
  ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, callers[2], "test").ok());
  const DeterministicQueue::Message cancelledDelivery = deliver(kToolService2, 2);
  ASSERT_TRUE(multiQueue.ack(kToolService2, cancelledDelivery.messageId).ok());
  // 3: dequeued, then nacked back to ready: ready again, so abortable.
  const DeterministicQueue::Message requeued = deliver(kToolService2, 3);
  ASSERT_TRUE(multiQueue.nack(kToolService2, requeued.messageId).ok());
  // Outstanding: 0 and 3 (in flight, requeued) and 4 (ready); 1 is
  // reclaimed and 2 cancelled.
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 3u);
  // 4: terminal, by an earlier abort, which settles its caller.
  const absl::StatusOr<PromiseResultData> first = multiQueue.abortCall(
      kJobId, kTool.namespaceId, calleeRootIdOf(callers[4]),
      MultiQueuePromiseErrorKind::DEADLOCK);
  ASSERT_TRUE(first.ok()) << first.status();
  ASSERT_TRUE(first->accepted);
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 2u);

  const std::string before = snapshotBytes(multiQueue);
  for (const uint32_t ordinal : {0u, 1u, 2u, 4u}) {
    const absl::StatusOr<PromiseResultData> aborted = multiQueue.abortCall(
        kJobId, kTool.namespaceId, calleeRootIdOf(callers[ordinal]),
        MultiQueuePromiseErrorKind::DEADLOCK);
    ASSERT_TRUE(aborted.ok()) << ordinal << ": " << aborted.status();
    EXPECT_FALSE(aborted->accepted) << ordinal;
  }
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 2u);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
  // 3, nacked back to ready, is not being handled: the abort is accepted
  // whatever its delivery epoch.
  const absl::StatusOr<PromiseResultData> requeuedAbort = multiQueue.abortCall(
      kJobId, kTool.namespaceId, calleeRootIdOf(callers[3]),
      MultiQueuePromiseErrorKind::DEADLOCK);
  ASSERT_TRUE(requeuedAbort.ok()) << requeuedAbort.status();
  EXPECT_TRUE(requeuedAbort->accepted);
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 1u);
  // A CALL root and a CREATE root are no SERVICE roots.
  const absl::StatusOr<PromiseResultData> ownRoot = multiQueue.createPromise(
      kToolTask, "tool-own", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(ownRoot.ok()) << ownRoot.status();
  const std::string withOwnRoot = snapshotBytes(multiQueue);
  for (const auto& [key, rootId] :
       {std::pair{kAgent, callers[0]}, std::pair{kTool, ownRoot->rootId}}) {
    const absl::StatusOr<PromiseResultData> aborted = multiQueue.abortCall(
        kJobId, key.namespaceId, rootId, MultiQueuePromiseErrorKind::DEADLOCK);
    ASSERT_TRUE(aborted.ok()) << aborted.status();
    EXPECT_FALSE(aborted->accepted);
  }
  EXPECT_EQ(snapshotBytes(multiQueue), withOwnRoot);
  EXPECT_NE(before, withOwnRoot);
}

TEST(CallStateTest, test_abortCallRefusesMalformedCommandsAndUnknownNames) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const std::string calleeRootId = calleeRootIdOf(call->rootId);
  const std::string before = snapshotBytes(multiQueue);
  const auto codeOf = [&](const std::string& namespaceId,
                          const std::string& rootId,
                          const MultiQueuePromiseErrorKind kind) {
    return multiQueue.abortCall(kJobId, namespaceId, rootId, kind).status().code();
  };
  EXPECT_EQ(
      codeOf(kTool.namespaceId, calleeRootId,
             MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      codeOf(kTool.namespaceId, calleeRootId, static_cast<MultiQueuePromiseErrorKind>(42)),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      codeOf("60000000-0000-4000-8000-0000000000B1", calleeRootId,
             MultiQueuePromiseErrorKind::DEADLOCK),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      codeOf(kTool.namespaceId, "not-a-uuid", MultiQueuePromiseErrorKind::DEADLOCK),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      codeOf("60000000-0000-4000-8000-0000000000ff", calleeRootId,
             MultiQueuePromiseErrorKind::DEADLOCK),
      absl::StatusCode::kNotFound);
  // The callee root id in the caller's namespace was never created there.
  EXPECT_EQ(
      codeOf(kAgent.namespaceId, calleeRootId, MultiQueuePromiseErrorKind::DEADLOCK),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(snapshotBytes(multiQueue), before);
}

// ---------------------------------------------------------------------------
// The expired-ready sweep (design §6, §8).

TEST(CallStateTest, test_tickDropsACallDeliveryNoConsumerDequeuedAndFailsBothRootsDropped) {
  DeterministicMultiQueueStateMachine stateMachine;
  // No consumer of the call queue exists, so nothing ever dequeues the call.
  applyCallSetup(&stateMachine, false);
  const int64_t deadline = kNowUnixMicros + 10;
  applyOk(&stateMachine, createCallCommand("activation-1", 0, deadline));
  const std::string callerRootId = callerRoot(0);
  const std::string calleeRootId = calleeRootIdOf(callerRootId);

  // Before the deadline the tick sweeps nothing.
  const absl::StatusOr<MultiQueueResult> early =
      applyEntry(&stateMachine, tickCommand(deadline - 1));
  ASSERT_TRUE(early.ok()) << early.status();
  ASSERT_EQ(early->code(), MultiQueueResult::OK) << early->message();
  EXPECT_EQ(early->changed_promise_root_ids_size(), 0);
  const MultiQueueSnapshotState beforeTick = stateMachineSnapshot(stateMachine);

  // At the deadline the tick drops the delivery and both roots fail DROPPED
  // in that one entry.
  const absl::StatusOr<MultiQueueResult> result =
      applyEntry(&stateMachine, tickCommand(deadline));
  ASSERT_TRUE(result.ok()) << result.status();
  ASSERT_EQ(result->code(), MultiQueueResult::OK) << result->message();
  EXPECT_EQ(result->promise().reclaimed_root_count(), 0u);
  EXPECT_EQ(changedRootIdsOf(*result), sorted({callerRootId, calleeRootId}));
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  for (const std::string& rootId : {callerRootId, calleeRootId}) {
    const MultiQueuePromiseRootEntry* entry = findRootEntry(snapshot, rootId);
    ASSERT_NE(entry, nullptr);
    EXPECT_EQ(entry->nodes(0).state(), MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
    EXPECT_EQ(entry->nodes(0).outcome().error_kind(), MultiQueuePromiseErrorKind::DROPPED);
  }
  const QueueSnapshotState* callQueue = findQueue(snapshot, toolCallQueueId());
  ASSERT_NE(callQueue, nullptr);
  EXPECT_EQ(callQueue->messages_sorted_by_id_size(), 0);
  EXPECT_EQ(callQueue->expired_drop_count(), 1u);

  // A second replica and one restored from the snapshot before the tick
  // apply the same tick and reach the same bytes: the ready-deadline index
  // is rebuilt on restore.
  DeterministicMultiQueueStateMachine second;
  applyCallSetup(&second, false);
  applyOk(&second, createCallCommand("activation-1", 0, deadline));
  applyOk(&second, tickCommand(deadline - 1));
  applyOk(&second, tickCommand(deadline));
  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(beforeTick).ok());
  applyOk(&restored, tickCommand(deadline));
  const std::string bytes = stateMachineSnapshotBytes(stateMachine);
  EXPECT_EQ(stateMachineSnapshotBytes(second), bytes);
  EXPECT_EQ(stateMachineSnapshotBytes(restored), bytes);
}

TEST(CallStateTest, test_tickSweepsAnExpiredReadyTaskDeliveryButNotAPendingOne) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const int64_t deadline = kNowUnixMicros + 10;
  const absl::StatusOr<PromiseResultData> pending = multiQueue.createPromise(
      kAgentTask, "a", 0, "pending-task", deadline, kNowUnixMicros, {});
  ASSERT_TRUE(pending.ok()) << pending.status();
  ASSERT_TRUE(multiQueue.dequeue(kAgentTask, kNowUnixMicros, 0).ok());
  const absl::StatusOr<PromiseResultData> ready = multiQueue.createPromise(
      kAgentTask, "a", 1, "ready-task", deadline, kNowUnixMicros, {});
  ASSERT_TRUE(ready.ok()) << ready.status();
  multiQueue.takeChangedPromiseRootIds();

  const absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, deadline);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(multiQueue.takeChangedPromiseRootIds(), (std::vector<std::string>{ready->rootId}));
  expectOutcome(
      rootOf(multiQueue, kAgent, ready->rootId).node,
      PromiseNodeState::kFulfilledError,
      MultiQueuePromiseErrorKind::DROPPED);
  EXPECT_EQ(
      rootOf(multiQueue, kAgent, pending->rootId).node.state,
      PromiseNodeState::kPending);
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> stats =
      multiQueue.getQueueStats(kJobId, PromiseArena::taskQueueIdFromKey(kAgent));
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->expiredDropCount, 1u);
  EXPECT_EQ(stats->readyCount, 0u);
  EXPECT_EQ(stats->pendingCount, 1u);
}

TEST(CallStateTest, test_tickSpendsItsBudgetOnExpiryThenTheSweepThenTheCursorScan) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const int64_t deadline = kNowUnixMicros + 10;
  // Two task-less roots past their deadline.
  for (uint32_t ordinal = 0; ordinal < 2; ++ordinal) {
    ASSERT_TRUE(multiQueue
                    .createPromise(kAgentTask, "expiring", ordinal, "", deadline,
                                   kNowUnixMicros, {})
                    .ok());
  }
  // One expired ready task delivery in the agent namespace, and two expired
  // ready call deliveries in the tool's call queue.
  const absl::StatusOr<PromiseResultData> task = multiQueue.createPromise(
      kAgentTask, "tasked", 0, "t", deadline, kNowUnixMicros, {});
  ASSERT_TRUE(task.ok()) << task.status();
  std::vector<std::string> callers;
  for (uint32_t ordinal = 0; ordinal < 2; ++ordinal) {
    const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
        kAgentCall, "calling", ordinal, "r", deadline, kNowUnixMicros, {});
    ASSERT_TRUE(call.ok()) << call.status();
    callers.push_back(call->rootId);
  }
  // One retired settled root, which only the cursor scan reclaims.
  const absl::StatusOr<PromiseResultData> retired = multiQueue.createPromise(
      kAgentTask, "retired", 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(retired.ok()) << retired.status();
  ASSERT_TRUE(multiQueue.cancelFuture(kAgentTask, retired->rootId, "t").ok());
  ASSERT_TRUE(multiQueue.retireFuture(kAgentTask, retired->rootId).ok());

  // Budget 3: both expired roots, then the agent's task delivery (the agent
  // namespace sorts first); no call delivery and no cursor scan.
  absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({.maintenanceBudgetPerTick = 3}, deadline);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick->reclaimedRootCount, 2u);
  expectOutcome(
      rootOf(multiQueue, kAgent, task->rootId).node,
      PromiseNodeState::kFulfilledError,
      MultiQueuePromiseErrorKind::DROPPED);
  for (const std::string& caller : callers) {
    EXPECT_EQ(rootOf(multiQueue, kAgent, caller).node.state, PromiseNodeState::kPending);
  }
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 2u);
  EXPECT_TRUE(multiQueue.findPromiseArena(kAgent)->rootsById().contains(
      *PackedUuid::parse(retired->rootId)));

  // Budget 3 again: the two call deliveries, then the retired root.
  tick = multiQueue.promiseMaintenanceTick({.maintenanceBudgetPerTick = 3}, deadline);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick->reclaimedRootCount, 1u);
  for (const std::string& caller : callers) {
    expectOutcome(
        rootOf(multiQueue, kAgent, caller).node,
        PromiseNodeState::kFulfilledError,
        MultiQueuePromiseErrorKind::DROPPED);
  }
  EXPECT_FALSE(multiQueue.findPromiseArena(kAgent)->rootsById().contains(
      *PackedUuid::parse(retired->rootId)));
  EXPECT_EQ(toolCallQueueStats(multiQueue).expiredDropCount, 2u);
  // The swept calls are settled.
  EXPECT_EQ(multiQueue.findPromiseArena(kAgent)->outstandingCallCount(), 0u);
}

// ---------------------------------------------------------------------------
// Determinism across replicas and restore for every new path.

TEST(CallStateTest, test_replicasAndARestoredReplicaReachTheSameBytesThroughCompletionCancelAbortAndSweep) {
  const int64_t soon = kNowUnixMicros + 10;
  std::vector<MultiQueueCommand> firstHalf = {
      createCallCommand("activation-1", 0, kDeadlineUnixMicros),
      createCallCommand("activation-1", 1, soon),
      createCallCommand("activation-1", 2, kDeadlineUnixMicros),
      createCallCommand("activation-1", 3, kDeadlineUnixMicros),
      dequeueCommand(kToolService, kNowUnixMicros),
  };
  std::vector<MultiQueueCommand> secondHalf = {
      failCommand(
          kToolService, calleeRootIdOf(callerRoot(0)), 1,
          errorOf(MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED,
                  "ValueError", "bad")),
      cancelCommand(kAgentCall, callerRoot(2)),
      abortCommand(
          kTool.namespaceId, calleeRootIdOf(callerRoot(3)),
          MultiQueuePromiseErrorKind::DEADLOCK),
      tickCommand(soon),
  };
  DeterministicMultiQueueStateMachine first;
  DeterministicMultiQueueStateMachine second;
  for (DeterministicMultiQueueStateMachine* replica : {&first, &second}) {
    applyCallSetup(replica);
    for (const MultiQueueCommand& command : firstHalf) {
      applyOk(replica, command);
    }
  }
  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(stateMachineSnapshot(first)).ok());
  for (DeterministicMultiQueueStateMachine* replica : {&first, &second, &restored}) {
    for (const MultiQueueCommand& command : secondHalf) {
      applyOk(replica, command);
    }
  }
  const std::string bytes = stateMachineSnapshotBytes(first);
  EXPECT_EQ(stateMachineSnapshotBytes(second), bytes);
  EXPECT_EQ(stateMachineSnapshotBytes(restored), bytes);

  // Each path left its mark: APPLICATION, CANCELLED, DEADLOCK, DROPPED.
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(first);
  const std::vector<MultiQueuePromiseErrorKind> expected = {
      MultiQueuePromiseErrorKind::APPLICATION,
      MultiQueuePromiseErrorKind::DROPPED,
      MultiQueuePromiseErrorKind::CANCELLED,
      MultiQueuePromiseErrorKind::DEADLOCK,
  };
  for (uint32_t ordinal = 0; ordinal < expected.size(); ++ordinal) {
    for (const std::string& rootId : {callerRoot(ordinal), calleeRootIdOf(callerRoot(ordinal))}) {
      const MultiQueuePromiseRootEntry* entry = findRootEntry(snapshot, rootId);
      ASSERT_NE(entry, nullptr) << ordinal;
      EXPECT_EQ(entry->nodes(0).outcome().error_kind(), expected[ordinal]) << ordinal;
    }
  }
}

// ---------------------------------------------------------------------------
// Restore of typed error kinds (design §10).

TEST(CallStateTest, test_restoreRejectsAFailureWithoutAKindAndKeepsTypeAndMessageWithAnyKind) {
  DeterministicMultiQueue source;
  buildCallGraph(&source);
  const absl::StatusOr<PromiseResultData> failedCall = agentCalls(&source, "activation-1", 0);
  ASSERT_TRUE(failedCall.ok()) << failedCall.status();
  ASSERT_TRUE(source.dequeue(kToolService, kNowUnixMicros, 0).ok());
  ASSERT_TRUE(source
                  .failPromise(kToolService, calleeRootIdOf(callerRoot(0)), 0, 1,
                               errorOf(MultiQueuePromiseErrorKind::DEADLOCK,
                                       "CallDeadlockError", "cycle"),
                               {})
                  .ok());
  ASSERT_TRUE(agentCalls(&source, "activation-1", 1).ok());
  ASSERT_TRUE(source.cancelFuture(kAgentTask, callerRoot(1), "test").ok());
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);

  // Type name and message with DEADLOCK restore (model §7.4).
  {
    DeterministicMultiQueue target;
    const absl::Status status = restoreInto(&target, snapshot);
    ASSERT_TRUE(status.ok()) << status;
    EXPECT_EQ(snapshotBytes(target), snapshotBytes(source));
  }
  {
    MultiQueueSnapshotState broken = snapshot;
    rootEntry(&broken, kTool, calleeRootIdOf(callerRoot(0)))
        ->mutable_nodes(0)
        ->mutable_outcome()
        ->set_error_kind(MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED);
    expectRestoreRejected(broken, "FULFILLED_ERROR with an error outcome of no kind");
  }
  {
    MultiQueueSnapshotState broken = snapshot;
    rootEntry(&broken, kAgent, callerRoot(1))->mutable_nodes(0)->clear_outcome();
    expectRestoreRejected(broken, "CANCELLED with an error outcome of no kind");
  }
  {
    MultiQueueSnapshotState broken = snapshot;
    rootEntry(&broken, kAgent, callerRoot(0))
        ->mutable_nodes(0)
        ->mutable_outcome()
        ->set_error_kind(static_cast<MultiQueuePromiseErrorKind>(17));
    expectRestoreRejected(broken, "unknown error_kind=17");
  }
}

// ---------------------------------------------------------------------------
// Replicated consumer max_concurrency (design §6; multi-queue design §6.4).

TEST(CallStateTest, test_consumerMaxConcurrencyIsReplicatedComparedOnRepeatAndRestored) {
  constexpr char kWideService[] = "50000000-0000-4000-8000-0000000000b9";
  constexpr char kAgentExtra[] = "50000000-0000-4000-8000-0000000000a9";
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  MultiQueueCommand consumer = createConnectionCommand(
      kWideService, kToolNode, toolCallQueueId(), MultiQueueConnectionType::CONSUMER);
  consumer.mutable_create_connection()->set_max_concurrency(128);
  applyOk(&stateMachine, consumer);
  const std::string before = stateMachineSnapshotBytes(stateMachine);
  applyOk(&stateMachine, consumer);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);

  const auto codeOf = [](DeterministicMultiQueueStateMachine* replica,
                         const MultiQueueCommand& command) {
    const absl::StatusOr<MultiQueueResult> result = applyEntry(replica, command);
    EXPECT_TRUE(result.ok()) << result.status();
    return result.ok() ? result->code() : MultiQueueResult::INTERNAL;
  };
  MultiQueueCommand narrower = consumer;
  narrower.mutable_create_connection()->set_max_concurrency(64);
  EXPECT_EQ(codeOf(&stateMachine, narrower), MultiQueueResult::FAILED_PRECONDITION);
  MultiQueueCommand negative = createConnectionCommand(
      "50000000-0000-4000-8000-0000000000b8", kToolNode, toolCallQueueId(),
      MultiQueueConnectionType::CONSUMER);
  negative.mutable_create_connection()->set_max_concurrency(-1);
  EXPECT_EQ(codeOf(&stateMachine, negative), MultiQueueResult::INVALID_ARGUMENT);
  MultiQueueCommand producer = createConnectionCommand(
      kAgentExtra, kAgentNode, toolCallQueueId(), MultiQueueConnectionType::PRODUCER);
  producer.mutable_create_connection()->set_max_concurrency(3);
  EXPECT_EQ(codeOf(&stateMachine, producer), MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);

  // The snapshot carries it, and a restored replica compares it the same way.
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  int32_t stored = -1;
  for (const MultiQueueConnectionBinding& binding :
       snapshot.connections_sorted_by_connection_id()) {
    if (binding.connection_id() == kWideService) {
      stored = binding.max_concurrency();
    }
  }
  EXPECT_EQ(stored, 128);
  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(snapshot).ok());
  EXPECT_EQ(stateMachineSnapshotBytes(restored), before);
  applyOk(&restored, consumer);
  EXPECT_EQ(codeOf(&restored, narrower), MultiQueueResult::FAILED_PRECONDITION);

  // Restore refuses a value createConnection could not have stored.
  for (const auto& [connectionId, value] :
       {std::pair<std::string, int32_t>{kWideService, -5},
        std::pair<std::string, int32_t>{kAgentCall, 2}}) {
    MultiQueueSnapshotState broken = snapshot;
    for (MultiQueueConnectionBinding& binding :
         *broken.mutable_connections_sorted_by_connection_id()) {
      if (binding.connection_id() == connectionId) {
        binding.set_max_concurrency(value);
      }
    }
    DeterministicMultiQueueStateMachine target;
    const absl::Status status = target.restoreSnapshot(broken);
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
    EXPECT_THAT(status.message(), HasSubstr("max_concurrency"));
  }
}

// ---------------------------------------------------------------------------
// Review round 1: fulfil values, reclaimed callee activations,
// and the activation index across restore, reclaim, and self calls.

TEST(CallStateTest, test_fulfilValueCarryingErrorFieldsIsRefusedAndChangesNothing) {
  DeterministicMultiQueueStateMachine stateMachine;
  applyCallSetup(&stateMachine);
  applyOk(&stateMachine, createCallCommand("activation-1", 0, kDeadlineUnixMicros));
  applyOk(&stateMachine, dequeueCommand(kToolService, kNowUnixMicros));
  const std::string callerRootId = callerRoot(0);
  const std::string calleeRootId = calleeRootIdOf(callerRootId);
  const auto fulfilCommand = [&](const MultiQueuePromiseOutcome& value) {
    MultiQueueCommand command;
    MultiQueueFulfillPromiseCommand* fulfil = command.mutable_fulfill_promise();
    fulfil->set_connection_id(kToolService);
    fulfil->set_root_id(calleeRootId);
    fulfil->set_index(0);
    fulfil->set_epoch(1);
    *fulfil->mutable_value() = value;
    return command;
  };
  const std::string before = stateMachineSnapshotBytes(stateMachine);
  MultiQueuePromiseOutcome withKind = inlineOutcome("v");
  withKind.set_error_kind(MultiQueuePromiseErrorKind::DEADLOCK);
  MultiQueuePromiseOutcome withType = inlineOutcome("v");
  withType.set_error_type("ValueError");
  MultiQueuePromiseOutcome withMessage = inlineOutcome("v");
  withMessage.set_error_message("bad");
  for (const MultiQueuePromiseOutcome& value : {withKind, withType, withMessage}) {
    const absl::StatusOr<MultiQueueResult> result =
        applyEntry(&stateMachine, fulfilCommand(value));
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_EQ(result->code(), MultiQueueResult::INVALID_ARGUMENT) << result->message();
    EXPECT_EQ(result->changed_promise_root_ids_size(), 0);
  }
  EXPECT_EQ(stateMachineSnapshotBytes(stateMachine), before);

  // The snapshot after the refusals restores with both roots still pending,
  // and the restored replica accepts a plain value.
  const MultiQueueSnapshotState snapshot = stateMachineSnapshot(stateMachine);
  for (const std::string& rootId : {callerRootId, calleeRootId}) {
    EXPECT_EQ(
        findRootEntry(snapshot, rootId)->nodes(0).state(),
        MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  }
  DeterministicMultiQueueStateMachine restored;
  ASSERT_TRUE(restored.restoreSnapshot(snapshot).ok());
  EXPECT_EQ(stateMachineSnapshotBytes(restored), before);
  const absl::StatusOr<MultiQueueResult> plain =
      applyEntry(&restored, fulfilCommand(inlineOutcome("v")));
  ASSERT_TRUE(plain.ok()) << plain.status();
  ASSERT_EQ(plain->code(), MultiQueueResult::OK) << plain->message();
  EXPECT_TRUE(plain->promise().accepted());
}

TEST(CallStateTest, test_createFromAReclaimedCalleeActivationStaysObsoleteAlsoAfterRestore) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const int64_t deadline = kNowUnixMicros + 10;
  const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
      kAgentCall, "activation-1", 0, "r", deadline, kNowUnixMicros, {});
  ASSERT_TRUE(call.ok()) << call.status();
  // A handler takes the call; the delivery is dropped past its deadline when
  // its ack window expires, and both roots fail DROPPED.
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const std::string calleeActivation = delivery->messageId;
  const absl::StatusOr<uint64_t> nacked = folly::coro::blockingWait(
      multiQueue.co_nackExpired(kNowUnixMicros + kPendingAckMaxDurationMillis * 1000 + 1));
  ASSERT_TRUE(nacked.ok()) << nacked.status();
  expectOutcome(
      rootOf(multiQueue, kAgent, call->rootId).node,
      PromiseNodeState::kFulfilledError,
      MultiQueuePromiseErrorKind::DROPPED);
  ASSERT_TRUE(multiQueue.retireFuture(kAgentTask, call->rootId).ok());
  const absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, kNowUnixMicros);
  ASSERT_TRUE(tick.ok()) << tick.status();
  ASSERT_EQ(tick->reclaimedRootCount, 2u);

  // The stale handler of the reclaimed callee activation creates nothing,
  // on this replica and on one restored from its snapshot.
  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
  for (DeterministicMultiQueue* replica : {&multiQueue, &restored}) {
    const std::string before = snapshotBytes(*replica);
    const absl::StatusOr<PromiseResultData> latePromise = replica->createPromise(
        kToolTask, calleeActivation, 0, "", std::nullopt, kNowUnixMicros, {});
    ASSERT_TRUE(latePromise.ok()) << latePromise.status();
    EXPECT_TRUE(latePromise->obsolete);
    const absl::StatusOr<PromiseResultData> lateCall = replica->createCall(
        kToolCall, calleeActivation, 1, "late", std::nullopt, kNowUnixMicros, {});
    ASSERT_TRUE(lateCall.ok()) << lateCall.status();
    EXPECT_TRUE(lateCall->obsolete);
    EXPECT_EQ(snapshotBytes(*replica), before);
  }
}

// The callee activation made roots; the activation index is rebuilt on
// restore, so a cancel on the restored replica cascades the same way.
TEST(CallStateTest, test_cancelOnARestoredReplicaReachesTheCalleeActivationRoots) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const absl::StatusOr<PromiseResultData> calleePromise = multiQueue.createPromise(
      kToolTask, delivery->messageId, 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(calleePromise.ok()) << calleePromise.status();

  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  for (DeterministicMultiQueue* replica : {&multiQueue, &restored}) {
    ASSERT_TRUE(replica->cancelFuture(kAgentTask, call->rootId, "test").ok());
    EXPECT_TRUE(rootOf(*replica, kTool, calleePromise->rootId).cancelled);
  }
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
}

// A root the callee activation made is reclaimed first; it leaves the
// activation index, so the later cancel of the call cascades without it.
TEST(CallStateTest, test_cancelAfterACalleeActivationRootWasReclaimedCascades) {
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  const absl::StatusOr<PromiseResultData> call = agentCalls(&multiQueue, "activation-1", 0);
  ASSERT_TRUE(call.ok()) << call.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const absl::StatusOr<PromiseResultData> reclaimedPromise = multiQueue.createPromise(
      kToolTask, delivery->messageId, 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(reclaimedPromise.ok()) << reclaimedPromise.status();
  const absl::StatusOr<PromiseResultData> livePromise = multiQueue.createPromise(
      kToolTask, delivery->messageId, 1, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(livePromise.ok()) << livePromise.status();
  ASSERT_TRUE(multiQueue.cancelFuture(kToolTask, reclaimedPromise->rootId, "own").ok());
  ASSERT_TRUE(multiQueue.retireFuture(kToolTask, reclaimedPromise->rootId).ok());
  const absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, kNowUnixMicros);
  ASSERT_TRUE(tick.ok()) << tick.status();
  ASSERT_EQ(tick->reclaimedRootCount, 1u);

  const absl::StatusOr<PromiseResultData> cancelled =
      multiQueue.cancelFuture(kAgentTask, call->rootId, "test");
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  EXPECT_TRUE(rootOf(multiQueue, kTool, calleeRootIdOf(call->rootId)).cancelled);
  EXPECT_TRUE(rootOf(multiQueue, kTool, livePromise->rootId).cancelled);
}

// Both roots of a self call live in one arena: the pair is reclaimed
// together, and a cancel of the caller reaches the callee.
TEST(CallStateTest, test_selfCallPairIsReclaimedTogetherAndCancelCascades) {
  constexpr char kSelfLink[] = "tool.self->tool.svc";
  constexpr char kToolSelfCall[] = "50000000-0000-4000-8000-0000000000b5";
  DeterministicMultiQueue multiQueue;
  buildNamespaces(&multiQueue);
  ASSERT_TRUE(multiQueue
                  .registerCallLink(kJobId, kSelfLink, kTool.namespaceId,
                                    kServicePort, {kTool.namespaceId},
                                    kPendingAckMaxDurationMillis)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createConnection(kToolSelfCall, kToolNode, kJobId,
                                    toolCallQueueId(), ConnectionType::kProducer)
                  .ok());
  ASSERT_TRUE(multiQueue
                  .createConnection(kToolService, kToolNode2, kJobId,
                                    toolCallQueueId(), ConnectionType::kConsumer)
                  .ok());
  const auto selfCall = [&](const uint32_t ordinal) {
    return multiQueue.createCall(
        kToolSelfCall, "self-activation", ordinal, "r", kDeadlineUnixMicros,
        kNowUnixMicros, {});
  };
  const absl::StatusOr<PromiseResultData> done = selfCall(0);
  ASSERT_TRUE(done.ok()) << done.status();
  const std::string doneCallee = PromiseArena::serviceRootIdFor(kTool, done->rootId);
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(kToolService, kNowUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(kToolService, doneCallee, 0, 1, inlineOutcome("self"), {})
                  .ok());
  ASSERT_TRUE(multiQueue.ack(kToolService, delivery->messageId).ok());
  ASSERT_TRUE(multiQueue.retireFuture(kToolSelfCall, done->rootId).ok());

  const absl::StatusOr<PromiseResultData> cancelledCall = selfCall(1);
  ASSERT_TRUE(cancelledCall.ok()) << cancelledCall.status();
  const std::string cancelledCallee =
      PromiseArena::serviceRootIdFor(kTool, cancelledCall->rootId);
  ASSERT_TRUE(multiQueue.cancelFuture(kToolSelfCall, cancelledCall->rootId, "t").ok());
  EXPECT_TRUE(rootOf(multiQueue, kTool, cancelledCallee).cancelled);
  EXPECT_EQ(multiQueue.findPromiseArena(kTool)->outstandingCallCount(), 0u);

  const absl::StatusOr<PromiseResultData> tick =
      multiQueue.promiseMaintenanceTick({}, kNowUnixMicros);
  ASSERT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick->reclaimedRootCount, 2u);
  const PromiseArena* tool = multiQueue.findPromiseArena(kTool);
  EXPECT_FALSE(tool->rootsById().contains(*PackedUuid::parse(done->rootId)));
  EXPECT_FALSE(tool->rootsById().contains(*PackedUuid::parse(doneCallee)));
  EXPECT_EQ(tool->rootsById().size(), 2u);
  DeterministicMultiQueue restored;
  ASSERT_TRUE(restoreInto(&restored, buildSnapshot(multiQueue)).ok());
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
}

// ---------------------------------------------------------------------------
// Review round 2: the reclaimed callee activation tombstones rotate with the
// root tombstones, and restore checks them (design §8, §10).

// Sets the reclaimed-root tombstone capacity for one test.
class ScopedReclaimedRootCapacity final {
 public:
  explicit ScopedReclaimedRootCapacity(const int32_t capacity)
      : previous_(FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity) {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = capacity;
  }
  ~ScopedReclaimedRootCapacity() {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = previous_;
  }

 private:
  int32_t previous_;
};

// Makes call `ordinal`, has the tool take, fulfil, and ack it, retires the
// caller, and reclaims the pair with one tick. Returns the callee activation.
std::string reclaimOneCallPair(DeterministicMultiQueue* multiQueue, const uint32_t ordinal) {
  const absl::StatusOr<PromiseResultData> call =
      agentCalls(multiQueue, "rotating", ordinal);
  EXPECT_TRUE(call.ok()) << call.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue->dequeue(kToolService, kNowUnixMicros, 0);
  EXPECT_TRUE(delivery.ok()) << delivery.status();
  EXPECT_TRUE(multiQueue
                  ->fulfillPromise(kToolService, calleeRootIdOf(call->rootId), 0,
                                   delivery->attemptCount, inlineOutcome("v"), {})
                  .ok());
  EXPECT_TRUE(multiQueue->ack(kToolService, delivery->messageId).ok());
  EXPECT_TRUE(multiQueue->retireFuture(kAgentTask, call->rootId).ok());
  const absl::StatusOr<PromiseResultData> tick =
      multiQueue->promiseMaintenanceTick({}, kNowUnixMicros);
  EXPECT_TRUE(tick.ok()) << tick.status();
  EXPECT_EQ(tick.value_or(PromiseResultData{}).reclaimedRootCount, 2u);
  return delivery.value_or(DeterministicQueue::Message{}).messageId;
}

// A late create from `activation` on a replica restored from `multiQueue`'s
// snapshot: true when it is obsolete. The restored replica must round-trip
// the snapshot byte for byte first.
bool lateCreateIsObsoleteAfterRoundTrip(
    const DeterministicMultiQueue& multiQueue,
    const std::string& activation) {
  DeterministicMultiQueue restored;
  const absl::Status status = restoreInto(&restored, buildSnapshot(multiQueue));
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(snapshotBytes(restored), snapshotBytes(multiQueue));
  const absl::StatusOr<PromiseResultData> late = restored.createPromise(
      kToolTask, activation, 0, "", std::nullopt, kNowUnixMicros, {});
  EXPECT_TRUE(late.ok()) << late.status();
  return late.ok() && late->obsolete;
}

TEST(CallStateTest, test_reclaimedCalleeActivationIsForgottenExactlyWhenItsTombstoneEpochRotatesOut) {
  const ScopedReclaimedRootCapacity capacity(2);
  DeterministicMultiQueue multiQueue;
  buildCallGraph(&multiQueue);
  // The tool arena tombstones one SERVICE root id per reclaimed pair, so
  // with capacity 2 its epochs rotate after every second pair.
  const std::string oldest = reclaimOneCallPair(&multiQueue, 0);
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, oldest));  // current epoch
  const std::string second = reclaimOneCallPair(&multiQueue, 1);
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, oldest));  // rotated: previous
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, second));
  const std::string third = reclaimOneCallPair(&multiQueue, 2);
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, oldest));  // still previous
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, third));
  reclaimOneCallPair(&multiQueue, 3);
  // The second rotation drops the oldest epoch: both its activations are
  // forgotten, the later two are still tombstoned.
  EXPECT_FALSE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, oldest));
  EXPECT_FALSE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, second));
  EXPECT_TRUE(lateCreateIsObsoleteAfterRoundTrip(multiQueue, third));
  // The live replica agrees: a create from the oldest activation is new now.
  const absl::StatusOr<PromiseResultData> late = multiQueue.createPromise(
      kToolTask, oldest, 0, "", std::nullopt, kNowUnixMicros, {});
  ASSERT_TRUE(late.ok()) << late.status();
  EXPECT_FALSE(late->obsolete);
}

// A snapshot with one reclaimed pair in the tool arena's current epoch and,
// with capacity 2, after two more pairs, two in its previous epoch too.
MultiQueueSnapshotState rotatedActivationSnapshot() {
  DeterministicMultiQueue source;
  buildCallGraph(&source);
  for (uint32_t ordinal = 0; ordinal < 3; ++ordinal) {
    reclaimOneCallPair(&source, ordinal);
  }
  const MultiQueueSnapshotState snapshot = buildSnapshot(source);
  const MultiQueuePromiseNamespaceEntry* tool = nullptr;
  for (const MultiQueuePromiseNamespaceEntry& entry :
       snapshot.promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (entry.namespace_key().namespace_id() == kTool.namespaceId) {
      tool = &entry;
    }
  }
  EXPECT_NE(tool, nullptr);
  EXPECT_EQ(tool->current_epoch_reclaimed_root_ids_sorted_size(), 1);
  EXPECT_EQ(tool->current_epoch_reclaimed_callee_activation_ids_sorted_size(), 1);
  EXPECT_EQ(tool->previous_epoch_reclaimed_root_ids_sorted_size(), 2);
  EXPECT_EQ(tool->previous_epoch_reclaimed_callee_activation_ids_sorted_size(), 2);
  return snapshot;
}

TEST(CallStateTest, test_restoreRejectsAnEpochWithMoreCalleeActivationIdsThanRootIds) {
  const ScopedReclaimedRootCapacity capacity(2);
  MultiQueueSnapshotState snapshot = rotatedActivationSnapshot();
  MultiQueuePromiseNamespaceEntry* tool = namespaceEntry(&snapshot, kTool);
  // A second current-epoch activation id, sorted after the first.
  tool->add_current_epoch_reclaimed_callee_activation_ids_sorted(
      "ffffffff-ffff-4fff-bfff-ffffffffffff");
  expectRestoreRejected(
      snapshot, "an epoch holds more reclaimed callee activation ids than reclaimed root ids");
}

TEST(CallStateTest, test_restoreRejectsACalleeActivationIdInBothEpochs) {
  const ScopedReclaimedRootCapacity capacity(2);
  MultiQueueSnapshotState snapshot = rotatedActivationSnapshot();
  MultiQueuePromiseNamespaceEntry* tool = namespaceEntry(&snapshot, kTool);
  // The current epoch's one id replaced by one of the previous epoch's.
  tool->set_current_epoch_reclaimed_callee_activation_ids_sorted(
      0, tool->previous_epoch_reclaimed_callee_activation_ids_sorted(0));
  expectRestoreRejected(snapshot, "is in both tombstone epochs");
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
