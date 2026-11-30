// A snapshot of a busy state machine (substrate design §7.1, multi-queue
// design §8), restored into a fresh one, reads and behaves like the original.
// With a snapshot every five minutes a restarted or late replica installs one
// routinely, so state the snapshot drops would be lost or diverge.
//
// The busy state covers: handed-out and redelivered deliveries with their
// auto-nack times and attempt counts, a ready message with a deadline and a
// trace id, fulfilled, running and queued Promise roots, an outstanding call,
// KV entries and the KV version high-water mark, the replicated time C, a
// cleared fence pair, and the job, node and connection bindings. It does not
// cover scatter/gather state (parent and child tickets, child outcomes,
// scatter receipts; see deterministic_multi_queue_test's
// SnapshotRoundTripPreservesScatterTicketKeys and
// ScatterReplayIsRecognizedAfterSnapshotRestore), tombstones and drop
// counters, or rejected, cancelled and reclaimed roots. Comparing the
// snapshot bytes cannot see state the snapshot never held; the
// apply-both comparisons are what show the restored replica behaves the same.
//
// Everything runs on the real DeterministicMultiQueueStateMachine; there are
// no mocks.

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr absl::string_view kConnectionIdKey = "0123456789abcdef0123456789abcdef";
constexpr int64_t kAckWindowMillis = 1000;
constexpr int64_t kAckWindowMicros = kAckWindowMillis * 1000;
constexpr int64_t kStartUnixMicros = 1700000000000000;
constexpr int64_t kDeadlineUnixMicros = kStartUnixMicros + 3600000000;
constexpr char kJobId[] = "10000000-0000-4000-8000-0000000000e1";
constexpr char kAgentNode[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kToolNode[] = "30000000-0000-4000-8000-0000000000b1";
const PromiseNamespaceKey kAgent{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000a1",
};
const PromiseNamespaceKey kTool{
    .jobId = kJobId,
    .namespaceId = "60000000-0000-4000-8000-0000000000b1",
};
constexpr char kServicePort[] = "svc";
constexpr char kCallLink[] = "agent.ask->tool.svc";
constexpr char kWorkQueueId[] = "80000000-0000-4000-8000-0000000000e1";
constexpr char kTraceId[] = "90000000-0000-4000-8000-0000000000e1";
constexpr char kKvName[] = "threads";

// Connections.
constexpr char kAgentTask[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kAgentCall[] = "50000000-0000-4000-8000-0000000000a2";
constexpr char kAgentKv[] = "50000000-0000-4000-8000-0000000000a3";
constexpr char kWorkProducer[] = "50000000-0000-4000-8000-0000000000a4";
constexpr char kToolService[] = "50000000-0000-4000-8000-0000000000b1";
constexpr char kWorkConsumer[] = "50000000-0000-4000-8000-0000000000b2";

// Messages on the work queue.
constexpr char kRedelivered[] = "70000000-0000-4000-8000-000000000001";
constexpr char kHandedOut[] = "70000000-0000-4000-8000-000000000002";
constexpr char kReady[] = "70000000-0000-4000-8000-000000000003";

const std::vector<std::string>& allConnectionIds() {
  static const std::vector<std::string> ids = {
      kAgentTask, kAgentCall, kAgentKv, kWorkProducer, kToolService,
      kWorkConsumer};
  return ids;
}

std::string callQueueId() {
  return PromiseArena::callQueueIdFor(kTool, kServicePort);
}

/**
 * Applies entries to one state machine at increasing Raft log indexes, as
 * braft would. A KV version is the log index of its write.
 */
class Replica {
 public:
  MultiQueueResult apply(const MultiQueueCommand& command, const int64_t logIndex) {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
        machine.apply(command, logIndex);
    EXPECT_TRUE(applied.ok()) << applied.status();
    if (!applied.ok()) {
      return MultiQueueResult();
    }
    return *static_cast<const MultiQueueResult*>(applied->get());
  }

  std::string snapshotBytes() const {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        machine.buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    return snapshot.ok() ? (*snapshot)->SerializeAsString() : std::string();
  }

  MultiQueueSnapshotState snapshot() const {
    MultiQueueSnapshotState state;
    EXPECT_TRUE(state.ParseFromString(snapshotBytes()));
    return state;
  }

  DeterministicMultiQueueStateMachine machine;
};

class StateMachineSnapshotRoundTripTest : public ::testing::Test {
 protected:
  // Applies `command` at the next log index and expects OK.
  MultiQueueResult applyOk(const MultiQueueCommand& command) {
    const MultiQueueResult result = original_.apply(command, ++logIndex_);
    EXPECT_EQ(result.code(), MultiQueueResult::OK)
        << command.ShortDebugString() << ": " << result.message();
    return result;
  }

  // Applies `command` at the next log index to both replicas and expects the
  // same result from each.
  MultiQueueResult applyBoth(const MultiQueueCommand& command) {
    ++logIndex_;
    const MultiQueueResult expected = original_.apply(command, logIndex_);
    const MultiQueueResult actual = restored_.apply(command, logIndex_);
    EXPECT_EQ(actual.SerializeAsString(), expected.SerializeAsString())
        << command.ShortDebugString()
        << "\noriginal=" << expected.ShortDebugString()
        << "\nrestored=" << actual.ShortDebugString();
    return actual;
  }

  // The state a replica holds when a snapshot is taken in production: a
  // queue with handed-out and redelivered messages, a Promise namespace with
  // fulfilled, running and queued roots, an outstanding call, a KV store, a
  // replicated time, and a mutation fence set and cleared.
  void buildBusyState() {
    MultiQueueCommand createJob;
    createJob.mutable_create_job_id()->set_job_id(kJobId);
    createJob.mutable_create_job_id()->set_connection_id_key(
        std::string(kConnectionIdKey));
    applyOk(createJob);
    for (const char* node : {kAgentNode, kToolNode}) {
      MultiQueueCommand createNode;
      createNode.mutable_create_node_id()->set_node_id(node);
      createNode.mutable_create_node_id()->set_job_id(kJobId);
      applyOk(createNode);
    }
    for (const auto& [key, node] :
         {std::pair{kAgent, kAgentNode}, std::pair{kTool, kToolNode}}) {
      MultiQueueCommand createNamespace;
      MultiQueueCreatePromiseNamespaceCommand* create =
          createNamespace.mutable_create_promise_namespace();
      create->set_job_id(kJobId);
      create->set_namespace_id(key.namespaceId);
      create->add_node_ids(node);
      create->set_pending_ack_max_duration_millis(kAckWindowMillis);
      applyOk(createNamespace);
    }
    MultiQueueCommand registerLink;
    MultiQueueRegisterCallLinkCommand* link =
        registerLink.mutable_register_call_link();
    link->set_job_id(kJobId);
    link->set_call_link(kCallLink);
    link->set_callee_namespace_id(kTool.namespaceId);
    link->set_service_port(kServicePort);
    link->add_producer_namespace_ids(kAgent.namespaceId);
    link->set_pending_ack_max_duration_millis(kAckWindowMillis);
    applyOk(registerLink);

    MultiQueueCommand createQueue;
    createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id(kJobId);
    createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id(
        kWorkQueueId);
    createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
        kAckWindowMillis);
    createQueue.mutable_create_queue()->set_queue_kind(
        MultiQueueQueueKind::DETERMINISTIC);
    applyOk(createQueue);

    applyOk(bindCommand(
        kAgentTask, kAgentNode, PromiseArena::taskQueueIdFromKey(kAgent),
        MultiQueueConnectionType::CONSUMER, 1));
    applyOk(bindCommand(
        kAgentCall, kAgentNode, callQueueId(), MultiQueueConnectionType::PRODUCER,
        0));
    applyOk(bindCommand(
        kToolService, kToolNode, callQueueId(), MultiQueueConnectionType::CONSUMER,
        2));
    applyOk(bindCommand(
        kWorkProducer, kAgentNode, kWorkQueueId, MultiQueueConnectionType::PRODUCER,
        0));
    applyOk(bindCommand(
        kWorkConsumer, kToolNode, kWorkQueueId, MultiQueueConnectionType::CONSUMER,
        3));
    MultiQueueCommand bindKv;
    MultiQueueCreateConnectionCommand* kv = bindKv.mutable_create_connection();
    kv->set_connection_id(kAgentKv);
    kv->set_node_id(kAgentNode);
    kv->set_connection_type(MultiQueueConnectionType::KV);
    kv->set_kv_name(kKvName);
    kv->set_kv_job_id(kJobId);
    applyOk(bindKv);

    applyOk(timeFenceTick(kStartUnixMicros));

    // The work queue: one message redelivered (attempt 2, handed out), one
    // handed out once, one ready with a deadline and a trace id.
    applyOk(enqueueCommand(kRedelivered, std::nullopt));
    applyOk(enqueueCommand(kHandedOut, std::nullopt));
    applyOk(enqueueCommand(kReady, kDeadlineUnixMicros));
    now_ = kStartUnixMicros + 10;
    EXPECT_EQ(
        applyOk(dequeueCommand(kWorkConsumer)).dequeued_message().message_id(),
        kRedelivered);
    applyOk(nackCommand(kWorkConsumer, kRedelivered));
    const MultiQueueResult redelivered = applyOk(dequeueCommand(kWorkConsumer));
    EXPECT_EQ(redelivered.dequeued_message().message_id(), kRedelivered);
    EXPECT_EQ(redelivered.dequeued_message().attempt_count(), 2U);
    redeliveredAutoNackAfter_ = now_ + kAckWindowMicros;
    now_ += 5;
    EXPECT_EQ(
        applyOk(dequeueCommand(kWorkConsumer)).dequeued_message().message_id(),
        kHandedOut);
    handedOutAutoNackAfter_ = now_ + kAckWindowMicros;

    // Promise roots: one fulfilled, one whose task is handed out, one whose
    // task is still ready.
    fulfilledRoot_ = applyOk(createPromiseCommand("activation-1"))
                         .promise()
                         .root_id();
    runningRoot_ = applyOk(createPromiseCommand("activation-2"))
                       .promise()
                       .root_id();
    queuedRoot_ = applyOk(createPromiseCommand("activation-3"))
                      .promise()
                      .root_id();
    now_ += 5;
    const std::string fulfilledDelivery =
        applyOk(dequeueCommand(kAgentTask)).dequeued_message().message_id();
    MultiQueueCommand fulfill;
    fulfill.mutable_fulfill_promise()->set_connection_id(kAgentTask);
    fulfill.mutable_fulfill_promise()->set_root_id(fulfilledRoot_);
    fulfill.mutable_fulfill_promise()->set_index(0);
    fulfill.mutable_fulfill_promise()->set_epoch(1);
    fulfill.mutable_fulfill_promise()->mutable_value()->set_inline_bytes("one");
    EXPECT_TRUE(applyOk(fulfill).promise().accepted());
    applyOk(ackCommand(kAgentTask, fulfilledDelivery));
    now_ += 5;
    runningDelivery_ =
        applyOk(dequeueCommand(kAgentTask)).dequeued_message().message_id();

    // An outstanding call: the CALL and SERVICE roots and the call delivery,
    // handed out to the tool's service consumer.
    MultiQueueCommand createCall;
    MultiQueueCreateCallCommand* call = createCall.mutable_create_call();
    call->set_connection_id(kAgentCall);
    call->set_activation_id("activation-4");
    call->set_ordinal(0);
    call->set_request("request-bytes");
    call->set_deadline_unix_micros(kDeadlineUnixMicros);
    call->set_server_time_unix_micros(now_);
    callerRoot_ = applyOk(createCall).promise().root_id();
    now_ += 5;
    callDelivery_ =
        applyOk(dequeueCommand(kToolService)).dequeued_message().message_id();

    // KV: one key written twice, one written once.
    const MultiQueueResult created =
        applyOk(kvCommand("t1/default", "c1", 0));
    applyOk(kvCommand("t1/default", "c2", created.kv().version()));
    applyOk(kvCommand("t2/default", "d1", 0));

    // A mutation fence set and cleared leaves the last cleared pair.
    applyOk(fenceCommand(MultiQueueMutationFenceCommand::SET));
    applyOk(fenceCommand(MultiQueueMutationFenceCommand::CLEAR));

    lastFencedUnixMicros_ = now_ + 100;
    applyOk(timeFenceTick(lastFencedUnixMicros_));
  }

  // Restores the original's snapshot into the fresh replica.
  void restore() {
    snapshotBytes_ = original_.snapshotBytes();
    MultiQueueSnapshotState snapshot;
    ASSERT_TRUE(snapshot.ParseFromString(snapshotBytes_));
    const absl::Status restored = restored_.machine.restoreSnapshot(snapshot);
    ASSERT_TRUE(restored.ok()) << restored;
  }

  static MultiQueueCommand bindCommand(
      const std::string& connectionId,
      const std::string& nodeId,
      const std::string& queueId,
      const MultiQueueConnectionType type,
      const int32_t maxConcurrency) {
    MultiQueueCommand command;
    MultiQueueCreateConnectionCommand* create = command.mutable_create_connection();
    create->set_connection_id(connectionId);
    create->set_node_id(nodeId);
    create->mutable_queue_key()->set_job_id(kJobId);
    create->mutable_queue_key()->set_queue_id(queueId);
    create->set_connection_type(type);
    create->set_max_concurrency(maxConcurrency);
    return command;
  }

  static MultiQueueCommand timeFenceTick(const int64_t fencedUnixMicros) {
    MultiQueueCommand command;
    command.mutable_time_fence_tick()->set_fenced_unix_micros(fencedUnixMicros);
    command.mutable_time_fence_tick()->set_leader_wall_unix_micros(
        fencedUnixMicros);
    return command;
  }

  static MultiQueueCommand enqueueCommand(
      const std::string& messageId,
      const std::optional<int64_t> deadlineUnixMicros) {
    MultiQueueCommand command;
    command.mutable_enqueue()->set_connection_id(kWorkProducer);
    QueueMessage* message = command.mutable_enqueue()->mutable_message();
    message->set_message_id(messageId);
    message->set_payload(absl::StrCat("payload-", messageId));
    if (deadlineUnixMicros.has_value()) {
      message->set_deadline_unix_micros(*deadlineUnixMicros);
      message->set_trace_id(kTraceId);
    }
    return command;
  }

  MultiQueueCommand dequeueCommand(const std::string& connectionId) const {
    MultiQueueCommand command;
    command.mutable_dequeue()->set_connection_id(connectionId);
    command.mutable_dequeue()->set_server_time_unix_micros(now_);
    return command;
  }

  static MultiQueueCommand ackCommand(
      const std::string& connectionId,
      const std::string& messageId) {
    MultiQueueCommand command;
    command.mutable_ack()->set_connection_id(connectionId);
    command.mutable_ack()->set_message_id(messageId);
    return command;
  }

  static MultiQueueCommand nackCommand(
      const std::string& connectionId,
      const std::string& messageId) {
    MultiQueueCommand command;
    command.mutable_nack()->set_connection_id(connectionId);
    command.mutable_nack()->set_message_id(messageId);
    return command;
  }

  MultiQueueCommand createPromiseCommand(const std::string& activationId) const {
    MultiQueueCommand command;
    MultiQueueCreatePromiseCommand* create = command.mutable_create_promise();
    create->set_connection_id(kAgentTask);
    create->set_activation_id(activationId);
    create->set_ordinal(0);
    create->set_task_spec(absl::StrCat("task-", activationId));
    create->set_deadline_unix_micros(kDeadlineUnixMicros);
    create->set_server_time_unix_micros(now_);
    return command;
  }

  static MultiQueueCommand kvCommand(
      const std::string& key,
      const std::string& value,
      const uint64_t expectedVersion) {
    MultiQueueCommand command;
    MultiQueueKvCommand* kv = expectedVersion == 0
                                  ? command.mutable_kv_create_if_absent()
                                  : command.mutable_kv_compare_and_set();
    kv->set_connection_id(kAgentKv);
    kv->set_key(key);
    kv->set_value(value);
    kv->set_expected_version(expectedVersion);
    kv->mutable_limits()->set_max_value_bytes(1048576);
    kv->mutable_limits()->set_max_keys_per_store(100000);
    kv->mutable_limits()->set_max_key_bytes(512);
    return command;
  }

  static MultiQueueCommand fenceCommand(
      const MultiQueueMutationFenceCommand::Mode mode) {
    MultiQueueCommand command;
    command.mutable_mutation_fence()->set_hibernation_id("hibernation-h1");
    command.mutable_mutation_fence()->set_generation(1);
    command.mutable_mutation_fence()->set_mode(mode);
    return command;
  }

  static MultiQueueResult kvGet(
      const DeterministicMultiQueueStateMachine& machine,
      const std::string& key) {
    MultiQueueKvGetRequest request;
    request.set_connection_id(kAgentKv);
    request.set_key(key);
    return machine.kvGet(request);
  }

  static MultiQueueResult resolveRoot(
      const DeterministicMultiQueueStateMachine& machine,
      const std::string& connectionId,
      const std::string& rootId) {
    MultiQueueResolvePromiseNodeRequest request;
    request.set_connection_id(connectionId);
    request.set_root_id(rootId);
    request.set_index(0);
    return machine.resolvePromiseNode(request);
  }

  static std::string callWaitViewText(
      const DeterministicMultiQueueStateMachine& machine) {
    const DeterministicMultiQueue::CallWaitView view = machine.buildCallWaitView();
    std::string text;
    for (const auto& queue : view.callQueues) {
      absl::StrAppend(&text, "queue ", queue.queueKey.jobId, "/",
                      queue.queueKey.queueId, ":");
      for (const auto& consumer : queue.consumers) {
        absl::StrAppend(&text, " ", consumer.connectionId, "x",
                        consumer.maxConcurrency);
      }
      absl::StrAppend(&text, "\n");
    }
    for (const auto& delivery : view.callDeliveries) {
      absl::StrAppend(
          &text, "delivery ", delivery.jobId, " ", delivery.calleeNamespaceId,
          " ", delivery.calleeRootId, " ", delivery.callerRootId, " ",
          delivery.messageId, " ", delivery.callQueueKey.queueId, " ",
          delivery.pendingConnectionId.value_or("<ready>"), " ",
          delivery.outstanding ? "outstanding" : "settled", "\n");
    }
    return text;
  }

  static const QueueSnapshotState* workQueueOf(
      const MultiQueueSnapshotState& snapshot) {
    for (const MultiQueueQueueEntry& entry :
         snapshot.queues_sorted_by_job_id_and_queue_id()) {
      if (entry.queue_key().queue_id() == kWorkQueueId) {
        return &entry.queue_snapshot_state();
      }
    }
    return nullptr;
  }

  Replica original_;
  Replica restored_;
  int64_t logIndex_ = 0;
  int64_t now_ = kStartUnixMicros;
  int64_t redeliveredAutoNackAfter_ = 0;
  int64_t handedOutAutoNackAfter_ = 0;
  int64_t lastFencedUnixMicros_ = 0;
  std::string fulfilledRoot_;
  std::string runningRoot_;
  std::string queuedRoot_;
  std::string runningDelivery_;
  std::string callerRoot_;
  std::string callDelivery_;
  std::string snapshotBytes_;
};

// The restored replica holds the same pending deliveries (with their
// auto-nack times and attempt counts), Promise roots, call, KV entries,
// replicated time and fence state as the original, read by every read the
// substrate serves.
TEST_F(StateMachineSnapshotRoundTripTest, test_restoredStateEqualsTheOriginal) {
  buildBusyState();
  restore();
  EXPECT_EQ(restored_.snapshotBytes(), snapshotBytes_);

  // Pending, handed-out deliveries keep their auto-nack time and attempt
  // count; the ready message keeps its place, deadline and trace id.
  const MultiQueueSnapshotState snapshot = restored_.snapshot();
  const QueueSnapshotState* work = workQueueOf(snapshot);
  ASSERT_NE(work, nullptr);
  ASSERT_EQ(work->pending_sorted_by_message_id_size(), 2);
  EXPECT_EQ(work->pending_sorted_by_message_id(0).message_id(), kRedelivered);
  EXPECT_EQ(work->pending_sorted_by_message_id(0).connection_id(), kWorkConsumer);
  EXPECT_EQ(
      work->pending_sorted_by_message_id(0).auto_nack_after_unix_micros(),
      redeliveredAutoNackAfter_);
  EXPECT_EQ(work->pending_sorted_by_message_id(1).message_id(), kHandedOut);
  EXPECT_EQ(
      work->pending_sorted_by_message_id(1).auto_nack_after_unix_micros(),
      handedOutAutoNackAfter_);
  ASSERT_EQ(work->messages_sorted_by_id_size(), 3);
  EXPECT_EQ(work->messages_sorted_by_id(0).attempt_count(), 2U);
  EXPECT_EQ(work->messages_sorted_by_id(1).attempt_count(), 1U);
  EXPECT_EQ(work->messages_sorted_by_id(2).attempt_count(), 0U);
  EXPECT_EQ(
      work->messages_sorted_by_id(2).deadline_unix_micros(), kDeadlineUnixMicros);
  EXPECT_EQ(work->messages_sorted_by_id(2).trace_id(), kTraceId);
  ASSERT_EQ(work->ready_order_message_ids_size(), 1);
  EXPECT_EQ(work->ready_order_message_ids(0), kReady);

  // Replicated time: C, with the restore counted.
  const DeterministicMultiQueueStateMachine::AppliedFencedTime originalTime =
      original_.machine.appliedFencedTime();
  const DeterministicMultiQueueStateMachine::AppliedFencedTime restoredTime =
      restored_.machine.appliedFencedTime();
  EXPECT_EQ(originalTime.unixMicros, lastFencedUnixMicros_);
  EXPECT_EQ(restoredTime.unixMicros, lastFencedUnixMicros_);
  EXPECT_EQ(originalTime.restoreCount, 0U);
  EXPECT_EQ(restoredTime.restoreCount, 1U);

  // Fence state.
  EXPECT_EQ(restored_.machine.appliedFence(), original_.machine.appliedFence());
  EXPECT_FALSE(restored_.machine.appliedFence().has_value());
  ASSERT_TRUE(snapshot.has_last_cleared_fence());
  EXPECT_EQ(snapshot.last_cleared_fence().generation(), 1U);

  // KV entries with their versions.
  for (const std::string key : {"t1/default", "t2/default", "absent"}) {
    EXPECT_EQ(
        kvGet(restored_.machine, key).SerializeAsString(),
        kvGet(original_.machine, key).SerializeAsString())
        << key;
  }
  EXPECT_EQ(kvGet(restored_.machine, "t1/default").kv().value(), "c2");

  // Promise roots and the call.
  for (const std::string& rootId :
       {fulfilledRoot_, runningRoot_, queuedRoot_, callerRoot_}) {
    const std::string connectionId =
        rootId == callerRoot_ ? kAgentCall : kAgentTask;
    EXPECT_EQ(
        resolveRoot(restored_.machine, connectionId, rootId).SerializeAsString(),
        resolveRoot(original_.machine, connectionId, rootId).SerializeAsString())
        << rootId;
  }
  EXPECT_EQ(
      resolveRoot(restored_.machine, kAgentTask, fulfilledRoot_)
          .promise()
          .node_state(),
      MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  const std::string waitView = callWaitViewText(original_.machine);
  EXPECT_NE(waitView.find(kToolService), std::string::npos) << waitView;
  EXPECT_EQ(callWaitViewText(restored_.machine), waitView);

  // Bindings: the job key and every connection's type.
  EXPECT_EQ(
      restored_.machine.getConnectionIdKey(kJobId).value_or(""),
      original_.machine.getConnectionIdKey(kJobId).value_or("missing"));
  for (const std::string& connectionId : allConnectionIds()) {
    const absl::StatusOr<MultiQueueConnectionType> expected =
        original_.machine.getConnectionType(connectionId);
    ASSERT_TRUE(expected.ok()) << connectionId << ": " << expected.status();
    EXPECT_EQ(restored_.machine.getConnectionType(connectionId).value_or(
                  MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED),
              *expected)
        << connectionId;
  }
  const absl::StatusOr<DeterministicMultiQueue::PromiseNamespaceForNode>
      namespaceOfTool =
          restored_.machine.getPromiseNamespaceForNode(kJobId, kToolNode);
  ASSERT_TRUE(namespaceOfTool.ok()) << namespaceOfTool.status();
}

// The restored replica applies the entries that follow the snapshot exactly
// as the original does: redelivery at the auto-nack time, attempt counts, the
// consumers' concurrency, Promise completion, call completion, KV versions
// and the fence history.
TEST_F(StateMachineSnapshotRoundTripTest, test_restoredReplicaAppliesTheSameEntries) {
  buildBusyState();
  restore();

  // A KV write at an index that is not above the last KV version is refused
  // the same way on both: the restored high-water mark holds.
  {
    const uint64_t highWater = original_.snapshot().kv_version_high_water();
    ASSERT_GT(highWater, 0U);
    const MultiQueueCommand write = kvCommand("t3/default", "e1", 0);
    const MultiQueueResult expected =
        original_.apply(write, static_cast<int64_t>(highWater));
    const MultiQueueResult actual =
        restored_.apply(write, static_cast<int64_t>(highWater));
    EXPECT_EQ(expected.code(), MultiQueueResult::INTERNAL);
    EXPECT_EQ(actual.SerializeAsString(), expected.SerializeAsString());
  }

  // Before the second delivery's auto-nack time only the redelivered message
  // (handed out 5 us earlier) has expired and is requeued; after it the
  // second delivery is requeued too, the same on both.
  now_ = handedOutAutoNackAfter_ - 1;
  MultiQueueCommand nackExpiredEarly;
  nackExpiredEarly.mutable_nack_expired()->set_server_time_unix_micros(now_);
  EXPECT_EQ(applyBoth(nackExpiredEarly).expired_nack_count(), 1U);
  now_ = handedOutAutoNackAfter_ + 1;
  MultiQueueCommand nackExpired;
  nackExpired.mutable_nack_expired()->set_server_time_unix_micros(now_);
  applyBoth(nackExpired);

  // The redelivered message comes back with its third attempt.
  bool sawThirdAttempt = false;
  for (int attempt = 0; attempt < 3; ++attempt) {
    const MultiQueueResult dequeued = applyBoth(dequeueCommand(kWorkConsumer));
    ASSERT_EQ(dequeued.code(), MultiQueueResult::OK) << dequeued.message();
    if (dequeued.dequeued_message().message_id() == kRedelivered) {
      EXPECT_EQ(dequeued.dequeued_message().attempt_count(), 3U);
      sawThirdAttempt = true;
    }
    applyBoth(ackCommand(kWorkConsumer, dequeued.dequeued_message().message_id()));
  }
  EXPECT_TRUE(sawThirdAttempt);

  // A stale Promise completion is refused; the running one completes; the
  // queued one is handed out and completes.
  MultiQueueCommand staleFulfill;
  staleFulfill.mutable_fulfill_promise()->set_connection_id(kAgentTask);
  staleFulfill.mutable_fulfill_promise()->set_root_id(runningRoot_);
  staleFulfill.mutable_fulfill_promise()->set_index(0);
  staleFulfill.mutable_fulfill_promise()->set_epoch(7);
  staleFulfill.mutable_fulfill_promise()->mutable_value()->set_inline_bytes("x");
  EXPECT_NE(applyBoth(staleFulfill).code(), MultiQueueResult::OK);
  MultiQueueCommand fulfill = staleFulfill;
  fulfill.mutable_fulfill_promise()->set_epoch(1);
  EXPECT_TRUE(applyBoth(fulfill).promise().accepted());
  applyBoth(ackCommand(kAgentTask, runningDelivery_));
  const MultiQueueResult queuedDelivery = applyBoth(dequeueCommand(kAgentTask));
  EXPECT_EQ(
      queuedDelivery.dequeued_message().message_id(),
      PromiseArena::taskDeliveryMessageId(queuedRoot_, 0));

  // The callee answers the call.
  MultiQueueCommand answer;
  answer.mutable_fulfill_promise()->set_connection_id(kToolService);
  answer.mutable_fulfill_promise()->set_root_id(
      PromiseArena::serviceRootIdFor(kTool, callerRoot_));
  answer.mutable_fulfill_promise()->set_index(0);
  answer.mutable_fulfill_promise()->set_epoch(1);
  answer.mutable_fulfill_promise()->mutable_value()->set_inline_bytes("answer");
  applyBoth(answer);
  applyBoth(ackCommand(kToolService, callDelivery_));

  // KV: the stale version is refused, the current one accepted at this
  // entry's index.
  const uint64_t current =
      kvGet(original_.machine, "t1/default").kv().version();
  EXPECT_EQ(
      applyBoth(kvCommand("t1/default", "x", current - 1)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  const MultiQueueResult swapped =
      applyBoth(kvCommand("t1/default", "c3", current));
  EXPECT_EQ(swapped.kv().version(), static_cast<uint64_t>(logIndex_));

  // The cleared fence pair is remembered: setting the same generation again
  // is refused the same way on both.
  applyBoth(fenceCommand(MultiQueueMutationFenceCommand::SET));

  // Replicated time continues from the restored C.
  applyBoth(timeFenceTick(lastFencedUnixMicros_ - 50));
  EXPECT_EQ(restored_.machine.appliedFencedTime().unixMicros, lastFencedUnixMicros_);
  applyBoth(timeFenceTick(lastFencedUnixMicros_ + 50));
  EXPECT_EQ(
      restored_.machine.appliedFencedTime().unixMicros,
      lastFencedUnixMicros_ + 50);

  EXPECT_EQ(restored_.snapshotBytes(), original_.snapshotBytes());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
