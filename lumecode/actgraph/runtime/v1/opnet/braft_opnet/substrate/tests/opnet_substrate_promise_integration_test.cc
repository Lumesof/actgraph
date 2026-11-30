// Promise operations over the substrate gRPC services (Promise state design
// §3, §6, §7): the manager RPC that binds a namespace, the Promise commands
// and reads on the data-plane stream, and task deliveries reaching a consumer
// of the namespace task queue. The adapter, state machine, gRPC services, and
// clients are the real ones; only Raft replication is the in-process fake.

#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <atomic>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "absl/log/log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/state_machine_interface.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using state_machine::MultiQueuePromiseNodeState;
using state_machine::MultiQueuePromiseResult;
using state_machine::MultiQueuePromiseTaskDelivery;
using state_machine::QueueMessage;

constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kNamespaceId1 =
    "50000000-0000-4000-8000-000000000001";
constexpr absl::string_view kNamespaceId2 =
    "50000000-0000-4000-8000-000000000002";
constexpr absl::string_view kNodeId1 = "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kNodeId2 = "30000000-0000-4000-8000-000000000002";
constexpr absl::string_view kNodeId3 = "30000000-0000-4000-8000-000000000003";
constexpr absl::string_view kTaskPort = "__promise_task__";

// Forwards to the real state machine and records whether an apply is
// running, so a test can tell which of its reads overlapped an entry. A test
// can also hold the next entry of one command kind at the start of its apply
// until the test releases it, so a read is issued while that apply is running
// instead of hoping one lands there.
class ApplyTrackingStateMachine final
    : public lumesof::braft_utils::IDeterministicStateMachine {
 public:
  // Bounds every wait on the hold, so a broken test fails instead of hanging.
  static constexpr std::chrono::seconds kHoldGuard{60};

  explicit ApplyTrackingStateMachine(
      lumesof::braft_utils::IDeterministicStateMachine* stateMachine)
      : stateMachine_(stateMachine) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t logIndex) override {
    applyInProgress_.store(true, std::memory_order_release);
    _holdIfArmed(command);
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
        stateMachine_->apply(command, logIndex);
    applyInProgress_.store(false, std::memory_order_release);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    return stateMachine_->buildSnapshot();
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    return stateMachine_->restoreSnapshot(snapshot);
  }

  bool applyInProgress() const {
    return applyInProgress_.load(std::memory_order_acquire);
  }

  // Arms a hold for the next entry whose command is `operation`. Its apply
  // signals the returned future once it is running, then waits for
  // releaseHold().
  std::future<void> holdNext(
      const state_machine::MultiQueueCommand::OperationCase operation) {
    std::lock_guard<std::mutex> lock(holdMutex_);
    heldOperation_ = operation;
    held_ = std::promise<void>();
    release_ = std::promise<void>();
    releaseFuture_ = release_.get_future().share();
    armed_ = true;
    return held_.get_future();
  }

  void releaseHold() {
    std::lock_guard<std::mutex> lock(holdMutex_);
    release_.set_value();
  }

 private:
  void _holdIfArmed(const google::protobuf::Message& command) {
    const auto* typedCommand =
        dynamic_cast<const state_machine::MultiQueueCommand*>(&command);
    if (typedCommand == nullptr) {
      return;
    }
    std::shared_future<void> release;
    {
      std::lock_guard<std::mutex> lock(holdMutex_);
      if (!armed_ || typedCommand->operation_case() != heldOperation_) {
        return;
      }
      armed_ = false;
      release = releaseFuture_;
      held_.set_value();
    }
    if (release.wait_for(kHoldGuard) != std::future_status::ready) {
      ABSL_LOG(ERROR) << "the test never released the held apply";
    }
  }

  lumesof::braft_utils::IDeterministicStateMachine* stateMachine_;
  std::atomic<bool> applyInProgress_{false};
  std::mutex holdMutex_;
  bool armed_ = false;
  state_machine::MultiQueueCommand::OperationCase heldOperation_ =
      state_machine::MultiQueueCommand::OPERATION_NOT_SET;
  std::promise<void> held_;
  std::promise<void> release_;
  std::shared_future<void> releaseFuture_;
};

class OpNetSubstratePromiseIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousDequeueLongPollTimeoutMillis_ =
        FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    previousMaxDeliveryAttempts_ =
        FLAGS_braft_opnet_state_machine_max_delivery_attempts;
    previousMaxInlineOutcomeBytes_ =
        FLAGS_braft_opnet_state_machine_promise_max_inline_outcome_bytes;
    // An empty queue holds a dequeue for the whole long poll; keep it short.
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 200;
    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_promise_test_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    std::filesystem::remove(socketPath_);

    executor_ = std::make_unique<FakeReplicatedExecutor>();
    adapter_ =
        std::make_unique<OpNetSubstrateStateMachineAdapter>(executor_.get());
    applyTracker_ = std::make_unique<ApplyTrackingStateMachine>(
        adapter_->stateMachineForTest());
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), applyTracker_.get());
    executor_->setLeader(true);
    ASSERT_TRUE(adapter_->start().ok());

    managerService_ =
        std::make_unique<OpNetSubstrateManagerGrpcService>(adapter_.get());
    nodeService_ =
        std::make_unique<OpNetSubstrateNodeGrpcService>(adapter_.get());
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        "unix://" + socketPath_.string(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    const std::string target = "unix://" + socketPath_.string();
    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(target);
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(target);

    ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
    for (const absl::string_view nodeId : {kNodeId1, kNodeId2, kNodeId3}) {
      ASSERT_TRUE(
          managerClient_
              ->createNodeId(std::string(nodeId), std::string(kJobId))
              .ok());
    }
  }

  void TearDown() override {
    nodeClient_.reset();
    managerClient_.reset();
    if (server_ != nullptr) {
      server_->Shutdown();
      server_.reset();
    }
    // The services hold the adapter and unregister from it when destroyed.
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    applyTracker_.reset();
    std::filesystem::remove(socketPath_);
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis =
        previousDequeueLongPollTimeoutMillis_;
    FLAGS_braft_opnet_state_machine_max_delivery_attempts =
        previousMaxDeliveryAttempts_;
    FLAGS_braft_opnet_state_machine_promise_max_inline_outcome_bytes =
        previousMaxInlineOutcomeBytes_;
  }

  // Binds a namespace to `nodeIds` and returns its task queue id.
  std::string createNamespace(
      absl::string_view namespaceId,
      const std::vector<std::string>& nodeIds) {
    const absl::StatusOr<std::string> taskQueueId =
        managerClient_->createPromiseNamespace(
            std::string(kJobId),
            std::string(namespaceId),
            nodeIds,
            kPendingAckMaxDurationMillis);
    EXPECT_TRUE(taskQueueId.ok()) << taskQueueId.status();
    return taskQueueId.ok() ? *taskQueueId : "";
  }

  // The task consumer of a node: an ordinary consumer binding on the task
  // queue (Promise state design §6, consumption).
  std::string addTaskConsumer(
      absl::string_view nodeId,
      const std::string& taskQueueId) {
    const absl::StatusOr<std::string> handle = nodeClient_->addConsumer(
        std::string(nodeId),
        std::string(kJobId),
        taskQueueId,
        std::string(kTaskPort),
        1,
        bindToken(std::string(nodeId), std::string(kJobId)));
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  absl::StatusOr<MultiQueuePromiseResult> createPromise(
      const std::string& connectionId,
      absl::string_view activationId,
      uint32_t ordinal) {
    OpNetSubstrateCreatePromiseRequest request;
    request.set_connection_id(connectionId);
    request.set_activation_id(std::string(activationId));
    request.set_ordinal(ordinal);
    request.set_task_spec("root-task");
    return nodeClient_->createPromise(request);
  }

  absl::StatusOr<MultiQueuePromiseResult> fulfill(
      const std::string& connectionId,
      const std::string& rootId,
      uint32_t index,
      uint32_t epoch,
      absl::string_view value) {
    OpNetSubstrateFulfillPromiseRequest request;
    request.set_connection_id(connectionId);
    request.set_root_id(rootId);
    request.set_index(index);
    request.set_epoch(epoch);
    request.mutable_value()->set_inline_bytes(std::string(value));
    return nodeClient_->fulfillPromise(request);
  }

  absl::StatusOr<MultiQueuePromiseResult> resolve(
      const std::string& connectionId,
      const std::string& rootId,
      uint32_t index,
      uint32_t epoch) {
    OpNetSubstrateResolvePromiseNodeRequest request;
    request.set_connection_id(connectionId);
    request.set_root_id(rootId);
    request.set_index(index);
    request.set_epoch(epoch);
    return nodeClient_->resolvePromiseNode(request);
  }

  absl::StatusOr<MultiQueuePromiseResult> awaitFuture(
      const std::string& connectionId,
      const std::string& rootId,
      int64_t timeoutMillis) {
    OpNetSubstrateAwaitFutureRequest request;
    request.set_connection_id(connectionId);
    request.set_root_id(rootId);
    request.set_timeout_millis(timeoutMillis);
    return nodeClient_->awaitFuture(request);
  }

  // Dequeues one task delivery and returns it with its parsed payload.
  std::pair<QueueMessage, MultiQueuePromiseTaskDelivery> dequeueTask(
      const std::string& consumerHandle) {
    const absl::StatusOr<QueueMessage> message =
        nodeClient_->dequeue(consumerHandle);
    EXPECT_TRUE(message.ok()) << message.status();
    MultiQueuePromiseTaskDelivery delivery;
    if (message.ok()) {
      EXPECT_TRUE(delivery.ParseFromString(message->payload()));
      return {*message, delivery};
    }
    return {QueueMessage(), delivery};
  }

  // The node bind token every bind presents (substrate design §16), from the
  // substrate manager as the OpNet manager fetches it.
  std::string bindToken(const std::string& nodeId, const std::string& jobId) {
    const absl::StatusOr<std::string> token =
        managerClient_->getNodeBindToken(jobId, nodeId);
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  std::filesystem::path socketPath_;
  int32_t previousDequeueLongPollTimeoutMillis_ = 30000;
  int32_t previousMaxDeliveryAttempts_ = 0;
  uint64_t previousMaxInlineOutcomeBytes_ = 0;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<ApplyTrackingStateMachine> applyTracker_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
};

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_fulfillRefusedOverDefaultInlineOutcomeBytes) {
  // The test does not set the inline outcome flag, so the default applies.
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const auto [rootMessage, rootDelivery] = dequeueTask(consumer);

  const absl::StatusOr<MultiQueuePromiseResult> refused = fulfill(
      consumer,
      created->root_id(),
      0,
      rootMessage.attempt_count(),
      std::string(4097, 'x'));
  EXPECT_EQ(refused.status().code(), absl::StatusCode::kInvalidArgument)
      << refused.status();

  const absl::StatusOr<MultiQueuePromiseResult> fulfilled = fulfill(
      consumer,
      created->root_id(),
      0,
      rootMessage.attempt_count(),
      std::string(4096, 'x'));
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_TRUE(fulfilled->accepted());
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_createFulfillDeliversTasksWithEpochs) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);

  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_FALSE(created->replayed());
  const std::string rootId = created->root_id();

  // The root task reaches the consumer with attempt count 1.
  const auto [firstMessage, firstDelivery] = dequeueTask(consumer);
  EXPECT_EQ(firstMessage.attempt_count(), 1u);
  EXPECT_EQ(firstDelivery.root_id(), rootId);
  EXPECT_EQ(firstDelivery.index(), 0u);
  EXPECT_EQ(firstDelivery.task_spec(), "root-task");

  // Redeliver the task, then complete it with the old and the new epoch.
  ASSERT_TRUE(nodeClient_->nack(consumer, firstMessage.message_id()).ok());
  const auto [secondMessage, secondDelivery] = dequeueTask(consumer);
  EXPECT_EQ(secondDelivery.root_id(), rootId);
  EXPECT_EQ(secondMessage.attempt_count(), 2u);

  const absl::StatusOr<MultiQueuePromiseResult> stale =
      fulfill(consumer, rootId, 0, firstMessage.attempt_count(), "stale");
  EXPECT_EQ(stale.status().code(), absl::StatusCode::kFailedPrecondition)
      << stale.status();
  const absl::StatusOr<MultiQueuePromiseResult> current =
      fulfill(consumer, rootId, 0, secondMessage.attempt_count(), "value");
  ASSERT_TRUE(current.ok()) << current.status();
  EXPECT_TRUE(current->accepted());
  ASSERT_TRUE(nodeClient_->ack(consumer, secondMessage.message_id()).ok());

  const absl::StatusOr<MultiQueuePromiseResult> answer =
      awaitFuture(consumer, rootId, 1000);
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_TRUE(answer->ready());
  EXPECT_EQ(
      answer->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_EQ(answer->outcome().inline_bytes(), "value");
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_createReportsTheRootDeadlineAndAReplayReportsTheStoredOne) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  constexpr int64_t kStoredDeadlineUnixMicros = 4102444800000000;
  constexpr int64_t kReplayDeadlineUnixMicros = 4102444800000123;
  const auto createWithDeadline = [&](absl::string_view activationId,
                                      std::optional<int64_t> deadline) {
    OpNetSubstrateCreatePromiseRequest request;
    request.set_connection_id(consumer);
    request.set_activation_id(std::string(activationId));
    request.set_ordinal(0);
    request.set_task_spec("root-task");
    if (deadline.has_value()) {
      request.set_deadline_unix_micros(*deadline);
    }
    return nodeClient_->createPromise(request);
  };

  const absl::StatusOr<MultiQueuePromiseResult> created =
      createWithDeadline("activation-1", kStoredDeadlineUnixMicros);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_FALSE(created->replayed());
  ASSERT_TRUE(created->has_deadline_unix_micros());
  EXPECT_EQ(created->deadline_unix_micros(), kStoredDeadlineUnixMicros);

  // The replay asks for another deadline and gets the stored one back.
  const absl::StatusOr<MultiQueuePromiseResult> replayed =
      createWithDeadline("activation-1", kReplayDeadlineUnixMicros);
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed());
  EXPECT_EQ(replayed->root_id(), created->root_id());
  ASSERT_TRUE(replayed->has_deadline_unix_micros());
  EXPECT_EQ(replayed->deadline_unix_micros(), kStoredDeadlineUnixMicros);

  // The root task delivery carries the stored deadline too: the replay
  // changed nothing.
  const auto [rootMessage, rootDelivery] = dequeueTask(consumer);
  EXPECT_EQ(rootDelivery.root_id(), created->root_id());
  ASSERT_TRUE(rootMessage.has_deadline_unix_micros());
  EXPECT_EQ(rootMessage.deadline_unix_micros(), kStoredDeadlineUnixMicros);

  // A root created without a deadline reports none, new or replayed.
  const absl::StatusOr<MultiQueuePromiseResult> undated =
      createWithDeadline("activation-2", std::nullopt);
  ASSERT_TRUE(undated.ok()) << undated.status();
  EXPECT_FALSE(undated->replayed());
  EXPECT_FALSE(undated->has_deadline_unix_micros());
  const absl::StatusOr<MultiQueuePromiseResult> undatedReplay =
      createWithDeadline("activation-2", kReplayDeadlineUnixMicros);
  ASSERT_TRUE(undatedReplay.ok()) << undatedReplay.status();
  EXPECT_TRUE(undatedReplay->replayed());
  EXPECT_FALSE(undatedReplay->has_deadline_unix_micros());
}

TEST_F(OpNetSubstratePromiseIntegrationTest, test_resolvePromiseNodeReportsStates) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();

  const auto [first, firstDelivery] = dequeueTask(consumer);
  const absl::StatusOr<MultiQueuePromiseResult> pending =
      resolve(consumer, rootId, 0, first.attempt_count());
  ASSERT_TRUE(pending.ok()) << pending.status();
  EXPECT_EQ(
      pending->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  EXPECT_EQ(pending->delivery_epoch(), 1u);
  EXPECT_FALSE(pending->cancelled());

  // After a redelivery the first handler's epoch is below the node's.
  ASSERT_TRUE(nodeClient_->nack(consumer, first.message_id()).ok());
  const auto [second, secondDelivery] = dequeueTask(consumer);
  const absl::StatusOr<MultiQueuePromiseResult> staleRead =
      resolve(consumer, rootId, 0, first.attempt_count());
  ASSERT_TRUE(staleRead.ok()) << staleRead.status();
  EXPECT_EQ(staleRead->delivery_epoch(), 2u);
  EXPECT_LT(first.attempt_count(), staleRead->delivery_epoch());

  ASSERT_TRUE(
      fulfill(consumer, rootId, 0, second.attempt_count(), "done").ok());
  const absl::StatusOr<MultiQueuePromiseResult> terminal =
      resolve(consumer, rootId, 0, second.attempt_count());
  ASSERT_TRUE(terminal.ok()) << terminal.status();
  EXPECT_EQ(
      terminal->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_TRUE(terminal->ready());

  const absl::StatusOr<MultiQueuePromiseResult> other =
      createPromise(consumer, "activation-2", 0);
  ASSERT_TRUE(other.ok()) << other.status();
  OpNetSubstrateCancelFutureRequest cancel;
  cancel.set_connection_id(consumer);
  cancel.set_root_id(other->root_id());
  cancel.set_reason("test");
  ASSERT_TRUE(nodeClient_->cancelFuture(cancel).ok());
  const absl::StatusOr<MultiQueuePromiseResult> cancelled =
      resolve(consumer, other->root_id(), 0, 0);
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  EXPECT_TRUE(cancelled->cancelled());
  EXPECT_EQ(
      cancelled->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED);
}

TEST_F(OpNetSubstratePromiseIntegrationTest, test_awaitFutureReturnsWhenRootBecomesReady) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();
  const auto [message, delivery] = dequeueTask(consumer);

  // The wait is far longer than the test allows; only the wake ends it early.
  constexpr int64_t kAwaitTimeoutMillis = 20000;
  const auto start = std::chrono::steady_clock::now();
  std::future<absl::StatusOr<MultiQueuePromiseResult>> waiting =
      std::async(std::launch::async, [this, &consumer, &rootId]() {
        return awaitFuture(consumer, rootId, kAwaitTimeoutMillis);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the root was ready";

  ASSERT_TRUE(
      fulfill(consumer, rootId, 0, message.attempt_count(), "value").ok());
  ASSERT_EQ(
      waiting.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "await was not woken by the fulfill";
  const absl::StatusOr<MultiQueuePromiseResult> answer = waiting.get();
  const auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_TRUE(answer->ready());
  EXPECT_EQ(
      answer->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_EQ(answer->outcome().inline_bytes(), "value");
  EXPECT_LT(elapsed, std::chrono::milliseconds(kAwaitTimeoutMillis / 2));
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_awaitFutureAnswersWithTheFailure) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();
  const auto [rootMessage, rootDelivery] = dequeueTask(consumer);

  OpNetSubstrateFailPromiseRequest fail;
  fail.set_connection_id(consumer);
  fail.set_root_id(rootId);
  fail.set_index(0);
  fail.set_epoch(rootMessage.attempt_count());
  fail.mutable_error()->set_inline_bytes("task failed");
  ASSERT_TRUE(nodeClient_->failPromise(fail).ok());

  const absl::StatusOr<MultiQueuePromiseResult> answer =
      awaitFuture(consumer, rootId, 1000);
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_TRUE(answer->ready());
  EXPECT_EQ(
      answer->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
  EXPECT_EQ(answer->outcome().inline_bytes(), "task failed");
  EXPECT_EQ(
      answer->outcome().error_kind(),
      state_machine::MultiQueuePromiseErrorKind::APPLICATION);
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_getPromiseNamespaceForNodeReturnsTheBoundNamespace) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});

  const absl::StatusOr<OpNetSubstrateManagerClient::PromiseNamespaceForNodeResponse>
      bound = managerClient_->getPromiseNamespaceForNode(
          std::string(kJobId), std::string(kNodeId1));
  ASSERT_TRUE(bound.ok()) << bound.status();
  EXPECT_EQ(bound->namespaceId, kNamespaceId1);
  EXPECT_EQ(bound->taskQueueId, taskQueueId);

  const absl::StatusOr<OpNetSubstrateManagerClient::PromiseNamespaceForNodeResponse>
      unbound = managerClient_->getPromiseNamespaceForNode(
          std::string(kJobId), std::string(kNodeId2));
  EXPECT_EQ(unbound.status().code(), absl::StatusCode::kNotFound)
      << unbound.status();
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_promiseMaintenanceTickReclaimsRetiredTerminalRoot) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();

  const auto [task, taskDelivery] = dequeueTask(consumer);
  ASSERT_TRUE(fulfill(consumer, rootId, 0, task.attempt_count(), "done").ok());
  ASSERT_TRUE(nodeClient_->ack(consumer, task.message_id()).ok());
  OpNetSubstrateRetireFutureRequest retire;
  retire.set_connection_id(consumer);
  retire.set_root_id(rootId);
  ASSERT_TRUE(nodeClient_->retireFuture(retire).ok());
  // Retired but not yet reclaimed: the root still resolves.
  const absl::StatusOr<MultiQueuePromiseResult> retired =
      resolve(consumer, rootId, 0, task.attempt_count());
  ASSERT_TRUE(retired.ok()) << retired.status();
  EXPECT_FALSE(retired->obsolete());

  const absl::StatusOr<uint64_t> reclaimed =
      adapter_->publishPromiseMaintenanceTick();
  ASSERT_TRUE(reclaimed.ok()) << reclaimed.status();
  EXPECT_EQ(*reclaimed, 1u);
  // A reclaimed root answers obsolete (Promise state design §8).
  const absl::StatusOr<MultiQueuePromiseResult> reclaimedRead =
      resolve(consumer, rootId, 0, task.attempt_count());
  ASSERT_TRUE(reclaimedRead.ok()) << reclaimedRead.status();
  EXPECT_TRUE(reclaimedRead->obsolete());
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_promiseMaintenanceTickReclaimsTasklessRootPastItsDeadline) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  // The adapter samples the server time from the wall clock for each tick,
  // so the deadlines are placed around now instead of waiting for one.
  const int64_t nowUnixMicros =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  constexpr int64_t kOneHourMicros = 3600LL * 1000000;
  const auto createTaskless = [&](absl::string_view activationId,
                                  absl::string_view taskSpec,
                                  int64_t deadlineUnixMicros) {
    OpNetSubstrateCreatePromiseRequest request;
    request.set_connection_id(consumer);
    request.set_activation_id(std::string(activationId));
    request.set_ordinal(0);
    request.set_task_spec(std::string(taskSpec));
    request.set_deadline_unix_micros(deadlineUnixMicros);
    return nodeClient_->createPromise(request);
  };
  const absl::StatusOr<MultiQueuePromiseResult> expired =
      createTaskless("expired", "", nowUnixMicros - 1);
  ASSERT_TRUE(expired.ok()) << expired.status();
  const absl::StatusOr<MultiQueuePromiseResult> live =
      createTaskless("live", "", nowUnixMicros + kOneHourMicros);
  ASSERT_TRUE(live.ok()) << live.status();
  const absl::StatusOr<MultiQueuePromiseResult> withTask =
      createTaskless("with-task", "root-task", nowUnixMicros - 1);
  ASSERT_TRUE(withTask.ok()) << withTask.status();

  // An await on the expired root is in progress when the tick lands. The wait
  // is far longer than the test allows; only the reclaim ends it early.
  constexpr int64_t kAwaitTimeoutMillis = 20000;
  const std::string expiredRootId = expired->root_id();
  std::future<absl::StatusOr<MultiQueuePromiseResult>> waiting =
      std::async(std::launch::async, [this, &consumer, &expiredRootId]() {
        return awaitFuture(consumer, expiredRootId, kAwaitTimeoutMillis);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the root was reclaimed";

  const absl::StatusOr<uint64_t> reclaimed =
      adapter_->publishPromiseMaintenanceTick();
  ASSERT_TRUE(reclaimed.ok()) << reclaimed.status();
  EXPECT_EQ(*reclaimed, 1u);
  ASSERT_EQ(
      waiting.wait_for(std::chrono::seconds(10)), std::future_status::ready)
      << "await was not woken by the reclaim";
  const absl::StatusOr<MultiQueuePromiseResult> answer = waiting.get();
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_TRUE(answer->obsolete());

  // A new await and a create of the same activation answer obsolete too.
  const absl::StatusOr<MultiQueuePromiseResult> lateAwait =
      awaitFuture(consumer, expiredRootId, 100);
  ASSERT_TRUE(lateAwait.ok()) << lateAwait.status();
  EXPECT_TRUE(lateAwait->obsolete());
  const absl::StatusOr<MultiQueuePromiseResult> recreated =
      createTaskless("expired", "", nowUnixMicros + kOneHourMicros);
  ASSERT_TRUE(recreated.ok()) << recreated.status();
  EXPECT_TRUE(recreated->obsolete());

  // The root before its deadline and the root with a task stay.
  for (const std::string& rootId : {live->root_id(), withTask->root_id()}) {
    const absl::StatusOr<MultiQueuePromiseResult> read =
        resolve(consumer, rootId, 0, 0);
    ASSERT_TRUE(read.ok()) << read.status();
    EXPECT_FALSE(read->obsolete());
  }
  const absl::StatusOr<uint64_t> nextTick =
      adapter_->publishPromiseMaintenanceTick();
  ASSERT_TRUE(nextTick.ok()) << nextTick.status();
  EXPECT_EQ(*nextTick, 0u);
}

TEST_F(OpNetSubstratePromiseIntegrationTest, test_awaitFutureTimesOutWithReadyFalse) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();

  const auto start = std::chrono::steady_clock::now();
  const absl::StatusOr<MultiQueuePromiseResult> answer =
      awaitFuture(consumer, created->root_id(), 300);
  const auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_FALSE(answer->ready());
  EXPECT_FALSE(answer->has_outcome());
  EXPECT_GE(elapsed, std::chrono::milliseconds(300));
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_connectionOutsideTheNamespaceCannotSeeItsRoots) {
  const std::string taskQueueId1 =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string taskQueueId2 =
      createNamespace(kNamespaceId2, {std::string(kNodeId2)});
  EXPECT_NE(taskQueueId1, taskQueueId2);
  const std::string consumer1 = addTaskConsumer(kNodeId1, taskQueueId1);
  const std::string consumer2 = addTaskConsumer(kNodeId2, taskQueueId2);

  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer1, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();

  // A node of another namespace gets NotFound for the root.
  const absl::StatusOr<MultiQueuePromiseResult> otherNamespace =
      resolve(consumer2, rootId, 0, 0);
  EXPECT_EQ(otherNamespace.status().code(), absl::StatusCode::kNotFound)
      << otherNamespace.status();
  const absl::StatusOr<MultiQueuePromiseResult> otherAwait =
      awaitFuture(consumer2, rootId, 100);
  EXPECT_EQ(otherAwait.status().code(), absl::StatusCode::kNotFound)
      << otherAwait.status();

  // A node in no namespace cannot consume the task queue, and no node can
  // produce to it.
  const absl::StatusOr<std::string> outsideConsumer = nodeClient_->addConsumer(
      std::string(kNodeId3),
      std::string(kJobId),
      taskQueueId1,
      std::string(kTaskPort),
      1,
      bindToken(std::string(kNodeId3), std::string(kJobId)));
  EXPECT_EQ(outsideConsumer.status().code(), absl::StatusCode::kFailedPrecondition)
      << outsideConsumer.status();
  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId1), std::string(kJobId), taskQueueId1, "producer-port", bindToken(std::string(kNodeId1), std::string(kJobId)));
  EXPECT_EQ(producer.status().code(), absl::StatusCode::kFailedPrecondition)
      << producer.status();

  // A second CreatePromiseNamespace adds a replacement node, which can then
  // consume the task queue and read the root.
  EXPECT_EQ(
      createNamespace(kNamespaceId1, {std::string(kNodeId3)}), taskQueueId1);
  const std::string replacement = addTaskConsumer(kNodeId3, taskQueueId1);
  const absl::StatusOr<MultiQueuePromiseResult> replacementRead =
      resolve(replacement, rootId, 0, 0);
  EXPECT_TRUE(replacementRead.ok()) << replacementRead.status();
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_awaitFutureWakesWhenDequeueDropsRootAtAttemptCap) {
  FLAGS_braft_opnet_state_machine_max_delivery_attempts = 2;
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();

  // The root task uses both of its attempts.
  const auto [firstMessage, firstDelivery] = dequeueTask(consumer);
  ASSERT_EQ(firstDelivery.root_id(), rootId);
  ASSERT_TRUE(nodeClient_->nack(consumer, firstMessage.message_id()).ok());
  const auto [secondMessage, secondDelivery] = dequeueTask(consumer);
  ASSERT_EQ(secondMessage.attempt_count(), 2u);
  ASSERT_TRUE(nodeClient_->nack(consumer, secondMessage.message_id()).ok());

  // The wait is far longer than the test allows; only the wake ends it early.
  constexpr int64_t kAwaitTimeoutMillis = 20000;
  const auto start = std::chrono::steady_clock::now();
  std::future<absl::StatusOr<MultiQueuePromiseResult>> waiting =
      std::async(std::launch::async, [this, &consumer, &rootId]() {
        return awaitFuture(consumer, rootId, kAwaitTimeoutMillis);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the root was dropped";

  // This dequeue drops the task at the attempt cap; the root fails in the
  // same entry. The queue is then empty.
  const absl::StatusOr<QueueMessage> afterDrop = nodeClient_->dequeue(consumer);
  EXPECT_FALSE(afterDrop.ok()) << "the dropped task was delivered again";
  ASSERT_EQ(
      waiting.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "await was not woken by the drop";
  const absl::StatusOr<MultiQueuePromiseResult> answer = waiting.get();
  const auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_TRUE(answer->ready());
  EXPECT_EQ(
      answer->node_state(),
      MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
  EXPECT_EQ(
      answer->outcome().error_kind(),
      state_machine::MultiQueuePromiseErrorKind::DROPPED);
  EXPECT_LT(elapsed, std::chrono::milliseconds(kAwaitTimeoutMillis / 2));
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_awaitFutureAnswersNotReadyAfterLeaderChange) {
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createPromise(consumer, "activation-1", 0);
  ASSERT_TRUE(created.ok()) << created.status();
  const std::string rootId = created->root_id();

  constexpr int64_t kAwaitTimeoutMillis = 20000;
  const auto start = std::chrono::steady_clock::now();
  std::future<absl::StatusOr<MultiQueuePromiseResult>> waiting =
      std::async(std::launch::async, [this, &consumer, &rootId]() {
        return awaitFuture(consumer, rootId, kAwaitTimeoutMillis);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the leader change";

  // Step down and lead again at once: the waiter may run only after this
  // replica leads again, and must still answer for the old leader epoch.
  executor_->setLeader(false);
  executor_->setLeader(true);
  ASSERT_EQ(
      waiting.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "await kept waiting after the leader change";
  const absl::StatusOr<MultiQueuePromiseResult> answer = waiting.get();
  const auto elapsed = std::chrono::steady_clock::now() - start;
  ASSERT_TRUE(answer.ok()) << answer.status();
  EXPECT_FALSE(answer->ready());
  EXPECT_EQ(answer->root_id(), rootId);
  EXPECT_LT(elapsed, std::chrono::milliseconds(kAwaitTimeoutMillis / 2));
}

TEST_F(
    OpNetSubstratePromiseIntegrationTest,
    test_promiseReadDuringApplySeesStateBeforeOrAfterTheEntry) {
  // One PromiseMaintenanceTick with no budget reclaims every retired settled
  // root of the namespace in one entry, in root id order. A read inside that
  // entry could see the lowest root reclaimed and the highest not yet. The
  // tick applies on another thread. Its apply is held at the start until this
  // thread has read both roots, so every round has a read that started while
  // the tick's apply was running; the reads after the release race the rest
  // of the apply. Each read takes the lowest root, then the highest, so a
  // highest root still live after the lowest was seen reclaimed means a read
  // ran inside the entry.
  const std::string taskQueueId =
      createNamespace(kNamespaceId1, {std::string(kNodeId1)});
  const std::string consumer = addTaskConsumer(kNodeId1, taskQueueId);
  // Restored however the test ends.
  // No tick budget, and tombstones that keep every root of a round, so the
  // lowest root reads obsolete, not unknown, once reclaimed.
  struct FlagOverride {
    uint32_t previousBudget =
        FLAGS_braft_opnet_state_machine_promise_maintenance_budget_per_tick;
    int32_t previousCapacity =
        FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity;
    FlagOverride() {
      FLAGS_braft_opnet_state_machine_promise_maintenance_budget_per_tick = 0;
      FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = 65536;
    }
    ~FlagOverride() {
      FLAGS_braft_opnet_state_machine_promise_maintenance_budget_per_tick =
          previousBudget;
      FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity =
          previousCapacity;
    }
  } flagOverride;
  constexpr int kRoundCount = 8;
  constexpr int kRootsPerRound = 8192;
  uint64_t readsDuringApply = 0;
  for (int round = 0; round < kRoundCount; ++round) {
    std::vector<std::string> rootIds;
    for (int ordinal = 0; ordinal < kRootsPerRound; ++ordinal) {
      // Task-less, so the root is settled at epoch 0 without a delivery.
      OpNetSubstrateCreatePromiseRequest create;
      create.set_connection_id(consumer);
      create.set_activation_id(absl::StrCat("activation-", round));
      create.set_ordinal(ordinal);
      const auto created = adapter_->createPromise(create);
      ASSERT_TRUE(created.ok()) << created.status();
      const std::string rootId = created->promise.root_id();
      OpNetSubstrateFulfillPromiseRequest fulfil;
      fulfil.set_connection_id(consumer);
      fulfil.set_root_id(rootId);
      fulfil.set_index(0);
      fulfil.set_epoch(0);
      fulfil.mutable_value()->set_inline_bytes("v");
      ASSERT_TRUE(adapter_->fulfillPromise(fulfil).ok());
      OpNetSubstrateRetireFutureRequest retire;
      retire.set_connection_id(consumer);
      retire.set_root_id(rootId);
      ASSERT_TRUE(adapter_->retireFuture(retire).ok());
      rootIds.push_back(rootId);
    }
    // Canonical lowercase UUID text sorts as the packed ids do.
    std::sort(rootIds.begin(), rootIds.end());
    const std::string lowest = rootIds.front();
    const std::string highest = rootIds.back();

    // Checks one read of the lowest and highest root: before the tick (both
    // live) or after it (both reclaimed), never between. Returns whether the
    // read saw the state after the entry.
    const auto readRoots = [this, &consumer, &lowest, &highest]()
        -> std::optional<bool> {
      const absl::StatusOr<MultiQueuePromiseResult> lowestRead =
          adapter_->readFuture(consumer, lowest);
      EXPECT_TRUE(lowestRead.ok()) << lowestRead.status();
      const absl::StatusOr<MultiQueuePromiseResult> highestRead =
          adapter_->readFuture(consumer, highest);
      EXPECT_TRUE(highestRead.ok()) << highestRead.status();
      if (!lowestRead.ok() || !highestRead.ok()) {
        return std::nullopt;
      }
      if (lowestRead->obsolete()) {
        EXPECT_TRUE(highestRead->obsolete())
            << "a read saw the lowest root reclaimed and the highest not yet";
      }
      return lowestRead->obsolete();
    };

    std::future<void> held = applyTracker_->holdNext(
        state_machine::MultiQueueCommand::kPromiseMaintenanceTick);
    std::atomic<bool> tickDone{false};
    std::future<absl::StatusOr<uint64_t>> ticking =
        std::async(std::launch::async, [this, &tickDone]() {
          absl::StatusOr<uint64_t> result =
              adapter_->publishPromiseMaintenanceTick();
          tickDone.store(true, std::memory_order_release);
          return result;
        });
    if (held.wait_for(ApplyTrackingStateMachine::kHoldGuard) !=
        std::future_status::ready) {
      // Let the tick finish so the async future does not block forever.
      applyTracker_->releaseHold();
      FAIL() << "the maintenance tick apply never started within "
             << ApplyTrackingStateMachine::kHoldGuard.count() << " s";
    }
    // The tick's apply is running and held: this read overlaps it.
    ASSERT_TRUE(applyTracker_->applyInProgress());
    ++readsDuringApply;
    const std::optional<bool> heldRead = readRoots();
    applyTracker_->releaseHold();
    ASSERT_TRUE(heldRead.has_value());
    // The hold sits before the entry reaches the state machine.
    EXPECT_FALSE(*heldRead) << "a read while the tick was held saw it applied";
    uint64_t beforeCount = *heldRead ? 0 : 1;
    uint64_t afterCount = *heldRead ? 1 : 0;
    while (!tickDone.load(std::memory_order_acquire)) {
      const std::optional<bool> sawAfter = readRoots();
      ASSERT_TRUE(sawAfter.has_value());
      ++(*sawAfter ? afterCount : beforeCount);
    }
    const absl::StatusOr<uint64_t> reclaimed = ticking.get();
    ASSERT_TRUE(reclaimed.ok()) << reclaimed.status();
    EXPECT_EQ(*reclaimed, static_cast<uint64_t>(kRootsPerRound));
    const std::optional<bool> finalRead = readRoots();
    ASSERT_TRUE(finalRead.has_value());
    EXPECT_TRUE(*finalRead) << "the roots are not reclaimed after the tick";
    ABSL_LOG(INFO) << "reads during tick round=" << round
                   << " before=" << beforeCount << " after=" << afterCount;
  }
  ABSL_LOG(INFO) << "reads started during an apply count=" << readsDuringApply;
  EXPECT_EQ(readsDuringApply, static_cast<uint64_t>(kRoundCount))
      << "a tick had no read during its apply, so the test checked nothing";
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
