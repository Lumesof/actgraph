// The leader's call deadlock detector (substrate design §15.2; dataflow model
// §7.5) over the substrate gRPC services. The adapter, state machine, crypto,
// gRPC services, clients and the waiter registry are the real ones; only Raft
// replication is the in-process fake. Tests drive the detector's ticks with
// their own clock, except the one that runs its real timer.

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_call_deadlock_detector.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using state_machine::MultiQueuePromiseErrorKind;
using state_machine::MultiQueuePromiseNodeState;
using state_machine::MultiQueuePromiseResult;
using state_machine::PromiseArena;
using state_machine::PromiseNamespaceKey;
using state_machine::QueueMessage;
using Clock = OpNetCallDeadlockDetector::Clock;

constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr int32_t kGracePeriodMillis = 2000;
constexpr std::chrono::milliseconds kGracePeriod(kGracePeriodMillis);
// Long enough that no await ends by itself while a test runs; tests end
// them through a leader change or by completing their root.
constexpr int64_t kAwaitTimeoutMillis = 30000;

constexpr absl::string_view kJobId = "10000000-0000-4000-8000-0000000000d1";
// X calls A.svc; A.h calls B.svc; B.g calls A.svc (dataflow model §7.5).
constexpr absl::string_view kXNodeId = "30000000-0000-4000-8000-0000000000d0";
constexpr absl::string_view kANodeId = "30000000-0000-4000-8000-0000000000da";
constexpr absl::string_view kBNodeId = "30000000-0000-4000-8000-0000000000db";
constexpr absl::string_view kXNamespaceId =
    "50000000-0000-4000-8000-0000000000d0";
constexpr absl::string_view kANamespaceId =
    "50000000-0000-4000-8000-0000000000da";
constexpr absl::string_view kBNamespaceId =
    "50000000-0000-4000-8000-0000000000db";
constexpr absl::string_view kServicePort = "svc";

PromiseNamespaceKey namespaceKey(absl::string_view namespaceId) {
  return PromiseNamespaceKey{
      .jobId = std::string(kJobId),
      .namespaceId = std::string(namespaceId),
  };
}

// The bindings of the three operators, each made with its node's token.
struct Bindings {
  std::string xCallsA;
  std::string aService;
  std::string aCallsB;
  std::string bService;
  std::string bCallsA;
};

// The cycle of dataflow model §7.5 before anyone awaits: X's call d0 is
// dequeued by A.h, A.h's call d1 by B.g, and B.g's call d2 is ready on A.svc,
// whose only slot d0 holds.
struct Cycle {
  QueueMessage d0;
  std::string callerRootAToB;   // Rc1, A.h's call
  std::string calleeRootAToB;   // Rs1
  QueueMessage d1;
  std::string callerRootBToA;   // Rc2, B.g's call
  std::string calleeRootBToA;   // Rs2, the starved call's callee root
  std::string d2MessageId;
};

class OpNetSubstrateCallDeadlockIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousGracePeriodMillis_ =
        FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis;
    previousCheckIntervalMillis_ =
        FLAGS_braft_opnet_substrate_call_deadlock_check_interval_millis;
    FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis =
        kGracePeriodMillis;

    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_call_deadlock_test_" + std::to_string(::getpid()) +
         "_" + std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    std::filesystem::remove(socketPath_);

    executor_ = std::make_unique<FakeReplicatedExecutor>();
    adapter_ =
        std::make_unique<OpNetSubstrateStateMachineAdapter>(executor_.get());
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
    executor_->setLeader(true);
    ASSERT_TRUE(adapter_->start().ok());

    managerService_ =
        std::make_unique<OpNetSubstrateManagerGrpcService>(adapter_.get());
    nodeService_ =
        std::make_unique<OpNetSubstrateNodeGrpcService>(adapter_.get());
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(target(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(target());
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(target());

    ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
    for (const auto& [namespaceId, nodeId] :
         {std::pair{kXNamespaceId, kXNodeId},
          std::pair{kANamespaceId, kANodeId},
          std::pair{kBNamespaceId, kBNodeId}}) {
      ASSERT_TRUE(
          managerClient_->createNodeId(std::string(nodeId), std::string(kJobId))
              .ok());
      const absl::StatusOr<std::string> taskQueueId =
          managerClient_->createPromiseNamespace(
              std::string(kJobId),
              std::string(namespaceId),
              {std::string(nodeId)},
              kPendingAckMaxDurationMillis);
      ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
    }
    // Two call links share A.svc's call queue.
    registerCallLink("x.ask->a.svc", kANamespaceId, kXNamespaceId);
    registerCallLink("a.callb->b.svc", kBNamespaceId, kANamespaceId);
    registerCallLink("b.calla->a.svc", kANamespaceId, kBNamespaceId);
    aServiceQueueId_ =
        PromiseArena::callQueueIdFor(namespaceKey(kANamespaceId), kServicePort);
    bServiceQueueId_ =
        PromiseArena::callQueueIdFor(namespaceKey(kBNamespaceId), kServicePort);

    // Each SERVICE port has one slot.
    bindings_.xCallsA = bindProducer(kXNodeId, aServiceQueueId_, "ask");
    bindings_.aService = bindConsumer(kANodeId, aServiceQueueId_, 1);
    bindings_.aCallsB = bindProducer(kANodeId, bServiceQueueId_, "callb");
    bindings_.bService = bindConsumer(kBNodeId, bServiceQueueId_, 1);
    bindings_.bCallsA = bindProducer(kBNodeId, aServiceQueueId_, "calla");
  }

  void TearDown() override {
    nodeService_->stopCallDeadlockDetector();
    nodeClient_.reset();
    managerClient_.reset();
    if (server_ != nullptr) {
      server_->Shutdown();
      server_.reset();
    }
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    std::filesystem::remove(socketPath_);
    FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis =
        previousGracePeriodMillis_;
    FLAGS_braft_opnet_substrate_call_deadlock_check_interval_millis =
        previousCheckIntervalMillis_;
  }

  std::string target() const { return "unix://" + socketPath_.string(); }

  void registerCallLink(
      absl::string_view callLink,
      absl::string_view calleeNamespaceId,
      absl::string_view producerNamespaceId) {
    const absl::Status registered = managerClient_->registerCallLink(
        std::string(kJobId),
        std::string(callLink),
        std::string(calleeNamespaceId),
        std::string(kServicePort),
        {std::string(producerNamespaceId)},
        kPendingAckMaxDurationMillis);
    ASSERT_TRUE(registered.ok()) << registered;
  }

  std::string tokenFor(absl::string_view nodeId) {
    const absl::StatusOr<std::string> token = managerClient_->getNodeBindToken(
        std::string(kJobId), std::string(nodeId));
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  std::string bindProducer(
      absl::string_view nodeId,
      const std::string& queueId,
      absl::string_view portName) {
    const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
        std::string(nodeId),
        std::string(kJobId),
        queueId,
        std::string(portName),
        tokenFor(nodeId));
    EXPECT_TRUE(producer.ok()) << producer.status();
    return producer.ok() ? *producer : "";
  }

  std::string bindConsumer(
      absl::string_view nodeId,
      const std::string& queueId,
      const int32_t maxConcurrency) {
    const absl::StatusOr<std::string> consumer = nodeClient_->addConsumer(
        std::string(nodeId),
        std::string(kJobId),
        queueId,
        std::string(kServicePort),
        maxConcurrency,
        tokenFor(nodeId));
    EXPECT_TRUE(consumer.ok()) << consumer.status();
    return consumer.ok() ? *consumer : "";
  }

  absl::StatusOr<MultiQueuePromiseResult> createCall(
      const std::string& connectionId,
      const std::string& activationId,
      absl::string_view request) {
    OpNetSubstrateCreateCallRequest createCall;
    createCall.set_connection_id(connectionId);
    createCall.set_activation_id(activationId);
    createCall.set_ordinal(0);
    createCall.set_request(std::string(request));
    return nodeClient_->createCall(createCall);
  }

  // Builds the cycle through the real data plane. Nobody awaits yet.
  Cycle buildCycle() {
    Cycle cycle;
    const absl::StatusOr<MultiQueuePromiseResult> xCall =
        createCall(bindings_.xCallsA, "x-activation", "x->a");
    EXPECT_TRUE(xCall.ok()) << xCall.status();
    const absl::StatusOr<QueueMessage> d0 =
        nodeClient_->dequeue(bindings_.aService);
    EXPECT_TRUE(d0.ok()) << d0.status();
    if (!d0.ok()) {
      return cycle;
    }
    cycle.d0 = *d0;

    // A.h, the handler of d0, calls B.svc.
    const absl::StatusOr<MultiQueuePromiseResult> aCall =
        createCall(bindings_.aCallsB, cycle.d0.message_id(), "a->b");
    EXPECT_TRUE(aCall.ok()) << aCall.status();
    cycle.callerRootAToB = aCall.ok() ? aCall->root_id() : "";
    cycle.calleeRootAToB = PromiseArena::serviceRootIdFor(
        namespaceKey(kBNamespaceId), cycle.callerRootAToB);
    const absl::StatusOr<QueueMessage> d1 =
        nodeClient_->dequeue(bindings_.bService);
    EXPECT_TRUE(d1.ok()) << d1.status();
    if (!d1.ok()) {
      return cycle;
    }
    cycle.d1 = *d1;

    // B.g, the handler of d1, calls A.svc: d2 is ready and A.svc is full.
    const absl::StatusOr<MultiQueuePromiseResult> bCall =
        createCall(bindings_.bCallsA, cycle.d1.message_id(), "b->a");
    EXPECT_TRUE(bCall.ok()) << bCall.status();
    cycle.callerRootBToA = bCall.ok() ? bCall->root_id() : "";
    cycle.calleeRootBToA = PromiseArena::serviceRootIdFor(
        namespaceKey(kANamespaceId), cycle.callerRootBToA);
    cycle.d2MessageId = PromiseArena::callDeliveryMessageId(cycle.calleeRootBToA);
    return cycle;
  }

  // A handler's await of its call's caller root, registered with its own
  // delivery as the awaiting one, as the sidecar sends it.
  std::future<absl::StatusOr<MultiQueuePromiseResult>> startAwait(
      const std::string& callConnectionId,
      const std::string& callerRootId,
      const std::string& handlerConsumerId,
      const std::string& handlerMessageId) {
    OpNetSubstrateAwaitFutureRequest await;
    await.set_connection_id(callConnectionId);
    await.set_root_id(callerRootId);
    await.set_timeout_millis(kAwaitTimeoutMillis);
    await.set_awaiting_connection_id(handlerConsumerId);
    await.set_awaiting_message_id(handlerMessageId);
    return std::async(std::launch::async, [this, await]() {
      return nodeClient_->awaitFuture(await);
    });
  }

  std::future<absl::StatusOr<MultiQueuePromiseResult>> startAwaitOfAH(
      const Cycle& cycle) {
    return startAwait(
        bindings_.aCallsB,
        cycle.callerRootAToB,
        bindings_.aService,
        cycle.d0.message_id());
  }

  std::future<absl::StatusOr<MultiQueuePromiseResult>> startAwaitOfBG(
      const Cycle& cycle) {
    return startAwait(
        bindings_.bCallsA,
        cycle.callerRootBToA,
        bindings_.bService,
        cycle.d1.message_id());
  }

  void waitForRegistrations(const size_t count) {
    const auto deadline = Clock::now() + std::chrono::seconds(5);
    while (nodeService_->awaitRegistrationsForTest().size() != count &&
           Clock::now() < deadline) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    ASSERT_EQ(nodeService_->awaitRegistrationsForTest().size(), count);
  }

  // A step-down wakes and drops every await (they answer ready=false); the
  // replica then leads again.
  void releaseAwaitsThroughLeaderChange() {
    executor_->setLeader(false);
    executor_->setLeader(true);
  }

  // The root's await answer, read straight from this replica's replicated
  // state: the test inspects state, so it works on a replica that no longer
  // leads, which the adapter's client read (behind the read barrier) refuses.
  MultiQueuePromiseResult readRoot(
      const std::string& connectionId,
      const std::string& rootId) {
    state_machine::MultiQueueAwaitFutureRequest request;
    request.set_connection_id(connectionId);
    request.set_root_id(rootId);
    const state_machine::MultiQueueResult read =
        adapter_->stateMachineForTest()->readFuture(request);
    EXPECT_EQ(read.code(), state_machine::MultiQueueResult::OK) << read.message();
    return read.promise();
  }

  // The starved call is still outstanding: its callee root pending and its
  // delivery ready in A.svc's call queue.
  void expectStarvedCallOutstanding(const Cycle& cycle) {
    EXPECT_FALSE(readRoot(bindings_.bCallsA, cycle.callerRootBToA).ready());
    bool found = false;
    for (const auto& delivery : adapter_->readCallWaitView().callDeliveries) {
      if (delivery.calleeRootId != cycle.calleeRootBToA) {
        continue;
      }
      found = true;
      EXPECT_TRUE(delivery.outstanding);
      EXPECT_FALSE(delivery.pendingConnectionId.has_value());
      EXPECT_EQ(delivery.messageId, cycle.d2MessageId);
    }
    EXPECT_TRUE(found);
  }

  static void expectFailedWith(
      const absl::StatusOr<MultiQueuePromiseResult>& result,
      const MultiQueuePromiseErrorKind kind) {
    ASSERT_TRUE(result.ok()) << result.status();
    EXPECT_TRUE(result->ready());
    EXPECT_EQ(
        result->node_state(),
        MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
    EXPECT_EQ(result->outcome().error_kind(), kind)
        << MultiQueuePromiseErrorKind_Name(result->outcome().error_kind());
  }

  std::filesystem::path socketPath_;
  int32_t previousGracePeriodMillis_ = 0;
  int32_t previousCheckIntervalMillis_ = 0;
  std::string aServiceQueueId_;
  std::string bServiceQueueId_;
  Bindings bindings_;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
};

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_twoOperatorCycleAbortsTheStarvedCallDeadlockAfterTheGracePeriod) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);

  const Clock::time_point start = Clock::now();
  EXPECT_TRUE(nodeService_->detectCallDeadlocks(start).empty());
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(
          start + kGracePeriod - std::chrono::milliseconds(1)),
      0u);
  expectStarvedCallOutstanding(cycle);

  // The victim is the starved, innermost call: d2's callee root.
  const std::vector<OpNetSubstrateNodeGrpcService::CallDeadlockVictim> victims =
      nodeService_->detectCallDeadlocks(start + kGracePeriod);
  ASSERT_EQ(victims.size(), 1u);
  EXPECT_EQ(victims[0].jobId, kJobId);
  EXPECT_EQ(victims[0].calleeNamespaceId, kANamespaceId);
  EXPECT_EQ(victims[0].calleeRootId, cycle.calleeRootBToA);
  EXPECT_EQ(nodeService_->abortDeadlockedCalls(victims), 1u);

  // B.g, the caller of the starved call, sees DEADLOCK.
  ASSERT_EQ(bAwait.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);
  // A.h's call is untouched until B.g's error reaches it.
  EXPECT_FALSE(readRoot(bindings_.aCallsB, cycle.callerRootAToB).ready());

  // B.g does not catch it, so B.svc's root fails DEADLOCK (dataflow model
  // §7.5), and A.h's await sees DEADLOCK.
  OpNetSubstrateFailPromiseRequest fail;
  fail.set_connection_id(bindings_.bService);
  fail.set_root_id(cycle.calleeRootAToB);
  fail.set_index(0);
  fail.set_epoch(cycle.d1.attempt_count());
  fail.mutable_error()->set_error_kind(MultiQueuePromiseErrorKind::DEADLOCK);
  fail.mutable_error()->set_error_type("CallDeadlockError");
  const absl::StatusOr<MultiQueuePromiseResult> failed =
      nodeClient_->failPromise(fail);
  ASSERT_TRUE(failed.ok()) << failed.status();
  ASSERT_EQ(aAwait.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  expectFailedWith(aAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);

  // Nothing is deadlocked any more.
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(start + 10 * kGracePeriod), 0u);
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aStarvedCallNackedBackToReadyIsAbortedButNotWhilePending) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const OpNetSubstrateNodeGrpcService::CallDeadlockVictim starved{
      .jobId = std::string(kJobId),
      .calleeNamespaceId = std::string(kANamespaceId),
      .calleeRootId = cycle.calleeRootBToA,
  };

  // d2 is handed out once (a consumer restart, say): while it is pending
  // the detector does not pick it, and an abort of it is refused.
  const absl::StatusOr<QueueMessage> d2 =
      nodeClient_->dequeue(bindings_.aService);
  ASSERT_TRUE(d2.ok()) << d2.status();
  ASSERT_EQ(d2->message_id(), cycle.d2MessageId);
  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);
  EXPECT_TRUE(nodeService_->detectCallDeadlocks(start + kGracePeriod).empty());
  EXPECT_EQ(nodeService_->abortDeadlockedCalls({starved}), 0u);
  EXPECT_FALSE(readRoot(bindings_.bCallsA, cycle.callerRootBToA).ready());

  // Nacked back to ready, it is starved again and is aborted, whatever its
  // delivery epoch.
  ASSERT_TRUE(nodeClient_->nack(bindings_.aService, d2->message_id()).ok());
  expectStarvedCallOutstanding(cycle);
  const Clock::time_point requeued = start + 2 * kGracePeriod;
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(requeued), 0u);
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(requeued + kGracePeriod), 1u);
  ASSERT_EQ(bAwait.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aFencedLeaderProposesNothingAndRestartsTheGracePeriod) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);

  // Fenced (substrate design §14.1): past the grace period, no victim and
  // no proposal.
  const size_t entriesBeforeFence = executor_->replicatedCommands().size();
  ASSERT_TRUE(adapter_->setMutationFence("hibernation-1", 1).ok());
  const size_t entriesWhileFenced = executor_->replicatedCommands().size();
  EXPECT_EQ(entriesWhileFenced, entriesBeforeFence + 1);
  EXPECT_TRUE(nodeService_->detectCallDeadlocks(start + kGracePeriod).empty());
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + 2 * kGracePeriod), 0u);
  EXPECT_EQ(executor_->replicatedCommands().size(), entriesWhileFenced);
  ASSERT_EQ(nodeService_->awaitRegistrationsForTest().size(), 2u);

  // Cleared: the call needs a full grace period again.
  ASSERT_TRUE(adapter_->clearMutationFence("hibernation-1", 1).ok());
  const Clock::time_point cleared = start + 3 * kGracePeriod;
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(cleared), 0u);
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(
          cleared + kGracePeriod - std::chrono::milliseconds(1)),
      0u);
  expectStarvedCallOutstanding(cycle);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(cleared + kGracePeriod), 1u);
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aSlotFreedWithinTheGracePeriodAbortsNothing) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);

  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);
  // A.svc's only slot is freed before the grace period ends.
  ASSERT_TRUE(nodeClient_->nack(bindings_.aService, cycle.d0.message_id()).ok());
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + kGracePeriod), 0u);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + 3 * kGracePeriod), 0u);
  expectStarvedCallOutstanding(cycle);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
  const absl::StatusOr<MultiQueuePromiseResult> bResult = bAwait.get();
  ASSERT_TRUE(bResult.ok()) << bResult.status();
  EXPECT_FALSE(bResult->ready());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aNonAwaitingHandlerOnTheChainPreventsTheAbort) {
  const Cycle cycle = buildCycle();
  // A.h awaits; B.g has made its call but is not awaiting it.
  auto aAwait = startAwaitOfAH(cycle);
  waitForRegistrations(1);

  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + kGracePeriod), 0u);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + 3 * kGracePeriod), 0u);
  expectStarvedCallOutstanding(cycle);

  // Once B.g awaits too, the same cycle is a deadlock.
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const Clock::time_point later = start + 4 * kGracePeriod;
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(later), 0u);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(later + kGracePeriod), 1u);
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aStaleProposalChangesNothing) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);

  const Clock::time_point start = Clock::now();
  EXPECT_TRUE(nodeService_->detectCallDeadlocks(start).empty());
  const std::vector<OpNetSubstrateNodeGrpcService::CallDeadlockVictim> victims =
      nodeService_->detectCallDeadlocks(start + kGracePeriod);
  ASSERT_EQ(victims.size(), 1u);
  ASSERT_EQ(victims[0].calleeRootId, cycle.calleeRootBToA);

  // Between detection and apply, B.g's call completes: B.g cancels it.
  OpNetSubstrateCancelFutureRequest cancel;
  cancel.set_connection_id(bindings_.bCallsA);
  cancel.set_root_id(cycle.callerRootBToA);
  cancel.set_reason("handler gave up");
  ASSERT_TRUE(nodeClient_->cancelFuture(cancel).ok());
  ASSERT_EQ(bAwait.wait_for(std::chrono::seconds(5)), std::future_status::ready);
  const absl::StatusOr<MultiQueuePromiseResult> cancelled = bAwait.get();
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  ASSERT_TRUE(cancelled->ready());
  const MultiQueuePromiseResult before =
      readRoot(bindings_.bCallsA, cycle.callerRootBToA);
  ASSERT_TRUE(before.ready());
  ASSERT_NE(before.outcome().error_kind(), MultiQueuePromiseErrorKind::DEADLOCK);

  // The stale proposal is applied, re-checked, and refused.
  EXPECT_EQ(nodeService_->abortDeadlockedCalls(victims), 0u);
  const MultiQueuePromiseResult after =
      readRoot(bindings_.bCallsA, cycle.callerRootBToA);
  EXPECT_EQ(after.SerializeAsString(), before.SerializeAsString());
  EXPECT_NE(after.outcome().error_kind(), MultiQueuePromiseErrorKind::DEADLOCK);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_aNewLeaderProposesNothingUntilHandlersRegisterAgain) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);

  // A new leader: no registrations; the open awaits end without an answer.
  releaseAwaitsThroughLeaderChange();
  EXPECT_FALSE(aAwait.get()->ready());
  EXPECT_FALSE(bAwait.get()->ready());
  EXPECT_TRUE(nodeService_->awaitRegistrationsForTest().empty());
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + kGracePeriod), 0u);
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + 3 * kGracePeriod), 0u);
  expectStarvedCallOutstanding(cycle);

  // The handlers register again on their next await slice, and the detector
  // starts timing.
  aAwait = startAwaitOfAH(cycle);
  bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const Clock::time_point registered = start + 4 * kGracePeriod;
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(registered), 0u);

  // Another leader change, with no tick between it and the next await
  // slice: the new leader keeps none of the old timer.
  releaseAwaitsThroughLeaderChange();
  static_cast<void>(aAwait.get());
  static_cast<void>(bAwait.get());
  aAwait = startAwaitOfAH(cycle);
  bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(registered + kGracePeriod), 0u);
  expectStarvedCallOutstanding(cycle);
  EXPECT_EQ(
      nodeService_->runCallDeadlockCheck(registered + 2 * kGracePeriod), 1u);
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_theDetectorNeverRunsOnAFollower) {
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);
  const Clock::time_point start = Clock::now();
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start), 0u);

  // This replica no longer leads, though its leader stop has not arrived:
  // the registrations are still there, and the detector does nothing.
  executor_->loseLeadershipBeforeLeaderStop();
  ASSERT_EQ(nodeService_->awaitRegistrationsForTest().size(), 2u);
  EXPECT_TRUE(nodeService_->detectCallDeadlocks(start + kGracePeriod).empty());
  EXPECT_TRUE(
      nodeService_->detectCallDeadlocks(start + 3 * kGracePeriod).empty());
  EXPECT_EQ(nodeService_->runCallDeadlockCheck(start + 4 * kGracePeriod), 0u);
  expectStarvedCallOutstanding(cycle);

  executor_->setLeader(true);
  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
  ASSERT_TRUE(bAwait.get().ok());
}

TEST_F(
    OpNetSubstrateCallDeadlockIntegrationTest,
    test_theTimerAbortsTheCycleOnItsOwn) {
  FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis = 300;
  FLAGS_braft_opnet_substrate_call_deadlock_check_interval_millis = 25;
  const Cycle cycle = buildCycle();
  auto aAwait = startAwaitOfAH(cycle);
  auto bAwait = startAwaitOfBG(cycle);
  waitForRegistrations(2);

  const Clock::time_point started = Clock::now();
  nodeService_->startCallDeadlockDetector();
  ASSERT_EQ(bAwait.wait_for(std::chrono::seconds(10)), std::future_status::ready);
  // Not before the grace period.
  EXPECT_GE(Clock::now() - started, std::chrono::milliseconds(300));
  expectFailedWith(bAwait.get(), MultiQueuePromiseErrorKind::DEADLOCK);
  nodeService_->stopCallDeadlockDetector();

  releaseAwaitsThroughLeaderChange();
  ASSERT_TRUE(aAwait.get().ok());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
