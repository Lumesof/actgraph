// The deadlock condition's slot and chain rules (substrate design §15.2) on
// call wait views shaped as the state machine builds them. The service-level
// behaviour, against the real state machine and waiter registry, is in
// opnet_substrate_call_deadlock_integration_test.

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_call_deadlock_detector.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using CallWaitView = state_machine::DeterministicMultiQueue::CallWaitView;
using QueueKey = state_machine::DeterministicMultiQueue::QueueKey;
using AwaitRegistration = OpNetCallDeadlockDetector::AwaitRegistration;

constexpr char kJobId[] = "job";
const QueueKey kServiceP{.jobId = kJobId, .queueId = "p"};
const QueueKey kServiceQ{.jobId = kJobId, .queueId = "q"};

CallWaitView::CallDelivery call(
    const std::string& name,
    const QueueKey& queueKey,
    std::optional<std::string> pendingConnectionId) {
  return CallWaitView::CallDelivery{
      .jobId = kJobId,
      .calleeNamespaceId = "callee-" + queueKey.queueId,
      .calleeRootId = "rs-" + name,
      .callerRootId = "rc-" + name,
      .messageId = "d-" + name,
      .callQueueKey = queueKey,
      .pendingConnectionId = std::move(pendingConnectionId),
      .outstanding = true,
  };
}

AwaitRegistration awaits(
    const std::string& connectionId,
    const std::string& deliveryName,
    const std::string& callName) {
  return AwaitRegistration{
      .rootId = "rc-" + callName,
      .awaitingConnectionId = connectionId,
      .awaitingMessageId = "d-" + deliveryName,
  };
}

// P has consumers p1 (two slots) and p2 (one slot); Q has consumer q1 (one
// slot). Handlers on p1 each call Q; q1's handler calls P with `ready`.
CallWaitView twoConsumerView() {
  CallWaitView view;
  view.callQueues = {
      {.queueKey = kServiceP,
       .consumers = {{.connectionId = "p1", .maxConcurrency = 2},
                     {.connectionId = "p2", .maxConcurrency = 1}}},
      {.queueKey = kServiceQ,
       .consumers = {{.connectionId = "q1", .maxConcurrency = 1}}},
  };
  view.callDeliveries = {
      call("h1", kServiceP, "p1"),
      call("h2", kServiceP, "p1"),
      call("toq", kServiceQ, "q1"),
      call("ready", kServiceP, std::nullopt),
  };
  return view;
}

std::vector<AwaitRegistration> chainRegistrations() {
  return {
      awaits("p1", "h1", "toq"),
      awaits("p1", "h2", "toq"),
      awaits("q1", "toq", "ready"),
  };
}

TEST(OpNetCallDeadlockDetectorTest, test_aFreeSlotOnAnyConsumerOfThePortIsNoDeadlock) {
  // p1's two slots are held by chains leading back; p2's slot is free.
  EXPECT_TRUE(OpNetCallDeadlockDetector::findDeadlockedCalls(
                  twoConsumerView(), chainRegistrations())
                  .empty());

  // p2's slot taken by a delivery whose handler awaits nothing.
  CallWaitView view = twoConsumerView();
  view.callDeliveries.push_back(call("idle", kServiceP, "p2"));
  EXPECT_TRUE(OpNetCallDeadlockDetector::findDeadlockedCalls(
                  view, chainRegistrations())
                  .empty());

  // ... and once its handler also waits on the chain, every slot is held.
  std::vector<AwaitRegistration> registrations = chainRegistrations();
  registrations.push_back(awaits("p2", "idle", "toq"));
  const std::vector<OpNetCallDeadlockDetector::Victim> victims =
      OpNetCallDeadlockDetector::findDeadlockedCalls(view, registrations);
  ASSERT_EQ(victims.size(), 1u);
  EXPECT_EQ(victims[0].calleeRootId, "rs-ready");
  EXPECT_EQ(victims[0].calleeNamespaceId, "callee-p");
}

TEST(OpNetCallDeadlockDetectorTest, test_aPortWithoutConsumersIsLeftToTheDeadline) {
  CallWaitView view;
  view.callQueues = {{.queueKey = kServiceP, .consumers = {}}};
  view.callDeliveries = {call("ready", kServiceP, std::nullopt)};
  EXPECT_TRUE(OpNetCallDeadlockDetector::findDeadlockedCalls(
                  view, {awaits("x", "y", "ready")})
                  .empty());
}

TEST(OpNetCallDeadlockDetectorTest, test_aCycleThatDoesNotReachTheReadyCallIsNoDeadlock) {
  // P's only slot is held by h, whose chain loops through Q back to h's own
  // call, never to `ready`.
  CallWaitView view;
  view.callQueues = {
      {.queueKey = kServiceP,
       .consumers = {{.connectionId = "p1", .maxConcurrency = 1}}},
      {.queueKey = kServiceQ,
       .consumers = {{.connectionId = "q1", .maxConcurrency = 1}}},
  };
  view.callDeliveries = {
      call("h", kServiceP, "p1"),
      call("toq", kServiceQ, "q1"),
      call("ready", kServiceP, std::nullopt),
  };
  // q1's handler awaits h's own caller root.
  const std::vector<AwaitRegistration> registrations = {
      awaits("p1", "h", "toq"),
      awaits("q1", "toq", "h"),
  };
  EXPECT_TRUE(OpNetCallDeadlockDetector::findDeadlockedCalls(view, registrations)
                  .empty());
}

TEST(OpNetCallDeadlockDetectorTest, test_theGracePeriodRestartsWhenTheConditionBreaks) {
  CallWaitView view = twoConsumerView();
  view.callDeliveries.push_back(call("idle", kServiceP, "p2"));
  std::vector<AwaitRegistration> registrations = chainRegistrations();
  registrations.push_back(awaits("p2", "idle", "toq"));
  const auto grace = std::chrono::milliseconds(100);
  const OpNetCallDeadlockDetector::Clock::time_point start{};

  OpNetCallDeadlockDetector detector;
  EXPECT_TRUE(detector.observe(view, registrations, start, grace).empty());
  EXPECT_EQ(detector.trackedCallCount(), 1u);
  // One tick without the condition forgets the call.
  EXPECT_TRUE(
      detector.observe(view, {}, start + grace / 2, grace).empty());
  EXPECT_EQ(detector.trackedCallCount(), 0u);
  EXPECT_TRUE(
      detector.observe(view, registrations, start + grace, grace).empty());
  EXPECT_EQ(
      detector.observe(view, registrations, start + 2 * grace, grace).size(),
      1u);
  EXPECT_EQ(detector.trackedCallCount(), 0u);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
