#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"

#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_pump.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_queue.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr char kConsumerA[] = "11111111-1111-4111-8111-111111111111";
constexpr char kConsumerB[] = "22222222-2222-4222-8222-222222222222";
constexpr char kMessageA[] = "33333333-3333-4333-8333-333333333333";
constexpr char kMessageB[] = "44444444-4444-4444-8444-444444444444";
constexpr char kMessageC[] = "55555555-5555-4555-8555-555555555555";

class FakeStreamClient final : public ISubstrateDataPlaneStreamClient {
 public:
  folly::coro::Task<absl::Status> co_start() override {
    ++startCount;
    co_return absl::OkStatus();
  }

  folly::coro::Task<void> co_shutdown() override {
    ++shutdownCount;
    co_return;
  }

  void cancelInFlightRequests() override {}

  uint64_t reconnectGeneration() const override { return 0; }

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId) override {
    (void)connectionId;
    (void)message;
    (void)requestId;
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t>) override {
    (void)connectionId;
    (void)requestId;
    ++dequeueAttempts;

    if (dequeueAttempts <= unavailableDequeueFailures) {
      co_return absl::UnavailableError("transient dequeue failure");
    }

    if (dequeueMessages.empty()) {
      co_return absl::NotFoundError("no message queued in fake client");
    }
    state_machine::QueueMessage next = dequeueMessages.front();
    dequeueMessages.erase(dequeueMessages.begin());
    co_return next;
  }

  folly::coro::Task<absl::Status> co_scatter(
      const std::string& scattererHandle,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      const int64_t timeoutMillisOverride,
      const std::string& requestId) override {
    (void)scattererHandle;
    (void)subportMessages;
    (void)masterMessageContext;
    (void)timeoutMillisOverride;
    (void)requestId;
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string& gathererHandle,
      const std::string& requestId,
      const std::optional<uint64_t>) override {
    (void)gathererHandle;
    (void)requestId;
    co_return absl::NotFoundError("no gather delivery queued in fake client");
  }

  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)requestId;
    ackedPairs.push_back(connectionId + "|" + messageId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)requestId;
    extendedPairs.push_back(connectionId + "|" + messageId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)requestId;
    nackedPairs.push_back(connectionId + "|" + messageId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<std::chrono::steady_clock::time_point> deadline) override {
    (void)requestId;
    nackAllConnections.push_back(connectionId);
    nackAllDeadlines.push_back(deadline);
    if (onNackAll) {
      onNackAll(connectionId);
    }
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest&,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
  co_kvOperation(
      const substrate::OpNetSubstrateDataPlaneRequest&,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  int unavailableDequeueFailures = 0;
  int dequeueAttempts = 0;
  int startCount = 0;
  int shutdownCount = 0;
  std::vector<state_machine::QueueMessage> dequeueMessages;
  std::vector<std::string> ackedPairs;
  std::vector<std::string> extendedPairs;
  std::vector<std::string> nackedPairs;
  std::vector<std::string> nackAllConnections;
  std::vector<std::optional<std::chrono::steady_clock::time_point>> nackAllDeadlines;
  // Runs inside co_nackAll, after the substrate applied it.
  std::function<void(const std::string&)> onNackAll;
};

TEST(DeliveryBufferTest, enforcesBufferBounds) {
  DeliveryBuffer buffer;

  BufferedDelivery first;
  first.consumerHandle = kConsumerA;
  first.message.set_message_id(kMessageA);
  first.message.set_payload("payload-a");

  BufferedDelivery second;
  second.consumerHandle = kConsumerA;
  second.message.set_message_id(kMessageB);
  second.message.set_payload("payload-b");

  EXPECT_TRUE(buffer.push(std::move(first)).ok());
  const absl::Status secondPush = buffer.push(std::move(second));
  EXPECT_EQ(secondPush.code(), absl::StatusCode::kResourceExhausted);
}

// Sidecar design §8.4: what the pump queued while the operator is away is
// taken out for a nack; it can no longer be popped, and the buffer has room.
TEST(DeliveryBufferTest, test_takeQueuedForConsumerRemovesOnlyThatConsumersQueuedDeliveries) {
  DeliveryBuffer buffer;
  BufferedDelivery queued;
  queued.consumerHandle = kConsumerA;
  queued.message.set_message_id(kMessageA);
  ASSERT_TRUE(buffer.push(std::move(queued)).ok());

  EXPECT_TRUE(buffer.takeQueuedForConsumer(kConsumerB).empty());
  EXPECT_EQ(buffer.queuedSize(), 1u);

  const std::vector<BufferedDelivery> taken = buffer.takeQueuedForConsumer(kConsumerA);
  ASSERT_EQ(taken.size(), 1u);
  EXPECT_EQ(taken[0].message.message_id(), kMessageA);
  EXPECT_EQ(buffer.queuedSize(), 0u);
  EXPECT_FALSE(buffer.pop().ok());
  EXPECT_FALSE(buffer.isInFlight(kConsumerA, kMessageA));
}

TEST(DeliveryBufferTest, blocksBehindHeadUntilAckOrNack) {
  DeliveryBuffer buffer;

  BufferedDelivery first;
  first.consumerHandle = kConsumerA;
  first.message.set_message_id(kMessageA);
  first.message.set_payload("payload-a");
  ASSERT_TRUE(buffer.push(std::move(first)).ok());

  const absl::StatusOr<BufferedDelivery> poppedFirst = buffer.pop();
  ASSERT_TRUE(poppedFirst.ok()) << poppedFirst.status();
  EXPECT_EQ(poppedFirst->message.message_id(), kMessageA);

  BufferedDelivery second;
  second.consumerHandle = kConsumerA;
  second.message.set_message_id(kMessageB);
  second.message.set_payload("payload-b");
  ASSERT_TRUE(buffer.push(std::move(second)).ok());

  const absl::StatusOr<BufferedDelivery> blockedPop = buffer.pop();
  ASSERT_FALSE(blockedPop.ok());
  EXPECT_EQ(blockedPop.status().code(), absl::StatusCode::kFailedPrecondition);

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());

  const absl::StatusOr<BufferedDelivery> poppedSecond = buffer.pop();
  ASSERT_TRUE(poppedSecond.ok()) << poppedSecond.status();
  EXPECT_EQ(poppedSecond->message.message_id(), kMessageB);
}

// Sidecar design §13.1: a call whose lease ran out while its handler runs is
// requeued and can be dequeued again at a new epoch on the same SERVICE
// consumer. Both deliveries are in flight, so they take two slots.
TEST(DeliveryBufferTest, countsAMessageRedeliveredAtANewEpochAsASecondSlot) {
  DeliveryBuffer buffer(2);
  const auto pushAndPop = [&buffer](
                              const std::string& messageId,
                              const uint32_t attemptCount) -> absl::StatusOr<BufferedDelivery> {
    BufferedDelivery delivery;
    delivery.consumerHandle = kConsumerA;
    delivery.message.set_message_id(messageId);
    delivery.message.set_attempt_count(attemptCount);
    const absl::Status pushed = buffer.push(std::move(delivery));
    if (!pushed.ok()) {
      return pushed;
    }
    return buffer.pop();
  };

  ASSERT_TRUE(pushAndPop(kMessageA, 1).ok());
  ASSERT_TRUE(pushAndPop(kMessageA, 2).ok());
  EXPECT_EQ(buffer.inFlightSizeForConsumer(kConsumerA), 2u);
  EXPECT_EQ(buffer.inFlightSize(), 2u);

  // A third, distinct delivery is refused until one of the two completes.
  const absl::StatusOr<BufferedDelivery> blocked = pushAndPop(kMessageB, 1);
  ASSERT_FALSE(blocked.ok());
  EXPECT_EQ(blocked.status().code(), absl::StatusCode::kFailedPrecondition);

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  EXPECT_TRUE(buffer.isInFlight(kConsumerA, kMessageA));
  const absl::StatusOr<BufferedDelivery> third = buffer.pop();
  ASSERT_TRUE(third.ok()) << third.status();
  EXPECT_EQ(third->message.message_id(), kMessageB);

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  EXPECT_FALSE(buffer.isInFlight(kConsumerA, kMessageA));
  EXPECT_EQ(buffer.markCompleted(kConsumerA, kMessageA).code(), absl::StatusCode::kNotFound);
  EXPECT_EQ(buffer.inFlightSizeForConsumer(kConsumerA), 1u);
}

TEST(DeliveryBufferTest, isInFlightBetweenPopAndMarkCompleted) {
  DeliveryBuffer buffer;

  BufferedDelivery delivery;
  delivery.consumerHandle = kConsumerA;
  delivery.message.set_message_id(kMessageA);
  delivery.message.set_payload("payload-a");
  ASSERT_TRUE(buffer.push(std::move(delivery)).ok());
  EXPECT_FALSE(buffer.isInFlight(kConsumerA, kMessageA));

  const absl::StatusOr<BufferedDelivery> popped = buffer.pop();
  ASSERT_TRUE(popped.ok()) << popped.status();
  EXPECT_TRUE(buffer.isInFlight(kConsumerA, kMessageA));
  EXPECT_FALSE(buffer.isInFlight(kConsumerA, kMessageB));
  EXPECT_FALSE(buffer.isInFlight(kConsumerB, kMessageA));

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  EXPECT_FALSE(buffer.isInFlight(kConsumerA, kMessageA));
}

TEST(DeliveryBufferTest, waitForIdleUnblocksAfterMarkCompleted) {
  DeliveryBuffer buffer;

  BufferedDelivery first;
  first.consumerHandle = kConsumerA;
  first.message.set_message_id(kMessageA);
  first.message.set_payload("payload-a");
  ASSERT_TRUE(buffer.push(std::move(first)).ok());

  std::atomic<bool> waitFinished = false;
  absl::Status waitStatus = absl::UnknownError("not-set");
  std::thread waiter([&]() {
    waitStatus = folly::coro::blockingWait(buffer.co_waitForIdle());
    waitFinished.store(true);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(waitFinished.load());

  // Popping moves the delivery in flight; the buffer is still busy.
  const absl::StatusOr<BufferedDelivery> popped = buffer.pop();
  ASSERT_TRUE(popped.ok()) << popped.status();
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  EXPECT_FALSE(waitFinished.load());

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  waiter.join();
  EXPECT_TRUE(waitStatus.ok()) << waitStatus;
}

TEST(DeliveryBufferTest, waitForIdleReturnsCancelledAfterShutdownWaiters) {
  DeliveryBuffer buffer;

  BufferedDelivery first;
  first.consumerHandle = kConsumerA;
  first.message.set_message_id(kMessageA);
  first.message.set_payload("payload-a");
  ASSERT_TRUE(buffer.push(std::move(first)).ok());
  ASSERT_TRUE(buffer.pop().ok());

  absl::Status waitStatus = absl::UnknownError("not-set");
  std::thread waiter([&]() {
    waitStatus = folly::coro::blockingWait(buffer.co_waitForIdle());
  });
  std::this_thread::sleep_for(std::chrono::milliseconds(20));
  buffer.shutdownWaiters();
  waiter.join();
  EXPECT_EQ(waitStatus.code(), absl::StatusCode::kCancelled) << waitStatus;
}

TEST(AckRouterTest, handleStreamResetRoutesNackAllForImpactedConsumers) {
  auto fakeClient = std::make_shared<FakeStreamClient>();
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:7000",
      "",
      [fakeClient](const std::string& target, const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        (void)target;
        (void)caCertPath;
        return fakeClient;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  DeliveryBuffer buffer;

  BufferedDelivery queuedA;
  queuedA.consumerHandle = kConsumerA;
  queuedA.message.set_message_id(kMessageA);
  queuedA.message.set_payload("qa");
  ASSERT_TRUE(buffer.push(std::move(queuedA)).ok());
  ASSERT_TRUE(buffer.pop().ok());

  BufferedDelivery queuedB;
  queuedB.consumerHandle = kConsumerB;
  queuedB.message.set_message_id(kMessageB);
  queuedB.message.set_payload("qb");
  ASSERT_TRUE(buffer.push(std::move(queuedB)).ok());

  AckRouter router(&session, &buffer);
  const absl::Status status = folly::coro::blockingWait(
      router.co_handleStreamReset({kConsumerA, kConsumerB, kConsumerA}));
  EXPECT_TRUE(status.ok()) << status;

  EXPECT_EQ(fakeClient->nackAllConnections.size(), 2);
  EXPECT_EQ(buffer.queuedSize(), 0);
  EXPECT_EQ(buffer.inFlightSize(), 0);

  folly::coro::blockingWait(session.co_shutdown());
}

// A dequeue parked on the substrate is answered with the delivery a reset's
// nackAll just released, and the pump pushes it while the reset is still
// between that nackAll and dropping what the nackAll released. That delivery
// is a new hand-out the nackAll does not cover: it is nacked, not dropped from
// the buffer, or the substrate holds it for this consumer until its lease
// runs out.
TEST(AckRouterTest, test_nackAllNacksADeliveryPushedAfterItInsteadOfDroppingIt) {
  auto fakeClient = std::make_shared<FakeStreamClient>();
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:7000",
      "",
      [fakeClient](const std::string&, const std::string&)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        return fakeClient;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  DeliveryBuffer buffer(2);
  // A, held by the operator, is what the nackAll releases.
  BufferedDelivery held;
  held.consumerHandle = kConsumerA;
  held.message.set_message_id(kMessageA);
  ASSERT_TRUE(buffer.push(std::move(held)).ok());
  ASSERT_TRUE(buffer.pop().ok());
  // The parked dequeue's answer, pushed once the nackAll has applied.
  fakeClient->onNackAll = [&buffer](const std::string& connectionId) {
    BufferedDelivery redelivered;
    redelivered.consumerHandle = connectionId;
    redelivered.message.set_message_id(kMessageA);
    redelivered.message.set_attempt_count(2);
    ASSERT_TRUE(buffer.push(std::move(redelivered)).ok());
  };

  AckRouter router(&session, &buffer);
  const absl::Status status =
      folly::coro::blockingWait(router.co_routeNackAll(kConsumerA));
  EXPECT_TRUE(status.ok()) << status;

  EXPECT_EQ(
      fakeClient->nackedPairs,
      std::vector<std::string>{std::string(kConsumerA) + "|" + kMessageA})
      << "the delivery pushed after the nackAll was dropped without a nack";
  EXPECT_EQ(buffer.queuedSize(), 0u);
  EXPECT_EQ(buffer.inFlightSize(), 0u);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(AckRouterTest, routeExtendAckForwardsToSession) {
  auto fakeClient = std::make_shared<FakeStreamClient>();
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:7002",
      "",
      [fakeClient](const std::string& target, const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        (void)target;
        (void)caCertPath;
        return fakeClient;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  DeliveryBuffer buffer;
  BufferedDelivery delivery;
  delivery.consumerHandle = kConsumerA;
  delivery.message.set_message_id(kMessageA);
  delivery.message.set_payload("running");
  ASSERT_TRUE(buffer.push(std::move(delivery)).ok());
  const absl::StatusOr<BufferedDelivery> popped = buffer.pop();
  ASSERT_TRUE(popped.ok()) << popped.status();
  ASSERT_EQ(buffer.inFlightSizeForConsumer(kConsumerA), 1);

  AckRouter router(&session, &buffer);
  const absl::Status status = folly::coro::blockingWait(
      router.co_routeExtendAck(kConsumerA, kMessageA));
  EXPECT_TRUE(status.ok()) << status;

  ASSERT_EQ(fakeClient->extendedPairs.size(), 1);
  EXPECT_EQ(
      fakeClient->extendedPairs[0],
      std::string(kConsumerA) + "|" + kMessageA);
  EXPECT_TRUE(fakeClient->ackedPairs.empty());
  EXPECT_TRUE(fakeClient->nackedPairs.empty());
  // The delivery is still in flight: an extend does not complete it.
  EXPECT_EQ(buffer.inFlightSizeForConsumer(kConsumerA), 1);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(DeliveryPumpTest, retriesRetryableDequeueFailures) {
  auto fakeClient = std::make_shared<FakeStreamClient>();
  fakeClient->unavailableDequeueFailures = 2;

  state_machine::QueueMessage dequeued;
  dequeued.set_message_id(kMessageA);
  dequeued.set_payload("delivery");
  fakeClient->dequeueMessages.push_back(dequeued);

  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:7001",
      "",
      [fakeClient](const std::string& target, const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        (void)target;
        (void)caCertPath;
        return fakeClient;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  const absl::Status pumpStatus = folly::coro::blockingWait(
      pump.co_pumpConsumerWithRetry(kConsumerA, 3));
  EXPECT_TRUE(pumpStatus.ok()) << pumpStatus;
  EXPECT_EQ(fakeClient->dequeueAttempts, 3);
  EXPECT_EQ(buffer.queuedSize(), 1);

  const absl::StatusOr<ConsumerDeliveryPumpState> state =
      pump.getConsumerState(kConsumerA);
  ASSERT_TRUE(state.ok()) << state.status();
  EXPECT_EQ(state->dequeueSuccessCount, 1);
  // Each failed dequeue attempt is counted at pump level.
  EXPECT_EQ(state->dequeueFailureCount, 2);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(DeliveryPumpTest, doesNotDequeueWhileDeliveryInFlight) {
  auto fakeClient = std::make_shared<FakeStreamClient>();
  state_machine::QueueMessage waiting;
  waiting.set_message_id(kMessageB);
  waiting.set_payload("waiting");
  fakeClient->dequeueMessages.push_back(waiting);

  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:7003",
      "",
      [fakeClient](const std::string& target, const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        (void)target;
        (void)caCertPath;
        return fakeClient;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  DeliveryBuffer buffer;
  BufferedDelivery running;
  running.consumerHandle = kConsumerA;
  running.message.set_message_id(kMessageA);
  running.message.set_payload("running");
  ASSERT_TRUE(buffer.push(std::move(running)).ok());
  ASSERT_TRUE(buffer.pop().ok());

  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  std::atomic<bool> pumpFinished = false;
  absl::Status pumpStatus = absl::UnknownError("not-set");
  std::thread pumpThread([&]() {
    pumpStatus = folly::coro::blockingWait(
        pump.co_pumpConsumerWithRetry(kConsumerA, 3));
    pumpFinished.store(true);
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  EXPECT_FALSE(pumpFinished.load());
  EXPECT_EQ(fakeClient->dequeueAttempts, 0);
  EXPECT_EQ(buffer.queuedSize(), 0);

  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  pumpThread.join();
  EXPECT_TRUE(pumpStatus.ok()) << pumpStatus;
  EXPECT_EQ(fakeClient->dequeueAttempts, 1);
  EXPECT_EQ(buffer.queuedSize(), 1);

  folly::coro::blockingWait(session.co_shutdown());
}

// Bounds each blocking pump call so a regression fails the test instead of
// hanging until the Bazel timeout. Not a timing assertion: every call here
// returns in milliseconds when it works.
constexpr auto kHangGuard = std::chrono::seconds(60);

template <typename Fn>
auto runWithHangGuard(const char* what, Fn fn) -> decltype(fn()) {
  std::packaged_task<decltype(fn())()> task(std::move(fn));
  auto future = task.get_future();
  std::thread worker(std::move(task));
  if (future.wait_for(kHangGuard) != std::future_status::ready) {
    ADD_FAILURE() << what << " did not return within the hang guard";
    std::abort();
  }
  worker.join();
  return future.get();
}

// Polls `condition` until it holds, bounded by the hang guard. A gate, not a
// timing assertion: the condition is what the test waits for.
bool waitUntil(const std::function<bool()>& condition) {
  const auto deadline = std::chrono::steady_clock::now() + kHangGuard;
  while (std::chrono::steady_clock::now() < deadline) {
    if (condition()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  return false;
}

/**
 * Data-plane transport fake over the substrate's real DeterministicQueue, the
 * queue whose nackAll and auto-nack the substrate replicates.
 *
 * Substrate time is the test's and never advances, so the auto-nack at the end
 * of an ack window can never return a message here: a message that comes back
 * came back through nackAll or nack.
 *
 * With `loseNextDequeueReply`, the next dequeue is applied and its reply is
 * lost with the stream; the client reconnects (the reconnect generation goes
 * up) and, as OpNetSubstrateNodeStreamClient's `_co_withRedirects` does after
 * a transport failure, sends the dequeue again, unless the caller asked for
 * it to be sent only on the old generation: then it returns ABORTED
 * (isStreamReconnectedBeforeSend) instead. A dequeue whose generation is
 * already stale is refused the same way before it reaches the queue.
 */
class SubstrateQueueStreamClient final : public ISubstrateDataPlaneStreamClient {
 public:
  explicit SubstrateQueueStreamClient(const int64_t ackWindowMillis)
      : queue_(ackWindowMillis, "delivery-pump-test") {}

  absl::Status enqueue(const std::string& messageId) {
    std::lock_guard<std::mutex> lock(mutex_);
    state_machine::DeterministicQueue::Message message;
    message.messageId = messageId;
    message.payload = "payload";
    return queue_.enqueue(message);
  }

  std::optional<std::string> pendingConnectionId(const std::string& messageId) {
    std::lock_guard<std::mutex> lock(mutex_);
    return queue_.pendingConnectionId(messageId);
  }

  size_t nackAllCount() {
    std::lock_guard<std::mutex> lock(mutex_);
    return nackAllConnections.size();
  }

  void reconnect() { generation_.fetch_add(1); }

  folly::coro::Task<absl::Status> co_start() override { co_return absl::OkStatus(); }

  folly::coro::Task<void> co_shutdown() override { co_return; }

  void cancelInFlightRequests() override {}

  uint64_t reconnectGeneration() const override { return generation_.load(); }

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string&,
      const state_machine::QueueMessage&,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string&,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    std::lock_guard<std::mutex> lock(mutex_);
    const auto staleGeneration = [this, sendOnlyOnGeneration]() {
      return sendOnlyOnGeneration.has_value() &&
          *sendOnlyOnGeneration != generation_.load();
    };
    if (staleGeneration()) {
      calls.push_back("dequeue not sent: stream reconnected");
      co_return reconnectedBeforeSend();
    }
    const absl::StatusOr<uint64_t> expired = queue_.nackExpired(kNowMicros, nullptr);
    if (!expired.ok()) {
      co_return expired.status();
    }
    absl::StatusOr<state_machine::DeterministicQueue::Message> dequeued =
        queue_.dequeue(connectionId, kNowMicros, 0, nullptr);
    if (dequeued.ok() && loseNextDequeueReply) {
      loseNextDequeueReply = false;
      lostReplyMessageIds.push_back(dequeued->messageId);
      calls.push_back("dequeue " + dequeued->messageId + " reply lost");
      generation_.fetch_add(1);
      if (staleGeneration()) {
        calls.push_back("dequeue not sent: stream reconnected");
        co_return reconnectedBeforeSend();
      }
      dequeued = queue_.dequeue(connectionId, kNowMicros, 0, nullptr);
    }
    calls.push_back(
        dequeued.ok() ? "dequeue " + dequeued->messageId
                      : "dequeue " + dequeued.status().ToString());
    if (!dequeued.ok()) {
      co_return dequeued.status();
    }
    state_machine::QueueMessage message;
    message.set_message_id(dequeued->messageId);
    message.set_payload(dequeued->payload);
    message.set_attempt_count(dequeued->attemptCount);
    co_return message;
  }

  folly::coro::Task<absl::Status> co_scatter(
      const std::string&,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&,
      const state_machine::QueueMessage&,
      const int64_t,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  // A gather is modelled as a dequeue of the same queue, with the same lost
  // reply and generation handling; its gather_message_id is the message id.
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    const absl::StatusOr<state_machine::QueueMessage> dequeued =
        co_await co_dequeue(connectionId, requestId, sendOnlyOnGeneration);
    if (!dequeued.ok()) {
      co_return dequeued.status();
    }
    substrate::OpNetSubstrateGatherDelivery delivery;
    delivery.set_gather_message_id(dequeued->message_id());
    co_return delivery;
  }

  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    co_return queue_.ack(connectionId, messageId);
  }

  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    co_return queue_.extendAck(connectionId, messageId, kNowMicros);
  }

  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string&) override {
    std::lock_guard<std::mutex> lock(mutex_);
    co_return queue_.nack(connectionId, messageId);
  }

  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string&,
      const std::optional<std::chrono::steady_clock::time_point>) override {
    if (onNackAll) {
      onNackAll(connectionId);
    }
    std::lock_guard<std::mutex> lock(mutex_);
    if (!nackAllFailures.empty()) {
      // Refused before it reaches the queue, as a broken stream refuses it.
      const absl::Status failure = nackAllFailures.front();
      nackAllFailures.erase(nackAllFailures.begin());
      calls.push_back("nackAll " + failure.ToString());
      co_return failure;
    }
    nackAllConnections.push_back(connectionId);
    calls.push_back("nackAll OK");
    co_return queue_.nackAll(connectionId);
  }

  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest&,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
  co_kvOperation(
      const substrate::OpNetSubstrateDataPlaneRequest&,
      const std::string&) override {
    co_return absl::UnimplementedError("not used by this test");
  }

  bool loseNextDequeueReply = false;
  std::vector<std::string> lostReplyMessageIds;
  std::vector<std::string> nackAllConnections;
  std::function<void(const std::string&)> onNackAll;
  // Statuses the next nackAll calls return, in order, without reaching the
  // queue.
  std::vector<absl::Status> nackAllFailures;
  // Every dequeue and nackAll, in order, with its result.
  std::vector<std::string> calls;

 private:
  static constexpr int64_t kNowMicros = 1'700'000'000'000'000;

  static absl::Status reconnectedBeforeSend() {
    return absl::AbortedError(
        std::string(substrate::internal::kStreamReconnectedBeforeSendPrefix) +
        ": dequeue");
  }

  std::mutex mutex_;
  state_machine::DeterministicQueue queue_;
  std::atomic<uint64_t> generation_{0};
};

// One ack window of a short substrate configuration. Substrate time never
// advances in these tests, so a redelivery cannot come from the window ending.
constexpr int64_t kShortAckWindowMillis = 1000;

OpNetSubstrateDataPlaneSession::StreamClientFactory factoryFor(
    const std::shared_ptr<SubstrateQueueStreamClient>& client) {
  return [client](const std::string&, const std::string&)
             -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
    return client;
  };
}

TEST(DeliveryPumpReconnectTest, lostDequeueReplyIsRedeliveredAfterReconnect) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());
  ASSERT_TRUE(client->enqueue(kMessageB).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7010", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  // The stream breaks under the first dequeue: message A is handed to the
  // consumer on the substrate but its reply is lost. The dequeue is not sent
  // again on the new stream; the same pump releases A first, so A comes back
  // now, with no substrate time passing, instead of after its ack window.
  client->loseNextDequeueReply = true;
  const absl::Status firstPump = runWithHangGuard("first pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  ASSERT_EQ(client->lostReplyMessageIds, std::vector<std::string>{kMessageA});
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{
          std::string("dequeue ") + kMessageA + " reply lost",
          "dequeue not sent: stream reconnected",
          "nackAll OK",
          std::string("dequeue ") + kMessageA}));
  EXPECT_EQ(client->nackAllConnections, std::vector<std::string>{kConsumerA});
  const absl::StatusOr<BufferedDelivery> handedA = buffer.pop();
  ASSERT_TRUE(handedA.ok()) << handedA.status();
  EXPECT_EQ(handedA->message.message_id(), kMessageA);
  EXPECT_EQ(handedA->message.attempt_count(), 2);

  // The operator processes A and acks it; the next pump dequeues B with no
  // second release.
  const absl::Status ackA = folly::coro::blockingWait(router.co_routeAck(kConsumerA, kMessageA));
  ASSERT_TRUE(ackA.ok()) << ackA;
  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());
  const absl::Status secondPump = runWithHangGuard("second pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(secondPump.ok()) << secondPump;
  const absl::StatusOr<BufferedDelivery> handedB = buffer.pop();
  ASSERT_TRUE(handedB.ok()) << handedB.status();
  EXPECT_EQ(handedB->message.message_id(), kMessageB);
  EXPECT_EQ(client->nackAllConnections, std::vector<std::string>{kConsumerA});

  const absl::StatusOr<ConsumerDeliveryPumpState> state = pump.getConsumerState(kConsumerA);
  ASSERT_TRUE(state.ok()) << state.status();
  EXPECT_EQ(state->reconnectReleaseCount, 1);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(DeliveryPumpReconnectTest, failedReleaseBlocksTheDequeueUntilItSucceeds) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());
  ASSERT_TRUE(client->enqueue(kMessageB).ok());
  ASSERT_TRUE(client->enqueue(kMessageC).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7010", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  // A's dequeue reply is lost with the stream, and the release that follows
  // fails on the new stream. The pump must not dequeue B while A is still
  // stranded: it returns the failure, and the next pump releases A before
  // dequeuing anything.
  client->loseNextDequeueReply = true;
  client->nackAllFailures.push_back(absl::UnavailableError("stream reset"));
  const absl::Status failedPump = runWithHangGuard("pump with a failed release", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  EXPECT_EQ(failedPump.code(), absl::StatusCode::kUnavailable) << failedPump;
  ASSERT_EQ(client->lostReplyMessageIds, std::vector<std::string>{kMessageA});
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{
          std::string("dequeue ") + kMessageA + " reply lost",
          "dequeue not sent: stream reconnected",
          "nackAll UNAVAILABLE: stream reset"}))
      << "the pump dequeued while the release was still pending";
  client->calls.clear();
  EXPECT_EQ(buffer.queuedSizeForConsumer(kConsumerA), 0u)
      << "the pump buffered a delivery ahead of A";

  const absl::Status retriedPump = runWithHangGuard("pump after the failed release", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(retriedPump.ok()) << retriedPump;
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{
          "nackAll OK",
          std::string("dequeue ") + kMessageA}));
  const absl::StatusOr<BufferedDelivery> handedA = buffer.pop();
  ASSERT_TRUE(handedA.ok()) << handedA.status();
  EXPECT_EQ(handedA->message.message_id(), kMessageA);
  EXPECT_EQ(handedA->message.attempt_count(), 2);

  const absl::StatusOr<ConsumerDeliveryPumpState> state = pump.getConsumerState(kConsumerA);
  ASSERT_TRUE(state.ok()) << state.status();
  EXPECT_EQ(state->reconnectReleaseCount, 1);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(DeliveryPumpReconnectTest, deliveryInFlightIsNotReleasedByReconnect) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7011", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  const absl::Status firstPump = runWithHangGuard("first pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  // The operator is processing A when the stream reconnects.
  const absl::StatusOr<BufferedDelivery> handedA = buffer.pop();
  ASSERT_TRUE(handedA.ok()) << handedA.status();
  client->reconnect();

  // What the sidecar held for the consumer at each nackAll.
  std::mutex heldMutex;
  std::vector<size_t> heldAtNackAll;
  client->onNackAll = [&](const std::string& connectionId) {
    std::lock_guard<std::mutex> lock(heldMutex);
    heldAtNackAll.push_back(
        buffer.queuedSizeForConsumer(connectionId) +
        buffer.inFlightSizeForConsumer(connectionId));
  };

  const uint64_t parksBefore = buffer.idleWaitParkCount();
  std::packaged_task<absl::Status()> pumpTask([&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  std::future<absl::Status> pumpDone = pumpTask.get_future();
  std::thread pumpThread(std::move(pumpTask));

  // Gate: the pump is running while A is in flight, either parked waiting for
  // the buffer to go idle or, if it released too early, past its nackAll.
  ASSERT_TRUE(waitUntil([&]() {
    return buffer.idleWaitParkCount() > parksBefore || client->nackAllCount() > 0;
  })) << "the pump neither parked nor released";
  EXPECT_EQ(client->nackAllCount(), 0u);
  EXPECT_EQ(client->pendingConnectionId(kMessageA), std::string(kConsumerA));

  // A is still the consumer's on the substrate, so the operator's ack lands.
  const absl::Status ackA = folly::coro::blockingWait(router.co_routeAck(kConsumerA, kMessageA));
  EXPECT_TRUE(ackA.ok()) << ackA;
  // EXPECT, not ASSERT: the pump thread must still be joined. A release that
  // dropped A from the buffer fails this too, and leaves the buffer idle.
  const absl::Status completeA = buffer.markCompleted(kConsumerA, kMessageA);
  EXPECT_TRUE(completeA.ok()) << completeA;

  if (pumpDone.wait_for(kHangGuard) != std::future_status::ready) {
    ADD_FAILURE() << "pump did not return within the hang guard";
    std::abort();
  }
  pumpThread.join();
  // Nothing is left to dequeue once A is acked.
  EXPECT_EQ(pumpDone.get().code(), absl::StatusCode::kNotFound);

  // The release ran once, after the operator finished with A.
  std::lock_guard<std::mutex> lock(heldMutex);
  EXPECT_EQ(heldAtNackAll, std::vector<size_t>{0});
  EXPECT_EQ(client->nackAllConnections, std::vector<std::string>{kConsumerA});

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(DeliveryPumpReconnectTest, releaseWaitsForAnAckStillOnItsWayToTheSubstrate) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7012", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  const absl::Status firstPump = runWithHangGuard("first pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  const absl::StatusOr<BufferedDelivery> handedA = buffer.pop();
  ASSERT_TRUE(handedA.ok()) << handedA.status();
  client->reconnect();

  // Production order (SidecarRuntime::completeAckLocally, then the operator
  // stream's forward workers): the operator's ack of A completes locally,
  // which leaves the buffer idle, and is held before it reaches the substrate.
  buffer.beginAckForward(kConsumerA);
  ASSERT_TRUE(buffer.markCompleted(kConsumerA, kMessageA).ok());

  std::packaged_task<absl::Status()> pumpTask([&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  std::future<absl::Status> pumpDone = pumpTask.get_future();
  std::thread pumpThread(std::move(pumpTask));

  // Gate: the pump is either waiting for the ack or, without the guard, has
  // already released.
  ASSERT_TRUE(waitUntil([&]() {
    const absl::StatusOr<ConsumerDeliveryPumpState> state =
        pump.getConsumerState(kConsumerA);
    return (state.ok() && state->reconnectReleaseWaitsForAckForwards > 0) ||
        client->nackAllCount() > 0;
  })) << "the pump neither waited nor released";
  EXPECT_EQ(client->nackAllCount(), 0u)
      << "nackAll overtook an ack still on its way to the substrate";
  EXPECT_EQ(client->pendingConnectionId(kMessageA), std::string(kConsumerA));

  // The held ack reaches the substrate and lands; then the forward ends.
  const absl::Status ackA = folly::coro::blockingWait(router.co_routeAck(kConsumerA, kMessageA));
  EXPECT_TRUE(ackA.ok()) << ackA;
  buffer.endAckForward(kConsumerA);

  if (pumpDone.wait_for(kHangGuard) != std::future_status::ready) {
    ADD_FAILURE() << "pump did not return within the hang guard";
    std::abort();
  }
  pumpThread.join();
  EXPECT_EQ(pumpDone.get().code(), absl::StatusCode::kNotFound);
  // The release ran after the ack landed, and A is gone, not redelivered.
  EXPECT_EQ(client->nackAllConnections, std::vector<std::string>{kConsumerA});
  EXPECT_FALSE(client->pendingConnectionId(kMessageA).has_value());

  folly::coro::blockingWait(session.co_shutdown());
}

// Sidecar design §13.1: a SERVICE port's buffer hands out up to its
// maxConcurrency deliveries, so the pump dequeues while deliveries are in
// flight. The reconnect release must not nackAll then (it would return the
// in-flight calls to ready and they would run twice); it waits until the
// consumer has drained, and then still releases the delivery whose reply was
// lost.
TEST(DeliveryPumpReconnectTest, serviceConsumerDefersTheReleaseUntilItsDeliveriesDrain) {
  static constexpr char kMessageC[] = "55555555-5555-4555-8555-555555555555";
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());
  ASSERT_TRUE(client->enqueue(kMessageB).ok());
  ASSERT_TRUE(client->enqueue(kMessageC).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7013", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer(2);
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  // What the sidecar held for the consumer at each nackAll.
  std::mutex heldMutex;
  std::vector<size_t> heldAtNackAll;
  client->onNackAll = [&](const std::string& connectionId) {
    std::lock_guard<std::mutex> lock(heldMutex);
    heldAtNackAll.push_back(
        buffer.queuedSizeForConsumer(connectionId) +
        buffer.inFlightSizeForConsumer(connectionId));
  };
  const auto pumpOnce = [&](const char* label) {
    return runWithHangGuard(label, [&]() {
      return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
    });
  };

  // The operator is running A when the next dequeue's reply (B) is lost with
  // the stream. The buffer has room for a second call, so the pump, ending
  // that dequeue on the reconnect, defers the release (A is in flight) and
  // dequeues C on the new stream without a nackAll.
  const absl::Status firstPump = pumpOnce("first pump");
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  const absl::StatusOr<BufferedDelivery> handedA = buffer.pop();
  ASSERT_TRUE(handedA.ok()) << handedA.status();
  EXPECT_EQ(handedA->message.message_id(), kMessageA);
  client->loseNextDequeueReply = true;
  const absl::Status secondPump = pumpOnce("second pump");
  ASSERT_TRUE(secondPump.ok()) << secondPump;
  ASSERT_EQ(client->lostReplyMessageIds, std::vector<std::string>{kMessageB});
  EXPECT_EQ(client->nackAllCount(), 0u) << "nackAll ran with a call in flight";
  const absl::StatusOr<BufferedDelivery> handedC = buffer.pop();
  ASSERT_TRUE(handedC.ok()) << handedC.status();
  EXPECT_EQ(handedC->message.message_id(), kMessageC);
  EXPECT_EQ(client->pendingConnectionId(kMessageA), std::string(kConsumerA));
  EXPECT_EQ(client->pendingConnectionId(kMessageC), std::string(kConsumerA));

  // Both calls finish and their acks land.
  for (const std::string messageId : {kMessageA, kMessageC}) {
    buffer.beginAckForward(kConsumerA);
    ASSERT_TRUE(buffer.markCompleted(kConsumerA, messageId).ok());
    const absl::Status acked =
        folly::coro::blockingWait(router.co_routeAck(kConsumerA, messageId));
    EXPECT_TRUE(acked.ok()) << acked;
    buffer.endAckForward(kConsumerA);
  }

  // Drained: the next pump releases B, which comes back with no substrate
  // time passing.
  const absl::Status thirdPump = pumpOnce("third pump");
  ASSERT_TRUE(thirdPump.ok()) << thirdPump;
  {
    std::lock_guard<std::mutex> lock(heldMutex);
    EXPECT_EQ(heldAtNackAll, std::vector<size_t>{0});
  }
  EXPECT_EQ(client->nackAllConnections, std::vector<std::string>{kConsumerA});
  const absl::StatusOr<BufferedDelivery> handedB = buffer.pop();
  ASSERT_TRUE(handedB.ok()) << handedB.status();
  EXPECT_EQ(handedB->message.message_id(), kMessageB);
  EXPECT_EQ(handedB->message.attempt_count(), 2);
  // A and C were acked once and are gone, not redelivered.
  EXPECT_FALSE(client->pendingConnectionId(kMessageA).has_value());
  EXPECT_FALSE(client->pendingConnectionId(kMessageC).has_value());

  const absl::StatusOr<ConsumerDeliveryPumpState> state = pump.getConsumerState(kConsumerA);
  ASSERT_TRUE(state.ok()) << state.status();
  EXPECT_EQ(state->reconnectReleaseCount, 1);

  folly::coro::blockingWait(session.co_shutdown());
}

// Sidecar design §8.4: a pump parked behind the delivery the operator holds
// wakes when the operator's stream reset releases that delivery. The operator
// is away by then, so the pump must not dequeue it again for nobody: it
// returns dequeueHeldStatus() instead.
TEST(DeliveryPumpTest, test_heldPumpDoesNotDequeueWhatTheResetReleased) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7014", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  std::atomic<bool> operatorAway = false;
  pump.setDequeueHold([&operatorAway]() { return operatorAway.load(); });
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  const absl::Status firstPump = runWithHangGuard("first pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  ASSERT_TRUE(buffer.pop().ok());

  // The next pump waits for room while the operator holds A.
  const uint64_t parksBefore = buffer.idleWaitParkCount();
  std::packaged_task<absl::Status()> pumpTask([&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  std::future<absl::Status> pumpDone = pumpTask.get_future();
  std::thread pumpThread(std::move(pumpTask));
  ASSERT_TRUE(waitUntil([&]() { return buffer.idleWaitParkCount() > parksBefore; }))
      << "the pump never waited for room";

  // The operator goes away and its stream reset releases A.
  operatorAway.store(true);
  client->calls.clear();
  const absl::Status reset =
      folly::coro::blockingWait(router.co_handleStreamReset({kConsumerA}));
  EXPECT_TRUE(reset.ok()) << reset;

  if (pumpDone.wait_for(kHangGuard) != std::future_status::ready) {
    ADD_FAILURE() << "pump did not return within the hang guard";
    std::abort();
  }
  pumpThread.join();
  const absl::Status held = pumpDone.get();
  EXPECT_TRUE(isDequeueHeld(held)) << held;
  EXPECT_EQ(client->calls, std::vector<std::string>{"nackAll OK"})
      << "the pump dequeued the released delivery for an absent operator";
  EXPECT_FALSE(client->pendingConnectionId(kMessageA).has_value());
  EXPECT_EQ(buffer.queuedSizeForConsumer(kConsumerA), 0u);

  folly::coro::blockingWait(session.co_shutdown());
}

// A gather the substrate handed out just before its stream broke has no reply,
// so nothing in the sidecar holds it. The gather pump releases it right after
// the reconnect, in the same call, instead of leaving it pending until its
// lease runs out (substrate time never advances here).
TEST(GatherPumpTest, test_lostGatherHandOutIsRedeliveredRightAfterTheReconnect) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7015", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer ackForwards;
  AckRouter router(&session, &ackForwards);
  GatherPump pump(kConsumerA, &session, &router, &ackForwards, []() { return size_t{0}; });

  client->loseNextDequeueReply = true;
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gathered =
      runWithHangGuard("gather", [&]() {
        return folly::coro::blockingWait(pump.co_gatherOnce());
      });
  ASSERT_TRUE(gathered.ok()) << gathered.status();
  EXPECT_EQ(gathered->gather_message_id(), kMessageA);
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{
          std::string("dequeue ") + kMessageA + " reply lost",
          "dequeue not sent: stream reconnected",
          "nackAll OK",
          std::string("dequeue ") + kMessageA}));
  EXPECT_EQ(pump.reconnectReleaseCount(), 1u);

  folly::coro::blockingWait(session.co_shutdown());
}

// The release would also return a gather the operator is still handling, so
// while the sidecar holds one of the consumer's gathers no release happens;
// the lost one is released at the first gather at which it holds none.
TEST(GatherPumpTest, test_noReleaseWhileAnotherGatherOfTheConsumerIsHeld) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());
  ASSERT_TRUE(client->enqueue(kMessageB).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7016", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer ackForwards;
  AckRouter router(&session, &ackForwards);
  std::atomic<size_t> held = 1;
  GatherPump pump(
      kConsumerA, &session, &router, &ackForwards, [&held]() { return held.load(); });

  // The operator holds a gather when the stream breaks under the next one,
  // whose hand-out (A) is lost. No nackAll: B comes on the new stream.
  client->loseNextDequeueReply = true;
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> whileHeld =
      runWithHangGuard("gather while one is held", [&]() {
        return folly::coro::blockingWait(pump.co_gatherOnce());
      });
  ASSERT_TRUE(whileHeld.ok()) << whileHeld.status();
  EXPECT_EQ(whileHeld->gather_message_id(), kMessageB);
  EXPECT_EQ(client->nackAllCount(), 0u)
      << "the release ran while the operator held a gather";
  EXPECT_EQ(pump.reconnectReleaseDeferredCount(), 1u);
  EXPECT_EQ(client->pendingConnectionId(kMessageA), std::string(kConsumerA));

  // The operator finishes with what it held: the next gather releases A.
  client->calls.clear();
  held.store(0);
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> afterRelease =
      runWithHangGuard("gather after the held one", [&]() {
        return folly::coro::blockingWait(pump.co_gatherOnce());
      });
  ASSERT_TRUE(afterRelease.ok()) << afterRelease.status();
  EXPECT_EQ(afterRelease->gather_message_id(), kMessageA);
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{"nackAll OK", std::string("dequeue ") + kMessageA}));
  EXPECT_EQ(pump.reconnectReleaseCount(), 1u);

  folly::coro::blockingWait(session.co_shutdown());
}

// A reset whose nackAll fails (an election outlasting its budget) still
// drops what the gone operator held, so the port is not left without room,
// and names the consumer; its pump then retries the release before it
// dequeues anything.
TEST(AckRouterTest, test_failedResetNackAllDropsTheSlotAndThePumpRetriesTheRelease) {
  auto client = std::make_shared<SubstrateQueueStreamClient>(kShortAckWindowMillis);
  ASSERT_TRUE(client->enqueue(kMessageA).ok());

  OpNetSubstrateDataPlaneSession session("tcp://127.0.0.1:7017", "", factoryFor(client));
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumerA).ok());

  const absl::Status firstPump = runWithHangGuard("first pump", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(firstPump.ok()) << firstPump;
  ASSERT_TRUE(buffer.pop().ok());

  client->nackAllFailures.push_back(absl::UnavailableError("electing"));
  std::vector<std::string> unreleased;
  const absl::Status reset = folly::coro::blockingWait(
      router.co_handleStreamReset({kConsumerA}, std::nullopt, &unreleased));
  EXPECT_FALSE(reset.ok());
  ASSERT_EQ(buffer.inFlightSizeForConsumer(kConsumerA), 0u)
      << "a failed reset left the gone operator's slot in flight";
  EXPECT_EQ(unreleased, std::vector<std::string>{kConsumerA});
  EXPECT_EQ(client->pendingConnectionId(kMessageA), std::string(kConsumerA));

  pump.requestRelease(kConsumerA);
  client->calls.clear();
  const absl::Status retried = runWithHangGuard("pump after the failed reset", [&]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumerA));
  });
  ASSERT_TRUE(retried.ok()) << retried;
  EXPECT_EQ(
      client->calls,
      (std::vector<std::string>{"nackAll OK", std::string("dequeue ") + kMessageA}));
  EXPECT_FALSE(pump.isReleaseRequested(kConsumerA));

  folly::coro::blockingWait(session.co_shutdown());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
