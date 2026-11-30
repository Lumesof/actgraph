#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"

#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr char kConnectionId[] = "11111111-1111-4111-8111-111111111111";
constexpr char kMessageId[] = "22222222-2222-4222-8222-222222222222";
constexpr char kScattererHandleId[] = "33333333-3333-4333-8333-333333333334";
constexpr char kGathererHandleId[] = "33333333-3333-4333-8333-333333333335";

class FakeStreamClient final : public ISubstrateDataPlaneStreamClient {
 public:
  folly::coro::Task<absl::Status> co_start() override {
    ++startCount;
    if (onStart) {
      co_await onStart();
    }
    co_return absl::OkStatus();
  }

  folly::coro::Task<void> co_shutdown() override {
    ++shutdownCount;
    co_return;
  }

  void cancelInFlightRequests() override {
    ++cancelInFlightCount;
  }

  uint64_t reconnectGeneration() const override { return 0; }

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId) override {
    (void)connectionId;
    (void)message;
    seenRequestIds.push_back(requestId);
    if (!firstEnqueueStatus.ok() && enqueueAttempts == 0) {
      ++enqueueAttempts;
      co_return firstEnqueueStatus;
    }
    ++enqueueAttempts;
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t>) override {
    (void)connectionId;
    seenRequestIds.push_back(requestId);
    state_machine::QueueMessage message;
    message.set_message_id(kMessageId);
    message.set_payload("ok");
    co_return message;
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
    seenRequestIds.push_back(requestId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string& gathererHandle,
      const std::string& requestId,
      const std::optional<uint64_t>) override {
    (void)gathererHandle;
    seenRequestIds.push_back(requestId);
    substrate::OpNetSubstrateGatherDelivery delivery;
    delivery.set_gather_message_id("33333333-3333-4333-8333-333333333333");
    co_return delivery;
  }

  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)connectionId;
    (void)messageId;
    seenRequestIds.push_back(requestId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)connectionId;
    (void)messageId;
    seenRequestIds.push_back(requestId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    (void)connectionId;
    (void)messageId;
    seenRequestIds.push_back(requestId);
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<std::chrono::steady_clock::time_point>) override {
    (void)connectionId;
    seenRequestIds.push_back(requestId);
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

  // Runs inside co_start(), after the session has handed this client to the
  // operation that is starting it.
  std::function<folly::coro::Task<void>()> onStart;
  absl::Status firstEnqueueStatus = absl::OkStatus();
  int enqueueAttempts = 0;
  int startCount = 0;
  int shutdownCount = 0;
  int cancelInFlightCount = 0;
  std::vector<std::string> seenRequestIds;
};

TEST(OpNetSubstrateDataPlaneSessionTest, tracksAndClearsInFlightRequests) {
  auto fake = std::make_shared<FakeStreamClient>();
  std::string seenTarget;
  std::string seenCaCertPath;
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:5151",
      "/tmp/test-ca.pem",
      [&fake, &seenTarget, &seenCaCertPath](
          const std::string& target,
          const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        seenTarget = target;
        seenCaCertPath = caCertPath;
        return fake;
      });

  const absl::Status startStatus = folly::coro::blockingWait(session.co_start());
  ASSERT_TRUE(startStatus.ok()) << startStatus;

  state_machine::QueueMessage message;
  message.set_message_id(kMessageId);
  message.set_payload("payload");
  EXPECT_TRUE(
      folly::coro::blockingWait(session.co_enqueue(kConnectionId, message)).ok());
  EXPECT_TRUE(
      folly::coro::blockingWait(session.co_ack(kConnectionId, kMessageId)).ok());

  EXPECT_EQ(session.inFlightRequestCount(), 0);
  EXPECT_EQ(seenTarget, "tcp://127.0.0.1:5151");
  EXPECT_EQ(seenCaCertPath, "/tmp/test-ca.pem");
  ASSERT_GE(fake->seenRequestIds.size(), 2);
  EXPECT_NE(fake->seenRequestIds[0], fake->seenRequestIds[1]);

  folly::coro::blockingWait(session.co_shutdown());
}

TEST(OpNetSubstrateDataPlaneSessionTest, supportsScatterAndGatherOperations) {
  auto fake = std::make_shared<FakeStreamClient>();
  std::string seenCaCertPath;
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:5151",
      "/tmp/scatter-gather-ca.pem",
      [&fake, &seenCaCertPath](
          const std::string& target,
          const std::string& caCertPath)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        (void)target;
        seenCaCertPath = caCertPath;
        return fake;
      });

  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  state_machine::QueueMessage masterMessage;
  masterMessage.set_message_id(kMessageId);
  masterMessage.set_payload("master");

  substrate::OpNetSubstrateScatterSubportMessage subportMessage;
  subportMessage.set_subport_name("left");
  subportMessage.mutable_message()->set_message_id(
      "77777777-7777-4777-8777-777777777777");
  subportMessage.mutable_message()->set_payload("child");
  google::protobuf::RepeatedPtrField<substrate::OpNetSubstrateScatterSubportMessage>
      subportMessages;
  *subportMessages.Add() = subportMessage;

  EXPECT_TRUE(
      folly::coro::blockingWait(
          session.co_scatter(kScattererHandleId, subportMessages, masterMessage, 5000))
          .ok());

  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gatherResult =
      folly::coro::blockingWait(session.co_gather(kGathererHandleId));
  ASSERT_TRUE(gatherResult.ok()) << gatherResult.status();
  EXPECT_EQ(
      gatherResult->gather_message_id(),
      "33333333-3333-4333-8333-333333333333");

  EXPECT_EQ(seenCaCertPath, "/tmp/scatter-gather-ca.pem");
  EXPECT_GE(fake->seenRequestIds.size(), 2);
  folly::coro::blockingWait(session.co_shutdown());
}

TEST(
    OpNetSubstrateDataPlaneSessionTest,
    test_cancelLongPollsRefusesLongPollsButKeepsOtherOperations) {
  auto fake = std::make_shared<FakeStreamClient>();
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:5151",
      "",
      [fake](const std::string&, const std::string&)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        return fake;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  session.cancelLongPolls();
  EXPECT_EQ(fake->cancelInFlightCount, 1)
      << "cancelling must release the long polls already in flight";
  const size_t requestsBeforeCancel = fake->seenRequestIds.size();

  const absl::StatusOr<state_machine::QueueMessage> dequeueResult =
      folly::coro::blockingWait(session.co_dequeue(kConnectionId));
  EXPECT_EQ(dequeueResult.status().code(), absl::StatusCode::kCancelled);
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gatherResult =
      folly::coro::blockingWait(session.co_gather(kGathererHandleId));
  EXPECT_EQ(gatherResult.status().code(), absl::StatusCode::kCancelled);
  EXPECT_EQ(fake->seenRequestIds.size(), requestsBeforeCancel)
      << "a refused long poll must not reach the substrate";

  // Shutdown's nackAll runs after the cancel and still needs the stream.
  EXPECT_TRUE(
      folly::coro::blockingWait(session.co_nackAll(kConnectionId)).ok());
  EXPECT_EQ(fake->seenRequestIds.size(), requestsBeforeCancel + 1);
  EXPECT_EQ(fake->shutdownCount, 0)
      << "cancelling long polls must not tear the stream down";

  session.cancelLongPolls();
  EXPECT_EQ(fake->cancelInFlightCount, 2)
      << "every call cancels again, releasing a long poll that raced the last";
  folly::coro::blockingWait(session.co_shutdown());
}

TEST(
    OpNetSubstrateDataPlaneSessionTest,
    test_closedSessionRefusesOperationsAndCreatesNoClient) {
  auto fake = std::make_shared<FakeStreamClient>();
  int clientsCreated = 0;
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:5151",
      "",
      [fake, &clientsCreated](const std::string&, const std::string&)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        ++clientsCreated;
        return fake;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  ASSERT_EQ(clientsCreated, 1);

  folly::coro::blockingWait(session.co_shutdown());
  EXPECT_EQ(fake->shutdownCount, 1);
  const size_t requestsAtClose = fake->seenRequestIds.size();

  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gatherResult =
      folly::coro::blockingWait(session.co_gather(kGathererHandleId));
  EXPECT_EQ(gatherResult.status().code(), absl::StatusCode::kCancelled)
      << gatherResult.status();
  const absl::StatusOr<state_machine::QueueMessage> dequeueResult =
      folly::coro::blockingWait(session.co_dequeue(kConnectionId));
  EXPECT_EQ(dequeueResult.status().code(), absl::StatusCode::kCancelled)
      << dequeueResult.status();
  const absl::Status nackStatus =
      folly::coro::blockingWait(session.co_nack(kConnectionId, kMessageId));
  EXPECT_EQ(nackStatus.code(), absl::StatusCode::kCancelled) << nackStatus;
  const absl::Status startStatus = folly::coro::blockingWait(session.co_start());
  EXPECT_EQ(startStatus.code(), absl::StatusCode::kCancelled) << startStatus;

  EXPECT_EQ(clientsCreated, 1)
      << "a closed session must not create a stream client again";
  EXPECT_EQ(fake->seenRequestIds.size(), requestsAtClose)
      << "a closed session must not reach the substrate";
  EXPECT_EQ(session.inFlightRequestCount(), 0);
}

TEST(
    OpNetSubstrateDataPlaneSessionTest,
    test_operationPastStartWhenSessionClosesReturnsCancelled) {
  auto fake = std::make_shared<FakeStreamClient>();
  int clientsCreated = 0;
  OpNetSubstrateDataPlaneSession session(
      "tcp://127.0.0.1:5151",
      "",
      [fake, &clientsCreated](const std::string&, const std::string&)
          -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
        ++clientsCreated;
        return fake;
      });
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  // The gather takes the client and starts it; the session closes while that
  // start is running, before the gather reads the client to send.
  fake->onStart = [&session]() -> folly::coro::Task<void> {
    co_await session.co_shutdown();
  };
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gatherResult =
      folly::coro::blockingWait(session.co_gather(kGathererHandleId));
  fake->onStart = nullptr;

  EXPECT_EQ(fake->shutdownCount, 1);
  EXPECT_EQ(gatherResult.status().code(), absl::StatusCode::kCancelled)
      << gatherResult.status();
  EXPECT_TRUE(fake->seenRequestIds.empty())
      << "the gather must not be sent after the session closed";
  EXPECT_EQ(clientsCreated, 1);
  EXPECT_EQ(session.inFlightRequestCount(), 0);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
