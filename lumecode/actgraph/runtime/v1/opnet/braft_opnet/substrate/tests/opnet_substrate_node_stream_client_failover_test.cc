#include <grpcpp/grpcpp.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>
#include <unistd.h>

#include "absl/status/status.h"
#include <folly/coro/Baton.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/scripted_substrate_node.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr char kLeaderAlias[] = "leader-alias";
constexpr char kReplacementLeaderAlias[] = "replacement-leader-alias";
constexpr char kFollowerAlias[] = "follower-alias";
constexpr char kValidMessageId[] = "40000000-0000-4000-8000-000000000001";

class OpNetSubstrateNodeStreamClientFailoverTest : public ::testing::Test {
 protected:
  void SetUp() override {
    leaderSocketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_stream_failover_leader_" +
         std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    followerSocketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_stream_failover_follower_" +
         std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    replacementLeaderSocketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_stream_failover_replacement_" +
         std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    std::filesystem::remove(leaderSocketPath_);
    std::filesystem::remove(followerSocketPath_);
    std::filesystem::remove(replacementLeaderSocketPath_);

    leaderExecutor_ = std::make_unique<FakeReplicatedExecutor>();
    leaderExecutor_->setLeader(true);
    leaderExecutor_->setLeaderAddress(kLeaderAlias);
    leaderAdapter_ =
        std::make_unique<OpNetSubstrateStateMachineAdapter>(leaderExecutor_.get());
    ASSERT_TRUE(leaderAdapter_->start().ok());
    leaderService_ =
        std::make_unique<OpNetSubstrateNodeGrpcService>(leaderAdapter_.get());
    leaderServer_ = _startServer(leaderSocketPath_, leaderService_.get());
    ASSERT_NE(leaderServer_, nullptr);

    replacementLeaderExecutor_ = std::make_unique<FakeReplicatedExecutor>();
    replacementLeaderExecutor_->setLeader(true);
    replacementLeaderExecutor_->setLeaderAddress(kReplacementLeaderAlias);
    replacementLeaderAdapter_ = std::make_unique<OpNetSubstrateStateMachineAdapter>(
        replacementLeaderExecutor_.get());
    ASSERT_TRUE(replacementLeaderAdapter_->start().ok());
    replacementLeaderService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(
        replacementLeaderAdapter_.get());
    replacementLeaderServer_ = _startServer(
        replacementLeaderSocketPath_, replacementLeaderService_.get());
    ASSERT_NE(replacementLeaderServer_, nullptr);

    followerExecutor_ = std::make_unique<FakeReplicatedExecutor>();
    followerExecutor_->setLeader(false);
    followerExecutor_->setLeaderAddress(kLeaderAlias);
    followerAdapter_ = std::make_unique<OpNetSubstrateStateMachineAdapter>(
        followerExecutor_.get());
    ASSERT_TRUE(followerAdapter_->start().ok());
    auto leaderTargets = std::make_shared<
        const std::unordered_map<std::string, std::string>>(
        std::unordered_map<std::string, std::string>{
            {kLeaderAlias, "unix://" + leaderSocketPath_.string()},
            {kReplacementLeaderAlias,
             "unix://" + replacementLeaderSocketPath_.string()},
            {kFollowerAlias, "unix://" + followerSocketPath_.string()},
        });
    followerService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(
        followerAdapter_.get(),
        std::move(leaderTargets));
    followerServer_ = _startServer(followerSocketPath_, followerService_.get());
    ASSERT_NE(followerServer_, nullptr);
  }

  void TearDown() override {
    _shutdownServer(&followerServer_);
    _shutdownServer(&replacementLeaderServer_);
    _shutdownServer(&leaderServer_);
    // The services hold the adapters and unregister from them when destroyed.
    followerService_.reset();
    replacementLeaderService_.reset();
    leaderService_.reset();
    if (followerAdapter_ != nullptr) {
      EXPECT_TRUE(followerAdapter_->stop().ok());
      followerAdapter_.reset();
    }
    if (replacementLeaderAdapter_ != nullptr) {
      EXPECT_TRUE(replacementLeaderAdapter_->stop().ok());
      replacementLeaderAdapter_.reset();
    }
    if (leaderAdapter_ != nullptr) {
      EXPECT_TRUE(leaderAdapter_->stop().ok());
      leaderAdapter_.reset();
    }
    std::filesystem::remove(followerSocketPath_);
    std::filesystem::remove(replacementLeaderSocketPath_);
    std::filesystem::remove(leaderSocketPath_);
  }

  std::unique_ptr<::grpc::Server> _startServer(
      const std::filesystem::path& socketPath,
      ::grpc::Service* service) {
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        "unix://" + socketPath.string(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(service);
    return builder.BuildAndStart();
  }

  void _shutdownServer(std::unique_ptr<::grpc::Server>* server) {
    if (server == nullptr || *server == nullptr) {
      return;
    }
    (*server)->Shutdown(std::chrono::system_clock::now());
    server->reset();
  }

  std::filesystem::path leaderSocketPath_;
  std::filesystem::path followerSocketPath_;
  std::filesystem::path replacementLeaderSocketPath_;

  std::unique_ptr<FakeReplicatedExecutor> leaderExecutor_;
  std::unique_ptr<FakeReplicatedExecutor> replacementLeaderExecutor_;
  std::unique_ptr<FakeReplicatedExecutor> followerExecutor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> leaderAdapter_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> replacementLeaderAdapter_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> followerAdapter_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> leaderService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> replacementLeaderService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> followerService_;
  std::unique_ptr<::grpc::Server> leaderServer_;
  std::unique_ptr<::grpc::Server> replacementLeaderServer_;
  std::unique_ptr<::grpc::Server> followerServer_;
};

TEST_F(
    OpNetSubstrateNodeStreamClientFailoverTest,
    test_reconnectTriesOtherSeedTargetsWhenOriginalTargetIsDown) {
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string() + "," +
      "unix://" + followerSocketPath_.string() + "," +
      "unix://" + replacementLeaderSocketPath_.string());

  followerExecutor_->setLeaderAddress(kReplacementLeaderAlias);
  _shutdownServer(&leaderServer_);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  std::filesystem::remove(leaderSocketPath_);

  const absl::Status reconnectStatus = folly::coro::blockingWait(client.co_start());
  ASSERT_TRUE(reconnectStatus.ok()) << reconnectStatus;
  // The first stream the client opens is not a reconnect, even after it
  // skipped a dead seed target to open it.
  EXPECT_EQ(client.reconnectGeneration(), 0);

  state_machine::QueueMessage message;
  message.set_message_id(kValidMessageId);
  message.set_payload("payload");
  const absl::Status enqueueStatus = folly::coro::blockingWait(
      client.co_enqueue("not-a-uuid", message, "test-after-failover"));
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kInvalidArgument)
      << enqueueStatus;

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientFailoverTest,
    test_reconnectFailsAfterMajorityOfSeedTargetsAreUnreachable) {
  // co_start() keeps retrying a start no replica answers for the retry
  // budget. A backoff as long as the budget leaves it one reconnect sequence,
  // the one this test is about: a second would try the surviving replica
  // first, the two dead ones having failed recently.
  internal::OpNetSubstrateNodeStreamClientRetryPolicy shortRetry;
  shortRetry.retryBudget = std::chrono::milliseconds(1500);
  shortRetry.initialBackoff = shortRetry.retryBudget;
  shortRetry.maxBackoff = shortRetry.retryBudget;
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string() + "," +
      "unix://" + followerSocketPath_.string() + "," +
      "unix://" + replacementLeaderSocketPath_.string(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      shortRetry);

  _shutdownServer(&leaderServer_);
  _shutdownServer(&followerServer_);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  std::filesystem::remove(leaderSocketPath_);
  std::filesystem::remove(followerSocketPath_);

  const absl::Status reconnectStatus = folly::coro::blockingWait(client.co_start());
  EXPECT_EQ(reconnectStatus.code(), absl::StatusCode::kUnavailable)
      << reconnectStatus;
  EXPECT_NE(
      std::string(reconnectStatus.message()).find("majority of targets"),
      std::string::npos)
      << reconnectStatus;

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientFailoverTest,
    test_reconnectAfterLeaderLossBumpsReconnectGeneration) {
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string() + "," +
      "unix://" + followerSocketPath_.string() + "," +
      "unix://" + replacementLeaderSocketPath_.string());
  const absl::Status startStatus = folly::coro::blockingWait(client.co_start());
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  EXPECT_EQ(client.reconnectGeneration(), 0);

  // The leader dies under an established stream; the follower now names the
  // replacement leader.
  followerExecutor_->setLeaderAddress(kReplacementLeaderAlias);
  _shutdownServer(&leaderServer_);
  std::filesystem::remove(leaderSocketPath_);

  state_machine::QueueMessage message;
  message.set_message_id(kValidMessageId);
  message.set_payload("payload");
  const absl::Status enqueueStatus = folly::coro::blockingWait(
      client.co_enqueue("not-a-uuid", message, "test-after-leader-loss"));
  // The replacement leader answered, so the request crossed a new stream.
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kInvalidArgument)
      << enqueueStatus;
  EXPECT_GE(client.reconnectGeneration(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

// Longest any wait below lets a step take before the test fails instead of
// hanging.
constexpr auto kHangGuard = test_support::kScriptedNodeHangGuard;
using test_support::ScriptedSubstrateNode;

// Scripted replicas served over UDS; the test kills one by shutting its
// server down, which ends every stream it holds.
class OpNetSubstrateNodeStreamClientScriptedFailoverTest : public ::testing::Test {
 protected:
  using Replica = test_support::ScriptedReplica;

  void TearDown() override { replicas_.clear(); }

  // `start` false leaves the address dead until the test calls start().
  Replica* addReplica(
      const std::string& name,
      const ScriptedSubstrateNode::Mode mode,
      const bool start = true) {
    replicas_.push_back(std::make_unique<Replica>(
        std::filesystem::temp_directory_path() /
            ("opnet_substrate_scripted_" + name + "_" + std::to_string(::getpid()) +
             "_" + std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock"),
        mode));
    Replica* replica = replicas_.back().get();
    if (start) {
      EXPECT_TRUE(replica->start());
    }
    return replica;
  }

  static void kill(Replica* replica) { replica->kill(); }

  static state_machine::QueueMessage messageNumbered(const int index) {
    state_machine::QueueMessage message;
    message.set_message_id(
        "40000000-0000-4000-8000-" + std::string(11, '0') +
        std::to_string(index % 10));
    message.set_payload("payload");
    return message;
  }

  // Runs `count` enqueues at once, each on its own thread, so all of them are
  // in flight together.
  static std::vector<std::future<absl::Status>> enqueueConcurrently(
      internal::OpNetSubstrateNodeStreamClient* client,
      const int count,
      const std::function<state_machine::QueueMessage(int)>& makeMessage) {
    std::vector<std::future<absl::Status>> results;
    for (int index = 0; index < count; ++index) {
      results.push_back(std::async(
          std::launch::async, [client, index, message = makeMessage(index)] {
            const std::string connectionId =
                "50000000-0000-4000-8000-000000000001";
            const std::string requestId =
                "scripted-enqueue-" + std::to_string(index);
            return folly::coro::blockingWait(
                client->co_enqueue(connectionId, message, requestId));
          }));
    }
    return results;
  }

  std::vector<std::unique_ptr<Replica>> replicas_;
};

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_concurrentOperationsOnADeadLeaderReplaceTheStreamOnce) {
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kHold);
  Replica* replacement =
      addReplica("replacement", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClient client(
      leader->target() + "," + replacement->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // Eight operations share the one stream, and the leader holds them all.
  constexpr int kOperations = 8;
  std::vector<std::future<absl::Status>> results =
      enqueueConcurrently(&client, kOperations, &messageNumbered);
  ASSERT_TRUE(leader->node->waitForOperationsReceived(kOperations));

  // The leader dies with every operation in flight: the stream ends for all
  // eight at once.
  kill(leader);

  for (std::future<absl::Status>& result : results) {
    ASSERT_EQ(result.wait_for(kHangGuard), std::future_status::ready)
        << "an operation never returned after the leader died";
    const absl::Status status = result.get();
    EXPECT_TRUE(status.ok()) << status;
  }
  // One dead stream, one replacement: the operations the leader's death
  // failed send again on the new stream instead of each restarting it, which
  // would fail every other operation on it again.
  EXPECT_EQ(client.reconnectGeneration(), 1u);
  EXPECT_EQ(replacement->node->streamsOpened(), 1);
  EXPECT_EQ(replacement->node->operationsAnswered(), kOperations);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_operationsOutlastAFiveSecondElection) {
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* follower =
      addReplica("follower", ScriptedSubstrateNode::Mode::kLeaderRequired);
  internal::OpNetSubstrateNodeStreamClient client(
      leader->target() + "," + follower->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // The leader dies. For five seconds the remaining replica knows no leader
  // and refuses with "leader required"; then it wins the election.
  kill(leader);
  constexpr auto kElection = std::chrono::seconds(5);
  const auto electionStart = std::chrono::steady_clock::now();
  std::thread election([follower, kElection] {
    std::this_thread::sleep_for(kElection);
    follower->node->setMode(ScriptedSubstrateNode::Mode::kAnswer);
  });

  // Each message's own deadline is well past the election.
  const int64_t deadlineUnixMicros =
      std::chrono::duration_cast<std::chrono::microseconds>(
          (std::chrono::system_clock::now() + std::chrono::seconds(45))
              .time_since_epoch())
          .count();
  constexpr int kOperations = 4;
  std::vector<std::future<absl::Status>> results = enqueueConcurrently(
      &client, kOperations, [deadlineUnixMicros](const int index) {
        state_machine::QueueMessage message = messageNumbered(index);
        message.set_deadline_unix_micros(deadlineUnixMicros);
        return message;
      });

  for (std::future<absl::Status>& result : results) {
    ASSERT_EQ(result.wait_for(kHangGuard), std::future_status::ready)
        << "an operation never returned after the election";
    const absl::Status status = result.get();
    EXPECT_TRUE(status.ok()) << status;
  }
  election.join();
  EXPECT_GE(std::chrono::steady_clock::now() - electionStart, kElection);
  EXPECT_EQ(follower->node->operationsAnswered(), kOperations);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_redirectToADeadLeaderMovesToTheRemainingReplica) {
  Replica* follower =
      addReplica("follower", ScriptedSubstrateNode::Mode::kRedirect);
  Replica* deadLeader = addReplica("dead", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* replacement =
      addReplica("replacement", ScriptedSubstrateNode::Mode::kAnswer);
  // The follower has not seen the election and keeps naming the dead leader.
  follower->node->setMode(
      ScriptedSubstrateNode::Mode::kRedirect, deadLeader->target());
  internal::OpNetSubstrateNodeStreamClient client(
      follower->target() + "," + deadLeader->target() + "," +
      replacement->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());
  kill(deadLeader);

  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_enqueue(
      connectionId, messageNumbered(0), "scripted-redirect-to-dead"));
  // The reconnect asked for the dead leader, could not reach it and came back
  // to the follower; the client counted the leader as failed, so when the
  // follower named it again the operation moved to the replica it had not
  // tried instead of following the redirect back.
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(replacement->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

// Waits out a backoff until the test opens it, and tells the test when the
// client is waiting.
class BackoffGate final {
 public:
  folly::coro::Task<void> co_wait() {
    noteWait();
    co_await opened_;
  }

  void noteWait() {
    std::lock_guard<std::mutex> lock(mutex_);
    ++waits_;
    changed_.notify_all();
  }

  bool waitForAWait() { return waitForWaits(1); }

  bool waitForWaits(const int expected) {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(
        lock, kHangGuard, [this, expected] { return waits_ >= expected; });
  }

  void open() { opened_.post(); }

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  int waits_ = 0;
  folly::coro::Baton opened_;
};

folly::coro::Task<void> co_markRan(std::promise<void>* ran) {
  ran->set_value();
  co_return;
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_backoffLeavesTheExecutorFree) {
  Replica* first =
      addReplica("first", ScriptedSubstrateNode::Mode::kLeaderRequired);
  Replica* second =
      addReplica("second", ScriptedSubstrateNode::Mode::kLeaderRequired);
  BackoffGate gate;
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.sleep = [&gate](std::chrono::milliseconds) { return gate.co_wait(); };
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // One executor thread runs both the operation and the probe below.
  folly::CPUThreadPoolExecutor executor(1);
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const state_machine::QueueMessage message = messageNumbered(0);
  const std::string requestId = "scripted-backoff";
  folly::SemiFuture<absl::Status> operation =
      client.co_enqueue(connectionId, message, requestId)
          .scheduleOn(folly::getKeepAliveToken(executor))
          .start();
  // Whatever an assertion below does, the backoff opens and the replicas
  // answer, so the operation can finish before the client goes away.
  struct FinishOnExit {
    BackoffGate* gate;
    Replica* replica;
    folly::SemiFuture<absl::Status>* operation;
    ~FinishOnExit() {
      replica->node->setMode(ScriptedSubstrateNode::Mode::kAnswer);
      gate->open();
      std::move(*operation).wait(kHangGuard);
    }
  } finishOnExit{&gate, second, &operation};

  // The first replica refused; the operation backs off before moving on.
  ASSERT_TRUE(gate.waitForAWait()) << "the operation never backed off";

  std::promise<void> probeRan;
  std::future<void> probeRanFuture = probeRan.get_future();
  co_markRan(&probeRan).scheduleOn(folly::getKeepAliveToken(executor)).start();
  ASSERT_EQ(
      probeRanFuture.wait_for(std::chrono::seconds(30)), std::future_status::ready)
      << "another coroutine on the executor could not run during the backoff";
  EXPECT_FALSE(operation.isReady())
      << "the probe ran only after the operation had left its backoff";
  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_retryStopsAtTheMessageDeadline) {
  Replica* first =
      addReplica("first", ScriptedSubstrateNode::Mode::kLeaderRequired);
  Replica* second =
      addReplica("second", ScriptedSubstrateNode::Mode::kLeaderRequired);
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // No leader for the rest of the test; the message is due in three seconds.
  constexpr auto kDeadline = std::chrono::seconds(3);
  state_machine::QueueMessage message = messageNumbered(0);
  message.set_deadline_unix_micros(
      std::chrono::duration_cast<std::chrono::microseconds>(
          (std::chrono::system_clock::now() + kDeadline).time_since_epoch())
          .count());
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const auto start = std::chrono::steady_clock::now();
  const absl::Status status = folly::coro::blockingWait(
      client.co_enqueue(connectionId, message, "scripted-deadline"));
  const auto elapsed = std::chrono::steady_clock::now() - start;

  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  // It kept retrying towards the deadline, and stopped there rather than
  // spending the whole retry budget on a message already due.
  EXPECT_GE(elapsed, std::chrono::seconds(1));
  EXPECT_LT(elapsed, std::chrono::seconds(20));

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_failedReconnectRotatesToTheNextTarget) {
  // Four seeds, so a reconnect fails once three of them fail: the leader, and
  // two replicas whose addresses are dead.
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* deadOne = addReplica("dead-one", ScriptedSubstrateNode::Mode::kAnswer, false);
  Replica* deadTwo = addReplica("dead-two", ScriptedSubstrateNode::Mode::kAnswer, false);
  Replica* replacement =
      addReplica("replacement", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClient client(
      leader->target() + "," + deadOne->target() + "," + deadTwo->target() +
      "," + replacement->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());
  kill(leader);

  // The reconnects to the first dead replica and then the second fail (each
  // also finds the leader and the other dead replica down, a majority); the
  // operation moves on each time, to the replacement last.
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_enqueue(
      connectionId, messageNumbered(0), "scripted-failed-reconnect"));
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(replacement->node->operationsAnswered(), 1);
  EXPECT_EQ(client.reconnectGeneration(), 1u);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_concurrentOperationsShareOneFailedReconnect) {
  // Two live replicas refuse every stream, so each reconnect that reaches
  // them fails, and they count how often they were dialled.
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kHold);
  Replica* refusingOne =
      addReplica("refusing-one", ScriptedSubstrateNode::Mode::kRefuseStream);
  Replica* refusingTwo =
      addReplica("refusing-two", ScriptedSubstrateNode::Mode::kRefuseStream);
  Replica* replacement =
      addReplica("replacement", ScriptedSubstrateNode::Mode::kAnswer);
  BackoffGate gate;
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.sleep = [&gate](std::chrono::milliseconds) { return gate.co_wait(); };
  internal::OpNetSubstrateNodeStreamClient client(
      leader->target() + "," + refusingOne->target() + "," +
          refusingTwo->target() + "," + replacement->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // Four operations on one executor thread, all held by the leader.
  constexpr int kOperations = 4;
  folly::CPUThreadPoolExecutor executor(1);
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  std::vector<state_machine::QueueMessage> messages;
  std::vector<std::string> requestIds;
  for (int index = 0; index < kOperations; ++index) {
    messages.push_back(messageNumbered(index));
    requestIds.push_back("scripted-shared-" + std::to_string(index));
  }
  std::vector<folly::SemiFuture<absl::Status>> operations;
  for (int index = 0; index < kOperations; ++index) {
    operations.push_back(
        client.co_enqueue(connectionId, messages[index], requestIds[index])
            .scheduleOn(folly::getKeepAliveToken(executor))
            .start());
  }
  struct OpenOnExit {
    BackoffGate* gate;
    ~OpenOnExit() { gate->open(); }
  } openOnExit{&gate};
  ASSERT_TRUE(leader->node->waitForOperationsReceived(kOperations));

  // The leader dies under all four; they back off together, then try to
  // replace the stream at once.
  kill(leader);
  ASSERT_TRUE(gate.waitForWaits(kOperations));
  gate.open();
  for (folly::SemiFuture<absl::Status>& operation : operations) {
    const absl::Status status = std::move(operation).get(kHangGuard);
    EXPECT_TRUE(status.ok()) << status;
  }

  EXPECT_EQ(client.reconnectGeneration(), 1u);
  EXPECT_EQ(replacement->node->streamsOpened(), 1);
  // Shared, the two failed reconnects (to the first refusing replica, then
  // the second) dial the refusing replicas 3 + 2 = 5 times. Each operation
  // reconnecting on its own would dial them about four times as often; the
  // bound leaves room for one operation arriving after an attempt finished.
  const int refusedDials =
      refusingOne->node->streamsOpened() + refusingTwo->node->streamsOpened();
  EXPECT_LE(refusedDials, 8) << "refusing replicas were dialled " << refusedDials
                             << " times; failed reconnects were not shared";

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_shutdownOrCancelDuringABackoffReturnsCancelledWithoutReconnecting) {
  for (const bool shutDown : {true, false}) {
    SCOPED_TRACE(shutDown ? "co_shutdown" : "cancelInFlightRequests");
    Replica* first = addReplica(
        shutDown ? "first-shutdown" : "first-cancel",
        ScriptedSubstrateNode::Mode::kLeaderRequired);
    Replica* second = addReplica(
        shutDown ? "second-shutdown" : "second-cancel",
        ScriptedSubstrateNode::Mode::kAnswer);
    BackoffGate gate;
    internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
    retryPolicy.sleep = [&gate](std::chrono::milliseconds) { return gate.co_wait(); };
    internal::OpNetSubstrateNodeStreamClient client(
        first->target() + "," + second->target(),
        internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
        "",
        retryPolicy);
    ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

    std::future<absl::Status> result = std::async(std::launch::async, [&client] {
      const std::string connectionId = "50000000-0000-4000-8000-000000000001";
      return folly::coro::blockingWait(client.co_enqueue(
          connectionId, messageNumbered(0), "scripted-cancel-backoff"));
    });
    struct OpenOnExit {
      BackoffGate* gate;
      ~OpenOnExit() { gate->open(); }
    } openOnExit{&gate};
    // The first replica refused; the operation backs off before moving on.
    ASSERT_TRUE(gate.waitForAWait());
    if (shutDown) {
      folly::coro::blockingWait(client.co_shutdown());
    } else {
      client.cancelInFlightRequests();
    }
    gate.open();

    ASSERT_EQ(result.wait_for(kHangGuard), std::future_status::ready);
    const absl::Status status = result.get();
    EXPECT_EQ(status.code(), absl::StatusCode::kCancelled) << status;
    EXPECT_EQ(second->node->streamsOpened(), 0)
        << "a cancelled operation must not reconnect";
    folly::coro::blockingWait(client.co_shutdown());
  }
}

folly::coro::Task<void> co_noteThenSleep(
    BackoffGate* gate,
    const std::chrono::milliseconds delay) {
  gate->noteWait();
  co_await folly::coro::sleepReturnEarlyOnCancel(delay);
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_cancelInFlightRequestsCutsALongBackoffShort) {
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kLeaderRequired);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kLeaderRequired);
  // A real sleep of 30 s per backoff, longer than the test lets the operation
  // take after the cancel.
  BackoffGate entered;
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.initialBackoff = std::chrono::seconds(30);
  retryPolicy.maxBackoff = std::chrono::seconds(30);
  retryPolicy.retryBudget = std::chrono::seconds(120);
  retryPolicy.sleep = [&entered](const std::chrono::milliseconds delay) {
    return co_noteThenSleep(&entered, delay);
  };
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  std::future<absl::Status> result = std::async(std::launch::async, [&client] {
    const std::string connectionId = "50000000-0000-4000-8000-000000000001";
    return folly::coro::blockingWait(client.co_enqueue(
        connectionId, messageNumbered(0), "scripted-long-backoff"));
  });
  ASSERT_TRUE(entered.waitForAWait());

  const auto cancelledAt = std::chrono::steady_clock::now();
  client.cancelInFlightRequests();
  ASSERT_EQ(result.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = result.get();
  EXPECT_EQ(status.code(), absl::StatusCode::kCancelled) << status;
  EXPECT_LT(std::chrono::steady_clock::now() - cancelledAt, std::chrono::seconds(15))
      << "the cancelled operation slept out its backoff";

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_startWaitsOutAnElection) {
  // No replica is up when the client starts; one comes up two seconds later.
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kAnswer, false);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kAnswer, false);
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target());

  std::future<absl::Status> started = std::async(
      std::launch::async, [&client] { return folly::coro::blockingWait(client.co_start()); });
  std::this_thread::sleep_for(std::chrono::seconds(2));
  ASSERT_NE(started.wait_for(std::chrono::seconds(0)), std::future_status::ready)
      << "co_start() gave up while no replica was up: " << started.get();
  ASSERT_TRUE(second->start());

  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_enqueue(
      connectionId, messageNumbered(0), "scripted-after-start"));
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(second->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_nackAllStopsAtItsDeadline) {
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kLeaderRequired);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kLeaderRequired);
  internal::OpNetSubstrateNodeStreamClient client(first->target() + "," + second->target());
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  // No leader for the rest of the test; a teardown gives the nackAll 2 s.
  const auto start = std::chrono::steady_clock::now();
  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_nackAll(
      connectionId, "scripted-nack-all", start + std::chrono::seconds(2)));
  const auto elapsed = std::chrono::steady_clock::now() - start;

  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  EXPECT_GE(elapsed, std::chrono::seconds(1));
  EXPECT_LT(elapsed, std::chrono::seconds(20))
      << "the nackAll retried past its deadline";

  folly::coro::blockingWait(client.co_shutdown());
}


// A blackholed address for the scripted tests: accepts the connection and
// never completes the HTTP/2 handshake.
std::unique_ptr<test_support::BlackholeListener> startBlackhole(
    const std::string& name, const void* owner) {
  auto listener = std::make_unique<test_support::BlackholeListener>(
      std::filesystem::temp_directory_path() /
      ("opnet_substrate_blackhole_" + name + "_" + std::to_string(::getpid()) +
       "_" + std::to_string(reinterpret_cast<uintptr_t>(owner)) + ".sock"));
  EXPECT_TRUE(listener->start());
  return listener;
}

// Long enough that a loaded test machine finishes a healthy attempt well
// inside it, short next to gRPC's 20 s connect timeout that bounded an
// attempt before the deadline existed.
constexpr auto kTestAttemptDeadline = std::chrono::seconds(3);

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_blackholedTargetCostsOneDeadlinePerAttempt) {
  std::unique_ptr<test_support::BlackholeListener> blackhole =
      startBlackhole("first", this);
  Replica* healthy = addReplica("healthy", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  internal::OpNetSubstrateNodeStreamClient client(
      blackhole->target() + "," + healthy->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  const auto start = std::chrono::steady_clock::now();
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready)
      << "the start never moved past the blackholed target";
  const auto elapsed = std::chrono::steady_clock::now() - start;
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;

  // One attempt at the blackholed target, ended by one deadline, then the
  // healthy one: the start took at least the deadline and less than two.
  EXPECT_EQ(blackhole->connectionsAccepted(), 1);
  EXPECT_EQ(healthy->node->streamsOpened(), 1);
  EXPECT_GE(elapsed, kTestAttemptDeadline);

  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_enqueue(
      connectionId, messageNumbered(0), "scripted-after-blackhole"));
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(healthy->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_unansweredHelloCostsOneDeadline) {
  Replica* silent = addReplica("silent", ScriptedSubstrateNode::Mode::kSilent);
  Replica* healthy = addReplica("healthy", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  internal::OpNetSubstrateNodeStreamClient client(
      silent->target() + "," + healthy->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  const auto start = std::chrono::steady_clock::now();
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready)
      << "the start waited on a hello nobody answers";
  const auto elapsed = std::chrono::steady_clock::now() - start;
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;

  EXPECT_EQ(silent->node->hellosIgnored(), 1);
  EXPECT_EQ(healthy->node->streamsOpened(), 1);
  EXPECT_GE(elapsed, kTestAttemptDeadline);

  const std::string connectionId = "50000000-0000-4000-8000-000000000001";
  const absl::Status status = folly::coro::blockingWait(client.co_enqueue(
      connectionId, messageNumbered(0), "scripted-after-silent-hello"));
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_EQ(healthy->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

// A replica that leaves more hellos unanswered than the timeouts allowed per
// target, then answers: the start keeps dialling it within its retry budget
// rather than failing once every target (here the only one, as on a `test`
// shape's 1/1 substrate) has timed out that many times.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_startOutlastsMoreHelloTimeoutsThanTheLimitPerTarget) {
  Replica* only = addReplica("only", ScriptedSubstrateNode::Mode::kAnswer);
  only->node->ignoreNextHellos(4);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  retryPolicy.maxTimedOutAttemptsPerTarget = 3;
  internal::OpNetSubstrateNodeStreamClient client(
      only->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = started.get();
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(only->node->hellosIgnored(), 4);
  EXPECT_EQ(only->node->streamsOpened(), 5);

  folly::coro::blockingWait(client.co_shutdown());
}

// The same for an operation: the only replica restarts and leaves its first
// hellos unanswered for longer than the timeouts allowed per target; the
// operation waits for it within its retry budget.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_operationOutlastsMoreHelloTimeoutsThanTheLimitPerTarget) {
  Replica* only = addReplica("only", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  retryPolicy.maxTimedOutAttemptsPerTarget = 3;
  internal::OpNetSubstrateNodeStreamClient client(
      only->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);
  ASSERT_TRUE(folly::coro::blockingWait(client.co_start()).ok());

  only->node->ignoreNextHellos(4);
  kill(only);
  ASSERT_TRUE(only->start());

  std::future<absl::Status> enqueued = std::async(std::launch::async, [&client] {
    return folly::coro::blockingWait(client.co_enqueue(
        "50000000-0000-4000-8000-000000000001",
        messageNumbered(0),
        "scripted-after-slow-restart"));
  });
  ASSERT_EQ(enqueued.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = enqueued.get();
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(only->node->hellosIgnored(), 4);
  EXPECT_EQ(only->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

// The leader's hello times out more often than the limit per target while
// the followers answer theirs and redirect every operation to it. Once every
// follower has named it, the operation dials the leader again despite its
// timeouts, and is answered when the leader recovers, instead of cycling
// between followers for the rest of its budget.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_leaderWhoseHelloTimedOutIsDialledWhenEveryFollowerNamesIt) {
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kRedirect);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kRedirect);
  first->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, leader->target());
  second->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, leader->target());
  leader->node->ignoreNextHellos(3);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  retryPolicy.maxTimedOutAttemptsPerTarget = 3;
  // Ends inside the hang guard, so cycling between the followers for the
  // whole budget fails the operation rather than hanging the test.
  retryPolicy.retryBudget = std::chrono::seconds(40);
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target() + "," + leader->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  std::future<absl::Status> enqueued = std::async(std::launch::async, [&client] {
    return folly::coro::blockingWait(client.co_enqueue(
        "50000000-0000-4000-8000-000000000001",
        messageNumbered(0),
        "scripted-slow-leader"));
  });
  ASSERT_EQ(enqueued.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = enqueued.get();
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(leader->node->hellosIgnored(), 3);
  EXPECT_EQ(leader->node->operationsAnswered(), 1);

  folly::coro::blockingWait(client.co_shutdown());
}

// A live leader whose hello timed out once, so it cools down, is reached
// through the probe the followers' redirects trigger, with the default
// cool-down: the operation does not cycle between the followers until the
// cool-down ends.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_coolingLeaderTheFollowersNameIsReachedByOneProbe) {
  Replica* leader = addReplica("leader", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kRedirect);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kRedirect);
  first->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, leader->target());
  second->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, leader->target());
  leader->node->ignoreNextHellos(1);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  internal::OpNetSubstrateNodeStreamClient client(
      leader->target() + "," + first->target() + "," + second->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  // The start's hello to the leader times out, which starts its cool-down,
  // and the stream lands on a follower.
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  ASSERT_EQ(leader->node->hellosIgnored(), 1);

  std::future<absl::Status> enqueued = std::async(std::launch::async, [&client] {
    return folly::coro::blockingWait(client.co_enqueue(
        "50000000-0000-4000-8000-000000000001",
        messageNumbered(0),
        "scripted-cooling-live-leader"));
  });
  ASSERT_EQ(enqueued.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = enqueued.get();
  ASSERT_TRUE(status.ok()) << status;
  EXPECT_EQ(leader->node->operationsAnswered(), 1);
  // Each follower redirected the operation once; then the probe reached the
  // leader. Waiting out the cool-down would cycle between them.
  EXPECT_LE(
      first->node->operationKinds().size() + second->node->operationKinds().size(),
      2u);

  folly::coro::blockingWait(client.co_shutdown());
}

// Operations that the survivors all redirect to a cooling dead leader share
// one probe of it: one dial for all of them, not one per operation.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_operationsRedirectedToACoolingDeadLeaderShareOneProbe) {
  constexpr int kOperations = 6;
  std::unique_ptr<test_support::BlackholeListener> deadLeader =
      startBlackhole("dead_leader", this);
  Replica* first = addReplica("first", ScriptedSubstrateNode::Mode::kRedirect);
  Replica* second = addReplica("second", ScriptedSubstrateNode::Mode::kRedirect);
  first->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, deadLeader->target());
  second->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, deadLeader->target());
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  // Every backoff is 2 s and the budget 6 s: the operations move to the
  // second survivor together (2 s), probe together (3 s), and give up at the
  // next backoff, so the run has exactly one probe cycle.
  retryPolicy.initialBackoff = std::chrono::seconds(2);
  retryPolicy.maxBackoff = std::chrono::seconds(2);
  retryPolicy.reconnectJitterMax = std::chrono::milliseconds(0);
  retryPolicy.retryBudget = std::chrono::seconds(6);
  internal::OpNetSubstrateNodeStreamClient client(
      deadLeader->target() + "," + first->target() + "," + second->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  // The start pays one deadline on the dead leader, which starts its
  // cool-down, and lands on a survivor.
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  ASSERT_EQ(deadLeader->connectionsAccepted(), 1);

  std::vector<std::future<absl::Status>> results = enqueueConcurrently(
      &client, kOperations, [](const int index) { return messageNumbered(index); });
  for (std::future<absl::Status>& result : results) {
    ASSERT_EQ(result.wait_for(kHangGuard), std::future_status::ready);
    const absl::Status status = result.get();
    EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  }

  // The start's dial and one probe.
  EXPECT_EQ(deadLeader->connectionsAccepted(), 2);

  folly::coro::blockingWait(client.co_shutdown());
}

// Every target blackholed: the start keeps dialling them until its retry
// budget is spent, not only until each has timed out the limit per target.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_everyTargetBlackholedIsRetriedUntilTheBudgetEnds) {
  std::unique_ptr<test_support::BlackholeListener> first =
      startBlackhole("first", this);
  std::unique_ptr<test_support::BlackholeListener> second =
      startBlackhole("second", this);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = std::chrono::seconds(1);
  retryPolicy.maxTimedOutAttemptsPerTarget = 3;
  // Room for more than three timed-out attempts per target.
  retryPolicy.retryBudget = std::chrono::seconds(12);
  internal::OpNetSubstrateNodeStreamClient client(
      first->target() + "," + second->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  const auto start = std::chrono::steady_clock::now();
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready)
      << "the start kept dialling blackholed targets past its budget";
  const auto elapsed = std::chrono::steady_clock::now() - start;
  const absl::Status status = started.get();

  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  // More attempts than the limit of three per target: the start went on
  // after both targets reached it, until the budget ran out.
  EXPECT_GT(first->connectionsAccepted() + second->connectionsAccepted(), 6);
  EXPECT_GE(elapsed, retryPolicy.retryBudget - retryPolicy.maxBackoff -
                retryPolicy.reconnectJitterMax);

  folly::coro::blockingWait(client.co_shutdown());
}

// The default cool-down is one value for every cluster shape, longer than a
// substrate election (2.3-3.5 s measured on GKE, stress run 5): a shorter one
// let reconnects dial the dead leader first again while the survivors were
// still voting, one attempt deadline each.
TEST(
    OpNetSubstrateNodeStreamClientRetryPolicyDefaultsTest,
    test_failedTargetCooldownDefaultOutlastsAnElection) {
  const internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  EXPECT_EQ(retryPolicy.failedTargetCooldown, std::chrono::milliseconds(5000));
  EXPECT_EQ(internal::defaultFailedTargetCooldown(), std::chrono::milliseconds(5000));
  // Independent of the attempt deadline a shape sets.
  EXPECT_GT(
      retryPolicy.failedTargetCooldown,
      retryPolicy.attemptDeadline * retryPolicy.maxTimedOutAttemptsPerTarget);
}

// A target whose reconnect attempt timed out stays demoted for the whole
// client, not only for the operation that paid for it: the next operation
// whose reconnect asks for it (a survivor redirecting to the dead leader
// before it learns of the election) tries the healthy targets first and does
// not spend a second deadline on it.
TEST_F(
    OpNetSubstrateNodeStreamClientScriptedFailoverTest,
    test_targetThatTimedOutIsTriedLastByTheNextOperation) {
  std::unique_ptr<test_support::BlackholeListener> deadLeader =
      startBlackhole("dead_leader", this);
  Replica* stale = addReplica("stale", ScriptedSubstrateNode::Mode::kAnswer);
  Replica* newLeader = addReplica("new_leader", ScriptedSubstrateNode::Mode::kAnswer);
  internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.attemptDeadline = kTestAttemptDeadline;
  // Never expires within the test.
  retryPolicy.failedTargetCooldown = kHangGuard;
  internal::OpNetSubstrateNodeStreamClient client(
      deadLeader->target() + "," + stale->target() + "," + newLeader->target(),
      internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      "",
      retryPolicy);

  // The first stream pays one deadline on the dead leader and lands on the
  // stale replica.
  std::future<absl::Status> started = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  ASSERT_EQ(started.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status startStatus = started.get();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  ASSERT_EQ(deadLeader->connectionsAccepted(), 1);
  ASSERT_EQ(stale->node->streamsOpened(), 1);

  // The stale replica still names the dead leader. Another operation follows
  // that redirect: its reconnect asks for the dead leader.
  stale->node->setMode(ScriptedSubstrateNode::Mode::kRedirect, deadLeader->target());
  std::future<absl::Status> enqueued = std::async(std::launch::async, [&client] {
    return folly::coro::blockingWait(client.co_enqueue(
        "50000000-0000-4000-8000-000000000001",
        messageNumbered(0),
        "scripted-after-dead-leader"));
  });
  ASSERT_EQ(enqueued.wait_for(kHangGuard), std::future_status::ready);
  const absl::Status status = enqueued.get();
  ASSERT_TRUE(status.ok()) << status;

  // Answered by the new leader without dialling the dead one again.
  EXPECT_EQ(newLeader->node->operationsAnswered(), 1);
  EXPECT_EQ(deadLeader->connectionsAccepted(), 1)
      << "the operation spent another deadline on the target that timed out";

  folly::coro::blockingWait(client.co_shutdown());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
