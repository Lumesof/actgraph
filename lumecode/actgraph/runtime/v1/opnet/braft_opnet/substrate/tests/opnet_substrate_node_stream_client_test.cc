#include <grpcpp/grpcpp.h>
#include <grpcpp/support/server_interceptor.h>

#include <atomic>
#include <cstdint>
#include <chrono>
#include <condition_variable>
#include <filesystem>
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
#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr char kLeaderAlias[] = "leader-alias";
constexpr char kFollowerAlias[] = "follower-alias";
constexpr char kValidMessageId[] = "40000000-0000-4000-8000-000000000001";

// Counts the DataPlaneStream calls a server accepts, so a test can tell
// whether a client dialled a new stream. Adds no interceptor to the call.
class StreamCountingInterceptorFactory final
    : public ::grpc::experimental::ServerInterceptorFactoryInterface {
 public:
  explicit StreamCountingInterceptorFactory(std::atomic<int>* streamCount)
      : streamCount_(streamCount) {}

  ::grpc::experimental::Interceptor* CreateServerInterceptor(
      ::grpc::experimental::ServerRpcInfo* info) override {
    if (std::string(info->method()).find("DataPlaneStream") != std::string::npos) {
      streamCount_->fetch_add(1);
    }
    return nullptr;
  }

 private:
  std::atomic<int>* streamCount_;
};

// Holds the server's first message on each DataPlaneStream -- the hello
// response -- until the test opens the gate, and counts the streams the
// server still has open. A test uses it to run a client step between the
// client sending its hello and receiving the answer.
class HelloGate final {
 public:
  void markHelloHeld() {
    std::lock_guard<std::mutex> lock(mutex_);
    helloHeld_ = true;
    changed_.notify_all();
  }

  void waitForRelease() {
    std::unique_lock<std::mutex> lock(mutex_);
    changed_.wait_for(lock, kHangGuard, [this] { return released_; });
  }

  void release() {
    std::lock_guard<std::mutex> lock(mutex_);
    released_ = true;
    changed_.notify_all();
  }

  bool waitForHelloHeld() {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(lock, kHangGuard, [this] { return helloHeld_; });
  }

  void noteStreamOpened() {
    std::lock_guard<std::mutex> lock(mutex_);
    ++openStreams_;
    changed_.notify_all();
  }

  void noteStreamClosed() {
    std::lock_guard<std::mutex> lock(mutex_);
    --openStreams_;
    changed_.notify_all();
  }

  int openStreams() {
    std::lock_guard<std::mutex> lock(mutex_);
    return openStreams_;
  }

  bool waitForOpenStreams(const int expected) {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(
        lock, kHangGuard, [this, expected] { return openStreams_ == expected; });
  }

  static constexpr auto kHangGuard = std::chrono::seconds(60);

 private:
  std::mutex mutex_;
  std::condition_variable changed_;
  bool helloHeld_ = false;
  bool released_ = false;
  int openStreams_ = 0;
};

// gRPC destroys a call's interceptors when the call is finished, so the
// destructor is where the server has closed the stream.
class HelloGateInterceptor final : public ::grpc::experimental::Interceptor {
 public:
  explicit HelloGateInterceptor(HelloGate* gate) : gate_(gate) {
    gate_->noteStreamOpened();
  }

  ~HelloGateInterceptor() override { gate_->noteStreamClosed(); }

  void Intercept(::grpc::experimental::InterceptorBatchMethods* methods) override {
    if (!helloSent_ &&
        methods->QueryInterceptionHookPoint(
            ::grpc::experimental::InterceptionHookPoints::PRE_SEND_MESSAGE)) {
      helloSent_ = true;
      gate_->markHelloHeld();
      gate_->waitForRelease();
    }
    methods->Proceed();
  }

 private:
  HelloGate* gate_;
  bool helloSent_ = false;
};

class HelloGateInterceptorFactory final
    : public ::grpc::experimental::ServerInterceptorFactoryInterface {
 public:
  explicit HelloGateInterceptorFactory(HelloGate* gate) : gate_(gate) {}

  ::grpc::experimental::Interceptor* CreateServerInterceptor(
      ::grpc::experimental::ServerRpcInfo* info) override {
    if (std::string(info->method()).find("DataPlaneStream") == std::string::npos) {
      return nullptr;
    }
    return new HelloGateInterceptor(gate_);
  }

 private:
  HelloGate* gate_;
};

class OpNetSubstrateNodeStreamClientRedirectTest : public ::testing::Test {
 protected:
  void SetUp() override {
    leaderSocketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_stream_leader_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    followerSocketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_stream_follower_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
    std::filesystem::remove(leaderSocketPath_);
    std::filesystem::remove(followerSocketPath_);

    leaderExecutor_ = std::make_unique<FakeReplicatedExecutor>();
    leaderExecutor_->setLeader(true);
    leaderExecutor_->setLeaderAddress(kLeaderAlias);
    leaderAdapter_ =
        std::make_unique<OpNetSubstrateStateMachineAdapter>(leaderExecutor_.get());
    ASSERT_TRUE(leaderAdapter_->start().ok());
    leaderService_ =
        std::make_unique<OpNetSubstrateNodeGrpcService>(leaderAdapter_.get());
    leaderServer_ = _startServer(
        leaderSocketPath_, leaderService_.get(), &leaderStreamCount_);
    ASSERT_NE(leaderServer_, nullptr);

    followerExecutor_ = std::make_unique<FakeReplicatedExecutor>();
    followerExecutor_->setLeader(false);
    followerExecutor_->setLeaderAddress(kLeaderAlias);
    followerAdapter_ =
        std::make_unique<OpNetSubstrateStateMachineAdapter>(followerExecutor_.get());
    ASSERT_TRUE(followerAdapter_->start().ok());
    auto leaderTargets = std::make_shared<const std::unordered_map<std::string, std::string>>(
        std::unordered_map<std::string, std::string>{
            {kLeaderAlias, "unix://" + leaderSocketPath_.string()},
            {kFollowerAlias, "unix://" + followerSocketPath_.string()},
        });
    followerService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(
        followerAdapter_.get(),
        std::move(leaderTargets));
    followerServer_ = _startServer(
        followerSocketPath_, followerService_.get());
    ASSERT_NE(followerServer_, nullptr);
  }

  void TearDown() override {
    _shutdownServer(&followerServer_);
    _shutdownServer(&leaderServer_);
    // The services hold the adapters and unregister from them when destroyed.
    followerService_.reset();
    leaderService_.reset();
    if (followerAdapter_ != nullptr) {
      EXPECT_TRUE(followerAdapter_->stop().ok());
      followerAdapter_.reset();
    }
    if (leaderAdapter_ != nullptr) {
      EXPECT_TRUE(leaderAdapter_->stop().ok());
      leaderAdapter_.reset();
    }
    std::filesystem::remove(followerSocketPath_);
    std::filesystem::remove(leaderSocketPath_);
  }

  std::unique_ptr<::grpc::Server> _startServer(
      const std::filesystem::path& socketPath,
      ::grpc::Service* service,
      std::atomic<int>* streamCount = nullptr,
      HelloGate* helloGate = nullptr) {
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        "unix://" + socketPath.string(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(service);
    std::vector<std::unique_ptr<
        ::grpc::experimental::ServerInterceptorFactoryInterface>>
        creators;
    if (streamCount != nullptr) {
      creators.push_back(
          std::make_unique<StreamCountingInterceptorFactory>(streamCount));
    }
    if (helloGate != nullptr) {
      creators.push_back(std::make_unique<HelloGateInterceptorFactory>(helloGate));
    }
    if (!creators.empty()) {
      builder.experimental().SetInterceptorCreators(std::move(creators));
    }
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
  std::atomic<int> leaderStreamCount_{0};

  std::unique_ptr<FakeReplicatedExecutor> leaderExecutor_;
  std::unique_ptr<FakeReplicatedExecutor> followerExecutor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> leaderAdapter_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> followerAdapter_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> leaderService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> followerService_;
  std::unique_ptr<::grpc::Server> leaderServer_;
  std::unique_ptr<::grpc::Server> followerServer_;
};

TEST_F(
    OpNetSubstrateNodeStreamClientRedirectTest,
    test_followsHelloRedirectAndUsesLeaderSession) {
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + followerSocketPath_.string());

  const absl::Status startStatus = folly::coro::blockingWait(client.co_start());
  ASSERT_TRUE(startStatus.ok()) << startStatus;

  state_machine::QueueMessage message;
  message.set_message_id(kValidMessageId);
  message.set_payload("payload");
  const absl::Status enqueueStatus = folly::coro::blockingWait(
      client.co_enqueue("not-a-uuid", message, "test-enqueue"));
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kInvalidArgument);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientRedirectTest,
    test_streamBreakRequiresExplicitReconnectInsteadOfSilentReopen) {
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string(),
      /*maxRedirectAttempts=*/1);

  const absl::Status startStatus = folly::coro::blockingWait(client.co_start());
  ASSERT_TRUE(startStatus.ok()) << startStatus;

  if (leaderServer_ != nullptr) {
    _shutdownServer(&leaderServer_);
  }
  std::this_thread::sleep_for(std::chrono::milliseconds(100));
  std::filesystem::remove(leaderSocketPath_);
  leaderServer_ = _startServer(leaderSocketPath_, leaderService_.get());
  ASSERT_NE(leaderServer_, nullptr);
  std::this_thread::sleep_for(std::chrono::milliseconds(100));

  state_machine::QueueMessage message;
  message.set_message_id(kValidMessageId);
  message.set_payload("payload");
  const absl::Status enqueueStatus = folly::coro::blockingWait(
      client.co_enqueue("not-a-uuid", message, "test-after-stream-break"));
  // The session refused to reopen the broken stream by itself; the client
  // replaced it with a new stream, which the leader answered.
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kInvalidArgument)
      << enqueueStatus;
  EXPECT_EQ(client.reconnectGeneration(), 1u);

  folly::coro::blockingWait(client.co_shutdown());
}

TEST_F(
    OpNetSubstrateNodeStreamClientRedirectTest,
    test_shutDownClientRefusesToReconnect) {
  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string());

  const absl::Status startStatus = folly::coro::blockingWait(client.co_start());
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const int streamsBeforeShutdown = leaderStreamCount_.load();
  ASSERT_GE(streamsBeforeShutdown, 1);

  folly::coro::blockingWait(client.co_shutdown());

  // Every operation starts by making sure the stream is ready, which on a
  // client whose stream is down means reconnecting.
  state_machine::QueueMessage message;
  message.set_message_id(kValidMessageId);
  message.set_payload("payload");
  const absl::Status enqueueStatus = folly::coro::blockingWait(
      client.co_enqueue("not-a-uuid", message, "test-after-shutdown"));
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kCancelled) << enqueueStatus;
  const absl::StatusOr<OpNetSubstrateGatherDelivery> gatherResult =
      folly::coro::blockingWait(
          client.co_gather("not-a-uuid", "test-gather-after-shutdown"));
  EXPECT_EQ(gatherResult.status().code(), absl::StatusCode::kCancelled)
      << gatherResult.status();
  const absl::Status restartStatus = folly::coro::blockingWait(client.co_start());
  EXPECT_EQ(restartStatus.code(), absl::StatusCode::kCancelled) << restartStatus;

  EXPECT_EQ(leaderStreamCount_.load(), streamsBeforeShutdown)
      << "a shut-down client must not dial a new stream";
}

TEST_F(
    OpNetSubstrateNodeStreamClientRedirectTest,
    test_shutDownDuringHelloAbandonsTheNewStream) {
  // Serve the leader through a server that holds every hello response, so
  // co_shutdown() runs after the client's hello and before it installs the
  // session the hello opened.
  HelloGate helloGate;
  _shutdownServer(&leaderServer_);
  std::filesystem::remove(leaderSocketPath_);
  leaderServer_ = _startServer(
      leaderSocketPath_, leaderService_.get(), nullptr, &helloGate);
  ASSERT_NE(leaderServer_, nullptr);
  ASSERT_EQ(helloGate.openStreams(), 0);

  internal::OpNetSubstrateNodeStreamClient client(
      "unix://" + leaderSocketPath_.string());
  std::future<absl::Status> startFuture = std::async(
      std::launch::async,
      [&client] { return folly::coro::blockingWait(client.co_start()); });
  // Whatever an assertion below does, the held hello is let go so the
  // server thread and the start call can finish.
  struct ReleaseOnExit {
    HelloGate* gate;
    ~ReleaseOnExit() { gate->release(); }
  } releaseOnExit{&helloGate};

  ASSERT_TRUE(helloGate.waitForHelloHeld())
      << "the client never reached the hello handshake";
  ASSERT_EQ(helloGate.openStreams(), 1);

  folly::coro::blockingWait(client.co_shutdown());
  helloGate.release();

  ASSERT_EQ(
      startFuture.wait_for(HelloGate::kHangGuard), std::future_status::ready)
      << "co_start() did not return after the hello was released";
  const absl::Status startStatus = startFuture.get();
  EXPECT_EQ(startStatus.code(), absl::StatusCode::kCancelled) << startStatus;
  EXPECT_TRUE(helloGate.waitForOpenStreams(0))
      << "the stream opened during shutdown was left open; open_streams="
      << helloGate.openStreams();
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
