#include <grpcpp/grpcpp.h>
#include <sys/stat.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include <folly/coro/Task.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/pump_backoff.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_config.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_uds_bind_policy.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    FakeReplicatedExecutor;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateManagerClient;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateManagerGrpcService;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateNodeGrpcService;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateStateMachineAdapter;

constexpr char kJobId[] = "20000000-0000-4000-8000-000000000001";
constexpr char kNodeId[] = "20000000-0000-4000-8000-000000000002";
constexpr char kScattererId[] = "20000000-0000-4000-8000-000000000003";
constexpr char kGathererId[] = "20000000-0000-4000-8000-000000000004";
constexpr char kIngressQueueId[] = "20000000-0000-4000-8000-000000000005";
constexpr int64_t kGathererDefaultTimeoutMillis = 5000;
constexpr int64_t kGathererPendingAckMaxDurationMillis = 60000;

// Long enough to outlast a 1 ms grace window and prove the expiry branch runs,
// short enough that the deferred join still finishes the test quickly.
constexpr int64_t kParkedPumpMillis = 400;
// Keeps the pump loops from spinning hot while still letting phase 2 observe
// them stop well inside the default grace window.
constexpr int64_t kBriefPumpMillis = 20;
constexpr int64_t kTinyShutdownGraceMillis = 1;
// A long-poll window well past the expiry floor, by which the re-poll test's
// fake clock advances on each expired long poll.
constexpr int64_t kFakeFullLongPollMillis = 20000;

// Records the order in which the sidecar reached the substrate during
// shutdown. Sequence numbers are the observable *effect* of each phase, so an
// ordering assertion cannot pass merely because two log labels are adjacent.
struct SubstrateCallRecorder {
  std::atomic<int64_t> nextSequence{1};
  std::atomic<int64_t> firstNackAllSequence{0};
  // First shutdown of the delivery session's stream, the one nackAll travels
  // on. The gather session's stream closes earlier, in step 2, by design.
  std::atomic<int64_t> firstDeliveryStreamShutdownSequence{0};
  // Stream clients created so far. The runtime starts the delivery session
  // before the gather session, so the first client is the delivery stream.
  std::atomic<int64_t> clientsCreated{0};
  std::atomic<int64_t> nackAllCallCount{0};
  std::atomic<int64_t> pumpMillis{kBriefPumpMillis};
  // Pumps currently inside _park(). The grace-expiry test needs a pump to be
  // genuinely parked before it calls stop(); without that it races the pump
  // loop and sometimes shuts down between iterations, which does not expire
  // the window and so cannot exercise the deferred join.
  std::atomic<int64_t> parkedPumps{0};

  void recordNackAll() {
    nackAllCallCount.fetch_add(1);
    int64_t expected = 0;
    firstNackAllSequence.compare_exchange_strong(
        expected, nextSequence.fetch_add(1));
  }

  void recordDeliveryStreamShutdown() {
    int64_t expected = 0;
    firstDeliveryStreamShutdownSequence.compare_exchange_strong(
        expected, nextSequence.fetch_add(1));
  }

  // When set, dequeue and gather park like a substrate long poll on an idle
  // queue: until cancelInFlightRequests() or co_shutdown() releases them.
  std::atomic<bool> parkUntilReleased{false};
  std::atomic<int64_t> cancelInFlightCallCount{0};
  std::mutex releaseMutex;
  std::condition_variable releaseCv;
  int64_t releaseGeneration = 0;  // Guarded by releaseMutex.

  void releaseParked() {
    {
      std::lock_guard<std::mutex> lock(releaseMutex);
      ++releaseGeneration;
    }
    releaseCv.notify_all();
  }

  // Blocks until the next release. Like a real long poll, a park that begins
  // after a release waits for the following one.
  absl::Status parkUntilRelease() {
    std::unique_lock<std::mutex> lock(releaseMutex);
    const int64_t generation = releaseGeneration;
    parkedPumps.fetch_add(1);
    releaseCv.wait(lock, [this, generation]() {
      return releaseGeneration != generation;
    });
    parkedPumps.fetch_sub(1);
    return absl::CancelledError("fake long poll cancelled");
  }

  // When set, answers every gather instead of the park behaviour above. Set
  // before the runtime starts and read-only afterwards.
  std::function<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>()>
      gatherScript;
  // When set, answers every dequeue instead of the park behaviour above. Set
  // before the runtime starts and read-only afterwards.
  std::function<absl::StatusOr<state_machine::QueueMessage>()> dequeueScript;

  // The stream clients' reconnect generation; a test raises it to stand in
  // for a substrate stream reconnect.
  std::atomic<uint64_t> reconnectGeneration{0};

  // While set, acks wait in co_ack until releaseAcks(), as an ack still on
  // its way to the substrate does.
  std::mutex ackGateMutex;
  std::condition_variable ackGateCv;
  bool holdAcks = false;  // Guarded by ackGateMutex.
  std::atomic<int64_t> acksLanded{0};

  void releaseAcks() {
    {
      std::lock_guard<std::mutex> lock(ackGateMutex);
      holdAcks = false;
    }
    ackGateCv.notify_all();
  }

  void passAckGate() {
    std::unique_lock<std::mutex> lock(ackGateMutex);
    ackGateCv.wait(lock, [this]() { return !holdAcks; });
    acksLanded.fetch_add(1);
  }
};

/**
 * Fake substrate data-plane stream client that stamps a sequence number on the
 * two calls whose relative order section 12.7 makes load-bearing.
 *
 * Thread safety:
 * - Thread-safe. All mutable state lives in the shared recorder's atomics.
 */
class RecordingStreamClient final : public ISubstrateDataPlaneStreamClient {
 public:
  RecordingStreamClient(
      SubstrateCallRecorder* const recorder,
      const bool isDeliveryStream)
      : recorder_(recorder), isDeliveryStream_(isDeliveryStream) {}

  folly::coro::Task<absl::Status> co_start() override {
    co_return absl::OkStatus();
  }

  folly::coro::Task<void> co_shutdown() override {
    if (isDeliveryStream_) {
      recorder_->recordDeliveryStreamShutdown();
    }
    recorder_->releaseParked();
    co_return;
  }

  void cancelInFlightRequests() override {
    recorder_->cancelInFlightCallCount.fetch_add(1);
    recorder_->releaseParked();
  }

  uint64_t reconnectGeneration() const override {
    return recorder_->reconnectGeneration.load();
  }

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string&,
      const state_machine::QueueMessage&,
      const std::string&) override {
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string&,
      const std::string&,
      const std::optional<uint64_t>) override {
    if (recorder_->dequeueScript) {
      co_return recorder_->dequeueScript();
    }
    if (recorder_->parkUntilReleased.load()) {
      co_return recorder_->parkUntilRelease();
    }
    _park();
    co_return absl::NotFoundError("fake substrate has no messages");
  }

  folly::coro::Task<absl::Status> co_scatter(
      const std::string&,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&,
      const state_machine::QueueMessage&,
      int64_t,
      const std::string&) override {
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string&,
      const std::string&,
      const std::optional<uint64_t>) override {
    if (recorder_->gatherScript) {
      co_return recorder_->gatherScript();
    }
    if (recorder_->parkUntilReleased.load()) {
      co_return recorder_->parkUntilRelease();
    }
    _park();
    co_return absl::NotFoundError("fake substrate has no gather deliveries");
  }

  folly::coro::Task<absl::Status> co_ack(
      const std::string&,
      const std::string&,
      const std::string&) override {
    recorder_->passAckGate();
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_extendAck(
      const std::string&,
      const std::string&,
      const std::string&) override {
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nack(
      const std::string&,
      const std::string&,
      const std::string&) override {
    co_return absl::OkStatus();
  }

  folly::coro::Task<absl::Status> co_nackAll(
      const std::string&,
      const std::string&,
      const std::optional<std::chrono::steady_clock::time_point>) override {
    recorder_->recordNackAll();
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

 private:
  // Stands in for a substrate dequeue long poll. Blocking rather than
  // suspending is deliberate: the real pump reaches this through
  // folly::coro::blockingWait on its own thread, and a production parked pump
  // is likewise unreleasable from the sidecar side, which is exactly the
  // condition the grace-window test needs to reproduce.
  void _park() const {
    const int64_t millis = recorder_->pumpMillis.load();
    if (millis > 0) {
      recorder_->parkedPumps.fetch_add(1);
      std::this_thread::sleep_for(std::chrono::milliseconds(millis));
      recorder_->parkedPumps.fetch_sub(1);
    }
  }

  SubstrateCallRecorder* recorder_ = nullptr;
  // True for the delivery session's stream, the one nackAll travels on.
  bool isDeliveryStream_ = false;
};

/**
 * Log sink that keeps every line logged while it is registered.
 *
 * Thread safety: thread-safe; Send() is called from any logging thread.
 */
class CapturingLogSink final : public absl::LogSink {
 public:
  CapturingLogSink() { absl::AddLogSink(this); }
  ~CapturingLogSink() override { absl::RemoveLogSink(this); }

  void Send(const absl::LogEntry& entry) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.push_back(Line{
        .severity = entry.log_severity(),
        .message = std::string(entry.text_message()),
    });
  }

  // Number of captured lines at `minSeverity` or above containing `needle`.
  size_t countAtOrAbove(
      const absl::LogSeverity minSeverity,
      const absl::string_view needle) const {
    std::lock_guard<std::mutex> lock(mutex_);
    size_t count = 0;
    for (const Line& line : lines_) {
      if (line.severity >= minSeverity &&
          absl::StrContains(line.message, needle)) {
        ++count;
      }
    }
    return count;
  }

 private:
  struct Line {
    absl::LogSeverity severity;
    std::string message;
  };
  mutable std::mutex mutex_;
  std::vector<Line> lines_;
};

// Deliberately short: sockaddr_un::sun_path holds 108 bytes and TEST_TMPDIR
// alone exceeds that.
std::filesystem::path uniqueSocketPath(const std::string& prefix) {
  return std::filesystem::path("/tmp") /
      absl::StrCat(prefix, "_", ::getpid(), ".sock");
}

// The sidecar reads its node bind token from a file at startup (sidecar
// design §9.1). The substrate refuses every bind without the node's own
// token, so the file holds the one the substrate issued.
std::string writeNodeBindTokenFile(const std::string& token) {
  const std::filesystem::path path =
      std::filesystem::temp_directory_path() /
      absl::StrCat("sidecar_node_bind_token_", ::getpid());
  std::ofstream(path, std::ios::trunc) << token << "\n";
  return path.string();
}

class SidecarLifecycleTest : public ::testing::Test {
 protected:
  // Spin until a pump is inside _park(), bounded so a regression that stops
  // the pumps entirely fails the assertion instead of hanging the suite.
  bool _waitForParkedPump(const int64_t minParked = 1) {
    const auto deadline =
        std::chrono::steady_clock::now() + std::chrono::seconds(5);
    while (std::chrono::steady_clock::now() < deadline) {
      if (recorder_.parkedPumps.load() >= minParked) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    return false;
  }

  void SetUp() override {
    substrateSocketPath_ = uniqueSocketPath("sidecar_lifecycle_substrate");
    sidecarSocketPath_ = uniqueSocketPath("sidecar_lifecycle_sidecar");
    substrateTarget_ = absl::StrCat("unix://", substrateSocketPath_.string());
    std::filesystem::remove(sidecarSocketPath_);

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
    std::filesystem::remove(substrateSocketPath_);
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        substrateTarget_, ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    substrateServer_ = builder.BuildAndStart();
    ASSERT_NE(substrateServer_, nullptr);

    managerClient_ =
        std::make_unique<OpNetSubstrateManagerClient>(substrateTarget_);
    _bootstrapTopology();
  }

  void TearDown() override {
    if (runtime_ != nullptr) {
      static_cast<void>(runtime_->stop());
      runtime_.reset();
    }
    managerClient_.reset();
    if (substrateServer_ != nullptr) {
      substrateServer_->Shutdown();
      substrateServer_->Wait();
      substrateServer_.reset();
    }
    // The services hold the adapter and unregister from it when destroyed.
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    std::filesystem::remove(substrateSocketPath_);
    std::filesystem::remove(sidecarSocketPath_);
  }

  void _bootstrapTopology() {
    ASSERT_TRUE(managerClient_->createJobId(kJobId).ok());
    ASSERT_TRUE(managerClient_->createNodeId(kNodeId, kJobId).ok());

    state_machine::MultiQueueGathererKey gathererKey;
    gathererKey.set_job_id(std::string(kJobId));
    gathererKey.set_gatherer_id(std::string(kGathererId));
    google::protobuf::RepeatedPtrField<std::string> gathererSubports;
    gathererSubports.Add("left");
    gathererSubports.Add("right");
    ASSERT_TRUE(
        managerClient_
            ->createGatherer(
                gathererKey,
                gathererSubports,
                kGathererDefaultTimeoutMillis,
                kGathererPendingAckMaxDurationMillis)
            .ok());

    state_machine::MultiQueueScattererKey scattererKey;
    scattererKey.set_job_id(std::string(kJobId));
    scattererKey.set_scatterer_id(std::string(kScattererId));
    google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>
        scatterBindings;
    state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(
        absl::StrCat(kJobId, "/", kGathererId, "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(
        absl::StrCat(kJobId, "/", kGathererId, "/right"));
    ASSERT_TRUE(
        managerClient_
            ->createScatterer(
                scattererKey,
                gathererKey,
                scatterBindings,
                kGathererDefaultTimeoutMillis)
            .ok());
  }

  // The node's bind token, issued by the substrate for kNodeId in kJobId.
  std::string _nodeBindToken() const {
    const absl::StatusOr<std::string> token =
        managerClient_->getNodeBindToken(std::string(kJobId), std::string(kNodeId));
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  SidecarConfig _buildConfig() const {
    SidecarConfig config;
    config.bindTarget = absl::StrCat("unix://", sidecarSocketPath_.string());
    config.nodeId = kNodeId;
    config.jobId = std::string(kJobId);
    config.nodeControlTarget = substrateTarget_;
    config.dataPlaneTarget = substrateTarget_;
    config.opnetControllerTarget = substrateTarget_;
    config.nodeBindTokenPath = writeNodeBindTokenFile(_nodeBindToken());
    config.heartbeatIntervalSeconds = 1.0;
    return config;
  }

  SidecarRuntimeOptions _buildOptions() {
    SidecarRuntimeOptions options;
    options.dequeueBackoffMillis = 10;
    options.dataPlaneStreamClientFactory =
        [this](const std::string&, const std::string&) {
          return std::make_shared<RecordingStreamClient>(
              &recorder_, recorder_.clientsCreated.fetch_add(1) == 0);
        };
    options.portConfigs = {
        SidecarRuntimePortConfig{
            .binding =
                PortBinding{
                    .portName = "scatter_out",
                    .linkRef = kScattererId,
                    .bindingType = PortBindingType::kScatter,
                    .subportNames = {"left", "right"},
                },
            .maxConcurrency = 1,
        },
        SidecarRuntimePortConfig{
            .binding =
                PortBinding{
                    .portName = "gather_in",
                    .linkRef = kGathererId,
                    .bindingType = PortBindingType::kGather,
                    .subportNames = {"left", "right"},
                },
            .maxConcurrency = 1,
        },
    };
    return options;
  }

  absl::Status _startRuntime(
      const int64_t shutdownGraceMillis = kDefaultSidecarShutdownGraceMillis) {
    return _startRuntimeWithOptions(_buildOptions(), shutdownGraceMillis);
  }

  absl::Status _startRuntimeWithOptions(
      SidecarRuntimeOptions options,
      const int64_t shutdownGraceMillis = kDefaultSidecarShutdownGraceMillis) {
    SidecarConfig config = _buildConfig();
    config.shutdownGraceMillis = shutdownGraceMillis;
    runtime_ =
        std::make_unique<SidecarRuntime>(std::move(config), std::move(options));
    return runtime_->start();
  }

  mode_t _sidecarSocketMode() const {
    struct stat socketStat {};
    if (stat(sidecarSocketPath_.c_str(), &socketStat) != 0) {
      return 0;
    }
    if (!S_ISSOCK(socketStat.st_mode)) {
      return 0;
    }
    return socketStat.st_mode & 0777;
  }

  std::vector<std::string> _expectedShutdownPhases() const {
    return {
        std::string(kSidecarShutdownPhaseMarkNotServing),
        std::string(kSidecarShutdownPhaseStopDeliveryPumps),
        std::string(kSidecarShutdownPhaseNackAllConsumers),
        std::string(kSidecarShutdownPhaseDrainInFlight),
        std::string(kSidecarShutdownPhaseTeardownSessions),
        std::string(kSidecarShutdownPhaseRemoveOperatorSocket),
        std::string(kSidecarShutdownPhaseFlushLogging),
    };
  }

  SubstrateCallRecorder recorder_;
  std::filesystem::path substrateSocketPath_;
  std::filesystem::path sidecarSocketPath_;
  std::string substrateTarget_;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> substrateServer_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<SidecarRuntime> runtime_;
};

TEST_F(
    SidecarLifecycleTest,
    test_runtimeBindsOperatorSocketWithOwnerGroupOnlyMode) {
  ASSERT_TRUE(_startRuntime().ok());
  EXPECT_EQ(_sidecarSocketMode(), kOperatorSocketMode);
  EXPECT_EQ(_sidecarSocketMode() & static_cast<mode_t>(0007), 0u)
      << "the operator socket must not be world-accessible on a shared volume";
}

// Sidecar design §13.3: a call is made only on a CALL port of the node; this
// node has none.
TEST_F(SidecarLifecycleTest, test_createCallOnAPortThatIsNotACallPortIsRefused) {
  ASSERT_TRUE(_startRuntime().ok());
  PromiseRequest request;
  request.mutable_create_call()->set_activation_id(
      "60000000-0000-4000-8000-000000000001");
  request.mutable_create_call()->set_request("request");
  request.set_call_port("tool");

  const absl::StatusOr<state_machine::MultiQueuePromiseResult> result =
      runtime_->handlePromise(request, []() { return false; });

  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      result.status().message(),
      "create_call names no CALL port of this node: call_port=tool");
}

TEST_F(
    SidecarLifecycleTest,
    test_coldPathCompletionPromotesStartupAndReadiness) {
  ASSERT_TRUE(_startRuntime().ok());
  const SidecarHealthService* const healthService = runtime_->healthService();
  ASSERT_NE(healthService, nullptr);
  EXPECT_TRUE(healthService->coldPathComplete());
  EXPECT_TRUE(healthService->probeServing(SidecarHealthProbe::kStartup));
  EXPECT_TRUE(healthService->probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_TRUE(healthService->probeServing(SidecarHealthProbe::kLiveness));
}

TEST_F(
    SidecarLifecycleTest,
    test_teardownNackAllReachesSubstrateBeforeSessionShutdown) {
  recorder_.pumpMillis.store(kBriefPumpMillis);
  ASSERT_TRUE(_startRuntime().ok());

  EXPECT_TRUE(runtime_->stop().ok());
  EXPECT_TRUE(runtime_->pumpLoopsStoppedOnShutdownForTest());
  ASSERT_GT(recorder_.nackAllCallCount.load(), 0)
      << "teardown must nack undelivered messages back to the substrate";
  ASSERT_GT(recorder_.firstNackAllSequence.load(), 0);
  ASSERT_GT(recorder_.firstDeliveryStreamShutdownSequence.load(), 0);
  EXPECT_LT(
      recorder_.firstNackAllSequence.load(),
      recorder_.firstDeliveryStreamShutdownSequence.load())
      << "nackAll must reach the substrate while it still has a transport";
}

TEST_F(
    SidecarLifecycleTest,
    test_shutdownGraceExpiryStillNacksAndCompletesWithoutDeadlock) {
  // Park the pumps far longer than the grace window so phase 2 genuinely
  // expires and phase 4 has to defer the join to phase 5.
  recorder_.pumpMillis.store(kParkedPumpMillis);
  ASSERT_TRUE(_startRuntime(kTinyShutdownGraceMillis).ok());

  // Shut down only once a pump is demonstrably parked. Calling stop() before
  // then races the pump loop: it would stop promptly, leave the window
  // unexpired, and defeat the scenario rather than test it.
  ASSERT_TRUE(_waitForParkedPump())
      << "no pump entered its park within the wait budget";

  EXPECT_TRUE(runtime_->stop().ok())
      << "an expired grace window is not a shutdown failure";
  EXPECT_FALSE(runtime_->pumpLoopsStoppedOnShutdownForTest())
      << "this test is only meaningful if the grace window actually expired";
  ASSERT_GT(recorder_.nackAllCallCount.load(), 0)
      << "expiry must still nack: that is when the most messages are in flight";
  EXPECT_LT(
      recorder_.firstNackAllSequence.load(),
      recorder_.firstDeliveryStreamShutdownSequence.load())
      << "ordering must hold on the expiry path too";
  EXPECT_EQ(runtime_->shutdownPhaseLogForTest(), _expectedShutdownPhases());
}

TEST_F(
    SidecarLifecycleTest,
    test_stopRunsEveryDocumentedPhaseAfterRealWork) {
  ASSERT_TRUE(_startRuntime().ok());
  EXPECT_TRUE(runtime_->stop().ok());
  EXPECT_EQ(runtime_->shutdownPhaseLogForTest(), _expectedShutdownPhases());
}

TEST_F(
    SidecarLifecycleTest,
    test_runtimeRemovesTheOperatorSocketItOwns) {
  ASSERT_TRUE(_startRuntime().ok());
  ASSERT_TRUE(std::filesystem::exists(sidecarSocketPath_));
  EXPECT_TRUE(runtime_->stop().ok());
  EXPECT_FALSE(std::filesystem::exists(sidecarSocketPath_))
      << "the sidecar owns its socket and must remove it on shutdown";
}

TEST_F(
    SidecarLifecycleTest,
    test_shutdownReleasesAPumpParkedInALongPollInsideTheGraceWindow) {
  // The fake holds every poll until it is cancelled, as a substrate long poll
  // on an idle queue does for its whole window. Only the shutdown's cancel can
  // release it inside the grace window.
  recorder_.parkUntilReleased.store(true);
  // An ingress port adds a delivery pump parked in a dequeue beside the
  // gather loop parked in a gather, so both kinds of long poll are released.
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(kIngressQueueId);
  ASSERT_TRUE(
      managerClient_
          ->createQueue(queueKey, kGathererPendingAckMaxDurationMillis)
          .ok());
  SidecarRuntimeOptions options = _buildOptions();
  options.portConfigs.push_back(SidecarRuntimePortConfig{
      .binding =
          PortBinding{
              .portName = "ingress_in",
              .linkRef = kIngressQueueId,
              .bindingType = PortBindingType::kIngress,
          },
      .maxConcurrency = 1,
  });
  CapturingLogSink logSink;
  ASSERT_TRUE(_startRuntimeWithOptions(std::move(options)).ok());
  ASSERT_TRUE(_waitForParkedPump(/*minParked=*/2))
      << "the delivery pump and the gather loop did not both enter a long "
         "poll within the wait budget";

  EXPECT_TRUE(runtime_->stop().ok());
  EXPECT_TRUE(runtime_->pumpLoopsStoppedOnShutdownForTest())
      << "a pump parked in a long poll must be released by shutdown, not by "
         "the grace window expiring";
  EXPECT_GT(recorder_.cancelInFlightCallCount.load(), 0);
  EXPECT_EQ(
      logSink.countAtOrAbove(
          absl::LogSeverity::kWarning, "still running after shutdown grace"),
      0u);
  ASSERT_GT(recorder_.nackAllCallCount.load(), 0);
  EXPECT_LT(
      recorder_.firstNackAllSequence.load(),
      recorder_.firstDeliveryStreamShutdownSequence.load())
      << "cancelling the long polls must leave the transport for nackAll";
  EXPECT_EQ(runtime_->shutdownPhaseLogForTest(), _expectedShutdownPhases());
}

TEST_F(
    SidecarLifecycleTest,
    test_gatherLoopRepollsAfterALongPollExpiryWithoutWaiting) {
  // Fake time: a long-poll expiry advances the clock by the substrate's full
  // window, and every wait the loop asks for advances it by that wait. The
  // assertions read the loop's decisions, never wall time.
  std::atomic<int64_t> fakeNowMillis{0};
  enum class Step { kExpire, kFast, kDeliver };
  const std::vector<Step> script = {
      Step::kExpire, Step::kExpire, Step::kExpire,
      Step::kFast,   Step::kFast,   Step::kFast,
      Step::kFast,   Step::kFast,   Step::kFast,
      Step::kDeliver,
      Step::kFast,   Step::kFast,   Step::kFast,
  };
  std::atomic<size_t> nextStep{0};
  recorder_.gatherScript =
      [this, &script, &nextStep, &fakeNowMillis]()
      -> absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> {
    const size_t index = nextStep.fetch_add(1);
    if (index >= script.size()) {
      // Script done: idle like a long poll until shutdown releases it.
      return recorder_.parkUntilRelease();
    }
    switch (script[index]) {
      case Step::kExpire:
        fakeNowMillis.fetch_add(kFakeFullLongPollMillis);
        return absl::NotFoundError("gather delivery not ready before timeout");
      case Step::kFast:
        return absl::NotFoundError("gather connection not found");
      case Step::kDeliver: {
        substrate::OpNetSubstrateGatherDelivery delivery;
        delivery.set_gather_message_id("20000000-0000-4000-8000-0000000000aa");
        return delivery;
      }
    }
    return absl::InternalError("unreachable script step");
  };

  std::mutex decisionsMutex;
  std::condition_variable decisionsCv;
  std::vector<PumpBackoffDecision> decisions;
  SidecarRuntimeOptions options = _buildOptions();
  options.dequeueBackoffMillis = 100;
  options.pumpClock = [&fakeNowMillis]() {
    return std::chrono::steady_clock::time_point(
        std::chrono::milliseconds(fakeNowMillis.load()));
  };
  options.pumpWait = [&fakeNowMillis, &decisionsMutex, &decisions, &decisionsCv](
                         const PumpBackoffDecision& decision) {
    fakeNowMillis.fetch_add(decision.delay.count());
    {
      std::lock_guard<std::mutex> lock(decisionsMutex);
      decisions.push_back(decision);
    }
    decisionsCv.notify_all();
  };
  ASSERT_TRUE(_startRuntimeWithOptions(std::move(options)).ok());

  std::vector<PumpBackoffDecision> observed;
  {
    std::unique_lock<std::mutex> lock(decisionsMutex);
    // Hang guard only; the loop answers from the fake without waiting.
    ASSERT_TRUE(decisionsCv.wait_for(
        lock, std::chrono::seconds(60), [&decisions, &script]() {
          return decisions.size() >= script.size();
        }))
        << "the gather loop made " << decisions.size() << " polls";
    observed = decisions;
  }
  EXPECT_TRUE(runtime_->stop().ok());

  std::vector<PumpPollOutcome> outcomes;
  std::vector<int64_t> delays;
  for (size_t index = 0; index < script.size(); ++index) {
    outcomes.push_back(observed[index].outcome);
    delays.push_back(observed[index].delay.count());
  }
  EXPECT_EQ(
      outcomes,
      (std::vector<PumpPollOutcome>{
          PumpPollOutcome::kLongPollExpired,
          PumpPollOutcome::kLongPollExpired,
          PumpPollOutcome::kLongPollExpired,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kDelivered,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
          PumpPollOutcome::kFastNotFound,
      }));
  EXPECT_EQ(
      delays,
      (std::vector<int64_t>{
          // An expired long poll re-polls at once: no dead window.
          0, 0, 0,
          // Fast NOT_FOUNDs re-poll once, then back off 5 ms doubling.
          0, 5, 10, 20, 40, 80,
          // A delivery re-polls at once and resets the backoff.
          0,
          0, 5, 10,
      }));
}

TEST_F(
    SidecarLifecycleTest,
    test_reconnectReleaseWaitsForTheOperatorAckToReachTheSubstrate) {
  static constexpr char kDeliveredMessageId[] = "20000000-0000-4000-8000-0000000000b1";
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(kIngressQueueId);
  ASSERT_TRUE(
      managerClient_
          ->createQueue(queueKey, kGathererPendingAckMaxDurationMillis)
          .ok());
  // The ingress pump receives one message, then idles in a long poll until
  // shutdown releases it.
  std::atomic<int64_t> dequeues{0};
  recorder_.dequeueScript =
      [this, &dequeues]() -> absl::StatusOr<state_machine::QueueMessage> {
    if (dequeues.fetch_add(1) == 0) {
      state_machine::QueueMessage message;
      message.set_message_id(kDeliveredMessageId);
      message.set_attempt_count(1);
      return message;
    }
    return recorder_.parkUntilRelease();
  };
  SidecarRuntimeOptions options = _buildOptions();
  options.portConfigs.push_back(SidecarRuntimePortConfig{
      .binding =
          PortBinding{
              .portName = "ingress_in",
              .linkRef = kIngressQueueId,
              .bindingType = PortBindingType::kIngress,
          },
      .maxConcurrency = 1,
  });
  CapturingLogSink logSink;
  ASSERT_TRUE(_startRuntimeWithOptions(std::move(options)).ok());

  // The operator is handed the message.
  bool handed = false;
  const auto handDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (!handed && std::chrono::steady_clock::now() < handDeadline) {
    for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
      handed = handed || delivery.message_id() == kDeliveredMessageId;
    }
    if (!handed) {
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  }
  ASSERT_TRUE(handed) << "the ingress delivery never reached the operator";

  // The substrate stream reconnects while the operator works, and its ack is
  // then held on the way to the substrate. Production order: the operator
  // stream completes the ack locally (waking the pump), then forwards it.
  recorder_.reconnectGeneration.store(1);
  {
    std::lock_guard<std::mutex> lock(recorder_.ackGateMutex);
    recorder_.holdAcks = true;
  }
  AckRequest ack;
  ack.set_port("ingress_in");
  ack.set_message_id(kDeliveredMessageId);
  ASSERT_TRUE(runtime_->completeAckLocally(ack).ok());
  std::packaged_task<absl::Status()> forwardTask(
      [this, &ack]() { return runtime_->forwardAckToSubstrate(ack); });
  std::future<absl::Status> forwardDone = forwardTask.get_future();
  std::thread forwardThread(std::move(forwardTask));

  // Gate: the pump is waiting for the ack, or (without the guard) released.
  const auto gateDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (std::chrono::steady_clock::now() < gateDeadline &&
         logSink.countAtOrAbove(
             absl::LogSeverity::kInfo,
             "sidecar reconnect release waiting for ack forwards") == 0 &&
         recorder_.nackAllCallCount.load() == 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  ASSERT_TRUE(
      logSink.countAtOrAbove(
          absl::LogSeverity::kInfo,
          "sidecar reconnect release waiting for ack forwards") > 0 ||
      recorder_.nackAllCallCount.load() > 0)
      << "the pump neither waited for the ack nor released within the gate";
  EXPECT_EQ(recorder_.nackAllCallCount.load(), 0)
      << "nackAll overtook the operator's ack";
  EXPECT_EQ(recorder_.acksLanded.load(), 0);

  recorder_.releaseAcks();
  ASSERT_EQ(forwardDone.wait_for(std::chrono::seconds(60)), std::future_status::ready);
  forwardThread.join();
  EXPECT_TRUE(forwardDone.get().ok());
  // Then the release runs, after the ack landed.
  const auto releaseDeadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (std::chrono::steady_clock::now() < releaseDeadline &&
         recorder_.nackAllCallCount.load() == 0) {
    std::this_thread::sleep_for(std::chrono::milliseconds(1));
  }
  EXPECT_EQ(recorder_.nackAllCallCount.load(), 1);
  EXPECT_EQ(recorder_.acksLanded.load(), 1);

  EXPECT_TRUE(runtime_->stop().ok());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
