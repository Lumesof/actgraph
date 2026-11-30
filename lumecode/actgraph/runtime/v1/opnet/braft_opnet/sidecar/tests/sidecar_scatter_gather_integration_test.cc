#include <grpcpp/grpcpp.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <iterator>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unistd.h>
#include <utility>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/cleanup/cleanup.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/any.pb.h>
#include <google/rpc/code.pb.h>
#include <google/rpc/status.pb.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/operator/operator.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/opnet_controller.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/pump_backoff.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using ::lumecode::lumeflow::runtime::v1::OperatorSidecar;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    FakeReplicatedExecutor;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateManagerClient;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateManagerGrpcService;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateNodeClient;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateNodeGrpcService;
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::
    OpNetSubstrateStateMachineAdapter;

constexpr char kJobId[] = "10000000-0000-4000-8000-000000000001";
constexpr char kNodeId[] = "10000000-0000-4000-8000-000000000002";
constexpr char kScattererId[] = "10000000-0000-4000-8000-000000000003";
constexpr char kGathererId[] = "10000000-0000-4000-8000-000000000004";
constexpr int64_t kGathererDefaultTimeoutMillis = 5000;
constexpr int64_t kGathererPendingAckMaxDurationMillis = 60000;

std::filesystem::path uniqueSocketPath(const std::string& prefix) {
  return std::filesystem::temp_directory_path() /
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

std::string gathererHandle() {
  return absl::StrCat(kJobId, "/", kGathererId);
}

state_machine::MultiQueueScattererKey buildScattererKey() {
  state_machine::MultiQueueScattererKey scattererKey;
  scattererKey.set_job_id(std::string(kJobId));
  scattererKey.set_scatterer_id(std::string(kScattererId));
  return scattererKey;
}

state_machine::MultiQueueGathererKey buildGathererKey() {
  state_machine::MultiQueueGathererKey gathererKey;
  gathererKey.set_job_id(std::string(kJobId));
  gathererKey.set_gatherer_id(std::string(kGathererId));
  return gathererKey;
}

std::string messageIdForIndex(const int index) {
  return absl::StrFormat("70000000-0000-4000-8000-%012d", index);
}

// Hang guard for waits on a condition another thread brings about; never a
// latency bound.
constexpr auto kHangGuard = std::chrono::seconds(60);

bool waitUntil(const std::function<bool()>& condition) {
  const auto deadline = std::chrono::steady_clock::now() + kHangGuard;
  while (!condition()) {
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  return true;
}

// An operator's Ack stream: deliveries are read on a thread and handed out by
// next(); the destructor cancels the stream (an operator that crashed).
class OperatorAckStream final {
 public:
  explicit OperatorAckStream(OperatorSidecar::Stub* stub) {
    context_.set_deadline(
        std::chrono::system_clock::now() + std::chrono::seconds(120));
    stream_ = stub->Ack(&context_);
    reader_ = std::thread([this]() {
      DeliverRequest delivery;
      while (stream_->Read(&delivery)) {
        std::lock_guard<std::mutex> lock(mutex_);
        deliveries_.push_back(delivery);
        condition_.notify_all();
      }
      std::lock_guard<std::mutex> lock(mutex_);
      closed_ = true;
      condition_.notify_all();
    });
  }

  ~OperatorAckStream() {
    if (!finished_) {
      context_.TryCancel();
      reader_.join();
      static_cast<void>(stream_->Finish());
    }
  }

  // The next delivery on `port` within `timeout`.
  std::optional<DeliverRequest> next(
      const std::string& port,
      const std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true) {
      while (!deliveries_.empty()) {
        DeliverRequest delivery = std::move(deliveries_.front());
        deliveries_.erase(deliveries_.begin());
        if (delivery.port() == port) {
          return delivery;
        }
      }
      if (closed_ ||
          condition_.wait_until(lock, deadline) == std::cv_status::timeout) {
        if (deliveries_.empty()) {
          return std::nullopt;
        }
      }
    }
  }

  bool write(const AckRequest& request) { return stream_->Write(request); }

  // Ends the stream from the operator's side and returns once the sidecar has
  // finished handling the close (the RPC's status arrives after it).
  ::grpc::Status closeGracefully() {
    stream_->WritesDone();
    reader_.join();
    finished_ = true;
    return stream_->Finish();
  }

 private:
  ::grpc::ClientContext context_;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      stream_;
  std::thread reader_;
  std::mutex mutex_;
  std::condition_variable condition_;
  std::vector<DeliverRequest> deliveries_;
  bool closed_ = false;
  bool finished_ = false;
};

AckRequest okAck(const DeliverRequest& delivery) {
  AckRequest ack;
  ack.set_port(delivery.port());
  ack.set_message_id(delivery.message_id());
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  return ack;
}

absl::Status statusFromRpcStatus(const ::google::rpc::Status& status) {
  switch (status.code()) {
    case google::rpc::Code::OK:
      return absl::OkStatus();
    case google::rpc::Code::INVALID_ARGUMENT:
      return absl::InvalidArgumentError(status.message());
    case google::rpc::Code::NOT_FOUND:
      return absl::NotFoundError(status.message());
    case google::rpc::Code::FAILED_PRECONDITION:
      return absl::FailedPreconditionError(status.message());
    case google::rpc::Code::UNAVAILABLE:
      return absl::UnavailableError(status.message());
    case google::rpc::Code::DEADLINE_EXCEEDED:
      return absl::DeadlineExceededError(status.message());
    case google::rpc::Code::CANCELLED:
      return absl::CancelledError(status.message());
    default:
      return absl::UnknownError(
          absl::StrCat("rpc code=", status.code(), " message=", status.message()));
  }
}

bool isRetryableStatus(const absl::Status& status) {
  return status.code() == absl::StatusCode::kUnavailable ||
      status.code() == absl::StatusCode::kDeadlineExceeded ||
      status.code() == absl::StatusCode::kCancelled;
}

class ScopedIntFlag final {
 public:
  explicit ScopedIntFlag(int32_t* flag, const int32_t value)
      : flag_(flag), originalValue_(*flag) {
    *flag_ = value;
  }

  ~ScopedIntFlag() {
    *flag_ = originalValue_;
  }

 private:
  int32_t* flag_ = nullptr;
  int32_t originalValue_ = 0;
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

  // Captured lines at `minSeverity` or above containing `needle`.
  std::vector<std::string> linesAtOrAbove(
      const absl::LogSeverity minSeverity,
      const absl::string_view needle) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> matches;
    for (const Line& line : lines_) {
      if (line.severity >= minSeverity &&
          absl::StrContains(line.message, needle)) {
        matches.push_back(line.message);
      }
    }
    return matches;
  }

 private:
  struct Line {
    absl::LogSeverity severity;
    std::string message;
  };
  mutable std::mutex mutex_;
  std::vector<Line> lines_;
};

// Records every pump-loop poll decision and waits out its delay for real, so
// a test can act at a chosen point in the loop without changing its timing.
//
// Thread safety: thread-safe; onDecision() runs on the pump threads.
class PumpDecisionRecorder final {
 public:
  void onDecision(const PumpBackoffDecision& decision) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      decisions_.push_back(decision);
      if (decision.outcome == PumpPollOutcome::kLongPollExpired) {
        ++expiryCount_;
        if (!firstExpirySignalled_) {
          firstExpirySignalled_ = true;
          firstExpiry_.set_value();
        }
      }
      if (decision.outcome == PumpPollOutcome::kDelivered &&
          !firstDeliverySignalled_) {
        firstDeliverySignalled_ = true;
        firstDelivery_.set_value();
      }
    }
    if (decision.delay.count() > 0) {
      std::this_thread::sleep_for(decision.delay);
    }
  }

  std::future<void> firstExpiry() { return firstExpiry_.get_future(); }

  // Ready once a pump has recorded a poll that delivered. A pump records its
  // decision after it hands the delivery on, so the delivery telemetry can
  // count the delivery before this is ready.
  std::future<void> firstDelivery() { return firstDelivery_.get_future(); }

  int64_t expiryCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return expiryCount_;
  }

  // Every decision so far, in the order the pumps made them.
  std::vector<PumpBackoffDecision> decisions() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return decisions_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<PumpBackoffDecision> decisions_;
  std::promise<void> firstExpiry_;
  bool firstExpirySignalled_ = false;
  std::promise<void> firstDelivery_;
  bool firstDeliverySignalled_ = false;
  int64_t expiryCount_ = 0;
};

// Answers Connect the way the OpNet server does for a node in a Promise
// namespace: the requested ingress port plus a `__promise_task__` binding on
// the namespace task queue.
class PromiseTaskOpNetController final
    : public ::lumecode::lumeflow::runtime::v1::OpNetController::Service {
 public:
  PromiseTaskOpNetController(std::string ingressQueueId, std::string taskQueueId)
      : ingressQueueId_(std::move(ingressQueueId)),
        taskQueueId_(std::move(taskQueueId)) {}

  ::grpc::Status Connect(
      ::grpc::ServerContext* context,
      const ::lumecode::lumeflow::runtime::v1::OpNetConnectionRequest* request,
      ::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse* response)
      override {
    (void)context;
    for (const auto& port : request->ports()) {
      auto* connection = response->add_connections();
      connection->set_port_name(port.port_name());
      connection->set_link_ref(ingressQueueId_);
      connection->set_port_type(port.port_type());
    }
    auto* task = response->add_connections();
    task->set_port_name("__promise_task__");
    task->set_link_ref(taskQueueId_);
    task->set_port_type(::lumecode::lumeflow::runtime::v1::OpNetPort::INGRESS);
    return ::grpc::Status::OK;
  }

 private:
  std::string ingressQueueId_;
  std::string taskQueueId_;
};

class SidecarScatterGatherIntegrationTest : public ::testing::Test {
 protected:
  // The substrate's long-poll window for this fixture's tests.
  virtual int32_t _dequeueLongPollTimeoutMillis() const { return 200; }

  void SetUp() override {
    dequeueLongPollTimeoutFlag_ = std::make_unique<ScopedIntFlag>(
        &FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis,
        _dequeueLongPollTimeoutMillis());
    substrateSocketPath_ = uniqueSocketPath("sidecar_scatter_gather_substrate");
    sidecarSocketPath_ = uniqueSocketPath("sidecar_scatter_gather_sidecar");
    substrateTarget_ = absl::StrCat("unix://", substrateSocketPath_.string());

    executor_ = std::make_unique<FakeReplicatedExecutor>();
    adapter_ = std::make_unique<OpNetSubstrateStateMachineAdapter>(executor_.get());
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
    executor_->setLeader(true);
    ASSERT_TRUE(adapter_->start().ok());

    managerService_ = std::make_unique<OpNetSubstrateManagerGrpcService>(adapter_.get());
    nodeService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(adapter_.get());
    _startSubstrateServer();

    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(substrateTarget_);
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(substrateTarget_);

    _bootstrapScatterGatherTopology();
  }

  void TearDown() override {
    sidecarStub_.reset();
    if (runtime_ != nullptr) {
      EXPECT_TRUE(runtime_->stop().ok());
      runtime_.reset();
    }
    nodeClient_.reset();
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
    dequeueLongPollTimeoutFlag_.reset();
    std::filesystem::remove(substrateSocketPath_);
    std::filesystem::remove(sidecarSocketPath_);
  }

  void _startSubstrateServer() {
    std::filesystem::remove(substrateSocketPath_);
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        substrateTarget_, ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    substrateServer_ = builder.BuildAndStart();
    ASSERT_NE(substrateServer_, nullptr);
  }

  void _restartSubstrateServer() {
    ASSERT_NE(substrateServer_, nullptr);
    substrateServer_->Shutdown(
        std::chrono::system_clock::now() + std::chrono::milliseconds(500));
    substrateServer_->Wait();
    substrateServer_.reset();
    _startSubstrateServer();
  }

  void _bootstrapScatterGatherTopology() {
    ASSERT_TRUE(managerClient_->createJobId(kJobId).ok());
    ASSERT_TRUE(managerClient_->createNodeId(kNodeId, kJobId).ok());

    google::protobuf::RepeatedPtrField<std::string> gathererSubports;
    gathererSubports.Add("left");
    gathererSubports.Add("right");
    ASSERT_TRUE(
        managerClient_
            ->createGatherer(
                buildGathererKey(),
                gathererSubports,
                kGathererDefaultTimeoutMillis,
                kGathererPendingAckMaxDurationMillis)
            .ok());

    google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
        scatterBindings;
    state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(absl::StrCat(gathererHandle(), "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(absl::StrCat(gathererHandle(), "/right"));
    ASSERT_TRUE(
        managerClient_
            ->createScatterer(
                buildScattererKey(),
                buildGathererKey(),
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

  SidecarRuntimeOptions _buildRuntimeOptions() const {
    SidecarRuntimeOptions options;
    options.dequeueBackoffMillis = 10;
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

  SidecarConfig _buildConfig(const bool enableScatterGatherTransport) const {
    SidecarConfig config;
    config.bindTarget = absl::StrCat("unix://", sidecarSocketPath_.string());
    config.nodeId = kNodeId;
    config.jobId = std::string(kJobId);
    config.nodeControlTarget = substrateTarget_;
    config.dataPlaneTarget = substrateTarget_;
    config.opnetControllerTarget = substrateTarget_;
    config.nodeBindTokenPath = writeNodeBindTokenFile(_nodeBindToken());
    config.enableScatterGatherTransport = enableScatterGatherTransport;
    config.heartbeatIntervalSeconds = 1.0;
    config.defaultConsumerMaxConcurrency = 1;
    config.dataPlaneMaxRedirectAttempts = 8;
    return config;
  }

  absl::Status _startSidecar(const bool enableScatterGatherTransport) {
    return _startSidecarWithOptions(
        enableScatterGatherTransport, _buildRuntimeOptions());
  }

  absl::Status _startSidecarWithOptions(
      const bool enableScatterGatherTransport,
      SidecarRuntimeOptions options) {
    runtime_ = std::make_unique<SidecarRuntime>(
        _buildConfig(enableScatterGatherTransport), std::move(options));
    const absl::Status startStatus = runtime_->start();
    if (!startStatus.ok()) {
      return startStatus;
    }
    sidecarStub_ = OperatorSidecar::NewStub(::grpc::CreateChannel(
        runtime_->bindTarget(), ::grpc::InsecureChannelCredentials()));
    if (sidecarStub_ == nullptr) {
      return absl::InternalError("failed creating sidecar stub");
    }
    return absl::OkStatus();
  }

  // Puts the node in a new Promise namespace and starts a sidecar whose only
  // port is the namespace's task port.
  absl::Status _startPromiseSidecar(const std::string& namespaceId) {
    const absl::StatusOr<std::string> taskQueueId =
        managerClient_->createPromiseNamespace(
            std::string(kJobId),
            namespaceId,
            {std::string(kNodeId)},
            kGathererPendingAckMaxDurationMillis);
    if (!taskQueueId.ok()) {
      return taskQueueId.status();
    }
    SidecarRuntimeOptions options = _buildRuntimeOptions();
    options.portConfigs = {
        SidecarRuntimePortConfig{
            .binding =
                PortBinding{
                    .portName = "__promise_task__",
                    .linkRef = *taskQueueId,
                    .bindingType = PortBindingType::kIngress,
                },
            .maxConcurrency = 1,
        },
    };
    return _startSidecarWithOptions(
        /*enableScatterGatherTransport=*/true, std::move(options));
  }

  absl::Status _publishScatterOnce(
      const std::string& messageId,
      const std::string& traceId,
      const std::string& leftPayload,
      const std::string& rightPayload,
      const int64_t timeoutMillisOverride,
      const int64_t attemptDeadlineMillis = 2000) {
    if (sidecarStub_ == nullptr) {
      return absl::FailedPreconditionError("sidecar stub is not initialized");
    }

    ::grpc::ClientContext context;
    context.set_deadline(
        std::chrono::system_clock::now() +
        std::chrono::milliseconds(attemptDeadlineMillis));
    std::unique_ptr<::grpc::ClientReaderWriter<DeliverRequest, PublishResponse>>
        stream = sidecarStub_->Publish(&context);
    if (stream == nullptr) {
      return absl::InternalError("failed creating publish stream");
    }

    DeliverRequest request;
    request.set_port("scatter_out");
    request.set_message_id(messageId);
    request.mutable_message_context()->set_trace_id(traceId);
    request.mutable_scatter_payload()->set_timeout_millis_override(timeoutMillisOverride);
    ScatterSubportPayload* left = request.mutable_scatter_payload()->add_subport_payloads();
    left->set_subport_name("left");
    left->mutable_payload()->set_type_url("type.googleapis.com/test.Left");
    left->mutable_payload()->set_value(leftPayload);
    ScatterSubportPayload* right = request.mutable_scatter_payload()->add_subport_payloads();
    right->set_subport_name("right");
    right->mutable_payload()->set_type_url("type.googleapis.com/test.Right");
    right->mutable_payload()->set_value(rightPayload);

    if (!stream->Write(request)) {
      return absl::UnknownError("publish stream write failed");
    }
    PublishResponse response;
    if (!stream->Read(&response)) {
      return absl::UnknownError("publish stream read failed");
    }

    stream->WritesDone();
    while (stream->Read(&response)) {
    }
    const ::grpc::Status finishStatus = stream->Finish();
    if (!finishStatus.ok()) {
      return absl::UnknownError(
          absl::StrCat("publish stream finish failed: ", finishStatus.error_message()));
    }
    return statusFromRpcStatus(response.error());
  }

  absl::Status _publishScatterWithRetry(
      const std::string& messageId,
      const std::string& traceId,
      const std::string& leftPayload,
      const std::string& rightPayload,
      const int64_t timeoutMillisOverride,
      const int maxAttempts) {
    if (maxAttempts <= 0) {
      return absl::InvalidArgumentError("maxAttempts must be > 0");
    }
    absl::Status status = absl::UnavailableError("scatter publish not attempted");
    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
      status = _publishScatterOnce(
          messageId,
          traceId,
          leftPayload,
          rightPayload,
          timeoutMillisOverride,
          /*attemptDeadlineMillis=*/2000);
      if (status.ok()) {
        return status;
      }
      if (!isRetryableStatus(status) || attempt + 1 >= maxAttempts) {
        return status;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    return status;
  }

  absl::Status _publishScatterWithRetryUsingFreshIds(
      const int stableIndex,
      const std::string& leftPayload,
      const std::string& rightPayload,
      const int64_t timeoutMillisOverride,
      const int maxAttempts,
      std::string* successfulTraceId) {
    if (successfulTraceId == nullptr) {
      return absl::InvalidArgumentError(
          "successfulTraceId output must be provided");
    }
    *successfulTraceId = "";
    if (maxAttempts <= 0) {
      return absl::InvalidArgumentError("maxAttempts must be > 0");
    }

    absl::Status status = absl::UnavailableError("scatter publish not attempted");
    for (int attempt = 0; attempt < maxAttempts; ++attempt) {
      // Use fresh ticket identity per retry to avoid duplicate-ticket replay races.
      const int attemptIndex = stableIndex * 100 + attempt;
      const std::string messageId = messageIdForIndex(100000 + attemptIndex);
      const std::string traceId = messageIdForIndex(200000 + attemptIndex);
      status = _publishScatterDirect(
          messageId,
          traceId,
          leftPayload,
          rightPayload,
          timeoutMillisOverride);
      if (status.ok()) {
        *successfulTraceId = traceId;
        return absl::OkStatus();
      }
      if (!isRetryableStatus(status)) {
        return status;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(25));
    }
    return status;
  }

  absl::Status _publishScatterDirect(
      const std::string& messageId,
      const std::string& traceId,
      const std::string& leftPayload,
      const std::string& rightPayload,
      const int64_t timeoutMillisOverride) {
    if (runtime_ == nullptr) {
      return absl::FailedPreconditionError("sidecar runtime is not initialized");
    }
    DeliverRequest request;
    request.set_port("scatter_out");
    request.set_message_id(messageId);
    request.mutable_message_context()->set_trace_id(traceId);
    request.mutable_scatter_payload()->set_timeout_millis_override(timeoutMillisOverride);
    ScatterSubportPayload* left = request.mutable_scatter_payload()->add_subport_payloads();
    left->set_subport_name("left");
    left->mutable_payload()->set_type_url("type.googleapis.com/test.Left");
    left->mutable_payload()->set_value(leftPayload);
    ScatterSubportPayload* right = request.mutable_scatter_payload()->add_subport_payloads();
    right->set_subport_name("right");
    right->mutable_payload()->set_type_url("type.googleapis.com/test.Right");
    right->mutable_payload()->set_value(rightPayload);
    return runtime_->handlePublish(request);
  }

  bool _waitForTelemetryCounts(
      const uint64_t expectedGatherDeliveries,
      const uint64_t expectedGatherAcks,
      const int64_t timeoutMillis) const {
    if (runtime_ == nullptr) {
      return false;
    }
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeoutMillis);
    while (std::chrono::steady_clock::now() <= deadline) {
      const SidecarScatterGatherTelemetrySnapshot snapshot =
          runtime_->scatterGatherTelemetrySnapshotForTest();
      if (snapshot.gatherDeliveryReceiveCount >= expectedGatherDeliveries &&
          snapshot.gatherAckCount >= expectedGatherAcks) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
  }

  bool _waitForScatterPublishSuccessCount(
      const uint64_t expectedScatterPublishSuccesses,
      const int64_t timeoutMillis) const {
    if (runtime_ == nullptr) {
      return false;
    }
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeoutMillis);
    while (std::chrono::steady_clock::now() <= deadline) {
      const SidecarScatterGatherTelemetrySnapshot snapshot =
          runtime_->scatterGatherTelemetrySnapshotForTest();
      if (snapshot.scatterPublishSuccessCount >= expectedScatterPublishSuccesses) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return false;
  }

  // Starts the sidecar with one ingress port bound to a new queue and returns
  // a producer handle for that queue.
  absl::StatusOr<std::string> _startIngressSidecar(
      const std::string& queueId,
      const std::string& portName,
      const int64_t dequeueBackoffMillis = 10) {
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(std::string(kJobId));
    queueKey.set_queue_id(queueId);
    const absl::Status createStatus =
        managerClient_->createQueue(queueKey, kGathererPendingAckMaxDurationMillis);
    if (!createStatus.ok()) {
      return createStatus;
    }
    SidecarRuntimeOptions options = _buildRuntimeOptions();
    options.dequeueBackoffMillis = dequeueBackoffMillis;
    options.portConfigs = {
        SidecarRuntimePortConfig{
            .binding =
                PortBinding{
                    .portName = portName,
                    .linkRef = queueId,
                    .bindingType = PortBindingType::kIngress,
                },
            .maxConcurrency = 1,
        },
    };
    const absl::Status startStatus = _startSidecarWithOptions(
        /*enableScatterGatherTransport=*/true, std::move(options));
    if (!startStatus.ok()) {
      return startStatus;
    }
    return nodeClient_->addProducer(
        kNodeId, std::string(kJobId), queueId, "test-producer", _nodeBindToken());
  }

  absl::Status _enqueueRaw(
      const std::string& producerHandle,
      const std::string& messageId,
      const std::string& payload) {
    state_machine::QueueMessage queueMessage;
    queueMessage.set_message_id(messageId);
    queueMessage.set_payload(payload);
    return nodeClient_->enqueue(producerHandle, queueMessage);
  }

  // Returns the queue's attempt count for one message, or -1 if the queue no
  // longer holds it.
  int64_t _attemptCount(
      const std::string& queueId,
      const std::string& messageId) const {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return -1;
    }
    const auto* typedSnapshot =
        dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
            snapshot->get());
    EXPECT_NE(typedSnapshot, nullptr);
    if (typedSnapshot == nullptr) {
      return -1;
    }
    for (const state_machine::MultiQueueQueueEntry& queueEntry :
         typedSnapshot->queues_sorted_by_job_id_and_queue_id()) {
      if (queueEntry.queue_key().queue_id() != queueId) {
        continue;
      }
      for (const state_machine::QueueMessage& message :
           queueEntry.queue_snapshot_state().messages_sorted_by_id()) {
        if (message.message_id() == messageId) {
          return message.attempt_count();
        }
      }
    }
    return -1;
  }

  // The consumer a message of the queue is pending to, or nullopt while it
  // is ready (or gone).
  std::optional<std::string> _pendingConnectionId(
      const std::string& queueId,
      const std::string& messageId) const {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return std::nullopt;
    }
    const auto* typedSnapshot =
        dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
            snapshot->get());
    if (typedSnapshot == nullptr) {
      return std::nullopt;
    }
    for (const state_machine::MultiQueueQueueEntry& queueEntry :
         typedSnapshot->queues_sorted_by_job_id_and_queue_id()) {
      if (queueEntry.queue_key().queue_id() != queueId) {
        continue;
      }
      for (const state_machine::QueueSnapshotPendingEntry& pending :
           queueEntry.queue_snapshot_state().pending_sorted_by_message_id()) {
        if (pending.message_id() == messageId) {
          return pending.connection_id();
        }
      }
    }
    return std::nullopt;
  }

  std::filesystem::path substrateSocketPath_;
  std::filesystem::path sidecarSocketPath_;
  std::string substrateTarget_;
  std::unique_ptr<ScopedIntFlag> dequeueLongPollTimeoutFlag_;

  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> substrateServer_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;

  std::unique_ptr<SidecarRuntime> runtime_;
  std::unique_ptr<OperatorSidecar::Stub> sidecarStub_;
};

TEST_F(
    SidecarScatterGatherIntegrationTest,
    scatterGatherRoundTripTracksTelemetryAndGroupedPayloadStats) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(15));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> ackStream =
      sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  const std::string messageId = messageIdForIndex(1);
  const std::string traceId = messageIdForIndex(101);
  const std::string leftPayload = "left-payload";
  const std::string rightPayload = "right-payload";
  ASSERT_TRUE(
      _publishScatterWithRetry(
          messageId,
          traceId,
          leftPayload,
          rightPayload,
          /*timeoutMillisOverride=*/2500,
          /*maxAttempts=*/8)
          .ok());

  DeliverRequest delivery;
  ASSERT_TRUE(ackStream->Read(&delivery));
  EXPECT_EQ(delivery.port(), "gather_in");
  EXPECT_TRUE(delivery.has_gather_payload());
  EXPECT_EQ(delivery.gather_payload().subport_payloads_size(), 2);
  EXPECT_EQ(delivery.gather_payload().master_message_context().trace_id(), traceId);

  const auto leftIt = delivery.gather_payload().subport_payloads().find("left");
  ASSERT_NE(leftIt, delivery.gather_payload().subport_payloads().end());
  EXPECT_EQ(leftIt->second.type_url(), "type.googleapis.com/test.Left");
  EXPECT_EQ(leftIt->second.value(), leftPayload);
  const auto rightIt = delivery.gather_payload().subport_payloads().find("right");
  ASSERT_NE(rightIt, delivery.gather_payload().subport_payloads().end());
  EXPECT_EQ(rightIt->second.type_url(), "type.googleapis.com/test.Right");
  EXPECT_EQ(rightIt->second.value(), rightPayload);

  AckRequest ack;
  ack.set_port("gather_in");
  ack.set_message_id(delivery.message_id());
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(ackStream->Write(ack));

  ASSERT_TRUE(
      _waitForTelemetryCounts(
          /*expectedGatherDeliveries=*/1,
          /*expectedGatherAcks=*/1,
          /*timeoutMillis=*/3000));
  const SidecarScatterGatherTelemetrySnapshot telemetry =
      runtime_->scatterGatherTelemetrySnapshotForTest();
  EXPECT_EQ(telemetry.scatterPublishAttemptCount, 1);
  EXPECT_EQ(telemetry.scatterPublishSuccessCount, 1);
  EXPECT_EQ(telemetry.scatterPublishFailureCount, 0);
  EXPECT_EQ(telemetry.gatherDeliveryReceiveCount, 1);
  EXPECT_EQ(telemetry.gatherAckCount, 1);
  EXPECT_EQ(telemetry.gatherNackCount, 0);
  EXPECT_EQ(telemetry.groupedSubportCardinalityTotal, 2);
  EXPECT_EQ(telemetry.groupedSubportCardinalityMax, 2);
  EXPECT_EQ(
      telemetry.groupedPayloadBytesTotal,
      leftPayload.size() + rightPayload.size());
  EXPECT_EQ(
      telemetry.groupedPayloadBytesMax,
      leftPayload.size() + rightPayload.size());

  ackStream->WritesDone();
  while (ackStream->Read(&delivery)) {
  }
  EXPECT_TRUE(ackStream->Finish().ok());
}

// Reconnect must be proven by traffic, not by idleness.
//
// An earlier revision of this test restarted the substrate twice while the
// sidecar was completely idle and then asserted that every scatter/gather counter
// was still zero. Those assertions cannot fail for the reason the test exists:
// a sidecar that came back from the restart permanently wedged also publishes
// nothing, delivers nothing, and acks nothing, so it passes with full marks.
// The only way to show that a reconnect restored the transport is to move a
// message through it afterwards and require it to arrive.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    scatterGatherSoakRetriesAcrossSubstrateReconnects) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(90));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  // The ack stream is operator-facing, over the sidecar's own UDS, so the
  // substrate restarts below do not disturb it. It is opened once and reused
  // across every round so that a round failing to deliver is visibly a
  // substrate-reconnect failure and not a re-established client stream.
  constexpr int kRoundCount = 3;
  constexpr int kRestartBeforeRound = 1;  // rounds 1 and 2 follow a restart
  uint64_t expectedDeliveries = 0;

  for (int round = 0; round < kRoundCount; ++round) {
    if (round >= kRestartBeforeRound) {
      _restartSubstrateServer();
    }

    const std::string leftPayload = absl::StrCat("left-payload-", round);
    const std::string rightPayload = absl::StrCat("right-payload-", round);
    std::string traceId;
    // Fresh ticket identity per attempt: the first publish after a restart
    // races the server coming back, and retrying a ticket the previous
    // incarnation already accepted would report a duplicate rather than a
    // reconnect.
    ASSERT_TRUE(
        _publishScatterWithRetryUsingFreshIds(
            /*stableIndex=*/round + 1,
            leftPayload,
            rightPayload,
            /*timeoutMillisOverride=*/2500,
            /*maxAttempts=*/40,
            &traceId)
            .ok())
        << "scatter publish never succeeded in round " << round
        << "; the substrate transport did not recover from the restart";

    DeliverRequest delivery;
    ASSERT_TRUE(ackStream->Read(&delivery))
        << "no gather delivery arrived in round " << round;
    EXPECT_EQ(delivery.port(), "gather_in");
    ASSERT_TRUE(delivery.has_gather_payload());
    EXPECT_EQ(
        delivery.gather_payload().master_message_context().trace_id(), traceId);
    ASSERT_EQ(delivery.gather_payload().subport_payloads_size(), 2);
    const auto leftIt = delivery.gather_payload().subport_payloads().find("left");
    ASSERT_NE(leftIt, delivery.gather_payload().subport_payloads().end());
    EXPECT_EQ(leftIt->second.value(), leftPayload);
    const auto rightIt =
        delivery.gather_payload().subport_payloads().find("right");
    ASSERT_NE(rightIt, delivery.gather_payload().subport_payloads().end());
    EXPECT_EQ(rightIt->second.value(), rightPayload);

    AckRequest ack;
    ack.set_port("gather_in");
    ack.set_message_id(delivery.message_id());
    ack.mutable_error()->set_code(google::rpc::Code::OK);
    ASSERT_TRUE(ackStream->Write(ack));

    ++expectedDeliveries;
    ASSERT_TRUE(
        _waitForTelemetryCounts(
            expectedDeliveries,
            expectedDeliveries,
            /*timeoutMillis=*/5000))
        << "telemetry did not settle after round " << round;
  }

  const SidecarScatterGatherTelemetrySnapshot telemetry =
      runtime_->scatterGatherTelemetrySnapshotForTest();
  EXPECT_EQ(telemetry.scatterPublishSuccessCount, kRoundCount);
  EXPECT_EQ(telemetry.gatherDeliveryReceiveCount, kRoundCount);
  EXPECT_EQ(telemetry.gatherAckCount, kRoundCount);
  EXPECT_EQ(telemetry.gatherNackCount, 0);

  ackStream->WritesDone();
  DeliverRequest drained;
  while (ackStream->Read(&drained)) {
  }
  EXPECT_TRUE(ackStream->Finish().ok());
}

// An operator that sends extend frames for a running delivery keeps it pending
// past the ack window: auto-nack sweeps after the original deadline requeue
// nothing and the sidecar does not deliver the message a second time.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_extendFrameKeepsDeliveryPendingPastAckWindow) {
  constexpr int64_t kWindowMillis = 1000;
  const std::string workQueueId = "10000000-0000-4000-8000-0000000000f1";
  state_machine::MultiQueueQueueKey workQueueKey;
  workQueueKey.set_job_id(std::string(kJobId));
  workQueueKey.set_queue_id(workQueueId);
  ASSERT_TRUE(managerClient_->createQueue(workQueueKey, kWindowMillis).ok());

  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs = {
      SidecarRuntimePortConfig{
          .binding =
              PortBinding{
                  .portName = "work_in",
                  .linkRef = workQueueId,
                  .bindingType = PortBindingType::kIngress,
              },
          .maxConcurrency = 1,
      },
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(
          /*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      kNodeId, std::string(kJobId), workQueueId, "test-producer", _nodeBindToken());
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const std::string messageId = messageIdForIndex(401);
  state_machine::QueueMessage queueMessage;
  queueMessage.set_message_id(messageId);
  google::protobuf::Any workPayload;
  workPayload.set_type_url("type.googleapis.com/test.Work");
  workPayload.set_value("slow-work");
  queueMessage.set_payload(workPayload.SerializeAsString());
  ASSERT_TRUE(nodeClient_->enqueue(*producerHandle, queueMessage).ok());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  DeliverRequest delivery;
  ASSERT_TRUE(ackStream->Read(&delivery));
  EXPECT_EQ(delivery.port(), "work_in");
  EXPECT_EQ(delivery.message_id(), messageId);

  // Any further delivery on this stream would be a redelivery.
  std::future<bool> redelivered = std::async(std::launch::async, [&]() {
    DeliverRequest next;
    return ackStream->Read(&next);
  });

  AckRequest extend;
  extend.set_port("work_in");
  extend.set_message_id(messageId);
  extend.set_extend(true);
  // Extend at 400 ms and 800 ms; sweep at 1200 ms and 1600 ms, each past a
  // deadline the message would have had without the latest extend.
  std::this_thread::sleep_for(std::chrono::milliseconds(400));
  ASSERT_TRUE(ackStream->Write(extend));
  std::this_thread::sleep_for(std::chrono::milliseconds(400));
  ASSERT_TRUE(ackStream->Write(extend));
  std::this_thread::sleep_for(std::chrono::milliseconds(400));
  ASSERT_TRUE(adapter_->garbageCollect().ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(400));
  ASSERT_TRUE(adapter_->garbageCollect().ok());

  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse>
      pendingStats = managerClient_->getQueueStats(
          workQueueKey, substrate::OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(pendingStats.ok()) << pendingStats.status();
  EXPECT_EQ(pendingStats->queueStats.ready_count(), 0);
  EXPECT_EQ(pendingStats->queueStats.pending_count(), 1);

  // A requeue would not show on the stream yet: the delivery buffer blocks
  // pop() while a delivery is in flight and hands the stale copy out only after
  // the ack; it does not dedupe. The queue's own attempt count shows it.
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typedSnapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshot->get());
  ASSERT_NE(typedSnapshot, nullptr);
  bool foundMessage = false;
  for (const state_machine::MultiQueueQueueEntry& queueEntry :
       typedSnapshot->queues_sorted_by_job_id_and_queue_id()) {
    if (queueEntry.queue_key().queue_id() != workQueueId) {
      continue;
    }
    for (const state_machine::QueueMessage& message :
         queueEntry.queue_snapshot_state().messages_sorted_by_id()) {
      if (message.message_id() == messageId) {
        foundMessage = true;
        EXPECT_EQ(message.attempt_count(), 1)
            << "the message was dequeued again while extended";
      }
    }
  }
  EXPECT_TRUE(foundMessage);
  EXPECT_EQ(
      redelivered.wait_for(std::chrono::milliseconds(400)),
      std::future_status::timeout)
      << "the message was delivered again while extended";

  AckRequest ack;
  ack.set_port("work_in");
  ack.set_message_id(messageId);
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(ackStream->Write(ack));
  ackStream->WritesDone();
  EXPECT_FALSE(redelivered.get());
  EXPECT_TRUE(ackStream->Finish().ok());

  // The ack is forwarded asynchronously; wait for the queue to empty.
  bool drained = false;
  for (int attempt = 0; attempt < 50 && !drained; ++attempt) {
    const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse>
        stats = managerClient_->getQueueStats(
            workQueueKey, substrate::OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
    ASSERT_TRUE(stats.ok()) << stats.status();
    drained = stats->queueStats.total_tracked_count() == 0;
    if (!drained) {
      std::this_thread::sleep_for(std::chrono::milliseconds(20));
    }
  }
  EXPECT_TRUE(drained);
}

// Messages queued behind a long handler are not dequeued while it runs, so
// their ack windows do not run down and none of them is delivered twice.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_queuedDeliveriesDoNotExpireBehindALongHandler) {
  constexpr int64_t kWindowMillis = 2000;
  const std::string workQueueId = "10000000-0000-4000-8000-0000000000f2";
  state_machine::MultiQueueQueueKey workQueueKey;
  workQueueKey.set_job_id(std::string(kJobId));
  workQueueKey.set_queue_id(workQueueId);
  ASSERT_TRUE(managerClient_->createQueue(workQueueKey, kWindowMillis).ok());

  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs = {
      SidecarRuntimePortConfig{
          .binding =
              PortBinding{
                  .portName = "work_in",
                  .linkRef = workQueueId,
                  .bindingType = PortBindingType::kIngress,
              },
          .maxConcurrency = 1,
      },
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(
          /*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      kNodeId, std::string(kJobId), workQueueId, "test-producer", _nodeBindToken());
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const std::vector<std::string> messageIds = {
      messageIdForIndex(501), messageIdForIndex(502), messageIdForIndex(503)};
  for (const std::string& messageId : messageIds) {
    state_machine::QueueMessage queueMessage;
    queueMessage.set_message_id(messageId);
    google::protobuf::Any workPayload;
    workPayload.set_type_url("type.googleapis.com/test.Work");
    workPayload.set_value("work");
    queueMessage.set_payload(workPayload.SerializeAsString());
    ASSERT_TRUE(nodeClient_->enqueue(*producerHandle, queueMessage).ok());
  }

  // Returns the queue's attempt count for one message, or -1 if the queue no
  // longer holds it.
  const auto attemptCount = [&](const std::string& messageId) -> int64_t {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return -1;
    }
    const auto* typedSnapshot =
        dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
            snapshot->get());
    EXPECT_NE(typedSnapshot, nullptr);
    if (typedSnapshot == nullptr) {
      return -1;
    }
    for (const state_machine::MultiQueueQueueEntry& queueEntry :
         typedSnapshot->queues_sorted_by_job_id_and_queue_id()) {
      if (queueEntry.queue_key().queue_id() != workQueueId) {
        continue;
      }
      for (const state_machine::QueueMessage& message :
           queueEntry.queue_snapshot_state().messages_sorted_by_id()) {
        if (message.message_id() == messageId) {
          return message.attempt_count();
        }
      }
    }
    return -1;
  };

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  std::vector<std::string> deliveredIds;
  DeliverRequest first;
  ASSERT_TRUE(ackStream->Read(&first));
  EXPECT_EQ(first.port(), "work_in");
  deliveredIds.push_back(first.message_id());

  // The first handler runs for 5 s, more than twice the ack window, and keeps
  // its own delivery alive with extend frames. Each tick also runs the
  // auto-nack sweep, which would requeue any other dequeued copy whose window
  // ran out.
  AckRequest extend;
  extend.set_port("work_in");
  extend.set_message_id(first.message_id());
  extend.set_extend(true);
  for (int tick = 0; tick < 10; ++tick) {
    std::this_thread::sleep_for(std::chrono::milliseconds(500));
    ASSERT_TRUE(ackStream->Write(extend));
    ASSERT_TRUE(adapter_->garbageCollect().ok());
  }
  EXPECT_EQ(attemptCount(first.message_id()), 1);
  for (const std::string& messageId : messageIds) {
    if (messageId != first.message_id()) {
      EXPECT_EQ(attemptCount(messageId), 0)
          << "message " << messageId << " was dequeued while the handler ran";
    }
  }

  AckRequest ack;
  ack.set_port("work_in");
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ack.set_message_id(first.message_id());
  ASSERT_TRUE(ackStream->Write(ack));

  for (int remaining = 0; remaining < 2; ++remaining) {
    DeliverRequest next;
    ASSERT_TRUE(ackStream->Read(&next));
    deliveredIds.push_back(next.message_id());
    EXPECT_EQ(attemptCount(next.message_id()), 1)
        << "message " << next.message_id() << " was dequeued more than once";
    ack.set_message_id(next.message_id());
    ASSERT_TRUE(ackStream->Write(ack));
  }

  // Any further delivery on this stream would be a second copy.
  std::future<bool> extraDelivery = std::async(std::launch::async, [&]() {
    DeliverRequest extra;
    return ackStream->Read(&extra);
  });
  EXPECT_EQ(
      extraDelivery.wait_for(std::chrono::milliseconds(500)),
      std::future_status::timeout)
      << "a message was delivered a second time";
  ackStream->WritesDone();
  EXPECT_FALSE(extraDelivery.get());
  EXPECT_TRUE(ackStream->Finish().ok());

  std::vector<std::string> sortedDelivered = deliveredIds;
  std::sort(sortedDelivered.begin(), sortedDelivered.end());
  EXPECT_EQ(sortedDelivered, messageIds);
}

// Bytes that parse as neither an OpNetMessage nor an Any.
constexpr char kUnparsablePayload[] = "\xff\xff\xff";

// The drain nacks a delivery whose payload does not parse. It must also mark
// the delivery completed, or the buffer stays busy and the pump never
// dequeues again. Here the pump dequeuing again shows as the nacked message
// coming back with a second attempt. The consumer loop waits its error
// backoff after a discard, so the second attempt comes no sooner than that.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_drainNackOfUnparsablePayloadLetsPumpDequeueAgain) {
  constexpr int64_t kBackoffMillis = 300;
  const std::string queueId = "10000000-0000-4000-8000-0000000000f3";
  const absl::StatusOr<std::string> producerHandle =
      _startIngressSidecar(queueId, "work_in", kBackoffMillis);
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const std::string badMessageId = messageIdForIndex(601);
  ASSERT_TRUE(
      _enqueueRaw(*producerHandle, badMessageId, kUnparsablePayload).ok());

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(10);
  while (std::chrono::steady_clock::now() < deadline &&
         _attemptCount(queueId, badMessageId) < 1) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_EQ(_attemptCount(queueId, badMessageId), 1);
  // Give the pump time to push the dequeued message into its buffer. The
  // clock starts before the drain, so the measured gap is never shorter than
  // the real gap between the discard and the second dequeue.
  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  const auto firstDrainStart = std::chrono::steady_clock::now();

  int64_t attempts = 0;
  while (std::chrono::steady_clock::now() < deadline) {
    const std::vector<DeliverRequest> drained = runtime_->drainDeliveries();
    EXPECT_TRUE(drained.empty())
        << "an unparsable payload reached the operator";
    attempts = _attemptCount(queueId, badMessageId);
    if (attempts >= 2) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  const auto secondDequeueSeen = std::chrono::steady_clock::now();
  ASSERT_GE(attempts, 2)
      << "the pump did not dequeue again after the drain nacked a delivery";
  const int64_t gapMillis =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          secondDequeueSeen - firstDrainStart)
          .count();
  EXPECT_GE(gapMillis, kBackoffMillis)
      << "the pump dequeued the discarded message again without waiting "
      << "its backoff";
}

// A message the sidecar cannot hand to the operator must not stall the port.
// The queue drops each bad message at its attempt cap, and the valid message
// behind them is delivered. The first bad payload fails to parse in the
// drain; the second parses as an Any with no type URL and fails the writer's
// validation.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_validMessageBehindUndeliverableOnesIsDelivered) {
  ScopedIntFlag attemptCap(
      &FLAGS_braft_opnet_state_machine_max_delivery_attempts, 2);
  const std::string queueId = "10000000-0000-4000-8000-0000000000f4";
  const absl::StatusOr<std::string> producerHandle =
      _startIngressSidecar(queueId, "work_in");
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();

  const std::string unparsableId = messageIdForIndex(701);
  const std::string noTypeUrlId = messageIdForIndex(702);
  const std::string validId = messageIdForIndex(703);
  ASSERT_TRUE(
      _enqueueRaw(*producerHandle, unparsableId, kUnparsablePayload).ok());
  google::protobuf::Any noTypeUrl;
  noTypeUrl.set_value("no-type-url");
  ASSERT_TRUE(
      _enqueueRaw(*producerHandle, noTypeUrlId, noTypeUrl.SerializeAsString())
          .ok());
  google::protobuf::Any validPayload;
  validPayload.set_type_url("type.googleapis.com/test.Work");
  validPayload.set_value("work");
  ASSERT_TRUE(
      _enqueueRaw(*producerHandle, validId, validPayload.SerializeAsString())
          .ok());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(10));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  DeliverRequest delivery;
  ASSERT_TRUE(ackStream->Read(&delivery))
      << "the port stalled behind an undeliverable message";
  EXPECT_EQ(delivery.port(), "work_in");
  EXPECT_EQ(delivery.message_id(), validId);
  EXPECT_EQ(delivery.payload().type_url(), validPayload.type_url());
  EXPECT_EQ(_attemptCount(queueId, unparsableId), -1);
  EXPECT_EQ(_attemptCount(queueId, noTypeUrlId), -1);

  AckRequest ack;
  ack.set_port("work_in");
  ack.set_message_id(validId);
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(ackStream->Write(ack));
  ackStream->WritesDone();
  while (ackStream->Read(&delivery)) {
  }
  EXPECT_TRUE(ackStream->Finish().ok());
}

// The sidecar copies MessageContext.deadline_ts onto every QueueMessage it
// sends for one publish, so the queue can drop the message once it expires.
// Reads go through the real substrate: the egress message by dequeue, the scatter
// children and master context from the gatherer's parent ticket.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_publishCopiesDeadlineOntoEgressAndScatterQueueMessages) {
  const std::string egressQueueId = "10000000-0000-4000-8000-0000000000e1";
  state_machine::MultiQueueQueueKey egressQueueKey;
  egressQueueKey.set_job_id(std::string(kJobId));
  egressQueueKey.set_queue_id(egressQueueId);
  ASSERT_TRUE(
      managerClient_
          ->createQueue(egressQueueKey, kGathererPendingAckMaxDurationMillis)
          .ok());

  // No gather port, so nothing consumes the scatter before the test reads it.
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs = {
      options.portConfigs.at(0),
      SidecarRuntimePortConfig{
          .binding =
              PortBinding{
                  .portName = "egress_out",
                  .linkRef = egressQueueId,
                  .bindingType = PortBindingType::kEgress,
              },
          .maxConcurrency = 1,
      },
  };
  ASSERT_EQ(options.portConfigs.at(0).binding.portName, "scatter_out");
  ASSERT_TRUE(
      _startSidecarWithOptions(/*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  const int64_t deadlineTs =
      std::chrono::duration_cast<std::chrono::microseconds>(
          (std::chrono::system_clock::now() + std::chrono::hours(1))
              .time_since_epoch())
          .count();

  DeliverRequest egressRequest;
  egressRequest.set_port("egress_out");
  egressRequest.set_message_id(messageIdForIndex(301));
  egressRequest.mutable_message_context()->set_trace_id(messageIdForIndex(302));
  egressRequest.mutable_message_context()->set_deadline_ts(deadlineTs);
  egressRequest.mutable_payload()->set_type_url("type.googleapis.com/test.Egress");
  egressRequest.mutable_payload()->set_value("egress-payload");
  ASSERT_TRUE(runtime_->handlePublish(egressRequest).ok());

  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      kNodeId, std::string(kJobId), egressQueueId, "test-consumer", 1, _nodeBindToken());
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();
  const absl::StatusOr<state_machine::QueueMessage> egressMessage =
      nodeClient_->dequeue(*consumerHandle, "req-deadline-egress");
  ASSERT_TRUE(egressMessage.ok()) << egressMessage.status();
  EXPECT_EQ(egressMessage->message_id(), egressRequest.message_id());
  ASSERT_TRUE(egressMessage->has_deadline_unix_micros());
  EXPECT_EQ(egressMessage->deadline_unix_micros(), deadlineTs);

  DeliverRequest scatterRequest;
  scatterRequest.set_port("scatter_out");
  scatterRequest.set_message_id(messageIdForIndex(303));
  scatterRequest.mutable_message_context()->set_trace_id(messageIdForIndex(304));
  scatterRequest.mutable_message_context()->set_deadline_ts(deadlineTs);
  scatterRequest.mutable_scatter_payload()->set_timeout_millis_override(2500);
  for (const std::string subportName : {"left", "right"}) {
    ScatterSubportPayload* subport =
        scatterRequest.mutable_scatter_payload()->add_subport_payloads();
    subport->set_subport_name(subportName);
    subport->mutable_payload()->set_type_url("type.googleapis.com/test.Scatter");
    subport->mutable_payload()->set_value(absl::StrCat(subportName, "-payload"));
  }
  ASSERT_TRUE(runtime_->handlePublish(scatterRequest).ok());

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typedSnapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshot->get());
  ASSERT_NE(typedSnapshot, nullptr);
  ASSERT_EQ(typedSnapshot->gatherers_sorted_by_job_id_and_gatherer_id_size(), 1);
  const state_machine::MultiQueueGathererEntry& gatherer =
      typedSnapshot->gatherers_sorted_by_job_id_and_gatherer_id(0);
  ASSERT_EQ(gatherer.parent_tickets_sorted_size(), 1);
  const state_machine::MultiQueueGathererParentTicketEntry& parentTicket =
      gatherer.parent_tickets_sorted(0);
  EXPECT_EQ(parentTicket.master_message_id(), scatterRequest.message_id());
  ASSERT_TRUE(parentTicket.master_message_context().has_deadline_unix_micros());
  EXPECT_EQ(
      parentTicket.master_message_context().deadline_unix_micros(), deadlineTs);
  ASSERT_EQ(parentTicket.subport_slots_sorted_size(), 2);
  for (const state_machine::MultiQueueGathererParentSubportSlot& slot :
       parentTicket.subport_slots_sorted()) {
    ASSERT_TRUE(slot.filled()) << slot.subport_name();
    ASSERT_TRUE(slot.message().has_deadline_unix_micros()) << slot.subport_name();
    EXPECT_EQ(slot.message().deadline_unix_micros(), deadlineTs)
        << slot.subport_name();
  }
}

TEST_F(
    SidecarScatterGatherIntegrationTest,
    scatterGatherRolloutGuardRejectsScatterGatherBindingsWhenDisabled) {
  const absl::Status startStatus =
      _startSidecar(/*enableScatterGatherTransport=*/false);
  EXPECT_EQ(startStatus.code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_NE(
      std::string(startStatus.message())
          .find("scatter/gather transport disabled"),
      std::string::npos);
}

// ---------------------------------------------------------------------------
// Bridge fanout failure precedence.
//
// One bridge egress publish sends a single message ID to every bridge link ref.
// A partially completed earlier attempt therefore produces ALREADY_EXISTS on the
// links it reached and a fresh enqueue on the links it did not, so ALREADY_EXISTS
// alone does not mean the fanout is incomplete. A real failure does, and must not
// be masked by a duplicate from another link -- otherwise the operator treats the
// publish as idempotent success and acks an input whose message never arrived.
// ---------------------------------------------------------------------------

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_okCandidateLeavesAccumulatedUntouched) {
  EXPECT_TRUE(
      combinePublishFanoutFailure(absl::OkStatus(), absl::OkStatus()).ok());
  const absl::Status accumulated = absl::AlreadyExistsError("duplicate");
  const absl::Status combined =
      combinePublishFanoutFailure(accumulated, absl::OkStatus());
  EXPECT_EQ(combined.code(), absl::StatusCode::kAlreadyExists);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_firstFailureIsAdopted) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::OkStatus(), absl::AlreadyExistsError("duplicate"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kAlreadyExists);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_realFailureOutranksDuplicate) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::AlreadyExistsError("duplicate on link a"),
      absl::UnavailableError("link b is down"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kUnavailable);
  EXPECT_NE(
      std::string(combined.message()).find("link b is down"),
      std::string::npos);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_duplicateDoesNotOverrideRealFailure) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::UnavailableError("link a is down"),
      absl::AlreadyExistsError("duplicate on link b"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kUnavailable);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_realFailureOutranksObsolete) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::DeadlineExceededError("expired on link a"),
      absl::UnavailableError("link b is down"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kUnavailable);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_obsoleteOutranksDuplicate) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::AlreadyExistsError("duplicate on link a"),
      absl::DeadlineExceededError("expired on link b"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kDeadlineExceeded);
}

TEST(SidecarPublishFanoutFailurePrecedenceTest, test_firstRealFailureWinsAmongRealFailures) {
  const absl::Status combined = combinePublishFanoutFailure(
      absl::UnavailableError("link a is down"),
      absl::InternalError("link b exploded"));
  EXPECT_EQ(combined.code(), absl::StatusCode::kUnavailable);
}

// Promise state design §6: the sidecar copies the queue message's attempt
// count into DeliverRequest.delivery_attempt, so a redelivery after an
// expired ack window carries a higher value.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_deliveryAttemptCountsRedeliveries) {
  constexpr int64_t kWindowMillis = 500;
  const std::string queueId = "10000000-0000-4000-8000-0000000000f4";
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(queueId);
  ASSERT_TRUE(managerClient_->createQueue(queueKey, kWindowMillis).ok());
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs = {
      SidecarRuntimePortConfig{
          .binding =
              PortBinding{
                  .portName = "work_in",
                  .linkRef = queueId,
                  .bindingType = PortBindingType::kIngress,
              },
          .maxConcurrency = 1,
      },
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(
          /*enableScatterGatherTransport=*/true, std::move(options))
          .ok());
  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      kNodeId, std::string(kJobId), queueId, "test-producer", _nodeBindToken());
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  google::protobuf::Any workPayload;
  workPayload.set_type_url("type.googleapis.com/test.Work");
  workPayload.set_value("work");
  const std::string messageId = messageIdForIndex(601);
  ASSERT_TRUE(
      _enqueueRaw(*producerHandle, messageId, workPayload.SerializeAsString())
          .ok());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);

  DeliverRequest first;
  ASSERT_TRUE(ackStream->Read(&first));
  EXPECT_EQ(first.message_id(), messageId);
  EXPECT_EQ(first.delivery_attempt(), 1u);

  // The handler outlives the window, so the sweep requeues the message. The
  // sidecar hands out the next copy only after the first handler finishes;
  // its late ack no longer matches a pending message.
  std::this_thread::sleep_for(std::chrono::milliseconds(kWindowMillis + 200));
  ASSERT_TRUE(adapter_->garbageCollect().ok());
  AckRequest lateAck;
  lateAck.set_port("work_in");
  lateAck.mutable_error()->set_code(google::rpc::Code::OK);
  lateAck.set_message_id(first.message_id());
  ASSERT_TRUE(ackStream->Write(lateAck));

  DeliverRequest second;
  ASSERT_TRUE(ackStream->Read(&second));
  EXPECT_EQ(second.message_id(), messageId);
  EXPECT_EQ(second.delivery_attempt(), 2u);

  AckRequest ack;
  ack.set_port("work_in");
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ack.set_message_id(second.message_id());
  ASSERT_TRUE(ackStream->Write(ack));
  ackStream->WritesDone();
  DeliverRequest extra;
  EXPECT_FALSE(ackStream->Read(&extra));
  EXPECT_TRUE(ackStream->Finish().ok());
}

// Promise state design §6: a node's task consumer is an ordinary consumer
// binding on the namespace task queue, on the reserved port. The operator
// receives the task delivery as an Any of MultiQueuePromiseTaskDelivery with
// its delivery attempt.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseTaskDeliveryReachesTheOperator) {
  const std::string namespaceId = "50000000-0000-4000-8000-000000000001";
  const absl::StatusOr<std::string> taskQueueId =
      managerClient_->createPromiseNamespace(
          std::string(kJobId),
          namespaceId,
          {std::string(kNodeId)},
          kGathererPendingAckMaxDurationMillis);
  ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs = {
      SidecarRuntimePortConfig{
          .binding =
              PortBinding{
                  .portName = "__promise_task__",
                  .linkRef = *taskQueueId,
                  .bindingType = PortBindingType::kIngress,
              },
          .maxConcurrency = 1,
      },
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(
          /*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  // Promise commands carry a connection of the node; this one never
  // dequeues.
  const absl::StatusOr<std::string> commandConnection =
      nodeClient_->addConsumer(
          kNodeId, std::string(kJobId), *taskQueueId, "promise-commands", 1, _nodeBindToken());
  ASSERT_TRUE(commandConnection.ok()) << commandConnection.status();
  substrate::OpNetSubstrateCreatePromiseRequest create;
  create.set_connection_id(*commandConnection);
  create.set_activation_id("activation-1");
  create.set_ordinal(0);
  create.set_task_spec("registered-task");
  const absl::StatusOr<state_machine::MultiQueuePromiseResult> created =
      nodeClient_->createPromise(create);
  ASSERT_TRUE(created.ok()) << created.status();

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);
  DeliverRequest delivery;
  ASSERT_TRUE(ackStream->Read(&delivery));
  EXPECT_EQ(delivery.port(), "__promise_task__");
  EXPECT_EQ(delivery.delivery_attempt(), 1u);
  EXPECT_EQ(
      delivery.payload().type_url(),
      "type.googleapis.com/lumecode.lumeflow.runtime.v1.opnet.braft_opnet."
      "state_machine.MultiQueuePromiseTaskDelivery");
  state_machine::MultiQueuePromiseTaskDelivery task;
  ASSERT_TRUE(task.ParseFromString(delivery.payload().value()));
  EXPECT_EQ(task.root_id(), created->root_id());
  EXPECT_EQ(task.index(), 0u);
  EXPECT_EQ(task.task_spec(), "registered-task");

  AckRequest ack;
  ack.set_port("__promise_task__");
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ack.set_message_id(delivery.message_id());
  ASSERT_TRUE(ackStream->Write(ack));
  ackStream->WritesDone();
  DeliverRequest extra;
  EXPECT_FALSE(ackStream->Read(&extra));
  EXPECT_TRUE(ackStream->Finish().ok());
}

TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseTaskPortFromConnectUsesMaxConcurrencyOne) {
  const std::string namespaceId = "50000000-0000-4000-8000-000000000001";
  const absl::StatusOr<std::string> taskQueueId =
      managerClient_->createPromiseNamespace(
          std::string(kJobId),
          namespaceId,
          {std::string(kNodeId)},
          kGathererPendingAckMaxDurationMillis);
  ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
  const std::string ingressQueueId = "60000000-0000-4000-8000-000000000001";
  state_machine::MultiQueueQueueKey ingressKey;
  ingressKey.set_job_id(std::string(kJobId));
  ingressKey.set_queue_id(ingressQueueId);
  ASSERT_TRUE(
      managerClient_
          ->createQueue(ingressKey, kGathererPendingAckMaxDurationMillis)
          .ok());

  const std::filesystem::path controllerSocketPath =
      uniqueSocketPath("sidecar_promise_task_controller");
  std::filesystem::remove(controllerSocketPath);
  PromiseTaskOpNetController controller(ingressQueueId, *taskQueueId);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      absl::StrCat("unix://", controllerSocketPath.string()),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&controller);
  std::unique_ptr<::grpc::Server> controllerServer = builder.BuildAndStart();
  ASSERT_NE(controllerServer, nullptr);

  // The port bindings come from Connect. Every other port takes two
  // deliveries at once; the task port must take one.
  SidecarConfig config = _buildConfig(/*enableScatterGatherTransport=*/true);
  config.opnetControllerTarget =
      absl::StrCat("unix://", controllerSocketPath.string());
  config.opnetPortSpecs = {"in,INGRESS,type.googleapis.com/test.In"};
  config.defaultConsumerMaxConcurrency = 2;
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs.clear();
  runtime_ = std::make_unique<SidecarRuntime>(config, std::move(options));
  ASSERT_TRUE(runtime_->start().ok());

  // The substrate derives a consumer's connection id from its node, queue,
  // port, and max concurrency, so the sidecar's task consumer is the one a
  // max-concurrency-1 consumer of the same port resolves to.
  std::vector<std::string> taskConsumerIds;
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typedSnapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshot->get());
  ASSERT_NE(typedSnapshot, nullptr);
  for (const state_machine::MultiQueueConnectionBinding& connection :
       typedSnapshot->connections_sorted_by_connection_id()) {
    if (connection.queue_key().queue_id() == *taskQueueId &&
        connection.connection_type() ==
            state_machine::MultiQueueConnectionType::CONSUMER) {
      taskConsumerIds.push_back(connection.connection_id());
    }
  }
  ASSERT_EQ(taskConsumerIds.size(), 1u);
  const absl::StatusOr<std::string> oneAtATimeConsumer =
      nodeClient_->addConsumer(
          kNodeId, std::string(kJobId), *taskQueueId, "__promise_task__", 1, _nodeBindToken());
  ASSERT_TRUE(oneAtATimeConsumer.ok()) << oneAtATimeConsumer.status();
  EXPECT_EQ(*oneAtATimeConsumer, taskConsumerIds[0]);

  EXPECT_TRUE(runtime_->stop().ok());
  runtime_.reset();
  controllerServer->Shutdown();
  std::filesystem::remove(controllerSocketPath);
}

// Sends one Promise operation through the sidecar's Promise RPC, the way the
// operator does. The call deadline is the await timeout plus one second.
PromiseResponse callPromise(
    OperatorSidecar::Stub* stub,
    const PromiseRequest& request,
    const int64_t awaitTimeoutMillis = 0) {
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() +
      std::chrono::milliseconds(awaitTimeoutMillis + 1000));
  PromiseResponse response;
  const ::grpc::Status status = stub->Promise(&context, request, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return response;
}

// Model §7 composition: user code reaches the Promise operations only through
// the sidecar. The relay sets the connection to the node's task consumer, so
// the operator sends commands without one and still drives a root from create
// to a ready await.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseRelayDrivesARootToReadyThroughTheSidecar) {
  const absl::Status started =
      _startPromiseSidecar("50000000-0000-4000-8000-000000000002");
  ASSERT_TRUE(started.ok()) << started;

  PromiseRequest create;
  create.mutable_create()->set_activation_id("activation-1");
  create.mutable_create()->set_ordinal(0);
  create.mutable_create()->set_task_spec("root-task");
  const PromiseResponse created = callPromise(sidecarStub_.get(), create);
  ASSERT_EQ(created.error().code(), google::rpc::Code::OK)
      << created.error().message();
  const std::string rootId = created.result().root_id();
  ASSERT_FALSE(rootId.empty());

  ::grpc::ClientContext ackContext;
  ackContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(60));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      ackStream = sidecarStub_->Ack(&ackContext);
  ASSERT_NE(ackStream, nullptr);
  const auto readTask = [&ackStream](DeliverRequest* delivery,
                                     state_machine::MultiQueuePromiseTaskDelivery* task) {
    ASSERT_TRUE(ackStream->Read(delivery));
    ASSERT_EQ(delivery->port(), "__promise_task__");
    ASSERT_TRUE(task->ParseFromString(delivery->payload().value()));
  };
  const auto ackTask = [&ackStream](const DeliverRequest& delivery) {
    AckRequest ack;
    ack.set_port("__promise_task__");
    ack.mutable_error()->set_code(google::rpc::Code::OK);
    ack.set_message_id(delivery.message_id());
    ASSERT_TRUE(ackStream->Write(ack));
  };

  DeliverRequest rootDelivery;
  state_machine::MultiQueuePromiseTaskDelivery rootTask;
  readTask(&rootDelivery, &rootTask);
  EXPECT_EQ(rootTask.root_id(), rootId);
  EXPECT_EQ(rootTask.index(), 0u);
  EXPECT_EQ(rootTask.task_spec(), "root-task");

  // The await is long; only the fulfill below ends it early.
  constexpr int64_t kAwaitTimeoutMillis = 20000;
  PromiseRequest awaitRequest;
  awaitRequest.mutable_await_future()->set_root_id(rootId);
  awaitRequest.mutable_await_future()->set_timeout_millis(kAwaitTimeoutMillis);
  OperatorSidecar::Stub* stub = sidecarStub_.get();
  std::future<PromiseResponse> waiting = std::async(
      std::launch::async, [stub, &awaitRequest]() {
        return callPromise(stub, awaitRequest, kAwaitTimeoutMillis);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(300));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the root was ready";

  // A stale epoch is refused by the substrate; the relay passes its code
  // through unchanged.
  PromiseRequest stale;
  stale.mutable_fulfill()->set_root_id(rootId);
  stale.mutable_fulfill()->set_index(0);
  stale.mutable_fulfill()->set_epoch(rootDelivery.delivery_attempt() + 1);
  stale.mutable_fulfill()->mutable_value()->set_inline_bytes("too late");
  const PromiseResponse staleResponse = callPromise(sidecarStub_.get(), stale);
  EXPECT_EQ(staleResponse.error().code(), google::rpc::Code::FAILED_PRECONDITION)
      << staleResponse.error().message();
  EXPECT_FALSE(staleResponse.has_result());

  PromiseRequest fulfill;
  fulfill.mutable_fulfill()->set_root_id(rootId);
  fulfill.mutable_fulfill()->set_index(0);
  fulfill.mutable_fulfill()->set_epoch(rootDelivery.delivery_attempt());
  fulfill.mutable_fulfill()->mutable_value()->set_inline_bytes("value");
  const PromiseResponse fulfilled = callPromise(sidecarStub_.get(), fulfill);
  ASSERT_EQ(fulfilled.error().code(), google::rpc::Code::OK)
      << fulfilled.error().message();
  EXPECT_TRUE(fulfilled.result().accepted());
  ackTask(rootDelivery);

  ASSERT_EQ(waiting.wait_for(std::chrono::seconds(5)), std::future_status::ready)
      << "await was not woken by the fulfill";
  const PromiseResponse answer = waiting.get();
  ASSERT_EQ(answer.error().code(), google::rpc::Code::OK)
      << answer.error().message();
  EXPECT_TRUE(answer.result().ready());
  EXPECT_EQ(
      answer.result().node_state(),
      state_machine::MultiQueuePromiseNodeState::
          MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_EQ(answer.result().outcome().inline_bytes(), "value");

  PromiseRequest resolve;
  resolve.mutable_resolve()->set_root_id(rootId);
  resolve.mutable_resolve()->set_index(0);
  resolve.mutable_resolve()->set_epoch(rootDelivery.delivery_attempt());
  const PromiseResponse resolved = callPromise(sidecarStub_.get(), resolve);
  ASSERT_EQ(resolved.error().code(), google::rpc::Code::OK)
      << resolved.error().message();
  EXPECT_EQ(
      resolved.result().node_state(),
      state_machine::MultiQueuePromiseNodeState::
          MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);

  ackStream->WritesDone();
  DeliverRequest extra;
  EXPECT_FALSE(ackStream->Read(&extra));
  EXPECT_TRUE(ackStream->Finish().ok());
}

// A node with no Promise task port is in no namespace; the relay refuses
// before reaching the substrate.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseRelayRefusesANodeInNoNamespace) {
  const absl::StatusOr<std::string> producer = _startIngressSidecar(
      "60000000-0000-4000-8000-000000000002", "in");
  ASSERT_TRUE(producer.ok()) << producer.status();

  PromiseRequest create;
  create.mutable_create()->set_activation_id("activation-1");
  create.mutable_create()->set_task_spec("root-task");
  const PromiseResponse response = callPromise(sidecarStub_.get(), create);
  EXPECT_EQ(response.error().code(), google::rpc::Code::FAILED_PRECONDITION);
  EXPECT_EQ(response.error().message(), "node is in no Promise namespace");
  EXPECT_FALSE(response.has_result());
}

// The operator can fill the connection, limits and server time of a command.
// The relay replaces the connection with the node's task consumer, and the
// substrate sets the limits and the time, so none of them reach the state
// machine.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseRelayReplacesTheConnectionLimitsAndTimeTheOperatorSends) {
  const std::string namespaceId = "50000000-0000-4000-8000-000000000003";
  const absl::Status started = _startPromiseSidecar(namespaceId);
  ASSERT_TRUE(started.ok()) << started;

  constexpr int64_t kOperatorServerTimeMicros = 1;
  std::vector<std::string> rootIds;
  for (int i = 0; i < 2; ++i) {
    PromiseRequest create;
    create.mutable_create()->set_connection_id("bogus");
    create.mutable_create()->set_activation_id(absl::StrCat("activation-", i));
    create.mutable_create()->set_task_spec("root-task");
    create.mutable_create()->set_server_time_unix_micros(
        kOperatorServerTimeMicros);
    // With this limit honoured, the second create would be refused.
    create.mutable_create()->mutable_limits()->set_max_live_roots_per_namespace(1);
    const PromiseResponse created = callPromise(sidecarStub_.get(), create);
    ASSERT_EQ(created.error().code(), google::rpc::Code::OK)
        << created.error().message();
    rootIds.push_back(created.result().root_id());
  }

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typedSnapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshot->get());
  ASSERT_NE(typedSnapshot, nullptr);
  const state_machine::MultiQueuePromiseNamespaceEntry* namespaceEntry = nullptr;
  for (const auto& entry :
       typedSnapshot->promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (entry.namespace_key().namespace_id() == namespaceId) {
      namespaceEntry = &entry;
    }
  }
  // The roots sit in this node's namespace, which the state machine finds
  // only from the sidecar's task consumer.
  ASSERT_NE(namespaceEntry, nullptr);
  ASSERT_EQ(namespaceEntry->roots_sorted_by_root_id_size(), 2);
  for (const auto& root : namespaceEntry->roots_sorted_by_root_id()) {
    EXPECT_NE(
        std::find(rootIds.begin(), rootIds.end(), root.root_id()),
        rootIds.end());
    EXPECT_GT(root.created_unix_micros(), kOperatorServerTimeMicros);
  }
}

// A pending await must not hold up sidecar shutdown: the relay serves it in
// one-second slices and answers ready=false once the sidecar is stopping.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_promiseAwaitAnswersNotReadyWhenTheSidecarStops) {
  const absl::Status started =
      _startPromiseSidecar("50000000-0000-4000-8000-000000000004");
  ASSERT_TRUE(started.ok()) << started;

  PromiseRequest create;
  create.mutable_create()->set_activation_id("activation-1");
  create.mutable_create()->set_task_spec("root-task");
  const PromiseResponse created = callPromise(sidecarStub_.get(), create);
  ASSERT_EQ(created.error().code(), google::rpc::Code::OK)
      << created.error().message();
  const std::string rootId = created.result().root_id();

  constexpr int64_t kAwaitTimeoutMillis = 60000;
  PromiseRequest awaitRequest;
  awaitRequest.mutable_await_future()->set_root_id(rootId);
  awaitRequest.mutable_await_future()->set_timeout_millis(kAwaitTimeoutMillis);
  OperatorSidecar::Stub* stub = sidecarStub_.get();
  std::future<PromiseResponse> waiting = std::async(
      std::launch::async, [stub, &awaitRequest]() {
        return callPromise(stub, awaitRequest, kAwaitTimeoutMillis);
      });
  // Let the await reach the substrate and run past its first slice.
  std::this_thread::sleep_for(std::chrono::milliseconds(1500));
  ASSERT_EQ(
      waiting.wait_for(std::chrono::milliseconds(0)),
      std::future_status::timeout)
      << "await returned before the sidecar stopped";

  const auto stopStart = std::chrono::steady_clock::now();
  EXPECT_TRUE(runtime_->stop().ok());
  const auto stopElapsed = std::chrono::steady_clock::now() - stopStart;
  EXPECT_LT(stopElapsed, std::chrono::seconds(3))
      << "stop took "
      << std::chrono::duration_cast<std::chrono::milliseconds>(stopElapsed)
             .count()
      << " ms";

  ASSERT_EQ(waiting.wait_for(std::chrono::seconds(1)), std::future_status::ready);
  const PromiseResponse answer = waiting.get();
  ASSERT_EQ(answer.error().code(), google::rpc::Code::OK)
      << answer.error().message();
  EXPECT_FALSE(answer.result().ready());
  EXPECT_EQ(answer.result().root_id(), rootId);
}

// The gather loop used to sleep its backoff after every long-poll expiry, so a
// scatter published just after an expiry waited out that sleep before the gather
// loop polled again. The substrate here is real; the recorder only tells the
// test when an expiry happened, then waits out each delay for real.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_gatherDeliveredRightAfterALongPollExpiryWithoutADeadWindow) {
  // A one-second cap makes any wait after an expiry a long dead window, but
  // the check is on the loop's decisions, not on how long delivery took.
  constexpr int64_t kBackoffCapMillis = 1000;
  auto recorder = std::make_shared<PumpDecisionRecorder>();
  std::future<void> firstExpiry = recorder->firstExpiry();
  std::future<void> firstDelivery = recorder->firstDelivery();
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.dequeueBackoffMillis = kBackoffCapMillis;
  options.pumpWait = [recorder](const PumpBackoffDecision& decision) {
    recorder->onDecision(decision);
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(/*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  // Hang guard only: the first expiry comes one 200 ms long poll after start.
  ASSERT_EQ(
      firstExpiry.wait_for(std::chrono::seconds(60)), std::future_status::ready)
      << "the idle gather loop never saw its long poll expire";

  ASSERT_TRUE(
      _publishScatterDirect(
          messageIdForIndex(9001),
          messageIdForIndex(9101),
          "left-after-expiry",
          "right-after-expiry",
          /*timeoutMillisOverride=*/2500)
          .ok());
  // Hang guard only; the decisions below are the real check.
  ASSERT_TRUE(
      _waitForTelemetryCounts(
          /*expectedGatherDeliveries=*/1,
          /*expectedGatherAcks=*/0,
          /*timeoutMillis=*/30000));
  // The loop records the delivering poll's decision after it has handed the
  // delivery on, so the telemetry above can count the delivery first. Wait for
  // that decision before reading them; hang guard only.
  ASSERT_EQ(
      firstDelivery.wait_for(std::chrono::seconds(60)), std::future_status::ready)
      << "the gather loop never recorded the poll that delivered";

  // The poll that delivered was sent straight after an expired one: the loop
  // decided on no wait between them, so there was no dead window.
  const std::vector<PumpBackoffDecision> decisions = recorder->decisions();
  const auto delivered = std::find_if(
      decisions.begin(),
      decisions.end(),
      [](const PumpBackoffDecision& decision) {
        return decision.outcome == PumpPollOutcome::kDelivered;
      });
  ASSERT_NE(delivered, decisions.end())
      << "no delivery decision among " << decisions.size() << " decisions";
  ASSERT_NE(delivered, decisions.begin())
      << "the delivery was the loop's first poll, before any expiry";
  const PumpBackoffDecision& beforeDelivery = *std::prev(delivered);
  EXPECT_EQ(beforeDelivery.outcome, PumpPollOutcome::kLongPollExpired);
  EXPECT_EQ(beforeDelivery.delay.count(), 0)
      << "the gather loop waited " << beforeDelivery.delay.count()
      << " ms after the long poll expired";
}

// An expired long poll is the normal idle outcome and must stay out of the
// INFO and WARNING logs; staging logged roughly sixty such lines a second.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_longPollExpiryLogsNothingAtInfoOrAbove) {
  CapturingLogSink logSink;
  auto recorder = std::make_shared<PumpDecisionRecorder>();
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.pumpWait = [recorder](const PumpBackoffDecision& decision) {
    recorder->onDecision(decision);
  };
  ASSERT_TRUE(
      _startSidecarWithOptions(/*enableScatterGatherTransport=*/true, std::move(options))
          .ok());

  constexpr int64_t kExpiriesToObserve = 3;
  // Hang guard only: three 200 ms long polls.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (recorder->expiryCount() < kExpiriesToObserve &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_GE(recorder->expiryCount(), kExpiriesToObserve);

  // Both of the substrate's expiry messages, whichever layer logs them.
  for (const absl::string_view expiryText :
       {"not ready before timeout", "long-poll timeout"}) {
    const std::vector<std::string> lines =
        logSink.linesAtOrAbove(absl::LogSeverity::kInfo, expiryText);
    EXPECT_TRUE(lines.empty())
        << lines.size() << " INFO+ lines for an expired long poll, first: "
        << (lines.empty() ? "" : lines.front());
  }
}

// A long poll far longer than the shutdown grace window: only the sidecar
// cancelling it can stop the pumps in time.
// Sidecar design §8.4, on an ordinary port (one delivery at a time, the
// Promise task port's case): the operator takes a delivery and goes away. The
// pump waits for room behind that delivery; the stream reset releases it and
// frees the room, and the pump must not dequeue it again for an operator that
// is not there. The next holder gets it at attempt 2, not 3.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_closedOperatorStreamOnAnOrdinaryPortDoesNotDequeueItsDeliveryAgain) {
  const std::string queueId = "10000000-0000-4000-8000-0000000000d1";
  const absl::StatusOr<std::string> producer =
      _startIngressSidecar(queueId, "orders_in");
  ASSERT_TRUE(producer.ok()) << producer.status();
  const std::string messageId = messageIdForIndex(9401);
  google::protobuf::Any order;
  order.set_type_url("type.googleapis.com/test.Order");
  order.set_value("order");
  ASSERT_TRUE(_enqueueRaw(*producer, messageId, order.SerializeAsString()).ok());
  {
    OperatorAckStream crashed(sidecarStub_.get());
    const std::optional<DeliverRequest> first =
        crashed.next("orders_in", kHangGuard);
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->message_id(), messageId);
    EXPECT_EQ(first->delivery_attempt(), 1u);
  }
  // Hang guard only: the consumer loop parks until an operator returns.
  ASSERT_TRUE(waitUntil([&]() {
    return runtime_->operatorPresenceForTest().loopsParkedWhileAway >= 1;
  })) << "the consumer loop never parked for the absent operator";
  EXPECT_TRUE(runtime_->operatorPresenceForTest().away);
  EXPECT_EQ(_attemptCount(queueId, messageId), 1)
      << "the sidecar dequeued the released delivery again";
  EXPECT_FALSE(_pendingConnectionId(queueId, messageId).has_value())
      << "the sidecar still holds the delivery of its closed operator stream";

  const absl::StatusOr<std::string> otherConsumer = nodeClient_->addConsumer(
      kNodeId, std::string(kJobId), queueId, "orders-elsewhere", 1, _nodeBindToken());
  ASSERT_TRUE(otherConsumer.ok()) << otherConsumer.status();
  const absl::StatusOr<state_machine::QueueMessage> taken =
      nodeClient_->dequeue(*otherConsumer);
  ASSERT_TRUE(taken.ok()) << taken.status();
  EXPECT_EQ(taken->message_id(), messageId);
  EXPECT_EQ(taken->attempt_count(), 2u);
}

// Sidecar design §8.4: an Ack stream that closes while another is open
// releases nothing. Here the operator's second stream closes while its first
// holds the delivery: the delivery stays with the sidecar at attempt 1, and
// the holder's ack lands.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_ackStreamClosingWhileAnotherIsOpenReleasesNothing) {
  const std::string queueId = "10000000-0000-4000-8000-0000000000d2";
  const absl::StatusOr<std::string> producer =
      _startIngressSidecar(queueId, "orders_in");
  ASSERT_TRUE(producer.ok()) << producer.status();
  const std::string messageId = messageIdForIndex(9402);
  google::protobuf::Any order;
  order.set_type_url("type.googleapis.com/test.Order");
  order.set_value("order");
  ASSERT_TRUE(_enqueueRaw(*producer, messageId, order.SerializeAsString()).ok());

  OperatorAckStream holder(sidecarStub_.get());
  const std::optional<DeliverRequest> held = holder.next("orders_in", kHangGuard);
  ASSERT_TRUE(held.has_value());
  EXPECT_EQ(held->delivery_attempt(), 1u);
  const std::optional<std::string> holderConsumer =
      _pendingConnectionId(queueId, messageId);
  ASSERT_TRUE(holderConsumer.has_value());

  OperatorAckStream other(sidecarStub_.get());
  // Hang guard only: the sidecar counts the second stream.
  ASSERT_TRUE(waitUntil([&]() {
    return runtime_->operatorPresenceForTest().openAckStreams == 2;
  }));
  const ::grpc::Status closed = other.closeGracefully();
  EXPECT_TRUE(closed.ok()) << closed.error_message();

  EXPECT_EQ(runtime_->operatorPresenceForTest().openAckStreams, 1);
  EXPECT_FALSE(runtime_->operatorPresenceForTest().away);
  EXPECT_EQ(_pendingConnectionId(queueId, messageId), holderConsumer)
      << "the close of the other stream released the delivery the holder has";
  EXPECT_EQ(_attemptCount(queueId, messageId), 1);

  ASSERT_TRUE(holder.write(okAck(*held)));
  // Hang guard only: the ack lands and the queue drops the message.
  EXPECT_TRUE(waitUntil([&]() { return _attemptCount(queueId, messageId) == -1; }))
      << "the holder's ack did not land";
}

// Sidecar design §8.4: once the last Ack stream's close announces a reset, a
// stream that opens before that reset runs waits for it; otherwise the reset
// would release what the new stream is handed meanwhile.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_ackStreamOpeningBetweenTheCloseAndItsResetWaitsForTheReset) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  runtime_->handleAckStreamEstablished();
  ASSERT_TRUE(runtime_->handleAckStreamClosed());

  std::atomic<bool> opened = false;
  std::thread opener([&]() {
    runtime_->handleAckStreamEstablished();
    opened.store(true);
  });
  // Hang guard only: the opener either opens or waits for the reset.
  ASSERT_TRUE(waitUntil([&]() {
    return opened.load() ||
        runtime_->operatorPresenceForTest().streamsWaitingForReset >= 1;
  }));
  EXPECT_FALSE(opened.load())
      << "a stream opened between the close and the reset it announced";
  EXPECT_TRUE(runtime_->operatorPresenceForTest().away);

  EXPECT_TRUE(runtime_->handleAckStreamReset().ok());
  opener.join();
  EXPECT_TRUE(opened.load());
  EXPECT_EQ(runtime_->operatorPresenceForTest().openAckStreams, 1);
  EXPECT_FALSE(runtime_->operatorPresenceForTest().away);
}

// Sidecar design §8.4 item 6, through the runtime's own accounting: a gather
// handed to the operator counts as held, so a gather stream reconnect defers
// the release while the operator handles it; its ack ends the hold and the
// next gather releases.
TEST_F(
    SidecarScatterGatherIntegrationTest,
    test_gatherReleaseWaitsForTheGatherTheOperatorHolds) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  runtime_->handleAckStreamEstablished();
  ASSERT_TRUE(
      _publishScatterDirect(
          messageIdForIndex(9701), messageIdForIndex(9801), "left-held",
          "right-held", /*timeoutMillisOverride=*/2500)
          .ok());
  std::optional<DeliverRequest> held;
  ASSERT_TRUE(waitUntil([&]() {
    for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
      if (delivery.has_gather_payload()) {
        held = delivery;
      }
    }
    return held.has_value();
  })) << "the gather never reached the operator";

  // The gather stream breaks and reconnects while the operator holds it.
  _restartSubstrateServer();
  ASSERT_TRUE(waitUntil([&]() {
    const SidecarRuntime::GatherReleaseCountsForTest counts =
        runtime_->gatherReleaseCountsForTest();
    return counts.deferred >= 1 || counts.released >= 1;
  })) << "the gather loop never checked for a release after the reconnect";
  EXPECT_EQ(runtime_->gatherReleaseCountsForTest().released, 0u)
      << "the release ran while the operator held a gather";

  // The operator acks it; the next gather releases.
  AckRequest ack;
  ack.set_port(held->port());
  ack.set_message_id(held->message_id());
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(runtime_->completeAckLocally(ack).ok());
  ASSERT_TRUE(waitUntil([&]() { return runtime_->forwardAckToSubstrate(ack).ok(); }))
      << "the operator's ack never reached the substrate";
  EXPECT_TRUE(waitUntil([&]() {
    return runtime_->gatherReleaseCountsForTest().released >= 1;
  })) << "the release never ran after the operator acked what it held";
}

class SidecarLongPollShutdownIntegrationTest
    : public SidecarScatterGatherIntegrationTest {
 protected:
  int32_t _dequeueLongPollTimeoutMillis() const override { return 600000; }
};

TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_stopReleasesAReduceParkedInARealSubstrateLongPoll) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  // Hang guard only: the gather loop sends its first poll right after start.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount ==
             0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_GT(
      nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount, 0u)
      << "the gather loop never reached the substrate";

  EXPECT_TRUE(runtime_->stop().ok());
  EXPECT_TRUE(runtime_->pumpLoopsStoppedOnShutdownForTest())
      << "a gather parked in the substrate's long poll must be released by the "
         "sidecar's cancel inside the grace window";
  runtime_.reset();
}

// A gather delivered to the operator but not acked when the sidecar stops goes
// back to the substrate through step 3's nackAll. The gather loop re-polled as
// soon as it buffered that delivery, so a waiter for it is parked on the
// substrate when stop() begins; were that waiter left there, it would take the
// nacked delivery and hold it for the gatherer's whole ack window. Another
// gatherer on the same queue must get the delivery at once instead.
TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_stopHandsAnUnackedGatherToAnotherGathererBeforeItsAckWindow) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  ASSERT_TRUE(
      _publishScatterDirect(
          messageIdForIndex(9201),
          messageIdForIndex(9301),
          "left-unacked",
          "right-unacked",
          /*timeoutMillisOverride=*/2500)
          .ok());

  // Hang guard only: the operator takes the gather delivery and never acks it.
  std::string deliveredMessageId;
  const auto drainDeadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (deliveredMessageId.empty() &&
         std::chrono::steady_clock::now() < drainDeadline) {
    for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
      if (delivery.has_gather_payload()) {
        deliveredMessageId = delivery.message_id();
      }
    }
    if (deliveredMessageId.empty()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
  ASSERT_FALSE(deliveredMessageId.empty())
      << "the gather delivery never reached the operator";

  // Hang guard only: the gather loop's next poll parks on the substrate.
  const auto repollDeadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount <
             2 &&
         std::chrono::steady_clock::now() < repollDeadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_GE(
      nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount, 2u)
      << "the gather loop never polled again after its delivery";

  EXPECT_TRUE(runtime_->stop().ok());
  runtime_.reset();

  const absl::StatusOr<std::string> otherGathererHandle = nodeClient_->addGatherer(
      kNodeId, std::string(kJobId), kGathererId, "gather_in", 1, _nodeBindToken());
  ASSERT_TRUE(otherGathererHandle.ok()) << otherGathererHandle.status();
  OpNetSubstrateDataPlaneSession session(substrateTarget_);
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  std::promise<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
      gatherDone;
  std::future<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
      gatherResult = gatherDone.get_future();
  const std::string handle = *otherGathererHandle;
  std::thread gatherThread([&session, &gatherDone, handle]() {
    gatherDone.set_value(folly::coro::blockingWait(session.co_gather(handle)));
  });
  const absl::Cleanup joinGatherThread = [&session, &gatherThread]() {
    // Shutdown releases a gather still parked, so a failing run ends instead
    // of waiting out the ten-minute long poll.
    folly::coro::blockingWait(session.co_shutdown());
    gatherThread.join();
  };

  // Well inside the gatherer's ack window, which a delivery held by a leftover
  // waiter would wait out first. Time is only the bound, not a latency check.
  constexpr auto kRedeliveryBound =
      std::chrono::milliseconds(kGathererPendingAckMaxDurationMillis / 2);
  ASSERT_EQ(gatherResult.wait_for(kRedeliveryBound), std::future_status::ready)
      << "the nacked gather did not reach another gatherer within "
      << kRedeliveryBound.count()
      << " ms: a waiter left by the stopped sidecar holds it";
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> redelivery =
      gatherResult.get();
  ASSERT_TRUE(redelivery.ok()) << redelivery.status();
  EXPECT_EQ(redelivery->gather_message_id(), deliveredMessageId);
}

// One cancel, with no repeat behind it, must release a long poll already parked
// in the substrate and must not let the stream client send it again. The
// session dials the real substrate through the real stream client.
TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_oneCancelReleasesAParkedGatherWithoutResendingIt) {
  const absl::StatusOr<std::string> gathererHandle = nodeClient_->addGatherer(
      kNodeId, std::string(kJobId), kGathererId, "gather_in", 1, _nodeBindToken());
  ASSERT_TRUE(gathererHandle.ok()) << gathererHandle.status();
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id("10000000-0000-4000-8000-0000000000c1");
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kGathererPendingAckMaxDurationMillis)
          .ok());
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      kNodeId, std::string(kJobId), queueKey.queue_id(), "test-consumer", 1, _nodeBindToken());
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  OpNetSubstrateDataPlaneSession session(substrateTarget_);
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());

  std::promise<absl::Status> gatherDone;
  std::future<absl::Status> gatherResult = gatherDone.get_future();
  const std::string handle = *gathererHandle;
  std::thread gatherThread([&session, &gatherDone, handle]() {
    gatherDone.set_value(
        folly::coro::blockingWait(session.co_gather(handle)).status());
  });
  const absl::Cleanup joinGatherThread = [&session, &gatherThread]() {
    // Shutdown releases the poll if the cancel did not, so a failing run
    // ends instead of waiting out the ten-minute long poll.
    folly::coro::blockingWait(session.co_shutdown());
    gatherThread.join();
  };

  // Hang guard only: the substrate counts the gather once it arrives.
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::seconds(60);
  while (nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount ==
             0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  ASSERT_GT(
      nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount, 0u);

  session.cancelLongPolls();
  // Hang guard only: a resent gather would park for the whole long poll.
  ASSERT_EQ(
      gatherResult.wait_for(std::chrono::seconds(30)), std::future_status::ready)
      << "the cancelled gather was sent again and parked";
  EXPECT_EQ(gatherResult.get().code(), absl::StatusCode::kCancelled);
  EXPECT_EQ(
      nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount, 1u)
      << "the stream client must not resend a cancelled gather";

  // The stream outlives the cancel: shutdown's nackAll still goes through.
  const absl::Status nackAllStatus =
      folly::coro::blockingWait(session.co_nackAll(*consumerHandle));
  EXPECT_TRUE(nackAllStatus.ok()) << nackAllStatus;
}

// Sidecar design §8.4: a gather that the gather loop's parked long poll
// receives after the operator went away is released at once, so another
// gatherer gets it now rather than when its lease runs out.
TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_gatherReceivedWhileTheOperatorIsAwayIsReleased) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  runtime_->handleAckStreamEstablished();
  // Hang guard only: the gather loop parks in the substrate's long poll.
  ASSERT_TRUE(waitUntil([&]() {
    return nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount > 0;
  })) << "the gather loop never reached the substrate";

  // The operator goes away, as its Ack stream's close reports it.
  ASSERT_TRUE(runtime_->handleAckStreamClosed());
  ASSERT_TRUE(runtime_->handleAckStreamReset().ok());
  const std::string scatterId = messageIdForIndex(9501);
  ASSERT_TRUE(
      _publishScatterDirect(
          scatterId, messageIdForIndex(9601), "left-away", "right-away",
          /*timeoutMillisOverride=*/2500)
          .ok());

  const absl::StatusOr<std::string> otherGathererHandle = nodeClient_->addGatherer(
      kNodeId, std::string(kJobId), kGathererId, "gather_in", 1, _nodeBindToken());
  ASSERT_TRUE(otherGathererHandle.ok()) << otherGathererHandle.status();
  OpNetSubstrateDataPlaneSession session(substrateTarget_);
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  std::promise<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> gatherDone;
  std::future<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> gatherResult =
      gatherDone.get_future();
  const std::string handle = *otherGathererHandle;
  std::thread gatherThread([&session, &gatherDone, handle]() {
    gatherDone.set_value(folly::coro::blockingWait(session.co_gather(handle)));
  });
  const absl::Cleanup joinGatherThread = [&session, &gatherThread]() {
    folly::coro::blockingWait(session.co_shutdown());
    gatherThread.join();
  };

  // Well inside the gatherer's ack window, which a gather held by the away
  // sidecar would wait out first. Time is only the bound.
  constexpr auto kRedeliveryBound =
      std::chrono::milliseconds(kGathererPendingAckMaxDurationMillis / 2);
  ASSERT_EQ(gatherResult.wait_for(kRedeliveryBound), std::future_status::ready)
      << "the away sidecar held the gather it received";
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> redelivery =
      gatherResult.get();
  ASSERT_TRUE(redelivery.ok()) << redelivery.status();

  // The operator returns: the sidecar has nothing of that gather to hand it.
  runtime_->handleAckStreamEstablished();
  for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
    EXPECT_NE(delivery.message_id(), redelivery->gather_message_id())
        << "the sidecar kept a copy of the released gather";
  }
}

// Sidecar design §8.4: each consumer's reset nackAll stands on its own. When
// another consumer's nackAll fails, the gatherer's succeeded, and the gathers
// queued for the operator are gone from the substrate's hold: the sidecar
// drops its copies of them rather than keep them for the next operator.
TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_partialResetDropsTheQueuedGathersOfTheConsumerItReleased) {
  const std::string queueId = "10000000-0000-4000-8000-0000000000d3";
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(queueId);
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kGathererPendingAckMaxDurationMillis)
          .ok());
  SidecarRuntimeOptions options = _buildRuntimeOptions();
  options.portConfigs.push_back(SidecarRuntimePortConfig{
      .binding =
          PortBinding{
              .portName = "orders_in",
              .linkRef = queueId,
              .bindingType = PortBindingType::kIngress,
          },
      .maxConcurrency = 1,
  });
  ASSERT_TRUE(
      _startSidecarWithOptions(/*enableScatterGatherTransport=*/true, std::move(options))
          .ok());
  runtime_->handleAckStreamEstablished();
  ASSERT_TRUE(
      _publishScatterDirect(
          messageIdForIndex(9503), messageIdForIndex(9603), "left-partial",
          "right-partial", /*timeoutMillisOverride=*/2500)
          .ok());
  // Hang guard only: the gather is queued for the operator (never drained)
  // and the gather loop polls again.
  ASSERT_TRUE(waitUntil([&]() {
    return runtime_->scatterGatherTelemetrySnapshotForTest().gatherDeliveryReceiveCount >= 1 &&
        nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount >= 2;
  })) << "the gather never reached the sidecar";

  // The ingress consumer's nackAll will fail: the substrate no longer knows it.
  const std::string ingressConsumer = runtime_->consumerHandleForPortForTest("orders_in");
  ASSERT_FALSE(ingressConsumer.empty());
  ASSERT_TRUE(nodeClient_->deleteConnection(ingressConsumer).ok());

  ASSERT_TRUE(runtime_->handleAckStreamClosed());
  EXPECT_FALSE(runtime_->handleAckStreamReset().ok())
      << "the ingress consumer's nackAll was expected to fail";

  // The operator is still away, so the gather loop gathers nothing new: what
  // drains now is only what the reset kept.
  for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
    EXPECT_FALSE(delivery.has_gather_payload())
        << "the sidecar kept a gather its consumer's nackAll already released";
  }
}

// Sidecar design §8.4: the stream reset that follows the operator's last Ack
// stream closing releases the gathers the sidecar queued and never handed out,
// and drops its copies: the next operator connection must not get a stale copy
// of a gather the substrate hands out again.
TEST_F(
    SidecarLongPollShutdownIntegrationTest,
    test_resetDropsTheGathersItQueuedForTheOperator) {
  ASSERT_TRUE(_startSidecar(/*enableScatterGatherTransport=*/true).ok());
  runtime_->handleAckStreamEstablished();
  ASSERT_TRUE(
      _publishScatterDirect(
          messageIdForIndex(9502), messageIdForIndex(9602), "left-queued",
          "right-queued", /*timeoutMillisOverride=*/2500)
          .ok());
  // Hang guard only: the gather loop queues the gather for the operator (the
  // test never drains it, so it is not handed out) and then polls again.
  ASSERT_TRUE(waitUntil([&]() {
    return runtime_->scatterGatherTelemetrySnapshotForTest().gatherDeliveryReceiveCount >= 1 &&
        nodeService_->scatterGatherTelemetrySnapshotForTest().gatherRequestCount >= 2;
  })) << "the gather never reached the sidecar";

  ASSERT_TRUE(runtime_->handleAckStreamClosed());
  ASSERT_TRUE(runtime_->handleAckStreamReset().ok());

  // The reset released the gather: another gatherer gets it.
  const absl::StatusOr<std::string> otherGathererHandle = nodeClient_->addGatherer(
      kNodeId, std::string(kJobId), kGathererId, "gather_in", 1, _nodeBindToken());
  ASSERT_TRUE(otherGathererHandle.ok()) << otherGathererHandle.status();
  OpNetSubstrateDataPlaneSession session(substrateTarget_);
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  std::promise<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> gatherDone;
  std::future<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> gatherResult =
      gatherDone.get_future();
  const std::string handle = *otherGathererHandle;
  std::thread gatherThread([&session, &gatherDone, handle]() {
    gatherDone.set_value(folly::coro::blockingWait(session.co_gather(handle)));
  });
  const absl::Cleanup joinGatherThread = [&session, &gatherThread]() {
    folly::coro::blockingWait(session.co_shutdown());
    gatherThread.join();
  };
  constexpr auto kRedeliveryBound =
      std::chrono::milliseconds(kGathererPendingAckMaxDurationMillis / 2);
  ASSERT_EQ(gatherResult.wait_for(kRedeliveryBound), std::future_status::ready)
      << "the reset did not release the queued gather";
  const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> redelivery =
      gatherResult.get();
  ASSERT_TRUE(redelivery.ok()) << redelivery.status();

  // The operator reconnects: no stale copy of that gather is handed to it.
  runtime_->handleAckStreamEstablished();
  for (const DeliverRequest& delivery : runtime_->drainDeliveries()) {
    EXPECT_NE(delivery.message_id(), redelivery->gather_message_id())
        << "the next operator connection got a stale copy of a released gather";
  }
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
