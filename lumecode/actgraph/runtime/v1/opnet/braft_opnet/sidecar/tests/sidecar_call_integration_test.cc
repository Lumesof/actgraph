// Sidecar design §9.1 and §13 against a real in-process substrate (state
// machine, adapter, manager and node gRPC services) with the node bind token
// check on: two sidecars, a caller with a CALL port and a callee with a
// SERVICE port, make a call end to end. The OpNet controller is the Python
// OpNet server in production; here it is a fake that follows
// opnet_controller.proto and records what the sidecar sends.

#include <grpcpp/grpcpp.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/container/flat_hash_map.h"
#include "absl/log/globals.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include <folly/coro/Task.h>
#include <google/protobuf/any.pb.h>
#include <google/rpc/code.pb.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/operator/operator.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/opnet_controller.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using ::lumecode::lumeflow::runtime::v1::OpNetConnectionRequest;
using ::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse;
using ::lumecode::lumeflow::runtime::v1::OpNetController;
using ::lumecode::lumeflow::runtime::v1::OpNetPort;
using ::lumecode::lumeflow::runtime::v1::OpNetSendHeartbeatResponse;
using ::lumecode::lumeflow::runtime::v1::OpNetSendHeatbeatRequest;
using ::lumecode::lumeflow::runtime::v1::OperatorSidecar;
using state_machine::MultiQueuePromiseResult;
using state_machine::PromiseArena;
using state_machine::PromiseNamespaceKey;
using substrate::FakeReplicatedExecutor;
using substrate::OpNetSubstrateManagerClient;
using substrate::OpNetSubstrateManagerGrpcService;
using substrate::OpNetSubstrateNodeClient;
using substrate::OpNetSubstrateNodeGrpcService;
using substrate::OpNetSubstrateStateMachineAdapter;

constexpr char kJobId[] = "70000000-0000-4000-8000-000000000001";
constexpr char kCallerNodeId[] = "70000000-0000-4000-8000-000000000002";
constexpr char kCalleeNodeId[] = "70000000-0000-4000-8000-000000000003";
constexpr char kCallerNamespaceId[] = "70000000-0000-4000-8000-000000000004";
constexpr char kCalleeNamespaceId[] = "70000000-0000-4000-8000-000000000005";
constexpr char kCallLink[] = "caller-asks-callee";
constexpr char kServicePort[] = "serve";
constexpr char kCallPort[] = "ask";
constexpr char kTaskPort[] = "__promise_task__";
constexpr char kRequestTypeUrl[] = "type.googleapis.com/test.Request";
constexpr char kResponseTypeUrl[] = "type.googleapis.com/test.Response";
constexpr int32_t kServiceMaxConcurrency = 2;
constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr int64_t kAwaitTimeoutMillis = 5000;

std::filesystem::path uniqueTempPath(const std::string& name) {
  return std::filesystem::temp_directory_path() /
      absl::StrCat("sidecar_call_", name, "_", ::getpid());
}

int64_t nowUnixMicros() {
  return std::chrono::duration_cast<std::chrono::microseconds>(
             std::chrono::system_clock::now().time_since_epoch())
      .count();
}

google::protobuf::Any packed(const std::string& typeUrl, const std::string& value) {
  google::protobuf::Any any;
  any.set_type_url(typeUrl);
  any.set_value(value);
  return any;
}

// Polls `condition` every 20 ms until it holds or `timeout` passes.
template <typename Condition>
bool waitUntil(const std::chrono::steady_clock::duration timeout, Condition condition) {
  const auto deadline = std::chrono::steady_clock::now() + timeout;
  while (true) {
    if (condition()) {
      return true;
    }
    if (std::chrono::steady_clock::now() >= deadline) {
      return false;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(20));
  }
}

// Which Promise operations the next transport faults hit, and with what code.
//
// Thread safety: thread-safe.
class PromiseFaultPlan final {
 public:
  void failNext(
      const substrate::OpNetSubstrateDataPlaneRequest::OperationCase operation,
      const absl::StatusCode code,
      const int count) {
    std::lock_guard<std::mutex> lock(mutex_);
    faults_[operation] = Fault{.code = code, .remaining = count};
  }

  // The fault for one operation about to be sent, consumed; OK for none.
  absl::Status take(const substrate::OpNetSubstrateDataPlaneRequest::OperationCase operation) {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = faults_.find(operation);
    if (it == faults_.end() || it->second.remaining <= 0) {
      return absl::OkStatus();
    }
    --it->second.remaining;
    ++injected_;
    return absl::Status(it->second.code, "fault injected by the test");
  }

  int injected() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return injected_;
  }

 private:
  struct Fault {
    absl::StatusCode code = absl::StatusCode::kOk;
    int remaining = 0;
  };
  mutable std::mutex mutex_;
  absl::flat_hash_map<int, Fault> faults_;
  int injected_ = 0;
};

// The sidecar's real substrate stream client, with the faults of a plan in
// front of its Promise operations: an outage the test chooses the moment of,
// on an otherwise real substrate.
class FaultInjectingStreamClient final : public ISubstrateDataPlaneStreamClient {
 public:
  FaultInjectingStreamClient(
      std::shared_ptr<ISubstrateDataPlaneStreamClient> inner,
      std::shared_ptr<PromiseFaultPlan> plan)
      : inner_(std::move(inner)), plan_(std::move(plan)) {}

  folly::coro::Task<absl::Status> co_start() override { return inner_->co_start(); }
  folly::coro::Task<void> co_shutdown() override { return inner_->co_shutdown(); }
  void cancelInFlightRequests() override { inner_->cancelInFlightRequests(); }
  uint64_t reconnectGeneration() const override { return inner_->reconnectGeneration(); }
  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId) override {
    return inner_->co_enqueue(connectionId, message, requestId);
  }
  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    return inner_->co_dequeue(connectionId, requestId, sendOnlyOnGeneration);
  }
  folly::coro::Task<absl::Status> co_scatter(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>& subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      const int64_t timeoutMillisOverride,
      const std::string& requestId) override {
    return inner_->co_scatter(
        connectionId, subportMessages, masterMessageContext, timeoutMillisOverride, requestId);
  }
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> co_gather(
      const std::string& gathererHandle,
      const std::string& requestId,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    return inner_->co_gather(gathererHandle, requestId, sendOnlyOnGeneration);
  }
  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    return inner_->co_ack(connectionId, messageId, requestId);
  }
  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    return inner_->co_extendAck(connectionId, messageId, requestId);
  }
  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    return inner_->co_nack(connectionId, messageId, requestId);
  }
  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<std::chrono::steady_clock::time_point> deadline) override {
    return inner_->co_nackAll(connectionId, requestId, deadline);
  }
  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>> co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) override {
    const absl::Status fault = plan_->take(operation.operation_case());
    if (!fault.ok()) {
      return [](absl::Status status)
                 -> folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>> {
        co_return status;
      }(fault);
    }
    return inner_->co_promiseOperation(operation, requestId);
  }
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>> co_kvOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) override {
    return inner_->co_kvOperation(operation, requestId);
  }

 private:
  std::shared_ptr<ISubstrateDataPlaneStreamClient> inner_;
  std::shared_ptr<PromiseFaultPlan> plan_;
};

// Keeps every log line, with the file that logged it.
//
// Thread safety: thread-safe; Send() is called from any logging thread.
class CapturingLogSink final : public absl::LogSink {
 public:
  void Send(const absl::LogEntry& entry) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.push_back(absl::StrCat(
        entry.source_filename(), ":", entry.source_line(), " ",
        entry.text_message()));
  }

  std::vector<std::string> lines() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return lines_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> lines_;
};

// Answers Connect the way the OpNet server does (sidecar design §13.1,
// §13.3): each requested port gets the link the test configured for that node
// and port, with the requested port type, plus the node's Promise task port.
// Records every Connect and SendHeartbeat request, and can answer the next
// Connects with an error.
//
// Thread safety: thread-safe; gRPC calls the handlers on its own threads.
class RecordingOpNetController final : public OpNetController::Service {
 public:
  void setNodeLinks(
      const std::string& nodeId,
      absl::flat_hash_map<std::string, std::string> linkRefByPort,
      std::string taskQueueId) {
    std::lock_guard<std::mutex> lock(mutex_);
    nodes_[nodeId] = Node{
        .linkRefByPort = std::move(linkRefByPort),
        .taskQueueId = std::move(taskQueueId),
    };
  }

  void failNextConnects(const ::grpc::StatusCode code, const int count) {
    std::lock_guard<std::mutex> lock(mutex_);
    failureCode_ = code;
    failuresLeft_ = count;
  }

  std::vector<OpNetConnectionRequest> connects() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return connects_;
  }

  std::vector<OpNetSendHeatbeatRequest> heartbeats() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return heartbeats_;
  }

  ::grpc::Status Connect(
      ::grpc::ServerContext* context,
      const OpNetConnectionRequest* request,
      OpNetConnectionResponse* response) override {
    (void)context;
    std::lock_guard<std::mutex> lock(mutex_);
    connects_.push_back(*request);
    if (failuresLeft_ > 0) {
      --failuresLeft_;
      return ::grpc::Status(failureCode_, "connect refused by the test");
    }
    auto nodeIt = nodes_.find(request->node_id());
    if (nodeIt == nodes_.end()) {
      return ::grpc::Status(::grpc::StatusCode::NOT_FOUND, "unknown node");
    }
    for (const OpNetPort& port : request->ports()) {
      auto linkIt = nodeIt->second.linkRefByPort.find(port.port_name());
      if (linkIt == nodeIt->second.linkRefByPort.end()) {
        return ::grpc::Status(
            ::grpc::StatusCode::FAILED_PRECONDITION, "port has no link");
      }
      auto* connection = response->add_connections();
      connection->set_port_name(port.port_name());
      connection->set_link_ref(linkIt->second);
      connection->set_port_type(port.port_type());
    }
    auto* task = response->add_connections();
    task->set_port_name(kTaskPort);
    task->set_link_ref(nodeIt->second.taskQueueId);
    task->set_port_type(OpNetPort::INGRESS);
    return ::grpc::Status::OK;
  }

  ::grpc::Status SendHeartbeat(
      ::grpc::ServerContext* context,
      const OpNetSendHeatbeatRequest* request,
      OpNetSendHeartbeatResponse* response) override {
    (void)context;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      heartbeats_.push_back(*request);
    }
    response->mutable_resp()->mutable_result()->set_ok(true);
    return ::grpc::Status::OK;
  }

 private:
  struct Node {
    absl::flat_hash_map<std::string, std::string> linkRefByPort;
    std::string taskQueueId;
  };
  mutable std::mutex mutex_;
  absl::flat_hash_map<std::string, Node> nodes_;
  ::grpc::StatusCode failureCode_ = ::grpc::StatusCode::OK;
  int failuresLeft_ = 0;
  std::vector<OpNetConnectionRequest> connects_;
  std::vector<OpNetSendHeatbeatRequest> heartbeats_;
};

// The operator's side of the sidecar's Ack stream: a reader thread collects
// deliveries; acks are written from the test thread.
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
    if (finished_) {
      return;
    }
    context_.TryCancel();
    if (reader_.joinable()) {
      reader_.join();
    }
    static_cast<void>(stream_->Finish());
  }

  // The next delivery on `port` within `timeout`; deliveries on other ports
  // (the callee's own Promise tasks) are skipped.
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

  bool write(const AckRequest& request) {
    std::lock_guard<std::mutex> lock(writeMutex_);
    return stream_->Write(request);
  }

  // Ends the stream from the operator's side and returns once the sidecar has
  // handled the close (the RPC's status arrives after it).
  ::grpc::Status closeGracefully() {
    {
      std::lock_guard<std::mutex> lock(writeMutex_);
      stream_->WritesDone();
    }
    reader_.join();
    finished_ = true;
    return stream_->Finish();
  }

 private:
  ::grpc::ClientContext context_;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>>
      stream_;
  std::thread reader_;
  std::mutex writeMutex_;
  std::mutex mutex_;
  std::condition_variable condition_;
  std::vector<DeliverRequest> deliveries_;
  bool closed_ = false;
  bool finished_ = false;
};

PromiseResponse callPromise(
    OperatorSidecar::Stub* stub,
    const PromiseRequest& request,
    const int64_t awaitTimeoutMillis = 0) {
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() +
      std::chrono::milliseconds(awaitTimeoutMillis + 5000));
  PromiseResponse response;
  const ::grpc::Status status = stub->Promise(&context, request, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return response;
}

PromiseRequest createCallRequest(
    const std::string& callPort,
    const std::string& activationId,
    const uint32_t ordinal,
    const google::protobuf::Any& request,
    const std::optional<int64_t> deadlineUnixMicros) {
  PromiseRequest promiseRequest;
  promiseRequest.set_call_port(callPort);
  auto* create = promiseRequest.mutable_create_call();
  create->set_activation_id(activationId);
  create->set_ordinal(ordinal);
  create->set_request(request.SerializeAsString());
  if (deadlineUnixMicros.has_value()) {
    create->set_deadline_unix_micros(*deadlineUnixMicros);
  }
  return promiseRequest;
}

AckRequest serviceResponseAck(
    const DeliverRequest& delivery,
    const google::protobuf::Any& response) {
  AckRequest ack;
  ack.set_port(delivery.port());
  ack.set_message_id(delivery.message_id());
  *ack.mutable_service_result()->mutable_response() = response;
  return ack;
}

AckRequest serviceErrorAck(
    const DeliverRequest& delivery,
    const std::string& type,
    const std::string& message,
    const state_machine::MultiQueuePromiseErrorKind kind) {
  AckRequest ack;
  ack.set_port(delivery.port());
  ack.set_message_id(delivery.message_id());
  ServiceError* error = ack.mutable_service_result()->mutable_error();
  error->set_type(type);
  error->set_message(message);
  error->set_kind(kind);
  return ack;
}

AckRequest statusAck(const DeliverRequest& delivery, const int code) {
  AckRequest ack;
  ack.set_port(delivery.port());
  ack.set_message_id(delivery.message_id());
  ack.mutable_error()->set_code(code);
  return ack;
}

class SidecarCallIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousLongPollMillis_ =
        FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 200;
    // Every bind is refused without the node's own token, so a sidecar that
    // starts presented it.
    // The sidecar's VLOG sites are part of the log sweep (substrate design
    // §16).
    previousVLogLevel_ = absl::SetGlobalVLogLevel(1);
    absl::AddLogSink(&logSink_);

    substrateSocketPath_ = uniqueTempPath("substrate.sock");
    controllerSocketPath_ = uniqueTempPath("controller.sock");
    std::filesystem::remove(substrateSocketPath_);
    std::filesystem::remove(controllerSocketPath_);

    executor_ = std::make_unique<FakeReplicatedExecutor>();
    adapter_ = std::make_unique<OpNetSubstrateStateMachineAdapter>(executor_.get());
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
    executor_->setLeader(true);
    ASSERT_TRUE(adapter_->start().ok());
    managerService_ = std::make_unique<OpNetSubstrateManagerGrpcService>(adapter_.get());
    nodeService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(adapter_.get());
    ::grpc::ServerBuilder substrateBuilder;
    substrateBuilder.AddListeningPort(
        substrateTarget(), ::grpc::InsecureServerCredentials());
    substrateBuilder.RegisterService(managerService_.get());
    substrateBuilder.RegisterService(nodeService_.get());
    substrateServer_ = substrateBuilder.BuildAndStart();
    ASSERT_NE(substrateServer_, nullptr);
    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(substrateTarget());
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(substrateTarget());

    // The call graph: two operators in their own Promise namespaces and the
    // call link from the caller to the callee's SERVICE port.
    ASSERT_TRUE(managerClient_->createJobId(kJobId).ok());
    for (const char* nodeId : {kCallerNodeId, kCalleeNodeId}) {
      ASSERT_TRUE(managerClient_->createNodeId(nodeId, kJobId).ok());
    }
    const absl::StatusOr<std::string> callerTaskQueue =
        managerClient_->createPromiseNamespace(
            kJobId, kCallerNamespaceId, {kCallerNodeId},
            kPendingAckMaxDurationMillis);
    ASSERT_TRUE(callerTaskQueue.ok()) << callerTaskQueue.status();
    callerTaskQueueId_ = *callerTaskQueue;
    const absl::StatusOr<std::string> calleeTaskQueue =
        managerClient_->createPromiseNamespace(
            kJobId, kCalleeNamespaceId, {kCalleeNodeId},
            kPendingAckMaxDurationMillis);
    ASSERT_TRUE(calleeTaskQueue.ok()) << calleeTaskQueue.status();
    calleeTaskQueueId_ = *calleeTaskQueue;
    ASSERT_TRUE(managerClient_
                    ->registerCallLink(
                        kJobId, kCallLink, kCalleeNamespaceId, kServicePort,
                        {kCallerNamespaceId}, _callLinkAckWindowMillis())
                    .ok());
    callQueueId_ = PromiseArena::callQueueIdFor(calleeKey(), kServicePort);

    const absl::StatusOr<std::string> callerToken =
        managerClient_->getNodeBindToken(kJobId, kCallerNodeId);
    ASSERT_TRUE(callerToken.ok()) << callerToken.status();
    callerToken_ = *callerToken;
    const absl::StatusOr<std::string> calleeToken =
        managerClient_->getNodeBindToken(kJobId, kCalleeNodeId);
    ASSERT_TRUE(calleeToken.ok()) << calleeToken.status();
    calleeToken_ = *calleeToken;
    ASSERT_NE(callerToken_, calleeToken_);

    controller_.setNodeLinks(
        kCallerNodeId, {{kCallPort, callQueueId_}}, callerTaskQueueId_);
    controller_.setNodeLinks(
        kCalleeNodeId, {{kServicePort, callQueueId_}}, calleeTaskQueueId_);
    ::grpc::ServerBuilder controllerBuilder;
    controllerBuilder.AddListeningPort(
        controllerTarget(), ::grpc::InsecureServerCredentials());
    controllerBuilder.RegisterService(&controller_);
    controllerServer_ = controllerBuilder.BuildAndStart();
    ASSERT_NE(controllerServer_, nullptr);
  }

  void TearDown() override {
    callerStub_.reset();
    calleeStub_.reset();
    for (std::unique_ptr<SidecarRuntime>* runtime : {&callerRuntime_, &calleeRuntime_}) {
      if (*runtime != nullptr) {
        EXPECT_TRUE((*runtime)->stop().ok());
        runtime->reset();
      }
    }
    if (controllerServer_ != nullptr) {
      controllerServer_->Shutdown();
      controllerServer_.reset();
    }
    nodeClient_.reset();
    managerClient_.reset();
    if (substrateServer_ != nullptr) {
      substrateServer_->Shutdown();
      substrateServer_.reset();
    }
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    absl::RemoveLogSink(&logSink_);
    absl::SetGlobalVLogLevel(previousVLogLevel_);
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis =
        previousLongPollMillis_;
    for (const std::string& name :
         {"caller.token", "callee.token", "wrong.token", "caller.sock",
          "callee.sock", "extra.sock"}) {
      std::filesystem::remove(uniqueTempPath(name));
    }
    std::filesystem::remove(substrateSocketPath_);
    std::filesystem::remove(controllerSocketPath_);
  }

  std::string substrateTarget() const {
    return absl::StrCat("unix://", substrateSocketPath_.string());
  }

  std::string controllerTarget() const {
    return absl::StrCat("unix://", controllerSocketPath_.string());
  }

  static PromiseNamespaceKey callerKey() {
    return PromiseNamespaceKey{.jobId = kJobId, .namespaceId = kCallerNamespaceId};
  }

  static PromiseNamespaceKey calleeKey() {
    return PromiseNamespaceKey{.jobId = kJobId, .namespaceId = kCalleeNamespaceId};
  }

  static std::string writeTokenFile(const std::string& name, const std::string& token) {
    const std::filesystem::path path = uniqueTempPath(name);
    // A Secret volume file may end in a newline; the sidecar trims it.
    std::ofstream(path, std::ios::trunc) << token << "\n";
    return path.string();
  }

  // A sidecar configured the way the executor launches one: the node's ports
  // as --braft_opnet_sidecar_opnet_ports, resolved through Connect, and its
  // token in a file.
  SidecarConfig sidecarConfig(
      const std::string& nodeId,
      const std::string& socketName,
      const std::string& tokenPath,
      std::vector<std::string> portSpecs) const {
    SidecarConfig config;
    config.bindTarget =
        absl::StrCat("unix://", uniqueTempPath(socketName).string());
    config.nodeId = nodeId;
    config.jobId = kJobId;
    config.nodeControlTarget = substrateTarget();
    config.dataPlaneTarget = substrateTarget();
    config.opnetControllerTarget = controllerTarget();
    config.opnetPortSpecs = std::move(portSpecs);
    config.nodeBindTokenPath = tokenPath;
    config.heartbeatIntervalSeconds = 0.2;
    config.defaultConsumerMaxConcurrency = 1;
    config.consumerMaxConcurrencyByPort = {{kServicePort, kServiceMaxConcurrency}};
    return config;
  }

  SidecarRuntimeOptions sidecarOptions() const {
    SidecarRuntimeOptions options;
    options.dequeueBackoffMillis = 10;
    std::shared_ptr<PromiseFaultPlan> plan = faults_;
    options.dataPlaneStreamClientFactory =
        [plan](const std::string& target, const std::string& caCertPath) {
          return std::make_shared<FaultInjectingStreamClient>(
              makeSubstrateDataPlaneStreamClient(target, caCertPath, 8), plan);
        };
    options.connectRetryPolicy = SidecarConnectRetryPolicy{
        .maxAttempts = 5,
        .initialBackoffMillis = 10,
        .maxBackoffMillis = 40,
    };
    return options;
  }

  absl::Status startCaller() {
    return startSidecar(
        sidecarConfig(
            kCallerNodeId, "caller.sock", writeTokenFile("caller.token", callerToken_),
            {absl::StrCat(kCallPort, ",CALL,", kRequestTypeUrl)}),
        &callerRuntime_, &callerStub_);
  }

  absl::Status startCallee() {
    return startSidecar(
        sidecarConfig(
            kCalleeNodeId, "callee.sock", writeTokenFile("callee.token", calleeToken_),
            {absl::StrCat(kServicePort, ",SERVICE,", kRequestTypeUrl)}),
        &calleeRuntime_, &calleeStub_);
  }

  absl::Status startSidecar(
      SidecarConfig config,
      std::unique_ptr<SidecarRuntime>* runtime,
      std::unique_ptr<OperatorSidecar::Stub>* stub) {
    *runtime = std::make_unique<SidecarRuntime>(std::move(config), sidecarOptions());
    const absl::Status started = (*runtime)->start();
    if (!started.ok()) {
      static_cast<void>((*runtime)->stop());
      runtime->reset();
      return started;
    }
    *stub = OperatorSidecar::NewStub(::grpc::CreateChannel(
        (*runtime)->bindTarget(), ::grpc::InsecureChannelCredentials()));
    return absl::OkStatus();
  }

  // The connection ids the sidecars bound. The substrate derives a binding's
  // id from its node, queue, port and max concurrency, so a bind of the same
  // tuple with the node's token answers the same id.
  std::string calleeServiceConsumer() {
    const absl::StatusOr<std::string> handle = nodeClient_->addConsumer(
        kCalleeNodeId, kJobId, callQueueId_, kServicePort,
        kServiceMaxConcurrency, calleeToken_);
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  std::string callerCallProducer() {
    const absl::StatusOr<std::string> handle = nodeClient_->addProducer(
        kCallerNodeId, kJobId, callQueueId_, kCallPort, callerToken_);
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  std::string taskConsumer(
      const std::string& nodeId,
      const std::string& taskQueueId,
      const std::string& token) {
    const absl::StatusOr<std::string> handle = nodeClient_->addConsumer(
        nodeId, kJobId, taskQueueId, kTaskPort, 1, token);
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  // Waits until the call queue holds nothing: every call delivery acked.
  bool waitForEmptyCallQueue(const std::chrono::milliseconds timeout) {
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(kJobId);
    queueKey.set_queue_id(callQueueId_);
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (std::chrono::steady_clock::now() < deadline) {
      const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
          managerClient_->getQueueStats(
              queueKey, substrate::OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
      if (stats.ok() && stats->queueStats.total_tracked_count() == 0) {
        return true;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(50));
    }
    return false;
  }

  MultiQueuePromiseResult createCall(
      const uint32_t ordinal,
      const google::protobuf::Any& request,
      const std::optional<int64_t> deadlineUnixMicros) {
    const PromiseResponse created = callPromise(
        callerStub_.get(),
        createCallRequest(kCallPort, "caller-activation", ordinal, request, deadlineUnixMicros));
    EXPECT_EQ(created.error().code(), google::rpc::Code::OK) << created.error().message();
    return created.result();
  }

  MultiQueuePromiseResult awaitCallerRoot(const std::string& rootId) {
    PromiseRequest awaitRequest;
    awaitRequest.mutable_await_future()->set_root_id(rootId);
    awaitRequest.mutable_await_future()->set_timeout_millis(kAwaitTimeoutMillis);
    const PromiseResponse answer =
        callPromise(callerStub_.get(), awaitRequest, kAwaitTimeoutMillis);
    EXPECT_EQ(answer.error().code(), google::rpc::Code::OK) << answer.error().message();
    return answer.result();
  }

  // The call queue's ack window.
  virtual int64_t _callLinkAckWindowMillis() const { return kPendingAckMaxDurationMillis; }

  std::shared_ptr<PromiseFaultPlan> faults_ = std::make_shared<PromiseFaultPlan>();
  std::filesystem::path substrateSocketPath_;
  std::filesystem::path controllerSocketPath_;
  int32_t previousLongPollMillis_ = 0;
  int previousVLogLevel_ = 0;
  CapturingLogSink logSink_;

  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> substrateServer_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;

  RecordingOpNetController controller_;
  std::unique_ptr<::grpc::Server> controllerServer_;

  std::string callerTaskQueueId_;
  std::string calleeTaskQueueId_;
  std::string callQueueId_;
  std::string callerToken_;
  std::string calleeToken_;

  std::unique_ptr<SidecarRuntime> callerRuntime_;
  std::unique_ptr<SidecarRuntime> calleeRuntime_;
  std::unique_ptr<OperatorSidecar::Stub> callerStub_;
  std::unique_ptr<OperatorSidecar::Stub> calleeStub_;
};

// Sidecar design §13.2, §13.3: the caller's create_call goes out on its CALL
// port's producer; the callee's sidecar hands the call delivery to its
// operator as a service delivery with the call's deadline; the operator's
// service result fulfils the callee root, and the caller reads the response
// as a serialized Any from its own root.
TEST_F(SidecarCallIntegrationTest, test_callRoundTripsBetweenTwoSidecars) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());

  const int64_t deadline = nowUnixMicros() + 120LL * 1000 * 1000;
  const google::protobuf::Any request = packed(kRequestTypeUrl, "ping");
  const MultiQueuePromiseResult created = createCall(0, request, deadline);
  EXPECT_FALSE(created.replayed());
  EXPECT_FALSE(created.obsolete());
  EXPECT_EQ(
      created.root_id(),
      PromiseArena::callRootIdFor(callerKey(), "caller-activation", 0));

  const std::optional<DeliverRequest> delivery =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(delivery.has_value());
  ASSERT_TRUE(delivery->has_service_payload()) << delivery->DebugString();
  EXPECT_EQ(delivery->service_payload().request().type_url(), kRequestTypeUrl);
  EXPECT_EQ(delivery->service_payload().request().value(), "ping");
  EXPECT_EQ(delivery->delivery_attempt(), 1u);
  const std::string calleeRootId =
      PromiseArena::serviceRootIdFor(calleeKey(), created.root_id());
  EXPECT_EQ(delivery->message_id(), PromiseArena::callDeliveryMessageId(calleeRootId));
  ASSERT_TRUE(delivery->message_context().has_deadline_ts());
  EXPECT_EQ(delivery->message_context().deadline_ts(), deadline);

  ASSERT_TRUE(callee.write(
      serviceResponseAck(*delivery, packed(kResponseTypeUrl, "pong"))));

  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready()) << answer.DebugString();
  EXPECT_EQ(
      answer.node_state(),
      state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.type_url(), kResponseTypeUrl);
  EXPECT_EQ(response.value(), "pong");
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
}

// Sidecar design §13.2: a ServiceError fails the callee root with its kind
// (APPLICATION when unset), type and message, and linked completion fails the
// caller's root the same way. A call without a deadline has none on its
// delivery.
TEST_F(SidecarCallIntegrationTest, test_serviceErrorsFailTheCallerRootWithKindTypeAndMessage) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());

  struct Case {
    state_machine::MultiQueuePromiseErrorKind sentKind;
    state_machine::MultiQueuePromiseErrorKind expectedKind;
    std::string type;
    std::string message;
  };
  const std::vector<Case> cases = {
      {state_machine::PROMISE_ERROR_KIND_UNSPECIFIED, state_machine::APPLICATION,
       "ValueError", "bad input"},
      {state_machine::DEADLOCK, state_machine::DEADLOCK, "CallDeadlockError",
       "nested call starved"},
  };
  for (uint32_t ordinal = 0; ordinal < cases.size(); ++ordinal) {
    const Case& testCase = cases[ordinal];
    const MultiQueuePromiseResult created =
        createCall(ordinal, packed(kRequestTypeUrl, "ping"), std::nullopt);
    const std::optional<DeliverRequest> delivery =
        callee.next(kServicePort, std::chrono::seconds(10));
    ASSERT_TRUE(delivery.has_value());
    EXPECT_FALSE(delivery->message_context().has_deadline_ts());
    ASSERT_TRUE(callee.write(serviceErrorAck(
        *delivery, testCase.type, testCase.message, testCase.sentKind)));

    const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
    ASSERT_TRUE(answer.ready()) << answer.DebugString();
    EXPECT_EQ(
        answer.node_state(),
        state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
    EXPECT_EQ(answer.outcome().error_kind(), testCase.expectedKind);
    EXPECT_EQ(answer.outcome().error_type(), testCase.type);
    EXPECT_EQ(answer.outcome().error_message(), testCase.message);
  }
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
}

// Sidecar design §13.2: an ack without a service result is no answer. One
// with an error status (an infrastructure failure) and one without are both
// nacked, so the call is redelivered with the next epoch, and the answer to
// that redelivery completes the call.
TEST_F(SidecarCallIntegrationTest, test_ackWithoutServiceResultRedeliversTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);

  const std::optional<DeliverRequest> first =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(first.has_value());
  EXPECT_EQ(first->delivery_attempt(), 1u);
  ASSERT_TRUE(callee.write(statusAck(*first, google::rpc::Code::UNAVAILABLE)));

  const std::optional<DeliverRequest> second =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(second->message_id(), first->message_id());
  EXPECT_EQ(second->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(statusAck(*second, google::rpc::Code::OK)));

  const std::optional<DeliverRequest> third =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(third.has_value());
  EXPECT_EQ(third->delivery_attempt(), 3u);
  ASSERT_TRUE(callee.write(
      serviceResponseAck(*third, packed(kResponseTypeUrl, "third time"))));

  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready()) << answer.DebugString();
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.value(), "third time");
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
}

// Sidecar design §13.2 preflight: a call whose caller cancelled it before the
// callee ran reaches the callee's operator as obsolete, with no request, and
// is acked only by the operator's ack: the sidecar never acks on its own.
TEST_F(SidecarCallIntegrationTest, test_cancelledCallReachesTheOperatorAsObsoleteAndItsAckAcksIt) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  PromiseRequest cancel;
  cancel.mutable_cancel()->set_root_id(created.root_id());
  cancel.mutable_cancel()->set_reason("caller gave up");
  const PromiseResponse cancelled = callPromise(callerStub_.get(), cancel);
  ASSERT_EQ(cancelled.error().code(), google::rpc::Code::OK)
      << cancelled.error().message();

  OperatorAckStream callee(calleeStub_.get());
  const std::optional<DeliverRequest> obsolete =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(obsolete.has_value());
  EXPECT_TRUE(obsolete->obsolete());
  EXPECT_FALSE(obsolete->has_service_payload());
  // Held by the operator, not acked by the sidecar.
  EXPECT_FALSE(waitForEmptyCallQueue(std::chrono::milliseconds(1500)));
  ASSERT_TRUE(callee.write(statusAck(*obsolete, google::rpc::Code::OK)));
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  EXPECT_TRUE(answer.cancelled()) << answer.DebugString();
}

// Sidecar design §8.4 and §13.2: an obsolete copy held by a stream that
// closes while another stream is open is released, and the copy redelivered
// to the open stream is settled by its ack. Releasing the first copy must
// also stop counting it, or the ack reads it as still in flight and is never
// routed.
TEST_F(SidecarCallIntegrationTest, test_releasedObsoleteCopyDoesNotOutliveItsStream) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  PromiseRequest cancel;
  cancel.mutable_cancel()->set_root_id(created.root_id());
  cancel.mutable_cancel()->set_reason("caller gave up");
  const PromiseResponse cancelled = callPromise(callerStub_.get(), cancel);
  ASSERT_EQ(cancelled.error().code(), google::rpc::Code::OK)
      << cancelled.error().message();

  OperatorAckStream first(calleeStub_.get());
  const std::optional<DeliverRequest> firstCopy =
      first.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(firstCopy.has_value());
  ASSERT_TRUE(firstCopy->obsolete());

  OperatorAckStream second(calleeStub_.get());
  // Hang guard only: the callee counts the second stream.
  ASSERT_TRUE(waitUntil(std::chrono::seconds(30), [&]() {
    return calleeRuntime_->operatorPresenceForTest().openAckStreams == 2;
  }));
  const ::grpc::Status closed = first.closeGracefully();
  EXPECT_TRUE(closed.ok()) << closed.error_message();

  const std::optional<DeliverRequest> secondCopy =
      second.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(secondCopy.has_value())
      << "the closed stream's obsolete copy was not released";
  EXPECT_TRUE(secondCopy->obsolete());
  ASSERT_TRUE(second.write(statusAck(*secondCopy, google::rpc::Code::OK)));
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)))
      << "the ack of the redelivered obsolete copy was never routed";
}

// Sidecar design §13.2 preflight: once the callee root is terminal, a
// redelivery of its call is acked without reaching the operator again.
TEST_F(SidecarCallIntegrationTest, test_answeredCallIsNotDeliveredAgain) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> first =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(first.has_value());

  // The answer is recorded, but the ack is lost: the operator nacks.
  substrate::OpNetSubstrateFulfillPromiseRequest fulfill;
  fulfill.set_connection_id(calleeServiceConsumer());
  fulfill.set_root_id(PromiseArena::serviceRootIdFor(calleeKey(), created.root_id()));
  fulfill.set_index(0);
  fulfill.set_epoch(first->delivery_attempt());
  fulfill.mutable_value()->set_inline_bytes(
      packed(kResponseTypeUrl, "recorded").SerializeAsString());
  const absl::StatusOr<MultiQueuePromiseResult> fulfilled =
      nodeClient_->fulfillPromise(fulfill);
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  ASSERT_TRUE(callee.write(statusAck(*first, google::rpc::Code::UNAVAILABLE)));

  // The redelivery reaches the operator as obsolete; its ack acks it.
  const std::optional<DeliverRequest> obsolete =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(obsolete.has_value());
  EXPECT_TRUE(obsolete->obsolete());
  ASSERT_TRUE(callee.write(statusAck(*obsolete, google::rpc::Code::OK)));
  EXPECT_FALSE(callee.next(kServicePort, std::chrono::milliseconds(1500)).has_value());
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready());
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.value(), "recorded");
}

// Sidecar design §13.3: a call is made only on one of the node's CALL ports.
// Promise state design §3, kind=keyed: a create with an explicit key reaches
// the state machine through the sidecar and the substrate with its key, so
// its root derives from the activation and the key, not the ordinal.
TEST_F(SidecarCallIntegrationTest, test_keyedCreateDerivesItsRootFromTheKey) {
  ASSERT_TRUE(startCaller().ok());
  const auto create = [this](const uint32_t ordinal, const std::optional<std::string>& key) {
    PromiseRequest request;
    request.mutable_create()->set_activation_id("keyed-activation");
    request.mutable_create()->set_ordinal(ordinal);
    if (key.has_value()) {
      request.mutable_create()->set_explicit_key(*key);
    }
    return callPromise(callerStub_.get(), request);
  };

  const PromiseResponse keyed = create(0, std::string("thread-7/task-3"));
  ASSERT_EQ(keyed.error().code(), google::rpc::Code::OK) << keyed.error().message();
  EXPECT_FALSE(keyed.result().replayed());
  EXPECT_EQ(
      keyed.result().root_id(),
      PromiseArena::keyedRootIdFor(callerKey(), "keyed-activation", "thread-7/task-3"));

  const PromiseResponse replayed = create(0, std::string("thread-7/task-3"));
  EXPECT_TRUE(replayed.result().replayed());
  EXPECT_EQ(replayed.result().root_id(), keyed.result().root_id());

  const PromiseResponse unkeyed = create(0, std::nullopt);
  EXPECT_FALSE(unkeyed.result().replayed());
  EXPECT_EQ(
      unkeyed.result().root_id(),
      PromiseArena::rootIdFor(callerKey(), "keyed-activation", 0));

  const PromiseResponse empty = create(0, std::string());
  EXPECT_EQ(empty.error().code(), google::rpc::Code::INVALID_ARGUMENT);
  const PromiseResponse both = create(2, std::string("thread-7/task-4"));
  EXPECT_EQ(both.error().code(), google::rpc::Code::INVALID_ARGUMENT);
}

TEST_F(SidecarCallIntegrationTest, test_createCallRefusesAPortThatIsNotACallPort) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  const google::protobuf::Any request = packed(kRequestTypeUrl, "ping");
  for (const std::string& port : {std::string("missing"), std::string(kTaskPort), std::string()}) {
    const PromiseResponse refused = callPromise(
        callerStub_.get(),
        createCallRequest(port, "caller-activation", 0, request, std::nullopt));
    EXPECT_EQ(refused.error().code(), google::rpc::Code::INVALID_ARGUMENT)
        << "port=" << port << " " << refused.error().message();
  }
  const PromiseResponse onServicePort = callPromise(
      calleeStub_.get(),
      createCallRequest(kServicePort, "callee-activation", 0, request, std::nullopt));
  EXPECT_EQ(onServicePort.error().code(), google::rpc::Code::INVALID_ARGUMENT)
      << onServicePort.error().message();
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(1)));
}

// Sidecar design §13.4: an await from a service handler names its delivery;
// the sidecar registers it with its consumer connection on that port, and
// each one-second slice of the await carries the registration again.
TEST_F(SidecarCallIntegrationTest, test_awaitFromAServiceHandlerRegistersItsDelivery) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> delivery =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(delivery.has_value());

  // The handler creates a Promise and waits for it.
  PromiseRequest create;
  create.mutable_create()->set_activation_id(delivery->message_id());
  create.mutable_create()->set_ordinal(0);
  create.mutable_create()->set_task_spec("never-run");
  const PromiseResponse created = callPromise(calleeStub_.get(), create);
  ASSERT_EQ(created.error().code(), google::rpc::Code::OK) << created.error().message();
  const std::string waitedRootId = created.result().root_id();

  PromiseRequest awaitRequest;
  awaitRequest.set_awaiting_port(kServicePort);
  awaitRequest.mutable_await_future()->set_root_id(waitedRootId);
  awaitRequest.mutable_await_future()->set_timeout_millis(2500);
  awaitRequest.mutable_await_future()->set_awaiting_message_id(delivery->message_id());
  OperatorSidecar::Stub* stub = calleeStub_.get();
  std::future<PromiseResponse> waiting = std::async(
      std::launch::async,
      [stub, awaitRequest]() { return callPromise(stub, awaitRequest, 2500); });

  const std::string serviceConsumer = calleeServiceConsumer();
  const auto registeredForTheDelivery = [&]() {
    for (const OpNetSubstrateNodeGrpcService::AwaitRegistration& registration :
         nodeService_->awaitRegistrationsForTest()) {
      if (registration.rootId == waitedRootId &&
          registration.awaitingConnectionId == serviceConsumer &&
          registration.awaitingMessageId == delivery->message_id()) {
        return true;
      }
    }
    return false;
  };
  // The first slice registers the wait.
  EXPECT_TRUE(waitUntil(std::chrono::seconds(2), registeredForTheDelivery))
      << "first slice";
  // The first slice started no later than its registration was first seen,
  // and a one-second slice's waiter is gone once the slice ends, so a
  // registration seen more than a second after that belongs to a later
  // slice: the sidecar renewed it.
  const auto firstSeen = std::chrono::steady_clock::now();
  const auto secondSliceFrom = firstSeen + std::chrono::milliseconds(1100);
  const auto secondSliceUntil = firstSeen + std::chrono::milliseconds(2300);
  EXPECT_TRUE(waitUntil(secondSliceUntil - std::chrono::steady_clock::now(), [&]() {
    return std::chrono::steady_clock::now() >= secondSliceFrom &&
        registeredForTheDelivery();
  })) << "second slice";

  ASSERT_EQ(waiting.wait_for(std::chrono::seconds(10)), std::future_status::ready);
  const PromiseResponse answer = waiting.get();
  EXPECT_EQ(answer.error().code(), google::rpc::Code::OK) << answer.error().message();
  EXPECT_FALSE(answer.result().ready());
  EXPECT_TRUE(waitUntil(std::chrono::seconds(2), [&]() {
    return !registeredForTheDelivery();
  })) << "the wait is over";

  // A port with no consumer of this node, or a port without its delivery, is
  // refused.
  PromiseRequest unknownPort = awaitRequest;
  unknownPort.set_awaiting_port("missing");
  EXPECT_EQ(
      callPromise(calleeStub_.get(), unknownPort).error().code(),
      google::rpc::Code::INVALID_ARGUMENT);
  PromiseRequest noDelivery = awaitRequest;
  noDelivery.mutable_await_future()->clear_awaiting_message_id();
  EXPECT_EQ(
      callPromise(calleeStub_.get(), noDelivery).error().code(),
      google::rpc::Code::INVALID_ARGUMENT);
}

// Sidecar design §9.1, §13.1, §13.3: the token from the file is presented on
// Connect and on every heartbeat, the ports go to Connect as CALL and SERVICE,
// and the binds succeed against a substrate that requires the token. The
// SERVICE port binds with its own max concurrency.
TEST_F(SidecarCallIntegrationTest, test_nodeBindTokenIsPresentedOnConnectBindsAndHeartbeats) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());

  absl::flat_hash_map<std::string, OpNetConnectionRequest> connectByNode;
  for (const OpNetConnectionRequest& connect : controller_.connects()) {
    connectByNode[connect.node_id()] = connect;
  }
  ASSERT_TRUE(connectByNode.contains(kCallerNodeId));
  ASSERT_TRUE(connectByNode.contains(kCalleeNodeId));
  EXPECT_EQ(connectByNode[kCallerNodeId].node_bind_token(), callerToken_);
  EXPECT_EQ(connectByNode[kCalleeNodeId].node_bind_token(), calleeToken_);
  ASSERT_EQ(connectByNode[kCallerNodeId].ports_size(), 1);
  EXPECT_EQ(connectByNode[kCallerNodeId].ports(0).port_type(), OpNetPort::CALL);
  ASSERT_EQ(connectByNode[kCalleeNodeId].ports_size(), 1);
  EXPECT_EQ(connectByNode[kCalleeNodeId].ports(0).port_type(), OpNetPort::SERVICE);

  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
  bool callerBeat = false;
  bool calleeBeat = false;
  while ((!callerBeat || !calleeBeat) && std::chrono::steady_clock::now() < deadline) {
    for (const OpNetSendHeatbeatRequest& heartbeat : controller_.heartbeats()) {
      if (heartbeat.node_id() == kCallerNodeId) {
        EXPECT_EQ(heartbeat.node_bind_token(), callerToken_);
        callerBeat = true;
      }
      if (heartbeat.node_id() == kCalleeNodeId) {
        EXPECT_EQ(heartbeat.node_bind_token(), calleeToken_);
        calleeBeat = true;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  EXPECT_TRUE(callerBeat);
  EXPECT_TRUE(calleeBeat);

  // The bindings in replicated state, read before the test binds anything:
  // the caller's CALL producer and the callee's SERVICE consumer on the call
  // queue, the consumer with the port's own max concurrency rather than the
  // Promise task port's 1.
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  const auto* typedSnapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(snapshot->get());
  ASSERT_NE(typedSnapshot, nullptr);
  std::vector<state_machine::MultiQueueConnectionBinding> callQueueBindings;
  for (const state_machine::MultiQueueConnectionBinding& binding :
       typedSnapshot->connections_sorted_by_connection_id()) {
    if (binding.queue_key().queue_id() == callQueueId_) {
      callQueueBindings.push_back(binding);
    }
  }
  ASSERT_EQ(callQueueBindings.size(), 2u);
  const std::string serviceConsumer = calleeServiceConsumer();
  const std::string callProducer = callerCallProducer();
  bool sawConsumer = false;
  bool sawProducer = false;
  for (const state_machine::MultiQueueConnectionBinding& binding : callQueueBindings) {
    if (binding.node_id() == kCalleeNodeId) {
      sawConsumer = true;
      EXPECT_EQ(binding.connection_id(), serviceConsumer);
      EXPECT_EQ(binding.connection_type(), state_machine::MultiQueueConnectionType::CONSUMER);
      EXPECT_EQ(binding.max_concurrency(), kServiceMaxConcurrency);
    }
    if (binding.node_id() == kCallerNodeId) {
      sawProducer = true;
      EXPECT_EQ(binding.connection_id(), callProducer);
      EXPECT_EQ(binding.connection_type(), state_machine::MultiQueueConnectionType::PRODUCER);
    }
  }
  EXPECT_TRUE(sawConsumer);
  EXPECT_TRUE(sawProducer);
}

// A sidecar holding another node's token cannot bind: the substrate refuses
// it, and the sidecar does not start.
TEST_F(SidecarCallIntegrationTest, test_sidecarWithAWrongTokenDoesNotStart) {
  std::unique_ptr<SidecarRuntime> runtime;
  std::unique_ptr<OperatorSidecar::Stub> stub;
  const absl::Status started = startSidecar(
      sidecarConfig(
          kCalleeNodeId, "extra.sock", writeTokenFile("wrong.token", callerToken_),
          {absl::StrCat(kServicePort, ",SERVICE,", kRequestTypeUrl)}),
      &runtime, &stub);
  ASSERT_FALSE(started.ok());
  EXPECT_EQ(started.code(), absl::StatusCode::kPermissionDenied) << started;
}

// Sidecar design §9.1: a sidecar without its token file does not start, and
// says which path it could not read.
TEST_F(SidecarCallIntegrationTest, test_sidecarWithoutItsTokenFileDoesNotStart) {
  const std::string missingPath = uniqueTempPath("missing.token").string();
  std::filesystem::remove(missingPath);
  std::unique_ptr<SidecarRuntime> runtime;
  std::unique_ptr<OperatorSidecar::Stub> stub;
  const absl::Status started = startSidecar(
      sidecarConfig(
          kCalleeNodeId, "extra.sock", missingPath,
          {absl::StrCat(kServicePort, ",SERVICE,", kRequestTypeUrl)}),
      &runtime, &stub);
  ASSERT_FALSE(started.ok());
  EXPECT_EQ(started.code(), absl::StatusCode::kFailedPrecondition) << started;
  EXPECT_TRUE(absl::StrContains(started.message(), missingPath)) << started;
  EXPECT_TRUE(controller_.connects().empty());
}

// Connect is retried on UNAVAILABLE (an unregistered call link answers it)
// and not on any other failure.
TEST_F(SidecarCallIntegrationTest, test_connectRetriesUnavailableOnly) {
  controller_.failNextConnects(::grpc::StatusCode::UNAVAILABLE, 2);
  ASSERT_TRUE(startCallee().ok());
  EXPECT_EQ(controller_.connects().size(), 3u);
  EXPECT_TRUE(calleeRuntime_->stop().ok());
  calleeRuntime_.reset();

  controller_.failNextConnects(::grpc::StatusCode::PERMISSION_DENIED, 1);
  const absl::Status refused = startCallee();
  ASSERT_FALSE(refused.ok());
  EXPECT_EQ(refused.code(), absl::StatusCode::kPermissionDenied) << refused;
  EXPECT_EQ(controller_.connects().size(), 4u);

  // A bounded retry: an outage longer than maxAttempts is a startup failure.
  controller_.failNextConnects(::grpc::StatusCode::UNAVAILABLE, 100);
  const absl::Status exhausted = startCallee();
  ASSERT_FALSE(exhausted.ok());
  EXPECT_EQ(exhausted.code(), absl::StatusCode::kUnavailable) << exhausted;
  EXPECT_EQ(controller_.connects().size(), 4u + 5u);
}

// The --ports parser takes CALL and SERVICE and names them when it refuses a
// port type.
TEST_F(SidecarCallIntegrationTest, test_portParserNamesCallAndServiceWhenItRefusesAType) {
  std::unique_ptr<SidecarRuntime> runtime;
  std::unique_ptr<OperatorSidecar::Stub> stub;
  const absl::Status started = startSidecar(
      sidecarConfig(
          kCalleeNodeId, "extra.sock", writeTokenFile("callee.token", calleeToken_),
          {"serve,REQUEST_REPLY,type.googleapis.com/test.Request"}),
      &runtime, &stub);
  ASSERT_FALSE(started.ok());
  EXPECT_EQ(started.code(), absl::StatusCode::kInvalidArgument) << started;
  EXPECT_TRUE(absl::StrContains(started.message(), "CALL, or SERVICE")) << started;
}

// Substrate design §16: connection ids and tokens never appear in a sidecar
// log line or error, only their fingerprints. Covers binds, a call delivery,
// its service result and ack, a nack, and refusals.
TEST_F(SidecarCallIntegrationTest, test_logsCarryNoTokenOrFullConnectionId) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  {
    OperatorAckStream callee(calleeStub_.get());
    const MultiQueuePromiseResult created =
        createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
    const std::optional<DeliverRequest> first =
        callee.next(kServicePort, std::chrono::seconds(10));
    ASSERT_TRUE(first.has_value());
    ASSERT_TRUE(callee.write(statusAck(*first, google::rpc::Code::UNAVAILABLE)));
    const std::optional<DeliverRequest> second =
        callee.next(kServicePort, std::chrono::seconds(10));
    ASSERT_TRUE(second.has_value());
    ASSERT_TRUE(callee.write(
        serviceResponseAck(*second, packed(kResponseTypeUrl, "pong"))));
    ASSERT_TRUE(awaitCallerRoot(created.root_id()).ready());
    // A refused call and a refused await.
    EXPECT_NE(
        callPromise(
            callerStub_.get(),
            createCallRequest("missing", "caller-activation", 1,
                              packed(kRequestTypeUrl, "ping"), std::nullopt))
            .error()
            .code(),
        google::rpc::Code::OK);
    PromiseRequest badAwait;
    badAwait.set_awaiting_port("missing");
    badAwait.mutable_await_future()->set_root_id(created.root_id());
    badAwait.mutable_await_future()->set_awaiting_message_id(second->message_id());
    EXPECT_NE(callPromise(callerStub_.get(), badAwait).error().code(), google::rpc::Code::OK);
  }
  // A refused bind.
  {
    std::unique_ptr<SidecarRuntime> runtime;
    std::unique_ptr<OperatorSidecar::Stub> stub;
    EXPECT_FALSE(startSidecar(
                     sidecarConfig(
                         kCalleeNodeId, "extra.sock",
                         writeTokenFile("wrong.token", "not-the-token"),
                         {absl::StrCat(kServicePort, ",SERVICE,", kRequestTypeUrl)}),
                     &runtime, &stub)
                     .ok());
  }
  callerStub_.reset();
  calleeStub_.reset();
  EXPECT_TRUE(callerRuntime_->stop().ok());
  callerRuntime_.reset();
  EXPECT_TRUE(calleeRuntime_->stop().ok());
  calleeRuntime_.reset();

  const std::vector<std::string> secrets = {
      callerToken_,
      calleeToken_,
      "not-the-token",
      callerCallProducer(),
      calleeServiceConsumer(),
      taskConsumer(kCallerNodeId, callerTaskQueueId_, callerToken_),
      taskConsumer(kCalleeNodeId, calleeTaskQueueId_, calleeToken_),
  };
  const std::vector<std::string> lines = logSink_.lines();
  size_t sidecarLines = 0;
  for (const std::string& line : lines) {
    if (absl::StrContains(line, "/sidecar/")) {
      ++sidecarLines;
    }
    for (const std::string& secret : secrets) {
      ASSERT_FALSE(secret.empty());
      EXPECT_FALSE(absl::StrContains(line, secret)) << line;
    }
  }
  // The sweep looked at the sidecar's own lines, VLOG sites included.
  EXPECT_GT(sidecarLines, 50u);
}

// Sidecar design §13.1: a SERVICE port hands its operator up to its
// maxConcurrency calls at once, so both are pending at the callee (where the
// deadlock detector counts them) before either is answered.
TEST_F(SidecarCallIntegrationTest, test_serviceTakesUpToItsMaxConcurrencyCallsAtOnce) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult first =
      createCall(0, packed(kRequestTypeUrl, "one"), std::nullopt);
  const MultiQueuePromiseResult second =
      createCall(1, packed(kRequestTypeUrl, "two"), std::nullopt);

  std::vector<DeliverRequest> deliveries;
  for (int i = 0; i < kServiceMaxConcurrency; ++i) {
    std::optional<DeliverRequest> delivery =
        callee.next(kServicePort, std::chrono::seconds(10));
    ASSERT_TRUE(delivery.has_value()) << "delivery " << i;
    deliveries.push_back(*std::move(delivery));
  }
  EXPECT_NE(deliveries[0].message_id(), deliveries[1].message_id());
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(kJobId);
  queueKey.set_queue_id(callQueueId_);
  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          queueKey, substrate::OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.pending_count(), 2u);

  for (const DeliverRequest& delivery : deliveries) {
    ASSERT_TRUE(callee.write(serviceResponseAck(
        delivery,
        packed(kResponseTypeUrl, delivery.service_payload().request().value()))));
  }
  for (const MultiQueuePromiseResult* created : {&first, &second}) {
    EXPECT_TRUE(awaitCallerRoot(created->root_id()).ready());
  }
}

// Sidecar design §13.2: an answer the substrate refuses for good (a response
// over the inline outcome limit) fails the call APPLICATION with type
// ServiceResultRefused and the refusal's message, and the delivery is acked.
TEST_F(SidecarCallIntegrationTest, test_refusedServiceResultFailsTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> delivery =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(delivery.has_value());
  const std::string oversized(
      FLAGS_braft_opnet_state_machine_promise_max_inline_outcome_bytes + 1, 'x');
  ASSERT_TRUE(callee.write(
      serviceResponseAck(*delivery, packed(kResponseTypeUrl, oversized))));

  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready()) << answer.DebugString();
  EXPECT_EQ(
      answer.node_state(),
      state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR);
  EXPECT_EQ(answer.outcome().error_kind(), state_machine::APPLICATION);
  EXPECT_EQ(answer.outcome().error_type(), "ServiceResultRefused");
  EXPECT_TRUE(absl::StrContains(answer.outcome().error_message(), "max_inline_outcome_bytes"))
      << answer.outcome().error_message();
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
  EXPECT_FALSE(callee.next(kServicePort, std::chrono::milliseconds(500)).has_value());
}

// Sidecar design §13.2: a fulfil the substrate could not take (a transport
// failure) nacks the delivery; the redelivery is answered and completes the
// call.
TEST_F(SidecarCallIntegrationTest, test_retryableFulfilFailureRedeliversTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> first =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(first.has_value());
  faults_->failNext(
      substrate::OpNetSubstrateDataPlaneRequest::kFulfillPromise,
      absl::StatusCode::kUnavailable, 1);
  ASSERT_TRUE(callee.write(serviceResponseAck(*first, packed(kResponseTypeUrl, "lost"))));

  const std::optional<DeliverRequest> second =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(faults_->injected(), 1);
  EXPECT_EQ(second->message_id(), first->message_id());
  EXPECT_EQ(second->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*second, packed(kResponseTypeUrl, "kept"))));
  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready());
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.value(), "kept");
}

// Sidecar design §13.2: a fulfil refused over a quota (RESOURCE_EXHAUSTED) is
// retryable, as Promise state design §12 says: the delivery is nacked and the
// redelivery's answer completes the call.
TEST_F(SidecarCallIntegrationTest, test_resourceExhaustedFulfilRedeliversTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> first =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(first.has_value());
  faults_->failNext(
      substrate::OpNetSubstrateDataPlaneRequest::kFulfillPromise,
      absl::StatusCode::kResourceExhausted, 1);
  ASSERT_TRUE(callee.write(serviceResponseAck(*first, packed(kResponseTypeUrl, "over-quota"))));

  const std::optional<DeliverRequest> second =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(faults_->injected(), 1);
  EXPECT_EQ(second->message_id(), first->message_id());
  EXPECT_EQ(second->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*second, packed(kResponseTypeUrl, "kept"))));
  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready());
  ASSERT_EQ(
      answer.node_state(),
      state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.value(), "kept");
}

// Sidecar design §13.2: a preflight read that fails nacks the delivery, so the
// call is not lost: the operator gets its redelivery.
TEST_F(SidecarCallIntegrationTest, test_failedPreflightReadRedeliversTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  faults_->failNext(
      substrate::OpNetSubstrateDataPlaneRequest::kResolvePromiseNode,
      absl::StatusCode::kUnavailable, 1);
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> delivery =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(delivery.has_value());
  EXPECT_EQ(faults_->injected(), 1);
  EXPECT_EQ(delivery->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*delivery, packed(kResponseTypeUrl, "pong"))));
  EXPECT_TRUE(awaitCallerRoot(created.root_id()).ready());
}

// Sidecar design §13.2: a preflight that finds no callee root (reclaimed past
// its tombstone) hands the delivery to the operator as obsolete; the
// operator's ack acks it.
TEST_F(SidecarCallIntegrationTest, test_preflightThatFindsNoRootHandsTheCallOverAsObsolete) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  faults_->failNext(
      substrate::OpNetSubstrateDataPlaneRequest::kResolvePromiseNode,
      absl::StatusCode::kNotFound, 1);
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> obsolete =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(obsolete.has_value());
  EXPECT_TRUE(obsolete->obsolete());
  EXPECT_EQ(faults_->injected(), 1);
  ASSERT_TRUE(callee.write(statusAck(*obsolete, google::rpc::Code::OK)));
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(5)));
}

// Sidecar design §13.2: a request that is not a serialized Any can never be
// handed to the operator. It is nacked each time until the queue's attempt cap
// drops it, which fails the call DROPPED.
TEST_F(SidecarCallIntegrationTest, test_undecodableCallRequestIsNackedUntilDropped) {
  const int32_t previousCap = FLAGS_braft_opnet_state_machine_max_delivery_attempts;
  FLAGS_braft_opnet_state_machine_max_delivery_attempts = 3;
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  PromiseRequest createRequest = createCallRequest(
      kCallPort, "caller-activation", 0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  // Parses as an Any with no type_url.
  createRequest.mutable_create_call()->set_request("");
  const PromiseResponse created = callPromise(callerStub_.get(), createRequest);
  ASSERT_EQ(created.error().code(), google::rpc::Code::OK) << created.error().message();

  const MultiQueuePromiseResult answer = awaitCallerRoot(created.result().root_id());
  FLAGS_braft_opnet_state_machine_max_delivery_attempts = previousCap;
  ASSERT_TRUE(answer.ready()) << answer.DebugString();
  EXPECT_EQ(answer.outcome().error_kind(), state_machine::DROPPED);
  EXPECT_FALSE(callee.next(kServicePort, std::chrono::milliseconds(200)).has_value());
}

// Sidecar design §13.2: an answer for a delivery this sidecar does not hold is
// NOT_FOUND; the delivery's redelivery carries the next answer.
TEST_F(SidecarCallIntegrationTest, test_serviceResultForADeliveryNotInFlightIsNotFound) {
  ASSERT_TRUE(startCallee().ok());
  AckRequest ack;
  ack.set_port(kServicePort);
  ack.set_message_id("70000000-0000-4000-8000-0000000000aa");
  *ack.mutable_service_result()->mutable_response() = packed(kResponseTypeUrl, "late");
  const absl::Status forwarded = calleeRuntime_->forwardAckToSubstrate(ack);
  EXPECT_EQ(forwarded.code(), absl::StatusCode::kNotFound) << forwarded;
}

// Sidecar design §13.2: when the operator's stream breaks while its handler
// runs, the delivery comes back on the next stream at the next epoch.
TEST_F(SidecarCallIntegrationTest, test_streamResetRedeliversTheCallAtTheNextEpoch) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  std::string messageId;
  {
    OperatorAckStream broken(calleeStub_.get());
    const std::optional<DeliverRequest> first =
        broken.next(kServicePort, std::chrono::seconds(10));
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->delivery_attempt(), 1u);
    messageId = first->message_id();
  }
  OperatorAckStream callee(calleeStub_.get());
  const std::optional<DeliverRequest> second =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(second->message_id(), messageId);
  EXPECT_EQ(second->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*second, packed(kResponseTypeUrl, "pong"))));
  EXPECT_TRUE(awaitCallerRoot(created.root_id()).ready());
}

// Sidecar design §8.4: when the operator's stream closes (it crashed or
// restarted) the sidecar nacks what it handed out and then holds nothing for
// the consumer until an operator connects again: the delivery is free at
// once for another consumer, not held by the sidecar until its lease runs
// out (60 s here; the test never runs the lease expiry). The next operator
// connection then gets it.
TEST_F(SidecarCallIntegrationTest, test_closedOperatorStreamReleasesItsDeliveryUntilAnOperatorReturns) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  std::string messageId;
  {
    // The operator takes the call and goes away mid-handling.
    OperatorAckStream crashed(calleeStub_.get());
    const std::optional<DeliverRequest> first =
        crashed.next(kServicePort, std::chrono::seconds(30));
    ASSERT_TRUE(first.has_value());
    EXPECT_EQ(first->delivery_attempt(), 1u);
    messageId = first->message_id();
  }
  // Another consumer of the callee node gets the call: the sidecar released
  // it and did not take it back while no operator is connected.
  const absl::StatusOr<std::string> otherConsumer = nodeClient_->addConsumer(
      kCalleeNodeId, kJobId, callQueueId_, "serve-elsewhere", 1, calleeToken_);
  ASSERT_TRUE(otherConsumer.ok()) << otherConsumer.status();
  std::optional<state_machine::QueueMessage> taken;
  ASSERT_TRUE(waitUntil(std::chrono::seconds(30), [&]() {
    const absl::StatusOr<state_machine::QueueMessage> message =
        nodeClient_->dequeue(*otherConsumer);
    if (message.ok()) {
      taken = *message;
      return true;
    }
    return false;
  })) << "the sidecar still holds the delivery of its closed operator stream";
  EXPECT_EQ(taken->message_id(), messageId);
  EXPECT_GE(taken->attempt_count(), 2u);
  // That consumer hands it back, and the next operator connection gets it.
  ASSERT_TRUE(nodeClient_->nack(*otherConsumer, taken->message_id()).ok());
  OperatorAckStream restarted(calleeStub_.get());
  const std::optional<DeliverRequest> again =
      restarted.next(kServicePort, std::chrono::seconds(30));
  ASSERT_TRUE(again.has_value());
  EXPECT_EQ(again->message_id(), messageId);
  EXPECT_GT(again->delivery_attempt(), taken->attempt_count());
  ASSERT_TRUE(restarted.write(serviceResponseAck(*again, packed(kResponseTypeUrl, "pong"))));
  EXPECT_TRUE(awaitCallerRoot(created.root_id()).ready());
}

// Sidecar design §13.2: a ServiceResult with neither arm set, or a response
// Any without a type_url, is no answer: the delivery is redelivered.
TEST_F(SidecarCallIntegrationTest, test_emptyServiceResultRedeliversTheCall) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);

  const std::optional<DeliverRequest> first =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(first.has_value());
  AckRequest empty;
  empty.set_port(first->port());
  empty.set_message_id(first->message_id());
  empty.mutable_service_result();
  ASSERT_TRUE(callee.write(empty));

  const std::optional<DeliverRequest> second =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(second.has_value());
  EXPECT_EQ(second->delivery_attempt(), 2u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*second, packed("", "no type"))));

  const std::optional<DeliverRequest> third =
      callee.next(kServicePort, std::chrono::seconds(10));
  ASSERT_TRUE(third.has_value());
  EXPECT_EQ(third->delivery_attempt(), 3u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*third, packed(kResponseTypeUrl, "pong"))));
  const MultiQueuePromiseResult answer = awaitCallerRoot(created.root_id());
  ASSERT_TRUE(answer.ready());
  google::protobuf::Any response;
  ASSERT_TRUE(response.ParseFromString(answer.outcome().inline_bytes()));
  EXPECT_EQ(response.value(), "pong");
}

// A call queue with a short ack window, so a delivery's lease runs out while
// the sidecar still holds it.
class SidecarCallShortAckWindowTest : public SidecarCallIntegrationTest {
 protected:
  int64_t _callLinkAckWindowMillis() const override { return 1500; }
};

// Sidecar design §13.2 preflight: a copy whose epoch is stale (its lease ran
// out and the call was handed out again) is acked without reaching the
// operator; the operator gets the call only at a current epoch.
TEST_F(SidecarCallShortAckWindowTest, test_staleEpochCopyIsAckedWithoutReachingTheOperator) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  // No operator yet: the callee sidecar dequeues the call (epoch 1) and holds
  // it until one connects.
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  // Another consumer of the callee node takes the call once that lease runs
  // out (epoch 2).
  const absl::StatusOr<std::string> otherConsumer = nodeClient_->addConsumer(
      kCalleeNodeId, kJobId, callQueueId_, "serve-elsewhere", 1, calleeToken_);
  ASSERT_TRUE(otherConsumer.ok()) << otherConsumer.status();
  // The leader's periodic garbage collection requeues an expired lease; the
  // test runs it in place of the replica's loop.
  std::optional<state_machine::QueueMessage> taken;
  ASSERT_TRUE(waitUntil(std::chrono::seconds(10), [&]() {
    EXPECT_TRUE(adapter_->garbageCollect().ok());
    const absl::StatusOr<state_machine::QueueMessage> message =
        nodeClient_->dequeue(*otherConsumer);
    if (message.ok()) {
      taken = *message;
      return true;
    }
    return false;
  }));
  EXPECT_EQ(taken->attempt_count(), 2u);

  // The operator connects: the epoch-1 copy reaches it as obsolete and its
  // ack acks it; the call reaches it only after the other consumer's lease
  // also runs out (epoch 3).
  OperatorAckStream callee(calleeStub_.get());
  std::optional<DeliverRequest> delivery;
  int obsoleteCount = 0;
  ASSERT_TRUE(waitUntil(std::chrono::seconds(10), [&]() {
    EXPECT_TRUE(adapter_->garbageCollect().ok());
    delivery = callee.next(kServicePort, std::chrono::milliseconds(200));
    if (delivery.has_value() && delivery->obsolete()) {
      ++obsoleteCount;
      EXPECT_TRUE(callee.write(statusAck(*delivery, google::rpc::Code::OK)));
      delivery.reset();
    }
    return delivery.has_value();
  }));
  EXPECT_EQ(obsoleteCount, 1);
  EXPECT_EQ(delivery->delivery_attempt(), 3u);
  ASSERT_TRUE(callee.write(serviceResponseAck(*delivery, packed(kResponseTypeUrl, "pong"))));
  EXPECT_TRUE(awaitCallerRoot(created.root_id()).ready());
}

// Sidecar design §13.1, §13.2: a live copy of a call and an obsolete copy of
// the same call are both in flight on one consumer. The operator's ack of the
// obsolete copy settles only that copy; the live copy's own ack decides the
// call delivery (here a nack, so the call is delivered again).
TEST_F(SidecarCallShortAckWindowTest, test_obsoleteCopyAckLeavesTheLiveCopyInFlight) {
  ASSERT_TRUE(startCaller().ok());
  ASSERT_TRUE(startCallee().ok());
  OperatorAckStream callee(calleeStub_.get());
  const MultiQueuePromiseResult created =
      createCall(0, packed(kRequestTypeUrl, "ping"), std::nullopt);
  const std::optional<DeliverRequest> live =
      callee.next(kServicePort, std::chrono::seconds(30));
  ASSERT_TRUE(live.has_value());
  EXPECT_FALSE(live->obsolete());
  EXPECT_EQ(live->delivery_attempt(), 1u);

  // The caller gives up while the operator still runs the live copy.
  PromiseRequest cancel;
  cancel.mutable_cancel()->set_root_id(created.root_id());
  cancel.mutable_cancel()->set_reason("caller gave up");
  const PromiseResponse cancelled = callPromise(callerStub_.get(), cancel);
  ASSERT_EQ(cancelled.error().code(), google::rpc::Code::OK)
      << cancelled.error().message();

  // The live copy's lease runs out and the same consumer takes the call again
  // (epoch 2): the callee root is cancelled, so that copy reaches the operator
  // as obsolete while the live copy is still in flight.
  std::optional<DeliverRequest> obsolete;
  ASSERT_TRUE(waitUntil(std::chrono::seconds(30), [&]() {
    EXPECT_TRUE(adapter_->garbageCollect().ok());
    obsolete = callee.next(kServicePort, std::chrono::milliseconds(200));
    return obsolete.has_value();
  }));
  EXPECT_TRUE(obsolete->obsolete());
  EXPECT_EQ(obsolete->message_id(), live->message_id());
  EXPECT_EQ(obsolete->delivery_attempt(), 2u);

  // The obsolete copy's ack does not ack the call delivery; the live copy's
  // nack then nacks it, and the call comes back (epoch 3, obsolete).
  ASSERT_TRUE(callee.write(statusAck(*obsolete, google::rpc::Code::OK)));
  ASSERT_TRUE(callee.write(statusAck(*live, google::rpc::Code::UNAVAILABLE)));
  std::optional<DeliverRequest> redelivered;
  ASSERT_TRUE(waitUntil(std::chrono::seconds(30), [&]() {
    EXPECT_TRUE(adapter_->garbageCollect().ok());
    redelivered = callee.next(kServicePort, std::chrono::milliseconds(200));
    return redelivered.has_value();
  }));
  EXPECT_TRUE(redelivered->obsolete());
  EXPECT_EQ(redelivered->delivery_attempt(), 3u);
  ASSERT_TRUE(callee.write(statusAck(*redelivered, google::rpc::Code::OK)));
  EXPECT_TRUE(waitForEmptyCallQueue(std::chrono::seconds(30)));
  EXPECT_TRUE(awaitCallerRoot(created.root_id()).cancelled());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
