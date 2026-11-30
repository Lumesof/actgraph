// Sidecar design §13.5 against a real in-process substrate (state machine,
// adapter, manager and node gRPC services) with the node bind token check on:
// the sidecar attaches the node to every KV store Connect returns, and the
// operator's OperatorSidecar.Kv calls reach those stores by name. The OpNet
// controller is the Python OpNet server in production; here it is a fake that
// follows opnet_controller.proto.

#include <grpcpp/grpcpp.h>
#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/log/globals.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include <google/rpc/code.pb.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/operator/operator.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/opnet_controller.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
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
using substrate::FakeReplicatedExecutor;
using substrate::OpNetSubstrateManagerClient;
using substrate::OpNetSubstrateManagerGrpcService;
using substrate::OpNetSubstrateNodeClient;
using substrate::OpNetSubstrateNodeGrpcService;
using substrate::OpNetSubstrateStateMachineAdapter;

constexpr char kJobId[] = "71000000-0000-4000-8000-000000000001";
constexpr char kNodeId[] = "71000000-0000-4000-8000-000000000002";
constexpr char kNamespaceId[] = "71000000-0000-4000-8000-000000000003";
constexpr char kOutQueueId[] = "71000000-0000-4000-8000-000000000004";
constexpr char kOutPort[] = "out";
constexpr char kTaskPort[] = "__promise_task__";
constexpr char kTypeUrl[] = "type.googleapis.com/test.Message";
constexpr char kThreads[] = "threads";
constexpr char kCheckpoints[] = "checkpoints";
constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr uint64_t kMaxValueBytes = 64;

std::filesystem::path uniqueTempPath(const std::string& name) {
  return std::filesystem::temp_directory_path() /
      absl::StrCat("sidecar_kv_", name, "_", ::getpid());
}

// Keeps every log line.
//
// Thread safety: thread-safe; Send() is called from any logging thread.
class CapturingLogSink final : public absl::LogSink {
 public:
  void Send(const absl::LogEntry& entry) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.push_back(std::string(entry.text_message()));
  }

  std::vector<std::string> lines() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return lines_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> lines_;
};

// Answers Connect the way the OpNet server does (sidecar design §13.5): the
// requested port gets its link, the node gets its Promise task port, and the
// response carries the KV stores the node's operator declares.
//
// Thread safety: thread-safe; gRPC calls the handlers on its own threads.
class KvOpNetController final : public OpNetController::Service {
 public:
  KvOpNetController(std::string taskQueueId, std::vector<std::string> kvStores)
      : taskQueueId_(std::move(taskQueueId)), kvStores_(std::move(kvStores)) {}

  ::grpc::Status Connect(
      ::grpc::ServerContext* context,
      const OpNetConnectionRequest* request,
      OpNetConnectionResponse* response) override {
    static_cast<void>(context);
    for (const OpNetPort& port : request->ports()) {
      if (port.port_name() != kOutPort) {
        return ::grpc::Status(::grpc::StatusCode::FAILED_PRECONDITION, "port has no link");
      }
      auto* connection = response->add_connections();
      connection->set_port_name(port.port_name());
      connection->set_link_ref(kOutQueueId);
      connection->set_port_type(port.port_type());
    }
    auto* task = response->add_connections();
    task->set_port_name(kTaskPort);
    task->set_link_ref(taskQueueId_);
    task->set_port_type(OpNetPort::INGRESS);
    for (const std::string& kvStore : kvStores_) {
      response->add_kv_stores(kvStore);
    }
    return ::grpc::Status::OK;
  }

  ::grpc::Status SendHeartbeat(
      ::grpc::ServerContext* context,
      const OpNetSendHeatbeatRequest* request,
      OpNetSendHeartbeatResponse* response) override {
    static_cast<void>(context);
    static_cast<void>(request);
    response->mutable_resp()->mutable_result()->set_ok(true);
    return ::grpc::Status::OK;
  }

 private:
  std::string taskQueueId_;
  std::vector<std::string> kvStores_;
};

KvRequest getRequest(const std::string& kvName, const std::string& key) {
  KvRequest request;
  request.set_kv_name(kvName);
  request.mutable_get()->set_key(key);
  return request;
}

KvRequest createRequest(const std::string& kvName, const std::string& key, const std::string& value) {
  KvRequest request;
  request.set_kv_name(kvName);
  request.mutable_create_if_absent()->set_key(key);
  request.mutable_create_if_absent()->set_value(value);
  return request;
}

KvRequest compareAndSetRequest(
    const std::string& kvName,
    const std::string& key,
    const uint64_t expectedVersion,
    const std::string& value) {
  KvRequest request;
  request.set_kv_name(kvName);
  request.mutable_compare_and_set()->set_key(key);
  request.mutable_compare_and_set()->set_expected_version(expectedVersion);
  request.mutable_compare_and_set()->set_value(value);
  return request;
}

KvRequest deleteRequest(const std::string& kvName, const std::string& key, const uint64_t expectedVersion) {
  KvRequest request;
  request.set_kv_name(kvName);
  request.mutable_delete_()->set_key(key);
  request.mutable_delete_()->set_expected_version(expectedVersion);
  return request;
}

KvRequest listRequest(
    const std::string& kvName,
    const std::string& prefix,
    const uint32_t limit,
    const std::string& pageToken) {
  KvRequest request;
  request.set_kv_name(kvName);
  request.mutable_list()->set_prefix(prefix);
  request.mutable_list()->set_limit(limit);
  request.mutable_list()->set_page_token(pageToken);
  return request;
}

class SidecarKvIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousLongPollMillis_ = FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 200;
    // AttachKv, like every bind, is refused without the node's own token.
    previousMaxValueBytes_ = FLAGS_braft_opnet_state_machine_kv_max_value_bytes;
    FLAGS_braft_opnet_state_machine_kv_max_value_bytes = kMaxValueBytes;
    // The sidecar's VLOG sites are part of the handle sweep.
    previousVLogLevel_ = absl::SetGlobalVLogLevel(1);
    absl::AddLogSink(&logSink_);

    substrateSocketPath_ = uniqueTempPath("substrate.sock");
    controllerSocketPath_ = uniqueTempPath("controller.sock");
    std::filesystem::remove(substrateSocketPath_);
    std::filesystem::remove(controllerSocketPath_);

    executor_ = std::make_unique<FakeReplicatedExecutor>();
    adapter_ = std::make_unique<OpNetSubstrateStateMachineAdapter>(executor_.get());
    executor_->bindCommitApplyPath(adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
    executor_->setLeader(true);
    ASSERT_TRUE(adapter_->start().ok());
    managerService_ = std::make_unique<OpNetSubstrateManagerGrpcService>(adapter_.get());
    nodeService_ = std::make_unique<OpNetSubstrateNodeGrpcService>(adapter_.get());
    ::grpc::ServerBuilder substrateBuilder;
    substrateBuilder.AddListeningPort(substrateTarget(), ::grpc::InsecureServerCredentials());
    substrateBuilder.RegisterService(managerService_.get());
    substrateBuilder.RegisterService(nodeService_.get());
    substrateServer_ = substrateBuilder.BuildAndStart();
    ASSERT_NE(substrateServer_, nullptr);
    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(substrateTarget());
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(substrateTarget());

    // One operator node in its own Promise namespace, with an egress queue.
    ASSERT_TRUE(managerClient_->createJobId(kJobId).ok());
    ASSERT_TRUE(managerClient_->createNodeId(kNodeId, kJobId).ok());
    const absl::StatusOr<std::string> taskQueue = managerClient_->createPromiseNamespace(
        kJobId, kNamespaceId, {kNodeId}, kPendingAckMaxDurationMillis);
    ASSERT_TRUE(taskQueue.ok()) << taskQueue.status();
    taskQueueId_ = *taskQueue;
    state_machine::MultiQueueQueueKey outQueueKey;
    outQueueKey.set_job_id(kJobId);
    outQueueKey.set_queue_id(kOutQueueId);
    ASSERT_TRUE(managerClient_->createQueue(outQueueKey, kPendingAckMaxDurationMillis).ok());
    const absl::StatusOr<std::string> token = managerClient_->getNodeBindToken(kJobId, kNodeId);
    ASSERT_TRUE(token.ok()) << token.status();
    token_ = *token;
  }

  void TearDown() override {
    stub_.reset();
    if (runtime_ != nullptr) {
      EXPECT_TRUE(runtime_->stop().ok());
      runtime_.reset();
    }
    if (controllerServer_ != nullptr) {
      controllerServer_->Shutdown();
      controllerServer_.reset();
    }
    controller_.reset();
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
    FLAGS_braft_opnet_state_machine_kv_max_value_bytes = previousMaxValueBytes_;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = previousLongPollMillis_;
    for (const std::string& name : {"node.token", "node.sock"}) {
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

  // Serves Connect answering `kvStores`, then starts the node's sidecar the
  // way the executor launches one: its port as --braft_opnet_sidecar_opnet_ports,
  // its token in a file.
  absl::Status startSidecar(std::vector<std::string> kvStores) {
    controller_ = std::make_unique<KvOpNetController>(taskQueueId_, std::move(kvStores));
    ::grpc::ServerBuilder controllerBuilder;
    controllerBuilder.AddListeningPort(controllerTarget(), ::grpc::InsecureServerCredentials());
    controllerBuilder.RegisterService(controller_.get());
    controllerServer_ = controllerBuilder.BuildAndStart();
    if (controllerServer_ == nullptr) {
      return absl::InternalError("controller server did not start");
    }

    const std::filesystem::path tokenPath = uniqueTempPath("node.token");
    std::ofstream(tokenPath, std::ios::trunc) << token_ << "\n";
    SidecarConfig config;
    config.bindTarget = absl::StrCat("unix://", uniqueTempPath("node.sock").string());
    config.nodeId = kNodeId;
    config.jobId = kJobId;
    config.nodeControlTarget = substrateTarget();
    config.dataPlaneTarget = substrateTarget();
    config.opnetControllerTarget = controllerTarget();
    config.opnetPortSpecs = {absl::StrCat(kOutPort, ",EGRESS,", kTypeUrl)};
    config.nodeBindTokenPath = tokenPath.string();
    config.heartbeatIntervalSeconds = 0.2;
    SidecarRuntimeOptions options;
    options.dequeueBackoffMillis = 10;
    runtime_ = std::make_unique<SidecarRuntime>(std::move(config), std::move(options));
    const absl::Status started = runtime_->start();
    if (!started.ok()) {
      static_cast<void>(runtime_->stop());
      runtime_.reset();
      return started;
    }
    stub_ = OperatorSidecar::NewStub(
        ::grpc::CreateChannel(runtime_->bindTarget(), ::grpc::InsecureChannelCredentials()));
    return absl::OkStatus();
  }

  KvResponse callKv(const KvRequest& request) {
    ::grpc::ClientContext context;
    context.set_deadline(std::chrono::system_clock::now() + std::chrono::seconds(10));
    KvResponse response;
    const ::grpc::Status status = stub_->Kv(&context, request, &response);
    EXPECT_TRUE(status.ok()) << status.error_message();
    return response;
  }

  // The handle the substrate derives for the node and store: a repeat attach
  // with the node's token answers the handle the sidecar holds.
  std::string kvHandle(const std::string& kvName) {
    const absl::StatusOr<std::string> handle = nodeClient_->attachKv(kNodeId, kJobId, kvName, token_);
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  CapturingLogSink logSink_;
  int previousVLogLevel_ = 0;
  int64_t previousLongPollMillis_ = 0;
  uint64_t previousMaxValueBytes_ = 0;
  std::filesystem::path substrateSocketPath_;
  std::filesystem::path controllerSocketPath_;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> substrateServer_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
  std::unique_ptr<KvOpNetController> controller_;
  std::unique_ptr<::grpc::Server> controllerServer_;
  std::unique_ptr<SidecarRuntime> runtime_;
  std::unique_ptr<OperatorSidecar::Stub> stub_;
  std::string taskQueueId_;
  std::string token_;
};

TEST_F(SidecarKvIntegrationTest, test_eachOperationReachesTheDeclaredStoreByName) {
  ASSERT_TRUE(startSidecar({kThreads, kCheckpoints}).ok());

  const KvResponse absent = callKv(getRequest(kThreads, "t1/"));
  ASSERT_EQ(absent.error().code(), google::rpc::Code::OK) << absent.error().message();
  EXPECT_EQ(absent.outcome(), KV_OUTCOME_OK);
  EXPECT_FALSE(absent.kv().found());

  const KvResponse created = callKv(createRequest(kThreads, "t1/", "IDLE"));
  ASSERT_EQ(created.error().code(), google::rpc::Code::OK) << created.error().message();
  ASSERT_EQ(created.outcome(), KV_OUTCOME_OK);
  const uint64_t createdVersion = created.kv().version();
  EXPECT_GT(createdVersion, 0U);

  const KvResponse exists = callKv(createRequest(kThreads, "t1/", "OTHER"));
  EXPECT_EQ(exists.error().code(), google::rpc::Code::OK);
  EXPECT_EQ(exists.outcome(), KV_OUTCOME_KEY_EXISTS);
  EXPECT_EQ(exists.kv().current_version(), createdVersion);

  const KvResponse mismatch = callKv(compareAndSetRequest(kThreads, "t1/", createdVersion + 1, "RUNNING"));
  EXPECT_EQ(mismatch.error().code(), google::rpc::Code::OK);
  EXPECT_EQ(mismatch.outcome(), KV_OUTCOME_VERSION_MISMATCH);
  EXPECT_EQ(mismatch.kv().current_version(), createdVersion);

  const KvResponse updated = callKv(compareAndSetRequest(kThreads, "t1/", createdVersion, "RUNNING"));
  ASSERT_EQ(updated.outcome(), KV_OUTCOME_OK) << updated.error().message();
  const uint64_t updatedVersion = updated.kv().version();
  EXPECT_GT(updatedVersion, createdVersion);

  const KvResponse read = callKv(getRequest(kThreads, "t1/"));
  EXPECT_TRUE(read.kv().found());
  EXPECT_EQ(read.kv().value(), "RUNNING");
  EXPECT_EQ(read.kv().version(), updatedVersion);

  const KvResponse absentDelete = callKv(deleteRequest(kThreads, "t9/", 1));
  EXPECT_EQ(absentDelete.error().code(), google::rpc::Code::OK);
  EXPECT_EQ(absentDelete.outcome(), KV_OUTCOME_KEY_ABSENT);
  const KvResponse absentSet = callKv(compareAndSetRequest(kThreads, "t9/", 1, "x"));
  EXPECT_EQ(absentSet.outcome(), KV_OUTCOME_KEY_ABSENT);

  // The store the sidecar wrote is the substrate's KV of the node's namespace
  // and name: read it with the handle the substrate derives.
  substrate::OpNetSubstrateKvGetRequest direct;
  direct.set_kv_handle(kvHandle(kThreads));
  direct.set_key("t1/");
  const absl::StatusOr<substrate::OpNetSubstrateKvResponse> directRead = nodeClient_->kvGet(direct);
  ASSERT_TRUE(directRead.ok()) << directRead.status();
  EXPECT_EQ(directRead->kv().value(), "RUNNING");
  EXPECT_EQ(directRead->kv().version(), updatedVersion);

  // The other declared store is a different store.
  EXPECT_FALSE(callKv(getRequest(kCheckpoints, "t1/")).kv().found());
  ASSERT_EQ(callKv(createRequest(kCheckpoints, "t1/", "cp")).outcome(), KV_OUTCOME_OK);

  const KvResponse deleted = callKv(deleteRequest(kThreads, "t1/", updatedVersion));
  EXPECT_EQ(deleted.outcome(), KV_OUTCOME_OK) << deleted.error().message();
  EXPECT_FALSE(callKv(getRequest(kThreads, "t1/")).kv().found());
  EXPECT_TRUE(callKv(getRequest(kCheckpoints, "t1/")).kv().found());
}

TEST_F(SidecarKvIntegrationTest, test_listPagesInKeyOrder) {
  ASSERT_TRUE(startSidecar({kThreads}).ok());
  for (const char* key : {"t1/w/c1/b", "t1/w/c1/a", "t2/w", "t1/w/c1/c"}) {
    ASSERT_EQ(callKv(createRequest(kThreads, key, key)).outcome(), KV_OUTCOME_OK);
  }

  const KvResponse first = callKv(listRequest(kThreads, "t1/w/c1/", 2, ""));
  ASSERT_EQ(first.error().code(), google::rpc::Code::OK) << first.error().message();
  ASSERT_EQ(first.kv().entries_size(), 2);
  EXPECT_EQ(first.kv().entries(0).key(), "t1/w/c1/a");
  EXPECT_EQ(first.kv().entries(0).value(), "t1/w/c1/a");
  EXPECT_EQ(first.kv().entries(1).key(), "t1/w/c1/b");
  ASSERT_FALSE(first.kv().next_page_token().empty());

  const KvResponse second = callKv(listRequest(kThreads, "t1/w/c1/", 2, first.kv().next_page_token()));
  ASSERT_EQ(second.kv().entries_size(), 1);
  EXPECT_EQ(second.kv().entries(0).key(), "t1/w/c1/c");
  EXPECT_TRUE(second.kv().next_page_token().empty());
}

TEST_F(SidecarKvIntegrationTest, test_failuresThatAreNotTheKvsAnswerAreErrors) {
  ASSERT_TRUE(startSidecar({kThreads}).ok());

  const KvResponse undeclared = callKv(getRequest("sessions", "k"));
  EXPECT_EQ(undeclared.error().code(), google::rpc::Code::NOT_FOUND);
  EXPECT_TRUE(absl::StrContains(undeclared.error().message(), "sessions"));
  EXPECT_EQ(undeclared.outcome(), KV_OUTCOME_UNSPECIFIED);

  const KvResponse tooBig = callKv(createRequest(kThreads, "k", std::string(kMaxValueBytes + 1, 'x')));
  EXPECT_EQ(tooBig.error().code(), google::rpc::Code::INVALID_ARGUMENT) << tooBig.error().message();
  EXPECT_EQ(tooBig.outcome(), KV_OUTCOME_UNSPECIFIED);
  EXPECT_FALSE(callKv(getRequest(kThreads, "k")).kv().found());

  KvRequest noOperation;
  noOperation.set_kv_name(kThreads);
  EXPECT_EQ(callKv(noOperation).error().code(), google::rpc::Code::INVALID_ARGUMENT);
}

TEST_F(SidecarKvIntegrationTest, test_handlesAppearInNoLogOnlyTheirFingerprints) {
  ASSERT_TRUE(startSidecar({kThreads, kCheckpoints}).ok());
  ASSERT_EQ(callKv(createRequest(kThreads, "k", "v")).outcome(), KV_OUTCOME_OK);
  ASSERT_EQ(callKv(getRequest(kCheckpoints, "k")).error().code(), google::rpc::Code::OK);

  const std::vector<std::string> lines = logSink_.lines();
  for (const char* kvName : {kThreads, kCheckpoints}) {
    const std::string handle = kvHandle(kvName);
    ASSERT_FALSE(handle.empty());
    bool attachLogged = false;
    for (const std::string& line : lines) {
      EXPECT_FALSE(absl::StrContains(line, handle)) << "a KV handle was logged: " << line;
      EXPECT_FALSE(absl::StrContains(line, token_)) << "the bind token was logged: " << line;
      if (absl::StrContains(line, "sidecar attached KV store") &&
          absl::StrContains(line, absl::StrCat("kv_name=", kvName)) &&
          absl::StrContains(line, common::secretFingerprint(handle))) {
        attachLogged = true;
      }
    }
    EXPECT_TRUE(attachLogged) << kvName;
  }
}

TEST_F(SidecarKvIntegrationTest, test_aStoreThatCannotBeAttachedFailsStartup) {
  // The substrate refuses a name outside [A-Za-z0-9_.-].
  const absl::Status started = startSidecar({kThreads, "not a name"});

  EXPECT_FALSE(started.ok());
  EXPECT_EQ(started.code(), absl::StatusCode::kInvalidArgument) << started;
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
