#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <set>
#include <string>
#include <thread>
#include <unordered_map>
#include <unistd.h>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl_lite.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/determinism_digest.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

// Scripted node services check no token; a well-formed one stands in.
constexpr absl::string_view kScriptedServiceBindToken =
    "opnb1_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";


constexpr int64_t kNowUnixMicros = 1000000;
constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-000000000001";
constexpr absl::string_view kProducerNodeId =
    "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kConsumerNodeId1 =
    "30000000-0000-4000-8000-000000000002";
constexpr absl::string_view kConsumerNodeId2 =
    "30000000-0000-4000-8000-000000000003";
constexpr absl::string_view kScattererId = "35000000-0000-4000-8000-000000000001";
constexpr absl::string_view kGathererId = "36000000-0000-4000-8000-000000000001";
constexpr absl::string_view kMessageId1 = "40000000-0000-4000-8000-000000000001";
constexpr absl::string_view kMessageId2 = "40000000-0000-4000-8000-000000000002";
constexpr absl::string_view kScatterMasterMessageId =
    "40000000-0000-4000-8000-000000000010";
constexpr absl::string_view kScatterLeftMessageId =
    "40000000-0000-4000-8000-000000000011";
constexpr absl::string_view kScatterRightMessageId =
    "40000000-0000-4000-8000-000000000012";

class ScopedBoolFlag final {
 public:
  explicit ScopedBoolFlag(bool* flag, const bool value)
      : flag_(flag), originalValue_(*flag) {
    *flag_ = value;
  }

  ~ScopedBoolFlag() {
    *flag_ = originalValue_;
  }

 private:
  bool* flag_ = nullptr;
  bool originalValue_ = false;
};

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

std::filesystem::path uniqueSocketPath(const absl::string_view prefix) {
  return
      std::filesystem::temp_directory_path() /
      (std::string(prefix) + "_" + std::to_string(::getpid()) + ".sock");
}

class FlakyManagerService final : public OpNetSubstrateManagerService::Service {
 public:
  explicit FlakyManagerService(int unavailableCount)
      : unavailableCount_(unavailableCount) {}

  ::grpc::Status CreateJobId(
      ::grpc::ServerContext*,
      const OpNetSubstrateCreateJobIdRequest*,
      OpNetSubstrateCreateJobIdResponse* response) override {
    if (unavailableCount_ > 0) {
      --unavailableCount_;
      response->mutable_result()->set_code(
          OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE);
      response->mutable_result()->set_message("transient unavailable");
      return ::grpc::Status::OK;
    }
    response->mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
    response->mutable_result()->set_message("ok");
    return ::grpc::Status::OK;
  }

 private:
  int unavailableCount_;
};

class SelfRedirectManagerService final
    : public OpNetSubstrateManagerService::Service {
 public:
  explicit SelfRedirectManagerService(std::string redirectTarget)
      : redirectTarget_(std::move(redirectTarget)) {}

  ::grpc::Status CreateJobId(
      ::grpc::ServerContext*,
      const OpNetSubstrateCreateJobIdRequest*,
      OpNetSubstrateCreateJobIdResponse* response) override {
    response->mutable_redirect()->set_target(redirectTarget_);
    return ::grpc::Status::OK;
  }

 private:
  std::string redirectTarget_;
};

class FlakyNodeService final : public OpNetSubstrateNodeService::Service {
 public:
  explicit FlakyNodeService(int unavailableCount)
      : unavailableCount_(unavailableCount) {}

  ::grpc::Status AddProducer(
      ::grpc::ServerContext*,
      const OpNetSubstrateAddProducerRequest*,
      OpNetSubstrateAddProducerResponse* response) override {
    if (unavailableCount_ > 0) {
      --unavailableCount_;
      response->mutable_result()->set_code(
          OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE);
      response->mutable_result()->set_message("transient unavailable");
      return ::grpc::Status::OK;
    }
    response->mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
    response->mutable_result()->set_message("ok");
    response->set_producer_handle("producer-handle");
    return ::grpc::Status::OK;
  }

 private:
  int unavailableCount_;
};

class SelfRedirectNodeService final : public OpNetSubstrateNodeService::Service {
 public:
  explicit SelfRedirectNodeService(std::string redirectTarget)
      : redirectTarget_(std::move(redirectTarget)) {}

  ::grpc::Status AddProducer(
      ::grpc::ServerContext*,
      const OpNetSubstrateAddProducerRequest*,
      OpNetSubstrateAddProducerResponse* response) override {
    response->mutable_redirect()->set_target(redirectTarget_);
    return ::grpc::Status::OK;
  }

 private:
  std::string redirectTarget_;
};

class OpNetSubstrateGrpcIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousDequeueLongPollTimeoutMillis_ =
        FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 5000;

    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_test_" + std::to_string(::getpid()) + "_" +
         std::to_string(reinterpret_cast<uintptr_t>(this)) + ".sock");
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
    builder.AddListeningPort(
        "unix://" + socketPath_.string(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    const std::string target = "unix://" + socketPath_.string();
    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(target);
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(target);
  }

  void TearDown() override {
    nodeClient_.reset();
    managerClient_.reset();
    if (server_ != nullptr) {
      server_->Shutdown();
      server_.reset();
    }
    // The services hold the adapter and unregister from it when destroyed.
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    std::filesystem::remove(socketPath_);
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis =
        previousDequeueLongPollTimeoutMillis_;
  }

  // A digest of the replicated state: the state machine's full snapshot,
  // which holds no log or applied index. Equal digests mean equal content.
  std::string replicatedStateDigest() const {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return "";
    }
    const absl::StatusOr<std::string> digest =
        lumesof::braft_utils::computeDeterminismDigestForProto(**snapshot);
    EXPECT_TRUE(digest.ok()) << digest.status();
    return digest.ok() ? *digest : "";
  }

  // The messages `queueKey` tracks (ready, pending or held), read back from
  // the replicated state; -1 when the queue does not exist.
  int trackedMessagesInQueue(const state_machine::MultiQueueQueueKey& queueKey) const {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    const auto* state = snapshot.ok()
        ? dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
              snapshot->get())
        : nullptr;
    if (state == nullptr) {
      ADD_FAILURE() << "expected a MultiQueueSnapshotState";
      return -1;
    }
    for (const state_machine::MultiQueueQueueEntry& queue :
         state->queues_sorted_by_job_id_and_queue_id()) {
      if (queue.queue_key().job_id() == queueKey.job_id() &&
          queue.queue_key().queue_id() == queueKey.queue_id()) {
        return queue.queue_snapshot_state().messages_sorted_by_id_size();
      }
    }
    return -1;
  }

  state_machine::MultiQueueQueueKey buildQueueKey() const {
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(std::string(kJobId));
    queueKey.set_queue_id(std::string(kQueueId));
    return queueKey;
  }

  state_machine::MultiQueueQueueKey buildReturnQueueKey() const {
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(std::string(kJobId));
    queueKey.set_queue_id("20000000-0000-4000-8000-000000000002");
    return queueKey;
  }

  state_machine::MultiQueueScattererKey buildScattererKey() const {
    state_machine::MultiQueueScattererKey scattererKey;
    scattererKey.set_job_id(std::string(kJobId));
    scattererKey.set_scatterer_id(std::string(kScattererId));
    return scattererKey;
  }

  state_machine::MultiQueueGathererKey buildGathererKey() const {
    state_machine::MultiQueueGathererKey gathererKey;
    gathererKey.set_job_id(std::string(kJobId));
    gathererKey.set_gatherer_id(std::string(kGathererId));
    return gathererKey;
  }

  state_machine::QueueMessage buildMessage(
      const std::string& messageId,
      const std::string& payload) const {
    state_machine::QueueMessage message;
    message.set_message_id(messageId);
    message.set_payload(payload);
    return message;
  }

  std::string buildBinaryPayload() const {
    return std::string("\x00\x11\x22\x33payload\x00\xff", 14);
  }

  std::string target() const {
    return "unix://" + socketPath_.string();
  }

  std::unique_ptr<OpNetSubstrateManagerService::Stub> newManagerStub() const {
    return OpNetSubstrateManagerService::NewStub(
        ::grpc::CreateChannel(target(), ::grpc::InsecureChannelCredentials()));
  }

  std::unique_ptr<OpNetSubstrateNodeService::Stub> newNodeStub() const {
    return OpNetSubstrateNodeService::NewStub(
        ::grpc::CreateChannel(target(), ::grpc::InsecureChannelCredentials()));
  }

  // SetMutationFence over the wire, as the OpNet Manager will send it.
  OpNetSubstrateSetMutationFenceResponse setMutationFence(
      const absl::string_view hibernationId,
      const uint64_t generation) const {
    OpNetSubstrateSetMutationFenceRequest request;
    request.set_hibernation_id(std::string(hibernationId));
    request.set_generation(generation);
    request.set_reachable_address(target());
    OpNetSubstrateSetMutationFenceResponse response;
    ::grpc::ClientContext context;
    const ::grpc::Status status =
        newManagerStub()->SetMutationFence(&context, request, &response);
    EXPECT_TRUE(status.ok()) << status.error_message();
    return response;
  }

  OpNetSubstrateClearMutationFenceResponse clearMutationFence(
      const absl::string_view hibernationId,
      const uint64_t generation) const {
    OpNetSubstrateClearMutationFenceRequest request;
    request.set_hibernation_id(std::string(hibernationId));
    request.set_generation(generation);
    request.set_reachable_address(target());
    OpNetSubstrateClearMutationFenceResponse response;
    ::grpc::ClientContext context;
    const ::grpc::Status status =
        newManagerStub()->ClearMutationFence(&context, request, &response);
    EXPECT_TRUE(status.ok()) << status.error_message();
    return response;
  }

  // The applied state, serialized deterministically, so two reads compare
  // byte for byte.
  std::string appliedStateBytes() const {
    return stateBytes(*adapter_->stateMachineForTest());
  }

  // `stateMachine`'s full snapshot, serialized deterministically within this
  // process: equal bytes mean equal content.
  static std::string stateBytes(
      const state_machine::DeterministicMultiQueueStateMachine& stateMachine) {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        stateMachine.buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return "";
    }
    std::string bytes;
    {
      google::protobuf::io::StringOutputStream output(&bytes);
      google::protobuf::io::CodedOutputStream coded(&output);
      coded.SetSerializationDeterministic(true);
      EXPECT_TRUE((*snapshot)->SerializeToCodedStream(&coded));
    }
    return bytes;
  }

  // A job with a producer node, a consumer node, the queue and a producer
  // handle on it.
  std::string createJobWithProducer() {
    EXPECT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
    EXPECT_TRUE(
        managerClient_
            ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
            .ok());
    EXPECT_TRUE(
        managerClient_
            ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
            .ok());
    EXPECT_TRUE(
        managerClient_->createQueue(buildQueueKey(), kPendingAckMaxDurationMillis)
            .ok());
    const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
        std::string(kProducerNodeId),
        std::string(kJobId),
        std::string(kQueueId),
        "producer-port",
        bindToken(std::string(kProducerNodeId), std::string(kJobId)));
    EXPECT_TRUE(producerHandle.ok()) << producerHandle.status();
    return producerHandle.ok() ? *producerHandle : "";
  }

  static void expectFencedResult(const OpNetSubstrateResult& result) {
    EXPECT_EQ(result.code(), OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE)
        << result.message();
    EXPECT_EQ(result.message(), state_machine::kMutationFencedMessage);
  }

  // One mutation through the manager service (CreateQueue), one through a
  // node unary (AddConsumer) and one enqueue on the data plane stream. Each
  // must be refused as fenced.
  void expectMutationsFenced(const std::string& producerHandle) const {
    {
      OpNetSubstrateCreateQueueRequest request;
      *request.mutable_queue_key() = buildReturnQueueKey();
      request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
      request.set_reachable_address(target());
      OpNetSubstrateCreateQueueResponse response;
      ::grpc::ClientContext context;
      const ::grpc::Status status =
          newManagerStub()->CreateQueue(&context, request, &response);
      ASSERT_TRUE(status.ok()) << status.error_message();
      ASSERT_EQ(
          response.outcome_case(), OpNetSubstrateCreateQueueResponse::kResult);
      expectFencedResult(response.result());
    }
    {
      OpNetSubstrateAddConsumerRequest request;
      request.set_node_id(std::string(kConsumerNodeId1));
      request.set_job_id(std::string(kJobId));
      request.set_node_bind_token(
          bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
      request.set_link_ref(std::string(kQueueId));
      request.set_port_name("consumer-port");
      request.set_max_concurrency(1);
      request.set_reachable_address(target());
      OpNetSubstrateAddConsumerResponse response;
      ::grpc::ClientContext context;
      const ::grpc::Status status =
          newNodeStub()->AddConsumer(&context, request, &response);
      ASSERT_TRUE(status.ok()) << status.error_message();
      ASSERT_EQ(
          response.outcome_case(), OpNetSubstrateAddConsumerResponse::kResult);
      expectFencedResult(response.result());
    }
    {
      ::grpc::ClientContext context;
      context.set_deadline(
          std::chrono::system_clock::now() + std::chrono::seconds(5));
      std::unique_ptr<OpNetSubstrateNodeService::Stub> stub = newNodeStub();
      std::unique_ptr<::grpc::ClientReaderWriter<
          OpNetSubstrateDataPlaneRequest,
          OpNetSubstrateDataPlaneResponse>>
          stream = stub->DataPlaneStream(&context);
      ASSERT_NE(stream, nullptr);
      OpNetSubstrateDataPlaneRequest helloRequest;
      helloRequest.set_request_id("fenced-hello");
      helloRequest.mutable_hello()->set_reachable_address(target());
      ASSERT_TRUE(stream->Write(helloRequest));
      OpNetSubstrateDataPlaneRequest enqueueRequest;
      enqueueRequest.set_request_id("fenced-enqueue");
      enqueueRequest.mutable_enqueue()->set_connection_id(producerHandle);
      *enqueueRequest.mutable_enqueue()->mutable_message() =
          buildMessage(std::string(kMessageId1), "fenced-payload");
      ASSERT_TRUE(stream->Write(enqueueRequest));
      stream->WritesDone();
      bool sawEnqueue = false;
      OpNetSubstrateDataPlaneResponse response;
      while (stream->Read(&response)) {
        if (response.request_id() != "fenced-enqueue") {
          continue;
        }
        sawEnqueue = true;
        ASSERT_EQ(
            response.outcome_case(), OpNetSubstrateDataPlaneResponse::kResult);
        expectFencedResult(response.result());
      }
      const ::grpc::Status status = stream->Finish();
      ASSERT_TRUE(status.ok()) << status.error_message();
      EXPECT_TRUE(sawEnqueue);
    }
  }

  // The node bind token every bind presents (substrate design §16), from the
  // substrate manager as the OpNet manager fetches it.
  std::string bindToken(const std::string& nodeId, const std::string& jobId) const {
    const absl::StatusOr<std::string> token =
        managerClient_->getNodeBindToken(jobId, nodeId);
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  std::filesystem::path socketPath_;
  int32_t previousDequeueLongPollTimeoutMillis_ = 30000;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
};

TEST_F(OpNetSubstrateGrpcIntegrationTest, test_managerAndNodeDataPlaneEndToEnd) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  ASSERT_TRUE(
      nodeClient_->enqueue(
          *producerHandle, buildMessage(std::string(kMessageId1), "payload-1"), "req-enqueue")
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued = nodeClient_->dequeue(
      *consumerHandle, "req-dequeue");
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), kMessageId1);

  ASSERT_TRUE(
      nodeClient_->ack(*consumerHandle, std::string(kMessageId1), "req-ack").ok());

  const absl::StatusOr<OpNetSubstrateManagerClient::QueueEmptyResponse> empty =
      managerClient_->isQueueEmpty(
          queueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(empty.ok()) << empty.status();
  EXPECT_TRUE(empty->queueEmpty);

  const OpNetSubstrateNodeGrpcService::ScatterGatherTelemetrySnapshot telemetry =
      nodeService_->scatterGatherTelemetrySnapshotForTest();
  ASSERT_EQ(telemetry.totalProducerHandles, 1);
  ASSERT_EQ(telemetry.totalConsumerHandles, 1);
  ASSERT_EQ(telemetry.totalHandlesAllTypes, 2);
  const uint64_t missBound =
      (telemetry.leaderChangeCount + 1) * telemetry.totalHandlesAllTypes;
  EXPECT_LT(telemetry.connectionCacheMissCount, missBound);
  EXPECT_EQ(
      telemetry.connectionCacheLookupCount,
      telemetry.connectionCacheHitCount + telemetry.connectionCacheMissCount);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneDequeueLongPollWaitsAndUnblocksOnEnqueue) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture =
      std::async(
          std::launch::async,
          [this, consumerHandle]() {
            return nodeClient_->dequeue(*consumerHandle, "req-long-poll-dequeue");
          });

  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage(
                  "40000000-0000-4000-8000-0000000000aa",
                  "long-poll-payload"),
              "req-long-poll-enqueue")
          .ok());

  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      dequeueFuture.get();
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->payload(), "long-poll-payload");
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneDequeueLongPollRedirectsOnLeaderLoss) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      1,
      bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  executor_->setLeaderAddress("leader-alias");
  const std::filesystem::path failoverSocketPath =
      uniqueSocketPath("opnet_substrate_dequeue_leader_loss");
  std::filesystem::remove(failoverSocketPath);
  const std::string failoverTarget = "unix://" + failoverSocketPath.string();
  const std::string replacementTarget = "unix:///replacement-dequeue.sock";
  auto leaderTargets = std::make_shared<
      const std::unordered_map<std::string, std::string>>(
      std::unordered_map<std::string, std::string>{
          {"leader-alias", failoverTarget},
          {"replacement-alias", replacementTarget},
      });
  auto failoverNodeService = std::make_unique<OpNetSubstrateNodeGrpcService>(
      adapter_.get(), leaderTargets);

  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      failoverTarget, ::grpc::InsecureServerCredentials());
  builder.RegisterService(failoverNodeService.get());
  std::unique_ptr<::grpc::Server> failoverServer = builder.BuildAndStart();
  ASSERT_NE(failoverServer, nullptr);

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      failoverTarget, ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(channel);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> stream =
      nodeStub->DataPlaneStream(&context);
  ASSERT_NE(stream, nullptr);

  OpNetSubstrateDataPlaneRequest helloRequest;
  helloRequest.set_request_id("dequeue-leader-loss-hello");
  helloRequest.mutable_hello()->set_reachable_address(failoverTarget);
  ASSERT_TRUE(stream->Write(helloRequest));
  OpNetSubstrateDataPlaneResponse helloResponse;
  ASSERT_TRUE(stream->Read(&helloResponse));
  ASSERT_EQ(helloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest dequeueRequest;
  dequeueRequest.set_request_id("dequeue-leader-loss");
  dequeueRequest.mutable_dequeue()->set_connection_id(*consumerHandle);
  ASSERT_TRUE(stream->Write(dequeueRequest));

  std::future<absl::StatusOr<OpNetSubstrateDataPlaneResponse>> responseFuture =
      std::async(
          std::launch::async,
          [&stream]() -> absl::StatusOr<OpNetSubstrateDataPlaneResponse> {
            OpNetSubstrateDataPlaneResponse response;
            if (!stream->Read(&response)) {
              return absl::UnavailableError(
                  "dequeue stream closed before leader-loss response");
            }
            return response;
          });
  EXPECT_EQ(
      responseFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  executor_->setLeaderAddress("replacement-alias");
  executor_->setLeader(false);

  EXPECT_EQ(
      responseFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<OpNetSubstrateDataPlaneResponse> response =
      responseFuture.get();
  ASSERT_TRUE(response.ok()) << response.status();
  ASSERT_EQ(
      response->outcome_case(), OpNetSubstrateDataPlaneResponse::kRedirect);
  EXPECT_EQ(response->redirect().target(), replacementTarget);

  stream->WritesDone();
  OpNetSubstrateDataPlaneResponse ignoredResponse;
  while (stream->Read(&ignoredResponse)) {
  }
  EXPECT_TRUE(stream->Finish().ok());

  failoverServer->Shutdown();
  std::filesystem::remove(failoverSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneMergedOpUnderContention) {
  ScopedBoolFlag enqueueMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_enqueue_then_dequeue_merge, true);
  ScopedBoolFlag scatterMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_scatter_then_dequeue_merge, true);
  ScopedBoolFlag gatherMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_enqueue_try_gather_merge, true);
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId2), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle1 = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port-1", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle1.ok()) << consumerHandle1.status();
  const absl::StatusOr<std::string> consumerHandle2 = nodeClient_->addConsumer(
      std::string(kConsumerNodeId2), std::string(kJobId), std::string(kQueueId), "consumer-port-2", 1, bindToken(std::string(kConsumerNodeId2), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle2.ok()) << consumerHandle2.status();

  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture1 =
      std::async(
          std::launch::async,
          [this, consumerHandle1]() {
            return nodeClient_->dequeue(*consumerHandle1, "req-contention-dequeue-1");
          });
  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture2 =
      std::async(
          std::launch::async,
          [this, consumerHandle2]() {
            return nodeClient_->dequeue(*consumerHandle2, "req-contention-dequeue-2");
          });

  EXPECT_EQ(
      dequeueFuture1.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);
  EXPECT_EQ(
      dequeueFuture2.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage("40000000-0000-4000-8000-0000000000c1", "c1"),
              "req-contention-enqueue-1")
          .ok());
  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage("40000000-0000-4000-8000-0000000000c2", "c2"),
              "req-contention-enqueue-2")
          .ok());
  EXPECT_EQ(
      dequeueFuture1.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  EXPECT_EQ(
      dequeueFuture2.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);

  const absl::StatusOr<state_machine::QueueMessage> dequeued1 = dequeueFuture1.get();
  const absl::StatusOr<state_machine::QueueMessage> dequeued2 = dequeueFuture2.get();
  ASSERT_TRUE(dequeued1.ok()) << dequeued1.status();
  ASSERT_TRUE(dequeued2.ok()) << dequeued2.status();
  const std::set<std::string> deliveredMessageIds = {
      dequeued1->message_id(),
      dequeued2->message_id(),
  };
  EXPECT_EQ(
      deliveredMessageIds,
      (std::set<std::string>{
          "40000000-0000-4000-8000-0000000000c1",
          "40000000-0000-4000-8000-0000000000c2",
      }));

  const OpNetSubstrateNodeGrpcService::MergedOpTelemetrySnapshot telemetry =
      nodeService_->mergedOpTelemetrySnapshotForTest();
  EXPECT_GE(telemetry.attemptCount, 1);
  EXPECT_GE(telemetry.hitCount, 1);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneMergedOpAfterLeaderTransition) {
  ScopedBoolFlag enqueueMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_enqueue_then_dequeue_merge, true);
  ScopedBoolFlag scatterMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_scatter_then_dequeue_merge, true);
  ScopedBoolFlag gatherMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_enqueue_try_gather_merge, true);
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  executor_->setLeader(false);
  const absl::Status unavailableStatus = nodeClient_->enqueue(
      *producerHandle,
      buildMessage("40000000-0000-4000-8000-0000000000d1", "transition-1"),
      "req-transition-enqueue-unavailable");
  EXPECT_EQ(unavailableStatus.code(), absl::StatusCode::kUnavailable);

  executor_->setLeader(true);
  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture =
      std::async(
          std::launch::async,
          [this, consumerHandle]() {
            return nodeClient_->dequeue(*consumerHandle, "req-transition-dequeue");
          });
  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage("40000000-0000-4000-8000-0000000000d2", "transition-2"),
              "req-transition-enqueue-ok")
          .ok());

  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      dequeueFuture.get();
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), "40000000-0000-4000-8000-0000000000d2");

  const OpNetSubstrateNodeGrpcService::MergedOpTelemetrySnapshot telemetry =
      nodeService_->mergedOpTelemetrySnapshotForTest();
  EXPECT_GE(telemetry.attemptCount, 1);
  EXPECT_GE(telemetry.hitCount, 1);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneMergedOpDisabledStillDeliversToClient) {
  ScopedBoolFlag mergedPathFlag(
      &FLAGS_braft_opnet_substrate_enable_enqueue_then_dequeue_merge, false);
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture =
      std::async(
          std::launch::async,
          [this, consumerHandle]() {
            return nodeClient_->dequeue(*consumerHandle, "req-merged-disabled-dequeue");
          });
  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage("40000000-0000-4000-8000-0000000000e1", "merged-disabled"),
              "req-merged-disabled-enqueue")
          .ok());
  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<state_machine::QueueMessage> dequeued = dequeueFuture.get();
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->message_id(), "40000000-0000-4000-8000-0000000000e1");

  const OpNetSubstrateNodeGrpcService::MergedOpTelemetrySnapshot telemetry =
      nodeService_->mergedOpTelemetrySnapshotForTest();
  EXPECT_EQ(telemetry.attemptCount, 0);
  EXPECT_EQ(telemetry.hitCount, 0);
  EXPECT_EQ(telemetry.fallbackCount, 0);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_queueBackedScattererCachePopulatesAndAvoidsMisses) {
  ScopedBoolFlag scatterMergeFlag(
      &FLAGS_braft_opnet_substrate_enable_scatter_then_dequeue_merge, true);
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> workerProducerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "worker-out", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(workerProducerHandle.ok()) << workerProducerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "worker-in", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateManagerService::Stub> managerStub =
      OpNetSubstrateManagerService::NewStub(channel);
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(channel);

  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateGathererRequest request;
    *request.mutable_gatherer_key() = buildGathererKey();
    request.add_subport_names("left");
    request.add_subport_names("right");
    request.set_default_timeout_millis(5000);
    request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
    request.set_reachable_address("unix:///scatterer-cache-manager.sock");
    OpNetSubstrateCreateGathererResponse response;
    const ::grpc::Status status =
        managerStub->CreateGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateScattererRequest request;
    *request.mutable_scatterer_key() = buildScattererKey();
    *request.mutable_gatherer_key() = buildGathererKey();
    state_machine::MultiQueueScatterSubportBinding* leftBinding =
        request.add_subport_bindings();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(*workerProducerHandle);
    state_machine::MultiQueueScatterSubportBinding* rightBinding =
        request.add_subport_bindings();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(*workerProducerHandle);
    request.set_default_timeout_millis(5000);
    request.set_reachable_address("unix:///scatterer-cache-manager.sock");
    OpNetSubstrateCreateScattererResponse response;
    const ::grpc::Status status =
        managerStub->CreateScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateScattererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }

  std::string scattererConnectionId;
  {
    ::grpc::ClientContext context;
    OpNetSubstrateAddScattererRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    request.set_node_bind_token(
        bindToken(std::string(kProducerNodeId), std::string(kJobId)));
    request.set_scatterer_link_ref(std::string(kScattererId));
    request.set_port_name("scatter-port");
    request.set_reachable_address("unix:///scatterer-cache-node.sock");
    OpNetSubstrateAddScattererResponse response;
    const ::grpc::Status status = nodeStub->AddScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateAddScattererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    scattererConnectionId = response.connection_id();
  }

  {
    const OpNetSubstrateNodeGrpcService::ScatterGatherTelemetrySnapshot telemetry =
        nodeService_->scatterGatherTelemetrySnapshotForTest();
    EXPECT_EQ(telemetry.scattererSubportCacheInsertCount, 1);
    EXPECT_EQ(telemetry.scattererSubportCacheMissCount, 0);
  }

  std::future<absl::StatusOr<state_machine::QueueMessage>> dequeueFuture =
      std::async(
          std::launch::async,
          [this, consumerHandle]() {
            return nodeClient_->dequeue(*consumerHandle, "req-scatterer-cache-dequeue");
          });
  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ::grpc::ClientContext scatterContext;
  scatterContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> scatterStream =
      nodeStub->DataPlaneStream(&scatterContext);
  ASSERT_NE(scatterStream, nullptr);

  OpNetSubstrateDataPlaneRequest helloRequest;
  helloRequest.set_request_id("scatterer-cache-hello");
  helloRequest.mutable_hello()->set_reachable_address(
      "unix:///scatterer-cache-stream.sock");
  ASSERT_TRUE(scatterStream->Write(helloRequest));
  OpNetSubstrateDataPlaneResponse helloResponse;
  ASSERT_TRUE(scatterStream->Read(&helloResponse));
  ASSERT_EQ(helloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest scatterRequest;
  scatterRequest.set_request_id("scatterer-cache-scatter");
  scatterRequest.mutable_scatter()->set_connection_id(scattererConnectionId);
  scatterRequest.mutable_scatter()->mutable_master_message_context()->set_message_id(
      std::string(kScatterMasterMessageId));
  scatterRequest.mutable_scatter()->mutable_master_message_context()->set_payload("master");
  OpNetSubstrateScatterSubportMessage* leftMessage =
      scatterRequest.mutable_scatter()->add_subport_messages();
  leftMessage->set_subport_name("left");
  leftMessage->mutable_message()->set_message_id(std::string(kScatterLeftMessageId));
  leftMessage->mutable_message()->set_payload("left-payload");
  OpNetSubstrateScatterSubportMessage* rightMessage =
      scatterRequest.mutable_scatter()->add_subport_messages();
  rightMessage->set_subport_name("right");
  rightMessage->mutable_message()->set_message_id(std::string(kScatterRightMessageId));
  rightMessage->mutable_message()->set_payload("right-payload");
  ASSERT_TRUE(scatterStream->Write(scatterRequest));

  OpNetSubstrateDataPlaneResponse scatterResponse;
  ASSERT_TRUE(scatterStream->Read(&scatterResponse));
  ASSERT_EQ(scatterResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kResult);
  EXPECT_EQ(scatterResponse.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);

  EXPECT_EQ(
      dequeueFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<state_machine::QueueMessage> dequeued = dequeueFuture.get();
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_TRUE(
      dequeued->message_id() == std::string(kScatterLeftMessageId) ||
      dequeued->message_id() == std::string(kScatterRightMessageId));

  const OpNetSubstrateNodeGrpcService::ScatterGatherTelemetrySnapshot telemetry =
      nodeService_->scatterGatherTelemetrySnapshotForTest();
  EXPECT_GE(telemetry.scattererSubportCacheLookupCount, 2);
  EXPECT_EQ(telemetry.scattererSubportCacheLookupCount,
            telemetry.scattererSubportCacheHitCount +
                telemetry.scattererSubportCacheMissCount);
  EXPECT_GE(telemetry.scattererSubportCacheHitCount, 2);
  EXPECT_EQ(telemetry.scattererSubportCacheMissCount, 0);
  EXPECT_EQ(telemetry.scattererSubportCacheInsertCount, 1);

  scatterStream->WritesDone();
  OpNetSubstrateDataPlaneResponse ignoredResponse;
  while (scatterStream->Read(&ignoredResponse)) {
  }
  EXPECT_TRUE(scatterStream->Finish().ok());
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_scatterGatherLongPollGatherUnblocksAfterScatterOnPeerStream) {
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateManagerService::Stub> managerStub =
      OpNetSubstrateManagerService::NewStub(channel);
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(channel);

  const std::string gathererHandle = absl::StrCat(kJobId, "/", kGathererId);

  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateGathererRequest request;
    *request.mutable_gatherer_key() = buildGathererKey();
    request.add_subport_names("left");
    request.add_subport_names("right");
    request.set_default_timeout_millis(5000);
    request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
    request.set_reachable_address("unix:///scatter-gather-manager.sock");
    OpNetSubstrateCreateGathererResponse response;
    const ::grpc::Status status = managerStub->CreateGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateScattererRequest request;
    *request.mutable_scatterer_key() = buildScattererKey();
    *request.mutable_gatherer_key() = buildGathererKey();
    state_machine::MultiQueueScatterSubportBinding* leftBinding =
        request.add_subport_bindings();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding =
        request.add_subport_bindings();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/right"));
    request.set_default_timeout_millis(5000);
    request.set_reachable_address("unix:///scatter-gather-manager.sock");
    OpNetSubstrateCreateScattererResponse response;
    const ::grpc::Status status = managerStub->CreateScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateScattererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }

  std::string scattererConnectionId;
  {
    ::grpc::ClientContext context;
    OpNetSubstrateAddScattererRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    request.set_node_bind_token(
        bindToken(std::string(kProducerNodeId), std::string(kJobId)));
    request.set_scatterer_link_ref(std::string(kScattererId));
    request.set_port_name("scatter-port");
    request.set_reachable_address("unix:///scatter-gather-node.sock");
    OpNetSubstrateAddScattererResponse response;
    const ::grpc::Status status = nodeStub->AddScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateAddScattererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    scattererConnectionId = response.connection_id();
  }

  std::string attachedGathererHandle;
  {
    ::grpc::ClientContext context;
    OpNetSubstrateAddGathererRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    request.set_node_bind_token(
        bindToken(std::string(kProducerNodeId), std::string(kJobId)));
    request.set_gatherer_link_ref(std::string(kGathererId));
    request.set_port_name("gather-port");
    request.set_max_concurrency(1);
    request.set_reachable_address("unix:///scatter-gather-node.sock");
    OpNetSubstrateAddGathererResponse response;
    const ::grpc::Status status = nodeStub->AddGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateAddGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    attachedGathererHandle = response.consumer_handle();
  }

  ::grpc::ClientContext gatherContext;
  gatherContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> gatherStream =
      nodeStub->DataPlaneStream(&gatherContext);
  ASSERT_NE(gatherStream, nullptr);

  OpNetSubstrateDataPlaneRequest gatherHello;
  gatherHello.set_request_id("gather-hello");
  gatherHello.mutable_hello()->set_reachable_address("unix:///gather-stream.sock");
  ASSERT_TRUE(gatherStream->Write(gatherHello));
  OpNetSubstrateDataPlaneResponse gatherHelloResponse;
  ASSERT_TRUE(gatherStream->Read(&gatherHelloResponse));
  ASSERT_EQ(
      gatherHelloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest gatherRequest;
  gatherRequest.set_request_id("gather-request");
  gatherRequest.mutable_gather()->set_connection_id(attachedGathererHandle);
  ASSERT_TRUE(gatherStream->Write(gatherRequest));

  std::future<absl::StatusOr<OpNetSubstrateDataPlaneResponse>> gatherFuture =
      std::async(
          std::launch::async,
          [&gatherStream]() -> absl::StatusOr<OpNetSubstrateDataPlaneResponse> {
            OpNetSubstrateDataPlaneResponse response;
            if (!gatherStream->Read(&response)) {
              return absl::UnavailableError("gather stream closed before response");
            }
            return response;
          });
  EXPECT_EQ(
      gatherFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  ::grpc::ClientContext scatterContext;
  scatterContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> scatterStream =
      nodeStub->DataPlaneStream(&scatterContext);
  ASSERT_NE(scatterStream, nullptr);

  OpNetSubstrateDataPlaneRequest scatterHello;
  scatterHello.set_request_id("scatter-hello");
  scatterHello.mutable_hello()->set_reachable_address("unix:///scatter-stream.sock");
  ASSERT_TRUE(scatterStream->Write(scatterHello));
  OpNetSubstrateDataPlaneResponse scatterHelloResponse;
  ASSERT_TRUE(scatterStream->Read(&scatterHelloResponse));
  ASSERT_EQ(scatterHelloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest scatterRequest;
  scatterRequest.set_request_id("scatter-request");
  scatterRequest.mutable_scatter()->set_connection_id(scattererConnectionId);
  scatterRequest.mutable_scatter()->mutable_master_message_context()->set_message_id(
      std::string(kScatterMasterMessageId));
  scatterRequest.mutable_scatter()->mutable_master_message_context()->set_payload("master");
  OpNetSubstrateScatterSubportMessage* leftMessage =
      scatterRequest.mutable_scatter()->add_subport_messages();
  leftMessage->set_subport_name("left");
  leftMessage->mutable_message()->set_message_id(std::string(kScatterLeftMessageId));
  leftMessage->mutable_message()->set_payload("left-payload");
  OpNetSubstrateScatterSubportMessage* rightMessage =
      scatterRequest.mutable_scatter()->add_subport_messages();
  rightMessage->set_subport_name("right");
  rightMessage->mutable_message()->set_message_id(std::string(kScatterRightMessageId));
  rightMessage->mutable_message()->set_payload("right-payload");
  ASSERT_TRUE(scatterStream->Write(scatterRequest));

  OpNetSubstrateDataPlaneResponse scatterResponse;
  ASSERT_TRUE(scatterStream->Read(&scatterResponse));
  ASSERT_EQ(scatterResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kResult);
  EXPECT_EQ(scatterResponse.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);

  EXPECT_EQ(
      gatherFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<OpNetSubstrateDataPlaneResponse> gatherResponse =
      gatherFuture.get();
  ASSERT_TRUE(gatherResponse.ok()) << gatherResponse.status();
  ASSERT_EQ(
      gatherResponse->outcome_case(),
      OpNetSubstrateDataPlaneResponse::kGatherDelivery);
  EXPECT_EQ(
      gatherResponse->gather_delivery().gather_message_id(), kScatterMasterMessageId);
  EXPECT_EQ(
      gatherResponse->gather_delivery().master_message_context().payload(), "master");
  ASSERT_EQ(gatherResponse->gather_delivery().subport_messages_size(), 2);
  bool sawLeft = false;
  bool sawRight = false;
  for (const OpNetSubstrateGatheredSubportMessage& subportMessage :
       gatherResponse->gather_delivery().subport_messages()) {
    if (subportMessage.subport_name() == "left") {
      sawLeft = true;
      EXPECT_EQ(subportMessage.message().payload(), "left-payload");
    } else if (subportMessage.subport_name() == "right") {
      sawRight = true;
      EXPECT_EQ(subportMessage.message().payload(), "right-payload");
    }
  }
  EXPECT_TRUE(sawLeft);
  EXPECT_TRUE(sawRight);
  const OpNetSubstrateNodeGrpcService::ScatterGatherTelemetrySnapshot telemetry =
      nodeService_->scatterGatherTelemetrySnapshotForTest();
  EXPECT_GE(telemetry.totalScattererHandles, 1);
  EXPECT_GE(telemetry.totalConsumerHandles, 1);
  EXPECT_GE(telemetry.totalHandlesAllTypes, 2);
  const uint64_t missBound =
      (telemetry.leaderChangeCount + 1) * telemetry.totalHandlesAllTypes;
  EXPECT_LT(telemetry.connectionCacheMissCount, missBound);
  EXPECT_EQ(
      telemetry.connectionCacheLookupCount,
      telemetry.connectionCacheHitCount + telemetry.connectionCacheMissCount);

  scatterStream->WritesDone();
  gatherStream->WritesDone();
  OpNetSubstrateDataPlaneResponse ignoredResponse;
  while (scatterStream->Read(&ignoredResponse)) {
  }
  while (gatherStream->Read(&ignoredResponse)) {
  }
  EXPECT_TRUE(scatterStream->Finish().ok());
  EXPECT_TRUE(gatherStream->Finish().ok());
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_scatterGatherLongPollGatherRedirectsOnLeaderLoss) {
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateManagerService::Stub> managerStub =
      OpNetSubstrateManagerService::NewStub(channel);
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(channel);

  const std::string gathererHandle = absl::StrCat(kJobId, "/", kGathererId);

  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateGathererRequest request;
    *request.mutable_gatherer_key() = buildGathererKey();
    request.add_subport_names("left");
    request.add_subport_names("right");
    request.set_default_timeout_millis(5000);
    request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
    request.set_reachable_address("unix:///leader-loss-gather-manager.sock");
    OpNetSubstrateCreateGathererResponse response;
    const ::grpc::Status status =
        managerStub->CreateGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(
        response.outcome_case(), OpNetSubstrateCreateGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateScattererRequest request;
    *request.mutable_scatterer_key() = buildScattererKey();
    *request.mutable_gatherer_key() = buildGathererKey();
    state_machine::MultiQueueScatterSubportBinding* leftBinding =
        request.add_subport_bindings();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding =
        request.add_subport_bindings();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/right"));
    request.set_default_timeout_millis(5000);
    request.set_reachable_address("unix:///leader-loss-gather-manager.sock");
    OpNetSubstrateCreateScattererResponse response;
    const ::grpc::Status status =
        managerStub->CreateScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(
        response.outcome_case(), OpNetSubstrateCreateScattererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }

  std::string attachedGathererHandle;
  {
    ::grpc::ClientContext context;
    OpNetSubstrateAddGathererRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    request.set_node_bind_token(
        bindToken(std::string(kProducerNodeId), std::string(kJobId)));
    request.set_gatherer_link_ref(std::string(kGathererId));
    request.set_port_name("gather-port");
    request.set_max_concurrency(1);
    request.set_reachable_address("unix:///leader-loss-gather-node.sock");
    OpNetSubstrateAddGathererResponse response;
    const ::grpc::Status status =
        nodeStub->AddGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateAddGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    attachedGathererHandle = response.consumer_handle();
  }

  executor_->setLeaderAddress("leader-alias");
  const std::filesystem::path failoverSocketPath =
      uniqueSocketPath("opnet_substrate_gather_leader_loss");
  std::filesystem::remove(failoverSocketPath);
  const std::string failoverTarget = "unix://" + failoverSocketPath.string();
  const std::string replacementTarget = "unix:///replacement-gather.sock";
  auto leaderTargets = std::make_shared<
      const std::unordered_map<std::string, std::string>>(
      std::unordered_map<std::string, std::string>{
          {"leader-alias", failoverTarget},
          {"replacement-alias", replacementTarget},
      });
  auto failoverNodeService = std::make_unique<OpNetSubstrateNodeGrpcService>(
      adapter_.get(), leaderTargets);

  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      failoverTarget, ::grpc::InsecureServerCredentials());
  builder.RegisterService(failoverNodeService.get());
  std::unique_ptr<::grpc::Server> failoverServer = builder.BuildAndStart();
  ASSERT_NE(failoverServer, nullptr);

  const std::shared_ptr<::grpc::Channel> failoverChannel =
      ::grpc::CreateChannel(
          failoverTarget, ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateNodeService::Stub> failoverNodeStub =
      OpNetSubstrateNodeService::NewStub(failoverChannel);

  ::grpc::ClientContext gatherContext;
  gatherContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> gatherStream =
      failoverNodeStub->DataPlaneStream(&gatherContext);
  ASSERT_NE(gatherStream, nullptr);

  OpNetSubstrateDataPlaneRequest gatherHello;
  gatherHello.set_request_id("gather-leader-loss-hello");
  gatherHello.mutable_hello()->set_reachable_address(failoverTarget);
  ASSERT_TRUE(gatherStream->Write(gatherHello));
  OpNetSubstrateDataPlaneResponse gatherHelloResponse;
  ASSERT_TRUE(gatherStream->Read(&gatherHelloResponse));
  ASSERT_EQ(
      gatherHelloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest gatherRequest;
  gatherRequest.set_request_id("gather-leader-loss");
  gatherRequest.mutable_gather()->set_connection_id(attachedGathererHandle);
  ASSERT_TRUE(gatherStream->Write(gatherRequest));

  std::future<absl::StatusOr<OpNetSubstrateDataPlaneResponse>> gatherFuture =
      std::async(
          std::launch::async,
          [&gatherStream]() -> absl::StatusOr<OpNetSubstrateDataPlaneResponse> {
            OpNetSubstrateDataPlaneResponse response;
            if (!gatherStream->Read(&response)) {
              return absl::UnavailableError(
                  "gather stream closed before leader-loss response");
            }
            return response;
          });
  EXPECT_EQ(
      gatherFuture.wait_for(std::chrono::milliseconds(100)),
      std::future_status::timeout);

  executor_->setLeaderAddress("replacement-alias");
  executor_->setLeader(false);

  EXPECT_EQ(
      gatherFuture.wait_for(std::chrono::seconds(2)),
      std::future_status::ready);
  const absl::StatusOr<OpNetSubstrateDataPlaneResponse> gatherResponse =
      gatherFuture.get();
  ASSERT_TRUE(gatherResponse.ok()) << gatherResponse.status();
  ASSERT_EQ(
      gatherResponse->outcome_case(), OpNetSubstrateDataPlaneResponse::kRedirect);
  EXPECT_EQ(gatherResponse->redirect().target(), replacementTarget);

  gatherStream->WritesDone();
  OpNetSubstrateDataPlaneResponse ignoredResponse;
  while (gatherStream->Read(&ignoredResponse)) {
  }
  EXPECT_TRUE(gatherStream->Finish().ok());

  failoverServer->Shutdown();
  std::filesystem::remove(failoverSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_gatherTimeoutNotFoundDoesNotSetInvalidChildTicketValidationCode) {
  ScopedIntFlag gatherTimeoutFlag(
      &FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis, 50);

  const std::filesystem::path timeoutSocketPath =
      uniqueSocketPath("opnet_substrate_gather_timeout");
  std::filesystem::remove(timeoutSocketPath);

  auto localExecutor = std::make_unique<FakeReplicatedExecutor>();
  localExecutor->setLeader(true);
  auto localAdapter =
      std::make_unique<OpNetSubstrateStateMachineAdapter>(localExecutor.get());
  localExecutor->bindCommitApplyPath(
      localAdapter->commandCodecForTest(), localAdapter->stateMachineForTest());
  ASSERT_TRUE(localAdapter->start().ok());

  auto localManagerService =
      std::make_unique<OpNetSubstrateManagerGrpcService>(localAdapter.get());
  auto localNodeService =
      std::make_unique<OpNetSubstrateNodeGrpcService>(localAdapter.get());

  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + timeoutSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(localManagerService.get());
  builder.RegisterService(localNodeService.get());
  std::unique_ptr<::grpc::Server> localServer = builder.BuildAndStart();
  ASSERT_NE(localServer, nullptr);

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + timeoutSocketPath.string(),
      ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateManagerService::Stub> managerStub =
      OpNetSubstrateManagerService::NewStub(channel);
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(channel);

  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateJobIdRequest request;
    request.set_job_id(std::string(kJobId));
    request.set_reachable_address("unix:///gather-timeout-manager.sock");
    OpNetSubstrateCreateJobIdResponse response;
    const ::grpc::Status status = managerStub->CreateJobId(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateJobIdResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateNodeIdRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    request.set_reachable_address("unix:///gather-timeout-manager.sock");
    OpNetSubstrateCreateNodeIdResponse response;
    const ::grpc::Status status = managerStub->CreateNodeId(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateNodeIdResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }

  const std::string gathererHandle = absl::StrCat(kJobId, "/", kGathererId);
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateGathererRequest request;
    *request.mutable_gatherer_key() = buildGathererKey();
    request.add_subport_names("left");
    request.add_subport_names("right");
    request.set_default_timeout_millis(5000);
    request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
    request.set_reachable_address("unix:///gather-timeout-manager.sock");
    OpNetSubstrateCreateGathererResponse response;
    const ::grpc::Status status = managerStub->CreateGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  {
    ::grpc::ClientContext context;
    OpNetSubstrateCreateScattererRequest request;
    *request.mutable_scatterer_key() = buildScattererKey();
    *request.mutable_gatherer_key() = buildGathererKey();
    state_machine::MultiQueueScatterSubportBinding* leftBinding =
        request.add_subport_bindings();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding =
        request.add_subport_bindings();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(absl::StrCat(gathererHandle, "/right"));
    request.set_default_timeout_millis(5000);
    request.set_reachable_address("unix:///gather-timeout-manager.sock");
    OpNetSubstrateCreateScattererResponse response;
    const ::grpc::Status status = managerStub->CreateScatterer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_EQ(response.outcome_case(), OpNetSubstrateCreateScattererResponse::kResult);
  EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  std::string attachedGathererHandle;
  {
    ::grpc::ClientContext context;
    OpNetSubstrateAddGathererRequest request;
    request.set_node_id(std::string(kProducerNodeId));
    request.set_job_id(std::string(kJobId));
    // This test's own substrate issues the token.
    const absl::StatusOr<std::string> localToken =
        OpNetSubstrateManagerClient("unix://" + timeoutSocketPath.string())
            .getNodeBindToken(std::string(kJobId), std::string(kProducerNodeId));
    ASSERT_TRUE(localToken.ok()) << localToken.status();
    request.set_node_bind_token(*localToken);
    request.set_gatherer_link_ref(std::string(kGathererId));
    request.set_port_name("gather-port");
    request.set_max_concurrency(1);
    request.set_reachable_address("unix:///gather-timeout-node.sock");
    OpNetSubstrateAddGathererResponse response;
    const ::grpc::Status status = nodeStub->AddGatherer(&context, request, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    ASSERT_EQ(response.outcome_case(), OpNetSubstrateAddGathererResponse::kResult);
    EXPECT_EQ(response.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    attachedGathererHandle = response.consumer_handle();
  }

  ::grpc::ClientContext gatherContext;
  gatherContext.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> gatherStream =
      nodeStub->DataPlaneStream(&gatherContext);
  ASSERT_NE(gatherStream, nullptr);

  OpNetSubstrateDataPlaneRequest helloRequest;
  helloRequest.set_request_id("gather-timeout-hello");
  helloRequest.mutable_hello()->set_reachable_address("unix:///gather-timeout.sock");
  ASSERT_TRUE(gatherStream->Write(helloRequest));
  OpNetSubstrateDataPlaneResponse helloResponse;
  ASSERT_TRUE(gatherStream->Read(&helloResponse));
  ASSERT_EQ(helloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  OpNetSubstrateDataPlaneRequest gatherRequest;
  gatherRequest.set_request_id("gather-timeout");
  gatherRequest.mutable_gather()->set_connection_id(attachedGathererHandle);
  ASSERT_TRUE(gatherStream->Write(gatherRequest));
  OpNetSubstrateDataPlaneResponse gatherResponse;
  ASSERT_TRUE(gatherStream->Read(&gatherResponse));
  ASSERT_EQ(gatherResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kResult);
  EXPECT_EQ(gatherResponse.result().code(), OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND);
  EXPECT_EQ(
      gatherResponse.result().validation_error_code(),
      OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_UNSPECIFIED);

  gatherStream->WritesDone();
  while (gatherStream->Read(&gatherResponse)) {
  }
  EXPECT_TRUE(gatherStream->Finish().ok());

  localServer->Shutdown();
  EXPECT_TRUE(localAdapter->stop().ok());
  std::filesystem::remove(timeoutSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_managerUnaryRejectsMissingReachableAddress) {
  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateManagerService::Stub> stub =
      OpNetSubstrateManagerService::NewStub(channel);

  ::grpc::ClientContext context;
  OpNetSubstrateCreateJobIdRequest request;
  request.set_job_id(std::string(kJobId));
  OpNetSubstrateCreateJobIdResponse response;
  const ::grpc::Status status = stub->CreateJobId(&context, request, &response);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_NE(
      status.error_message().find("reachable_address must be provided"),
      std::string::npos);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneHelloRejectsMissingReachableAddress) {
  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateNodeService::Stub> stub =
      OpNetSubstrateNodeService::NewStub(channel);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> stream =
      stub->DataPlaneStream(&context);
  ASSERT_NE(stream, nullptr);

  OpNetSubstrateDataPlaneRequest helloRequest;
  helloRequest.set_request_id("missing-reachable-address");
  helloRequest.mutable_hello();
  ASSERT_TRUE(stream->Write(helloRequest));
  stream->WritesDone();
  OpNetSubstrateDataPlaneResponse response;
  while (stream->Read(&response)) {
  }
  const ::grpc::Status status = stream->Finish();
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_NE(
      status.error_message().find("reachable_address must be provided"),
      std::string::npos);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_dataPlaneFlushesResponsesAfterClientWriteHalfClose) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();

  const std::shared_ptr<::grpc::Channel> channel = ::grpc::CreateChannel(
      "unix://" + socketPath_.string(), ::grpc::InsecureChannelCredentials());
  std::unique_ptr<OpNetSubstrateNodeService::Stub> stub =
      OpNetSubstrateNodeService::NewStub(channel);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> stream =
      stub->DataPlaneStream(&context);
  ASSERT_NE(stream, nullptr);

  OpNetSubstrateDataPlaneRequest helloRequest;
  helloRequest.set_request_id("hello");
  helloRequest.mutable_hello()->set_reachable_address("unix:///client.sock");
  ASSERT_TRUE(stream->Write(helloRequest));

  OpNetSubstrateDataPlaneRequest enqueueRequest;
  enqueueRequest.set_request_id("enqueue");
  enqueueRequest.mutable_enqueue()->set_connection_id(*producerHandle);
  *enqueueRequest.mutable_enqueue()->mutable_message() =
      buildMessage(std::string(kMessageId1), "payload");
  ASSERT_TRUE(stream->Write(enqueueRequest));
  stream->WritesDone();

  std::vector<OpNetSubstrateDataPlaneResponse> responses;
  OpNetSubstrateDataPlaneResponse response;
  while (stream->Read(&response)) {
    responses.push_back(response);
  }
  const ::grpc::Status status = stream->Finish();
  ASSERT_TRUE(status.ok()) << status.error_message();
  ASSERT_EQ(responses.size(), 2);

  bool sawHello = false;
  bool sawEnqueue = false;
  for (const OpNetSubstrateDataPlaneResponse& currentResponse : responses) {
    if (currentResponse.request_id() == "hello") {
      sawHello = true;
      EXPECT_EQ(
          currentResponse.outcome_case(),
          OpNetSubstrateDataPlaneResponse::kHello);
    } else if (currentResponse.request_id() == "enqueue") {
      sawEnqueue = true;
      ASSERT_EQ(
          currentResponse.outcome_case(),
          OpNetSubstrateDataPlaneResponse::kResult);
      EXPECT_EQ(
          currentResponse.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
    }
  }
  EXPECT_TRUE(sawHello);
  EXPECT_TRUE(sawEnqueue);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_nackAllAndInternalGarbageCollect) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId2), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle1 = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port-1", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle1.ok()) << consumerHandle1.status();
  const absl::StatusOr<std::string> consumerHandle2 = nodeClient_->addConsumer(
      std::string(kConsumerNodeId2), std::string(kJobId), std::string(kQueueId), "consumer-port-2", 1, bindToken(std::string(kConsumerNodeId2), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle2.ok()) << consumerHandle2.status();

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(*producerHandle, buildMessage(std::string(kMessageId1), "p1"))
          .ok());
  ASSERT_TRUE(
      nodeClient_
          ->enqueue(*producerHandle, buildMessage(std::string(kMessageId2), "p2"))
          .ok());

  ASSERT_TRUE(nodeClient_->dequeue(*consumerHandle1).ok());
  ASSERT_TRUE(nodeClient_->dequeue(*consumerHandle2).ok());

  ASSERT_TRUE(nodeClient_->nackAll(*consumerHandle1, "req-nack-all").ok());

  const absl::StatusOr<state_machine::QueueMessage> redelivered =
      nodeClient_->dequeue(*consumerHandle2);
  ASSERT_TRUE(redelivered.ok()) << redelivered.status();
  EXPECT_EQ(redelivered->message_id(), kMessageId1);

  const absl::StatusOr<uint64_t> preExpirySweep = adapter_->garbageCollect();
  ASSERT_TRUE(preExpirySweep.ok()) << preExpirySweep.status();
  EXPECT_EQ(*preExpirySweep, 0);

  std::this_thread::sleep_for(
      std::chrono::milliseconds(2 * kPendingAckMaxDurationMillis));

  const absl::StatusOr<uint64_t> expiredSweep = adapter_->garbageCollect();
  ASSERT_TRUE(expiredSweep.ok()) << expiredSweep.status();
  EXPECT_GE(*expiredSweep, 1);
}

TEST_F(OpNetSubstrateGrpcIntegrationTest, test_bindApisAreIdempotent) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandleFirst = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandleFirst.ok()) << producerHandleFirst.status();
  const absl::StatusOr<std::string> producerHandleSecond = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandleSecond.ok()) << producerHandleSecond.status();
  EXPECT_EQ(*producerHandleFirst, *producerHandleSecond);

  const absl::StatusOr<std::string> consumerHandleFirst = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 2, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandleFirst.ok()) << consumerHandleFirst.status();
  const absl::StatusOr<std::string> consumerHandleSecond = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 2, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandleSecond.ok()) << consumerHandleSecond.status();
  EXPECT_EQ(*consumerHandleFirst, *consumerHandleSecond);
}

TEST_F(OpNetSubstrateGrpcIntegrationTest, test_rejectsInvalidUuidsAtServiceBoundary) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  const absl::Status invalidJobStatus = managerClient_->createJobId("job-1");
  EXPECT_EQ(invalidJobStatus.code(), absl::StatusCode::kInvalidArgument);

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> invalidProducerHandle =
      nodeClient_->addProducer(std::string(kProducerNodeId), std::string(kJobId), "link-ref", "port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_FALSE(invalidProducerHandle.ok());
  EXPECT_EQ(
      invalidProducerHandle.status().code(), absl::StatusCode::kInvalidArgument);

  const absl::StatusOr<std::string> invalidConsumerHandle = nodeClient_->addConsumer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "port", 0, bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_FALSE(invalidConsumerHandle.ok());
  EXPECT_EQ(
      invalidConsumerHandle.status().code(), absl::StatusCode::kInvalidArgument);

  const absl::Status deleteConnectionInvalidId =
      nodeClient_->deleteConnection("producer-1");
  EXPECT_EQ(deleteConnectionInvalidId.code(), absl::StatusCode::kInvalidArgument);
}

TEST_F(OpNetSubstrateGrpcIntegrationTest, test_binaryPayloadRoundTripOverGrpc) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  const std::string binaryPayload = buildBinaryPayload();
  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage(std::string(kMessageId1), binaryPayload),
              "req-enqueue-binary")
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued = nodeClient_->dequeue(
      *consumerHandle, "req-dequeue-binary");
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  EXPECT_EQ(dequeued->payload(), binaryPayload);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_enqueueWithPastDeadlineIsNeverDelivered) {
  // An empty queue holds a dequeue for the whole long poll; keep it short.
  FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 200;
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  state_machine::QueueMessage message =
      buildMessage(std::string(kMessageId1), "expired-payload");
  message.set_deadline_unix_micros(1);
  ASSERT_TRUE(
      nodeClient_->enqueue(*producerHandle, message, "req-enqueue-expired").ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      nodeClient_->dequeue(*consumerHandle, "req-dequeue-expired");
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound)
      << (dequeued.ok() ? dequeued->message_id() : dequeued.status().ToString());

  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          queueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.ready_count(), 0);
  EXPECT_EQ(stats->queueStats.pending_count(), 0);
  EXPECT_EQ(stats->queueStats.total_tracked_count(), 0);
  EXPECT_EQ(stats->queueStats.expired_drop_count(), 1);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_messageNackedPastMaxDeliveryAttemptsIsDropped) {
  // An empty queue holds a dequeue for the whole long poll; keep it short.
  FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 200;
  // The queue reads the cap when it is created, so set it first.
  ScopedIntFlag maxDeliveryAttempts(
      &FLAGS_braft_opnet_state_machine_max_delivery_attempts, 1);
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage(std::string(kMessageId1), "capped-payload"),
              "req-enqueue-capped")
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> first =
      nodeClient_->dequeue(*consumerHandle, "req-dequeue-capped-1");
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->message_id(), kMessageId1);
  EXPECT_EQ(first->attempt_count(), 1);
  ASSERT_TRUE(
      nodeClient_
          ->nack(*consumerHandle, std::string(kMessageId1), "req-nack-capped")
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> second =
      nodeClient_->dequeue(*consumerHandle, "req-dequeue-capped-2");
  EXPECT_EQ(second.status().code(), absl::StatusCode::kNotFound)
      << (second.ok() ? second->message_id() : second.status().ToString());

  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          queueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.ready_count(), 0);
  EXPECT_EQ(stats->queueStats.pending_count(), 0);
  EXPECT_EQ(stats->queueStats.total_tracked_count(), 0);
  EXPECT_EQ(stats->queueStats.expired_drop_count(), 0);
  EXPECT_EQ(stats->queueStats.attempt_cap_drop_count(), 1);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_extendAckKeepsMessagePendingPastAckWindow) {
  // An empty queue holds a dequeue for the whole long poll; keep it short.
  FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 100;
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();

  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kConsumerNodeId1), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());

  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1), std::string(kJobId), std::string(kQueueId), "consumer-port", 1, bindToken(std::string(kConsumerNodeId1), std::string(kJobId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

  ASSERT_TRUE(
      nodeClient_
          ->enqueue(
              *producerHandle,
              buildMessage(std::string(kMessageId1), "slow-payload"),
              "req-enqueue-slow")
          .ok());
  const absl::StatusOr<state_machine::QueueMessage> first =
      nodeClient_->dequeue(*consumerHandle, "req-dequeue-slow-1");
  ASSERT_TRUE(first.ok()) << first.status();
  EXPECT_EQ(first->message_id(), kMessageId1);

  // Extend halfway through the window, then wait past the original window.
  std::this_thread::sleep_for(
      std::chrono::milliseconds(kPendingAckMaxDurationMillis / 2));
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      nodeClient_->getAsyncStreamClient().lock();
  ASSERT_NE(streamClient, nullptr);
  folly::CPUThreadPoolExecutor executor(1);
  const absl::Status extendStatus = folly::coro::blockingWait(
      streamClient
          ->co_extendAck(
              *consumerHandle, std::string(kMessageId1), "req-extend-slow")
          .scheduleOn(folly::getKeepAliveToken(executor)));
  ASSERT_TRUE(extendStatus.ok()) << extendStatus;
  std::this_thread::sleep_for(
      std::chrono::milliseconds(kPendingAckMaxDurationMillis / 2 + 100));

  // The sweep issues the auto-nack command; the extended message stays pending.
  ASSERT_TRUE(adapter_->garbageCollect().ok());
  const absl::StatusOr<state_machine::QueueMessage> second =
      nodeClient_->dequeue(*consumerHandle, "req-dequeue-slow-2");
  EXPECT_EQ(second.status().code(), absl::StatusCode::kNotFound)
      << (second.ok() ? second->message_id() : second.status().ToString());

  EXPECT_TRUE(
      nodeClient_
          ->ack(*consumerHandle, std::string(kMessageId1), "req-ack-slow")
          .ok());
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_managerUnaryRetriesTransientUnavailableResult) {
  const std::filesystem::path flakySocketPath = uniqueSocketPath("opnet_substrate_flaky_manager");
  std::filesystem::remove(flakySocketPath);
  FlakyManagerService flakyManager(/*unavailableCount=*/1);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + flakySocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&flakyManager);
  std::unique_ptr<::grpc::Server> flakyServer = builder.BuildAndStart();
  ASSERT_NE(flakyServer, nullptr);
  OpNetSubstrateManagerClient flakyClient("unix://" + flakySocketPath.string());
  const absl::Status status = flakyClient.createJobId(std::string(kJobId));
  EXPECT_TRUE(status.ok()) << status;
  flakyServer->Shutdown();
  std::filesystem::remove(flakySocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_nodeUnaryRetriesTransientUnavailableResult) {
  const std::filesystem::path flakySocketPath = uniqueSocketPath("opnet_substrate_flaky_node");
  std::filesystem::remove(flakySocketPath);
  FlakyNodeService flakyNode(/*unavailableCount=*/1);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + flakySocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&flakyNode);
  std::unique_ptr<::grpc::Server> flakyServer = builder.BuildAndStart();
  ASSERT_NE(flakyServer, nullptr);
  OpNetSubstrateNodeClient flakyClient("unix://" + flakySocketPath.string());
  const absl::StatusOr<std::string> producerHandle = flakyClient.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", std::string(kScriptedServiceBindToken));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  EXPECT_EQ(*producerHandle, "producer-handle");
  flakyServer->Shutdown();
  std::filesystem::remove(flakySocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_managerUnaryTriesOtherSeedTargetsWhenOriginalTargetIsDown) {
  const std::filesystem::path deadSocketPath =
      uniqueSocketPath("opnet_substrate_dead_manager");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_manager");
  std::filesystem::remove(deadSocketPath);
  std::filesystem::remove(liveSocketPath);
  FlakyManagerService liveManager(/*unavailableCount=*/0);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&liveManager);
  std::unique_ptr<::grpc::Server> liveServer = builder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateManagerClient failoverClient(
      "unix://" + deadSocketPath.string() + "," + "unix://" + liveSocketPath.string());
  const absl::Status status = failoverClient.createJobId(std::string(kJobId));
  EXPECT_TRUE(status.ok()) << status;

  liveServer->Shutdown();
  std::filesystem::remove(deadSocketPath);
  std::filesystem::remove(liveSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_managerUnaryTriesOtherSeedTargetsWhenFirstTargetSelfRedirects) {
  const std::filesystem::path selfRedirectSocketPath =
      uniqueSocketPath("opnet_substrate_self_redirect_manager");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_manager_self_redirect");
  std::filesystem::remove(selfRedirectSocketPath);
  std::filesystem::remove(liveSocketPath);
  SelfRedirectManagerService selfRedirectManager(
      "unix://" + selfRedirectSocketPath.string());
  FlakyManagerService liveManager(/*unavailableCount=*/0);

  ::grpc::ServerBuilder selfRedirectBuilder;
  selfRedirectBuilder.AddListeningPort(
      "unix://" + selfRedirectSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  selfRedirectBuilder.RegisterService(&selfRedirectManager);
  std::unique_ptr<::grpc::Server> selfRedirectServer =
      selfRedirectBuilder.BuildAndStart();
  ASSERT_NE(selfRedirectServer, nullptr);

  ::grpc::ServerBuilder liveBuilder;
  liveBuilder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  liveBuilder.RegisterService(&liveManager);
  std::unique_ptr<::grpc::Server> liveServer = liveBuilder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateManagerClient failoverClient(
      "unix://" + selfRedirectSocketPath.string() + "," +
      "unix://" + liveSocketPath.string());
  const absl::Status status = failoverClient.createJobId(std::string(kJobId));
  EXPECT_TRUE(status.ok()) << status;

  selfRedirectServer->Shutdown();
  liveServer->Shutdown();
  std::filesystem::remove(selfRedirectSocketPath);
  std::filesystem::remove(liveSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_nodeUnaryTriesOtherSeedTargetsWhenOriginalTargetIsDown) {
  const std::filesystem::path deadSocketPath =
      uniqueSocketPath("opnet_substrate_dead_node");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_node");
  std::filesystem::remove(deadSocketPath);
  std::filesystem::remove(liveSocketPath);
  FlakyNodeService liveNode(/*unavailableCount=*/0);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&liveNode);
  std::unique_ptr<::grpc::Server> liveServer = builder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateNodeClient failoverClient(
      "unix://" + deadSocketPath.string() + "," + "unix://" + liveSocketPath.string());
  const absl::StatusOr<std::string> producerHandle = failoverClient.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", std::string(kScriptedServiceBindToken));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  EXPECT_EQ(*producerHandle, "producer-handle");

  liveServer->Shutdown();
  std::filesystem::remove(deadSocketPath);
  std::filesystem::remove(liveSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_nodeUnaryTriesOtherSeedTargetsWhenFirstTargetSelfRedirects) {
  const std::filesystem::path selfRedirectSocketPath =
      uniqueSocketPath("opnet_substrate_self_redirect_node");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_node_self_redirect");
  std::filesystem::remove(selfRedirectSocketPath);
  std::filesystem::remove(liveSocketPath);
  SelfRedirectNodeService selfRedirectNode(
      "unix://" + selfRedirectSocketPath.string());
  FlakyNodeService liveNode(/*unavailableCount=*/0);

  ::grpc::ServerBuilder selfRedirectBuilder;
  selfRedirectBuilder.AddListeningPort(
      "unix://" + selfRedirectSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  selfRedirectBuilder.RegisterService(&selfRedirectNode);
  std::unique_ptr<::grpc::Server> selfRedirectServer =
      selfRedirectBuilder.BuildAndStart();
  ASSERT_NE(selfRedirectServer, nullptr);

  ::grpc::ServerBuilder liveBuilder;
  liveBuilder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  liveBuilder.RegisterService(&liveNode);
  std::unique_ptr<::grpc::Server> liveServer = liveBuilder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateNodeClient failoverClient(
      "unix://" + selfRedirectSocketPath.string() + "," +
      "unix://" + liveSocketPath.string());
  const absl::StatusOr<std::string> producerHandle = failoverClient.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", std::string(kScriptedServiceBindToken));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  EXPECT_EQ(*producerHandle, "producer-handle");

  selfRedirectServer->Shutdown();
  liveServer->Shutdown();
  std::filesystem::remove(selfRedirectSocketPath);
  std::filesystem::remove(liveSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_managerUnaryFailsAfterMajorityOfSeedTargetsAreUnreachable) {
  const std::filesystem::path deadSocketPath1 =
      uniqueSocketPath("opnet_substrate_dead_manager_1");
  const std::filesystem::path deadSocketPath2 =
      uniqueSocketPath("opnet_substrate_dead_manager_2");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_manager_majority");
  std::filesystem::remove(deadSocketPath1);
  std::filesystem::remove(deadSocketPath2);
  std::filesystem::remove(liveSocketPath);
  FlakyManagerService liveManager(/*unavailableCount=*/0);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&liveManager);
  std::unique_ptr<::grpc::Server> liveServer = builder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateManagerClient client(
      "unix://" + deadSocketPath1.string() + "," +
      "unix://" + deadSocketPath2.string() + "," +
      "unix://" + liveSocketPath.string());
  const absl::Status status = client.createJobId(std::string(kJobId));
  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable) << status;
  EXPECT_NE(
      std::string(status.message()).find("majority of targets"),
      std::string::npos)
      << status;

  liveServer->Shutdown();
  std::filesystem::remove(deadSocketPath1);
  std::filesystem::remove(deadSocketPath2);
  std::filesystem::remove(liveSocketPath);
}

TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_nodeUnaryFailsAfterMajorityOfSeedTargetsAreUnreachable) {
  const std::filesystem::path deadSocketPath1 =
      uniqueSocketPath("opnet_substrate_dead_node_1");
  const std::filesystem::path deadSocketPath2 =
      uniqueSocketPath("opnet_substrate_dead_node_2");
  const std::filesystem::path liveSocketPath =
      uniqueSocketPath("opnet_substrate_live_node_majority");
  std::filesystem::remove(deadSocketPath1);
  std::filesystem::remove(deadSocketPath2);
  std::filesystem::remove(liveSocketPath);
  FlakyNodeService liveNode(/*unavailableCount=*/0);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + liveSocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&liveNode);
  std::unique_ptr<::grpc::Server> liveServer = builder.BuildAndStart();
  ASSERT_NE(liveServer, nullptr);

  OpNetSubstrateNodeClient client(
      "unix://" + deadSocketPath1.string() + "," +
      "unix://" + deadSocketPath2.string() + "," +
      "unix://" + liveSocketPath.string());
  const absl::StatusOr<std::string> producerHandle = client.addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId), "producer-port", std::string(kScriptedServiceBindToken));
  ASSERT_FALSE(producerHandle.ok());
  EXPECT_EQ(producerHandle.status().code(), absl::StatusCode::kUnavailable)
      << producerHandle.status();
  EXPECT_NE(
      std::string(producerHandle.status().message()).find("majority of targets"),
      std::string::npos)
      << producerHandle.status();

  liveServer->Shutdown();
  std::filesystem::remove(deadSocketPath1);
  std::filesystem::remove(deadSocketPath2);
  std::filesystem::remove(liveSocketPath);
}

constexpr absl::string_view kHibernationId = "hibernation-h1";
constexpr absl::string_view kOtherHibernationId = "hibernation-h2";

// Substrate design §12 item 5: after SetMutationFence answers F, no command
// changes state. A mutation through the manager, a node unary and the data
// plane is refused UNAVAILABLE "fenced, retry after resume", and the applied
// state is byte-identical before and after.
TEST_F(OpNetSubstrateGrpcIntegrationTest, test_fencedMutationsChangeNoState) {
  const std::string producerHandle = createJobWithProducer();
  ASSERT_FALSE(producerHandle.empty());

  const OpNetSubstrateSetMutationFenceResponse fenced =
      setMutationFence(kHibernationId, 1);
  ASSERT_EQ(
      fenced.outcome_case(), OpNetSubstrateSetMutationFenceResponse::kResult);
  ASSERT_EQ(fenced.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << fenced.result().message();
  EXPECT_FALSE(fenced.replayed());
  EXPECT_EQ(
      fenced.fence_index(),
      static_cast<uint64_t>(executor_->appliedIndexInfo().lastAppliedIndex));
  // The fake executor's entries are in term 1.
  EXPECT_EQ(fenced.fence_term(), 1U);
  const std::string stateAtFence = appliedStateBytes();

  expectMutationsFenced(producerHandle);

  EXPECT_EQ(appliedStateBytes(), stateAtFence);
  // Reads are not fenced.
  const absl::StatusOr<OpNetSubstrateManagerClient::QueueEmptyResponse> empty =
      managerClient_->isQueueEmpty(
          buildQueueKey(), OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(empty.ok()) << empty.status();
  EXPECT_TRUE(empty->queueEmpty);
}

// Substrate design §14.1: the leader refuses those mutations at submission,
// before replication, so none of them reaches the log. The witness is state:
// the commit path applies to a copy of the fenced state with the fence
// cleared, so a mutation that reached the log would be applied there and
// change it. Entries that change nothing (a read's barrier) leave it as it
// was.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_fencedMutationsAreRefusedBeforeReplication) {
  const std::string producerHandle = createJobWithProducer();
  ASSERT_FALSE(producerHandle.empty());
  ASSERT_EQ(
      setMutationFence(kHibernationId, 1).result().code(),
      OPNET_SUBSTRATE_RESULT_CODE_OK);

  state_machine::DeterministicMultiQueueStateMachine unfencedWitness;
  {
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    ASSERT_TRUE(snapshot.ok()) << snapshot.status();
    ASSERT_TRUE(unfencedWitness.restoreSnapshot(**snapshot).ok());
    state_machine::MultiQueueCommand clear;
    clear.mutable_mutation_fence()->set_hibernation_id(
        std::string(kHibernationId));
    clear.mutable_mutation_fence()->set_generation(1);
    clear.mutable_mutation_fence()->set_mode(
        state_machine::MultiQueueMutationFenceCommand::CLEAR);
    ASSERT_TRUE(unfencedWitness.apply(clear, 0).ok());
    ASSERT_FALSE(unfencedWitness.appliedFence().has_value());
  }
  executor_->bindCommitApplyPath(
      adapter_->commandCodecForTest(), &unfencedWitness);
  // Rebinds the adapter's own state machine however the test exits, so the
  // executor never keeps a pointer to the destroyed local.
  const absl::Cleanup restoreCommitPath([this]() {
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
  });
  const std::string witnessBefore = stateBytes(unfencedWitness);
  const std::string stateAtFence = appliedStateBytes();

  expectMutationsFenced(producerHandle);

  EXPECT_EQ(stateBytes(unfencedWitness), witnessBefore)
      << "a fenced mutation reached the log";
  EXPECT_EQ(appliedStateBytes(), stateAtFence);
}

// A retried SET for the fenced (H, G) changes nothing and answers
// replayed=true with its own index F' >= F; SET of another pair is fenced.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_replayedSetMutationFenceAnswersItsOwnLaterIndex) {
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  const OpNetSubstrateSetMutationFenceResponse first =
      setMutationFence(kHibernationId, 1);
  ASSERT_EQ(first.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << first.result().message();
  EXPECT_FALSE(first.replayed());
  const std::string stateAtFence = appliedStateBytes();

  const OpNetSubstrateSetMutationFenceResponse replay =
      setMutationFence(kHibernationId, 1);
  ASSERT_EQ(replay.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << replay.result().message();
  EXPECT_TRUE(replay.replayed());
  EXPECT_GE(replay.fence_index(), first.fence_index());
  EXPECT_GT(replay.fence_index(), 0U);
  EXPECT_EQ(replay.fence_term(), 1U);
  EXPECT_EQ(appliedStateBytes(), stateAtFence);

  const OpNetSubstrateSetMutationFenceResponse otherPair =
      setMutationFence(kOtherHibernationId, 2);
  expectFencedResult(otherPair.result());
  EXPECT_EQ(otherPair.fence_index(), 0U);
  EXPECT_EQ(otherPair.fence_term(), 0U);
  EXPECT_EQ(appliedStateBytes(), stateAtFence);
}

// An abort before its fence applied: ClearMutationFence for G succeeds with
// no fence set, and a delayed SetMutationFence for that G is then refused.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_clearBeforeTheFenceRefusesTheDelayedSet) {
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());

  const OpNetSubstrateClearMutationFenceResponse aborted =
      clearMutationFence(kHibernationId, 1);
  ASSERT_EQ(
      aborted.outcome_case(),
      OpNetSubstrateClearMutationFenceResponse::kResult);
  ASSERT_EQ(aborted.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << aborted.result().message();
  EXPECT_FALSE(aborted.replayed());

  const OpNetSubstrateSetMutationFenceResponse delayed =
      setMutationFence(kHibernationId, 1);
  EXPECT_EQ(
      delayed.result().code(), OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION)
      << delayed.result().message();
  EXPECT_EQ(delayed.result().message().rfind("FENCE_GENERATION_STALE", 0), 0U)
      << delayed.result().message();
  EXPECT_EQ(delayed.fence_index(), 0U);
  EXPECT_EQ(delayed.fence_term(), 0U);

  // Nothing is fenced: a mutation applies.
  EXPECT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
}

// ClearMutationFence for the fenced pair resumes ingress; a repeat answers
// replayed=true; a CLEAR of another pair is refused while fenced.
TEST_F(OpNetSubstrateGrpcIntegrationTest, test_clearMutationFenceResumesIngress) {
  const std::string producerHandle = createJobWithProducer();
  ASSERT_FALSE(producerHandle.empty());
  ASSERT_EQ(
      setMutationFence(kHibernationId, 1).result().code(),
      OPNET_SUBSTRATE_RESULT_CODE_OK);
  expectMutationsFenced(producerHandle);

  const OpNetSubstrateClearMutationFenceResponse otherPair =
      clearMutationFence(kOtherHibernationId, 1);
  EXPECT_EQ(
      otherPair.result().code(),
      OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION)
      << otherPair.result().message();
  EXPECT_EQ(otherPair.result().message().rfind("FENCE_CLEAR_REFUSED", 0), 0U)
      << otherPair.result().message();
  EXPECT_EQ(otherPair.clear_index(), 0U);

  const OpNetSubstrateClearMutationFenceResponse resumed =
      clearMutationFence(kHibernationId, 1);
  ASSERT_EQ(resumed.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << resumed.result().message();
  EXPECT_FALSE(resumed.replayed());
  EXPECT_EQ(
      resumed.clear_index(),
      static_cast<uint64_t>(executor_->appliedIndexInfo().lastAppliedIndex));

  EXPECT_TRUE(
      managerClient_
          ->createQueue(buildReturnQueueKey(), kPendingAckMaxDurationMillis)
          .ok());
  EXPECT_TRUE(
      nodeClient_
          ->enqueue(
              producerHandle,
              buildMessage(std::string(kMessageId1), "after-resume"),
              "req-enqueue-after-resume")
          .ok());

  const OpNetSubstrateClearMutationFenceResponse repeated =
      clearMutationFence(kHibernationId, 1);
  ASSERT_EQ(repeated.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << repeated.result().message();
  EXPECT_TRUE(repeated.replayed());
  // Its own entry's index, after the mutations that followed the resume.
  EXPECT_EQ(
      repeated.clear_index(),
      static_cast<uint64_t>(executor_->appliedIndexInfo().lastAppliedIndex));
  EXPECT_GT(repeated.clear_index(), resumed.clear_index());
}

// Substrate design §8, §14.1: the C++ clients (OpNetSubstrateManagerClient,
// OpNetSubstrateNodeClient and the node stream client under it) return a
// MUTATION_FENCED refusal to the caller at once, with its message, instead of
// retrying. The commit path
// applies to a second, fenced state machine, so each attempt passes the
// adapter's submission check, reaches the log and is rejected there; the log
// therefore counts the attempts. One entry per call means no retry.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_clientsReturnAFencedRefusalWithoutRetrying) {
  const std::string producerHandle = createJobWithProducer();
  ASSERT_FALSE(producerHandle.empty());
  state_machine::DeterministicMultiQueueStateMachine fencedStateMachine;
  state_machine::MultiQueueCommand fenceCommand;
  fenceCommand.mutable_mutation_fence()->set_hibernation_id(
      std::string(kHibernationId));
  fenceCommand.mutable_mutation_fence()->set_generation(1);
  fenceCommand.mutable_mutation_fence()->set_mode(
      state_machine::MultiQueueMutationFenceCommand::SET);
  ASSERT_TRUE(fencedStateMachine.apply(fenceCommand, 0).ok());
  executor_->bindCommitApplyPath(
      adapter_->commandCodecForTest(), &fencedStateMachine);
  // Rebinds the adapter's own state machine however the test exits, so the
  // executor never keeps a pointer to the destroyed local.
  const absl::Cleanup restoreCommitPath([this]() {
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
  });

  size_t entries = executor_->replicatedCommands().size();
  const absl::Status managerStatus = managerClient_->createQueue(
      buildReturnQueueKey(), kPendingAckMaxDurationMillis);
  EXPECT_EQ(managerStatus.code(), absl::StatusCode::kUnavailable)
      << managerStatus;
  EXPECT_EQ(managerStatus.message(), state_machine::kMutationFencedMessage);
  EXPECT_EQ(executor_->replicatedCommands().size(), entries + 1);

  // The token first: GetNodeBindToken passes the read barrier, whose no-op
  // reaches the log too (it is not refused while fenced), so the count below
  // covers only the bind's attempts.
  const std::string consumerToken =
      bindToken(std::string(kConsumerNodeId1), std::string(kJobId));
  entries = executor_->replicatedCommands().size();
  const absl::StatusOr<std::string> consumerHandle = nodeClient_->addConsumer(
      std::string(kConsumerNodeId1),
      std::string(kJobId),
      std::string(kQueueId),
      "consumer-port",
      1,
      consumerToken);
  ASSERT_FALSE(consumerHandle.ok());
  EXPECT_EQ(consumerHandle.status().code(), absl::StatusCode::kUnavailable)
      << consumerHandle.status();
  EXPECT_EQ(
      consumerHandle.status().message(), state_machine::kMutationFencedMessage);
  EXPECT_EQ(executor_->replicatedCommands().size(), entries + 1);

  entries = executor_->replicatedCommands().size();
  const absl::Status enqueueStatus = nodeClient_->enqueue(
      producerHandle,
      buildMessage(std::string(kMessageId1), "fenced-payload"),
      "req-fenced-enqueue");
  EXPECT_EQ(enqueueStatus.code(), absl::StatusCode::kUnavailable)
      << enqueueStatus;
  EXPECT_EQ(enqueueStatus.message(), state_machine::kMutationFencedMessage);
  EXPECT_EQ(executor_->replicatedCommands().size(), entries + 1);
}

// The fence RPCs are leader-only writes: a follower redirects to the leader
// as it does for every other write, and a request with no reachable_address
// is refused at the transport.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_mutationFenceRpcsRedirectFromAFollower) {
  const std::filesystem::path followerSocketPath =
      uniqueSocketPath("opnet_substrate_fence_follower");
  std::filesystem::remove(followerSocketPath);
  const std::string followerTarget = "unix://" + followerSocketPath.string();
  const std::string leaderTarget = "unix:///fence-leader.sock";
  auto leaderTargets = std::make_shared<
      const std::unordered_map<std::string, std::string>>(
      std::unordered_map<std::string, std::string>{
          {"follower-alias", followerTarget},
          {"leader-alias", leaderTarget},
      });
  OpNetSubstrateManagerGrpcService followerService(
      adapter_.get(), leaderTargets);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(followerTarget, ::grpc::InsecureServerCredentials());
  builder.RegisterService(&followerService);
  std::unique_ptr<::grpc::Server> followerServer = builder.BuildAndStart();
  ASSERT_NE(followerServer, nullptr);
  executor_->setLeaderAddress("leader-alias");
  executor_->setLeader(false);

  std::unique_ptr<OpNetSubstrateManagerService::Stub> stub =
      OpNetSubstrateManagerService::NewStub(::grpc::CreateChannel(
          followerTarget, ::grpc::InsecureChannelCredentials()));
  {
    OpNetSubstrateSetMutationFenceRequest request;
    request.set_hibernation_id(std::string(kHibernationId));
    request.set_generation(1);
    request.set_reachable_address(followerTarget);
    OpNetSubstrateSetMutationFenceResponse response;
    ::grpc::ClientContext context;
    ASSERT_TRUE(stub->SetMutationFence(&context, request, &response).ok());
    ASSERT_EQ(
        response.outcome_case(),
        OpNetSubstrateSetMutationFenceResponse::kRedirect);
    EXPECT_EQ(response.redirect().target(), leaderTarget);
  }
  {
    OpNetSubstrateClearMutationFenceRequest request;
    request.set_hibernation_id(std::string(kHibernationId));
    request.set_generation(1);
    request.set_reachable_address(followerTarget);
    OpNetSubstrateClearMutationFenceResponse response;
    ::grpc::ClientContext context;
    ASSERT_TRUE(stub->ClearMutationFence(&context, request, &response).ok());
    ASSERT_EQ(
        response.outcome_case(),
        OpNetSubstrateClearMutationFenceResponse::kRedirect);
    EXPECT_EQ(response.redirect().target(), leaderTarget);
  }
  {
    OpNetSubstrateSetMutationFenceRequest request;
    request.set_hibernation_id(std::string(kHibernationId));
    request.set_generation(1);
    OpNetSubstrateSetMutationFenceResponse response;
    ::grpc::ClientContext context;
    const ::grpc::Status status =
        stub->SetMutationFence(&context, request, &response);
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
  }
  EXPECT_TRUE(executor_->replicatedCommands().empty());

  followerServer->Shutdown();
  std::filesystem::remove(followerSocketPath);
}

// Substrate design §5.3: the replica checkpoint RPCs need the replica's braft
// node, which the replica binary hands the service as a checkpointer. A node
// service without one (this fixture's, over a fake executor) refuses both
// rather than answering a checkpoint it did not take.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_replicaCheckpointRpcsAreUnimplementedWithoutACheckpointer) {
  std::unique_ptr<OpNetSubstrateNodeService::Stub> stub = newNodeStub();
  {
    OpNetSubstrateCheckpointReplicaRequest request;
    request.set_fence_index(1);
    OpNetSubstrateCheckpointReplicaResponse response;
    ::grpc::ClientContext context;
    const ::grpc::Status status =
        stub->CheckpointReplica(&context, request, &response);
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::UNIMPLEMENTED)
        << status.error_message();
    EXPECT_FALSE(response.fsync_complete());
  }
  {
    OpNetSubstrateGetReplicaStatusResponse response;
    ::grpc::ClientContext context;
    const ::grpc::Status status = stub->GetReplicaStatus(
        &context, OpNetSubstrateGetReplicaStatusRequest{}, &response);
    EXPECT_EQ(status.error_code(), ::grpc::StatusCode::UNIMPLEMENTED)
        << status.error_message();
  }
  EXPECT_TRUE(executor_->replicatedCommands().empty());
}

// Substrate design §7, the read invariant: the node service's stream guard
// serves a data-plane request only on a leader that has applied its term's
// first entry. A new leader still applying the previous leader's entries
// (braft's `is_leader()` already true) answers UNAVAILABLE without touching
// the log; a follower redirects every request, reads included.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_streamGuardServesOnlyALeaderThatHasAppliedItsTerm) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  const absl::StatusOr<std::string> producerHandle = nodeClient_->addProducer(
      std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
      "producer-port",
      bindToken(std::string(kProducerNodeId), std::string(kJobId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();

  const std::filesystem::path guardSocketPath =
      uniqueSocketPath("opnet_substrate_stream_guard");
  std::filesystem::remove(guardSocketPath);
  const std::string guardTarget = "unix://" + guardSocketPath.string();
  const std::string leaderTarget = "unix:///stream-guard-leader.sock";
  auto leaderTargets = std::make_shared<
      const std::unordered_map<std::string, std::string>>(
      std::unordered_map<std::string, std::string>{
          {"guard-alias", guardTarget},
          {"leader-alias", leaderTarget},
      });
  OpNetSubstrateNodeGrpcService guardService(adapter_.get(), leaderTargets);
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(guardTarget, ::grpc::InsecureServerCredentials());
  builder.RegisterService(&guardService);
  std::unique_ptr<::grpc::Server> guardServer = builder.BuildAndStart();
  ASSERT_NE(guardServer, nullptr);
  std::unique_ptr<OpNetSubstrateNodeService::Stub> nodeStub =
      OpNetSubstrateNodeService::NewStub(::grpc::CreateChannel(
          guardTarget, ::grpc::InsecureChannelCredentials()));
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<
      OpNetSubstrateDataPlaneRequest,
      OpNetSubstrateDataPlaneResponse>> stream =
      nodeStub->DataPlaneStream(&context);
  ASSERT_NE(stream, nullptr);
  OpNetSubstrateDataPlaneRequest hello;
  hello.set_request_id("guard-hello");
  hello.mutable_hello()->set_reachable_address(guardTarget);
  ASSERT_TRUE(stream->Write(hello));
  OpNetSubstrateDataPlaneResponse helloResponse;
  ASSERT_TRUE(stream->Read(&helloResponse));
  ASSERT_EQ(helloResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kHello);

  // Elected, but its leader start has not run.
  executor_->setLeaderAddress("leader-alias");
  executor_->setLeader(false);
  executor_->becomeLeaderBeforeLeaderStart();
  ASSERT_TRUE(adapter_->isLeader());
  const std::string stateBefore = replicatedStateDigest();
  ASSERT_EQ(trackedMessagesInQueue(queueKey), 0);
  OpNetSubstrateDataPlaneRequest enqueue;
  enqueue.set_request_id("guard-enqueue");
  enqueue.mutable_enqueue()->set_connection_id(*producerHandle);
  *enqueue.mutable_enqueue()->mutable_message() =
      buildMessage(std::string(kMessageId1), "payload");
  ASSERT_TRUE(stream->Write(enqueue));
  OpNetSubstrateDataPlaneResponse enqueueResponse;
  ASSERT_TRUE(stream->Read(&enqueueResponse));
  EXPECT_EQ(enqueueResponse.request_id(), "guard-enqueue");
  ASSERT_EQ(
      enqueueResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kResult)
      << enqueueResponse.DebugString();
  EXPECT_EQ(
      enqueueResponse.result().code(), OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE)
      << enqueueResponse.DebugString();
  // The message is not in the queue, and nothing else changed.
  EXPECT_EQ(trackedMessagesInQueue(queueKey), 0);
  EXPECT_EQ(replicatedStateDigest(), stateBefore);

  // A follower redirects a read to the leader.
  executor_->setLeader(false);
  OpNetSubstrateDataPlaneRequest resolve;
  resolve.set_request_id("guard-resolve");
  resolve.mutable_resolve_promise_node()->set_connection_id(*producerHandle);
  resolve.mutable_resolve_promise_node()->set_root_id(
      "70000000-0000-4000-8000-000000000001");
  ASSERT_TRUE(stream->Write(resolve));
  OpNetSubstrateDataPlaneResponse resolveResponse;
  ASSERT_TRUE(stream->Read(&resolveResponse));
  EXPECT_EQ(resolveResponse.request_id(), "guard-resolve");
  ASSERT_EQ(
      resolveResponse.outcome_case(), OpNetSubstrateDataPlaneResponse::kRedirect)
      << resolveResponse.DebugString();
  EXPECT_EQ(resolveResponse.redirect().target(), leaderTarget);
  EXPECT_EQ(replicatedStateDigest(), stateBefore);

  stream->WritesDone();
  OpNetSubstrateDataPlaneResponse ignoredResponse;
  while (stream->Read(&ignoredResponse)) {
  }
  EXPECT_TRUE(stream->Finish().ok());
  guardServer->Shutdown();
  std::filesystem::remove(guardSocketPath);
}

// Substrate design §7: every read is linearizable. A LOCAL read (the removed
// value 1) is refused; UNSPECIFIED reads linearizably.
TEST_F(
    OpNetSubstrateGrpcIntegrationTest,
    test_queueReadsRefuseLocalConsistency) {
  const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  constexpr auto kRemovedLocal = static_cast<OpNetSubstrateReadConsistency>(1);
  EXPECT_EQ(
      managerClient_->getQueueStats(queueKey, kRemovedLocal).status().code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      managerClient_->isQueueEmpty(queueKey, kRemovedLocal).status().code(),
      absl::StatusCode::kInvalidArgument);
  const absl::StatusOr<OpNetSubstrateManagerClient::QueueEmptyResponse> empty =
      managerClient_->isQueueEmpty(
          queueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_UNSPECIFIED);
  ASSERT_TRUE(empty.ok()) << empty.status();
  EXPECT_TRUE(empty->queueEmpty);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
