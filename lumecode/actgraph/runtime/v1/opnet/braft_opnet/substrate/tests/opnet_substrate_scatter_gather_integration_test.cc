#include <grpcpp/grpcpp.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>
#include <thread>
#include <unistd.h>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

// Scripted node services check no token; a well-formed one stands in.
constexpr absl::string_view kScriptedServiceBindToken =
    "opnb1_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";


constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-000000000001";
constexpr absl::string_view kNodeId = "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kScattererId = "35000000-0000-4000-8000-000000000001";
constexpr absl::string_view kGathererId = "36000000-0000-4000-8000-000000000001";
constexpr absl::string_view kScatterMasterMessageId =
    "40000000-0000-4000-8000-000000000010";
constexpr absl::string_view kScatterLeftMessageId =
    "40000000-0000-4000-8000-000000000011";
constexpr absl::string_view kScatterRightMessageId =
    "40000000-0000-4000-8000-000000000012";
constexpr absl::string_view kReplayMessageId =
    "40000000-0000-4000-8000-000000000013";
constexpr absl::string_view kFlakyScattererHandle =
    "50000000-0000-4000-8000-000000000001";
constexpr absl::string_view kFlakyGathererHandle =
    "50000000-0000-4000-8000-000000000002";
constexpr absl::string_view kFlakyGathererConsumerHandle =
    "50000000-0000-4000-8000-000000000003";

std::filesystem::path uniqueSocketPath(const absl::string_view prefix) {
  return
      std::filesystem::temp_directory_path() /
      (std::string(prefix) + "_" + std::to_string(::getpid()) + ".sock");
}

state_machine::QueueMessage buildMessage(
    const std::string& messageId,
    const std::string& payload) {
  state_machine::QueueMessage message;
  message.set_message_id(messageId);
  message.set_payload(payload);
  return message;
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

state_machine::MultiQueueQueueKey buildQueueKey() {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(std::string(kQueueId));
  return queueKey;
}

class FlakyScatterGatherManagerService final : public OpNetSubstrateManagerService::Service {
 public:
  explicit FlakyScatterGatherManagerService(int unavailableCount)
      : unavailableCount_(unavailableCount) {}

  ::grpc::Status CreateGatherer(
      ::grpc::ServerContext*,
      const OpNetSubstrateCreateGathererRequest*,
      OpNetSubstrateCreateGathererResponse* response) override {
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

  ::grpc::Status CreateScatterer(
      ::grpc::ServerContext*,
      const OpNetSubstrateCreateScattererRequest*,
      OpNetSubstrateCreateScattererResponse* response) override {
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

class FlakyScatterGatherNodeService final : public OpNetSubstrateNodeService::Service {
 public:
  explicit FlakyScatterGatherNodeService(int unavailableCount)
      : unavailableCount_(unavailableCount) {}

  ::grpc::Status AddScatterer(
      ::grpc::ServerContext*,
      const OpNetSubstrateAddScattererRequest*,
      OpNetSubstrateAddScattererResponse* response) override {
    if (unavailableCount_ > 0) {
      --unavailableCount_;
      response->mutable_result()->set_code(
          OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE);
      response->mutable_result()->set_message("transient unavailable");
      return ::grpc::Status::OK;
    }
    response->mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
    response->mutable_result()->set_message("ok");
    response->set_connection_id(std::string(kFlakyScattererHandle));
    return ::grpc::Status::OK;
  }

  ::grpc::Status AddGatherer(
      ::grpc::ServerContext*,
      const OpNetSubstrateAddGathererRequest*,
      OpNetSubstrateAddGathererResponse* response) override {
    if (unavailableCount_ > 0) {
      --unavailableCount_;
      response->mutable_result()->set_code(
          OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE);
      response->mutable_result()->set_message("transient unavailable");
      return ::grpc::Status::OK;
    }
    response->mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
    response->mutable_result()->set_message("ok");
    response->set_consumer_handle(std::string(kFlakyGathererConsumerHandle));
    return ::grpc::Status::OK;
  }

 private:
  int unavailableCount_;
};

class OpNetSubstrateScatterGatherIntegrationTest : public ::testing::Test {
 protected:
  struct ScatterGatherHandles {
    std::string scattererConnectionId;
    std::string gathererHandle;
    std::string workerProducerHandle;
  };

  void SetUp() override {
    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_scatter_gather_test_" + std::to_string(::getpid()) + "_" +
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
  }

  void setupScatterGather(
      const bool useGathererSubportBindings,
      ScatterGatherHandles* handles) {
    ASSERT_NE(handles, nullptr);
    ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
    ASSERT_TRUE(
        managerClient_
            ->createNodeId(std::string(kNodeId), std::string(kJobId))
            .ok());

    const std::string gathererHandle = absl::StrCat(kJobId, "/", kGathererId);

    if (!useGathererSubportBindings) {
      ASSERT_TRUE(
          managerClient_
              ->createQueue(buildQueueKey(), kPendingAckMaxDurationMillis)
              .ok());
      const absl::StatusOr<std::string> workerProducerHandle =
          nodeClient_->addProducer(
              std::string(kNodeId),
              std::string(kJobId),
              std::string(kQueueId),
              "worker-out",
              bindToken(std::string(kNodeId), std::string(kJobId)));
      ASSERT_TRUE(workerProducerHandle.ok()) << workerProducerHandle.status();
      handles->workerProducerHandle = *workerProducerHandle;
    }

    google::protobuf::RepeatedPtrField<std::string> gathererSubports;
    gathererSubports.Add("left");
    gathererSubports.Add("right");
    ASSERT_TRUE(
        managerClient_
            ->createGatherer(
                buildGathererKey(),
                gathererSubports,
                /*defaultTimeoutMillis=*/5000,
                kPendingAckMaxDurationMillis)
            .ok());

    google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
        scatterBindings;
    state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(
        useGathererSubportBindings ? absl::StrCat(gathererHandle, "/left")
                                  : handles->workerProducerHandle);
    state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(
        useGathererSubportBindings ? absl::StrCat(gathererHandle, "/right")
                                  : handles->workerProducerHandle);
    ASSERT_TRUE(
        managerClient_
            ->createScatterer(
                buildScattererKey(),
                buildGathererKey(),
                scatterBindings,
                /*defaultTimeoutMillis=*/5000)
            .ok());

    const absl::StatusOr<std::string> scattererConnectionId =
        nodeClient_->addScatterer(
            std::string(kNodeId),
            std::string(kJobId),
            std::string(kScattererId),
            "scatter-port",
            bindToken(std::string(kNodeId), std::string(kJobId)));
    ASSERT_TRUE(scattererConnectionId.ok()) << scattererConnectionId.status();
    handles->scattererConnectionId = *scattererConnectionId;

    const absl::StatusOr<std::string> gathererConsumerHandle = nodeClient_->addGatherer(
        std::string(kNodeId),
        std::string(kJobId),
        std::string(kGathererId),
        "gather-port",
        1,
        bindToken(std::string(kNodeId), std::string(kJobId)));
    ASSERT_TRUE(gathererConsumerHandle.ok()) << gathererConsumerHandle.status();
    handles->gathererHandle = *gathererConsumerHandle;
  }

  void fillScatterSubportMessages(
      google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>*
          subportMessages) const {
    ASSERT_NE(subportMessages, nullptr);
    subportMessages->Clear();
    OpNetSubstrateScatterSubportMessage* left = subportMessages->Add();
    left->set_subport_name("left");
    *left->mutable_message() =
        buildMessage(std::string(kScatterLeftMessageId), "left-payload");
    OpNetSubstrateScatterSubportMessage* right = subportMessages->Add();
    right->set_subport_name("right");
    *right->mutable_message() =
        buildMessage(std::string(kScatterRightMessageId), "right-payload");
  }

  state_machine::QueueMessage buildMasterMessageContext() const {
    return buildMessage(std::string(kScatterMasterMessageId), "master");
  }

  // The node bind token every bind presents (substrate design §16), from the
  // substrate manager as the OpNet manager fetches it.
  std::string bindToken(const std::string& nodeId, const std::string& jobId) {
    const absl::StatusOr<std::string> token =
        managerClient_->getNodeBindToken(jobId, nodeId);
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  std::filesystem::path socketPath_;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
};

TEST_F(
    OpNetSubstrateScatterGatherIntegrationTest,
    test_completedChildReplayIsRecognized) {
  ScatterGatherHandles handles;
  setupScatterGather(/*useGathererSubportBindings=*/true, &handles);
  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      subportMessages;
  fillScatterSubportMessages(&subportMessages);

  ASSERT_TRUE(
      adapter_
          ->scatter(
              handles.scattererConnectionId,
              subportMessages,
              buildMasterMessageContext(),
              /*timeoutMillisOverride=*/100)
          .ok());
  ASSERT_TRUE(adapter_->gather(handles.gathererHandle).ok());

  state_machine::QueueMessage replayMessage =
      buildMessage(std::string(kScatterLeftMessageId), "duplicate-replay");
  replayMessage.set_trace_id(std::string(kScatterLeftMessageId));
  const absl::StatusOr<std::string> gathererSubportProducerHandle =
      nodeClient_->addProducer(
          std::string(kNodeId),
          std::string(kJobId),
          absl::StrCat(kJobId, "/", kGathererId, "/left"),
          "gather-replay-left",
          bindToken(std::string(kNodeId), std::string(kJobId)));
  ASSERT_TRUE(gathererSubportProducerHandle.ok())
      << gathererSubportProducerHandle.status();
  const absl::Status replayStatus = nodeClient_->enqueue(
      *gathererSubportProducerHandle, replayMessage, "completed-replay");
  EXPECT_EQ(replayStatus.code(), absl::StatusCode::kAlreadyExists)
      << replayStatus;
}

TEST_F(
    OpNetSubstrateScatterGatherIntegrationTest,
    test_partialCompletionTimeoutGarbageCollectsGathererTickets) {
  ScatterGatherHandles handles;
  setupScatterGather(/*useGathererSubportBindings=*/false, &handles);
  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      subportMessages;
  fillScatterSubportMessages(&subportMessages);

  ASSERT_TRUE(
      adapter_
          ->scatter(
              handles.scattererConnectionId,
              subportMessages,
              buildMasterMessageContext(),
              /*timeoutMillisOverride=*/10)
          .ok());

  std::this_thread::sleep_for(std::chrono::milliseconds(50));
  ASSERT_TRUE(adapter_->garbageCollect().ok());

  state_machine::QueueMessage lateReplayMessage =
      buildMessage(std::string(kReplayMessageId), "late-replay");
  lateReplayMessage.set_trace_id(std::string(kScatterLeftMessageId));
  const absl::StatusOr<std::string> gathererSubportProducerHandle =
      nodeClient_->addProducer(
          std::string(kNodeId),
          std::string(kJobId),
          absl::StrCat(kJobId, "/", kGathererId, "/left"),
          "gather-timeout-replay-left",
          bindToken(std::string(kNodeId), std::string(kJobId)));
  ASSERT_TRUE(gathererSubportProducerHandle.ok())
      << gathererSubportProducerHandle.status();
  const absl::Status lateReplayStatus = nodeClient_->enqueue(
      *gathererSubportProducerHandle, lateReplayMessage, "expired-replay");
  EXPECT_EQ(lateReplayStatus.code(), absl::StatusCode::kDeadlineExceeded)
      << lateReplayStatus;

  const OpNetSubstrateStateMachineAdapter::ScatterGatherTelemetrySnapshot telemetry =
      adapter_->scatterGatherTelemetrySnapshotForTest();
  EXPECT_GT(telemetry.gathererTicketExpiredCount, 0);
}

TEST_F(
    OpNetSubstrateScatterGatherIntegrationTest,
    test_managerAndNodeClientsRetryTransientUnavailableForScatterGatherLifecycle) {
  const std::filesystem::path flakySocketPath =
      uniqueSocketPath("opnet_substrate_flaky_scatter_gather");
  std::filesystem::remove(flakySocketPath);

  FlakyScatterGatherManagerService flakyManager(/*unavailableCount=*/2);
  FlakyScatterGatherNodeService flakyNode(/*unavailableCount=*/2);

  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(
      "unix://" + flakySocketPath.string(),
      ::grpc::InsecureServerCredentials());
  builder.RegisterService(&flakyManager);
  builder.RegisterService(&flakyNode);
  std::unique_ptr<::grpc::Server> flakyServer = builder.BuildAndStart();
  ASSERT_NE(flakyServer, nullptr);

  OpNetSubstrateManagerClient flakyManagerClient(
      "unix://" + flakySocketPath.string());
  OpNetSubstrateNodeClient flakyNodeClient(
      "unix://" + flakySocketPath.string());

  google::protobuf::RepeatedPtrField<std::string> gathererSubports;
  gathererSubports.Add("left");
  gathererSubports.Add("right");
  EXPECT_TRUE(
      flakyManagerClient
          .createGatherer(
              buildGathererKey(),
              gathererSubports,
              /*defaultTimeoutMillis=*/5000,
              kPendingAckMaxDurationMillis)
          .ok());

  google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
      scatterBindings;
  state_machine::MultiQueueScatterSubportBinding* leftBinding = scatterBindings.Add();
  leftBinding->set_subport_name("left");
  leftBinding->set_child_link_ref("worker-left");
  state_machine::MultiQueueScatterSubportBinding* rightBinding = scatterBindings.Add();
  rightBinding->set_subport_name("right");
  rightBinding->set_child_link_ref("worker-right");
  EXPECT_TRUE(
      flakyManagerClient
          .createScatterer(
              buildScattererKey(),
              buildGathererKey(),
              scatterBindings,
              /*defaultTimeoutMillis=*/5000)
          .ok());

  const absl::StatusOr<std::string> scattererConnectionId =
      flakyNodeClient.addScatterer(
          std::string(kNodeId),
          std::string(kJobId),
          std::string(kScattererId),
          "scatter-port",
          std::string(kScriptedServiceBindToken));
  ASSERT_TRUE(scattererConnectionId.ok()) << scattererConnectionId.status();
  EXPECT_EQ(*scattererConnectionId, std::string(kFlakyScattererHandle));

  const absl::StatusOr<std::string> gathererHandle = flakyNodeClient.addGatherer(
      std::string(kNodeId),
      std::string(kJobId),
      std::string(kGathererId),
      "gather-port",
      1,
      std::string(kScriptedServiceBindToken));
  ASSERT_TRUE(gathererHandle.ok()) << gathererHandle.status();
  EXPECT_EQ(*gathererHandle, std::string(kFlakyGathererConsumerHandle));

  flakyServer->Shutdown();
  std::filesystem::remove(flakySocketPath);
}

TEST_F(
    OpNetSubstrateScatterGatherIntegrationTest,
    test_scatterChildWithPastDeadlineIsNeverDelivered) {
  // One subport, as the sync client scatters: the child goes to a worker queue.
  ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient_
          ->createQueue(buildQueueKey(), kPendingAckMaxDurationMillis)
          .ok());
  const absl::StatusOr<std::string> workerProducerHandle =
      nodeClient_->addProducer(
          std::string(kNodeId),
          std::string(kJobId),
          std::string(kQueueId),
          "worker-in",
          bindToken(std::string(kNodeId), std::string(kJobId)));
  ASSERT_TRUE(workerProducerHandle.ok()) << workerProducerHandle.status();
  const absl::StatusOr<std::string> workerConsumerHandle =
      nodeClient_->addConsumer(
          std::string(kNodeId),
          std::string(kJobId),
          std::string(kQueueId),
          "worker-consumer",
          1,
          bindToken(std::string(kNodeId), std::string(kJobId)));
  ASSERT_TRUE(workerConsumerHandle.ok()) << workerConsumerHandle.status();

  google::protobuf::RepeatedPtrField<std::string> gathererSubports;
  gathererSubports.Add("request");
  ASSERT_TRUE(
      managerClient_
          ->createGatherer(
              buildGathererKey(),
              gathererSubports,
              /*defaultTimeoutMillis=*/5000,
              kPendingAckMaxDurationMillis)
          .ok());
  google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
      scatterBindings;
  state_machine::MultiQueueScatterSubportBinding* binding = scatterBindings.Add();
  binding->set_subport_name("request");
  binding->set_child_link_ref(*workerProducerHandle);
  ASSERT_TRUE(
      managerClient_
          ->createScatterer(
              buildScattererKey(),
              buildGathererKey(),
              scatterBindings,
              /*defaultTimeoutMillis=*/5000)
          .ok());
  const absl::StatusOr<std::string> scattererConnectionId =
      nodeClient_->addScatterer(
          std::string(kNodeId),
          std::string(kJobId),
          std::string(kScattererId),
          "scatter-port",
          bindToken(std::string(kNodeId), std::string(kJobId)));
  ASSERT_TRUE(scattererConnectionId.ok()) << scattererConnectionId.status();

  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      subportMessages;
  OpNetSubstrateScatterSubportMessage* child = subportMessages.Add();
  child->set_subport_name("request");
  *child->mutable_message() =
      buildMessage(std::string(kScatterLeftMessageId), "expired-request");
  child->mutable_message()->set_deadline_unix_micros(1);
  state_machine::QueueMessage masterMessageContext =
      buildMasterMessageContext();
  masterMessageContext.set_deadline_unix_micros(1);
  ASSERT_TRUE(
      adapter_
          ->scatter(
              *scattererConnectionId,
              subportMessages,
              masterMessageContext,
              /*timeoutMillisOverride=*/5000)
          .ok());

  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      nodeClient_->dequeue(*workerConsumerHandle, "req-dequeue-expired-child");
  EXPECT_EQ(dequeued.status().code(), absl::StatusCode::kNotFound)
      << (dequeued.ok() ? dequeued->message_id() : dequeued.status().ToString());

  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          buildQueueKey(), OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.ready_count(), 0);
  EXPECT_EQ(stats->queueStats.expired_drop_count(), 1);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
