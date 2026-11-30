// Node bind tokens and cross-operator call operations over the substrate gRPC
// services (substrate design §5.2, §8, §12 item 6, §15.1, §16). The adapter,
// state machine, crypto, gRPC services, and clients are the real ones; only
// Raft replication is the in-process fake.

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/globals.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/determinism_digest.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using state_machine::MultiQueuePromiseCallDelivery;
using state_machine::MultiQueuePromiseResult;
using state_machine::PromiseArena;
using state_machine::PromiseNamespaceKey;
using state_machine::QueueMessage;

constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kOtherJobId = "10000000-0000-4000-8000-0000000000a2";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kNodeId = "30000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kOtherNodeId = "30000000-0000-4000-8000-0000000000a2";
constexpr absl::string_view kOtherJobNodeId =
    "30000000-0000-4000-8000-0000000000b1";
constexpr absl::string_view kUnknownNodeId =
    "30000000-0000-4000-8000-0000000000ff";
constexpr absl::string_view kScattererId = "35000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kGathererId = "36000000-0000-4000-8000-0000000000a1";
constexpr absl::string_view kMessageId = "40000000-0000-4000-8000-0000000000a1";

// The call graph: the caller namespace calls the callee's SERVICE port.
constexpr absl::string_view kCallerNodeId =
    "30000000-0000-4000-8000-0000000000c1";
constexpr absl::string_view kCalleeNodeId =
    "30000000-0000-4000-8000-0000000000c2";
constexpr absl::string_view kCallerNamespaceId =
    "50000000-0000-4000-8000-0000000000c1";
constexpr absl::string_view kCalleeNamespaceId =
    "50000000-0000-4000-8000-0000000000c2";
constexpr absl::string_view kCallLink = "caller.ask->callee.svc";
constexpr absl::string_view kServicePort = "svc";
constexpr absl::string_view kCallPort = "ask";

// A well-formed token no node holds.
constexpr absl::string_view kForgedToken =
    "opnb1_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";

// Every absl log line the process writes while the sink is registered.
class CapturingLogSink final : public absl::LogSink {
 public:
  void Send(const absl::LogEntry& entry) override {
    std::lock_guard<std::mutex> lock(mutex_);
    messages_.emplace_back(entry.text_message());
  }

  std::vector<std::string> messages() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return messages_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> messages_;
};

// Forwards to the adapter's state machine, applying `lateEntries` first when
// the next read barrier applies: entries committed before the barrier that
// this replica had not applied yet, as braft would apply them in log order.
class LateEntriesStateMachine final
    : public lumesof::braft_utils::IDeterministicStateMachine {
 public:
  explicit LateEntriesStateMachine(
      lumesof::braft_utils::IDeterministicStateMachine* target)
      : target_(target) {}

  void setLateEntries(std::vector<state_machine::MultiQueueCommand> entries) {
    lateEntries_ = std::move(entries);
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t logIndex) override {
    const auto* typed =
        dynamic_cast<const state_machine::MultiQueueCommand*>(&command);
    if (typed != nullptr && typed->has_read_barrier() && !lateEntries_.empty()) {
      std::vector<state_machine::MultiQueueCommand> entries =
          std::move(lateEntries_);
      lateEntries_.clear();
      for (const state_machine::MultiQueueCommand& entry : entries) {
        absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applied =
            target_->apply(entry, logIndex);
        if (!applied.ok()) {
          return applied.status();
        }
      }
    }
    return target_->apply(command, logIndex);
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    return target_->buildSnapshot();
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildReadSnapshot()
      const override {
    return target_->buildReadSnapshot();
  }

  bool readSnapshotsAreAtomicWithApply() const override {
    return target_->readSnapshotsAreAtomicWithApply();
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    return target_->restoreSnapshot(snapshot);
  }

 private:
  lumesof::braft_utils::IDeterministicStateMachine* target_;
  std::vector<state_machine::MultiQueueCommand> lateEntries_;
};

class OpNetSubstrateBindTokenAndCallIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousDequeueLongPollTimeoutMillis_ =
        FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    previousMaxOutstandingCalls_ =
        FLAGS_braft_opnet_state_machine_promise_max_outstanding_calls_per_namespace;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 5000;
    // The adapter's VLOG sites are part of the log sweep (substrate design
    // §16); the BUILD target turns the conditional log on for the same reason.
    previousVLogLevel_ = absl::SetGlobalVLogLevel(1);
    absl::AddLogSink(&logSink_);

    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_bind_token_test_" + std::to_string(::getpid()) + "_" +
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
        target(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(target());
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(target());

    for (const absl::string_view jobId : {kJobId, kOtherJobId}) {
      ASSERT_TRUE(managerClient_->createJobId(std::string(jobId)).ok());
    }
    for (const absl::string_view nodeId :
         {kNodeId, kOtherNodeId, kCallerNodeId, kCalleeNodeId}) {
      ASSERT_TRUE(
          managerClient_->createNodeId(std::string(nodeId), std::string(kJobId))
              .ok());
    }
    ASSERT_TRUE(managerClient_
                    ->createNodeId(
                        std::string(kOtherJobNodeId), std::string(kOtherJobId))
                    .ok());
  }

  void TearDown() override {
    nodeClient_.reset();
    managerClient_.reset();
    if (server_ != nullptr) {
      server_->Shutdown();
      server_.reset();
    }
    nodeService_.reset();
    managerService_.reset();
    if (adapter_ != nullptr) {
      EXPECT_TRUE(adapter_->stop().ok());
      adapter_.reset();
    }
    std::filesystem::remove(socketPath_);
    absl::RemoveLogSink(&logSink_);
    absl::SetGlobalVLogLevel(previousVLogLevel_);
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis =
        previousDequeueLongPollTimeoutMillis_;
    FLAGS_braft_opnet_state_machine_promise_max_outstanding_calls_per_namespace =
        previousMaxOutstandingCalls_;
  }

  std::string target() const { return "unix://" + socketPath_.string(); }

  // A digest of the replicated state: the state machine's full snapshot
  // (every job, node, queue, connection, scatterer, gatherer, Promise root and
  // KV store), which holds no log or applied index. Two digests are equal
  // exactly when the content is.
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

  // The connections `nodeId` holds, read back from the replicated state.
  std::vector<state_machine::MultiQueueConnectionBinding> connectionsOfNode(
      absl::string_view nodeId) const {
    std::vector<state_machine::MultiQueueConnectionBinding> connections;
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        adapter_->stateMachineForTest()->buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    const auto* state = snapshot.ok()
        ? dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
              snapshot->get())
        : nullptr;
    if (state == nullptr) {
      ADD_FAILURE() << "expected a MultiQueueSnapshotState";
      return connections;
    }
    for (const state_machine::MultiQueueConnectionBinding& connection :
         state->connections_sorted_by_connection_id()) {
      if (connection.node_id() == nodeId) {
        connections.push_back(connection);
      }
    }
    return connections;
  }

  std::string tokenFor(absl::string_view jobId, absl::string_view nodeId) {
    const absl::StatusOr<std::string> token = managerClient_->getNodeBindToken(
        std::string(jobId), std::string(nodeId));
    EXPECT_TRUE(token.ok()) << token.status();
    if (!token.ok()) {
      return "";
    }
    secrets_.push_back(*token);
    return *token;
  }

  // The token derived straight from the job key in replicated state, to
  // check the RPC against the K1 derivation.
  std::string derivedTokenFor(absl::string_view jobId, absl::string_view nodeId) {
    absl::StatusOr<std::string> key =
        adapter_->stateMachineForTest()->getConnectionIdKey(jobId);
    EXPECT_TRUE(key.ok()) << key.status();
    if (!key.ok()) {
      return "";
    }
    const absl::StatusOr<std::string> token =
        deriveNodeBindToken(*key, jobId, nodeId);
    EXPECT_TRUE(token.ok()) << token.status();
    return token.ok() ? *token : "";
  }

  void createQueue() {
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(std::string(kJobId));
    queueKey.set_queue_id(std::string(kQueueId));
    ASSERT_TRUE(
        managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  }

  // A gatherer with one subport and a scatterer whose subport targets it, so
  // AddScatterer and AddGatherer have something to bind to.
  void createScatterGather() {
    state_machine::MultiQueueGathererKey gathererKey;
    gathererKey.set_job_id(std::string(kJobId));
    gathererKey.set_gatherer_id(std::string(kGathererId));
    google::protobuf::RepeatedPtrField<std::string> subports;
    subports.Add("only");
    ASSERT_TRUE(managerClient_
                    ->createGatherer(
                        gathererKey,
                        subports,
                        /*defaultTimeoutMillis=*/5000,
                        kPendingAckMaxDurationMillis)
                    .ok());
    state_machine::MultiQueueScattererKey scattererKey;
    scattererKey.set_job_id(std::string(kJobId));
    scattererKey.set_scatterer_id(std::string(kScattererId));
    google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
        bindings;
    state_machine::MultiQueueScatterSubportBinding* binding = bindings.Add();
    binding->set_subport_name("only");
    binding->set_child_link_ref(absl::StrCat(kJobId, "/", kGathererId, "/only"));
    ASSERT_TRUE(managerClient_
                    ->createScatterer(
                        scattererKey,
                        gathererKey,
                        bindings,
                        /*defaultTimeoutMillis=*/5000)
                    .ok());
  }

  // The four bind RPCs for `nodeId` in `jobId`, each presenting `token`.
  struct BindOutcomes {
    absl::StatusOr<std::string> producer;
    absl::StatusOr<std::string> consumer;
    absl::StatusOr<std::string> scatterer;
    absl::StatusOr<std::string> gatherer;
  };

  BindOutcomes bindAll(
      absl::string_view jobId,
      absl::string_view nodeId,
      const std::string& token) {
    BindOutcomes outcomes{
        .producer = nodeClient_->addProducer(
            std::string(nodeId),
            std::string(jobId),
            std::string(kQueueId),
            "out",
            token),
        .consumer = nodeClient_->addConsumer(
            std::string(nodeId),
            std::string(jobId),
            std::string(kQueueId),
            "in",
            1,
            token),
        .scatterer = nodeClient_->addScatterer(
            std::string(nodeId),
            std::string(jobId),
            std::string(kScattererId),
            "scatter",
            token),
        .gatherer = nodeClient_->addGatherer(
            std::string(nodeId),
            std::string(jobId),
            std::string(kGathererId),
            "gather",
            1,
            token),
    };
    for (const absl::StatusOr<std::string>* outcome :
         {&outcomes.producer, &outcomes.consumer, &outcomes.scatterer,
          &outcomes.gatherer}) {
      if (outcome->ok()) {
        secrets_.push_back(**outcome);
      }
    }
    return outcomes;
  }

  void expectAllRefused(const BindOutcomes& outcomes, absl::StatusCode code) {
    for (const absl::StatusOr<std::string>* outcome :
         {&outcomes.producer, &outcomes.consumer, &outcomes.scatterer,
          &outcomes.gatherer}) {
      ASSERT_FALSE(outcome->ok());
      EXPECT_EQ(outcome->status().code(), code) << outcome->status();
    }
  }

  // The caller and callee namespaces and the call link between them.
  // Returns the call queue id.
  std::string createCallGraph() {
    for (const auto& [namespaceId, nodeId] :
         {std::pair{kCallerNamespaceId, kCallerNodeId},
          std::pair{kCalleeNamespaceId, kCalleeNodeId}}) {
      const absl::StatusOr<std::string> taskQueueId =
          managerClient_->createPromiseNamespace(
              std::string(kJobId),
              std::string(namespaceId),
              {std::string(nodeId)},
              kPendingAckMaxDurationMillis);
      EXPECT_TRUE(taskQueueId.ok()) << taskQueueId.status();
    }
    const absl::Status registered = managerClient_->registerCallLink(
        std::string(kJobId),
        std::string(kCallLink),
        std::string(kCalleeNamespaceId),
        std::string(kServicePort),
        {std::string(kCallerNamespaceId)},
        kPendingAckMaxDurationMillis);
    EXPECT_TRUE(registered.ok()) << registered;
    return PromiseArena::callQueueIdFor(
        PromiseNamespaceKey{
            .jobId = std::string(kJobId),
            .namespaceId = std::string(kCalleeNamespaceId),
        },
        kServicePort);
  }

  // The caller's CALL producer and the callee's SERVICE consumer on the call
  // queue, bound with each node's token.
  std::pair<std::string, std::string> bindCallPorts(const std::string& callQueueId) {
    const absl::StatusOr<std::string> callProducer = nodeClient_->addProducer(
        std::string(kCallerNodeId),
        std::string(kJobId),
        callQueueId,
        std::string(kCallPort),
        tokenFor(kJobId, kCallerNodeId));
    EXPECT_TRUE(callProducer.ok()) << callProducer.status();
    const absl::StatusOr<std::string> serviceConsumer = nodeClient_->addConsumer(
        std::string(kCalleeNodeId),
        std::string(kJobId),
        callQueueId,
        std::string(kServicePort),
        2,
        tokenFor(kJobId, kCalleeNodeId));
    EXPECT_TRUE(serviceConsumer.ok()) << serviceConsumer.status();
    if (!callProducer.ok() || !serviceConsumer.ok()) {
      return {"", ""};
    }
    secrets_.push_back(*callProducer);
    secrets_.push_back(*serviceConsumer);
    return {*callProducer, *serviceConsumer};
  }

  absl::StatusOr<MultiQueuePromiseResult> createCall(
      const std::string& connectionId,
      absl::string_view activationId,
      uint32_t ordinal,
      absl::string_view request) {
    OpNetSubstrateCreateCallRequest createCall;
    createCall.set_connection_id(connectionId);
    createCall.set_activation_id(std::string(activationId));
    createCall.set_ordinal(ordinal);
    createCall.set_request(std::string(request));
    return nodeClient_->createCall(createCall);
  }

  std::filesystem::path socketPath_;
  int32_t previousDequeueLongPollTimeoutMillis_ = 30000;
  uint64_t previousMaxOutstandingCalls_ = 0;
  int previousVLogLevel_ = 0;
  CapturingLogSink logSink_;
  std::vector<std::string> secrets_;
  std::unique_ptr<FakeReplicatedExecutor> executor_;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter_;
  std::unique_ptr<OpNetSubstrateManagerGrpcService> managerService_;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<OpNetSubstrateManagerClient> managerClient_;
  std::unique_ptr<OpNetSubstrateNodeClient> nodeClient_;
};

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_getNodeBindTokenReturnsTheNodesDerivedToken) {
  const std::string token = tokenFor(kJobId, kNodeId);
  EXPECT_TRUE(validateNodeBindToken(token).ok());
  EXPECT_EQ(token, derivedTokenFor(kJobId, kNodeId));
  // Stable across calls; distinct per node and per job.
  EXPECT_EQ(tokenFor(kJobId, kNodeId), token);
  EXPECT_NE(tokenFor(kJobId, kOtherNodeId), token);
  EXPECT_NE(tokenFor(kOtherJobId, kOtherJobNodeId), token);
  EXPECT_EQ(
      tokenFor(kOtherJobId, kOtherJobNodeId),
      derivedTokenFor(kOtherJobId, kOtherJobNodeId));
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_getNodeBindTokenRefusesAnUnknownNodeOrJob) {
  const absl::StatusOr<std::string> unknownNode = managerClient_->getNodeBindToken(
      std::string(kJobId), std::string(kUnknownNodeId));
  ASSERT_FALSE(unknownNode.ok());
  EXPECT_EQ(unknownNode.status().code(), absl::StatusCode::kNotFound);

  // A node of another job is not a node of this one.
  const absl::StatusOr<std::string> otherJobsNode =
      managerClient_->getNodeBindToken(
          std::string(kJobId), std::string(kOtherJobNodeId));
  ASSERT_FALSE(otherJobsNode.ok());
  EXPECT_EQ(otherJobsNode.status().code(), absl::StatusCode::kNotFound);

  const absl::StatusOr<std::string> unknownJob = managerClient_->getNodeBindToken(
      "10000000-0000-4000-8000-0000000000ff", std::string(kNodeId));
  ASSERT_FALSE(unknownJob.ok());
  EXPECT_EQ(unknownJob.status().code(), absl::StatusCode::kNotFound);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_getNodeBindTokenOnAFollowerIsUnavailable) {
  executor_->setLeader(false);
  const absl::StatusOr<std::string> token = managerClient_->getNodeBindToken(
      std::string(kJobId), std::string(kNodeId));
  ASSERT_FALSE(token.ok());
  EXPECT_EQ(token.status().code(), absl::StatusCode::kUnavailable)
      << token.status();
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_bindWithoutATokenIsRefusedAndChangesNothing) {
  createQueue();
  createScatterGather();
  const std::string stateBefore = replicatedStateDigest();
  expectAllRefused(
      bindAll(kJobId, kNodeId, ""), absl::StatusCode::kPermissionDenied);
  // Nothing the binds would have created exists, and nothing else changed.
  EXPECT_TRUE(connectionsOfNode(kNodeId).empty());
  EXPECT_EQ(replicatedStateDigest(), stateBefore);

  // The same binds with the node's token succeed: the refusal was the token.
  const BindOutcomes bound = bindAll(kJobId, kNodeId, tokenFor(kJobId, kNodeId));
  for (const absl::StatusOr<std::string>* outcome :
       {&bound.producer, &bound.consumer, &bound.scatterer, &bound.gatherer}) {
    ASSERT_TRUE(outcome->ok()) << outcome->status();
    EXPECT_TRUE(validateConnectionId(**outcome).ok());
  }
  EXPECT_EQ(connectionsOfNode(kNodeId).size(), 4u);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_bindWithAWrongOrForeignTokenIsRefused) {
  createQueue();
  createScatterGather();
  // The tokens first: fetching one reads state and changes none, but the
  // comparison below then covers only the binds.
  const std::string otherNodesToken = tokenFor(kJobId, kOtherNodeId);
  const std::string otherJobsToken = tokenFor(kOtherJobId, kOtherJobNodeId);
  const std::string ownToken = tokenFor(kJobId, kNodeId);
  const std::string stateBefore = replicatedStateDigest();

  // A well-formed token no node holds.
  expectAllRefused(
      bindAll(kJobId, kNodeId, std::string(kForgedToken)),
      absl::StatusCode::kPermissionDenied);
  // Another node's token in the same job.
  expectAllRefused(
      bindAll(kJobId, kNodeId, otherNodesToken),
      absl::StatusCode::kPermissionDenied);
  // Another job's token.
  expectAllRefused(
      bindAll(kJobId, kNodeId, otherJobsToken),
      absl::StatusCode::kPermissionDenied);
  // The node's own token, naming another job.
  expectAllRefused(
      bindAll(kOtherJobId, kNodeId, ownToken),
      absl::StatusCode::kPermissionDenied);
  // Any token, naming a job that does not exist.
  expectAllRefused(
      bindAll("10000000-0000-4000-8000-0000000000ff", kNodeId, ownToken),
      absl::StatusCode::kPermissionDenied);
  // No refused bind created a connection, and the replicated state is what
  // it was before them.
  EXPECT_TRUE(connectionsOfNode(kNodeId).empty());
  EXPECT_EQ(replicatedStateDigest(), stateBefore);
}

// Substrate design §7: a job id can be deleted and created again with a new
// key. A replica that has not applied that yet holds the old key, and a
// token that does not match it is checked again against the key read after
// the read barrier before the bind is refused: the node's token under the
// new key is accepted, not refused PERMISSION_DENIED (final for the client).
TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_bindWithTheTokenOfAJobCreatedAgainIsAccepted) {
  createQueue();
  LateEntriesStateMachine lateEntries(adapter_->stateMachineForTest());
  executor_->bindCommitApplyPath(adapter_->commandCodecForTest(), &lateEntries);
  const absl::Cleanup restoreCommitPath([this]() {
    executor_->bindCommitApplyPath(
        adapter_->commandCodecForTest(), adapter_->stateMachineForTest());
  });

  // Committed elsewhere, not yet applied here: the job deleted and created
  // again with a new key, its node and queue created again.
  const std::string newKey(32, 'k');
  std::vector<state_machine::MultiQueueCommand> entries(4);
  entries[0].mutable_delete_job_id()->set_job_id(std::string(kJobId));
  entries[0].mutable_delete_job_id()->set_cascade(true);
  entries[1].mutable_create_job_id()->set_job_id(std::string(kJobId));
  entries[1].mutable_create_job_id()->set_connection_id_key(newKey);
  entries[2].mutable_create_node_id()->set_node_id(std::string(kNodeId));
  entries[2].mutable_create_node_id()->set_job_id(std::string(kJobId));
  entries[3].mutable_create_queue()->mutable_queue_key()->set_job_id(
      std::string(kJobId));
  entries[3].mutable_create_queue()->mutable_queue_key()->set_queue_id(
      std::string(kQueueId));
  entries[3].mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  lateEntries.setLateEntries(std::move(entries));
  const absl::StatusOr<std::string> newToken =
      deriveNodeBindToken(newKey, kJobId, kNodeId);
  ASSERT_TRUE(newToken.ok()) << newToken.status();
  secrets_.push_back(*newToken);

  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId), std::string(kJobId), std::string(kQueueId), "out",
      *newToken);
  ASSERT_TRUE(producer.ok()) << producer.status();
  secrets_.push_back(*producer);
  EXPECT_EQ(connectionsOfNode(kNodeId).size(), 1u);
  EXPECT_EQ(derivedTokenFor(kJobId, kNodeId), *newToken);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_bindOnAFollowerWithTheTokenIsUnavailable) {
  createQueue();
  const std::string token = tokenFor(kJobId, kNodeId);
  executor_->setLeader(false);
  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId), std::string(kJobId), std::string(kQueueId), "out", token);
  ASSERT_FALSE(producer.ok());
  EXPECT_EQ(producer.status().code(), absl::StatusCode::kUnavailable)
      << producer.status();
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_aTokenIsNotAConnectionIdNorAConnectionIdAToken) {
  createQueue();
  createScatterGather();
  const std::string token = tokenFor(kJobId, kNodeId);
  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId), std::string(kJobId), std::string(kQueueId), "out", token);
  ASSERT_TRUE(producer.ok()) << producer.status();
  secrets_.push_back(*producer);
  const absl::StatusOr<std::string> scatterer = nodeClient_->addScatterer(
      std::string(kNodeId), std::string(kJobId), std::string(kScattererId), "scatter", token);
  ASSERT_TRUE(scatterer.ok()) << scatterer.status();
  secrets_.push_back(*scatterer);

  // A connection ID presented as the token.
  const absl::StatusOr<std::string> boundWithId = nodeClient_->addConsumer(
      std::string(kNodeId), std::string(kJobId), std::string(kQueueId), "in", 1, *producer);
  ASSERT_FALSE(boundWithId.ok());
  EXPECT_EQ(boundWithId.status().code(), absl::StatusCode::kPermissionDenied);

  // The token presented as a connection ID, on every surface that takes one.
  QueueMessage message;
  message.set_message_id(std::string(kMessageId));
  message.set_payload("payload");
  const absl::Status enqueued = nodeClient_->enqueue(token, message);
  EXPECT_EQ(enqueued.code(), absl::StatusCode::kInvalidArgument) << enqueued;
  const absl::Status deleted = nodeClient_->deleteConnection(token);
  EXPECT_EQ(deleted.code(), absl::StatusCode::kInvalidArgument) << deleted;
  const absl::StatusOr<MultiQueuePromiseResult> called =
      createCall(token, "activation-1", 0, "request");
  ASSERT_FALSE(called.ok());
  EXPECT_EQ(called.status().code(), absl::StatusCode::kInvalidArgument);
  OpNetSubstrateAwaitFutureRequest await;
  await.set_connection_id(*producer);
  await.set_root_id("70000000-0000-4000-8000-0000000000a1");
  await.set_timeout_millis(10);
  await.set_awaiting_connection_id(token);
  await.set_awaiting_message_id(std::string(kMessageId));
  const absl::StatusOr<MultiQueuePromiseResult> awaited =
      nodeClient_->awaitFuture(await);
  ASSERT_FALSE(awaited.ok());
  EXPECT_EQ(awaited.status().code(), absl::StatusCode::kInvalidArgument);

  // A dequeue on a binding that is not a queue-bound consumer.
  const absl::StatusOr<QueueMessage> dequeuedOnScatterer =
      nodeClient_->dequeue(*scatterer);
  ASSERT_FALSE(dequeuedOnScatterer.ok());

  // No refusal echoes either secret.
  for (const absl::Status& status :
       {boundWithId.status(), enqueued, deleted, called.status(), awaited.status(),
        dequeuedOnScatterer.status()}) {
    EXPECT_FALSE(absl::StrContains(status.message(), token)) << status;
    EXPECT_FALSE(absl::StrContains(status.message(), *producer)) << status;
    EXPECT_FALSE(absl::StrContains(status.message(), *scatterer)) << status;
  }
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_aBindWithAnInvalidNodeIdIsRefusedWithoutLoggingIt) {
  createQueue();
  const std::string token = tokenFor(kJobId, kNodeId);
  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId), std::string(kJobId), std::string(kQueueId), "out", token);
  ASSERT_TRUE(producer.ok()) << producer.status();
  const std::string hostile =
      absl::StrCat("line-one\nline-two ", std::string(4096, 'x'));
  // A token or a long multi-line string is not a UUID: INVALID_ARGUMENT. A
  // connection ID is UUID-shaped, so the tokenless bind is PERMISSION_DENIED;
  // either way the value is neither echoed nor logged.
  for (const auto& [nodeId, code] :
       {std::pair{token, absl::StatusCode::kInvalidArgument},
        std::pair{*producer, absl::StatusCode::kPermissionDenied},
        std::pair{hostile, absl::StatusCode::kInvalidArgument}}) {
    const absl::StatusOr<std::string> bound = nodeClient_->addProducer(
        nodeId, std::string(kJobId), std::string(kQueueId), "out", "");
    ASSERT_FALSE(bound.ok());
    EXPECT_EQ(bound.status().code(), code) << bound.status();
    EXPECT_FALSE(absl::StrContains(bound.status().message(), nodeId));
  }
  for (const std::string& line : logSink_.messages()) {
    EXPECT_FALSE(absl::StrContains(line, token)) << line;
    EXPECT_FALSE(absl::StrContains(line, *producer)) << line;
    EXPECT_FALSE(absl::StrContains(line, "line-one")) << line;
  }
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_registerCallLinkOverGrpc) {
  const std::string callQueueId = createCallGraph();

  // Idempotent on (job, call link).
  EXPECT_TRUE(managerClient_
                  ->registerCallLink(
                      std::string(kJobId),
                      std::string(kCallLink),
                      std::string(kCalleeNamespaceId),
                      std::string(kServicePort),
                      {std::string(kCallerNamespaceId)},
                      kPendingAckMaxDurationMillis)
                  .ok());
  // A repeat that differs is refused.
  const absl::Status differs = managerClient_->registerCallLink(
      std::string(kJobId),
      std::string(kCallLink),
      std::string(kCalleeNamespaceId),
      "other-port",
      {std::string(kCallerNamespaceId)},
      kPendingAckMaxDurationMillis);
  EXPECT_EQ(differs.code(), absl::StatusCode::kFailedPrecondition) << differs;
  // An unknown callee namespace is refused.
  const absl::Status unknownCallee = managerClient_->registerCallLink(
      std::string(kJobId),
      "caller.ask->nobody.svc",
      "50000000-0000-4000-8000-0000000000ff",
      std::string(kServicePort),
      {std::string(kCallerNamespaceId)},
      kPendingAckMaxDurationMillis);
  EXPECT_EQ(unknownCallee.code(), absl::StatusCode::kFailedPrecondition)
      << unknownCallee;

  // The link registered the call queue in the job.
  state_machine::MultiQueueQueueKey callQueueKey;
  callQueueKey.set_job_id(std::string(kJobId));
  callQueueKey.set_queue_id(callQueueId);
  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          callQueueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.total_tracked_count(), 0u);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_createCallEnqueuesTheCallDeliveryForTheCallee) {
  const std::string callQueueId = createCallGraph();
  const auto [callProducer, serviceConsumer] = bindCallPorts(callQueueId);
  ASSERT_FALSE(callProducer.empty());

  // The callee is already long-polling: the call delivery wakes it.
  std::future<absl::StatusOr<QueueMessage>> delivery = std::async(
      std::launch::async,
      [this, consumer = serviceConsumer]() {
        return nodeClient_->dequeue(consumer);
      });
  std::this_thread::sleep_for(std::chrono::milliseconds(200));

  const absl::StatusOr<MultiQueuePromiseResult> created =
      createCall(callProducer, "activation-1", 0, "hello");
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_FALSE(created->replayed());
  EXPECT_FALSE(created->obsolete());
  const PromiseNamespaceKey callerKey{
      .jobId = std::string(kJobId),
      .namespaceId = std::string(kCallerNamespaceId),
  };
  EXPECT_EQ(
      created->root_id(),
      PromiseArena::callRootIdFor(callerKey, "activation-1", 0));

  ASSERT_EQ(
      delivery.wait_for(std::chrono::seconds(4)), std::future_status::ready);
  const absl::StatusOr<QueueMessage> message = delivery.get();
  ASSERT_TRUE(message.ok()) << message.status();
  MultiQueuePromiseCallDelivery callDelivery;
  ASSERT_TRUE(callDelivery.ParseFromString(message->payload()));
  EXPECT_EQ(callDelivery.request(), "hello");
  EXPECT_EQ(
      callDelivery.callee_root_id(),
      PromiseArena::serviceRootIdFor(
          PromiseNamespaceKey{
              .jobId = std::string(kJobId),
              .namespaceId = std::string(kCalleeNamespaceId),
          },
          created->root_id()));
  EXPECT_EQ(
      message->message_id(),
      PromiseArena::callDeliveryMessageId(callDelivery.callee_root_id()));

  // A replay creates nothing more: one delivery in the call queue.
  const absl::StatusOr<MultiQueuePromiseResult> replayed =
      createCall(callProducer, "activation-1", 0, "hello");
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed());
  state_machine::MultiQueueQueueKey callQueueKey;
  callQueueKey.set_job_id(std::string(kJobId));
  callQueueKey.set_queue_id(callQueueId);
  const absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse> stats =
      managerClient_->getQueueStats(
          callQueueKey, OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  ASSERT_TRUE(stats.ok()) << stats.status();
  EXPECT_EQ(stats->queueStats.total_tracked_count(), 1u);
  EXPECT_EQ(stats->queueStats.pending_count(), 1u);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_createCallTakesItsLimitsFromTheFlags) {
  // The node service fills the limits as it does for create_promise: with
  // one outstanding call allowed, a second distinct call is refused.
  FLAGS_braft_opnet_state_machine_promise_max_outstanding_calls_per_namespace = 1;
  const std::string callQueueId = createCallGraph();
  const auto [callProducer, serviceConsumer] = bindCallPorts(callQueueId);
  ASSERT_FALSE(callProducer.empty());
  ASSERT_TRUE(createCall(callProducer, "activation-1", 0, "first").ok());
  const absl::StatusOr<MultiQueuePromiseResult> second =
      createCall(callProducer, "activation-1", 1, "second");
  ASSERT_FALSE(second.ok());
  EXPECT_EQ(second.status().code(), absl::StatusCode::kResourceExhausted)
      << second.status();

  // A create_call on a binding that is not a call queue producer is refused.
  const absl::StatusOr<MultiQueuePromiseResult> onConsumer =
      createCall(serviceConsumer, "activation-2", 0, "x");
  ASSERT_FALSE(onConsumer.ok());
  EXPECT_EQ(onConsumer.status().code(), absl::StatusCode::kFailedPrecondition);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_awaitFutureKeepsTheAwaitingDeliveryWhileTheLongPollIsOpen) {
  const std::string callQueueId = createCallGraph();
  const auto [callProducer, serviceConsumer] = bindCallPorts(callQueueId);
  ASSERT_FALSE(callProducer.empty());
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createCall(callProducer, "activation-1", 0, "hello");
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<QueueMessage> delivery =
      nodeClient_->dequeue(serviceConsumer);
  ASSERT_TRUE(delivery.ok()) << delivery.status();

  // The handler of the dequeued call delivery awaits the caller root.
  OpNetSubstrateAwaitFutureRequest await;
  await.set_connection_id(callProducer);
  await.set_root_id(created->root_id());
  await.set_timeout_millis(1500);
  await.set_awaiting_connection_id(serviceConsumer);
  await.set_awaiting_message_id(delivery->message_id());
  std::future<absl::StatusOr<MultiQueuePromiseResult>> awaited = std::async(
      std::launch::async,
      [this, await]() { return nodeClient_->awaitFuture(await); });

  std::vector<OpNetSubstrateNodeGrpcService::AwaitRegistration> registrations;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(1000);
  while (registrations.empty() && std::chrono::steady_clock::now() < deadline) {
    registrations = nodeService_->awaitRegistrationsForTest();
    if (registrations.empty()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  }
  ASSERT_EQ(registrations.size(), 1u);
  EXPECT_EQ(registrations[0].rootId, created->root_id());
  EXPECT_EQ(registrations[0].awaitingConnectionId, serviceConsumer);
  EXPECT_EQ(registrations[0].awaitingMessageId, delivery->message_id());

  // The root stays pending (linked completion is later work): the poll ends
  // at its timeout, and the registration ends with it.
  const absl::StatusOr<MultiQueuePromiseResult> result = awaited.get();
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_FALSE(result->ready());
  EXPECT_TRUE(nodeService_->awaitRegistrationsForTest().empty());

  // One field without the other is refused.
  OpNetSubstrateAwaitFutureRequest halfAwait = await;
  halfAwait.clear_awaiting_message_id();
  halfAwait.set_timeout_millis(10);
  const absl::StatusOr<MultiQueuePromiseResult> half =
      nodeClient_->awaitFuture(halfAwait);
  ASSERT_FALSE(half.ok());
  EXPECT_EQ(half.status().code(), absl::StatusCode::kInvalidArgument);

  // The awaiting message id is a message id: a UUID.
  OpNetSubstrateAwaitFutureRequest badMessageAwait = await;
  badMessageAwait.set_awaiting_message_id("not-a-message-id");
  badMessageAwait.set_timeout_millis(10);
  const absl::StatusOr<MultiQueuePromiseResult> badMessage =
      nodeClient_->awaitFuture(badMessageAwait);
  ASSERT_FALSE(badMessage.ok());
  EXPECT_EQ(badMessage.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST_F(
    OpNetSubstrateBindTokenAndCallIntegrationTest,
    test_noLogLineOnTheBindAndCallPathsHoldsATokenOrAConnectionId) {
  createQueue();
  createScatterGather();
  // Refused binds: a forged token and another node's token.
  bindAll(kJobId, kNodeId, std::string(kForgedToken));
  bindAll(kJobId, kNodeId, tokenFor(kJobId, kOtherNodeId));
  // Accepted binds, the data path through them, and the call path.
  const BindOutcomes bound = bindAll(kJobId, kNodeId, tokenFor(kJobId, kNodeId));
  ASSERT_TRUE(bound.producer.ok()) << bound.producer.status();
  ASSERT_TRUE(bound.consumer.ok()) << bound.consumer.status();
  QueueMessage message;
  message.set_message_id(std::string(kMessageId));
  message.set_payload("payload");
  ASSERT_TRUE(nodeClient_->enqueue(*bound.producer, message).ok());
  const absl::StatusOr<QueueMessage> dequeued = nodeClient_->dequeue(*bound.consumer);
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  ASSERT_TRUE(nodeClient_->ack(*bound.consumer, dequeued->message_id()).ok());

  const std::string callQueueId = createCallGraph();
  const auto [callProducer, serviceConsumer] = bindCallPorts(callQueueId);
  const absl::StatusOr<MultiQueuePromiseResult> created =
      createCall(callProducer, "activation-1", 0, "hello");
  ASSERT_TRUE(created.ok()) << created.status();
  const absl::StatusOr<QueueMessage> delivery =
      nodeClient_->dequeue(serviceConsumer);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  OpNetSubstrateAwaitFutureRequest await;
  await.set_connection_id(callProducer);
  await.set_root_id(created->root_id());
  await.set_timeout_millis(50);
  await.set_awaiting_connection_id(serviceConsumer);
  await.set_awaiting_message_id(delivery->message_id());
  ASSERT_TRUE(nodeClient_->awaitFuture(await).ok());

  // Failure paths, whose errors the state machine writes and the substrate
  // logs: an unknown connection, a refused dequeue, the wrong binding for a
  // call, and an ack by a consumer that does not hold the message.
  std::vector<absl::Status> refusals;
  const std::string unknownConnectionId = "50000000-0000-4000-8000-0000000000ff";
  secrets_.push_back(unknownConnectionId);
  message.set_message_id("40000000-0000-4000-8000-0000000000a2");
  refusals.push_back(nodeClient_->enqueue(unknownConnectionId, message));
  refusals.push_back(nodeClient_->dequeue(*bound.producer).status());
  refusals.push_back(
      createCall(serviceConsumer, "activation-2", 0, "x").status());
  const absl::StatusOr<std::string> otherConsumer = nodeClient_->addConsumer(
      std::string(kOtherNodeId), std::string(kJobId), std::string(kQueueId), "in", 1,
      tokenFor(kJobId, kOtherNodeId));
  ASSERT_TRUE(otherConsumer.ok()) << otherConsumer.status();
  secrets_.push_back(*otherConsumer);
  ASSERT_TRUE(nodeClient_->enqueue(*bound.producer, message).ok());
  const absl::StatusOr<QueueMessage> held = nodeClient_->dequeue(*bound.consumer);
  ASSERT_TRUE(held.ok()) << held.status();
  refusals.push_back(nodeClient_->ack(*otherConsumer, held->message_id()));
  for (const absl::Status& refusal : refusals) {
    EXPECT_FALSE(refusal.ok());
    for (const std::string& secret : secrets_) {
      EXPECT_FALSE(absl::StrContains(refusal.message(), secret)) << refusal;
    }
  }
  ASSERT_TRUE(nodeClient_->deleteConnection(*bound.producer).ok());

  const std::vector<std::string> messages = logSink_.messages();
  // The sink saw the bind path, so the check below is not vacuous: the
  // issuance and the accepted bind log their fingerprints.
  const std::string nodeToken = tokenFor(kJobId, kNodeId);
  bool sawIssuance = false;
  bool sawProducerBind = false;
  for (const std::string& line : messages) {
    sawIssuance = sawIssuance ||
        absl::StrContains(
            line, absl::StrCat("token_fingerprint=", secretFingerprint(nodeToken)));
    sawProducerBind = sawProducerBind ||
        (absl::StrContains(line, "AddProducer success") &&
         absl::StrContains(line, secretFingerprint(*bound.producer)));
  }
  EXPECT_TRUE(sawIssuance);
  EXPECT_TRUE(sawProducerBind);

  ASSERT_FALSE(secrets_.empty());
  for (const std::string& line : messages) {
    for (const std::string& secret : secrets_) {
      EXPECT_FALSE(absl::StrContains(line, secret))
          << "log line holds a full token or connection ID: " << line;
    }
    EXPECT_FALSE(absl::StrContains(line, kForgedToken))
        << "log line holds a presented token: " << line;
  }
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
