// Declared KV stores over the substrate gRPC services (substrate design §17,
// §12 item 7): AttachKv with the node bind token, the KV data-plane
// operations, their refusals, list pagination, the linearizable read guard,
// and the log sweep. The adapter, state machine, crypto, gRPC services, and
// clients are the real ones; only Raft replication is the in-process fake.
// `//lumecode/actgraph/runtime/v1/opnet/braft_opnet:braft_substrate_binary_test`
// covers a get after a real braft leader change.

#include <unistd.h>

#include <cstdint>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/log/globals.h"
#include "absl/log/log.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/fake_replicated_executor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using state_machine::MultiQueueKvResult;

constexpr int64_t kPendingAckMaxDurationMillis = 60000;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-0000000000d1";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-0000000000d1";
// Two replicas of one operator share a Promise namespace and its KV stores.
constexpr absl::string_view kNodeId = "30000000-0000-4000-8000-0000000000d1";
constexpr absl::string_view kReplicaNodeId =
    "30000000-0000-4000-8000-0000000000d2";
// Another operator, in its own namespace.
constexpr absl::string_view kOtherOperatorNodeId =
    "30000000-0000-4000-8000-0000000000d3";
// A node in no Promise namespace.
constexpr absl::string_view kNoNamespaceNodeId =
    "30000000-0000-4000-8000-0000000000d4";
constexpr absl::string_view kUnknownHandle =
    "50000000-0000-4000-8000-0000000000ff";
constexpr absl::string_view kNamespaceId = "60000000-0000-4000-8000-0000000000d1";
constexpr absl::string_view kOtherNamespaceId =
    "60000000-0000-4000-8000-0000000000d2";
constexpr absl::string_view kKvName = "threads";
constexpr absl::string_view kMessageId = "40000000-0000-4000-8000-0000000000d1";
constexpr absl::string_view kActivationId =
    "70000000-0000-4000-8000-0000000000d1";
constexpr absl::string_view kRootId = "80000000-0000-4000-8000-0000000000d1";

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

class OpNetSubstrateKvIntegrationTest : public ::testing::Test {
 protected:
  void SetUp() override {
    previousMaxValueBytes_ = FLAGS_braft_opnet_state_machine_kv_max_value_bytes;
    previousMaxKeysPerStore_ =
        FLAGS_braft_opnet_state_machine_kv_max_keys_per_store;
    previousMaxKeyBytes_ = FLAGS_braft_opnet_state_machine_kv_max_key_bytes;
    previousMaxListPageBytes_ =
        FLAGS_braft_opnet_state_machine_kv_max_list_page_bytes;
    previousDequeueLongPollTimeoutMillis_ =
        FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis = 2000;
    // The adapter's VLOG sites are part of the log sweep; the BUILD target
    // turns the conditional log on for the same reason.
    previousVLogLevel_ = absl::SetGlobalVLogLevel(1);
    absl::AddLogSink(&logSink_);

    socketPath_ =
        std::filesystem::temp_directory_path() /
        ("opnet_substrate_kv_test_" + std::to_string(::getpid()) + "_" +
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
    builder.AddListeningPort(target(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(managerService_.get());
    builder.RegisterService(nodeService_.get());
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    managerClient_ = std::make_unique<OpNetSubstrateManagerClient>(target());
    nodeClient_ = std::make_unique<OpNetSubstrateNodeClient>(target());

    ASSERT_TRUE(managerClient_->createJobId(std::string(kJobId)).ok());
    for (const absl::string_view nodeId :
         {kNodeId, kReplicaNodeId, kOtherOperatorNodeId, kNoNamespaceNodeId}) {
      ASSERT_TRUE(
          managerClient_->createNodeId(std::string(nodeId), std::string(kJobId))
              .ok());
    }
    const absl::StatusOr<std::string> taskQueueId =
        managerClient_->createPromiseNamespace(
            std::string(kJobId),
            std::string(kNamespaceId),
            {std::string(kNodeId), std::string(kReplicaNodeId)},
            kPendingAckMaxDurationMillis);
    ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
    const absl::StatusOr<std::string> otherTaskQueueId =
        managerClient_->createPromiseNamespace(
            std::string(kJobId),
            std::string(kOtherNamespaceId),
            {std::string(kOtherOperatorNodeId)},
            kPendingAckMaxDurationMillis);
    ASSERT_TRUE(otherTaskQueueId.ok()) << otherTaskQueueId.status();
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
    FLAGS_braft_opnet_state_machine_kv_max_value_bytes = previousMaxValueBytes_;
    FLAGS_braft_opnet_state_machine_kv_max_keys_per_store =
        previousMaxKeysPerStore_;
    FLAGS_braft_opnet_state_machine_kv_max_key_bytes = previousMaxKeyBytes_;
    FLAGS_braft_opnet_state_machine_kv_max_list_page_bytes =
        previousMaxListPageBytes_;
    FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis =
        previousDequeueLongPollTimeoutMillis_;
  }

  std::string target() const { return "unix://" + socketPath_.string(); }

  std::string tokenFor(absl::string_view nodeId) {
    const absl::StatusOr<std::string> token = managerClient_->getNodeBindToken(
        std::string(kJobId), std::string(nodeId));
    EXPECT_TRUE(token.ok()) << token.status();
    if (!token.ok()) {
      return "";
    }
    secrets_.push_back(*token);
    return *token;
  }

  absl::StatusOr<std::string> attach(
      absl::string_view nodeId,
      absl::string_view kvName,
      const std::string& token) {
    absl::StatusOr<std::string> handle = nodeClient_->attachKv(
        std::string(nodeId), std::string(kJobId), std::string(kvName), token);
    if (handle.ok()) {
      secrets_.push_back(*handle);
    }
    return handle;
  }

  // Attaches with the node's own token and fails the test otherwise.
  std::string attachOrFail(absl::string_view nodeId, absl::string_view kvName) {
    const absl::StatusOr<std::string> handle =
        attach(nodeId, kvName, tokenFor(nodeId));
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  // The handle derived straight from the job key in replicated state, to
  // check AttachKv against multi-queue design §6.6.
  std::string derivedHandleFor(absl::string_view nodeId, absl::string_view kvName) {
    absl::StatusOr<std::string> key =
        adapter_->stateMachineForTest()->getConnectionIdKey(kJobId);
    EXPECT_TRUE(key.ok()) << key.status();
    if (!key.ok()) {
      return "";
    }
    const absl::StatusOr<std::string> handle = deriveConnectionId(
        *key,
        kJobId,
        nodeId,
        kvName,
        "",
        state_machine::MultiQueueConnectionType::KV,
        0);
    EXPECT_TRUE(handle.ok()) << handle.status();
    return handle.ok() ? *handle : "";
  }

  absl::StatusOr<OpNetSubstrateKvResponse> create(
      const std::string& handle,
      absl::string_view key,
      absl::string_view value) {
    OpNetSubstrateKvCreateIfAbsentRequest request;
    request.set_kv_handle(handle);
    request.set_key(std::string(key));
    request.set_value(std::string(value));
    return nodeClient_->kvCreateIfAbsent(request);
  }

  absl::StatusOr<OpNetSubstrateKvResponse> compareAndSet(
      const std::string& handle,
      absl::string_view key,
      uint64_t expectedVersion,
      absl::string_view value) {
    OpNetSubstrateKvCompareAndSetRequest request;
    request.set_kv_handle(handle);
    request.set_key(std::string(key));
    request.set_expected_version(expectedVersion);
    request.set_value(std::string(value));
    return nodeClient_->kvCompareAndSet(request);
  }

  absl::StatusOr<OpNetSubstrateKvResponse> remove(
      const std::string& handle,
      absl::string_view key,
      uint64_t expectedVersion) {
    OpNetSubstrateKvDeleteRequest request;
    request.set_kv_handle(handle);
    request.set_key(std::string(key));
    request.set_expected_version(expectedVersion);
    return nodeClient_->kvDelete(request);
  }

  absl::StatusOr<OpNetSubstrateKvResponse> get(
      const std::string& handle,
      absl::string_view key) {
    OpNetSubstrateKvGetRequest request;
    request.set_kv_handle(handle);
    request.set_key(std::string(key));
    return nodeClient_->kvGet(request);
  }

  absl::StatusOr<OpNetSubstrateKvResponse> list(
      const std::string& handle,
      absl::string_view prefix,
      uint32_t limit,
      absl::string_view pageToken) {
    OpNetSubstrateKvListRequest request;
    request.set_kv_handle(handle);
    request.set_prefix(std::string(prefix));
    request.set_limit(limit);
    request.set_page_token(std::string(pageToken));
    return nodeClient_->kvList(request);
  }

  // The log index of the last replicated entry, which a KV write that was
  // the last entry took as its version.
  uint64_t lastLogIndex() const {
    return static_cast<uint64_t>(executor_->replicatedCommands().size());
  }

  // Every key of a full listing of `prefix`, page by page, with the pages'
  // sizes.
  std::vector<std::string> listAllKeys(
      const std::string& handle,
      absl::string_view prefix,
      uint32_t limit,
      std::vector<int>* pageSizes) {
    std::vector<std::string> keys;
    std::string pageToken;
    for (int page = 0; page < 100; ++page) {
      const absl::StatusOr<OpNetSubstrateKvResponse> response =
          list(handle, prefix, limit, pageToken);
      EXPECT_TRUE(response.ok()) << response.status();
      if (!response.ok()) {
        return keys;
      }
      EXPECT_EQ(response->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
      pageSizes->push_back(response->kv().entries_size());
      for (const state_machine::MultiQueueKvEntry& entry :
           response->kv().entries()) {
        keys.push_back(entry.key());
      }
      if (response->kv().next_page_token().empty()) {
        return keys;
      }
      pageToken = response->kv().next_page_token();
    }
    ADD_FAILURE() << "listing did not end";
    return keys;
  }

  std::filesystem::path socketPath_;
  uint64_t previousMaxValueBytes_ = 0;
  uint64_t previousMaxKeysPerStore_ = 0;
  uint64_t previousMaxKeyBytes_ = 0;
  uint64_t previousMaxListPageBytes_ = 0;
  int32_t previousDequeueLongPollTimeoutMillis_ = 30000;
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
    OpNetSubstrateKvIntegrationTest,
    test_attachKvChecksTheNodeBindToken) {
  const absl::StatusOr<std::string> noToken = attach(kNodeId, kKvName, "");
  ASSERT_FALSE(noToken.ok());
  EXPECT_EQ(noToken.status().code(), absl::StatusCode::kPermissionDenied)
      << noToken.status();

  const absl::StatusOr<std::string> forged =
      attach(kNodeId, kKvName, std::string(kForgedToken));
  ASSERT_FALSE(forged.ok());
  EXPECT_EQ(forged.status().code(), absl::StatusCode::kPermissionDenied)
      << forged.status();

  // Another node's token does not attach this node, even in its namespace.
  const absl::StatusOr<std::string> otherNodesToken =
      attach(kNodeId, kKvName, tokenFor(kReplicaNodeId));
  ASSERT_FALSE(otherNodesToken.ok());
  EXPECT_EQ(
      otherNodesToken.status().code(), absl::StatusCode::kPermissionDenied)
      << otherNodesToken.status();

  // A refused attach proposed nothing: the handle it would have derived
  // binds nothing.
  const absl::StatusOr<OpNetSubstrateKvResponse> unbound =
      get(derivedHandleFor(kNodeId, kKvName), "k");
  ASSERT_FALSE(unbound.ok());
  EXPECT_EQ(unbound.status().code(), absl::StatusCode::kNotFound)
      << unbound.status();

  const absl::StatusOr<std::string> handle =
      attach(kNodeId, kKvName, tokenFor(kNodeId));
  ASSERT_TRUE(handle.ok()) << handle.status();
  EXPECT_EQ(*handle, derivedHandleFor(kNodeId, kKvName));
  const absl::StatusOr<OpNetSubstrateKvResponse> bound = get(*handle, "k");
  ASSERT_TRUE(bound.ok()) << bound.status();
  EXPECT_FALSE(bound->kv().found());

  // A repeat is idempotent and returns the same handle.
  const absl::StatusOr<std::string> again =
      attach(kNodeId, kKvName, tokenFor(kNodeId));
  ASSERT_TRUE(again.ok()) << again.status();
  EXPECT_EQ(*again, *handle);

  // Another KV of the same node, and the same KV of a replica, are other
  // handles.
  const std::string otherKv = attachOrFail(kNodeId, "checkpoints");
  const std::string replicaHandle = attachOrFail(kReplicaNodeId, kKvName);
  EXPECT_NE(otherKv, *handle);
  EXPECT_NE(replicaHandle, *handle);
}

// AttachKv names a job; a node of another job does not bind in it. The node
// service's token check refuses it; the state machine's job check behind it is
// covered by //lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine:kv_store_test.
TEST_F(OpNetSubstrateKvIntegrationTest, test_attachKvRefusesANodeOfAnotherJob) {
  constexpr absl::string_view kOtherJobId =
      "10000000-0000-4000-8000-0000000000d2";
  constexpr absl::string_view kOtherJobNodeId =
      "30000000-0000-4000-8000-0000000000e1";
  constexpr absl::string_view kOtherJobNamespaceId =
      "60000000-0000-4000-8000-0000000000e1";
  ASSERT_TRUE(managerClient_->createJobId(std::string(kOtherJobId)).ok());
  ASSERT_TRUE(
      managerClient_
          ->createNodeId(std::string(kOtherJobNodeId), std::string(kOtherJobId))
          .ok());
  const absl::StatusOr<std::string> otherJobTaskQueueId =
      managerClient_->createPromiseNamespace(
          std::string(kOtherJobId),
          std::string(kOtherJobNamespaceId),
          {std::string(kOtherJobNodeId)},
          kPendingAckMaxDurationMillis);
  ASSERT_TRUE(otherJobTaskQueueId.ok()) << otherJobTaskQueueId.status();
  const absl::StatusOr<std::string> ownToken = managerClient_->getNodeBindToken(
      std::string(kOtherJobId), std::string(kOtherJobNodeId));
  ASSERT_TRUE(ownToken.ok()) << ownToken.status();
  secrets_.push_back(*ownToken);

  // In its own job the node attaches.
  const absl::StatusOr<std::string> inOwnJob = nodeClient_->attachKv(
      std::string(kOtherJobNodeId),
      std::string(kOtherJobId),
      std::string(kKvName),
      *ownToken);
  ASSERT_TRUE(inOwnJob.ok()) << inOwnJob.status();
  secrets_.push_back(*inOwnJob);

  // The node's own token does not attach it in kJobId. The node service's
  // token check refuses it, before anything is proposed: the token is derived
  // from the node's own job's key, and the check derives the expected one from
  // kJobId's key, so they differ.
  const absl::StatusOr<std::string> checkOn = nodeClient_->attachKv(
      std::string(kOtherJobNodeId),
      std::string(kJobId),
      std::string(kKvName),
      *ownToken);
  ASSERT_FALSE(checkOn.ok()) << "attached a node of another job";
  EXPECT_EQ(checkOn.status().code(), absl::StatusCode::kPermissionDenied)
      << checkOn.status();
  EXPECT_TRUE(absl::StrContains(
      checkOn.status().message(),
      "node_bind_token does not authorize binds for this node"))
      << checkOn.status();

  // Nothing is bound under kJobId.
  const absl::StatusOr<OpNetSubstrateKvResponse> unbound =
      get(derivedHandleFor(kOtherJobNodeId, kKvName), "k");
  ASSERT_FALSE(unbound.ok());
  EXPECT_EQ(unbound.status().code(), absl::StatusCode::kNotFound)
      << unbound.status();
}

TEST_F(OpNetSubstrateKvIntegrationTest, test_attachKvRefusesWhatCannotBind) {
  const absl::StatusOr<std::string> badName =
      attach(kNodeId, "no spaces/or slashes", tokenFor(kNodeId));
  ASSERT_FALSE(badName.ok());
  EXPECT_EQ(badName.status().code(), absl::StatusCode::kInvalidArgument)
      << badName.status();

  const absl::StatusOr<std::string> emptyName =
      attach(kNodeId, "", tokenFor(kNodeId));
  ASSERT_FALSE(emptyName.ok());
  EXPECT_EQ(emptyName.status().code(), absl::StatusCode::kInvalidArgument)
      << emptyName.status();

  // A KV is scoped to a Promise namespace; a node in none has no KV.
  const absl::StatusOr<std::string> noNamespace =
      attach(kNoNamespaceNodeId, kKvName, tokenFor(kNoNamespaceNodeId));
  ASSERT_FALSE(noNamespace.ok());
  EXPECT_EQ(
      noNamespace.status().code(), absl::StatusCode::kFailedPrecondition)
      << noNamespace.status();
}

TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_kvWritesAndReadsThroughTheNodeService) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const std::string replicaHandle = attachOrFail(kReplicaNodeId, kKvName);

  // A read of an absent key.
  const absl::StatusOr<OpNetSubstrateKvResponse> absent = get(handle, "t1/ns");
  ASSERT_TRUE(absent.ok()) << absent.status();
  EXPECT_EQ(absent->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  EXPECT_FALSE(absent->kv().found());

  // Create: the version is the log index of the write.
  const absl::StatusOr<OpNetSubstrateKvResponse> created =
      create(handle, "t1/ns", "checkpoint-1");
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << created->message();
  const uint64_t firstVersion = created->kv().version();
  EXPECT_EQ(firstVersion, lastLogIndex());

  // The replica's handle reads the same store.
  const absl::StatusOr<OpNetSubstrateKvResponse> readByReplica =
      get(replicaHandle, "t1/ns");
  ASSERT_TRUE(readByReplica.ok()) << readByReplica.status();
  EXPECT_TRUE(readByReplica->kv().found());
  EXPECT_EQ(readByReplica->kv().value(), "checkpoint-1");
  EXPECT_EQ(readByReplica->kv().version(), firstVersion);

  // A second create is refused with the current version and changes nothing.
  const absl::StatusOr<OpNetSubstrateKvResponse> createdAgain =
      create(replicaHandle, "t1/ns", "checkpoint-other");
  ASSERT_TRUE(createdAgain.ok()) << createdAgain.status();
  EXPECT_EQ(createdAgain->code(), OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS);
  EXPECT_TRUE(createdAgain->kv().found());
  EXPECT_EQ(createdAgain->kv().current_version(), firstVersion);

  // Compare-and-set at a stale version is refused with the current one.
  const absl::StatusOr<OpNetSubstrateKvResponse> staleSet =
      compareAndSet(handle, "t1/ns", firstVersion + 100, "checkpoint-x");
  ASSERT_TRUE(staleSet.ok()) << staleSet.status();
  EXPECT_EQ(staleSet->code(), OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION);
  EXPECT_EQ(staleSet->kv().current_version(), firstVersion);

  // At the current version it writes, at a new log index.
  const absl::StatusOr<OpNetSubstrateKvResponse> set =
      compareAndSet(handle, "t1/ns", firstVersion, "checkpoint-2");
  ASSERT_TRUE(set.ok()) << set.status();
  ASSERT_EQ(set->code(), OPNET_SUBSTRATE_RESULT_CODE_OK) << set->message();
  const uint64_t secondVersion = set->kv().version();
  EXPECT_GT(secondVersion, firstVersion);
  EXPECT_EQ(secondVersion, lastLogIndex());
  const absl::StatusOr<OpNetSubstrateKvResponse> afterSet =
      get(handle, "t1/ns");
  ASSERT_TRUE(afterSet.ok()) << afterSet.status();
  EXPECT_EQ(afterSet->kv().value(), "checkpoint-2");
  EXPECT_EQ(afterSet->kv().version(), secondVersion);

  // Delete at a stale version is refused; at the current one it removes.
  const absl::StatusOr<OpNetSubstrateKvResponse> staleDelete =
      remove(handle, "t1/ns", firstVersion);
  ASSERT_TRUE(staleDelete.ok()) << staleDelete.status();
  EXPECT_EQ(
      staleDelete->code(), OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION);
  EXPECT_EQ(staleDelete->kv().current_version(), secondVersion);
  const absl::StatusOr<OpNetSubstrateKvResponse> removed =
      remove(handle, "t1/ns", secondVersion);
  ASSERT_TRUE(removed.ok()) << removed.status();
  EXPECT_EQ(removed->code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << removed->message();
  const absl::StatusOr<OpNetSubstrateKvResponse> afterDelete =
      get(handle, "t1/ns");
  ASSERT_TRUE(afterDelete.ok()) << afterDelete.status();
  EXPECT_FALSE(afterDelete->kv().found());

  // On an absent key, compare-and-set and delete are refused, not found.
  const absl::StatusOr<OpNetSubstrateKvResponse> setAbsent =
      compareAndSet(handle, "t1/ns", secondVersion, "checkpoint-3");
  ASSERT_TRUE(setAbsent.ok()) << setAbsent.status();
  EXPECT_EQ(setAbsent->code(), OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION);
  EXPECT_FALSE(setAbsent->kv().found());
  EXPECT_EQ(setAbsent->kv().current_version(), 0U);

  // Re-created, the key gets a version above every earlier one (no ABA).
  const absl::StatusOr<OpNetSubstrateKvResponse> recreated =
      create(handle, "t1/ns", "checkpoint-1");
  ASSERT_TRUE(recreated.ok()) << recreated.status();
  ASSERT_EQ(recreated->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  EXPECT_GT(recreated->kv().version(), secondVersion);

  // Another operator's KV of the same name is another store.
  const std::string otherOperatorHandle =
      attachOrFail(kOtherOperatorNodeId, kKvName);
  const absl::StatusOr<OpNetSubstrateKvResponse> otherStore =
      get(otherOperatorHandle, "t1/ns");
  ASSERT_TRUE(otherStore.ok()) << otherStore.status();
  EXPECT_FALSE(otherStore->kv().found());
}

TEST_F(OpNetSubstrateKvIntegrationTest, test_kvWritesEnforceTheFlagLimits) {
  FLAGS_braft_opnet_state_machine_kv_max_value_bytes = 16;
  FLAGS_braft_opnet_state_machine_kv_max_key_bytes = 8;
  FLAGS_braft_opnet_state_machine_kv_max_keys_per_store = 2;
  const std::string handle = attachOrFail(kNodeId, kKvName);

  const absl::StatusOr<OpNetSubstrateKvResponse> bigValue =
      create(handle, "k1", std::string(17, 'v'));
  ASSERT_FALSE(bigValue.ok());
  EXPECT_EQ(bigValue.status().code(), absl::StatusCode::kInvalidArgument)
      << bigValue.status();

  const absl::StatusOr<OpNetSubstrateKvResponse> longKey =
      create(handle, "key-of-nine", "v");
  ASSERT_FALSE(longKey.ok());
  EXPECT_EQ(longKey.status().code(), absl::StatusCode::kInvalidArgument)
      << longKey.status();

  const absl::StatusOr<OpNetSubstrateKvResponse> emptyKey = create(handle, "", "v");
  ASSERT_FALSE(emptyKey.ok());
  EXPECT_EQ(emptyKey.status().code(), absl::StatusCode::kInvalidArgument)
      << emptyKey.status();

  for (const absl::string_view key : {"k1", "k2"}) {
    const absl::StatusOr<OpNetSubstrateKvResponse> written =
        create(handle, key, std::string(16, 'v'));
    ASSERT_TRUE(written.ok()) << written.status();
    ASSERT_EQ(written->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  const absl::StatusOr<OpNetSubstrateKvResponse> thirdKey =
      create(handle, "k3", "v");
  ASSERT_FALSE(thirdKey.ok());
  EXPECT_EQ(thirdKey.status().code(), absl::StatusCode::kResourceExhausted)
      << thirdKey.status();

  // The default value bound takes a whole checkpoint of 1 MiB.
  FLAGS_braft_opnet_state_machine_kv_max_value_bytes = 1048576;
  FLAGS_braft_opnet_state_machine_kv_max_keys_per_store = 100000;
  const std::string checkpoint(1048576, 'c');
  const absl::StatusOr<OpNetSubstrateKvResponse> whole =
      create(handle, "big", checkpoint);
  ASSERT_TRUE(whole.ok()) << whole.status();
  ASSERT_EQ(whole->code(), OPNET_SUBSTRATE_RESULT_CODE_OK) << whole->message();
  const absl::StatusOr<OpNetSubstrateKvResponse> read = get(handle, "big");
  ASSERT_TRUE(read.ok()) << read.status();
  EXPECT_EQ(read->kv().value().size(), checkpoint.size());
}

TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_kvListPaginatesByCountAndPageBytes) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  for (const absl::string_view key :
       {"t1/ns/writes/c1/a", "t1/ns/writes/c1/b", "t1/ns/writes/c1/c",
        "t1/ns/writes/c1/d", "t1/ns/writes/c1/e", "t1/ns", "t2/ns"}) {
    const absl::StatusOr<OpNetSubstrateKvResponse> written =
        create(handle, key, std::string(100, 'w'));
    ASSERT_TRUE(written.ok()) << written.status();
    ASSERT_EQ(written->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  }
  const std::vector<std::string> expected = {
      "t1/ns/writes/c1/a", "t1/ns/writes/c1/b", "t1/ns/writes/c1/c",
      "t1/ns/writes/c1/d", "t1/ns/writes/c1/e"};

  // By count: pages of two, in key order, only the prefix.
  std::vector<int> countPages;
  EXPECT_EQ(
      listAllKeys(handle, "t1/ns/writes/c1/", 2, &countPages), expected);
  EXPECT_EQ(countPages, (std::vector<int>{2, 2, 1}));

  // By page bytes: 250 value bytes hold two 100-byte values.
  FLAGS_braft_opnet_state_machine_kv_max_list_page_bytes = 250;
  std::vector<int> bytePages;
  EXPECT_EQ(
      listAllKeys(handle, "t1/ns/writes/c1/", 100, &bytePages), expected);
  EXPECT_EQ(bytePages, (std::vector<int>{2, 2, 1}));

  // Each entry carries its value and version.
  const absl::StatusOr<OpNetSubstrateKvResponse> firstPage =
      list(handle, "t1/", 1, "");
  ASSERT_TRUE(firstPage.ok()) << firstPage.status();
  ASSERT_EQ(firstPage->kv().entries_size(), 1);
  EXPECT_EQ(firstPage->kv().entries(0).key(), "t1/ns");
  EXPECT_EQ(firstPage->kv().entries(0).value(), std::string(100, 'w'));
  EXPECT_GT(firstPage->kv().entries(0).version(), 0U);

  // A token from another prefix is refused.
  const absl::StatusOr<OpNetSubstrateKvResponse> wrongToken =
      list(handle, "t1/ns/writes/", 2, "t2/ns");
  ASSERT_FALSE(wrongToken.ok());
  EXPECT_EQ(wrongToken.status().code(), absl::StatusCode::kInvalidArgument)
      << wrongToken.status();
}

TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_kvOperationsNeedAKvHandleAndAKvHandleAdmitsOnlyThem) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(std::string(kQueueId));
  ASSERT_TRUE(
      managerClient_->createQueue(queueKey, kPendingAckMaxDurationMillis).ok());
  const absl::StatusOr<std::string> producer = nodeClient_->addProducer(
      std::string(kNodeId),
      std::string(kJobId),
      std::string(kQueueId),
      "out",
      tokenFor(kNodeId));
  ASSERT_TRUE(producer.ok()) << producer.status();
  secrets_.push_back(*producer);

  // A KV operation on an unknown handle, or on a binding that is not a KV
  // handle, reaches no KV.
  const absl::StatusOr<OpNetSubstrateKvResponse> unknown =
      get(std::string(kUnknownHandle), "k");
  ASSERT_FALSE(unknown.ok());
  EXPECT_EQ(unknown.status().code(), absl::StatusCode::kNotFound)
      << unknown.status();
  const absl::StatusOr<OpNetSubstrateKvResponse> producerGet =
      get(*producer, "k");
  ASSERT_FALSE(producerGet.ok());
  EXPECT_EQ(producerGet.status().code(), absl::StatusCode::kFailedPrecondition)
      << producerGet.status();
  for (const absl::StatusOr<OpNetSubstrateKvResponse>& write :
       {create(*producer, "k", "v"), compareAndSet(*producer, "k", 1, "v"),
        remove(*producer, "k", 1), list(*producer, "", 0, "")}) {
    ASSERT_FALSE(write.ok());
    EXPECT_EQ(write.status().code(), absl::StatusCode::kFailedPrecondition)
        << write.status();
  }

  // A KV handle is refused by the queue, Promise, and await operations: the
  // state machine admits a KV binding only to the KV operations.
  const auto expectKvHandleRefused = [](const absl::Status& status) {
    ASSERT_FALSE(status.ok());
    EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition) << status;
    EXPECT_TRUE(absl::StrContains(status.message(), "is a KV binding"))
        << status;
  };
  state_machine::QueueMessage message;
  message.set_message_id(std::string(kMessageId));
  message.set_payload("payload");
  expectKvHandleRefused(nodeClient_->enqueue(handle, message));
  // Dequeue's long poll reads the binding's queue before it waits; a KV
  // binding has none, so it is refused there, before any state-machine read.
  const absl::Status dequeueStatus = nodeClient_->dequeue(handle).status();
  ASSERT_FALSE(dequeueStatus.ok());
  EXPECT_EQ(dequeueStatus.code(), absl::StatusCode::kFailedPrecondition)
      << dequeueStatus;
  EXPECT_TRUE(
      absl::StrContains(dequeueStatus.message(), "not queue-bound consumer"))
      << dequeueStatus;
  expectKvHandleRefused(nodeClient_->ack(handle, std::string(kMessageId)));
  OpNetSubstrateCreatePromiseRequest createPromise;
  createPromise.set_connection_id(handle);
  createPromise.set_activation_id(std::string(kActivationId));
  createPromise.set_ordinal(0);
  createPromise.set_task_spec("task");
  expectKvHandleRefused(nodeClient_->createPromise(createPromise).status());
  OpNetSubstrateAwaitFutureRequest awaitFuture;
  awaitFuture.set_connection_id(handle);
  awaitFuture.set_root_id(std::string(kRootId));
  awaitFuture.set_timeout_millis(100);
  expectKvHandleRefused(nodeClient_->awaitFuture(awaitFuture).status());
  OpNetSubstrateCreateCallRequest createCall;
  createCall.set_connection_id(handle);
  createCall.set_activation_id(std::string(kActivationId));
  createCall.set_ordinal(0);
  createCall.set_request("request");
  expectKvHandleRefused(nodeClient_->createCall(createCall).status());

  // None of them changed anything: the handle is still a KV, and it holds
  // nothing.
  const absl::StatusOr<OpNetSubstrateKvResponse> stillAKv = get(handle, "k");
  ASSERT_TRUE(stillAKv.ok()) << stillAKv.status();
  EXPECT_FALSE(stillAKv->kv().found());
  const absl::StatusOr<OpNetSubstrateKvResponse> stillEmpty =
      list(handle, "", 0, "");
  ASSERT_TRUE(stillEmpty.ok()) << stillEmpty.status();
  EXPECT_EQ(stillEmpty->kv().entries_size(), 0);
}

// Every other connection operation refuses a KV handle too, queue, scatter,
// gather and Promise alike; dequeue and gather also on a second node service
// over the same adapter, whose connection cache has never seen the handle.
TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_everyNonKvOperationRefusesAKvHandle) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const auto expectRefused = [](absl::string_view operation,
                                const absl::Status& status) {
    ASSERT_FALSE(status.ok()) << operation;
    EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition)
        << operation << ": " << status;
    ABSL_LOG(INFO) << "KV handle refused operation=" << operation
                   << " status_code=" << status.code();
  };

  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> stream =
      nodeClient_->getAsyncStreamClient().lock();
  ASSERT_NE(stream, nullptr);
  folly::CPUThreadPoolExecutor executor(1);
  const auto run = [&executor](auto task) {
    return folly::coro::blockingWait(
        std::move(task).scheduleOn(folly::getKeepAliveToken(executor)));
  };

  expectRefused(
      "nack", nodeClient_->nack(handle, std::string(kMessageId)));
  expectRefused("nack_all", nodeClient_->nackAll(handle));
  expectRefused(
      "extend_ack",
      run(stream->co_extendAck(handle, std::string(kMessageId))));
  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      subports;
  OpNetSubstrateScatterSubportMessage* subport = subports.Add();
  subport->set_subport_name("out");
  subport->mutable_message()->set_message_id(std::string(kMessageId));
  subport->mutable_message()->set_payload("payload");
  state_machine::QueueMessage masterContext;
  masterContext.set_message_id(std::string(kMessageId));
  expectRefused(
      "scatter", run(stream->co_scatter(handle, subports, masterContext)));

  OpNetSubstrateFulfillPromiseRequest fulfill;
  fulfill.set_connection_id(handle);
  fulfill.set_root_id(std::string(kRootId));
  expectRefused("fulfill_promise", nodeClient_->fulfillPromise(fulfill).status());
  OpNetSubstrateFailPromiseRequest fail;
  fail.set_connection_id(handle);
  fail.set_root_id(std::string(kRootId));
  expectRefused("fail_promise", nodeClient_->failPromise(fail).status());
  OpNetSubstrateCancelFutureRequest cancel;
  cancel.set_connection_id(handle);
  cancel.set_root_id(std::string(kRootId));
  cancel.set_reason("test");
  expectRefused("cancel_future", nodeClient_->cancelFuture(cancel).status());
  OpNetSubstrateRetireFutureRequest retire;
  retire.set_connection_id(handle);
  retire.set_root_id(std::string(kRootId));
  expectRefused("retire_future", nodeClient_->retireFuture(retire).status());
  OpNetSubstrateResolvePromiseNodeRequest resolve;
  resolve.set_connection_id(handle);
  resolve.set_root_id(std::string(kRootId));
  expectRefused(
      "resolve_promise_node", nodeClient_->resolvePromiseNode(resolve).status());

  // A second node service over the same adapter: a cold connection cache.
  const std::filesystem::path coldSocketPath =
      std::filesystem::path(socketPath_.string() + ".cold");
  std::filesystem::remove(coldSocketPath);
  const std::string coldTarget = "unix://" + coldSocketPath.string();
  OpNetSubstrateNodeGrpcService coldNodeService(adapter_.get());
  ::grpc::ServerBuilder builder;
  builder.AddListeningPort(coldTarget, ::grpc::InsecureServerCredentials());
  builder.RegisterService(&coldNodeService);
  const std::unique_ptr<::grpc::Server> coldServer = builder.BuildAndStart();
  ASSERT_NE(coldServer, nullptr);
  {
    OpNetSubstrateNodeClient coldClient(coldTarget);
    expectRefused("cold dequeue", coldClient.dequeue(handle).status());
    const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> coldStream =
        coldClient.getAsyncStreamClient().lock();
    ASSERT_NE(coldStream, nullptr);
    expectRefused(
        "cold gather", run(coldStream->co_gather(handle)).status());
  }
  coldServer->Shutdown();
  std::filesystem::remove(coldSocketPath);

  // The KV is still empty.
  const absl::StatusOr<OpNetSubstrateKvResponse> stillEmpty =
      list(handle, "", 0, "");
  ASSERT_TRUE(stillEmpty.ok()) << stillEmpty.status();
  EXPECT_EQ(stillEmpty->kv().entries_size(), 0);
}

TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_kvReadsWaitForALeaderThatHasAppliedItsTerm) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const absl::StatusOr<OpNetSubstrateKvResponse> created =
      create(handle, "t1/ns", "checkpoint-1");
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);

  OpNetSubstrateKvGetRequest getRequest;
  getRequest.set_kv_handle(handle);
  getRequest.set_key("t1/ns");
  OpNetSubstrateKvListRequest listRequest;
  listRequest.set_kv_handle(handle);
  listRequest.set_prefix("t1/");

  // Elected in a new term but before its leader start: braft says leader,
  // but entries the old leader committed may not be applied here yet.
  executor_->setLeader(false);
  executor_->becomeLeaderBeforeLeaderStart();
  const absl::StatusOr<MultiQueueKvResult> early = adapter_->kvGet(getRequest);
  ASSERT_FALSE(early.ok());
  EXPECT_EQ(early.status().code(), absl::StatusCode::kUnavailable)
      << early.status();
  const absl::StatusOr<MultiQueueKvResult> earlyList =
      adapter_->kvList(listRequest);
  ASSERT_FALSE(earlyList.ok());
  EXPECT_EQ(earlyList.status().code(), absl::StatusCode::kUnavailable)
      << earlyList.status();

  executor_->completeLeaderStart();
  const absl::StatusOr<MultiQueueKvResult> started = adapter_->kvGet(getRequest);
  ASSERT_TRUE(started.ok()) << started.status();
  EXPECT_EQ(started->value(), "checkpoint-1");
  EXPECT_EQ(started->version(), created->kv().version());

  // A leader that fails the read barrier (its no-op cannot commit: it lost
  // its quorum) does not answer.
  executor_->setReplicateStatus(absl::UnavailableError("no quorum"));
  const absl::StatusOr<MultiQueueKvResult> fenced = adapter_->kvGet(getRequest);
  ASSERT_FALSE(fenced.ok());
  EXPECT_EQ(fenced.status().code(), absl::StatusCode::kUnavailable)
      << fenced.status();
  executor_->setReplicateStatus(absl::OkStatus());

  // A follower does not answer either; the node service redirects.
  executor_->setLeader(false);
  const absl::StatusOr<MultiQueueKvResult> follower =
      adapter_->kvGet(getRequest);
  ASSERT_FALSE(follower.ok());
  EXPECT_EQ(follower.status().code(), absl::StatusCode::kUnavailable)
      << follower.status();
}

// A KV read commits a no-op log barrier first. A leader that still holds the
// role and passes readFence but cannot commit (cut off from its quorum, where
// a newer leader may have taken writes) answers Unavailable and reads
// nothing.
TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_kvReadsCommitALogBarrierAndAPartitionedLeaderDoesNotAnswer) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const absl::StatusOr<OpNetSubstrateKvResponse> created =
      create(handle, "t1/ns", "checkpoint-1");
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  OpNetSubstrateKvGetRequest getRequest;
  getRequest.set_kv_handle(handle);
  getRequest.set_key("t1/ns");
  OpNetSubstrateKvListRequest listRequest;
  listRequest.set_kv_handle(handle);
  listRequest.set_prefix("t1/");

  // A healthy read commits exactly one barrier entry, then reads.
  const uint64_t beforeRead = lastLogIndex();
  const absl::StatusOr<MultiQueueKvResult> read = adapter_->kvGet(getRequest);
  ASSERT_TRUE(read.ok()) << read.status();
  EXPECT_EQ(read->value(), "checkpoint-1");
  ASSERT_EQ(lastLogIndex(), beforeRead + 1);
  state_machine::MultiQueueCommand barrier;
  ASSERT_TRUE(barrier.ParseFromString(executor_->replicatedCommands().back()));
  EXPECT_TRUE(barrier.has_read_barrier()) << barrier.DebugString();

  executor_->setReplicateStatus(
      absl::DeadlineExceededError("no quorum: entry not committed"));
  ASSERT_TRUE(adapter_->isLeader());
  const uint64_t beforePartitioned = lastLogIndex();
  const absl::StatusOr<MultiQueueKvResult> partitionedGet =
      adapter_->kvGet(getRequest);
  ASSERT_FALSE(partitionedGet.ok());
  EXPECT_EQ(partitionedGet.status().code(), absl::StatusCode::kUnavailable)
      << partitionedGet.status();
  const absl::StatusOr<MultiQueueKvResult> partitionedList =
      adapter_->kvList(listRequest);
  ASSERT_FALSE(partitionedList.ok());
  EXPECT_EQ(partitionedList.status().code(), absl::StatusCode::kUnavailable)
      << partitionedList.status();
  EXPECT_EQ(lastLogIndex(), beforePartitioned);

  executor_->setReplicateStatus(absl::OkStatus());
  const absl::StatusOr<MultiQueueKvResult> healed = adapter_->kvGet(getRequest);
  ASSERT_TRUE(healed.ok()) << healed.status();
  EXPECT_EQ(healed->value(), "checkpoint-1");
}

// The adapter's snapshot reads (getConnectionBinding, getNodeBindToken, the
// queue and diagnostics reads, ...) read a snapshot without KV stores, so a
// 1 MiB value is not copied per read; the Raft snapshot keeps it.
TEST_F(
    OpNetSubstrateKvIntegrationTest,
    test_snapshotReadsLeaveKvValuesOutAndTheRaftSnapshotKeepsThem) {
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const std::string bigValue(1 << 20, 'v');
  const absl::StatusOr<OpNetSubstrateKvResponse> created =
      create(handle, "t1/ns", bigValue);
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);

  for (const OpNetSubstrateStateMachineAdapter::ReadConsistency consistency :
       {OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal,
        OpNetSubstrateStateMachineAdapter::ReadConsistency::kLinearizable}) {
    const absl::StatusOr<state_machine::MultiQueueSnapshotState> read =
        adapter_->readSnapshotForTest(consistency);
    ASSERT_TRUE(read.ok()) << read.status();
    EXPECT_EQ(
        read->kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(), 0);
    EXPECT_LT(read->ByteSizeLong(), bigValue.size());
    // The read still answers its non-KV questions: the KV binding is there.
    bool sawKvBinding = false;
    for (const auto& binding : read->connections_sorted_by_connection_id()) {
      sawKvBinding = sawKvBinding || binding.kv_name() == kKvName;
    }
    EXPECT_TRUE(sawKvBinding);
  }
  // A snapshot read site works as before.
  const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
      adapter_->getConnectionBinding(
          handle, OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
  ASSERT_TRUE(binding.ok()) << binding.status();
  EXPECT_EQ(binding->kv_name(), kKvName);

  // The Raft snapshot (braft's save calls buildSnapshot) holds the store and
  // the value.
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> raft =
      adapter_->stateMachineForTest()->buildSnapshot();
  ASSERT_TRUE(raft.ok()) << raft.status();
  const auto& raftSnapshot =
      static_cast<const state_machine::MultiQueueSnapshotState&>(**raft);
  ASSERT_EQ(
      raftSnapshot.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(),
      1);
  EXPECT_GT(raftSnapshot.ByteSizeLong(), bigValue.size());
}

TEST_F(OpNetSubstrateKvIntegrationTest, test_noLogLineHoldsAValueOrAHandle) {
  // Distinctive bytes, so a match is this test's and nothing else's.
  const std::string value = "kv-value-6f1d2a9c-must-not-be-logged";
  const std::string otherValue = "kv-value-0b7e4c11-must-not-be-logged";
  const std::string handle = attachOrFail(kNodeId, kKvName);
  const std::string replicaHandle = attachOrFail(kReplicaNodeId, kKvName);
  const absl::StatusOr<OpNetSubstrateKvResponse> created =
      create(handle, "t1/ns", value);
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK);
  const uint64_t version = created->kv().version();
  // The success paths, and the failure paths that carry a value or a handle.
  ASSERT_TRUE(create(replicaHandle, "t1/ns", otherValue).ok());
  ASSERT_TRUE(compareAndSet(handle, "t1/ns", version + 7, otherValue).ok());
  ASSERT_TRUE(compareAndSet(handle, "t1/ns", version, otherValue).ok());
  ASSERT_TRUE(get(replicaHandle, "t1/ns").ok());
  ASSERT_TRUE(list(handle, "t1/", 0, "").ok());
  FLAGS_braft_opnet_state_machine_kv_max_value_bytes = 8;
  ASSERT_FALSE(create(handle, "t2/ns", value).ok());
  ASSERT_FALSE(attach(kNodeId, kKvName, std::string(kForgedToken)).ok());
  state_machine::QueueMessage message;
  message.set_message_id(std::string(kMessageId));
  message.set_payload(value);
  ASSERT_FALSE(nodeClient_->enqueue(handle, message).ok());

  const std::vector<std::string> messages = logSink_.messages();
  ASSERT_FALSE(messages.empty());
  bool sawHandleFingerprint = false;
  for (const std::string& line : messages) {
    EXPECT_FALSE(absl::StrContains(line, value)) << line;
    EXPECT_FALSE(absl::StrContains(line, otherValue)) << line;
    for (const std::string& secret : secrets_) {
      EXPECT_FALSE(absl::StrContains(line, secret)) << line;
    }
    sawHandleFingerprint = sawHandleFingerprint ||
        absl::StrContains(line, secretFingerprint(handle));
  }
  // The handle is still identifiable in the logs, by its fingerprint.
  EXPECT_TRUE(sawHandleFingerprint);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
