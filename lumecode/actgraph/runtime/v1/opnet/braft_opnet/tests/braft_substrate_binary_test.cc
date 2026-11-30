#include <arpa/inet.h>
#include <fcntl.h>
#include <netinet/in.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

#include <cerrno>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <memory>
#include <optional>
#include <sstream>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/numbers.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include <folly/Singleton.h>
#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/campaign_hold_bounds.h"
#include "lumecode/base/cc/logging/otlp_log_collector.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"

DEFINE_string(
    substrate_binary,
    "",
    "Path to the substrate binary under test.");
DEFINE_string(
    substrate_replica_counts,
    "",
    "Comma-separated list of replica counts to run. Defaults to 1 in CI, 3 "
    "locally.");

bool isCiEnvironment() {
  const char* value = std::getenv("CI");
  if (value == nullptr) {
    return false;
  }
  const std::string ciValue(value);
  if (ciValue.empty() || ciValue == "0" || ciValue == "false") {
    return false;
  }
  return true;
}

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet {
namespace {

// The node bind token every bind presents (substrate design §16), from the
// substrate manager as the OpNet manager fetches it; empty when the manager
// refuses, so the bind then fails with the reason in its status.
std::string nodeBindTokenOrEmpty(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const std::string& jobId,
    const std::string& nodeId) {
  const absl::StatusOr<std::string> token =
      managerClient.getNodeBindToken(jobId, nodeId);
  return token.ok() ? *token : "";
}


namespace substrate =
    lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate;
using namespace substrate;

constexpr int64_t kPendingAckMaxDurationMillis = 15000;
constexpr int kQueueEmptyRetryAttempts = 50;
constexpr int64_t kQueueEmptyRetryDelayMillis = 100;
constexpr int64_t kManagerWritableTimeoutMillis = 30000;
constexpr int64_t kManagerWritablePollDelayMillis = 100;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kQueueId = "20000000-0000-4000-8000-000000000001";
constexpr absl::string_view kReturnQueueId =
    "20000000-0000-4000-8000-000000000002";
constexpr absl::string_view kProducerNodeId =
    "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kConsumerNodeId =
    "30000000-0000-4000-8000-000000000002";
constexpr absl::string_view kMessageId =
    "40000000-0000-4000-8000-000000000001";
constexpr absl::string_view kMessageId2 =
    "40000000-0000-4000-8000-000000000002";
constexpr absl::string_view kMessageId3 =
    "40000000-0000-4000-8000-000000000003";

absl::StatusOr<int> findFreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("failed to create socket");
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return absl::InternalError("failed to bind socket");
  }

  socklen_t addrLen = sizeof(addr);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &addrLen) != 0) {
    ::close(fd);
    return absl::InternalError("failed to resolve socket address");
  }
  const int port = ntohs(addr.sin_port);
  ::close(fd);
  if (port <= 0) {
    return absl::InternalError("invalid port allocated");
  }
  return port;
}

absl::StatusOr<std::vector<int>> parseReplicaCounts(
    const absl::string_view value) {
  std::vector<int> counts;
  for (absl::string_view token :
       absl::StrSplit(value, ',', absl::SkipEmpty())) {
    const std::string trimmed =
        std::string(absl::StripAsciiWhitespace(token));
    if (trimmed.empty()) {
      continue;
    }
    int count = 0;
    if (!absl::SimpleAtoi(trimmed, &count)) {
      return absl::InvalidArgumentError(
          absl::StrCat("Invalid replica count: ", trimmed));
    }
    if (count != 1 && count != 3 && count != 5) {
      return absl::InvalidArgumentError(
          absl::StrCat("Unsupported replica count: ", count));
    }
    counts.push_back(count);
  }
  if (counts.empty()) {
    return absl::InvalidArgumentError("Replica counts must not be empty");
  }
  return counts;
}

absl::Status waitForWritableManager(
    const substrate::OpNetSubstrateManagerClient& managerClient) {
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::milliseconds(kManagerWritableTimeoutMillis);
  absl::Status lastStatus =
      absl::DeadlineExceededError("manager never became writable");
  while (std::chrono::steady_clock::now() < deadline) {
    lastStatus = managerClient.createJobId(std::string(kJobId));
    if (lastStatus.ok()) {
      return absl::OkStatus();
    }
    if (lastStatus.code() != absl::StatusCode::kUnavailable) {
      return lastStatus;
    }
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kManagerWritablePollDelayMillis));
  }
  return lastStatus;
}

struct ReplicaConfig {
  std::string nodeId;
  std::string raftPeer;
  std::string managerTarget;
  std::string nodeTarget;
  std::filesystem::path rootDir;
  // Where the replica's stderr goes when the cluster captures it.
  std::filesystem::path stderrPath;
  // The command line start() launched it with, which restartReplica reuses.
  std::vector<std::string> args;
  pid_t pid = -1;
};

class SubstrateCluster {
 public:
  SubstrateCluster(
      int replicaCount,
      std::string binaryPath,
      std::string otelEndpoint,
      std::vector<std::string> extraArgs = {})
      : replicaCount_(replicaCount),
        binaryPath_(std::move(binaryPath)),
        otelEndpoint_(std::move(otelEndpoint)),
        extraArgs_(std::move(extraArgs)) {}

  absl::Status start() {
    if (binaryPath_.empty()) {
      return absl::InvalidArgumentError("substrate binary must be provided");
    }
    replicas_.clear();

    std::vector<std::string> raftPeers;
    std::vector<std::string> managerTargets;
    std::vector<std::string> nodeTargets;

    for (int index = 0; index < replicaCount_; ++index) {
      const absl::StatusOr<int> port = findFreePort();
      if (!port.ok()) {
        return port.status();
      }
      raftPeers.push_back(absl::StrCat("127.0.0.1:", *port));
    }

    const std::filesystem::path tempRoot =
        std::filesystem::temp_directory_path() /
        absl::StrCat("braft_substrate_test_", ::getpid(), "_", replicaCount_);
    std::filesystem::create_directories(tempRoot);

    for (int index = 0; index < replicaCount_; ++index) {
      std::filesystem::path replicaRoot =
          tempRoot / absl::StrCat("replica_", index);
      std::filesystem::create_directories(replicaRoot);

      std::filesystem::path managerSock = replicaRoot / "manager.sock";
      std::filesystem::path nodeSock = replicaRoot / "node.sock";
      std::filesystem::remove(managerSock);
      std::filesystem::remove(nodeSock);

      managerTargets.push_back(absl::StrCat("unix://", managerSock.string()));
      nodeTargets.push_back(absl::StrCat("unix://", nodeSock.string()));

      ReplicaConfig replica;
      replica.nodeId = absl::StrCat(
          "30000000-0000-4000-8000-00000000000",
          (index + 1));
      replica.raftPeer = raftPeers[index];
      replica.managerTarget = managerTargets.back();
      replica.nodeTarget = nodeTargets.back();
      replica.rootDir = replicaRoot;
      replica.stderrPath = replicaRoot / "stderr.log";
      replicas_.push_back(std::move(replica));
    }

    const std::string raftPeersArg = absl::StrJoin(raftPeers, ",");
    const std::string redirectGroup1PeersArg = absl::StrJoin(managerTargets, ",");
    const std::string redirectGroup2PeersArg = absl::StrJoin(nodeTargets, ",");
    const std::string redirectGroup3PeersArg = absl::StrJoin(nodeTargets, ",");
    const std::string redirectGroup1HintsArg = redirectGroup1PeersArg;
    const std::string redirectGroup2HintsArg = redirectGroup2PeersArg;
    const std::string redirectGroup3HintsArg = redirectGroup3PeersArg;

    for (int index = 0; index < replicaCount_; ++index) {
      ReplicaConfig& replica = replicas_[index];
      const std::filesystem::path logDir = replica.rootDir / "log";
      const std::filesystem::path metaDir = replica.rootDir / "raft_meta";
      const std::filesystem::path snapshotDir = replica.rootDir / "snapshot";
      std::filesystem::create_directories(logDir);
      std::filesystem::create_directories(metaDir);
      std::filesystem::create_directories(snapshotDir);

      std::vector<std::string> args = {
          binaryPath_,
          absl::StrCat("--opnet_substrate_replica_count=", replicaCount_),
          absl::StrCat("--opnet_substrate_node_id=", replica.nodeId),
          absl::StrCat("--opnet_substrate_raft_peers=", raftPeersArg),
          absl::StrCat("--opnet_substrate_manager_target=",
                       replica.managerTarget),
          absl::StrCat("--opnet_substrate_node_target=", replica.nodeTarget),
          absl::StrCat(
              "--opnet_substrate_redirect_group_1_peers=",
              redirectGroup1PeersArg),
          absl::StrCat(
              "--opnet_substrate_redirect_group_2_peers=",
              redirectGroup2PeersArg),
          absl::StrCat(
              "--opnet_substrate_redirect_group_3_peers=",
              redirectGroup3PeersArg),
          absl::StrCat(
              "--opnet_substrate_redirect_group_1_hints=",
              redirectGroup1HintsArg),
          absl::StrCat(
              "--opnet_substrate_redirect_group_2_hints=",
              redirectGroup2HintsArg),
          absl::StrCat(
              "--opnet_substrate_redirect_group_3_hints=",
              redirectGroup3HintsArg),
          "--braft_opnet_substrate_raft_group_id=opnet-substrate-test",
          absl::StrCat("--braft_opnet_substrate_raft_peer_id=",
                       replica.raftPeer),
          absl::StrCat("--braft_opnet_substrate_raft_listen_address=",
                       replica.raftPeer),
          absl::StrCat("--braft_opnet_substrate_raft_log_uri=local://",
                       logDir.string()),
          absl::StrCat("--braft_opnet_substrate_raft_meta_uri=local://",
                       metaDir.string()),
          absl::StrCat("--braft_opnet_substrate_raft_snapshot_uri=local://",
                       snapshotDir.string()),
          "--braft_opnet_substrate_dequeue_long_poll_timeout_millis=5000",
      };
      args.insert(args.end(), extraArgs_.begin(), extraArgs_.end());
      replica.args = args;
      const absl::Status launchStatus = _launch(&replica, args, O_TRUNC);
      if (!launchStatus.ok()) {
        return launchStatus;
      }
    }

    return absl::OkStatus();
  }

  // Kills one replica if it runs, as a crash would, and starts it again on
  // the same directories, ports and sockets with start()'s flags followed by
  // `extraArgs`. A captured stderr is appended to.
  absl::Status restartReplica(
      const size_t index,
      const std::vector<std::string>& extraArgs = {}) {
    killReplica(index);
    ReplicaConfig& replica = replicas_.at(index);
    for (const std::string& target :
         {replica.managerTarget, replica.nodeTarget}) {
      std::filesystem::remove(std::string(absl::StripPrefix(target, "unix://")));
    }
    std::vector<std::string> args = replica.args;
    args.insert(args.end(), extraArgs.begin(), extraArgs.end());
    return _launch(&replica, args, O_APPEND);
  }

  // Kills every replica that runs, leaving its directories for a restart.
  void killAll() {
    for (size_t index = 0; index < replicas_.size(); ++index) {
      killReplica(index);
    }
  }

  // Waits up to `timeoutMillis` for one replica to exit by itself and
  // returns its wait status; nullopt, with the replica left running, when it
  // does not.
  std::optional<int> waitForReplicaExit(
      const size_t index, const int64_t timeoutMillis) {
    ReplicaConfig& replica = replicas_.at(index);
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(timeoutMillis);
    while (replica.pid > 0 && std::chrono::steady_clock::now() < deadline) {
      int status = 0;
      if (::waitpid(replica.pid, &status, WNOHANG) == replica.pid) {
        replica.pid = -1;
        return status;
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(100));
    }
    return std::nullopt;
  }

  void stop() {
    for (ReplicaConfig& replica : replicas_) {
      if (replica.pid <= 0) {
        continue;
      }
      ::kill(replica.pid, SIGTERM);
    }
    for (ReplicaConfig& replica : replicas_) {
      if (replica.pid <= 0) {
        continue;
      }
      int status = 0;
      ::waitpid(replica.pid, &status, 0);
      replica.pid = -1;
    }
    for (const ReplicaConfig& replica : replicas_) {
      std::error_code ec;
      std::filesystem::remove_all(replica.rootDir, ec);
    }
    replicas_.clear();
  }

  // Kills one replica outright, as a crash or a lost node would.
  void killReplica(const size_t index) {
    ReplicaConfig& replica = replicas_.at(index);
    if (replica.pid <= 0) {
      return;
    }
    ::kill(replica.pid, SIGKILL);
    int status = 0;
    ::waitpid(replica.pid, &status, 0);
    replica.pid = -1;
  }

  // Sends `signalNumber` to one replica and returns its wait status.
  int signalReplica(const size_t index, const int signalNumber) {
    ReplicaConfig& replica = replicas_.at(index);
    if (replica.pid <= 0) {
      return -1;
    }
    ::kill(replica.pid, signalNumber);
    int status = 0;
    ::waitpid(replica.pid, &status, 0);
    replica.pid = -1;
    return status;
  }

  // Sends each replica's stderr to its `stderrPath` instead of the test's.
  // Call before start().
  void captureStderr() { captureStderr_ = true; }

  const std::vector<ReplicaConfig>& replicas() const { return replicas_; }

 private:
  absl::Status _launch(
      ReplicaConfig* replica,
      std::vector<std::string> args,
      const int stderrOpenMode) {
    const std::string stderrPath = replica->stderrPath.string();
    const pid_t pid = ::fork();
    if (pid < 0) {
      return absl::InternalError("fork failed");
    }
    if (pid == 0) {
      ::setenv("LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT", otelEndpoint_.c_str(), 1);
      ::setenv("LUMESOF_LOG_LEVEL", "info", 1);
      if (captureStderr_) {
        const int stderrFd = ::open(
            stderrPath.c_str(),
            O_WRONLY | O_CREAT | stderrOpenMode | O_CLOEXEC,
            0644);
        if (stderrFd >= 0) {
          ::dup2(stderrFd, STDERR_FILENO);
        }
      }

      std::vector<char*> argv;
      argv.reserve(args.size() + 1);
      for (std::string& arg : args) {
        argv.push_back(arg.data());
      }
      argv.push_back(nullptr);
      ::execv(argv[0], argv.data());
      std::cerr << "execv failed errno=" << errno << "\n";
      _exit(1);
    }
    replica->pid = pid;
    return absl::OkStatus();
  }

  int replicaCount_ = 0;
  std::string binaryPath_;
  std::string otelEndpoint_;
  std::vector<std::string> extraArgs_;
  std::vector<ReplicaConfig> replicas_;
  bool captureStderr_ = false;
};

absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
waitForQueueEmpty(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) {
  for (int attempt = 0; attempt < kQueueEmptyRetryAttempts; ++attempt) {
    const absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
        response = managerClient.isQueueEmpty(queueKey, readConsistency);
    if (!response.ok()) {
      return response.status();
    }
    if (response->queueEmpty) {
      return *response;
    }
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kQueueEmptyRetryDelayMillis));
  }
  return absl::DeadlineExceededError(
      "IsQueueEmpty still reported non-empty after retries");
}

state_machine::MultiQueueQueueKey buildQueueKey() {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(std::string(kQueueId));
  return queueKey;
}

state_machine::MultiQueueQueueKey buildReturnQueueKey() {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(kJobId));
  queueKey.set_queue_id(std::string(kReturnQueueId));
  return queueKey;
}

state_machine::QueueMessage buildMessage(
    const std::string& messageId,
    const std::string& payload = "payload-1",
    const std::string& traceId = "") {
  state_machine::QueueMessage message;
  message.set_message_id(messageId);
  message.set_payload(payload);
  if (!traceId.empty()) {
    message.set_trace_id(traceId);
  }
  return message;
}

// The fence test's loop period, short so several runs fit in a second.
constexpr int64_t kFenceTestLoopIntervalMillis = 50;
// How many loop periods the fence test watches the log index across.
constexpr int kFenceTestQuietIntervals = 10;
// Lets an entry that is already in flight, such as a new leader's first
// entry, apply before the index is sampled.
constexpr int kFenceTestSettleIntervals = 6;
constexpr int64_t kLeaderElectionTimeoutMillis = 30000;
constexpr int64_t kLeaderPollDelayMillis = 100;
constexpr absl::string_view kHibernationId = "hibernation-h1";
constexpr uint64_t kGeneration = 1;

void sleepIntervals(const int intervals) {
  std::this_thread::sleep_for(
      std::chrono::milliseconds(intervals * kFenceTestLoopIntervalMillis));
}

std::unique_ptr<substrate::OpNetSubstrateManagerService::Stub> newManagerStub(
    const std::string& managerTarget) {
  return substrate::OpNetSubstrateManagerService::NewStub(::grpc::CreateChannel(
      managerTarget, ::grpc::InsecureChannelCredentials()));
}

// The leader's applied log index, from a linearizable read on that replica.
// A replica that is not the leader answers a redirect or an error, never OK:
// FailedPrecondition for a redirect or a non-retryable result, Unavailable
// for a transport failure or an Unavailable result (a leader still applying
// entries it has committed refuses a linearizable read until it catches up).
absl::StatusOr<int64_t> readLeaderAppliedIndex(
    const std::string& managerTarget) {
  substrate::OpNetSubstrateIsQueueEmptyRequest request;
  *request.mutable_queue_key() = buildQueueKey();
  request.set_read_consistency(OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
  request.set_reachable_address(managerTarget);
  substrate::OpNetSubstrateIsQueueEmptyResponse response;
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  const ::grpc::Status status =
      newManagerStub(managerTarget)->IsQueueEmpty(&context, request, &response);
  if (!status.ok()) {
    return absl::UnavailableError(status.error_message());
  }
  if (response.outcome_case() !=
      substrate::OpNetSubstrateIsQueueEmptyResponse::kResult) {
    return absl::FailedPreconditionError(
        absl::StrCat("not the leader: ", response.DebugString()));
  }
  if (response.result().code() == OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE) {
    return absl::UnavailableError(
        absl::StrCat("leader read unavailable: ", response.DebugString()));
  }
  if (response.result().code() != OPNET_SUBSTRATE_RESULT_CODE_OK) {
    return absl::FailedPreconditionError(
        absl::StrCat("leader read refused: ", response.DebugString()));
  }
  return response.read_metadata().last_applied_index();
}

// Polls the live replicas until one answers a linearizable read.
absl::StatusOr<size_t> waitForLeaderIndex(const SubstrateCluster& cluster) {
  const auto deadline =
      std::chrono::steady_clock::now() +
      std::chrono::milliseconds(kLeaderElectionTimeoutMillis);
  while (std::chrono::steady_clock::now() < deadline) {
    for (size_t index = 0; index < cluster.replicas().size(); ++index) {
      const ReplicaConfig& replica = cluster.replicas()[index];
      if (replica.pid <= 0) {
        continue;
      }
      if (readLeaderAppliedIndex(replica.managerTarget).ok()) {
        return index;
      }
    }
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kLeaderPollDelayMillis));
  }
  return absl::DeadlineExceededError("no replica became leader");
}

substrate::OpNetSubstrateSetMutationFenceResponse setMutationFence(
    const std::string& managerTarget) {
  substrate::OpNetSubstrateSetMutationFenceRequest request;
  request.set_hibernation_id(std::string(kHibernationId));
  request.set_generation(kGeneration);
  request.set_reachable_address(managerTarget);
  substrate::OpNetSubstrateSetMutationFenceResponse response;
  ::grpc::ClientContext context;
  const ::grpc::Status status = newManagerStub(managerTarget)
                                    ->SetMutationFence(&context, request, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return response;
}

substrate::OpNetSubstrateClearMutationFenceResponse clearMutationFence(
    const std::string& managerTarget) {
  substrate::OpNetSubstrateClearMutationFenceRequest request;
  request.set_hibernation_id(std::string(kHibernationId));
  request.set_generation(kGeneration);
  request.set_reachable_address(managerTarget);
  substrate::OpNetSubstrateClearMutationFenceResponse response;
  ::grpc::ClientContext context;
  const ::grpc::Status status =
      newManagerStub(managerTarget)
          ->ClearMutationFence(&context, request, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return response;
}

// CreateQueue for the return queue on one replica, answered by its envelope.
substrate::OpNetSubstrateResult createReturnQueue(
    const std::string& managerTarget) {
  substrate::OpNetSubstrateCreateQueueRequest request;
  *request.mutable_queue_key() = buildReturnQueueKey();
  request.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  request.set_reachable_address(managerTarget);
  substrate::OpNetSubstrateCreateQueueResponse response;
  ::grpc::ClientContext context;
  const ::grpc::Status status =
      newManagerStub(managerTarget)->CreateQueue(&context, request, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  EXPECT_EQ(
      response.outcome_case(),
      substrate::OpNetSubstrateCreateQueueResponse::kResult);
  return response.result();
}

// A replica's applied index from GetReplicaStatus, which each replica
// answers from its own state with no log entry (substrate design §7, the
// per-replica exception). A linearizable read would append its own read
// barrier no-op, so it cannot witness that nothing else was appended.
absl::StatusOr<int64_t> readReplicaAppliedIndex(const std::string& nodeTarget) {
  substrate::OpNetSubstrateGetReplicaStatusResponse response;
  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  const ::grpc::Status status =
      substrate::OpNetSubstrateNodeService::NewStub(
          ::grpc::CreateChannel(nodeTarget, ::grpc::InsecureChannelCredentials()))
          ->GetReplicaStatus(
              &context, substrate::OpNetSubstrateGetReplicaStatusRequest{},
              &response);
  if (!status.ok()) {
    return absl::UnavailableError(status.error_message());
  }
  return static_cast<int64_t>(response.applied_index());
}

// The leader's applied index across kFenceTestQuietIntervals loop periods,
// after letting in-flight entries settle, read from the leader's own
// GetReplicaStatus so the reads append nothing themselves.
struct IndexSample {
  int64_t before = 0;
  int64_t after = 0;
};
absl::StatusOr<IndexSample> sampleIndexAcrossQuietPeriod(
    const std::string& leaderNodeTarget) {
  sleepIntervals(kFenceTestSettleIntervals);
  const absl::StatusOr<int64_t> before =
      readReplicaAppliedIndex(leaderNodeTarget);
  if (!before.ok()) {
    return before.status();
  }
  sleepIntervals(kFenceTestQuietIntervals);
  const absl::StatusOr<int64_t> after =
      readReplicaAppliedIndex(leaderNodeTarget);
  if (!after.ok()) {
    return after.status();
  }
  return IndexSample{.before = *before, .after = *after};
}

std::string readFileText(const std::filesystem::path& path) {
  std::ifstream stream(path);
  std::stringstream text;
  text << stream.rdbuf();
  return text.str();
}

std::unique_ptr<substrate::OpNetSubstrateNodeService::Stub> newNodeStub(
    const std::string& nodeTarget) {
  return substrate::OpNetSubstrateNodeService::NewStub(::grpc::CreateChannel(
      nodeTarget, ::grpc::InsecureChannelCredentials()));
}

// The fenced-shutdown tests' claim name, as Cluster Manager renders it.
constexpr absl::string_view kClaimName = "opnet-substrate-replica0-data";
// The shutdown thread's log lines (braft_substrate_main.cc) and BraftNode's
// line for a completed log-tail fsync.
constexpr absl::string_view kFencedShutdownLine = "while fenced hibernation_id=";
constexpr absl::string_view kFencedShutdownSyncedLine =
    "fenced shutdown: log tail synced";
constexpr absl::string_view kUnfencedShutdownLine =
    "not fenced, no log tail sync";
constexpr absl::string_view kLogTailSyncedLine = "event=log_tail_sync_success";

// The campaign hold tests (substrate design §7.2, §12 item 8). Every wait on
// braft state is a 30 s guard; the replay window is held open by the
// test-only apply delay, not by timing.
constexpr absl::string_view kRaftGroupId = "opnet-substrate-test";
constexpr int64_t kHoldGuardMillis = 30000;
constexpr int kHoldTestLagEntries = 50;
// 40 ms an entry: the backlog below replays for well over 20 s, longer than
// a held replica's slowest campaign (about 11 s) plus the test's own steps.
constexpr int kHoldTestApplyDelayMicros = 40000;
constexpr int kHoldTestBacklogWrites = 600;
// The substrate's defaults, which the hold tests leave in place.
constexpr int64_t kHoldElectionTimeoutMs = 5000;
constexpr int64_t kConfiguredElectionTimeoutMs = 1000;
constexpr absl::string_view kHoldLine =
    "[braft_utils][event=campaign_hold] group=opnet-substrate-test action=hold";

std::string holdLagFlag() {
  return absl::StrCat(
      "--braft_opnet_substrate_campaign_hold_apply_lag_entries=",
      kHoldTestLagEntries);
}

std::string applyDelayFlag() {
  return absl::StrCat(
      "--braft_opnet_substrate_testonly_apply_delay_micros=",
      kHoldTestApplyDelayMicros);
}

// One replica's braft state, from braft's own /raft_stat page on its raft
// port: no substrate code and no log line in between.
struct RaftStat {
  std::string state;
  int64_t term = 0;
  int64_t committedIndex = 0;
  // The election timer's current period, from braft's
  // "election_timer: timeout(<ms>ms) ..." line; -1 when absent.
  int64_t electionTimerTimeoutMs = -1;
};

absl::StatusOr<std::string> httpGet(
    const std::string& hostPort, const std::string& path) {
  const std::vector<std::string> parts = absl::StrSplit(hostPort, ':');
  int port = 0;
  if (parts.size() != 2 || !absl::SimpleAtoi(parts[1], &port)) {
    return absl::InvalidArgumentError(absl::StrCat("bad address ", hostPort));
  }
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("socket failed");
  }
  const absl::Cleanup closeFd([fd]() { ::close(fd); });
  timeval timeout{.tv_sec = 5, .tv_usec = 0};
  ::setsockopt(fd, SOL_SOCKET, SO_RCVTIMEO, &timeout, sizeof(timeout));
  ::setsockopt(fd, SOL_SOCKET, SO_SNDTIMEO, &timeout, sizeof(timeout));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::inet_pton(AF_INET, parts[0].c_str(), &addr.sin_addr) != 1) {
    return absl::InvalidArgumentError(absl::StrCat("bad host ", hostPort));
  }
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    return absl::UnavailableError(absl::StrCat("connect to ", hostPort, " failed"));
  }
  const std::string request = absl::StrCat(
      "GET ", path, " HTTP/1.0\r\nHost: ", hostPort, "\r\n\r\n");
  if (::send(fd, request.data(), request.size(), MSG_NOSIGNAL) !=
      static_cast<ssize_t>(request.size())) {
    return absl::UnavailableError("send failed");
  }
  std::string response;
  char buffer[4096];
  while (true) {
    const ssize_t received = ::recv(fd, buffer, sizeof(buffer), 0);
    if (received <= 0) {
      break;
    }
    response.append(buffer, static_cast<size_t>(received));
    // brpc may keep the connection open: stop once the body is complete.
    const size_t headerEnd = response.find("\r\n\r\n");
    if (headerEnd == std::string::npos) {
      continue;
    }
    const std::string lowerHeaders =
        absl::AsciiStrToLower(response.substr(0, headerEnd));
    const size_t lengthAt = lowerHeaders.find("content-length:");
    if (lengthAt == std::string::npos) {
      continue;
    }
    size_t contentLength = 0;
    const size_t lengthEnd = lowerHeaders.find("\r\n", lengthAt);
    if (absl::SimpleAtoi(
            absl::StripAsciiWhitespace(lowerHeaders.substr(
                lengthAt + 15, lengthEnd - lengthAt - 15)),
            &contentLength) &&
        response.size() >= headerEnd + 4 + contentLength) {
      break;
    }
  }
  const size_t headerEnd = response.find("\r\n\r\n");
  if (headerEnd == std::string::npos) {
    return absl::UnavailableError(absl::StrCat("no response from ", hostPort));
  }
  return response.substr(headerEnd + 4);
}

absl::StatusOr<RaftStat> readRaftStat(const ReplicaConfig& replica) {
  const absl::StatusOr<std::string> body = httpGet(
      replica.raftPeer, absl::StrCat("/raft_stat/", kRaftGroupId));
  if (!body.ok()) {
    return body.status();
  }
  RaftStat stat;
  bool sawState = false;
  for (absl::string_view line : absl::StrSplit(*body, '\n')) {
    line = absl::StripAsciiWhitespace(line);
    if (absl::ConsumePrefix(&line, "state: ")) {
      stat.state = std::string(line);
      sawState = true;
    } else if (absl::ConsumePrefix(&line, "term: ")) {
      static_cast<void>(absl::SimpleAtoi(line, &stat.term));
    } else if (absl::ConsumePrefix(&line, "last_committed_index: ")) {
      static_cast<void>(absl::SimpleAtoi(line, &stat.committedIndex));
    } else if (absl::ConsumePrefix(&line, "election_timer: timeout(")) {
      const size_t end = line.find("ms)");
      if (end != absl::string_view::npos) {
        static_cast<void>(
            absl::SimpleAtoi(line.substr(0, end), &stat.electionTimerTimeoutMs));
      }
    }
  }
  if (!sawState) {
    return absl::UnavailableError(
        absl::StrCat("no raft state from ", replica.raftPeer, ": ", *body));
  }
  return stat;
}

bool isRaftLeader(const ReplicaConfig& replica) {
  if (replica.pid <= 0) {
    return false;
  }
  const absl::StatusOr<RaftStat> stat = readRaftStat(replica);
  return stat.ok() && stat->state == "LEADER";
}

// The live replica braft reports as leader within the guard.
absl::StatusOr<size_t> waitForRaftLeader(const SubstrateCluster& cluster) {
  const auto deadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(kHoldGuardMillis);
  while (std::chrono::steady_clock::now() < deadline) {
    for (size_t index = 0; index < cluster.replicas().size(); ++index) {
      if (isRaftLeader(cluster.replicas()[index])) {
        return index;
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaderPollDelayMillis));
  }
  return absl::DeadlineExceededError("braft reported no leader within 30 s");
}

// Appends `count` committed entries through whichever replica leads.
void writeBacklog(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const int count) {
  for (int index = 0; index < count; ++index) {
    const absl::Status status = managerClient.createJobId(
        absl::StrFormat("50000000-0000-4000-8000-%012d", index));
    ASSERT_TRUE(status.ok()) << status << " at write " << index;
  }
}

// Waits for the replica's own hold line, the only outside sign the hold has
// engaged (it is not on any status RPC).
bool waitForHoldLine(const ReplicaConfig& replica) {
  const auto deadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(kHoldGuardMillis);
  while (std::chrono::steady_clock::now() < deadline) {
    if (absl::StrContains(readFileText(replica.stderrPath), kHoldLine)) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaderPollDelayMillis));
  }
  return false;
}

// committed − applied on one replica: braft's commit index from /raft_stat,
// the applied index from GetReplicaStatus. Negative when either is unread.
int64_t replicaApplyLag(const ReplicaConfig& replica) {
  const absl::StatusOr<RaftStat> stat = readRaftStat(replica);
  const absl::StatusOr<int64_t> applied =
      readReplicaAppliedIndex(replica.nodeTarget);
  if (!stat.ok() || !applied.ok()) {
    return -1;
  }
  return stat->committedIndex - *applied;
}

size_t countOccurrences(const std::string& text, const absl::string_view needle) {
  size_t count = 0;
  for (size_t at = text.find(needle); at != std::string::npos;
       at = text.find(needle, at + needle.size())) {
    ++count;
  }
  return count;
}

}  // namespace

TEST(BraftSubstrateBinaryTest, test_binaryLifecycleAndLogs) {
  const absl::StatusOr<std::vector<int>> replicaCounts =
      parseReplicaCounts(FLAGS_substrate_replica_counts);
  ASSERT_TRUE(replicaCounts.ok()) << replicaCounts.status();
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";

  for (const int replicaCount : *replicaCounts) {
    SCOPED_TRACE(absl::StrCat("replica_count=", replicaCount));

    lumesof::logging::OtlpLogCollector collector;
    const absl::Status collectorStatus = collector.start();
    ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;

    const absl::Cleanup logDump([&collector]() {
      collector.dumpAndClearCapturedLogsToStdout();
      static_cast<void>(collector.stop());
    });

    SubstrateCluster cluster(
        replicaCount,
        FLAGS_substrate_binary,
        collector.endpoint());
    const absl::Status startStatus = cluster.start();
    ASSERT_TRUE(startStatus.ok()) << startStatus;

    const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

    const std::string managerTarget = cluster.replicas().front().managerTarget;
    const std::string nodeTarget = cluster.replicas().front().nodeTarget;
    const std::string raftPeer = cluster.replicas().front().raftPeer;
    const substrate::OpNetSubstrateManagerClient managerClient(managerTarget);
    const substrate::OpNetSubstrateNodeClient nodeClient(nodeTarget);

    EXPECT_TRUE(collector.waitForLogBodyContains(
        absl::StrCat("manager listening on ", managerTarget), 20000))
        << "missing manager log";
    EXPECT_TRUE(collector.waitForLogBodyContains(
        absl::StrCat("node listening on ", nodeTarget), 20000))
        << "missing node log";
    EXPECT_TRUE(collector.waitForLogBodyContains(
        absl::StrCat(
            "[braft-opnet-substrate][raft] started group=opnet-substrate-test "
            "peer=",
            raftPeer),
        20000))
        << "missing raft log";

    const state_machine::MultiQueueQueueKey queueKey = buildQueueKey();
    const state_machine::MultiQueueQueueKey returnQueueKey = buildReturnQueueKey();

    ASSERT_TRUE(waitForWritableManager(managerClient).ok());

    ASSERT_TRUE(
        managerClient
            .createNodeId(std::string(kProducerNodeId), std::string(kJobId))
            .ok());
    ASSERT_TRUE(
        managerClient
            .createNodeId(std::string(kConsumerNodeId), std::string(kJobId))
            .ok());

    ASSERT_TRUE(
        managerClient
            .createQueue(
                queueKey,
                kPendingAckMaxDurationMillis,
                state_machine::MultiQueueQueueKind::DETERMINISTIC)
            .ok());
    const absl::StatusOr<std::string> producerHandle = nodeClient.addProducer(
        std::string(kProducerNodeId), std::string(kJobId), std::string(kQueueId),
        "producer-port",
        nodeBindTokenOrEmpty(managerClient, std::string(kJobId), std::string(kProducerNodeId)));
    ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();

    const absl::StatusOr<std::string> consumerHandle = nodeClient.addConsumer(
        std::string(kConsumerNodeId), std::string(kJobId), std::string(kQueueId),
        "consumer-port",
        1,
        nodeBindTokenOrEmpty(managerClient, std::string(kJobId), std::string(kConsumerNodeId)));
    ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();

    ASSERT_TRUE(
        nodeClient
            .enqueue(
                *producerHandle,
                buildMessage(std::string(kMessageId)),
                "req-enqueue")
            .ok());

    const absl::StatusOr<state_machine::QueueMessage> dequeueMessage =
        nodeClient.dequeue(*consumerHandle, "req-dequeue");
    ASSERT_TRUE(dequeueMessage.ok()) << dequeueMessage.status();
    ASSERT_EQ(dequeueMessage->message_id(), std::string(kMessageId));

    ASSERT_TRUE(
        nodeClient
            .ack(*consumerHandle, std::string(kMessageId), "req-ack")
            .ok());

    const absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
        emptyResponse = waitForQueueEmpty(
            managerClient,
            queueKey,
            OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
    ASSERT_TRUE(emptyResponse.ok()) << emptyResponse.status();
    EXPECT_TRUE(emptyResponse->queueEmpty);

  }
}

// Substrate design §12 item 5 and §14.1, on real braft replicas running the
// real leader loop: while the fence is set the leader appends no periodic
// command, a leader elected while fenced appends none either, mutations are
// refused as fenced, and ClearMutationFence resumes ingress and the loop.
// The log index is the witness, since the property is that nothing is
// appended: unfenced, the loop advances it every run. It is read from
// GetReplicaStatus, which appends nothing itself.
TEST(BraftSubstrateBinaryTest, test_mutationFenceStopsThePeriodicLoopOnEveryLeader) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  // A leader change needs a majority left after one replica is lost.
  constexpr int kReplicaCount = 3;

  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      kReplicaCount,
      FLAGS_substrate_binary,
      collector.endpoint(),
      {absl::StrCat(
          "--braft_opnet_substrate_garbage_collect_interval_millis=",
          kFenceTestLoopIntervalMillis)});
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  const substrate::OpNetSubstrateManagerClient managerClient(
      cluster.replicas().front().managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  ASSERT_TRUE(
      managerClient
          .createQueue(
              buildQueueKey(),
              kPendingAckMaxDurationMillis,
              state_machine::MultiQueueQueueKind::DETERMINISTIC)
          .ok());

  const absl::StatusOr<size_t> leaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  const std::string leaderTarget =
      cluster.replicas()[*leaderIndex].managerTarget;
  const std::string leaderNodeTarget =
      cluster.replicas()[*leaderIndex].nodeTarget;

  // Unfenced, the loop appends entries every run.
  const absl::StatusOr<IndexSample> unfencedSample =
      sampleIndexAcrossQuietPeriod(leaderNodeTarget);
  ASSERT_TRUE(unfencedSample.ok()) << unfencedSample.status();
  const int64_t unfencedBefore = unfencedSample->before;
  const int64_t unfencedAfter = unfencedSample->after;
  ASSERT_GT(unfencedAfter, unfencedBefore);

  const substrate::OpNetSubstrateSetMutationFenceResponse fenced =
      setMutationFence(leaderTarget);
  ASSERT_EQ(
      fenced.outcome_case(),
      substrate::OpNetSubstrateSetMutationFenceResponse::kResult);
  ASSERT_EQ(fenced.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << fenced.result().message();
  EXPECT_FALSE(fenced.replayed());
  EXPECT_GT(fenced.fence_index(), static_cast<uint64_t>(unfencedAfter));
  EXPECT_TRUE(collector.waitForLogBodyContains(
      "periodic commands suspended while fenced hibernation_id=hibernation-h1",
      20000));

  const substrate::OpNetSubstrateSetMutationFenceResponse replay =
      setMutationFence(leaderTarget);
  ASSERT_EQ(replay.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << replay.result().message();
  EXPECT_TRUE(replay.replayed());
  EXPECT_GE(replay.fence_index(), fenced.fence_index());

  const substrate::OpNetSubstrateResult refused = createReturnQueue(leaderTarget);
  EXPECT_EQ(refused.code(), OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE)
      << refused.message();
  EXPECT_EQ(refused.message(), state_machine::kMutationFencedMessage);

  const absl::StatusOr<IndexSample> fencedSample =
      sampleIndexAcrossQuietPeriod(leaderNodeTarget);
  ASSERT_TRUE(fencedSample.ok()) << fencedSample.status();
  const int64_t fencedBefore = fencedSample->before;
  const int64_t fencedAfter = fencedSample->after;
  EXPECT_GE(fencedBefore, static_cast<int64_t>(replay.fence_index()));
  EXPECT_EQ(fencedAfter, fencedBefore)
      << "the fenced leader appended entries";

  // A leader elected while fenced reads the fence from applied state.
  cluster.killReplica(*leaderIndex);
  const absl::StatusOr<size_t> newLeaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(newLeaderIndex.ok()) << newLeaderIndex.status();
  ASSERT_NE(*newLeaderIndex, *leaderIndex);
  const std::string newLeaderTarget =
      cluster.replicas()[*newLeaderIndex].managerTarget;
  const std::string newLeaderNodeTarget =
      cluster.replicas()[*newLeaderIndex].nodeTarget;

  const absl::StatusOr<IndexSample> newLeaderSample =
      sampleIndexAcrossQuietPeriod(newLeaderNodeTarget);
  ASSERT_TRUE(newLeaderSample.ok()) << newLeaderSample.status();
  const int64_t newLeaderBefore = newLeaderSample->before;
  const int64_t newLeaderAfter = newLeaderSample->after;
  EXPECT_GE(newLeaderBefore, fencedAfter);
  EXPECT_EQ(newLeaderAfter, newLeaderBefore)
      << "the leader elected while fenced appended entries";

  const substrate::OpNetSubstrateResult refusedByNewLeader =
      createReturnQueue(newLeaderTarget);
  EXPECT_EQ(refusedByNewLeader.code(), OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE)
      << refusedByNewLeader.message();
  EXPECT_EQ(
      refusedByNewLeader.message(), state_machine::kMutationFencedMessage);

  // The matching CLEAR resumes ingress and the loop.
  const substrate::OpNetSubstrateClearMutationFenceResponse cleared =
      clearMutationFence(newLeaderTarget);
  ASSERT_EQ(
      cleared.outcome_case(),
      substrate::OpNetSubstrateClearMutationFenceResponse::kResult);
  ASSERT_EQ(cleared.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << cleared.result().message();
  EXPECT_FALSE(cleared.replayed());

  const substrate::OpNetSubstrateResult created =
      createReturnQueue(newLeaderTarget);
  EXPECT_EQ(created.code(), OPNET_SUBSTRATE_RESULT_CODE_OK) << created.message();

  const absl::StatusOr<IndexSample> resumedSample =
      sampleIndexAcrossQuietPeriod(newLeaderNodeTarget);
  ASSERT_TRUE(resumedSample.ok()) << resumedSample.status();
  const int64_t resumedBefore = resumedSample->before;
  const int64_t resumedAfter = resumedSample->after;
  EXPECT_GT(resumedAfter, resumedBefore)
      << "the loop did not resume after the clear";
  EXPECT_TRUE(collector.waitForLogBodyContains(
      "periodic commands resumed; the mutation fence is clear", 20000));
}

// Substrate design §7.1 through the real binary and the real leader loop: a
// pending message whose holder stopped renewing, dequeued under one leader,
// is requeued one lease after the next leader started, after that leader is
// killed outright (SIGKILL: no braft step-down, so the others elect only after
// the election timeout). The new leader's `lease_grace` gives every held
// delivery a full lease from its start ("Leases across a leader change"), so
// the requeue comes neither at the old deadline nor earlier, and no later than
// one lease after the election. The grace also hides from the requeue time
// whether the leaderless gap counted in cluster time (a lost gap would rebase
// to an earlier leader start and run the lease from there, requeueing at the
// same moment), so the test reads the new leader's start time from its grace
// log line: the gap, at least an election timeout, must be in it. All
// replicas share this machine's clocks, so cluster time tracks the wall
// clock; the freeze log line (seed=window) shows it came from sampled
// fences, not a wall-clock seed.
TEST(BraftSubstrateBinaryTest, test_aKilledLeadersPendingMessageIsRequeuedOneLeaseAfterTheNewLeaderStarts) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  constexpr int kReplicaCount = 3;
  // Long enough that the leaderless gap (one to two election timeouts) is
  // seconds, far above the tolerance below.
  constexpr int64_t kElectionTimeoutMillis = 3000;
  constexpr int64_t kAckDeadlineMillis = 20000;
  // Polls for the requeued message this often (the dequeue long poll).
  constexpr int64_t kDequeuePollMillis = 100;
  // The queue exposes no server-stamped dequeue or requeue time, so the test
  // times both on this machine's clock. Wide enough for a loaded CI host
  // (the dequeue's stamp precedes its reply; the requeue waits for a loop
  // period, its commits and one poll), and still far inside the gap of at
  // least one 3 s election timeout that a lost gap would add.
  constexpr int64_t kEarlyToleranceMillis = 500;
  constexpr int64_t kLateToleranceMillis = 2000;

  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      kReplicaCount,
      FLAGS_substrate_binary,
      collector.endpoint(),
      {absl::StrCat(
           "--braft_opnet_substrate_raft_election_timeout_ms=",
           kElectionTimeoutMillis),
       // The campaign hold stays on (its default), and a longer election
       // timeout needs a longer hold: the least the replicas accept, from
       // braft's defaults (clock drift and --raft_max_election_delay_ms
       // 1000 ms each): 2 x 3000 + 1000 + 1000 + 1000 = 9000 ms.
       absl::StrCat(
           "--braft_opnet_substrate_campaign_hold_election_timeout_ms=",
           lumesof::braft_utils::minimumCampaignHoldTimeoutMs(
               static_cast<int>(kElectionTimeoutMillis),
               lumesof::braft_utils::braftDefaultMaxClockDriftMs())),
       absl::StrCat(
           "--braft_opnet_substrate_dequeue_long_poll_timeout_millis=",
           kDequeuePollMillis)});
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  const substrate::OpNetSubstrateManagerClient managerClient(
      cluster.replicas().front().managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  ASSERT_TRUE(
      managerClient
          .createNodeId(std::string(kProducerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient
          .createNodeId(std::string(kConsumerNodeId), std::string(kJobId))
          .ok());
  ASSERT_TRUE(
      managerClient
          .createQueue(
              buildQueueKey(),
              kAckDeadlineMillis,
              state_machine::MultiQueueQueueKind::DETERMINISTIC)
          .ok());
  // The leader answers a linearizable read of the queue.
  const absl::StatusOr<size_t> leaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  const substrate::OpNetSubstrateNodeClient leaderNodeClient(
      cluster.replicas()[*leaderIndex].nodeTarget);
  const absl::StatusOr<std::string> producerHandle =
      leaderNodeClient.addProducer(
          std::string(kProducerNodeId),
          std::string(kJobId),
          std::string(kQueueId),
          "producer-port",
          nodeBindTokenOrEmpty(
              managerClient, std::string(kJobId), std::string(kProducerNodeId)));
  ASSERT_TRUE(producerHandle.ok()) << producerHandle.status();
  const absl::StatusOr<std::string> consumerHandle =
      leaderNodeClient.addConsumer(
          std::string(kConsumerNodeId),
          std::string(kJobId),
          std::string(kQueueId),
          "consumer-port",
          1,
          nodeBindTokenOrEmpty(
              managerClient, std::string(kJobId), std::string(kConsumerNodeId)));
  ASSERT_TRUE(consumerHandle.ok()) << consumerHandle.status();
  ASSERT_TRUE(
      leaderNodeClient
          .enqueue(*producerHandle, buildMessage(std::string(kMessageId)), "req-enqueue")
          .ok());
  const absl::StatusOr<state_machine::QueueMessage> dequeued =
      leaderNodeClient.dequeue(*consumerHandle, "req-dequeue");
  ASSERT_TRUE(dequeued.ok()) << dequeued.status();
  ASSERT_EQ(dequeued->message_id(), std::string(kMessageId));
  const auto dequeuedAt = std::chrono::steady_clock::now();

  // Several seconds of fence ticks for the followers to sample: a velocity
  // needs ten increases, and a confident leader start ten good samples after
  // that, so 5 s leaves room for a loop slowed to 200 ms on a loaded host.
  std::this_thread::sleep_for(std::chrono::seconds(5));
  // Drained here, so the seed=window line below can only come from a leader
  // start after the kill.
  collector.dumpAndClearCapturedLogsToStdout();
  cluster.killReplica(*leaderIndex);
  const auto killedAt = std::chrono::steady_clock::now();
  const int64_t killedWallUnixMicros =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  const absl::StatusOr<size_t> newLeaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(newLeaderIndex.ok()) << newLeaderIndex.status();
  ASSERT_NE(*newLeaderIndex, *leaderIndex);
  const auto electedAt = std::chrono::steady_clock::now();
  const int64_t electedWallUnixMicros =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  std::cout << "leader killed; a new leader answered after "
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   electedAt - killedAt)
                   .count()
            << " ms" << std::endl;
  // The new leader (the only leader start after the drain above) froze the
  // offset its window sampled from the killed leader's fences, not a
  // wall-clock seed.
  EXPECT_TRUE(collector.waitForLogBodyContains("seed=window", 20000))
      << "the new leader did not freeze from sampled fences";
  // The leaderless gap counts in cluster time: the new leader's start, as its
  // grace carries it, is at least an election timeout after the kill (the
  // followers wait that long without a heartbeat), not the killed leader's
  // last fence.
  ASSERT_TRUE(collector.waitForLogBodyContains("lease grace applied", 20000))
      << "the new leader appended no lease grace";
  std::optional<int64_t> leaderStartUnixMicros;
  for (const lumesof::logging::OtlpLogCollector::CapturedLog& log :
       collector.drainCapturedLogs()) {
    std::cout << "[otlp-collector] " << log.debugLine << std::endl;
    constexpr absl::string_view kToken = "leader_start_unix_micros=";
    const size_t at = log.body.find(kToken);
    if (log.body.find("lease grace applied") == std::string::npos ||
        at == std::string::npos) {
      continue;
    }
    int64_t parsed = 0;
    const std::string digits =
        log.body.substr(
            at + kToken.size(), log.body.find(' ', at) - at - kToken.size());
    ASSERT_TRUE(absl::SimpleAtoi(digits, &parsed)) << log.body;
    leaderStartUnixMicros = parsed;
  }
  ASSERT_TRUE(leaderStartUnixMicros.has_value());
  std::cout << "new leader started at cluster time "
            << (*leaderStartUnixMicros - killedWallUnixMicros) / 1000
            << " ms after the kill (election answered after "
            << (electedWallUnixMicros - killedWallUnixMicros) / 1000 << " ms)"
            << std::endl;
  EXPECT_GE(
      *leaderStartUnixMicros,
      killedWallUnixMicros + (kElectionTimeoutMillis - kEarlyToleranceMillis) * 1000)
      << "the leaderless gap is missing from cluster time";
  EXPECT_LE(
      *leaderStartUnixMicros,
      electedWallUnixMicros + kLateToleranceMillis * 1000);

  // Poll every live replica for the requeued message.
  std::vector<std::unique_ptr<substrate::OpNetSubstrateNodeClient>> survivors;
  for (size_t index = 0; index < cluster.replicas().size(); ++index) {
    if (index != *leaderIndex) {
      survivors.push_back(std::make_unique<substrate::OpNetSubstrateNodeClient>(
          cluster.replicas()[index].nodeTarget));
    }
  }
  std::optional<std::chrono::steady_clock::time_point> redeliveredAt;
  int attempt = 0;
  while (!redeliveredAt.has_value() &&
         std::chrono::steady_clock::now() - electedAt <
             std::chrono::milliseconds(2 * kAckDeadlineMillis)) {
    for (const auto& survivor : survivors) {
      const absl::StatusOr<state_machine::QueueMessage> redelivered =
          survivor->dequeue(
              *consumerHandle, absl::StrCat("req-redeliver-", ++attempt));
      if (redelivered.ok()) {
        EXPECT_EQ(redelivered->message_id(), std::string(kMessageId));
        redeliveredAt = std::chrono::steady_clock::now();
        break;
      }
    }
    if (!redeliveredAt.has_value()) {
      std::this_thread::sleep_for(std::chrono::milliseconds(kDequeuePollMillis));
    }
  }
  ASSERT_TRUE(redeliveredAt.has_value()) << "the message was never requeued";
  const int64_t elapsedMillis =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          *redeliveredAt - dequeuedAt)
          .count();
  // The new leader started after the kill and before it answered.
  const int64_t killedAfterMillis =
      std::chrono::duration_cast<std::chrono::milliseconds>(killedAt - dequeuedAt)
          .count();
  const int64_t electedAfterMillis =
      std::chrono::duration_cast<std::chrono::milliseconds>(electedAt - dequeuedAt)
          .count();
  std::cout << "requeued " << elapsedMillis << " ms after the dequeue (lease "
            << kAckDeadlineMillis << " ms, leader killed at " << killedAfterMillis
            << " ms, new leader answered at " << electedAfterMillis << " ms)"
            << std::endl;
  EXPECT_GE(
      elapsedMillis, killedAfterMillis + kAckDeadlineMillis - kEarlyToleranceMillis);
  EXPECT_LE(
      elapsedMillis, electedAfterMillis + kAckDeadlineMillis + kLateToleranceMillis);
}

// Substrate design §12 item 7, §17 on real braft replicas: a KV attached with
// the node bind token takes 1 MiB values, and a get after the leader is lost
// returns the last write committed before it, at its version, from the new
// leader. No replica logs a value or the handle.
TEST(BraftSubstrateBinaryTest, test_kvGetAfterALeaderChangeReturnsTheLastCommittedWrite) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  // A leader change needs a majority left after one replica is lost.
  constexpr int kReplicaCount = 3;
  constexpr absl::string_view kKvNodeId = "30000000-0000-4000-8000-0000000000e1";
  constexpr absl::string_view kKvNamespaceId =
      "60000000-0000-4000-8000-0000000000e1";
  constexpr int64_t kKvRetryTimeoutMillis = 30000;

  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup collectorStop([&collector]() {
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      kReplicaCount, FLAGS_substrate_binary, collector.endpoint());
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  std::vector<std::string> managerTargets;
  std::vector<std::string> nodeTargets;
  for (const ReplicaConfig& replica : cluster.replicas()) {
    managerTargets.push_back(replica.managerTarget);
    nodeTargets.push_back(replica.nodeTarget);
  }
  // Every replica, so the clients follow the leader through the change.
  const substrate::OpNetSubstrateManagerClient managerClient(
      absl::StrJoin(managerTargets, ","));
  const substrate::OpNetSubstrateNodeClient nodeClient(
      absl::StrJoin(nodeTargets, ","));
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  // The queue waitForLeaderIndex reads.
  ASSERT_TRUE(
      managerClient
          .createQueue(
              buildQueueKey(),
              kPendingAckMaxDurationMillis,
              state_machine::MultiQueueQueueKind::DETERMINISTIC)
          .ok());
  ASSERT_TRUE(
      managerClient.createNodeId(std::string(kKvNodeId), std::string(kJobId))
          .ok());
  const absl::StatusOr<std::string> taskQueueId =
      managerClient.createPromiseNamespace(
          std::string(kJobId),
          std::string(kKvNamespaceId),
          {std::string(kKvNodeId)},
          kPendingAckMaxDurationMillis);
  ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();

  const absl::StatusOr<std::string> refused = nodeClient.attachKv(
      std::string(kKvNodeId), std::string(kJobId), "threads", "");
  ASSERT_FALSE(refused.ok());
  EXPECT_EQ(refused.status().code(), absl::StatusCode::kPermissionDenied)
      << refused.status();
  const std::string token = nodeBindTokenOrEmpty(
      managerClient, std::string(kJobId), std::string(kKvNodeId));
  ASSERT_FALSE(token.empty());
  const absl::StatusOr<std::string> handle = nodeClient.attachKv(
      std::string(kKvNodeId), std::string(kJobId), "threads", token);
  ASSERT_TRUE(handle.ok()) << handle.status();

  // Whole checkpoints: 1 MiB each, the default value bound, each entry
  // replicated on its own. The markers make a logged value findable.
  std::string firstValue(1048576, 'a');
  firstValue.replace(0, 32, "kv-first-3c0e91d7-not-for-logs--");
  std::string lastValue(1048576, 'b');
  lastValue.replace(0, 32, "kv-last-5a7f22b4-not-for-logs---");
  substrate::OpNetSubstrateKvCreateIfAbsentRequest createRequest;
  createRequest.set_kv_handle(*handle);
  createRequest.set_key("t1/ns");
  createRequest.set_value(firstValue);
  const absl::StatusOr<substrate::OpNetSubstrateKvResponse> created =
      nodeClient.kvCreateIfAbsent(createRequest);
  ASSERT_TRUE(created.ok()) << created.status();
  ASSERT_EQ(created->code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << created->message();
  substrate::OpNetSubstrateKvCompareAndSetRequest setRequest;
  setRequest.set_kv_handle(*handle);
  setRequest.set_key("t1/ns");
  setRequest.set_expected_version(created->kv().version());
  setRequest.set_value(lastValue);
  const absl::StatusOr<substrate::OpNetSubstrateKvResponse> set =
      nodeClient.kvCompareAndSet(setRequest);
  ASSERT_TRUE(set.ok()) << set.status();
  ASSERT_EQ(set->code(), OPNET_SUBSTRATE_RESULT_CODE_OK) << set->message();
  const uint64_t lastVersion = set->kv().version();
  EXPECT_GT(lastVersion, created->kv().version());

  const absl::StatusOr<size_t> leaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  cluster.killReplica(*leaderIndex);
  const absl::StatusOr<size_t> newLeaderIndex = waitForLeaderIndex(cluster);
  ASSERT_TRUE(newLeaderIndex.ok()) << newLeaderIndex.status();
  ASSERT_NE(*newLeaderIndex, *leaderIndex);

  // The get retries through the election; once answered it is the new
  // leader's, after its read barrier, and holds the last committed write.
  substrate::OpNetSubstrateKvGetRequest getRequest;
  getRequest.set_kv_handle(*handle);
  getRequest.set_key("t1/ns");
  absl::StatusOr<substrate::OpNetSubstrateKvResponse> read =
      absl::UnavailableError("not read yet");
  const auto readDeadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(kKvRetryTimeoutMillis);
  while (std::chrono::steady_clock::now() < readDeadline) {
    read = nodeClient.kvGet(getRequest);
    if (read.ok() || read.status().code() != absl::StatusCode::kUnavailable) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kLeaderPollDelayMillis));
  }
  ASSERT_TRUE(read.ok()) << read.status();
  ASSERT_EQ(read->code(), OPNET_SUBSTRATE_RESULT_CODE_OK) << read->message();
  ASSERT_TRUE(read->kv().found());
  EXPECT_EQ(read->kv().version(), lastVersion);
  EXPECT_TRUE(read->kv().value() == lastValue)
      << "the new leader returned another value";

  // The new leader writes on from that version.
  setRequest.set_expected_version(lastVersion);
  setRequest.set_value("after-the-change");
  const absl::StatusOr<substrate::OpNetSubstrateKvResponse> setAfter =
      nodeClient.kvCompareAndSet(setRequest);
  ASSERT_TRUE(setAfter.ok()) << setAfter.status();
  ASSERT_EQ(setAfter->code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << setAfter->message();
  EXPECT_GT(setAfter->kv().version(), lastVersion);

  // The replicas' logs, as exported: no value marker, no handle, no token.
  EXPECT_TRUE(collector.waitForLogBodyContains("KV binding created", 20000));
  const std::vector<lumesof::logging::OtlpLogCollector::CapturedLog> logs =
      collector.drainCapturedLogs();
  ASSERT_FALSE(logs.empty());
  for (const lumesof::logging::OtlpLogCollector::CapturedLog& log : logs) {
    EXPECT_FALSE(absl::StrContains(log.body, "kv-first-3c0e91d7")) << log.body;
    EXPECT_FALSE(absl::StrContains(log.body, "kv-last-5a7f22b4")) << log.body;
    EXPECT_FALSE(absl::StrContains(log.body, *handle)) << log.body;
    EXPECT_FALSE(absl::StrContains(log.body, token)) << log.body;
  }
}

// Substrate design §5.3 and §14.2 through the real binary: the claim name
// flag reaches GetReplicaStatus, a checkpoint at the fence answers per
// replica, and a fenced replica that receives SIGTERM fsyncs its log tail
// before it exits by the signal.
TEST(BraftSubstrateBinaryTest, test_fencedShutdownSyncsTheLogTailBeforeExit) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      1,
      FLAGS_substrate_binary,
      collector.endpoint(),
      {absl::StrCat("--braft_opnet_substrate_claim_name=", kClaimName)});
  cluster.captureStderr();
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });
  const ReplicaConfig replica = cluster.replicas().front();
  const absl::Cleanup stderrDump([&replica]() {
    std::cout << "replica stderr:\n" << readFileText(replica.stderrPath);
  });

  const substrate::OpNetSubstrateManagerClient managerClient(
      replica.managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  const substrate::OpNetSubstrateSetMutationFenceResponse fenced =
      setMutationFence(replica.managerTarget);
  ASSERT_EQ(fenced.result().code(), OPNET_SUBSTRATE_RESULT_CODE_OK)
      << fenced.result().message();
  ASSERT_GT(fenced.fence_index(), 0U);

  const std::unique_ptr<substrate::OpNetSubstrateNodeService::Stub> nodeStub =
      newNodeStub(replica.nodeTarget);
  substrate::OpNetSubstrateCheckpointReplicaRequest checkpointRequest;
  checkpointRequest.set_fence_index(fenced.fence_index());
  substrate::OpNetSubstrateCheckpointReplicaResponse checkpoint;
  {
    ::grpc::ClientContext context;
    context.set_deadline(
        std::chrono::system_clock::now() + std::chrono::seconds(30));
    const ::grpc::Status status =
        nodeStub->CheckpointReplica(&context, checkpointRequest, &checkpoint);
    ASSERT_TRUE(status.ok()) << status.error_message();
  }
  EXPECT_GE(checkpoint.snapshot_index(), fenced.fence_index());
  EXPECT_TRUE(checkpoint.fsync_complete());

  substrate::OpNetSubstrateGetReplicaStatusResponse replicaStatus;
  {
    ::grpc::ClientContext context;
    context.set_deadline(
        std::chrono::system_clock::now() + std::chrono::seconds(30));
    const ::grpc::Status status = nodeStub->GetReplicaStatus(
        &context, substrate::OpNetSubstrateGetReplicaStatusRequest{},
        &replicaStatus);
    ASSERT_TRUE(status.ok()) << status.error_message();
  }
  EXPECT_EQ(replicaStatus.node_id(), replica.nodeId);
  EXPECT_EQ(replicaStatus.claim_name(), kClaimName);
  EXPECT_GE(replicaStatus.applied_index(), fenced.fence_index());
  EXPECT_EQ(replicaStatus.snapshot_index(), checkpoint.snapshot_index());
  EXPECT_TRUE(replicaStatus.fsync_complete());

  const int waitStatus = cluster.signalReplica(0, SIGTERM);
  // It still ends by the signal, as before the handler existed.
  EXPECT_TRUE(WIFSIGNALED(waitStatus)) << waitStatus;
  EXPECT_EQ(WTERMSIG(waitStatus), SIGTERM) << waitStatus;

  // After the signal: the fenced shutdown line, then BraftNode's log-tail
  // fsync, then the line the shutdown writes once that fsync returned.
  const std::string stderrText = readFileText(replica.stderrPath);
  const size_t shutdownAt = stderrText.find(kFencedShutdownLine);
  ASSERT_NE(shutdownAt, std::string::npos);
  const size_t syncedAt = stderrText.find(kLogTailSyncedLine, shutdownAt);
  ASSERT_NE(syncedAt, std::string::npos)
      << "no log-tail fsync after the shutdown signal";
  EXPECT_NE(
      stderrText.find(kFencedShutdownSyncedLine, syncedAt), std::string::npos);
  EXPECT_EQ(stderrText.find(kUnfencedShutdownLine), std::string::npos);
}

// Unfenced, SIGTERM ends the replica as before: no log-tail fsync.
TEST(BraftSubstrateBinaryTest, test_unfencedShutdownSyncsNothing) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(1, FLAGS_substrate_binary, collector.endpoint());
  cluster.captureStderr();
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });
  const ReplicaConfig replica = cluster.replicas().front();
  const absl::Cleanup stderrDump([&replica]() {
    std::cout << "replica stderr:\n" << readFileText(replica.stderrPath);
  });

  const substrate::OpNetSubstrateManagerClient managerClient(
      replica.managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());

  const int waitStatus = cluster.signalReplica(0, SIGTERM);
  EXPECT_TRUE(WIFSIGNALED(waitStatus)) << waitStatus;
  EXPECT_EQ(WTERMSIG(waitStatus), SIGTERM) << waitStatus;

  const std::string stderrText = readFileText(replica.stderrPath);
  EXPECT_NE(stderrText.find(kUnfencedShutdownLine), std::string::npos);
  EXPECT_EQ(stderrText.find(kFencedShutdownLine), std::string::npos);
  EXPECT_EQ(stderrText.find(kLogTailSyncedLine), std::string::npos);
}

TEST(BraftSubstrateBinaryTest, test_vFlagRaisesAbslVerbosityAboveTheEnvLevel) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  // LUMESOF_LOG_LEVEL=info (the cluster's own setting) implies verbosity 0;
  // the explicit --v=2 must still reach absl, whose configuration logs a
  // probe at the level it ends up with.
  SubstrateCluster cluster(
      1, FLAGS_substrate_binary, collector.endpoint(), {"--v=2"});
  cluster.captureStderr();
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });
  const ReplicaConfig replica = cluster.replicas().front();

  const substrate::OpNetSubstrateManagerClient managerClient(
      replica.managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());

  const std::string stderrText = readFileText(replica.stderrPath);
  EXPECT_NE(stderrText.find("absl vlog probe emitted at level 2"),
            std::string::npos)
      << "replica stderr did not show absl verbosity 2";
}

TEST(BraftSubstrateBinaryTest, test_newLeaderLogsWhereProposalTimeGoes) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  const absl::Status collectorStatus = collector.start();
  ASSERT_TRUE(collectorStatus.ok()) << collectorStatus;
  const absl::Cleanup logDump([&collector]() {
    collector.dumpAndClearCapturedLogsToStdout();
    static_cast<void>(collector.stop());
  });

  // A 1 s report interval so the first line lands well inside the hang guard;
  // the leader's own periodic commands (time fence, maintenance, garbage
  // collection) are the proposals.
  SubstrateCluster cluster(
      1,
      FLAGS_substrate_binary,
      collector.endpoint(),
      {"--braft_utils_leader_start_latency_report_interval_ms=1000"});
  cluster.captureStderr();
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });
  const ReplicaConfig replica = cluster.replicas().front();
  const substrate::OpNetSubstrateManagerClient managerClient(
      replica.managerTarget);
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());

  constexpr char kLine[] = "[braft_utils][event=leader_start_latency] term=";
  const auto guardEnd = std::chrono::steady_clock::now() + std::chrono::seconds(30);
  std::string stderrText;
  while (std::chrono::steady_clock::now() < guardEnd) {
    stderrText = readFileText(replica.stderrPath);
    if (stderrText.find(kLine) != std::string::npos) {
      break;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(200));
  }
  const size_t lineStart = stderrText.find(kLine);
  ASSERT_NE(lineStart, std::string::npos)
      << "no leader-start latency line within 30 s";
  const std::string line =
      stderrText.substr(lineStart, stderrText.find('\n', lineStart) - lineStart);
  for (const char* component :
       {"queue_wait_us[", "lock_wait_us[", "commit_us[", "apply_us[", "reads="}) {
    EXPECT_NE(line.find(component), std::string::npos) << component << " in " << line;
  }
  EXPECT_EQ(line.find("commit_us[n=0]"), std::string::npos)
      << "the leader's periodic proposals were not timed: " << line;
}

// Substrate design §7.2 and §12 item 8 on three real replicas: a follower
// restarted with a backlog, its replay slowed by the test-only apply delay,
// is held; the leader is killed inside that replay, and the caught-up
// follower, not the replaying one, becomes leader, as braft reports it.
TEST(BraftSubstrateBinaryTest, test_caughtUpReplicaWinsWhileAnotherReplays) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  ASSERT_TRUE(collector.start().ok());
  const absl::Cleanup collectorStop([&collector]() {
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      3, FLAGS_substrate_binary, collector.endpoint(), {holdLagFlag()});
  cluster.captureStderr();
  ASSERT_TRUE(cluster.start().ok());
  const absl::Cleanup clusterCleanup([&cluster]() {
    cluster.killAll();
    cluster.stop();
  });
  std::vector<std::string> managerTargets;
  for (const ReplicaConfig& replica : cluster.replicas()) {
    managerTargets.push_back(replica.managerTarget);
  }
  const substrate::OpNetSubstrateManagerClient managerClient(
      absl::StrJoin(managerTargets, ","));
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  writeBacklog(managerClient, kHoldTestBacklogWrites);

  const absl::StatusOr<size_t> leader = waitForRaftLeader(cluster);
  ASSERT_TRUE(leader.ok()) << leader.status();
  const size_t replaying = (*leader + 1) % 3;
  const size_t caughtUp = (*leader + 2) % 3;
  ASSERT_TRUE(cluster.restartReplica(replaying, {applyDelayFlag()}).ok());
  ASSERT_TRUE(waitForHoldLine(cluster.replicas()[replaying]))
      << "the restarted replica never held";
  const int64_t lagAtKill = replicaApplyLag(cluster.replicas()[replaying]);
  ASSERT_GT(lagAtKill, kHoldTestLagEntries);
  // The hold's effect on braft itself, which the leader outcome alone shows
  // only half the time: the replaying replica's election timer runs on the
  // hold timeout, the caught-up one's on the configured timeout.
  const absl::StatusOr<RaftStat> replayingBeforeKill =
      readRaftStat(cluster.replicas()[replaying]);
  const absl::StatusOr<RaftStat> caughtUpBeforeKill =
      readRaftStat(cluster.replicas()[caughtUp]);
  ASSERT_TRUE(replayingBeforeKill.ok()) << replayingBeforeKill.status();
  ASSERT_TRUE(caughtUpBeforeKill.ok()) << caughtUpBeforeKill.status();
  EXPECT_EQ(
      replayingBeforeKill->electionTimerTimeoutMs, kHoldElectionTimeoutMs);
  EXPECT_EQ(
      caughtUpBeforeKill->electionTimerTimeoutMs, kConfiguredElectionTimeoutMs);

  cluster.killReplica(*leader);
  const auto killedAt = std::chrono::steady_clock::now();
  const absl::StatusOr<size_t> newLeader = waitForRaftLeader(cluster);
  ASSERT_TRUE(newLeader.ok()) << newLeader.status();
  std::cout << "[campaign-hold] new leader replica " << *newLeader << " after "
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - killedAt)
                   .count()
            << " ms; replaying replica " << replaying << " lag at kill "
            << lagAtKill << "\n";
  EXPECT_EQ(*newLeader, caughtUp) << "the replaying replica won";
  const absl::StatusOr<RaftStat> replayingStat =
      readRaftStat(cluster.replicas()[replaying]);
  ASSERT_TRUE(replayingStat.ok()) << replayingStat.status();
  EXPECT_NE(replayingStat->state, "LEADER");
  // Inside the window: the replaying replica has not finished its replay.
  EXPECT_GT(replicaApplyLag(cluster.replicas()[replaying]), kHoldTestLagEntries);
}

// Substrate design §7.2: with every replica behind (a full restart, all
// replays slowed, then the first leader killed during its own replay) the
// hold delays the election but never forbids it. The 30 s guard is the
// liveness bound; the measured time is logged, not asserted.
TEST(BraftSubstrateBinaryTest, test_aLeaderIsElectedWhenEveryReplicaIsBehind) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  ASSERT_TRUE(collector.start().ok());
  const absl::Cleanup collectorStop([&collector]() {
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      3, FLAGS_substrate_binary, collector.endpoint(), {holdLagFlag()});
  cluster.captureStderr();
  ASSERT_TRUE(cluster.start().ok());
  const absl::Cleanup clusterCleanup([&cluster]() {
    cluster.killAll();
    cluster.stop();
  });
  std::vector<std::string> managerTargets;
  for (const ReplicaConfig& replica : cluster.replicas()) {
    managerTargets.push_back(replica.managerTarget);
  }
  const substrate::OpNetSubstrateManagerClient managerClient(
      absl::StrJoin(managerTargets, ","));
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  writeBacklog(managerClient, kHoldTestBacklogWrites);

  cluster.killAll();
  for (size_t index = 0; index < 3; ++index) {
    ASSERT_TRUE(cluster.restartReplica(index, {applyDelayFlag()}).ok());
  }
  const absl::StatusOr<size_t> firstLeader = waitForRaftLeader(cluster);
  ASSERT_TRUE(firstLeader.ok()) << firstLeader.status();
  for (size_t index = 0; index < 3; ++index) {
    if (index != *firstLeader) {
      ASSERT_TRUE(waitForHoldLine(cluster.replicas()[index]))
          << "follower " << index << " never held";
    }
  }

  cluster.killReplica(*firstLeader);
  const auto killedAt = std::chrono::steady_clock::now();
  const absl::StatusOr<size_t> newLeader = waitForRaftLeader(cluster);
  ASSERT_TRUE(newLeader.ok()) << newLeader.status();
  std::cout << "[campaign-hold] every replica behind: replica " << *newLeader
            << " elected "
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - killedAt)
                   .count()
            << " ms after the leader was killed\n";
  // It was elected while still behind.
  EXPECT_GT(replicaApplyLag(cluster.replicas()[*newLeader]), kHoldTestLagEntries);
}

// Substrate design §7.2: a full-cluster restart elects a leader. No replica
// knows the commit index until a leader exists, so none is behind and none
// holds before the election. The hold's state is on no status RPC, only in
// its log line, so this asserts the braft outcome; the hold lines are
// counted into the test log.
TEST(BraftSubstrateBinaryTest, test_aFullClusterRestartElectsALeader) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  ASSERT_TRUE(collector.start().ok());
  const absl::Cleanup collectorStop([&collector]() {
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      3, FLAGS_substrate_binary, collector.endpoint(), {holdLagFlag()});
  cluster.captureStderr();
  ASSERT_TRUE(cluster.start().ok());
  const absl::Cleanup clusterCleanup([&cluster]() {
    cluster.killAll();
    cluster.stop();
  });
  std::vector<std::string> managerTargets;
  for (const ReplicaConfig& replica : cluster.replicas()) {
    managerTargets.push_back(replica.managerTarget);
  }
  const substrate::OpNetSubstrateManagerClient managerClient(
      absl::StrJoin(managerTargets, ","));
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
  writeBacklog(managerClient, kHoldTestBacklogWrites);

  cluster.killAll();
  const auto restartedAt = std::chrono::steady_clock::now();
  for (size_t index = 0; index < 3; ++index) {
    ASSERT_TRUE(cluster.restartReplica(index).ok());
  }
  const absl::StatusOr<size_t> leader = waitForRaftLeader(cluster);
  ASSERT_TRUE(leader.ok()) << leader.status();
  size_t holdLines = 0;
  for (const ReplicaConfig& replica : cluster.replicas()) {
    holdLines += countOccurrences(readFileText(replica.stderrPath), kHoldLine);
  }
  std::cout << "[campaign-hold] full restart: replica " << *leader
            << " elected "
            << std::chrono::duration_cast<std::chrono::milliseconds>(
                   std::chrono::steady_clock::now() - restartedAt)
                   .count()
            << " ms after the restart; hold lines so far " << holdLines
            << "\n";
  ASSERT_TRUE(waitForWritableManager(managerClient).ok());
}

// Substrate design §7.2: the hold is refused with braft's leader lease on,
// before the replica starts anything.
TEST(BraftSubstrateBinaryTest, test_campaignHoldWithLeaderLeaseRefusesToStart) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  lumesof::logging::OtlpLogCollector collector;
  ASSERT_TRUE(collector.start().ok());
  const absl::Cleanup collectorStop([&collector]() {
    static_cast<void>(collector.stop());
  });

  SubstrateCluster cluster(
      1,
      FLAGS_substrate_binary,
      collector.endpoint(),
      {"--raft_enable_leader_lease=true"});
  cluster.captureStderr();
  ASSERT_TRUE(cluster.start().ok());
  const absl::Cleanup clusterCleanup([&cluster]() {
    cluster.killAll();
    cluster.stop();
  });
  const std::optional<int> waitStatus =
      cluster.waitForReplicaExit(0, kHoldGuardMillis);
  ASSERT_TRUE(waitStatus.has_value()) << "the replica kept running";
  ASSERT_TRUE(WIFEXITED(*waitStatus)) << *waitStatus;
  EXPECT_NE(WEXITSTATUS(*waitStatus), 0);
  const std::string stderrText =
      readFileText(cluster.replicas().front().stderrPath);
  EXPECT_NE(stderrText.find("requires --raft_enable_leader_lease=false"),
            std::string::npos)
      << stderrText;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet

int main(int argc, char** argv) {
  ::gflags::ParseCommandLineFlags(&argc, &argv, true);
  // The node client's stream backs off with folly::coro::sleep, which needs
  // the folly singletons (the timekeeper) registered.
  folly::SingletonVault::singleton()->registrationComplete();
  if (FLAGS_substrate_replica_counts.empty()) {
    FLAGS_substrate_replica_counts = isCiEnvironment() ? "1" : "3";
  }
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
