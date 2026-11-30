// Substrate design §5.3, §12 item 5 and §14.2 on real braft replicas: the
// replica checkpoint and status RPCs through the real node gRPC service, the
// real checkpointer, real BraftNodes, the real multi-queue state machine and
// real files on disk. The only seam is the FileSyncer, which records each
// fsync before performing it for real, so a test can see the order of the
// fsyncs relative to the RPC's answer.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/absl_log.h"
#include "absl/log/globals.h"
#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include <butil/at_exit.h>
#include <google/protobuf/message.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/braft_node.h"
#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/file_syncer.h"
#include "lumecode/base/cc/braft_utils/posix_file_syncer.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/tests/recording_file_syncer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpoint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpointer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using lumesof::braft_utils::BraftNode;
using lumesof::braft_utils::BraftNodeConfig;
using lumesof::braft_utils::DeterministicStateMachineAdapter;
using lumesof::braft_utils::FileSyncer;
using lumesof::braft_utils::PosixFileSyncer;
using lumesof::braft_utils::SnapshotOutcome;
using lumesof::braft_utils::SyncEventLog;

constexpr absl::string_view kHibernationId = "hibernation-h1";
constexpr uint64_t kGeneration = 1;
constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
// Long enough that a loaded host does not set off elections mid-test.
constexpr int kElectionTimeoutMs = 1000;
constexpr int kLeaderWaitMs = 20000;
constexpr int kPollMs = 20;
// A checkpoint that must succeed gets a deadline far beyond its expected
// duration, so a slow CI host does not turn it into DEADLINE_EXCEEDED.
constexpr std::chrono::seconds kCheckpointDeadline(30);
// Long enough that an unreached fence index has visibly not applied.
constexpr std::chrono::milliseconds kShortDeadline(300);
// DeterministicStateMachineAdapter's snapshot data file (its private
// kSnapshotFileName), which it fsyncs before braft publishes the snapshot.
constexpr absl::string_view kSnapshotFileName = "deterministic_snapshot.bin";
// The name of the file the vanishing syncer removes before syncing it. It
// sorts before braft's own files, so a listing reaches it first.
constexpr absl::string_view kVanishingFilePrefix = "a_vanishing_segment_";
// How long a directory's listing must stay unchanged to count as settled.
constexpr std::chrono::milliseconds kDirectorySettle(300);

int findFreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_GE(fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  EXPECT_EQ(::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  sockaddr_in bound{};
  socklen_t boundLength = sizeof(bound);
  EXPECT_EQ(
      ::getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &boundLength), 0);
  ::close(fd);
  return ntohs(bound.sin_port);
}

bool waitUntil(const std::function<bool()>& predicate, const int timeoutMs) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
  }
  return predicate();
}

std::vector<std::string> listDirectory(const std::string& directory) {
  std::vector<std::string> names;
  for (const auto& entry : std::filesystem::directory_iterator(directory)) {
    names.push_back(entry.path().filename().string());
  }
  std::sort(names.begin(), names.end());
  return names;
}

// Waits until `directory`'s listing has stayed the same for kDirectorySettle:
// braft has finished the segment renames a snapshot sets off.
bool waitForSettledDirectory(const std::string& directory) {
  std::vector<std::string> last = listDirectory(directory);
  auto stableSince = std::chrono::steady_clock::now();
  return waitUntil(
      [&directory, &last, &stableSince]() {
        const std::vector<std::string> now = listDirectory(directory);
        if (now != last) {
          last = now;
          stableSince = std::chrono::steady_clock::now();
          return false;
        }
        return std::chrono::steady_clock::now() - stableSince >=
            kDirectorySettle;
      },
      kLeaderWaitMs);
}

void writeFile(const std::string& path) {
  std::ofstream stream(path, std::ios::binary | std::ios::trunc);
  stream << "segment";
}

/**
 * FileSyncer that records every call in a SyncEventLog, in the format of
 * braft_utils' RecordingFileSyncer, and then performs it with the real
 * PosixFileSyncer.
 *
 * Two faults can be armed:
 * - a vanishing file: just before syncing a file whose name starts with
 *   kVanishingFilePrefix it removes the file, so the real fsync fails with
 *   errno ENOENT, as when braft renames a log segment between syncLogTail's
 *   listing and its fsync. Armed for N syncs, each removal but the last
 *   leaves a new such file behind, so the next listing finds one; after the
 *   last, a fresh listing finds none. Armed always, every listing finds one.
 * - an injected failure for every file under a directory, standing for an
 *   error that is not a vanished file (EIO).
 *
 * A one-shot hook can also run inside a sync, before it, given the recorded
 * event: to publish another snapshot mid-checkpoint. While the hook runs it is
 * unset, so syncs it causes do not re-enter it.
 *
 * Thread safety: thread-safe; braft's snapshot thread and the RPC thread both
 * call it.
 */
class VanishingFileSyncer final : public FileSyncer {
 public:
  // setVanishTimes() value for a file that vanishes on every listing.
  static constexpr int kVanishAlways = -1;

  explicit VanishingFileSyncer(SyncEventLog* log) : log_(log) {}

  absl::Status syncFile(const absl::string_view path) override {
    const std::string event = absl::StrCat("syncFile:", path);
    log_->append(event);
    _runOnceHook(event);
    const std::filesystem::path filePath{std::string(path)};
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (vanishRemaining_ != 0 &&
          absl::StartsWith(filePath.filename().string(), kVanishingFilePrefix)) {
        std::filesystem::remove(filePath);
        ++vanishedCount_;
        if (vanishRemaining_ > 0) {
          --vanishRemaining_;
        }
        if (vanishRemaining_ != 0) {
          // The next listing finds a new such file.
          writeFile((filePath.parent_path() /
                     absl::StrCat(kVanishingFilePrefix, vanishedCount_))
                        .string());
        }
      }
      if (!failUnder_.empty() && absl::StartsWith(path, failUnder_)) {
        return absl::InternalError(
            absl::StrCat("injected syncFile failure for '", path, "'"));
      }
    }
    return PosixFileSyncer::instance()->syncFile(path);
  }

  absl::Status syncDirectory(const absl::string_view path) override {
    const std::string event = absl::StrCat("syncDirectory:", path);
    log_->append(event);
    _runOnceHook(event);
    return PosixFileSyncer::instance()->syncDirectory(path);
  }

  // The next `times` syncs of a vanishing file remove it first;
  // kVanishAlways for every one.
  void setVanishTimes(const int times) {
    std::lock_guard<std::mutex> lock(mutex_);
    vanishRemaining_ = times;
  }

  void setFailUnder(std::string directory) {
    std::lock_guard<std::mutex> lock(mutex_);
    failUnder_ = std::move(directory);
  }

  // Runs `hook` with each later sync's event ("syncFile:<path>" or
  // "syncDirectory:<path>"), before the sync, until it returns true.
  void setOnceBeforeSync(std::function<bool(absl::string_view)> hook) {
    std::lock_guard<std::mutex> lock(mutex_);
    onceBeforeSync_ = std::move(hook);
  }

  int vanishedCount() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return vanishedCount_;
  }

 private:
  SyncEventLog* log_ = nullptr;
  mutable std::mutex mutex_;
  int vanishRemaining_ = 0;
  std::string failUnder_;
  int vanishedCount_ = 0;
  std::function<bool(absl::string_view)> onceBeforeSync_;

  void _runOnceHook(const std::string& event) {
    std::function<bool(absl::string_view)> hook;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      hook = std::move(onceBeforeSync_);
      onceBeforeSync_ = nullptr;
    }
    if (hook && !hook(event)) {
      std::lock_guard<std::mutex> lock(mutex_);
      if (!onceBeforeSync_) {
        onceBeforeSync_ = std::move(hook);
      }
    }
  }
};

/**
 * One substrate replica in this process, wired as braft_substrate_main wires
 * it: the multi-queue state machine behind DeterministicStateMachineAdapter,
 * a BraftNode, the substrate adapter, the replica checkpointer and the node
 * gRPC service on a Unix socket.
 */
struct Replica {
  std::string nodeId;
  std::string claimName;
  std::string rootDir;
  std::string logDir;
  std::string metaDir;
  std::string snapshotDir;
  std::string nodeTarget;
  SyncEventLog syncLog;
  std::unique_ptr<VanishingFileSyncer> syncer;
  std::unique_ptr<DeterministicStateMachineAdapter> deterministicAdapter;
  std::unique_ptr<BraftNode> raftNode;
  std::unique_ptr<OpNetSubstrateStateMachineAdapter> adapter;
  std::unique_ptr<OpNetSubstrateReplicaCheckpointer> checkpointer;
  std::unique_ptr<OpNetSubstrateNodeGrpcService> nodeService;
  std::unique_ptr<::grpc::Server> server;
  std::unique_ptr<OpNetSubstrateNodeService::Stub> stub;
  bool running = false;
};

class SubstrateReplicaGroup {
 public:
  SubstrateReplicaGroup(const std::string& groupId, const int replicaCount)
      : groupId_(groupId) {
    char rootTemplate[] = "/tmp/opnet_ckpt_XXXXXX";
    const char* root = ::mkdtemp(rootTemplate);
    EXPECT_NE(root, nullptr);
    rootDir_ = root;
    for (int index = 0; index < replicaCount; ++index) {
      peers_.push_back(absl::StrCat("127.0.0.1:", findFreePort()));
    }
    initialConf_ = absl::StrJoin(peers_, ",");
    for (int index = 0; index < replicaCount; ++index) {
      replicas_.push_back(_buildReplica(index, 0));
    }
  }

  ~SubstrateReplicaGroup() {
    for (size_t index = 0; index < replicas_.size(); ++index) {
      stopReplica(index);
    }
    replicas_.clear();
    std::error_code ignored;
    std::filesystem::remove_all(rootDir_, ignored);
  }

  void start() {
    for (size_t index = 0; index < replicas_.size(); ++index) {
      startReplica(index);
    }
  }

  // Starts one replica: its braft node and its node gRPC service. A replica
  // left out of start() can join later.
  void startReplica(const size_t index) {
    Replica& replica = *replicas_.at(index);
    const absl::Status startStatus = replica.adapter->start();
    ASSERT_TRUE(startStatus.ok()) << startStatus;
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(
        replica.nodeTarget, ::grpc::InsecureServerCredentials());
    builder.RegisterService(replica.nodeService.get());
    replica.server = builder.BuildAndStart();
    ASSERT_NE(replica.server, nullptr);
    replica.stub = OpNetSubstrateNodeService::NewStub(::grpc::CreateChannel(
        replica.nodeTarget, ::grpc::InsecureChannelCredentials()));
    replica.running = true;
  }

  // Stops one replica outright: its server and its braft node.
  void stopReplica(const size_t index) {
    Replica& replica = *replicas_.at(index);
    if (!replica.running) {
      return;
    }
    replica.server->Shutdown();
    static_cast<void>(replica.adapter->stop());
    replica.running = false;
  }

  // The index of the running replica that leads, once one does.
  std::optional<size_t> waitForLeader() const {
    std::optional<size_t> leader;
    waitUntil(
        [this, &leader]() {
          for (size_t index = 0; index < replicas_.size(); ++index) {
            // braft's leader start has run: the replica serves writes and
            // knows its term.
            if (replicas_[index]->running &&
                replicas_[index]->adapter->isLeader() &&
                replicas_[index]->adapter->leadershipStateSnapshot()
                    .isLeader) {
              leader = index;
              return true;
            }
          }
          return false;
        },
        kLeaderWaitMs);
    return leader;
  }

  /**
   * The fence set on the leader, with that leader and its term.
   */
  struct LeaderFence {
    size_t leaderIndex = 0;
    int64_t leaderTerm = 0;
    OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome outcome;
  };

  // Sets the fence on the current leader. A leader that steps down under the
  // write answers it as ambiguous; the SET is then sent again to the next
  // leader, which answers it, or its replay, with its own index.
  std::optional<LeaderFence> fenceOnLeader() {
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(kLeaderWaitMs);
    while (std::chrono::steady_clock::now() < deadline) {
      const std::optional<size_t> leaderIndex = waitForLeader();
      if (!leaderIndex.has_value()) {
        return std::nullopt;
      }
      Replica& leader = *replicas_.at(*leaderIndex);
      const int64_t term = leader.adapter->leadershipStateSnapshot().term;
      const absl::StatusOr<
          OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
          fenced = leader.adapter->setMutationFence(
              std::string(kHibernationId), kGeneration);
      if (fenced.ok()) {
        return LeaderFence{
            .leaderIndex = *leaderIndex, .leaderTerm = term, .outcome = *fenced};
      }
      ABSL_LOG(INFO) << "fence on leader " << *leaderIndex
                     << " not answered, retrying: " << fenced.status();
      std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
    }
    return std::nullopt;
  }

  /**
   * The fence cleared on the leader, with that leader.
   */
  struct LeaderClear {
    size_t leaderIndex = 0;
    OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome outcome;
  };

  // Clears the fence on the current leader, sending the CLEAR again to the
  // next leader if one steps down under the write.
  std::optional<LeaderClear> clearOnLeader() {
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(kLeaderWaitMs);
    while (std::chrono::steady_clock::now() < deadline) {
      const std::optional<size_t> leaderIndex = waitForLeader();
      if (!leaderIndex.has_value()) {
        return std::nullopt;
      }
      const absl::StatusOr<
          OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome>
          cleared = replicas_.at(*leaderIndex)->adapter->clearMutationFence(
              std::string(kHibernationId), kGeneration);
      if (cleared.ok()) {
        return LeaderClear{.leaderIndex = *leaderIndex, .outcome = *cleared};
      }
      ABSL_LOG(INFO) << "clear on leader " << *leaderIndex
                     << " not answered, retrying: " << cleared.status();
      std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
    }
    return std::nullopt;
  }

  // Creates `jobId` on the current leader, sending it again to the next leader
  // if one steps down under the write (a replay answers ALREADY_EXISTS).
  bool createJobOnLeader(const std::string& jobId) {
    const auto deadline = std::chrono::steady_clock::now() +
        std::chrono::milliseconds(kLeaderWaitMs);
    while (std::chrono::steady_clock::now() < deadline) {
      const std::optional<size_t> leaderIndex = waitForLeader();
      if (!leaderIndex.has_value()) {
        return false;
      }
      const absl::Status created =
          replicas_.at(*leaderIndex)->adapter->createJobId(jobId);
      if (created.ok() || absl::IsAlreadyExists(created)) {
        return true;
      }
      ABSL_LOG(INFO) << "create job on leader " << *leaderIndex
                     << " not answered, retrying: " << created;
      std::this_thread::sleep_for(std::chrono::milliseconds(kPollMs));
    }
    return false;
  }

  Replica& replica(const size_t index) { return *replicas_.at(index); }
  size_t size() const { return replicas_.size(); }

  // Stops one replica and replaces it with a new process on the same disk and
  // peer address, as a pod restart does; startReplica() starts it.
  void rebuildReplica(const size_t index) {
    stopReplica(index);
    replicas_.at(index) = _buildReplica(index, ++rebuildCount_);
  }

 private:
  // One replica wired as braft_substrate_main wires it. `generation` names
  // the node socket, so a rebuilt replica does not bind the old one's path.
  std::unique_ptr<Replica> _buildReplica(const int index, const int generation) {
    auto replica = std::make_unique<Replica>();
    replica->nodeId =
        absl::StrCat("30000000-0000-4000-8000-00000000000", index + 1);
    replica->claimName =
        absl::StrCat("opnet-substrate-replica", index, "-data");
    replica->rootDir = absl::StrCat(rootDir_, "/r", index);
    replica->logDir = replica->rootDir + "/log";
    replica->metaDir = replica->rootDir + "/raft_meta";
    replica->snapshotDir = replica->rootDir + "/snapshot";
    for (const std::string& directory :
         {replica->logDir, replica->metaDir, replica->snapshotDir}) {
      std::filesystem::create_directories(directory);
    }
    replica->nodeTarget = generation == 0
        ? absl::StrCat("unix://", replica->rootDir, "/node.sock")
        : absl::StrCat("unix://", replica->rootDir, "/node-", generation, ".sock");
    replica->syncer = std::make_unique<VanishingFileSyncer>(&replica->syncLog);

    auto stateMachine =
        std::make_unique<state_machine::DeterministicMultiQueueStateMachine>();
    auto commandCodec = std::make_unique<OpNetSubstrateCommandCodecAdapter>();
    auto snapshotCodec = std::make_unique<OpNetSubstrateSnapshotCodecAdapter>();
    replica->deterministicAdapter =
        std::make_unique<DeterministicStateMachineAdapter>(
            stateMachine.get(),
            commandCodec.get(),
            snapshotCodec.get(),
            lumesof::braft_utils::DeterministicStateMachineAdapterOptions{},
            replica->syncer.get());
    replica->raftNode = std::make_unique<BraftNode>(
        BraftNodeConfig{
            .groupId = groupId_,
            .peerId = peers_[index],
            .initialConf = initialConf_,
            .logUri = "local://" + replica->logDir,
            .raftMetaUri = "local://" + replica->metaDir,
            .snapshotUri = "local://" + replica->snapshotDir,
            .electionTimeoutMs = kElectionTimeoutMs,
            // No interval snapshot during a test; a test that wants an
            // ordinary snapshot triggers one.
            .snapshotIntervalS = 3600,
            .disableCli = true,
        },
        replica->deterministicAdapter.get(),
        replica->syncer.get());
    replica->adapter = std::make_unique<OpNetSubstrateStateMachineAdapter>(
        replica->raftNode.get(),
        std::move(stateMachine),
        std::move(commandCodec),
        std::move(snapshotCodec));
    replica->checkpointer = std::make_unique<OpNetSubstrateReplicaCheckpointer>(
        replica->raftNode.get(), replica->nodeId, replica->claimName);
    replica->nodeService =
        std::make_unique<OpNetSubstrateNodeGrpcService>(replica->adapter.get());
    replica->nodeService->setReplicaCheckpointer(replica->checkpointer.get());
    return replica;
  }

  std::string groupId_;
  std::string rootDir_;
  std::vector<std::string> peers_;
  std::string initialConf_;
  int rebuildCount_ = 0;
  std::vector<std::unique_ptr<Replica>> replicas_;
};

// Makes the next checkpoint on `replica` wait, at its fsync of the snapshot
// root (just before its log tail), until the log directory has settled.
// After a snapshot, braft's log storage renames files on its disk thread
// (`log_meta.tmp` into `log_meta` in truncate_prefix, a dropped segment to
// `<segment>.tmp` in Segment::unlink), so a test that needs a log-tail sync
// free of braft's own renames, or one that runs right after a snapshot was
// published, waits for them first.
void settleLogDirectoryBeforeLogTail(Replica* replica) {
  replica->syncer->setOnceBeforeSync(
      [replica](const absl::string_view event) {
        if (event != "syncDirectory:" + replica->snapshotDir) {
          return false;
        }
        EXPECT_TRUE(waitForSettledDirectory(replica->logDir));
        return true;
      });
}

int64_t appliedIndex(const Replica& replica) {
  return replica.raftNode->appliedIndexInfo().lastAppliedIndex;
}

// Triggers snapshots until braft saves one, within 30 s. braft advances its own
// applied index only after the adapter's on_apply returns, so a trigger right
// after an apply can find nothing new since braft's last snapshot and save
// nothing (kSkippedUpToDate). Returns the first result that is not that skip,
// or the last skip at the guard.
lumesof::braft_utils::SnapshotTriggerResult triggerSnapshotUntilBraftSaves(
    Replica& replica) {
  lumesof::braft_utils::SnapshotTriggerResult result;
  static_cast<void>(waitUntil(
      [&replica, &result]() {
        result = replica.raftNode->triggerSnapshot();
        return result.outcome != SnapshotOutcome::kSkippedUpToDate;
      },
      30000));
  return result;
}

::grpc::Status checkpointReplica(
    const Replica& replica,
    const std::optional<uint64_t> fenceIndex,
    const std::chrono::milliseconds deadline,
    OpNetSubstrateCheckpointReplicaResponse* response) {
  OpNetSubstrateCheckpointReplicaRequest request;
  if (fenceIndex.has_value()) {
    request.set_fence_index(*fenceIndex);
  }
  ::grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + deadline);
  return replica.stub->CheckpointReplica(&context, request, response);
}

OpNetSubstrateGetReplicaStatusResponse getReplicaStatus(
    const Replica& replica) {
  OpNetSubstrateGetReplicaStatusResponse response;
  ::grpc::ClientContext context;
  context.set_deadline(std::chrono::system_clock::now() + kCheckpointDeadline);
  const ::grpc::Status status = replica.stub->GetReplicaStatus(
      &context, OpNetSubstrateGetReplicaStatusRequest{}, &response);
  EXPECT_TRUE(status.ok()) << status.error_message();
  return response;
}

// braft's published directory for a snapshot index.
std::string snapshotDirectoryFor(const Replica& replica, const uint64_t index) {
  return absl::StrFormat("%s/snapshot_%020d", replica.snapshotDir, index);
}

int64_t eventPosition(
    const std::vector<std::string>& events,
    const std::string& event) {
  const auto found = std::find(events.begin(), events.end(), event);
  return found == events.end() ? -1 : found - events.begin();
}

// How many syncs of a vanishing file under `logDir` `events` holds: one per
// log-tail listing that found one, since it sorts first.
int64_t vanishingFileSyncs(
    const std::vector<std::string>& events,
    const std::string& logDir) {
  return std::count_if(
      events.begin(), events.end(), [&logDir](const std::string& event) {
        return absl::StartsWith(
            event, absl::StrCat("syncFile:", logDir, "/", kVanishingFilePrefix));
      });
}

int64_t eventCount(
    const std::vector<std::string>& events,
    const std::string& event) {
  return std::count(events.begin(), events.end(), event);
}

OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome setFenceOutcome(
    Replica& leader) {
  const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
      fenced = leader.adapter->setMutationFence(
          std::string(kHibernationId), kGeneration);
  EXPECT_TRUE(fenced.ok()) << fenced.status();
  return fenced.value_or(
      OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome{});
}

uint64_t setFence(Replica& leader) {
  return static_cast<uint64_t>(setFenceOutcome(leader).fenceIndex);
}

// The fsyncs a checkpoint makes before it answers, in order: the snapshot's
// files and directory and the snapshot root (syncSnapshotStorage), then the
// log tail, whose last fsync is the raft metadata directory.
void expectCheckpointFsyncsInOrder(
    const Replica& replica,
    const uint64_t snapshotIndex) {
  const std::vector<std::string> events = replica.syncLog.events();
  const std::string snapshotDirectory =
      snapshotDirectoryFor(replica, snapshotIndex);
  const int64_t snapshotDirectorySync =
      eventPosition(events, "syncDirectory:" + snapshotDirectory);
  const int64_t snapshotRootSync =
      eventPosition(events, "syncDirectory:" + replica.snapshotDir);
  const int64_t logDirectorySync =
      eventPosition(events, "syncDirectory:" + replica.logDir);
  ASSERT_GE(snapshotDirectorySync, 0) << absl::StrJoin(events, "\n");
  ASSERT_GE(snapshotRootSync, 0) << absl::StrJoin(events, "\n");
  ASSERT_GE(logDirectorySync, 0) << absl::StrJoin(events, "\n");
  EXPECT_LT(snapshotDirectorySync, snapshotRootSync);
  EXPECT_LT(snapshotRootSync, logDirectorySync);
  EXPECT_GE(
      eventPosition(
          events,
          absl::StrCat(
              "syncFile:",
              snapshotDirectory,
              "/",
              kSnapshotFileName)),
      0)
      << absl::StrJoin(events, "\n");
  ASSERT_FALSE(events.empty());
  EXPECT_EQ(events.back(), "syncDirectory:" + replica.metaDir);
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_checkpointAfterTheFenceIsAtOrAboveItAndFsyncedBeforeTheAnswer) {
  SubstrateReplicaGroup group("opnet_ckpt_fenced", 3);
  group.start();
  // Real state for the snapshot to hold.
  ASSERT_TRUE(group.createJobOnLeader(std::string(kJobId)));
  const std::optional<SubstrateReplicaGroup::LeaderFence> fenced =
      group.fenceOnLeader();
  ASSERT_TRUE(fenced.has_value());
  const uint64_t fenceIndex = static_cast<uint64_t>(fenced->outcome.fenceIndex);
  ASSERT_GT(fenceIndex, 0U);

  for (size_t index = 0; index < group.size(); ++index) {
    Replica& replica = group.replica(index);
    replica.syncLog.clear();
    OpNetSubstrateCheckpointReplicaResponse response;
    const ::grpc::Status status =
        checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &response);
    // Read before anything else runs: what was fsynced by the answer.
    const std::vector<std::string> eventsAtAnswer = replica.syncLog.events();
    ASSERT_TRUE(status.ok()) << status.error_message();
    EXPECT_GE(response.snapshot_index(), fenceIndex);
    EXPECT_TRUE(response.fsync_complete());
    expectCheckpointFsyncsInOrder(replica, response.snapshot_index());
    EXPECT_EQ(replica.syncLog.events(), eventsAtAnswer)
        << "an fsync ran after the answer";

    const OpNetSubstrateGetReplicaStatusResponse replicaStatus =
        getReplicaStatus(replica);
    EXPECT_EQ(replicaStatus.node_id(), replica.nodeId);
    EXPECT_GE(replicaStatus.applied_index(), fenceIndex);
    EXPECT_EQ(replicaStatus.snapshot_index(), response.snapshot_index());
    EXPECT_TRUE(replicaStatus.fsync_complete());
    EXPECT_EQ(replicaStatus.claim_name(), replica.claimName);

    // Nothing applied since: braft skips the save, and the snapshot already
    // on disk at >= F stands for the repeated checkpoint.
    OpNetSubstrateCheckpointReplicaResponse repeated;
    const ::grpc::Status repeatedStatus =
        checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &repeated);
    ASSERT_TRUE(repeatedStatus.ok()) << repeatedStatus.error_message();
    EXPECT_EQ(repeated.snapshot_index(), response.snapshot_index());
    EXPECT_TRUE(repeated.fsync_complete());
  }
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_checkpointWaitsUntilTheReplicaHasAppliedTheFenceIndex) {
  SubstrateReplicaGroup group("opnet_ckpt_wait", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  const uint64_t fenceIndex = setFence(replica);
  ASSERT_GT(fenceIndex, 0U);
  ASSERT_TRUE(waitUntil(
      [&replica, fenceIndex]() {
        return appliedIndex(replica) >= static_cast<int64_t>(fenceIndex);
      },
      kLeaderWaitMs));

  // An index this replica has not applied yet: the next entry's.
  const uint64_t unappliedIndex =
      static_cast<uint64_t>(appliedIndex(replica)) + 1;
  std::future<std::pair<::grpc::Status, OpNetSubstrateCheckpointReplicaResponse>>
      pending = std::async(std::launch::async, [&replica, unappliedIndex]() {
        OpNetSubstrateCheckpointReplicaResponse response;
        const ::grpc::Status status = checkpointReplica(
            replica, unappliedIndex, kCheckpointDeadline, &response);
        return std::make_pair(status, response);
      });
  EXPECT_EQ(pending.wait_for(kShortDeadline), std::future_status::timeout)
      << "the checkpoint answered before its fence index applied";

  // A replayed SET appends the next entry; once it applies the checkpoint
  // snapshots at or above it.
  const uint64_t replayIndex = setFence(replica);
  EXPECT_GE(replayIndex, unappliedIndex);
  const auto [status, response] = pending.get();
  ASSERT_TRUE(status.ok()) << status.error_message();
  EXPECT_GE(response.snapshot_index(), unappliedIndex);
  EXPECT_TRUE(response.fsync_complete());
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_fenceIndexNotAppliedByTheDeadlineIsDeadlineExceeded) {
  SubstrateReplicaGroup group("opnet_ckpt_deadline", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  const uint64_t fenceIndex = setFence(replica);
  ASSERT_GT(fenceIndex, 0U);

  replica.syncLog.clear();
  OpNetSubstrateCheckpointReplicaResponse response;
  const ::grpc::Status status =
      checkpointReplica(replica, fenceIndex + 1000, kShortDeadline, &response);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::DEADLINE_EXCEEDED)
      << status.error_message();
  // The checkpoint stopped at its first step: nothing was snapshotted or
  // fsynced.
  EXPECT_EQ(
      eventPosition(replica.syncLog.events(), "syncDirectory:" + replica.logDir),
      -1);
  EXPECT_FALSE(getReplicaStatus(replica).fsync_complete());
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_eachReplicaCheckpointsAtTheFenceAfterTheLeaderIsLost) {
  SubstrateReplicaGroup group("opnet_ckpt_leader_loss", 3);
  group.start();
  const std::optional<SubstrateReplicaGroup::LeaderFence> leaderFence =
      group.fenceOnLeader();
  ASSERT_TRUE(leaderFence.has_value());
  const std::optional<size_t> leaderIndex = leaderFence->leaderIndex;
  const OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome& fenced =
      leaderFence->outcome;
  const uint64_t fenceIndex = static_cast<uint64_t>(fenced.fenceIndex);
  ASSERT_GT(fenceIndex, 0U);
  // fence_term is the term of the fence's own entry: the leader's term.
  EXPECT_GT(fenced.fenceTerm, 0);
  EXPECT_EQ(fenced.fenceTerm, leaderFence->leaderTerm);

  // The leader is lost between the fence and the checkpoint.
  group.stopReplica(*leaderIndex);
  const std::optional<size_t> newLeaderIndex = group.waitForLeader();
  ASSERT_TRUE(newLeaderIndex.has_value());
  ASSERT_NE(*newLeaderIndex, *leaderIndex);
  // A replay on the new leader answers its own entry's, later, term.
  const std::optional<SubstrateReplicaGroup::LeaderFence> replayFence =
      group.fenceOnLeader();
  ASSERT_TRUE(replayFence.has_value());
  const OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome& replayed =
      replayFence->outcome;
  EXPECT_TRUE(replayed.replayed);
  EXPECT_GT(replayed.fenceIndex, fenced.fenceIndex);
  EXPECT_EQ(replayed.fenceTerm, replayFence->leaderTerm);
  EXPECT_GT(replayed.fenceTerm, fenced.fenceTerm);

  for (size_t index = 0; index < group.size(); ++index) {
    if (index == *leaderIndex) {
      continue;
    }
    Replica& replica = group.replica(index);
    OpNetSubstrateCheckpointReplicaResponse response;
    const ::grpc::Status status =
        checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &response);
    ASSERT_TRUE(status.ok()) << status.error_message();
    EXPECT_GE(response.snapshot_index(), fenceIndex);
    EXPECT_TRUE(response.fsync_complete());
    const OpNetSubstrateGetReplicaStatusResponse replicaStatus =
        getReplicaStatus(replica);
    EXPECT_EQ(replicaStatus.node_id(), replica.nodeId);
    EXPECT_GE(replicaStatus.applied_index(), fenceIndex);
    EXPECT_EQ(replicaStatus.snapshot_index(), response.snapshot_index());
    EXPECT_TRUE(replicaStatus.fsync_complete());
  }

  // The resume: clear_index is the log index the CLEAR applied at, after the
  // replayed fence; a repeated CLEAR answers its own, later, index.
  const std::optional<SubstrateReplicaGroup::LeaderClear> cleared =
      group.clearOnLeader();
  ASSERT_TRUE(cleared.has_value());
  EXPECT_FALSE(cleared->outcome.replayed);
  EXPECT_GT(cleared->outcome.clearIndex, replayed.fenceIndex);
  EXPECT_LE(
      cleared->outcome.clearIndex,
      appliedIndex(group.replica(cleared->leaderIndex)));
  EXPECT_FALSE(
      group.replica(cleared->leaderIndex).adapter->appliedFence().has_value());
  const std::optional<SubstrateReplicaGroup::LeaderClear> repeated =
      group.clearOnLeader();
  ASSERT_TRUE(repeated.has_value());
  EXPECT_TRUE(repeated->outcome.replayed);
  EXPECT_GT(repeated->outcome.clearIndex, cleared->outcome.clearIndex);
  EXPECT_LE(
      repeated->outcome.clearIndex,
      appliedIndex(group.replica(repeated->leaderIndex)));
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_midpointCheckpointIsUnfencedAndAnOrdinarySnapshotIsNotAReceipt) {
  SubstrateReplicaGroup group("opnet_ckpt_midpoint", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  ASSERT_TRUE(replica.adapter->createJobId(std::string(kJobId)).ok());

  // An ordinary snapshot, as braft's interval timer takes: on disk, fsynced
  // by the adapter, but no checkpoint and no log-tail sync.
  replica.syncLog.clear();
  ASSERT_EQ(
      triggerSnapshotUntilBraftSaves(replica).outcome,
      SnapshotOutcome::kSucceeded);
  const OpNetSubstrateGetReplicaStatusResponse afterOrdinary =
      getReplicaStatus(replica);
  EXPECT_GT(afterOrdinary.snapshot_index(), 0U);
  EXPECT_FALSE(afterOrdinary.fsync_complete());
  EXPECT_EQ(
      eventPosition(replica.syncLog.events(), "syncDirectory:" + replica.logDir),
      -1);

  // The midpoint checkpoint: no fence index and no fence set.
  ASSERT_FALSE(replica.adapter->appliedFence().has_value());
  ASSERT_TRUE(replica.adapter->createJobId(
      "10000000-0000-4000-8000-000000000002").ok());
  const int64_t appliedBefore = appliedIndex(replica);
  replica.syncLog.clear();
  OpNetSubstrateCheckpointReplicaResponse response;
  const ::grpc::Status status =
      checkpointReplica(replica, std::nullopt, kCheckpointDeadline, &response);
  ASSERT_TRUE(status.ok()) << status.error_message();
  EXPECT_GE(response.snapshot_index(), static_cast<uint64_t>(appliedBefore));
  EXPECT_TRUE(response.fsync_complete());
  expectCheckpointFsyncsInOrder(replica, response.snapshot_index());
  const OpNetSubstrateGetReplicaStatusResponse afterCheckpoint =
      getReplicaStatus(replica);
  EXPECT_EQ(afterCheckpoint.snapshot_index(), response.snapshot_index());
  EXPECT_TRUE(afterCheckpoint.fsync_complete());

  // A later ordinary snapshot supersedes the checkpoint's: not a receipt.
  ASSERT_TRUE(replica.adapter->createJobId(
      "10000000-0000-4000-8000-000000000003").ok());
  ASSERT_EQ(
      triggerSnapshotUntilBraftSaves(replica).outcome,
      SnapshotOutcome::kSucceeded);
  const OpNetSubstrateGetReplicaStatusResponse afterLater =
      getReplicaStatus(replica);
  EXPECT_GT(afterLater.snapshot_index(), response.snapshot_index());
  EXPECT_FALSE(afterLater.fsync_complete());
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_logTailSyncIsRetriedUpToThreeTimesThenSnapshotBusy) {
  SubstrateReplicaGroup group("opnet_ckpt_vanish", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  const uint64_t fenceIndex = setFence(replica);
  ASSERT_GT(fenceIndex, 0U);
  const std::string vanishing =
      absl::StrCat(replica.logDir, "/", kVanishingFilePrefix, "0");
  // After a snapshot, braft's log storage renames files on its disk thread
  // (`log_meta.tmp` into `log_meta`, a dropped segment to `<segment>.tmp`), so
  // a file of its own can vanish under the log-tail sync too. To make the
  // test's file the only one, each checkpoint below waits, at its fsync of
  // the snapshot root (just before the log tail), for the log directory to
  // settle.
  const auto settleBeforeLogTail = [&replica]() {
    settleLogDirectoryBeforeLogTail(&replica);
  };

  // Gone on two listings: the third lists the directory afresh and succeeds.
  writeFile(vanishing);
  replica.syncer->setVanishTimes(2);
  settleBeforeLogTail();
  replica.syncLog.clear();
  OpNetSubstrateCheckpointReplicaResponse response;
  const ::grpc::Status status =
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &response);
  ASSERT_TRUE(status.ok()) << status.error_message();
  EXPECT_TRUE(response.fsync_complete());
  EXPECT_EQ(replica.syncer->vanishedCount(), 2);
  const std::vector<std::string> events = replica.syncLog.events();
  EXPECT_EQ(vanishingFileSyncs(events, replica.logDir), 2);
  EXPECT_EQ(eventCount(events, "syncDirectory:" + replica.logDir), 1);
  EXPECT_EQ(events.back(), "syncDirectory:" + replica.metaDir);
  EXPECT_TRUE(getReplicaStatus(replica).fsync_complete());

  // Gone on every listing: three listings, then a retryable SNAPSHOT_BUSY.
  writeFile(vanishing);
  replica.syncer->setVanishTimes(VanishingFileSyncer::kVanishAlways);
  settleBeforeLogTail();
  replica.syncLog.clear();
  OpNetSubstrateCheckpointReplicaResponse failed;
  const ::grpc::Status failedStatus =
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &failed);
  EXPECT_EQ(failedStatus.error_code(), ::grpc::StatusCode::UNAVAILABLE)
      << failedStatus.error_message();
  EXPECT_TRUE(
      absl::StartsWith(failedStatus.error_message(), kSnapshotBusyPrefix))
      << failedStatus.error_message();
  EXPECT_TRUE(absl::StrContains(
      failedStatus.error_message(), "log files kept changing"))
      << failedStatus.error_message();
  EXPECT_TRUE(absl::StrContains(failedStatus.error_message(), "errno=2"))
      << failedStatus.error_message();
  EXPECT_EQ(replica.syncer->vanishedCount(), 5);
  EXPECT_EQ(vanishingFileSyncs(replica.syncLog.events(), replica.logDir), 3);
  EXPECT_EQ(
      eventPosition(replica.syncLog.events(), "syncDirectory:" + replica.logDir),
      -1);
}

TEST(OpNetSubstrateReplicaCheckpointTest,
     test_logTailSyncFailureOtherThanAVanishedFileIsNotRetried) {
  SubstrateReplicaGroup group("opnet_ckpt_eio", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  const uint64_t fenceIndex = setFence(replica);
  ASSERT_GT(fenceIndex, 0U);

  replica.syncer->setFailUnder(replica.logDir + "/");
  replica.syncLog.clear();
  OpNetSubstrateCheckpointReplicaResponse response;
  const ::grpc::Status status =
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &response);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INTERNAL)
      << status.error_message();
  const std::vector<std::string> events = replica.syncLog.events();
  // One attempt: the first log file failed and nothing after it was synced.
  int64_t logFileSyncs = 0;
  for (const std::string& event : events) {
    if (absl::StartsWith(event, "syncFile:" + replica.logDir + "/")) {
      ++logFileSyncs;
    }
  }
  EXPECT_EQ(logFileSyncs, 1) << absl::StrJoin(events, "\n");
  EXPECT_FALSE(getReplicaStatus(replica).fsync_complete());
}

/**
 * Leadership observer that, once armed, blocks the first leader start it sees
 * until released. braft calls leader start on the replica's state-machine
 * thread, so while it blocks nothing else on that thread runs: an ordinary
 * snapshot braft has begun waits there for its save, the way it does behind a
 * backlog of entries to apply.
 *
 * Thread safety: thread-safe.
 */
class BlockingLeaderStartObserver final
    : public lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver {
 public:
  explicit BlockingLeaderStartObserver(std::shared_future<void> released)
      : released_(std::move(released)) {}

  void onLeaderStart(
      const lumesof::braft_utils::LeadershipStateSnapshot&) override {
    if (!armed_.exchange(false)) {
      return;
    }
    entered_.store(true);
    released_.wait();
  }

  void onLeaderStop(
      const lumesof::braft_utils::LeadershipStateSnapshot&,
      const absl::Status&) override {}

  void arm() { armed_.store(true); }
  bool entered() const { return entered_.load(); }

 private:
  std::shared_future<void> released_;
  std::atomic<bool> armed_{false};
  std::atomic<bool> entered_{false};
};

// A checkpoint that meets an ordinary snapshot braft has begun and not
// finished answers a retryable SNAPSHOT_BUSY, and succeeds once that snapshot
// is done.
TEST(OpNetSubstrateReplicaCheckpointTest,
     test_checkpointDuringAnOrdinarySnapshotIsRetryableSnapshotBusy) {
  std::promise<void> release;
  const std::shared_future<void> released = release.get_future().share();
  // Before the group, so they outlive the nodes they are registered with.
  std::vector<std::unique_ptr<BlockingLeaderStartObserver>> observers;
  SubstrateReplicaGroup group("opnet_ckpt_busy", 3);
  group.start();
  const std::optional<SubstrateReplicaGroup::LeaderFence> leaderFence =
      group.fenceOnLeader();
  ASSERT_TRUE(leaderFence.has_value());
  const std::optional<size_t> leaderIndex = leaderFence->leaderIndex;
  const uint64_t fenceIndex =
      static_cast<uint64_t>(leaderFence->outcome.fenceIndex);
  ASSERT_GT(fenceIndex, 0U);
  for (size_t index = 0; index < group.size(); ++index) {
    observers.push_back(std::make_unique<BlockingLeaderStartObserver>(released));
    if (index == *leaderIndex) {
      continue;
    }
    Replica& replica = group.replica(index);
    ASSERT_TRUE(waitUntil(
        [&replica, fenceIndex]() {
          return appliedIndex(replica) >= static_cast<int64_t>(fenceIndex);
        },
        kLeaderWaitMs));
    observers.back()->arm();
    replica.adapter->addLeadershipObserver(observers.back().get());
  }
  // Whichever replica leads next blocks in its leader start.
  const absl::Cleanup releaseOnExit([&release, &released]() {
    if (released.wait_for(std::chrono::seconds(0)) !=
        std::future_status::ready) {
      release.set_value();
    }
  });
  group.stopReplica(*leaderIndex);
  std::optional<size_t> blockedIndex;
  ASSERT_TRUE(waitUntil(
      [&observers, &blockedIndex]() {
        for (size_t index = 0; index < observers.size(); ++index) {
          if (observers[index]->entered()) {
            blockedIndex = index;
            return true;
          }
        }
        return false;
      },
      kLeaderWaitMs));
  Replica& replica = group.replica(*blockedIndex);

  // braft begins an ordinary snapshot; its save waits behind the blocked
  // leader start.
  std::future<lumesof::braft_utils::SnapshotTriggerResult> ordinary =
      std::async(std::launch::async, [&replica]() {
        return replica.raftNode->triggerSnapshot();
      });
  EXPECT_EQ(ordinary.wait_for(kShortDeadline), std::future_status::timeout);

  OpNetSubstrateCheckpointReplicaResponse busy;
  const ::grpc::Status busyStatus =
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &busy);
  EXPECT_EQ(busyStatus.error_code(), ::grpc::StatusCode::UNAVAILABLE)
      << busyStatus.error_message();
  EXPECT_TRUE(absl::StartsWith(busyStatus.error_message(), kSnapshotBusyPrefix))
      << busyStatus.error_message();

  release.set_value();
  EXPECT_EQ(ordinary.get().outcome, SnapshotOutcome::kSucceeded);
  EXPECT_FALSE(getReplicaStatus(replica).fsync_complete());
  OpNetSubstrateCheckpointReplicaResponse retried;
  const ::grpc::Status retriedStatus =
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &retried);
  ASSERT_TRUE(retriedStatus.ok()) << retriedStatus.error_message();
  EXPECT_GE(retried.snapshot_index(), fenceIndex);
  EXPECT_TRUE(retried.fsync_complete());
}

// A snapshot published while the checkpoint fsyncs its own makes the synced
// directory uncertain: SNAPSHOT_BUSY, and a retry succeeds. Published before
// the fsync of the snapshot's files, braft deletes the directory under the
// sync; published before the fsync of the snapshot root, the sync succeeds on
// a directory that is no longer the newest.
TEST(OpNetSubstrateReplicaCheckpointTest,
     test_snapshotPublishedMidCheckpointIsRetryableSnapshotBusy) {
  SubstrateReplicaGroup group("opnet_ckpt_newer", 1);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  Replica& replica = group.replica(*leaderIndex);
  const uint64_t fenceIndex = setFence(replica);
  ASSERT_GT(fenceIndex, 0U);
  OpNetSubstrateCheckpointReplicaResponse previous;
  ASSERT_TRUE(
      checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &previous)
          .ok());

  for (const bool beforeRoot : {false, true}) {
    SCOPED_TRACE(beforeRoot ? "published before the root fsync"
                            : "published before the file fsyncs");
    // The next checkpoint reuses `previous` (nothing applied since). While it
    // fsyncs it, apply one more entry and publish a newer snapshot.
    const std::string trigger =
        beforeRoot
            ? "syncDirectory:" + replica.snapshotDir
            : "syncFile:" +
                snapshotDirectoryFor(replica, previous.snapshot_index()) + "/";
    bool published = false;
    replica.syncer->setOnceBeforeSync(
        [&replica, &published, trigger, beforeRoot](
            const absl::string_view event) {
          // The root's event is exact; a file's is the directory prefix.
          if (beforeRoot ? event != trigger
                         : !absl::StartsWith(event, trigger)) {
            return false;
          }
          static_cast<void>(setFence(replica));
          published = triggerSnapshotUntilBraftSaves(replica).outcome ==
              SnapshotOutcome::kSucceeded;
          return true;
        });
    OpNetSubstrateCheckpointReplicaResponse busy;
    const ::grpc::Status busyStatus =
        checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &busy);
    ASSERT_TRUE(published);
    EXPECT_EQ(busyStatus.error_code(), ::grpc::StatusCode::UNAVAILABLE)
        << busyStatus.error_message();
    EXPECT_TRUE(
        absl::StartsWith(busyStatus.error_message(), kSnapshotBusyPrefix))
        << busyStatus.error_message();

    // The newer snapshot set braft renaming its log segment.
    settleLogDirectoryBeforeLogTail(&replica);
    OpNetSubstrateCheckpointReplicaResponse retried;
    const ::grpc::Status retriedStatus =
        checkpointReplica(replica, fenceIndex, kCheckpointDeadline, &retried);
    ASSERT_TRUE(retriedStatus.ok()) << retriedStatus.error_message();
    EXPECT_GT(retried.snapshot_index(), previous.snapshot_index());
    const OpNetSubstrateGetReplicaStatusResponse status =
        getReplicaStatus(replica);
    EXPECT_EQ(status.snapshot_index(), retried.snapshot_index());
    EXPECT_TRUE(status.fsync_complete());
    previous = retried;
  }
}

// A replica restarted after the others have snapshotted twice and moved on
// loads its own older snapshot, then installs the leader's (braft has
// truncated the log before it) and replays the rest: it reaches the leader's
// state, pending deliveries, Promise roots and KV entries included, and the
// leader's replicated time C, and C never goes backwards on it across the
// install (substrate design §7.1). With a snapshot every five minutes this is
// how a restarted or late replica routinely catches up.
TEST(OpNetSubstrateReplicaCheckpointTest,
     test_restartedReplicaInstallsTheLeaderSnapshotAndReachesTheSameStateAndTime) {
  constexpr absl::string_view kNodeId = "30000000-0000-4000-8000-0000000000e1";
  constexpr absl::string_view kQueueId = "80000000-0000-4000-8000-0000000000e1";
  constexpr absl::string_view kNamespaceId =
      "60000000-0000-4000-8000-0000000000e1";
  // Long enough that no delivery expires while the test runs.
  constexpr int64_t kAckWindowMillis = 600000;
  SubstrateReplicaGroup group("opnet_ckpt_rejoin", 3);
  group.start();
  const std::optional<size_t> leaderIndex = group.waitForLeader();
  ASSERT_TRUE(leaderIndex.has_value());
  OpNetSubstrateStateMachineAdapter& leader = *group.replica(*leaderIndex).adapter;
  const size_t lateIndex = (*leaderIndex + 1) % group.size();
  const size_t otherIndex = (*leaderIndex + 2) % group.size();
  const auto waitForApplied = [&group, leaderIndex](const size_t index) {
    const int64_t target = appliedIndex(group.replica(*leaderIndex));
    return waitUntil(
        [&group, index, target]() {
          return appliedIndex(group.replica(index)) >= target;
        },
        kLeaderWaitMs);
  };

  const std::string jobId(kJobId);
  const std::string nodeId(kNodeId);
  ASSERT_TRUE(leader.createJobId(jobId).ok());
  ASSERT_TRUE(leader.createNodeId(nodeId, jobId).ok());
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(jobId);
  queueKey.set_queue_id(std::string(kQueueId));
  ASSERT_TRUE(leader.createQueue(queueKey, kAckWindowMillis).ok());
  const absl::StatusOr<std::string> producer =
      leader.addProducer(nodeId, jobId, std::string(kQueueId), "out");
  ASSERT_TRUE(producer.ok()) << producer.status();
  const absl::StatusOr<std::string> consumer =
      leader.addConsumer(nodeId, jobId, std::string(kQueueId), "in", 2);
  ASSERT_TRUE(consumer.ok()) << consumer.status();
  const absl::StatusOr<std::string> taskQueueId = leader.createPromiseNamespace(
      jobId, std::string(kNamespaceId), {nodeId}, kAckWindowMillis);
  ASSERT_TRUE(taskQueueId.ok()) << taskQueueId.status();
  const absl::StatusOr<std::string> taskConsumer =
      leader.addConsumer(nodeId, jobId, *taskQueueId, "task", 1);
  ASSERT_TRUE(taskConsumer.ok()) << taskConsumer.status();
  const absl::StatusOr<std::string> kvHandle =
      leader.attachKv(nodeId, jobId, "threads");
  ASSERT_TRUE(kvHandle.ok()) << kvHandle.status();

  int messageCount = 0;
  const auto enqueueOne = [&]() {
    state_machine::QueueMessage message;
    message.set_message_id(
        absl::StrFormat("70000000-0000-4000-8000-%012d", ++messageCount));
    message.set_payload(absl::StrCat("payload-", messageCount));
    const absl::Status enqueued = leader.enqueue(*producer, message);
    ASSERT_TRUE(enqueued.ok()) << enqueued;
  };
  const auto createPromise = [&](const std::string& activationId) {
    OpNetSubstrateCreatePromiseRequest request;
    request.set_connection_id(*taskConsumer);
    request.set_activation_id(activationId);
    request.set_task_spec(absl::StrCat("task-", activationId));
    const auto created = leader.createPromise(request);
    ASSERT_TRUE(created.ok()) << created.status();
  };
  const auto kvCreate = [&](const std::string& key, const std::string& value) {
    OpNetSubstrateKvCreateIfAbsentRequest request;
    request.set_kv_handle(*kvHandle);
    request.set_key(key);
    request.set_value(value);
    const auto written = leader.kvCreateIfAbsent(request);
    ASSERT_TRUE(written.ok()) << written.status();
    ASSERT_TRUE(written->status.ok()) << written->status;
  };
  const auto tick = [&]() {
    const absl::Status ticked = leader.publishTimeFenceTick();
    ASSERT_TRUE(ticked.ok()) << ticked;
  };

  // A handed-out delivery and a ready one, a Promise root whose task is
  // handed out, a KV key, and replicated time; the late replica applies them
  // and snapshots them itself, then goes down.
  enqueueOne();
  enqueueOne();
  ASSERT_TRUE(leader.dequeue(*consumer).ok());
  createPromise("activation-1");
  ASSERT_TRUE(leader.dequeue(*taskConsumer).ok());
  kvCreate("t1/default", "c1");
  tick();
  ASSERT_TRUE(waitForApplied(lateIndex));
  EXPECT_EQ(
      triggerSnapshotUntilBraftSaves(group.replica(lateIndex)).outcome,
      SnapshotOutcome::kSucceeded);
  const int64_t lateTimeBeforeStop = group.replica(lateIndex)
                                         .adapter->stateMachineForTest()
                                         ->appliedFencedTime()
                                         .unixMicros;
  ASSERT_GT(lateTimeBeforeStop, 0);
  group.rebuildReplica(lateIndex);

  // While it is down: two snapshots on each running replica with entries
  // between them, so braft truncates the leader's log past the late
  // replica's last entry.
  for (int round = 0; round < 2; ++round) {
    tick();
    enqueueOne();
    for (const size_t index : {*leaderIndex, otherIndex}) {
      ASSERT_TRUE(waitForApplied(index));
      EXPECT_EQ(
          triggerSnapshotUntilBraftSaves(group.replica(index)).outcome,
          SnapshotOutcome::kSucceeded);
    }
  }
  ASSERT_TRUE(waitForSettledDirectory(group.replica(*leaderIndex).logDir));

  // Entries after the last snapshot: the late replica replays these.
  ASSERT_TRUE(leader.dequeue(*consumer).ok());
  createPromise("activation-2");
  kvCreate("t2/default", "d1");
  tick();
  tick();
  const int64_t leaderApplied = appliedIndex(group.replica(*leaderIndex));
  state_machine::DeterministicMultiQueueStateMachine* leaderMachine =
      leader.stateMachineForTest();
  const int64_t leaderTime = leaderMachine->appliedFencedTime().unixMicros;
  ASSERT_GT(leaderTime, lateTimeBeforeStop);

  // Watch C on the restarted replica from before it starts, every
  // millisecond, as its time sampler does.
  Replica& late = group.replica(lateIndex);
  state_machine::DeterministicMultiQueueStateMachine* lateMachine =
      late.adapter->stateMachineForTest();
  std::atomic<bool> stopWatching{false};
  std::vector<int64_t> observedTimes;
  std::thread watcher([lateMachine, &stopWatching, &observedTimes]() {
    while (!stopWatching.load(std::memory_order_acquire)) {
      const int64_t time = lateMachine->appliedFencedTime().unixMicros;
      if (observedTimes.empty() || observedTimes.back() != time) {
        observedTimes.push_back(time);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
  });
  const absl::Cleanup stopWatcher([&stopWatching, &watcher]() {
    stopWatching.store(true, std::memory_order_release);
    if (watcher.joinable()) {
      watcher.join();
    }
  });
  group.startReplica(lateIndex);
  ASSERT_TRUE(waitUntil(
      [&late, leaderApplied]() { return appliedIndex(late) >= leaderApplied; },
      kLeaderWaitMs));
  stopWatching.store(true, std::memory_order_release);
  watcher.join();

  // It loaded its own snapshot, then installed the leader's rather than
  // replaying the log the leader no longer has.
  EXPECT_GE(lateMachine->appliedFencedTime().restoreCount, 2U);
  // The same replicated time, reached without going backwards: from 0 to its
  // own snapshot's C, to the leader's snapshot's, to the leader's. Once
  // restored, C is never below what the replica held when it stopped. The
  // sampler need not catch the brief window in which C is exactly its own
  // snapshot's, so that value is not required among the observations.
  EXPECT_EQ(lateMachine->appliedFencedTime().unixMicros, leaderTime);
  const std::string observed = absl::StrJoin(observedTimes, ",");
  for (const int64_t time : observedTimes) {
    if (time != 0) {
      EXPECT_GE(time, lateTimeBeforeStop)
          << "C fell below the restored value: " << observed;
    }
  }
  for (size_t index = 1; index < observedTimes.size(); ++index) {
    EXPECT_GE(observedTimes[index], observedTimes[index - 1])
        << "C went backwards at observation " << index << ": " << observed;
  }
  // The same state, byte for byte: queues with their pending deliveries,
  // auto-nack times and attempt counts, Promise roots, KV entries and
  // versions, bindings, and C.
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> leaderState =
      leaderMachine->buildSnapshot();
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> lateState =
      lateMachine->buildSnapshot();
  ASSERT_TRUE(leaderState.ok()) << leaderState.status();
  ASSERT_TRUE(lateState.ok()) << lateState.status();
  EXPECT_EQ(
      (*lateState)->SerializeAsString(), (*leaderState)->SerializeAsString());
  const auto& lateSnapshot =
      static_cast<const state_machine::MultiQueueSnapshotState&>(**lateState);
  bool sawPending = false;
  for (const state_machine::MultiQueueQueueEntry& entry :
       lateSnapshot.queues_sorted_by_job_id_and_queue_id()) {
    if (entry.queue_key().queue_id() == kQueueId) {
      EXPECT_EQ(
          entry.queue_snapshot_state().pending_sorted_by_message_id_size(), 2);
      sawPending = true;
    }
  }
  EXPECT_TRUE(sawPending);
}

TEST(OpNetSubstrateReplicaCheckpointTest, test_zeroFenceIndexIsInvalid) {
  SubstrateReplicaGroup group("opnet_ckpt_zero", 1);
  group.start();
  ASSERT_TRUE(group.waitForLeader().has_value());
  OpNetSubstrateCheckpointReplicaResponse response;
  const ::grpc::Status status =
      checkpointReplica(group.replica(0), 0, kCheckpointDeadline, &response);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT)
      << status.error_message();
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate

int main(int argc, char** argv) {
  butil::AtExitManager atExitManager;
  absl::SetStderrThreshold(absl::LogSeverityAtLeast::kInfo);
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
