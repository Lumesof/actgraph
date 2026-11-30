#include "lumecode/base/cc/braft_utils/braft_node.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <filesystem>
#include <fstream>
#include <functional>
#include <future>
#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/status.h"
#include <braft/raft.h>
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include <brpc/closure_guard.h>
#include <gflags/gflags.h>
#include <glog/logging.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/campaign_hold_bounds.h"
#include "lumecode/base/cc/braft_utils/tests/recording_file_syncer.h"
#include "lumecode/base/cc/braft_utils/toy_deterministic_state_machines.h"

namespace braft {
DECLARE_int32(raft_max_election_delay_ms);
}  // namespace braft

namespace lumesof::braft_utils {
namespace {

class CountingStateMachine final : public braft::StateMachine {
 public:
  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard closureGuard(iter.done());
      appliedCount_.fetch_add(1, std::memory_order_relaxed);
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override {
    return 0;
  }

  void on_leader_start(int64_t term) override {
    leaderTerm_.store(term, std::memory_order_relaxed);
  }

  void on_leader_stop(const butil::Status&) override {
    leaderTerm_.store(-1, std::memory_order_relaxed);
  }

  int64_t appliedCount() const {
    return appliedCount_.load(std::memory_order_relaxed);
  }

 private:
  std::atomic<int64_t> appliedCount_ = 0;
  std::atomic<int64_t> leaderTerm_ = -1;
};

int findFreePort() {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_GE(fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;

  const int bindResult = bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  EXPECT_EQ(bindResult, 0);

  sockaddr_in bound{};
  socklen_t boundLen = sizeof(bound);
  const int nameResult =
      getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &boundLen);
  EXPECT_EQ(nameResult, 0);

  const int port = ntohs(bound.sin_port);
  close(fd);
  return port;
}

std::string createTempDir() {
  char pathTemplate[] = "/tmp/braft_node_test_XXXXXX";
  char* dir = mkdtemp(pathTemplate);
  EXPECT_NE(dir, nullptr);
  return std::string(dir);
}

bool waitUntil(const std::function<bool()>& predicate, const int timeoutMs) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return predicate();
}

TEST(BraftNodeTest, test_startAndReplicateSingleNode) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  CountingStateMachine stateMachine;
  BraftNodeConfig config{
      .groupId = "braft_node_test_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  BraftNode node(config, &stateMachine);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  EXPECT_TRUE(node.readFence().ok());
  EXPECT_TRUE(node.replicate("command_1").ok());

  ASSERT_TRUE(waitUntil(
      [&stateMachine]() { return stateMachine.appliedCount() >= 1; },
      5000));

  EXPECT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// A state machine whose apply waits while `hold()` is set, so a test can see
// the commit index run ahead of the applied index.
class HoldingStateMachine final : public braft::StateMachine {
 public:
  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard closureGuard(iter.done());
      std::unique_lock<std::mutex> lock(mutex_);
      released_.wait(lock, [this]() { return !held_; });
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override { return 0; }

  // braft delivers it in log order, after every entry before the new
  // term's first has applied.
  void on_leader_start(int64_t) override {
    leaderStartCount_.fetch_add(1, std::memory_order_acq_rel);
  }

  int64_t leaderStartCount() const {
    return leaderStartCount_.load(std::memory_order_acquire);
  }

  void hold() {
    std::lock_guard<std::mutex> lock(mutex_);
    held_ = true;
  }

  void release() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      held_ = false;
    }
    released_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable released_;
  bool held_ = false;
  std::atomic<int64_t> leaderStartCount_ = 0;
};

// applyProgress reports braft's applied and commit indexes: caught up when
// idle, behind while an entry is committed but its apply is held, caught up
// again once it applies, and refused before start.
TEST(BraftNodeTest, test_applyProgressReportsTheCommitIndexAheadOfApply) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  HoldingStateMachine stateMachine;
  BraftNodeConfig config{
      .groupId = "braft_node_apply_progress",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  for (const char* subdirectory : {"/log", "/raft_meta", "/snapshot"}) {
    std::filesystem::create_directories(tempDir + subdirectory);
  }
  BraftNode node(config, &stateMachine);
  EXPECT_EQ(
      node.applyProgress().status().code(),
      absl::StatusCode::kFailedPrecondition);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  ASSERT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&node]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        return progress.ok() && progress->caughtUp() &&
            progress->committedIndex >= 2;
      },
      5000));
  const absl::StatusOr<ApplyProgress> idle = node.applyProgress();
  ASSERT_TRUE(idle.ok()) << idle.status();
  EXPECT_EQ(idle->appliedIndex, idle->committedIndex);

  stateMachine.hold();
  std::thread writer([&node]() { EXPECT_TRUE(node.replicate("command_2").ok()); });
  ASSERT_TRUE(waitUntil(
      [&node, &idle]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        return progress.ok() && progress->committedIndex > idle->committedIndex;
      },
      5000));
  const absl::StatusOr<ApplyProgress> behind = node.applyProgress();
  ASSERT_TRUE(behind.ok()) << behind.status();
  EXPECT_FALSE(behind->caughtUp());
  EXPECT_LT(behind->appliedIndex, behind->committedIndex);

  stateMachine.release();
  writer.join();
  EXPECT_TRUE(waitUntil(
      [&node, &behind]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        return progress.ok() && progress->caughtUp() &&
            progress->appliedIndex >= behind->committedIndex;
      },
      5000));

  EXPECT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// readFence waits until this replica has applied through the commit index it
// saw when the fence began. While an entry is committed but its apply is
// held, the fence does not pass: it times out (2 x the election timeout,
// at least 1 s). braft's read_committed_user_log answers ENOMOREUSERLOG for
// exactly that state, which the fence used to take as OK.
TEST(BraftNodeTest, test_readFenceWaitsUntilApplyReachesTheReadPoint) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  HoldingStateMachine stateMachine;
  BraftNodeConfig config{
      .groupId = "braft_node_read_fence",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  for (const char* subdirectory : {"/log", "/raft_meta", "/snapshot"}) {
    std::filesystem::create_directories(tempDir + subdirectory);
  }
  BraftNode node(config, &stateMachine);
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 30000));
  ASSERT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&node]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        return progress.ok() && progress->caughtUp() &&
            progress->committedIndex >= 2;
      },
      30000));
  EXPECT_TRUE(node.readFence().ok());

  stateMachine.hold();
  std::thread writer([&node]() { EXPECT_TRUE(node.replicate("command_2").ok()); });
  ASSERT_TRUE(waitUntil(
      [&node]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        return progress.ok() && !progress->caughtUp();
      },
      30000));
  const absl::Status heldFence = node.readFence();
  EXPECT_EQ(heldFence.code(), absl::StatusCode::kDeadlineExceeded) << heldFence;

  stateMachine.release();
  writer.join();
  EXPECT_TRUE(node.readFence().ok());

  EXPECT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_startAndReplicateSingleNodeWithHostnamePeerId) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  CountingStateMachine stateMachine;
  BraftNodeConfig config{
      .groupId = "braft_node_test_hostname_group",
      .peerId = "localhost:" + std::to_string(port),
      .initialConf = "localhost:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  BraftNode node(config, &stateMachine);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  EXPECT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&stateMachine]() { return stateMachine.appliedCount() >= 1; },
      5000));

  EXPECT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_startAndReplicateWithDistinctListenAddress) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  CountingStateMachine stateMachine;
  BraftNodeConfig config{
      .groupId = "braft_node_test_distinct_listener_group",
      .peerId = "127.0.0.2:" + std::to_string(port),
      .listenAddress = "0.0.0.0:" + std::to_string(port),
      .initialConf = "127.0.0.2:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  BraftNode node(config, &stateMachine);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  EXPECT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&stateMachine]() { return stateMachine.appliedCount() >= 1; },
      5000));

  EXPECT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_restartReplaysCommittedLogsAndAcceptsNewWrites) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  BraftNodeConfig config{
      .groupId = "braft_node_restart_test_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  {
    CountingStateMachine firstMachine;
    BraftNode firstNode(config, &firstMachine);

    ASSERT_TRUE(firstNode.start().ok());
    ASSERT_TRUE(waitUntil([&firstNode]() { return firstNode.isLeader(); }, 5000));

    EXPECT_TRUE(firstNode.replicate("command_1").ok());
    EXPECT_TRUE(firstNode.replicate("command_2").ok());
    ASSERT_TRUE(waitUntil(
        [&firstMachine]() { return firstMachine.appliedCount() >= 2; },
        5000));
    EXPECT_TRUE(firstNode.stop().ok());
  }

  {
    CountingStateMachine replayMachine;
    BraftNode replayNode(config, &replayMachine);

    ASSERT_TRUE(replayNode.start().ok());
    ASSERT_TRUE(waitUntil([&replayNode]() { return replayNode.isLeader(); }, 5000));
    ASSERT_TRUE(waitUntil(
        [&replayMachine]() { return replayMachine.appliedCount() >= 2; },
        5000));

    EXPECT_TRUE(replayNode.replicate("command_3").ok());
    ASSERT_TRUE(waitUntil(
        [&replayMachine]() { return replayMachine.appliedCount() >= 3; },
        5000));
    EXPECT_TRUE(replayNode.stop().ok());
  }

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

void writeFile(const std::string& path, const std::string& bytes) {
  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(file.is_open()) << path;
  file << bytes;
  ASSERT_TRUE(file.good()) << path;
}

BraftNodeConfig logTailConfig(
    const std::string& groupId,
    const int port,
    const std::string& tempDir) {
  return BraftNodeConfig{
      .groupId = groupId,
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
}

// Regular files directly in `directory`, as "syncFile:<path>" events.
std::set<std::string> fileSyncEventsFor(const std::string& directory) {
  std::set<std::string> events;
  for (const auto& entry : std::filesystem::directory_iterator(directory)) {
    if (entry.is_regular_file()) {
      events.insert("syncFile:" + entry.path().string());
    }
  }
  return events;
}

TEST(BraftNodeTest, test_syncLogTailSyncsEveryFileThenTheDirectories) {
  const std::string tempDir = createTempDir();
  const std::string logDir = tempDir + "/log";
  const std::string metaDir = tempDir + "/raft_meta";
  std::filesystem::create_directories(logDir + "/nested");
  std::filesystem::create_directories(metaDir);
  writeFile(logDir + "/log_meta", "meta");
  writeFile(logDir + "/log_inprocess_00000000000000000001", "entries");
  writeFile(logDir + "/nested/not_synced", "nested");
  writeFile(metaDir + "/raft_meta", "term");

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  CountingStateMachine stateMachine;
  BraftNode node(
      logTailConfig("braft_node_log_tail_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);

  const std::vector<std::string> expected = {
      "syncFile:" + logDir + "/log_inprocess_00000000000000000001",
      "syncFile:" + logDir + "/log_meta",
      "syncFile:" + metaDir + "/raft_meta",
      "syncDirectory:" + logDir,
      "syncDirectory:" + metaDir,
  };
  ASSERT_TRUE(node.syncLogTail().ok());
  EXPECT_EQ(log.events(), expected);

  // A second call is harmless: it syncs the same files again.
  log.clear();
  ASSERT_TRUE(node.syncLogTail().ok());
  EXPECT_EQ(log.events(), expected);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_syncLogTailReturnsTheFirstSyncFailure) {
  const std::string tempDir = createTempDir();
  const std::string logDir = tempDir + "/log";
  const std::string metaDir = tempDir + "/raft_meta";
  std::filesystem::create_directories(logDir);
  std::filesystem::create_directories(metaDir);
  writeFile(logDir + "/log_meta", "meta");
  writeFile(metaDir + "/raft_meta", "term");

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  syncer.setFailSyncDirectory(true);
  CountingStateMachine stateMachine;
  BraftNode node(
      logTailConfig("braft_node_log_tail_failure_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);

  const absl::Status status = node.syncLogTail();
  EXPECT_EQ(status.code(), absl::StatusCode::kInternal) << status;
  EXPECT_NE(status.message().find(logDir), absl::string_view::npos) << status;
  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{
          "syncFile:" + logDir + "/log_meta",
          "syncFile:" + metaDir + "/raft_meta",
          "syncDirectory:" + logDir,
      }));

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_syncLogTailRejectsNonLocalUris) {
  const std::string tempDir = createTempDir();
  CountingStateMachine stateMachine;
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);

  BraftNodeConfig remoteLog =
      logTailConfig("braft_node_remote_log_group", findFreePort(), tempDir);
  remoteLog.logUri = "hdfs://" + tempDir + "/log";
  BraftNode remoteLogNode(remoteLog, &stateMachine, &syncer);
  const absl::Status logStatus = remoteLogNode.syncLogTail();
  EXPECT_EQ(logStatus.code(), absl::StatusCode::kUnimplemented) << logStatus;

  BraftNodeConfig remoteMeta =
      logTailConfig("braft_node_remote_meta_group", findFreePort(), tempDir);
  remoteMeta.raftMetaUri = tempDir + "/raft_meta";
  BraftNode remoteMetaNode(remoteMeta, &stateMachine, &syncer);
  const absl::Status metaStatus = remoteMetaNode.syncLogTail();
  EXPECT_EQ(metaStatus.code(), absl::StatusCode::kUnimplemented) << metaStatus;

  EXPECT_TRUE(log.events().empty());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_syncSnapshotStorageSyncsOnlyTheHighestIndex) {
  const std::string tempDir = createTempDir();
  const std::string snapshotRoot = tempDir + "/snapshot";
  const std::string newest = snapshotRoot + "/snapshot_00000000000000000010";
  // The highest index is created first and four lower ones after it, so a
  // choice by directory listing order is unlikely to land on it by chance.
  std::filesystem::create_directories(newest);
  writeFile(newest + "/data.bin", "newest");
  for (const char* olderIndex : {"00000000000000000005",
                                 "00000000000000000009",
                                 "00000000000000000002",
                                 "00000000000000000007"}) {
    const std::string older = snapshotRoot + "/snapshot_" + olderIndex;
    std::filesystem::create_directories(older);
    writeFile(older + "/data.bin", "older");
  }
  // A plain file with a larger index is not a snapshot directory.
  writeFile(snapshotRoot + "/snapshot_00000000000000000099", "not a dir");

  CountingStateMachine stateMachine;
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  BraftNode node(
      logTailConfig("braft_node_newest_snapshot_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);

  ASSERT_TRUE(node.syncSnapshotStorage().ok());
  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{
          "syncFile:" + newest + "/data.bin",
          "syncDirectory:" + newest,
          "syncDirectory:" + snapshotRoot,
      }));

  // A failed file sync stops before any directory is synced.
  log.clear();
  syncer.setFailSyncFile(true);
  const absl::Status fileStatus = node.syncSnapshotStorage();
  EXPECT_EQ(fileStatus.code(), absl::StatusCode::kInternal) << fileStatus;
  EXPECT_NE(
      fileStatus.message().find(newest + "/data.bin"), absl::string_view::npos)
      << fileStatus;
  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{"syncFile:" + newest + "/data.bin"}));

  // A failed directory sync stops before the root is synced.
  log.clear();
  syncer.setFailSyncFile(false);
  syncer.setFailSyncDirectory(true);
  const absl::Status directoryStatus = node.syncSnapshotStorage();
  EXPECT_EQ(directoryStatus.code(), absl::StatusCode::kInternal)
      << directoryStatus;
  EXPECT_NE(directoryStatus.message().find(newest), absl::string_view::npos)
      << directoryStatus;
  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{
          "syncFile:" + newest + "/data.bin",
          "syncDirectory:" + newest,
      }));

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_syncSnapshotStorageRejectsNonLocalUriAndNoSnapshot) {
  const std::string tempDir = createTempDir();
  const std::string snapshotRoot = tempDir + "/snapshot";
  std::filesystem::create_directories(snapshotRoot + "/temp");
  std::filesystem::create_directories(snapshotRoot + "/snapshot_notanindex");
  writeFile(snapshotRoot + "/snapshot_00000000000000000007", "not a dir");
  CountingStateMachine stateMachine;
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);

  BraftNodeConfig remote = logTailConfig(
      "braft_node_remote_snapshot_group", findFreePort(), tempDir);
  remote.snapshotUri = "hdfs://" + snapshotRoot;
  BraftNode remoteNode(remote, &stateMachine, &syncer);
  const absl::Status remoteStatus = remoteNode.syncSnapshotStorage();
  EXPECT_EQ(remoteStatus.code(), absl::StatusCode::kUnimplemented)
      << remoteStatus;

  // braft's temp directory, a non-numeric name and a file are not snapshots.
  BraftNode emptyNode(
      logTailConfig("braft_node_no_snapshot_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);
  const absl::Status emptyStatus = emptyNode.syncSnapshotStorage();
  EXPECT_EQ(emptyStatus.code(), absl::StatusCode::kFailedPrecondition)
      << emptyStatus;

  EXPECT_TRUE(log.events().empty());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_latestSnapshotIndexIsTheHighestPublishedIndex) {
  const std::string tempDir = createTempDir();
  const std::string snapshotRoot = tempDir + "/snapshot";
  std::filesystem::create_directories(snapshotRoot);
  CountingStateMachine stateMachine;
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  BraftNode node(
      logTailConfig("braft_node_snapshot_index_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);

  // Nothing published: braft's temp directory, a non-numeric name and a
  // plain file are not snapshots.
  std::filesystem::create_directories(snapshotRoot + "/temp");
  std::filesystem::create_directories(snapshotRoot + "/snapshot_notanindex");
  writeFile(snapshotRoot + "/snapshot_00000000000000000099", "not a dir");
  absl::StatusOr<int64_t> index = node.latestSnapshotIndex();
  ASSERT_TRUE(index.ok()) << index.status();
  EXPECT_EQ(*index, 0);

  // The highest-numbered directory, created before the lower ones.
  std::filesystem::create_directories(
      snapshotRoot + "/snapshot_00000000000000000012");
  std::filesystem::create_directories(
      snapshotRoot + "/snapshot_00000000000000000003");
  index = node.latestSnapshotIndex();
  ASSERT_TRUE(index.ok()) << index.status();
  EXPECT_EQ(*index, 12);
  EXPECT_TRUE(log.events().empty());

  BraftNodeConfig remote = logTailConfig(
      "braft_node_remote_snapshot_index_group", findFreePort(), tempDir);
  remote.snapshotUri = "hdfs://" + snapshotRoot;
  BraftNode remoteNode(remote, &stateMachine, &syncer);
  EXPECT_EQ(
      remoteNode.latestSnapshotIndex().status().code(),
      absl::StatusCode::kUnimplemented);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_latestSnapshotIndexReadsARealSnapshot) {
  const std::string tempDir = createTempDir();
  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  CountingStateMachine stateMachine;
  BraftNode node(
      logTailConfig(
          "braft_node_real_snapshot_index_group", findFreePort(), tempDir),
      &stateMachine,
      &syncer);
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  ASSERT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&stateMachine]() { return stateMachine.appliedCount() >= 1; }, 5000));

  absl::StatusOr<int64_t> before = node.latestSnapshotIndex();
  ASSERT_TRUE(before.ok()) << before.status();
  EXPECT_EQ(*before, 0);

  const SnapshotTriggerResult snapshot = node.triggerSnapshot();
  ASSERT_EQ(snapshot.outcome, SnapshotOutcome::kSucceeded) << snapshot.status;
  const absl::StatusOr<int64_t> after = node.latestSnapshotIndex();
  ASSERT_TRUE(after.ok()) << after.status();
  EXPECT_GE(*after, snapshot.appliedIndexAtTrigger);
  EXPECT_LE(*after, snapshot.appliedIndexAfterCompletion);
  EXPECT_GT(*after, 0);

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_syncLogTailOnARealNodeWhileRunningAndAfterStop) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  const std::string logDir = tempDir + "/log";
  const std::string metaDir = tempDir + "/raft_meta";
  std::filesystem::create_directories(logDir);
  std::filesystem::create_directories(metaDir);
  std::filesystem::create_directories(tempDir + "/snapshot");

  const BraftNodeConfig config =
      logTailConfig("braft_node_real_log_tail_group", port, tempDir);
  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  CountingStateMachine stateMachine;
  BraftNode node(config, &stateMachine, &syncer);
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  ASSERT_TRUE(node.replicate("command_1").ok());
  ASSERT_TRUE(waitUntil(
      [&stateMachine]() { return stateMachine.appliedCount() >= 1; }, 5000));

  // While running: every file braft has written in both directories is
  // synced, then both directories.
  ASSERT_TRUE(node.syncLogTail().ok());
  std::set<std::string> expectedFiles = fileSyncEventsFor(logDir);
  const std::set<std::string> metaFiles = fileSyncEventsFor(metaDir);
  expectedFiles.insert(metaFiles.begin(), metaFiles.end());
  ASSERT_FALSE(metaFiles.empty());
  ASSERT_FALSE(fileSyncEventsFor(logDir).empty());
  std::vector<std::string> events = log.events();
  ASSERT_EQ(events.size(), expectedFiles.size() + 2);
  EXPECT_EQ(
      std::set<std::string>(events.begin(), events.end() - 2), expectedFiles);
  EXPECT_EQ(events[events.size() - 2], "syncDirectory:" + logDir);
  EXPECT_EQ(events[events.size() - 1], "syncDirectory:" + metaDir);

  // After stop: the same call still works.
  ASSERT_TRUE(node.stop().ok());
  log.clear();
  ASSERT_TRUE(node.syncLogTail().ok());
  events = log.events();
  ASSERT_GE(events.size(), 3U);
  EXPECT_EQ(events.back(), "syncDirectory:" + metaDir);

  // The default syncer really fsyncs braft's files.
  CountingStateMachine idleMachine;
  BraftNode posixNode(config, &idleMachine);
  EXPECT_TRUE(posixNode.syncLogTail().ok());
  EXPECT_TRUE(posixNode.syncLogTail().ok());

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// The entry-count snapshot trigger (BRAFT_UTILS_DESIGN.md §6.2). Every wait
// is a 30 s guard on an observable: the watcher's poll and trigger counters,
// braft's applied index and the published snapshot index.
constexpr int kTriggerWaitMs = 30000;

BraftNodeConfig entryTriggerConfig(
    const std::string& groupId,
    const std::string& tempDir,
    const int64_t entryInterval,
    const int minSpacingS) {
  for (const char* subdirectory : {"/log", "/raft_meta", "/snapshot"}) {
    std::filesystem::create_directories(tempDir + subdirectory);
  }
  BraftNodeConfig config =
      logTailConfig(groupId, findFreePort(), tempDir);
  // braft's own timer never fires during the test.
  config.snapshotIntervalS = 3600;
  config.snapshotEntryInterval = entryInterval;
  config.snapshotMinSpacingS = minSpacingS;
  // The watcher's poll period, not a test deadline.
  config.snapshotTriggerPollMs = 100;
  return config;
}

int64_t appliedIndexOf(const BraftNode& node) {
  const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
  EXPECT_TRUE(progress.ok()) << progress.status();
  return progress.ok() ? progress->appliedIndex : -1;
}

int64_t snapshotIndexOf(const BraftNode& node) {
  const absl::StatusOr<int64_t> index = node.latestSnapshotIndex();
  EXPECT_TRUE(index.ok()) << index.status();
  return index.ok() ? *index : -1;
}

// Waits until braft has applied everything committed, and returns that index.
// braft records an entry applied only after the batch holding it returns
// from on_apply, a little after replicate() returns.
int64_t settledAppliedIndex(const BraftNode& node) {
  int64_t applied = -1;
  EXPECT_TRUE(waitUntil(
      [&node, &applied]() {
        const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
        if (!progress.ok() || progress->appliedIndex != progress->committedIndex) {
          return false;
        }
        applied = progress->appliedIndex;
        return true;
      },
      kTriggerWaitMs));
  return applied;
}

// Starts `node`, waits for it to lead and for the configuration entry braft
// appends on election to apply, and returns the applied index then: the
// entries before the test's own.
int64_t startLeader(BraftNode* node) {
  EXPECT_TRUE(node->start().ok());
  EXPECT_TRUE(waitUntil([node]() { return node->isLeader(); }, kTriggerWaitMs));
  EXPECT_TRUE(waitUntil(
      [node]() { return appliedIndexOf(*node) >= 1; }, kTriggerWaitMs));
  return settledAppliedIndex(*node);
}

// Replicates commands one at a time until braft's applied index is exactly
// `targetIndex`.
// `commandBytes` empty sends "command_<index>".
void replicateThroughIndex(
    BraftNode* node,
    const int64_t targetIndex,
    const std::string& commandBytes = "") {
  for (int64_t applied = settledAppliedIndex(*node); applied < targetIndex;
       applied = settledAppliedIndex(*node)) {
    ASSERT_GE(applied, 0);
    ASSERT_TRUE(node->replicate(
                        commandBytes.empty()
                            ? "command_" + std::to_string(applied + 1)
                            : commandBytes)
                    .ok());
  }
  ASSERT_EQ(settledAppliedIndex(*node), targetIndex);
}

// Waits until the watcher has completed `polls` more polls, so at least one
// whole poll has read the current applied and snapshot indexes.
void awaitWatcherPolls(const BraftNode& node, const int64_t polls) {
  const int64_t target = node.snapshotTriggerPollCount() + polls;
  ASSERT_TRUE(waitUntil(
      [&node, target]() { return node.snapshotTriggerPollCount() >= target; },
      kTriggerWaitMs));
}

// None before N entries; one at N; none for N more within the spacing.
// `node` is not started; `commandBytes` as for replicateThroughIndex.
void expectTriggerAtTheIntervalAndNotWithinTheSpacing(
    BraftNode* node,
    const int64_t interval,
    const std::string& commandBytes) {
  const int64_t baseIndex = startLeader(node);
  ASSERT_GE(baseIndex, 0);
  ASSERT_LT(baseIndex, interval - 1);

  replicateThroughIndex(node, interval - 1, commandBytes);
  awaitWatcherPolls(*node, 2);
  EXPECT_EQ(snapshotIndexOf(*node), 0);
  EXPECT_EQ(node->snapshotTriggerCount(), 0);

  replicateThroughIndex(node, interval, commandBytes);
  ASSERT_TRUE(waitUntil(
      [node, interval]() { return snapshotIndexOf(*node) >= interval; },
      kTriggerWaitMs))
      << "snapshot_index=" << snapshotIndexOf(*node)
      << " triggers=" << node->snapshotTriggerCount();
  EXPECT_EQ(node->snapshotTriggerCount(), 1);
  const int64_t firstSnapshot = snapshotIndexOf(*node);

  replicateThroughIndex(node, firstSnapshot + interval, commandBytes);
  awaitWatcherPolls(*node, 2);
  EXPECT_EQ(snapshotIndexOf(*node), firstSnapshot);
  EXPECT_EQ(node->snapshotTriggerCount(), 1);

  ASSERT_TRUE(node->stop().ok());
}

TEST(BraftNodeTest, test_entryCountSnapshotTriggersAtTheInterval) {
  constexpr int64_t kInterval = 50;
  const std::string tempDir = createTempDir();
  CountingStateMachine stateMachine;
  BraftNode node(
      entryTriggerConfig(
          "braft_node_entry_trigger_group", tempDir, kInterval, 3600),
      &stateMachine);
  expectTriggerAtTheIntervalAndNotWithinTheSpacing(&node, kInterval, "");
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// The same over a DeterministicStateMachineAdapter, the substrate's state
// machine: appliedIndexInfo() reads the adapter's applied index, and the
// snapshot is a real state build and envelope write.
TEST(BraftNodeTest, test_entryCountSnapshotTriggersAtTheIntervalOverTheAdapter) {
  constexpr int64_t kInterval = 50;
  const std::string tempDir = createTempDir();
  XorDeterministicStateMachine stateMachine(false);
  XorDeterministicCodec codec;
  DeterministicStateMachineAdapterOptions options;
  options.crashOnDeterminismBreach = false;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, options);
  BraftNode node(
      entryTriggerConfig(
          "braft_node_entry_trigger_adapter_group", tempDir, kInterval, 3600),
      &adapter);
  expectTriggerAtTheIntervalAndNotWithinTheSpacing(
      &node, kInterval, XorDeterministicCodec::encodeAction(true));
  EXPECT_EQ(adapter.lastAppliedIndex(), 2 * kInterval);
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// With no spacing the trigger rearms at once: crossing N twice takes two
// snapshots.
TEST(BraftNodeTest, test_entryCountSnapshotRearmsWithoutSpacing) {
  constexpr int64_t kInterval = 50;
  const std::string tempDir = createTempDir();
  CountingStateMachine stateMachine;
  BraftNode node(
      entryTriggerConfig(
          "braft_node_entry_trigger_rearm_group", tempDir, kInterval, 0),
      &stateMachine);
  ASSERT_GE(startLeader(&node), 0);

  replicateThroughIndex(&node, kInterval);
  ASSERT_TRUE(waitUntil(
      [&node]() { return snapshotIndexOf(node) >= kInterval; },
      kTriggerWaitMs));
  const int64_t firstSnapshot = snapshotIndexOf(node);

  replicateThroughIndex(&node, firstSnapshot + kInterval);
  ASSERT_TRUE(waitUntil(
      [&node]() { return snapshotIndexOf(node) >= 2 * kInterval; },
      kTriggerWaitMs))
      << "snapshot_index=" << snapshotIndexOf(node)
      << " triggers=" << node.snapshotTriggerCount();
  EXPECT_GE(snapshotIndexOf(node), firstSnapshot + kInterval);
  EXPECT_EQ(node.snapshotTriggerCount(), 2);

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// An interval of 0 runs no watcher: no polls, no snapshot however many
// entries apply, and stop() returns.
TEST(BraftNodeTest, test_entryCountTriggerDisabledByDefault) {
  const std::string tempDir = createTempDir();
  CountingStateMachine stateMachine;
  BraftNodeConfig config =
      entryTriggerConfig("braft_node_entry_trigger_off_group", tempDir, 0, 0);
  EXPECT_EQ(BraftNodeConfig{}.snapshotEntryInterval, 0);
  BraftNode node(config, &stateMachine);
  ASSERT_GE(startLeader(&node), 0);

  replicateThroughIndex(&node, 20);
  EXPECT_TRUE(node.readFence().ok());
  EXPECT_EQ(node.snapshotTriggerPollCount(), 0);
  EXPECT_EQ(node.snapshotTriggerCount(), 0);
  EXPECT_EQ(snapshotIndexOf(node), 0);

  ASSERT_TRUE(node.stop().ok());
  EXPECT_EQ(node.snapshotTriggerPollCount(), 0);
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(BraftNodeTest, test_invalidSnapshotTriggerConfigRefusesStart) {
  const std::string tempDir = createTempDir();
  CountingStateMachine stateMachine;
  const BraftNodeConfig valid =
      entryTriggerConfig("braft_node_entry_trigger_invalid", tempDir, 50, 60);

  BraftNodeConfig negativeInterval = valid;
  negativeInterval.snapshotEntryInterval = -1;
  BraftNodeConfig negativeSpacing = valid;
  negativeSpacing.snapshotMinSpacingS = -1;
  BraftNodeConfig negativePoll = valid;
  negativePoll.snapshotTriggerPollMs = -1;
  BraftNodeConfig zeroPoll = valid;
  zeroPoll.snapshotTriggerPollMs = 0;
  for (const BraftNodeConfig& config :
       {negativeInterval, negativeSpacing, negativePoll, zeroPoll}) {
    BraftNode node(config, &stateMachine);
    const absl::Status status = node.start();
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
    EXPECT_EQ(node.snapshotTriggerPollCount(), 0);
  }

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// The watcher's decision, with no braft and no waiting.
TEST(BraftNodeTest, test_shouldTriggerSnapshotDecision) {
  BraftNodeConfig config;
  config.snapshotEntryInterval = 50;
  config.snapshotMinSpacingS = 60;
  config.maxReadinessApplyLagEntries = 1000;
  const auto lastTrigger =
      std::chrono::steady_clock::time_point{} + std::chrono::hours(1);
  const auto decide = [&config](
                          const int64_t applied,
                          const int64_t committed,
                          const int64_t lastSnapshot,
                          const std::optional<std::chrono::steady_clock::time_point>
                              lastTriggerAt,
                          const std::chrono::steady_clock::time_point now) {
    return BraftNode::shouldTriggerSnapshot(
        BraftNode::SnapshotTriggerInputs{
            .appliedIndex = applied,
            .committedIndex = committed,
            .lastSnapshotIndex = lastSnapshot,
            .lastTriggerAt = lastTriggerAt,
            .now = now,
        },
        config);
  };
  const auto now = lastTrigger + std::chrono::hours(1);

  // No trigger yet: the interval alone decides.
  EXPECT_FALSE(decide(49, 49, 0, std::nullopt, now));
  EXPECT_TRUE(decide(50, 50, 0, std::nullopt, now));
  EXPECT_FALSE(decide(149, 149, 100, std::nullopt, now));
  EXPECT_TRUE(decide(150, 150, 100, std::nullopt, now));

  // At N, the spacing since the last trigger decides.
  EXPECT_FALSE(decide(
      150, 150, 100, lastTrigger, lastTrigger + std::chrono::seconds(59)));
  EXPECT_FALSE(decide(
      150, 150, 100, lastTrigger, lastTrigger + std::chrono::milliseconds(59999)));
  EXPECT_TRUE(decide(
      150, 150, 100, lastTrigger, lastTrigger + std::chrono::seconds(60)));
  EXPECT_FALSE(decide(
      149, 149, 100, lastTrigger, lastTrigger + std::chrono::seconds(60)));

  // Replaying: more than the readiness lag behind the commit index waits.
  EXPECT_FALSE(decide(150, 1151, 100, std::nullopt, now));
  EXPECT_TRUE(decide(150, 1150, 100, std::nullopt, now));

  // Interval 0 never triggers.
  config.snapshotEntryInterval = 0;
  EXPECT_FALSE(decide(150, 150, 0, std::nullopt, now));
}

// A state machine whose snapshot save blocks until the test releases it, so
// one triggerSnapshot() stays in flight.
class GatedSnapshotStateMachine final : public braft::StateMachine {
 public:
  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard closureGuard(iter.done());
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    saveCount_.fetch_add(1, std::memory_order_acq_rel);
    std::unique_lock<std::mutex> lock(mutex_);
    released_.wait(lock, [this]() { return open_; });
    lock.unlock();
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override { return 0; }

  void open() {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      open_ = true;
    }
    released_.notify_all();
  }

  int64_t saveCount() const {
    return saveCount_.load(std::memory_order_acquire);
  }

 private:
  std::mutex mutex_;
  std::condition_variable released_;
  bool open_ = false;
  std::atomic<int64_t> saveCount_ = 0;
};

// Opens the gate when the test exits, so a failed assertion cannot leave
// braft's apply thread blocked in the save.
class GateOpener final {
 public:
  explicit GateOpener(GatedSnapshotStateMachine* stateMachine)
      : stateMachine_(stateMachine) {}
  ~GateOpener() { stateMachine_->open(); }

  GateOpener(const GateOpener&) = delete;
  GateOpener& operator=(const GateOpener&) = delete;

 private:
  GatedSnapshotStateMachine* stateMachine_;
};

// A triggerSnapshot() made while another is in flight returns at once:
// kFailed, Unavailable, not accepted, and braft gets no second request.
TEST(BraftNodeTest, test_concurrentTriggerSnapshotFailsFast) {
  const std::string tempDir = createTempDir();
  GatedSnapshotStateMachine stateMachine;
  BraftNode node(
      entryTriggerConfig("braft_node_trigger_fail_fast_group", tempDir, 0, 0),
      &stateMachine);
  ASSERT_GE(startLeader(&node), 0);
  replicateThroughIndex(&node, settledAppliedIndex(node) + 1);

  {
    std::future<SnapshotTriggerResult> first;
    std::future<SnapshotTriggerResult> second;
    // Declared after the futures, so it opens the gate before their
    // destructors wait for the calls.
    const GateOpener opener(&stateMachine);
    first = std::async(
        std::launch::async, [&node]() { return node.triggerSnapshot(); });
    ASSERT_TRUE(waitUntil(
        [&stateMachine]() { return stateMachine.saveCount() == 1; },
        kTriggerWaitMs));

    second = std::async(
        std::launch::async, [&node]() { return node.triggerSnapshot(); });
    ASSERT_EQ(
        second.wait_for(std::chrono::milliseconds(kTriggerWaitMs)),
        std::future_status::ready);
    const SnapshotTriggerResult failedFast = second.get();
    EXPECT_EQ(failedFast.outcome, SnapshotOutcome::kFailed);
    EXPECT_EQ(failedFast.status.code(), absl::StatusCode::kUnavailable)
        << failedFast.status;
    EXPECT_FALSE(failedFast.requestAccepted);

    stateMachine.open();
    ASSERT_EQ(
        first.wait_for(std::chrono::milliseconds(kTriggerWaitMs)),
        std::future_status::ready);
    const SnapshotTriggerResult completed = first.get();
    EXPECT_EQ(completed.outcome, SnapshotOutcome::kSucceeded)
        << completed.status;
    EXPECT_TRUE(completed.requestAccepted);
  }
  EXPECT_EQ(stateMachine.saveCount(), 1);

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// The campaign hold (BRAFT_UTILS_DESIGN.md §6.2) on three real braft nodes in
// this process. Every wait is a 30 s guard on braft state or the hold's
// observables; nothing sleeps.
constexpr int kHoldWaitMs = 30000;
constexpr int64_t kHoldThreshold = 5;
constexpr int kHoldClusterElectionTimeoutMs = 1000;
constexpr int kHoldElectionTimeoutMs = 5000;
// braft's NodeOptions default, which BraftNode leaves in place.
constexpr int kBraftDefaultMaxClockDriftMs = 1000;

// Captures braft's own log lines, which report the election timeout and
// clock drift each reset_election_timeout_ms call leaves on the node. braft
// logs through butil, which this build routes to glog.
class BraftLogCapture final : public google::LogSink {
 public:
  BraftLogCapture() { google::AddLogSink(this); }
  ~BraftLogCapture() override { google::RemoveLogSink(this); }

  void send(
      google::LogSeverity,
      const char*,
      const char*,
      int,
      const google::LogMessageTime&,
      const char* message,
      const size_t messageLen) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.emplace_back(message, messageLen);
  }

  // braft's reset_election_timeout lines for one peer, in order.
  std::vector<std::string> resetLinesFor(const std::string& nodeName) const {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<std::string> matching;
    for (const std::string& line : lines_) {
      if (absl::StrContains(line, absl::StrCat("node ", nodeName, ":")) &&
          absl::StrContains(line, "reset_election_timeout")) {
        matching.push_back(line);
      }
    }
    return matching;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> lines_;
};

// What braft logs when a node's election timeout and drift are set.
std::string resetSuffix(const int electionTimeoutMs, const int clockDriftMs) {
  return absl::StrCat(
      "new election_timeout ", electionTimeoutMs, " new clock_drift_ms ",
      clockDriftMs);
}

// Three BraftNodes, one group, each over its own HoldingStateMachine, with
// the campaign hold set to `threshold` (0 leaves it off).
class HoldCluster {
 public:
  HoldCluster(const std::string& groupId, const int64_t threshold)
      : groupId_(groupId), tempDir_(createTempDir()) {
    for (int index = 0; index < 3; ++index) {
      ports_.push_back(findFreePort());
    }
    std::vector<std::string> peers;
    for (const int port : ports_) {
      peers.push_back(absl::StrCat("127.0.0.1:", port));
    }
    const std::string initialConf = absl::StrJoin(peers, ",");
    for (int index = 0; index < 3; ++index) {
      const std::string root = absl::StrCat(tempDir_, "/node_", index);
      for (const char* subdirectory : {"/log", "/raft_meta", "/snapshot"}) {
        std::filesystem::create_directories(root + subdirectory);
      }
      BraftNodeConfig config{
          .groupId = groupId_,
          .peerId = peers[index],
          .initialConf = initialConf,
          .logUri = "local://" + root + "/log",
          .raftMetaUri = "local://" + root + "/raft_meta",
          .snapshotUri = "local://" + root + "/snapshot",
          .electionTimeoutMs = kHoldClusterElectionTimeoutMs,
          .snapshotIntervalS = 3600,
          .disableCli = true,
      };
      config.campaignHoldApplyLagEntries = threshold;
      config.campaignHoldElectionTimeoutMs = kHoldElectionTimeoutMs;
      stateMachines_.push_back(std::make_unique<HoldingStateMachine>());
      nodes_.push_back(
          std::make_unique<BraftNode>(config, stateMachines_.back().get()));
    }
  }

  ~HoldCluster() {
    for (const std::unique_ptr<HoldingStateMachine>& stateMachine :
         stateMachines_) {
      stateMachine->release();
    }
    for (const std::unique_ptr<BraftNode>& node : nodes_) {
      EXPECT_TRUE(node->stop().ok());
    }
    static_cast<void>(std::filesystem::remove_all(tempDir_));
  }

  // Starts every node and returns the leader's index once every node has
  // applied everything committed, or -1.
  int start() {
    for (const std::unique_ptr<BraftNode>& node : nodes_) {
      EXPECT_TRUE(node->start().ok());
    }
    int leader = -1;
    EXPECT_TRUE(waitUntil(
        [this, &leader]() {
          leader = leaderIndex();
          return leader >= 0;
        },
        kHoldWaitMs));
    EXPECT_TRUE(waitUntil(
        [this]() {
          for (const std::unique_ptr<BraftNode>& node : nodes_) {
            const absl::StatusOr<ApplyProgress> progress =
                node->applyProgress();
            if (!progress.ok() || progress->committedIndex < 1 ||
                !progress->caughtUp()) {
              return false;
            }
          }
          return true;
        },
        kHoldWaitMs));
    return leader;
  }

  int leaderIndex() const {
    for (size_t index = 0; index < nodes_.size(); ++index) {
      if (nodes_[index]->isLeader()) {
        return static_cast<int>(index);
      }
    }
    return -1;
  }

  BraftNode& node(const int index) { return *nodes_.at(index); }
  HoldingStateMachine& stateMachine(const int index) {
    return *stateMachines_.at(index);
  }
  // The node as braft names it in its log lines, up to the peer's index
  // and role: group:ip:port.
  std::string nodeName(const int index) const {
    return absl::StrCat(groupId_, ":127.0.0.1:", ports_.at(index));
  }

 private:
  std::string groupId_;
  std::string tempDir_;
  std::vector<int> ports_;
  std::vector<std::unique_ptr<HoldingStateMachine>> stateMachines_;
  std::vector<std::unique_ptr<BraftNode>> nodes_;
};

int64_t applyLagOf(const BraftNode& node) {
  const absl::StatusOr<ApplyProgress> progress = node.applyProgress();
  EXPECT_TRUE(progress.ok()) << progress.status();
  return progress.ok() ? progress->committedIndex - progress->appliedIndex
                       : -1;
}

// Replicates `count` commands on the leader; each returns once the leader
// has applied it.
void replicateCommands(BraftNode* leader, const int count) {
  for (int index = 0; index < count; ++index) {
    ASSERT_TRUE(leader->replicate(absl::StrCat("command_", index)).ok());
  }
}

// Waits until `follower` has learned the leader's commit index, so its lag
// is the backlog its held apply has not reached.
void awaitCommitLearned(const BraftNode& leader, const BraftNode& follower) {
  const absl::StatusOr<ApplyProgress> leaderProgress = leader.applyProgress();
  ASSERT_TRUE(leaderProgress.ok()) << leaderProgress.status();
  const int64_t target = leaderProgress->committedIndex;
  ASSERT_TRUE(waitUntil(
      [&follower, target]() {
        const absl::StatusOr<ApplyProgress> progress =
            follower.applyProgress();
        return progress.ok() && progress->committedIndex >= target;
      },
      kHoldWaitMs));
}

void awaitHoldPolls(const BraftNode& node, const int64_t polls) {
  const int64_t target = node.campaignHoldPollCount() + polls;
  ASSERT_TRUE(waitUntil(
      [&node, target]() { return node.campaignHoldPollCount() >= target; },
      kHoldWaitMs));
}

// A follower whose apply is held: not held at a lag of exactly the
// threshold, held at one more (election timeout 5000 ms, drift 0, as braft
// reports), still held while the lag stays, and released when its apply
// catches up, with braft's configured timeout and drift back.
TEST(BraftNodeTest, test_campaignHoldEngagesWhileBehindAndReleasesAtTheThreshold) {
  BraftLogCapture braftLog;
  HoldCluster cluster("braft_node_campaign_hold_threshold", kHoldThreshold);
  const int leader = cluster.start();
  ASSERT_GE(leader, 0);
  const int follower = (leader + 1) % 3;
  BraftNode& followerNode = cluster.node(follower);
  BraftNode& leaderNode = cluster.node(leader);

  // The held apply stops braft's applied index where it is, so each
  // committed command adds exactly one to the follower's lag.
  cluster.stateMachine(follower).hold();
  replicateCommands(&leaderNode, kHoldThreshold);
  awaitCommitLearned(leaderNode, followerNode);
  awaitHoldPolls(followerNode, 2);
  ASSERT_EQ(applyLagOf(followerNode), kHoldThreshold);
  EXPECT_FALSE(followerNode.campaignHoldActive());
  EXPECT_EQ(followerNode.campaignHoldCount(), 0);

  replicateCommands(&leaderNode, 1);
  awaitCommitLearned(leaderNode, followerNode);
  ASSERT_EQ(applyLagOf(followerNode), kHoldThreshold + 1);
  ASSERT_TRUE(waitUntil(
      [&followerNode]() { return followerNode.campaignHoldActive(); },
      kHoldWaitMs))
      << "apply_lag=" << applyLagOf(followerNode);
  EXPECT_EQ(followerNode.campaignHoldCount(), 1);
  EXPECT_EQ(followerNode.campaignHoldReleaseCount(), 0);
  // Held, it stays held without resetting braft again.
  awaitHoldPolls(followerNode, 3);
  EXPECT_TRUE(followerNode.campaignHoldActive());
  EXPECT_EQ(followerNode.campaignHoldCount(), 1);
  // Neither the leader nor the other follower, which keep up, holds.
  EXPECT_EQ(leaderNode.campaignHoldCount(), 0);
  EXPECT_EQ(cluster.node(3 - leader - follower).campaignHoldCount(), 0);

  cluster.stateMachine(follower).release();
  ASSERT_TRUE(waitUntil(
      [&followerNode]() { return !followerNode.campaignHoldActive(); },
      kHoldWaitMs))
      << "apply_lag=" << applyLagOf(followerNode);
  EXPECT_LE(applyLagOf(followerNode), kHoldThreshold);
  EXPECT_EQ(followerNode.campaignHoldCount(), 1);
  EXPECT_EQ(followerNode.campaignHoldReleaseCount(), 1);

  const std::vector<std::string> resets =
      braftLog.resetLinesFor(cluster.nodeName(follower));
  ASSERT_EQ(resets.size(), 2U) << absl::StrJoin(resets, "\n");
  EXPECT_TRUE(absl::StrContains(resets[0], resetSuffix(kHoldElectionTimeoutMs, 0)))
      << resets[0];
  EXPECT_TRUE(absl::StrContains(
      resets[1],
      resetSuffix(kHoldClusterElectionTimeoutMs, kBraftDefaultMaxClockDriftMs)))
      << resets[1];
}

// A held follower that becomes leader releases at once, while its apply is
// still held and its lag still above the threshold: the watcher sees braft's
// leader state, not on_leader_start, which braft has not delivered yet.
//
// How the held node is made leader: the other follower is stopped while the
// held one takes entries it cannot apply, then the leader is stopped and the
// other follower restarted. braft's shutdown of a leader sends TimeoutNow to
// its most up-to-date follower, the held one, which campaigns at once
// (failing that, it campaigns when its 5 s hold timeout passes). The
// restarted follower's log is shorter, so the held node refuses its votes and
// is the only node that can win.
TEST(BraftNodeTest, test_campaignHoldReleasesWhenTheHeldNodeBecomesLeader) {
  BraftLogCapture braftLog;
  HoldCluster cluster("braft_node_campaign_hold_leader", kHoldThreshold);
  const int leader = cluster.start();
  ASSERT_GE(leader, 0);
  const int held = (leader + 1) % 3;
  const int other = (leader + 2) % 3;
  BraftNode& heldNode = cluster.node(held);

  ASSERT_TRUE(cluster.node(other).stop().ok());
  cluster.stateMachine(held).hold();
  replicateCommands(&cluster.node(leader), kHoldThreshold + 3);
  awaitCommitLearned(cluster.node(leader), heldNode);
  ASSERT_TRUE(waitUntil(
      [&heldNode]() { return heldNode.campaignHoldActive(); }, kHoldWaitMs))
      << "apply_lag=" << applyLagOf(heldNode);
  const int64_t leaderStartsBefore =
      cluster.stateMachine(held).leaderStartCount();

  ASSERT_TRUE(cluster.node(leader).stop().ok());
  ASSERT_TRUE(cluster.node(other).start().ok());
  ASSERT_TRUE(waitUntil([&heldNode]() { return heldNode.isLeader(); }, kHoldWaitMs))
      << "the held node never became leader";
  ASSERT_TRUE(waitUntil(
      [&heldNode]() { return !heldNode.campaignHoldActive(); }, kHoldWaitMs))
      << "a leader stayed held";
  EXPECT_EQ(heldNode.campaignHoldCount(), 1);
  EXPECT_EQ(heldNode.campaignHoldReleaseCount(), 1);
  // Released for leadership, not for catching up: the backlog is unapplied
  // and braft has not told the state machine it leads.
  EXPECT_GT(applyLagOf(heldNode), kHoldThreshold);
  EXPECT_EQ(cluster.stateMachine(held).leaderStartCount(), leaderStartsBefore);
  // A leader is never held again, whatever its lag.
  awaitHoldPolls(heldNode, 3);
  EXPECT_FALSE(heldNode.campaignHoldActive());
  EXPECT_EQ(heldNode.campaignHoldCount(), 1);

  const std::vector<std::string> resets =
      braftLog.resetLinesFor(cluster.nodeName(held));
  ASSERT_EQ(resets.size(), 2U) << absl::StrJoin(resets, "\n");
  EXPECT_TRUE(absl::StrContains(
      resets[1],
      resetSuffix(kHoldClusterElectionTimeoutMs, kBraftDefaultMaxClockDriftMs)))
      << resets[1];

  cluster.stateMachine(held).release();
  EXPECT_TRUE(waitUntil(
      [&cluster, held, leaderStartsBefore]() {
        return cluster.stateMachine(held).leaderStartCount() >
            leaderStartsBefore;
      },
      kHoldWaitMs));
}

TEST(BraftNodeTest, test_invalidCampaignHoldConfigRefusesStart) {
  const std::string tempDir = createTempDir();
  for (const char* subdirectory : {"/log", "/raft_meta", "/snapshot"}) {
    std::filesystem::create_directories(tempDir + subdirectory);
  }
  CountingStateMachine stateMachine;
  BraftNodeConfig valid = logTailConfig(
      "braft_node_campaign_hold_invalid", findFreePort(), tempDir);
  valid.electionTimeoutMs = 1000;
  valid.campaignHoldApplyLagEntries = 10;
  valid.campaignHoldElectionTimeoutMs = 5000;

  BraftNodeConfig negativeLag = valid;
  negativeLag.campaignHoldApplyLagEntries = -1;
  BraftNodeConfig negativeHoldTimeout = valid;
  negativeHoldTimeout.campaignHoldElectionTimeoutMs = -1;
  BraftNodeConfig negativePoll = valid;
  negativePoll.campaignHoldPollMs = -1;
  BraftNodeConfig zeroPoll = valid;
  zeroPoll.campaignHoldPollMs = 0;
  BraftNodeConfig holdTimeoutEqual = valid;
  holdTimeoutEqual.campaignHoldElectionTimeoutMs = 1000;
  BraftNodeConfig holdTimeoutShorter = valid;
  holdTimeoutShorter.campaignHoldElectionTimeoutMs = 500;
  // The bound: braft's timers let a caught-up follower campaign up to
  // 2E + drift + min(E, 1000) after the last heartbeat, and a held one as
  // early as the hold; the hold must lead by 1 s. 1000 ms -> 5000 ms.
  // The bound's view of braft's defaults is braft's own.
  ASSERT_EQ(braftDefaultMaxClockDriftMs(), braft::NodeOptions().max_clock_drift_ms);
  ASSERT_EQ(braftMaxElectionDelayMs(), braft::FLAGS_raft_max_election_delay_ms);
  ASSERT_EQ(
      minimumCampaignHoldTimeoutMs(1000, kBraftDefaultMaxClockDriftMs), 5000);
  ASSERT_EQ(
      minimumCampaignHoldTimeoutMs(3000, kBraftDefaultMaxClockDriftMs), 9000);
  BraftNodeConfig belowMinimum = valid;
  belowMinimum.campaignHoldElectionTimeoutMs = 4999;
  // The review's counterexamples: neither delays the held follower.
  BraftNodeConfig hold1500 = valid;
  hold1500.campaignHoldElectionTimeoutMs = 1500;
  BraftNodeConfig election3000 = valid;
  election3000.electionTimeoutMs = 3000;
  election3000.campaignHoldElectionTimeoutMs = 5000;
  for (const BraftNodeConfig& config :
       {negativeLag, negativeHoldTimeout, negativePoll, zeroPoll,
        holdTimeoutEqual, holdTimeoutShorter, belowMinimum, hold1500,
        election3000}) {
    BraftNode node(config, &stateMachine);
    const absl::Status status = node.start();
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
    EXPECT_EQ(node.campaignHoldPollCount(), 0);
  }

  // The hold refuses braft's leader lease, with which a held node withholds
  // its vote.
  {
    gflags::FlagSaver saver;
    braft::FLAGS_raft_enable_leader_lease = true;
    BraftNode node(valid, &stateMachine);
    const absl::Status status = node.start();
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
    EXPECT_NE(status.message().find("raft_enable_leader_lease"),
              absl::string_view::npos)
        << status;
  }

  // The minimum itself starts (the default, 5000 with 1000), and so does the
  // larger minimum for a 3000 ms election timeout.
  BraftNodeConfig atMinimum3000 = election3000;
  atMinimum3000.campaignHoldElectionTimeoutMs = 9000;
  for (const BraftNodeConfig& config : {valid, atMinimum3000}) {
    BraftNode node(config, &stateMachine);
    const absl::Status status = node.start();
    EXPECT_TRUE(status.ok()) << status;
    EXPECT_TRUE(node.stop().ok());
  }

  // With the hold off, its timeout is not checked against the election
  // timeout.
  BraftNodeConfig disabledShortTimeout = holdTimeoutShorter;
  disabledShortTimeout.campaignHoldApplyLagEntries = 0;
  BraftNode node(disabledShortTimeout, &stateMachine);
  EXPECT_TRUE(node.start().ok());
  EXPECT_TRUE(node.stop().ok());

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// braft's leader lease turned on at run time (brpc's /flags can): the
// watcher releases the held follower at once, keeps it released while the
// lease stays on, and logs an ERROR.
TEST(BraftNodeTest, test_campaignHoldReleasesWhenTheLeaderLeaseTurnsOn) {
  gflags::FlagSaver saver;
  HoldCluster cluster("braft_node_campaign_hold_lease", kHoldThreshold);
  const int leader = cluster.start();
  ASSERT_GE(leader, 0);
  const int follower = (leader + 1) % 3;
  BraftNode& followerNode = cluster.node(follower);

  cluster.stateMachine(follower).hold();
  replicateCommands(&cluster.node(leader), kHoldThreshold + 3);
  awaitCommitLearned(cluster.node(leader), followerNode);
  ASSERT_TRUE(waitUntil(
      [&followerNode]() { return followerNode.campaignHoldActive(); },
      kHoldWaitMs));

  braft::FLAGS_raft_enable_leader_lease = true;
  ASSERT_TRUE(waitUntil(
      [&followerNode]() { return !followerNode.campaignHoldActive(); },
      kHoldWaitMs))
      << "the hold stayed with the leader lease on";
  EXPECT_EQ(followerNode.campaignHoldReleaseCount(), 1);
  // Still behind, still not held.
  awaitHoldPolls(followerNode, 3);
  EXPECT_GT(applyLagOf(followerNode), kHoldThreshold);
  EXPECT_FALSE(followerNode.campaignHoldActive());
  EXPECT_EQ(followerNode.campaignHoldCount(), 1);
  // Off before the cluster stops, which the flag would otherwise affect.
  braft::FLAGS_raft_enable_leader_lease = false;
}

// Off by default: a follower far behind is never held, and no watcher runs.
TEST(BraftNodeTest, test_campaignHoldDisabledByDefault) {
  EXPECT_EQ(BraftNodeConfig{}.campaignHoldApplyLagEntries, 0);
  EXPECT_EQ(BraftNodeConfig{}.campaignHoldElectionTimeoutMs, 5000);
  EXPECT_EQ(BraftNodeConfig{}.campaignHoldPollMs, 100);
  HoldCluster cluster("braft_node_campaign_hold_off", 0);
  const int leader = cluster.start();
  ASSERT_GE(leader, 0);
  const int follower = (leader + 1) % 3;

  cluster.stateMachine(follower).hold();
  replicateCommands(&cluster.node(leader), kHoldThreshold + 3);
  awaitCommitLearned(cluster.node(leader), cluster.node(follower));
  EXPECT_GT(applyLagOf(cluster.node(follower)), kHoldThreshold);
  for (int index = 0; index < 3; ++index) {
    EXPECT_EQ(cluster.node(index).campaignHoldPollCount(), 0);
    EXPECT_EQ(cluster.node(index).campaignHoldCount(), 0);
    EXPECT_EQ(cluster.node(index).campaignHoldReleaseCount(), 0);
    EXPECT_FALSE(cluster.node(index).campaignHoldActive());
  }
}

}  // namespace
}  // namespace lumesof::braft_utils
