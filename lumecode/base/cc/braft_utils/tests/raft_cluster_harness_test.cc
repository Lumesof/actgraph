#include "lumecode/base/cc/braft_utils/raft_cluster_harness.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>

#include "absl/strings/str_cat.h"
#include <braft/raft.h>
#include <brpc/closure_guard.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

class CountingClusterStateMachine final : public braft::StateMachine {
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

  int64_t appliedCount() const {
    return appliedCount_.load(std::memory_order_relaxed);
  }

 private:
  std::atomic<int64_t> appliedCount_ = 0;
};

class SnapshotFaultInjectionStateMachine final : public braft::StateMachine {
 public:
  SnapshotFaultInjectionStateMachine(
      std::shared_ptr<std::atomic<int64_t>> appliedCount,
      std::shared_ptr<std::atomic<int64_t>> snapshotSaveCount,
      std::shared_ptr<std::atomic<bool>> failSnapshotSave)
      : appliedCount_(std::move(appliedCount)),
        snapshotSaveCount_(std::move(snapshotSaveCount)),
        failSnapshotSave_(std::move(failSnapshotSave)) {}

  void on_apply(braft::Iterator& iter) override {
    for (; iter.valid(); iter.next()) {
      brpc::ClosureGuard closureGuard(iter.done());
      appliedCount_->fetch_add(1, std::memory_order_relaxed);
    }
  }

  void on_snapshot_save(braft::SnapshotWriter*, braft::Closure* done) override {
    snapshotSaveCount_->fetch_add(1, std::memory_order_relaxed);
    if (failSnapshotSave_->load(std::memory_order_relaxed)) {
      done->status().set_error(EIO, "injected snapshot persistence failure");
    }
    done->Run();
  }

  int on_snapshot_load(braft::SnapshotReader*) override {
    return 0;
  }

 private:
  std::shared_ptr<std::atomic<int64_t>> appliedCount_;
  std::shared_ptr<std::atomic<int64_t>> snapshotSaveCount_;
  std::shared_ptr<std::atomic<bool>> failSnapshotSave_;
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
  char pathTemplate[] = "/tmp/raft_cluster_harness_test_XXXXXX";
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

absl::Status replicateOnLeaderWithRetry(
    RaftClusterHarness& harness,
    const absl::string_view commandBytes,
    const int timeoutMs) {
  constexpr int kRetryDelayMs = 100;
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  absl::Status lastStatus = absl::UnavailableError(
      "replicateOnLeader was not attempted");
  while (std::chrono::steady_clock::now() < deadline) {
    lastStatus = harness.replicateOnLeader(commandBytes);
    if (lastStatus.ok()) {
      return absl::OkStatus();
    }
    const absl::StatusCode statusCode = lastStatus.code();
    if (
        statusCode != absl::StatusCode::kUnavailable &&
        statusCode != absl::StatusCode::kDeadlineExceeded) {
      return lastStatus;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kRetryDelayMs));
  }
  return absl::DeadlineExceededError(absl::StrCat(
      "replicateOnLeader retries exhausted, command=",
      commandBytes,
      ", last_status=",
      lastStatus.ToString()));
}

TEST(RaftClusterHarnessTest, test_clusterElectsLeaderAndReplicates) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_test_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });

  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> leaderIndex = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();

  const absl::Status cmd1Status =
      replicateOnLeaderWithRetry(harness, "cmd_1", 10000);
  ASSERT_TRUE(cmd1Status.ok()) << cmd1Status;
  const absl::Status cmd2Status =
      replicateOnLeaderWithRetry(harness, "cmd_2", 10000);
  ASSERT_TRUE(cmd2Status.ok()) << cmd2Status;

  ASSERT_TRUE(waitUntil(
      [&harness]() {
        for (int i = 0; i < 3; ++i) {
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine == nullptr || machine->appliedCount() < 2) {
            return false;
          }
        }
        return true;
      },
      10000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(RaftClusterHarnessTest, test_leaderFailoverAfterLeaderStop) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_failover_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });

  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> originalLeader = harness.waitForLeader(10000);
  ASSERT_TRUE(originalLeader.ok()) << originalLeader.status();

  ASSERT_TRUE(harness.stopNode(*originalLeader).ok());

  absl::StatusOr<int> newLeader = harness.waitForLeader(10000);
  ASSERT_TRUE(newLeader.ok()) << newLeader.status();
  EXPECT_NE(*newLeader, *originalLeader);

  EXPECT_TRUE(harness.replicateOnLeader("cmd_after_failover").ok());

  ASSERT_TRUE(waitUntil(
      [&harness, &originalLeader]() {
        int replicasWithApply = 0;
        for (int i = 0; i < 3; ++i) {
          if (i == *originalLeader) {
            continue;
          }
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine != nullptr && machine->appliedCount() >= 1) {
            ++replicasWithApply;
          }
        }
        return replicasWithApply >= 2;
      },
      10000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(RaftClusterHarnessTest, test_readFenceRejectsFollower) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_read_fence_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });

  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> leaderIndex = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();

  int followerIndex = -1;
  for (int i = 0; i < 3; ++i) {
    if (i != *leaderIndex) {
      followerIndex = i;
      break;
    }
  }
  ASSERT_GE(followerIndex, 0);

  BraftNode* follower = harness.nodeAt(followerIndex);
  ASSERT_NE(follower, nullptr);
  const absl::Status readFenceStatus = follower->readFence();
  EXPECT_EQ(readFenceStatus.code(), absl::StatusCode::kUnavailable);

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(RaftClusterHarnessTest, test_readFenceSucceedsOnNewLeaderAfterFailover) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_read_fence_failover_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });

  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> originalLeader = harness.waitForLeader(10000);
  ASSERT_TRUE(originalLeader.ok()) << originalLeader.status();

  ASSERT_TRUE(harness.replicateOnLeader("cmd_before_read_fence").ok());

  ASSERT_TRUE(waitUntil(
      [&harness]() {
        for (int i = 0; i < 3; ++i) {
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine == nullptr || machine->appliedCount() < 1) {
            return false;
          }
        }
        return true;
      },
      10000));

  ASSERT_TRUE(harness.stopNode(*originalLeader).ok());

  absl::StatusOr<int> newLeader = harness.waitForLeader(10000);
  ASSERT_TRUE(newLeader.ok()) << newLeader.status();
  EXPECT_NE(*newLeader, *originalLeader);

  BraftNode* leaderNode = harness.nodeAt(*newLeader);
  ASSERT_NE(leaderNode, nullptr);
  EXPECT_TRUE(leaderNode->readFence().ok());

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(RaftClusterHarnessTest, test_restartDuringActiveWritesMaintainsProgress) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_restart_active_writes_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });
  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> leaderIndex = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  int restartIndex = (*leaderIndex + 1) % 3;

  std::atomic<int> successfulWrites = 0;
  std::thread writer([&harness, &successfulWrites]() {
    for (int i = 0; i < 40; ++i) {
      const absl::Status status =
          harness.replicateOnLeader("cmd_restart_during_writes_" + std::to_string(i));
      if (status.ok()) {
        successfulWrites.fetch_add(1, std::memory_order_relaxed);
      }
      std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
  });

  std::this_thread::sleep_for(std::chrono::milliseconds(150));
  ASSERT_TRUE(harness.stopNode(restartIndex).ok());
  std::this_thread::sleep_for(std::chrono::milliseconds(200));
  ASSERT_TRUE(harness.startNode(restartIndex).ok());

  writer.join();
  ASSERT_GT(successfulWrites.load(std::memory_order_relaxed), 0);

  ASSERT_TRUE(waitUntil(
      [&harness, &successfulWrites]() {
        const int committedWrites = successfulWrites.load(std::memory_order_relaxed);
        int convergedReplicas = 0;
        for (int i = 0; i < 3; ++i) {
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine != nullptr && machine->appliedCount() >= committedWrites) {
            ++convergedReplicas;
          }
        }
        return convergedReplicas == 3;
      },
      15000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    RaftClusterHarnessTest,
    test_partitionAndReplicationDelayPreserveQuorumProgressAndRecovery) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_partition_and_delay_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });
  ASSERT_TRUE(harness.start().ok());

  absl::StatusOr<int> leaderIndex = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  const int partitionedIndex = (*leaderIndex + 1) % 3;

  ASSERT_TRUE(harness.partitionNode(partitionedIndex).ok());
  harness.setReplicateDelayMs(120);

  const auto start = std::chrono::steady_clock::now();
  for (int i = 0; i < 5; ++i) {
    ASSERT_TRUE(harness.replicateOnLeader("cmd_partition_delay_" + std::to_string(i)).ok());
  }
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
      std::chrono::steady_clock::now() - start);
  EXPECT_GE(elapsedMs.count(), 500);

  ASSERT_TRUE(waitUntil(
      [&harness, &partitionedIndex]() {
        int quorumReplicas = 0;
        for (int i = 0; i < 3; ++i) {
          if (i == partitionedIndex) {
            continue;
          }
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine != nullptr && machine->appliedCount() >= 5) {
            ++quorumReplicas;
          }
        }
        return quorumReplicas == 2;
      },
      10000));

  harness.setReplicateDelayMs(0);
  ASSERT_TRUE(harness.healNode(partitionedIndex).ok());

  ASSERT_TRUE(waitUntil(
      [&harness]() {
        for (int i = 0; i < 3; ++i) {
          const auto* machine = dynamic_cast<const CountingClusterStateMachine*>(
              harness.stateMachineAt(i));
          if (machine == nullptr || machine->appliedCount() < 5) {
            return false;
          }
        }
        return true;
      },
      15000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    RaftClusterHarnessTest,
    test_snapshotPersistenceFailureInjectionIsPropagatedAndRecoverable) {
  const std::string tempDir = createTempDir();
  auto appliedCount = std::make_shared<std::atomic<int64_t>>(0);
  auto snapshotSaveCount = std::make_shared<std::atomic<int64_t>>(0);
  auto failSnapshotSave = std::make_shared<std::atomic<bool>>(true);

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_snapshot_failure_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      [appliedCount, snapshotSaveCount, failSnapshotSave]() {
        return std::make_unique<SnapshotFaultInjectionStateMachine>(
            appliedCount, snapshotSaveCount, failSnapshotSave);
      });
  ASSERT_TRUE(harness.start().ok());
  absl::StatusOr<int> leaderBeforeFailure = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderBeforeFailure.ok()) << leaderBeforeFailure.status();
  ASSERT_TRUE(harness.replicateOnLeader("cmd_before_snapshot_failure").ok());
  ASSERT_TRUE(waitUntil(
      [appliedCount]() {
        return appliedCount->load(std::memory_order_relaxed) >= 1;
      },
      10000));

  const SnapshotTriggerResult snapshotFailure = harness.triggerSnapshotOnLeader();
  EXPECT_TRUE(snapshotFailure.requestAccepted);
  EXPECT_EQ(snapshotFailure.outcome, SnapshotOutcome::kFailed);
  ASSERT_FALSE(snapshotFailure.status.ok());
  EXPECT_GE(snapshotSaveCount->load(std::memory_order_relaxed), 1);

  failSnapshotSave->store(false, std::memory_order_relaxed);
  ASSERT_TRUE(waitUntil(
      [&harness, &leaderBeforeFailure]() {
        absl::StatusOr<int> leader = harness.waitForLeader(200);
        return leader.ok() && *leader != *leaderBeforeFailure;
      },
      10000));
  absl::StatusOr<int> recoveryLeader = harness.waitForLeader(2000);
  ASSERT_TRUE(recoveryLeader.ok()) << recoveryLeader.status();
  EXPECT_NE(*recoveryLeader, *leaderBeforeFailure);

  const SnapshotTriggerResult snapshotSuccess =
      harness.triggerSnapshotOnNode(*recoveryLeader);
  EXPECT_TRUE(snapshotSuccess.requestAccepted);
  EXPECT_EQ(snapshotSuccess.outcome, SnapshotOutcome::kSucceeded);
  EXPECT_TRUE(snapshotSuccess.status.ok()) << snapshotSuccess.status;
  EXPECT_GE(snapshotSaveCount->load(std::memory_order_relaxed), 2);

  EXPECT_TRUE(harness.replicateOnLeader("cmd_after_snapshot_failure").ok());
  ASSERT_TRUE(waitUntil(
      [appliedCount]() {
        return appliedCount->load(std::memory_order_relaxed) >= 4;
      },
      10000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    RaftClusterHarnessTest,
    test_snapshotTriggerReportsRejectedPreconditionForStoppedNode) {
  const std::string tempDir = createTempDir();

  RaftClusterHarnessConfig config{
      .groupId = "raft_cluster_harness_snapshot_rejected_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<CountingClusterStateMachine>();
      });
  ASSERT_TRUE(harness.start().ok());
  absl::StatusOr<int> leaderIndex = harness.waitForLeader(10000);
  ASSERT_TRUE(leaderIndex.ok()) << leaderIndex.status();
  ASSERT_TRUE(harness.stopNode(*leaderIndex).ok());

  const SnapshotTriggerResult snapshotResult =
      harness.triggerSnapshotOnNode(*leaderIndex);
  EXPECT_FALSE(snapshotResult.requestAccepted);
  EXPECT_EQ(snapshotResult.outcome, SnapshotOutcome::kRejectedPrecondition);
  EXPECT_FALSE(snapshotResult.status.ok());

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

}  // namespace
}  // namespace lumesof::braft_utils
