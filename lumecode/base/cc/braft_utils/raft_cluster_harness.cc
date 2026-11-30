#include "lumecode/base/cc/braft_utils/raft_cluster_harness.h"

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <string>
#include <thread>
#include <utility>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"

namespace lumesof::braft_utils {
namespace {

SnapshotTriggerResult snapshotRejectedPrecondition(const absl::Status& status) {
  return SnapshotTriggerResult{
      .outcome = SnapshotOutcome::kRejectedPrecondition,
      .status = status,
      .requestAccepted = false,
  };
}

}  // namespace

RaftClusterHarness::RaftClusterHarness(
    RaftClusterHarnessConfig config,
    StateMachineFactory stateMachineFactory)
    : config_(std::move(config)),
      stateMachineFactory_(std::move(stateMachineFactory)) {}

RaftClusterHarness::~RaftClusterHarness() {
  static_cast<void>(stop());
}

absl::Status RaftClusterHarness::start() {
  if (started_) {
    return absl::OkStatus();
  }

  absl::Status validationStatus = _validateConfig();
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  stateMachines_.clear();
  nodes_.clear();
  stateMachines_.reserve(config_.ports.size());
  nodes_.resize(config_.ports.size());

  for (size_t i = 0; i < config_.ports.size(); ++i) {
    std::unique_ptr<braft::StateMachine> stateMachine = stateMachineFactory_();
    if (stateMachine == nullptr) {
      return absl::InternalError("stateMachineFactory returned nullptr");
    }
    stateMachines_.push_back(std::move(stateMachine));

    BraftNodeConfig nodeConfig = _nodeConfigForIndex(static_cast<int>(i));
    nodes_[i] = std::make_unique<BraftNode>(nodeConfig, stateMachines_[i].get());
    absl::Status startStatus = nodes_[i]->start();
    if (!startStatus.ok()) {
      static_cast<void>(stop());
      return startStatus;
    }
  }

  started_ = true;
  return absl::OkStatus();
}

absl::Status RaftClusterHarness::stop() {
  for (size_t i = 0; i < nodes_.size(); ++i) {
    if (nodes_[i] != nullptr) {
      static_cast<void>(nodes_[i]->stop());
      nodes_[i].reset();
    }
  }
  stateMachines_.clear();
  started_ = false;
  return absl::OkStatus();
}

absl::StatusOr<int> RaftClusterHarness::waitForLeader(const int timeoutMs) const {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);

  while (std::chrono::steady_clock::now() < deadline) {
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (nodes_[i] != nullptr && nodes_[i]->isLeader() &&
          nodes_[i]->readinessStatusForWrite().ok()) {
        return static_cast<int>(i);
      }
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }

  return absl::DeadlineExceededError("leader election timed out");
}

absl::StatusOr<int> RaftClusterHarness::waitForStableLeader(
    const int timeoutMs) const {
  if (config_.leaderStabilizationMs <= 0) {
    return waitForLeader(timeoutMs);
  }

  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  int stableLeaderIndex = -1;
  auto stableSince = std::chrono::steady_clock::time_point{};

  while (std::chrono::steady_clock::now() < deadline) {
    int leaderIndex = -1;
    bool multipleReadyLeaders = false;
    for (size_t i = 0; i < nodes_.size(); ++i) {
      if (nodes_[i] == nullptr || !nodes_[i]->isLeader() ||
          !nodes_[i]->readinessStatusForWrite().ok()) {
        continue;
      }
      if (leaderIndex >= 0) {
        multipleReadyLeaders = true;
        break;
      }
      leaderIndex = static_cast<int>(i);
    }

    if (!multipleReadyLeaders && leaderIndex >= 0) {
      if (leaderIndex != stableLeaderIndex) {
        stableLeaderIndex = leaderIndex;
        stableSince = std::chrono::steady_clock::now();
      } else if (
          std::chrono::steady_clock::now() - stableSince >=
          std::chrono::milliseconds(config_.leaderStabilizationMs)) {
        return stableLeaderIndex;
      }
    } else {
      stableLeaderIndex = -1;
      stableSince = std::chrono::steady_clock::time_point{};
    }

    std::this_thread::sleep_for(std::chrono::milliseconds(25));
  }

  return absl::DeadlineExceededError("stable leader election timed out");
}

absl::Status RaftClusterHarness::replicateOnLeader(
    const absl::string_view commandBytes) {
  constexpr int kReplicateTimeoutMs = 10000;
  constexpr int kLeaderProbeTimeoutMs = 400;
  constexpr int kRetrySleepMs = 50;

  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(kReplicateTimeoutMs);
  absl::Status lastTransientStatus =
      absl::UnavailableError("replicateOnLeader was not attempted");

  while (std::chrono::steady_clock::now() < deadline) {
    const auto remainingMs = std::chrono::duration_cast<std::chrono::milliseconds>(
        deadline - std::chrono::steady_clock::now());
    const int leaderProbeTimeoutMs = static_cast<int>(
        std::min<int64_t>(remainingMs.count(), kLeaderProbeTimeoutMs));
    if (leaderProbeTimeoutMs <= 0) {
      break;
    }

    absl::StatusOr<int> leaderIndex = waitForStableLeader(leaderProbeTimeoutMs);
    if (!leaderIndex.ok()) {
      if (leaderIndex.status().code() != absl::StatusCode::kDeadlineExceeded) {
        return leaderIndex.status();
      }
      lastTransientStatus = leaderIndex.status();
      std::this_thread::sleep_for(std::chrono::milliseconds(kRetrySleepMs));
      continue;
    }

    BraftNode* leader = nodeAt(*leaderIndex);
    if (leader == nullptr) {
      lastTransientStatus = absl::UnavailableError("leader node is missing");
      std::this_thread::sleep_for(std::chrono::milliseconds(kRetrySleepMs));
      continue;
    }

    const int replicateDelayMs = replicateDelayMs_.load();
    if (replicateDelayMs > 0) {
      std::this_thread::sleep_for(std::chrono::milliseconds(replicateDelayMs));
    }

    const absl::Status replicateStatus = leader->replicate(commandBytes);
    if (replicateStatus.ok()) {
      return absl::OkStatus();
    }
    if (
        replicateStatus.code() != absl::StatusCode::kUnavailable &&
        replicateStatus.code() != absl::StatusCode::kDeadlineExceeded) {
      return replicateStatus;
    }
    lastTransientStatus = replicateStatus;
    std::this_thread::sleep_for(std::chrono::milliseconds(kRetrySleepMs));
  }

  return absl::DeadlineExceededError(absl::StrCat(
      "replicateOnLeader timed out after ",
      kReplicateTimeoutMs,
      "ms, last_transient_status=",
      lastTransientStatus.ToString()));
}

void RaftClusterHarness::setReplicateDelayMs(const int delayMs) {
  replicateDelayMs_.store(std::max(delayMs, 0));
}

absl::Status RaftClusterHarness::stopNode(const int index) {
  if (index < 0 || index >= static_cast<int>(nodes_.size())) {
    return absl::InvalidArgumentError("node index out of range");
  }
  if (nodes_[index] == nullptr) {
    return absl::OkStatus();
  }

  absl::Status stopStatus = nodes_[index]->stop();
  nodes_[index].reset();
  return stopStatus;
}

absl::Status RaftClusterHarness::startNode(const int index) {
  if (index < 0 || index >= static_cast<int>(stateMachines_.size())) {
    return absl::InvalidArgumentError("node index out of range");
  }
  if (nodes_[index] != nullptr) {
    return absl::OkStatus();
  }

  BraftNodeConfig nodeConfig = _nodeConfigForIndex(index);
  nodes_[index] =
      std::make_unique<BraftNode>(nodeConfig, stateMachines_[index].get());
  return nodes_[index]->start();
}

absl::Status RaftClusterHarness::partitionNode(const int index) {
  return stopNode(index);
}

absl::Status RaftClusterHarness::healNode(const int index) {
  return startNode(index);
}

SnapshotTriggerResult RaftClusterHarness::triggerSnapshotOnNode(const int index) {
  if (index < 0 || index >= static_cast<int>(nodes_.size())) {
    return snapshotRejectedPrecondition(
        absl::InvalidArgumentError("node index out of range"));
  }
  if (nodes_[index] == nullptr) {
    return snapshotRejectedPrecondition(
        absl::FailedPreconditionError("node is not started"));
  }
  return nodes_[index]->triggerSnapshot();
}

SnapshotTriggerResult RaftClusterHarness::triggerSnapshotOnLeader() {
  absl::StatusOr<int> leaderIndex = waitForLeader(10000);
  if (!leaderIndex.ok()) {
    return snapshotRejectedPrecondition(leaderIndex.status());
  }
  return triggerSnapshotOnNode(*leaderIndex);
}

size_t RaftClusterHarness::size() const {
  return nodes_.size();
}

BraftNode* RaftClusterHarness::nodeAt(const int index) const {
  if (index < 0 || index >= static_cast<int>(nodes_.size())) {
    return nullptr;
  }
  return nodes_[index].get();
}

braft::StateMachine* RaftClusterHarness::stateMachineAt(const int index) const {
  if (index < 0 || index >= static_cast<int>(stateMachines_.size())) {
    return nullptr;
  }
  return stateMachines_[index].get();
}

absl::Status RaftClusterHarness::_validateConfig() const {
  if (config_.groupId.empty()) {
    return absl::InvalidArgumentError("groupId must be provided");
  }
  if (config_.ports.size() != 3) {
    return absl::InvalidArgumentError("ports must contain exactly 3 entries");
  }
  if (config_.dataRoot.empty()) {
    return absl::InvalidArgumentError("dataRoot must be provided");
  }
  if (config_.electionTimeoutMs <= 0) {
    return absl::InvalidArgumentError("electionTimeoutMs must be > 0");
  }
  if (config_.snapshotIntervalS <= 0) {
    return absl::InvalidArgumentError("snapshotIntervalS must be > 0");
  }
  if (config_.leaderStabilizationMs < 0) {
    return absl::InvalidArgumentError("leaderStabilizationMs must be >= 0");
  }
  if (!stateMachineFactory_) {
    return absl::InvalidArgumentError("stateMachineFactory must be provided");
  }
  return absl::OkStatus();
}

std::string RaftClusterHarness::_initialConf() const {
  return absl::StrFormat(
      "127.0.0.1:%d,127.0.0.1:%d,127.0.0.1:%d",
      config_.ports[0],
      config_.ports[1],
      config_.ports[2]);
}

BraftNodeConfig RaftClusterHarness::_nodeConfigForIndex(const int index) const {
  const std::filesystem::path nodeRoot =
      std::filesystem::path(config_.dataRoot) /
      absl::StrCat("node_", index);

  std::filesystem::create_directories(nodeRoot / "log");
  std::filesystem::create_directories(nodeRoot / "raft_meta");
  std::filesystem::create_directories(nodeRoot / "snapshot");

  return BraftNodeConfig{
      .groupId = config_.groupId,
      .peerId = absl::StrFormat("127.0.0.1:%d", config_.ports[index]),
      .initialConf = _initialConf(),
      .logUri = absl::StrCat("local://", (nodeRoot / "log").string()),
      .raftMetaUri =
          absl::StrCat("local://", (nodeRoot / "raft_meta").string()),
      .snapshotUri =
          absl::StrCat("local://", (nodeRoot / "snapshot").string()),
      .electionTimeoutMs = config_.electionTimeoutMs,
      .snapshotIntervalS = config_.snapshotIntervalS,
      .disableCli = true,
  };
}

}  // namespace lumesof::braft_utils
