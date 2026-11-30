#pragma once

#include <atomic>
#include <functional>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <braft/raft.h>

#include "lumecode/base/cc/braft_utils/braft_node.h"

namespace lumesof::braft_utils {

/**
 * Configuration for the reusable 3-node raft cluster harness.
 *
 * Thread safety: value type. Immutable after construction in normal use.
 */
struct RaftClusterHarnessConfig {
  std::string groupId;
  std::vector<int> ports;
  std::string dataRoot;
  int electionTimeoutMs = 1000;
  int snapshotIntervalS = 3600;
  int leaderStabilizationMs = 200;
};

/**
 * Reusable harness that manages a 3-node braft cluster for tests.
 *
 * Lifecycle: create once, call start(), run operations, call stop().
 *
 * Thread safety: not thread-safe. Intended for single-threaded test control.
 */
class RaftClusterHarness {
 public:
  using StateMachineFactory =
      std::function<std::unique_ptr<braft::StateMachine>()>;

  RaftClusterHarness(
      RaftClusterHarnessConfig config,
      StateMachineFactory stateMachineFactory);
  ~RaftClusterHarness();

  RaftClusterHarness(const RaftClusterHarness&) = delete;
  RaftClusterHarness& operator=(const RaftClusterHarness&) = delete;

  absl::Status start();
  absl::Status stop();

  absl::StatusOr<int> waitForLeader(int timeoutMs) const;
  absl::StatusOr<int> waitForStableLeader(int timeoutMs) const;
  absl::Status replicateOnLeader(absl::string_view commandBytes);
  void setReplicateDelayMs(int delayMs);

  absl::Status stopNode(int index);
  absl::Status startNode(int index);
  absl::Status partitionNode(int index);
  absl::Status healNode(int index);
  /**
   * Triggers snapshot persistence on the selected node and returns the
   * terminal snapshot outcome.
   */
  SnapshotTriggerResult triggerSnapshotOnNode(int index);
  /**
   * Triggers snapshot persistence on the current leader and returns the
   * terminal snapshot outcome.
   */
  SnapshotTriggerResult triggerSnapshotOnLeader();

  size_t size() const;
  BraftNode* nodeAt(int index) const;
  braft::StateMachine* stateMachineAt(int index) const;

 private:
  absl::Status _validateConfig() const;
  std::string _initialConf() const;
  BraftNodeConfig _nodeConfigForIndex(int index) const;

  RaftClusterHarnessConfig config_;
  StateMachineFactory stateMachineFactory_;

  std::vector<std::unique_ptr<braft::StateMachine>> stateMachines_;
  std::vector<std::unique_ptr<BraftNode>> nodes_;
  std::atomic<int> replicateDelayMs_{0};
  bool started_ = false;
};

}  // namespace lumesof::braft_utils
