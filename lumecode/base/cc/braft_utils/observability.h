#pragma once

#include <atomic>
#include <cstdint>

#include "absl/time/time.h"

namespace lumesof::braft_utils {

/**
 * Snapshot of braft_utils observability counters/gauges.
 */
struct BraftUtilsObservabilitySnapshot {
  enum class RoleState : int64_t {
    kUnknown = 0,
    kFollower = 1,
    kCandidate = 2,
    kLeader = 3,
  };

  int64_t roleIsLeaderGauge = 0;
  RoleState roleState = RoleState::kUnknown;
  int64_t lastAppliedIndexGauge = 0;
  int64_t lastAppliedTermGauge = 0;

  int64_t replicateLatencyMicrosTotal = 0;
  int64_t replicateLatencySampleCount = 0;
  int64_t replicateFailureCount = 0;

  int64_t applyLatencyMicrosTotal = 0;
  int64_t applyLatencySampleCount = 0;
  int64_t applyFailureCount = 0;
  int64_t decodeFailureCount = 0;

  int64_t snapshotSaveLatencyMicrosTotal = 0;
  int64_t snapshotSaveLatencySampleCount = 0;
  int64_t snapshotLoadLatencyMicrosTotal = 0;
  int64_t snapshotLoadLatencySampleCount = 0;
  int64_t snapshotFailureCount = 0;

  int64_t leadershipEventLogCount = 0;
  int64_t decodeFailureLogCount = 0;
  int64_t applyFailureLogCount = 0;
  int64_t snapshotEventLogCount = 0;
};

/**
 * Process-local registry for baseline counters and gauges used by braft_utils.
 */
class BraftUtilsObservability final {
 public:
  static BraftUtilsObservability& instance();

  void resetForTests();
  BraftUtilsObservabilitySnapshot snapshot() const;

  void setRoleGauge(bool isLeader);
  void setRoleState(BraftUtilsObservabilitySnapshot::RoleState roleState);
  void setLastApplied(int64_t logIndex, int64_t logTerm);

  void recordReplicateLatency(absl::Duration latency, bool success);
  void recordApplyLatency(absl::Duration latency, bool success);
  void recordDecodeFailure();
  void recordSnapshotSaveLatency(absl::Duration latency, bool success);
  void recordSnapshotLoadLatency(absl::Duration latency, bool success);

  void recordLeadershipEventLog();
  void recordDecodeFailureLog();
  void recordApplyFailureLog();
  void recordSnapshotEventLog();

 private:
  static int64_t _toMicros(absl::Duration duration);

  std::atomic<int64_t> roleIsLeaderGauge_ = 0;
  std::atomic<int64_t> roleStateGauge_ = 0;
  std::atomic<int64_t> lastAppliedIndexGauge_ = 0;
  std::atomic<int64_t> lastAppliedTermGauge_ = 0;

  std::atomic<int64_t> replicateLatencyMicrosTotal_ = 0;
  std::atomic<int64_t> replicateLatencySampleCount_ = 0;
  std::atomic<int64_t> replicateFailureCount_ = 0;

  std::atomic<int64_t> applyLatencyMicrosTotal_ = 0;
  std::atomic<int64_t> applyLatencySampleCount_ = 0;
  std::atomic<int64_t> applyFailureCount_ = 0;
  std::atomic<int64_t> decodeFailureCount_ = 0;

  std::atomic<int64_t> snapshotSaveLatencyMicrosTotal_ = 0;
  std::atomic<int64_t> snapshotSaveLatencySampleCount_ = 0;
  std::atomic<int64_t> snapshotLoadLatencyMicrosTotal_ = 0;
  std::atomic<int64_t> snapshotLoadLatencySampleCount_ = 0;
  std::atomic<int64_t> snapshotFailureCount_ = 0;

  std::atomic<int64_t> leadershipEventLogCount_ = 0;
  std::atomic<int64_t> decodeFailureLogCount_ = 0;
  std::atomic<int64_t> applyFailureLogCount_ = 0;
  std::atomic<int64_t> snapshotEventLogCount_ = 0;
};

}  // namespace lumesof::braft_utils
