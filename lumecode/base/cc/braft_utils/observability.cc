#include "lumecode/base/cc/braft_utils/observability.h"

#include <cstdint>

#include "absl/time/time.h"

namespace lumesof::braft_utils {

BraftUtilsObservability& BraftUtilsObservability::instance() {
  static BraftUtilsObservability instance;
  return instance;
}

void BraftUtilsObservability::resetForTests() {
  roleIsLeaderGauge_.store(0);
  roleStateGauge_.store(
      static_cast<int64_t>(BraftUtilsObservabilitySnapshot::RoleState::kUnknown));
  lastAppliedIndexGauge_.store(0);
  lastAppliedTermGauge_.store(0);

  replicateLatencyMicrosTotal_.store(0);
  replicateLatencySampleCount_.store(0);
  replicateFailureCount_.store(0);

  applyLatencyMicrosTotal_.store(0);
  applyLatencySampleCount_.store(0);
  applyFailureCount_.store(0);
  decodeFailureCount_.store(0);

  snapshotSaveLatencyMicrosTotal_.store(0);
  snapshotSaveLatencySampleCount_.store(0);
  snapshotLoadLatencyMicrosTotal_.store(0);
  snapshotLoadLatencySampleCount_.store(0);
  snapshotFailureCount_.store(0);

  leadershipEventLogCount_.store(0);
  decodeFailureLogCount_.store(0);
  applyFailureLogCount_.store(0);
  snapshotEventLogCount_.store(0);
}

BraftUtilsObservabilitySnapshot BraftUtilsObservability::snapshot() const {
  return BraftUtilsObservabilitySnapshot{
      .roleIsLeaderGauge = roleIsLeaderGauge_.load(),
      .roleState = static_cast<BraftUtilsObservabilitySnapshot::RoleState>(
          roleStateGauge_.load()),
      .lastAppliedIndexGauge = lastAppliedIndexGauge_.load(),
      .lastAppliedTermGauge = lastAppliedTermGauge_.load(),
      .replicateLatencyMicrosTotal = replicateLatencyMicrosTotal_.load(),
      .replicateLatencySampleCount = replicateLatencySampleCount_.load(),
      .replicateFailureCount = replicateFailureCount_.load(),
      .applyLatencyMicrosTotal = applyLatencyMicrosTotal_.load(),
      .applyLatencySampleCount = applyLatencySampleCount_.load(),
      .applyFailureCount = applyFailureCount_.load(),
      .decodeFailureCount = decodeFailureCount_.load(),
      .snapshotSaveLatencyMicrosTotal = snapshotSaveLatencyMicrosTotal_.load(),
      .snapshotSaveLatencySampleCount = snapshotSaveLatencySampleCount_.load(),
      .snapshotLoadLatencyMicrosTotal = snapshotLoadLatencyMicrosTotal_.load(),
      .snapshotLoadLatencySampleCount = snapshotLoadLatencySampleCount_.load(),
      .snapshotFailureCount = snapshotFailureCount_.load(),
      .leadershipEventLogCount = leadershipEventLogCount_.load(),
      .decodeFailureLogCount = decodeFailureLogCount_.load(),
      .applyFailureLogCount = applyFailureLogCount_.load(),
      .snapshotEventLogCount = snapshotEventLogCount_.load(),
  };
}

void BraftUtilsObservability::setRoleGauge(const bool isLeader) {
  roleIsLeaderGauge_.store(isLeader ? 1 : 0);
}

void BraftUtilsObservability::setRoleState(
    const BraftUtilsObservabilitySnapshot::RoleState roleState) {
  roleStateGauge_.store(static_cast<int64_t>(roleState));
}

void BraftUtilsObservability::setLastApplied(
    const int64_t logIndex,
    const int64_t logTerm) {
  lastAppliedIndexGauge_.store(logIndex);
  lastAppliedTermGauge_.store(logTerm);
}

void BraftUtilsObservability::recordReplicateLatency(
    const absl::Duration latency,
    const bool success) {
  replicateLatencyMicrosTotal_.fetch_add(_toMicros(latency));
  replicateLatencySampleCount_.fetch_add(1);
  if (!success) {
    replicateFailureCount_.fetch_add(1);
  }
}

void BraftUtilsObservability::recordApplyLatency(
    const absl::Duration latency,
    const bool success) {
  applyLatencyMicrosTotal_.fetch_add(_toMicros(latency));
  applyLatencySampleCount_.fetch_add(1);
  if (!success) {
    applyFailureCount_.fetch_add(1);
  }
}

void BraftUtilsObservability::recordDecodeFailure() {
  decodeFailureCount_.fetch_add(1);
}

void BraftUtilsObservability::recordSnapshotSaveLatency(
    const absl::Duration latency,
    const bool success) {
  snapshotSaveLatencyMicrosTotal_.fetch_add(_toMicros(latency));
  snapshotSaveLatencySampleCount_.fetch_add(1);
  if (!success) {
    snapshotFailureCount_.fetch_add(1);
  }
}

void BraftUtilsObservability::recordSnapshotLoadLatency(
    const absl::Duration latency,
    const bool success) {
  snapshotLoadLatencyMicrosTotal_.fetch_add(_toMicros(latency));
  snapshotLoadLatencySampleCount_.fetch_add(1);
  if (!success) {
    snapshotFailureCount_.fetch_add(1);
  }
}

void BraftUtilsObservability::recordLeadershipEventLog() {
  leadershipEventLogCount_.fetch_add(1);
}

void BraftUtilsObservability::recordDecodeFailureLog() {
  decodeFailureLogCount_.fetch_add(1);
}

void BraftUtilsObservability::recordApplyFailureLog() {
  applyFailureLogCount_.fetch_add(1);
}

void BraftUtilsObservability::recordSnapshotEventLog() {
  snapshotEventLogCount_.fetch_add(1);
}

int64_t BraftUtilsObservability::_toMicros(const absl::Duration duration) {
  const int64_t micros = absl::ToInt64Microseconds(duration);
  return micros < 0 ? 0 : micros;
}

}  // namespace lumesof::braft_utils
