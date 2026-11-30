#include "lumecode/base/cc/braft_utils/replicated_state_machine_service.h"

#include <chrono>
#include <memory>
#include <string>
#include <utility>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include <google/protobuf/message.h>
#include <google/protobuf/wrappers.pb.h>

#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"

namespace lumesof::braft_utils {

ReplicatedStateMachineService::ReplicatedStateMachineService(
    IReplicatedCommandExecutor* executor,
    const ICommandCodec* commandCodec,
    const ISnapshotCodec* snapshotCodec,
    IDeterministicStateMachine* stateMachine)
    : executor_(executor),
      commandCodec_(commandCodec),
      snapshotCodec_(snapshotCodec),
      stateMachine_(stateMachine) {}

absl::Status ReplicatedStateMachineService::start() {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    return validationStatus;
  }
  return executor_->start();
}

absl::Status ReplicatedStateMachineService::stop() {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    return validationStatus;
  }
  return executor_->stop();
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
ReplicatedStateMachineService::submitCommand(
    const google::protobuf::Message& command) {
  absl::StatusOr<ReplicationResult> replicationResult =
      submitCommandWithReplicationResult(command);
  if (!replicationResult.ok()) {
    return replicationResult.status();
  }

  auto applyResultBytes = std::make_unique<google::protobuf::BytesValue>();
  applyResultBytes->set_value(std::move(replicationResult->applyResultBytes));
  return applyResultBytes;
}

absl::StatusOr<ReplicationResult>
ReplicatedStateMachineService::submitCommandWithReplicationResult(
    const google::protobuf::Message& command) {
  const auto lockRequestedAt = std::chrono::steady_clock::now();
  std::shared_lock<std::shared_mutex> lock(mutex_);
  LeaderStartLatencyStats::instance().recordWriteLockWait(
      std::chrono::steady_clock::now() - lockRequestedAt);
  absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  absl::Status readinessStatus = _ensureReadyForWrite();
  if (!readinessStatus.ok()) {
    return readinessStatus;
  }

  absl::Status leaderStatus = _ensureLeaderOrReturnHint();
  if (!leaderStatus.ok()) {
    return leaderStatus;
  }

  absl::StatusOr<std::string> encodedCommand =
      commandCodec_->encodeCommand(command);
  if (!encodedCommand.ok()) {
    return absl::Status(
        encodedCommand.status().code(),
        absl::StrFormat(
            "encodeCommand failed: %s",
            encodedCommand.status().message()));
  }

  absl::StatusOr<ReplicationResult> replicationResult =
      executor_->replicateWithResult(*encodedCommand);
  if (!replicationResult.ok()) {
    return absl::Status(
        replicationResult.status().code(),
        absl::StrFormat(
            "replicateWithResult failed: %s",
            replicationResult.status().message()));
  }
  return replicationResult;
}

class ReplicatedStateMachineService::ReadLock final {
 public:
  ReadLock(std::shared_mutex* mutex, const bool shared)
      : shared_(*mutex, std::defer_lock), exclusive_(*mutex, std::defer_lock) {
    if (shared) {
      shared_.lock();
    } else {
      exclusive_.lock();
    }
  }

 private:
  std::shared_lock<std::shared_mutex> shared_;
  std::unique_lock<std::shared_mutex> exclusive_;
};

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
ReplicatedStateMachineService::linearizableRead() const {
  ReadSnapshotResult result = linearizableReadWithMetadata();
  if (!result.status.ok()) {
    return result.status;
  }
  return std::move(result.snapshot);
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
ReplicatedStateMachineService::localRead() const {
  ReadSnapshotResult result = localReadWithMetadata();
  if (!result.status.ok()) {
    return result.status;
  }
  return std::move(result.snapshot);
}

ReplicatedStateMachineService::ReadSnapshotResult
ReplicatedStateMachineService::linearizableReadWithMetadata() const {
  return _readSnapshot(/*linearizable=*/true);
}

ReplicatedStateMachineService::ReadSnapshotResult
ReplicatedStateMachineService::localReadWithMetadata() const {
  return _readSnapshot(/*linearizable=*/false);
}

ReplicatedStateMachineService::ReadSnapshotResult
ReplicatedStateMachineService::_readSnapshot(const bool linearizable) const {
  // Shared when the state machine builds a read snapshot atomically with
  // apply: the snapshot is then the state between two entries whatever the
  // writers do, so excluding them only makes writes wait. On the leader a
  // write holds mutex_ shared for its whole commit, so an exclusive read
  // waits for every in-flight proposal and stalls every new one meanwhile.
  //
  // A write returns only after it has applied (replicateWithResult waits for
  // the apply), so every write that completed before this read began is in
  // the state the snapshot copies; a write still in flight is concurrent with
  // the read and may be ordered either side.
  //
  // Leadership and the read fence are not enough on a leader that has not
  // yet applied its term's first entry: entries the previous leader
  // committed and acknowledged may not be applied here. The exclusive lock
  // used to cover part of that window by waiting for in-flight writes, whose
  // completion implies those entries applied; under the shared lock it does
  // not. A caller that needs a linearizable read on a new leader checks that
  // the leader has applied its term's first entry first (the OpNet substrate
  // adapter's _ensureLeaderAppliedThroughTerm); the executor's leadership
  // state, not is_leader(), says when it has.
  const auto lockRequestedAt = std::chrono::steady_clock::now();
  const ReadLock lock(
      &mutex_,
      stateMachine_ != nullptr &&
          stateMachine_->readSnapshotsAreAtomicWithApply());
  const auto lockAcquiredAt = std::chrono::steady_clock::now();
  ReadSnapshotResult result;
  const absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    result.status = validationStatus;
    return result;
  }
  if (linearizable) {
    const absl::Status readinessStatus = _ensureReadyForLinearizableRead();
    if (!readinessStatus.ok()) {
      result.status = readinessStatus;
      return result;
    }
    const absl::Status leaderStatus = _ensureLeaderOrReturnHint();
    if (!leaderStatus.ok()) {
      result.status = leaderStatus;
      return result;
    }
    const absl::Status readFenceStatus = executor_->readFence();
    if (!readFenceStatus.ok()) {
      result.status = readFenceStatus;
      return result;
    }
  } else {
    const absl::Status readinessStatus = _ensureReadyForLocalRead();
    if (!readinessStatus.ok()) {
      result.status = readinessStatus;
      return result;
    }
  }

  const auto buildStartedAt = std::chrono::steady_clock::now();
  // The snapshot is built inside readAtAppliedIndex, so the index beside it
  // names the entry the snapshot ends at even while writes apply.
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      absl::InternalError("read snapshot was not built");
  const auto buildSnapshot = [this, &snapshot]() {
    snapshot = stateMachine_->buildReadSnapshot();
  };
  auto* appliedIndex =
      dynamic_cast<const IReplicatedCommandExecutorAppliedIndex*>(executor_);
  AppliedIndexInfo info;
  if (appliedIndex != nullptr) {
    info = appliedIndex->readAtAppliedIndex(buildSnapshot);
  } else {
    buildSnapshot();
  }
  LeaderStartLatencyStats::instance().recordRead(
      linearizable ? LeaderStartLatencyStats::ReadKind::kLinearizableSnapshot
                   : LeaderStartLatencyStats::ReadKind::kLocalSnapshot,
      lockAcquiredAt - lockRequestedAt,
      std::chrono::steady_clock::now() - buildStartedAt);
  if (!snapshot.ok()) {
    result.status = snapshot.status();
    return result;
  }
  result.snapshot = std::move(snapshot.value());
  if (appliedIndex != nullptr && info.status.ok()) {
    result.lastAppliedIndex = info.lastAppliedIndex;
    result.lastAppliedTerm = info.lastAppliedTerm;
    result.hasAppliedTerm = info.hasAppliedTerm;
  }

  return result;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
ReplicatedStateMachineService::linearizableReadSnapshot() const {
  return linearizableRead();
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
ReplicatedStateMachineService::localReadSnapshot() const {
  return localRead();
}

absl::StatusOr<std::string> ReplicatedStateMachineService::buildEncodedSnapshot()
    const {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine_->buildSnapshot();
  if (!snapshot.ok()) {
    return snapshot.status();
  }
  return snapshotCodec_->encodeSnapshot(*snapshot->get());
}

absl::Status ReplicatedStateMachineService::restoreFromEncodedSnapshot(
    const absl::string_view snapshotBytes) {
  std::unique_lock<std::shared_mutex> lock(mutex_);
  absl::Status validationStatus = _validateDependencies();
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedSnapshot =
      snapshotCodec_->decodeSnapshot(snapshotBytes);
  if (!decodedSnapshot.ok()) {
    return decodedSnapshot.status();
  }
  return stateMachine_->restoreSnapshot(*decodedSnapshot->get());
}

absl::Status ReplicatedStateMachineService::_validateDependencies() const {
  if (executor_ == nullptr) {
    return absl::FailedPreconditionError("executor must be provided");
  }
  if (commandCodec_ == nullptr) {
    return absl::FailedPreconditionError("commandCodec must be provided");
  }
  if (snapshotCodec_ == nullptr) {
    return absl::FailedPreconditionError("snapshotCodec must be provided");
  }
  if (stateMachine_ == nullptr) {
    return absl::FailedPreconditionError("stateMachine must be provided");
  }
  return absl::OkStatus();
}

absl::Status ReplicatedStateMachineService::_ensureLeaderOrReturnHint() const {
  if (executor_->isLeader()) {
    return absl::OkStatus();
  }

  absl::StatusOr<std::string> leaderAddress = executor_->currentLeaderAddress();
  if (leaderAddress.ok()) {
    return absl::UnavailableError(
        absl::StrFormat("write requires leader; current leader=%s", *leaderAddress));
  }
  return absl::UnavailableError("write requires leader");
}

absl::Status ReplicatedStateMachineService::_ensureReadyForWrite() const {
  auto* readiness =
      dynamic_cast<const IReplicatedCommandExecutorReadiness*>(executor_);
  if (readiness == nullptr) {
    return absl::OkStatus();
  }
  return readiness->readinessStatusForWrite();
}

absl::Status ReplicatedStateMachineService::_ensureReadyForLocalRead() const {
  auto* readiness =
      dynamic_cast<const IReplicatedCommandExecutorReadiness*>(executor_);
  if (readiness == nullptr) {
    return absl::OkStatus();
  }
  return readiness->readinessStatusForLocalRead();
}

absl::Status ReplicatedStateMachineService::_ensureReadyForLinearizableRead()
    const {
  auto* readiness =
      dynamic_cast<const IReplicatedCommandExecutorReadiness*>(executor_);
  if (readiness == nullptr) {
    return absl::OkStatus();
  }
  return readiness->readinessStatusForLinearizableRead();
}

}  // namespace lumesof::braft_utils
