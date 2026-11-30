#pragma once

#include <memory>
#include <mutex>
#include <shared_mutex>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumesof::braft_utils {

/**
 * Orchestrates command replication, deterministic apply, and snapshot
 * operations for one replicated state machine instance.
 *
 * Lifecycle: long-lived service owned by callers. start() must be called
 * before submitCommand() and linearizableRead(). stop() is idempotent.
 *
 * Thread safety: public methods are thread-safe. submitCommand() allows
 * concurrent callers; lifecycle and snapshot/restore operations are
 * serialized exclusively. Reads run beside writes when the state machine's
 * read snapshots are atomic with apply
 * (IDeterministicStateMachine::readSnapshotsAreAtomicWithApply()); otherwise
 * each read excludes every write.
 */
class ReplicatedStateMachineService final {
 public:
  /**
   * Snapshot read result with local apply metadata.
   *
   * Thread safety: immutable after construction.
   */
  struct ReadSnapshotResult {
    absl::Status status = absl::OkStatus();
    std::unique_ptr<google::protobuf::Message> snapshot;
    int64_t lastAppliedIndex = AppliedIndexInfo::kUnknownIndex;
    int64_t lastAppliedTerm = AppliedIndexInfo::kUnknownTerm;
    bool hasAppliedTerm = false;
  };

  ReplicatedStateMachineService(
      IReplicatedCommandExecutor* executor,
      const ICommandCodec* commandCodec,
      const ISnapshotCodec* snapshotCodec,
      IDeterministicStateMachine* stateMachine);

  ReplicatedStateMachineService(const ReplicatedStateMachineService&) = delete;
  ReplicatedStateMachineService& operator=(
      const ReplicatedStateMachineService&) = delete;

  /**
   * Starts the underlying replicated executor.
   */
  absl::Status start();

  /**
   * Stops the underlying replicated executor.
   */
  absl::Status stop();

  /**
   * Encodes and replicates a command, then returns commit-path apply result
   * bytes wrapped in google::protobuf::BytesValue.
   *
   * Contract:
   * - submitCommand never performs local deterministic apply directly.
   * - apply results are owned by executor commit callbacks and surfaced as
   *   opaque bytes.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> submitCommand(
      const google::protobuf::Message& command);

  /**
   * Same as submitCommand(), but returns the executor's ReplicationResult:
   * the apply-result bytes together with the log index and term at which the
   * entry applied. Callers that must report where an entry landed in the log
   * (for example a fence point) use this; the index is only as precise as the
   * executor's replicateWithResult() reports it.
   */
  absl::StatusOr<ReplicationResult> submitCommandWithReplicationResult(
      const google::protobuf::Message& command);

  /**
   * Performs a linearizable read barrier and then returns a snapshot message.
   *
   * Contract:
   * - Must return kUnavailable when this replica cannot prove leader role.
   * - Must return readFence() status on barrier failure.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  linearizableRead() const;

  /**
   * Returns the local read view without requiring linearizability.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> localRead() const;

  /**
   * Performs a linearizable read barrier and returns snapshot + apply metadata.
   */
  ReadSnapshotResult linearizableReadWithMetadata() const;

  /**
   * Returns the local snapshot with apply metadata.
   */
  ReadSnapshotResult localReadWithMetadata() const;

  /**
   * Legacy snapshot read helper.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  linearizableReadSnapshot() const;

  /**
   * Legacy snapshot read helper.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> localReadSnapshot()
      const;

  /**
   * Builds and encodes the current state snapshot.
   *
   * Snapshot payload contract:
   * - Encoded snapshots are expected to carry schema revision information.
   * - Future envelope requirements include snapshot_version,
   *   last_applied_index, last_applied_term, and checksum.
   */
  absl::StatusOr<std::string> buildEncodedSnapshot() const;

  /**
   * Decodes and restores state from an encoded snapshot payload.
   */
  absl::Status restoreFromEncodedSnapshot(absl::string_view snapshotBytes);

 private:
  absl::Status _validateDependencies() const;
  absl::Status _ensureLeaderOrReturnHint() const;
  absl::Status _ensureReadyForWrite() const;
  absl::Status _ensureReadyForLocalRead() const;
  absl::Status _ensureReadyForLinearizableRead() const;
  // Holds mutex_ for a read: shared when the state machine's read snapshots
  // are atomic with apply, exclusive otherwise.
  class ReadLock;
  ReadSnapshotResult _readSnapshot(bool linearizable) const;

  IReplicatedCommandExecutor* executor_ = nullptr;
  const ICommandCodec* commandCodec_ = nullptr;
  const ISnapshotCodec* snapshotCodec_ = nullptr;
  IDeterministicStateMachine* stateMachine_ = nullptr;

  mutable std::shared_mutex mutex_;
};

}  // namespace lumesof::braft_utils
