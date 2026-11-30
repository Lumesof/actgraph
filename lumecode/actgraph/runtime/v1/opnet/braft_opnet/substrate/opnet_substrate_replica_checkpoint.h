#pragma once

#include <chrono>
#include <cstdint>
#include <functional>
#include <optional>
#include <stdexcept>
#include <string>

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * Prefix of the UNAVAILABLE message a checkpoint answers when braft was busy
 * with another snapshot, or published a newer one mid-checkpoint (substrate
 * design §5.3). The caller may retry.
 */
inline constexpr absl::string_view kSnapshotBusyPrefix = "SNAPSHOT_BUSY:";

/**
 * A replica checkpoint or status read that failed.
 *
 * `code()` is the status the node service answers the RPC with; its values
 * are the gRPC status codes.
 *
 * Thread safety: immutable after construction.
 */
class OpNetSubstrateCheckpointError final : public std::runtime_error {
 public:
  /**
   * Creates an error with status `code` and `message`.
   */
  OpNetSubstrateCheckpointError(
      const absl::StatusCode code,
      const std::string& message)
      : std::runtime_error(message), code_(code) {}

  /**
   * Returns the status code the failure maps to.
   */
  absl::StatusCode code() const { return code_; }

 private:
  absl::StatusCode code_;
};

/**
 * Checkpoints one substrate replica and reports its checkpoint state
 * (substrate design §5.3, §14.2). The node service's `CheckpointReplica` and
 * `GetReplicaStatus` delegate to it.
 *
 * This interface keeps the node service free of braft: the replica binary
 * passes OpNetSubstrateReplicaCheckpointer, which drives the replica's
 * BraftNode.
 *
 * Thread safety: implementations must be thread-safe.
 */
class IOpNetSubstrateReplicaCheckpointer {
 public:
  /**
   * Result of a checkpoint that succeeded.
   */
  struct CheckpointResult {
    // The index of the snapshot the checkpoint fsynced.
    int64_t snapshotIndex = 0;
    // Always true on success: the snapshot and the log tail were fsynced.
    bool fsyncComplete = false;
  };

  /**
   * The replica's checkpoint state.
   */
  struct ReplicaStatus {
    std::string nodeId;
    int64_t appliedIndex = 0;
    // The newest snapshot on disk, 0 when none.
    int64_t snapshotIndex = 0;
    // True when a checkpoint in this process fsynced the snapshot at
    // `snapshotIndex` and then the log tail.
    bool fsyncComplete = false;
    std::string claimName;
  };

  virtual ~IOpNetSubstrateReplicaCheckpointer() = default;

  /**
   * Checkpoints this replica and returns once the snapshot and the log tail
   * are durable.
   *
   * Steps (substrate design §14.2):
   * 1. With `fenceIndex` F, waits until the applied index is >= F, polling
   *    until `deadline` or until `isCancelled` returns true.
   * 2. Triggers a snapshot. It must succeed at an index >= F, or >= the
   *    applied index at the trigger without F. braft skips the save when no
   *    entry applied since its last snapshot; that counts only when the
   *    existing snapshot's index meets the same bound.
   * 3. fsyncs the published snapshot's files, its directory and the snapshot
   *    root.
   * 4. fsyncs the log tail. A failure because a log file disappeared between
   *    its listing and its fsync (errno ENOENT, a braft rename) is retried
   *    with a fresh listing, up to three attempts in total, and then answered
   *    as SNAPSHOT_BUSY; any other failure fails the checkpoint at once.
   *
   * Throws OpNetSubstrateCheckpointError:
   * - `kInvalidArgument` for an F of 0 or less;
   * - `kDeadlineExceeded` when F is not applied by `deadline`, `kCancelled`
   *   when `isCancelled` reports true first;
   * - `kFailedPrecondition` when the node is not started, braft rejects the
   *   snapshot, or the snapshot is below the bound;
   * - `kUnavailable`, message starting kSnapshotBusyPrefix, when braft
   *   refused the snapshot, published a newer one while this one was being
   *   fsynced, or kept changing its log files through three log-tail
   *   listings; a retry can succeed;
   * - `kInternal` (or the syncing call's own code) when the snapshot save or
   *   an fsync fails.
   */
  virtual CheckpointResult checkpoint(
      std::optional<int64_t> fenceIndex,
      std::chrono::system_clock::time_point deadline,
      const std::function<bool()>& isCancelled) = 0;

  /**
   * Returns the replica's checkpoint state. Read only.
   *
   * Throws OpNetSubstrateCheckpointError when the applied index or the
   * snapshot directory cannot be read.
   */
  virtual ReplicaStatus status() const = 0;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
