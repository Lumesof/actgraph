#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <mutex>
#include <optional>
#include <string>

#include "absl/strings/string_view.h"

#include "lumecode/base/cc/braft_utils/braft_node.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpoint.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * fsyncs the replica's raft log tail with BraftNode::syncLogTail(), the step
 * a checkpoint and the fenced shutdown share (substrate design §14.2).
 *
 * A file that disappears between syncLogTail's listing and its fsync (errno
 * ENOENT: braft renamed `log_meta.tmp` into place, a dropped segment to
 * `<segment>.tmp`, or a full segment to its closed name) is retried with a
 * fresh listing, up to three attempts in total. If the third still hits
 * ENOENT, throws OpNetSubstrateCheckpointError `kUnavailable` with a message
 * starting kSnapshotBusyPrefix, so the caller retries the whole checkpoint.
 * Any other failure throws at once with syncLogTail's code: a second fsync on
 * a fresh descriptor can report success for data an EIO lost.
 *
 * `raftNode` must not be null; `nodeId` only labels the log lines. Safe to
 * call from any thread, while the node runs or after it stopped.
 */
void syncReplicaLogTail(
    lumesof::braft_utils::BraftNode* raftNode,
    absl::string_view nodeId);

/**
 * Checkpoints one substrate replica through its BraftNode and reports its
 * checkpoint state (substrate design §5.3, §14.2).
 *
 * A checkpoint waits until the replica has applied the fence index F, when one
 * is given; takes a snapshot at an index >= F (at the current applied index
 * without F); fsyncs the published snapshot (BraftNode::syncSnapshotStorage)
 * and then the raft log tail (BraftNode::syncLogTail); and only then returns.
 * The snapshot's index is read from disk (BraftNode::latestSnapshotIndex). The
 * status read reports whether the newest snapshot on disk is one a checkpoint
 * in this process fsynced, so an ordinary snapshot (braft's interval
 * snapshot) is never mistaken for a checkpoint.
 *
 * Lifecycle: construct once per replica process with the replica's BraftNode,
 * which must outlive this object.
 *
 * Thread safety: thread-safe. Checkpoints are serialized with each other; the
 * status read takes no lock and may run during a checkpoint.
 */
class OpNetSubstrateReplicaCheckpointer final
    : public IOpNetSubstrateReplicaCheckpointer {
 public:
  /**
   * Creates a checkpointer for the replica served by `raftNode`.
   *
   * `raftNode` is not owned, must not be null and must outlive this object.
   * `nodeId` and `claimName` are reported verbatim by status(); `claimName`
   * is the replica's PersistentVolumeClaim, empty when it has none.
   */
  OpNetSubstrateReplicaCheckpointer(
      lumesof::braft_utils::BraftNode* raftNode,
      std::string nodeId,
      std::string claimName);

  OpNetSubstrateReplicaCheckpointer(const OpNetSubstrateReplicaCheckpointer&) =
      delete;
  OpNetSubstrateReplicaCheckpointer& operator=(
      const OpNetSubstrateReplicaCheckpointer&) = delete;

  /** From IOpNetSubstrateReplicaCheckpointer interface. */
  CheckpointResult checkpoint(
      std::optional<int64_t> fenceIndex,
      std::chrono::system_clock::time_point deadline,
      const std::function<bool()>& isCancelled) override;

  /** From IOpNetSubstrateReplicaCheckpointer interface. */
  ReplicaStatus status() const override;

 private:
  void _awaitAppliedIndex(
      int64_t fenceIndex,
      std::chrono::system_clock::time_point deadline,
      const std::function<bool()>& isCancelled) const;
  int64_t _appliedIndex() const;
  int64_t _latestSnapshotIndex() const;

  lumesof::braft_utils::BraftNode* raftNode_ = nullptr;
  const std::string nodeId_;
  const std::string claimName_;
  std::mutex checkpointMutex_;
  // The snapshot index whose checkpoint completed its log-tail sync in this
  // process; 0 before the first.
  std::atomic<int64_t> fsyncedSnapshotIndex_{0};
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
