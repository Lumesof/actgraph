#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpointer.h"

#include <cerrno>
#include <algorithm>
#include <thread>
#include <utility>

#include "absl/log/absl_check.h"
#include "absl/log/absl_log.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using lumesof::braft_utils::AppliedIndexInfo;
using lumesof::braft_utils::SnapshotOutcome;
using lumesof::braft_utils::SnapshotTriggerResult;

// How often a checkpoint re-reads the applied index while it waits for F.
// Fixed: it only bounds how late after F applies the wait notices, and the
// wait itself is bounded by the RPC deadline.
constexpr std::chrono::milliseconds kAppliedIndexPollInterval(5);

// Log-tail sync attempts in total, each with a fresh listing, when a file
// vanished between a listing and its fsync (substrate design §14.2). braft's
// log storage (braft/log.cpp) renames files on its disk thread: after a
// snapshot, SegmentLogStorage::truncate_prefix writes `log_meta` through
// `log_meta.tmp` (ProtoBufFile::save) and Segment::unlink renames each dropped
// segment to `<segment>.tmp` before deleting it; Segment::close renames a full
// in-progress segment to its closed name. truncate_prefix returns early when
// there is nothing to drop, so not every snapshot sets these off, but one
// retry is not always enough. After the last attempt the checkpoint answers
// SNAPSHOT_BUSY and the caller retries it whole.
constexpr int kLogTailSyncAttempts = 3;

// True when `status` is a sync that failed because the file was gone: braft
// renamed or removed a log segment after syncLogTail listed it. The FileSyncer
// reports errno in its message (PosixFileSyncer: "... failed: errno=%d (%s)").
// Any other failure, EIO above all, is not retried: a second fsync on a fresh
// descriptor can report success for data the first one lost.
bool _isVanishedFileFailure(const absl::Status& status) {
  return absl::StrContains(status.message(), absl::StrCat("errno=", ENOENT, " "));
}

const char* _snapshotOutcomeName(const SnapshotOutcome outcome) {
  switch (outcome) {
    case SnapshotOutcome::kSucceeded:
      return "succeeded";
    case SnapshotOutcome::kFailed:
      return "failed";
    case SnapshotOutcome::kSkippedNoAppliedState:
      return "skipped_no_applied_state";
    case SnapshotOutcome::kSkippedUpToDate:
      return "skipped_up_to_date";
    case SnapshotOutcome::kRejectedPrecondition:
      return "rejected_precondition";
  }
  return "unknown";
}

}  // namespace

OpNetSubstrateReplicaCheckpointer::OpNetSubstrateReplicaCheckpointer(
    lumesof::braft_utils::BraftNode* raftNode,
    std::string nodeId,
    std::string claimName)
    : raftNode_(raftNode),
      nodeId_(std::move(nodeId)),
      claimName_(std::move(claimName)) {
  ABSL_CHECK(raftNode_ != nullptr) << "raftNode must be provided";
}

OpNetSubstrateReplicaCheckpointer::CheckpointResult
OpNetSubstrateReplicaCheckpointer::checkpoint(
    const std::optional<int64_t> fenceIndex,
    const std::chrono::system_clock::time_point deadline,
    const std::function<bool()>& isCancelled) {
  if (fenceIndex.has_value() && *fenceIndex <= 0) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] refused node_id="
                      << nodeId_ << " fence_index=" << *fenceIndex
                      << ": not a log index";
    throw OpNetSubstrateCheckpointError(
        absl::StatusCode::kInvalidArgument,
        absl::StrCat("fence_index must be a log index, got ", *fenceIndex));
  }
  std::lock_guard<std::mutex> lock(checkpointMutex_);
  ABSL_LOG(INFO) << "[opnet-substrate][checkpoint] started node_id=" << nodeId_
                 << " fence_index="
                 << (fenceIndex.has_value() ? absl::StrCat(*fenceIndex)
                                            : std::string("none"));

  // Step 1: the snapshot must cover F, so F must have applied here first.
  if (fenceIndex.has_value()) {
    _awaitAppliedIndex(*fenceIndex, deadline, isCancelled);
  }

  // Step 2.
  const SnapshotTriggerResult snapshot = raftNode_->triggerSnapshot();
  const int64_t requiredIndex =
      fenceIndex.value_or(snapshot.appliedIndexAtTrigger);
  ABSL_LOG(INFO) << "[opnet-substrate][checkpoint] snapshot node_id=" << nodeId_
                 << " outcome=" << _snapshotOutcomeName(snapshot.outcome)
                 << " applied_at_trigger=" << snapshot.appliedIndexAtTrigger
                 << " applied_after=" << snapshot.appliedIndexAfterCompletion
                 << " required_index=" << requiredIndex;
  switch (snapshot.outcome) {
    // braft saved nothing new: its existing snapshot stands for this
    // checkpoint only if it meets the bound, which the published index check
    // below decides, as it does after a save.
    case SnapshotOutcome::kSkippedUpToDate:
    case SnapshotOutcome::kSucceeded:
      if (snapshot.appliedIndexAfterCompletion < requiredIndex) {
        ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] failed node_id="
                          << nodeId_ << ": applied index "
                          << snapshot.appliedIndexAfterCompletion
                          << " after the snapshot is below " << requiredIndex;
        throw OpNetSubstrateCheckpointError(
            absl::StatusCode::kFailedPrecondition,
            absl::StrCat(
                "applied index ",
                snapshot.appliedIndexAfterCompletion,
                " after the snapshot is below the required index ",
                requiredIndex));
      }
      break;
    case SnapshotOutcome::kSkippedNoAppliedState:
      // Nothing has applied on this replica yet, so braft saved nothing. The
      // index check below refuses it: there is no snapshot at the bound.
      ABSL_LOG(INFO) << "[opnet-substrate][checkpoint] nothing applied yet "
                        "node_id="
                     << nodeId_ << "; braft saved no snapshot";
      break;
    case SnapshotOutcome::kRejectedPrecondition:
      ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] failed node_id="
                        << nodeId_ << ": snapshot rejected: " << snapshot.status;
      throw OpNetSubstrateCheckpointError(
          absl::StatusCode::kFailedPrecondition,
          absl::StrCat("snapshot rejected: ", snapshot.status.ToString()));
    case SnapshotOutcome::kFailed:
      if (snapshot.status.code() == absl::StatusCode::kUnavailable) {
        // The snapshot was not taken: BraftNode::triggerSnapshot() failed fast
        // because another trigger (the entry-count watcher's) was running on
        // this node, or braft refused it, busy saving or loading another
        // (EBUSY, EAGAIN), stopped (EPERM) or shutting down. Nothing is wrong
        // with this replica's storage, and a later checkpoint can succeed.
        ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] busy node_id="
                          << nodeId_ << ": " << snapshot.status;
        throw OpNetSubstrateCheckpointError(
            absl::StatusCode::kUnavailable,
            absl::StrCat(
                kSnapshotBusyPrefix,
                " the replica cannot take a snapshot now (busy or stopping); "
                "retry: ",
                snapshot.status.message()));
      }
      ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] failed node_id="
                        << nodeId_ << ": snapshot failed: " << snapshot.status;
      throw OpNetSubstrateCheckpointError(
          absl::StatusCode::kInternal,
          absl::StrCat("snapshot failed: ", snapshot.status.ToString()));
  }

  // braft publishes the snapshot as `snapshot_<index>`; that index, not the
  // applied index around the trigger, is what the checkpoint holds. When
  // braft saved nothing because nothing applied since its last snapshot, that
  // existing snapshot stands for this checkpoint only if it meets the bound.
  const int64_t snapshotIndex = _latestSnapshotIndex();
  if (snapshotIndex <= 0 || snapshotIndex < requiredIndex) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] failed node_id="
                      << nodeId_ << ": snapshot index " << snapshotIndex
                      << " is below the required index " << requiredIndex;
    throw OpNetSubstrateCheckpointError(
        absl::StatusCode::kFailedPrecondition,
        absl::StrCat(
            "snapshot index ",
            snapshotIndex,
            " is below the required index ",
            requiredIndex));
  }

  // Step 3: braft's renames that published the snapshot.
  const absl::Status snapshotSync = raftNode_->syncSnapshotStorage();
  // syncSnapshotStorage fsyncs whichever snapshot is newest when it lists the
  // directory. If braft published a newer one since the index was read, the
  // directory synced may not be the one this checkpoint reports, and a
  // failure may be braft deleting the older one under the sync.
  const int64_t syncedSnapshotIndex = _latestSnapshotIndex();
  if (syncedSnapshotIndex == snapshotIndex && !snapshotSync.ok()) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] failed node_id="
                      << nodeId_ << ": snapshot fsync: " << snapshotSync;
    throw OpNetSubstrateCheckpointError(
        snapshotSync.code(),
        absl::StrCat("snapshot fsync failed: ", snapshotSync.message()));
  }
  if (syncedSnapshotIndex != snapshotIndex) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] busy node_id="
                      << nodeId_ << ": snapshot " << syncedSnapshotIndex
                      << " was published while snapshot " << snapshotIndex
                      << " was being fsynced; sync_status=" << snapshotSync;
    throw OpNetSubstrateCheckpointError(
        absl::StatusCode::kUnavailable,
        absl::StrCat(
            kSnapshotBusyPrefix,
            " snapshot ",
            syncedSnapshotIndex,
            " was published while snapshot ",
            snapshotIndex,
            " was being fsynced, retry"));
  }

  // Step 4, then step 5: answer.
  syncReplicaLogTail(raftNode_, nodeId_);
  fsyncedSnapshotIndex_.store(snapshotIndex, std::memory_order_release);
  ABSL_LOG(INFO) << "[opnet-substrate][checkpoint] complete node_id=" << nodeId_
                 << " snapshot_index=" << snapshotIndex;
  return CheckpointResult{.snapshotIndex = snapshotIndex, .fsyncComplete = true};
}

OpNetSubstrateReplicaCheckpointer::ReplicaStatus
OpNetSubstrateReplicaCheckpointer::status() const {
  const int64_t appliedIndex = _appliedIndex();
  const int64_t snapshotIndex = _latestSnapshotIndex();
  return ReplicaStatus{
      .nodeId = nodeId_,
      .appliedIndex = appliedIndex,
      .snapshotIndex = snapshotIndex,
      .fsyncComplete =
          snapshotIndex > 0 &&
          fsyncedSnapshotIndex_.load(std::memory_order_acquire) ==
              snapshotIndex,
      .claimName = claimName_,
  };
}

void OpNetSubstrateReplicaCheckpointer::_awaitAppliedIndex(
    const int64_t fenceIndex,
    const std::chrono::system_clock::time_point deadline,
    const std::function<bool()>& isCancelled) const {
  while (true) {
    const int64_t appliedIndex = _appliedIndex();
    if (appliedIndex >= fenceIndex) {
      ABSL_LOG(INFO) << "[opnet-substrate][checkpoint] fence applied node_id="
                     << nodeId_ << " applied_index=" << appliedIndex
                     << " fence_index=" << fenceIndex;
      return;
    }
    if (isCancelled && isCancelled()) {
      ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] cancelled node_id="
                        << nodeId_ << " waiting for fence_index=" << fenceIndex
                        << " applied_index=" << appliedIndex;
      throw OpNetSubstrateCheckpointError(
          absl::StatusCode::kCancelled,
          absl::StrCat(
              "cancelled while waiting for fence index ", fenceIndex));
    }
    const auto now = std::chrono::system_clock::now();
    if (now >= deadline) {
      ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] deadline exceeded "
                           "node_id="
                        << nodeId_ << " fence_index=" << fenceIndex
                        << " applied_index=" << appliedIndex;
      throw OpNetSubstrateCheckpointError(
          absl::StatusCode::kDeadlineExceeded,
          absl::StrCat(
              "applied index ",
              appliedIndex,
              " did not reach fence index ",
              fenceIndex,
              " by the deadline"));
    }
    std::this_thread::sleep_for(std::min<std::chrono::nanoseconds>(
        kAppliedIndexPollInterval, deadline - now));
  }
}

int64_t OpNetSubstrateReplicaCheckpointer::_appliedIndex() const {
  const AppliedIndexInfo info = raftNode_->appliedIndexInfo();
  if (!info.status.ok()) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] applied index "
                         "unreadable node_id="
                      << nodeId_ << ": " << info.status;
    throw OpNetSubstrateCheckpointError(
        absl::StatusCode::kFailedPrecondition,
        absl::StrCat("applied index unreadable: ", info.status.message()));
  }
  return info.lastAppliedIndex;
}

int64_t OpNetSubstrateReplicaCheckpointer::_latestSnapshotIndex() const {
  const absl::StatusOr<int64_t> index = raftNode_->latestSnapshotIndex();
  if (!index.ok()) {
    ABSL_LOG(WARNING) << "[opnet-substrate][checkpoint] snapshot index "
                         "unreadable node_id="
                      << nodeId_ << ": " << index.status();
    throw OpNetSubstrateCheckpointError(
        index.status().code(),
        absl::StrCat("snapshot index unreadable: ", index.status().message()));
  }
  return *index;
}

void syncReplicaLogTail(
    lumesof::braft_utils::BraftNode* raftNode,
    const absl::string_view nodeId) {
  for (int attempt = 1;; ++attempt) {
    const absl::Status status = raftNode->syncLogTail();
    if (status.ok()) {
      return;
    }
    if (_isVanishedFileFailure(status)) {
      if (attempt < kLogTailSyncAttempts) {
        ABSL_LOG(WARNING) << "[opnet-substrate][log-tail] sync lost a file to "
                             "a braft rename; retrying node_id="
                          << nodeId << " attempt=" << attempt << ": "
                          << status;
        continue;
      }
      ABSL_LOG(WARNING) << "[opnet-substrate][log-tail] log files kept "
                           "changing; busy node_id="
                        << nodeId << " attempts=" << attempt << ": " << status;
      throw OpNetSubstrateCheckpointError(
          absl::StatusCode::kUnavailable,
          absl::StrCat(
              kSnapshotBusyPrefix,
              " log files kept changing during the log-tail sync, retry: ",
              status.message()));
    }
    ABSL_LOG(WARNING) << "[opnet-substrate][log-tail] sync failed node_id="
                      << nodeId << " attempt=" << attempt << ": " << status;
    throw OpNetSubstrateCheckpointError(
        status.code(),
        absl::StrCat("log tail fsync failed: ", status.message()));
  }
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
