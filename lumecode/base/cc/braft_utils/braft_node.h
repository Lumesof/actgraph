#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <braft/raft.h>
#include <brpc/server.h>

#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/file_syncer.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"

namespace lumesof::braft_utils {

class IDeterminismBreachSignal;

/**
 * Terminal outcome for an explicit snapshot trigger request.
 *
 * Thread safety: immutable after construction.
 */
enum class SnapshotOutcome {
  /**
   * Snapshot request was accepted and braft saved a snapshot: the newest
   * published snapshot is newer after the trigger than before it.
   */
  kSucceeded,
  /**
   * Snapshot request was accepted and the snapshot persistence path returned an
   * error, or (with `requestAccepted` false and an `Unavailable` status) it was
   * not issued because another trigger was in flight on the node.
   */
  kFailed,
  /**
   * Snapshot request was accepted, but braft skipped snapshot persistence
   * because there was no applied state eligible for snapshotting at trigger
   * time.
   */
  kSkippedNoAppliedState,
  /**
   * Snapshot request was accepted and completed without an error, but braft
   * saved nothing: its own applied index had not moved past its last
   * snapshot ("the gap between fsm applied index and last_snapshot_index is
   * less than 1"). braft advances that index only after the state machine's
   * on_apply returns, so this can happen even when the state machine has
   * applied entries since. The newest published snapshot is unchanged.
   */
  kSkippedUpToDate,
  /**
   * Snapshot request was rejected before braft accepted it because a required
   * precondition was not met.
   */
  kRejectedPrecondition,
};

/**
 * Result for an explicit snapshot trigger request.
 *
 * Thread safety: immutable after construction.
 */
struct SnapshotTriggerResult {
  SnapshotOutcome outcome = SnapshotOutcome::kRejectedPrecondition;
  absl::Status status = absl::FailedPreconditionError(
      "snapshot trigger precondition not satisfied");
  bool requestAccepted = false;
  int64_t appliedIndexAtTrigger = AppliedIndexInfo::kUnknownIndex;
  int64_t appliedIndexAfterCompletion = AppliedIndexInfo::kUnknownIndex;
  /**
   * The `last_included_index` of the newest snapshot braft has published on
   * this node after the trigger (the index in its `snapshot_<index>`
   * directory), whether this trigger saved it or not: the index the node's
   * snapshot covers. 0 when none is published, and `kUnknownIndex` (also 0)
   * when the snapshot storage cannot be read. Not the applied index, which
   * can be ahead of it.
   */
  int64_t snapshotIndexAfterCompletion = AppliedIndexInfo::kUnknownIndex;
};

/**
 * Runtime configuration for one braft-backed node instance.
 *
 * Thread safety: value type. Immutable after construction in normal use.
 */
struct BraftNodeConfig {
  std::string groupId;
  std::string peerId;
  std::string listenAddress;
  std::string initialConf;

  std::string logUri;
  std::string raftMetaUri;
  std::string snapshotUri;

  int electionTimeoutMs = 1000;
  int snapshotIntervalS = 3600;
  bool disableCli = true;
  int64_t maxReadinessApplyLagEntries = 1000;
  int64_t maxWriteApplyLagEntries = 5000;
  int64_t maxLocalReadApplyLagEntries = 2000;
  int64_t maxLinearizableReadApplyLagEntries = 0;
  /**
   * The entry-count snapshot trigger (BRAFT_UTILS_DESIGN.md §6.2). When
   * `applied index − newest snapshot index` reaches this many entries, a
   * background watcher calls triggerSnapshot(). 0 disables the trigger and
   * starts no watcher. braft's own timer (`snapshotIntervalS`) runs beside
   * it either way. Needs a `local://` `snapshotUri`, the only storage
   * latestSnapshotIndex() reads; with any other the trigger is off and start()
   * logs a WARNING.
   */
  int64_t snapshotEntryInterval = 0;
  /**
   * The least time, on the steady clock, between two of the watcher's
   * triggers, whatever their outcome. 0 lets it trigger on every poll that
   * finds the interval reached.
   */
  int snapshotMinSpacingS = 60;
  /** How often the watcher reads the applied and snapshot indexes. */
  int snapshotTriggerPollMs = 1000;
  /**
   * The campaign hold (BRAFT_UTILS_DESIGN.md §6.2). While this node is not
   * the leader and braft's `committed index − applied index` exceeds this
   * many entries, a background watcher lengthens its election timeout to
   * `campaignHoldElectionTimeoutMs` with clock drift 0, so a caught-up
   * follower campaigns first. It restores `electionTimeoutMs` and braft's
   * clock drift once the lag is at most this many entries, and at once when
   * the node becomes leader. The hold delays this node's campaign, never
   * forbids it. 0 disables the hold and starts no watcher. braft's applied
   * index, which the lag is measured with, advances once per apply batch, not
   * per entry: a node replaying one large batch stays held until the batch
   * ends. It never holds too little. Safe only with braft's leader lease off
   * (`--raft_enable_leader_lease`): with it on, a held node withholds its
   * vote for the longer timeout, so start() refuses the hold with the lease
   * on, and the watcher holds no node while the lease is turned on at run
   * time.
   */
  int64_t campaignHoldApplyLagEntries = 0;
  /**
   * The election timeout while held. With the hold enabled, start() refuses
   * one below minimumCampaignHoldTimeoutMs(electionTimeoutMs, braft's clock
   * drift) (campaign_hold_bounds.h).
   */
  int campaignHoldElectionTimeoutMs = 5000;
  /** How often the campaign hold watcher reads the lag and the role. */
  int campaignHoldPollMs = 100;
};

/**
 * Adapter that implements IReplicatedCommandExecutor on top of braft::Node.
 *
 * Lifecycle: create once, call start(), then use replicate/readFence and
 * leadership queries, then call stop().
 *
 * Thread safety: thread-safe for concurrent isLeader/currentLeaderAddress/
 * replicate/readFence calls after start(). start/stop must not race each other.
 */
class BraftNode final : public IBraftNode,
                        public IReplicatedCommandExecutorReadiness,
                        public IReplicatedCommandExecutorAppliedIndex,
                        public IReplicatedCommandExecutorApplyProgress,
                        public IReplicatedCommandExecutorLeadership,
                        private ILeadershipEventObserver {
 public:
  /**
   * Creates a node for `config` driving `stateMachine`.
   *
   * `fileSyncer` flushes the log tail to stable storage in syncLogTail. It is
   * not owned and must outlive the node. When null, the process-wide
   * PosixFileSyncer is used.
   */
  BraftNode(
      BraftNodeConfig config,
      braft::StateMachine* stateMachine,
      FileSyncer* fileSyncer = nullptr);
  ~BraftNode() override;

  BraftNode(const BraftNode&) = delete;
  BraftNode& operator=(const BraftNode&) = delete;

  absl::Status start() override;
  absl::Status stop() override;

  bool isLeader() const override;
  absl::StatusOr<std::string> currentLeaderAddress() const override;

  absl::Status replicate(absl::string_view commandBytes) override;
  absl::StatusOr<ReplicationResult> replicateWithResult(
      absl::string_view commandBytes) override;
  absl::Status readFence() override;
  bool isReady() const override;
  absl::Status readinessStatus() const override;
  absl::Status readinessStatusForWrite() const override;
  absl::Status readinessStatusForLocalRead() const override;
  absl::Status readinessStatusForLinearizableRead() const override;
  AppliedIndexInfo appliedIndexInfo() const override;
  AppliedIndexInfo readAtAppliedIndex(
      absl::FunctionRef<void()> read) const override;
  /**
   * braft's known applied index and commit index, from one get_status. It
   * takes the node's mutex and the log manager's and ballot box's locks, so a
   * caller should not poll it in a tight loop; the substrate's time sampler
   * reads it only when an applied fence advances (about ten times a second).
   * FailedPrecondition before start.
   */
  absl::StatusOr<ApplyProgress> applyProgress() const override;
  LeadershipStateSnapshot leadershipStateSnapshot() const override;
  int64_t currentRaftTerm() const override;
  void addLeadershipObserver(
      IReplicatedCommandExecutorLeadershipObserver* observer) override;
  void removeLeadershipObserver(
      IReplicatedCommandExecutorLeadershipObserver* observer) override;
  /**
   * Triggers snapshot persistence on this node and returns the terminal
   * outcome.
   *
   * Contract:
   * - `kSucceeded` means braft accepted the request, completed it without an
   *   error, and published a snapshot newer than the one before the trigger;
   *   `snapshotIndexAfterCompletion` is its index. When the snapshot storage
   *   cannot be read (not a `local://` URI), whether a save ran cannot be
   *   told, and a completed request is reported `kSucceeded` with
   *   `snapshotIndexAfterCompletion` unknown.
   * - `kFailed` means braft accepted the request and the snapshot persistence
   *   path returned an error, or that another call was running and this one
   *   issued nothing (`requestAccepted` false, `Unavailable`).
   * - `kSkippedNoAppliedState` means braft accepted the request but skipped
   *   snapshot persistence because nothing had applied on this node at
   *   trigger time.
   * - `kSkippedUpToDate` means braft accepted the request and completed it
   *   without an error but saved nothing, because its own applied index had
   *   not moved past its last snapshot; `snapshotIndexAfterCompletion` is the
   *   existing snapshot's index, which can be below the state machine's
   *   applied index.
   * - `kRejectedPrecondition` means the request was not issued because the node
   *   was not in a valid state to trigger snapshot.
   * A snapshot braft takes on its own timer while this call runs can be the
   * one reported.
   *
   * Calls never overlap: a call made while another is running on this node,
   * from any caller (the entry-count watcher, a hibernation checkpoint), does
   * not wait for it. It fails fast with `kFailed` and an `Unavailable` status
   * and issues no braft request; a hibernation checkpoint answers that as a
   * retryable SNAPSHOT_BUSY.
   */
  SnapshotTriggerResult triggerSnapshot();

  /**
   * Polls the entry-count snapshot watcher has completed over this object's
   * lifetime, across every start() and stop(); never reset. Stays 0 while
   * `snapshotEntryInterval` is 0 or the trigger is off. Thread-safe.
   */
  int64_t snapshotTriggerPollCount() const;

  /**
   * triggerSnapshot() calls the entry-count snapshot watcher has made over this
   * object's lifetime, across every start() and stop(); never reset. Counted
   * as each call begins, whatever its outcome. Thread-safe.
   */
  int64_t snapshotTriggerCount() const;

  /**
   * What the entry-count snapshot watcher reads on one poll.
   *
   * Thread safety: value type.
   */
  struct SnapshotTriggerInputs {
    int64_t appliedIndex = 0;
    int64_t committedIndex = 0;
    /** The newest published snapshot's index; 0 when there is none. */
    int64_t lastSnapshotIndex = 0;
    /** When this watcher last triggered; empty before its first trigger. */
    std::optional<std::chrono::steady_clock::time_point> lastTriggerAt;
    std::chrono::steady_clock::time_point now;
  };

  /**
   * The watcher's decision, with no I/O. True when all of:
   * - `appliedIndex − lastSnapshotIndex >= config.snapshotEntryInterval`
   *   (and the interval is above 0);
   * - the replica is within the readiness lag,
   *   `committedIndex − appliedIndex <= config.maxReadinessApplyLagEntries`,
   *   so a snapshot never stalls a replay;
   * - no trigger yet, or at least `config.snapshotMinSpacingS` seconds since
   *   `lastTriggerAt`.
   */
  static bool shouldTriggerSnapshot(
      const SnapshotTriggerInputs& inputs,
      const BraftNodeConfig& config);

  /**
   * True while the campaign hold has this node's election timeout lengthened
   * (BraftNodeConfig::campaignHoldApplyLagEntries). Thread-safe.
   */
  bool campaignHoldActive() const;

  /** Times the campaign hold engaged since construction. Thread-safe. */
  int64_t campaignHoldCount() const;

  /**
   * Times the campaign hold released since construction: the lag fell to the
   * threshold or the node became leader. Thread-safe.
   */
  int64_t campaignHoldReleaseCount() const;

  /**
   * Polls the campaign hold watcher has completed since construction. 0 when
   * the hold is disabled, since no watcher runs. Thread-safe.
   */
  int64_t campaignHoldPollCount() const;

  /**
   * Flushes this node's raft log and raft metadata to stable storage.
   *
   * Contract:
   * - Resolves `logUri` and `raftMetaUri` to local directories. Only the
   *   `local://` scheme is supported; any other URI returns `kUnimplemented`
   *   and syncs nothing.
   * - fsyncs every regular file in the log directory and then in the metadata
   *   directory, then fsyncs the log directory and then the metadata
   *   directory. Subdirectories are not descended into.
   * - Returns the first failure, naming the path; files after it are not
   *   synced. A file braft renames or removes between the listing and its
   *   fsync (a segment rotation while running) fails the call, and calling
   *   again lists the directory afresh.
   * - Takes none of braft's locks and does not change replication. Safe to
   *   call while the node runs, after stop(), and repeatedly.
   *
   * This is independent of braft's `raft_sync`: it is the one-off flush a
   * hibernation checkpoint and a fenced shutdown run, not a per-append fsync.
   */
  absl::Status syncLogTail();

  /**
   * Flushes the newest published snapshot to stable storage.
   *
   * After braft's snapshot `done` runs, braft renames the snapshot's metadata
   * file into place, renames `<snapshotUri>/temp` to
   * `<snapshotUri>/snapshot_<index>` and deletes the previous snapshot; it
   * fsyncs none of these. Call this after a successful triggerSnapshot() to
   * make them durable.
   *
   * Contract:
   * - Resolves `snapshotUri` to a local directory. Only the `local://` scheme
   *   is supported; any other URI returns `kUnimplemented` and syncs nothing.
   * - Picks the `snapshot_<index>` directory with the highest index. braft
   *   names each published snapshot `"snapshot_%020" PRId64`, a 20-digit
   *   zero-padded index. With none, returns `kFailedPrecondition` and syncs
   *   nothing.
   * - fsyncs every regular file in that directory, then the directory, then
   *   the `snapshotUri` root, which holds the rename and the deletion.
   * - Returns the first failure, naming the path. A snapshot braft publishes
   *   or deletes concurrently can fail the call; call it when no snapshot is
   *   in progress.
   * - Takes none of braft's locks. Safe to call while the node runs, after
   *   stop(), and repeatedly.
   */
  absl::Status syncSnapshotStorage();

  /**
   * Returns the index of the newest snapshot braft has published on this
   * node, read from storage.
   *
   * Contract:
   * - The index is that of the highest-numbered `snapshot_<index>` directory
   *   under `snapshotUri`, the one syncSnapshotStorage() syncs. It covers a
   *   snapshot this node saved and one installed from the leader.
   * - Returns 0 when braft has published no snapshot. braft log indexes start
   *   at 1, so 0 is never a snapshot's index.
   * - Only the `local://` scheme is supported; any other URI returns
   *   `kUnimplemented`. A failed listing returns `kInternal`.
   * - Read only. Takes none of braft's locks. Safe to call while the node
   *   runs, after stop(), and before start().
   */
  absl::StatusOr<int64_t> latestSnapshotIndex() const;

  const BraftNodeConfig& config() const;

 private:
  void onLeaderStart(int64_t term) override;
  void onLeaderStop(const absl::Status& status) override;
  absl::Status _validateConfig() const;
  absl::Status _readinessStatusWithMaxLagEntries(int64_t maxLagEntries) const;
  void _startSnapshotTriggerWatcher();
  void _stopSnapshotTriggerWatcher();
  void _runSnapshotTriggerWatcher();
  void _pollSnapshotTrigger();
  // latestSnapshotIndex() without its failure log, for the watcher, which
  // rate-limits its own.
  absl::StatusOr<int64_t> _readLatestSnapshotIndex() const;
  void _startCampaignHoldWatcher();
  void _stopCampaignHoldWatcher();
  void _runCampaignHoldWatcher();
  void _pollCampaignHold();

  BraftNodeConfig config_;
  braft::StateMachine* stateMachine_ = nullptr;
  FileSyncer* fileSyncer_ = nullptr;
  DeterministicStateMachineAdapter* deterministicAdapter_ = nullptr;
  const IDeterminismBreachSignal* determinismBreachSignal_ = nullptr;
  std::unique_ptr<brpc::Server> server_;
  std::unique_ptr<braft::Node> node_;
  braft::PeerId peerId_;
  bool started_ = false;
  mutable std::mutex leadershipMutex_;
  LeadershipStateSnapshot leadershipState_;
  std::unordered_set<IReplicatedCommandExecutorLeadershipObserver*>
      leadershipObservers_;

  // Held by the running triggerSnapshot(); a second call that cannot take it
  // fails fast, so at most one braft snapshot request from this class is in
  // flight.
  std::mutex snapshotTriggerMutex_;

  // The entry-count snapshot watcher. `watcherStopping_` is guarded by
  // `watcherMutex_`; `lastWatcherTriggerAt_` is touched only by the watcher
  // thread while it runs, and by start() before it launches.
  std::thread snapshotTriggerWatcher_;
  std::mutex watcherMutex_;
  std::condition_variable watcherWakeup_;
  bool watcherStopping_ = false;
  std::optional<std::chrono::steady_clock::time_point> lastWatcherTriggerAt_;
  std::atomic<int64_t> snapshotTriggerPollCount_ = 0;
  std::atomic<int64_t> snapshotTriggerCount_ = 0;

  // The campaign hold watcher, a thread of its own beside the snapshot
  // watcher. `campaignHoldStopping_` is guarded by `campaignHoldMutex_`.
  // `configuredMaxClockDriftMs_` is braft's clock drift as start() configured
  // it, which a release restores; written by start() before the watcher
  // launches.
  std::thread campaignHoldWatcher_;
  std::mutex campaignHoldMutex_;
  std::condition_variable campaignHoldWakeup_;
  bool campaignHoldStopping_ = false;
  int configuredMaxClockDriftMs_ = 0;
  std::atomic<bool> campaignHoldActive_ = false;
  std::atomic<int64_t> campaignHoldCount_ = 0;
  std::atomic<int64_t> campaignHoldReleaseCount_ = 0;
  std::atomic<int64_t> campaignHoldPollCount_ = 0;
  // Touched only by the campaign hold watcher thread.
  bool campaignHoldLeaseErrorLogged_ = false;
};

}  // namespace lumesof::braft_utils
