#pragma once

#include <cstdint>
#include <string>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {

/**
 * Result payload for write submission through raft commit path.
 *
 * Thread safety: immutable after construction.
 */
struct ReplicationResult {
  std::string applyResultBytes;
  int64_t logIndex = 0;
  int64_t logTerm = 0;
};

/**
 * Local apply index metadata for read staleness introspection.
 *
 * Thread safety: immutable after construction.
 */
struct AppliedIndexInfo {
  static constexpr int64_t kUnknownIndex = 0;
  static constexpr int64_t kUnknownTerm = 0;

  absl::Status status = absl::OkStatus();
  int64_t lastAppliedIndex = kUnknownIndex;
  int64_t lastAppliedTerm = kUnknownTerm;
  bool hasAppliedTerm = false;
};

/**
 * Local leadership snapshot exposed by executors that can publish authoritative
 * leader start/stop transitions.
 *
 * Thread safety: immutable after construction.
 */
struct LeadershipStateSnapshot {
  bool isLeader = false;
  int64_t term = 0;
  uint64_t leaderEpoch = 0;
};

/**
 * Observer for authoritative leadership transitions emitted by executors.
 *
 * Lifecycle:
 * - Register with IReplicatedCommandExecutorLeadership::addLeadershipObserver.
 * - The observer must remain valid until removeLeadershipObserver returns.
 *
 * Thread safety:
 * - Implementations must tolerate concurrent callbacks with executor methods.
 * - Callbacks are synchronous and must return promptly.
 */
class IReplicatedCommandExecutorLeadershipObserver {
 public:
  virtual ~IReplicatedCommandExecutorLeadershipObserver() = default;

  /**
   * Called when the local executor becomes leader for a new epoch.
   */
  virtual void onLeaderStart(const LeadershipStateSnapshot& snapshot) = 0;

  /**
   * Called when the local executor loses leadership for an existing epoch.
   */
  virtual void onLeaderStop(
      const LeadershipStateSnapshot& snapshot,
      const absl::Status& status) = 0;
};

/**
 * Replicated-command execution interface used by higher-level service wrappers.
 *
 * Lifecycle: implementations own raft runtime state and are started/stopped by
 * service lifecycle controllers.
 *
 * Thread safety: implementations must be thread-safe for concurrent reads and
 * write submissions.
 */
class IReplicatedCommandExecutor {
 public:
  virtual ~IReplicatedCommandExecutor() = default;

  /**
   * Starts the executor runtime.
   */
  virtual absl::Status start() = 0;

  /**
   * Stops the executor runtime.
   */
  virtual absl::Status stop() = 0;

  /**
   * Returns true when this executor currently owns leadership.
   */
  virtual bool isLeader() const = 0;

  /**
   * Returns current leader target when known.
   */
  virtual absl::StatusOr<std::string> currentLeaderAddress() const = 0;

  /**
   * Replicates command bytes through raft commit path.
   *
   * Contract:
   * - Success means the command is durably committed and accepted by the local
   *   raft state machine apply path.
   * - Implementations may expose richer apply-result payloads via additional
   *   APIs, but this baseline API is status-only.
   * - Implementations must reject non-leader writes with kUnavailable.
   * - Implementations must return kAborted when local submission has already
   *   happened but leadership changes before the caller can distinguish whether
   *   the command committed, since retrying that outcome is not safe without
   *   command-level deduplication.
   */
  virtual absl::Status replicate(absl::string_view commandBytes) = 0;

  /**
   * Replicates command bytes and returns optional commit/apply metadata.
   *
   * Default behavior:
   * - Calls status-only replicate().
   * - Returns an empty payload on success.
   *
   * Implementations that can surface commit-path apply-result payloads should
   * override this method.
   */
  virtual absl::StatusOr<ReplicationResult> replicateWithResult(
      const absl::string_view commandBytes) {
    const absl::Status status = replicate(commandBytes);
    if (!status.ok()) {
      return status;
    }
    return ReplicationResult{};
  }

  /**
   * Waits until this replica has applied through the commit index it saw
   * when the fence began (the read point).
   *
   * Contract:
   * - Success means subsequent local reads observe at least every commit
   *   visible here when the fence began. That covers every entry committed
   *   before the read only on a leader whose leader start has run for the
   *   current term: a newly elected leader's commit index does not yet cover
   *   entries the previous leader committed until its term's first entry
   *   commits. Callers check the leader start first.
   * - Leadership is checked locally only: it does not prove this replica
   *   still leads (a partitioned old leader passes). A read that must prove
   *   it commits an entry, as the OpNet substrate's read barrier does.
   * - Non-leader or unknown-leader paths return kUnavailable.
   * - Timeout paths return kDeadlineExceeded when supported by the
   *   implementation.
   */
  virtual absl::Status readFence() = 0;
};

/**
 * Optional readiness signal for executors that can report replay completion.
 *
 * Thread safety: implementations must be thread-safe.
 */
class IReplicatedCommandExecutorReadiness {
 public:
  virtual ~IReplicatedCommandExecutorReadiness() = default;
  virtual bool isReady() const = 0;
  virtual absl::Status readinessStatus() const = 0;
  virtual absl::Status readinessStatusForWrite() const {
    return readinessStatus();
  }
  virtual absl::Status readinessStatusForLocalRead() const {
    return readinessStatus();
  }
  virtual absl::Status readinessStatusForLinearizableRead() const {
    return readinessStatus();
  }
};

/**
 * Optional applied-index signal for executors that can report apply progress.
 *
 * Thread safety: implementations must be thread-safe.
 */
class IReplicatedCommandExecutorAppliedIndex {
 public:
  virtual ~IReplicatedCommandExecutorAppliedIndex() = default;
  virtual AppliedIndexInfo appliedIndexInfo() const = 0;

  /**
   * Runs `read` while no entry applies, and returns the index and term of
   * the last entry applied when it ran: the entry the state `read` saw ends
   * at. ReplicatedStateMachineService builds a read snapshot inside it, so a
   * read's lastAppliedIndex names the snapshot beside it even while writes
   * apply. `read` must not wait for an apply.
   *
   * The default runs `read` and then appliedIndexInfo(), which may name a
   * later entry than `read` saw; an executor that can hold its apply off
   * overrides it.
   */
  virtual AppliedIndexInfo readAtAppliedIndex(
      const absl::FunctionRef<void()> read) const {
    read();
    return appliedIndexInfo();
  }
};

/**
 * Local apply progress against the commit index, from one read of the
 * executor's status.
 *
 * Thread safety: immutable after construction.
 */
struct ApplyProgress {
  int64_t appliedIndex = 0;
  int64_t committedIndex = 0;

  // True when every entry this replica knows committed has applied: it is
  // not replaying a backlog.
  bool caughtUp() const { return appliedIndex >= committedIndex; }
};

/**
 * Optional apply-progress signal: how far apply is behind the commit index.
 * The substrate's time sampler reads it to tell a fence applied live from one
 * replayed after a restart.
 *
 * Thread safety: implementations must be thread-safe.
 */
class IReplicatedCommandExecutorApplyProgress {
 public:
  virtual ~IReplicatedCommandExecutorApplyProgress() = default;
  virtual absl::StatusOr<ApplyProgress> applyProgress() const = 0;
};

/**
 * Optional leadership event stream for executors backed by authoritative leader
 * start/stop callbacks.
 *
 * Thread safety: implementations must be thread-safe.
 */
class IReplicatedCommandExecutorLeadership {
 public:
  virtual ~IReplicatedCommandExecutorLeadership() = default;

  /**
   * Returns the current local leadership snapshot.
   */
  virtual LeadershipStateSnapshot leadershipStateSnapshot() const = 0;

  /**
   * Returns the raft implementation's current term, which moves at an
   * election before the leader start for that term is delivered. A
   * leadership snapshot whose `term` differs is stale. 0 when not started.
   */
  virtual int64_t currentRaftTerm() const = 0;

  /**
   * Registers an observer for future leadership transitions.
   */
  virtual void addLeadershipObserver(
      IReplicatedCommandExecutorLeadershipObserver* observer) = 0;

  /**
   * Removes a previously registered observer.
   */
  virtual void removeLeadershipObserver(
      IReplicatedCommandExecutorLeadershipObserver* observer) = 0;
};

/**
 * Compatibility shim for legacy call sites that still depend on the old
 * braft-node naming.
 *
 * Thread safety: same guarantees as IReplicatedCommandExecutor.
 */
class IBraftNode : public IReplicatedCommandExecutor {
 public:
  ~IBraftNode() override = default;
};

}  // namespace lumesof::braft_utils
