#pragma once

#include <chrono>

#include <atomic>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/functional/function_ref.h"
#include "absl/status/status.h"
#include "absl/time/time.h"
#include <braft/raft.h>

#include "lumecode/base/cc/braft_utils/apply_latency_by_type.h"
#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/file_syncer.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumesof::braft_utils {

/**
 * Apply result payload produced by DeterministicStateMachineAdapter.
 *
 * Thread safety: immutable after construction.
 */
struct ApplyResultPayload {
  std::string resultBytes;
  int64_t logIndex = 0;
  int64_t logTerm = 0;
  // When on_apply started this entry, and how long its apply took: the
  // proposer splits its wait into commit and apply with them.
  std::chrono::steady_clock::time_point applyStart;
  std::chrono::nanoseconds applyDuration{0};
};

struct DeterministicStateMachineAdapterOptions {
  absl::Duration fatalCrashDelay = absl::Seconds(5);
  bool crashOnDeterminismBreach = true;
  /**
   * Test only. on_apply sleeps this long before each entry, holding no lock,
   * so a test can hold a replica's replay open for a known time (the
   * campaign hold's binary test). Zero, the default, sleeps nothing. Never
   * set it in production.
   */
  absl::Duration testonlyApplyDelay = absl::ZeroDuration();
};

class IDeterminismBreachSignal {
 public:
  virtual ~IDeterminismBreachSignal() = default;
  virtual bool hasDeterminismBreach() const = 0;
  virtual absl::Status determinismBreachStatus() const = 0;
};

/**
 * Optional closure extension for receiving deterministic apply result bytes.
 *
 * Thread safety: implementation-defined.
 */
class IApplyResultSink {
 public:
  virtual ~IApplyResultSink() = default;
  virtual void setApplyResult(const ApplyResultPayload& payload) = 0;
};

/**
 * Observer for authoritative braft leader start/stop callbacks.
 *
 * Thread safety:
 * - Callbacks are invoked synchronously from braft state-machine threads.
 * - Implementations must return promptly and must not destroy the adapter from
 *   within a callback.
 */
class ILeadershipEventObserver {
 public:
  virtual ~ILeadershipEventObserver() = default;
  virtual void onLeaderStart(int64_t term) = 0;
  virtual void onLeaderStop(const absl::Status& status) = 0;
};

/**
 * braft::StateMachine adapter for IDeterministicStateMachine plus codecs.
 *
 * Lifecycle: owned by raft runtime and expected to outlive braft::Node. The
 * destructor waits for an in-flight snapshot write (see on_snapshot_save).
 *
 * Snapshot save: on_snapshot_save builds and encodes the snapshot on braft's
 * FSM thread, so it reflects exactly the entries applied so far, and then
 * returns. A background thread writes the file, fsyncs it and the writer's
 * directory, records the metadata and only then runs braft's `done`; braft
 * keeps applying entries meanwhile and starts no other save or install until
 * `done` has run.
 *
 * Durability: the snapshot data file and then the writer's directory are
 * fsynced before success is reported to braft, on every snapshot. A failed
 * fsync fails the save with EIO. braft's renames that publish the snapshot
 * happen after that; BraftNode::syncSnapshotStorage() makes them durable.
 *
 * Thread safety:
 * - on_apply is serialized by braft.
 * - snapshot callbacks and state readers are synchronized internally.
 */
class DeterministicStateMachineAdapter final : public braft::StateMachine,
                                               public IDeterminismBreachSignal {
 public:
  /**
   * Creates an adapter over `stateMachine` and its codecs.
   *
   * `fileSyncer` flushes snapshot files and their directory to stable storage.
   * It is not owned and must outlive the adapter. When null, the process-wide
   * PosixFileSyncer is used.
   *
   * `applyLatencyByType` receives each applied entry's latency under its
   * command type name (ICommandCodec::commandTypeName; `undecodable` for an
   * entry that fails to decode). It is not owned and must outlive the
   * adapter. When null, the process-wide ApplyLatencyByType is used.
   */
  DeterministicStateMachineAdapter(
      IDeterministicStateMachine* stateMachine,
      const ICommandCodec* commandCodec,
      const ISnapshotCodec* snapshotCodec,
      DeterministicStateMachineAdapterOptions options = {},
      FileSyncer* fileSyncer = nullptr,
      ApplyLatencyByType* applyLatencyByType = nullptr);

  /** Waits for an in-flight background snapshot write to run its `done`. */
  ~DeterministicStateMachineAdapter() override;

  void on_apply(braft::Iterator& iter) override;
  void on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done)
      override;
  int on_snapshot_load(braft::SnapshotReader* reader) override;
  void on_leader_start(int64_t term) override;
  void on_leader_stop(const butil::Status& status) override;

  /**
   * Registers an observer for future leader start/stop events.
   */
  void addLeadershipEventObserver(ILeadershipEventObserver* observer);

  /**
   * Removes a previously registered leader event observer.
   */
  void removeLeadershipEventObserver(ILeadershipEventObserver* observer);

  int64_t lastAppliedIndex() const;
  int64_t lastAppliedTerm() const;
  /**
   * Runs `read` while no entry applies and no snapshot loads, then returns
   * the last applied index and term: the entry the state `read` saw ends at
   * (IReplicatedCommandExecutorAppliedIndex::readAtAppliedIndex). `read`
   * holds the apply thread off for as long as it runs.
   */
  AppliedIndexInfo readAtLastApplied(absl::FunctionRef<void()> read) const;
  bool hasDeterminismBreach() const override;
  absl::Status determinismBreachStatus() const override;

 private:
  static constexpr const char* kSnapshotFileName = "deterministic_snapshot.bin";

  static butil::Status _toButilStatus(const absl::Status& status);
  // Fails a snapshot save whose state machine could not build or encode the
  // snapshot: EIO, carrying `status`'s code and message as text.
  static void _setSnapshotBuildFailure(
      braft::Closure* done,
      const absl::Status& status);
  static absl::Status _serializeDeterministic(
      const google::protobuf::Message& message,
      std::string* outBytes);
  static int _statusCodeToErrno(absl::StatusCode code);

  // Runs on the background thread: writes `envelopeBytes` into `writer`'s
  // directory, fsyncs the file and the directory, saves the metadata for
  // (`logIndex`, `logTerm`), records the outcome and finally runs `done`.
  void _writeSnapshot(
      braft::SnapshotWriter* writer,
      braft::Closure* done,
      std::string envelopeBytes,
      int64_t logIndex,
      int64_t logTerm,
      absl::Time startTime);
  void _setLastApplied(int64_t logIndex, int64_t logTerm);
  void _triggerDeterminismBreach(
      const absl::Status& status,
      int64_t logIndex,
      int64_t logTerm);

  IDeterministicStateMachine* stateMachine_ = nullptr;
  const ICommandCodec* commandCodec_ = nullptr;
  const ISnapshotCodec* snapshotCodec_ = nullptr;
  DeterministicStateMachineAdapterOptions options_;
  FileSyncer* fileSyncer_ = nullptr;
  ApplyLatencyByType* applyLatencyByType_ = nullptr;

  // Held for each entry from its apply through its lastApplied update, and
  // for a snapshot load, so readAtLastApplied sees the state and the index
  // move together. Taken before mutex_, never after it.
  mutable std::mutex applyStepMutex_;
  mutable std::mutex mutex_;
  int64_t lastAppliedIndex_ = 0;
  int64_t lastAppliedTerm_ = 0;

  std::atomic<bool> determinismBreach_{false};
  mutable std::mutex determinismMutex_;
  absl::Status determinismStatus_;
  mutable std::mutex leadershipObserversMutex_;
  std::vector<ILeadershipEventObserver*> leadershipObservers_;

  // The thread writing the latest snapshot. braft runs one save at a time, so
  // a new save joins a thread that has already run its `done`.
  std::mutex snapshotWriteMutex_;
  std::thread snapshotWriteThread_;
};

}  // namespace lumesof::braft_utils
