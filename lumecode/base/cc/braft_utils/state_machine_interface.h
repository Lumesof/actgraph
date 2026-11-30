#pragma once

#include <cstdint>
#include <memory>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/message.h>

namespace lumesof::braft_utils {

/**
 * Deterministic state-machine interface executed by replicated apply paths.
 *
 * Lifecycle: implementations are long-lived and owned by a service wrapper.
 *
 * Thread safety: apply operations are serialized by the caller. Snapshot
 * methods may be called concurrently only if an implementation explicitly
 * supports that usage; readSnapshotsAreAtomicWithApply() declares the one
 * such usage the service relies on.
 */
class IDeterministicStateMachine {
 public:
  virtual ~IDeterministicStateMachine() = default;

  /**
   * Applies a committed command and returns a deterministic apply result.
   *
   * `logIndex` is the Raft log index of the entry. Every replica applies an
   * entry at the same index, so replicated state may depend on it (for
   * example, a version that is the index of the write); it is never wall
   * clock. The replay harnesses pass each command's 1-based position in their
   * command list. 0 means the caller applies outside any log; a state machine
   * that needs the index refuses what depends on it.
   */
  virtual absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      int64_t logIndex) = 0;

  /**
   * Builds a typed state snapshot. The Raft snapshot save path calls this;
   * it holds everything restore needs.
   */
  virtual absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  buildSnapshot() const = 0;

  /**
   * Builds the snapshot a read inspects (ReplicatedStateMachineService's
   * reads). It need not be restorable: an implementation may leave out state
   * no read asks about. The default is buildSnapshot().
   */
  virtual absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  buildReadSnapshot() const {
    return buildSnapshot();
  }

  /**
   * True when buildReadSnapshot() may run concurrently with apply() and
   * restoreSnapshot() on other threads and always returns the state between
   * two entries, never partway through one (for example, both take one
   * internal mutex). ReplicatedStateMachineService then serves reads without
   * excluding writes. False (the default): the service excludes every write
   * for the length of a read, which on the leader waits out every in-flight
   * proposal's commit.
   */
  virtual bool readSnapshotsAreAtomicWithApply() const {
    return false;
  }

  /**
   * Restores state from a typed snapshot.
   */
  virtual absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) = 0;
};

}  // namespace lumesof::braft_utils
