#pragma once

#include <cstddef>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumesof::braft_utils {

/**
 * Result payload returned by SnapshotHarness.
 *
 * Lifecycle: value object produced per run.
 *
 * Thread safety: immutable after construction by the harness.
 */
struct SnapshotReplayResult {
  std::string snapshotPlusTailBytes;
  std::string fullReplayBytes;
};

/**
 * Verifies snapshot-restore + tail replay matches full replay.
 *
 * Log index: each command is applied with log index = its position in
 * `commands` + 1, starting at 1, on every machine, so the restored machine
 * continues the tail at the indexes the full replay uses. Each
 * `verifySnapshotAndReplay` needs fresh machines: a second run on the same
 * machines restarts at index 1, and a state machine that requires growing
 * indexes (the OpNet KV writes) refuses those writes with INTERNAL.
 *
 * Lifecycle: stateless helper; callers may reuse one instance across tests.
 *
 * Thread safety: thread-safe because no mutable state is retained.
 */
class SnapshotHarness final {
 public:
  /**
   * Applies the first `snapshotCommandCount` commands to `snapshotSourceMachine`
   * and `fullReplayMachine`, restores snapshot source state into
   * `snapshotRestoreMachine`, applies tail commands to restore/full-replay
   * machines, then verifies identical final snapshots.
   */
  absl::StatusOr<SnapshotReplayResult> verifySnapshotAndReplay(
      IDeterministicStateMachine* snapshotSourceMachine,
      IDeterministicStateMachine* snapshotRestoreMachine,
      IDeterministicStateMachine* fullReplayMachine,
      const std::vector<const google::protobuf::Message*>& commands,
      size_t snapshotCommandCount) const;
};

}  // namespace lumesof::braft_utils
