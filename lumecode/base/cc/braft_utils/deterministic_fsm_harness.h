#pragma once

#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumesof::braft_utils {

/**
 * Result payload returned by DeterministicFsmHarness.
 *
 * Lifecycle: value object produced per run.
 *
 * Thread safety: immutable after construction by the harness.
 */
struct DeterministicTraceResult {
  std::vector<std::string> finalSnapshotBytesByReplica;
  // SHA-256 digest (hex) for each final snapshot payload.
  std::vector<std::string> finalSnapshotDigestByReplica;
  // SHA-256 digest (hex) for each command apply result payload.
  std::vector<std::string> applyResultDigestByCommand;
};

/**
 * Runs identical command traces against multiple FSM replicas and verifies
 * deterministic apply outputs plus deterministic final snapshots.
 *
 * Log index: each command is applied with log index = its position in
 * `commands` + 1, so the first command is at index 1. Each `runAndVerify`
 * needs fresh machines: a second run on the same machines restarts at index
 * 1, and a state machine that requires growing indexes (the OpNet KV writes)
 * refuses those writes with INTERNAL.
 *
 * Lifecycle: stateless helper; callers may reuse one instance across tests.
 *
 * Thread safety: thread-safe because no mutable state is retained.
 */
class DeterministicFsmHarness final {
 public:
  /**
   * Applies `commands` in-order to each machine in `stateMachines` and checks:
   * 1) per-command apply result bytes are identical across replicas
   * 2) final snapshot bytes are identical across replicas
   */
  absl::StatusOr<DeterministicTraceResult> runAndVerify(
      const std::vector<IDeterministicStateMachine*>& stateMachines,
      const std::vector<const google::protobuf::Message*>& commands) const;
};

}  // namespace lumesof::braft_utils
