#pragma once

#include <cstdint>
#include <memory>
#include <atomic>
#include <mutex>
#include <optional>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/state_machine_interface.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * IDeterministicStateMachine wrapper over DeterministicMultiQueue.
 *
 * Command type: MultiQueueCommand.
 * Apply result type: MultiQueueResult.
 * Snapshot type: MultiQueueSnapshotState.
 *
 * Thread safety:
 * - apply, restoreSnapshot, the three Promise reads (resolvePromiseNode,
 *   readFuture, getPromiseNamespaceForNode), the KV reads (kvGet, kvList),
 *   the job key read (getConnectionIdKey), the fence read (appliedFence) and
 *   the call wait read (buildCallWaitView) hold one internal mutex, so a read sees the state before or after an entry, never partway
 *   through it. The leader serves those reads from request threads while the
 *   Raft apply thread applies entries.
 * - The mutex is taken and released inside each of these calls, which are
 *   not coroutines.
 * - buildSnapshot does not take the mutex. Callers must still serialize
 *   apply/buildSnapshot/restoreSnapshot. buildReadSnapshot takes it, so a
 *   read snapshot is the state between two entries on any thread
 *   (readSnapshotsAreAtomicWithApply() is true); it holds apply off for the
 *   length of the copy, so data-plane paths use the point reads below.
 *
 * Mutation fence (multi-queue design §11.1): the wrapper holds the
 * hibernation fence (H, G) and the last cleared (H, G) as replicated state.
 * `apply` decides a `mutation_fence` command, and rejects every other command
 * while a fence is set, before any multi-queue call. The rule reads only this
 * state and the entry, so every replica answers an entry the same way. The
 * rejection's text is kMutationFencedMessage (mutation_fence_message.h).
 */
class DeterministicMultiQueueStateMachine final
    : public lumesof::braft_utils::IDeterministicStateMachine {
 public:
  /**
   * One hibernation fence pair: the hibernation id H and its generation G
   * (multi-queue design §11.1).
   */
  struct FencePair {
    std::string hibernationId;
    uint64_t generation = 0;

    bool operator==(const FencePair& other) const = default;
  };

  /**
   * From IDeterministicStateMachine. The result also lists, in
   * `changed_promise_root_ids`, the Promise roots this entry changed. A KV
   * write takes `logIndex` as its version; one at a log index that is not
   * above every KV version written is INTERNAL and changes nothing. 0 is no
   * Raft position: a KV write at it is refused (FAILED_PRECONDITION).
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      int64_t logIndex) override;

  /**
   * From IDeterministicStateMachine: the full snapshot, the Raft snapshot.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override;
  /**
   * From IDeterministicStateMachine: what the substrate's reads inspect,
   * `SnapshotScope::kWithoutKvStores`, so a non-KV read does not copy every
   * KV value. Not restorable. Takes the mutex apply holds, so the copy is
   * the state between two entries on any thread.
   */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildReadSnapshot()
      const override;

  /**
   * From IDeterministicStateMachine: true, since buildReadSnapshot and
   * restoreSnapshot take the mutex apply holds.
   */
  bool readSnapshotsAreAtomicWithApply() const override;

  /**
   * One connection's binding, as the read snapshot's
   * `connections_sorted_by_connection_id` entry for it would hold it. Takes
   * the mutex like the reads above, for the length of one map lookup, so the
   * node service's first touch of a connection after an election does not
   * copy the whole state. NOT_FOUND when the connection does not exist.
   */
  absl::StatusOr<MultiQueueConnectionBinding> getConnectionBinding(
      absl::string_view connectionId) const;

  /**
   * Parent plus child gatherer tickets across every gatherer, under the
   * mutex: what the garbage collector counts before and after a sweep.
   */
  uint64_t gathererTicketCount() const;

  /** The snapshot of `scope` (DeterministicMultiQueue::SnapshotScope). */
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot(
      DeterministicMultiQueue::SnapshotScope scope) const;

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override;

  /**
   * The Promise resolve read (Promise state design §7). Not a log entry and
   * changes nothing; callers on the leader use it before running a task.
   * Returns the result code and, on success, `promise.node_state`,
   * `promise.delivery_epoch`, `promise.cancelled`, `promise.ready`, and
   * `promise.obsolete` for a reclaimed root.
   */
  MultiQueueResult resolvePromiseNode(
      const MultiQueueResolvePromiseNodeRequest& request) const;

  /**
   * The Promise await read (Promise state design §7) without the wait. Not a
   * log entry and changes nothing. Returns the result code and, on success,
   * `promise.ready`, `promise.cancelled`, `promise.obsolete` for a reclaimed
   * root, and for a terminal root `promise.node_state` with
   * `promise.outcome`. `timeout_millis` is not read here.
   */
  MultiQueueResult readFuture(const MultiQueueAwaitFutureRequest& request) const;

  /**
   * The declared KV get read. Not a log entry and changes nothing. Returns
   * the result code and, on success, `kv.found` and, for a present key,
   * `kv.value` and `kv.version`.
   */
  MultiQueueResult kvGet(const MultiQueueKvGetRequest& request) const;

  /**
   * The declared KV list read. Not a log entry and changes nothing. Returns
   * the result code and, on success, `kv.entries` and `kv.next_page_token`.
   */
  MultiQueueResult kvList(const MultiQueueKvListRequest& request) const;

  /**
   * The Promise namespace a node belongs to (Promise state design §6). Not a
   * log entry and changes nothing. NOT_FOUND when the node is in none.
   */
  absl::StatusOr<DeterministicMultiQueue::PromiseNamespaceForNode>
  getPromiseNamespaceForNode(
      absl::string_view jobId,
      absl::string_view nodeId) const;

  /**
   * The connection-ID key of a job (multi-queue design §6.4), from which the
   * substrate adapter derives connection IDs and node bind tokens. Not a log
   * entry and changes nothing; takes the mutex like the reads above.
   * NOT_FOUND when the job does not exist. The key is a secret: never log it.
   */
  absl::StatusOr<std::string> getConnectionIdKey(absl::string_view jobId) const;

  /**
   * The connection type of a binding in the applied state
   * (`DeterministicMultiQueue::findConnectionType`). Not a log entry and
   * changes nothing; takes the mutex like the reads above. NOT_FOUND when the
   * connection is not bound.
   */
  absl::StatusOr<MultiQueueConnectionType> getConnectionType(
      absl::string_view connectionId) const;

  /**
   * The applied mutation fence (H, G), or nullopt when none is set
   * (multi-queue design §11.1). Not a log entry and changes nothing. Takes
   * the mutex like the reads above, so it sees the fence before or after an
   * entry, never partway through one. The substrate leader reads it to refuse
   * mutations at submission and to skip its periodic commands while fenced
   * (substrate design §14.1).
   */
  std::optional<FencePair> appliedFence() const;

  /**
   * The applied last-fenced cluster time C and how many snapshot restores
   * have replaced it (substrate design §7.1). C is 0 before any time fence
   * tick has applied. Not a log entry and changes nothing.
   */
  struct AppliedFencedTime {
    int64_t unixMicros = 0;
    uint64_t restoreCount = 0;
  };

  /**
   * Reads AppliedFencedTime lock-free: the substrate's time sampler reads it
   * every millisecond and must not wait behind an apply that holds the mutex.
   * A seqlock keeps the pair consistent, so a C restored from a snapshot is
   * never seen with the count from before the restore.
   */
  AppliedFencedTime appliedFencedTime() const;

  /**
   * The inputs of the leader's call deadlock detector (substrate design
   * §15.2; `DeterministicMultiQueue::buildCallWaitView`). Not a log entry and
   * changes nothing. Takes the mutex like the reads above.
   */
  DeterministicMultiQueue::CallWaitView buildCallWaitView() const;

 private:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> _apply(
      const google::protobuf::Message& command,
      uint64_t logIndex);

  // Applies a mutation fence command under §11.1's table. Changes only
  // fence_ and lastCleared_, and those only on success.
  std::unique_ptr<MultiQueueResult> _applyMutationFence(
      const MultiQueueMutationFenceCommand& command);

  // Excludes the reads from apply and restore; see the class comment.
  mutable std::mutex mutex_;
  DeterministicMultiQueue multiQueue_;
  // Atomic so appliedFencedTime reads it without the mutex.
  std::atomic<int64_t> lastFencedUnixMicros_{0};
  // Seqlock over a restore's store of lastFencedUnixMicros_: odd while a
  // restore stores it, and advanced by 2 per restore.
  std::atomic<uint64_t> restoreSequence_{0};
  // The mutation fence, when one is set.
  std::optional<FencePair> fence_;
  // The last cleared fence pair, if any. A SET whose G is not above its G is
  // refused.
  std::optional<FencePair> lastCleared_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
