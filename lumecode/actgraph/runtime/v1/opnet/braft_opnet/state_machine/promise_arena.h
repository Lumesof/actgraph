#pragma once

#include <compare>
#include <cstdint>
#include <functional>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/btree_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/expiry_index.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/** The key of one Promise namespace: a job and a namespace id (design §3). */
struct PromiseNamespaceKey {
  std::string jobId;
  std::string namespaceId;

  bool operator<(const PromiseNamespaceKey& other) const {
    return std::tie(jobId, namespaceId) <
           std::tie(other.jobId, other.namespaceId);
  }
  bool operator==(const PromiseNamespaceKey& other) const = default;
};

/**
 * The namespaces whose arenas recorded a changed root since the multi-queue
 * last collected them, in first-flagged order (design §4, §7). Owned by
 * `DeterministicMultiQueue`; each of its arenas holds a non-owning pointer.
 */
struct PromiseChangedArenaSink {
  absl::InlinedVector<PromiseNamespaceKey, 4> namespaceKeys;
};

/**
 * Quotas copied by the leader into each Promise command (design §5, §9).
 * Zero in a field means no limit for that field.
 */
struct PromiseLimits {
  uint64_t maxLiveRootsPerNamespace = 0;
  uint64_t maxInlineOutcomeBytes = 0;
  uint64_t maxOutstandingTasksPerNamespace = 0;
  uint32_t maintenanceBudgetPerTick = 0;
  // CALL roots of a namespace that are not terminal (design §9).
  uint64_t maxOutstandingCallsPerNamespace = 0;
};

/**
 * The kind of a Promise root (design §4). Values match
 * `MultiQueuePromiseRootKind`.
 */
enum class PromiseRootKind {
  /** Made by `CreatePromise`. */
  kCreate = 1,
  /** The caller root of a call, made by `CreateCall` (design §3). */
  kCall = 2,
  /** The callee root of a call, made by the same `CreateCall`. */
  kService = 3,
};

/** The other root of a call: its namespace in the same job and its id. */
struct PromiseLinkedRoot {
  std::string namespaceId;
  PackedUuid rootId;

  bool operator==(const PromiseLinkedRoot& other) const = default;
};

/**
 * One entry of a callee arena's allowed-links table (design §4): a call edge
 * whose SERVICE port belongs to the arena's namespace.
 */
struct PromiseCallLinkRecord {
  std::string servicePort;
  // Canonical lowercase namespace ids, sorted.
  std::set<std::string> producerNamespaceIds;

  bool operator==(const PromiseCallLinkRecord& other) const = default;
};

/**
 * The state of a Promise root's one node (design §4). Values match
 * `MultiQueuePromiseNodeState`; 2 was `EXPANDED`, removed with expansion.
 */
enum class PromiseNodeState {
  /** Created; has not made its one transition yet. */
  kPending = 1,
  /** Terminal with a value outcome. */
  kFulfilledValue = 3,
  /** Terminal with an error outcome, including a dropped task delivery. */
  kFulfilledError = 4,
  /** Terminal because its root was cancelled while the node was pending. */
  kCancelled = 5,
};

/** The one node of a Promise root (design §4, node record). */
struct PromiseNode {
  PromiseNodeState state = PromiseNodeState::kPending;
  std::optional<MultiQueuePromiseOutcome> outcome;
  // Empty for a node with no task; such a node gets no task delivery.
  std::string taskSpec;
  uint32_t deliveryEpoch = 0;
};

/** One Promise root and its one node (design §4, root record). */
struct PromiseRoot {
  PromiseRootKind kind = PromiseRootKind::kCreate;
  // Never set on a SERVICE root: no Future observes it (design §8).
  bool lifetimeRef = true;
  bool cancelled = false;
  int64_t createdUnixMicros = 0;
  std::optional<int64_t> deadlineUnixMicros;
  // A root is one node, at index 0 (design §4).
  PromiseNode node;
  // CALL and SERVICE roots only: the other root of the call.
  std::optional<PromiseLinkedRoot> linkedRoot;
  // The activation that made the root; empty on a SERVICE root.
  std::string activationId;
  // CALL roots only: the call link the call was admitted on.
  std::string callLink;
};

/** A task delivery the caller must enqueue in the namespace task queue. */
struct PromiseTaskDelivery {
  std::string messageId;
  std::string rootId;
  uint32_t index = 0;
  std::string taskSpec;
  std::optional<int64_t> deadlineUnixMicros;
};

/**
 * Checks whether a task delivery could be enqueued in the namespace task
 * queue, without enqueuing it. AlreadyExists means the message id was already
 * used, by an earlier incarnation of the same node.
 */
using PromiseDeliveryCheck =
    std::function<absl::Status(const PromiseTaskDelivery&)>;

/**
 * Returns true when the namespace task queue still holds the message, ready
 * or waiting for its ack.
 */
using PromiseQueuedDeliveryCheck =
    std::function<bool(absl::string_view messageId)>;

/**
 * Checks that the connection completing a `PENDING` SERVICE root is a
 * consumer binding on that root's call queue (design §3, §5). Returns
 * FailedPrecondition when it is not.
 */
using PromiseServiceRootCheck = std::function<absl::Status(
    const PackedUuid& rootId,
    const PromiseRoot& root)>;

/**
 * Returns true when the call delivery of a `PENDING` SERVICE root is ready:
 * in its call queue and not pending at a consumer (design §5, `AbortCall`).
 */
using PromiseCallDeliveryReadyCheck = std::function<bool(
    const PackedUuid& rootId,
    const PromiseRoot& root)>;

/**
 * The SERVICE half of a call, seen from its CALL root during the cursor scan
 * (design §8). A CALL root is reclaimed only together with its SERVICE root.
 * `isReclaimable` answers whether the SERVICE root may go: it is terminal and
 * no delivery of it remains in its call queue. `reclaim` then removes it, in
 * the same entry, before the CALL root goes.
 */
struct PromiseLinkedServiceReclaim {
  std::function<bool(const PromiseLinkedRoot& serviceRoot)> isReclaimable;
  std::function<absl::Status(const PromiseLinkedRoot& serviceRoot)> reclaim;
};

/**
 * What one candidate walk of `PromiseArena::reclaimRetiredRoots` did (design
 * §8). Not replicated state: the tick sums it for its visit count and tests
 * read it to show which cursor cases a history reached.
 */
struct PromiseReclaimWalkStats {
  // Candidates the walk looked at, reclaimed or removed.
  uint64_t candidatesVisited = 0;
  // The budget stopped the walk and the cursor moved.
  bool budgetStopped = false;
  // A root before the cursor was reclaimed: the walk wrapped.
  bool reclaimedAfterWrap = false;
  // A CALL root and its SERVICE root took the count past the budget.
  bool pairOvershotBudget = false;
  // The budget ran out on the last root of [cursor, end), so the cursor
  // came from the start of the arena, as the full scan's second range sets
  // it on its first iteration.
  bool firstRangeEndedOnBudget = false;
};

/** The result of a Promise operation; mirrors `MultiQueuePromiseResult`. */
struct PromiseResultData {
  std::string rootId;
  bool replayed = false;
  bool obsolete = false;
  bool accepted = false;
  std::optional<PromiseNodeState> nodeState;
  uint32_t deliveryEpoch = 0;
  bool cancelled = false;
  bool ready = false;
  // Set only by `readFuture`: the outcome of a terminal root.
  std::optional<MultiQueuePromiseOutcome> outcome;
  uint64_t reclaimedRootCount = 0;
  // Set only by `createPromise` for a new or replayed root: the root's stored
  // deadline. Unset when the root has none or the create is obsolete.
  std::optional<int64_t> deadlineUnixMicros;
};

/**
 * The caller arena's answer to a `CreateCall` before anything changes
 * (design §5): `result` alone when the call is a replay or obsolete, or the
 * new caller root id when the call is new.
 */
struct PromiseCallAdmission {
  PromiseResultData result;
  std::optional<PackedUuid> newCallerRootId;
};

/**
 * The Promise state of one namespace (Promise state design §4-§8).
 *
 * The arena owns the roots of the namespace, the node ids bound to it, the
 * reclaimed-root tombstones, and the derived index from task delivery message
 * id to node address. It does not own the task queue: operations that make a
 * task deliverable return `PromiseTaskDelivery` values, and the caller
 * enqueues them in the namespace task queue in the order returned, inside the
 * same Raft entry. Every operation checks all its preconditions before it
 * changes anything, so a failed operation leaves the arena unchanged.
 *
 * Create takes a `PromiseDeliveryCheck` and calls it for the root task
 * before the quota checks and before it changes anything: AlreadyExists
 * makes the create `obsolete` with no change, and any other failure is
 * returned with no change.
 *
 * Lifecycle: created by `CreatePromiseNamespace`, owned by value by
 * `DeterministicMultiQueue`, and erased by `DeleteJobId`.
 *
 * Thread safety: not thread-safe. Callers serialize every call, as for
 * `DeterministicMultiQueue` (multi-queue design §10).
 */
class PromiseArena final {
 public:
  explicit PromiseArena(PromiseNamespaceKey namespaceKey);

  /** Returns the id under which the namespace task queue is registered. */
  static std::string taskQueueIdFromKey(const PromiseNamespaceKey& key);

  /**
   * Returns the root id `CreatePromise` derives for an activation and an
   * ordinal in this namespace (design §3).
   */
  static std::string rootIdFor(
      const PromiseNamespaceKey& key,
      absl::string_view activationId,
      uint32_t ordinal);

  /**
   * Returns the root id a keyed `CreatePromise` derives for an activation
   * and an explicit key in this namespace (design §3, kind=keyed). Distinct
   * from every ordinal-derived id.
   */
  static std::string keyedRootIdFor(
      const PromiseNamespaceKey& key,
      absl::string_view activationId,
      absl::string_view explicitKey);

  /** The longest explicit key a keyed `CreatePromise` accepts. */
  static constexpr size_t kMaxExplicitKeyBytes = 512;

  /** Returns the task delivery message id of a node (design §6). */
  static std::string taskDeliveryMessageId(
      absl::string_view rootId,
      uint32_t index);

  /**
   * Returns the caller root id `CreateCall` derives for an activation and an
   * ordinal in this namespace (design §3, kind=call).
   */
  static std::string callRootIdFor(
      const PromiseNamespaceKey& key,
      absl::string_view activationId,
      uint32_t ordinal);

  /**
   * Returns the callee root id of a call in the callee namespace `key`
   * (design §3, kind=service).
   */
  static std::string serviceRootIdFor(
      const PromiseNamespaceKey& key,
      absl::string_view callerRootId);

  /**
   * Returns the id under which the call queue of a SERVICE port of the
   * namespace `key` is registered (design §6).
   */
  static std::string callQueueIdFor(
      const PromiseNamespaceKey& key,
      absl::string_view servicePort);

  /**
   * Returns the call delivery message id of a callee root, which is also the
   * callee activation id (design §3, §6).
   */
  static std::string callDeliveryMessageId(absl::string_view calleeRootId);

  const PromiseNamespaceKey& namespaceKey() const;
  const std::string& taskQueueId() const;

  /** The node ids bound to this namespace, sorted. */
  const std::set<std::string>& nodeIds() const;
  /** Binds a node id to this namespace. Adding a bound node is a no-op. */
  void addNodeId(absl::string_view nodeId);
  /** Unbinds a node id. Returns false when it was not bound. */
  bool removeNodeId(absl::string_view nodeId);

  /** The roots of the namespace, ordered by root id. */
  const absl::btree_map<PackedUuid, PromiseRoot>& rootsById() const;

  /**
   * The SERVICE root whose call delivery message id is `messageId`, or
   * nullopt when there is none (design §6).
   */
  std::optional<PackedUuid> findServiceRootByCallMessageId(
      absl::string_view messageId) const;

  /**
   * The allowed-links table (design §4): each call link whose SERVICE port
   * belongs to this namespace, by name.
   */
  const absl::btree_map<std::string, PromiseCallLinkRecord>& callLinksByName()
      const;

  /**
   * Adds a call link to the allowed-links table (`RegisterCallLink`, design
   * §5). The caller has checked the command; adding an identical record again
   * is a no-op. Returns FailedPrecondition when the name holds another
   * record.
   */
  absl::Status putCallLink(
      absl::string_view callLink,
      const PromiseCallLinkRecord& record);

  /** Returns true when `rootId` is in the reclaimed-root tombstones. */
  bool isReclaimedRootId(const PackedUuid& rootId) const;

  /**
   * The caller half of `CreateCall` before anything changes (design §5).
   * Derives the caller root id. A reclaimed id is `obsolete`; an existing
   * root is `replayed` with its stored deadline; a new create from a callee
   * activation whose SERVICE root is cancelled, terminal, or ready is
   * `obsolete`. Otherwise returns the new caller root id. An empty
   * `activationId` is InvalidArgument. Changes nothing.
   */
  absl::StatusOr<PromiseCallAdmission> admitCall(
      absl::string_view activationId,
      uint32_t ordinal) const;

  /**
   * Returns ResourceExhausted when `newRootCount` more roots would exceed the
   * live root quota (design §9). Changes nothing.
   */
  absl::Status checkLiveRootQuota(
      const PackedUuid& rootId,
      uint64_t newRootCount,
      const PromiseLimits& limits) const;

  /**
   * Returns ResourceExhausted when one more CALL root that is not terminal
   * would exceed the outstanding call quota (design §9). Changes nothing.
   */
  absl::Status checkOutstandingCallQuota(
      const PackedUuid& rootId,
      const PromiseLimits& limits) const;

  /**
   * Adds the `PENDING` CALL root of a new call (design §5). It has no task;
   * it links to the SERVICE root `linkedRoot`. InvalidArgument for an empty
   * activation id or call link; Internal when the id is already held.
   */
  absl::Status insertCallRoot(
      const PackedUuid& rootId,
      absl::string_view activationId,
      absl::string_view callLink,
      const PromiseLinkedRoot& linkedRoot,
      std::optional<int64_t> deadlineUnixMicros,
      int64_t serverTimeUnixMicros);

  /**
   * Adds the `PENDING` SERVICE root of a new call and indexes its call
   * delivery message id (design §5, §6). It has no task and no lifetime
   * reference; it links to the CALL root `linkedRoot`. Internal when the id
   * is already held.
   */
  absl::Status insertServiceRoot(
      const PackedUuid& rootId,
      const PromiseLinkedRoot& linkedRoot,
      std::optional<int64_t> deadlineUnixMicros,
      int64_t serverTimeUnixMicros);

  /**
   * The derived deadline index (design §4): every root with a deadline and
   * no node with a task, by deadline.
   */
  const absl::btree_map<int64_t, absl::btree_set<PackedUuid>>&
  promiseRootIdsByDeadline() const;

  /**
   * CALL roots whose root node is not terminal (design §9). Derived: kept on
   * every transition that changes it and rebuilt on restore.
   */
  uint64_t outstandingCallCount() const;

  /**
   * `CreatePromise` (design §5). Derives the root id. A new id creates a
   * `PENDING` root and appends its task delivery to `deliveries`. An existing
   * id returns `replayed`; a reclaimed id returns `obsolete`. Over the live
   * root or outstanding task quota returns ResourceExhausted.
   * `queuedTaskCount` is the number of messages in the task queue. A root
   * task delivery that `canDeliver` rejects with AlreadyExists returns
   * `obsolete` and creates nothing. With `explicitKey` the root id derives
   * from the activation and the key (kind=keyed); a create carries an ordinal
   * or a key, never both, so a keyed create with a non-zero `ordinal`, an
   * empty key, or one over kMaxExplicitKeyBytes, is InvalidArgument.
   */
  absl::StatusOr<PromiseResultData> createPromise(
      absl::string_view activationId,
      uint32_t ordinal,
      absl::string_view taskSpec,
      std::optional<int64_t> deadlineUnixMicros,
      int64_t serverTimeUnixMicros,
      const PromiseLimits& limits,
      uint64_t queuedTaskCount,
      const PromiseDeliveryCheck& canDeliver,
      std::vector<PromiseTaskDelivery>* deliveries,
      const std::optional<std::string>& explicitKey = std::nullopt);

  /**
   * `FulfillPromise` (design §5). Records a value outcome on a `PENDING`
   * root whose delivery epoch equals `epoch`; `index` must be 0. On a
   * terminal root, an epoch at or above the one it completed at is a replay;
   * a lower epoch is FAILED_PRECONDITION.
   * A value that carries `error_kind`, `error_type`, or `error_message` is
   * InvalidArgument and changes nothing: those fields belong to a failure.
   *
   * A `PENDING` CALL root is completed only by its callee (design §5), so
   * completing it here is FAILED_PRECONDITION. A `PENDING` SERVICE root is
   * completed only when `canCompleteServiceRoot` accepts the connection; an
   * empty check refuses it. Its call delivery is its task, so epoch 0 before
   * that delivery is FAILED_PRECONDITION (design §6 Epoch).
   */
  absl::StatusOr<PromiseResultData> fulfillPromise(
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& value,
      const PromiseLimits& limits,
      const PromiseServiceRootCheck& canCompleteServiceRoot = {});

  /**
   * `FailPromise` (design §5). As `fulfillPromise`, with an error outcome.
   * An error with no kind is stored as `APPLICATION`; an unknown kind is
   * InvalidArgument. Type name and message are kept with any kind (model
   * §7.4: a re-raised `PromiseFailedError` keeps all three).
   */
  absl::StatusOr<PromiseResultData> failPromise(
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& error,
      const PromiseLimits& limits,
      const PromiseServiceRootCheck& canCompleteServiceRoot = {});

  /**
   * `CancelFuture` (design §8). Marks the root cancelled and moves a
   * `PENDING` root to `CANCELLED`, with error kind `CANCELLED`. The cascade
   * across linked roots is the multi-queue's (design §8 Cancel cascade).
   */
  absl::StatusOr<PromiseResultData> cancelFuture(
      absl::string_view rootId,
      absl::string_view reason);

  /** `RetireFuture` (design §8). Clears the root's lifetime reference. */
  absl::StatusOr<PromiseResultData> retireFuture(absl::string_view rootId);

  /**
   * The resolve read (design §7). Returns the node state, its delivery
   * epoch, whether the root is cancelled, and whether it is terminal
   * (`ready`); `index` must be 0. A reclaimed root id returns `obsolete`.
   * Changes nothing.
   */
  absl::StatusOr<PromiseResultData> resolvePromiseNode(
      absl::string_view rootId,
      uint32_t index) const;

  /**
   * The await read (design §7). For a terminal root returns `ready`, its
   * state and outcome. Otherwise `ready` is false. A reclaimed root id
   * returns `obsolete`. Changes nothing.
   */
  absl::StatusOr<PromiseResultData> readFuture(absl::string_view rootId) const;

  /**
   * Dequeue hook (design §6). Sets the delivery epoch of the node whose task
   * delivery `messageId` was just handed out. A terminal node keeps the epoch
   * it completed at. An id that is not a task delivery of this arena changes
   * nothing.
   */
  void recordTaskDequeued(absl::string_view messageId, uint32_t attemptCount);

  /**
   * Call dequeue hook (design §6). Sets the delivery epoch of the SERVICE
   * root whose call delivery `messageId` was just handed out. A terminal
   * root keeps the epoch it completed at. Any other id changes nothing.
   */
  void recordCallDequeued(absl::string_view messageId, uint32_t attemptCount);

  /**
   * Call drop hook (design §6). Fails the SERVICE root of a dropped call
   * delivery with error kind `DROPPED` when it is `PENDING`, and returns its
   * id so the caller completes the linked CALL root (design §5). Any other
   * root, or an unknown id, is unchanged and returns nullopt.
   */
  std::optional<PackedUuid> failDroppedCall(absl::string_view messageId);

  /**
   * Linked completion (design §5): gives the `PENDING` CALL root `rootId`
   * the state and outcome of its terminal SERVICE root's root node. A CALL
   * root that is already terminal is unchanged. Internal when `rootId` is
   * not a CALL root of this arena or `serviceRootNode` is not terminal.
   */
  absl::Status completeLinkedCallRoot(
      const PackedUuid& rootId,
      const PromiseNode& serviceRootNode);

  /**
   * `AbortCall` (design §5). When `rootId` is a SERVICE root that is
   * `PENDING`, not cancelled, and whose call delivery
   * `isCallDeliveryReady` reports ready (queued and not pending; a delivery
   * nacked back to ready qualifies), fails it with error kind
   * `kind` and returns `accepted`; the caller completes the linked CALL
   * root. Any other root of the arena, or a tombstoned id, is unchanged with
   * `accepted` false. NotFound for a root never created here.
   */
  absl::StatusOr<PromiseResultData> abortCall(
      absl::string_view rootId,
      MultiQueuePromiseErrorKind kind,
      const PromiseCallDeliveryReadyCheck& isCallDeliveryReady);

  /**
   * The roots made by one activation, in root id order: the derived
   * `rootIdsByActivationId` index (design §4), which the cancel cascade
   * reads for a callee activation (design §8). Only activation ids that are
   * UUIDs are indexed, as every callee activation id is.
   */
  std::vector<PackedUuid> rootIdsOfActivation(
      absl::string_view activationId) const;

  /**
   * Removes the SERVICE root of a call whose CALL root is being reclaimed
   * (design §8 Call root reclaim) and records its id in the tombstones.
   * FailedPrecondition when the root is not a terminal SERVICE root.
   */
  absl::Status reclaimServiceRoot(const PackedUuid& rootId);

  /** Returns true when `messageId` is the call delivery id of a SERVICE root. */
  bool isCallDeliveryMessageId(absl::string_view messageId) const;

  /**
   * Drop hook (design §6). Fails the root of a dropped task delivery when it
   * is `PENDING`, with error kind `DROPPED`. Any other root, or an unknown id,
   * is unchanged.
   */
  absl::Status failDroppedTask(absl::string_view messageId);

  /**
   * Removes a retired CREATE root whose node is terminal and records
   * its id in the reclaimed-root tombstones, rotating the two tombstone
   * epochs at `--braft_opnet_state_machine_promise_reclaimed_root_capacity`
   * (design §8). Returns FailedPrecondition for a root that is not retired or
   * still running, and for either root of a call, which is reclaimed only
   * with its linked root by `reclaimRetiredRoots`.
   */
  absl::Status reclaimRoot(absl::string_view rootId);

  /**
   * The arena's part of `PromiseMaintenanceTick` (design §8). Visits the
   * reclaim candidates in root-id order from the maintenance cursor,
   * wrapping at the end, and reclaims each retired CREATE root whose node is
   * terminal and whose task delivery `isQueued` reports gone from the task
   * queue, at most `budget` roots; 0 means no limit. A retired terminal CALL
   * root is reclaimed together with its SERVICE root when `linkedService`
   * reports that one reclaimable too; the pair counts two roots and is taken
   * while any budget is left, so a tick may end one root over its budget.
   * A visited candidate leaves the set, reclaimed or not; candidates the
   * budget kept the walk from reaching stay. When the budget stops the
   * walk, the cursor moves to the root the full scan over every root would
   * have stopped at (design §8 invariant 2); otherwise it is unchanged.
   * Every reclaimable root must be a candidate (invariant 1), so the result
   * equals `reclaimRetiredRootsByFullScanForTest`'s. Returns the number of
   * roots reclaimed, in this arena and of linked SERVICE roots. `stats`, when
   * not null, receives what the walk did.
   */
  absl::StatusOr<uint64_t> reclaimRetiredRoots(
      uint64_t budget,
      const PromiseQueuedDeliveryCheck& isQueued,
      const PromiseLinkedServiceReclaim& linkedService = {},
      PromiseReclaimWalkStats* stats = nullptr);

  /**
   * The test oracle for `reclaimRetiredRoots` (design §8, §13): the walk
   * over every root that the tick ran before the reclaim candidates,
   * unchanged. Visits roots in root-id order from the maintenance cursor,
   * wrapping at the end, with the same reclaim rules and budget; when the
   * budget stops the scan, the cursor moves to the first root not visited.
   * Never called in production.
   */
  absl::StatusOr<uint64_t> reclaimRetiredRootsByFullScanForTest(
      uint64_t budget,
      const PromiseQueuedDeliveryCheck& isQueued,
      const PromiseLinkedServiceReclaim& linkedService = {});

  /**
   * Adds a root id to the reclaim candidates (design §4, §8): the one way
   * into the two candidate sets. A SERVICE root goes to the SERVICE
   * candidates, any other root to the candidates the walk visits; an id the
   * arena does not hold goes to neither. The arena calls it when a root is
   * created, when its node changes state and when it is retired; the
   * multi-queue calls it when a root's task or call delivery leaves its
   * queue, and for a CALL root whose SERVICE root was a candidate. Adding a
   * root that is not reclaimable is harmless: the next tick removes it.
   */
  void addReclaimCandidate(const PackedUuid& rootId);

  /**
   * The reclaim candidates the walk visits, by root id: never a SERVICE
   * root. Derived state; never serialized.
   */
  const ReclaimCandidateSet<>& reclaimCandidates() const;

  /**
   * The SERVICE roots that may have become reclaimable since the last tick,
   * by root id. Derived state; never serialized.
   */
  const ReclaimCandidateSet<>& serviceReclaimCandidates() const;

  /**
   * The SERVICE→CALL step at the start of the tick's cursor phase (design
   * §8): takes and clears the SERVICE candidates and returns the CALL roots
   * they link to, in root id order, for the caller to add to their arenas'
   * candidates. A SERVICE root is never reclaimed alone. Costs O(SERVICE
   * candidates · log roots); adds the SERVICE candidates it looked at to
   * `*visitCount`.
   */
  std::vector<PromiseLinkedRoot> takeServiceRootCandidates(uint64_t* visitCount);

  /**
   * Replaces both candidate sets with every root that is reclaimable now
   * (design §10: the restore rule, which invariant 1 requires), and every
   * SERVICE root that `linkedService` reports reclaimable as the SERVICE
   * half of its call.
   */
  void rebuildReclaimCandidates(
      const PromiseQueuedDeliveryCheck& isQueued,
      const PromiseLinkedServiceReclaim& linkedService);

  /**
   * True when the tick would reclaim `rootId` now: the rule of
   * `reclaimRetiredRoots`. False for an id the arena does not hold. Changes
   * nothing.
   */
  bool isReclaimable(
      const PackedUuid& rootId,
      const PromiseQueuedDeliveryCheck& isQueued,
      const PromiseLinkedServiceReclaim& linkedService) const;

  /**
   * The root whose task delivery message id is `messageId`, or nullopt when
   * there is none (design §6).
   */
  std::optional<PackedUuid> findRootByTaskMessageId(
      absl::string_view messageId) const;

  /**
   * The deadline phase of `PromiseMaintenanceTick` (design §8). Reclaims the
   * task-less roots whose deadline is at or before `serverTimeUnixMicros`, in
   * (deadline, root id) order, whether or not they are retired or settled,
   * at most `budget` of them; 0 means no limit. A `serverTimeUnixMicros` of
   * 0 does no deadline expiry. The caller runs this phase for every arena
   * before any arena's `reclaimRetiredRoots`. Returns the number of roots
   * reclaimed, or INTERNAL when the deadline index names a root the arena
   * does not hold (design §12).
   */
  absl::StatusOr<uint64_t> reclaimExpiredRoots(
      uint64_t budget,
      int64_t serverTimeUnixMicros);

  /** The root id the next maintenance tick starts at; unset is the start. */
  const std::optional<PackedUuid>& maintenanceCursor() const;

  /** Returns true when `messageId` is the task delivery id of a live node. */
  bool isTaskDeliveryMessageId(absl::string_view messageId) const;

  /**
   * Adds every root of this arena to the changed roots. The caller uses it
   * when the namespace loses a node or is deleted, which changes what the
   * reads of every root answer.
   */
  void markAllRootsChanged();

  /**
   * Returns the ids of the roots that changed since the last call, sorted,
   * and clears them. A root changes when one of its nodes changes state, when
   * it is created, and when it is reclaimed. This is not replicated state and
   * is not in the snapshot; the state machine takes it after every entry and
   * reports it in the entry's result (design §7).
   */
  std::vector<std::string> takeChangedRootIds();

  /**
   * Sets the sink this arena appends its namespace key to when its changed
   * roots go from none to some (design §4, §7); null, the default, flags
   * nothing. An arena whose changed roots are already non-empty is appended
   * at once. The sink must outlive the arena or be replaced first.
   */
  void attachChangedArenaSink(PromiseChangedArenaSink* sink);

  /** Builds the snapshot entry of this arena (design §10). */
  MultiQueuePromiseNamespaceEntry buildSnapshotEntry() const;

  /**
   * Restores an arena from its snapshot entry. Applies the arena checks of
   * design §10: sorted and unique node ids, tombstone ids, and root ids;
   * known record version and node states (`EXPANDED` is unknown); exactly
   * one node per root; no outcome on a pending node; a known root kind
   * carrying exactly its kind's fields; a sorted allowed-links table with
   * canonical producer namespace ids. Rebuilds the derived task message
   * index, the call message index, and the deadline index. The caller checks
   * the namespace key, the node bindings, the task queue, and the call checks
   * that span arenas: linked roots, call links, and call queues.
   */
  static absl::StatusOr<PromiseArena> restoreFromSnapshotEntry(
      const MultiQueuePromiseNamespaceEntry& entry);

  /**
   * Returns a canonical text form of the whole arena: node ids, tombstones,
   * and every root and node field, in sorted order. Two arenas with equal
   * text hold equal state.
   */
  std::string debugString() const;

 private:
  absl::StatusOr<PackedUuid> _parseRootId(absl::string_view rootId) const;
  bool _isReclaimed(const PackedUuid& rootId) const;
  absl::Status _checkIndex(
      const PackedUuid& rootId,
      const PromiseRoot& root,
      uint32_t index) const;
  absl::StatusOr<PromiseResultData> _complete(
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& outcome,
      PromiseNodeState terminalState,
      const PromiseLimits& limits,
      const PromiseServiceRootCheck& canCompleteServiceRoot);
  absl::Status _checkEpoch(
      const PackedUuid& rootId,
      const PromiseRoot& root,
      uint32_t epoch) const;
  /**
   * True when the root has a delivery whose dequeue sets its epoch: a task,
   * or the call delivery of a SERVICE root (design §6).
   */
  static bool _hasDelivery(const PromiseRoot& root);
  /**
   * True when `activationId` is the callee activation of a SERVICE root of
   * this arena that is cancelled or terminal (design §5).
   */
  bool _isSettledCalleeActivation(absl::string_view activationId) const;
  absl::Status _restoreCallLinks(const MultiQueuePromiseNamespaceEntry& entry);
  absl::Status _checkOutstandingTasks(
      const PackedUuid& rootId,
      uint64_t queuedTaskCount,
      uint64_t newTaskCount,
      const PromiseLimits& limits) const;
  static bool _hasTask(const PromiseNode& node);
  std::string _describe() const;
  std::string _describe(const PackedUuid& rootId) const;
  std::string _describe(const PackedUuid& rootId, uint32_t index) const;
  static uint32_t _reclaimedRootEpochCapacity();
  bool _isReclaimable(
      const PackedUuid& rootId,
      const PromiseRoot& root,
      const PromiseQueuedDeliveryCheck& isQueued,
      const PromiseLinkedServiceReclaim& linkedService) const;
  /** Adds a root to `rootIdsByActivationId_` when its activation is a UUID. */
  void _indexActivation(const PackedUuid& rootId, const PromiseRoot& root);
  void _unindexActivation(const PackedUuid& rootId, const PromiseRoot& root);
  absl::Status _restoreRoot(
      const PackedUuid& rootId,
      const MultiQueuePromiseRootEntry& rootEntry);
  /**
   * Removes a root with no precondition and records its id in the tombstones.
   * `reclaimRoot` checks that the root is retired and settled first; deadline
   * expiry does not (design §8).
   */
  void _reclaimRootUnchecked(
      absl::btree_map<PackedUuid, PromiseRoot>::iterator rootIt);
  /**
   * True when the root has a deadline and no node with a task. CALL and
   * SERVICE roots never are (design §4, §8).
   */
  static bool _isDeadlineIndexed(const PromiseRoot& root);
  void _eraseFromDeadlineIndex(const PackedUuid& rootId, const PromiseRoot& root);
  /**
   * Records a root whose node or existence changed: a changed root for the
   * entry's result (`_flagRootChanged`) and a reclaim candidate.
   */
  void _markRootChanged(const PackedUuid& rootId);
  /** Records a changed root, flagging the arena in its sink on the first. */
  void _flagRootChanged(const PackedUuid& rootId);
  /** The candidate walk's VLOG(1) line when it reclaimed anything. */
  void _logReclaimed(uint64_t reclaimedCount, uint64_t budget) const;

  PromiseNamespaceKey namespaceKey_;
  std::string taskQueueId_;
  std::set<std::string> nodeIds_;
  absl::btree_map<PackedUuid, PromiseRoot> rootsById_;
  absl::btree_set<PackedUuid> currentEpochReclaimedRootIds_;
  absl::btree_set<PackedUuid> previousEpochReclaimedRootIds_;
  uint32_t currentEpochReclaimedRootCount_ = 0;
  // The callee activation ids of reclaimed SERVICE roots (design §8), in the
  // epochs of the reclaimed root ids and rotated with them; serialized.
  absl::btree_set<PackedUuid> currentEpochReclaimedCalleeActivationIds_;
  absl::btree_set<PackedUuid> previousEpochReclaimedCalleeActivationIds_;
  // Where the next maintenance tick starts; unset is the first root.
  std::optional<PackedUuid> maintenanceCursor_;
  // Derived: CALL roots whose root node is not terminal; see
  // outstandingCallCount().
  uint64_t outstandingCallCount_ = 0;
  // Derived from the roots: task delivery message id to root id.
  absl::btree_map<PackedUuid, PackedUuid> rootByTaskMessageId_;
  // Derived from the roots: every root with a deadline and no task, by
  // deadline (design §4). Never serialized; rebuilt on restore.
  absl::btree_map<int64_t, absl::btree_set<PackedUuid>> promiseRootIdsByDeadline_;
  // The allowed-links table (design §4); serialized.
  absl::btree_map<std::string, PromiseCallLinkRecord> callLinksByName_;
  // Derived from the SERVICE roots: call delivery message id, which is also
  // the callee activation id, to SERVICE root id (design §6). Never
  // serialized; rebuilt on restore.
  absl::btree_map<PackedUuid, PackedUuid> rootByCallMessageId_;
  // Derived from the roots: activation id to the roots it made, for
  // activation ids that are UUIDs (design §4, §8). Never serialized; rebuilt
  // on restore.
  absl::btree_map<PackedUuid, absl::btree_set<PackedUuid>> rootIdsByActivationId_;
  // Roots changed by the entry being applied; see takeChangedRootIds().
  absl::btree_set<PackedUuid> changedRootIds_;
  // Where the arena flags itself when changedRootIds_ stops being empty; not
  // owned, null when the arena is in no multi-queue.
  PromiseChangedArenaSink* changedArenaSink_ = nullptr;
  // Roots that may have become reclaimable since the last tick checked them
  // (design §4, §8). Derived: never serialized, rebuilt on restore by the
  // multi-queue. Inserted only by addReclaimCandidate.
  ReclaimCandidateSet<> reclaimCandidates_;
  // SERVICE roots that may have become reclaimable (design §8): kept apart
  // so the tick's SERVICE→CALL step visits only them. Derived, as above.
  ReclaimCandidateSet<> serviceReclaimCandidates_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
