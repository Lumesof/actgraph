#pragma once

#include <cstdint>
#include <functional>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <type_traits>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/btree_set.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/expiry_index.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/kv_store_table.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * Deterministic multi-queue core for queue + connection state.
 *
 * Thread safety:
 * - This class is not thread-safe.
 * - Callers must serialize all public calls.
 * - Coroutine methods must be awaited sequentially (no overlap).
 */
class DeterministicMultiQueue final {
 public:
  /**
   * What a snapshot holds. kFull is the Raft snapshot: everything, restorable.
   * kWithoutKvStores leaves out the KV stores and the KV version high-water
   * mark, so a read that asks a non-KV question does not copy every KV value
   * (up to the value ceiling per key); it is not restorable.
   */
  enum class SnapshotScope {
    kFull,
    kWithoutKvStores,
  };

  struct QueueKey {
    std::string jobId;
    std::string queueId;

    bool operator<(const QueueKey& other) const {
      return std::tie(jobId, queueId) < std::tie(other.jobId, other.queueId);
    }
  };

  /**
   * Immutable per-connection operation type.
   */
  enum class ConnectionType {
    kProducer = 1,
    kConsumer = 2,
    kScatterer = 3,
    // Declared KV stores: the handle of one declared KV of the node's
    // Promise namespace; it has no queue.
    kKv = 4,
  };

  enum class QueueKind {
    kDeterministic = 1,
  };

  struct QueueStats {
    uint64_t readyCount = 0;
    uint64_t pendingCount = 0;
    uint64_t totalTrackedCount = 0;
    // Messages dropped because their deadline passed.
    uint64_t expiredDropCount = 0;
    // Messages dropped because they reached the delivery attempt cap.
    uint64_t attemptCapDropCount = 0;
  };

  struct ScattererKey {
    std::string jobId;
    std::string scattererId;

    bool operator<(const ScattererKey& other) const {
      return std::tie(jobId, scattererId) < std::tie(other.jobId, other.scattererId);
    }
  };

  struct GathererKey {
    std::string jobId;
    std::string gathererId;

    bool operator<(const GathererKey& other) const {
      return std::tie(jobId, gathererId) <
             std::tie(other.jobId, other.gathererId);
    }
  };

  struct ScatterSubportBinding {
    std::string subportName;
    std::string childLinkRef;
  };

  struct ScatterSubportMessage {
    std::string subportName;
    DeterministicQueue::Message message;
  };

  struct GatherDelivery {
    DeterministicQueue::Message masterMessageContext;
    std::map<std::string, DeterministicQueue::Message> subportMessages;
  };

  struct MergedDequeuedMessage {
    std::string connectionId;
    DeterministicQueue::Message message;
  };

  struct GathererSubportRef {
    std::string gathererLinkRef;
    std::string subportName;
  };

  struct GathererTicketStats {
    uint64_t parentTicketCount = 0;
    uint64_t childTicketCount = 0;
  };

  /**
   * Scatter replay recognition pressure for one scatterer.
   *
   * Receipts are bounded by scatter count rather than by elapsed time, so these
   * counts are how an operator sees how close a scatterer is to rotating an epoch
   * and losing recognition of its oldest scatters.
   */
  struct ScatterReceiptStats {
    uint64_t currentEpochCount = 0;
    uint64_t previousEpochCount = 0;
    uint64_t epochCapacity = 0;
  };

  /** Bounded terminal gatherer child outcome pressure for one gatherer. */
  struct GathererChildOutcomeStats {
    uint64_t currentEpochCount = 0;
    uint64_t previousEpochCount = 0;
    uint64_t epochCapacity = 0;
    uint64_t completedRecordedCount = 0;
    uint64_t expiredRecordedCount = 0;
    uint64_t completedReplayHitCount = 0;
    uint64_t expiredLateReplyCount = 0;
    uint64_t identityConflictCount = 0;
    uint64_t unknownChildTokenCount = 0;
    uint64_t rotationCount = 0;
    uint64_t evictionCount = 0;
  };

  /** Size of a job's connection-ID key (multi-queue design §6.1). */
  static constexpr size_t kConnectionIdKeySize = 32;

  /**
   * Creates a job with its connection-ID key (multi-queue design §6.1).
   * InvalidArgument for an invalid job ID or a key that is not 32 bytes. A
   * repeat for an existing job succeeds and keeps the first key.
   */
  absl::Status createJobId(
      absl::string_view jobId,
      absl::string_view connectionIdKey);

  /**
   * The connection-ID key of `jobId` (multi-queue design §6.4). NOT_FOUND
   * when the job does not exist. Changes nothing. The key is a secret: never
   * log it or put it in an error.
   */
  absl::StatusOr<std::string> findConnectionIdKey(absl::string_view jobId) const;

  /**
   * The connection type of any binding, a KV binding included. NOT_FOUND
   * when `connectionId` is not bound, InvalidArgument when it is not a UUID.
   * Changes nothing and admits nothing. The substrate reads it before a KV
   * write, so that a write's FailedPrecondition can only be the key's
   * version (substrate design §17).
   */
  absl::StatusOr<MultiQueueConnectionType> findConnectionType(
      absl::string_view connectionId) const;

  /**
   * One connection's binding in its snapshot form (the
   * `connections_sorted_by_connection_id` entry). NOT_FOUND when the
   * connection does not exist. Reads; admits nothing.
   */
  absl::StatusOr<MultiQueueConnectionBinding> findConnectionBinding(
      absl::string_view connectionId) const;

  /** Parent plus child tickets across every gatherer of every job. */
  uint64_t gathererTicketCount() const;

  folly::coro::Task<absl::Status> co_deleteJobId(
      absl::string_view jobId,
      bool cascade);
  absl::Status createNodeId(absl::string_view nodeId, absl::string_view jobId);
  folly::coro::Task<absl::Status> co_deleteNodeId(
      absl::string_view nodeId,
      bool cascade);

  absl::Status createQueue(
      absl::string_view jobId,
      absl::string_view queueId,
      int64_t pendingAckMaxDurationMillis,
      QueueKind queueKind = QueueKind::kDeterministic);
  absl::Status deleteQueue(absl::string_view jobId, absl::string_view queueId);
  absl::StatusOr<bool> isQueueEmpty(
      absl::string_view jobId,
      absl::string_view queueId) const;
  absl::StatusOr<QueueStats> getQueueStats(
      absl::string_view jobId,
      absl::string_view queueId) const;

  /**
   * Multi-queue design §6.4. `maxConcurrency` is a consumer's replicated
   * `maxConcurrency` (`AddConsumer`), which the leader's deadlock detector
   * reads; it must be 0 for any other type, and is never negative
   * (InvalidArgument). A repeat with the same node, queue, type, and
   * `maxConcurrency` is idempotent; any other repeat is FailedPrecondition.
   */
  absl::Status createConnection(
      absl::string_view connectionId,
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view queueId,
      ConnectionType connectionType,
      int32_t maxConcurrency = 0);
  absl::Status createGathererSubportConnection(
      absl::string_view connectionId,
      absl::string_view nodeId,
      absl::string_view gathererSubportRef,
      ConnectionType connectionType);
  absl::Status createScattererConnection(
      absl::string_view connectionId,
      absl::string_view nodeId,
      const ScattererKey& scattererKey);
  /**
   * Declared KV stores: binds `connectionId` as the KV handle of `kvName` for
   * `nodeId`, a node of `jobId` in a Promise namespace. The binding acts only
   * on that namespace's KV of that name. InvalidArgument for a malformed id
   * or KV name, NotFound for an unknown node, FailedPrecondition for a node
   * of another job or in no Promise namespace. A repeat with the same node and KV name is
   * idempotent; any other repeat is FailedPrecondition. The first binding of
   * a KV creates its store; deleting bindings (or their node) keeps the
   * store, which is deleted with its job. The state machine does not know
   * which KV names an operator declared; the bind path (substrate) checks that
   * and derives the binding's connection id (link_ref = KV name, port_name
   * empty, max_concurrency 0) before it proposes the binding.
   */
  absl::Status createKvConnection(
      absl::string_view connectionId,
      absl::string_view jobId,
      absl::string_view nodeId,
      absl::string_view kvName);
  absl::Status deleteConnection(absl::string_view connectionId);

  absl::Status enqueue(
      absl::string_view connectionId,
      const DeterministicQueue::Message& message);
  absl::StatusOr<DeterministicQueue::Message> enqueueThenDequeueToConsumer(
      absl::string_view enqueueConnectionId,
      absl::string_view dequeueConnectionId,
      const DeterministicQueue::Message& message,
      int64_t currentTimeUnixMicros,
      int32_t maxDeliveryAttempts);
  absl::StatusOr<DeterministicQueue::Message> dequeue(
      absl::string_view connectionId,
      int64_t currentTimeUnixMicros,
      int32_t maxDeliveryAttempts);
  absl::Status ack(absl::string_view connectionId, absl::string_view messageId);
  absl::Status nack(absl::string_view connectionId, absl::string_view messageId);
  // Resolves the queue the way `ack` does and calls
  // `DeterministicQueue::extendAck`.
  absl::Status extendAck(
      absl::string_view connectionId,
      absl::string_view messageId,
      int64_t currentTimeUnixMicros);
  absl::Status nackAll(absl::string_view connectionId);
  /**
   * Multi-queue design §6.5 item 4: requeues every pending message whose
   * auto-nack time is at or before `currentTimeUnixMicros` and expires every
   * gatherer ticket due by then, and returns the number requeued. Walks the
   * expiry indexes of §5 from the front, so it visits only what is due (one
   * peek per index when nothing is), inline and sequentially. Due queues and
   * gatherers are applied in (job id, owner id) order and due child tickets
   * in child-token order, the order of the full scan it replaced; a due
   * parent ticket makes it scan all of its gatherer's child tickets once.
   * InvalidArgument for a negative time.
   */
  folly::coro::Task<absl::StatusOr<uint64_t>> co_nackExpired(
      int64_t currentTimeUnixMicros);
  /**
   * The test oracle for invariant (iii) of the expiry indexes (multi-queue
   * design §5, §13 item 14): the full scan `co_nackExpired` ran before the
   * indexes, unchanged. It visits every queue and every ticket. Tests run it
   * on one replica and `co_nackExpired` on another and compare state and
   * results. Never called in production. It rebuilds the expiry indexes on
   * every exit, so the indexes stay consistent with what it changed.
   */
  folly::coro::Task<absl::StatusOr<uint64_t>> co_nackExpiredByFullScanForTest(
      int64_t currentTimeUnixMicros);
  /**
   * The number of expiry index entries the last `co_nackExpired` examined:
   * owner entries peeked or taken, ticket entries peeked or taken, and child
   * tickets scanned because a parent ticket expired. At most 2 when nothing
   * is due. For tests of the sweep's cost; changes nothing.
   */
  uint64_t lastNackExpiredVisitCount() const;
  /**
   * Recomputes every expiry index from the queues and ticket maps and
   * compares it with the maintained one, pointers included. Internal naming
   * the first difference. For tests; changes nothing.
   */
  absl::Status checkExpiryIndexesForTest() const;
  // `DeterministicQueue::graceLeases` on every queue `co_nackExpired` sweeps.
  // Returns the number of pending messages moved.
  absl::StatusOr<uint64_t> graceLeases(int64_t leaderStartUnixMicros);

  absl::Status createGatherer(
      const GathererKey& gathererKey,
      const std::vector<std::string>& subportNames,
      int64_t defaultTimeoutMillis,
      int64_t pendingAckMaxDurationMillis);
  absl::Status createScatterer(
      const ScattererKey& scattererKey,
      const GathererKey& gathererKey,
      const std::vector<ScatterSubportBinding>& subportBindings,
      int64_t defaultTimeoutMillis);
  absl::Status createGathererParentTicket(
      const GathererKey& gathererKey,
      absl::string_view masterMessageId,
      const std::vector<std::string>& expectedSubportNames,
      const DeterministicQueue::Message& masterMessageContext,
      int64_t expiresAtUnixMicros);
  absl::Status createGathererChildTicket(
      const GathererKey& gathererKey,
      absl::string_view childToken,
      absl::string_view parentMessageId,
      absl::string_view subportName,
      int64_t expiresAtUnixMicros);
  absl::Status fillGathererParentSubportSlot(
      const GathererKey& gathererKey,
      absl::string_view parentMessageId,
      absl::string_view subportName,
      const DeterministicQueue::Message& message);
  absl::Status scatter(
      absl::string_view connectionId,
      const std::vector<ScatterSubportMessage>& subportMessages,
      const DeterministicQueue::Message& masterMessageContext,
      int64_t timeoutMillisOverride,
      int64_t currentTimeUnixMicros);
  absl::StatusOr<std::vector<MergedDequeuedMessage>>
  scatterThenDequeueToConsumers(
      absl::string_view connectionId,
      const std::vector<ScatterSubportMessage>& subportMessages,
      const DeterministicQueue::Message& masterMessageContext,
      int64_t timeoutMillisOverride,
      int64_t currentTimeUnixMicros,
      const std::vector<std::string>& dequeueConnectionIds,
      int32_t maxDeliveryAttempts);
  absl::StatusOr<GatherDelivery> gather(
      absl::string_view connectionId,
      int64_t currentTimeUnixMicros,
      int32_t maxDeliveryAttempts);
  absl::StatusOr<std::optional<GatherDelivery>> enqueueTryGather(
      absl::string_view connectionId,
      const DeterministicQueue::Message& message,
      absl::string_view gatherConnectionId,
      int64_t currentTimeUnixMicros,
      int32_t maxDeliveryAttempts);
  absl::StatusOr<ScattererKey> resolveConnectionScattererKey(
      absl::string_view connectionId) const;
  absl::StatusOr<GathererTicketStats> getGathererTicketStats(
      const GathererKey& gathererKey) const;
  absl::StatusOr<ScatterReceiptStats> getScatterReceiptStats(
      const ScattererKey& scattererKey) const;
  absl::StatusOr<GathererChildOutcomeStats> getGathererChildOutcomeStats(
      const GathererKey& gathererKey) const;
  absl::StatusOr<QueueKey> resolveConnectionQueueKey(
      absl::string_view connectionId) const;
  absl::StatusOr<GathererKey> resolveGathererKeyForDeliveryConnectionId(
      absl::string_view connectionId) const;
  absl::StatusOr<std::optional<GathererSubportRef>>
  resolveConnectionGathererSubportRef(
      absl::string_view connectionId) const;
  absl::StatusOr<std::vector<std::pair<std::string, QueueKey>>>
  getScattererQueueBindingsForConnection(
      absl::string_view connectionId) const;
  absl::StatusOr<std::vector<std::string>> listScattererChildTargetRefs(
      const ScattererKey& scattererKey) const;
  static std::string gathererDeliveryQueueIdFromKey(const GathererKey& gathererKey);

  static absl::StatusOr<GathererSubportRef> parseGathererSubportRef(
      absl::string_view gathererSubportRef);

  /**
   * `CreatePromiseNamespace` (Promise state design §5, §6). The first call
   * creates the arena and registers its task queue in the job under
   * `PromiseArena::taskQueueIdFromKey`. Every call binds the listed nodes.
   * Returns InvalidArgument when `job_id`, `namespace_id` or a node id is
   * not canonical lowercase UUID text, NotFound for an unknown job or node,
   * FailedPrecondition for a node of another job or another namespace or
   * when a new namespace's task queue id is already a queue in the job, and
   * the `createQueue` error for a different ack window.
   */
  absl::Status createPromiseNamespace(
      const PromiseNamespaceKey& namespaceKey,
      const std::vector<std::string>& nodeIds,
      int64_t pendingAckMaxDurationMillis);

  /**
   * Promise commands (Promise state design §5). Each resolves the namespace
   * from the connection's node, calls the matching `PromiseArena` method,
   * and enqueues the task deliveries it returns in the namespace task queue.
   * A connection whose node has no namespace, or a root of another
   * namespace, is NotFound.
   */
  absl::StatusOr<PromiseResultData> createPromise(
      absl::string_view connectionId,
      absl::string_view activationId,
      uint32_t ordinal,
      absl::string_view taskSpec,
      std::optional<int64_t> deadlineUnixMicros,
      int64_t serverTimeUnixMicros,
      const PromiseLimits& limits,
      const std::optional<std::string>& explicitKey = std::nullopt);
  absl::StatusOr<PromiseResultData> fulfillPromise(
      absl::string_view connectionId,
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& value,
      const PromiseLimits& limits);
  absl::StatusOr<PromiseResultData> failPromise(
      absl::string_view connectionId,
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& error,
      const PromiseLimits& limits);
  /**
   * `CancelFuture` (Promise state design §8). Cancelling a CALL root cancels
   * its SERVICE root in the same entry; cancelling a SERVICE root cancels
   * every root its callee activation made, and each of those that is a CALL
   * root cascades the same way (Cancel cascade). A cancelled SERVICE root
   * whose CALL root is still pending completes it as `CANCELLED` (linked
   * completion, design §5).
   */
  absl::StatusOr<PromiseResultData> cancelFuture(
      absl::string_view connectionId,
      absl::string_view rootId,
      absl::string_view reason);

  /**
   * `AbortCall` (Promise state design §5), proposed by the leader's deadlock
   * detector. Re-checks that `rootId` is a SERVICE root of the namespace
   * that is `PENDING`, not cancelled, and whose call delivery is ready: in
   * its call queue and not pending at a consumer, so one nacked back to
   * ready qualifies; if so, fails it with error kind
   * `kind` and completes its CALL root with the same outcome, and the
   * result is `accepted`. Otherwise nothing changes and `accepted` is false.
   * InvalidArgument for a malformed id or a `kind` that is unset or unknown;
   * NotFound for an unknown namespace or a root never created in it.
   */
  absl::StatusOr<PromiseResultData> abortCall(
      absl::string_view jobId,
      absl::string_view namespaceId,
      absl::string_view rootId,
      MultiQueuePromiseErrorKind kind);

  /**
   * `RegisterCallLink` (Promise state design §5, §6). Idempotent on
   * `(jobId, callLink)`. The first call registers the SERVICE port's call
   * queue under `PromiseArena::callQueueIdFor` (several call links to one
   * SERVICE port share it) and adds the link to the callee arena's
   * allowed-links table. A later call that differs in any field is
   * FailedPrecondition. InvalidArgument for a malformed field, NotFound for
   * an unknown job, FailedPrecondition for an unknown callee or producer
   * namespace, or when the call queue id is a queue the callee arena does
   * not own.
   */
  absl::Status registerCallLink(
      absl::string_view jobId,
      absl::string_view callLink,
      absl::string_view calleeNamespaceId,
      absl::string_view servicePort,
      const std::vector<std::string>& producerNamespaceIds,
      int64_t pendingAckMaxDurationMillis);

  /**
   * `CreateCall` (Promise state design §5). `connectionId` must be a
   * producer binding on a call queue; the call link called is the one of
   * that queue whose producers include the caller's namespace, the first by
   * name when several do. A new caller root id creates the `PENDING` CALL
   * root in the caller's namespace, the linked `PENDING` SERVICE root in the
   * callee's namespace, and the call delivery carrying `request` on the call
   * queue, in this one call. A replay changes nothing and reports the stored
   * deadline; a tombstoned id, a used call delivery id, or a create from a
   * settled callee activation is `obsolete`. `rootId` in the result is the
   * caller root.
   */
  absl::StatusOr<PromiseResultData> createCall(
      absl::string_view connectionId,
      absl::string_view activationId,
      uint32_t ordinal,
      absl::string_view request,
      std::optional<int64_t> deadlineUnixMicros,
      int64_t serverTimeUnixMicros,
      const PromiseLimits& limits);
  absl::StatusOr<PromiseResultData> retireFuture(
      absl::string_view connectionId,
      absl::string_view rootId);
  /**
   * `PromiseMaintenanceTick` (Promise state design §6, §8). First, in every
   * arena in namespace key order, reclaims the task-less roots whose
   * deadline is at or before `serverTimeUnixMicros`. Next, the expired-ready
   * sweep: in namespace key order, the task queue and then the call queues
   * (by queue id) of each arena drop their ready messages whose deadline is
   * at or before `serverTimeUnixMicros`, failing their nodes and SERVICE
   * roots `DROPPED` through the drop hooks, linked completion included.
   * Last, again in namespace key order and from each arena's cursor,
   * retired roots that are terminal or ready and have no task delivery left
   * in the task queue, and each retired terminal CALL root together with its
   * terminal SERVICE root once no delivery of it is left in its call queue.
   * Every reclaimed root and every swept message spends one unit of
   * `limits.maintenanceBudgetPerTick`, in that phase order; 0 means no
   * limit. `serverTimeUnixMicros` 0 does no deadline expiry and no sweep; a
   * negative value is INVALID_ARGUMENT. Reports the reclaimed roots in
   * `reclaimedRootCount`.
   */
  absl::StatusOr<PromiseResultData> promiseMaintenanceTick(
      const PromiseLimits& limits,
      int64_t serverTimeUnixMicros);

  /**
   * The test oracle for `promiseMaintenanceTick` (Promise state design §8
   * invariants 2 and 3, §13): the tick as it ran before the reclaim
   * candidates and the owner sets, unchanged. Every phase visits every
   * arena, every task and call queue, and every root. Tests run it on one
   * replica and `promiseMaintenanceTick` on another and compare results and
   * snapshot bytes. It rebuilds the owner sets and every arena's candidates
   * on every exit, so they stay consistent with what it changed. Never
   * called in production.
   */
  absl::StatusOr<PromiseResultData> promiseMaintenanceTickByFullScanForTest(
      const PromiseLimits& limits,
      int64_t serverTimeUnixMicros);

  /**
   * What the last `promiseMaintenanceTick` did, for tests of its cost and of
   * the cursor cases a history reached. Not replicated state.
   */
  struct PromiseTickStats {
    // Owner entries peeked or taken (root-deadline and ready-deadline sets),
    // candidates visited (the SERVICE step and the walks), roots reclaimed.
    uint64_t visitCount = 0;
    // Roots reclaimed by the deadline phase.
    uint64_t expiredRootCount = 0;
    // Messages the expired-ready sweep dropped from task and call queues.
    uint64_t sweptTaskMessageCount = 0;
    uint64_t sweptCallMessageCount = 0;
    // SERVICE candidates the SERVICE→CALL step visited (part of
    // visitCount), and CALL roots it added to candidates.
    uint64_t serviceStepVisitCount = 0;
    uint64_t propagatedCallRootCount = 0;
    // Arena walks the budget stopped, that reclaimed after wrapping, whose
    // CALL pair overshot the budget, and whose budget ran out on the last
    // root of [cursor, end) (`PromiseReclaimWalkStats`).
    uint64_t budgetStoppedWalkCount = 0;
    uint64_t wrappedWalkCount = 0;
    uint64_t pairOvershootWalkCount = 0;
    uint64_t firstRangeEndedOnBudgetWalkCount = 0;
  };

  /**
   * The number of index entries the last `promiseMaintenanceTick` examined:
   * `PromiseTickStats::visitCount`. At most 2 when nothing is due and no
   * arena has a candidate. It does not count the tick's two passes over the
   * namespace map that skip arenas with no candidate (Promise state design
   * §8). Changes nothing.
   */
  uint64_t lastPromiseTickVisitCount() const;

  /** The stats of the last `promiseMaintenanceTick`. Changes nothing. */
  const PromiseTickStats& lastPromiseTickStatsForTest() const;

  /**
   * Recomputes the Promise tick's owner sets (root-deadline and
   * ready-deadline, Promise state design §4) from the arenas and queues and
   * compares them with the maintained ones, pointers included, then checks
   * §8 invariant 1: every reclaimable root is a candidate of its arena. A
   * reclaimable CALL root whose SERVICE root is a SERVICE candidate of the
   * callee arena counts as covered, since the tick moves that candidate onto the
   * CALL root before any walk. Internal naming the first difference. For
   * tests; changes nothing.
   */
  absl::Status checkPromiseIndexesForTest() const;

  /**
   * The resolve read (Promise state design §7). Changes nothing. `epoch` is
   * the caller's delivery epoch; the caller compares it with the returned
   * `deliveryEpoch`.
   */
  absl::StatusOr<PromiseResultData> resolvePromiseNode(
      absl::string_view connectionId,
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch) const;

  /**
   * The await read (Promise state design §7) for a root of the namespace of
   * a connection's node. See `PromiseArena::readFuture`. Changes nothing.
   */
  absl::StatusOr<PromiseResultData> readFuture(
      absl::string_view connectionId,
      absl::string_view rootId) const;

  /** Returns the task queue key of the namespace of a connection's node. */
  absl::StatusOr<QueueKey> resolvePromiseTaskQueueKey(
      absl::string_view connectionId) const;

  /** A node's Promise namespace and the id of its task queue. */
  struct PromiseNamespaceForNode {
    PromiseNamespaceKey namespaceKey;
    std::string taskQueueId;
  };

  /**
   * Returns the Promise namespace a node of `jobId` belongs to. NOT_FOUND
   * when the node is in no namespace of that job. Changes nothing.
   */
  absl::StatusOr<PromiseNamespaceForNode> findPromiseNamespaceForNode(
      absl::string_view jobId,
      absl::string_view nodeId) const;

  /**
   * Returns the ids of the Promise roots changed since the last call, sorted
   * and unique, and clears them: the roots each arena recorded, and every
   * root of a namespace that lost a node (`DeleteNodeId`) or was deleted
   * (`DeleteJobId`). The state machine calls it after every entry (Promise
   * state design §7). Visits only the arenas flagged since the last call
   * (Promise state design §4).
   */
  std::vector<std::string> takeChangedPromiseRootIds();

  /** The number of arenas the last `takeChangedPromiseRootIds` visited. */
  uint64_t lastChangedRootArenaVisitCount() const;

  /** Returns the arena of a namespace, or nullptr when there is none. */
  const PromiseArena* findPromiseArena(
      const PromiseNamespaceKey& namespaceKey) const;

  /**
   * The replicated inputs of the leader's call deadlock detector (substrate
   * design §15.2): every call queue with its consumers' `maxConcurrency`, and
   * every call delivery still in a call queue with its callee root, its
   * caller root, and the consumer it is handed out to.
   */
  struct CallWaitView {
    struct ServiceConsumer {
      std::string connectionId;
      int32_t maxConcurrency = 0;
    };
    struct CallQueue {
      QueueKey queueKey;
      // Consumer bindings on the queue, by connection id.
      std::vector<ServiceConsumer> consumers;
    };
    struct CallDelivery {
      std::string jobId;
      std::string calleeNamespaceId;
      std::string calleeRootId;
      std::string callerRootId;
      std::string messageId;
      QueueKey callQueueKey;
      // The consumer the delivery is handed out to; unset while it is ready.
      std::optional<std::string> pendingConnectionId;
      // The SERVICE root is PENDING and not cancelled: the call is
      // outstanding.
      bool outstanding = false;
    };
    // By queue key.
    std::vector<CallQueue> callQueues;
    // By call queue key, then message id.
    std::vector<CallDelivery> callDeliveries;
  };

  /**
   * Builds the `CallWaitView` of the current state. Changes nothing. Cost is
   * linear in the call queues, their bindings, and the messages they hold
   * (each a logarithmic index lookup); other roots and queues are not read.
   */
  CallWaitView buildCallWaitView() const;

  /**
   * Declared KV store writes. Each resolves the KV of the command's KV
   * binding and runs the matching `KvStoreTable` write with `logIndex`, the
   * Raft log index of the entry, as the version. NotFound for an unknown
   * connection; FailedPrecondition for a connection that is not a KV
   * binding.
   */
  KvOutcome kvCreateIfAbsent(
      const MultiQueueKvCommand& command,
      uint64_t logIndex);
  KvOutcome kvCompareAndSet(
      const MultiQueueKvCommand& command,
      uint64_t logIndex);
  KvOutcome kvDelete(const MultiQueueKvCommand& command, uint64_t logIndex);

  /**
   * Declared KV store reads, resolved like the writes; see
   * `KvStoreTable::get` and `KvStoreTable::list`. Change nothing.
   */
  KvOutcome kvGet(const MultiQueueKvGetRequest& request) const;
  KvOutcome kvList(const MultiQueueKvListRequest& request) const;

  /** Returns the declared KV stores. */
  const KvStoreTable& kvStoreTable() const;

  /**
   * Builds the snapshot, and the KV stores unless `scope` leaves them out.
   */
  folly::coro::Task<absl::StatusOr<MultiQueueSnapshotState>>
  co_buildSnapshotState(SnapshotScope scope = SnapshotScope::kFull) const;
  /**
   * Restores a snapshot. Restore changes nothing when it fails. A snapshot
   * whose reserved thread table field (multi-queue design §8 item 7) holds a
   * thread head or a thread driver is refused; an empty table is ignored.
   */
  folly::coro::Task<absl::Status> co_restoreSnapshotState(
      const MultiQueueSnapshotState& snapshotState);

 private:
  struct ScattererState {
    std::string gathererId;
    std::map<std::string, std::string> subportToChildLinkRef;
    int64_t defaultTimeoutMillis = 0;
    // Accepted scatter master message IDs, rotated in two epochs exactly like the
    // per-queue message ID tombstones. Receipts must outlive the tickets they
    // describe: tickets are erased when the grouped gather delivery is
    // materialized, while a replay can still arrive afterwards.
    absl::btree_set<PackedUuid> currentEpochScatterReceipts;
    absl::btree_set<PackedUuid> previousEpochScatterReceipts;
    uint32_t currentEpochScatterReceiptCount = 0;
  };

  struct GathererParentSubportSlotState {
    bool filled = false;
    DeterministicQueue::Message message;
  };

  struct GathererParentTicketState {
    std::set<std::string> expectedSubportNames;
    std::map<std::string, GathererParentSubportSlotState> subportSlotsByName;
    DeterministicQueue::Message masterMessageContext;
    int64_t expiresAtUnixMicros = 0;
  };

  struct GathererChildTicketState {
    std::string parentMessageId;
    std::string subportName;
    int64_t expiresAtUnixMicros = 0;
  };

  /** Terminal classification retained after an active child ticket is erased. */
  enum class GathererChildOutcomeDisposition {
    /** The child output was accepted into its parent slot. */
    kCompleted,
    /** The child ticket expired before an output was accepted. */
    kExpired,
  };

  struct GathererChildOutcomeState {
    PackedUuid parentMessageId;
    std::string subportName;
    GathererChildOutcomeDisposition disposition;
    std::optional<PackedUuid> acceptedOutputMessageId;
  };

  using ParentTicketTable = std::map<std::string, GathererParentTicketState>;
  using ChildTicketTable = std::map<std::string, GathererChildTicketState>;

  struct GathererState {
    std::set<std::string> subportNames;
    int64_t defaultTimeoutMillis = 0;
    int64_t pendingAckMaxDurationMillis = 0;
    std::map<std::string, GathererParentTicketState> parentTicketsByMasterMessageId;
    std::map<std::string, GathererChildTicketState> childTicketsByChildToken;
    absl::btree_map<PackedUuid, GathererChildOutcomeState>
        currentEpochChildOutcomesByChildToken;
    absl::btree_map<PackedUuid, GathererChildOutcomeState>
        previousEpochChildOutcomesByChildToken;
    uint32_t currentEpochChildOutcomeCount = 0;
    uint64_t childOutcomeCompletedRecordedCount = 0;
    uint64_t childOutcomeExpiredRecordedCount = 0;
    uint64_t childOutcomeCompletedReplayHitCount = 0;
    uint64_t childOutcomeExpiredLateReplyCount = 0;
    uint64_t childOutcomeIdentityConflictCount = 0;
    uint64_t childOutcomeUnknownTokenCount = 0;
    uint64_t childOutcomeRotationCount = 0;
    uint64_t childOutcomeEvictionCount = 0;
    std::shared_ptr<DeterministicQueue> deliveryQueue;
    // The expiry indexes over the two ticket maps (multi-queue design §5).
    // Changed only by the ticket helpers (`_insertParentTicket` and the
    // rest) and the rebuild; never serialized.
    TicketExpirySet<> parentTicketExpiries;
    TicketExpirySet<> childTicketExpiries;
  };

  /**
   * A gatherer as its ticket helpers see it: the keys its owner expiry entry
   * points at, and its state.
   */
  struct GathererTicketOwner {
    const std::string* jobKey = nullptr;
    const std::string* gathererKey = nullptr;
    GathererState* state = nullptr;
  };

  struct JobState {
    // The job's 32-byte connection-ID key (multi-queue design §6.4).
    std::string connectionIdKey;
    std::map<std::string, std::shared_ptr<DeterministicQueue>> queuesById;
    std::map<std::string, QueueKind> queueKindsById;
    std::map<std::string, ScattererState> scatterersById;
    std::map<std::string, GathererState> gatherersById;
    std::set<std::string> nodeIds;
    std::set<std::string> connectionIds;
    std::map<std::string, std::set<std::string>> connectionIdsByQueueId;
  };

  struct NodeBinding {
    std::string jobId;
    std::set<std::string> connectionIds;
    std::map<std::string, std::set<std::string>> connectionIdsByQueueId;
  };

  struct ConnectionBinding {
    std::string nodeId;
    std::optional<QueueKey> queueKey;
    std::optional<GathererSubportRef> gathererSubportRef;
    std::optional<ScattererKey> scattererKey;
    ConnectionType connectionType;
    std::weak_ptr<DeterministicQueue> queueRef;
    // A consumer's maxConcurrency (multi-queue design §5 item 3); 0 for any
    // other type.
    int32_t maxConcurrency = 0;
    // The KV a KV binding names; set on kKv only.
    std::optional<std::string> kvName;
  };

  static MultiQueueConnectionBinding _toProtoConnectionBinding(
      const std::string& connectionId,
      const ConnectionBinding& binding);
  absl::Status _validateJobId(absl::string_view jobId) const;
  absl::Status _validateNodeId(absl::string_view nodeId) const;
  absl::Status _validateQueueId(absl::string_view queueId) const;
  absl::Status _validateQueueKey(const QueueKey& queueKey) const;
  absl::Status _validateConnectionId(absl::string_view connectionId) const;
  absl::Status _validateScattererId(absl::string_view scattererId) const;
  absl::Status _validateGathererId(absl::string_view gathererId) const;
  absl::Status _validateScattererKey(const ScattererKey& scattererKey) const;
  absl::Status _validateGathererKey(const GathererKey& gathererKey) const;
  /**
   * Validates a gatherer correlation identifier (a scatter master message ID or a
   * sidecar-derived child token). Both are canonical UUID strings.
   */
  absl::Status _validateCorrelationId(
      absl::string_view fieldName,
      absl::string_view correlationId) const;
  absl::Status _validateSubportName(absl::string_view subportName) const;
  absl::StatusOr<std::map<std::string, std::string>> _normalizeSubportBindings(
      const std::vector<ScatterSubportBinding>& subportBindings) const;
  absl::StatusOr<std::set<std::string>> _normalizeSubportNames(
      const std::vector<std::string>& subportNames) const;
  absl::Status _validateMessageShape(
      const DeterministicQueue::Message& message,
      absl::string_view fieldPrefix) const;
  absl::StatusOr<GathererKey> _parseGathererLinkRef(
      absl::string_view gathererLinkRef) const;
  absl::Status _enqueueToGathererSubportRef(
      const GathererSubportRef& gathererSubportRef,
      const DeterministicQueue::Message& message);
  absl::Status _enqueueToScattererChildTarget(
      absl::string_view jobId,
      absl::string_view childTargetRef,
      const DeterministicQueue::Message& message);
  /**
   * Validates that enqueueing `message` to `childTargetRef` would succeed for a
   * scatter that has not been materialized yet, without mutating anything. Used to
   * preflight a whole fanout so an expected conflict cannot leave partially
   * materialized state behind.
   *
   * "For a new scatter" matters: the child ticket and parent ticket this fanout
   * needs are created by the same operation, so their absence is expected here
   * and is not treated as a failure. What is checked is everything that is
   * already knowable -- the target resolves, and for a queue target the child
   * message ID is not already present or tombstoned there.
   */
  absl::Status _canEnqueueToScattererChildTargetForNewScatter(
      absl::string_view jobId,
      absl::string_view childTargetRef,
      absl::string_view plannedSubportName,
      const DeterministicQueue::Message& message) const;
  absl::Status _canEnqueueToGathererSubportRefForNewScatter(
      const GathererSubportRef& gathererSubportRef,
      absl::string_view plannedSubportName,
      const DeterministicQueue::Message& message) const;
  /**
   * Validates that the matching create call would succeed, without mutating.
   * The mutating create calls delegate to these, so preflight and apply can
   * never disagree about whether an operation is admissible.
   */
  absl::Status _canCreateGathererParentTicket(
      const GathererKey& gathererKey,
      absl::string_view masterMessageId,
      const std::vector<std::string>& expectedSubportNames,
      const DeterministicQueue::Message& masterMessageContext,
      int64_t expiresAtUnixMicros) const;
  absl::Status _canCreateGathererChildTicket(
      const GathererKey& gathererKey,
      absl::string_view childToken,
      absl::string_view parentMessageId,
      absl::string_view subportName,
      int64_t expiresAtUnixMicros) const;
  /**
   * The part of the child ticket precondition that does not depend on the
   * parent ticket already existing, validated against a caller-supplied
   * expected subport set instead.
   *
   * Scatter preflight needs this: it validates a whole fanout before creating
   * anything, so at preflight time the parent ticket does not exist yet.
   */
  absl::Status _canCreateGathererChildTicketAgainstExpectedSubports(
      const GathererKey& gathererKey,
      absl::string_view childToken,
      absl::string_view parentMessageId,
      absl::string_view subportName,
      const std::set<std::string>& expectedSubportNames,
      int64_t expiresAtUnixMicros) const;
  static uint32_t _scatterReceiptEpochCapacity();
  static uint32_t _gathererChildOutcomeEpochCapacity();
  static bool _hasScatterReceipt(
      const ScattererState& scattererState,
      absl::string_view masterMessageId);
  static absl::Status _recordScatterReceipt(
      ScattererState* scattererState,
      absl::string_view masterMessageId);
  static const GathererChildOutcomeState* _findGathererChildOutcome(
      const GathererState& gathererState,
      absl::string_view childToken);
  static absl::Status _recordGathererChildOutcome(
      GathererState* gathererState,
      absl::string_view childToken,
      GathererChildOutcomeState outcome);
  absl::Status _scatterForScattererKey(
      const ScattererKey& scattererKey,
      const std::vector<ScatterSubportMessage>& subportMessages,
      const DeterministicQueue::Message& masterMessageContext,
      int64_t timeoutMillisOverride,
      int64_t currentTimeUnixMicros);
  /**
   * The binding of a connection for every operation but the KV ones.
   * InvalidArgument for a malformed id, NotFound for an unknown connection,
   * FailedPrecondition for a KV binding: a KV handle is only a KV handle.
   */
  absl::StatusOr<const ConnectionBinding*> _getBinding(
      absl::string_view connectionId) const;
  /**
   * The binding of a connection for the KV operations only. InvalidArgument
   * for a malformed id, NotFound for an unknown connection,
   * FailedPrecondition for a binding that is not a KV binding.
   */
  absl::StatusOr<const ConnectionBinding*> _getKvBinding(
      absl::string_view connectionId) const;
  /** The binding of a connection of any type, or NotFound. */
  absl::StatusOr<const ConnectionBinding*> _findAnyBinding(
      absl::string_view connectionId) const;
  absl::StatusOr<NodeBinding*> _getNodeById(absl::string_view nodeId);
  absl::StatusOr<const NodeBinding*> _getNodeById(absl::string_view nodeId) const;
  absl::StatusOr<JobState*> _getJobById(absl::string_view jobId);
  absl::StatusOr<const JobState*> _getJobById(absl::string_view jobId) const;
  absl::StatusOr<QueueKind> _getQueueKindByKey(const QueueKey& queueKey) const;
  absl::StatusOr<std::shared_ptr<DeterministicQueue>> _getQueueByKey(
      const QueueKey& queueKey);
  absl::StatusOr<std::shared_ptr<const DeterministicQueue>>
  _getQueueByKey(
      const QueueKey& queueKey) const;
  absl::StatusOr<JobState*> _getJobByGathererKey(const GathererKey& gathererKey);
  absl::StatusOr<const JobState*> _getJobByGathererKey(
      const GathererKey& gathererKey) const;

  static absl::StatusOr<ConnectionType> _fromProtoConnectionType(
      MultiQueueConnectionType connectionType);
  static MultiQueueConnectionType _toProtoConnectionType(
      ConnectionType connectionType);
  static absl::StatusOr<QueueKind> _fromProtoQueueKind(
      MultiQueueQueueKind queueKind);
  static MultiQueueQueueKind _toProtoQueueKind(QueueKind queueKind);
  static std::string _formatQueueKey(const QueueKey& queueKey);
  static DeterministicQueue::Message _toGathererDeliveryQueueMessage(
      const GatherDelivery& delivery);
  static absl::StatusOr<GatherDelivery> _fromGathererDeliveryQueueMessage(
      const DeterministicQueue::Message& message);
  absl::Status _materializeSatisfiedGathererParentTickets(
      const GathererKey& gathererKey,
      GathererState* gathererState);

  absl::StatusOr<PromiseArena*> _resolvePromiseArena(
      absl::string_view connectionId);
  absl::StatusOr<const PromiseArena*> _resolvePromiseArena(
      absl::string_view connectionId) const;
  absl::StatusOr<std::shared_ptr<DeterministicQueue>> _getPromiseTaskQueue(
      const PromiseArena& arena) const;
  /** Returns the arena whose task queue is `queueKey`, or nullptr. */
  PromiseArena* _findPromiseArenaByTaskQueue(const QueueKey& queueKey);
  const PromiseArena* _findPromiseArenaByTaskQueue(
      const QueueKey& queueKey) const;
  /** Returns the callee arena whose call queue is `queueKey`, or nullptr. */
  PromiseArena* _findPromiseArenaByCallQueue(const QueueKey& queueKey);
  const PromiseArena* _findPromiseArenaByCallQueue(
      const QueueKey& queueKey) const;
  /**
   * Multi-queue design §6.4 item 6: on a call queue, a producer binding only
   * for a node of one of the registered producer namespaces of a call link
   * of that queue. FailedPrecondition otherwise; OK for any other queue.
   */
  absl::Status _checkCallQueueProducer(
      const QueueKey& queueKey,
      absl::string_view connectionId,
      absl::string_view nodeId) const;
  /**
   * Returns the call queue key of a SERVICE root of `calleeArena`, found
   * through its linked CALL root's call link. Internal when a link is
   * broken.
   */
  absl::StatusOr<QueueKey> _serviceRootCallQueueKey(
      const PromiseArena& calleeArena,
      const PackedUuid& rootId,
      const PromiseRoot& root) const;
  /**
   * The call drop hook (Promise state design §6): fails the SERVICE root of
   * each dropped call delivery, in drop order, and completes its CALL root
   * with the same outcome (linked completion, §5).
   */
  absl::Status _applyPromiseCallDrops(
      PromiseArena* arena,
      const std::vector<std::string>& droppedMessageIds);
  /**
   * Linked completion (Promise state design §5): gives the CALL root linked
   * to the terminal SERVICE root `serviceRootId` of `calleeArena` the same
   * state and outcome. Internal when the link is broken.
   */
  absl::Status _completeLinkedCallRoot(
      const PromiseArena& calleeArena,
      const PackedUuid& serviceRootId);
  /**
   * The cancel cascade (Promise state design §8) after `rootId` of
   * `namespaceKey` was cancelled: breadth first, each cancelled CALL root
   * cancels its SERVICE root, and each cancelled SERVICE root completes its
   * CALL root and cancels every root of its callee activation.
   */
  absl::Status _cascadeCancel(
      const PromiseNamespaceKey& namespaceKey,
      const PackedUuid& rootId,
      absl::string_view reason);
  /**
   * The expired-ready sweep (Promise state design §6, §8) within `budget`
   * (0 is no limit): takes the due task and call queues from
   * `promiseReadyOwners_`, sorts them into the full scan's order (namespace
   * key; the task queue, then call queues by id), drops their expired ready
   * messages, adds them to `*spent` and applies the drop hooks. Queues a
   * spent budget did not reach stay due.
   */
  absl::Status _sweepExpiredReadyDeliveries(
      uint64_t budget,
      int64_t serverTimeUnixMicros,
      uint64_t* spent);
  /** The body of `promiseMaintenanceTickByFullScanForTest`, the old tick. */
  absl::StatusOr<PromiseResultData> _promiseMaintenanceTickByFullScan(
      const PromiseLimits& limits,
      int64_t serverTimeUnixMicros);
  /**
   * The expired-ready sweep as it was before the ready owner set, unchanged:
   * every arena's task queue and call queues. The body of the oracle's
   * sweep phase; never called in production.
   */
  absl::Status _sweepExpiredReadyDeliveriesByFullScan(
      uint64_t budget,
      int64_t serverTimeUnixMicros,
      uint64_t* spent);
  /**
   * Runs `callable`, a call on `*arena` that can change its root-deadline
   * index, and keeps the arena's entry in `promiseDeadlineOwners_` up to
   * date: it reads the index's first key before and after, on success and
   * on failure, and replaces the entry when it moved. Every call that can
   * move that key goes through here (Promise state design §4). Internal,
   * without calling, when the arena is not the one its key names in
   * `promiseArenasByNamespace_`.
   */
  template <typename Callable>
  std::invoke_result_t<Callable&> _withPromiseDeadlineTracked(
      PromiseArena* arena,
      Callable&& callable);
  /**
   * A delivery left a Promise task queue (`callQueue` false) or call queue
   * (`callQueue` true) of `arena`, acked or dropped: its root, or its
   * SERVICE root, becomes a reclaim candidate (Promise state design §8).
   * The one multi-queue site that feeds candidates from a queue; an id that
   * is no delivery of the arena changes nothing.
   */
  void _promiseDeliveryLeftQueue(
      PromiseArena* arena,
      bool callQueue,
      absl::string_view messageId);
  /**
   * Whether the SERVICE root a CALL root of job `jobId` links to may go:
   * terminal, and no delivery of it left in its call queue (design §8).
   */
  std::function<bool(const PromiseLinkedRoot&)> _linkedServiceIsReclaimable(
      const std::string& jobId) const;
  /** `_linkedServiceIsReclaimable` and the reclaim of that SERVICE root. */
  PromiseLinkedServiceReclaim _linkedServiceReclaim(const std::string& jobId);
  /** Clears and rebuilds the Promise owner sets and every arena's candidates. */
  void _rebuildPromiseIndexes();
  /**
   * Returns the arena whose namespace owns `queueKey` as its task queue or
   * one of its call queues, or nullptr.
   */
  const PromiseArena* _findPromiseArenaByReservedQueue(
      const QueueKey& queueKey) const;
  /**
   * Returns FailedPrecondition when `queueKey` is a Promise namespace task
   * queue. Only the state machine enqueues there;
   * `writer` names the refused caller in the log.
   */
  absl::Status _checkNotPromiseTaskQueue(
      const QueueKey& queueKey,
      absl::string_view writer) const;
  /**
   * Returns FailedPrecondition when a scatterer child link resolves to a Promise
   * namespace task queue, either as a producer connection id or as a queue id
   * of `jobId`.
   */
  absl::Status _checkScattererChildLinkNotPromiseTaskQueue(
      absl::string_view jobId,
      absl::string_view childLinkRef) const;
  /**
   * Returns the check an arena calls before it plans a task delivery: whether
   * `queue` would accept the delivery's message (Promise state design §6).
   */
  static PromiseDeliveryCheck _promiseDeliveryCheck(
      const std::shared_ptr<DeterministicQueue>& queue);
  /**
   * Enqueues task deliveries returned by an arena, in order. The arena
   * checked each one with `_promiseDeliveryCheck` first, so a failure means
   * the arena and its queue disagree, and it is Internal.
   */
  absl::Status _enqueuePromiseTaskDeliveries(
      const PromiseArena& arena,
      DeterministicQueue* queue,
      const std::vector<PromiseTaskDelivery>& deliveries);
  /**
   * The drop hook (Promise state design §6): fails the root of each dropped
   * task delivery, in drop order.
   */
  absl::Status _applyPromiseTaskDrops(
      PromiseArena* arena,
      const std::vector<std::string>& droppedMessageIds);
  absl::StatusOr<PromiseResultData> _completePromise(
      absl::string_view connectionId,
      absl::string_view rootId,
      uint32_t index,
      uint32_t epoch,
      const MultiQueuePromiseOutcome& outcome,
      bool failure,
      const PromiseLimits& limits);
  /**
   * Restores the Promise namespaces of a snapshot against the restored jobs
   * and nodes, with the checks of Promise state design §10, and rebuilds the
   * node-to-namespace index. Changes nothing in this multi-queue.
   */
  absl::Status _restorePromiseNamespaces(
      const MultiQueueSnapshotState& snapshotState,
      const std::map<std::string, JobState>& candidateJobsById,
      const std::map<std::string, NodeBinding>& candidateNodeBindingsById,
      std::map<PromiseNamespaceKey, PromiseArena>* candidatePromiseArenas,
      std::map<std::string, PromiseNamespaceKey>*
          candidatePromiseNamespaceByNodeId,
      std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>*
          candidateCalleeNamespaceByCallLink,
      std::map<QueueKey, PromiseNamespaceKey>*
          candidatePromiseNamespaceByCallQueue) const;
  /**
   * The call checks of Promise state design §10 over restored arenas: each
   * call link's namespaces and call queue, each call queue message, and each
   * linked root. Fills the two derived call indexes. Changes nothing in this
   * multi-queue.
   */
  absl::Status _restorePromiseCallLinks(
      const std::map<std::string, JobState>& candidateJobsById,
      const std::map<QueueKey, const QueueSnapshotState*>& queueSnapshotsByKey,
      const std::map<PromiseNamespaceKey, PromiseArena>& candidatePromiseArenas,
      std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>*
          candidateCalleeNamespaceByCallLink,
      std::map<QueueKey, PromiseNamespaceKey>*
          candidatePromiseNamespaceByCallQueue) const;
  /**
   * Resolves a KV binding to its KV. NotFound for an unknown connection,
   * FailedPrecondition for a connection that is not a KV binding.
   */
  absl::StatusOr<KvStoreKey> _resolveKvStore(
      absl::string_view connectionId) const;
  void _removeNodeFromPromiseNamespace(absl::string_view nodeId);
  void _deletePromiseNamespacesOfJob(absl::string_view jobId);

  /**
   * Runs `callable`, a call on `queue`, the queue at `queueKey`, and keeps
   * the queue's entry in `queueExpiryOwners_` up to date: it reads the
   * queue's earliest auto-nack time before and after the call, whether the
   * call succeeded or failed, and replaces the entry when the time changed.
   * It keeps the queue's entry in `promiseReadyOwners_` the same way from
   * its earliest ready deadline, for a Promise task or call queue only.
   * Every call that can move either time goes through here: enqueue into a
   * task or call queue and `dropExpiredReady` included. Internal, without
   * calling, when `queueKey` does not name `queue` in `jobsById_`: a broken
   * invariant, since bindings go with their queue and a gatherer's delivery
   * queue only with its job.
   */
  template <typename Callable>
  std::invoke_result_t<Callable&> _withQueueExpiryTracked(
      const QueueKey& queueKey,
      const DeterministicQueue* queue,
      Callable&& callable);
  /** Erases the queue's owner entry; called before its map entry goes. */
  void _eraseQueueExpiryOwner(
      const std::string& jobKey,
      const std::string& queueKey,
      const DeterministicQueue& queue);
  /** Resolves a gatherer for the ticket helpers. Internal when missing. */
  absl::StatusOr<GathererTicketOwner> _gathererTicketOwner(
      const GathererKey& gathererKey);
  /** The earliest expiry of any ticket of the gatherer, or nullopt. */
  static std::optional<int64_t> _earliestTicketExpiry(
      const GathererState& gathererState);
  /**
   * Replaces the gatherer's entry in `gathererExpiryOwners_` when its
   * earliest ticket expiry moved from `before`.
   */
  void _updateGathererExpiryOwner(
      const GathererTicketOwner& owner,
      std::optional<int64_t> before);
  /**
   * The ticket helpers: the only code outside restore that changes the
   * ticket maps. Each keeps the map, the gatherer's ticket index and its
   * owner entry together; an index entry is erased before its map entry.
   * The erase helpers return the iterator after the erased ticket.
   */
  void _insertParentTicket(
      const GathererTicketOwner& owner,
      std::string masterMessageId,
      GathererParentTicketState ticket);
  ParentTicketTable::iterator _eraseParentTicket(
      const GathererTicketOwner& owner,
      ParentTicketTable::iterator ticketIt);
  void _insertChildTicket(
      const GathererTicketOwner& owner,
      std::string childToken,
      GathererChildTicketState ticket);
  ChildTicketTable::iterator _eraseChildTicket(
      const GathererTicketOwner& owner,
      ChildTicketTable::iterator ticketIt);
  /**
   * Erases the owner entries of the job's queues and gatherers and its
   * gatherers' ticket indexes; called before the job's map entry goes.
   */
  void _eraseJobExpiryIndexes(
      std::map<std::string, JobState>::iterator jobIt);
  /** Clears and rebuilds every expiry index from the maps and queues. */
  void _rebuildExpiryIndexes();
  /** The body of `co_nackExpiredByFullScanForTest`, the old full scan. */
  folly::coro::Task<absl::StatusOr<uint64_t>> _co_nackExpiredByFullScan(
      int64_t currentTimeUnixMicros);
  /** The body of `co_nackExpired` (multi-queue design §6.5 item 4). */
  absl::StatusOr<uint64_t> _nackExpiredFromIndexes(
      int64_t currentTimeUnixMicros);

  std::map<std::string, JobState> jobsById_;
  std::map<std::string, NodeBinding> nodeBindingsById_;
  std::map<std::string, ConnectionBinding> connectionBindingsById_;
  std::map<PromiseNamespaceKey, PromiseArena> promiseArenasByNamespace_;
  // Derived from the arenas' node sets.
  std::map<std::string, PromiseNamespaceKey> promiseNamespaceByNodeId_;
  // Derived from the arenas' allowed-links tables (Promise state design §4):
  // (job id, call link) to the callee namespace, and each call queue to the
  // callee namespace that owns it.
  std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>
      calleeNamespaceByCallLink_;
  std::map<QueueKey, PromiseNamespaceKey> promiseNamespaceByCallQueue_;
  // Declared KV stores of every namespace, erased with the job's namespaces.
  KvStoreTable kvStoreTable_;
  // Changed roots of arenas deleted by the entry being applied; see
  // takeChangedPromiseRootIds().
  std::set<std::string> changedRootIdsOfDeletedArenas_;
  // Namespaces whose arenas changed a root in the entry being applied
  // (Promise state design §4, §7). Every arena in promiseArenasByNamespace_
  // points at it, so it lives behind a pointer that a move of the
  // multi-queue keeps.
  std::unique_ptr<PromiseChangedArenaSink> changedArenaSink_ =
      std::make_unique<PromiseChangedArenaSink>();
  // Arenas visited by the last takeChangedPromiseRootIds().
  uint64_t lastChangedRootArenaVisitCount_ = 0;
  // The expiry indexes (multi-queue design §5): one entry per queue with a
  // pending message, keyed by its earliest auto-nack time, and one per
  // gatherer with a ticket, keyed by its earliest ticket expiry. Their
  // pointers point at keys of jobsById_ and of each job's queuesById and
  // gatherersById. Never serialized; rebuilt on restore.
  OwnerExpirySet<> queueExpiryOwners_;
  OwnerExpirySet<> gathererExpiryOwners_;
  // Index entries examined by the last co_nackExpired.
  uint64_t lastNackExpiredVisitCount_ = 0;
  // The Promise tick's owner sets (Promise state design §4): one entry per
  // arena with a root deadline, (earliest deadline, the two strings of its
  // key in promiseArenasByNamespace_), and one per Promise task or call
  // queue with a ready deadline, (earliest deadline, its job key, its queue
  // key). Never serialized; rebuilt on restore.
  OwnerExpirySet<> promiseDeadlineOwners_;
  OwnerExpirySet<> promiseReadyOwners_;
  // What the last promiseMaintenanceTick did.
  PromiseTickStats lastPromiseTickStats_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
