#pragma once

#include <atomic>
#include <cstdint>
#include <functional>
#include <memory>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <shared_mutex>
#include <string>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/replicated_state_machine_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.pb.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/log_synchronized_time_source.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * High-level multi-queue substrate adapter over ReplicatedStateMachineService.
 *
 * Lifecycle:
 * - Construct with one replicated command executor instance.
 * - Call start() before serving requests.
 * - Reuse for manager/node request handlers.
 * - Call stop() before teardown.
 * - start() registers the adapter as a leadership observer on the executor
 *   and starts the replicated time sampler; stop() undoes both.
 *
 * Thread safety:
 * - Thread-safe for concurrent callers.
 * - The Promise reads read the state machine directly. They take the state
 *   machine's mutex, which its apply also holds, so they never see an entry
 *   half applied. Submitting a command does not take that mutex.
 */
class OpNetSubstrateStateMachineAdapter final
    : private lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver {
 public:
  /**
   * The fixed prefix of the WARNING a leader start logs when it seeds
   * replicated time from the wall clock after a fence has committed
   * (substrate design §7.1). Grep for it across clusters.
   */
  static constexpr absl::string_view kLeaderStartWithoutSamplesMessage =
      "replicated time: leader started without enough good samples";

  /**
   * Queue read consistency options.
   */
  enum class ReadConsistency {
    kLocal = 1,
    kLinearizable = 2,
  };

  /**
   * Snapshot/read metadata associated with read calls.
   */
  struct ReadMetadata {
    int64_t lastAppliedIndex =
        lumesof::braft_utils::AppliedIndexInfo::kUnknownIndex;
    int64_t lastAppliedTerm =
        lumesof::braft_utils::AppliedIndexInfo::kUnknownTerm;
    bool hasAppliedTerm = false;
  };

  /**
   * Result payload for queue-empty reads.
   */
  struct QueueEmptyReadResult {
    bool queueEmpty = false;
    ReadMetadata readMetadata;
  };

  /**
   * Result payload for queue-stats reads.
   */
  struct QueueStatsReadResult {
    state_machine::MultiQueueQueueStats queueStats;
    ReadMetadata readMetadata;
  };

  struct DiagnosticsSnapshot {
    ReadMetadata readMetadata;
    bool isLeader = false;
    uint64_t jobCount = 0;
    uint64_t queueCount = 0;
    uint64_t connectionCount = 0;
    uint64_t nodeCount = 0;
    uint64_t scattererCount = 0;
    uint64_t gathererCount = 0;
    uint64_t readyMessageCount = 0;
    uint64_t trackedMessageCount = 0;
    uint64_t pendingAckCount = 0;
    uint64_t currentEpochTombstoneCount = 0;
    uint64_t previousEpochTombstoneCount = 0;
    uint64_t gathererParentTicketCount = 0;
    uint64_t gathererChildTicketCount = 0;
    uint64_t gathererDeliveryReadyMessageCount = 0;
    uint64_t gathererDeliveryTrackedMessageCount = 0;
    uint64_t gathererDeliveryPendingAckCount = 0;
  };

  struct ScatterGatherTelemetrySnapshot {
    uint64_t createScattererCount = 0;
    uint64_t createGathererCount = 0;
    uint64_t scatterRequestCount = 0;
    uint64_t gatherRequestCount = 0;
    uint64_t gatherDeliveryCount = 0;
    uint64_t gathererParentTicketCreatedCount = 0;
    uint64_t gathererChildTicketCreatedCount = 0;
    uint64_t gathererParentTicketFulfilledCount = 0;
    uint64_t gathererChildTicketFulfilledCount = 0;
    uint64_t gathererTicketExpiredCount = 0;
    // Scatter replay observability. A hit is a scatter the state machine recognized as
    // an already-accepted fanout; a conflict is a scatter rejected for any other
    // reason, which is what a genuine identity clash or a malformed fanout
    // looks like from here.
    uint64_t scatterReplayHitCount = 0;
    uint64_t scatterReplayConflictCount = 0;
  };

  struct OperationImpact {
    struct ImpactedQueueStats {
      state_machine::MultiQueueQueueKey queueKey;
      state_machine::MultiQueueQueueStats queueStats;
      bool queueDeleted = false;
    };

    std::vector<state_machine::MultiQueueQueueKey> impactedQueueKeys;
    std::vector<ImpactedQueueStats> impactedQueueStats;
  };

  struct OperationOutcome {
    absl::Status status;
    OperationImpact impact;
    state_machine::MultiQueueScatterGatherValidationCode validationCode =
        state_machine::MultiQueueScatterGatherValidationCode::
            MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED;
  };

  struct ScattererSubportQueueBinding {
    std::string subportName;
    state_machine::MultiQueueQueueKey queueKey;
  };

  struct ScattererAttachResult {
    std::string connectionId;
    std::vector<ScattererSubportQueueBinding> queueBackedSubportBindings;
  };

  /**
   * Result of a Promise command (Promise state design §5): the Promise
   * fields of the apply result and the queues it changed, so callers can
   * wake consumers of the namespace task queue.
   */
  struct PromiseOperationOutcome {
    state_machine::MultiQueuePromiseResult promise;
    OperationImpact impact;
  };

  /**
   * Result of a KV write (substrate design §17): OK with the new version, or
   * a write refused for its key's version, AlreadyExists (create found the
   * key) or FailedPrecondition (compare-and-set or delete found the key
   * absent or at another version), with `found` and `current_version`. A
   * refused write changed nothing. Every other failure is the call's status.
   */
  struct KvWriteOutcome {
    absl::Status status;
    state_machine::MultiQueueKvResult kv;
  };
  /**
   * Called once for each root id in `changed_promise_root_ids` of an entry
   * this adapter submitted, after the entry applies (Promise state design
   * §7). The node service uses it to wake its future waiters.
   */
  using PromiseRootChangedCallback =
      std::function<void(const std::string& rootId)>;

  /**
   * Result of `SetMutationFence` (substrate design §5.3, §14.1).
   */
  struct MutationFenceSetOutcome {
    // The log index at which this SET applied: F, or F' >= F for a replay
    // (multi-queue design §11.1).
    int64_t fenceIndex = 0;
    // The term of the log entry at fenceIndex: this SET's own entry, so a
    // replay answers its own term.
    int64_t fenceTerm = 0;
    // True when the pair was already the fence.
    bool replayed = false;
  };

  /**
   * Result of `ClearMutationFence` (substrate design §5.3, §14.3).
   */
  struct MutationFenceClearOutcome {
    // The log index at which this CLEAR applied; a replay answers its own
    // entry's index.
    int64_t clearIndex = 0;
    // True when the pair was already the last cleared pair.
    bool replayed = false;
  };

  struct EnqueueThenDequeueOutcome {
    absl::Status status;
    state_machine::QueueMessage dequeuedMessage;
    OperationImpact impact;
    state_machine::MultiQueueScatterGatherValidationCode validationCode =
        state_machine::MultiQueueScatterGatherValidationCode::
            MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED;
  };

  /**
   * The replicated time source's clocks and sampler (substrate design,
   * Replicated time). Production uses the defaults: the real clocks and the
   * 1 ms sampling thread.
   */
  struct TimeSourceOptions {
    LogSynchronizedTimeSource::Clocks clocks;
    // The leader loop's configured fence tick interval, which the sampler's
    // starvation warning uses to recognise a silence. 0:
    // braft_opnet_substrate_garbage_collect_interval_millis.
    int64_t fenceIntervalMicros = 0;
    // False for a test that drives the sampler itself through
    // timeSourceForTest()->sampleOnce().
    bool runSampler = true;
  };

  explicit OpNetSubstrateStateMachineAdapter(
      lumesof::braft_utils::IReplicatedCommandExecutor* executor);
  OpNetSubstrateStateMachineAdapter(
      lumesof::braft_utils::IReplicatedCommandExecutor* executor,
      std::unique_ptr<state_machine::DeterministicMultiQueueStateMachine>
          stateMachine,
      std::unique_ptr<OpNetSubstrateCommandCodecAdapter> commandCodec,
      std::unique_ptr<OpNetSubstrateSnapshotCodecAdapter> snapshotCodec);
  OpNetSubstrateStateMachineAdapter(
      lumesof::braft_utils::IReplicatedCommandExecutor* executor,
      std::unique_ptr<state_machine::DeterministicMultiQueueStateMachine>
          stateMachine,
      std::unique_ptr<OpNetSubstrateCommandCodecAdapter> commandCodec,
      std::unique_ptr<OpNetSubstrateSnapshotCodecAdapter> snapshotCodec,
      TimeSourceOptions timeSourceOptions);
  ~OpNetSubstrateStateMachineAdapter() override;

  absl::Status start();
  absl::Status stop();
  bool isLeader() const;
  absl::StatusOr<std::string> currentLeaderAddress() const;
  lumesof::braft_utils::LeadershipStateSnapshot leadershipStateSnapshot() const;
  void addLeadershipObserver(
      lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
          observer);
  void removeLeadershipObserver(
      lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
          observer);

  absl::Status createJobId(const std::string& jobId);
  absl::Status deleteJobId(const std::string& jobId, bool cascade);

  absl::Status createNodeId(const std::string& nodeId, const std::string& jobId);
  absl::Status deleteNodeId(const std::string& nodeId, bool cascade);

  absl::Status createQueue(
      const state_machine::MultiQueueQueueKey& queueKey,
      int64_t pendingAckMaxDurationMillis,
      state_machine::MultiQueueQueueKind queueKind =
          state_machine::MultiQueueQueueKind::DETERMINISTIC);
  absl::Status deleteQueue(const state_machine::MultiQueueQueueKey& queueKey);

  absl::Status createScatterer(
      const state_machine::MultiQueueScattererKey& scattererKey,
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<
          state_machine::MultiQueueScatterSubportBinding>& subportBindings,
      int64_t defaultTimeoutMillis);
  absl::StatusOr<std::string> createGatherer(
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<std::string>& subportNames,
      int64_t defaultTimeoutMillis,
      int64_t pendingAckMaxDurationMillis);

  /**
   * The substrate's read invariant (substrate design §7): only the leader
   * answers with data, and only from authoritative state, once it has
   * (a) confirmed it still leads, (b) applied through the read point and
   * (c) applied its own term's first entry. Anyone else answers Unavailable,
   * with the leader hint on a follower (a redirect).
   *
   * The two queue reads are always linearizable: they pass the read barrier
   * (_readBarrier) and read the snapshot after it.
   */
  absl::StatusOr<QueueEmptyReadResult> isQueueEmpty(
      const state_machine::MultiQueueQueueKey& queueKey) const;

  absl::StatusOr<QueueStatsReadResult> getQueueStats(
      const state_machine::MultiQueueQueueKey& queueKey) const;

  /**
   * The routing check the node and manager services run before serving a
   * request (substrate design §7): this replica leads and has applied its
   * term's first entry ((c) above). Cheap, with no log entry; the reads that
   * answer with data then pass the read barrier for (a) and (b). Unavailable
   * otherwise, with the leader hint on a follower.
   */
  absl::Status ensureLeaderForRequest() const;

  /**
   * The binding of a connection. A found binding is answered from local
   * state (bindings never change once created, and the operation that
   * follows a lookup is a log entry, which only the leader commits); a
   * NOT_FOUND only after the read barrier, so it is never answered from
   * state that has not applied the binding.
   */
  absl::StatusOr<state_machine::MultiQueueConnectionBinding> getConnectionBinding(
      const std::string& connectionId,
      ReadConsistency readConsistency) const;
  absl::StatusOr<DiagnosticsSnapshot> buildDiagnosticsSnapshot(
      ReadConsistency readConsistency = ReadConsistency::kLocal) const;

  // `maxConcurrency` is a consumer's, replicated in its binding (multi-queue
  // design §6.4); 0 for any other connection type.
  absl::Status createConnection(
      const std::string& connectionId,
      const std::string& nodeId,
      const state_machine::MultiQueueQueueKey& queueKey,
      state_machine::MultiQueueConnectionType connectionType,
      int32_t maxConcurrency = 0);
  absl::Status createGathererSubportConnection(
      const std::string& connectionId,
      const std::string& nodeId,
      const std::string& gathererSubportRef,
      state_machine::MultiQueueConnectionType connectionType);
  absl::StatusOr<ScattererAttachResult> createScattererConnection(
      const std::string& connectionId,
      const std::string& nodeId,
      const state_machine::MultiQueueScattererKey& scattererKey);
  absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName);
  absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      int32_t maxConcurrency);
  absl::StatusOr<ScattererAttachResult> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName);
  absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      int32_t maxConcurrency);
  /**
   * `AttachKv` (substrate design §17; multi-queue design §6.6): binds `nodeId`
   * to its Promise namespace's KV store `kvName` and returns the KV handle,
   * derived on the leader like a connection ID with link_ref = `kvName`,
   * port_name = "", type KV and max_concurrency 0. The first attach of a
   * store creates it; a repeat returns the same handle. FailedPrecondition
   * for a node in no Promise namespace. The handle is a bearer capability:
   * log only its `secretFingerprint`.
   */
  absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName);
  /**
   * The connection type of a binding in this replica's applied state. Not a
   * log entry. When the binding is not found here, a leader first makes sure
   * it has applied every entry committed before its term and passed the read
   * barrier (else Unavailable), then reads again, so a NOT_FOUND from a
   * leader is authoritative.
   */
  absl::StatusOr<state_machine::MultiQueueConnectionType> getConnectionType(
      const std::string& connectionId) const;
  /**
   * The KV writes (substrate design §17). Each checks that `kv_handle` is a
   * KV handle (NOT_FOUND, or FailedPrecondition for another binding), fills
   * the KV limits from the flags, and submits one entry whose log index
   * becomes the version.
   */
  absl::StatusOr<KvWriteOutcome> kvCreateIfAbsent(
      const OpNetSubstrateKvCreateIfAbsentRequest& request);
  absl::StatusOr<KvWriteOutcome> kvCompareAndSet(
      const OpNetSubstrateKvCompareAndSetRequest& request);
  absl::StatusOr<KvWriteOutcome> kvDelete(
      const OpNetSubstrateKvDeleteRequest& request);
  /**
   * The KV reads (substrate design §7, §17), LINEARIZABLE: after the read
   * barrier (`_readBarrier`: a leader that has applied its term's first
   * entry commits a no-op and has applied it); else Unavailable. The state machine
   * refuses a handle that is not a KV binding (NOT_FOUND or
   * FailedPrecondition).
   */
  absl::StatusOr<state_machine::MultiQueueKvResult> kvGet(
      const OpNetSubstrateKvGetRequest& request);
  absl::StatusOr<state_machine::MultiQueueKvResult> kvList(
      const OpNetSubstrateKvListRequest& request);
  absl::Status deleteConnection(const std::string& connectionId);

  /**
   * The node bind token of `nodeId` in `jobId`, from the job's K_bind
   * (multi-queue design §6.4, substrate design §16). Not a log entry.
   * Callers are leader-routed: a follower, or a leader that has not yet
   * applied every entry committed before its term, answers Unavailable
   * (retry, following the leader hint). A key found locally is answered
   * without the read barrier (substrate design §7, the found-key
   * exemption); NOT_FOUND, when the job does not exist, only after it. The token is a secret: log only its `secretFingerprint`.
   */
  absl::StatusOr<std::string> deriveNodeBindToken(
      const std::string& jobId,
      const std::string& nodeId) const;

  /**
   * deriveNodeBindToken after the read barrier (`_readBarrier`): the token
   * from the committed key. The node service's token check asks it before
   * refusing a token that does not match the local key, because a job id can
   * be deleted and created again with a new key, and a replica that has not
   * applied that yet would refuse the new token (PERMISSION_DENIED, final).
   */
  absl::StatusOr<std::string> deriveCommittedNodeBindToken(
      const std::string& jobId,
      const std::string& nodeId) const;

  /**
   * `GetNodeBindToken` (substrate design §16): the node bind token of an
   * existing node of `jobId`. Leader-routed like deriveNodeBindToken
   * (Unavailable on a follower); NOT_FOUND when the job does not exist or
   * `nodeId` is not a node of it. The token is a secret: log only its
   * `secretFingerprint`.
   */
  absl::StatusOr<std::string> getNodeBindToken(
      const std::string& jobId,
      const std::string& nodeId) const;

  absl::Status enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message);
  absl::StatusOr<OperationOutcome> enqueueWithOutcome(
      const std::string& connectionId,
      const state_machine::QueueMessage& message);
  absl::StatusOr<EnqueueThenDequeueOutcome> enqueueThenDequeueToConsumer(
      const std::string& enqueueConnectionId,
      const std::string& dequeueConnectionId,
      const state_machine::QueueMessage& message);
  absl::StatusOr<state_machine::QueueMessage> dequeue(
      const std::string& connectionId);
  absl::StatusOr<state_machine::MultiQueueQueueKey>
  resolveGathererDeliveryQueueKeyForIngressConnection(
      const std::string& connectionId,
      ReadConsistency readConsistency = ReadConsistency::kLocal) const;
  absl::Status ack(
      const std::string& connectionId,
      const std::string& messageId);
  // Moves a pending message's auto-nack time to one ack window after the
  // current server time.
  absl::Status extendAck(
      const std::string& connectionId,
      const std::string& messageId);
  absl::Status nack(
      const std::string& connectionId,
      const std::string& messageId);
  absl::StatusOr<OperationOutcome> nackWithOutcome(
      const std::string& connectionId,
      const std::string& messageId);
  absl::Status nackAll(const std::string& connectionId);
  absl::StatusOr<OperationOutcome> nackAllWithOutcome(
      const std::string& connectionId);
  absl::Status scatter(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride);
  absl::StatusOr<OperationOutcome> scatterWithOutcome(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride);
  absl::StatusOr<OperationOutcome> scatterThenDequeueToConsumers(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride,
      const std::vector<std::string>& dequeueConnectionIds,
      std::vector<std::pair<std::string, state_machine::QueueMessage>>*
          mergedDequeuedMessages);
  absl::StatusOr<std::vector<state_machine::MultiQueueQueueKey>>
  resolveGathererDeliveryQueueKeysForScattererDirectBindings(
      const std::string& connectionId,
      ReadConsistency readConsistency = ReadConsistency::kLocal) const;
  absl::StatusOr<std::vector<ScattererSubportQueueBinding>>
  resolveScattererSubportQueueBindings(
      const std::string& connectionId,
      ReadConsistency readConsistency = ReadConsistency::kLocal) const;
  absl::StatusOr<std::vector<state_machine::MultiQueueQueueKey>>
  resolveScattererChildQueueKeys(
      const std::string& connectionId,
      ReadConsistency readConsistency = ReadConsistency::kLocal) const;
  absl::StatusOr<OpNetSubstrateGatherDelivery> gather(
      const std::string& connectionId);
  absl::StatusOr<OperationOutcome> enqueueTryGather(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& gatherConnectionId,
      std::optional<OpNetSubstrateGatherDelivery>* mergedGatherDelivery);

  /**
   * `CreatePromiseNamespace` (Promise state design §3, §5). Returns the id of
   * the namespace task queue in the job.
   */
  absl::StatusOr<std::string> createPromiseNamespace(
      const std::string& jobId,
      const std::string& namespaceId,
      const std::vector<std::string>& nodeIds,
      int64_t pendingAckMaxDurationMillis);

  /**
   * `RegisterCallLink` (substrate design §15.1; Promise state design §5):
   * registers one call edge. Idempotent on `(jobId, callLink)`; the state
   * machine's refusals are returned as their status.
   */
  absl::Status registerCallLink(
      const std::string& jobId,
      const std::string& callLink,
      const std::string& calleeNamespaceId,
      const std::string& servicePort,
      const std::vector<std::string>& producerNamespaceIds,
      int64_t pendingAckMaxDurationMillis);

  /**
   * Promise commands (Promise state design §5). Each fills the server time
   * and `PromiseLimits` from the flags where the command carries them,
   * submits one entry, and then wakes the future waiters of the root.
   * A Promise result code other than OK is returned as the matching status;
   * RESOURCE_EXHAUSTED is ResourceExhausted.
   */
  absl::StatusOr<PromiseOperationOutcome> createPromise(
      const OpNetSubstrateCreatePromiseRequest& request);
  // `CreateCall` (substrate design §15.1): the server time and the limits
  // are filled as for createPromise.
  absl::StatusOr<PromiseOperationOutcome> createCall(
      const OpNetSubstrateCreateCallRequest& request);
  absl::StatusOr<PromiseOperationOutcome> fulfillPromise(
      const OpNetSubstrateFulfillPromiseRequest& request);
  absl::StatusOr<PromiseOperationOutcome> failPromise(
      const OpNetSubstrateFailPromiseRequest& request);
  absl::StatusOr<PromiseOperationOutcome> cancelFuture(
      const OpNetSubstrateCancelFutureRequest& request);
  absl::StatusOr<PromiseOperationOutcome> retireFuture(
      const OpNetSubstrateRetireFutureRequest& request);

  /**
   * `AbortCall{root, kind}` (substrate design §15.1, §15.2; Promise state
   * design §5), proposed only by the leader's deadlock detector. Apply
   * re-checks the call: a stale proposal is OK with `accepted` false and
   * changes nothing. Wakes the future waiters of the roots it changes.
   */
  absl::StatusOr<PromiseOperationOutcome> abortCall(
      const std::string& jobId,
      const std::string& calleeNamespaceId,
      const std::string& calleeRootId,
      state_machine::MultiQueuePromiseErrorKind kind);

  /**
   * The deadlock detector's read of this replica's applied state (substrate
   * design §15.2). Not a log entry; callers check leadership first. The
   * state machine's mutex keeps it out of any apply.
   */
  state_machine::DeterministicMultiQueue::CallWaitView readCallWaitView() const;

  /**
   * The resolve read (Promise state design §7). Not a log entry. Answered
   * only after the read barrier (`_readBarrier`), since callers take
   * NOT_FOUND, a terminal state or a newer delivery epoch as final: a
   * follower answers Unavailable with the leader hint, a leader that has not
   * applied its term's first entry or cannot commit Unavailable. The state machine's
   * mutex keeps it out of any apply.
   */
  absl::StatusOr<state_machine::MultiQueuePromiseResult> resolvePromiseNode(
      const OpNetSubstrateResolvePromiseNodeRequest& request) const;

  /**
   * One read of the await answer (Promise state design §7), without waiting.
   * `ready` is false while the root is neither terminal nor ready. Answered
   * only after the read barrier (`_readBarrier`), as resolvePromiseNode.
   */
  absl::StatusOr<state_machine::MultiQueuePromiseResult> readFuture(
      const std::string& connectionId,
      const std::string& rootId) const;

  /**
   * The Promise namespace a node of a job belongs to (Promise state design
   * §6). Answered only after the read barrier (`_readBarrier`), so a
   * namespace bound just before is seen; otherwise Unavailable. NOT_FOUND
   * when the node is in none. Not a log entry.
   */
  absl::StatusOr<state_machine::DeterministicMultiQueue::PromiseNamespaceForNode>
  getPromiseNamespaceForNode(
      const std::string& jobId,
      const std::string& nodeId) const;

  /**
   * Sets the callback run after a Promise root may have changed. An empty
   * callback removes it. The callback must not block or call back into the
   * adapter's command methods.
   */
  void setPromiseRootChangedCallback(PromiseRootChangedCallback callback);

  /**
   * Appends `MutationFence{H, G, SET}` (substrate design §14.1) and answers
   * the log index at which it applied. Leader only: a follower answers
   * Unavailable "write requires leader", which the services turn into a
   * redirect. A refusal is the state machine's (multi-queue design §11.1):
   * InvalidArgument for an empty H or a zero G, FailedPrecondition
   * `FENCE_GENERATION_STALE` for G not above the last cleared G, and
   * Unavailable `MUTATION_FENCED` while another pair is the fence.
   */
  absl::StatusOr<MutationFenceSetOutcome> setMutationFence(
      const std::string& hibernationId,
      uint64_t generation);

  /**
   * Appends `MutationFence{H, G, CLEAR}` (substrate design §14.3). Leader
   * only, like setMutationFence. Once it applies, ingress and the periodic
   * loop resume. A refusal is the state machine's: InvalidArgument, or
   * FailedPrecondition `FENCE_CLEAR_REFUSED`.
   */
  absl::StatusOr<MutationFenceClearOutcome> clearMutationFence(
      const std::string& hibernationId,
      uint64_t generation);

  /**
   * The mutation fence in this replica's applied state, or nullopt when none
   * is set. Not a log entry. It reads the state machine under the mutex its
   * apply holds, like the Promise reads. The leader's periodic loop calls it
   * each run and appends nothing while it is set (substrate design §14.1).
   */
  std::optional<state_machine::DeterministicMultiQueueStateMachine::FencePair>
  appliedFence() const;

  /**
   * Appends `nack_expired` with the sampled server time and returns the
   * number of pending messages it requeued. A periodic command: the leader's
   * loop, not submission, keeps it out while the mutation fence is set.
   *
   * The first run of a leadership term first appends `lease_grace` with the
   * cluster time this replica sampled at its leader start (substrate design
   * §7.1, "Leases across a leader change"), and sweeps only once that entry
   * applied: a lease its holder could not renew while there was no leader is
   * given one full lease from the leader's start. A failed `lease_grace` is
   * returned, and the next run tries it again before sweeping. Until this
   * term's leader start has run (braft reports the leader role before it),
   * it returns Unavailable and appends nothing.
   */
  absl::StatusOr<uint64_t> garbageCollect();

  /**
   * Appends `time_fence_tick` with the sampled server time. Leader only. A
   * periodic command, like garbageCollect.
   */
  absl::Status publishTimeFenceTick();

  /**
   * Submits `PromiseMaintenanceTick` with `PromiseLimits` from the flags and
   * the sampled server time, which reclaims task-less roots past their
   * deadline and retired roots (Promise state design §8). Leader only.
   * Returns the number of roots reclaimed. A periodic command, like
   * garbageCollect.
   */
  absl::StatusOr<uint64_t> publishPromiseMaintenanceTick();

  /**
   * Test-only accessors for fake commit-path wiring.
   */
  state_machine::DeterministicMultiQueueStateMachine* stateMachineForTest();
  // The snapshot every snapshot read site of this adapter reads
  // (`_readSnapshotWithMetadata`).
  absl::StatusOr<state_machine::MultiQueueSnapshotState> readSnapshotForTest(
      ReadConsistency readConsistency) const;
  // The shared read barrier's counters: rounds started (one no-op entry
  // each) and reads waiting for a round.
  struct ReadBarrierStatsForTest {
    uint64_t roundsStarted = 0;
    uint64_t readsWaiting = 0;
  };
  ReadBarrierStatsForTest readBarrierStatsForTest() const;
  const OpNetSubstrateCommandCodecAdapter* commandCodecForTest() const;
  ScatterGatherTelemetrySnapshot scatterGatherTelemetrySnapshotForTest() const;
  LogSynchronizedTimeSource* timeSourceForTest();

 private:
  // IReplicatedCommandExecutorLeadershipObserver: braft calls leader start
  // once the new leader has applied every entry before its term, so the
  // time source freezes its offset from a window that saw the last fence.
  void onLeaderStart(
      const lumesof::braft_utils::LeadershipStateSnapshot& snapshot) override;
  void onLeaderStop(
      const lumesof::braft_utils::LeadershipStateSnapshot& snapshot,
      const absl::Status& status) override;

  static absl::Status _statusFromMultiQueueResult(
      const state_machine::MultiQueueResult& result);

  static absl::Status _validateQueueKey(
      const state_machine::MultiQueueQueueKey& queueKey);
  static absl::Status _validateNodeId(absl::string_view nodeId);
  static absl::Status _validateConnectionId(absl::string_view connectionId);
  static absl::Status _validateMessageId(absl::string_view messageId);
  static absl::Status _validateScattererKey(
      const state_machine::MultiQueueScattererKey& scattererKey);
  static absl::Status _validateGathererKey(
      const state_machine::MultiQueueGathererKey& gathererKey);
  static absl::Status _validateScatterSubportBindings(
      const google::protobuf::RepeatedPtrField<
          state_machine::MultiQueueScatterSubportBinding>& subportBindings);
  static absl::StatusOr<const state_machine::MultiQueueQueueEntry*> _findQueueEntry(
      const state_machine::MultiQueueSnapshotState& snapshot,
      const state_machine::MultiQueueQueueKey& queueKey);
  static absl::StatusOr<std::string> _findNodeJobId(
      const state_machine::MultiQueueSnapshotState& snapshot,
      absl::string_view nodeId);
  // OK on a leader whose leader start ran for the current term, so it has
  // applied every entry committed before its term; Unavailable otherwise,
  // with the leader hint on a follower. No log entry and no quorum contact:
  // a partitioned old leader passes it, so a read that answers with data
  // passes _readBarrier as well.
  absl::Status _ensureLeaderAppliedThroughTerm() const;
  // The executor's local-read readiness (started, no determinism breach,
  // leader or follower, apply lag within the allowance), which the service's
  // snapshot reads check; point reads that skip the service check it here.
  absl::Status _readinessStatusForLocalRead() const;
  // The job's connection-ID key from this replica's applied state, behind
  // _ensureLeaderAppliedThroughTerm. The caller wipes the returned copy.
  absl::StatusOr<std::string> _connectionIdKeyForJob(absl::string_view jobId) const;
  // The connection ID of a binding, from the job's K_conn (multi-queue design
  // §6.4). Leader only, like the bind it serves: Unavailable on a follower or
  // a leader that has not applied its term's first entry. NOT_FOUND for an
  // unknown job.
  absl::StatusOr<std::string> _deriveConnectionId(
      absl::string_view jobId,
      absl::string_view nodeId,
      absl::string_view linkRef,
      absl::string_view portName,
      state_machine::MultiQueueConnectionType connectionType,
      int32_t maxConcurrency) const;

  // One replicated entry: its apply result and the log index it applied at.
  struct ReplicatedEntry {
    state_machine::MultiQueueResult result;
    int64_t logIndex = 0;
    int64_t logTerm = 0;
  };

  // Submits a command. On the leader, a mutation is refused with
  // Unavailable `MUTATION_FENCED` before it is replicated while the applied
  // state is fenced (substrate design §14.1). The fence command itself and
  // the periodic commands are not refused here; the leader's loop keeps the
  // periodic ones out.
  absl::StatusOr<state_machine::MultiQueueResult> _submitCommand(
      const state_machine::MultiQueueCommand& command);
  // Replicates a command with no fence check and returns its entry.
  absl::StatusOr<ReplicatedEntry> _replicateCommand(
      const state_machine::MultiQueueCommand& command);
  absl::StatusOr<ReplicatedEntry> _replicateMutationFence(
      const std::string& hibernationId,
      uint64_t generation,
      state_machine::MultiQueueMutationFenceCommand::Mode mode);

  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::ReadSnapshotResult>
  _readSnapshotWithMetadata(ReadConsistency readConsistency) const;
  int64_t _sampleServerUnixMicros();
  // Records the `lease_grace` a leadership term owes, at its leader start.
  void _recordLeaseGrace(uint64_t leaderEpoch);
  // OK once this term's `lease_grace` has committed, appending it first when
  // it is still owed; Unavailable before this term's leader start ran.
  absl::Status _ensureLeaseGraceCommitted();
  absl::Status _submitTimeBearingCommand(
      const state_machine::MultiQueueCommand& command,
      state_machine::MultiQueueResult* result);
  absl::StatusOr<PromiseOperationOutcome> _submitPromiseCommand(
      absl::string_view operation,
      const state_machine::MultiQueueCommand& command,
      const std::string& rootId);
  // The read barrier every read that answers with data passes (substrate
  // design §7, the read invariant): _ensureLeaderAppliedThroughTerm, then a
  // committed no-op entry (MultiQueueCommand.read_barrier) that this replica
  // has applied. The commit proves this replica still led when it committed
  // (a partitioned old leader cannot commit it), and its apply proves every
  // entry committed before the read began is applied here. Concurrent reads
  // share rounds: a read waits for the first round that starts after it
  // arrived, so one no-op serves every read waiting when it starts.
  // Unavailable when the check or the round fails. Logically const: the
  // no-op changes no replicated state.
  absl::Status _readBarrier() const;
  // Before a KV write only: NOT_FOUND for an unknown connection,
  // FailedPrecondition for a binding that is not a KV handle.
  absl::Status _checkKvHandle(const std::string& kvHandle) const;
  absl::StatusOr<KvWriteOutcome> _submitKvWrite(
      absl::string_view operation,
      const state_machine::MultiQueueCommand& command,
      const std::string& kvHandle);
  void _notifyPromiseRootsChanged(
      const state_machine::MultiQueueResult& result);

  // The Promise reads call it directly; it excludes them from apply itself.
  std::unique_ptr<state_machine::DeterministicMultiQueueStateMachine>
      stateMachine_;
  std::mutex promiseRootChangedCallbackMutex_;
  PromiseRootChangedCallback promiseRootChangedCallback_;
  std::unique_ptr<OpNetSubstrateCommandCodecAdapter> commandCodec_;
  std::unique_ptr<OpNetSubstrateSnapshotCodecAdapter> snapshotCodec_;
  lumesof::braft_utils::ReplicatedStateMachineService service_;
  lumesof::braft_utils::IReplicatedCommandExecutor* executor_ = nullptr;
  LogSynchronizedTimeSource timeSource_;
  const bool runTimeSampler_ = true;
  std::atomic<bool> leadershipObserverRegistered_{false};
  // The `lease_grace` this leadership term still owes, set at leader start
  // and cleared once it applied or the term ended.
  struct PendingLeaseGrace {
    uint64_t leaderEpoch = 0;
    int64_t leaderStartUnixMicros = 0;
  };
  std::mutex leaseGraceMutex_;
  std::optional<PendingLeaseGrace> pendingLeaseGrace_;
  // The leader epoch whose `lease_grace` last committed: the sweep runs only
  // in that epoch.
  std::optional<uint64_t> gracedLeaderEpoch_;
  // The shared read barrier's rounds (_readBarrier).
  mutable std::mutex readBarrierMutex_;
  mutable std::condition_variable readBarrierChanged_;
  mutable uint64_t readBarrierRoundsStarted_ = 0;
  mutable uint64_t readBarrierRoundsCompleted_ = 0;
  mutable bool readBarrierRoundInFlight_ = false;
  mutable absl::Status readBarrierLastStatus_ = absl::OkStatus();
  mutable uint64_t readBarrierWaiting_ = 0;
  std::atomic<uint64_t> createScattererCount_{0};
  std::atomic<uint64_t> createGathererCount_{0};
  std::atomic<uint64_t> scatterRequestCount_{0};
  std::atomic<uint64_t> gatherRequestCount_{0};
  std::atomic<uint64_t> gatherDeliveryCount_{0};
  std::atomic<uint64_t> gathererParentTicketCreatedCount_{0};
  std::atomic<uint64_t> gathererChildTicketCreatedCount_{0};
  std::atomic<uint64_t> gathererParentTicketFulfilledCount_{0};
  std::atomic<uint64_t> gathererChildTicketFulfilledCount_{0};
  std::atomic<uint64_t> gathererTicketExpiredCount_{0};
  std::atomic<uint64_t> scatterReplayHitCount_{0};
  std::atomic<uint64_t> scatterReplayConflictCount_{0};
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
