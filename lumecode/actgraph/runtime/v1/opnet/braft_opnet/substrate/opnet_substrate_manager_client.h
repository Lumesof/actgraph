#pragma once

#include <cstdint>
#include <mutex>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * C++ client for OpNetSubstrateManagerService.
 *
 * Lifecycle:
 * - Construct once with the manager endpoint target.
 * - Reuse for repeated management calls.
 *
 * Thread safety:
 * - Thread-safe for concurrent calls.
 */
class OpNetSubstrateManagerClient final {
 public:
  /**
   * Queue-empty response payload with read metadata.
   */
  struct QueueEmptyResponse {
    bool queueEmpty = false;
    int64_t lastAppliedIndex = 0;
    int64_t lastAppliedTerm = 0;
    bool hasAppliedTerm = false;
  };

  /**
   * Queue-stats response payload with read metadata.
   */
  struct QueueStatsResponse {
    state_machine::MultiQueueQueueStats queueStats;
    int64_t lastAppliedIndex = 0;
    int64_t lastAppliedTerm = 0;
    bool hasAppliedTerm = false;
  };

  explicit OpNetSubstrateManagerClient(
      std::string target,
      std::string caCertPath = "");

  absl::Status createJobId(const std::string& jobId) const;
  absl::Status deleteJobId(const std::string& jobId, bool cascade) const;

  absl::Status createNodeId(
      const std::string& nodeId,
      const std::string& jobId) const;
  absl::Status deleteNodeId(const std::string& nodeId, bool cascade) const;

  absl::Status createQueue(
      const state_machine::MultiQueueQueueKey& queueKey,
      int64_t pendingAckMaxDurationMillis,
      state_machine::MultiQueueQueueKind queueKind =
          state_machine::MultiQueueQueueKind::DETERMINISTIC) const;
  absl::Status deleteQueue(
      const state_machine::MultiQueueQueueKey& queueKey) const;
  absl::Status createScatterer(
      const state_machine::MultiQueueScattererKey& scattererKey,
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<
          state_machine::MultiQueueScatterSubportBinding>& subportBindings,
      int64_t defaultTimeoutMillis) const;
  absl::Status createGatherer(
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<std::string>& subportNames,
      int64_t defaultTimeoutMillis,
      int64_t pendingAckMaxDurationMillis) const;
  /**
   * Binds a Promise namespace to node ids (Promise state design §3). Each
   * call adds the listed nodes. Returns the namespace task queue id.
   */
  absl::StatusOr<std::string> createPromiseNamespace(
      const std::string& jobId,
      const std::string& namespaceId,
      const std::vector<std::string>& nodeIds,
      int64_t pendingAckMaxDurationMillis) const;

  /** A node's Promise namespace id and the id of its task queue. */
  struct PromiseNamespaceForNodeResponse {
    std::string namespaceId;
    std::string taskQueueId;
  };

  /**
   * Returns the Promise namespace a node of a job belongs to (Promise state
   * design §6). NOT_FOUND when the node is in none.
   */
  absl::StatusOr<PromiseNamespaceForNodeResponse> getPromiseNamespaceForNode(
      const std::string& jobId,
      const std::string& nodeId) const;

  /**
   * Registers one call edge (substrate design §15.1; Promise state design
   * §5). Idempotent on `(jobId, callLink)`.
   */
  absl::Status registerCallLink(
      const std::string& jobId,
      const std::string& callLink,
      const std::string& calleeNamespaceId,
      const std::string& servicePort,
      const std::vector<std::string>& producerNamespaceIds,
      int64_t pendingAckMaxDurationMillis) const;

  /**
   * Returns the node bind token of an existing node (substrate design §16).
   * NOT_FOUND for an unknown job or node. The token is a secret: never log
   * it.
   */
  absl::StatusOr<std::string> getNodeBindToken(
      const std::string& jobId,
      const std::string& nodeId) const;

  absl::StatusOr<QueueEmptyResponse> isQueueEmpty(
      const state_machine::MultiQueueQueueKey& queueKey,
      OpNetSubstrateReadConsistency readConsistency) const;

  absl::StatusOr<QueueStatsResponse> getQueueStats(
      const state_machine::MultiQueueQueueKey& queueKey,
      OpNetSubstrateReadConsistency readConsistency) const;

 private:
  absl::Status _createJobIdOnce(const std::string& jobId) const;
  absl::Status _deleteJobIdOnce(const std::string& jobId, bool cascade) const;
  absl::Status _createNodeIdOnce(
      const std::string& nodeId,
      const std::string& jobId) const;
  absl::Status _deleteNodeIdOnce(const std::string& nodeId, bool cascade) const;
  absl::Status _createQueueOnce(
      const state_machine::MultiQueueQueueKey& queueKey,
      int64_t pendingAckMaxDurationMillis,
      state_machine::MultiQueueQueueKind queueKind) const;
  absl::Status _deleteQueueOnce(
      const state_machine::MultiQueueQueueKey& queueKey) const;
  absl::Status _createScattererOnce(
      const state_machine::MultiQueueScattererKey& scattererKey,
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<
          state_machine::MultiQueueScatterSubportBinding>& subportBindings,
      int64_t defaultTimeoutMillis) const;
  absl::Status _createGathererOnce(
      const state_machine::MultiQueueGathererKey& gathererKey,
      const google::protobuf::RepeatedPtrField<std::string>& subportNames,
      int64_t defaultTimeoutMillis,
      int64_t pendingAckMaxDurationMillis) const;
  absl::StatusOr<QueueEmptyResponse> _isQueueEmptyOnce(
      const state_machine::MultiQueueQueueKey& queueKey,
      OpNetSubstrateReadConsistency readConsistency) const;
  absl::StatusOr<QueueStatsResponse> _getQueueStatsOnce(
      const state_machine::MultiQueueQueueKey& queueKey,
      OpNetSubstrateReadConsistency readConsistency) const;

  static absl::Status _statusFromResult(const OpNetSubstrateResult& result);
  std::vector<std::string> _orderedTargetsForAttempt() const;
  size_t _quorumFailureThreshold() const;
  bool _isSeedTarget(absl::string_view target) const;
  void _noteLeaderHint(const std::string& target) const;
  void _noteSuccessfulTarget(const std::string& target) const;

  std::vector<std::string> seedTargets_;
  std::string caCertPath_;
  mutable std::mutex mutex_;
  mutable std::string leaderHint_;
  mutable size_t nextSeedIndex_ = 0;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
