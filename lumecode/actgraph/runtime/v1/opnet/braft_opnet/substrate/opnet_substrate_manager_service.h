#pragma once

#include <grpcpp/grpcpp.h>

#include <memory>
#include <string>
#include <unordered_map>
#include <unordered_set>

#include "absl/status/statusor.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * gRPC manager-facing service for OpNet substrate management and monitoring.
 *
 * Lifecycle:
 * - Construct with a non-owning adapter pointer.
 * - Register with one gRPC server.
 * - Service lifetime must not outlive the adapter.
 *
 * Thread safety:
 * - gRPC may call handlers concurrently.
 * - This class is thread-safe as long as adapter_ is thread-safe.
 */
class OpNetSubstrateManagerGrpcService final
    : public OpNetSubstrateManagerService::Service {
 public:
  explicit OpNetSubstrateManagerGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter);
  OpNetSubstrateManagerGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          leaderTargets);
  OpNetSubstrateManagerGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          primaryLeaderTargets,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          secondaryLeaderTargets);
  OpNetSubstrateManagerGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup1LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup1ReachableAddressHints,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup2LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup2ReachableAddressHints,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup3LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup3ReachableAddressHints);

  ::grpc::Status CreateJobId(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreateJobIdRequest* request,
      OpNetSubstrateCreateJobIdResponse* response) override;

  ::grpc::Status DeleteJobId(
      ::grpc::ServerContext* context,
      const OpNetSubstrateDeleteJobIdRequest* request,
      OpNetSubstrateDeleteJobIdResponse* response) override;

  ::grpc::Status CreateNodeId(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreateNodeIdRequest* request,
      OpNetSubstrateCreateNodeIdResponse* response) override;

  ::grpc::Status DeleteNodeId(
      ::grpc::ServerContext* context,
      const OpNetSubstrateDeleteNodeIdRequest* request,
      OpNetSubstrateDeleteNodeIdResponse* response) override;

  ::grpc::Status CreateQueue(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreateQueueRequest* request,
      OpNetSubstrateCreateQueueResponse* response) override;

  ::grpc::Status DeleteQueue(
      ::grpc::ServerContext* context,
      const OpNetSubstrateDeleteQueueRequest* request,
      OpNetSubstrateDeleteQueueResponse* response) override;

  ::grpc::Status CreateScatterer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreateScattererRequest* request,
      OpNetSubstrateCreateScattererResponse* response) override;

  ::grpc::Status CreateGatherer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreateGathererRequest* request,
      OpNetSubstrateCreateGathererResponse* response) override;

  ::grpc::Status CreatePromiseNamespace(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCreatePromiseNamespaceRequest* request,
      OpNetSubstrateCreatePromiseNamespaceResponse* response) override;

  ::grpc::Status IsQueueEmpty(
      ::grpc::ServerContext* context,
      const OpNetSubstrateIsQueueEmptyRequest* request,
      OpNetSubstrateIsQueueEmptyResponse* response) override;

  ::grpc::Status GetQueueStats(
      ::grpc::ServerContext* context,
      const OpNetSubstrateGetQueueStatsRequest* request,
      OpNetSubstrateGetQueueStatsResponse* response) override;

  ::grpc::Status GetPromiseNamespaceForNode(
      ::grpc::ServerContext* context,
      const OpNetSubstrateGetPromiseNamespaceForNodeRequest* request,
      OpNetSubstrateGetPromiseNamespaceForNodeResponse* response) override;

  /**
   * The substrate leg of PrepareForHibernation (substrate design §5.3,
   * §14.1): appends `MutationFence{H, G, SET}` and answers the index at
   * which it applied. A follower redirects to the leader, like every other
   * write. Refusals are domain outcomes in `result`.
   */
  ::grpc::Status SetMutationFence(
      ::grpc::ServerContext* context,
      const OpNetSubstrateSetMutationFenceRequest* request,
      OpNetSubstrateSetMutationFenceResponse* response) override;

  /**
   * The substrate leg of ResumeAfterHibernation (substrate design §5.3,
   * §14.3): appends `MutationFence{H, G, CLEAR}`. A follower redirects to the
   * leader. Refusals are domain outcomes in `result`.
   */
  ::grpc::Status ClearMutationFence(
      ::grpc::ServerContext* context,
      const OpNetSubstrateClearMutationFenceRequest* request,
      OpNetSubstrateClearMutationFenceResponse* response) override;

  /**
   * Registers one call edge (substrate design §15.1) by proposing
   * `MultiQueueRegisterCallLinkCommand`. A follower redirects to the leader.
   * Refusals are domain outcomes in `result`.
   */
  ::grpc::Status RegisterCallLink(
      ::grpc::ServerContext* context,
      const OpNetSubstrateRegisterCallLinkRequest* request,
      OpNetSubstrateRegisterCallLinkResponse* response) override;

  /**
   * Returns the node bind token of an existing node (substrate design §16).
   * Leader only: a follower redirects. NOT_FOUND for an unknown job or a
   * node that is not in it. The token is never logged; the log carries its
   * fingerprint.
   */
  ::grpc::Status GetNodeBindToken(
      ::grpc::ServerContext* context,
      const OpNetSubstrateGetNodeBindTokenRequest* request,
      OpNetSubstrateGetNodeBindTokenResponse* response) override;

 private:
  // Every read is linearizable (substrate design §7): UNSPECIFIED and
  // LINEARIZABLE are accepted, anything else is InvalidArgument.
  static absl::Status _validateReadConsistency(
      OpNetSubstrateReadConsistency readConsistency);
  // The routing check every read handler passes first (substrate design §7,
  // the read invariant): the adapter's ensureLeaderForRequest. On failure it
  // sets the redirect, or the Unavailable result where no leader target
  // resolves, on `response` and returns true; the handler then returns.
  template <typename ResponseT>
  bool _refuseUnlessLeader(
      ResponseT* response,
      const std::string& canonicalReachableAddress) const;
  void _setResultFromStatus(
      OpNetSubstrateResult* result,
      const absl::Status& status) const;
  absl::StatusOr<std::string> _resolveLeaderTarget(
      const std::string& reachableAddress) const;
  absl::StatusOr<std::shared_ptr<const std::unordered_map<std::string, std::string>>>
  _selectLeaderTargetsForReachableAddress(
      const std::string& reachableAddress) const;

  OpNetSubstrateStateMachineAdapter* adapter_ = nullptr;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup1LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup1ReachableAddressHints_;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup2LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup2ReachableAddressHints_;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup3LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup3ReachableAddressHints_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
