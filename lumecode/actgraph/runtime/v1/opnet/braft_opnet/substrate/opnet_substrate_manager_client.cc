#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"

#include <cstdint>
#include <algorithm>
#include <chrono>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <unordered_set>
#include <utility>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr int kMaxRedirectAttempts = 8;
constexpr auto kRetryBackoffBase = std::chrono::milliseconds(50);
constexpr auto kRetryBackoffMax = std::chrono::milliseconds(500);

template <typename ResponseT, typename StatusFromResultFnT>
absl::Status statusFromUnaryResultOnly(
    const ResponseT& response,
    StatusFromResultFnT&& statusFromResultFn,
    const absl::string_view operation) {
  switch (response.outcome_case()) {
    case ResponseT::kResult:
      return statusFromResultFn(response.result());
    case ResponseT::OUTCOME_NOT_SET:
      return absl::InternalError(
          absl::StrCat(operation, " response outcome is not set"));
    default:
      return absl::InternalError(
          absl::StrCat(operation, " response outcome is unknown"));
  }
}

absl::StatusCode mapGrpcStatusCode(const ::grpc::StatusCode statusCode) {
  switch (statusCode) {
    case ::grpc::StatusCode::OK:
      return absl::StatusCode::kOk;
    case ::grpc::StatusCode::CANCELLED:
      return absl::StatusCode::kCancelled;
    case ::grpc::StatusCode::UNKNOWN:
      return absl::StatusCode::kUnknown;
    case ::grpc::StatusCode::INVALID_ARGUMENT:
      return absl::StatusCode::kInvalidArgument;
    case ::grpc::StatusCode::DEADLINE_EXCEEDED:
      return absl::StatusCode::kDeadlineExceeded;
    case ::grpc::StatusCode::NOT_FOUND:
      return absl::StatusCode::kNotFound;
    case ::grpc::StatusCode::ALREADY_EXISTS:
      return absl::StatusCode::kAlreadyExists;
    case ::grpc::StatusCode::PERMISSION_DENIED:
      return absl::StatusCode::kPermissionDenied;
    case ::grpc::StatusCode::UNAUTHENTICATED:
      return absl::StatusCode::kUnauthenticated;
    case ::grpc::StatusCode::RESOURCE_EXHAUSTED:
      return absl::StatusCode::kResourceExhausted;
    case ::grpc::StatusCode::FAILED_PRECONDITION:
      return absl::StatusCode::kFailedPrecondition;
    case ::grpc::StatusCode::ABORTED:
      return absl::StatusCode::kAborted;
    case ::grpc::StatusCode::OUT_OF_RANGE:
      return absl::StatusCode::kOutOfRange;
    case ::grpc::StatusCode::UNIMPLEMENTED:
      return absl::StatusCode::kUnimplemented;
    case ::grpc::StatusCode::INTERNAL:
      return absl::StatusCode::kInternal;
    case ::grpc::StatusCode::UNAVAILABLE:
      return absl::StatusCode::kUnavailable;
    case ::grpc::StatusCode::DATA_LOSS:
      return absl::StatusCode::kDataLoss;
    default:
      return absl::StatusCode::kUnknown;
  }
}

absl::Status statusFromGrpc(
    const ::grpc::Status& status,
    const absl::string_view context) {
  if (status.ok()) {
    return absl::OkStatus();
  }
  return absl::Status(
      mapGrpcStatusCode(status.error_code()),
      std::string(context) + ": " + status.error_message());
}

bool isRetryableGrpcStatus(const ::grpc::Status& status) {
  return
      status.error_code() == ::grpc::StatusCode::UNAVAILABLE ||
      status.error_code() == ::grpc::StatusCode::CANCELLED ||
      status.error_code() == ::grpc::StatusCode::DEADLINE_EXCEEDED;
}

std::chrono::milliseconds retryBackoffForAttempt(const int attempt) {
  const int boundedAttempt = std::max(0, attempt);
  const auto delay = kRetryBackoffBase * (1 << boundedAttempt);
  return std::min(delay, kRetryBackoffMax);
}

template <typename ResponseT, typename RpcInvokerFnT>
absl::StatusOr<ResponseT> callManagerUnaryWithRedirects(
    const std::vector<std::string>& orderedTargets,
    const size_t quorumFailureThreshold,
    const std::function<bool(absl::string_view)>& isSeedTargetFn,
    const std::function<void(const std::string&)>& noteLeaderHintFn,
    const std::function<void(const std::string&)>& noteSuccessfulTargetFn,
    const std::string& caCertPath,
    const absl::string_view operation,
    RpcInvokerFnT&& rpcInvokerFn) {
  std::optional<std::string> preferredTarget;
  std::unordered_set<std::string> retryableFailedSeedTargets;
  std::unordered_set<std::string> visitedRedirectTargets;
  size_t nextSeedIndex = 0;
  int redirectHops = 0;
  int unavailableResultAttempts = 0;
  while (preferredTarget.has_value() || nextSeedIndex < orderedTargets.size()) {
    std::string target;
    if (preferredTarget.has_value()) {
      target = *preferredTarget;
      preferredTarget.reset();
    } else {
      target = orderedTargets[nextSeedIndex++];
    }
    const absl::StatusOr<std::string> dialTarget = normalizeDialTarget(target);
    if (!dialTarget.ok()) {
      return dialTarget.status();
    }
    const absl::StatusOr<std::shared_ptr<::grpc::Channel>> channel =
        lumesof::base::net::buildGrpcChannel(*dialTarget, caCertPath);
    if (!channel.ok()) {
      return channel.status();
    }
    std::unique_ptr<OpNetSubstrateManagerService::Stub> stub =
        OpNetSubstrateManagerService::NewStub(*channel);

    ResponseT response;
    ::grpc::ClientContext context;
    const ::grpc::Status grpcStatus =
        rpcInvokerFn(*stub, &context, &response, target);
    if (!grpcStatus.ok()) {
      if (isRetryableGrpcStatus(grpcStatus)) {
        if (isSeedTargetFn(target)) {
          retryableFailedSeedTargets.insert(target);
        }
        if (retryableFailedSeedTargets.size() >= quorumFailureThreshold) {
          return absl::UnavailableError(
              absl::StrCat(
                  operation,
                  " failed after retryable transport errors from a majority of targets"));
        }
        ABSL_LOG(WARNING) << operation
                          << " transient transport error; trying next target"
                          << " target=" << target
                          << " status=" << grpcStatus.error_message();
        std::this_thread::sleep_for(
            retryBackoffForAttempt(
                static_cast<int>(retryableFailedSeedTargets.size())));
        continue;
      }
      return statusFromGrpc(
          grpcStatus,
          absl::StrCat(operation, " RPC failed"));
    }

    switch (response.outcome_case()) {
      case ResponseT::kResult:
        if (
            response.result().code() == OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE &&
            absl::StartsWith(
                response.result().message(),
                state_machine::kMutationFencedPrefix)) {
          // Substrate design §8: fenced, retry after resume. Retrying before
          // the resume cannot succeed, so the refusal goes back to the caller
          // at once with its message.
          ABSL_LOG(INFO) << operation << " refused as fenced; not retrying"
                         << " target=" << target
                         << " message=" << response.result().message();
          return response;
        }
        if (
            response.result().code() == OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE) {
          ++unavailableResultAttempts;
          if (unavailableResultAttempts > kMaxRedirectAttempts) {
            return absl::UnavailableError(
                absl::StrCat(
                    operation,
                    " failed after maximum transient unavailable retries"));
          }
          ABSL_LOG(WARNING) << operation
                            << " transient unavailable result; retrying target"
                            << " target=" << target
                            << " message=" << response.result().message();
          std::this_thread::sleep_for(
              retryBackoffForAttempt(unavailableResultAttempts));
          preferredTarget = target;
          continue;
        }
        noteSuccessfulTargetFn(target);
        return response;
      case ResponseT::kRedirect: {
        if (redirectHops >= kMaxRedirectAttempts) {
          return absl::UnavailableError(
              absl::StrCat(operation, " failed after maximum redirect attempts"));
        }
        const absl::StatusOr<std::string> canonicalRedirectTarget =
            canonicalizeTarget(response.redirect().target());
        if (!canonicalRedirectTarget.ok()) {
          return absl::UnavailableError(
              absl::StrCat(
                  operation,
                  " redirect target is invalid: ",
                  response.redirect().target()));
        }
        if (*canonicalRedirectTarget == target) {
          ABSL_LOG(WARNING) << operation
                            << " self-redirect observed; trying next target"
                            << " target=" << target;
          visitedRedirectTargets.insert(target);
          unavailableResultAttempts = 0;
          ++redirectHops;
          while (
              nextSeedIndex < orderedTargets.size() &&
              orderedTargets[nextSeedIndex] == target) {
            ++nextSeedIndex;
          }
          if (nextSeedIndex < orderedTargets.size()) {
            preferredTarget = orderedTargets[nextSeedIndex++];
            noteLeaderHintFn(*preferredTarget);
          }
          continue;
        }
        if (visitedRedirectTargets.contains(*canonicalRedirectTarget)) {
          return absl::UnavailableError(
              absl::StrCat(
                  operation,
                  " redirect loop detected target=",
                  *canonicalRedirectTarget));
        }
        visitedRedirectTargets.insert(target);
        noteLeaderHintFn(*canonicalRedirectTarget);
        unavailableResultAttempts = 0;
        preferredTarget = *canonicalRedirectTarget;
        ++redirectHops;
        continue;
      }
      case ResponseT::OUTCOME_NOT_SET:
        return absl::InternalError(
            absl::StrCat(operation, " response outcome is not set"));
      default:
        return absl::InternalError(
            absl::StrCat(operation, " response outcome is unknown"));
    }
  }

  if (retryableFailedSeedTargets.size() >= quorumFailureThreshold) {
    return absl::UnavailableError(
        absl::StrCat(
            operation,
            " failed after retryable failures from a majority of targets"));
  }
  return absl::UnavailableError(absl::StrCat(operation, " exhausted candidate targets"));
}

}  // namespace

OpNetSubstrateManagerClient::OpNetSubstrateManagerClient(
    std::string target,
    std::string caCertPath)
    : caCertPath_(std::move(caCertPath)) {
  const absl::StatusOr<std::vector<std::string>> canonicalTargets =
      canonicalizeTargetList(target);
  if (!canonicalTargets.ok()) {
    ABSL_LOG(FATAL) << "invalid manager target list: " << target
                    << " status=" << canonicalTargets.status();
  }
  seedTargets_ = *canonicalTargets;
  leaderHint_ = seedTargets_.front();
}

absl::Status OpNetSubstrateManagerClient::createJobId(
    const std::string& jobId) const {
  return _createJobIdOnce(jobId);
}

absl::Status OpNetSubstrateManagerClient::_createJobIdOnce(
    const std::string& jobId) const {
  const absl::StatusOr<OpNetSubstrateCreateJobIdResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreateJobIdResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreateJobId",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreateJobIdResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreateJobIdRequest request;
            request.set_job_id(jobId);
            request.set_reachable_address(currentTarget);
            return stub.CreateJobId(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreateJobId");
}

absl::Status OpNetSubstrateManagerClient::deleteJobId(
    const std::string& jobId,
    const bool cascade) const {
  return _deleteJobIdOnce(jobId, cascade);
}

absl::Status OpNetSubstrateManagerClient::_deleteJobIdOnce(
    const std::string& jobId,
    const bool cascade) const {
  const absl::StatusOr<OpNetSubstrateDeleteJobIdResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateDeleteJobIdResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "DeleteJobId",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateDeleteJobIdResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateDeleteJobIdRequest request;
            request.set_job_id(jobId);
            request.set_cascade(cascade);
            request.set_reachable_address(currentTarget);
            return stub.DeleteJobId(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "DeleteJobId");
}

absl::Status OpNetSubstrateManagerClient::createNodeId(
    const std::string& nodeId,
    const std::string& jobId) const {
  return _createNodeIdOnce(nodeId, jobId);
}

absl::Status OpNetSubstrateManagerClient::_createNodeIdOnce(
    const std::string& nodeId,
    const std::string& jobId) const {
  const absl::StatusOr<OpNetSubstrateCreateNodeIdResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreateNodeIdResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreateNodeId",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreateNodeIdResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreateNodeIdRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_reachable_address(currentTarget);
            return stub.CreateNodeId(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreateNodeId");
}

absl::Status OpNetSubstrateManagerClient::deleteNodeId(
    const std::string& nodeId,
    const bool cascade) const {
  return _deleteNodeIdOnce(nodeId, cascade);
}

absl::Status OpNetSubstrateManagerClient::_deleteNodeIdOnce(
    const std::string& nodeId,
    const bool cascade) const {
  const absl::StatusOr<OpNetSubstrateDeleteNodeIdResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateDeleteNodeIdResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "DeleteNodeId",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateDeleteNodeIdResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateDeleteNodeIdRequest request;
            request.set_node_id(nodeId);
            request.set_cascade(cascade);
            request.set_reachable_address(currentTarget);
            return stub.DeleteNodeId(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "DeleteNodeId");
}

absl::Status OpNetSubstrateManagerClient::createQueue(
    const state_machine::MultiQueueQueueKey& queueKey,
    const int64_t pendingAckMaxDurationMillis,
    const state_machine::MultiQueueQueueKind queueKind) const {
  return _createQueueOnce(queueKey, pendingAckMaxDurationMillis, queueKind);
}

absl::Status OpNetSubstrateManagerClient::_createQueueOnce(
    const state_machine::MultiQueueQueueKey& queueKey,
    const int64_t pendingAckMaxDurationMillis,
    const state_machine::MultiQueueQueueKind queueKind) const {
  const absl::StatusOr<OpNetSubstrateCreateQueueResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreateQueueResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreateQueue",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreateQueueResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreateQueueRequest request;
            *request.mutable_queue_key() = queueKey;
            request.set_pending_ack_max_duration_millis(pendingAckMaxDurationMillis);
            request.set_queue_kind(queueKind);
            request.set_reachable_address(currentTarget);
            return stub.CreateQueue(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreateQueue");
}

absl::Status OpNetSubstrateManagerClient::deleteQueue(
    const state_machine::MultiQueueQueueKey& queueKey) const {
  return _deleteQueueOnce(queueKey);
}

absl::Status OpNetSubstrateManagerClient::_deleteQueueOnce(
    const state_machine::MultiQueueQueueKey& queueKey) const {
  const absl::StatusOr<OpNetSubstrateDeleteQueueResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateDeleteQueueResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "DeleteQueue",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateDeleteQueueResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateDeleteQueueRequest request;
            *request.mutable_queue_key() = queueKey;
            request.set_reachable_address(currentTarget);
            return stub.DeleteQueue(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "DeleteQueue");
}

absl::Status OpNetSubstrateManagerClient::createScatterer(
    const state_machine::MultiQueueScattererKey& scattererKey,
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>& subportBindings,
    const int64_t defaultTimeoutMillis) const {
  return _createScattererOnce(
      scattererKey, gathererKey, subportBindings, defaultTimeoutMillis);
}

absl::Status OpNetSubstrateManagerClient::_createScattererOnce(
    const state_machine::MultiQueueScattererKey& scattererKey,
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>& subportBindings,
    const int64_t defaultTimeoutMillis) const {
  const absl::StatusOr<OpNetSubstrateCreateScattererResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreateScattererResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreateScatterer",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreateScattererResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreateScattererRequest request;
            *request.mutable_scatterer_key() = scattererKey;
            *request.mutable_gatherer_key() = gathererKey;
            for (const auto& subportBinding : subportBindings) {
              *request.add_subport_bindings() = subportBinding;
            }
            request.set_default_timeout_millis(defaultTimeoutMillis);
            request.set_reachable_address(currentTarget);
            return stub.CreateScatterer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreateScatterer");
}

absl::Status OpNetSubstrateManagerClient::createGatherer(
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<std::string>& subportNames,
    const int64_t defaultTimeoutMillis,
    const int64_t pendingAckMaxDurationMillis) const {
  return _createGathererOnce(
      gathererKey,
      subportNames,
      defaultTimeoutMillis,
      pendingAckMaxDurationMillis);
}

absl::Status OpNetSubstrateManagerClient::_createGathererOnce(
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<std::string>& subportNames,
    const int64_t defaultTimeoutMillis,
    const int64_t pendingAckMaxDurationMillis) const {
  const absl::StatusOr<OpNetSubstrateCreateGathererResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreateGathererResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreateGatherer",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreateGathererResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreateGathererRequest request;
            *request.mutable_gatherer_key() = gathererKey;
            for (const std::string& subportName : subportNames) {
              request.add_subport_names(subportName);
            }
            request.set_default_timeout_millis(defaultTimeoutMillis);
            request.set_pending_ack_max_duration_millis(pendingAckMaxDurationMillis);
            request.set_reachable_address(currentTarget);
            return stub.CreateGatherer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreateGatherer");
}

absl::StatusOr<std::string> OpNetSubstrateManagerClient::createPromiseNamespace(
    const std::string& jobId,
    const std::string& namespaceId,
    const std::vector<std::string>& nodeIds,
    const int64_t pendingAckMaxDurationMillis) const {
  const absl::StatusOr<OpNetSubstrateCreatePromiseNamespaceResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateCreatePromiseNamespaceResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "CreatePromiseNamespace",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateCreatePromiseNamespaceResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateCreatePromiseNamespaceRequest request;
            request.set_job_id(jobId);
            request.set_namespace_id(namespaceId);
            for (const std::string& nodeId : nodeIds) {
              request.add_node_ids(nodeId);
            }
            request.set_pending_ack_max_duration_millis(
                pendingAckMaxDurationMillis);
            request.set_reachable_address(currentTarget);
            return stub.CreatePromiseNamespace(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status status = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "CreatePromiseNamespace");
  if (!status.ok()) {
    return status;
  }
  return response->task_queue_id();
}

absl::StatusOr<OpNetSubstrateManagerClient::PromiseNamespaceForNodeResponse>
OpNetSubstrateManagerClient::getPromiseNamespaceForNode(
    const std::string& jobId,
    const std::string& nodeId) const {
  const absl::StatusOr<OpNetSubstrateGetPromiseNamespaceForNodeResponse>
      response = callManagerUnaryWithRedirects<
          OpNetSubstrateGetPromiseNamespaceForNodeResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "GetPromiseNamespaceForNode",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateGetPromiseNamespaceForNodeResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateGetPromiseNamespaceForNodeRequest request;
            request.set_job_id(jobId);
            request.set_node_id(nodeId);
            request.set_reachable_address(currentTarget);
            return stub.GetPromiseNamespaceForNode(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status status = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "GetPromiseNamespaceForNode");
  if (!status.ok()) {
    return status;
  }
  return PromiseNamespaceForNodeResponse{
      .namespaceId = response->namespace_id(),
      .taskQueueId = response->task_queue_id(),
  };
}

absl::Status OpNetSubstrateManagerClient::registerCallLink(
    const std::string& jobId,
    const std::string& callLink,
    const std::string& calleeNamespaceId,
    const std::string& servicePort,
    const std::vector<std::string>& producerNamespaceIds,
    const int64_t pendingAckMaxDurationMillis) const {
  const absl::StatusOr<OpNetSubstrateRegisterCallLinkResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateRegisterCallLinkResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "RegisterCallLink",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateRegisterCallLinkResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateRegisterCallLinkRequest request;
            request.set_job_id(jobId);
            request.set_call_link(callLink);
            request.set_callee_namespace_id(calleeNamespaceId);
            request.set_service_port(servicePort);
            for (const std::string& producerNamespaceId : producerNamespaceIds) {
              request.add_producer_namespace_ids(producerNamespaceId);
            }
            request.set_pending_ack_max_duration_millis(
                pendingAckMaxDurationMillis);
            request.set_reachable_address(currentTarget);
            return stub.RegisterCallLink(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "RegisterCallLink");
}

absl::StatusOr<std::string> OpNetSubstrateManagerClient::getNodeBindToken(
    const std::string& jobId,
    const std::string& nodeId) const {
  absl::StatusOr<OpNetSubstrateGetNodeBindTokenResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateGetNodeBindTokenResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "GetNodeBindToken",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateGetNodeBindTokenResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateGetNodeBindTokenRequest request;
            request.set_job_id(jobId);
            request.set_node_id(nodeId);
            request.set_reachable_address(currentTarget);
            return stub.GetNodeBindToken(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status status = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "GetNodeBindToken");
  if (!status.ok()) {
    return status;
  }
  return std::move(*response->mutable_node_bind_token());
}

absl::StatusOr<OpNetSubstrateManagerClient::QueueEmptyResponse>
OpNetSubstrateManagerClient::isQueueEmpty(
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) const {
  return _isQueueEmptyOnce(queueKey, readConsistency);
}

absl::StatusOr<OpNetSubstrateManagerClient::QueueEmptyResponse>
OpNetSubstrateManagerClient::_isQueueEmptyOnce(
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) const {
  const absl::StatusOr<OpNetSubstrateIsQueueEmptyResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateIsQueueEmptyResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "IsQueueEmpty",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateIsQueueEmptyResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateIsQueueEmptyRequest request;
            *request.mutable_queue_key() = queueKey;
            request.set_read_consistency(readConsistency);
            request.set_reachable_address(currentTarget);
            return stub.IsQueueEmpty(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "IsQueueEmpty");
  if (!opStatus.ok()) {
    return opStatus;
  }

  return QueueEmptyResponse{
      .queueEmpty = response->queue_empty(),
      .lastAppliedIndex = response->read_metadata().last_applied_index(),
      .lastAppliedTerm = response->read_metadata().last_applied_term(),
      .hasAppliedTerm = response->read_metadata().has_applied_term(),
  };
}

absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse>
OpNetSubstrateManagerClient::getQueueStats(
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) const {
  return _getQueueStatsOnce(queueKey, readConsistency);
}

absl::StatusOr<OpNetSubstrateManagerClient::QueueStatsResponse>
OpNetSubstrateManagerClient::_getQueueStatsOnce(
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) const {
  const absl::StatusOr<OpNetSubstrateGetQueueStatsResponse> response =
      callManagerUnaryWithRedirects<OpNetSubstrateGetQueueStatsResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "GetQueueStats",
          [&](OpNetSubstrateManagerService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateGetQueueStatsResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateGetQueueStatsRequest request;
            *request.mutable_queue_key() = queueKey;
            request.set_read_consistency(readConsistency);
            request.set_reachable_address(currentTarget);
            return stub.GetQueueStats(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "GetQueueStats");
  if (!opStatus.ok()) {
    return opStatus;
  }

  return QueueStatsResponse{
      .queueStats = response->queue_stats(),
      .lastAppliedIndex = response->read_metadata().last_applied_index(),
      .lastAppliedTerm = response->read_metadata().last_applied_term(),
      .hasAppliedTerm = response->read_metadata().has_applied_term(),
  };
}

std::vector<std::string> OpNetSubstrateManagerClient::_orderedTargetsForAttempt() const {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<std::string> orderedTargets;
  std::unordered_set<std::string> seenTargets;
  if (!leaderHint_.empty() && seenTargets.insert(leaderHint_).second) {
    orderedTargets.push_back(leaderHint_);
  }
  for (size_t offset = 0; offset < seedTargets_.size(); ++offset) {
    const size_t index = (nextSeedIndex_ + offset) % seedTargets_.size();
    const std::string& target = seedTargets_[index];
    if (!seenTargets.insert(target).second) {
      continue;
    }
    orderedTargets.push_back(target);
  }
  return orderedTargets;
}

size_t OpNetSubstrateManagerClient::_quorumFailureThreshold() const {
  return (seedTargets_.size() / 2) + 1;
}

bool OpNetSubstrateManagerClient::_isSeedTarget(const absl::string_view target) const {
  return std::find(seedTargets_.begin(), seedTargets_.end(), target) != seedTargets_.end();
}

void OpNetSubstrateManagerClient::_noteLeaderHint(const std::string& target) const {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
}

void OpNetSubstrateManagerClient::_noteSuccessfulTarget(const std::string& target) const {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
  const auto it = std::find(seedTargets_.begin(), seedTargets_.end(), target);
  if (it == seedTargets_.end()) {
    return;
  }
  const size_t index = static_cast<size_t>(std::distance(seedTargets_.begin(), it));
  nextSeedIndex_ = (index + 1) % seedTargets_.size();
}

absl::Status OpNetSubstrateManagerClient::_statusFromResult(
    const OpNetSubstrateResult& result) {
  if (
      result.validation_error_code() !=
      OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_UNSPECIFIED) {
    switch (result.validation_error_code()) {
      case OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH:
        return absl::InvalidArgumentError(result.message());
      case OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING:
        return absl::FailedPreconditionError(result.message());
      case OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_INVALID_GATHERER_CHILD_TICKET:
        return absl::NotFoundError(result.message());
      case OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_UNSPECIFIED:
        break;
      default:
        return absl::InternalError(
            "manager response validation error code is unknown");
    }
  }

  absl::Status status;
  switch (result.code()) {
    case OPNET_SUBSTRATE_RESULT_CODE_OK:
      status = absl::OkStatus();
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT:
      status = absl::InvalidArgumentError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND:
      status = absl::NotFoundError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
      status = absl::AlreadyExistsError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION:
      status = absl::FailedPreconditionError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE:
      status = absl::UnavailableError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_RESOURCE_EXHAUSTED:
      status = absl::ResourceExhaustedError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_DEADLINE_EXCEEDED:
      status = absl::DeadlineExceededError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED:
      status = absl::PermissionDeniedError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_INTERNAL:
      status = absl::InternalError(result.message());
      break;
    case OPNET_SUBSTRATE_RESULT_CODE_UNSPECIFIED:
      status = absl::InternalError("manager response result code is unspecified");
      break;
    default:
      status = absl::InternalError("manager response result code is unknown");
      break;
  }

  return status;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
