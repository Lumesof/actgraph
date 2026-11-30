#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"

#include <algorithm>
#include <chrono>
#include <exception>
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
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr int kMaxRedirectAttempts = 8;
constexpr size_t kBlockingExecutorThreads = 4;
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

absl::Status statusFromStdException(
    const absl::string_view operation,
    const std::exception& ex) {
  return absl::InternalError(
      absl::StrCat(operation, " exception: ", ex.what()));
}

absl::Status statusFromUnknownException(const absl::string_view operation) {
  return absl::InternalError(
      absl::StrCat(operation, " threw non-std exception"));
}

absl::Status runStatusTask(
    folly::coro::Task<absl::Status> task,
    const absl::string_view operation) {
  try {
    static folly::CPUThreadPoolExecutor executor(kBlockingExecutorThreads);
    return folly::coro::blockingWait(
        std::move(task).scheduleOn(folly::getKeepAliveToken(executor)));
  } catch (const std::exception& ex) {
    return statusFromStdException(operation, ex);
  } catch (...) {
    return statusFromUnknownException(operation);
  }
}

template <typename T>
absl::StatusOr<T> runStatusOrTask(
    folly::coro::Task<absl::StatusOr<T>> task,
    const absl::string_view operation) {
  try {
    static folly::CPUThreadPoolExecutor executor(kBlockingExecutorThreads);
    return folly::coro::blockingWait(
        std::move(task).scheduleOn(folly::getKeepAliveToken(executor)));
  } catch (const std::exception& ex) {
    return statusFromStdException(operation, ex);
  } catch (...) {
    return statusFromUnknownException(operation);
  }
}

template <typename ResponseT, typename RpcInvokerFnT>
absl::StatusOr<ResponseT> callNodeUnaryWithRedirects(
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
    std::unique_ptr<OpNetSubstrateNodeService::Stub> stub =
        OpNetSubstrateNodeService::NewStub(*channel);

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
  return absl::UnavailableError(
      absl::StrCat(operation, " exhausted candidate targets"));
}

}  // namespace

OpNetSubstrateNodeClient::OpNetSubstrateNodeClient(
    std::string target,
    const int32_t maxRedirectAttempts,
    std::string caCertPath,
    internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy)
    : caCertPath_(std::move(caCertPath)) {
  const absl::StatusOr<std::vector<std::string>> canonicalTargets =
      canonicalizeTargetList(target);
  if (!canonicalTargets.ok()) {
    ABSL_LOG(FATAL) << "invalid node target list: " << target
                    << " status=" << canonicalTargets.status();
  }
  seedTargets_ = *canonicalTargets;
  leaderHint_ = seedTargets_.front();
  asyncStreamClient_ =
      std::make_shared<internal::OpNetSubstrateNodeStreamClient>(
          target,
          maxRedirectAttempts,
          caCertPath_,
          std::move(retryPolicy));
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::createPromise(
    const OpNetSubstrateCreatePromiseRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("create_promise", request, requestId),
      "create_promise");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::createCall(
    const OpNetSubstrateCreateCallRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("create_call", request, requestId),
      "create_call");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::fulfillPromise(
    const OpNetSubstrateFulfillPromiseRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("fulfill_promise", request, requestId),
      "fulfill_promise");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::failPromise(
    const OpNetSubstrateFailPromiseRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("fail_promise", request, requestId),
      "fail_promise");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::cancelFuture(
    const OpNetSubstrateCancelFutureRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("cancel_future", request, requestId),
      "cancel_future");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::retireFuture(
    const OpNetSubstrateRetireFutureRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("retire_future", request, requestId),
      "retire_future");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::resolvePromiseNode(
    const OpNetSubstrateResolvePromiseNodeRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("resolve_promise_node", request, requestId),
      "resolve_promise_node");
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateNodeClient::awaitFuture(
    const OpNetSubstrateAwaitFutureRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::MultiQueuePromiseResult>(
      streamClient->co_promiseOperation("await_future", request, requestId),
      "await_future");
}

absl::StatusOr<OpNetSubstrateKvResponse> OpNetSubstrateNodeClient::kvGet(
    const OpNetSubstrateKvGetRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<OpNetSubstrateKvResponse>(
      streamClient->co_kvOperation("kv_get", request, requestId), "kv_get");
}

absl::StatusOr<OpNetSubstrateKvResponse> OpNetSubstrateNodeClient::kvCreateIfAbsent(
    const OpNetSubstrateKvCreateIfAbsentRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<OpNetSubstrateKvResponse>(
      streamClient->co_kvOperation("kv_create_if_absent", request, requestId), "kv_create_if_absent");
}

absl::StatusOr<OpNetSubstrateKvResponse> OpNetSubstrateNodeClient::kvCompareAndSet(
    const OpNetSubstrateKvCompareAndSetRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<OpNetSubstrateKvResponse>(
      streamClient->co_kvOperation("kv_compare_and_set", request, requestId), "kv_compare_and_set");
}

absl::StatusOr<OpNetSubstrateKvResponse> OpNetSubstrateNodeClient::kvDelete(
    const OpNetSubstrateKvDeleteRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<OpNetSubstrateKvResponse>(
      streamClient->co_kvOperation("kv_delete", request, requestId), "kv_delete");
}

absl::StatusOr<OpNetSubstrateKvResponse> OpNetSubstrateNodeClient::kvList(
    const OpNetSubstrateKvListRequest& request,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<OpNetSubstrateKvResponse>(
      streamClient->co_kvOperation("kv_list", request, requestId), "kv_list");
}

std::weak_ptr<internal::OpNetSubstrateNodeStreamClient>
OpNetSubstrateNodeClient::getAsyncStreamClient() const {
  return asyncStreamClient_;
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::addProducer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const std::string& nodeBindToken) const {
  return _addProducerOnce(nodeId, jobId, linkRef, portName, nodeBindToken);
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::_addProducerOnce(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const std::string& nodeBindToken) const {
  const absl::StatusOr<OpNetSubstrateAddProducerResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateAddProducerResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "AddProducer",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateAddProducerResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateAddProducerRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_link_ref(linkRef);
            request.set_port_name(portName);
            request.set_node_bind_token(nodeBindToken);
            request.set_reachable_address(currentTarget);
            return stub.AddProducer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "AddProducer");
  if (!opStatus.ok()) {
    return opStatus;
  }
  return response->producer_handle();
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::addConsumer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const int32_t maxConcurrency,
    const std::string& nodeBindToken) const {
  return _addConsumerOnce(
      nodeId, jobId, linkRef, portName, maxConcurrency, nodeBindToken);
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::_addConsumerOnce(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const int32_t maxConcurrency,
    const std::string& nodeBindToken) const {
  const absl::StatusOr<OpNetSubstrateAddConsumerResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateAddConsumerResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "AddConsumer",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateAddConsumerResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateAddConsumerRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_link_ref(linkRef);
            request.set_port_name(portName);
            request.set_max_concurrency(maxConcurrency);
            request.set_node_bind_token(nodeBindToken);
            request.set_reachable_address(currentTarget);
            return stub.AddConsumer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "AddConsumer");
  if (!opStatus.ok()) {
    return opStatus;
  }
  return response->consumer_handle();
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::addScatterer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& scattererLinkRef,
    const std::string& portName,
    const std::string& nodeBindToken) const {
  return _addScattererOnce(
      nodeId, jobId, scattererLinkRef, portName, nodeBindToken);
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::_addScattererOnce(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& scattererLinkRef,
    const std::string& portName,
    const std::string& nodeBindToken) const {
  const absl::StatusOr<OpNetSubstrateAddScattererResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateAddScattererResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "AddScatterer",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateAddScattererResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateAddScattererRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_scatterer_link_ref(scattererLinkRef);
            request.set_port_name(portName);
            request.set_node_bind_token(nodeBindToken);
            request.set_reachable_address(currentTarget);
            return stub.AddScatterer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "AddScatterer");
  if (!opStatus.ok()) {
    return opStatus;
  }
  return response->connection_id();
}

absl::StatusOr<std::string>
OpNetSubstrateNodeClient::addGatherer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& gathererLinkRef,
    const std::string& portName,
    const int32_t maxConcurrency,
    const std::string& nodeBindToken) const {
  return _addGathererOnce(
      nodeId, jobId, gathererLinkRef, portName, maxConcurrency, nodeBindToken);
}

absl::StatusOr<std::string>
OpNetSubstrateNodeClient::_addGathererOnce(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& gathererLinkRef,
    const std::string& portName,
    const int32_t maxConcurrency,
    const std::string& nodeBindToken) const {
  const absl::StatusOr<OpNetSubstrateAddGathererResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateAddGathererResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "AddGatherer",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateAddGathererResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateAddGathererRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_gatherer_link_ref(gathererLinkRef);
            request.set_port_name(portName);
            request.set_max_concurrency(maxConcurrency);
            request.set_node_bind_token(nodeBindToken);
            request.set_reachable_address(currentTarget);
            return stub.AddGatherer(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "AddGatherer");
  if (!opStatus.ok()) {
    return opStatus;
  }
  return response->consumer_handle();
}

absl::StatusOr<std::string> OpNetSubstrateNodeClient::attachKv(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& kvName,
    const std::string& nodeBindToken) const {
  const absl::StatusOr<OpNetSubstrateAttachKvResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateAttachKvResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "AttachKv",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateAttachKvResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateAttachKvRequest request;
            request.set_node_id(nodeId);
            request.set_job_id(jobId);
            request.set_kv_name(kvName);
            request.set_node_bind_token(nodeBindToken);
            request.set_reachable_address(currentTarget);
            return stub.AttachKv(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  const absl::Status opStatus = statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "AttachKv");
  if (!opStatus.ok()) {
    return opStatus;
  }
  return response->kv_handle();
}

absl::Status OpNetSubstrateNodeClient::deleteConnection(
    const std::string& connectionId) const {
  return _deleteConnectionOnce(connectionId);
}

absl::Status OpNetSubstrateNodeClient::_deleteConnectionOnce(
    const std::string& connectionId) const {
  const absl::StatusOr<OpNetSubstrateDeleteConnectionResponse> response =
      callNodeUnaryWithRedirects<OpNetSubstrateDeleteConnectionResponse>(
          _orderedTargetsForAttempt(),
          _quorumFailureThreshold(),
          [this](const absl::string_view target) { return _isSeedTarget(target); },
          [this](const std::string& target) { _noteLeaderHint(target); },
          [this](const std::string& target) { _noteSuccessfulTarget(target); },
          caCertPath_,
          "DeleteConnection",
          [&](OpNetSubstrateNodeService::Stub& stub,
              ::grpc::ClientContext* context,
              OpNetSubstrateDeleteConnectionResponse* outResponse,
              const std::string& currentTarget) {
            OpNetSubstrateDeleteConnectionRequest request;
            request.set_connection_id(connectionId);
            request.set_reachable_address(currentTarget);
            return stub.DeleteConnection(context, request, outResponse);
          });
  if (!response.ok()) {
    return response.status();
  }
  return statusFromUnaryResultOnly(
      *response,
      [](const OpNetSubstrateResult& result) { return _statusFromResult(result); },
      "DeleteConnection");
}

absl::Status OpNetSubstrateNodeClient::enqueue(
    const std::string& connectionId,
    const state_machine::QueueMessage& message,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusTask(
      streamClient->co_enqueue(connectionId, message, requestId),
      "enqueue");
}

absl::StatusOr<state_machine::QueueMessage> OpNetSubstrateNodeClient::dequeue(
    const std::string& connectionId,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusOrTask<state_machine::QueueMessage>(
      streamClient->co_dequeue(
          connectionId,
          requestId),
      "dequeue");
}

absl::Status OpNetSubstrateNodeClient::ack(
    const std::string& connectionId,
    const std::string& messageId,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusTask(
      streamClient->co_ack(connectionId, messageId, requestId),
      "ack");
}

absl::Status OpNetSubstrateNodeClient::nack(
    const std::string& connectionId,
    const std::string& messageId,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusTask(
      streamClient->co_nack(connectionId, messageId, requestId),
      "nack");
}

absl::Status OpNetSubstrateNodeClient::nackAll(
    const std::string& connectionId,
    const std::string& requestId) const {
  const std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> streamClient =
      getAsyncStreamClient().lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError(
        "async stream client unavailable");
  }
  return runStatusTask(
      streamClient->co_nackAll(connectionId, requestId),
      "nackAll");
}

std::vector<std::string> OpNetSubstrateNodeClient::_orderedTargetsForAttempt() const {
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

size_t OpNetSubstrateNodeClient::_quorumFailureThreshold() const {
  return (seedTargets_.size() / 2) + 1;
}

bool OpNetSubstrateNodeClient::_isSeedTarget(const absl::string_view target) const {
  return std::find(seedTargets_.begin(), seedTargets_.end(), target) != seedTargets_.end();
}

void OpNetSubstrateNodeClient::_noteLeaderHint(const std::string& target) const {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
}

void OpNetSubstrateNodeClient::_noteSuccessfulTarget(const std::string& target) const {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
  const auto it = std::find(seedTargets_.begin(), seedTargets_.end(), target);
  if (it == seedTargets_.end()) {
    return;
  }
  const size_t index = static_cast<size_t>(std::distance(seedTargets_.begin(), it));
  nextSeedIndex_ = (index + 1) % seedTargets_.size();
}

absl::Status OpNetSubstrateNodeClient::_statusFromResult(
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
            "node response validation error code is unknown");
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
      status = absl::InternalError("node response result code is unspecified");
      break;
    default:
      status = absl::InternalError("node response result code is unknown");
      break;
  }

  return status;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
