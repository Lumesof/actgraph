#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_stream_traits.h"

#include <string>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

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

absl::StatusOr<std::string> redirectTargetFromOutcome(
    const OpNetSubstrateDataPlaneResponse& response) {
  if (response.outcome_case() != OpNetSubstrateDataPlaneResponse::kRedirect) {
    return absl::InvalidArgumentError("response outcome is not redirect");
  }
  const absl::StatusOr<std::string> canonicalTarget =
      canonicalizeTarget(response.redirect().target());
  if (!canonicalTarget.ok()) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid redirect target: ", response.redirect().target()));
  }
  return *canonicalTarget;
}

template <typename PayloadT>
OpNetSubstrateStreamTraits::RedirectOutcome<PayloadT> redirectOutcome(
    const std::string& target) {
  OpNetSubstrateStreamTraits::RedirectOutcome<PayloadT> outcome;
  outcome.hasRedirect = true;
  outcome.redirectTarget = target;
  return outcome;
}

template <typename PayloadT>
OpNetSubstrateStreamTraits::RedirectOutcome<PayloadT> payloadOutcome(
    const PayloadT& payload) {
  OpNetSubstrateStreamTraits::RedirectOutcome<PayloadT> outcome;
  outcome.payload = payload;
  return outcome;
}

absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
resultOrRedirectOutcome(const OpNetSubstrateDataPlaneResponse& response) {
  switch (response.outcome_case()) {
    case OpNetSubstrateDataPlaneResponse::kResult:
      return payloadOutcome(response.result());
    case OpNetSubstrateDataPlaneResponse::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<OpNetSubstrateResult>(*redirectTarget);
    }
    default:
      return absl::InternalError("response missing result/redirect outcome");
  }
}

absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<
    state_machine::MultiQueuePromiseResult>>
promiseOrRedirectOutcome(const OpNetSubstrateDataPlaneResponse& response) {
  switch (response.outcome_case()) {
    case OpNetSubstrateDataPlaneResponse::kPromise:
      return payloadOutcome(response.promise());
    case OpNetSubstrateDataPlaneResponse::kResult: {
      const absl::Status opStatus =
          OpNetSubstrateStreamTraits::statusFromResult(response.result());
      if (!opStatus.ok()) {
        return opStatus;
      }
      return absl::InternalError("promise operation returned ok without result");
    }
    case OpNetSubstrateDataPlaneResponse::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<state_machine::MultiQueuePromiseResult>(
          *redirectTarget);
    }
    default:
      return absl::InternalError(
          "promise response missing promise/result/redirect outcome");
  }
}

absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<
    OpNetSubstrateKvResponse>>
kvOrRedirectOutcome(const OpNetSubstrateDataPlaneResponse& response) {
  switch (response.outcome_case()) {
    case OpNetSubstrateDataPlaneResponse::kKv:
      return payloadOutcome(response.kv());
    case OpNetSubstrateDataPlaneResponse::kResult: {
      const absl::Status opStatus =
          OpNetSubstrateStreamTraits::statusFromResult(response.result());
      if (!opStatus.ok()) {
        return opStatus;
      }
      return absl::InternalError("KV operation returned ok without kv");
    }
    case OpNetSubstrateDataPlaneResponse::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<OpNetSubstrateKvResponse>(*redirectTarget);
    }
    default:
      return absl::InternalError("KV response missing kv/result/redirect outcome");
  }
}

}  // namespace

std::unique_ptr<::grpc::ClientReaderWriter<
    OpNetSubstrateStreamTraits::RequestEnvelope,
    OpNetSubstrateStreamTraits::ResponseEnvelope>>
OpNetSubstrateStreamTraits::openStream(
    OpNetSubstrateNodeService::Stub* stub,
    ::grpc::ClientContext* context) {
  return stub->DataPlaneStream(context);
}

std::string OpNetSubstrateStreamTraits::makeRequestId(const uint64_t seq) {
  return absl::StrCat("req-", seq);
}

void OpNetSubstrateStreamTraits::setRequestId(
    RequestEnvelope* envelope,
    const absl::string_view id) {
  envelope->set_request_id(std::string(id));
}

absl::string_view OpNetSubstrateStreamTraits::getRequestId(
    const ResponseEnvelope& response) {
  return response.request_id();
}

absl::Status OpNetSubstrateStreamTraits::statusFromGrpc(
    const ::grpc::Status& status,
    const absl::string_view context) {
  if (status.ok()) {
    return absl::OkStatus();
  }
  return absl::Status(
      mapGrpcStatusCode(status.error_code()),
      absl::StrCat(context, ": ", status.error_message()));
}

absl::Status OpNetSubstrateStreamTraits::statusFromResult(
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

// fillEnvelope specializations.

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateEnqueueRequest>(
    const OpNetSubstrateEnqueueRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_enqueue() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateDequeueRequest>(
    const OpNetSubstrateDequeueRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_dequeue() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateAckRequest>(
    const OpNetSubstrateAckRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_ack() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateExtendAckRequest>(
    const OpNetSubstrateExtendAckRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_extend_ack() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateNackRequest>(
    const OpNetSubstrateNackRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_nack() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateNackAllRequest>(
    const OpNetSubstrateNackAllRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_nack_all() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateScatterRequest>(
    const OpNetSubstrateScatterRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_scatter() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateGatherRequest>(
    const OpNetSubstrateGatherRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_gather() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateDataPlaneHelloRequest>(
    const OpNetSubstrateDataPlaneHelloRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_hello() = request;
}

// parseEnvelope specializations.

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateEnqueueRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::QueueMessage>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateDequeueRequest>(
    const ResponseEnvelope& response) {
  switch (response.outcome_case()) {
    case ResponseEnvelope::kDequeuedMessage:
      return payloadOutcome(response.dequeued_message());
    case ResponseEnvelope::kResult: {
      const absl::Status opStatus = statusFromResult(response.result());
      if (!opStatus.ok()) {
        return opStatus;
      }
      return absl::InternalError("dequeue returned ok result without message");
    }
    case ResponseEnvelope::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<state_machine::QueueMessage>(*redirectTarget);
    }
    default:
      return absl::InternalError(
          "dequeue response missing result/dequeued/redirect outcome");
  }
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateAckRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateExtendAckRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateNackRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateNackAllRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateScatterRequest>(
    const ResponseEnvelope& response) {
  return resultOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateGatherDelivery>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateGatherRequest>(
    const ResponseEnvelope& response) {
  switch (response.outcome_case()) {
    case ResponseEnvelope::kGatherDelivery:
      return payloadOutcome(response.gather_delivery());
    case ResponseEnvelope::kResult: {
      const absl::Status opStatus = statusFromResult(response.result());
      if (!opStatus.ok()) {
        return opStatus;
      }
      return absl::InternalError(
          "gather returned ok result without gather_delivery payload");
    }
    case ResponseEnvelope::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<OpNetSubstrateGatherDelivery>(*redirectTarget);
    }
    default:
      return absl::InternalError(
          "gather response missing result/gather_delivery/redirect outcome");
  }
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateDataPlaneHelloResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateDataPlaneHelloRequest>(
    const ResponseEnvelope& response) {
  switch (response.outcome_case()) {
    case ResponseEnvelope::kHello:
      return payloadOutcome(response.hello());
    case ResponseEnvelope::kRedirect: {
      const absl::StatusOr<std::string> redirectTarget =
          redirectTargetFromOutcome(response);
      if (!redirectTarget.ok()) {
        return redirectTarget.status();
      }
      return redirectOutcome<OpNetSubstrateDataPlaneHelloResponse>(*redirectTarget);
    }
    default:
      return absl::InternalError("hello response missing hello/redirect outcome");
  }
}

// Promise operations.

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCreatePromiseRequest>(
    const OpNetSubstrateCreatePromiseRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_create_promise() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCreateCallRequest>(
    const OpNetSubstrateCreateCallRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_create_call() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateFulfillPromiseRequest>(
    const OpNetSubstrateFulfillPromiseRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_fulfill_promise() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateFailPromiseRequest>(
    const OpNetSubstrateFailPromiseRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_fail_promise() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCancelFutureRequest>(
    const OpNetSubstrateCancelFutureRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_cancel_future() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateRetireFutureRequest>(
    const OpNetSubstrateRetireFutureRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_retire_future() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateResolvePromiseNodeRequest>(
    const OpNetSubstrateResolvePromiseNodeRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_resolve_promise_node() = request;
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateAwaitFutureRequest>(
    const OpNetSubstrateAwaitFutureRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_await_future() = request;
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCreatePromiseRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCreateCallRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateFulfillPromiseRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateFailPromiseRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCancelFutureRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateRetireFutureRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateResolvePromiseNodeRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateAwaitFutureRequest>(
    const ResponseEnvelope& response) {
  return promiseOrRedirectOutcome(response);
}

// The KV operations (substrate design §17).

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvGetRequest>(
    const OpNetSubstrateKvGetRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_kv_get() = request;
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvGetRequest>(
    const ResponseEnvelope& response) {
  return kvOrRedirectOutcome(response);
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvCreateIfAbsentRequest>(
    const OpNetSubstrateKvCreateIfAbsentRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_kv_create_if_absent() = request;
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvCreateIfAbsentRequest>(
    const ResponseEnvelope& response) {
  return kvOrRedirectOutcome(response);
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvCompareAndSetRequest>(
    const OpNetSubstrateKvCompareAndSetRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_kv_compare_and_set() = request;
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvCompareAndSetRequest>(
    const ResponseEnvelope& response) {
  return kvOrRedirectOutcome(response);
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvDeleteRequest>(
    const OpNetSubstrateKvDeleteRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_kv_delete() = request;
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvDeleteRequest>(
    const ResponseEnvelope& response) {
  return kvOrRedirectOutcome(response);
}

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvListRequest>(
    const OpNetSubstrateKvListRequest& request,
    RequestEnvelope* envelope) {
  *envelope->mutable_kv_list() = request;
}

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvListRequest>(
    const ResponseEnvelope& response) {
  return kvOrRedirectOutcome(response);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
