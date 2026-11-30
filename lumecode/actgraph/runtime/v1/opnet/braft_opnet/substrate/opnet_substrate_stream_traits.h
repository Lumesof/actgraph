#pragma once

#include <memory>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

class OpNetSubstrateStreamTraits final {
 public:
  using RequestEnvelope = OpNetSubstrateDataPlaneRequest;
  using ResponseEnvelope = OpNetSubstrateDataPlaneResponse;

  template <typename PayloadT>
  struct RedirectOutcome {
    bool hasRedirect = false;
    std::string redirectTarget;
    PayloadT payload;
  };

  template <typename RequestT>
  struct ResponseType;

  template <typename RequestT>
  using Response = typename ResponseType<RequestT>::type;

  static std::unique_ptr<::grpc::ClientReaderWriter<RequestEnvelope, ResponseEnvelope>>
  openStream(OpNetSubstrateNodeService::Stub* stub, ::grpc::ClientContext* context);

  static std::string makeRequestId(uint64_t seq);
  static void setRequestId(RequestEnvelope* envelope, absl::string_view id);
  static absl::string_view getRequestId(const ResponseEnvelope& response);

  static absl::Status statusFromGrpc(
      const ::grpc::Status& status,
      absl::string_view context);

  template <typename RequestT>
  static void fillEnvelope(const RequestT& request, RequestEnvelope* envelope);

  template <typename RequestT>
  static absl::StatusOr<Response<RequestT>> parseEnvelope(
      const ResponseEnvelope& response);

  static absl::Status statusFromResult(const OpNetSubstrateResult& result);
};

// Response specializations.

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateEnqueueRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateDequeueRequest> {
  using type = RedirectOutcome<state_machine::QueueMessage>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateAckRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateExtendAckRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateNackRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateNackAllRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateScatterRequest> {
  using type = RedirectOutcome<OpNetSubstrateResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateGatherRequest> {
  using type = RedirectOutcome<OpNetSubstrateGatherDelivery>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<
    OpNetSubstrateDataPlaneHelloRequest> {
  using type = RedirectOutcome<OpNetSubstrateDataPlaneHelloResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateEnqueueRequest>(
    const OpNetSubstrateEnqueueRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateDequeueRequest>(
    const OpNetSubstrateDequeueRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateAckRequest>(
    const OpNetSubstrateAckRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateExtendAckRequest>(
    const OpNetSubstrateExtendAckRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateNackRequest>(
    const OpNetSubstrateNackRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateNackAllRequest>(
    const OpNetSubstrateNackAllRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateScatterRequest>(
    const OpNetSubstrateScatterRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateGatherRequest>(
    const OpNetSubstrateGatherRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateDataPlaneHelloRequest>(
    const OpNetSubstrateDataPlaneHelloRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateEnqueueRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::QueueMessage>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateDequeueRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateAckRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateExtendAckRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateNackRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateNackAllRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateScatterRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateGatherDelivery>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateGatherRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateDataPlaneHelloResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateDataPlaneHelloRequest>(
    const ResponseEnvelope& response);

// Promise operations (Promise state design §5, §7). Success carries the
// Promise result; a failure is a result code.

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateCreatePromiseRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateCreateCallRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateFulfillPromiseRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateFailPromiseRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateCancelFutureRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateRetireFutureRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateResolvePromiseNodeRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateAwaitFutureRequest> {
  using type = RedirectOutcome<state_machine::MultiQueuePromiseResult>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCreatePromiseRequest>(
    const OpNetSubstrateCreatePromiseRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCreateCallRequest>(
    const OpNetSubstrateCreateCallRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateFulfillPromiseRequest>(
    const OpNetSubstrateFulfillPromiseRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateFailPromiseRequest>(
    const OpNetSubstrateFailPromiseRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateCancelFutureRequest>(
    const OpNetSubstrateCancelFutureRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateRetireFutureRequest>(
    const OpNetSubstrateRetireFutureRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateResolvePromiseNodeRequest>(
    const OpNetSubstrateResolvePromiseNodeRequest& request,
    RequestEnvelope* envelope);

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateAwaitFutureRequest>(
    const OpNetSubstrateAwaitFutureRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCreatePromiseRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCreateCallRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateFulfillPromiseRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateFailPromiseRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateCancelFutureRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateRetireFutureRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateResolvePromiseNodeRequest>(
    const ResponseEnvelope& response);

template <>
absl::StatusOr<
    OpNetSubstrateStreamTraits::RedirectOutcome<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateAwaitFutureRequest>(
    const ResponseEnvelope& response);

// The KV operations (substrate design §17). Success, and a KV write refused
// for its key's version, carry the KV response; any other failure is a
// result code.

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateKvGetRequest> {
  using type = RedirectOutcome<OpNetSubstrateKvResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvGetRequest>(
    const OpNetSubstrateKvGetRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvGetRequest>(
    const ResponseEnvelope& response);

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateKvCreateIfAbsentRequest> {
  using type = RedirectOutcome<OpNetSubstrateKvResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvCreateIfAbsentRequest>(
    const OpNetSubstrateKvCreateIfAbsentRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvCreateIfAbsentRequest>(
    const ResponseEnvelope& response);

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateKvCompareAndSetRequest> {
  using type = RedirectOutcome<OpNetSubstrateKvResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvCompareAndSetRequest>(
    const OpNetSubstrateKvCompareAndSetRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvCompareAndSetRequest>(
    const ResponseEnvelope& response);

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateKvDeleteRequest> {
  using type = RedirectOutcome<OpNetSubstrateKvResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvDeleteRequest>(
    const OpNetSubstrateKvDeleteRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvDeleteRequest>(
    const ResponseEnvelope& response);

template <>
struct OpNetSubstrateStreamTraits::ResponseType<OpNetSubstrateKvListRequest> {
  using type = RedirectOutcome<OpNetSubstrateKvResponse>;
};

template <>
void OpNetSubstrateStreamTraits::fillEnvelope<OpNetSubstrateKvListRequest>(
    const OpNetSubstrateKvListRequest& request,
    RequestEnvelope* envelope);

template <>
absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<OpNetSubstrateKvResponse>>
OpNetSubstrateStreamTraits::parseEnvelope<OpNetSubstrateKvListRequest>(
    const ResponseEnvelope& response);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
