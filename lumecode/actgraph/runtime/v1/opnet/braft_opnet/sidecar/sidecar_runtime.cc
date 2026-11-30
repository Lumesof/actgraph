#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"

#include <sys/stat.h>

#include <algorithm>
#include <cerrno>
#include <chrono>
#include <cstdint>
#include <cstring>
#include <exception>
#include <filesystem>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/log/absl_log.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <google/protobuf/any.pb.h>
#include <google/rpc/code.pb.h>
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/logging/log_macros.h"
#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/actgraph/runtime/v1/opnet/opnet_controller.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_crash_context.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_uds_bind_policy.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

// Threads of the executor ack-router calls are scheduled onto before a
// blocking wait (runAckRouting).
constexpr size_t kAckRoutingExecutorThreads = 2;

using common::secretFingerprint;

constexpr absl::string_view kSidecarNodeVersion = "braft-opnet-cpp-sidecar";
constexpr absl::string_view kSidecarNodeBackend = "braft-opnet-cpp-sidecar";
// The reserved port of a Promise task consumer (Promise state design §6). Its
// queue messages hold a serialized MultiQueuePromiseTaskDelivery, which the
// sidecar hands over as an Any of that type.
constexpr absl::string_view kPromiseTaskPortName = "__promise_task__";
constexpr absl::string_view kPromiseTaskDeliveryTypeUrl =
    "type.googleapis.com/"
    "lumecode.lumeflow.runtime.v1.opnet.braft_opnet.state_machine."
    "MultiQueuePromiseTaskDelivery";
// Sidecar design §13.2: the error type of a call whose service result the
// substrate refuses for good (a response over the inline limit, say).
constexpr absl::string_view kServiceResultRefusedType = "ServiceResultRefused";
// Bound on the refusal message, so the failure itself fits every inline limit.
constexpr size_t kServiceResultRefusedMessageMaxBytes = 1024;

// Copies the operator's Promise operation into the substrate request and sets
// its connection. The substrate fills the server time and the limits.
absl::StatusOr<substrate::OpNetSubstrateDataPlaneRequest> buildPromiseOperation(
    const PromiseRequest& request,
    const std::string& connectionId) {
  substrate::OpNetSubstrateDataPlaneRequest operation;
  switch (request.op_case()) {
    case PromiseRequest::kCreate: {
      const auto& command = request.create();
      auto* out = operation.mutable_create_promise();
      out->set_connection_id(connectionId);
      out->set_activation_id(command.activation_id());
      out->set_ordinal(command.ordinal());
      out->set_task_spec(command.task_spec());
      if (command.has_deadline_unix_micros()) {
        out->set_deadline_unix_micros(command.deadline_unix_micros());
      }
      if (command.has_explicit_key()) {
        out->set_explicit_key(command.explicit_key());
      }
      return operation;
    }
    case PromiseRequest::kFulfill: {
      const auto& command = request.fulfill();
      auto* out = operation.mutable_fulfill_promise();
      out->set_connection_id(connectionId);
      out->set_root_id(command.root_id());
      out->set_index(command.index());
      out->set_epoch(command.epoch());
      *out->mutable_value() = command.value();
      return operation;
    }
    case PromiseRequest::kFail: {
      const auto& command = request.fail();
      auto* out = operation.mutable_fail_promise();
      out->set_connection_id(connectionId);
      out->set_root_id(command.root_id());
      out->set_index(command.index());
      out->set_epoch(command.epoch());
      *out->mutable_error() = command.error();
      return operation;
    }
    case PromiseRequest::kCancel: {
      const auto& command = request.cancel();
      auto* out = operation.mutable_cancel_future();
      out->set_connection_id(connectionId);
      out->set_root_id(command.root_id());
      out->set_reason(command.reason());
      return operation;
    }
    case PromiseRequest::kRetire: {
      auto* out = operation.mutable_retire_future();
      out->set_connection_id(connectionId);
      out->set_root_id(request.retire().root_id());
      return operation;
    }
    case PromiseRequest::kResolve: {
      const auto& read = request.resolve();
      auto* out = operation.mutable_resolve_promise_node();
      out->set_connection_id(connectionId);
      out->set_root_id(read.root_id());
      out->set_index(read.index());
      out->set_epoch(read.epoch());
      return operation;
    }
    case PromiseRequest::kAwaitFuture: {
      const auto& read = request.await_future();
      auto* out = operation.mutable_await_future();
      out->set_connection_id(connectionId);
      out->set_root_id(read.root_id());
      out->set_timeout_millis(read.timeout_millis());
      // The sidecar sets awaiting_connection_id from awaiting_port (§13.4).
      out->set_awaiting_message_id(read.awaiting_message_id());
      return operation;
    }
    case PromiseRequest::kCreateCall: {
      const auto& command = request.create_call();
      auto* out = operation.mutable_create_call();
      out->set_connection_id(connectionId);
      out->set_activation_id(command.activation_id());
      out->set_ordinal(command.ordinal());
      out->set_request(command.request());
      if (command.has_deadline_unix_micros()) {
        out->set_deadline_unix_micros(command.deadline_unix_micros());
      }
      return operation;
    }
    default:
      return absl::InvalidArgumentError("promise request has no operation");
  }
}

// Poll interval used while waiting for delivery pump loops to leave their
// dequeue loop during shutdown. Intentionally fixed and short: it only bounds
// how quickly shutdown notices the pumps stopped, never how long it waits.
constexpr int64_t kShutdownPumpDrainPollMillis = 10;
// Backoff applied by the heartbeat loop after a failed heartbeat iteration.
// Intentionally fixed and short: HeartbeatReporter owns the real retry
// backoff, and this only keeps the outer loop from spinning.
constexpr int64_t kHeartbeatLoopErrorBackoffMillis = 250;
// Longest single AwaitFuture the relay sends to the substrate. A sync gRPC
// handler holds its thread and blocks server shutdown until it returns, so an
// await is served in slices of this length and checks between slices whether
// the sidecar is stopping or the caller went away.
constexpr int64_t kPromiseAwaitSliceMillis = 1000;
// Longest AwaitFuture timeout the relay serves. One hour is the cap this relay
// chooses for one await call; the Python API loops for longer waits.
constexpr int64_t kPromiseAwaitMaxTimeoutMillis = 3600000;

template <typename Fn>
std::thread startGuardedThread(
    const absl::string_view threadName,
    Fn&& fn) {
  return std::thread(
      [threadName = std::string(threadName), fn = std::forward<Fn>(fn)]() mutable {
        try {
          fn();
        } catch (const std::exception& ex) {
          ABSL_LOG(FATAL) << "uncaught std::exception in sidecar thread name="
                          << threadName << " error=" << ex.what()
                          << " crash_context=" << crashContextSummary();
        } catch (...) {
          ABSL_LOG(FATAL)
              << "uncaught non-std exception in sidecar thread name="
              << threadName << " crash_context=" << crashContextSummary();
        }
      });
}

// Every bind carries the node's bind token (sidecar design §9.1; substrate
// design §16). The token is a secret: never logged.
class SubstrateNodeControlApiAdapter final : public ISubstrateNodeControlApi {
 public:
  SubstrateNodeControlApiAdapter(std::string target, std::string nodeBindToken)
      : client_(
            std::move(target),
            substrate::OpNetSubstrateNodeClient::kDefaultStreamMaxRedirectAttempts),
        nodeBindToken_(std::move(nodeBindToken)) {}

  absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName) override {
    return client_.addProducer(nodeId, jobId, linkRef, portName, nodeBindToken_);
  }

  absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      const int32_t maxConcurrency) override {
    return client_.addConsumer(
        nodeId, jobId, linkRef, portName, maxConcurrency, nodeBindToken_);
  }

  absl::StatusOr<std::string> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName) override {
    return client_.addScatterer(
        nodeId, jobId, scattererLinkRef, portName, nodeBindToken_);
  }

  absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      const int32_t maxConcurrency) override {
    return client_.addGatherer(
        nodeId,
        jobId,
        gathererLinkRef,
        portName,
        maxConcurrency,
        nodeBindToken_);
  }

  absl::Status deleteConnection(const std::string& connectionId) override {
    return client_.deleteConnection(connectionId);
  }

  absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName) override {
    return client_.attachKv(nodeId, jobId, kvName, nodeBindToken_);
  }

 private:
  substrate::OpNetSubstrateNodeClient client_;
  std::string nodeBindToken_;
};

struct ParsedOpNetPortSpec {
  ::lumecode::lumeflow::runtime::v1::OpNetPort port;
  std::vector<std::string> subportNames;
};

absl::StatusOr<std::vector<std::string>> parseSubportMetadata(
    const std::string& rawSubports) {
  if (rawSubports.empty()) {
    return std::vector<std::string>{};
  }
  std::vector<std::string> parsedSubports;
  absl::flat_hash_set<std::string> seenSubports;
  const std::vector<std::string> parts = absl::StrSplit(rawSubports, '|');
  for (std::string part : parts) {
    part = std::string(absl::StripAsciiWhitespace(part));
    if (part.empty()) {
      return absl::InvalidArgumentError("scatter/gather subport names must not be empty");
    }
    if (!seenSubports.insert(part).second) {
      return absl::AlreadyExistsError(
          absl::StrCat("duplicate scatter/gather subport name in spec: ", part));
    }
    parsedSubports.push_back(std::move(part));
  }
  return parsedSubports;
}

absl::StatusOr<ParsedOpNetPortSpec> parseOpNetPortSpec(
    const std::string& spec) {
  std::vector<std::string> parts = absl::StrSplit(spec, ',');
  if (parts.size() < 3 || parts.size() > 5) {
    return absl::InvalidArgumentError(
        "opnet port must be "
        "'name,port_type,type_url[,serialization_format[,subport_a|subport_b...]]'");
  }
  for (std::string& part : parts) {
    part = std::string(absl::StripAsciiWhitespace(part));
  }

  const std::string& name = parts[0];
  const std::string portTypeRaw = absl::AsciiStrToUpper(parts[1]);
  const std::string& typeUrl = parts[2];
  std::string serializationRaw = "PROTO";
  std::string rawSubports;
  if (parts.size() == 4) {
    const std::string fourth = absl::AsciiStrToUpper(parts[3]);
    if (fourth == "PROTO" || fourth == "JSON" || fourth == "CUSTOM" ||
        fourth == "UNSPECIFIED" ||
        fourth == "SERIALIZATION_FORMAT_UNSPECIFIED") {
      serializationRaw = fourth;
    } else {
      rawSubports = parts[3];
    }
  } else if (parts.size() == 5) {
    serializationRaw = absl::AsciiStrToUpper(parts[3]);
    rawSubports = parts[4];
  }

  if (name.empty()) {
    return absl::InvalidArgumentError("opnet port name must be provided");
  }
  if (typeUrl.empty()) {
    return absl::InvalidArgumentError("opnet port type_url must be provided");
  }

  ::lumecode::lumeflow::runtime::v1::OpNetPort::PortType portType;
  if (portTypeRaw == "INGRESS") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::INGRESS;
  } else if (portTypeRaw == "EGRESS") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::EGRESS;
  } else if (portTypeRaw == "INGRESS_BRIDGE") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::INGRESS_BRIDGE;
  } else if (portTypeRaw == "EGRESS_BRIDGE") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::EGRESS_BRIDGE;
  } else if (portTypeRaw == "SCATTER") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::SCATTER;
  } else if (portTypeRaw == "GATHER") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::GATHER;
  } else if (portTypeRaw == "CALL") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::CALL;
  } else if (portTypeRaw == "SERVICE") {
    portType = ::lumecode::lumeflow::runtime::v1::OpNetPort::SERVICE;
  } else {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "opnet port_type must be INGRESS, EGRESS, INGRESS_BRIDGE, "
            "EGRESS_BRIDGE, SCATTER, GATHER, CALL, or SERVICE: ",
            parts[1]));
  }

  ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::SerializationFormat
      serializationFormat;
  if (serializationRaw == "PROTO") {
    serializationFormat =
        ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::PROTO;
  } else if (serializationRaw == "JSON") {
    serializationFormat =
        ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::JSON;
  } else if (serializationRaw == "CUSTOM") {
    serializationFormat =
        ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::CUSTOM;
  } else if (
      serializationRaw == "UNSPECIFIED" ||
      serializationRaw == "SERIALIZATION_FORMAT_UNSPECIFIED") {
    serializationFormat = ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::
        SERIALIZATION_FORMAT_UNSPECIFIED;
  } else {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "opnet serialization_format must be PROTO, JSON, CUSTOM, or "
            "UNSPECIFIED: ",
            parts.size() == 4 ? parts[3] : ""));
  }

  ParsedOpNetPortSpec parsed;
  parsed.port.set_port_name(name);
  parsed.port.set_port_type(portType);
  parsed.port.mutable_payload_type()->set_type_url(typeUrl);
  parsed.port.mutable_payload_type()->set_serialization_format(serializationFormat);
  const bool isScatterGatherPort =
      portType == ::lumecode::lumeflow::runtime::v1::OpNetPort::SCATTER ||
      portType == ::lumecode::lumeflow::runtime::v1::OpNetPort::GATHER;
  if (isScatterGatherPort) {
    const absl::StatusOr<std::vector<std::string>> subports =
        parseSubportMetadata(rawSubports);
    if (!subports.ok()) {
      return absl::Status(
          subports.status().code(),
          absl::StrCat(
              "invalid scatter/gather subport metadata for port=",
              name,
              ": ",
              subports.status().message()));
    }
    if (subports->empty()) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "scatter/gather ports require subport metadata in opnet port spec: ",
              name));
    }
    parsed.subportNames = *subports;
  } else if (!rawSubports.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "subport metadata is only supported for SCATTER/GATHER ports: ",
            name));
  }
  return parsed;
}

absl::StatusOr<PortBindingType> toPortBindingType(
    const ::lumecode::lumeflow::runtime::v1::OpNetPort::PortType portType) {
  switch (portType) {
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::INGRESS:
      return PortBindingType::kIngress;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::EGRESS:
      return PortBindingType::kEgress;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::INGRESS_BRIDGE:
      return PortBindingType::kIngressBridge;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::EGRESS_BRIDGE:
      return PortBindingType::kEgressBridge;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::SCATTER:
      return PortBindingType::kScatter;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::GATHER:
      return PortBindingType::kGather;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::CALL:
      return PortBindingType::kCall;
    case ::lumecode::lumeflow::runtime::v1::OpNetPort::SERVICE:
      return PortBindingType::kService;
    default:
      return absl::InvalidArgumentError(
          absl::StrCat("unsupported port_type enum: ", static_cast<int>(portType)));
  }
}

// Connect and every heartbeat carry the node's bind token (sidecar design
// §9.1; substrate design §16). The token is a secret: never logged.
class OpNetControllerGrpcClient final {
 public:
  OpNetControllerGrpcClient(
      std::string target,
      std::string nodeBindToken,
      SidecarConnectRetryPolicy connectRetryPolicy)
      : target_(std::move(target)),
        nodeBindToken_(std::move(nodeBindToken)),
        connectRetryPolicy_(connectRetryPolicy) {
    const absl::StatusOr<std::shared_ptr<::grpc::Channel>> channel =
        lumesof::base::net::buildGrpcChannel(target_);
    if (!channel.ok()) {
      ABSL_LOG(FATAL) << "invalid OpNet controller target=" << target_
                      << " status=" << channel.status();
    }
    channel_ = *channel;
    stub_ = ::lumecode::lumeflow::runtime::v1::OpNetController::NewStub(channel_);
  }

  absl::StatusOr<std::vector<SidecarRuntimePortConfig>> connectAndResolvePorts(
      const std::string& nodeId,
      const std::vector<std::string>& opnetPortSpecs,
      const int32_t defaultConsumerMaxConcurrency,
      const absl::flat_hash_map<std::string, int32_t>& consumerMaxConcurrencyByPort,
      std::vector<std::string>* kvStoreNames) const {
    if (nodeId.empty()) {
      return absl::InvalidArgumentError("node_id must be provided");
    }
    if (opnetPortSpecs.empty()) {
      return absl::InvalidArgumentError("opnet port specs must not be empty");
    }

    ::lumecode::lumeflow::runtime::v1::OpNetConnectionRequest request;
    request.set_node_id(nodeId);
    request.set_node_version(std::string(kSidecarNodeVersion));
    request.set_node_backend(std::string(kSidecarNodeBackend));
    request.set_node_bind_token(nodeBindToken_);

    absl::flat_hash_set<std::string> requestedPortNames;
    absl::flat_hash_map<std::string, std::vector<std::string>> subportNamesByPort;
    for (const std::string& spec : opnetPortSpecs) {
      const absl::StatusOr<ParsedOpNetPortSpec> parsedPort =
          parseOpNetPortSpec(spec);
      if (!parsedPort.ok()) {
        return parsedPort.status();
      }
      request.add_ports()->CopyFrom(parsedPort->port);
      requestedPortNames.insert(parsedPort->port.port_name());
      if (!parsedPort->subportNames.empty()) {
        subportNamesByPort[parsedPort->port.port_name()] = parsedPort->subportNames;
      }
    }

    const absl::StatusOr<::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse>
        connected = _connectWithRetry(request);
    if (!connected.ok()) {
      return connected.status();
    }
    const ::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse& response =
        *connected;

    std::vector<SidecarRuntimePortConfig> resolved;
    resolved.reserve(response.connections_size());
    absl::flat_hash_set<std::string> resolvedPortNames;
    for (const auto& connection : response.connections()) {
      if (connection.port_name().empty()) {
        return absl::InvalidArgumentError(
            "OpNetController.Connect returned empty port_name");
      }
      if (connection.link_ref().empty()) {
        return absl::InvalidArgumentError(
            absl::StrCat(
                "OpNetController.Connect returned empty link_ref for port=",
                connection.port_name()));
      }
      const absl::StatusOr<PortBindingType> bindingType =
          toPortBindingType(connection.port_type());
      if (!bindingType.ok()) {
        return bindingType.status();
      }
      SidecarRuntimePortConfig portConfig;
      portConfig.binding.portName = connection.port_name();
      portConfig.binding.linkRef = connection.link_ref();
      portConfig.binding.bindingType = *bindingType;
      auto subportIt = subportNamesByPort.find(connection.port_name());
      if (subportIt != subportNamesByPort.end()) {
        portConfig.binding.subportNames = subportIt->second;
      }
      portConfig.maxConcurrency = defaultConsumerMaxConcurrency;
      auto it = consumerMaxConcurrencyByPort.find(connection.port_name());
      if (it != consumerMaxConcurrencyByPort.end()) {
        portConfig.maxConcurrency = it->second;
      }
      // One task delivery at a time per node (Promise state design §6).
      if (connection.port_name() == kPromiseTaskPortName) {
        portConfig.maxConcurrency = 1;
      }
      resolved.push_back(std::move(portConfig));
      resolvedPortNames.insert(connection.port_name());
    }

    for (const std::string& requestedPort : requestedPortNames) {
      if (!resolvedPortNames.contains(requestedPort)) {
        return absl::FailedPreconditionError(
            absl::StrCat(
                "OpNetController.Connect missing connection for requested port=",
                requestedPort));
      }
    }
    // Sidecar design §13.5: the KV stores the node declares.
    if (kvStoreNames != nullptr) {
      absl::flat_hash_set<std::string> seenKvStoreNames;
      for (const std::string& kvStoreName : response.kv_stores()) {
        if (kvStoreName.empty() || !seenKvStoreNames.insert(kvStoreName).second) {
          return absl::InvalidArgumentError(absl::StrCat(
              "OpNetController.Connect returned an empty or repeated KV store name=",
              kvStoreName));
        }
        kvStoreNames->push_back(kvStoreName);
      }
    }
    return resolved;
  }

  absl::Status sendHeartbeat(const HeartbeatPayload& payload) const {
    ::lumecode::lumeflow::runtime::v1::OpNetSendHeatbeatRequest request;
    request.set_node_id(payload.nodeId);
    request.set_node_bind_token(nodeBindToken_);
    auto* heartbeat = request.mutable_hb();
    ::lumecode::lumeflow::runtime::v1::OperatorStatus operatorStatus =
        ::lumecode::lumeflow::runtime::v1::OperatorStatus::NOT_STARTED;
    if (payload.operatorStatusCode >= 0) {
      operatorStatus = static_cast<::lumecode::lumeflow::runtime::v1::OperatorStatus>(
          payload.operatorStatusCode);
    } else if (payload.responsivenessState == ResponsivenessState::kNotResponsive) {
      operatorStatus = ::lumecode::lumeflow::runtime::v1::OperatorStatus::NOT_RESPONSIVE;
    } else if (payload.responsivenessState == ResponsivenessState::kRunning) {
      operatorStatus = ::lumecode::lumeflow::runtime::v1::OperatorStatus::RUNNING;
    }
    heartbeat->set_operator_status(operatorStatus);
    if (!payload.statusMessage.empty()) {
      heartbeat->set_operator_status_message(payload.statusMessage);
    }
    ::grpc::ClientContext context;
    context.set_deadline(
        std::chrono::system_clock::now() + std::chrono::seconds(5));
    ::lumecode::lumeflow::runtime::v1::OpNetSendHeartbeatResponse response;
    const ::grpc::Status status = stub_->SendHeartbeat(&context, request, &response);
    if (!status.ok()) {
      return absl::UnavailableError(
          absl::StrCat(
              "OpNetController.SendHeartbeat failed target=",
              target_,
              " code=",
              status.error_code(),
              " message=",
              status.error_message()));
    }
    if (!response.has_resp() || !response.resp().result().ok()) {
      return absl::FailedPreconditionError(
          absl::StrCat(
              "OpNetController.SendHeartbeat rejected target=",
              target_,
              " node_id=",
              payload.nodeId,
              " message=",
              response.has_resp() ? response.resp().result().message() : "missing heartbeat response"));
    }
    return absl::OkStatus();
  }

 private:
  // Sends Connect, retrying UNAVAILABLE with bounded exponential backoff: the
  // OpNet server answers UNAVAILABLE while a call link the node binds to is
  // not registered yet. Any other failure is returned at once with its code.
  absl::StatusOr<::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse>
  _connectWithRetry(
      const ::lumecode::lumeflow::runtime::v1::OpNetConnectionRequest& request) const {
    const int32_t maxAttempts = std::max<int32_t>(connectRetryPolicy_.maxAttempts, 1);
    int64_t backoffMillis = std::max<int64_t>(connectRetryPolicy_.initialBackoffMillis, 0);
    for (int32_t attempt = 1;; ++attempt) {
      ::lumecode::lumeflow::runtime::v1::OpNetConnectionResponse response;
      ::grpc::ClientContext context;
      context.set_deadline(
          std::chrono::system_clock::now() + std::chrono::seconds(20));
      const ::grpc::Status status = stub_->Connect(&context, request, &response);
      if (status.ok()) {
        return response;
      }
      const absl::Status failure(
          static_cast<absl::StatusCode>(status.error_code()),
          absl::StrCat(
              "OpNetController.Connect failed target=",
              target_,
              " attempt=",
              attempt,
              " code=",
              status.error_code(),
              " message=",
              status.error_message()));
      if (status.error_code() != ::grpc::StatusCode::UNAVAILABLE ||
          attempt >= maxAttempts) {
        return failure;
      }
      ABSL_LOG(WARNING) << "sidecar Connect unavailable; retrying"
                        << " node_id=" << request.node_id()
                        << " attempt=" << attempt
                        << " max_attempts=" << maxAttempts
                        << " backoff_ms=" << backoffMillis
                        << " status=" << failure;
      std::this_thread::sleep_for(std::chrono::milliseconds(backoffMillis));
      backoffMillis = std::min<int64_t>(
          backoffMillis * 2,
          std::max<int64_t>(connectRetryPolicy_.maxBackoffMillis, 0));
    }
  }

  std::string target_;
  std::string nodeBindToken_;
  SidecarConnectRetryPolicy connectRetryPolicy_;
  std::shared_ptr<::grpc::Channel> channel_;
  std::unique_ptr<::lumecode::lumeflow::runtime::v1::OpNetController::Stub> stub_;
};

class ControllerHeartbeatTransport final : public IHeartbeatTransport {
 public:
  explicit ControllerHeartbeatTransport(
      std::shared_ptr<OpNetControllerGrpcClient> controllerClient)
      : controllerClient_(std::move(controllerClient)) {}

  absl::Status sendHeartbeat(const HeartbeatPayload& payload) override {
    if (controllerClient_ == nullptr) {
      return absl::FailedPreconditionError("controller client is not configured");
    }
    return controllerClient_->sendHeartbeat(payload);
  }

 private:
  std::shared_ptr<OpNetControllerGrpcClient> controllerClient_;
};

class NoopHeartbeatTransport final : public IHeartbeatTransport {
 public:
  // From IHeartbeatTransport interface. HeartbeatReporter logs the summary.
  absl::Status sendHeartbeat(const HeartbeatPayload& /*payload*/) override {
    return absl::OkStatus();
  }
};

std::string normalizeGrpcBindTarget(std::string bindTarget) {
  if (absl::StartsWith(bindTarget, "tcp://")) {
    return bindTarget.substr(std::string("tcp://").size());
  }
  return bindTarget;
}

std::string toSidecarUri(const std::string& bindTarget) {
  if (absl::StartsWith(bindTarget, "tcp://") ||
      absl::StartsWith(bindTarget, "unix:///")) {
    return bindTarget;
  }
  return absl::StrCat("tcp://", bindTarget);
}

std::string unixSocketPathFromTarget(const std::string& bindTarget) {
  if (!absl::StartsWith(bindTarget, "unix:///")) {
    return "";
  }
  return bindTarget.substr(std::string("unix://").size());
}

// Runs one ack-router call to completion from a synchronous caller. The task
// is scheduled onto this executor before the wait, so a caller already on a
// coroutine executor never waits on work queued behind itself
// (docs/cpp/AGENTS_CPP.md, Coroutines).
absl::Status runAckRouting(
    folly::coro::Task<absl::Status> task,
    const absl::string_view what) {
  static folly::CPUThreadPoolExecutor executor(kAckRoutingExecutorThreads);
  try {
    return folly::coro::blockingWait(
        std::move(task).scheduleOn(folly::getKeepAliveToken(executor)));
  } catch (const std::exception& ex) {
    return absl::InternalError(absl::StrCat(what, " exception: ", ex.what()));
  } catch (...) {
    return absl::InternalError(absl::StrCat(what, " threw non-std exception"));
  }
}

bool isExpectedPumpLoopStatus(const absl::Status& status) {
  return status.code() == absl::StatusCode::kNotFound ||
      status.code() == absl::StatusCode::kResourceExhausted ||
      status.code() == absl::StatusCode::kUnavailable ||
      status.code() == absl::StatusCode::kDeadlineExceeded ||
      status.code() == absl::StatusCode::kCancelled;
}

}  // namespace

SidecarRuntime::SidecarRuntime(SidecarConfig config, SidecarRuntimeOptions options)
    : config_(std::move(config)),
      options_(std::move(options)),
      resolvedBindTarget_(config_.bindTarget) {}

SidecarRuntime::~SidecarRuntime() { static_cast<void>(stop()); }

absl::Status SidecarRuntime::start() {
  setCrashPhase("runtime_start");
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (started_) {
      return absl::FailedPreconditionError("sidecar runtime already started");
    }
    stopRequested_.store(false);
  }

  const absl::Status optionsStatus = _validateOptions(options_);
  if (!optionsStatus.ok()) {
    return optionsStatus;
  }

  setCrashPhase("components_initializing");
  const absl::Status initializeStatus = _initializeComponents();
  if (!initializeStatus.ok()) {
    static_cast<void>(stop());
    return initializeStatus;
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = true;
  }
  return absl::OkStatus();
}

absl::Status SidecarRuntime::stop() {
  {
    std::lock_guard<std::mutex> lock(shutdownPhaseMutex_);
    shutdownPhaseLog_.clear();
  }
  pumpLoopsStoppedOnShutdown_ = false;
  requestStop();

  absl::Status firstFailure = absl::OkStatus();

  _recordShutdownPhase(kSidecarShutdownPhaseMarkNotServing);
  const absl::Status stopServingStatus = _shutdownStopServingOperatorRpcs();
  if (!stopServingStatus.ok() && firstFailure.ok()) {
    firstFailure = stopServingStatus;
  }

  _recordShutdownPhase(kSidecarShutdownPhaseStopDeliveryPumps);
  _shutdownStopDeliveryPumps();

  _recordShutdownPhase(kSidecarShutdownPhaseNackAllConsumers);
  _shutdownNackAllConsumers();

  _recordShutdownPhase(kSidecarShutdownPhaseDrainInFlight);
  _shutdownDrainInFlightRequests();

  _recordShutdownPhase(kSidecarShutdownPhaseTeardownSessions);
  const absl::Status teardownStatus = _shutdownTeardownSessionsAndClients();
  if (!teardownStatus.ok() && firstFailure.ok()) {
    firstFailure = teardownStatus;
  }

  _recordShutdownPhase(kSidecarShutdownPhaseRemoveOperatorSocket);
  _shutdownRemoveOperatorSocket();

  _recordShutdownPhase(kSidecarShutdownPhaseFlushLogging);
  _shutdownFlushLogging();

  {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = false;
  }

  return firstFailure;
}

void SidecarRuntime::_recordShutdownPhase(const absl::string_view phaseName) {
  {
    std::lock_guard<std::mutex> lock(shutdownPhaseMutex_);
    shutdownPhaseLog_.push_back(std::string(phaseName));
  }
  ABSL_VLOG(2) << "sidecar shutdown phase node_id=" << config_.nodeId
               << " phase=" << phaseName;
}

absl::Status SidecarRuntime::_shutdownStopServingOperatorRpcs() {
  absl::Status firstFailure = absl::OkStatus();
  if (healthService_ != nullptr) {
    healthService_->markAllNotServing();
  }
  if (heartbeatReporter_ != nullptr) {
    heartbeatReporter_->requestStop();
  }
  if (grpcServer_ != nullptr) {
    grpcServer_->Shutdown();
    grpcServer_->Wait();
    grpcServer_.reset();
  }
  ABSL_LOG(INFO) << "sidecar stopped serving operator RPCs node_id="
                 << config_.nodeId;
  return firstFailure;
}

void SidecarRuntime::_shutdownStopDeliveryPumps() {
  if (deliveryBuffer_ != nullptr) {
    deliveryBuffer_->shutdownWaiters();
  }
  for (auto& [consumerHandle, buffer] : perConsumerDeliveryBuffers_) {
    static_cast<void>(consumerHandle);
    if (buffer != nullptr) {
      buffer->shutdownWaiters();
    }
  }

  // A pump parked in a substrate long poll waits on the substrate, not on the
  // buffer, so release its poll. Repeat on every drain tick: a poll whose send
  // raced the previous release is in flight only after it, and the sessions
  // refuse new polls once released, so each repeat releases what is left.
  _releaseParkedLongPolls();
  ABSL_LOG(INFO) << "sidecar released parked substrate long polls node_id="
                 << config_.nodeId;
  const int64_t graceMillis = std::max<int64_t>(config_.shutdownGraceMillis, 0);
  const auto deadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(graceMillis);
  while (activePumpLoopCount_.load() > 0 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kShutdownPumpDrainPollMillis));
    if (activePumpLoopCount_.load() > 0) {
      _releaseParkedLongPolls();
    }
  }
  pumpLoopsStoppedOnShutdown_ = activePumpLoopCount_.load() == 0;
  if (!pumpLoopsStoppedOnShutdown_) {
    ABSL_LOG(WARNING)
        << "sidecar delivery pumps still running after shutdown grace window;"
           " a pump did not return after its substrate long poll was"
           " cancelled"
        << " node_id=" << config_.nodeId
        << " active_pump_loop_count=" << activePumpLoopCount_.load()
        << " shutdown_grace_ms=" << graceMillis;
    return;
  }
  ABSL_LOG(INFO) << "sidecar delivery pumps stopped node_id=" << config_.nodeId;
}

void SidecarRuntime::_releaseParkedLongPolls() {
  if (dataPlaneSession_ != nullptr) {
    // The delivery session keeps its stream for step 3's nackAll. Its pumps
    // poll only once their buffer is idle, so a waiter the cancel leaves on
    // the substrate holds no delivery the nackAll returns.
    dataPlaneSession_->cancelLongPolls();
  }
  if (gatherDataPlaneSession_ != nullptr) {
    // The gather loop polls again as soon as it has buffered a delivery, so
    // a cancel alone would leave that poll's waiter on the substrate, where it
    // takes the delivery step 3 nacks back and holds it for its ack window.
    // Closing the stream makes the substrate drop its waiters. A closed
    // session refuses every new or reconnecting operation, so no racing
    // gather opens another stream; nothing after this step uses the gather
    // session (nackAll goes through the delivery session), and a repeat is a
    // no-op. The substrate drops a closed stream's waiters when it notices the
    // close, not before this returns, so a nack that reaches it first can
    // still go to such a waiter and wait out one ack window before
    // redelivery.
    gatherDataPlaneSession_->cancelLongPolls();
    folly::coro::blockingWait(gatherDataPlaneSession_->co_shutdown());
  }
}

void SidecarRuntime::_shutdownNackAllConsumers() {
  if (!pumpLoopsStoppedOnShutdown_) {
    // Nack anyway. A pump that can still dequeue may race the nack into a
    // duplicate delivery, which the substrate already tolerates on any stream
    // reset, and handleAckStreamReset() is called concurrently with live pumps
    // in normal steady state whenever the operator's Ack stream resets. The
    // alternative -- skipping -- strands every in-flight message on the
    // visibility timeout, and the expiry path is exactly when the most
    // messages are in flight.
    ABSL_VLOG(1) << "sidecar teardown nackAll running with delivery pumps "
                    "still active after the grace window node_id="
                 << config_.nodeId;
  }
  const bool hasConsumers = [this]() {
    std::lock_guard<std::mutex> lock(mutex_);
    return !ackRouterByConsumer_.empty();
  }();
  if (!hasConsumers) {
    ABSL_VLOG(2) << "sidecar teardown nackAll skipped: no consumer handles "
                    "node_id="
                 << config_.nodeId;
    return;
  }
  // Best-effort: a failed teardown nack degrades to the substrate visibility
  // timeout, which is a redelivery delay rather than a shutdown failure, so it
  // must not turn an ordinary Pod termination into a non-zero exit.
  const absl::Status nackAllStatus = handleAckStreamReset();
  if (!nackAllStatus.ok()) {
    ABSL_LOG(WARNING) << "sidecar teardown nackAll failed node_id="
                      << config_.nodeId << " status=" << nackAllStatus;
    return;
  }
  ABSL_LOG(INFO) << "sidecar teardown nackAll completed node_id="
                 << config_.nodeId;
}

void SidecarRuntime::_shutdownDrainInFlightRequests() {
  if (!pumpLoopsStoppedOnShutdown_) {
    // Worker threads are still inside a substrate call, so they are joined
    // after session teardown unblocks them instead of here.
    ABSL_VLOG(1) << "sidecar deferring worker join until session teardown "
                    "node_id="
                 << config_.nodeId;
    return;
  }
  _joinWorkerThreads();
  ABSL_LOG(INFO) << "sidecar in-flight work drained node_id=" << config_.nodeId;
}

void SidecarRuntime::_joinWorkerThreads() {
  for (std::thread& thread : consumerThreads_) {
    if (thread.joinable()) {
      thread.join();
    }
  }
  consumerThreads_.clear();
  for (std::thread& thread : gatherThreads_) {
    if (thread.joinable()) {
      thread.join();
    }
  }
  gatherThreads_.clear();
  if (heartbeatThread_.joinable()) {
    heartbeatThread_.join();
  }
}

absl::Status SidecarRuntime::_shutdownTeardownSessionsAndClients() {
  absl::Status firstFailure = absl::OkStatus();

  if (dataPlaneSession_ != nullptr) {
    try {
      static_cast<void>(folly::coro::blockingWait(dataPlaneSession_->co_shutdown()));
    } catch (const std::exception& ex) {
      const absl::Status shutdownError =
          absl::InternalError(absl::StrCat("dataplane shutdown exception: ", ex.what()));
      ABSL_LOG(ERROR) << shutdownError;
      if (firstFailure.ok()) {
        firstFailure = shutdownError;
      }
    } catch (...) {
      const absl::Status shutdownError =
          absl::InternalError("dataplane shutdown threw non-std exception");
      ABSL_LOG(ERROR) << shutdownError;
      if (firstFailure.ok()) {
        firstFailure = shutdownError;
      }
    }
  }
  if (gatherDataPlaneSession_ != nullptr) {
    try {
      static_cast<void>(folly::coro::blockingWait(gatherDataPlaneSession_->co_shutdown()));
    } catch (const std::exception& ex) {
      const absl::Status shutdownError = absl::InternalError(
          absl::StrCat("gather dataplane shutdown exception: ", ex.what()));
      ABSL_LOG(ERROR) << shutdownError;
      if (firstFailure.ok()) {
        firstFailure = shutdownError;
      }
    } catch (...) {
      const absl::Status shutdownError =
          absl::InternalError("gather dataplane shutdown threw non-std exception");
      ABSL_LOG(ERROR) << shutdownError;
      if (firstFailure.ok()) {
        firstFailure = shutdownError;
      }
    }
  }

  _joinWorkerThreads();

  consumerHandleToPort_.clear();
  consumerHandles_.clear();
  gathererConsumerHandleToPort_.clear();
  gathererConsumerHandles_.clear();
  {
    std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
    pendingGatherDeliveries_.clear();
    handedOutGathersByConsumer_.clear();
  }
  {
    std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
    pendingServiceDeliveries_.clear();
    obsoleteServiceDeliveryCounts_.clear();
  }
  nextDispatchConsumerIndex_ = 0;
  scatterPublishAttemptCount_.store(0);
  scatterPublishSuccessCount_.store(0);
  scatterPublishFailureCount_.store(0);
  gatherDeliveryReceiveCount_.store(0);
  gatherAckCount_.store(0);
  gatherNackCount_.store(0);
  groupedPayloadBytesTotal_.store(0);
  groupedPayloadBytesMax_.store(0);
  groupedSubportCardinalityTotal_.store(0);
  groupedSubportCardinalityMax_.store(0);

  operatorGrpcService_.reset();
  healthService_.reset();
  heartbeatReporter_.reset();
  heartbeatTransport_.reset();
  responsivenessTracker_.reset();
  bridgeProducerHandleCache_.reset();
  ackRouterByConsumer_.clear();
  deliveryPumpByConsumer_.clear();
  deliveryBufferByConsumer_.clear();
  perConsumerAckRouters_.clear();
  perConsumerDeliveryPumps_.clear();
  perConsumerDeliveryBuffers_.clear();
  ackRouter_.reset();
  deliveryPump_.reset();
  deliveryBuffer_.reset();
  dataPlaneSession_.reset();
  gatherDataPlaneSession_.reset();
  portBindingRegistry_.reset();
  nodeControlClient_.reset();

  return firstFailure;
}

void SidecarRuntime::_shutdownRemoveOperatorSocket() {
  if (!ownedOperatorSocketPath_.empty()) {
    removeStaleOperatorSocketBestEffort(ownedOperatorSocketPath_);
    ABSL_LOG(INFO) << "sidecar removed owned operator socket path="
                   << ownedOperatorSocketPath_;
    ownedOperatorSocketPath_.clear();
  }
}

void SidecarRuntime::_shutdownFlushLogging() {
  absl::FlushLogSinks();
  ABSL_LOG(INFO) << "sidecar shutdown complete node_id=" << config_.nodeId;
}

void SidecarRuntime::_refreshReadinessFromUpstream() {
  if (healthService_ == nullptr || heartbeatReporter_ == nullptr) {
    return;
  }
  if (stopRequested_.load()) {
    return;
  }
  healthService_->applyUpstreamFailureCount(
      heartbeatReporter_->consecutiveFailureCount(),
      kSidecarUpstreamFailureBudget);
}

void SidecarRuntime::requestStop() {
  stopRequested_.store(true);
  stopCondition_.notify_all();
  {
    // Taken so a loop between its check and its wait sees the stop.
    std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
  }
  operatorPresenceCondition_.notify_all();
}

absl::Status SidecarRuntime::runUntilStopped() {
  const absl::Status startStatus = start();
  if (!startStatus.ok()) {
    return startStatus;
  }

  std::unique_lock<std::mutex> lock(mutex_);
  stopCondition_.wait(lock, [this]() { return stopRequested_.load(); });
  lock.unlock();
  return stop();
}

std::string SidecarRuntime::bindTarget() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return resolvedBindTarget_;
}

std::vector<std::string> SidecarRuntime::shutdownPhaseLogForTest() const {
  std::lock_guard<std::mutex> lock(shutdownPhaseMutex_);
  return shutdownPhaseLog_;
}

const SidecarHealthService* SidecarRuntime::healthService() const {
  return healthService_.get();
}

bool SidecarRuntime::pumpLoopsStoppedOnShutdownForTest() const {
  return pumpLoopsStoppedOnShutdown_;
}

size_t SidecarRuntime::registeredConsumerCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return consumerHandles_.size();
}

SidecarScatterGatherTelemetrySnapshot SidecarRuntime::scatterGatherTelemetrySnapshotForTest() const {
  SidecarScatterGatherTelemetrySnapshot snapshot;
  snapshot.scatterPublishAttemptCount = scatterPublishAttemptCount_.load();
  snapshot.scatterPublishSuccessCount = scatterPublishSuccessCount_.load();
  snapshot.scatterPublishFailureCount = scatterPublishFailureCount_.load();
  snapshot.gatherDeliveryReceiveCount = gatherDeliveryReceiveCount_.load();
  snapshot.gatherAckCount = gatherAckCount_.load();
  snapshot.gatherNackCount = gatherNackCount_.load();
  snapshot.groupedPayloadBytesTotal = groupedPayloadBytesTotal_.load();
  snapshot.groupedPayloadBytesMax = groupedPayloadBytesMax_.load();
  snapshot.groupedSubportCardinalityTotal =
      groupedSubportCardinalityTotal_.load();
  snapshot.groupedSubportCardinalityMax =
      groupedSubportCardinalityMax_.load();
  return snapshot;
}

void SidecarRuntime::handleOperatorStreamEstablished() {
  setCrashPhase("operator_ack_stream_established");
  if (responsivenessTracker_ != nullptr) {
    responsivenessTracker_->recordOperatorActivity();
  }
  _refreshHasWork();
  ABSL_LOG(INFO) << "sidecar recorded operator stream establishment activity";
}

absl::Status combinePublishFanoutFailure(
    const absl::Status& accumulated,
    const absl::Status& candidate) {
  if (candidate.ok()) {
    return accumulated;
  }
  if (accumulated.ok()) {
    return candidate;
  }
  const auto isTerminalOutcome = [](const absl::Status& status) {
    return status.code() == absl::StatusCode::kAlreadyExists ||
        status.code() == absl::StatusCode::kDeadlineExceeded;
  };
  if (isTerminalOutcome(accumulated) && !isTerminalOutcome(candidate)) {
    return candidate;
  }
  if (accumulated.code() == absl::StatusCode::kAlreadyExists &&
      candidate.code() == absl::StatusCode::kDeadlineExceeded) {
    return candidate;
  }
  return accumulated;
}

absl::Status SidecarRuntime::handlePublish(const DeliverRequest& request) {
  const std::string requestTraceId = request.has_message_context() &&
          !request.message_context().trace_id().empty()
      ? request.message_context().trace_id()
      : request.message_id();
  ABSL_VLOG(1) << "sidecar publish start port=" << request.port()
               << " message_id=" << request.message_id()
               << " trace_id=" << requestTraceId;
  if (portBindingRegistry_ == nullptr || dataPlaneSession_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }

  const absl::StatusOr<PortBinding> portBinding =
      portBindingRegistry_->getPortBinding(request.port());
  if (!portBinding.ok()) {
    return portBinding.status();
  }

  absl::Status firstFailure = absl::OkStatus();
  if (portBinding->bindingType == PortBindingType::kScatter) {
    if (!config_.enableScatterGatherTransport) {
      _recordScatterPublishAttempt(/*success=*/false);
      return absl::FailedPreconditionError(
          "scatter/gather transport is disabled by sidecar config");
    }
    if (!request.has_scatter_payload()) {
      _recordScatterPublishAttempt(/*success=*/false);
      return absl::InvalidArgumentError(
          "scatter publish requires scatter_payload with subport messages");
    }
    const absl::StatusOr<std::string> scattererConnectionId =
        portBindingRegistry_->getScattererHandle(request.port());
    if (!scattererConnectionId.ok()) {
      _recordScatterPublishAttempt(/*success=*/false);
      return scattererConnectionId.status();
    }

    google::protobuf::RepeatedPtrField<substrate::OpNetSubstrateScatterSubportMessage>
        subportMessages;
    for (const ScatterSubportPayload& subportPayload :
         request.scatter_payload().subport_payloads()) {
      if (subportPayload.subport_name().empty()) {
        _recordScatterPublishAttempt(/*success=*/false);
        return absl::InvalidArgumentError(
            "scatter_payload.subport_name must not be empty");
      }
      if (subportPayload.payload().type_url().empty()) {
        _recordScatterPublishAttempt(/*success=*/false);
        return absl::InvalidArgumentError(
            absl::StrCat(
                "scatter_payload payload.type_url must not be empty for subport=",
                subportPayload.subport_name()));
      }

      const std::string childMessageId = OpNetNodeControlClient::deriveBridgeProducerHandle(
          request.message_id(), request.port(), subportPayload.subport_name());
      const std::string childTraceId = OpNetNodeControlClient::deriveBridgeProducerHandle(
          request.message_id(), "scatter-child-trace", subportPayload.subport_name());

      ::lumecode::lumeflow::runtime::v1::OpNetMessage childEnvelope;
      if (request.has_message_context()) {
        *childEnvelope.mutable_message_context() = request.message_context();
      }
      childEnvelope.mutable_message_context()->set_trace_id(childTraceId);
      childEnvelope.mutable_payload_type()->set_serialization_format(
          ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::PROTO);
      childEnvelope.mutable_payload_type()->set_type_url(
          subportPayload.payload().type_url());
      childEnvelope.set_payload(subportPayload.payload().value());

      substrate::OpNetSubstrateScatterSubportMessage* scatterSubportMessage =
          subportMessages.Add();
      scatterSubportMessage->set_subport_name(subportPayload.subport_name());
      scatterSubportMessage->mutable_message()->set_message_id(childMessageId);
      scatterSubportMessage->mutable_message()->set_payload(
          childEnvelope.SerializeAsString());
      scatterSubportMessage->mutable_message()->set_trace_id(childTraceId);
      if (request.message_context().has_deadline_ts()) {
        scatterSubportMessage->mutable_message()->set_deadline_unix_micros(
            request.message_context().deadline_ts());
      }
    }
    if (subportMessages.empty()) {
      _recordScatterPublishAttempt(/*success=*/false);
      return absl::InvalidArgumentError(
          "scatter_payload.subport_payloads must not be empty");
    }

    state_machine::QueueMessage masterMessageContext;
    masterMessageContext.set_message_id(request.message_id());
    const std::string masterTraceId = request.has_message_context() &&
            !request.message_context().trace_id().empty()
        ? request.message_context().trace_id()
        : request.message_id();
    masterMessageContext.set_trace_id(masterTraceId);
    if (request.message_context().has_deadline_ts()) {
      masterMessageContext.set_deadline_unix_micros(
          request.message_context().deadline_ts());
    }

    ::lumecode::lumeflow::runtime::v1::OpNetMessage masterEnvelope;
    if (request.has_message_context()) {
      *masterEnvelope.mutable_message_context() = request.message_context();
      masterEnvelope.mutable_payload_type()->set_serialization_format(
          ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::PROTO);
      masterEnvelope.mutable_payload_type()->set_type_url(
          "type.googleapis.com/lumecode.lumeflow.runtime.v1.MessageContext");
      masterEnvelope.set_payload(request.message_context().SerializeAsString());
      masterMessageContext.set_payload(masterEnvelope.SerializeAsString());
    }

    ABSL_VLOG(1) << "sidecar publish scatter request port=" << request.port()
                 << " connection_id=" << secretFingerprint(*scattererConnectionId)
                 << " message_id=" << request.message_id()
                 << " request_id=" << request.message_id()
                 << " master_trace_id=" << masterTraceId
                 << " subport_count=" << subportMessages.size()
                 << " timeout_override_ms="
                 << request.scatter_payload().timeout_millis_override();
    const absl::Status scatterStatus = [&]() -> absl::Status {
      try {
        return folly::coro::blockingWait(dataPlaneSession_->co_scatter(
            *scattererConnectionId,
            subportMessages,
            masterMessageContext,
            request.scatter_payload().timeout_millis_override()));
      } catch (const std::exception& ex) {
        return absl::InternalError(
            absl::StrCat("scatter publish exception: ", ex.what()));
      } catch (...) {
        return absl::InternalError("scatter publish threw non-std exception");
      }
    }();
    if (!scatterStatus.ok()) {
      _recordScatterPublishAttempt(/*success=*/false);
      ABSL_VLOG(1) << "sidecar publish scatter failed port=" << request.port()
                   << " connection_id=" << secretFingerprint(*scattererConnectionId)
                   << " message_id=" << request.message_id()
                   << " request_id=" << request.message_id()
                   << " master_trace_id=" << masterTraceId
                   << " status=" << scatterStatus;
      return scatterStatus;
    }
    _recordScatterPublishAttempt(/*success=*/true);
    ABSL_VLOG(1) << "sidecar publish scatter completed port=" << request.port()
                 << " connection_id=" << secretFingerprint(*scattererConnectionId)
                 << " message_id=" << request.message_id()
                 << " request_id=" << request.message_id()
                 << " master_trace_id=" << masterTraceId;
  } else if (portBinding->bindingType == PortBindingType::kEgress) {
    if (!request.has_payload()) {
      return absl::InvalidArgumentError("payload must be provided");
    }
    state_machine::QueueMessage queueMessage;
    queueMessage.set_message_id(request.message_id());
    ::lumecode::lumeflow::runtime::v1::OpNetMessage outboundMessage;
    if (request.has_message_context()) {
      outboundMessage.mutable_message_context()->CopyFrom(request.message_context());
    }
    outboundMessage.mutable_payload_type()->set_serialization_format(
        ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::PROTO);
    outboundMessage.mutable_payload_type()->set_type_url(request.payload().type_url());
    outboundMessage.set_payload(request.payload().value());
    queueMessage.set_payload(outboundMessage.SerializeAsString());
    if (outboundMessage.has_message_context() &&
        !outboundMessage.message_context().trace_id().empty()) {
      queueMessage.set_trace_id(outboundMessage.message_context().trace_id());
    }
    if (request.message_context().has_deadline_ts()) {
      queueMessage.set_deadline_unix_micros(
          request.message_context().deadline_ts());
    }

    const absl::StatusOr<std::string> producerHandle =
        portBindingRegistry_->getProducerHandle(request.port());
    if (!producerHandle.ok()) {
      return producerHandle.status();
    }
    ABSL_VLOG(1) << "sidecar publish enqueue port=" << request.port()
                 << " producer_handle=" << secretFingerprint(*producerHandle)
                 << " message_id=" << request.message_id();
    const absl::Status enqueueStatus = [&]() -> absl::Status {
      try {
        return folly::coro::blockingWait(
            dataPlaneSession_->co_enqueue(*producerHandle, queueMessage));
      } catch (const std::exception& ex) {
        return absl::InternalError(
            absl::StrCat("publish enqueue exception: ", ex.what()));
      } catch (...) {
        return absl::InternalError("publish enqueue threw non-std exception");
      }
    }();
    if (!enqueueStatus.ok()) {
      ABSL_VLOG(1) << "sidecar publish enqueue failed port=" << request.port()
                   << " producer_handle=" << secretFingerprint(*producerHandle)
                   << " message_id=" << request.message_id()
                   << " status=" << enqueueStatus;
      return enqueueStatus;
    }
    ABSL_VLOG(1) << "sidecar publish enqueue completed port=" << request.port()
                 << " producer_handle=" << secretFingerprint(*producerHandle)
                 << " message_id=" << request.message_id();
  } else if (portBinding->bindingType == PortBindingType::kEgressBridge) {
    if (!request.has_payload()) {
      return absl::InvalidArgumentError("payload must be provided");
    }
    if (bridgeProducerHandleCache_ == nullptr) {
      return absl::FailedPreconditionError("bridge producer cache is missing");
    }
    if (request.message_context().bridge_link_refs().empty()) {
      return absl::InvalidArgumentError(
          "bridge egress requires message_context.bridge_link_refs");
    }

    state_machine::QueueMessage queueMessage;
    queueMessage.set_message_id(request.message_id());
    ::lumecode::lumeflow::runtime::v1::OpNetMessage outboundMessage;
    if (request.has_message_context()) {
      outboundMessage.mutable_message_context()->CopyFrom(request.message_context());
    }
    outboundMessage.mutable_payload_type()->set_serialization_format(
        ::lumecode::lumeflow::runtime::v1::OpNetPayloadType::PROTO);
    outboundMessage.mutable_payload_type()->set_type_url(request.payload().type_url());
    outboundMessage.set_payload(request.payload().value());
    queueMessage.set_payload(outboundMessage.SerializeAsString());
    if (outboundMessage.has_message_context() &&
        !outboundMessage.message_context().trace_id().empty()) {
      queueMessage.set_trace_id(outboundMessage.message_context().trace_id());
    }
    if (request.message_context().has_deadline_ts()) {
      queueMessage.set_deadline_unix_micros(
          request.message_context().deadline_ts());
    }

    for (const std::string& linkRef : request.message_context().bridge_link_refs()) {
      const absl::StatusOr<std::string> producerHandle =
          bridgeProducerHandleCache_->getOrCreate(linkRef);
      if (!producerHandle.ok()) {
        ABSL_VLOG(1) << "sidecar publish bridge producer lookup failed link_ref="
                     << linkRef << " message_id=" << request.message_id()
                     << " status=" << producerHandle.status();
        firstFailure =
            combinePublishFanoutFailure(firstFailure, producerHandle.status());
        continue;
      }

      ABSL_VLOG(1) << "sidecar publish bridge enqueue link_ref=" << linkRef
                   << " producer_handle=" << secretFingerprint(*producerHandle)
                   << " message_id=" << request.message_id();
      const absl::Status enqueueStatus = [&]() -> absl::Status {
        try {
          return folly::coro::blockingWait(
              dataPlaneSession_->co_enqueue(*producerHandle, queueMessage));
        } catch (const std::exception& ex) {
          ABSL_LOG(ERROR) << "bridge publish enqueue exception link_ref="
                          << linkRef
                          << " producer_handle=" << secretFingerprint(*producerHandle)
                          << " message_id=" << request.message_id()
                          << " error=" << ex.what();
          return absl::InternalError(
              absl::StrCat("bridge publish enqueue exception: ", ex.what()));
        } catch (...) {
          ABSL_LOG(ERROR) << "bridge publish enqueue non-std exception link_ref="
                          << linkRef
                          << " producer_handle=" << secretFingerprint(*producerHandle)
                          << " message_id=" << request.message_id();
          return absl::InternalError(
              "bridge publish enqueue threw non-std exception");
        }
      }();
      firstFailure = combinePublishFanoutFailure(firstFailure, enqueueStatus);
      if (!enqueueStatus.ok()) {
        ABSL_VLOG(1) << "sidecar publish bridge enqueue failed link_ref="
                     << linkRef << " producer_handle=" << secretFingerprint(*producerHandle)
                     << " message_id=" << request.message_id()
                     << " status=" << enqueueStatus;
      } else {
        ABSL_VLOG(1) << "sidecar publish bridge enqueue completed link_ref="
                     << linkRef << " producer_handle=" << secretFingerprint(*producerHandle)
                     << " message_id=" << request.message_id();
      }
    }
    if (!firstFailure.ok()) {
      ABSL_VLOG(1) << "sidecar publish bridge failed port=" << request.port()
                   << " message_id=" << request.message_id()
                   << " status=" << firstFailure;
      return firstFailure;
    }
  } else {
    return absl::FailedPreconditionError(
        absl::StrCat("publish attempted on non-egress port: ", request.port()));
  }

  if (responsivenessTracker_ != nullptr) {
    responsivenessTracker_->recordOperatorActivity();
  }
  _refreshHasWork();
  ABSL_VLOG(1) << "sidecar publish completed port=" << request.port()
               << " message_id=" << request.message_id();
  return absl::OkStatus();
}

absl::Status SidecarRuntime::completeAckLocally(const AckRequest& request) {
  const bool isAck = request.error().code() == google::rpc::Code::OK;
  ABSL_VLOG(1) << "sidecar ack local completion start port=" << request.port()
               << " message_id=" << request.message_id()
               << " action=" << (isAck ? "ack" : "nack")
               << " error_code=" << request.error().code();
  if (portBindingRegistry_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }

  const absl::StatusOr<PortBinding> portBinding =
      portBindingRegistry_->getPortBinding(request.port());
  if (!portBinding.ok()) {
    return portBinding.status();
  }
  if (portBinding->bindingType == PortBindingType::kGather) {
    _recordGatherAckTelemetry(isAck);
  }

  const absl::StatusOr<std::string> consumerHandle =
      portBindingRegistry_->getConsumerHandle(request.port());
  if (!consumerHandle.ok()) {
    return consumerHandle.status();
  }

  DeliveryBuffer* deliveryBuffer = _deliveryBufferForConsumer(*consumerHandle);
  if (deliveryBuffer == nullptr) {
    return absl::FailedPreconditionError(
        absl::StrCat(
            "delivery buffer missing for consumer_handle=",
            secretFingerprint(*consumerHandle)));
  }
  // Counted before markCompleted() wakes the delivery pump, and ended when
  // forwardAckToSubstrate() returns, so a reconnect release cannot nackAll
  // the delivery while its ack is still on the way (DeliveryPump).
  deliveryBuffer->beginAckForward(*consumerHandle);
  // The caller forwards only a request completed successfully here; on any
  // other exit, an error return or an exception, nothing will end the forward.
  absl::Cleanup endUnforwarded = [deliveryBuffer, &consumerHandle]() {
    deliveryBuffer->endAckForward(*consumerHandle);
  };
  const absl::Status markStatus =
      deliveryBuffer->markCompleted(*consumerHandle, request.message_id());
  if (!markStatus.ok() && markStatus.code() != absl::StatusCode::kNotFound) {
    return markStatus;
  }
  if (portBinding->bindingType == PortBindingType::kGather) {
    // After beginAckForward(), so a gather reconnect release that sees the
    // gather no longer held still waits for this ack to land first.
    _completeHandedOutGather(*consumerHandle, request.message_id());
  }

  if (responsivenessTracker_ != nullptr) {
    responsivenessTracker_->recordOperatorActivity();
  }
  _refreshHasWork();
  ABSL_VLOG(1) << "sidecar ack local completion completed port="
               << request.port()
               << " consumer_handle=" << secretFingerprint(*consumerHandle)
               << " message_id=" << request.message_id()
               << " action=" << (isAck ? "ack" : "nack")
               << " status=" << markStatus;
  // Forwarded from here on; forwardAckToSubstrate() or abandonAckForward()
  // ends it.
  std::move(endUnforwarded).Cancel();
  return absl::OkStatus();
}

void SidecarRuntime::abandonAckForward(const AckRequest& request) {
  if (request.extend() || portBindingRegistry_ == nullptr) {
    return;
  }
  const absl::StatusOr<std::string> consumerHandle =
      portBindingRegistry_->getConsumerHandle(request.port());
  if (!consumerHandle.ok()) {
    return;
  }
  DeliveryBuffer* const deliveryBuffer = _deliveryBufferForConsumer(*consumerHandle);
  if (deliveryBuffer != nullptr) {
    deliveryBuffer->endAckForward(*consumerHandle);
  }
}

absl::Status SidecarRuntime::forwardAckToSubstrate(const AckRequest& request) {
  const bool isAck = request.error().code() == google::rpc::Code::OK;
  ABSL_VLOG(1) << "sidecar ack forward start port=" << request.port()
               << " message_id=" << request.message_id()
               << " action="
               << (request.extend() ? "extend_ack" : (isAck ? "ack" : "nack"))
               << " error_code=" << request.error().code();
  if (portBindingRegistry_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }

  const absl::StatusOr<std::string> consumerHandle =
      portBindingRegistry_->getConsumerHandle(request.port());
  if (!consumerHandle.ok()) {
    return consumerHandle.status();
  }
  // Ends the forward completeAckLocally() began, on every return path. An
  // extend skipped local completion, so it began none.
  DeliveryBuffer* const forwardBuffer =
      request.extend() ? nullptr : _deliveryBufferForConsumer(*consumerHandle);
  const absl::Cleanup endAckForward = [forwardBuffer, &consumerHandle]() {
    if (forwardBuffer != nullptr) {
      forwardBuffer->endAckForward(*consumerHandle);
    }
  };
  AckRouter* ackRouter = _ackRouterForConsumer(*consumerHandle);
  if (ackRouter == nullptr) {
    return absl::FailedPreconditionError(absl::StrCat(
        "ack router missing for consumer_handle=",
        secretFingerprint(*consumerHandle)));
  }

  if (!request.extend()) {
    const absl::StatusOr<PortBinding> binding =
        portBindingRegistry_->getPortBinding(request.port());
    if (binding.ok() && binding->bindingType == PortBindingType::kService) {
      return _forwardServiceAck(request, *consumerHandle, ackRouter);
    }
  }

  if (request.extend()) {
    try {
      const absl::Status extendStatus = folly::coro::blockingWait(
          ackRouter->co_routeExtendAck(*consumerHandle, request.message_id()));
      // NotFound or FailedPrecondition means the final ack beat this
      // extend, the auto-nack already fired, another consumer holds the
      // message, or the connection is gone. Only the first is harmless, and
      // only then is the delivery no longer in flight here.
      if (extendStatus.code() == absl::StatusCode::kNotFound ||
          extendStatus.code() == absl::StatusCode::kFailedPrecondition) {
        DeliveryBuffer* deliveryBuffer =
            _deliveryBufferForConsumer(*consumerHandle);
        if (deliveryBuffer == nullptr ||
            !deliveryBuffer->isInFlight(*consumerHandle, request.message_id())) {
          ABSL_LOG(INFO) << "sidecar extend_ack stale port=" << request.port()
                         << " message_id=" << request.message_id()
                         << " status=" << extendStatus;
        } else {
          ABSL_LOG(WARNING)
              << "sidecar extend_ack rejected while delivery in flight port="
              << request.port() << " message_id=" << request.message_id()
              << " status=" << extendStatus;
        }
        return absl::OkStatus();
      }
      return extendStatus;
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar extend_ack routing exception consumer_handle="
                      << secretFingerprint(*consumerHandle)
                      << " message_id=" << request.message_id()
                      << " error=" << ex.what();
      return absl::InternalError(
          absl::StrCat("extend_ack routing exception: ", ex.what()));
    } catch (...) {
      ABSL_LOG(ERROR)
          << "sidecar extend_ack routing non-std exception consumer_handle="
          << secretFingerprint(*consumerHandle) << " message_id=" << request.message_id();
      return absl::InternalError("extend_ack routing threw non-std exception");
    }
  }

  if (isAck) {
    try {
      return folly::coro::blockingWait(
          ackRouter->co_routeAck(*consumerHandle, request.message_id()));
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar ack routing exception consumer_handle="
                      << secretFingerprint(*consumerHandle)
                      << " message_id=" << request.message_id()
                      << " error=" << ex.what();
      return absl::InternalError(
          absl::StrCat("ack routing exception: ", ex.what()));
    } catch (...) {
      ABSL_LOG(ERROR) << "sidecar ack routing non-std exception consumer_handle="
                      << secretFingerprint(*consumerHandle)
                      << " message_id=" << request.message_id();
      return absl::InternalError("ack routing threw non-std exception");
    }
  }

  try {
    return folly::coro::blockingWait(
        ackRouter->co_routeNack(*consumerHandle, request.message_id()));
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "sidecar nack routing exception consumer_handle="
                    << secretFingerprint(*consumerHandle)
                    << " message_id=" << request.message_id()
                    << " error=" << ex.what();
    return absl::InternalError(
        absl::StrCat("nack routing exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "sidecar nack routing non-std exception consumer_handle="
                    << secretFingerprint(*consumerHandle)
                    << " message_id=" << request.message_id();
    return absl::InternalError("nack routing threw non-std exception");
  }
}

std::vector<DeliverRequest> SidecarRuntime::drainDeliveries() {
  std::vector<DeliverRequest> deliveries;
  constexpr size_t kMaxDrainBatch = 64;

  auto processBuffered = [&](const BufferedDelivery& buffered) {
    ABSL_VLOG(1) << "sidecar dequeue buffered consumer_handle="
                 << secretFingerprint(buffered.consumerHandle)
                 << " message_id=" << buffered.message.message_id();

    std::string portName;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      auto it = consumerHandleToPort_.find(buffered.consumerHandle);
      if (it != consumerHandleToPort_.end()) {
        portName = it->second;
      }
    }

    if (portName.empty()) {
      _discardPoppedDelivery(
          buffered.consumerHandle,
          buffered.message.message_id(),
          "unknown consumer handle");
      return;
    }

    const absl::StatusOr<PortBinding> binding =
        portBindingRegistry_->getPortBinding(portName);
    if (binding.ok() && binding->bindingType == PortBindingType::kService) {
      std::optional<DeliverRequest> serviceDelivery =
          _toServiceDelivery(portName, buffered);
      if (serviceDelivery.has_value()) {
        deliveries.push_back(*std::move(serviceDelivery));
      }
      return;
    }

    google::protobuf::Any payload;
    ::lumecode::lumeflow::runtime::v1::MessageContext messageContext;
    bool hasMessageContext = false;
    ::lumecode::lumeflow::runtime::v1::OpNetMessage opnetMessage;
    const bool promiseTask = portName == kPromiseTaskPortName;
    const bool parsedOpnetEnvelope =
        !promiseTask &&
        opnetMessage.ParseFromString(buffered.message.payload()) &&
        opnetMessage.has_payload_type() &&
        !opnetMessage.payload_type().type_url().empty();
    if (parsedOpnetEnvelope) {
      payload.set_type_url(opnetMessage.payload_type().type_url());
      payload.set_value(opnetMessage.payload());
      if (opnetMessage.has_message_context()) {
        messageContext.CopyFrom(opnetMessage.message_context());
        hasMessageContext = true;
      }
    } else if (promiseTask) {
      payload.set_type_url(std::string(kPromiseTaskDeliveryTypeUrl));
      payload.set_value(buffered.message.payload());
    } else if (!payload.ParseFromString(buffered.message.payload())) {
      _discardPoppedDelivery(
          buffered.consumerHandle,
          buffered.message.message_id(),
          "invalid Any payload");
      return;
    }

    DeliverRequest delivery;
    delivery.set_port(portName);
    delivery.set_message_id(buffered.message.message_id());
    delivery.set_delivery_attempt(buffered.message.attempt_count());
    *delivery.mutable_payload() = payload;
    if (hasMessageContext) {
      delivery.mutable_message_context()->CopyFrom(messageContext);
    }
    if (buffered.message.has_trace_id() &&
        !buffered.message.trace_id().empty() &&
        (!delivery.has_message_context() ||
         delivery.message_context().trace_id().empty())) {
      delivery.mutable_message_context()->set_trace_id(buffered.message.trace_id());
    }
    ABSL_VLOG(1) << "sidecar dequeue deliver port=" << portName
                 << " consumer_handle=" << secretFingerprint(buffered.consumerHandle)
                 << " message_id=" << buffered.message.message_id();
    deliveries.push_back(std::move(delivery));
  };

  if (!config_.enablePortParallelism) {
    if (deliveryBuffer_ != nullptr) {
      for (size_t i = 0; i < kMaxDrainBatch; ++i) {
        const absl::StatusOr<BufferedDelivery> buffered = deliveryBuffer_->pop();
        if (!buffered.ok()) {
          break;
        }
        processBuffered(*buffered);
      }
    }
  } else {
    const std::vector<std::string> dispatchOrder = _dispatchOrderSnapshot();
    if (!dispatchOrder.empty()) {
      size_t startIndex = 0;
      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (nextDispatchConsumerIndex_ >= dispatchOrder.size()) {
          nextDispatchConsumerIndex_ = 0;
        }
        startIndex = nextDispatchConsumerIndex_;
        nextDispatchConsumerIndex_ =
            (nextDispatchConsumerIndex_ + 1) % dispatchOrder.size();
      }

      size_t processedBuffers = 0;
      while (
          deliveries.size() < kMaxDrainBatch &&
          processedBuffers < dispatchOrder.size()) {
        const size_t index = (startIndex + processedBuffers) % dispatchOrder.size();
        ++processedBuffers;
        const std::string& consumerHandle = dispatchOrder[index];
        DeliveryBuffer* deliveryBuffer = _deliveryBufferForConsumer(consumerHandle);
        if (deliveryBuffer == nullptr) {
          continue;
        }
        const absl::StatusOr<BufferedDelivery> buffered = deliveryBuffer->pop();
        if (!buffered.ok()) {
          continue;
        }
        processBuffered(*buffered);
      }
    }
  }

  if (deliveries.size() < kMaxDrainBatch) {
    std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
    while (!pendingGatherDeliveries_.empty() &&
           deliveries.size() < kMaxDrainBatch) {
      PendingGather& next = pendingGatherDeliveries_.front();
      // Held until the operator acks or nacks it (GatherPump's release rule).
      ++handedOutGathersByConsumer_[next.consumerHandle][next.delivery.message_id()];
      deliveries.push_back(std::move(next.delivery));
      pendingGatherDeliveries_.pop_front();
    }
  }

  if (!deliveries.empty() && responsivenessTracker_ != nullptr) {
    responsivenessTracker_->recordOperatorActivity();
  }
  if (!deliveries.empty()) {
    ABSL_VLOG(1) << "sidecar dequeue drain batch_size=" << deliveries.size();
  }
  _refreshHasWork();
  return deliveries;
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
SidecarRuntime::handlePromise(
    const PromiseRequest& request,
    const std::function<bool()>& callerCancelled) {
  if (portBindingRegistry_ == nullptr || dataPlaneSession_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }
  if (request.op_case() == PromiseRequest::kCreateCall) {
    // Sidecar design §13.3: a call is made on its CALL port's producer
    // binding, the only connection the state machine admits a call on.
    const absl::StatusOr<PortBinding> callBinding =
        portBindingRegistry_->getPortBinding(request.call_port());
    if (request.call_port().empty() || !callBinding.ok() ||
        callBinding->bindingType != PortBindingType::kCall) {
      return absl::InvalidArgumentError(absl::StrCat(
          "create_call names no CALL port of this node: call_port=",
          request.call_port()));
    }
    const absl::StatusOr<std::string> callProducerHandle =
        portBindingRegistry_->getProducerHandle(request.call_port());
    if (!callProducerHandle.ok()) {
      return absl::FailedPreconditionError(absl::StrCat(
          "CALL port is not bound: call_port=", request.call_port()));
    }
    const absl::StatusOr<substrate::OpNetSubstrateDataPlaneRequest> callOperation =
        buildPromiseOperation(request, *callProducerHandle);
    if (!callOperation.ok()) {
      return callOperation.status();
    }
    ABSL_VLOG(1) << "sidecar create_call call_port=" << request.call_port()
                 << " producer_handle=" << secretFingerprint(*callProducerHandle)
                 << " activation_id=" << request.create_call().activation_id()
                 << " ordinal=" << request.create_call().ordinal();
    return folly::coro::blockingWait(
        dataPlaneSession_->co_promiseOperation(*callOperation));
  }
  // Promise commands and reads name the node through a connection of it; the
  // node's consumer on the Promise task port is that connection.
  const absl::StatusOr<std::string> taskConsumerHandle =
      portBindingRegistry_->getConsumerHandle(kPromiseTaskPortName);
  if (!taskConsumerHandle.ok()) {
    return absl::FailedPreconditionError("node is in no Promise namespace");
  }
  absl::StatusOr<substrate::OpNetSubstrateDataPlaneRequest> operation =
      buildPromiseOperation(request, *taskConsumerHandle);
  if (!operation.ok()) {
    return operation.status();
  }
  if (operation->has_await_future() && !request.awaiting_port().empty()) {
    // Sidecar design §13.4: the wait is registered for the delivery the
    // handler runs for, named by this sidecar's consumer on that port. Every
    // slice below carries it, which renews the registration.
    if (request.await_future().awaiting_message_id().empty()) {
      return absl::InvalidArgumentError(
          "awaiting_port requires await_future.awaiting_message_id");
    }
    const absl::StatusOr<std::string> awaitingConsumerHandle =
        portBindingRegistry_->getConsumerHandle(request.awaiting_port());
    if (!awaitingConsumerHandle.ok()) {
      return absl::InvalidArgumentError(absl::StrCat(
          "awaiting_port names no consumer port of this node: awaiting_port=",
          request.awaiting_port()));
    }
    operation->mutable_await_future()->set_awaiting_connection_id(
        *awaitingConsumerHandle);
  } else if (operation->has_await_future()) {
    // The connection is the sidecar's to set: an operator naming a delivery
    // without its port registers nothing.
    operation->mutable_await_future()->clear_awaiting_message_id();
  }
  if (!operation->has_await_future()) {
    return folly::coro::blockingWait(
        dataPlaneSession_->co_promiseOperation(*operation));
  }

  // The caller's timeout is served in slices of at most
  // kPromiseAwaitSliceMillis. Between slices the relay answers ready=false
  // when the sidecar is stopping or the call was cancelled. The Python API in
  // the next PR (B-6) loops on ready=false until the caller's deadline.
  // The timeout is clamped to [0, kPromiseAwaitMaxTimeoutMillis] so the
  // deadline math below cannot overflow.
  const auto deadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(std::clamp<int64_t>(
          operation->await_future().timeout_millis(),
          0,
          kPromiseAwaitMaxTimeoutMillis));
  while (true) {
    const int64_t remainingMillis = std::max<int64_t>(
        std::chrono::duration_cast<std::chrono::milliseconds>(
            deadline - std::chrono::steady_clock::now())
            .count(),
        0);
    operation->mutable_await_future()->set_timeout_millis(
        std::min(remainingMillis, kPromiseAwaitSliceMillis));
    absl::StatusOr<state_machine::MultiQueuePromiseResult> result =
        folly::coro::blockingWait(
            dataPlaneSession_->co_promiseOperation(*operation));
    if (!result.ok() || result->ready() || result->obsolete() ||
        remainingMillis <= kPromiseAwaitSliceMillis) {
      return result;
    }
    if (stopRequested_.load() || callerCancelled()) {
      ABSL_VLOG(1) << "sidecar promise await ended early root_id="
                   << result->root_id()
                   << " stopping=" << stopRequested_.load();
      return result;
    }
  }
}

absl::StatusOr<KvResponse> SidecarRuntime::handleKv(const KvRequest& request) {
  if (dataPlaneSession_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }
  std::string kvHandle;
  {
    std::lock_guard<std::mutex> lock(kvMutex_);
    const auto it = kvHandlesByName_.find(request.kv_name());
    if (it == kvHandlesByName_.end()) {
      return absl::NotFoundError(absl::StrCat(
          "this node declares no KV store named '", request.kv_name(), "'"));
    }
    kvHandle = it->second;
  }

  substrate::OpNetSubstrateDataPlaneRequest operation;
  switch (request.op_case()) {
    case KvRequest::kGet: {
      auto* out = operation.mutable_kv_get();
      out->set_kv_handle(kvHandle);
      out->set_key(request.get().key());
      break;
    }
    case KvRequest::kCreateIfAbsent: {
      auto* out = operation.mutable_kv_create_if_absent();
      out->set_kv_handle(kvHandle);
      out->set_key(request.create_if_absent().key());
      out->set_value(request.create_if_absent().value());
      break;
    }
    case KvRequest::kCompareAndSet: {
      auto* out = operation.mutable_kv_compare_and_set();
      out->set_kv_handle(kvHandle);
      out->set_key(request.compare_and_set().key());
      out->set_expected_version(request.compare_and_set().expected_version());
      out->set_value(request.compare_and_set().value());
      break;
    }
    case KvRequest::kDelete: {
      auto* out = operation.mutable_kv_delete();
      out->set_kv_handle(kvHandle);
      out->set_key(request.delete_().key());
      out->set_expected_version(request.delete_().expected_version());
      break;
    }
    case KvRequest::kList: {
      auto* out = operation.mutable_kv_list();
      out->set_kv_handle(kvHandle);
      out->set_prefix(request.list().prefix());
      out->set_limit(request.list().limit());
      out->set_page_token(request.list().page_token());
      break;
    }
    default:
      return absl::InvalidArgumentError("kv request has no operation");
  }

  const absl::StatusOr<substrate::OpNetSubstrateKvResponse> answer =
      folly::coro::blockingWait(dataPlaneSession_->co_kvOperation(operation));
  if (!answer.ok()) {
    return answer.status();
  }
  KvResponse response;
  *response.mutable_kv() = answer->kv();
  switch (answer->code()) {
    case substrate::OPNET_SUBSTRATE_RESULT_CODE_OK:
      response.set_outcome(KV_OUTCOME_OK);
      break;
    case substrate::OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS:
      response.set_outcome(KV_OUTCOME_KEY_EXISTS);
      break;
    case substrate::OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION:
      // Substrate design §17: a compare-and-set or delete refused for its
      // key's version; `found` tells an absent key from another version.
      response.set_outcome(
          answer->kv().found() ? KV_OUTCOME_VERSION_MISMATCH
                               : KV_OUTCOME_KEY_ABSENT);
      break;
    default:
      return absl::InternalError(absl::StrCat(
          "the substrate answered a KV operation with code ",
          substrate::OpNetSubstrateResultCode_Name(answer->code()), ": ",
          answer->message()));
  }
  ABSL_VLOG(1) << "sidecar kv operation kv_name=" << request.kv_name()
               << " op_case=" << request.op_case()
               << " kv_handle=" << secretFingerprint(kvHandle)
               << " outcome=" << KvOutcome_Name(response.outcome());
  return response;
}

std::optional<DeliverRequest> SidecarRuntime::_toServiceDelivery(
    const std::string& portName,
    const BufferedDelivery& buffered) {
  const std::string& consumerHandle = buffered.consumerHandle;
  const std::string& messageId = buffered.message.message_id();
  state_machine::MultiQueuePromiseCallDelivery call;
  if (!call.ParseFromString(buffered.message.payload()) ||
      call.callee_root_id().empty()) {
    _discardPoppedDelivery(consumerHandle, messageId, "invalid call delivery");
    return std::nullopt;
  }
  // The request is a serialized Any (the operator packs it as it packs an
  // inline Promise value).
  google::protobuf::Any request;
  if (!request.ParseFromString(call.request()) || request.type_url().empty()) {
    _discardPoppedDelivery(
        consumerHandle, messageId, "call request is not a serialized Any");
    return std::nullopt;
  }

  // Sidecar design §13.2: resolve the callee root before the operator sees
  // the delivery. Its epoch is the delivery's attempt count.
  const uint32_t epoch = buffered.message.attempt_count();
  substrate::OpNetSubstrateDataPlaneRequest resolve;
  auto* read = resolve.mutable_resolve_promise_node();
  read->set_connection_id(consumerHandle);
  read->set_root_id(call.callee_root_id());
  read->set_index(0);
  read->set_epoch(epoch);
  absl::StatusOr<state_machine::MultiQueuePromiseResult> resolved =
      absl::InternalError("call preflight did not run");
  try {
    resolved = folly::coro::blockingWait(
        dataPlaneSession_->co_promiseOperation(resolve));
  } catch (const std::exception& ex) {
    resolved = absl::InternalError(
        absl::StrCat("call preflight exception: ", ex.what()));
  } catch (...) {
    resolved = absl::InternalError("call preflight threw non-std exception");
  }
  if (!resolved.ok() &&
      resolved.status().code() != absl::StatusCode::kNotFound) {
    ABSL_LOG(WARNING) << "sidecar call preflight failed port=" << portName
                      << " message_id=" << messageId
                      << " callee_root_id=" << call.callee_root_id()
                      << " status=" << resolved.status();
    _discardPoppedDelivery(consumerHandle, messageId, "call preflight failed");
    return std::nullopt;
  }
  const bool rootGone = !resolved.ok();
  const bool skip = rootGone || resolved->obsolete() || resolved->cancelled() ||
      resolved->node_state() ==
          state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE ||
      resolved->node_state() ==
          state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR ||
      resolved->node_state() ==
          state_machine::MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED ||
      resolved->delivery_epoch() > epoch;
  if (skip) {
    ABSL_LOG(INFO) << "sidecar call delivery skipped port=" << portName
                   << " message_id=" << messageId
                   << " callee_root_id=" << call.callee_root_id()
                   << " epoch=" << epoch << " root_gone=" << rootGone
                   << " node_state="
                   << (rootGone ? 0 : static_cast<int>(resolved->node_state()))
                   << " delivery_epoch="
                   << (rootGone ? 0 : resolved->delivery_epoch())
                   << " cancelled=" << (!rootGone && resolved->cancelled())
                   << " obsolete=" << (!rootGone && resolved->obsolete());
    // Handed to the operator, whose SDK acks it without running a handler:
    // the sidecar never acks on its own, so a delivery whose operator is gone
    // is redelivered rather than acked by nobody's work.
    {
      std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
      ++obsoleteServiceDeliveryCounts_[_serviceDeliveryKey(consumerHandle, messageId)];
    }
    DeliverRequest obsolete;
    obsolete.set_port(portName);
    obsolete.set_message_id(messageId);
    obsolete.set_delivery_attempt(epoch);
    obsolete.set_obsolete(true);
    return obsolete;
  }

  {
    std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
    pendingServiceDeliveries_[_serviceDeliveryKey(consumerHandle, messageId)] =
        PendingServiceDelivery{
            .calleeRootId = call.callee_root_id(),
            .epoch = epoch,
        };
  }

  DeliverRequest delivery;
  delivery.set_port(portName);
  delivery.set_message_id(messageId);
  delivery.set_delivery_attempt(epoch);
  *delivery.mutable_service_payload()->mutable_request() = std::move(request);
  if (buffered.message.has_trace_id() && !buffered.message.trace_id().empty()) {
    delivery.mutable_message_context()->set_trace_id(buffered.message.trace_id());
  }
  // The call's deadline, which CreateCall set on the delivery; unset when the
  // call has none (sidecar design §13.2).
  if (buffered.message.has_deadline_unix_micros()) {
    delivery.mutable_message_context()->set_deadline_ts(
        buffered.message.deadline_unix_micros());
  }
  ABSL_VLOG(1) << "sidecar dequeue deliver service port=" << portName
               << " consumer_handle=" << secretFingerprint(consumerHandle)
               << " message_id=" << messageId
               << " callee_root_id=" << call.callee_root_id()
               << " epoch=" << epoch;
  return delivery;
}

absl::Status SidecarRuntime::_forwardServiceAck(
    const AckRequest& request,
    const std::string& consumerHandle,
    AckRouter* ackRouter) {
  // Sidecar design §13.2: without a service result the operator gave no
  // answer, so the delivery is redelivered and the operator answers again. A
  // result with neither arm set, or a response Any without a type_url, is no
  // answer either.
  const bool hasAnswer = request.has_service_result() &&
      (request.service_result().has_error() ||
       (request.service_result().has_response() &&
        !request.service_result().response().type_url().empty()));

  // An ack without an answer settles an obsolete copy of the delivery first,
  // when one is in flight, and leaves the live record alone: the operator
  // answers the live copy with a service result.
  std::optional<PendingServiceDelivery> pending;
  bool settlesObsoleteCopy = false;
  bool otherCopyInFlight = false;
  {
    std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
    const std::string key =
        _serviceDeliveryKey(consumerHandle, request.message_id());
    auto obsoleteIt = obsoleteServiceDeliveryCounts_.find(key);
    if (!hasAnswer && obsoleteIt != obsoleteServiceDeliveryCounts_.end()) {
      settlesObsoleteCopy = true;
      if (--obsoleteIt->second == 0) {
        obsoleteServiceDeliveryCounts_.erase(obsoleteIt);
      } else {
        otherCopyInFlight = true;
      }
      otherCopyInFlight =
          otherCopyInFlight || pendingServiceDeliveries_.contains(key);
    } else {
      auto it = pendingServiceDeliveries_.find(key);
      if (it != pendingServiceDeliveries_.end()) {
        pending = it->second;
        pendingServiceDeliveries_.erase(it);
      }
    }
  }

  const auto routeNack = [&]() -> absl::Status {
    try {
      return folly::coro::blockingWait(
          ackRouter->co_routeNack(consumerHandle, request.message_id()));
    } catch (const std::exception& ex) {
      return absl::InternalError(
          absl::StrCat("service nack routing exception: ", ex.what()));
    } catch (...) {
      return absl::InternalError("service nack routing threw non-std exception");
    }
  };

  // Sidecar design §13.2: an obsolete delivery's ack from the operator acks
  // the call delivery; its nack is a nack like any other. While another copy
  // of the same message id is in flight here, the substrate delivery belongs
  // to that copy: the obsolete copy completes locally, and the copy still in
  // flight acks or nacks it.
  if (settlesObsoleteCopy) {
    if (otherCopyInFlight) {
      ABSL_LOG(INFO) << "sidecar obsolete service delivery settled while"
                        " another copy is in flight port="
                     << request.port()
                     << " message_id=" << request.message_id()
                     << " code=" << request.error().code();
      return absl::OkStatus();
    }
    if (request.error().code() != google::rpc::Code::OK) {
      return runAckRouting(
          ackRouter->co_routeNack(consumerHandle, request.message_id()),
          "obsolete service nack routing");
    }
    return runAckRouting(
        ackRouter->co_routeAck(consumerHandle, request.message_id()),
        "obsolete service ack routing");
  }

  if (!hasAnswer) {
    if (request.error().code() == google::rpc::Code::OK) {
      ABSL_LOG(WARNING) << "sidecar service ack carries no service_result"
                           " (or an empty one); nacking for redelivery port="
                        << request.port()
                        << " message_id=" << request.message_id();
    }
    return routeNack();
  }
  if (!pending.has_value()) {
    // Not in flight here (already answered, or nacked by a stream reset):
    // its redelivery carries the next answer.
    return absl::NotFoundError(absl::StrCat(
        "no service delivery in flight for port=",
        request.port(),
        " message_id=",
        request.message_id()));
  }

  substrate::OpNetSubstrateDataPlaneRequest operation;
  const ServiceResult& serviceResult = request.service_result();
  if (serviceResult.has_error()) {
    auto* fail = operation.mutable_fail_promise();
    fail->set_connection_id(consumerHandle);
    fail->set_root_id(pending->calleeRootId);
    fail->set_index(0);
    fail->set_epoch(pending->epoch);
    state_machine::MultiQueuePromiseErrorKind kind = serviceResult.error().kind();
    if (kind == state_machine::PROMISE_ERROR_KIND_UNSPECIFIED) {
      kind = state_machine::APPLICATION;
    }
    fail->mutable_error()->set_error_kind(kind);
    fail->mutable_error()->set_error_type(serviceResult.error().type());
    fail->mutable_error()->set_error_message(serviceResult.error().message());
  } else {
    // The response is stored as a serialized Any, the callee root's outcome
    // the caller decodes.
    auto* fulfill = operation.mutable_fulfill_promise();
    fulfill->set_connection_id(consumerHandle);
    fulfill->set_root_id(pending->calleeRootId);
    fulfill->set_index(0);
    fulfill->set_epoch(pending->epoch);
    fulfill->mutable_value()->set_inline_bytes(
        serviceResult.response().SerializeAsString());
  }
  absl::StatusOr<state_machine::MultiQueuePromiseResult> settled =
      _runPromiseOperation(operation, "service result");
  if (!settled.ok() && _isRetryablePromiseFailure(settled.status())) {
    // A transport failure: the delivery is redelivered and the operator
    // answers again.
    ABSL_LOG(WARNING) << "sidecar service result not recorded; nacking for"
                         " redelivery port="
                      << request.port()
                      << " message_id=" << request.message_id()
                      << " callee_root_id=" << pending->calleeRootId
                      << " epoch=" << pending->epoch
                      << " status=" << settled.status();
    const absl::Status nackStatus = routeNack();
    if (!nackStatus.ok()) {
      return nackStatus;
    }
    return settled.status();
  }
  if (!settled.ok() && _isDeterministicPromiseRefusal(settled.status())) {
    // The substrate will refuse this answer every time (a response over the
    // inline limit, say): redelivery cannot help, so the call fails with the
    // refusal and the delivery is acked.
    ABSL_LOG(WARNING) << "sidecar service result refused; failing the call"
                         " port="
                      << request.port()
                      << " message_id=" << request.message_id()
                      << " callee_root_id=" << pending->calleeRootId
                      << " epoch=" << pending->epoch
                      << " status=" << settled.status();
    substrate::OpNetSubstrateDataPlaneRequest refusal;
    auto* fail = refusal.mutable_fail_promise();
    fail->set_connection_id(consumerHandle);
    fail->set_root_id(pending->calleeRootId);
    fail->set_index(0);
    fail->set_epoch(pending->epoch);
    fail->mutable_error()->set_error_kind(state_machine::APPLICATION);
    fail->mutable_error()->set_error_type(std::string(kServiceResultRefusedType));
    std::string refusalMessage(settled.status().message());
    if (refusalMessage.size() > kServiceResultRefusedMessageMaxBytes) {
      refusalMessage.resize(kServiceResultRefusedMessageMaxBytes);
    }
    fail->mutable_error()->set_error_message(refusalMessage);
    settled = _runPromiseOperation(refusal, "service result refusal");
    if (!settled.ok() && _isRetryablePromiseFailure(settled.status())) {
      const absl::Status nackStatus = routeNack();
      if (!nackStatus.ok()) {
        return nackStatus;
      }
      return settled.status();
    }
  }
  if (!settled.ok()) {
    // Neither retryable nor answerable (the root is gone, or this epoch is
    // stale): acking leaves the call to whatever already completed it.
    ABSL_LOG(WARNING) << "sidecar service result not recorded; acking port="
                      << request.port()
                      << " message_id=" << request.message_id()
                      << " callee_root_id=" << pending->calleeRootId
                      << " epoch=" << pending->epoch
                      << " status=" << settled.status();
    try {
      return folly::coro::blockingWait(
          ackRouter->co_routeAck(consumerHandle, request.message_id()));
    } catch (const std::exception& ex) {
      return absl::InternalError(
          absl::StrCat("service ack routing exception: ", ex.what()));
    } catch (...) {
      return absl::InternalError("service ack routing threw non-std exception");
    }
  }
  ABSL_LOG(INFO) << "sidecar service result recorded port=" << request.port()
                 << " message_id=" << request.message_id()
                 << " callee_root_id=" << pending->calleeRootId
                 << " epoch=" << pending->epoch
                 << " outcome=" << (serviceResult.has_error() ? "error" : "response")
                 << " replayed=" << settled->replayed()
                 << " obsolete=" << settled->obsolete();
  try {
    return folly::coro::blockingWait(
        ackRouter->co_routeAck(consumerHandle, request.message_id()));
  } catch (const std::exception& ex) {
    return absl::InternalError(
        absl::StrCat("service ack routing exception: ", ex.what()));
  } catch (...) {
    return absl::InternalError("service ack routing threw non-std exception");
  }
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
SidecarRuntime::_runPromiseOperation(
    const substrate::OpNetSubstrateDataPlaneRequest& operation,
    const absl::string_view what) {
  try {
    return folly::coro::blockingWait(
        dataPlaneSession_->co_promiseOperation(operation));
  } catch (const std::exception& ex) {
    return absl::InternalError(absl::StrCat(what, " exception: ", ex.what()));
  } catch (...) {
    return absl::InternalError(absl::StrCat(what, " threw non-std exception"));
  }
}

bool SidecarRuntime::_isRetryablePromiseFailure(const absl::Status& status) {
  switch (status.code()) {
    case absl::StatusCode::kUnavailable:
    case absl::StatusCode::kDeadlineExceeded:
    case absl::StatusCode::kCancelled:
    case absl::StatusCode::kAborted:
    case absl::StatusCode::kInternal:
    case absl::StatusCode::kUnknown:
    // Over a Promise quota (Promise state design §9, §12): retryable.
    case absl::StatusCode::kResourceExhausted:
      return true;
    default:
      return false;
  }
}

bool SidecarRuntime::_isDeterministicPromiseRefusal(const absl::Status& status) {
  // Refused again on every redelivery: a response over the inline outcome
  // limit is INVALID_ARGUMENT (promise_arena.cc). RESOURCE_EXHAUSTED, over a
  // quota, is retryable instead (_isRetryablePromiseFailure).
  return status.code() == absl::StatusCode::kInvalidArgument ||
      status.code() == absl::StatusCode::kFailedPrecondition ||
      status.code() == absl::StatusCode::kOutOfRange;
}

std::string SidecarRuntime::_serviceDeliveryKey(
    absl::string_view consumerHandle,
    absl::string_view messageId) {
  return absl::StrCat(consumerHandle, "/", messageId);
}

absl::Status SidecarRuntime::discardDelivery(const DeliverRequest& request) {
  if (portBindingRegistry_ == nullptr) {
    return absl::FailedPreconditionError("sidecar runtime is not initialized");
  }
  const absl::StatusOr<std::string> consumerHandle =
      portBindingRegistry_->getConsumerHandle(request.port());
  if (!consumerHandle.ok()) {
    ABSL_LOG(WARNING) << "sidecar discard found no consumer port="
                      << request.port()
                      << " message_id=" << request.message_id()
                      << " status=" << consumerHandle.status();
    return consumerHandle.status();
  }
  _discardPoppedDelivery(
      *consumerHandle, request.message_id(), "delivery failed validation");
  _refreshHasWork();
  return absl::OkStatus();
}

void SidecarRuntime::_discardPoppedDelivery(
    const std::string& consumerHandle,
    const std::string& messageId,
    const absl::string_view reason) {
  ABSL_LOG(WARNING) << "sidecar discarding delivery reason=" << reason
                    << " consumer_handle=" << secretFingerprint(consumerHandle)
                    << " message_id=" << messageId << " action=nack";
  absl::Status nackStatus = absl::OkStatus();
  AckRouter* ackRouter = _ackRouterForConsumer(consumerHandle);
  if (ackRouter == nullptr) {
    nackStatus = absl::FailedPreconditionError("ack router missing");
  } else {
    try {
      nackStatus = folly::coro::blockingWait(
          ackRouter->co_routeNack(consumerHandle, messageId));
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar discard nack exception consumer_handle="
                      << secretFingerprint(consumerHandle) << " message_id=" << messageId
                      << " error=" << ex.what();
      nackStatus = absl::InternalError(ex.what());
    } catch (...) {
      ABSL_LOG(ERROR) << "sidecar discard nack non-std exception"
                      << " consumer_handle=" << secretFingerprint(consumerHandle)
                      << " message_id=" << messageId;
      nackStatus = absl::InternalError("nack threw non-std exception");
    }
  }
  if (!nackStatus.ok()) {
    // The substrate's auto-nack requeues the message when its window ends.
    ABSL_LOG(WARNING) << "sidecar discard nack failed consumer_handle="
                      << secretFingerprint(consumerHandle) << " message_id=" << messageId
                      << " status=" << nackStatus;
  }

  // Mark the delivery completed even if the nack failed, so the buffer goes
  // idle and the pump dequeues again.
  DeliveryBuffer* deliveryBuffer = _deliveryBufferForConsumer(consumerHandle);
  if (deliveryBuffer == nullptr) {
    ABSL_LOG(WARNING) << "sidecar discard found no delivery buffer"
                      << " consumer_handle=" << secretFingerprint(consumerHandle)
                      << " message_id=" << messageId;
    return;
  }

  // A gather handed out and discarded is no longer held (its nack is done).
  _completeHandedOutGather(consumerHandle, messageId);

  // Record the discard before the buffer goes idle, so the consumer loop sees
  // it before its next dequeue.
  {
    std::lock_guard<std::mutex> lock(mutex_);
    consumersWithDiscard_.insert(consumerHandle);
  }
  const absl::Status markStatus =
      deliveryBuffer->markCompleted(consumerHandle, messageId);
  if (!markStatus.ok() && markStatus.code() != absl::StatusCode::kNotFound) {
    ABSL_LOG(WARNING) << "sidecar discard markCompleted failed consumer_handle="
                      << secretFingerprint(consumerHandle) << " message_id=" << messageId
                      << " status=" << markStatus;
  }
}

void SidecarRuntime::handleAckStreamEstablished() {
  bool wasAway = false;
  {
    std::unique_lock<std::mutex> lock(operatorPresenceMutex_);
    // A reset still nacking what the last stream held, or announced by the
    // close and not yet started, could release a delivery this stream is
    // handed meanwhile; the stream waits for it.
    const auto noResetPending = [this]() {
      return ackStreamResetsRunning_ == 0 || stopRequested_.load();
    };
    if (!noResetPending()) {
      ++streamsWaitingForReset_;
      operatorPresenceCondition_.wait(lock, noResetPending);
      --streamsWaitingForReset_;
    }
    ++openOperatorAckStreams_;
    wasAway = operatorAway_;
    operatorAway_ = false;
  }
  operatorPresenceCondition_.notify_all();
  if (wasAway) {
    ABSL_LOG(INFO) << "sidecar operator back; delivery pumps resume node_id="
                   << config_.nodeId;
  }
}

bool SidecarRuntime::handleAckStreamClosed() {
  bool away = false;
  int32_t stillOpen = 0;
  {
    std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
    openOperatorAckStreams_ = std::max<int32_t>(openOperatorAckStreams_ - 1, 0);
    stillOpen = openOperatorAckStreams_;
    away = stillOpen == 0;
    if (away) {
      operatorAway_ = true;
      // The reset the caller runs next counts as running from here, so a
      // stream that opens before it starts waits for it.
      ++ackStreamResetsRunning_;
      ++announcedAckStreamResets_;
    }
  }
  if (away) {
    ABSL_LOG(INFO) << "sidecar operator away: delivery pumps park until it"
                   << " reconnects, and the stream reset releases what it held"
                   << " node_id=" << config_.nodeId;
  } else {
    ABSL_LOG(INFO) << "sidecar Ack stream closed with another still open;"
                   << " nothing is released open_ack_streams=" << stillOpen
                   << " node_id=" << config_.nodeId;
  }
  return away;
}

void SidecarRuntime::releaseAbandonedDelivery(const DeliverRequest& delivery) {
  if (portBindingRegistry_ == nullptr) {
    return;
  }
  const absl::StatusOr<std::string> consumerHandle =
      portBindingRegistry_->getConsumerHandle(delivery.port());
  if (!consumerHandle.ok()) {
    ABSL_LOG(WARNING) << "sidecar abandoned delivery has no consumer port="
                      << delivery.port() << " message_id=" << delivery.message_id()
                      << " status=" << consumerHandle.status();
    return;
  }
  const std::string& messageId = delivery.message_id();
  DeliveryBuffer* const deliveryBuffer = _deliveryBufferForConsumer(*consumerHandle);
  const bool newerCopyInFlight = deliveryBuffer != nullptr &&
      deliveryBuffer->inFlightCountForMessage(*consumerHandle, messageId) > 1;
  absl::Status nackStatus = absl::OkStatus();
  if (!newerCopyInFlight) {
    AckRouter* const ackRouter = _ackRouterForConsumer(*consumerHandle);
    if (ackRouter == nullptr) {
      nackStatus = absl::FailedPreconditionError("ack router missing");
    } else {
      nackStatus = runAckRouting(
          ackRouter->co_routeNack(*consumerHandle, messageId),
          "abandoned delivery nack");
    }
  }
  if (delivery.obsolete()) {
    // The obsolete copy is gone with its stream: a copy redelivered later is
    // counted again, and an ack for it must not read this one as in flight.
    std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
    auto obsoleteIt = obsoleteServiceDeliveryCounts_.find(
        _serviceDeliveryKey(*consumerHandle, messageId));
    if (obsoleteIt != obsoleteServiceDeliveryCounts_.end() &&
        --obsoleteIt->second == 0) {
      obsoleteServiceDeliveryCounts_.erase(obsoleteIt);
    }
  }
  ABSL_LOG(INFO) << "sidecar released a delivery of a closed Ack stream while"
                 << " another is open consumer_handle="
                 << secretFingerprint(*consumerHandle) << " message_id=" << messageId
                 << " nacked=" << !newerCopyInFlight << " status=" << nackStatus;
  _completeHandedOutGather(*consumerHandle, messageId);
  if (deliveryBuffer != nullptr) {
    const absl::Status markStatus =
        deliveryBuffer->markCompleted(*consumerHandle, messageId);
    if (!markStatus.ok() && markStatus.code() != absl::StatusCode::kNotFound) {
      ABSL_LOG(WARNING) << "sidecar abandoned delivery markCompleted failed"
                        << " consumer_handle=" << secretFingerprint(*consumerHandle)
                        << " message_id=" << messageId << " status=" << markStatus;
    }
  }
  _refreshHasWork();
}

std::string SidecarRuntime::consumerHandleForPortForTest(
    const std::string& portName) const {
  if (portBindingRegistry_ == nullptr) {
    return "";
  }
  const absl::StatusOr<std::string> handle =
      portBindingRegistry_->getConsumerHandle(portName);
  return handle.ok() ? *handle : "";
}

SidecarRuntime::GatherReleaseCountsForTest
SidecarRuntime::gatherReleaseCountsForTest() const {
  return GatherReleaseCountsForTest{
      .released = gatherReconnectReleaseCount_.load(),
      .deferred = gatherReconnectReleaseDeferredCount_.load(),
  };
}

SidecarRuntime::OperatorPresenceForTest
SidecarRuntime::operatorPresenceForTest() const {
  std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
  return OperatorPresenceForTest{
      .openAckStreams = openOperatorAckStreams_,
      .away = operatorAway_,
      .loopsParkedWhileAway = loopsParkedWhileAway_,
      .streamsWaitingForReset = streamsWaitingForReset_,
  };
}

bool SidecarRuntime::_isOperatorAway() const {
  std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
  return operatorAway_;
}

bool SidecarRuntime::_waitWhileOperatorAway() {
  std::unique_lock<std::mutex> lock(operatorPresenceMutex_);
  const auto operatorBackOrStopping = [this]() {
    return !operatorAway_ || stopRequested_.load();
  };
  if (!operatorBackOrStopping()) {
    ++loopsParkedWhileAway_;
    operatorPresenceCondition_.wait(lock, operatorBackOrStopping);
    --loopsParkedWhileAway_;
  }
  return !stopRequested_.load();
}

bool SidecarRuntime::_releaseAndWaitWhileOperatorAway(
    const std::string& consumerHandle,
    DeliveryBuffer* deliveryBuffer) {
  if (!_isOperatorAway()) {
    return !stopRequested_.load();
  }
  // A dequeue that was already parked, or that raced the close, can land a
  // delivery after the stream's nackAll. Nobody can take it until the
  // operator returns, so it goes back now instead of when its lease runs out.
  if (deliveryBuffer != nullptr) {
    AckRouter* ackRouter = _ackRouterForConsumer(consumerHandle);
    for (const BufferedDelivery& delivery :
         deliveryBuffer->takeQueuedForConsumer(consumerHandle)) {
      absl::Status nackStatus = absl::FailedPreconditionError(
          "ack router missing for consumer");
      if (ackRouter != nullptr) {
        nackStatus = runAckRouting(
            ackRouter->co_routeNack(consumerHandle, delivery.message.message_id()),
            "away delivery nack");
      }
      if (nackStatus.ok()) {
        ABSL_LOG(INFO) << "sidecar released a delivery dequeued while the"
                       << " operator is away consumer_handle="
                       << secretFingerprint(consumerHandle)
                       << " message_id=" << delivery.message.message_id();
      } else {
        // Its lease returns it instead.
        ABSL_LOG(WARNING) << "sidecar release of a delivery dequeued while the"
                          << " operator is away failed consumer_handle="
                          << secretFingerprint(consumerHandle)
                          << " message_id=" << delivery.message.message_id()
                          << " status=" << nackStatus;
      }
    }
    _refreshHasWork();
  }
  // A reset whose nackAll failed left the release to this consumer's pump.
  // Retry it now, with the pump's backoff, rather than when the operator
  // returns: until it lands the substrate holds the deliveries for nobody.
  DeliveryPump* const pump = _deliveryPumpForConsumer(consumerHandle);
  if (pump != nullptr) {
    PumpBackoff releaseBackoff(_pumpBackoffPolicy());
    while (_isOperatorAway() && !stopRequested_.load() &&
           pump->isReleaseRequested(consumerHandle)) {
      const auto attemptStart = _pumpNow();
      const absl::Status releaseStatus = runAckRouting(
          pump->co_releaseIfRequested(consumerHandle), "requested release");
      if (releaseStatus.ok()) {
        break;
      }
      _pumpWait(releaseBackoff.recordPoll(
          releaseStatus,
          std::chrono::duration_cast<std::chrono::milliseconds>(
              _pumpNow() - attemptStart)));
    }
  }
  return _waitWhileOperatorAway();
}

absl::Status SidecarRuntime::handleAckStreamReset() {
  {
    std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
    if (announcedAckStreamResets_ > 0) {
      // handleAckStreamClosed() already counted this reset as running.
      --announcedAckStreamResets_;
    } else {
      ++ackStreamResetsRunning_;
    }
  }
  const absl::Cleanup resetDone = [this]() {
    {
      std::lock_guard<std::mutex> lock(operatorPresenceMutex_);
      --ackStreamResetsRunning_;
    }
    operatorPresenceCondition_.notify_all();
  };
  std::vector<std::string> impactedConsumers;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    impactedConsumers.reserve(ackRouterByConsumer_.size());
    for (const auto& [consumerHandle, ackRouter] : ackRouterByConsumer_) {
      (void)ackRouter;
      impactedConsumers.push_back(consumerHandle);
    }
  }
  ABSL_VLOG(1) << "sidecar ack stream reset start impacted_consumer_count="
               << impactedConsumers.size();
  // Sidecar design §8.4: every consumer's nackAll shares one bound, so an
  // election during a reset or at shutdown cannot hold this past the
  // shutdown grace. A consumer not nacked in time is released by its ack
  // window instead.
  const std::chrono::steady_clock::time_point deadline =
      std::chrono::steady_clock::now() +
      std::chrono::milliseconds(config_.streamResetNackAllBudgetMillis);
  // Consumers whose nackAll failed: their slots were dropped anyway (no
  // operator holds them), and their pumps retry the release.
  std::vector<std::string> unreleasedConsumers;
  // False when the reset threw: which consumers it released is unknown.
  bool releasedConsumersKnown = true;
  const absl::Status status = [&]() -> absl::Status {
    try {
      if (!config_.enablePortParallelism) {
        if (ackRouter_ == nullptr) {
          return absl::FailedPreconditionError("ack router is not initialized");
        }
        return runAckRouting(
            ackRouter_->co_handleStreamReset(
                impactedConsumers, deadline, &unreleasedConsumers),
            "ack stream reset");
      }
      absl::Status firstFailure = absl::OkStatus();
      for (const std::string& consumerHandle : impactedConsumers) {
        AckRouter* ackRouter = _ackRouterForConsumer(consumerHandle);
        if (ackRouter == nullptr) {
          unreleasedConsumers.push_back(consumerHandle);
          if (firstFailure.ok()) {
            firstFailure = absl::FailedPreconditionError(
                absl::StrCat(
                    "ack router missing for consumer_handle=",
                    secretFingerprint(consumerHandle)));
          }
          continue;
        }
        const absl::Status consumerStatus = runAckRouting(
            ackRouter->co_handleStreamReset(
                {consumerHandle}, deadline, &unreleasedConsumers),
            "ack stream reset");
        if (!consumerStatus.ok() && firstFailure.ok()) {
          firstFailure = consumerStatus;
        }
      }
      return firstFailure;
    } catch (const std::exception& ex) {
      releasedConsumersKnown = false;
      return absl::InternalError(
          absl::StrCat("ack stream reset exception: ", ex.what()));
    } catch (...) {
      releasedConsumersKnown = false;
      return absl::InternalError("ack stream reset threw non-std exception");
    }
  }();
  // Each consumer's nackAll stands on its own: one that succeeded released
  // that consumer's deliveries even when another consumer's failed.
  absl::flat_hash_set<std::string> releasedConsumers;
  if (releasedConsumersKnown) {
    releasedConsumers.insert(impactedConsumers.begin(), impactedConsumers.end());
    for (const std::string& consumerHandle : unreleasedConsumers) {
      releasedConsumers.erase(consumerHandle);
    }
  }
  {
    // Every delivery was nacked back: an answer for one now comes with its
    // redelivery.
    std::lock_guard<std::mutex> lock(serviceDeliveryMutex_);
    pendingServiceDeliveries_.clear();
    obsoleteServiceDeliveryCounts_.clear();
  }
  {
    std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
    // The operator that held the handed-out gathers is gone, whatever the
    // nackAll returned: nothing will ack them, so they no longer count as
    // held (a failed nackAll leaves them to their lease).
    handedOutGathersByConsumer_.clear();
    // Gathers not yet handed out were nacked with the rest of their
    // consumer: a copy kept here would reach the next operator after the
    // substrate handed it out again. A consumer whose nackAll failed keeps
    // its copies; the substrate still holds those gathers for it.
    pendingGatherDeliveries_.erase(
        std::remove_if(
            pendingGatherDeliveries_.begin(),
            pendingGatherDeliveries_.end(),
            [&releasedConsumers](const PendingGather& pending) {
              return releasedConsumers.contains(pending.consumerHandle);
            }),
        pendingGatherDeliveries_.end());
  }
  for (const std::string& consumerHandle : unreleasedConsumers) {
    DeliveryPump* const pump = _deliveryPumpForConsumer(consumerHandle);
    if (pump != nullptr) {
      pump->requestRelease(consumerHandle);
      ABSL_LOG(WARNING) << "sidecar ack stream reset could not release"
                        << " consumer_handle=" << secretFingerprint(consumerHandle)
                        << "; its pump retries the release before it dequeues";
    } else {
      ABSL_LOG(WARNING) << "sidecar ack stream reset could not release"
                        << " consumer_handle=" << secretFingerprint(consumerHandle)
                        << "; its lease returns what it held";
    }
  }
  _refreshHasWork();
  ABSL_VLOG(1) << "sidecar ack stream reset completed status=" << status;
  return status;
}

absl::Status SidecarRuntime::_initializeComponents() {
  setCrashPhase("read_node_bind_token");
  // Read once (sidecar design §9.1): parseFromFlags holds it in the config; a
  // config built in code may name only the file. The token is presented on
  // Connect, every bind and every heartbeat; only its fingerprint is logged.
  const absl::StatusOr<std::string> nodeBindToken =
      !config_.nodeBindToken.empty()
      ? absl::StatusOr<std::string>(config_.nodeBindToken)
      : readNodeBindToken(config_.nodeBindTokenPath);
  if (!nodeBindToken.ok()) {
    ABSL_LOG(ERROR) << "sidecar cannot read its node bind token node_id="
                    << config_.nodeId << " status=" << nodeBindToken.status();
    return nodeBindToken.status();
  }
  ABSL_LOG(INFO) << "sidecar node bind token read node_id=" << config_.nodeId
                 << " path=" << config_.nodeBindTokenPath
                 << " token_fingerprint=" << secretFingerprint(*nodeBindToken);

  setCrashPhase("initialize_node_control");
  nodeControlClient_ = std::make_unique<OpNetNodeControlClient>(
      std::make_unique<SubstrateNodeControlApiAdapter>(
          config_.nodeControlTarget, *nodeBindToken));
  portBindingRegistry_ = std::make_unique<PortBindingRegistry>();

  setCrashPhase("initialize_dataplane_sessions");
  substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy;
  retryPolicy.retryBudget =
      std::chrono::milliseconds(config_.dataPlaneRetryBudgetMillis);
  retryPolicy.initialBackoff =
      std::chrono::milliseconds(config_.dataPlaneRetryInitialBackoffMillis);
  retryPolicy.maxBackoff =
      std::chrono::milliseconds(config_.dataPlaneRetryMaxBackoffMillis);
  dataPlaneSession_ = std::make_unique<OpNetSubstrateDataPlaneSession>(
      config_.dataPlaneTarget,
      "",
      options_.dataPlaneStreamClientFactory,
      config_.dataPlaneMaxRedirectAttempts,
      retryPolicy);
  gatherDataPlaneSession_ = std::make_unique<OpNetSubstrateDataPlaneSession>(
      config_.dataPlaneTarget,
      "",
      options_.dataPlaneStreamClientFactory,
      config_.dataPlaneMaxRedirectAttempts,
      retryPolicy);

  std::shared_ptr<OpNetControllerGrpcClient> controllerClient;
  if (!config_.opnetPortSpecs.empty()) {
    setCrashPhase("resolving_controller_port_bindings");
    ABSL_LOG(INFO) << "sidecar resolving port bindings via OpNetController.Connect"
                   << " target=" << config_.opnetControllerTarget
                   << " node_id=" << config_.nodeId
                   << " port_spec_count=" << config_.opnetPortSpecs.size()
                   << " port_specs=[" << absl::StrJoin(config_.opnetPortSpecs, ";")
                   << "]";
    controllerClient = std::make_shared<OpNetControllerGrpcClient>(
        config_.opnetControllerTarget,
        *nodeBindToken,
        options_.connectRetryPolicy);
    if (options_.portConfigs.empty()) {
      kvStoreNames_.clear();
      const absl::StatusOr<std::vector<SidecarRuntimePortConfig>> resolved =
          controllerClient->connectAndResolvePorts(
              config_.nodeId,
              config_.opnetPortSpecs,
              config_.defaultConsumerMaxConcurrency,
              config_.consumerMaxConcurrencyByPort,
              &kvStoreNames_);
      if (!resolved.ok()) {
        return resolved.status();
      }
      options_.portConfigs = *resolved;
    }
  }
  if (options_.portConfigs.empty()) {
    return absl::FailedPreconditionError(
        "sidecar has no configured port bindings: pass "
        "--braft_opnet_sidecar_opnet_ports or runtime portConfigs");
  }
  setCrashPhase("port_bindings_resolved");
  for (const SidecarRuntimePortConfig& portConfig : options_.portConfigs) {
    ABSL_LOG(INFO) << "sidecar port binding configured port="
                   << portConfig.binding.portName
                   << " link_ref=" << portConfig.binding.linkRef
                   << " binding_type="
                   << static_cast<int>(portConfig.binding.bindingType)
                   << " max_concurrency=" << portConfig.maxConcurrency;
  }

  if (!config_.enablePortParallelism) {
    deliveryBuffer_ = std::make_unique<DeliveryBuffer>();
    ackRouter_ =
        std::make_unique<AckRouter>(dataPlaneSession_.get(), deliveryBuffer_.get());
    deliveryPump_ = std::make_unique<DeliveryPump>(
        dataPlaneSession_.get(), deliveryBuffer_.get(), ackRouter_.get());
    deliveryPump_->setDequeueHold([this]() { return _isOperatorAway(); });
  }

  bridgeProducerHandleCache_ = std::make_unique<BridgeProducerHandleCache>(
      options_.bridgeProducerCacheMaxEntries,
      [this](const std::string& linkRef) -> absl::StatusOr<std::string> {
        if (nodeControlClient_ == nullptr) {
          return absl::FailedPreconditionError(
              "node control client is not initialized");
        }
        return nodeControlClient_->addProducer(
            config_.nodeId,
            config_.jobId,
            linkRef,
            options_.bridgeProducerPortName);
      });

  // The sidecar never launches the operator: the orchestrator starts the
  // operator container alongside it once the startup probe passes. Operator
  // logs are therefore collected from that container directly.
  ABSL_LOG(INFO)
      << "sidecar logging: stdout/stderr plus OTLP when configured"
      << " otel_logs_endpoint_configured=" << !config_.otelLogsEndpoint.empty();

  responsivenessTracker_ = std::make_unique<ResponsivenessTracker>(
      options_.nonResponsiveTimeoutMillis);
  if (controllerClient != nullptr) {
    heartbeatTransport_ =
        std::make_unique<ControllerHeartbeatTransport>(controllerClient);
  } else {
    heartbeatTransport_ = std::make_unique<NoopHeartbeatTransport>();
  }
  heartbeatReporter_ = std::make_unique<HeartbeatReporter>(
      HeartbeatReporterConfig{
          .nodeId = config_.nodeId,
          .heartbeatIntervalMillis = static_cast<int64_t>(
              config_.heartbeatIntervalSeconds * 1000.0),
          .initialBackoffMillis = 250,
          .maxBackoffMillis = 5000,
          .maxConsecutiveFailures = kSidecarUpstreamFailureBudget,
      },
      heartbeatTransport_.get(),
      responsivenessTracker_.get(),
      [this](const ResponsivenessSnapshot& responsiveness) {
        return _buildHeartbeatOperatorStatus(responsiveness);
      });

  perConsumerDeliveryBuffers_.clear();
  perConsumerDeliveryPumps_.clear();
  perConsumerAckRouters_.clear();
  deliveryBufferByConsumer_.clear();
  deliveryPumpByConsumer_.clear();
  ackRouterByConsumer_.clear();
  gathererConsumerHandleToPort_.clear();
  gathererConsumerHandles_.clear();
  {
    std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
    pendingGatherDeliveries_.clear();
    handedOutGathersByConsumer_.clear();
  }
  nextDispatchConsumerIndex_ = 0;

  setCrashPhase("binding_regular_handles");
  const absl::Status bindStatus = _bindRegularPortHandles();
  if (!bindStatus.ok()) {
    return bindStatus;
  }

  setCrashPhase("attaching_kv_stores");
  const absl::Status attachStatus = _attachKvStores();
  if (!attachStatus.ok()) {
    return attachStatus;
  }

  setCrashPhase("dataplane_session_starting");
  const absl::Status startSessionStatus = [&]() -> absl::Status {
    ABSL_LOG(INFO) << "sidecar dataplane session starting"
                   << " data_plane_target=" << config_.dataPlaneTarget
                   << " node_id=" << config_.nodeId;
    try {
      return folly::coro::blockingWait(dataPlaneSession_->co_start());
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar dataplane session start exception target="
                      << config_.dataPlaneTarget << " node_id=" << config_.nodeId
                      << " error=" << ex.what();
      return absl::InternalError(
          absl::StrCat("dataplane session start exception: ", ex.what()));
    } catch (...) {
      ABSL_LOG(ERROR) << "sidecar dataplane session start non-std exception target="
                      << config_.dataPlaneTarget
                      << " node_id=" << config_.nodeId;
      return absl::InternalError(
          "dataplane session start threw non-std exception");
    }
  }();
  if (!startSessionStatus.ok()) {
    ABSL_LOG(ERROR) << "sidecar dataplane session failed to start"
                    << " data_plane_target=" << config_.dataPlaneTarget
                    << " node_id=" << config_.nodeId
                    << " status=" << startSessionStatus;
    return startSessionStatus;
  }
  ABSL_LOG(INFO) << "sidecar dataplane session established"
                 << " data_plane_target=" << config_.dataPlaneTarget
                 << " node_id=" << config_.nodeId;
  setCrashPhase("dataplane_session_established");
  setCrashPhase("gather_dataplane_session_starting");
  const absl::Status startGatherSessionStatus = [&]() -> absl::Status {
    ABSL_LOG(INFO) << "sidecar gather dataplane session starting"
                   << " data_plane_target=" << config_.dataPlaneTarget
                   << " node_id=" << config_.nodeId;
    try {
      return folly::coro::blockingWait(gatherDataPlaneSession_->co_start());
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar gather dataplane session start exception target="
                      << config_.dataPlaneTarget << " node_id=" << config_.nodeId
                      << " error=" << ex.what();
      return absl::InternalError(
          absl::StrCat("gather dataplane session start exception: ", ex.what()));
    } catch (...) {
      ABSL_LOG(ERROR)
          << "sidecar gather dataplane session start non-std exception target="
          << config_.dataPlaneTarget << " node_id=" << config_.nodeId;
      return absl::InternalError(
          "gather dataplane session start threw non-std exception");
    }
  }();
  if (!startGatherSessionStatus.ok()) {
    ABSL_LOG(ERROR) << "sidecar gather dataplane session failed to start"
                    << " data_plane_target=" << config_.dataPlaneTarget
                    << " node_id=" << config_.nodeId
                    << " status=" << startGatherSessionStatus;
    return startGatherSessionStatus;
  }
  ABSL_LOG(INFO) << "sidecar gather dataplane session established"
                 << " data_plane_target=" << config_.dataPlaneTarget
                 << " node_id=" << config_.nodeId;
  setCrashPhase("gather_dataplane_session_established");

  setCrashPhase("grpc_server_starting");
  const absl::Status grpcStatus = _startGrpcServer();
  if (!grpcStatus.ok()) {
    return grpcStatus;
  }

  setCrashPhase("starting_worker_threads");
  _startConsumerThreads();
  _startGatherThreads();
  _startHeartbeatThread();
  setCrashPhase("worker_threads_started");

  // The cold path is complete: the operator API is serving and healthy, so the
  // startup probe may pass and let the orchestrator start the operator
  // container. This latch is also what permits upstream recovery to restore
  // readiness.
  if (healthService_ != nullptr) {
    healthService_->markColdPathComplete();
  }
  ABSL_LOG(INFO) << "sidecar cold path complete and serving node_id="
                 << config_.nodeId;
  return absl::OkStatus();
}

absl::Status SidecarRuntime::_startGrpcServer() {
  operatorGrpcService_ = std::make_unique<OperatorSidecarGrpcService>(this);
  healthService_ = std::make_unique<SidecarHealthService>();

  const std::string grpcBindTarget = normalizeGrpcBindTarget(config_.bindTarget);
  const std::string unixSocketPath = unixSocketPathFromTarget(grpcBindTarget);
  if (!unixSocketPath.empty()) {
    // The path is a fixed, shared, configured location, so removal must be
    // discriminating and loud: refuse to delete a non-socket and fail startup
    // rather than leaving the operator to connect to a socket nobody serves.
    const absl::Status removeStatus =
        removeStaleOperatorSocketStrict(unixSocketPath);
    if (!removeStatus.ok()) {
      ABSL_LOG(ERROR) << "sidecar refusing to bind operator socket path="
                      << unixSocketPath << " status=" << removeStatus;
      return removeStatus;
    }
  }

  const lumesof::base::net::NetTargets listenTargets =
      lumesof::base::net::NetTargets::parse(toSidecarUri(grpcBindTarget));
  ::grpc::ServerBuilder builder;
  std::vector<int> selectedPorts;
  builder.RegisterService(operatorGrpcService_.get());
  // The health service shares the operator socket so a Kubernetes exec probe
  // that can reach the UDS can also read startup/readiness/liveness.
  builder.RegisterService(healthService_.get());
  const absl::StatusOr<std::shared_ptr<::grpc::ServerCredentials>> credentials =
      lumesof::base::net::buildServerCredentials(
          listenTargets,
          config_.tlsCertPath,
          config_.tlsKeyPath);
  if (!credentials.ok()) {
    return credentials.status();
  }
  listenTargets.addListeningPorts(
      &builder,
      *credentials,
      "braft-opnet-sidecar",
      &selectedPorts);
  grpcServer_ = builder.BuildAndStart();
  if (grpcServer_ == nullptr) {
    return absl::InternalError(
        absl::StrCat("failed starting operator sidecar server on ", grpcBindTarget));
  }
  if (!unixSocketPath.empty()) {
    const mode_t socketMode = operatorSocketMode();
    if (chmod(unixSocketPath.c_str(), socketMode) != 0) {
      return absl::InternalError(
          absl::StrCat(
              "failed setting permissions on sidecar unix socket path=",
              unixSocketPath,
              " mode=",
              socketMode,
              " errno=",
              errno,
              " message=",
              std::strerror(errno)));
    }
    ownedOperatorSocketPath_ = unixSocketPath;
    ABSL_VLOG(1) << "sidecar gRPC unix socket ready path=" << unixSocketPath
                 << " mode=" << socketMode
                 << " exists=" << std::filesystem::exists(unixSocketPath);
  }

  // Liveness answers as soon as the server accepts calls. Startup and
  // readiness stay not-serving until the cold path completes, which is what
  // gates the operator container.
  healthService_->setProbeServing(SidecarHealthProbe::kLiveness, true);

  {
    std::lock_guard<std::mutex> lock(mutex_);
    resolvedBindTarget_ = grpcBindTarget;
    if (!unixSocketPath.empty()) {
      resolvedBindTarget_ = grpcBindTarget;
    } else if (!selectedPorts.empty() && selectedPorts.front() > 0) {
      const size_t colon = grpcBindTarget.rfind(':');
      if (colon != std::string::npos) {
        resolvedBindTarget_ = absl::StrCat(
            grpcBindTarget.substr(0, colon + 1), selectedPorts.front());
      }
    }
  }

  ABSL_LOG(INFO) << "sidecar gRPC server started bind=" << resolvedBindTarget_;
  setCrashBindTarget(resolvedBindTarget_);
  setCrashPhase("grpc_server_started");
  return absl::OkStatus();
}

absl::Status SidecarRuntime::_attachKvStores() {
  absl::flat_hash_map<std::string, std::string> handles;
  for (const std::string& kvStoreName : kvStoreNames_) {
    const absl::StatusOr<std::string> kvHandle =
        nodeControlClient_->attachKv(config_.nodeId, config_.jobId, kvStoreName);
    if (!kvHandle.ok()) {
      ABSL_LOG(ERROR) << "sidecar cannot attach KV store kv_name=" << kvStoreName
                      << " node_id=" << config_.nodeId
                      << " status=" << kvHandle.status();
      return kvHandle.status();
    }
    ABSL_LOG(INFO) << "sidecar attached KV store kv_name=" << kvStoreName
                   << " node_id=" << config_.nodeId
                   << " kv_handle=" << secretFingerprint(*kvHandle);
    handles.emplace(kvStoreName, *kvHandle);
  }
  std::lock_guard<std::mutex> lock(kvMutex_);
  kvHandlesByName_ = std::move(handles);
  return absl::OkStatus();
}

absl::Status SidecarRuntime::_bindRegularPortHandles() {
  if (portBindingRegistry_ == nullptr || nodeControlClient_ == nullptr ||
      dataPlaneSession_ == nullptr) {
    return absl::FailedPreconditionError("runtime bind dependencies missing");
  }

  std::vector<PortBinding> bindings;
  bindings.reserve(options_.portConfigs.size());
  for (const SidecarRuntimePortConfig& portConfig : options_.portConfigs) {
    bindings.push_back(portConfig.binding);
  }
  const absl::Status setBindingsStatus = portBindingRegistry_->setPortBindings(bindings);
  if (!setBindingsStatus.ok()) {
    return setBindingsStatus;
  }

  for (const SidecarRuntimePortConfig& portConfig : options_.portConfigs) {
    const std::string& portName = portConfig.binding.portName;
    const std::string& linkRef = portConfig.binding.linkRef;
    if (!config_.enableScatterGatherTransport &&
        (portConfig.binding.bindingType == PortBindingType::kScatter ||
         portConfig.binding.bindingType == PortBindingType::kGather)) {
      return absl::FailedPreconditionError(
          absl::StrCat(
              "scatter/gather transport disabled but scatter/gather binding requested "
              "for port=",
              portName));
    }

    if (portConfig.binding.bindingType == PortBindingType::kScatter) {
      ABSL_VLOG(1) << "sidecar bind scatter attach start port=" << portName
                   << " scatterer_link_ref=" << linkRef;
      const absl::StatusOr<std::string> scattererConnectionId =
          nodeControlClient_->addScatterer(
              config_.nodeId, config_.jobId, linkRef, portName);
      if (!scattererConnectionId.ok()) {
        ABSL_VLOG(1) << "sidecar bind scatter attach failed port=" << portName
                     << " scatterer_link_ref=" << linkRef
                     << " status=" << scattererConnectionId.status();
        return scattererConnectionId.status();
      }
      const absl::Status setScattererHandleStatus =
          portBindingRegistry_->setScattererHandle(portName, *scattererConnectionId);
      if (!setScattererHandleStatus.ok()) {
        return setScattererHandleStatus;
      }
      ABSL_VLOG(1) << "sidecar bind scatter attach completed port=" << portName
                   << " scatterer_link_ref=" << linkRef
                   << " connection_id=" << secretFingerprint(*scattererConnectionId);
      continue;
    }

    if (portConfig.binding.bindingType == PortBindingType::kGather) {
      int32_t maxConcurrency = portConfig.maxConcurrency;
      auto it = config_.consumerMaxConcurrencyByPort.find(portName);
      if (it != config_.consumerMaxConcurrencyByPort.end()) {
        maxConcurrency = it->second;
      } else if (maxConcurrency <= 0) {
        maxConcurrency = config_.defaultConsumerMaxConcurrency;
      }

      ABSL_VLOG(1) << "sidecar bind gather attach start port=" << portName
                   << " gatherer_link_ref=" << linkRef
                   << " max_concurrency=" << maxConcurrency;
      const absl::StatusOr<std::string> gathererConsumerHandle =
          nodeControlClient_->addGatherer(
              config_.nodeId,
              config_.jobId,
              linkRef,
              portName,
              maxConcurrency);
      if (!gathererConsumerHandle.ok()) {
        ABSL_VLOG(1) << "sidecar bind gather attach failed port=" << portName
                     << " gatherer_link_ref=" << linkRef
                     << " max_concurrency=" << maxConcurrency
                     << " status=" << gathererConsumerHandle.status();
        return gathererConsumerHandle.status();
      }
      const absl::Status setGathererHandleStatus =
          portBindingRegistry_->setGathererHandle(portName, *gathererConsumerHandle);
      if (!setGathererHandleStatus.ok()) {
        return setGathererHandleStatus;
      }
      const absl::Status setConsumerHandleStatus = portBindingRegistry_->setConsumerHandle(
          portName, *gathererConsumerHandle);
      if (!setConsumerHandleStatus.ok()) {
        return setConsumerHandleStatus;
      }

      DeliveryBuffer* gathererBuffer = nullptr;
      AckRouter* gathererAckRouter = nullptr;
      if (config_.enablePortParallelism) {
        auto deliveryBuffer = std::make_unique<DeliveryBuffer>();
        auto ackRouter =
            std::make_unique<AckRouter>(dataPlaneSession_.get(), deliveryBuffer.get());
        gathererBuffer = deliveryBuffer.get();
        gathererAckRouter = ackRouter.get();
        const bool insertedBuffer = perConsumerDeliveryBuffers_
            .emplace(*gathererConsumerHandle, std::move(deliveryBuffer))
            .second;
        const bool insertedAckRouter = perConsumerAckRouters_
            .emplace(*gathererConsumerHandle, std::move(ackRouter))
            .second;
        if (!insertedBuffer || !insertedAckRouter) {
          return absl::AlreadyExistsError(
              absl::StrCat(
                  "duplicate gatherer consumer dataplane setup: ",
                  secretFingerprint(*gathererConsumerHandle)));
        }
      } else {
        if (deliveryBuffer_ == nullptr || ackRouter_ == nullptr) {
          return absl::FailedPreconditionError("shared queue dependencies missing");
        }
        gathererBuffer = deliveryBuffer_.get();
        gathererAckRouter = ackRouter_.get();
      }
      deliveryBufferByConsumer_[*gathererConsumerHandle] = gathererBuffer;
      ackRouterByConsumer_[*gathererConsumerHandle] = gathererAckRouter;
      {
        std::lock_guard<std::mutex> lock(mutex_);
        gathererConsumerHandleToPort_[*gathererConsumerHandle] = portName;
        gathererConsumerHandles_.push_back(*gathererConsumerHandle);
        consumerHandleToPort_[*gathererConsumerHandle] = portName;
      }
      ABSL_VLOG(1) << "sidecar bind gather attach completed port=" << portName
                   << " gatherer_link_ref=" << linkRef
                   << " consumer_handle=" << secretFingerprint(*gathererConsumerHandle)
                   << " max_concurrency=" << maxConcurrency;
      continue;
    }

    if (portConfig.binding.bindingType == PortBindingType::kCall) {
      // Sidecar design §13.3: a CALL port is a producer binding on its call
      // link's call queue. Its only write is CreateCall.
      const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
          normalizeLinkRef(linkRef);
      if (!normalizedLinkRef.ok()) {
        return normalizedLinkRef.status();
      }
      if (normalizedLinkRef->kind != LinkRefKind::kQueue) {
        return absl::InvalidArgumentError(absl::StrCat(
            "CALL port link_ref must normalize to a call queue UUID: port=",
            portName));
      }
      const absl::StatusOr<std::string> producerHandle = nodeControlClient_->addProducer(
          config_.nodeId,
          config_.jobId,
          normalizedLinkRef->normalizedLinkRef,
          portName);
      if (!producerHandle.ok()) {
        return producerHandle.status();
      }
      const absl::Status status =
          portBindingRegistry_->setProducerHandle(portName, *producerHandle);
      if (!status.ok()) {
        return status;
      }
      ABSL_VLOG(1) << "sidecar bind call port=" << portName
                   << " link_ref=" << linkRef
                   << " producer_handle=" << secretFingerprint(*producerHandle);
      continue;
    }

    if (portConfig.binding.bindingType == PortBindingType::kEgress) {
      const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
          normalizeLinkRef(linkRef);
      if (!normalizedLinkRef.ok()) {
        return normalizedLinkRef.status();
      }
      if (normalizedLinkRef->kind != LinkRefKind::kQueue &&
          normalizedLinkRef->kind != LinkRefKind::kGathererSubport) {
        return absl::InvalidArgumentError(
            absl::StrCat(
                "egress link_ref must normalize to queue UUID or gatherer subport ref: ",
                linkRef));
      }
      const absl::StatusOr<std::string> producerHandle = nodeControlClient_->addProducer(
          config_.nodeId,
          config_.jobId,
          normalizedLinkRef->normalizedLinkRef,
          portName);
      if (!producerHandle.ok()) {
        return producerHandle.status();
      }
      const absl::Status status =
          portBindingRegistry_->setProducerHandle(portName, *producerHandle);
      if (!status.ok()) {
        return status;
      }
      ABSL_VLOG(1) << "sidecar bind egress port=" << portName
                   << " link_ref=" << linkRef
                   << " producer_handle=" << secretFingerprint(*producerHandle);
      continue;
    }

    // A SERVICE port is a consumer binding on its call queue with the port's
    // own maxConcurrency, served by the delivery pump like any consumer port
    // (sidecar design §13.1).
    if (portConfig.binding.bindingType == PortBindingType::kIngress ||
        portConfig.binding.bindingType == PortBindingType::kIngressBridge ||
        portConfig.binding.bindingType == PortBindingType::kService) {
      int32_t maxConcurrency = portConfig.maxConcurrency;
      auto it = config_.consumerMaxConcurrencyByPort.find(portName);
      if (it != config_.consumerMaxConcurrencyByPort.end()) {
        maxConcurrency = it->second;
      } else if (maxConcurrency <= 0) {
        maxConcurrency = config_.defaultConsumerMaxConcurrency;
      }

      const absl::StatusOr<std::string> consumerHandle = nodeControlClient_->addConsumer(
          config_.nodeId,
          config_.jobId,
          linkRef,
          portName,
          maxConcurrency);
      if (!consumerHandle.ok()) {
        return consumerHandle.status();
      }

      const absl::Status setHandleStatus =
          portBindingRegistry_->setConsumerHandle(portName, *consumerHandle);
      if (!setHandleStatus.ok()) {
        return setHandleStatus;
      }

      DeliveryBuffer* consumerBuffer = nullptr;
      DeliveryPump* consumerPump = nullptr;
      AckRouter* consumerAckRouter = nullptr;
      if (config_.enablePortParallelism) {
        // A SERVICE port hands its operator up to maxConcurrency calls at
        // once (sidecar design §13.1), so a handler that waits on a nested
        // call does not hold the port. Other consumer ports keep one
        // delivery at a time.
        const size_t maxInFlight =
            portConfig.binding.bindingType == PortBindingType::kService
            ? static_cast<size_t>(std::max<int32_t>(maxConcurrency, 1))
            : 1;
        auto deliveryBuffer = std::make_unique<DeliveryBuffer>(maxInFlight);
        auto ackRouter =
            std::make_unique<AckRouter>(dataPlaneSession_.get(), deliveryBuffer.get());
        auto deliveryPump = std::make_unique<DeliveryPump>(
            dataPlaneSession_.get(), deliveryBuffer.get(), ackRouter.get());
        // Sidecar design §8.4: no dequeue while the operator is away.
        deliveryPump->setDequeueHold([this]() { return _isOperatorAway(); });
        consumerBuffer = deliveryBuffer.get();
        consumerPump = deliveryPump.get();
        consumerAckRouter = ackRouter.get();
        const bool insertedBuffer = perConsumerDeliveryBuffers_
            .emplace(*consumerHandle, std::move(deliveryBuffer))
            .second;
        const bool insertedPump = perConsumerDeliveryPumps_
            .emplace(*consumerHandle, std::move(deliveryPump))
            .second;
        const bool insertedAckRouter = perConsumerAckRouters_
            .emplace(*consumerHandle, std::move(ackRouter))
            .second;
        if (!insertedBuffer || !insertedPump || !insertedAckRouter) {
          return absl::AlreadyExistsError(
              absl::StrCat(
                  "duplicate consumer handle dataplane setup: ",
                  secretFingerprint(*consumerHandle)));
        }
      } else {
        if (deliveryBuffer_ == nullptr || deliveryPump_ == nullptr || ackRouter_ == nullptr) {
          return absl::FailedPreconditionError("shared queue dependencies missing");
        }
        consumerBuffer = deliveryBuffer_.get();
        consumerPump = deliveryPump_.get();
        consumerAckRouter = ackRouter_.get();
      }
      deliveryBufferByConsumer_[*consumerHandle] = consumerBuffer;
      deliveryPumpByConsumer_[*consumerHandle] = consumerPump;
      ackRouterByConsumer_[*consumerHandle] = consumerAckRouter;

      const absl::Status registerStatus = consumerPump->registerConsumer(*consumerHandle);
      if (!registerStatus.ok()) {
        return registerStatus;
      }

      {
        std::lock_guard<std::mutex> lock(mutex_);
        consumerHandleToPort_[*consumerHandle] = portName;
        consumerHandles_.push_back(*consumerHandle);
      }
      ABSL_VLOG(1) << "sidecar bind ingress port=" << portName
                   << " link_ref=" << linkRef
                   << " consumer_handle=" << secretFingerprint(*consumerHandle)
                   << " max_concurrency=" << maxConcurrency;
    }
  }

  return absl::OkStatus();
}

void SidecarRuntime::_startConsumerThreads() {
  std::vector<std::string> consumerHandles;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    consumerHandles = consumerHandles_;
  }

  for (const std::string& consumerHandle : consumerHandles) {
    ABSL_VLOG(1) << "sidecar start consumer thread consumer_handle="
                 << secretFingerprint(consumerHandle);
    activePumpLoopCount_.fetch_add(1);
    consumerThreads_.push_back(startGuardedThread(
        absl::StrCat("consumer:", secretFingerprint(consumerHandle)),
        [this, consumerHandle]() { _runConsumerLoop(consumerHandle); }));
  }
}

void SidecarRuntime::_startGatherThreads() {
  std::vector<std::pair<std::string, std::string>> gathererBindings;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    gathererBindings.reserve(gathererConsumerHandleToPort_.size());
    for (const auto& [consumerHandle, portName] : gathererConsumerHandleToPort_) {
      gathererBindings.push_back({consumerHandle, portName});
    }
  }

  for (const auto& [consumerHandle, portName] : gathererBindings) {
    ABSL_VLOG(1) << "sidecar start gather thread consumer_handle="
                 << secretFingerprint(consumerHandle) << " port=" << portName;
    activePumpLoopCount_.fetch_add(1);
    gatherThreads_.push_back(startGuardedThread(
        absl::StrCat("gather:", secretFingerprint(consumerHandle)),
        [this, consumerHandle, portName]() {
          _runGatherLoop(consumerHandle, portName);
        }));
  }
}

void SidecarRuntime::_startHeartbeatThread() {
  if (heartbeatReporter_ == nullptr) {
    return;
  }
  heartbeatThread_ = startGuardedThread(
      "heartbeat",
      [this]() { _runHeartbeatLoop(); });
}

void SidecarRuntime::_runConsumerLoop(std::string consumerHandle) {
  // The count is incremented by _startConsumerThreads on the control thread so
  // shutdown never observes a pump loop that has not started counting yet.
  const absl::Cleanup pumpLoopCounterGuard = [this]() {
    activePumpLoopCount_.fetch_sub(1);
  };
  const int64_t errorBackoffMillis = std::max<int64_t>(options_.dequeueBackoffMillis, 0);
  PumpBackoff pumpBackoff(_pumpBackoffPolicy());
  DeliveryPump* deliveryPump = _deliveryPumpForConsumer(consumerHandle);
  if (deliveryPump == nullptr) {
    ABSL_LOG(ERROR) << "sidecar consumer loop missing pump consumer_handle="
                    << secretFingerprint(consumerHandle);
    return;
  }
  DeliveryBuffer* deliveryBuffer = _deliveryBufferForConsumer(consumerHandle);
  try {
    while (!stopRequested_.load()) {
      if (!_releaseAndWaitWhileOperatorAway(consumerHandle, deliveryBuffer)) {
        break;
      }
      _waitAfterDiscard(consumerHandle, deliveryBuffer, errorBackoffMillis);
      if (stopRequested_.load()) {
        break;
      }
      // Sidecar design §8.4: an ordinary port waits here (and in the pump's
      // own wait for room) while the operator holds its delivery. When the
      // operator goes away the stream reset releases that delivery, which
      // frees the room; the loop must not dequeue it again for nobody.
      if (_isOperatorAway()) {
        continue;
      }
      const auto pollStart = _pumpNow();
      const absl::Status status = [&]() -> absl::Status {
        try {
          return folly::coro::blockingWait(
              deliveryPump->co_pumpConsumerWithRetry(
                  consumerHandle,
                  options_.dequeueMaxAttempts));
        } catch (const std::exception& ex) {
          return absl::InternalError(
              absl::StrCat("consumer pump exception: ", ex.what()));
        } catch (...) {
          return absl::InternalError("consumer pump threw non-std exception");
        }
      }();
      const auto pollElapsed =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              _pumpNow() - pollStart);
      ABSL_VLOG(1) << "sidecar consumer loop pump status consumer_handle="
                   << secretFingerprint(consumerHandle)
                   << " status=" << status;
      if (isDequeueHeld(status)) {
        // The operator went away while the pump waited; the loop parks.
        continue;
      }
      if (!status.ok() && !isExpectedPumpLoopStatus(status)) {
        ABSL_LOG(WARNING)
            << "consumer pump failed consumer_handle=" << secretFingerprint(consumerHandle)
            << " status=" << status;
      }
      _refreshHasWork();
      if (stopRequested_.load()) {
        break;
      }
      const PumpBackoffDecision decision =
          pumpBackoff.recordPoll(status, pollElapsed);
      if (decision.delay.count() > 0) {
        ABSL_VLOG(1) << "sidecar consumer loop backoff consumer_handle="
                     << secretFingerprint(consumerHandle)
                     << " status=" << status
                     << " poll_elapsed_ms=" << pollElapsed.count()
                     << " backoff_ms=" << decision.delay.count();
      }
      _pumpWait(decision);
    }
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "sidecar consumer loop fatal exception consumer_handle="
                    << secretFingerprint(consumerHandle) << " error=" << ex.what();
  } catch (...) {
    ABSL_LOG(ERROR) << "sidecar consumer loop threw non-std exception "
                    << "consumer_handle=" << secretFingerprint(consumerHandle);
  }
}

void SidecarRuntime::_waitAfterDiscard(
    const std::string& consumerHandle,
    DeliveryBuffer* deliveryBuffer,
    const int64_t errorBackoffMillis) {
  // A discard marks the delivery completed, so the pump would dequeue again
  // at once. Wait for the buffer to have room here (idle, except on a
  // SERVICE port), so a discard of a delivery in flight is seen before the
  // next dequeue.
  if (deliveryBuffer != nullptr) {
    try {
      const absl::Status idleStatus =
          folly::coro::blockingWait(deliveryBuffer->co_waitForRoom());
      if (!idleStatus.ok()) {
        // The pump waits for idle too and returns the same status.
        return;
      }
    } catch (const std::exception& ex) {
      ABSL_LOG(WARNING) << "sidecar consumer loop idle wait exception"
                        << " consumer_handle=" << secretFingerprint(consumerHandle)
                        << " error=" << ex.what();
      return;
    }
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (consumersWithDiscard_.erase(consumerHandle) == 0) {
      return;
    }
  }
  if (errorBackoffMillis <= 0) {
    return;
  }
  ABSL_VLOG(1) << "sidecar consumer loop discard backoff consumer_handle="
               << secretFingerprint(consumerHandle) << " backoff_ms=" << errorBackoffMillis;
  std::this_thread::sleep_for(std::chrono::milliseconds(errorBackoffMillis));
}

size_t SidecarRuntime::_heldGatherCount(const std::string& consumerHandle) const {
  std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
  size_t held = 0;
  for (const PendingGather& pending : pendingGatherDeliveries_) {
    if (pending.consumerHandle == consumerHandle) {
      ++held;
    }
  }
  const auto handedOut = handedOutGathersByConsumer_.find(consumerHandle);
  if (handedOut != handedOutGathersByConsumer_.end()) {
    for (const auto& [messageId, count] : handedOut->second) {
      (void)messageId;
      held += count;
    }
  }
  return held;
}

void SidecarRuntime::_completeHandedOutGather(
    const std::string& consumerHandle,
    const std::string& messageId) {
  std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
  const auto consumerIt = handedOutGathersByConsumer_.find(consumerHandle);
  if (consumerIt == handedOutGathersByConsumer_.end()) {
    return;
  }
  const auto messageIt = consumerIt->second.find(messageId);
  if (messageIt == consumerIt->second.end()) {
    return;
  }
  if (--messageIt->second == 0) {
    consumerIt->second.erase(messageIt);
  }
  if (consumerIt->second.empty()) {
    handedOutGathersByConsumer_.erase(consumerIt);
  }
}

void SidecarRuntime::_runGatherLoop(
    std::string consumerHandle,
    std::string portName) {
  // The count is incremented by _startGatherThreads on the control thread so
  // shutdown never observes a pump loop that has not started counting yet.
  const absl::Cleanup pumpLoopCounterGuard = [this]() {
    activePumpLoopCount_.fetch_sub(1);
  };
  PumpBackoff pumpBackoff(_pumpBackoffPolicy());
  if (gatherDataPlaneSession_ == nullptr) {
    ABSL_LOG(ERROR) << "sidecar gather loop missing dataplane session"
                    << " consumer_handle=" << secretFingerprint(consumerHandle);
    return;
  }
  // After the gather stream reconnects, releases what the old stream may have
  // stranded (a hand-out whose reply was lost), as the delivery pumps do,
  // and only while the sidecar holds none of this consumer's gathers.
  GatherPump gatherPump(
      consumerHandle,
      gatherDataPlaneSession_.get(),
      _ackRouterForConsumer(consumerHandle),
      _deliveryBufferForConsumer(consumerHandle),
      [this, consumerHandle]() { return _heldGatherCount(consumerHandle); });
  uint64_t reportedReleased = 0;
  uint64_t reportedDeferred = 0;
  try {
    while (!stopRequested_.load()) {
      // Sidecar design §8.4: no gathering while the operator is away.
      if (!_waitWhileOperatorAway()) {
        break;
      }
      const auto pollStart = _pumpNow();
      const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> gatherStatus =
          [&]() -> absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> {
        try {
          return folly::coro::blockingWait(gatherPump.co_gatherOnce());
        } catch (const std::exception& ex) {
          return absl::InternalError(
              absl::StrCat("gather dequeue exception: ", ex.what()));
        } catch (...) {
          return absl::InternalError(
              "gather dequeue threw non-std exception");
        }
      }();
      {
        const uint64_t released = gatherPump.reconnectReleaseCount();
        const uint64_t deferred = gatherPump.reconnectReleaseDeferredCount();
        gatherReconnectReleaseCount_.fetch_add(released - reportedReleased);
        gatherReconnectReleaseDeferredCount_.fetch_add(deferred - reportedDeferred);
        reportedReleased = released;
        reportedDeferred = deferred;
      }
      const auto pollElapsed =
          std::chrono::duration_cast<std::chrono::milliseconds>(
              _pumpNow() - pollStart);
      // A gather that was parked when the operator went away is released at
      // once, not held for an operator that is not there.
      const bool operatorAway = gatherStatus.ok() && _isOperatorAway();
      if (operatorAway) {
        const absl::Status nackStatus = runAckRouting(
            gatherDataPlaneSession_->co_nack(
                consumerHandle, gatherStatus->gather_message_id()),
            "away gather nack");
        ABSL_LOG(INFO) << "sidecar released a gather delivery received while"
                       << " the operator is away consumer_handle="
                       << secretFingerprint(consumerHandle)
                       << " port=" << portName << " gather_message_id="
                       << gatherStatus->gather_message_id()
                       << " status=" << nackStatus;
      } else if (gatherStatus.ok()) {
        const absl::StatusOr<DeliverRequest> delivery =
            _toGatherDeliverRequest(portName, *gatherStatus);
        if (!delivery.ok()) {
          ABSL_LOG(WARNING) << "sidecar gather delivery decode failed"
                            << " consumer_handle=" << secretFingerprint(consumerHandle)
                            << " port=" << portName
                            << " gather_message_id="
                            << gatherStatus->gather_message_id()
                            << " status=" << delivery.status();
          try {
            const absl::Status nackStatus = folly::coro::blockingWait(
                gatherDataPlaneSession_->co_nack(
                    consumerHandle, gatherStatus->gather_message_id()));
            if (!nackStatus.ok()) {
              ABSL_LOG(WARNING)
                  << "sidecar gather delivery decode nack failed"
                  << " consumer_handle=" << secretFingerprint(consumerHandle)
                  << " port=" << portName
                  << " gather_message_id="
                  << gatherStatus->gather_message_id()
                  << " status=" << nackStatus;
            }
          } catch (const std::exception& ex) {
            ABSL_LOG(ERROR)
                << "sidecar gather delivery decode nack exception"
                << " consumer_handle=" << secretFingerprint(consumerHandle)
                << " port=" << portName
                << " gather_message_id="
                << gatherStatus->gather_message_id()
                << " error=" << ex.what();
          } catch (...) {
            ABSL_LOG(ERROR)
                << "sidecar gather delivery decode nack non-std exception"
                << " consumer_handle=" << secretFingerprint(consumerHandle)
                << " port=" << portName
                << " gather_message_id="
                << gatherStatus->gather_message_id();
          }
        } else {
          ABSL_VLOG(1) << "sidecar gather delivery received consumer_handle="
                       << secretFingerprint(consumerHandle) << " port=" << portName
                       << " gather_message_id=" << delivery->message_id()
                       << " request_id=" << delivery->message_id()
                       << " master_trace_id="
                       << (delivery->has_message_context()
                               ? delivery->message_context().trace_id()
                               : "")
                       << " subport_count="
                       << delivery->gather_payload().subport_payloads_size();
          {
            std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
            pendingGatherDeliveries_.push_back(
                PendingGather{.consumerHandle = consumerHandle, .delivery = *delivery});
          }
          _refreshHasWork();
        }
      } else {
        ABSL_VLOG(1) << "sidecar gather loop status consumer_handle="
                     << secretFingerprint(consumerHandle) << " port=" << portName
                     << " status=" << gatherStatus.status();
      }
      if (stopRequested_.load()) {
        break;
      }
      const PumpBackoffDecision decision =
          pumpBackoff.recordPoll(gatherStatus.status(), pollElapsed);
      if (decision.delay.count() > 0) {
        ABSL_VLOG(1) << "sidecar gather loop backoff consumer_handle="
                     << secretFingerprint(consumerHandle) << " port=" << portName
                     << " status=" << gatherStatus.status()
                     << " poll_elapsed_ms=" << pollElapsed.count()
                     << " backoff_ms=" << decision.delay.count();
      }
      _pumpWait(decision);
    }
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "sidecar gather loop fatal exception consumer_handle="
                    << secretFingerprint(consumerHandle) << " error=" << ex.what();
  } catch (...) {
    ABSL_LOG(ERROR) << "sidecar gather loop threw non-std exception"
                    << " consumer_handle=" << secretFingerprint(consumerHandle);
  }
}

std::chrono::steady_clock::time_point SidecarRuntime::_pumpNow() const {
  if (options_.pumpClock) {
    return options_.pumpClock();
  }
  return std::chrono::steady_clock::now();
}

void SidecarRuntime::_pumpWait(const PumpBackoffDecision& decision) const {
  if (options_.pumpWait) {
    options_.pumpWait(decision);
    return;
  }
  if (decision.delay.count() > 0) {
    std::this_thread::sleep_for(decision.delay);
  }
}

PumpBackoffPolicy SidecarRuntime::_pumpBackoffPolicy() const {
  PumpBackoffPolicy policy;
  policy.cap = std::chrono::milliseconds(
      std::max<int64_t>(options_.dequeueBackoffMillis, 0));
  return policy;
}

absl::StatusOr<DeliverRequest> SidecarRuntime::_toGatherDeliverRequest(
    const std::string& portName,
    const substrate::OpNetSubstrateGatherDelivery& gatherDelivery) {
  if (portName.empty()) {
    return absl::InvalidArgumentError("gather delivery port must not be empty");
  }
  const absl::Status messageIdStatus =
      state_machine::validateUuidField("message_id", gatherDelivery.gather_message_id());
  if (!messageIdStatus.ok()) {
    return messageIdStatus;
  }

  DeliverRequest delivery;
  delivery.set_port(portName);
  delivery.set_message_id(gatherDelivery.gather_message_id());

  ::lumecode::lumeflow::runtime::v1::MessageContext masterMessageContext;
  bool hasMasterMessageContext = false;
  ::lumecode::lumeflow::runtime::v1::OpNetMessage opnetMasterEnvelope;
  const bool parsedMasterEnvelope =
      opnetMasterEnvelope.ParseFromString(gatherDelivery.master_message_context().payload()) &&
      opnetMasterEnvelope.has_message_context();
  if (parsedMasterEnvelope) {
    masterMessageContext.CopyFrom(opnetMasterEnvelope.message_context());
    hasMasterMessageContext = true;
  }
  if (gatherDelivery.master_message_context().has_trace_id() &&
      (!hasMasterMessageContext || masterMessageContext.trace_id().empty())) {
    masterMessageContext.set_trace_id(gatherDelivery.master_message_context().trace_id());
    hasMasterMessageContext = true;
  }

  if (hasMasterMessageContext) {
    delivery.mutable_message_context()->CopyFrom(masterMessageContext);
    delivery.mutable_gather_payload()->mutable_master_message_context()->CopyFrom(
        masterMessageContext);
  }

  uint64_t groupedPayloadBytes = 0;
  for (const substrate::OpNetSubstrateGatheredSubportMessage& subportMessage :
       gatherDelivery.subport_messages()) {
    if (subportMessage.subport_name().empty()) {
      return absl::InvalidArgumentError(
          "gather delivery subport_name must not be empty");
    }
    ::google::protobuf::Any payload;
    ::lumecode::lumeflow::runtime::v1::OpNetMessage opnetSubportEnvelope;
    const bool parsedSubportEnvelope =
        opnetSubportEnvelope.ParseFromString(subportMessage.message().payload()) &&
        opnetSubportEnvelope.has_payload_type() &&
        !opnetSubportEnvelope.payload_type().type_url().empty();
    if (parsedSubportEnvelope) {
      payload.set_type_url(opnetSubportEnvelope.payload_type().type_url());
      payload.set_value(opnetSubportEnvelope.payload());
    } else if (!payload.ParseFromString(subportMessage.message().payload())) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "gather delivery payload must be OpNetMessage envelope or Any "
              "for subport_name=",
              subportMessage.subport_name()));
    }
    (*delivery.mutable_gather_payload()->mutable_subport_payloads())[
        subportMessage.subport_name()]
        .CopyFrom(payload);
    groupedPayloadBytes += payload.value().size();
  }

  if (delivery.gather_payload().subport_payloads().empty()) {
    return absl::InvalidArgumentError(
        "gather delivery subport payload map must not be empty");
  }
  _recordGatherDeliveryTelemetry(
      groupedPayloadBytes,
      static_cast<uint64_t>(delivery.gather_payload().subport_payloads_size()));
  return delivery;
}

void SidecarRuntime::_runHeartbeatLoop() {
  try {
    while (!stopRequested_.load()) {
      const absl::Status status = heartbeatReporter_->runIterations(1);
      _refreshReadinessFromUpstream();
      if (!status.ok()) {
        ABSL_LOG(WARNING) << "heartbeat iteration failed status=" << status;
        std::this_thread::sleep_for(
            std::chrono::milliseconds(kHeartbeatLoopErrorBackoffMillis));
      }
    }
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "sidecar heartbeat loop exception: " << ex.what();
  } catch (...) {
    ABSL_LOG(ERROR) << "sidecar heartbeat loop threw non-std exception";
  }
}

HeartbeatOperatorStatus SidecarRuntime::_buildHeartbeatOperatorStatus(
    const ResponsivenessSnapshot& responsiveness) const {
  HeartbeatOperatorStatus status;
  if (responsiveness.state == ResponsivenessState::kNotResponsive) {
    status.statusCode =
        static_cast<int32_t>(::lumecode::lumeflow::runtime::v1::OperatorStatus::NOT_RESPONSIVE);
  } else if (responsiveness.state == ResponsivenessState::kRunning) {
    status.statusCode =
        static_cast<int32_t>(::lumecode::lumeflow::runtime::v1::OperatorStatus::RUNNING);
  } else {
    status.statusCode =
        static_cast<int32_t>(::lumecode::lumeflow::runtime::v1::OperatorStatus::NOT_STARTED);
  }
  status.message = responsiveness.message;
  return status;
}

void SidecarRuntime::_refreshHasWork() {
  if (responsivenessTracker_ == nullptr) {
    return;
  }
  bool hasWork = false;
  {
    std::lock_guard<std::mutex> lock(gatherDeliveryMutex_);
    if (!pendingGatherDeliveries_.empty()) {
      hasWork = true;
    }
  }
  if (hasWork) {
    responsivenessTracker_->setHasWork(true);
    return;
  }
  if (config_.enablePortParallelism) {
    for (const auto& [consumerHandle, deliveryBuffer] : perConsumerDeliveryBuffers_) {
      (void)consumerHandle;
      if (deliveryBuffer != nullptr &&
          (deliveryBuffer->queuedSize() > 0 || deliveryBuffer->inFlightSize() > 0)) {
        hasWork = true;
        break;
      }
    }
  } else if (deliveryBuffer_ != nullptr) {
    hasWork = deliveryBuffer_->queuedSize() > 0 || deliveryBuffer_->inFlightSize() > 0;
  }
  responsivenessTracker_->setHasWork(hasWork);
}

DeliveryBuffer* SidecarRuntime::_deliveryBufferForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = deliveryBufferByConsumer_.find(std::string(consumerHandle));
  if (it == deliveryBufferByConsumer_.end()) {
    return nullptr;
  }
  return it->second;
}

DeliveryPump* SidecarRuntime::_deliveryPumpForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = deliveryPumpByConsumer_.find(std::string(consumerHandle));
  if (it == deliveryPumpByConsumer_.end()) {
    return nullptr;
  }
  return it->second;
}

AckRouter* SidecarRuntime::_ackRouterForConsumer(
    const absl::string_view consumerHandle) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = ackRouterByConsumer_.find(std::string(consumerHandle));
  if (it == ackRouterByConsumer_.end()) {
    return nullptr;
  }
  return it->second;
}

std::vector<std::string> SidecarRuntime::_dispatchOrderSnapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return consumerHandles_;
}

void SidecarRuntime::_recordScatterPublishAttempt(const bool success) {
  scatterPublishAttemptCount_.fetch_add(1);
  if (success) {
    scatterPublishSuccessCount_.fetch_add(1);
  } else {
    scatterPublishFailureCount_.fetch_add(1);
  }
}

void SidecarRuntime::_recordGatherDeliveryTelemetry(
    const uint64_t groupedPayloadBytes,
    const uint64_t groupedSubportCardinality) {
  gatherDeliveryReceiveCount_.fetch_add(1);
  groupedPayloadBytesTotal_.fetch_add(groupedPayloadBytes);
  groupedSubportCardinalityTotal_.fetch_add(groupedSubportCardinality);
  _updateMaxAtomic(groupedPayloadBytesMax_, groupedPayloadBytes);
  _updateMaxAtomic(groupedSubportCardinalityMax_, groupedSubportCardinality);
}

void SidecarRuntime::_recordGatherAckTelemetry(const bool isAck) {
  if (isAck) {
    gatherAckCount_.fetch_add(1);
  } else {
    gatherNackCount_.fetch_add(1);
  }
}

void SidecarRuntime::_updateMaxAtomic(
    std::atomic<uint64_t>& maxCounter,
    const uint64_t candidate) {
  uint64_t current = maxCounter.load();
  while (current < candidate &&
         !maxCounter.compare_exchange_weak(current, candidate)) {
  }
}

absl::Status SidecarRuntime::_validateOptions(
    const SidecarRuntimeOptions& options) {
  if (options.bridgeProducerPortName.empty()) {
    return absl::InvalidArgumentError("bridgeProducerPortName must not be empty");
  }
  if (options.bridgeProducerCacheMaxEntries == 0) {
    return absl::InvalidArgumentError(
        "bridgeProducerCacheMaxEntries must be > 0");
  }
  if (options.dequeueMaxAttempts <= 0) {
    return absl::InvalidArgumentError("dequeueMaxAttempts must be > 0");
  }
  if (options.dequeueBackoffMillis < 0) {
    return absl::InvalidArgumentError("dequeueBackoffMillis must be >= 0");
  }
  if (options.nonResponsiveTimeoutMillis <= 0) {
    return absl::InvalidArgumentError("nonResponsiveTimeoutMillis must be > 0");
  }
  return absl::OkStatus();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
