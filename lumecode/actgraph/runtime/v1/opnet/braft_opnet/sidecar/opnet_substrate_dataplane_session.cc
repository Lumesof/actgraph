#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"

#include <cstdint>
#include <chrono>
#include <exception>
#include <functional>
#include <memory>
#include <string>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

class SubstrateNodeStreamClientAdapter final
    : public ISubstrateDataPlaneStreamClient {
 public:
  explicit SubstrateNodeStreamClientAdapter(
      std::string target,
      const int32_t maxRedirectAttempts,
      std::string caCertPath,
      substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy)
      : client_(
            std::move(target),
            maxRedirectAttempts,
            std::move(caCertPath),
            std::move(retryPolicy)) {}

  folly::coro::Task<absl::Status> co_start() override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_start();
  }

  folly::coro::Task<void> co_shutdown() override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return;
    }
    co_return co_await (*streamClient)->co_shutdown();
  }

  void cancelInFlightRequests() override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      return;
    }
    (*streamClient)->cancelInFlightRequests();
  }

  uint64_t reconnectGeneration() const override {
    const std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
        streamClient = client_.getAsyncStreamClient().lock();
    if (streamClient == nullptr) {
      return 0;
    }
    return streamClient->reconnectGeneration();
  }

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_enqueue(
        connectionId, message, requestId);
  }

  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_dequeue(
        connectionId,
        requestId,
        sendOnlyOnGeneration);
  }

  folly::coro::Task<absl::Status> co_scatter(
      const std::string& scattererHandle,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      const int64_t timeoutMillisOverride,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_scatter(
        scattererHandle,
        subportMessages,
        masterMessageContext,
        timeoutMillisOverride,
        requestId);
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>> co_gather(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<uint64_t> sendOnlyOnGeneration) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_gather(
        connectionId, requestId, sendOnlyOnGeneration);
  }

  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_ack(
        connectionId, messageId, requestId);
  }

  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_extendAck(
        connectionId, messageId, requestId);
  }

  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_nack(
        connectionId, messageId, requestId);
  }

  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId,
      const std::optional<std::chrono::steady_clock::time_point> deadline)
      override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    co_return co_await (*streamClient)->co_nackAll(
        connectionId, requestId, deadline);
  }

  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    using Request = substrate::OpNetSubstrateDataPlaneRequest;
    switch (operation.operation_case()) {
      case Request::kCreatePromise:
        co_return co_await (*streamClient)->co_promiseOperation(
            "create_promise", operation.create_promise(), requestId);
      case Request::kFulfillPromise:
        co_return co_await (*streamClient)->co_promiseOperation(
            "fulfill_promise", operation.fulfill_promise(), requestId);
      case Request::kFailPromise:
        co_return co_await (*streamClient)->co_promiseOperation(
            "fail_promise", operation.fail_promise(), requestId);
      case Request::kCancelFuture:
        co_return co_await (*streamClient)->co_promiseOperation(
            "cancel_future", operation.cancel_future(), requestId);
      case Request::kRetireFuture:
        co_return co_await (*streamClient)->co_promiseOperation(
            "retire_future", operation.retire_future(), requestId);
      case Request::kResolvePromiseNode:
        co_return co_await (*streamClient)->co_promiseOperation(
            "resolve_promise_node", operation.resolve_promise_node(), requestId);
      case Request::kAwaitFuture:
        co_return co_await (*streamClient)->co_promiseOperation(
            "await_future", operation.await_future(), requestId);
      case Request::kCreateCall:
        co_return co_await (*streamClient)->co_promiseOperation(
            "create_call", operation.create_call(), requestId);
      default:
        co_return absl::InvalidArgumentError(
            "operation is not a Promise operation");
    }
  }

  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
  co_kvOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) override {
    const absl::StatusOr<
        std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
        streamClient = _streamClient();
    if (!streamClient.ok()) {
      co_return streamClient.status();
    }
    using Request = substrate::OpNetSubstrateDataPlaneRequest;
    switch (operation.operation_case()) {
      case Request::kKvGet:
        co_return co_await (*streamClient)->co_kvOperation(
            "kv_get", operation.kv_get(), requestId);
      case Request::kKvCreateIfAbsent:
        co_return co_await (*streamClient)->co_kvOperation(
            "kv_create_if_absent", operation.kv_create_if_absent(), requestId);
      case Request::kKvCompareAndSet:
        co_return co_await (*streamClient)->co_kvOperation(
            "kv_compare_and_set", operation.kv_compare_and_set(), requestId);
      case Request::kKvDelete:
        co_return co_await (*streamClient)->co_kvOperation(
            "kv_delete", operation.kv_delete(), requestId);
      case Request::kKvList:
        co_return co_await (*streamClient)->co_kvOperation(
            "kv_list", operation.kv_list(), requestId);
      default:
        co_return absl::InvalidArgumentError("operation is not a KV operation");
    }
  }

 private:
  absl::StatusOr<
      std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>>
  _streamClient() {
    std::weak_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
        weakStreamClient = client_.getAsyncStreamClient();
    std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
        streamClient = weakStreamClient.lock();
    if (streamClient == nullptr) {
      return absl::FailedPreconditionError(
          "sidecar substrate stream client unavailable");
    }
    return streamClient;
  }

  substrate::OpNetSubstrateNodeClient client_;
};

absl::Status validateConnectionId(const std::string& connectionId) {
  return state_machine::validateUuidField("connection_id", connectionId);
}

absl::Status validateMessageId(const std::string& messageId) {
  return state_machine::validateUuidField("message_id", messageId);
}

absl::Status validateScatterGatherHandle(
    const absl::string_view fieldName,
    const absl::string_view handle) {
  return state_machine::validateUuidField(fieldName, handle);
}

}  // namespace

std::shared_ptr<ISubstrateDataPlaneStreamClient> makeSubstrateDataPlaneStreamClient(
    const std::string& target,
    const std::string& caCertPath,
    const int32_t maxRedirectAttempts,
    substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy) {
  return std::make_shared<SubstrateNodeStreamClientAdapter>(
      target, maxRedirectAttempts, caCertPath, std::move(retryPolicy));
}

OpNetSubstrateDataPlaneSession::OpNetSubstrateDataPlaneSession(
    std::string bootstrapTarget,
    std::string caCertPath,
    StreamClientFactory streamClientFactory,
    const int32_t maxRedirectAttempts,
    substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy)
    : bootstrapTarget_(std::move(bootstrapTarget)),
      currentTarget_(bootstrapTarget_),
      caCertPath_(std::move(caCertPath)) {
  const absl::StatusOr<std::vector<std::string>> canonicalBootstrapTargets =
      substrate::canonicalizeTargetList(bootstrapTarget_);
  if (!canonicalBootstrapTargets.ok()) {
    ABSL_LOG(FATAL) << "invalid substrate bootstrap targets: "
                    << bootstrapTarget_
                    << " status=" << canonicalBootstrapTargets.status();
  }
  bootstrapTarget_ = absl::StrJoin(*canonicalBootstrapTargets, ",");
  currentTarget_ = bootstrapTarget_;
  maxRedirectAttempts_ = maxRedirectAttempts;
  if (maxRedirectAttempts_ <= 0) {
    ABSL_LOG(FATAL) << "maxRedirectAttempts must be > 0, got "
                    << maxRedirectAttempts_;
  }

  if (streamClientFactory == nullptr) {
    streamClientFactory_ =
        [maxRedirectAttempts = maxRedirectAttempts_,
         retryPolicy = std::move(retryPolicy)](
            const std::string& target,
            const std::string& caCertPath)
            -> std::shared_ptr<ISubstrateDataPlaneStreamClient> {
      return makeSubstrateDataPlaneStreamClient(
          target, caCertPath, maxRedirectAttempts, retryPolicy);
    };
  } else {
    streamClientFactory_ = std::move(streamClientFactory);
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_start() {
  try {
    std::string target;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      target = currentTarget_;
    }
    ABSL_VLOG(1) << "dataplane session start target=" << target;
    co_return co_await _co_ensureStarted();
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "dataplane session start exception: " << ex.what();
    co_return absl::InternalError(
        absl::StrCat("dataplane session start exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "dataplane session start threw non-std exception";
    co_return absl::InternalError(
        "dataplane session start threw non-std exception");
  }
}

folly::coro::Task<void> OpNetSubstrateDataPlaneSession::co_shutdown() {
  try {
    std::shared_ptr<ISubstrateDataPlaneStreamClient> client;
    std::string target;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      // Set before the client is taken, so no operation creates a client
      // after this point and none finds the old one gone without knowing why.
      closed_ = true;
      client = std::move(streamClient_);
      target = currentTarget_;
      inFlightByRequestId_.clear();
    }
    if (client != nullptr) {
      ABSL_VLOG(1) << "dataplane session shutdown begin target=" << target;
      co_await client->co_shutdown();
    }
    ABSL_VLOG(1) << "dataplane session shutdown completed";
    co_return;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "dataplane session shutdown exception: " << ex.what();
    co_return;
  } catch (...) {
    ABSL_LOG(ERROR) << "dataplane session shutdown threw non-std exception";
    co_return;
  }
}

void OpNetSubstrateDataPlaneSession::cancelLongPolls() {
  std::shared_ptr<ISubstrateDataPlaneStreamClient> client;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    longPollsCancelled_.store(true);
    client = streamClient_;
  }
  if (client != nullptr) {
    client->cancelInFlightRequests();
  }
  ABSL_VLOG(1) << "dataplane session long polls cancelled"
               << " has_client=" << (client != nullptr);
}

uint64_t OpNetSubstrateDataPlaneSession::streamReconnectGeneration() const {
  const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
      _streamClientSnapshot();
  if (client == nullptr) {
    return 0;
  }
  return client->reconnectGeneration();
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_enqueue(
    const std::string& connectionId,
    const state_machine::QueueMessage& message) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }
  const absl::Status messageStatus = validateMessageId(message.message_id());
  if (!messageStatus.ok()) {
    co_return messageStatus;
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane enqueue start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << message.message_id();
    _markInFlight(requestId, "enqueue");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane enqueue start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::Status status =
        co_await client->co_enqueue(connectionId, message, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane enqueue completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << message.message_id()
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane enqueue exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane enqueue exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane enqueue threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        "dataplane enqueue threw non-std exception");
  }
}

folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>>
OpNetSubstrateDataPlaneSession::co_dequeue(
    const std::string& connectionId,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }
  if (longPollsCancelled_.load()) {
    ABSL_VLOG(1) << "dataplane dequeue refused: long polls cancelled"
                 << " connection_id=" << common::secretFingerprint(connectionId);
    co_return absl::CancelledError("dataplane long polls cancelled");
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane dequeue start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId);
    _markInFlight(requestId, "dequeue");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane dequeue start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::StatusOr<state_machine::QueueMessage> result =
        co_await client->co_dequeue(
            connectionId,
            requestId,
            sendOnlyOnGeneration);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    if (result.ok()) {
      ABSL_VLOG(1) << "dataplane dequeue completed request_id=" << requestId
                   << " connection_id=" << common::secretFingerprint(connectionId)
                   << " message_id=" << result->message_id()
                   << " status=OK"
                   << " elapsed_ms=" << elapsedMs;
    } else {
      ABSL_VLOG(1) << "dataplane dequeue completed request_id=" << requestId
                   << " connection_id=" << common::secretFingerprint(connectionId)
                   << " status=" << result.status()
                   << " elapsed_ms=" << elapsedMs;
    }

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return result;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane dequeue exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane dequeue exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane dequeue threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        "dataplane dequeue threw non-std exception");
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_scatter(
    const std::string& connectionId,
    const google::protobuf::RepeatedPtrField<
        substrate::OpNetSubstrateScatterSubportMessage>&
        subportMessages,
    const state_machine::QueueMessage& masterMessageContext,
    const int64_t timeoutMillisOverride) {
  const absl::Status connectionIdStatus =
      validateScatterGatherHandle("connection_id", connectionId);
  if (!connectionIdStatus.ok()) {
    co_return connectionIdStatus;
  }
  if (subportMessages.empty()) {
    co_return absl::InvalidArgumentError("scatter subport_messages must not be empty");
  }
  const absl::Status masterMessageIdStatus =
      validateMessageId(masterMessageContext.message_id());
  if (!masterMessageIdStatus.ok()) {
    co_return masterMessageIdStatus;
  }
  for (const substrate::OpNetSubstrateScatterSubportMessage& subportMessage :
       subportMessages) {
    if (subportMessage.subport_name().empty()) {
      co_return absl::InvalidArgumentError(
          "scatter subport_name must not be empty");
    }
    const absl::Status childMessageIdStatus =
        validateMessageId(subportMessage.message().message_id());
    if (!childMessageIdStatus.ok()) {
      co_return childMessageIdStatus;
    }
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane scatter start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " subport_count=" << subportMessages.size()
                 << " timeout_override_ms=" << timeoutMillisOverride;
    _markInFlight(requestId, "scatter");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane scatter start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    const absl::Status status = co_await client->co_scatter(
        connectionId,
        subportMessages,
        masterMessageContext,
        timeoutMillisOverride,
        requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane scatter completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " subport_count=" << subportMessages.size()
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane scatter exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane scatter exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane scatter threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError("dataplane scatter threw non-std exception");
  }
}

folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
OpNetSubstrateDataPlaneSession::co_gather(
    const std::string& connectionId,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  const absl::Status connectionIdStatus =
      state_machine::validateUuidField("connection_id", connectionId);
  if (!connectionIdStatus.ok()) {
    co_return connectionIdStatus;
  }
  if (longPollsCancelled_.load()) {
    ABSL_VLOG(1) << "dataplane gather refused: long polls cancelled"
                 << " connection_id=" << common::secretFingerprint(connectionId);
    co_return absl::CancelledError("dataplane long polls cancelled");
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane gather start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId);
    _markInFlight(requestId, "gather");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane gather start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    const absl::StatusOr<substrate::OpNetSubstrateGatherDelivery> result =
        co_await client->co_gather(connectionId, requestId, sendOnlyOnGeneration);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    if (result.ok()) {
      ABSL_VLOG(1) << "dataplane gather completed request_id=" << requestId
                   << " connection_id=" << common::secretFingerprint(connectionId)
                   << " gather_message_id=" << result->gather_message_id()
                   << " subport_count=" << result->subport_messages_size()
                   << " elapsed_ms=" << elapsedMs;
    } else {
      ABSL_VLOG(1) << "dataplane gather completed request_id=" << requestId
                   << " connection_id=" << common::secretFingerprint(connectionId)
                   << " status=" << result.status()
                   << " elapsed_ms=" << elapsedMs;
    }

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return result;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane gather exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane gather exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane gather threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError("dataplane gather threw non-std exception");
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_ack(
    const std::string& connectionId,
    const std::string& messageId) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }
  const absl::Status messageStatus = validateMessageId(messageId);
  if (!messageStatus.ok()) {
    co_return messageStatus;
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane ack start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId;
    _markInFlight(requestId, "ack");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane ack start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::Status status =
        co_await client->co_ack(connectionId, messageId, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane ack completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane ack exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane ack exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane ack threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError("dataplane ack threw non-std exception");
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_extendAck(
    const std::string& connectionId,
    const std::string& messageId) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }
  const absl::Status messageStatus = validateMessageId(messageId);
  if (!messageStatus.ok()) {
    co_return messageStatus;
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane extend_ack start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId;
    _markInFlight(requestId, "extend_ack");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane extend_ack start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::Status status =
        co_await client->co_extendAck(connectionId, messageId, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane extend_ack completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane extend_ack exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane extend_ack exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane extend_ack threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError("dataplane extend_ack threw non-std exception");
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_nack(
    const std::string& connectionId,
    const std::string& messageId) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }
  const absl::Status messageStatus = validateMessageId(messageId);
  if (!messageStatus.ok()) {
    co_return messageStatus;
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane nack start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId;
    _markInFlight(requestId, "nack");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane nack start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::Status status =
        co_await client->co_nack(connectionId, messageId, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane nack completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane nack exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane nack exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane nack threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError("dataplane nack threw non-std exception");
  }
}

folly::coro::Task<absl::Status> OpNetSubstrateDataPlaneSession::co_nackAll(
    const std::string& connectionId,
    const std::optional<std::chrono::steady_clock::time_point> deadline) {
  const absl::Status connectionStatus = validateConnectionId(connectionId);
  if (!connectionStatus.ok()) {
    co_return connectionStatus;
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane nack_all start request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId);
    _markInFlight(requestId, "nack_all");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane nack_all start failed request_id="
                   << requestId << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::Status status =
        co_await client->co_nackAll(connectionId, requestId, deadline);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane nack_all completed request_id=" << requestId
                 << " connection_id=" << common::secretFingerprint(connectionId)
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return status;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane nack_all exception request_id="
                    << requestId << " error=" << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane nack_all exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane nack_all threw non-std exception request_id="
                    << requestId << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        "dataplane nack_all threw non-std exception");
  }
}

folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateDataPlaneSession::co_promiseOperation(
    const substrate::OpNetSubstrateDataPlaneRequest& operation) {
  using Request = substrate::OpNetSubstrateDataPlaneRequest;
  switch (operation.operation_case()) {
    case Request::kCreatePromise:
    case Request::kFulfillPromise:
    case Request::kFailPromise:
    case Request::kCancelFuture:
    case Request::kRetireFuture:
    case Request::kResolvePromiseNode:
    case Request::kAwaitFuture:
    case Request::kCreateCall:
      break;
    default:
      co_return absl::InvalidArgumentError(
          "operation is not a Promise operation");
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    ABSL_VLOG(1) << "dataplane promise start request_id=" << requestId
                 << " operation_case=" << operation.operation_case();
    _markInFlight(requestId, "promise");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane promise start failed request_id="
                   << requestId << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::StatusOr<state_machine::MultiQueuePromiseResult> result =
        co_await client->co_promiseOperation(operation, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane promise completed request_id=" << requestId
                 << " operation_case=" << operation.operation_case()
                 << " status=" << result.status()
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return result;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    ABSL_LOG(ERROR) << "dataplane promise exception request_id=" << requestId
                    << " error=" << ex.what();
    co_return absl::InternalError(
        absl::StrCat("dataplane promise exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    ABSL_LOG(ERROR) << "dataplane promise threw non-std exception request_id="
                    << requestId;
    co_return absl::InternalError(
        "dataplane promise threw non-std exception");
  }
}

folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
OpNetSubstrateDataPlaneSession::co_kvOperation(
    const substrate::OpNetSubstrateDataPlaneRequest& operation) {
  using Request = substrate::OpNetSubstrateDataPlaneRequest;
  switch (operation.operation_case()) {
    case Request::kKvGet:
    case Request::kKvCreateIfAbsent:
    case Request::kKvCompareAndSet:
    case Request::kKvDelete:
    case Request::kKvList:
      break;
    default:
      co_return absl::InvalidArgumentError("operation is not a KV operation");
  }

  const std::string requestId = _nextRequestId();
  const auto operationStart = std::chrono::steady_clock::now();
  bool inFlightMarked = false;
  try {
    _markInFlight(requestId, "kv");
    inFlightMarked = true;

    const absl::Status startStatus = co_await _co_ensureStarted();
    if (!startStatus.ok()) {
      ABSL_VLOG(1) << "dataplane kv start failed request_id=" << requestId
                   << " status=" << startStatus;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return startStatus;
    }

    const std::shared_ptr<ISubstrateDataPlaneStreamClient> client =
        _streamClientSnapshot();
    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane operation refused: session closed"
                   << " request_id=" << requestId;
      _clearInFlight(requestId);
      inFlightMarked = false;
      co_return absl::CancelledError("data-plane session closed");
    }
    absl::StatusOr<substrate::OpNetSubstrateKvResponse> response =
        co_await client->co_kvOperation(operation, requestId);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    // The handle and any value stay out of the log.
    ABSL_VLOG(1) << "dataplane kv completed request_id=" << requestId
                 << " operation_case=" << operation.operation_case()
                 << " status=" << response.status()
                 << " elapsed_ms=" << elapsedMs;

    _clearInFlight(requestId);
    inFlightMarked = false;
    co_return response;
  } catch (const std::exception& ex) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    ABSL_LOG(ERROR) << "dataplane kv exception request_id=" << requestId
                    << " error=" << ex.what();
    co_return absl::InternalError(
        absl::StrCat("dataplane kv exception: ", ex.what()));
  } catch (...) {
    if (inFlightMarked) {
      _clearInFlight(requestId);
    }
    ABSL_LOG(ERROR) << "dataplane kv threw non-std exception request_id="
                    << requestId;
    co_return absl::InternalError("dataplane kv threw non-std exception");
  }
}

std::shared_ptr<ISubstrateDataPlaneStreamClient>
OpNetSubstrateDataPlaneSession::_streamClientSnapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return streamClient_;
}

size_t OpNetSubstrateDataPlaneSession::inFlightRequestCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return inFlightByRequestId_.size();
}

folly::coro::Task<absl::Status>
OpNetSubstrateDataPlaneSession::_co_ensureStarted() {
  const auto operationStart = std::chrono::steady_clock::now();
  try {
    std::shared_ptr<ISubstrateDataPlaneStreamClient> client;
    std::string target;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      target = currentTarget_;
      if (closed_) {
        ABSL_VLOG(1) << "dataplane ensureStarted refused: session closed"
                     << " target=" << currentTarget_;
        co_return absl::CancelledError("data-plane session closed");
      }
      if (streamClient_ == nullptr) {
        ABSL_VLOG(1) << "dataplane ensureStarted create client target="
                     << currentTarget_;
        streamClient_ = streamClientFactory_(currentTarget_, caCertPath_);
      }
      client = streamClient_;
    }

    if (client == nullptr) {
      ABSL_VLOG(1) << "dataplane ensureStarted client factory returned null"
                   << " target=" << target;
      co_return absl::FailedPreconditionError(
          "stream client factory returned null client");
    }
    const absl::Status status = co_await client->co_start();
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "dataplane ensureStarted status=" << status
                 << " target=" << target
                 << " elapsed_ms=" << elapsedMs;
    co_return status;
  } catch (const std::exception& ex) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane ensureStarted exception: " << ex.what()
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        absl::StrCat("dataplane ensureStarted exception: ", ex.what()));
  } catch (...) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_LOG(ERROR) << "dataplane ensureStarted threw non-std exception"
                    << " elapsed_ms=" << elapsedMs;
    co_return absl::InternalError(
        "dataplane ensureStarted threw non-std exception");
  }
}

std::string OpNetSubstrateDataPlaneSession::_nextRequestId() {
  const uint64_t seq = nextRequestCounter_.fetch_add(1);
  return absl::StrCat("sidecar-dataplane-", seq);
}

void OpNetSubstrateDataPlaneSession::_markInFlight(
    const std::string& requestId,
    const std::string& operation) {
  std::lock_guard<std::mutex> lock(mutex_);
  inFlightByRequestId_[requestId] = operation;
  ABSL_VLOG(1) << "dataplane in_flight mark request_id=" << requestId
               << " operation=" << operation
               << " count=" << inFlightByRequestId_.size();
}

void OpNetSubstrateDataPlaneSession::_clearInFlight(const std::string& requestId) {
  std::lock_guard<std::mutex> lock(mutex_);
  inFlightByRequestId_.erase(requestId);
  ABSL_VLOG(1) << "dataplane in_flight clear request_id=" << requestId
               << " count=" << inFlightByRequestId_.size();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
