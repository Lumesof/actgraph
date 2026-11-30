#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace internal {
class OpNetSubstrateNodeStreamClient;
}

/**
 * C++ client for OpNetSubstrateNodeService.
 *
 * Lifecycle:
 * - Construct once with node-service endpoint target.
 * - Reuse for repeated connection and data-plane calls.
 *
 * Thread safety:
 * - Thread-safe for concurrent calls.
 */
class OpNetSubstrateNodeClient final {
 public:
  static constexpr int32_t kDefaultStreamMaxRedirectAttempts = 8;

  /**
   * @param retryPolicy How long and how often the stream client retries an
   *     operation; the sidecar sets it from its flags.
   */
  explicit OpNetSubstrateNodeClient(
      std::string target,
      int32_t maxRedirectAttempts = kDefaultStreamMaxRedirectAttempts,
      std::string caCertPath = "",
      internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy = {});

  // The bind RPCs (substrate design §5.2, §16), the only way to create a
  // binding. Each presents the node's bind token, which the substrate checks
  // before it binds (PermissionDenied when missing or wrong), and returns the
  // connection ID the substrate derives. The token and the returned ID are
  // secrets: never log them.
  absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      const std::string& nodeBindToken) const;

  absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      int32_t maxConcurrency,
      const std::string& nodeBindToken) const;
  absl::StatusOr<std::string> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName,
      const std::string& nodeBindToken) const;
  absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      int32_t maxConcurrency,
      const std::string& nodeBindToken) const;

  // `AttachKv` (substrate design §5.2, §17): attaches `nodeId` to the KV
  // store `kvName` of its Promise namespace, presenting the node's bind
  // token, and returns the KV handle. A bearer capability, like the token:
  // never log either.
  absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName,
      const std::string& nodeBindToken) const;

  absl::Status deleteConnection(const std::string& connectionId) const;

  absl::Status enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId = "") const;

  absl::StatusOr<state_machine::QueueMessage> dequeue(
      const std::string& connectionId,
      const std::string& requestId = "") const;

  absl::Status ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId = "") const;

  absl::Status nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId = "") const;

  absl::Status nackAll(
      const std::string& connectionId,
      const std::string& requestId = "") const;

  // Promise operations over the data-plane stream (Promise state design §5,
  // §7). Each returns the Promise result or the operation's error status;
  // RESOURCE_EXHAUSTED is ResourceExhausted. `awaitFuture` returns when the
  // root is terminal, or with `ready` false after `timeout_millis`.
  absl::StatusOr<state_machine::MultiQueuePromiseResult> createPromise(
      const OpNetSubstrateCreatePromiseRequest& request,
      const std::string& requestId = "") const;
  // `create_call` (substrate design §15.1): `connection_id` is a producer
  // binding on a call queue.
  absl::StatusOr<state_machine::MultiQueuePromiseResult> createCall(
      const OpNetSubstrateCreateCallRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> fulfillPromise(
      const OpNetSubstrateFulfillPromiseRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> failPromise(
      const OpNetSubstrateFailPromiseRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> cancelFuture(
      const OpNetSubstrateCancelFutureRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> retireFuture(
      const OpNetSubstrateRetireFutureRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> resolvePromiseNode(
      const OpNetSubstrateResolvePromiseNodeRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<state_machine::MultiQueuePromiseResult> awaitFuture(
      const OpNetSubstrateAwaitFutureRequest& request,
      const std::string& requestId = "") const;

  // The KV operations over the data-plane stream (substrate design §17). Each
  // returns the KV response: code OK, or for a write refused for its key's
  // version ALREADY_EXISTS (create found the key) or FAILED_PRECONDITION
  // (compare-and-set or delete found it absent or at another version), with
  // the key's current version. Any other failure is the error status. Get and
  // list are linearizable.
  absl::StatusOr<OpNetSubstrateKvResponse> kvGet(
      const OpNetSubstrateKvGetRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<OpNetSubstrateKvResponse> kvCreateIfAbsent(
      const OpNetSubstrateKvCreateIfAbsentRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<OpNetSubstrateKvResponse> kvCompareAndSet(
      const OpNetSubstrateKvCompareAndSetRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<OpNetSubstrateKvResponse> kvDelete(
      const OpNetSubstrateKvDeleteRequest& request,
      const std::string& requestId = "") const;
  absl::StatusOr<OpNetSubstrateKvResponse> kvList(
      const OpNetSubstrateKvListRequest& request,
      const std::string& requestId = "") const;

  std::weak_ptr<internal::OpNetSubstrateNodeStreamClient> getAsyncStreamClient()
      const;

 private:
  static absl::Status _statusFromResult(const OpNetSubstrateResult& result);

  absl::StatusOr<std::string> _addProducerOnce(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      const std::string& nodeBindToken) const;
  absl::StatusOr<std::string> _addConsumerOnce(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      int32_t maxConcurrency,
      const std::string& nodeBindToken) const;
  absl::StatusOr<std::string> _addScattererOnce(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName,
      const std::string& nodeBindToken) const;
  absl::StatusOr<std::string> _addGathererOnce(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      int32_t maxConcurrency,
      const std::string& nodeBindToken) const;
  absl::Status _deleteConnectionOnce(const std::string& connectionId) const;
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
  std::shared_ptr<internal::OpNetSubstrateNodeStreamClient> asyncStreamClient_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
