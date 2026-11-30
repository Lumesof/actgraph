#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Stream client abstraction for substrate data-plane requests.
 *
 * Thread safety:
 * - Implementations must support concurrent coroutine callers.
 */
class ISubstrateDataPlaneStreamClient {
 public:
  virtual ~ISubstrateDataPlaneStreamClient() = default;

  /**
   * Start persistent bidirectional stream resources.
   */
  virtual folly::coro::Task<absl::Status> co_start() = 0;

  /**
   * Shutdown persistent stream resources.
   */
  virtual folly::coro::Task<void> co_shutdown() = 0;

  /**
   * Return every request currently in flight with CANCELLED, without
   * retrying it, and keep the stream usable for later requests.
   *
   * Releases callers parked in a dequeue or gather long poll. A request whose
   * send races this call may still park; callers that must release every
   * parked request repeat the call.
   */
  virtual void cancelInFlightRequests() = 0;

  /**
   * Number of times the stream was replaced after it was first established
   * (OpNetSubstrateNodeStreamClient::reconnectGeneration). In-process only.
   */
  virtual uint64_t reconnectGeneration() const = 0;

  /**
   * Enqueue one queue message through the stream.
   */
  virtual folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId) = 0;

  /**
   * Dequeue one queue message through the stream. With
   * `sendOnlyOnGeneration`, the dequeue is sent only on a stream of that
   * reconnectGeneration(); once the stream has moved past it, the call
   * returns ABORTED (substrate::internal::isStreamReconnectedBeforeSend)
   * without dequeuing, as OpNetSubstrateNodeStreamClient::co_dequeue
   * documents.
   */
  virtual folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>>
  co_dequeue(
      const std::string& connectionId,
      const std::string& requestId,
      std::optional<uint64_t> sendOnlyOnGeneration) = 0;

  /**
   * Submit one scatter request through the stream.
   */
  virtual folly::coro::Task<absl::Status> co_scatter(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride,
      const std::string& requestId) = 0;

  /**
   * Submit one gather request through the stream. `sendOnlyOnGeneration`
   * works as for co_dequeue().
   */
  virtual folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string& gathererHandle,
      const std::string& requestId,
      std::optional<uint64_t> sendOnlyOnGeneration) = 0;

  /**
   * Ack one message through the stream.
   */
  virtual folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) = 0;

  /**
   * Extend the ack window of one pending message through the stream.
   */
  virtual folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) = 0;

  /**
   * Nack one message through the stream.
   */
  virtual folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId) = 0;

  /**
   * Nack-all pending messages for a connection through the stream. With
   * `deadline`, the client stops retrying there (sidecar design §8.4).
   */
  virtual folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId,
      std::optional<std::chrono::steady_clock::time_point> deadline) = 0;

  /**
   * Send one Promise operation through the stream. `operation` has one of the
   * Promise variants of its `operation` oneof set.
   */
  virtual folly::coro::Task<
      absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) = 0;

  /**
   * Send one KV operation (a `kv_*` arm of `operation`; sidecar design
   * §13.5) and return the KV's answer, a write refused for its key's version
   * included; any other failure is the error status. Never logs the handle
   * or a value.
   */
  virtual folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
  co_kvOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      const std::string& requestId) = 0;
};

/**
 * The stream client a session dials the substrate with when it is given no
 * factory. Exposed so a test factory can wrap the real client.
 */
std::shared_ptr<ISubstrateDataPlaneStreamClient> makeSubstrateDataPlaneStreamClient(
    const std::string& target,
    const std::string& caCertPath,
    int32_t maxRedirectAttempts,
    substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy = {});

/**
 * Persistent substrate data-plane session for enqueue/dequeue/ack/nack ops.
 *
 * Responsibilities:
 * - Own one long-lived stream client with request-id correlation.
 * - Track in-flight request IDs for observability and debugging.
 *
 * Thread safety:
 * - Thread-safe for concurrent coroutine callers.
 */
class OpNetSubstrateDataPlaneSession final {
 public:
  using StreamClientFactory = std::function<
      std::shared_ptr<ISubstrateDataPlaneStreamClient>(
          const std::string& target,
          const std::string& caCertPath)>;

  explicit OpNetSubstrateDataPlaneSession(
      std::string bootstrapTarget,
      std::string caCertPath = "",
      StreamClientFactory streamClientFactory = nullptr,
      int32_t maxRedirectAttempts =
          substrate::internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts,
      substrate::internal::OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy = {});

  /**
   * Start the persistent stream session.
   */
  folly::coro::Task<absl::Status> co_start();

  /**
   * Stop and release the persistent stream session, and close the session.
   *
   * A closed session never creates a stream client again: co_start() and
   * every operation, including one that was already past its start check,
   * return CANCELLED without reaching the substrate. Repeat calls are no-ops.
   */
  folly::coro::Task<void> co_shutdown();

  /**
   * Release every dequeue and gather long poll and refuse new ones, keeping
   * the stream for every other operation.
   *
   * Called by sidecar shutdown so delivery pumps parked in a long poll return
   * at once instead of waiting for the substrate's long-poll window, while the
   * nackAll that follows still has a transport. After the first call,
   * co_dequeue() and co_gather() return CANCELLED without reaching the
   * substrate. Each call also cancels whatever is in flight, so a long poll
   * whose send raced an earlier call is released by the next one; callers
   * repeat the call until their pumps have returned.
   */
  void cancelLongPolls();

  /**
   * Reconnect generation of the current stream client, or 0 before the
   * session has started or after it closed. A change between two reads means
   * the stream to the substrate broke and was re-established in between, so
   * a reply to a request sent before the change may have been lost.
   */
  uint64_t streamReconnectGeneration() const;

  /**
   * Enqueue one message.
   */
  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message);

  /**
   * Dequeue one message. With `sendOnlyOnGeneration` (a
   * streamReconnectGeneration() value), the dequeue is not sent once the
   * stream has reconnected past it, neither first nor again after a failure:
   * the call returns ABORTED
   * (substrate::internal::isStreamReconnectedBeforeSend) instead of parking
   * a long poll on the new stream.
   */
  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);

  /**
   * Submit one scatter request.
   */
  folly::coro::Task<absl::Status> co_scatter(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<
          substrate::OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride = 0);

  /**
   * Submit one gather request. With `sendOnlyOnGeneration`, the gather is
   * sent only on a stream of that streamReconnectGeneration(), as for
   * co_dequeue().
   */
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateGatherDelivery>>
  co_gather(
      const std::string& connectionId,
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);

  /**
   * Ack one message.
   */
  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId);

  /**
   * Extend the ack window of one pending message.
   */
  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId);

  /**
   * Nack one message.
   */
  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId);

  /**
   * Nack-all for one connection. With `deadline`, retries stop there instead
   * of at the end of the client's retry budget.
   */
  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      std::optional<std::chrono::steady_clock::time_point> deadline =
          std::nullopt);

  /**
   * Send one Promise command or read (Promise state design §5, §7) and return
   * its result. `operation` has one of the Promise variants of its `operation`
   * oneof set; any other variant is INVALID_ARGUMENT. Nothing is cached.
   */
  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation);

  /**
   * Send one KV operation (sidecar design §13.5): InvalidArgument unless
   * `operation` holds a `kv_*` arm.
   */
  folly::coro::Task<absl::StatusOr<substrate::OpNetSubstrateKvResponse>>
  co_kvOperation(const substrate::OpNetSubstrateDataPlaneRequest& operation);

  /**
   * Number of currently in-flight requests tracked by this session.
   */
  size_t inFlightRequestCount() const;

 private:
  folly::coro::Task<absl::Status> _co_ensureStarted();
  // The current stream client, copied under the lock; null once closed.
  std::shared_ptr<ISubstrateDataPlaneStreamClient> _streamClientSnapshot() const;

  std::string _nextRequestId();
  void _markInFlight(const std::string& requestId, const std::string& operation);
  void _clearInFlight(const std::string& requestId);

  std::string bootstrapTarget_;
  std::string currentTarget_;
  std::string caCertPath_;
  StreamClientFactory streamClientFactory_;
  int32_t maxRedirectAttempts_ =
      substrate::internal::OpNetSubstrateNodeStreamClient::kDefaultMaxRedirectAttempts;

  mutable std::mutex mutex_;
  std::shared_ptr<ISubstrateDataPlaneStreamClient> streamClient_;
  // Set by co_shutdown(); _co_ensureStarted() then refuses to create a client.
  bool closed_ = false;
  absl::flat_hash_map<std::string, std::string> inFlightByRequestId_;

  std::atomic<uint64_t> nextRequestCounter_{1};
  // Set by cancelLongPolls(); co_dequeue() and co_gather() then refuse.
  std::atomic<bool> longPollsCancelled_{false};
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
