#pragma once

#include <atomic>
#include <chrono>
#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <folly/CancellationToken.h>
#include <folly/coro/Baton.h>
#include <folly/coro/Mutex.h>
#include <folly/coro/Task.h>

#include "lumecode/base/cc/grpc_utils/grpc_multiplexed_stream.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_handshake_latency_recorder.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_stream_traits.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace internal {

/**
 * --opnet_substrate_stream_reconnect_attempt_deadline_ms: how long one
 * reconnect attempt to one replica may take (default 1000 ms; at least
 * OpNetSubstrateNodeStreamClientRetryPolicy::kMinAttemptDeadline). A cluster
 * sets it from its shape's `spec.opnet.timing.reconnectAttemptDeadline`.
 */
std::chrono::milliseconds defaultReconnectAttemptDeadline();

/**
 * --opnet_substrate_stream_reconnect_timeouts_per_target: how many attempts
 * to one replica may time out within one operation (default 3).
 */
int defaultMaxTimedOutAttemptsPerTarget();

/**
 * --opnet_substrate_stream_reconnect_jitter_max_ms: the largest random delay
 * added to a reconnect's backoff (default 200 ms; at most
 * OpNetSubstrateNodeStreamClientRetryPolicy::kMaxReconnectJitter).
 */
std::chrono::milliseconds defaultReconnectJitterMax();

/**
 * --opnet_substrate_stream_failed_target_cooldown_ms: how long a replica
 * whose reconnect attempt failed or timed out is tried after the others, by
 * every operation of the client (default 5000 ms, long enough to outlast a
 * substrate election; the same for every cluster shape).
 */
std::chrono::milliseconds defaultFailedTargetCooldown();

/**
 * Message prefix of the ABORTED status a dequeue sent with a
 * `sendOnlyOnGeneration` returns when the stream moved past that generation
 * before the dequeue was sent, or sent again after a failure.
 */
inline constexpr absl::string_view kStreamReconnectedBeforeSendPrefix =
    "STREAM_RECONNECTED_BEFORE_SEND";

/**
 * True when `status` is the refusal described at
 * kStreamReconnectedBeforeSendPrefix: nothing was dequeued by the attempt
 * that returned it, and the stream reconnected since the caller's generation.
 */
bool isStreamReconnectedBeforeSend(const absl::Status& status);

/**
 * How long, and how often, OpNetSubstrateNodeStreamClient retries an
 * operation that failed with a retryable status (substrate design §7).
 */
struct OpNetSubstrateNodeStreamClientRetryPolicy {
  /**
   * How long one operation keeps retrying. It covers a leader election (3-4 s
   * seen) plus the new leader's log replay (15 s and more seen), after which
   * the substrate answers again; an operation that carries its own deadline
   * stops at that deadline instead when it is earlier.
   */
  static constexpr std::chrono::milliseconds kDefaultRetryBudget{60000};
  static constexpr std::chrono::milliseconds kDefaultInitialBackoff{10};
  static constexpr std::chrono::milliseconds kDefaultMaxBackoff{1000};

  std::chrono::milliseconds retryBudget = kDefaultRetryBudget;
  // Also bounds how long co_start() keeps retrying the first stream open.
  // Wait before the first reconnect of an operation; doubles per reconnect up
  // to maxBackoff.
  std::chrono::milliseconds initialBackoff = kDefaultInitialBackoff;
  std::chrono::milliseconds maxBackoff = kDefaultMaxBackoff;

  // Substrate connections are in-region: a deadline under this times out
  // healthy handshakes.
  static constexpr std::chrono::milliseconds kMinAttemptDeadline{500};
  // Jitter only spreads reconnect starts; past this it adds stall.
  static constexpr std::chrono::milliseconds kMaxReconnectJitter{500};

  /**
   * How long one reconnect attempt to one target may take: the channel
   * connect, the stream start and the hello together. A target that has not
   * answered by then (a dead replica's address that drops packets rather than
   * refusing) costs this one deadline, and the reconnect moves to the next
   * target.
   */
  std::chrono::milliseconds attemptDeadline = defaultReconnectAttemptDeadline();
  /**
   * How many attempts to one target may time out within one operation (or
   * one co_start()) before that operation cools off from it: for
   * attemptDeadline times this limit its reconnects try the other targets
   * first and that one last, and then it gets a fresh count. A target
   * every other one redirects the operation to is dialled at once, cooling
   * off or not, and when every target is cooling off none is skipped. The
   * operation never fails for this: it retries until its retry budget or its
   * own deadline. Only timeouts count: a target that refuses at once costs
   * nothing.
   */
  int maxTimedOutAttemptsPerTarget = defaultMaxTimedOutAttemptsPerTarget();
  /**
   * A random delay in [0, reconnectJitterMax] added to every reconnect's
   * backoff, so the sidecars a leader loss disconnects together do not
   * reconnect together.
   */
  std::chrono::milliseconds reconnectJitterMax = defaultReconnectJitterMax();
  /**
   * How long a target whose reconnect attempt failed or timed out is tried
   * after the other targets, by every operation of this client, not only the
   * one that paid for it. A dead leader's address that drops packets would
   * otherwise cost each operation that is redirected to it, or whose stream
   * last ran on it, one attemptDeadline. The target is demoted, never
   * skipped: it is still tried once the others have failed. Only an answer
   * to its hello, a redirect included, ends the cool-down early; redirects
   * to it from the other targets do not, since survivors still name a dead
   * leader during an election. An operation every other target redirects to
   * it probes it instead (_co_probeCoolingTarget): one dial in flight for
   * the whole client, whose answer ends the cool-down and whose failure
   * renews it. It must outlast an election, or the dead
   * leader is dialled first again while the survivors still vote; must be
   * > 0.
   */
  std::chrono::milliseconds failedTargetCooldown = defaultFailedTargetCooldown();
  /**
   * Waits out one backoff without holding the executor thread. Empty means
   * a coroutine sleep on the client's own timekeeper (a folly::HeapTimekeeper,
   * not folly's default); tests replace it with a gate.
   */
  std::function<folly::coro::Task<void>(std::chrono::milliseconds)> sleep;
};

class OpNetSubstrateNodeStreamClient final {
 public:
  using StubT = OpNetSubstrateNodeService::Stub;
  using SessionT = lumesof::base::grpc_utils::GrpcMultiplexedStreamSession<
      StubT,
      OpNetSubstrateStreamTraits::RequestEnvelope,
      OpNetSubstrateStreamTraits::ResponseEnvelope,
      OpNetSubstrateStreamTraits>;

  static constexpr int32_t kDefaultMaxRedirectAttempts = 8;

  /**
   * Shortest call duration, in milliseconds, at which a dequeue or gather
   * NOT_FOUND counts as the substrate's long poll expiring rather than a
   * failure.
   *
   * The substrate reports an expired long poll as NOT_FOUND with no
   * structured marker, and the sidecar does not know the substrate's
   * configured long-poll window, so the call's duration tells the two apart:
   * a NOT_FOUND the substrate held for at least this long waited for work,
   * while a faster one (for example an unknown connection) did not. Fixed
   * rather than configured because it only has to sit between an immediate
   * answer and the shortest long-poll window in use.
   *
   * --braft_opnet_substrate_dequeue_long_poll_timeout_millis must therefore
   * stay at or above 50 ms: a shorter window's expiry is classified as a fast
   * NOT_FOUND, so the sidecar backs off after it and this client logs it at
   * WARNING.
   */
  static constexpr int64_t kLongPollExpiryMinMillis = 50;

  using SteadyTime = std::chrono::steady_clock::time_point;

  /**
   * @param target Comma-separated substrate replica targets.
   * @param maxRedirectAttempts Most redirect hops one reconnect follows.
   * @param caCertPath CA certificate for TLS targets; empty for none.
   * @param retryPolicy How long and how often an operation is retried.
   */
  explicit OpNetSubstrateNodeStreamClient(
      std::string target,
      int32_t maxRedirectAttempts = kDefaultMaxRedirectAttempts,
      std::string caCertPath = "",
      OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy = {});

  /**
   * Opens the first stream. A retryable failure (no replica answered) is
   * retried within the retry budget, as an operation is, so a client started
   * during an election waits for it. Concurrent callers share one attempt.
   */
  folly::coro::Task<absl::Status> co_start();

  /**
   * Closes the stream for good. Afterwards co_start(), every operation, and
   * every reconnect return CANCELLED without dialling, so an operation that
   * took this client before the shutdown cannot reopen it.
   */
  folly::coro::Task<void> co_shutdown();

  /**
   * Returns every operation currently in flight with CANCELLED, without
   * retrying it, and leaves the stream open for later operations.
   *
   * Used on sidecar shutdown to release delivery pumps parked in a dequeue or
   * gather long poll while keeping the transport the shutdown's nackAll still
   * needs. An operation that starts after this call is unaffected. An
   * operation whose send races this call can still park, so a caller that must
   * release every parked operation repeats the call until they have returned.
   * The substrate keeps a cancelled long poll's waiter until the poll expires
   * or the stream closes.
   */
  void cancelInFlightRequests();

  /**
   * Number of times an established stream was replaced by a new one: a
   * reconnect after a transport failure or a move to another replica after a
   * redirect. The first stream this client opens does not count.
   *
   * A request whose stream broke may have been applied without its reply
   * arriving, so a caller that holds per-stream work (the sidecar's delivery
   * pump) compares this value across calls to learn that a reconnect happened
   * underneath it.
   */
  uint64_t reconnectGeneration() const;

  folly::coro::Task<absl::Status> co_enqueue(
      const std::string& connectionId,
      const state_machine::QueueMessage& message,
      const std::string& requestId = "");

  /**
   * Dequeues one message for `connectionId`, waiting in the substrate's long
   * poll while nothing is ready.
   *
   * With `sendOnlyOnGeneration`, the dequeue is sent only on a stream of that
   * reconnectGeneration(): when the stream has moved past it, before the first
   * send or before a resend after a failure, the dequeue returns ABORTED
   * (isStreamReconnectedBeforeSend) instead of parking on the new stream. A
   * caller that must act on a reconnect before it dequeues again (the
   * sidecar's delivery pump releases what the old stream may have stranded)
   * learns of it at once rather than after a long poll.
   */
  folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>> co_dequeue(
      const std::string& connectionId,
      const std::string& requestId = "",
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);
  folly::coro::Task<absl::Status> co_scatter(
      const std::string& connectionId,
      const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
          subportMessages,
      const state_machine::QueueMessage& masterMessageContext,
      int64_t timeoutMillisOverride = 0,
      const std::string& requestId = "");
  /**
   * Gathers one delivery for the gatherer `connectionId`, waiting in the
   * substrate's long poll while nothing is ready. `sendOnlyOnGeneration` works
   * as for co_dequeue: the sidecar's gather loop releases what a reconnect may
   * have stranded before it gathers on the new stream.
   */
  folly::coro::Task<absl::StatusOr<OpNetSubstrateGatherDelivery>> co_gather(
      const std::string& connectionId,
      const std::string& requestId = "",
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);

  folly::coro::Task<absl::Status> co_ack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId = "");

  // Moves the ack window of a pending message forward by one window.
  folly::coro::Task<absl::Status> co_extendAck(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId = "");

  folly::coro::Task<absl::Status> co_nack(
      const std::string& connectionId,
      const std::string& messageId,
      const std::string& requestId = "");

  /**
   * Nacks every pending delivery of `connectionId`. With `deadline`, retries
   * stop there instead of at the end of the retry budget: a caller tearing
   * down or resetting streams bounds how long it waits (sidecar design §8.4).
   */
  folly::coro::Task<absl::Status> co_nackAll(
      const std::string& connectionId,
      const std::string& requestId = "",
      std::optional<SteadyTime> deadline = std::nullopt);

  /**
   * Sends one Promise operation (Promise state design §5, §7): any of the
   * `OpNetSubstrate*PromiseRequest`, `*FutureRequest`, or
   * `ResolvePromiseNodeRequest` messages. Returns the Promise result, or the
   * operation's error status.
   */
  template <typename RequestT>
  folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
  co_promiseOperation(
      absl::string_view operation,
      const RequestT& request,
      const std::string& requestId = "");

  /**
   * Sends one KV operation (substrate design §17): any of the
   * `OpNetSubstrateKv*Request` messages. Returns the KV response, whose code
   * is OK or, for a write refused for its key's version, ALREADY_EXISTS or
   * FAILED_PRECONDITION; any other failure is the error status. Values and
   * handles are never logged.
   */
  template <typename RequestT>
  folly::coro::Task<absl::StatusOr<OpNetSubstrateKvResponse>> co_kvOperation(
      absl::string_view operation,
      const RequestT& request,
      const std::string& requestId = "");

 private:
  struct OperationOutcome {
    absl::Status status;
    std::string redirectTarget;
  };

  // The stream an attempt is sent on, and the reconnect generation it
  // belongs to, read together.
  struct StreamSnapshot {
    std::shared_ptr<SessionT> session;
    uint64_t generation = 0;
    std::string target;
  };

  // A target's channel and the stream session that will run on it.
  struct DialCandidate {
    std::shared_ptr<::grpc::Channel> channel;
    std::shared_ptr<SessionT> session;
  };

  // What one reconnect sequence led to.
  struct ReconnectResult {
    absl::Status status;
    // The targets whose attempt hit the attempt deadline, once per attempt.
    std::vector<std::string> timedOutTargets;
  };

  // A hello bounded by the attempt deadline.
  struct HandshakeResult {
    OperationOutcome outcome;
    bool timedOut = false;
  };

  // What a request to replace the stream led to.
  struct ReplaceOutcome {
    // OK when the stream is now newer than the failed one.
    absl::Status status;
    // The target the reconnect that decided `status` asked for.
    std::string requestedTarget;
    // True when this call replaced the stream itself.
    bool replacedHere = false;
    // True when this call made the reconnect attempt that decided `status`,
    // false when it took over another operation's outcome.
    bool attemptedHere = false;
    // When attemptedHere: the targets whose attempt timed out.
    std::vector<std::string> timedOutTargets;
  };

  static OperationOutcome _statusOutcome(const absl::Status& status);
  static OperationOutcome _redirectOutcome(const std::string& redirectTarget);

  // With `sendOnlyOnGeneration`, an attempt about to be sent on a stream of
  // another generation returns ABORTED (kStreamReconnectedBeforeSendPrefix)
  // instead.
  folly::coro::Task<absl::Status> _co_withRedirects(
      absl::string_view operation,
      const std::function<folly::coro::Task<OperationOutcome>(
          const std::shared_ptr<SessionT>&)>& operationFn,
      std::optional<SteadyTime> operationDeadline = std::nullopt,
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);
  template <typename RequestT>
  folly::coro::Task<absl::Status> _co_sendStatusRequest(
      absl::string_view operation,
      const RequestT& request,
      const std::string& requestId,
      std::optional<SteadyTime> operationDeadline = std::nullopt);
  template <typename RequestT, typename PayloadT>
  folly::coro::Task<absl::Status> _co_sendPayloadRequest(
      absl::string_view operation,
      const RequestT& request,
      const std::string& requestId,
      PayloadT* output,
      std::optional<uint64_t> sendOnlyOnGeneration = std::nullopt);
  std::shared_ptr<SessionT> _sessionSnapshot() const;
  StreamSnapshot _streamSnapshot() const;
  /**
   * Replaces the stream that failed at `failedGeneration` with one to
   * `target`, at most once per generation: when the stream has already moved
   * past `failedGeneration`, or a reconnect attempt finished while this call
   * waited for its turn, it reports that outcome instead of reconnecting
   * again.
   */
  folly::coro::Task<ReplaceOutcome> _co_replaceStream(
      uint64_t failedGeneration,
      const std::string& target,
      std::unordered_set<std::string> excludedTargets);
  // Sleeps `delay`, returning early when cancelInFlightRequests() or
  // co_shutdown() runs.
  folly::coro::Task<void> _co_backoff(
      std::chrono::milliseconds delay,
      folly::CancellationToken token);
  folly::CancellationToken _backoffCancellationToken() const;
  bool _isShutDown() const;
  void _cancelBackoffs();
  folly::coro::Task<absl::Status> _co_startWithRetries();
  std::chrono::milliseconds _backoffForStep(int step) const;
  // The first target, in _orderedTargetsForAttempt order, not in
  // `excludedTargets`; empty when there is none.
  std::string _nextTargetNotIn(
      const std::unordered_set<std::string>& excludedTargets) const;
  folly::coro::Task<OperationOutcome> _co_handshakeSession(
      const std::shared_ptr<SessionT>& session,
      const std::string& reachableAddress);
  // _co_handshakeSession() that shuts the session down when cancelled, so a
  // hello no replica answers returns instead of waiting forever.
  folly::coro::Task<OperationOutcome> _co_handshakeUntilCancelled(
      std::shared_ptr<SessionT> session,
      std::string reachableAddress);
  folly::coro::Task<HandshakeResult> _co_handshakeWithinDeadline(
      std::shared_ptr<SessionT> session,
      std::string reachableAddress,
      SteadyTime deadline);
  // OK once `channel` is READY; UNAVAILABLE when it fails; DEADLINE_EXCEEDED
  // when it is still connecting at `deadline`. Never blocks the thread.
  static folly::coro::Task<absl::Status> _co_awaitChannelReady(
      std::shared_ptr<::grpc::Channel> channel,
      SteadyTime deadline);
  // With `onlyRequestedTarget`, dials `target` (and the targets its hello
  // redirects to) only, cooling down or not, never the other targets: a
  // probe of a cooling target (_co_probeCoolingTarget).
  folly::coro::Task<ReconnectResult> _co_reconnectToTarget(
      const std::string& target,
      bool forceRestart,
      std::unordered_set<std::string> excludedTargets,
      bool onlyRequestedTarget = false);
  folly::coro::Task<ReconnectResult> _co_reconnectAttempts(
      std::string target,
      bool forceRestart,
      std::unordered_set<std::string> excludedTargets,
      std::shared_ptr<std::vector<
          OpNetSubstrateHandshakeLatencyRecorder::Attempt>> episode,
      bool onlyRequestedTarget);
  /**
   * Dials the cooling-down `target` once for the whole client and installs
   * the stream on it when its hello is answered, which ends its cool-down;
   * a failure renews it. At most one probe per target is in flight: a caller
   * that finds one running waits for it and takes its outcome. OK when the
   * stream now runs on `target`.
   */
  folly::coro::Task<absl::Status> _co_probeCoolingTarget(std::string target);
  bool _isCoolingDown(const std::string& target) const;
  absl::StatusOr<DialCandidate> _makeSessionForTarget(
      const std::string& target) const;
  std::chrono::milliseconds _reconnectJitter() const;
  // Counts `timedOutTargets` against the per-target limit and adds each
  // target that reached it to `exhaustedTargets`, the targets the operation
  // is cooling off from. When that leaves no seed target outside it, every
  // cool-off ends at once (nothing is left to prefer): the set and the counts
  // of its targets are cleared.
  void _noteTimedOutTargets(
      const std::vector<std::string>& timedOutTargets,
      std::unordered_map<std::string, int>* timedOutAttemptsByTarget,
      std::unordered_set<std::string>* exhaustedTargets) const;
  // The leader hint, then the seed targets in rotation order, with every
  // target still cooling down (_noteTargetFailed) moved behind the others.
  std::vector<std::string> _orderedTargetsForAttempt() const;
  // The targets whose failedTargetCooldown has not ended yet.
  std::unordered_set<std::string> _coolingDownTargets() const;
  // Starts (or restarts) `target`'s cool-down after a failed attempt.
  void _noteTargetFailed(const std::string& target);
  // Ends `target`'s cool-down: it answered a hello. Redirects to it from the
  // other targets never do, since survivors still name a dead leader during
  // an election; they probe it instead (_co_probeCoolingTarget).
  void _endCoolDown(const std::string& target);
  size_t _quorumFailureThreshold() const;
  bool _isSeedTarget(absl::string_view target) const;
  void _noteLeaderHint(const std::string& target);
  void _noteSuccessfulTarget(const std::string& target);

  mutable std::mutex mutex_;
  std::vector<std::string> seedTargets_;
  std::string leaderHint_;
  size_t nextSeedIndex_ = 0;
  std::string target_;
  std::string caCertPath_;
  std::shared_ptr<::grpc::Channel> channel_;
  std::shared_ptr<StubT> stub_;
  std::shared_ptr<SessionT> session_;
  bool streamReady_ = false;
  // Set once the first stream is installed; later installs bump
  // reconnectGeneration_.
  bool streamInstalled_ = false;
  // Set by co_shutdown(); co_start() and reconnects then refuse.
  bool shutDown_ = false;
  int32_t maxRedirectAttempts_ = kDefaultMaxRedirectAttempts;
  OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy_;
  // When each recently failed target's cool-down ends; guarded by mutex_.
  // Entries are removed when they expire or the target answers.
  std::unordered_map<std::string, SteadyTime> coolDownEndByTarget_;
  // A probe of a cooling-down target in flight, which its waiters share.
  struct CoolingTargetProbe {
    folly::coro::Baton done;
    absl::Status status;
  };
  // The probe in flight per target; guarded by mutex_.
  std::unordered_map<std::string, std::shared_ptr<CoolingTargetProbe>>
      probeByTarget_;
  // Serializes stream replacements, so concurrent operations that saw the
  // same stream fail replace it once (substrate design §7).
  folly::coro::Mutex reconnectMutex_;
  // Reconnect attempts finished by _co_replaceStream, and the last one's
  // outcome; guarded by mutex_.
  uint64_t replaceAttempts_ = 0;
  absl::Status lastReplaceStatus_;
  std::string lastReplaceTarget_;
  // co_start() attempt sequences finished, and the last one's outcome;
  // guarded by mutex_.
  uint64_t startAttempts_ = 0;
  absl::Status lastStartStatus_;
  // Cancelled and replaced by cancelInFlightRequests() and co_shutdown(), so
  // an operation backing off wakes at once; guarded by mutex_.
  folly::CancellationSource backoffCancellation_;
  // Bumped by cancelInFlightRequests() and co_shutdown(). An operation that
  // sees it change while in flight returns CANCELLED instead of retrying.
  std::atomic<uint64_t> cancelGeneration_{0};
  std::atomic<uint64_t> reconnectGeneration_{0};
};

template <typename RequestT>
folly::coro::Task<absl::Status>
OpNetSubstrateNodeStreamClient::_co_sendStatusRequest(
    const absl::string_view operation,
    const RequestT& request,
    const std::string& requestId,
    const std::optional<SteadyTime> operationDeadline) {
  co_return co_await _co_withRedirects(
      operation,
      [request, requestId](const std::shared_ptr<SessionT>& session)
          -> folly::coro::Task<OperationOutcome> {
        const auto response = co_await session->co_sendRequest(request, requestId);
        if (!response.ok()) {
          co_return _statusOutcome(response.status());
        }
        if (response->hasRedirect) {
          co_return _redirectOutcome(response->redirectTarget);
        }
        co_return _statusOutcome(
            OpNetSubstrateStreamTraits::statusFromResult(response->payload));
      },
      operationDeadline);
}

template <typename RequestT, typename PayloadT>
folly::coro::Task<absl::Status>
OpNetSubstrateNodeStreamClient::_co_sendPayloadRequest(
    const absl::string_view operation,
    const RequestT& request,
    const std::string& requestId,
    PayloadT* output,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  if (output == nullptr) {
    co_return absl::InvalidArgumentError("output must be provided");
  }
  co_return co_await _co_withRedirects(
      operation,
      [request, requestId, output](const std::shared_ptr<SessionT>& session)
          -> folly::coro::Task<OperationOutcome> {
        const auto response = co_await session->co_sendRequest(request, requestId);
        if (!response.ok()) {
          co_return _statusOutcome(response.status());
        }
        if (response->hasRedirect) {
          co_return _redirectOutcome(response->redirectTarget);
        }
        *output = response->payload;
        co_return _statusOutcome(absl::OkStatus());
      },
      std::nullopt,
      sendOnlyOnGeneration);
}

template <typename RequestT>
folly::coro::Task<absl::StatusOr<state_machine::MultiQueuePromiseResult>>
OpNetSubstrateNodeStreamClient::co_promiseOperation(
    const absl::string_view operation,
    const RequestT& request,
    const std::string& requestId) {
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    co_return readyStatus;
  }
  state_machine::MultiQueuePromiseResult result;
  const absl::Status status =
      co_await _co_sendPayloadRequest(operation, request, requestId, &result);
  if (!status.ok()) {
    co_return status;
  }
  co_return result;
}

template <typename RequestT>
folly::coro::Task<absl::StatusOr<OpNetSubstrateKvResponse>>
OpNetSubstrateNodeStreamClient::co_kvOperation(
    const absl::string_view operation,
    const RequestT& request,
    const std::string& requestId) {
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    co_return readyStatus;
  }
  OpNetSubstrateKvResponse response;
  const absl::Status status =
      co_await _co_sendPayloadRequest(operation, request, requestId, &response);
  if (!status.ok()) {
    co_return status;
  }
  co_return response;
}

}  // namespace internal
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
