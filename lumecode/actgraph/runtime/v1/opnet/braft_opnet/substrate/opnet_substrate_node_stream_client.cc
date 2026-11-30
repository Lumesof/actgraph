#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"

#include <algorithm>
#include <chrono>
#include <cstddef>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <string>
#include <utility>

#include "absl/log/absl_check.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/random/random.h"
#include "absl/strings/string_view.h"
#include <folly/CancellationToken.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Timeout.h>
#include <folly/coro/WithCancellation.h>
#include <folly/futures/Future.h>
#include <folly/futures/HeapTimekeeper.h>
#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/base/cc/logging/log_macros.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

DEFINE_int64(
    opnet_substrate_stream_reconnect_attempt_deadline_ms,
    1000,
    "How long, in milliseconds, one reconnect attempt to one substrate "
    "replica may take: channel connect, stream start and hello. A replica "
    "that has not answered by then costs one deadline and the client moves "
    "to the next. At least 500. A cluster renders it from its shape's "
    "spec.opnet.timing.reconnectAttemptDeadline; the default serves local "
    "and test harnesses.");
DEFINE_int32(
    opnet_substrate_stream_reconnect_timeouts_per_target,
    3,
    "How many reconnect attempts to one substrate replica may time out within "
    "one operation before that operation tries it after the other replicas, "
    "for the attempt deadline times this count.");
DEFINE_int64(
    opnet_substrate_stream_failed_target_cooldown_ms,
    5000,
    "How long, in milliseconds, a substrate replica whose reconnect attempt "
    "failed or timed out is tried after the other replicas by every operation "
    "of the client, so a dead leader's address does not cost each operation "
    "a reconnect attempt deadline. Greater than 0. The default outlasts a "
    "substrate election (2.3-3.5 s measured on GKE), whatever the cluster "
    "shape.");
DEFINE_int64(
    opnet_substrate_stream_reconnect_jitter_max_ms,
    200,
    "Largest random delay, in milliseconds, added to each reconnect's "
    "backoff so clients a leader loss disconnects together do not reconnect "
    "together. At most 500.");

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace internal {

std::chrono::milliseconds defaultReconnectAttemptDeadline() {
  return std::chrono::milliseconds(
      FLAGS_opnet_substrate_stream_reconnect_attempt_deadline_ms);
}

int defaultMaxTimedOutAttemptsPerTarget() {
  return FLAGS_opnet_substrate_stream_reconnect_timeouts_per_target;
}

std::chrono::milliseconds defaultReconnectJitterMax() {
  return std::chrono::milliseconds(
      FLAGS_opnet_substrate_stream_reconnect_jitter_max_ms);
}

std::chrono::milliseconds defaultFailedTargetCooldown() {
  return std::chrono::milliseconds(
      FLAGS_opnet_substrate_stream_failed_target_cooldown_ms);
}

bool isStreamReconnectedBeforeSend(const absl::Status& status) {
  return status.code() == absl::StatusCode::kAborted &&
      absl::StartsWith(status.message(), kStreamReconnectedBeforeSendPrefix);
}

namespace {

// How often a connecting channel's state is read while an attempt waits for
// it to become READY. Small next to the shortest attempt deadline (500 ms), so
// a ready channel is noticed promptly; fixed because it only trades a few
// wakeups for that promptness.
constexpr std::chrono::milliseconds kChannelReadyPollInterval{5};

using HandshakeOutcome = OpNetSubstrateHandshakeLatencyRecorder::Outcome;

// The timer behind the attempt deadline and the backoffs. The client's own,
// not folly's default singleton: this client also runs in processes that
// never call folly::init (the Python sync client through its bindings, gtest
// mains), where the default timekeeper aborts the process. Never destroyed,
// so no timer outlives it.
folly::Timekeeper* streamClientTimekeeper() {
  static folly::Timekeeper* const timekeeper = new folly::HeapTimekeeper();
  return timekeeper;
}

// How long one operation cools off from a target whose attempts timed out
// maxTimedOutAttemptsPerTarget times: as long as those attempts took.
std::chrono::milliseconds timedOutCoolOff(
    const OpNetSubstrateNodeStreamClientRetryPolicy& retryPolicy) {
  return retryPolicy.attemptDeadline * retryPolicy.maxTimedOutAttemptsPerTarget;
}

// Ends an operation's cool-off from `exhaustedTargets`: they are dialled
// again, each with a fresh count of timed-out attempts.
void endTimedOutCoolOff(
    std::unordered_map<std::string, int>* timedOutAttemptsByTarget,
    std::unordered_set<std::string>* exhaustedTargets) {
  for (const std::string& target : *exhaustedTargets) {
    timedOutAttemptsByTarget->erase(target);
  }
  exhaustedTargets->clear();
}

// One operation's (or one co_start()'s) timed-out attempts per target and
// the targets it cools off from, with when that cool-off ends.
struct TimedOutTargets {
  std::chrono::milliseconds coolOffLength;
  std::unordered_map<std::string, int> attemptsByTarget;
  std::unordered_set<std::string> coolingOff;
  // Restarted whenever another target joins the cool-off.
  std::chrono::steady_clock::time_point coolOffEnd;

  // Counts `timedOutTargets` with `noteTimedOut` (the client's
  // _noteTimedOutTargets) and starts the cool-off over when a target joined.
  template <typename NoteFn>
  void add(const std::vector<std::string>& timedOutTargets, NoteFn noteTimedOut) {
    const size_t coolingOffBefore = coolingOff.size();
    noteTimedOut(timedOutTargets, &attemptsByTarget, &coolingOff);
    if (coolingOff.size() > coolingOffBefore) {
      coolOffEnd = std::chrono::steady_clock::now() + coolOffLength;
    }
  }

  // The targets still cooling off, after ending a cool-off that is due.
  const std::unordered_set<std::string>& coolingOffNow() {
    if (!coolingOff.empty() &&
        std::chrono::steady_clock::now() >= coolOffEnd) {
      endTimedOutCoolOff(&attemptsByTarget, &coolingOff);
    }
    return coolingOff;
  }
};

bool isRetryableTransportStatus(const absl::Status& status) {
  // Substrate design §8: a MUTATION_FENCED refusal is UNAVAILABLE but means
  // "fenced, retry after resume"; reconnecting before the resume cannot
  // succeed, so it goes back to the caller at once.
  if (absl::StartsWith(status.message(), state_machine::kMutationFencedPrefix)) {
    return false;
  }
  return status.code() == absl::StatusCode::kUnavailable ||
      status.code() == absl::StatusCode::kCancelled;
}

// The steady-clock instant of a message's wall-clock deadline, when it has
// one: an operation carrying the message retries no later than that.
std::optional<std::chrono::steady_clock::time_point> steadyDeadlineOf(
    const state_machine::QueueMessage& message) {
  if (!message.has_deadline_unix_micros()) {
    return std::nullopt;
  }
  const int64_t nowUnixMicros =
      std::chrono::duration_cast<std::chrono::microseconds>(
          std::chrono::system_clock::now().time_since_epoch())
          .count();
  // Bounded so a far-future deadline cannot overflow the clock arithmetic;
  // the retry budget ends the retries long before either bound.
  constexpr int64_t kMaxOffsetMicros = int64_t{24} * 3600 * 1000 * 1000;
  const int64_t offsetMicros = std::clamp<int64_t>(
      message.deadline_unix_micros() - nowUnixMicros,
      -kMaxOffsetMicros,
      kMaxOffsetMicros);
  return std::chrono::steady_clock::now() +
      std::chrono::microseconds(offsetMicros);
}

int64_t millisSince(const std::chrono::steady_clock::time_point start) {
  return std::chrono::duration_cast<std::chrono::milliseconds>(
             std::chrono::steady_clock::now() - start)
      .count();
}

// An idle dequeue or gather ends with the substrate's long poll expiring,
// which it reports as NOT_FOUND. That is the normal idle outcome, not a
// failure, so it must not log at WARNING.
bool isLongPollExpiry(
    const absl::string_view operation,
    const absl::Status& status,
    const int64_t elapsedMillis) {
  return status.code() == absl::StatusCode::kNotFound &&
      (operation == "dequeue" || operation == "gather") &&
      elapsedMillis >=
      OpNetSubstrateNodeStreamClient::kLongPollExpiryMinMillis;
}

}  // namespace

OpNetSubstrateNodeStreamClient::OpNetSubstrateNodeStreamClient(
    std::string target,
    const int32_t maxRedirectAttempts,
    std::string caCertPath,
    OpNetSubstrateNodeStreamClientRetryPolicy retryPolicy)
    : retryPolicy_(std::move(retryPolicy)) {
  if (maxRedirectAttempts <= 0) {
    ABSL_LOG(FATAL) << "maxRedirectAttempts must be > 0, got "
                    << maxRedirectAttempts;
  }
  if (retryPolicy_.initialBackoff.count() <= 0 ||
      retryPolicy_.maxBackoff < retryPolicy_.initialBackoff) {
    ABSL_LOG(FATAL) << "retry backoff must satisfy 0 < initial <= max, got"
                    << " initial_ms=" << retryPolicy_.initialBackoff.count()
                    << " max_ms=" << retryPolicy_.maxBackoff.count();
  }
  if (retryPolicy_.attemptDeadline <
      OpNetSubstrateNodeStreamClientRetryPolicy::kMinAttemptDeadline) {
    ABSL_LOG(FATAL) << "reconnect attempt deadline must be at least "
                    << OpNetSubstrateNodeStreamClientRetryPolicy::
                           kMinAttemptDeadline.count()
                    << " ms, got "
                    << retryPolicy_.attemptDeadline.count() << " ms";
  }
  if (retryPolicy_.maxTimedOutAttemptsPerTarget < 1) {
    ABSL_LOG(FATAL) << "maxTimedOutAttemptsPerTarget must be >= 1, got "
                    << retryPolicy_.maxTimedOutAttemptsPerTarget;
  }
  if (retryPolicy_.reconnectJitterMax.count() < 0 ||
      retryPolicy_.reconnectJitterMax >
          OpNetSubstrateNodeStreamClientRetryPolicy::kMaxReconnectJitter) {
    ABSL_LOG(FATAL) << "reconnect jitter must be in [0, "
                    << OpNetSubstrateNodeStreamClientRetryPolicy::
                           kMaxReconnectJitter.count()
                    << "] ms, got " << retryPolicy_.reconnectJitterMax.count()
                    << " ms";
  }
  if (retryPolicy_.failedTargetCooldown.count() <= 0) {
    ABSL_LOG(FATAL) << "failed target cool-down must be > 0, got "
                    << retryPolicy_.failedTargetCooldown.count() << " ms";
  }
  maxRedirectAttempts_ = maxRedirectAttempts;
  caCertPath_ = std::move(caCertPath);
  const absl::StatusOr<std::vector<std::string>> canonicalTargets =
      canonicalizeTargetList(target);
  if (!canonicalTargets.ok()) {
    ABSL_LOG(FATAL) << "invalid node stream target list: " << target
                    << " status=" << canonicalTargets.status();
  }
  seedTargets_ = *canonicalTargets;
  leaderHint_ = seedTargets_.front();
  target_ = seedTargets_.front();

  const absl::StatusOr<DialCandidate> sessionOr =
      _makeSessionForTarget(target_);
  if (!sessionOr.ok()) {
    ABSL_LOG(FATAL) << "failed to initialize node stream session target=" << target_
                    << " status=" << sessionOr.status();
  }
  session_ = sessionOr->session;
  streamReady_ = false;
}

absl::StatusOr<OpNetSubstrateNodeStreamClient::DialCandidate>
OpNetSubstrateNodeStreamClient::_makeSessionForTarget(
    const std::string& target) const {
  const absl::StatusOr<std::string> canonicalTarget = canonicalizeTarget(target);
  if (!canonicalTarget.ok()) {
    return canonicalTarget.status();
  }
  const absl::StatusOr<std::string> dialTarget = normalizeDialTarget(*canonicalTarget);
  if (!dialTarget.ok()) {
    return dialTarget.status();
  }
  const absl::StatusOr<std::shared_ptr<::grpc::Channel>> channel =
      lumesof::base::net::buildGrpcChannel(*dialTarget, caCertPath_);
  if (!channel.ok()) {
    return channel.status();
  }
  std::shared_ptr<StubT> stub = OpNetSubstrateNodeService::NewStub(*channel);
  lumesof::base::grpc_utils::GrpcMultiplexedStreamSessionOptions sessionOptions;
  sessionOptions.allowAutoReopenOnSend = false;
  auto session = std::make_shared<SessionT>(
      stub,
      lumesof::base::grpc_utils::GrpcMultiplexedStreamRetryPolicy{},
      sessionOptions);
  return DialCandidate{.channel = *channel, .session = std::move(session)};
}

std::chrono::milliseconds OpNetSubstrateNodeStreamClient::_reconnectJitter()
    const {
  if (retryPolicy_.reconnectJitterMax.count() <= 0) {
    return std::chrono::milliseconds(0);
  }
  thread_local absl::BitGen bitGen;
  return std::chrono::milliseconds(absl::Uniform<int64_t>(
      absl::IntervalClosedClosed,
      bitGen,
      0,
      retryPolicy_.reconnectJitterMax.count()));
}

void OpNetSubstrateNodeStreamClient::_noteTimedOutTargets(
    const std::vector<std::string>& timedOutTargets,
    std::unordered_map<std::string, int>* timedOutAttemptsByTarget,
    std::unordered_set<std::string>* exhaustedTargets) const {
  for (const std::string& target : timedOutTargets) {
    const int count = ++(*timedOutAttemptsByTarget)[target];
    if (count >= retryPolicy_.maxTimedOutAttemptsPerTarget &&
        exhaustedTargets->insert(target).second) {
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient target timed out "
                        << count << " attempts; this operation dials the other"
                        << " targets first for "
                        << timedOutCoolOff(retryPolicy_).count()
                        << " ms target=" << target;
    }
  }
  for (const std::string& seed : seedTargets_) {
    if (!exhaustedTargets->contains(seed)) {
      return;
    }
  }
  // Every target timed out repeatedly: none is better than another, so the
  // operation keeps dialling them all until its retry time is spent.
  ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient every target timed out "
                    << retryPolicy_.maxTimedOutAttemptsPerTarget
                    << " attempts; dialling them all again";
  endTimedOutCoolOff(timedOutAttemptsByTarget, exhaustedTargets);
}

std::vector<std::string> OpNetSubstrateNodeStreamClient::_orderedTargetsForAttempt() const {
  const std::unordered_set<std::string> coolingDown = _coolingDownTargets();
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<std::string> orderedTargets;
  std::unordered_set<std::string> seenTargets;
  if (!leaderHint_.empty() && seenTargets.insert(leaderHint_).second) {
    orderedTargets.push_back(leaderHint_);
  }
  for (size_t offset = 0; offset < seedTargets_.size(); ++offset) {
    const size_t index = (nextSeedIndex_ + offset) % seedTargets_.size();
    const std::string& candidate = seedTargets_[index];
    if (!seenTargets.insert(candidate).second) {
      continue;
    }
    orderedTargets.push_back(candidate);
  }
  // A target that just failed goes behind every target that has not; the
  // order within each group is kept.
  std::stable_partition(
      orderedTargets.begin(),
      orderedTargets.end(),
      [&coolingDown](const std::string& target) {
        return !coolingDown.contains(target);
      });
  return orderedTargets;
}

std::unordered_set<std::string>
OpNetSubstrateNodeStreamClient::_coolingDownTargets() const {
  const SteadyTime now = std::chrono::steady_clock::now();
  std::unordered_set<std::string> coolingDown;
  std::lock_guard<std::mutex> lock(mutex_);
  for (const auto& [target, coolDownEnd] : coolDownEndByTarget_) {
    if (coolDownEnd > now) {
      coolingDown.insert(target);
    }
  }
  return coolingDown;
}

void OpNetSubstrateNodeStreamClient::_noteTargetFailed(
    const std::string& target) {
  const SteadyTime now = std::chrono::steady_clock::now();
  std::lock_guard<std::mutex> lock(mutex_);
  std::erase_if(coolDownEndByTarget_, [now](const auto& entry) {
    return entry.second <= now;
  });
  coolDownEndByTarget_[target] = now + retryPolicy_.failedTargetCooldown;
}

size_t OpNetSubstrateNodeStreamClient::_quorumFailureThreshold() const {
  return (seedTargets_.size() / 2) + 1;
}

bool OpNetSubstrateNodeStreamClient::_isSeedTarget(const absl::string_view target) const {
  return std::find(seedTargets_.begin(), seedTargets_.end(), target) != seedTargets_.end();
}

void OpNetSubstrateNodeStreamClient::_noteLeaderHint(const std::string& target) {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
}

bool OpNetSubstrateNodeStreamClient::_isCoolingDown(
    const std::string& target) const {
  return _coolingDownTargets().contains(target);
}

folly::coro::Task<absl::Status>
OpNetSubstrateNodeStreamClient::_co_probeCoolingTarget(std::string target) {
  std::shared_ptr<CoolingTargetProbe> probe;
  bool probesHere = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto [it, inserted] = probeByTarget_.try_emplace(target);
    if (inserted) {
      it->second = std::make_shared<CoolingTargetProbe>();
      probesHere = true;
    }
    probe = it->second;
  }
  if (!probesHere) {
    co_await probe->done;
    co_return probe->status;
  }
  absl::Status status;
  {
    auto reconnectLock = co_await reconnectMutex_.co_scoped_lock();
    bool alreadyThere = false;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      alreadyThere = target_ == target && streamReady_;
    }
    if (alreadyThere) {
      status = absl::OkStatus();
    } else {
      ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient probing a cooling-down"
                     << " target every other target redirects to target="
                     << target;
      const ReconnectResult reconnect =
          co_await _co_reconnectToTarget(target, true, {}, true);
      status = reconnect.status;
      if (status.ok()) {
        std::lock_guard<std::mutex> lock(mutex_);
        if (target_ != target) {
          // Its hello redirected the probe to another target, which now
          // holds the stream: the probed one did not take it.
          status = absl::UnavailableError(absl::StrCat(
              "probe of ", target, " was redirected to ", target_));
        }
      }
    }
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    probeByTarget_.erase(target);
  }
  probe->status = status;
  probe->done.post();
  co_return status;
}

void OpNetSubstrateNodeStreamClient::_endCoolDown(const std::string& target) {
  std::lock_guard<std::mutex> lock(mutex_);
  coolDownEndByTarget_.erase(target);
}

void OpNetSubstrateNodeStreamClient::_noteSuccessfulTarget(const std::string& target) {
  std::lock_guard<std::mutex> lock(mutex_);
  leaderHint_ = target;
  coolDownEndByTarget_.erase(target);
  const auto it = std::find(seedTargets_.begin(), seedTargets_.end(), target);
  if (it == seedTargets_.end()) {
    return;
  }
  const size_t index = static_cast<size_t>(std::distance(seedTargets_.begin(), it));
  nextSeedIndex_ = (index + 1) % seedTargets_.size();
}

std::shared_ptr<OpNetSubstrateNodeStreamClient::SessionT>
OpNetSubstrateNodeStreamClient::_sessionSnapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return session_;
}

OpNetSubstrateNodeStreamClient::StreamSnapshot
OpNetSubstrateNodeStreamClient::_streamSnapshot() const {
  // _co_reconnectToTarget installs a session and bumps the generation under
  // mutex_, so the pair read here always belongs together.
  std::lock_guard<std::mutex> lock(mutex_);
  return StreamSnapshot{
      .session = session_,
      .generation = reconnectGeneration_.load(),
      .target = target_,
  };
}

std::string OpNetSubstrateNodeStreamClient::_nextTargetNotIn(
    const std::unordered_set<std::string>& excludedTargets) const {
  for (const std::string& candidate : _orderedTargetsForAttempt()) {
    if (!excludedTargets.contains(candidate)) {
      return candidate;
    }
  }
  return "";
}

std::chrono::milliseconds OpNetSubstrateNodeStreamClient::_backoffForStep(
    const int step) const {
  std::chrono::milliseconds delay = retryPolicy_.initialBackoff;
  for (int i = 0; i < step && delay < retryPolicy_.maxBackoff; ++i) {
    delay *= 2;
  }
  return std::min(delay, retryPolicy_.maxBackoff);
}

folly::CancellationToken
OpNetSubstrateNodeStreamClient::_backoffCancellationToken() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return backoffCancellation_.getToken();
}

void OpNetSubstrateNodeStreamClient::_cancelBackoffs() {
  folly::CancellationSource cancelled;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    cancelled = std::exchange(backoffCancellation_, folly::CancellationSource());
  }
  // Outside mutex_: cancellation runs the sleepers' callbacks inline.
  cancelled.requestCancellation();
}

bool OpNetSubstrateNodeStreamClient::_isShutDown() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return shutDown_;
}

folly::coro::Task<void> OpNetSubstrateNodeStreamClient::_co_backoff(
    const std::chrono::milliseconds delay,
    folly::CancellationToken token) {
  // A coroutine sleep: the executor thread runs other operations meanwhile.
  // It ends early once `token` (from _backoffCancellationToken(), read before
  // the caller last checked for a cancellation) is cancelled by
  // cancelInFlightRequests() or co_shutdown(), so a cancelled operation
  // returns at once instead of after its backoff.
  if (retryPolicy_.sleep) {
    co_await folly::coro::co_withCancellation(
        std::move(token), retryPolicy_.sleep(delay));
    co_return;
  }
  co_await folly::coro::co_withCancellation(
      std::move(token),
      folly::coro::sleepReturnEarlyOnCancel(delay, streamClientTimekeeper()));
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::ReplaceOutcome>
OpNetSubstrateNodeStreamClient::_co_replaceStream(
    const uint64_t failedGeneration,
    const std::string& target,
    std::unordered_set<std::string> excludedTargets) {
  uint64_t attemptsBeforeWaiting = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    attemptsBeforeWaiting = replaceAttempts_;
  }
  auto reconnectLock = co_await reconnectMutex_.co_scoped_lock();
  if (reconnectGeneration_.load() != failedGeneration) {
    // Another operation replaced the failed stream while this one waited.
    co_return ReplaceOutcome{
        .status = absl::OkStatus(),
        .requestedTarget = target,
        .replacedHere = false,
        .attemptedHere = false,
    };
  }
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (replaceAttempts_ != attemptsBeforeWaiting &&
        isRetryableTransportStatus(lastReplaceStatus_)) {
      // Another operation just tried and failed in a way a retry can mend;
      // trying again at once would only repeat it. The caller backs off and
      // moves on. A failure no retry mends (a bad target) is that operation's
      // own: this one still tries its target.
      co_return ReplaceOutcome{
          .status = lastReplaceStatus_,
          .requestedTarget = lastReplaceTarget_,
          .replacedHere = false,
          .attemptedHere = false,
      };
    }
  }
  ReconnectResult reconnect =
      co_await _co_reconnectToTarget(target, true, std::move(excludedTargets));
  {
    std::lock_guard<std::mutex> lock(mutex_);
    ++replaceAttempts_;
    lastReplaceStatus_ = reconnect.status;
    lastReplaceTarget_ = target;
  }
  co_return ReplaceOutcome{
      .status = reconnect.status,
      .requestedTarget = target,
      .replacedHere = reconnect.status.ok(),
      .attemptedHere = true,
      .timedOutTargets = std::move(reconnect.timedOutTargets),
  };
}

OpNetSubstrateNodeStreamClient::OperationOutcome
OpNetSubstrateNodeStreamClient::_statusOutcome(const absl::Status& status) {
  return OperationOutcome{
      .status = status,
      .redirectTarget = "",
  };
}

OpNetSubstrateNodeStreamClient::OperationOutcome
OpNetSubstrateNodeStreamClient::_redirectOutcome(
    const std::string& redirectTarget) {
  return OperationOutcome{
      .status = absl::OkStatus(),
      .redirectTarget = redirectTarget,
  };
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::OperationOutcome>
OpNetSubstrateNodeStreamClient::_co_handshakeSession(
    const std::shared_ptr<SessionT>& session,
    const std::string& reachableAddress) {
  if (session == nullptr) {
    co_return _statusOutcome(
        absl::FailedPreconditionError("session must be provided"));
  }
  OpNetSubstrateDataPlaneHelloRequest helloRequest;
  helloRequest.set_reachable_address(reachableAddress);
  const absl::StatusOr<OpNetSubstrateStreamTraits::RedirectOutcome<
      OpNetSubstrateDataPlaneHelloResponse>>
      helloResponse =
      co_await session->co_sendRequest(
          helloRequest, "opnet-substrate-stream-hello");
  if (!helloResponse.ok()) {
    co_return _statusOutcome(helloResponse.status());
  }
  if (helloResponse->hasRedirect) {
    co_return _redirectOutcome(helloResponse->redirectTarget);
  }
  co_return _statusOutcome(absl::OkStatus());
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::OperationOutcome>
OpNetSubstrateNodeStreamClient::_co_handshakeUntilCancelled(
    std::shared_ptr<SessionT> session,
    std::string reachableAddress) {
  const folly::CancellationToken& token =
      co_await folly::coro::co_current_cancellation_token;
  // The hello waits on a response no cancellation reaches; cancelling the
  // call fails it at once. The callback runs on the timer thread every
  // client's deadlines share, so it only cancels: the reconnect's
  // co_shutdown() of the session joins its reader. Captures the session by
  // value.
  folly::CancellationCallback cancelOnDeadline(token, [session]() {
    session->cancelCallNow(absl::UnavailableError(
        "hello cancelled at the reconnect attempt deadline"));
  });
  co_return co_await _co_handshakeSession(session, reachableAddress);
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::HandshakeResult>
OpNetSubstrateNodeStreamClient::_co_handshakeWithinDeadline(
    std::shared_ptr<SessionT> session,
    std::string reachableAddress,
    const SteadyTime deadline) {
  const auto remaining =
      std::chrono::duration_cast<std::chrono::milliseconds>(
          deadline - std::chrono::steady_clock::now());
  if (remaining.count() <= 0) {
    co_return HandshakeResult{
        .outcome = _statusOutcome(absl::UnavailableError(
            "hello not sent: the reconnect attempt deadline is spent")),
        .timedOut = true,
    };
  }
  folly::Try<OperationOutcome> outcome = co_await folly::coro::co_awaitTry(
      folly::coro::timeout(
          _co_handshakeUntilCancelled(session, reachableAddress),
          remaining,
          streamClientTimekeeper()));
  if (outcome.hasException<folly::FutureTimeout>()) {
    co_return HandshakeResult{
        .outcome = _statusOutcome(absl::UnavailableError(absl::StrCat(
            "hello not answered within the reconnect attempt deadline of ",
            retryPolicy_.attemptDeadline.count(), " ms"))),
        .timedOut = true,
    };
  }
  if (outcome.hasException()) {
    co_return HandshakeResult{
        .outcome = _statusOutcome(absl::InternalError(absl::StrCat(
            "hello failed: ", outcome.exception().what().toStdString()))),
        .timedOut = false,
    };
  }
  co_return HandshakeResult{.outcome = std::move(*outcome), .timedOut = false};
}

folly::coro::Task<absl::Status>
OpNetSubstrateNodeStreamClient::_co_awaitChannelReady(
    std::shared_ptr<::grpc::Channel> channel,
    const SteadyTime deadline) {
  grpc_connectivity_state state = channel->GetState(true);
  while (state != GRPC_CHANNEL_READY) {
    if (state == GRPC_CHANNEL_TRANSIENT_FAILURE ||
        state == GRPC_CHANNEL_SHUTDOWN) {
      co_return absl::UnavailableError(absl::StrCat(
          "channel failed to connect state=", static_cast<int>(state)));
    }
    const auto now = std::chrono::steady_clock::now();
    if (now >= deadline) {
      co_return absl::DeadlineExceededError(absl::StrCat(
          "channel still connecting at the reconnect attempt deadline state=",
          static_cast<int>(state)));
    }
    co_await folly::coro::sleep(
        std::chrono::duration_cast<folly::HighResDuration>(
            std::min<std::chrono::steady_clock::duration>(
                kChannelReadyPollInterval, deadline - now)),
        streamClientTimekeeper());
    state = channel->GetState(true);
  }
  co_return absl::OkStatus();
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::ReconnectResult>
OpNetSubstrateNodeStreamClient::_co_reconnectToTarget(
    const std::string& target,
    const bool forceRestart,
    std::unordered_set<std::string> excludedTargets,
    const bool onlyRequestedTarget) {
  const auto reconnectStart = std::chrono::steady_clock::now();
  auto episode = std::make_shared<
      std::vector<OpNetSubstrateHandshakeLatencyRecorder::Attempt>>();
  ReconnectResult result = co_await _co_reconnectAttempts(
      target,
      forceRestart,
      std::move(excludedTargets),
      episode,
      onlyRequestedTarget);
  if (!episode->empty()) {
    // One line per reconnect episode: every target dialled, how each attempt
    // ended and how long its connect and handshake took (-1: not reached).
    std::string attempts;
    for (const OpNetSubstrateHandshakeLatencyRecorder::Attempt& attempt :
         *episode) {
      absl::StrAppend(
          &attempts, attempts.empty() ? "" : ",", attempt.target, ":",
          OpNetSubstrateHandshakeLatencyRecorder::outcomeName(attempt.outcome),
          ":", attempt.connect.count(), ":", attempt.handshake.count());
    }
    ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient reconnect episode"
                   << " status=" << result.status
                   << " after_failure=" << forceRestart
                   << " attempts=" << episode->size()
                   << " timed_out=" << result.timedOutTargets.size()
                   << " elapsed_ms=" << millisSince(reconnectStart)
                   << " attempt_deadline_ms="
                   << retryPolicy_.attemptDeadline.count()
                   << " target:outcome:connect_ms:handshake_ms=" << attempts;
    if (forceRestart) {
      // A failover is reported when its reconnect ends, not merged into the
      // window of whatever attempt comes next.
      OpNetSubstrateHandshakeLatencyRecorder::instance().flush();
    }
  }
  co_return result;
}

folly::coro::Task<OpNetSubstrateNodeStreamClient::ReconnectResult>
OpNetSubstrateNodeStreamClient::_co_reconnectAttempts(
    std::string target,
    const bool forceRestart,
    std::unordered_set<std::string> excludedTargets,
    std::shared_ptr<std::vector<OpNetSubstrateHandshakeLatencyRecorder::Attempt>>
        episode,
    const bool onlyRequestedTarget) {
  const auto reconnectStart = std::chrono::steady_clock::now();
  ReconnectResult result;
  const auto finish = [&result](absl::Status status) -> ReconnectResult {
    result.status = std::move(status);
    return std::move(result);
  };
  const auto recordAttempt =
      [this, &episode, forceRestart](
          const std::string& attemptTarget,
          const HandshakeOutcome outcome,
          const std::chrono::milliseconds connect,
          const std::chrono::milliseconds handshake) {
        OpNetSubstrateHandshakeLatencyRecorder::Attempt attempt{
            .target = attemptTarget,
            .afterFailure = forceRestart,
            .outcome = outcome,
            .connect = connect,
            .handshake = handshake,
        };
        OpNetSubstrateHandshakeLatencyRecorder::instance().record(attempt);
        episode->push_back(std::move(attempt));
      };
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect start"
               << " requested_target=" << target
               << " force_restart=" << forceRestart
               << " max_attempts=" << maxRedirectAttempts_;
  const absl::StatusOr<std::string> canonicalRequestedTarget =
      canonicalizeTarget(target);
  if (!canonicalRequestedTarget.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - reconnectStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect invalid target"
                 << " requested_target=" << target
                 << " error=" << canonicalRequestedTarget.status()
                 << " elapsed_ms=" << elapsedMs;
    co_return finish(canonicalRequestedTarget.status());
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (shutDown_) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect refused: shut down"
                   << " requested_target=" << *canonicalRequestedTarget;
      co_return finish(absl::CancelledError("node stream client shut down"));
    }
    if (target_ == *canonicalRequestedTarget && streamReady_ && !forceRestart) {
      const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - reconnectStart)
                                 .count();
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect skipped"
                   << " target=" << *canonicalRequestedTarget
                   << " reason=stream_already_ready"
                   << " elapsed_ms=" << elapsedMs;
      co_return finish(absl::OkStatus());
    }
  }

  std::optional<std::string> preferredTarget = *canonicalRequestedTarget;
  // A probe dials the requested target alone: with nothing else to try, it
  // is never deferred.
  const std::vector<std::string> orderedTargets = onlyRequestedTarget
      ? std::vector<std::string>{}
      : _orderedTargetsForAttempt();
  // Targets that failed recently, for this client: a preferred target among
  // them (the requested one, or a redirect's) waits behind every target that
  // has not, and is tried after them.
  const std::unordered_set<std::string> coolingDownTargets =
      _coolingDownTargets();
  std::vector<std::string> deferredTargets;
  size_t nextDeferredIndex = 0;
  std::unordered_set<std::string> retryableFailedSeedTargets;
  std::unordered_set<std::string> visitedRedirectTargets;
  // Targets whose attempt in this sequence failed in a way a retry can mend
  // (a timeout included).
  std::unordered_set<std::string> failedHereTargets;
  size_t nextSeedIndex = 0;
  int redirectHops = 0;
  int attempt = 0;
  while (preferredTarget.has_value() || nextSeedIndex < orderedTargets.size() ||
         nextDeferredIndex < deferredTargets.size()) {
    std::string currentTarget;
    bool wasDeferred = false;
    if (preferredTarget.has_value()) {
      currentTarget = *preferredTarget;
      preferredTarget.reset();
    } else if (nextSeedIndex < orderedTargets.size()) {
      currentTarget = orderedTargets[nextSeedIndex++];
    } else {
      currentTarget = deferredTargets[nextDeferredIndex++];
      wasDeferred = true;
    }
    if (!wasDeferred && (coolingDownTargets.contains(currentTarget) ||
                         excludedTargets.contains(currentTarget))) {
      // A target that has not failed recently and is still to be tried in
      // this sequence goes first. Cooling-down seeds sort last, so a seed
      // reached here has none ahead of it; only a preferred target, or one
      // the operation cools off from after its timeouts (excludedTargets),
      // can.
      const bool healthyTargetLeft = std::any_of(
          orderedTargets.begin() + static_cast<std::ptrdiff_t>(nextSeedIndex),
          orderedTargets.end(),
          [&](const std::string& candidate) {
            return candidate != currentTarget &&
                !coolingDownTargets.contains(candidate) &&
                !excludedTargets.contains(candidate) &&
                !failedHereTargets.contains(candidate);
          });
      if (healthyTargetLeft) {
        LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient reconnect defers a"
                     << " target that failed recently target=" << currentTarget;
        deferredTargets.push_back(currentTarget);
        continue;
      }
    }
    if (failedHereTargets.contains(currentTarget)) {
      // The requested target comes first and again in the seed order; once it
      // failed in this sequence, a second try costs a second deadline.
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient reconnect skips a target"
                   << " that already failed in this sequence target="
                   << currentTarget;
      continue;
    }
    ++attempt;
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect attempt"
                 << " attempt=" << attempt
                 << " max_attempts=" << maxRedirectAttempts_
                 << " target=" << currentTarget
                 << " force_restart=" << forceRestart;
    LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient reconnect attempt="
                 << attempt
                 << " max_attempts=" << maxRedirectAttempts_
                 << " target=" << currentTarget
                 << " force_restart=" << forceRestart;
    const absl::StatusOr<DialCandidate> candidateOr =
        _makeSessionForTarget(currentTarget);
    if (!candidateOr.ok()) {
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient reconnect failed: "
                        << "session creation error on attempt=" << attempt
                        << " target=" << currentTarget
                        << " error=" << candidateOr.status();
      const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - reconnectStart)
                                 .count();
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect failed"
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " phase=create_session"
                   << " error=" << candidateOr.status()
                   << " elapsed_ms=" << elapsedMs;
      co_return finish(candidateOr.status());
    }
    std::shared_ptr<SessionT> newSession = candidateOr->session;

    // One deadline bounds the whole attempt: connect, stream start and hello.
    const auto attemptStart = std::chrono::steady_clock::now();
    const SteadyTime attemptDeadline =
        attemptStart + retryPolicy_.attemptDeadline;
    const absl::Status connectStatus =
        co_await _co_awaitChannelReady(candidateOr->channel, attemptDeadline);
    const auto connectElapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - attemptStart);
    absl::Status startStatus = connectStatus;
    if (connectStatus.ok()) {
      startStatus = co_await newSession->co_start();
    } else if (connectStatus.code() == absl::StatusCode::kDeadlineExceeded) {
      startStatus = absl::UnavailableError(absl::StrCat(
          "connect to ", currentTarget, " timed out after ",
          retryPolicy_.attemptDeadline.count(), " ms: ",
          connectStatus.message()));
    }
    if (!startStatus.ok()) {
      const bool timedOut =
          connectStatus.code() == absl::StatusCode::kDeadlineExceeded;
      recordAttempt(
          currentTarget,
          timedOut ? HandshakeOutcome::kConnectTimeout
                   : (connectStatus.ok() ? HandshakeOutcome::kStartFailed
                                         : HandshakeOutcome::kConnectFailed),
          connectElapsed,
          std::chrono::milliseconds(-1));
      if (timedOut) {
        result.timedOutTargets.push_back(currentTarget);
        ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient reconnect attempt"
                       << " timed out connecting; trying the next target"
                       << " attempt=" << attempt
                       << " target=" << currentTarget
                       << " deadline_ms="
                       << retryPolicy_.attemptDeadline.count();
      }
      co_await newSession->co_shutdown();
      if (timedOut || isRetryableTransportStatus(startStatus)) {
        _noteTargetFailed(currentTarget);
      }
      if (isRetryableTransportStatus(startStatus)) {
        failedHereTargets.insert(currentTarget);
        if (_isSeedTarget(currentTarget)) {
          retryableFailedSeedTargets.insert(currentTarget);
        }
        if (retryableFailedSeedTargets.size() >= _quorumFailureThreshold()) {
          co_return finish(absl::UnavailableError(
              "reconnect failed after retryable transport errors from a majority of targets"));
        }
        continue;
      }
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient reconnect failed: "
                        << "stream start error on attempt=" << attempt
                        << " target=" << currentTarget
                        << " error=" << startStatus;
      const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - reconnectStart)
                                 .count();
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect failed"
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " phase=start_stream"
                   << " error=" << startStatus
                   << " elapsed_ms=" << elapsedMs;
      co_return finish(startStatus);
    }

    const auto handshakeStart = std::chrono::steady_clock::now();
    const HandshakeResult handshake = co_await _co_handshakeWithinDeadline(
        newSession, currentTarget, attemptDeadline);
    const OperationOutcome& handshakeOutcome = handshake.outcome;
    const auto handshakeElapsed =
        std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now() - handshakeStart);
    recordAttempt(
        currentTarget,
        handshake.timedOut
            ? HandshakeOutcome::kHelloTimeout
            : (!handshakeOutcome.redirectTarget.empty()
                   ? HandshakeOutcome::kRedirect
                   : (handshakeOutcome.status.ok()
                          ? HandshakeOutcome::kOk
                          : HandshakeOutcome::kHelloFailed)),
        connectElapsed,
        handshakeElapsed);
    if (handshakeOutcome.status.ok()) {
      // It answered its hello, if only with a redirect: it is up.
      _endCoolDown(currentTarget);
    }
    if (handshake.timedOut) {
      _noteTargetFailed(currentTarget);
      result.timedOutTargets.push_back(currentTarget);
      ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient reconnect attempt"
                     << " timed out waiting for the hello; trying the next"
                     << " target attempt=" << attempt
                     << " target=" << currentTarget
                     << " deadline_ms=" << retryPolicy_.attemptDeadline.count();
    }
    if (!handshakeOutcome.redirectTarget.empty()) {
      ABSL_CHECK(handshakeOutcome.status.ok())
          << "redirect outcome must not carry non-ok status status="
          << handshakeOutcome.status;
      const absl::StatusOr<std::string> canonicalRedirectTarget =
          canonicalizeTarget(handshakeOutcome.redirectTarget);
      if (!canonicalRedirectTarget.ok()) {
        co_await newSession->co_shutdown();
        ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient reconnect failed: "
                          << "redirect target canonicalization error on attempt="
                          << attempt
                          << " redirect_target="
                          << handshakeOutcome.redirectTarget
                          << " error=" << canonicalRedirectTarget.status();
        const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - reconnectStart)
                                   .count();
        ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect failed"
                     << " attempt=" << attempt
                     << " target=" << currentTarget
                     << " phase=canonicalize_redirect"
                     << " redirect_target=" << handshakeOutcome.redirectTarget
                     << " error=" << canonicalRedirectTarget.status()
                     << " elapsed_ms=" << elapsedMs;
        co_return finish(canonicalRedirectTarget.status());
      }
      if (*canonicalRedirectTarget == currentTarget) {
        co_await newSession->co_shutdown();
        ABSL_LOG(WARNING)
            << "OpNetSubstrateNodeStreamClient reconnect self-redirect "
               "observed; trying next target target="
            << currentTarget;
        visitedRedirectTargets.insert(currentTarget);
        ++redirectHops;
        if (redirectHops > maxRedirectAttempts_) {
          co_return finish(absl::UnavailableError(
              "reconnect failed after maximum redirect attempts"));
        }
        while (
            nextSeedIndex < orderedTargets.size() &&
            orderedTargets[nextSeedIndex] == currentTarget) {
          ++nextSeedIndex;
        }
        if (nextSeedIndex < orderedTargets.size()) {
          preferredTarget = orderedTargets[nextSeedIndex++];
          _noteLeaderHint(*preferredTarget);
        }
        continue;
      }
      if (visitedRedirectTargets.contains(*canonicalRedirectTarget)) {
        co_await newSession->co_shutdown();
        ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient reconnect failed: "
                          << "redirect loop detected on attempt=" << attempt
                          << " current_target=" << currentTarget
                          << " redirect_target=" << *canonicalRedirectTarget;
        const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                   std::chrono::steady_clock::now() - reconnectStart)
                                   .count();
        ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect failed"
                     << " attempt=" << attempt
                     << " target=" << currentTarget
                     << " phase=redirect_loop"
                     << " redirect_target=" << *canonicalRedirectTarget
                     << " elapsed_ms=" << elapsedMs;
        co_return finish(absl::UnavailableError(
            absl::StrCat(
                "redirect loop detected during reconnect target=",
                *canonicalRedirectTarget)));
      }
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient reconnect redirect"
                   << " attempt=" << attempt
                   << " from=" << currentTarget
                   << " to=" << *canonicalRedirectTarget;
      visitedRedirectTargets.insert(currentTarget);
      _noteLeaderHint(*canonicalRedirectTarget);
      preferredTarget = *canonicalRedirectTarget;
      ++redirectHops;
      if (redirectHops > maxRedirectAttempts_) {
        co_await newSession->co_shutdown();
        co_return finish(absl::UnavailableError(
            "reconnect failed after maximum redirect attempts"));
      }
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect redirected"
                   << " attempt=" << attempt
                   << " redirect_target=" << *canonicalRedirectTarget;
      co_await newSession->co_shutdown();
      continue;
    }
    if (!handshakeOutcome.status.ok()) {
      co_await newSession->co_shutdown();
      if (isRetryableTransportStatus(handshakeOutcome.status)) {
        _noteTargetFailed(currentTarget);
        failedHereTargets.insert(currentTarget);
        if (_isSeedTarget(currentTarget)) {
          retryableFailedSeedTargets.insert(currentTarget);
        }
        if (retryableFailedSeedTargets.size() >= _quorumFailureThreshold()) {
          co_return finish(absl::UnavailableError(
              "reconnect failed after retryable hello failures from a majority of targets"));
        }
        continue;
      }
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient reconnect failed: "
                        << "hello handshake error on attempt=" << attempt
                        << " target=" << currentTarget
                        << " error=" << handshakeOutcome.status;
      const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - reconnectStart)
                                 .count();
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect failed"
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " phase=hello"
                   << " error=" << handshakeOutcome.status
                   << " elapsed_ms=" << elapsedMs;
      co_return finish(handshakeOutcome.status);
    }

    std::shared_ptr<SessionT> oldSession;
    bool shutDownDuringReconnect = false;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      if (shutDown_) {
        // co_shutdown() ran while this session was opening; installing it
        // would leave an open stream on a client that is gone.
        shutDownDuringReconnect = true;
        oldSession = std::move(newSession);
      } else if (!forceRestart && target_ == currentTarget && streamReady_) {
        oldSession = std::move(newSession);
      } else {
        oldSession = std::move(session_);
        target_ = currentTarget;
        session_ = std::move(newSession);
        streamReady_ = true;
        if (streamInstalled_) {
          reconnectGeneration_.fetch_add(1);
        }
        streamInstalled_ = true;
      }
    }

    if (oldSession != nullptr) {
      co_await oldSession->co_shutdown();
    }
    if (shutDownDuringReconnect) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect abandoned:"
                   << " shut down while connecting target=" << currentTarget;
      co_return finish(absl::CancelledError("node stream client shut down"));
    }
    _noteSuccessfulTarget(currentTarget);
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - reconnectStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient reconnect completed"
                 << " target=" << currentTarget
                 << " elapsed_ms=" << elapsedMs;
    co_return finish(absl::OkStatus());
  }

  co_return finish(absl::UnavailableError("reconnect exhausted candidate targets"));
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::_co_withRedirects(
    const absl::string_view operation,
    const std::function<folly::coro::Task<OperationOutcome>(
        const std::shared_ptr<SessionT>&)>& operationFn,
    const std::optional<SteadyTime> operationDeadline,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  if (!operationFn) {
    co_return absl::InvalidArgumentError("operationFn must be provided");
  }

  const auto operationStart = std::chrono::steady_clock::now();
  // Substrate design §7: retryable failures are retried for a bounded time
  // that covers an election and the new leader's replay, never past the
  // operation's own deadline.
  SteadyTime retryEnd = operationStart + retryPolicy_.retryBudget;
  if (operationDeadline.has_value()) {
    retryEnd = std::min(retryEnd, *operationDeadline);
  }
  const uint64_t cancelGenerationAtStart = cancelGeneration_.load();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient operation start"
               << " operation=" << operation
               << " retry_budget_ms="
               << std::chrono::duration_cast<std::chrono::milliseconds>(
                      retryEnd - operationStart)
                      .count();
  const auto cancelledStatus = [this, operation]() {
    if (_isShutDown()) {
      return absl::CancelledError(
          absl::StrCat(operation, " cancelled: node stream client shut down"));
    }
    return absl::CancelledError(
        absl::StrCat(operation, " cancelled by cancelInFlightRequests"));
  };
  // A shut-down client never dials again, so nothing a retry does can help:
  // an operation that started as co_shutdown() ran returns at once rather
  // than rotating through targets the closed client refuses to dial.
  const auto isCancelled = [this, cancelGenerationAtStart]() {
    return _isShutDown() || cancelGeneration_.load() != cancelGenerationAtStart;
  };

  // Targets that failed this operation: in transport, by refusing it as a
  // replica without a leader ("leader required" with no redirect), or by a
  // reconnect to them that failed. The operation moves to a target not in this
  // set until every known target is in it. After a leader dies, the replicas
  // still replaying can keep naming it, and the dead leader's address keeps
  // failing; retrying either one spends the whole budget on a dead target.
  std::unordered_set<std::string> failedTargets;
  // Targets that redirected this operation to a failed target.
  std::unordered_set<std::string> redirectedToFailedTargets;
  // Reconnect attempts of this operation that hit the attempt deadline, per
  // target, and the targets that reached the limit: for a while this
  // operation's reconnects dial the other targets instead (timedOutCoolOff).
  TimedOutTargets timedOut{.coolOffLength = timedOutCoolOff(retryPolicy_)};
  // Where the stream must move before the next attempt, when it must, and the
  // generation of the stream whose failure asked for the move.
  std::optional<std::string> reconnectTarget;
  uint64_t failedGeneration = 0;
  int backoffStep = 0;
  absl::Status lastStatus = absl::UnavailableError(
      absl::StrCat(operation, " not attempted"));
  // The next target after `failedTarget` failed: one not yet failed, or, once
  // every known target has, the first known target again.
  const auto rotateAwayFrom = [this, &failedTargets, &timedOut](
                                  const std::string& failedTarget) -> std::string {
    failedTargets.insert(failedTarget);
    const std::unordered_set<std::string>& coolingOff = timedOut.coolingOffNow();
    std::unordered_set<std::string> excluded = failedTargets;
    excluded.insert(coolingOff.begin(), coolingOff.end());
    std::string next = _nextTargetNotIn(excluded);
    if (next.empty()) {
      failedTargets.clear();
      next = _nextTargetNotIn(coolingOff);
    }
    return next.empty() ? failedTarget : next;
  };
  // Ends the operation once its retry time is spent.
  const auto giveUp = [&](const int attempt) -> absl::Status {
    const int64_t elapsedMs = millisSince(operationStart);
    ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient " << operation
                      << " final failure: retry time spent"
                      << " attempts=" << attempt
                      << " elapsed_ms=" << elapsedMs
                      << " deadline_bound="
                      << (operationDeadline.has_value() &&
                          *operationDeadline <=
                              operationStart + retryPolicy_.retryBudget)
                      << " last_error=" << lastStatus;
    // A transport CANCELLED here is the stream's, not the caller's: only
    // cancelInFlightRequests() and co_shutdown() answer CANCELLED.
    return absl::UnavailableError(absl::StrCat(
        operation, " failed after retrying for ", elapsedMs, " ms: ",
        lastStatus.ToString()));
  };

  for (int attempt = 1;; ++attempt) {
    if (isCancelled()) {
      ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                     << " cancelled before attempt=" << attempt;
      co_return cancelledStatus();
    }
    if (reconnectTarget.has_value() &&
        reconnectGeneration_.load() != failedGeneration) {
      // Another operation already replaced the stream that failed; this one
      // sends again on the new stream and replaces nothing.
      reconnectTarget.reset();
    }
    if (reconnectTarget.has_value()) {
      // Read before the check below, so a cancellation after the check still
      // cuts the backoff short.
      folly::CancellationToken backoffToken = _backoffCancellationToken();
      if (isCancelled()) {
        co_return cancelledStatus();
      }
      const std::string requestedTarget = *reconnectTarget;
      reconnectTarget.reset();
      const std::chrono::milliseconds backoff =
          _backoffForStep(backoffStep++) + _reconnectJitter();
      if (std::chrono::steady_clock::now() + backoff >= retryEnd) {
        co_return giveUp(attempt);
      }
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient backing off before reconnect"
                   << " operation=" << operation
                   << " attempt=" << attempt
                   << " reconnect_target=" << requestedTarget
                   << " backoff_ms=" << backoff.count();
      co_await _co_backoff(backoff, std::move(backoffToken));
      if (isCancelled()) {
        ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                       << " cancelled while backing off attempt=" << attempt;
        co_return cancelledStatus();
      }
      const ReplaceOutcome replaced = co_await _co_replaceStream(
          failedGeneration, requestedTarget, timedOut.coolingOffNow());
      timedOut.add(
          replaced.timedOutTargets, [this](const auto&... args) {
            _noteTimedOutTargets(args...);
          });
      if (isCancelled()) {
        ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                       << " cancelled while reconnecting attempt=" << attempt;
        co_return cancelledStatus();
      }
      if (!replaced.status.ok()) {
        if (!isRetryableTransportStatus(replaced.status)) {
          ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient " << operation
                            << " failed during reconnect"
                            << " attempt=" << attempt
                            << " reconnect_target=" << replaced.requestedTarget
                            << " error=" << replaced.status;
          co_return replaced.status;
        }
        lastStatus = replaced.status;
        reconnectTarget = rotateAwayFrom(replaced.requestedTarget);
        if (replaced.attemptedHere) {
          ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                         << " reconnect failed; trying another target"
                         << " attempt=" << attempt
                         << " failed_target=" << replaced.requestedTarget
                         << " next_target=" << *reconnectTarget
                         << " error=" << replaced.status;
        } else {
          // Another operation's reconnect failed and logged it.
          LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient " << operation
                       << " took over a failed reconnect; trying another target"
                       << " attempt=" << attempt
                       << " failed_target=" << replaced.requestedTarget
                       << " next_target=" << *reconnectTarget;
        }
        continue;
      }
      if (replaced.replacedHere) {
        // The reconnect skips a requested target that does not answer and
        // installs the stream on another, so that target failed too.
        const absl::StatusOr<std::string> canonicalRequested =
            canonicalizeTarget(requestedTarget);
        const StreamSnapshot installed = _streamSnapshot();
        if (canonicalRequested.ok() && *canonicalRequested != installed.target) {
          failedTargets.insert(*canonicalRequested);
        }
      }
    }

    const StreamSnapshot stream = _streamSnapshot();
    const std::string& currentTarget = stream.target;
    if (sendOnlyOnGeneration.has_value() &&
        stream.generation != *sendOnlyOnGeneration) {
      // The caller acts on a reconnect before this operation may go out
      // again; sending it would park a long poll on the new stream first.
      ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                     << " not sent: the stream reconnected"
                     << " attempt=" << attempt
                     << " expected_generation=" << *sendOnlyOnGeneration
                     << " generation=" << stream.generation
                     << " target=" << currentTarget;
      co_return absl::AbortedError(absl::StrCat(
          kStreamReconnectedBeforeSendPrefix, ": ", operation,
          " expected stream generation ", *sendOnlyOnGeneration,
          ", stream is at ", stream.generation));
    }
    LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient operation attempt"
                 << " operation=" << operation
                 << " attempt=" << attempt
                 << " target=" << currentTarget
                 << " generation=" << stream.generation;

    const OperationOutcome outcome = co_await operationFn(stream.session);
    if (outcome.status.ok() && outcome.redirectTarget.empty()) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient operation completed"
                   << " operation=" << operation
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " elapsed_ms=" << millisSince(operationStart);
      co_return absl::OkStatus();
    }
    if (isCancelled()) {
      // Retrying would send the cancelled operation again, which for a long
      // poll parks the caller that the cancellation exists to release.
      ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                     << " cancelled in flight attempt=" << attempt
                     << " target=" << currentTarget
                     << " status=" << outcome.status;
      co_return cancelledStatus();
    }
    if (!outcome.redirectTarget.empty()) {
      ABSL_CHECK(outcome.status.ok())
          << "redirect outcome must not carry non-ok status operation="
          << operation << " status=" << outcome.status;
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient redirect received"
                   << " operation=" << operation
                   << " attempt=" << attempt
                   << " from=" << currentTarget
                   << " to=" << outcome.redirectTarget;
      lastStatus = absl::UnavailableError(absl::StrCat(
          "redirected from ", currentTarget, " to ", outcome.redirectTarget));
      failedGeneration = stream.generation;
      reconnectTarget = outcome.redirectTarget;
      const absl::StatusOr<std::string> canonicalRedirect =
          canonicalizeTarget(outcome.redirectTarget);
      if (canonicalRedirect.ok() &&
          (failedTargets.contains(*canonicalRedirect) ||
           timedOut.coolingOffNow().contains(*canonicalRedirect) ||
           _isCoolingDown(*canonicalRedirect))) {
        // A replica that has not yet seen the new leader names the one that
        // failed. Try a target that neither failed nor pointed back first;
        // follow the redirect once every other target has, ending this
        // operation's cool-off from it: a leader whose hello timed out while
        // the followers still name it is dialled again, not skipped.
        redirectedToFailedTargets.insert(currentTarget);
        std::unordered_set<std::string> excludedTargets = failedTargets;
        excludedTargets.insert(
            redirectedToFailedTargets.begin(), redirectedToFailedTargets.end());
        excludedTargets.insert(*canonicalRedirect);
        const std::string alternateTarget = _nextTargetNotIn(excludedTargets);
        if (!alternateTarget.empty()) {
          ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient " << operation
                         << " redirect to a failed target not followed"
                         << " attempt=" << attempt
                         << " from=" << currentTarget
                         << " to=" << *canonicalRedirect
                         << " trying=" << alternateTarget;
          reconnectTarget = alternateTarget;
        } else {
          redirectedToFailedTargets.clear();
          failedTargets.erase(*canonicalRedirect);
          timedOut.coolingOff.erase(*canonicalRedirect);
          timedOut.attemptsByTarget.erase(*canonicalRedirect);
          if (_isCoolingDown(*canonicalRedirect)) {
            // A reconnect would try it after the followers, whose hellos
            // always answer, and install the stream on one of them again.
            // Probe it instead: one dial for the whole client, which a live
            // leader answers (ending its cool-down) and a dead one costs one
            // deadline of, however many operations are redirected to it.
            reconnectTarget.reset();
            folly::CancellationToken backoffToken = _backoffCancellationToken();
            const absl::Status probed =
                co_await _co_probeCoolingTarget(*canonicalRedirect);
            if (isCancelled()) {
              co_return cancelledStatus();
            }
            if (!probed.ok()) {
              if (!isRetryableTransportStatus(probed)) {
                co_return probed;
              }
              lastStatus = probed;
              failedTargets.insert(*canonicalRedirect);
              const std::chrono::milliseconds backoff =
                  _backoffForStep(backoffStep++) + _reconnectJitter();
              if (std::chrono::steady_clock::now() + backoff >= retryEnd) {
                co_return giveUp(attempt);
              }
              co_await _co_backoff(backoff, std::move(backoffToken));
              if (isCancelled()) {
                co_return cancelledStatus();
              }
            }
          }
        }
      }
      continue;
    }

    if (isRetryableTransportStatus(outcome.status)) {
      lastStatus = outcome.status;
      if (reconnectGeneration_.load() != stream.generation) {
        // The stream this attempt used was replaced underneath it (by another
        // operation's reconnect, which is what failed it): send again on the
        // new stream instead of replacing that one too.
        if (std::chrono::steady_clock::now() >= retryEnd) {
          co_return giveUp(attempt);
        }
        LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient resend on new stream"
                     << " operation=" << operation
                     << " attempt=" << attempt
                     << " failed_generation=" << stream.generation
                     << " error=" << outcome.status;
        continue;
      }
      // The current stream failed, or a replica refused as "leader required"
      // with no leader to redirect to: retrying the same target would fail
      // the same way, so move to another.
      failedGeneration = stream.generation;
      reconnectTarget = rotateAwayFrom(currentTarget);
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient transient retry"
                   << " operation=" << operation
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " next_target=" << *reconnectTarget
                   << " error=" << outcome.status;
      continue;
    }

    const int64_t elapsedMs = millisSince(operationStart);
    if (isLongPollExpiry(operation, outcome.status, elapsedMs)) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient " << operation
                   << " long poll expired"
                   << " attempt=" << attempt
                   << " target=" << currentTarget
                   << " status=" << outcome.status
                   << " elapsed_ms=" << elapsedMs;
    } else {
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient " << operation
                        << " final failure"
                        << " attempt=" << attempt
                        << " target=" << currentTarget
                        << " error=" << outcome.status;
    }
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient operation failed"
                 << " operation=" << operation
                 << " attempt=" << attempt
                 << " target=" << currentTarget
                 << " error=" << outcome.status
                 << " elapsed_ms=" << elapsedMs;
    co_return outcome.status;
  }
}

uint64_t OpNetSubstrateNodeStreamClient::reconnectGeneration() const {
  return reconnectGeneration_.load();
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_start() {
  const auto startTime = std::chrono::steady_clock::now();
  uint64_t startAttemptsBeforeWaiting = 0;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (shutDown_) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_start refused: shut down"
                   << " target=" << target_;
      co_return absl::CancelledError("node stream client shut down");
    }
    if (streamReady_) {
      ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_start no-op: already ready"
                   << " target=" << target_
                   << " elapsed_ms=" << millisSince(startTime);
      co_return absl::OkStatus();
    }
    startAttemptsBeforeWaiting = startAttempts_;
  }

  // Concurrent first operations open one stream between them, and share the
  // outcome of one timed attempt instead of each waiting out its own.
  auto reconnectLock = co_await reconnectMutex_.co_scoped_lock();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (shutDown_) {
      co_return absl::CancelledError("node stream client shut down");
    }
    if (streamReady_) {
      co_return absl::OkStatus();
    }
    if (startAttempts_ != startAttemptsBeforeWaiting) {
      LOG_DEBUG(2) << "OpNetSubstrateNodeStreamClient co_start took over a"
                   << " failed start status=" << lastStartStatus_;
      co_return lastStartStatus_;
    }
  }
  const absl::Status status = co_await _co_startWithRetries();
  {
    std::lock_guard<std::mutex> lock(mutex_);
    ++startAttempts_;
    lastStartStatus_ = status;
  }
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_start completed"
               << " status=" << status
               << " elapsed_ms=" << millisSince(startTime);
  co_return status;
}

folly::coro::Task<absl::Status>
OpNetSubstrateNodeStreamClient::_co_startWithRetries() {
  const auto startTime = std::chrono::steady_clock::now();
  const SteadyTime retryEnd = startTime + retryPolicy_.retryBudget;
  TimedOutTargets timedOut{.coolOffLength = timedOutCoolOff(retryPolicy_)};
  for (int step = 0;; ++step) {
    folly::CancellationToken backoffToken = _backoffCancellationToken();
    std::string currentTarget;
    {
      std::lock_guard<std::mutex> lock(mutex_);
      currentTarget = target_;
    }
    const std::unordered_set<std::string>& coolingOff =
        timedOut.coolingOffNow();
    if (coolingOff.contains(currentTarget)) {
      currentTarget = _nextTargetNotIn(coolingOff);
    }
    const ReconnectResult reconnect = co_await _co_reconnectToTarget(
        currentTarget, false, coolingOff);
    const absl::Status& status = reconnect.status;
    if (status.ok() || _isShutDown() || !isRetryableTransportStatus(status)) {
      co_return status;
    }
    timedOut.add(reconnect.timedOutTargets, [this](const auto&... args) {
      _noteTimedOutTargets(args...);
    });
    // Substrate design §7: no replica answered, as during an election. Wait
    // for it within the retry budget instead of failing the first operation.
    const std::chrono::milliseconds backoff =
        _backoffForStep(step) + _reconnectJitter();
    if (std::chrono::steady_clock::now() + backoff >= retryEnd) {
      ABSL_LOG(WARNING) << "OpNetSubstrateNodeStreamClient co_start failed:"
                        << " retry time spent elapsed_ms="
                        << millisSince(startTime) << " error=" << status;
      co_return status;
    }
    ABSL_LOG(INFO) << "OpNetSubstrateNodeStreamClient co_start found no"
                   << " replica; retrying attempt=" << step + 1
                   << " backoff_ms=" << backoff.count()
                   << " error=" << status;
    co_await _co_backoff(backoff, std::move(backoffToken));
  }
}

folly::coro::Task<void> OpNetSubstrateNodeStreamClient::co_shutdown() {
  const auto shutdownStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_shutdown begin";
  {
    std::lock_guard<std::mutex> lock(mutex_);
    // A shut-down client never dials again: co_start() and every reconnect
    // refuse, so a request holding this client cannot reopen its stream.
    shutDown_ = true;
    streamReady_ = false;
  }
  _cancelBackoffs();
  // An operation the shutdown fails must return, not reconnect and send
  // again: a resent long poll would park its caller for a whole window on a
  // client that is going away.
  cancelGeneration_.fetch_add(1);
  const std::shared_ptr<SessionT> session = _sessionSnapshot();
  if (session != nullptr) {
    co_await session->co_shutdown();
  }
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - shutdownStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_shutdown completed"
               << " elapsed_ms=" << elapsedMs;
  co_return;
}

void OpNetSubstrateNodeStreamClient::cancelInFlightRequests() {
  // Bump the generation before failing the pending requests, so each caller
  // woken by the failure already sees the cancellation and does not retry.
  const uint64_t generation = cancelGeneration_.fetch_add(1) + 1;
  // Wakes every operation backing off before a reconnect; each sees the new
  // generation and returns CANCELLED.
  _cancelBackoffs();
  const std::shared_ptr<SessionT> session = _sessionSnapshot();
  if (session != nullptr) {
    session->cancelInFlightRequests(
        absl::CancelledError("in-flight request cancelled"));
  }
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient cancelInFlightRequests"
               << " generation=" << generation
               << " has_session=" << (session != nullptr);
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_enqueue(
    const std::string& connectionId,
    const state_machine::QueueMessage& message,
    const std::string& requestId) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_enqueue begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " message_id=" << message.message_id();
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_enqueue failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }
  OpNetSubstrateEnqueueRequest request;
  request.set_connection_id(connectionId);
  *request.mutable_message() = message;
  const absl::Status status = co_await _co_sendStatusRequest(
      "enqueue", request, requestId, steadyDeadlineOf(message));
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_enqueue completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

folly::coro::Task<absl::StatusOr<state_machine::QueueMessage>>
OpNetSubstrateNodeStreamClient::co_dequeue(
    const std::string& connectionId,
    const std::string& requestId,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_dequeue begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId);
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_dequeue failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }

  state_machine::QueueMessage output;
  OpNetSubstrateDequeueRequest request;
  request.set_connection_id(connectionId);
  const absl::Status status = co_await _co_sendPayloadRequest(
      "dequeue", request, requestId, &output, sendOnlyOnGeneration);
  if (!status.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_dequeue completed with status"
                 << " request_id=" << requestId
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;
    co_return status;
  }
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_dequeue completed with message"
               << " request_id=" << requestId
               << " message_id=" << output.message_id()
               << " elapsed_ms=" << elapsedMs;
  co_return output;
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_scatter(
    const std::string& connectionId,
    const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
        subportMessages,
    const state_machine::QueueMessage& masterMessageContext,
    const int64_t timeoutMillisOverride,
    const std::string& requestId) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_scatter begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " subport_count=" << subportMessages.size()
               << " timeout_override_ms=" << timeoutMillisOverride;
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_scatter failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }

  OpNetSubstrateScatterRequest request;
  request.set_connection_id(connectionId);
  *request.mutable_subport_messages() = subportMessages;
  *request.mutable_master_message_context() = masterMessageContext;
  request.set_timeout_millis_override(timeoutMillisOverride);
  const absl::Status status = co_await _co_sendStatusRequest(
      "scatter", request, requestId, steadyDeadlineOf(masterMessageContext));
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_scatter completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

folly::coro::Task<absl::StatusOr<OpNetSubstrateGatherDelivery>>
OpNetSubstrateNodeStreamClient::co_gather(
    const std::string& connectionId,
    const std::string& requestId,
    const std::optional<uint64_t> sendOnlyOnGeneration) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_gather begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId);
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_gather failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }

  OpNetSubstrateGatherRequest request;
  request.set_connection_id(connectionId);
  OpNetSubstrateGatherDelivery output;
  const absl::Status status = co_await _co_sendPayloadRequest(
      "gather", request, requestId, &output, sendOnlyOnGeneration);
  if (!status.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_gather completed with status"
                 << " request_id=" << requestId
                 << " connection_id=" << secretFingerprint(connectionId)
                 << " status=" << status
                 << " elapsed_ms=" << elapsedMs;
    co_return status;
  }
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_gather completed with delivery"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " gather_message_id=" << output.gather_message_id()
               << " subport_count=" << output.subport_messages_size()
               << " elapsed_ms=" << elapsedMs;
  co_return output;
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_ack(
    const std::string& connectionId,
    const std::string& messageId,
    const std::string& requestId) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_ack begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " message_id=" << messageId;
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_ack failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }
  OpNetSubstrateAckRequest request;
  request.set_connection_id(connectionId);
  request.set_message_id(messageId);
  const absl::Status status = co_await _co_sendStatusRequest("ack", request, requestId);
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_ack completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_extendAck(
    const std::string& connectionId,
    const std::string& messageId,
    const std::string& requestId) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_extendAck begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " message_id=" << messageId;
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_extendAck failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }
  OpNetSubstrateExtendAckRequest request;
  request.set_connection_id(connectionId);
  request.set_message_id(messageId);
  const absl::Status status = co_await _co_sendStatusRequest("extend_ack", request, requestId);
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_extendAck completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_nack(
    const std::string& connectionId,
    const std::string& messageId,
    const std::string& requestId) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nack begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId)
               << " message_id=" << messageId;
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nack failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }
  OpNetSubstrateNackRequest request;
  request.set_connection_id(connectionId);
  request.set_message_id(messageId);
  const absl::Status status = co_await _co_sendStatusRequest("nack", request, requestId);
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nack completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

folly::coro::Task<absl::Status> OpNetSubstrateNodeStreamClient::co_nackAll(
    const std::string& connectionId,
    const std::string& requestId,
    const std::optional<SteadyTime> deadline) {
  const auto operationStart = std::chrono::steady_clock::now();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nackAll begin"
               << " request_id=" << requestId
               << " connection_id=" << secretFingerprint(connectionId);
  const absl::Status readyStatus = co_await co_start();
  if (!readyStatus.ok()) {
    const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                               std::chrono::steady_clock::now() - operationStart)
                               .count();
    ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nackAll failed before send"
                 << " request_id=" << requestId
                 << " status=" << readyStatus
                 << " elapsed_ms=" << elapsedMs;
    co_return readyStatus;
  }
  OpNetSubstrateNackAllRequest request;
  request.set_connection_id(connectionId);
  const absl::Status status =
      co_await _co_sendStatusRequest("nack_all", request, requestId, deadline);
  const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                             std::chrono::steady_clock::now() - operationStart)
                             .count();
  ABSL_VLOG(1) << "OpNetSubstrateNodeStreamClient co_nackAll completed"
               << " request_id=" << requestId
               << " status=" << status
               << " elapsed_ms=" << elapsedMs;
  co_return status;
}

}  // namespace internal
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
