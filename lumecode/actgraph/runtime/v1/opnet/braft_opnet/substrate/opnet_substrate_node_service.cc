#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"

#include <arpa/inet.h>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdio>
#include <exception>
#include <functional>
#include <deque>
#include <limits>
#include <netdb.h>
#include <optional>
#include <shared_mutex>
#include <set>
#include <sys/socket.h>
#include <cstring>
#include <mutex>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "absl/container/btree_map.h"
#include "absl/log/absl_check.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"
#include <folly/CancellationToken.h>
#include <folly/Try.h>
#include <folly/container/EvictingCacheMap.h>
#include <folly/coro/Baton.h>
#include <folly/coro/CurrentExecutor.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/futures/ThreadWheelTimekeeper.h>

#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_conditional_log.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/kv_store_table.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

OpNetSubstrateResultCode resultCodeFromStatusCode(
    const absl::StatusCode statusCode) {
  switch (statusCode) {
    case absl::StatusCode::kOk:
      return OPNET_SUBSTRATE_RESULT_CODE_OK;
    case absl::StatusCode::kInvalidArgument:
      return OPNET_SUBSTRATE_RESULT_CODE_INVALID_ARGUMENT;
    case absl::StatusCode::kNotFound:
      return OPNET_SUBSTRATE_RESULT_CODE_NOT_FOUND;
    case absl::StatusCode::kAlreadyExists:
      return OPNET_SUBSTRATE_RESULT_CODE_ALREADY_EXISTS;
    case absl::StatusCode::kFailedPrecondition:
      return OPNET_SUBSTRATE_RESULT_CODE_FAILED_PRECONDITION;
    case absl::StatusCode::kUnavailable:
      return OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE;
    case absl::StatusCode::kResourceExhausted:
      return OPNET_SUBSTRATE_RESULT_CODE_RESOURCE_EXHAUSTED;
    case absl::StatusCode::kDeadlineExceeded:
      return OPNET_SUBSTRATE_RESULT_CODE_DEADLINE_EXCEEDED;
    case absl::StatusCode::kPermissionDenied:
      return OPNET_SUBSTRATE_RESULT_CODE_PERMISSION_DENIED;
    default:
      return OPNET_SUBSTRATE_RESULT_CODE_INTERNAL;
  }
}

absl::Status validateNodeId(const absl::string_view nodeId) {
  return state_machine::validateUuidField("node_id", nodeId);
}

absl::Status validateEnqueueConnectionId(const absl::string_view connectionId) {
  return validateConnectionId(connectionId);
}

absl::Status validateProducerLinkRef(const absl::string_view linkRef) {
  const absl::Status queueLinkRefStatus =
      state_machine::validateUuidField("link_ref", linkRef);
  if (queueLinkRefStatus.ok()) {
    return absl::OkStatus();
  }

  const absl::StatusOr<state_machine::DeterministicMultiQueue::GathererSubportRef>
      gathererSubportRef =
          state_machine::DeterministicMultiQueue::parseGathererSubportRef(linkRef);
  if (!gathererSubportRef.ok()) {
    return queueLinkRefStatus;
  }

  const std::string& gathererLinkRef = gathererSubportRef->gathererLinkRef;
  const size_t slashPos = gathererLinkRef.find('/');
  if (
      slashPos == std::string::npos || slashPos == 0 ||
      slashPos + 1 >= gathererLinkRef.size() ||
      gathererLinkRef.find('/', slashPos + 1) != std::string::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "gatherer_subport_ref must have gatherer link format <job>/<gatherer>: ",
            linkRef));
  }

  const absl::string_view gathererLinkRefView(gathererLinkRef);
  const absl::string_view jobId = gathererLinkRefView.substr(0, slashPos);
  const absl::string_view gathererId = gathererLinkRefView.substr(slashPos + 1);
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("link_ref.job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField("link_ref.gatherer_id", gathererId);
}

absl::Status validateMessageId(const absl::string_view messageId) {
  return state_machine::validateUuidField("message_id", messageId);
}

absl::string_view dataPlaneOperationName(
    const OpNetSubstrateDataPlaneRequest::OperationCase operationCase) {
  switch (operationCase) {
    case OpNetSubstrateDataPlaneRequest::kHello:
      return "hello";
    case OpNetSubstrateDataPlaneRequest::kEnqueue:
      return "enqueue";
    case OpNetSubstrateDataPlaneRequest::kDequeue:
      return "dequeue";
    case OpNetSubstrateDataPlaneRequest::kAck:
      return "ack";
    case OpNetSubstrateDataPlaneRequest::kExtendAck:
      return "extend_ack";
    case OpNetSubstrateDataPlaneRequest::kNack:
      return "nack";
    case OpNetSubstrateDataPlaneRequest::kNackAll:
      return "nack_all";
    case OpNetSubstrateDataPlaneRequest::kScatter:
      return "scatter";
    case OpNetSubstrateDataPlaneRequest::kGather:
      return "gather";
    case OpNetSubstrateDataPlaneRequest::kCreatePromise:
      return "create_promise";
    case OpNetSubstrateDataPlaneRequest::kFulfillPromise:
      return "fulfill_promise";
    case OpNetSubstrateDataPlaneRequest::kFailPromise:
      return "fail_promise";
    case OpNetSubstrateDataPlaneRequest::kCancelFuture:
      return "cancel_future";
    case OpNetSubstrateDataPlaneRequest::kRetireFuture:
      return "retire_future";
    case OpNetSubstrateDataPlaneRequest::kResolvePromiseNode:
      return "resolve_promise_node";
    case OpNetSubstrateDataPlaneRequest::kAwaitFuture:
      return "await_future";
    case OpNetSubstrateDataPlaneRequest::kCreateCall:
      return "create_call";
    case OpNetSubstrateDataPlaneRequest::kKvGet:
      return "kv_get";
    case OpNetSubstrateDataPlaneRequest::kKvCreateIfAbsent:
      return "kv_create_if_absent";
    case OpNetSubstrateDataPlaneRequest::kKvCompareAndSet:
      return "kv_compare_and_set";
    case OpNetSubstrateDataPlaneRequest::kKvDelete:
      return "kv_delete";
    case OpNetSubstrateDataPlaneRequest::kKvList:
      return "kv_list";
    case OpNetSubstrateDataPlaneRequest::OPERATION_NOT_SET:
      return "operation_not_set";
  }
  return "unknown";
}

absl::string_view dataPlaneOutcomeName(
    const OpNetSubstrateDataPlaneResponse::OutcomeCase outcomeCase) {
  switch (outcomeCase) {
    case OpNetSubstrateDataPlaneResponse::kResult:
      return "result";
    case OpNetSubstrateDataPlaneResponse::kDequeuedMessage:
      return "dequeued_message";
    case OpNetSubstrateDataPlaneResponse::kGatherDelivery:
      return "gather_delivery";
    case OpNetSubstrateDataPlaneResponse::kHello:
      return "hello";
    case OpNetSubstrateDataPlaneResponse::kRedirect:
      return "redirect";
    case OpNetSubstrateDataPlaneResponse::kPromise:
      return "promise";
    case OpNetSubstrateDataPlaneResponse::kKv:
      return "kv";
    case OpNetSubstrateDataPlaneResponse::OUTCOME_NOT_SET:
      return "outcome_not_set";
  }
  return "unknown";
}

std::string normalizeLeaderAddress(const absl::string_view address) {
  std::string cleaned = std::string(absl::StripAsciiWhitespace(address));
  if (cleaned.empty()) {
    return cleaned;
  }
  const size_t firstColon = cleaned.find(':');
  if (firstColon == std::string::npos) {
    return cleaned;
  }
  const size_t secondColon = cleaned.find(':', firstColon + 1);
  if (secondColon == std::string::npos) {
    return cleaned;
  }
  const size_t thirdColon = cleaned.find(':', secondColon + 1);
  if (thirdColon == std::string::npos) {
    return cleaned;
  }
  return cleaned.substr(0, secondColon);
}

absl::StatusOr<std::pair<std::string, std::string>> splitHostPort(
    const std::string& address) {
  const size_t firstColon = address.find(':');
  if (firstColon == std::string::npos || firstColon == 0 ||
      firstColon + 1 >= address.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid host:port address: ", address));
  }
  const size_t secondColon = address.find(':', firstColon + 1);
  if (secondColon != std::string::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat("unexpected extra ':' in host:port address: ", address));
  }
  return std::make_pair(
      address.substr(0, firstColon),
      address.substr(firstColon + 1));
}

bool isIpv4Address(const std::string& host) {
  if (host.empty()) {
    return false;
  }
  in_addr addr;
  return ::inet_pton(AF_INET, host.c_str(), &addr) == 1;
}

std::vector<std::string> resolveIpv4Addresses(const std::string& host) {
  std::vector<std::string> addresses;
  if (host.empty()) {
    return addresses;
  }
  if (isIpv4Address(host)) {
    addresses.push_back(host);
    return addresses;
  }

  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;
  hints.ai_flags = AI_ADDRCONFIG;
  addrinfo* results = nullptr;
  const int rc = ::getaddrinfo(host.c_str(), nullptr, &hints, &results);
  if (rc != 0) {
    ABSL_VLOG(1) << "leader alias resolver getaddrinfo failed host=" << host
                 << " error=" << ::gai_strerror(rc);
    return addresses;
  }
  for (addrinfo* it = results; it != nullptr; it = it->ai_next) {
    if (it->ai_family != AF_INET || it->ai_addr == nullptr) {
      continue;
    }
    char ip[INET_ADDRSTRLEN];
    const auto* sin = reinterpret_cast<const sockaddr_in*>(it->ai_addr);
    if (::inet_ntop(AF_INET, &(sin->sin_addr), ip, sizeof(ip)) == nullptr) {
      continue;
    }
    addresses.emplace_back(ip);
  }
  ::freeaddrinfo(results);
  return addresses;
}

::grpc::Status validateReachableAddress(
    const absl::string_view reachableAddress,
    std::string* canonicalReachableAddress) {
  if (canonicalReachableAddress == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "canonicalReachableAddress must be provided");
  }
  const std::string cleaned =
      std::string(absl::StripAsciiWhitespace(reachableAddress));
  if (cleaned.empty()) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "reachable_address must be provided");
  }
  const absl::StatusOr<std::string> canonical = canonicalizeTarget(cleaned);
  if (!canonical.ok()) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        absl::StrCat(
            "reachable_address is invalid: ", canonical.status().message()));
  }
  *canonicalReachableAddress = *canonical;
  return ::grpc::Status::OK;
}

bool reachableAddressMatchesLeaderTargets(
    const std::string& canonicalReachableAddress,
    const std::unordered_map<std::string, std::string>& leaderTargets) {
  for (const auto& entry : leaderTargets) {
    const absl::StatusOr<std::string> canonicalTarget =
        canonicalizeTarget(entry.second);
    if (!canonicalTarget.ok()) {
      continue;
    }
    if (*canonicalTarget == canonicalReachableAddress) {
      return true;
    }
    absl::string_view schemePrefix;
    if (absl::StartsWith(*canonicalTarget, "tcp://")) {
      schemePrefix = "tcp://";
    } else if (absl::StartsWith(*canonicalTarget, "tls://")) {
      schemePrefix = "tls://";
    } else {
      continue;
    }
    const std::string address =
        canonicalTarget->substr(std::string(schemePrefix).size());
    const absl::StatusOr<std::pair<std::string, std::string>> hostPort =
        splitHostPort(address);
    if (!hostPort.ok()) {
      continue;
    }
    const std::string& host = hostPort->first;
    const std::string& port = hostPort->second;
    if (
        canonicalReachableAddress ==
        absl::StrCat(schemePrefix, host, ":", port)) {
      return true;
    }
    for (const std::string& ip : resolveIpv4Addresses(host)) {
      if (
          canonicalReachableAddress ==
          absl::StrCat(schemePrefix, ip, ":", port)) {
        return true;
      }
    }
  }
  return false;
}

std::shared_ptr<const std::unordered_map<std::string, std::string>>
makeEmptyLeaderTargets() {
  static const auto* emptyTargets =
      new std::shared_ptr<const std::unordered_map<std::string, std::string>>(
          std::make_shared<const std::unordered_map<std::string, std::string>>());
  return *emptyTargets;
}

std::shared_ptr<const std::unordered_set<std::string>>
makeEmptyReachableAddressHints() {
  static const auto* emptyHints =
      new std::shared_ptr<const std::unordered_set<std::string>>(
          std::make_shared<const std::unordered_set<std::string>>());
  return *emptyHints;
}

std::shared_ptr<const std::unordered_set<std::string>>
buildReachableAddressHintsFromLeaderTargets(
    const std::shared_ptr<const std::unordered_map<std::string, std::string>>&
        leaderTargets) {
  if (leaderTargets == nullptr || leaderTargets->empty()) {
    return makeEmptyReachableAddressHints();
  }
  auto hints = std::make_shared<std::unordered_set<std::string>>();
  for (const auto& entry : *leaderTargets) {
    const absl::StatusOr<std::string> canonicalTarget =
        canonicalizeTarget(entry.second);
    if (!canonicalTarget.ok()) {
      continue;
    }
    hints->insert(*canonicalTarget);
  }
  return std::shared_ptr<const std::unordered_set<std::string>>(hints);
}

bool reachableAddressMatchesHints(
    const std::string& canonicalReachableAddress,
    const std::unordered_set<std::string>& hints) {
  if (hints.empty()) {
    return false;
  }
  std::unordered_map<std::string, std::string> hintTargets;
  hintTargets.reserve(hints.size());
  for (const std::string& hint : hints) {
    hintTargets.emplace(hint, hint);
  }
  return reachableAddressMatchesLeaderTargets(
      canonicalReachableAddress, hintTargets);
}

std::shared_ptr<const std::unordered_set<std::string>>
resolveReachableAddressHints(
    std::shared_ptr<const std::unordered_set<std::string>> hints,
    const std::shared_ptr<const std::unordered_map<std::string, std::string>>&
        leaderTargets) {
  if (hints != nullptr && !hints->empty()) {
    return hints;
  }
  return buildReachableAddressHintsFromLeaderTargets(leaderTargets);
}

absl::StatusOr<std::string> resolveLeaderTargetFromSelectedTargets(
    const std::string& leaderAddress,
    const std::unordered_map<std::string, std::string>& leaderTargets) {
  if (leaderAddress.empty()) {
    return absl::NotFoundError("leader address is empty");
  }
  const auto direct = leaderTargets.find(leaderAddress);
  if (direct != leaderTargets.end()) {
    return direct->second;
  }
  const std::string normalizedAddress = normalizeLeaderAddress(leaderAddress);
  if (!normalizedAddress.empty()) {
    const auto normalizedDirect = leaderTargets.find(normalizedAddress);
    if (normalizedDirect != leaderTargets.end()) {
      return normalizedDirect->second;
    }
  }

  std::unordered_map<std::string, std::string> aliasMap;
  for (const auto& entry : leaderTargets) {
    const std::string normalizedPeer = normalizeLeaderAddress(entry.first);
    if (normalizedPeer.empty()) {
      continue;
    }
    aliasMap[normalizedPeer] = entry.second;
    const absl::StatusOr<std::pair<std::string, std::string>> hostPort =
        splitHostPort(normalizedPeer);
    if (!hostPort.ok()) {
      continue;
    }
    const std::string& host = hostPort->first;
    const std::string& port = hostPort->second;
    if (host.empty() || port.empty()) {
      continue;
    }
    aliasMap[absl::StrCat(host, ":", port)] = entry.second;
    for (const std::string& ip : resolveIpv4Addresses(host)) {
      if (ip.empty()) {
        continue;
      }
      aliasMap[absl::StrCat(ip, ":", port)] = entry.second;
    }
  }
  const auto alias = aliasMap.find(leaderAddress);
  if (alias != aliasMap.end()) {
    return alias->second;
  }
  const auto normalizedAlias = aliasMap.find(normalizedAddress);
  if (normalizedAlias != aliasMap.end()) {
    return normalizedAlias->second;
  }
  return absl::NotFoundError("leader target not found");
}

// Feeds each request's wait for a worker thread to the leader-start latency
// stats (proposal queue wait), which keep it only on a leader in its window.
class RequestQueueWaitObserver final
    : public folly::ThreadPoolExecutor::TaskObserver {
 public:
  void taskDequeued(
      const folly::ThreadPoolExecutor::DequeuedTaskInfo& info) noexcept override {
    lumesof::braft_utils::LeaderStartLatencyStats::instance().recordQueueWait(
        info.waitTime);
  }
};

}  // namespace

struct DataPlaneStreamRuntime;

struct OpNetSubstrateNodeGrpcService::RuntimeState final {
  struct WaiterRecord;
  enum class WaiterOwnershipState : uint8_t {
    kUnowned = 0,
    kOwnedByWaiter = 1,
    kOwnedByMerged = 2,
    kCompleted = 3,
    kCancelled = 4,
    kTimedOut = 5,
    kLeadershipLost = 6,
  };
  enum class WaiterPlacement : uint8_t {
    kNone = 0,
    kClaimable = 1,
    kUnclaimable = 2,
  };

  struct WaiterShard {
    mutable std::shared_mutex mutex;
    std::unordered_map<std::string, std::deque<std::shared_ptr<WaiterRecord>>>
        claimableWaitersByQueue;
    std::unordered_map<std::string, std::deque<std::shared_ptr<WaiterRecord>>>
        unclaimableWaitersByQueue;
  };

  struct ConnectionMetadata {
    // Queue token source used by dequeue/gather waiter registration and wake-up
    // diagnostics. For gatherer-subport producer bindings this is the gatherer
    // delivery queue key, not the ingress binding itself.
    std::optional<state_machine::MultiQueueQueueKey> queueKey;
    bool gathererTarget = false;
    state_machine::MultiQueueConnectionType connectionType =
        state_machine::MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED;
  };
  struct ConnectionMetadataLoad {
    std::mutex mutex;
    std::condition_variable cv;
    bool done = false;
    absl::Status status = absl::UnknownError("connection metadata load not completed");
    std::optional<ConnectionMetadata> metadata;
  };
  struct WaiterRecord {
    uint64_t waiterId = 0;
    uint64_t streamId = 0;
    size_t queueShardIndex = 0;
    uint64_t leaderEpochAtRegistration = 0;
    std::string queueKeyToken;
    std::string consumerConnectionId;
    std::mutex mutex;
    std::condition_variable cv;
    folly::coro::Baton baton;
    std::atomic<bool> active{true};
    std::atomic<uint8_t> ownershipState{
        static_cast<uint8_t>(WaiterOwnershipState::kUnowned)};
    std::atomic<uint8_t> placement{
        static_cast<uint8_t>(WaiterPlacement::kNone)};
    bool signaled = false;
    bool cancelled = false;
    bool terminalResponseChosen = false;
    bool mergedDequeuedMessageReady = false;
    state_machine::QueueMessage mergedDequeuedMessage;
    bool mergedGatherDeliveryReady = false;
    OpNetSubstrateGatherDelivery mergedGatherDelivery;
    std::string mergedDequeuedMessageSignalSourceRequestId;
    std::string mergedDequeuedMessageSignalSourcePath;
    std::string mergedGatherDeliverySignalSourceRequestId;
    std::string mergedGatherDeliverySignalSourcePath;
  };

  explicit RuntimeState(const int32_t connectionCacheCapacity)
      : connectionCache(
            static_cast<size_t>(std::max(connectionCacheCapacity, 1))),
        connectionCacheCapacity(
            static_cast<size_t>(std::max(connectionCacheCapacity, 1))),
        requestWorkerThreads(
            std::max(FLAGS_braft_opnet_substrate_request_worker_threads, 1)),
        requestExecutor(std::make_unique<folly::CPUThreadPoolExecutor>(
            static_cast<size_t>(requestWorkerThreads))),
        requestTimekeeper(std::make_unique<folly::ThreadWheelTimekeeper>()),
        dequeueLongPollTimeoutMillis(
            std::max(FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis, 1)),
        maxWaitersGlobal(std::max(FLAGS_braft_opnet_substrate_max_waiters_global, 1)),
        maxWaitersPerQueue(std::max(FLAGS_braft_opnet_substrate_max_waiters_per_queue, 1)),
        maxWaitersPerStream(
            std::max(FLAGS_braft_opnet_substrate_max_waiters_per_stream, 1)),
        waiterShardCount(std::max(FLAGS_braft_opnet_substrate_waiter_shard_count, 1)),
        waiterTimeoutScanBatchSize(
            std::max(FLAGS_braft_opnet_substrate_waiter_timeout_scan_batch_size, 1)) {
    waiterShards.reserve(static_cast<size_t>(waiterShardCount));
    for (int32_t i = 0; i < waiterShardCount; ++i) {
      waiterShards.push_back(std::make_unique<WaiterShard>());
    }
    requestExecutor->addTaskObserver(
        std::make_unique<RequestQueueWaitObserver>());
  }

  mutable std::mutex connectionCacheMutex;
  folly::EvictingCacheMap<std::string, ConnectionMetadata> connectionCache;
  size_t connectionCacheCapacity = 1;
  mutable std::mutex replicaTagMutex;
  std::string replicaTag = "unknown";
  mutable std::mutex scattererSubportQueueTokenCacheMutex;
  std::unordered_map<std::string, std::unordered_map<std::string, std::string>>
      scattererSubportQueueTokenByScattererHandle;
  mutable std::mutex connectionLoadMutex;
  std::unordered_map<std::string, std::shared_ptr<ConnectionMetadataLoad>>
      inFlightConnectionLoads;
  mutable std::mutex handleTelemetryMutex;
  std::unordered_set<std::string> producerHandlesSeen;
  std::unordered_set<std::string> consumerHandlesSeen;
  std::unordered_set<std::string> scattererHandlesSeen;
  mutable std::mutex leaderTelemetryMutex;
  bool hasObservedLeaderAddress = false;
  std::string lastObservedLeaderAddress;
  std::vector<std::unique_ptr<WaiterShard>> waiterShards;
  mutable std::mutex activeStreamsMutex;
  std::unordered_map<uint64_t, std::weak_ptr<DataPlaneStreamRuntime>>
      activeStreamsById;
  std::atomic<size_t> totalWaiters{0};
  std::atomic<uint64_t> nextStreamId{1};
  std::atomic<uint64_t> waiterCapacityRejectCount{0};
  std::atomic<uint64_t> waiterRegisteredCount{0};
  std::atomic<uint64_t> waiterTimeoutCount{0};
  std::atomic<uint64_t> waiterCancelledCount{0};
  std::atomic<uint64_t> waiterLeadershipLostCount{0};
  std::atomic<uint64_t> waiterWokenCount{0};
  std::atomic<uint64_t> nextWaiterId{1};
  std::atomic<uint64_t> stalePopSignalInactiveCount{0};
  std::atomic<uint64_t> stalePopSignalTerminalWaiterCount{0};
  std::atomic<uint64_t> stalePopWakeWithoutPayloadCount{0};
  std::atomic<uint64_t> stalePopNackAttemptCount{0};
  std::atomic<uint64_t> stalePopNackSuccessCount{0};
  std::atomic<uint64_t> stalePopNackFailureCount{0};
  std::atomic<uint64_t> mergedEnqueueAttemptCount{0};
  std::atomic<uint64_t> mergedEnqueueHitCount{0};
  std::atomic<uint64_t> mergedEnqueueFallbackCount{0};
  std::atomic<uint64_t> addScattererCount{0};
  std::atomic<uint64_t> addGathererCount{0};
  std::atomic<uint64_t> scatterRequestCount{0};
  std::atomic<uint64_t> scatterSuccessCount{0};
  std::atomic<uint64_t> gatherRequestCount{0};
  std::atomic<uint64_t> gatherDeliveryCount{0};
  std::atomic<uint64_t> gathererTicketCreatedCount{0};
  std::atomic<uint64_t> gathererTicketFulfilledCount{0};
  std::atomic<uint64_t> gatherWaitMicrosTotal{0};
  std::atomic<uint64_t> gatherWaitSampleCount{0};
  std::atomic<uint64_t> gatherNotReadyTimeoutCount{0};
  std::atomic<uint64_t> scattererSubportCacheLookupCount{0};
  std::atomic<uint64_t> scattererSubportCacheHitCount{0};
  std::atomic<uint64_t> scattererSubportCacheMissCount{0};
  std::atomic<uint64_t> scattererSubportCacheInsertCount{0};
  std::atomic<uint64_t> connectionCacheLookupCount{0};
  std::atomic<uint64_t> connectionCacheHitCount{0};
  std::atomic<uint64_t> connectionCacheMissCount{0};
  std::atomic<uint64_t> connectionCacheMissRecoveredCount{0};
  std::atomic<uint64_t> connectionCacheMissFatalCount{0};
  std::atomic<uint64_t> connectionCacheInsertCount{0};
  std::atomic<uint64_t> connectionCacheEvictCountCapacity{0};
  std::atomic<uint64_t> connectionCacheEraseExplicitCount{0};
  std::atomic<uint64_t> leaderObservationCount{0};
  std::atomic<uint64_t> leaderObservationErrorCount{0};
  std::atomic<uint64_t> leaderChangeCount{0};
  std::atomic<uint64_t> activeLeaderEpoch{0};
  std::atomic<int64_t> activeLeaderTerm{0};
  std::atomic<uint64_t> totalProducerHandles{0};
  std::atomic<uint64_t> totalConsumerHandles{0};
  std::atomic<uint64_t> totalScattererHandles{0};
  std::atomic<uint64_t> totalHandlesAllTypes{0};
  std::atomic<uint64_t> wakeDiagRequestCounter{0};
  std::atomic<uint64_t> directSignalTraceCounter{0};
  int32_t requestWorkerThreads = 1;
  std::unique_ptr<folly::CPUThreadPoolExecutor> requestExecutor;
  std::unique_ptr<folly::ThreadWheelTimekeeper> requestTimekeeper;
  int32_t dequeueLongPollTimeoutMillis = 30000;
  int32_t maxWaitersGlobal = 10000;
  int32_t maxWaitersPerQueue = 100;
  int32_t maxWaitersPerStream = 1000;
  int32_t waiterShardCount = 32;
  int32_t waiterTimeoutScanBatchSize = 256;
  // AwaitFuture waiters keyed by root id (Promise state design §7). Leader
  // local and not replicated; the adapter's after-apply callback wakes them,
  // and leader step-down wakes and drops them all. A waiter whose leader
  // epoch is no longer the active one answers ready=false when it wakes.
  struct FutureWaiter {
    std::function<void()> wake;
    uint64_t leaderEpochAtRegistration = 0;
    // Substrate design §15.2: the pending delivery whose handler awaits, for
    // the deadlock detector. Empty when the await names none. Kept only
    // while the long poll is open.
    std::string awaitingConnectionId;
    std::string awaitingMessageId;
  };
  std::mutex futureWaitersMutex;
  absl::btree_map<
      state_machine::PackedUuid,
      std::vector<std::shared_ptr<FutureWaiter>>>
      futureWaitersByRootId;
};

struct DataPlaneStreamRuntime final {
  uint64_t streamId = 0;
  std::atomic<bool> stopRequested{false};
  std::atomic<bool> writerFailed{false};
  std::atomic<uint64_t> inFlightRequests{0};
  std::atomic<uint64_t> backgroundTasks{0};
  folly::CancellationSource cancellationSource;
  std::mutex responseMutex;
  std::condition_variable responseCv;
  std::deque<OpNetSubstrateDataPlaneResponse> pendingResponses;
  std::mutex inFlightMutex;
  std::condition_variable inFlightCv;
  std::mutex waitersMutex;
  std::unordered_set<std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>
      waiters;
};

namespace {

std::string connectionTypeToken(
    const state_machine::MultiQueueConnectionType connectionType) {
  switch (connectionType) {
    case state_machine::MultiQueueConnectionType::PRODUCER:
      return "PRODUCER";
    case state_machine::MultiQueueConnectionType::CONSUMER:
      return "CONSUMER";
    case state_machine::MultiQueueConnectionType::KV:
      return "KV";
    case state_machine::MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED:
    default:
      return "UNSPECIFIED";
  }
}

std::string deriveReplicaTagFromReachableAddress(
    const absl::string_view reachableAddress) {
  if (reachableAddress.empty()) {
    return "unknown";
  }
  const size_t replicaPos = reachableAddress.find("replica-");
  if (replicaPos == std::string::npos) {
    return std::string(reachableAddress);
  }
  size_t endPos = reachableAddress.find('/', replicaPos);
  if (endPos == std::string::npos) {
    endPos = reachableAddress.size();
  }
  return std::string(reachableAddress.substr(replicaPos, endPos - replicaPos));
}

void updateReplicaTagFromReachableAddress(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& reachableAddress) {
  if (runtimeState == nullptr || reachableAddress.empty()) {
    return;
  }
  const std::string replicaTag =
      deriveReplicaTagFromReachableAddress(reachableAddress);
  std::lock_guard<std::mutex> lock(runtimeState->replicaTagMutex);
  runtimeState->replicaTag = replicaTag;
}

std::string currentReplicaTag(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState) {
  if (runtimeState == nullptr) {
    return "unknown";
  }
  std::lock_guard<std::mutex> lock(runtimeState->replicaTagMutex);
  return runtimeState->replicaTag;
}

std::string queueKeyToken(const state_machine::MultiQueueQueueKey& queueKey) {
  return absl::StrCat(queueKey.job_id(), "/", queueKey.queue_id());
}

enum class HandleTelemetryType : uint8_t {
  kProducer = 0,
  kConsumer = 1,
  kScatterer = 2,
};

void recordHandleForTelemetry(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& handle,
    const HandleTelemetryType handleType) {
  if (runtimeState == nullptr || handle.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(runtimeState->handleTelemetryMutex);
  std::unordered_set<std::string>* targetSet = nullptr;
  std::atomic<uint64_t>* targetCounter = nullptr;
  switch (handleType) {
    case HandleTelemetryType::kProducer:
      targetSet = &runtimeState->producerHandlesSeen;
      targetCounter = &runtimeState->totalProducerHandles;
      break;
    case HandleTelemetryType::kConsumer:
      targetSet = &runtimeState->consumerHandlesSeen;
      targetCounter = &runtimeState->totalConsumerHandles;
      break;
    case HandleTelemetryType::kScatterer:
      targetSet = &runtimeState->scattererHandlesSeen;
      targetCounter = &runtimeState->totalScattererHandles;
      break;
  }
  if (targetSet == nullptr || targetCounter == nullptr) {
    return;
  }
  if (targetSet->insert(handle).second) {
    targetCounter->fetch_add(1, std::memory_order_relaxed);
    runtimeState->totalHandlesAllTypes.fetch_add(1, std::memory_order_relaxed);
  }
}

void observeLeaderForTelemetry(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    OpNetSubstrateStateMachineAdapter* adapter) {
  if (runtimeState == nullptr || adapter == nullptr) {
    return;
  }
  const absl::StatusOr<std::string> leaderAddress = adapter->currentLeaderAddress();
  if (!leaderAddress.ok()) {
    runtimeState->leaderObservationErrorCount.fetch_add(
        1, std::memory_order_relaxed);
    return;
  }
  runtimeState->leaderObservationCount.fetch_add(1, std::memory_order_relaxed);
  bool changed = false;
  {
    std::lock_guard<std::mutex> lock(runtimeState->leaderTelemetryMutex);
    if (!runtimeState->hasObservedLeaderAddress) {
      runtimeState->hasObservedLeaderAddress = true;
      runtimeState->lastObservedLeaderAddress = *leaderAddress;
    } else if (runtimeState->lastObservedLeaderAddress != *leaderAddress) {
      changed = true;
      runtimeState->lastObservedLeaderAddress = *leaderAddress;
    }
  }
  if (changed) {
    runtimeState->leaderChangeCount.fetch_add(1, std::memory_order_relaxed);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate leader-change observed"
        << " replica=" << currentReplicaTag(runtimeState)
        << " leader_address=" << *leaderAddress;
  }
}

void registerActiveStream(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<DataPlaneStreamRuntime>& streamRuntime) {
  if (runtimeState == nullptr || streamRuntime == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(runtimeState->activeStreamsMutex);
  runtimeState->activeStreamsById[streamRuntime->streamId] = streamRuntime;
}

void unregisterActiveStream(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<DataPlaneStreamRuntime>& streamRuntime) {
  if (runtimeState == nullptr || streamRuntime == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(runtimeState->activeStreamsMutex);
  runtimeState->activeStreamsById.erase(streamRuntime->streamId);
}

bool markWaiterLeadershipLost(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>&
        waiter);

using FutureWaiter = OpNetSubstrateNodeGrpcService::RuntimeState::FutureWaiter;

void addFutureWaiter(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const state_machine::PackedUuid& rootId,
    const std::shared_ptr<FutureWaiter>& waiter) {
  std::lock_guard<std::mutex> lock(runtimeState->futureWaitersMutex);
  runtimeState->futureWaitersByRootId[rootId].push_back(waiter);
}

void removeFutureWaiter(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const state_machine::PackedUuid& rootId,
    const std::shared_ptr<FutureWaiter>& waiter) {
  std::lock_guard<std::mutex> lock(runtimeState->futureWaitersMutex);
  const auto it = runtimeState->futureWaitersByRootId.find(rootId);
  if (it == runtimeState->futureWaitersByRootId.end()) {
    return;
  }
  std::erase(it->second, waiter);
  if (it->second.empty()) {
    runtimeState->futureWaitersByRootId.erase(it);
  }
}

// Wakes the waiters of one root.
void wakeFutureWaiters(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& rootId) {
  const absl::StatusOr<state_machine::PackedUuid> packedRootId =
      state_machine::PackedUuid::parse(rootId);
  if (!packedRootId.ok()) {
    return;
  }
  std::vector<std::shared_ptr<FutureWaiter>> waiters;
  {
    std::lock_guard<std::mutex> lock(runtimeState->futureWaitersMutex);
    const auto it = runtimeState->futureWaitersByRootId.find(*packedRootId);
    if (it != runtimeState->futureWaitersByRootId.end()) {
      waiters = it->second;
    }
  }
  for (const std::shared_ptr<FutureWaiter>& waiter : waiters) {
    waiter->wake();
  }
}

// Leader step-down: wakes every waiter and empties the registry.
void clearFutureWaiters(OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState) {
  absl::btree_map<
      state_machine::PackedUuid,
      std::vector<std::shared_ptr<FutureWaiter>>>
      waitersByRootId;
  {
    std::lock_guard<std::mutex> lock(runtimeState->futureWaitersMutex);
    waitersByRootId.swap(runtimeState->futureWaitersByRootId);
  }
  uint64_t wokenCount = 0;
  for (const auto& [unusedRootId, waiters] : waitersByRootId) {
    for (const std::shared_ptr<FutureWaiter>& waiter : waiters) {
      waiter->wake();
      ++wokenCount;
    }
  }
  ABSL_LOG(INFO) << "substrate cleared future waiters after leader stop"
                 << " woken_count=" << wokenCount;
}

void invalidateWaitersForLeaderEpoch(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const uint64_t leaderEpoch,
    const int64_t term) {
  if (runtimeState == nullptr || leaderEpoch == 0) {
    return;
  }

  std::vector<std::shared_ptr<DataPlaneStreamRuntime>> activeStreams;
  {
    std::lock_guard<std::mutex> lock(runtimeState->activeStreamsMutex);
    for (auto it = runtimeState->activeStreamsById.begin();
         it != runtimeState->activeStreamsById.end();) {
      if (std::shared_ptr<DataPlaneStreamRuntime> stream = it->second.lock();
          stream != nullptr) {
        activeStreams.push_back(std::move(stream));
        ++it;
      } else {
        it = runtimeState->activeStreamsById.erase(it);
      }
    }
  }

  uint64_t invalidatedWaiterCount = 0;
  for (const std::shared_ptr<DataPlaneStreamRuntime>& streamRuntime :
       activeStreams) {
    std::vector<
        std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>
        waiters;
    {
      std::lock_guard<std::mutex> lock(streamRuntime->waitersMutex);
      waiters.reserve(streamRuntime->waiters.size());
      for (const auto& waiter : streamRuntime->waiters) {
        if (waiter != nullptr &&
            waiter->leaderEpochAtRegistration == leaderEpoch) {
          waiters.push_back(waiter);
        }
      }
    }
    for (const auto& waiter : waiters) {
      if (!markWaiterLeadershipLost(waiter)) {
        continue;
      }
      {
        std::lock_guard<std::mutex> waiterLock(waiter->mutex);
        waiter->signaled = false;
      }
      waiter->cv.notify_one();
      waiter->baton.post();
      runtimeState->waiterLeadershipLostCount.fetch_add(
          1, std::memory_order_relaxed);
      ++invalidatedWaiterCount;
    }
  }

  if (invalidatedWaiterCount > 0) {
    ABSL_LOG(WARNING)
        << "substrate invalidated leader-dependent waiters after leader stop"
        << " replica=" << currentReplicaTag(runtimeState)
        << " leader_epoch=" << leaderEpoch
        << " term=" << term
        << " invalidated_waiter_count=" << invalidatedWaiterCount;
  }
}

void cacheConnectionMetadata(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId,
    const OpNetSubstrateNodeGrpcService::RuntimeState::ConnectionMetadata&
        metadata) {
  if (runtimeState == nullptr) {
    return;
  }
  bool capacityEviction = false;
  {
    std::lock_guard<std::mutex> lock(runtimeState->connectionCacheMutex);
    const bool existed =
        runtimeState->connectionCache.find(connectionId) !=
        runtimeState->connectionCache.end();
    const size_t sizeBefore = runtimeState->connectionCache.size();
    runtimeState->connectionCache.set(connectionId, metadata);
    runtimeState->connectionCacheInsertCount.fetch_add(
        1, std::memory_order_relaxed);
    if (!existed && sizeBefore >= runtimeState->connectionCacheCapacity) {
      capacityEviction = true;
      runtimeState->connectionCacheEvictCountCapacity.fetch_add(
          1, std::memory_order_relaxed);
    }
  }
  OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
      << "connection-cache insert"
      << " replica=" << currentReplicaTag(runtimeState)
      << " connection_id=" << secretFingerprint(connectionId)
      << " connection_type=" << connectionTypeToken(metadata.connectionType)
      << " capacity_eviction=" << (capacityEviction ? "true" : "false")
      << " queue_key="
      << (metadata.queueKey.has_value()
              ? queueKeyToken(*(metadata.queueKey))
              : std::string("<none>"));
}

void eraseConnectionMetadata(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId,
    const absl::string_view reason,
    const bool explicitErase) {
  if (runtimeState == nullptr) {
    return;
  }
  bool erased = false;
  {
    std::lock_guard<std::mutex> lock(runtimeState->connectionCacheMutex);
    erased = runtimeState->connectionCache.erase(connectionId) > 0;
  }
  if (explicitErase && erased) {
    runtimeState->connectionCacheEraseExplicitCount.fetch_add(
        1, std::memory_order_relaxed);
  }
  OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
      << "connection-cache evict"
      << " replica=" << currentReplicaTag(runtimeState)
      << " connection_id=" << secretFingerprint(connectionId)
      << " reason=" << reason
      << " existed=" << (erased ? "true" : "false");
}

absl::StatusOr<OpNetSubstrateNodeGrpcService::RuntimeState::ConnectionMetadata>
getCachedConnectionMetadata(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId) {
  if (runtimeState == nullptr) {
    return absl::FailedPreconditionError("runtime state must be provided");
  }
  runtimeState->connectionCacheLookupCount.fetch_add(1, std::memory_order_relaxed);
  std::lock_guard<std::mutex> lock(runtimeState->connectionCacheMutex);
  auto it = runtimeState->connectionCache.find(connectionId);
  if (it == runtimeState->connectionCache.end()) {
    runtimeState->connectionCacheMissCount.fetch_add(1, std::memory_order_relaxed);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "connection-cache miss"
        << " replica=" << currentReplicaTag(runtimeState)
        << " connection_id=" << secretFingerprint(connectionId);
    return absl::NotFoundError(
        absl::StrCat(
            "connection metadata not cached for ",
            secretFingerprint(connectionId)));
  }
  runtimeState->connectionCacheHitCount.fetch_add(1, std::memory_order_relaxed);
  return it->second;
}

absl::StatusOr<state_machine::MultiQueueQueueKey> gathererDeliveryQueueKeyFromGathererLinkRef(
    const std::string& gathererLinkRef) {
  const size_t slashPos = gathererLinkRef.find('/');
  if (slashPos == std::string::npos || slashPos == 0 ||
      slashPos + 1 >= gathererLinkRef.size() ||
      gathererLinkRef.find('/', slashPos + 1) != std::string::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "gatherer_link_ref must have format <job_id>/<gatherer_id>: ",
            gathererLinkRef));
  }
  const state_machine::DeterministicMultiQueue::GathererKey gathererKey{
      .jobId = gathererLinkRef.substr(0, slashPos),
      .gathererId = gathererLinkRef.substr(slashPos + 1),
  };
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(gathererKey.jobId);
  queueKey.set_queue_id(
      state_machine::DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
          gathererKey));
  return queueKey;
}

OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState
waiterOwnershipState(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  if (waiter == nullptr) {
    return OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCancelled;
  }
  return static_cast<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState>(
      waiter->ownershipState.load(std::memory_order_acquire));
}

std::string waiterOwnershipStateName(
    OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState state) {
  using WaiterOwnershipState =
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState;
  switch (state) {
    case WaiterOwnershipState::kUnowned:
      return "unowned";
    case WaiterOwnershipState::kOwnedByWaiter:
      return "owned_by_waiter";
    case WaiterOwnershipState::kOwnedByMerged:
      return "owned_by_merged";
    case WaiterOwnershipState::kCompleted:
      return "completed";
    case WaiterOwnershipState::kTimedOut:
      return "timed_out";
    case WaiterOwnershipState::kCancelled:
      return "cancelled";
    case WaiterOwnershipState::kLeadershipLost:
      return "leadership_lost";
  }
  return "unknown";
}

bool isTerminalWaiterOwnershipState(
    const OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState
        state) {
  using WaiterOwnershipState =
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState;
  return state == WaiterOwnershipState::kCompleted ||
      state == WaiterOwnershipState::kTimedOut ||
      state == WaiterOwnershipState::kCancelled ||
      state == WaiterOwnershipState::kLeadershipLost;
}

absl::Status leaderLossStatus() {
  return absl::UnavailableError("leader required");
}

bool waiterHasLostLeadership(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>&
        waiter) {
  using WaiterOwnershipState =
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState;
  if (runtimeState == nullptr || waiter == nullptr) {
    return true;
  }
  if (waiterOwnershipState(waiter) == WaiterOwnershipState::kLeadershipLost) {
    return true;
  }
  const uint64_t activeLeaderEpoch =
      runtimeState->activeLeaderEpoch.load(std::memory_order_acquire);
  return activeLeaderEpoch == 0 ||
      activeLeaderEpoch != waiter->leaderEpochAtRegistration;
}

struct ScattererSubportQueueTokenLookupResult {
  bool present = false;
  std::unordered_map<std::string, std::string> subportQueueTokens;
};

bool transitionWaiterOwnership(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter,
    const OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState expected,
    const OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState desired) {
  if (waiter == nullptr) {
    return false;
  }
  uint8_t expectedRaw = static_cast<uint8_t>(expected);
  return waiter->ownershipState.compare_exchange_strong(
      expectedRaw,
      static_cast<uint8_t>(desired),
      std::memory_order_acq_rel,
      std::memory_order_acquire);
}

bool tryAcquireWaiterOwnershipForWaiterPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter);
}

bool tryAcquireWaiterOwnershipForMergedPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged);
}

bool releaseWaiterOwnershipFromWaiterPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned);
}

bool releaseWaiterOwnershipFromMergedPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned);
}

bool markWaiterLeadershipLost(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>&
        waiter) {
  using WaiterOwnershipState =
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState;
  if (waiter == nullptr) {
    return false;
  }
  while (true) {
    const WaiterOwnershipState current = waiterOwnershipState(waiter);
    if (isTerminalWaiterOwnershipState(current) ||
        current == WaiterOwnershipState::kOwnedByWaiter) {
      return false;
    }
    uint8_t expectedRaw = static_cast<uint8_t>(current);
    if (waiter->ownershipState.compare_exchange_weak(
            expectedRaw,
            static_cast<uint8_t>(WaiterOwnershipState::kLeadershipLost),
            std::memory_order_acq_rel,
            std::memory_order_acquire)) {
      return true;
    }
  }
}

bool markWaiterCompletedFromWaiterPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCompleted);
}

bool markWaiterCompletedFromMergedPath(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  return transitionWaiterOwnership(
      waiter,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged,
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCompleted);
}

ScattererSubportQueueTokenLookupResult lookupScattererSubportQueueTokens(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId) {
  if (runtimeState == nullptr) {
    return {};
  }
  runtimeState->scattererSubportCacheLookupCount.fetch_add(
      1, std::memory_order_relaxed);
  std::lock_guard<std::mutex> lock(runtimeState->scattererSubportQueueTokenCacheMutex);
  const auto it = runtimeState->scattererSubportQueueTokenByScattererHandle.find(connectionId);
  if (it == runtimeState->scattererSubportQueueTokenByScattererHandle.end()) {
    runtimeState->scattererSubportCacheMissCount.fetch_add(
        1, std::memory_order_relaxed);
    return {};
  }
  runtimeState->scattererSubportCacheHitCount.fetch_add(
      1, std::memory_order_relaxed);
  return ScattererSubportQueueTokenLookupResult{
      .present = true,
      .subportQueueTokens = it->second,
  };
}

void cacheScattererSubportQueueTokens(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId,
    std::unordered_map<std::string, std::string> subportQueueTokens) {
  if (runtimeState == nullptr || connectionId.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(runtimeState->scattererSubportQueueTokenCacheMutex);
  runtimeState->scattererSubportQueueTokenByScattererHandle[connectionId] =
      std::move(subportQueueTokens);
  runtimeState->scattererSubportCacheInsertCount.fetch_add(
      1, std::memory_order_relaxed);
}

void eraseScattererSubportQueueTokens(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& connectionId) {
  if (runtimeState == nullptr || connectionId.empty()) {
    return;
  }
  std::lock_guard<std::mutex> lock(runtimeState->scattererSubportQueueTokenCacheMutex);
  runtimeState->scattererSubportQueueTokenByScattererHandle.erase(connectionId);
}

absl::Status populateScattererSubportQueueTokenCache(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    OpNetSubstrateStateMachineAdapter* adapter,
    const std::string& connectionId) {
  if (runtimeState == nullptr) {
    return absl::FailedPreconditionError("runtime state must be provided");
  }
  if (adapter == nullptr) {
    return absl::FailedPreconditionError("adapter must be provided");
  }
  if (connectionId.empty()) {
    return absl::InvalidArgumentError("connection_id must not be empty");
  }
  const absl::StatusOr<std::vector<OpNetSubstrateStateMachineAdapter::ScattererSubportQueueBinding>>
      bindings = adapter->resolveScattererSubportQueueBindings(
          connectionId,
          OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
  if (!bindings.ok()) {
    return bindings.status();
  }
  std::unordered_map<std::string, std::string> subportQueueTokens;
  subportQueueTokens.reserve(bindings->size());
  for (const auto& binding : *bindings) {
    subportQueueTokens[binding.subportName] = queueKeyToken(binding.queueKey);
  }
  cacheScattererSubportQueueTokens(
      runtimeState, connectionId, std::move(subportQueueTokens));
  return absl::OkStatus();
}

struct WakeNotifyAttempt {
  std::string queueToken;
  size_t activeWaitersBefore = 0;
  size_t totalEntriesBefore = 0;
  bool claimedWaiter = false;
  uint64_t inactiveOrNullSkipped = 0;
  uint64_t skippedOwnedByWaiter = 0;
  uint64_t skippedOwnedByMerged = 0;
  uint64_t skippedOwnedByOther = 0;
  uint64_t firstBlockedWaiterId = 0;
  std::string firstBlockedOwnerState;
};

struct WaiterQueueStats {
  size_t activeEntries = 0;
  size_t totalEntries = 0;
  size_t claimableEntries = 0;
  size_t unclaimableEntries = 0;
};

enum class WaiterClaimMode : uint8_t {
  kSignalOnly = 0,
  kMergedOwnership = 1,
};

struct WaiterClaimDiagnostics {
  uint64_t skippedOwnedByWaiter = 0;
  uint64_t skippedOwnedByMerged = 0;
  uint64_t skippedOwnedByOther = 0;
  uint64_t firstBlockedWaiterId = 0;
  std::string firstBlockedOwnerState;
};

enum class WaiterQueueKind : uint8_t {
  kClaimable = 0,
  kUnclaimable = 1,
};

OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* waiterShardForIndex(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    size_t shardIndex);

void setWaiterPlacement(
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter,
    const OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement placement) {
  if (waiter == nullptr) {
    return;
  }
  waiter->placement.store(
      static_cast<uint8_t>(placement), std::memory_order_release);
}

std::deque<std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>&
waiterDequeForQueueKind(
    OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard,
    const std::string& queueToken,
    const WaiterQueueKind queueKind) {
  if (queueKind == WaiterQueueKind::kClaimable) {
    return shard->claimableWaitersByQueue[queueToken];
  }
  return shard->unclaimableWaitersByQueue[queueToken];
}

bool eraseWaiterFromQueueMap(
    std::unordered_map<
        std::string,
        std::deque<
            std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>>& queueMap,
    const std::string& queueToken,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  auto queueIt = queueMap.find(queueToken);
  if (queueIt == queueMap.end()) {
    return false;
  }
  auto& queueWaiters = queueIt->second;
  const auto oldSize = queueWaiters.size();
  queueWaiters.erase(
      std::remove(queueWaiters.begin(), queueWaiters.end(), waiter),
      queueWaiters.end());
  if (queueWaiters.empty()) {
    queueMap.erase(queueIt);
  }
  return queueWaiters.size() != oldSize;
}

void removeWaiterFromAllQueuesLocked(
    OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard,
    const std::string& queueToken,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  if (shard == nullptr || waiter == nullptr) {
    return;
  }
  static_cast<void>(
      eraseWaiterFromQueueMap(shard->claimableWaitersByQueue, queueToken, waiter));
  static_cast<void>(
      eraseWaiterFromQueueMap(shard->unclaimableWaitersByQueue, queueToken, waiter));
  setWaiterPlacement(
      waiter, OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kNone);
}

void insertWaiterIntoQueueLocked(
    OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard,
    const std::string& queueToken,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter,
    const WaiterQueueKind queueKind,
    const bool pushFront = false) {
  if (shard == nullptr || waiter == nullptr) {
    return;
  }
  auto& queueWaiters = waiterDequeForQueueKind(shard, queueToken, queueKind);
  if (pushFront) {
    queueWaiters.push_front(waiter);
  } else {
    queueWaiters.push_back(waiter);
  }
  setWaiterPlacement(
      waiter,
      queueKind == WaiterQueueKind::kClaimable
          ? OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kClaimable
          : OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kUnclaimable);
}

bool moveWaiterToQueueKind(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter,
    const WaiterQueueKind queueKind,
    const bool pushFront = false) {
  if (runtimeState == nullptr || waiter == nullptr) {
    return false;
  }
  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, waiter->queueShardIndex);
  if (shard == nullptr) {
    return false;
  }
  std::unique_lock<std::shared_mutex> lock(shard->mutex);
  removeWaiterFromAllQueuesLocked(shard, waiter->queueKeyToken, waiter);
  if (!waiter->active.load(std::memory_order_relaxed)) {
    return false;
  }
  insertWaiterIntoQueueLocked(shard, waiter->queueKeyToken, waiter, queueKind, pushFront);
  return true;
}

size_t waiterShardIndexForQueue(
    const OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken);

OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* waiterShardForIndex(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    size_t shardIndex);

WaiterQueueStats waiterQueueStatsForToken(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken) {
  WaiterQueueStats stats;
  if (runtimeState == nullptr) {
    return stats;
  }
  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, waiterShardIndexForQueue(runtimeState, queueToken));
  if (shard == nullptr) {
    return stats;
  }
  std::shared_lock<std::shared_mutex> lock(shard->mutex);
  const auto claimableIt = shard->claimableWaitersByQueue.find(queueToken);
  if (claimableIt != shard->claimableWaitersByQueue.end()) {
    stats.claimableEntries = claimableIt->second.size();
    for (const auto& waiter : claimableIt->second) {
      if (waiter != nullptr && waiter->active.load(std::memory_order_relaxed)) {
        ++stats.activeEntries;
      }
    }
  }
  const auto unclaimableIt = shard->unclaimableWaitersByQueue.find(queueToken);
  if (unclaimableIt != shard->unclaimableWaitersByQueue.end()) {
    stats.unclaimableEntries = unclaimableIt->second.size();
    for (const auto& waiter : unclaimableIt->second) {
      if (waiter != nullptr && waiter->active.load(std::memory_order_relaxed)) {
        ++stats.activeEntries;
      }
    }
  }
  stats.totalEntries = stats.claimableEntries + stats.unclaimableEntries;
  return stats;
}

std::vector<std::string> normalizeWakeTokens(std::vector<std::string> tokens) {
  std::sort(tokens.begin(), tokens.end());
  tokens.erase(std::unique(tokens.begin(), tokens.end()), tokens.end());
  return tokens;
}

std::vector<std::string> tokenDiff(
    const std::vector<std::string>& lhs,
    const std::vector<std::string>& rhs) {
  std::set<std::string> rhsSet(rhs.begin(), rhs.end());
  std::vector<std::string> diff;
  for (const std::string& token : lhs) {
    if (!rhsSet.contains(token)) {
      diff.push_back(token);
    }
  }
  return normalizeWakeTokens(std::move(diff));
}

std::string formatTokenList(const std::vector<std::string>& tokens) {
  return absl::StrCat("[", absl::StrJoin(tokens, ","), "]");
}

std::string formatNotifyAttempts(const std::vector<WakeNotifyAttempt>& attempts) {
  std::vector<std::string> fields;
  fields.reserve(attempts.size());
  for (const WakeNotifyAttempt& attempt : attempts) {
    fields.push_back(
        absl::StrCat(
            attempt.queueToken,
            "{active_before=",
            attempt.activeWaitersBefore,
            ",total_before=",
            attempt.totalEntriesBefore,
            ",claimed=",
            attempt.claimedWaiter ? "true" : "false",
            ",skipped_inactive_or_null=",
            attempt.inactiveOrNullSkipped,
            ",skipped_owned_by_waiter=",
            attempt.skippedOwnedByWaiter,
            ",skipped_owned_by_merged=",
            attempt.skippedOwnedByMerged,
            ",skipped_owned_by_other=",
            attempt.skippedOwnedByOther,
            ",first_blocked_waiter_id=",
            attempt.firstBlockedWaiterId,
            ",first_blocked_owner_state=",
            attempt.firstBlockedOwnerState,
            "}"));
  }
  return absl::StrCat("[", absl::StrJoin(fields, ";"), "]");
}

bool shouldCollectWakeDiagnostics(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState) {
  if (runtimeState == nullptr || !FLAGS_braft_opnet_substrate_enable_wake_diagnostics) {
    return false;
  }
  const int32_t sampleRate = std::max(FLAGS_braft_opnet_substrate_wake_diag_sample_rate, 1);
  const uint64_t requestOrdinal = runtimeState->wakeDiagRequestCounter.fetch_add(
      1, std::memory_order_relaxed);
  return sampleRate == 1 || (requestOrdinal % static_cast<uint64_t>(sampleRate) == 0);
}

std::vector<std::string> impactedTokensFromImpact(
    const OpNetSubstrateStateMachineAdapter::OperationImpact& impact) {
  std::vector<std::string> tokens;
  tokens.reserve(static_cast<size_t>(impact.impactedQueueKeys.size()));
  for (const state_machine::MultiQueueQueueKey& queueKey : impact.impactedQueueKeys) {
    tokens.push_back(queueKeyToken(queueKey));
  }
  return normalizeWakeTokens(std::move(tokens));
}

size_t waiterShardIndexForQueue(
    const OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken) {
  if (runtimeState == nullptr || runtimeState->waiterShards.empty()) {
    return 0;
  }
  return std::hash<std::string>{}(queueToken) % runtimeState->waiterShards.size();
}

OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* waiterShardForIndex(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const size_t shardIndex) {
  if (runtimeState == nullptr || runtimeState->waiterShards.empty()) {
    return nullptr;
  }
  const size_t safeIndex = shardIndex % runtimeState->waiterShards.size();
  return runtimeState->waiterShards[safeIndex].get();
}

bool reserveGlobalWaiterSlot(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState) {
  if (runtimeState == nullptr) {
    return false;
  }
  size_t current = runtimeState->totalWaiters.load(std::memory_order_relaxed);
  while (true) {
    if (current >= static_cast<size_t>(runtimeState->maxWaitersGlobal)) {
      return false;
    }
    if (runtimeState->totalWaiters.compare_exchange_weak(
            current,
            current + 1,
            std::memory_order_acq_rel,
            std::memory_order_relaxed)) {
      return true;
    }
  }
}

void releaseGlobalWaiterSlot(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState) {
  if (runtimeState == nullptr) {
    return;
  }
  const size_t previous =
      runtimeState->totalWaiters.fetch_sub(1, std::memory_order_acq_rel);
  ABSL_CHECK(previous > 0);
}

absl::StatusOr<std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>
registerWaiter(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    DataPlaneStreamRuntime* streamRuntime,
    const std::string& queueToken,
    const std::string& consumerConnectionId) {
  if (runtimeState == nullptr || streamRuntime == nullptr) {
    return absl::FailedPreconditionError("runtime state must be provided");
  }
  const uint64_t leaderEpoch =
      runtimeState->activeLeaderEpoch.load(std::memory_order_acquire);
  if (leaderEpoch == 0) {
    return absl::UnavailableError("leader required");
  }
  std::lock_guard<std::mutex> streamLock(streamRuntime->waitersMutex);
  if (streamRuntime->waiters.size() >=
      static_cast<size_t>(runtimeState->maxWaitersPerStream)) {
    runtimeState->waiterCapacityRejectCount.fetch_add(1, std::memory_order_relaxed);
    return absl::ResourceExhaustedError("max per-stream dequeue waiters reached");
  }

  if (!reserveGlobalWaiterSlot(runtimeState)) {
    runtimeState->waiterCapacityRejectCount.fetch_add(1, std::memory_order_relaxed);
    return absl::ResourceExhaustedError("max global dequeue waiters reached");
  }

  const size_t shardIndex = waiterShardIndexForQueue(runtimeState, queueToken);
  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, shardIndex);
  if (shard == nullptr) {
    releaseGlobalWaiterSlot(runtimeState);
    return absl::FailedPreconditionError("waiter shard must be initialized");
  }

  std::unique_lock<std::shared_mutex> shardLock(shard->mutex);
  const auto claimableIt = shard->claimableWaitersByQueue.find(queueToken);
  const auto unclaimableIt = shard->unclaimableWaitersByQueue.find(queueToken);
  const size_t existingClaimable =
      claimableIt == shard->claimableWaitersByQueue.end() ? 0 : claimableIt->second.size();
  const size_t existingUnclaimable =
      unclaimableIt == shard->unclaimableWaitersByQueue.end() ? 0 : unclaimableIt->second.size();
  if (
      existingClaimable + existingUnclaimable >=
      static_cast<size_t>(runtimeState->maxWaitersPerQueue)) {
    releaseGlobalWaiterSlot(runtimeState);
    runtimeState->waiterCapacityRejectCount.fetch_add(1, std::memory_order_relaxed);
    return absl::ResourceExhaustedError("max per-queue dequeue waiters reached");
  }

  auto waiter = std::make_shared<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>();
  waiter->waiterId = runtimeState->nextWaiterId.fetch_add(1, std::memory_order_relaxed);
  waiter->streamId = streamRuntime->streamId;
  waiter->queueShardIndex = shardIndex;
  waiter->leaderEpochAtRegistration = leaderEpoch;
  waiter->queueKeyToken = queueToken;
  waiter->consumerConnectionId = consumerConnectionId;

  insertWaiterIntoQueueLocked(shard, queueToken, waiter, WaiterQueueKind::kClaimable);
  streamRuntime->waiters.insert(waiter);
  runtimeState->waiterRegisteredCount.fetch_add(1, std::memory_order_relaxed);
  return waiter;
}

void unregisterWaiter(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    DataPlaneStreamRuntime* streamRuntime,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  if (runtimeState == nullptr || streamRuntime == nullptr || waiter == nullptr) {
    return;
  }
  if (!waiter->active.exchange(false, std::memory_order_acq_rel)) {
    return;
  }
  const auto ownership = waiterOwnershipState(waiter);
  if (
      ownership != OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCompleted &&
      ownership != OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kTimedOut &&
      ownership != OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCancelled) {
    waiter->ownershipState.store(
        static_cast<uint8_t>(
            OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCancelled),
        std::memory_order_release);
  }
  std::lock_guard<std::mutex> streamLock(streamRuntime->waitersMutex);
  streamRuntime->waiters.erase(waiter);
  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, waiter->queueShardIndex);
  if (shard != nullptr) {
    std::unique_lock<std::shared_mutex> shardLock(shard->mutex);
    removeWaiterFromAllQueuesLocked(shard, waiter->queueKeyToken, waiter);
  }
  releaseGlobalWaiterSlot(runtimeState);
}

std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>
claimOneWaiterForQueue(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken,
    const WaiterClaimMode claimMode,
    uint64_t* inactiveOrNullSkippedCount = nullptr,
    WaiterClaimDiagnostics* claimDiagnostics = nullptr) {
  if (runtimeState == nullptr) {
    return nullptr;
  }

  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, waiterShardIndexForQueue(runtimeState, queueToken));
  if (shard == nullptr) {
    return nullptr;
  }

  std::unique_lock<std::shared_mutex> lock(shard->mutex);
  auto queueIt = shard->claimableWaitersByQueue.find(queueToken);
  size_t remainingToInspect =
      queueIt == shard->claimableWaitersByQueue.end() ? 0 : queueIt->second.size();
  uint64_t skipped = 0;
  while (queueIt != shard->claimableWaitersByQueue.end() &&
         !queueIt->second.empty() &&
         remainingToInspect > 0) {
    --remainingToInspect;
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord> waiter =
        queueIt->second.front();
    queueIt->second.pop_front();
    if (queueIt->second.empty()) {
      shard->claimableWaitersByQueue.erase(queueIt);
    }
    if (waiter == nullptr) {
      ++skipped;
      queueIt = shard->claimableWaitersByQueue.find(queueToken);
      continue;
    }
    const bool isActive = waiter->active.load(std::memory_order_relaxed);
    if (!isActive) {
      ++skipped;
      setWaiterPlacement(
          waiter, OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kNone);
      queueIt = shard->claimableWaitersByQueue.find(queueToken);
      continue;
    }
    if (claimMode == WaiterClaimMode::kMergedOwnership) {
      if (!tryAcquireWaiterOwnershipForMergedPath(waiter)) {
        const auto state = waiterOwnershipState(waiter);
        if (
            state == OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned ||
            state ==
                OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter ||
            state ==
                OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged) {
          insertWaiterIntoQueueLocked(
              shard,
              queueToken,
              waiter,
              state ==
                      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned
                  ? WaiterQueueKind::kClaimable
                  : WaiterQueueKind::kUnclaimable);
        }
        queueIt = shard->claimableWaitersByQueue.find(queueToken);
        continue;
      }
      if (!waiter->active.load(std::memory_order_relaxed)) {
        static_cast<void>(releaseWaiterOwnershipFromMergedPath(waiter));
        ++skipped;
        setWaiterPlacement(
            waiter, OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kNone);
        queueIt = shard->claimableWaitersByQueue.find(queueToken);
        continue;
      }
    } else {
      const auto state = waiterOwnershipState(waiter);
      if (state !=
          OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned) {
        if (claimDiagnostics != nullptr && claimDiagnostics->firstBlockedWaiterId == 0) {
          claimDiagnostics->firstBlockedWaiterId = waiter->waiterId;
          claimDiagnostics->firstBlockedOwnerState = waiterOwnershipStateName(state);
        }
        if (
            claimDiagnostics != nullptr &&
            state ==
                OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter) {
          ++claimDiagnostics->skippedOwnedByWaiter;
        } else if (
            claimDiagnostics != nullptr &&
            state ==
                OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged) {
          ++claimDiagnostics->skippedOwnedByMerged;
        } else if (claimDiagnostics != nullptr) {
          ++claimDiagnostics->skippedOwnedByOther;
        }
        if (
            state == OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByWaiter ||
            state ==
                OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kOwnedByMerged) {
          insertWaiterIntoQueueLocked(
              shard, queueToken, waiter, WaiterQueueKind::kUnclaimable);
        } else if (
            state ==
            OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned) {
          insertWaiterIntoQueueLocked(
              shard, queueToken, waiter, WaiterQueueKind::kClaimable);
        } else {
          setWaiterPlacement(
              waiter, OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kNone);
        }
        queueIt = shard->claimableWaitersByQueue.find(queueToken);
        continue;
      }
    }
    setWaiterPlacement(
        waiter, OpNetSubstrateNodeGrpcService::RuntimeState::WaiterPlacement::kNone);
    if (inactiveOrNullSkippedCount != nullptr) {
      *inactiveOrNullSkippedCount += skipped;
    }
    return waiter;
  }
  if (inactiveOrNullSkippedCount != nullptr) {
    *inactiveOrNullSkippedCount += skipped;
  }
  return nullptr;
}

void requeueClaimedWaiterFront(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter) {
  if (runtimeState == nullptr || waiter == nullptr) {
    return;
  }
  if (!waiter->active.load(std::memory_order_relaxed)) {
    return;
  }
  if (
      waiterOwnershipState(waiter) !=
      OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kUnowned) {
    return;
  }
  static_cast<void>(
      moveWaiterToQueueKind(runtimeState, waiter, WaiterQueueKind::kClaimable, true));
}

void signalWaiter(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>& waiter,
    const std::optional<state_machine::QueueMessage>& mergedDequeuedMessage = std::nullopt,
    const std::optional<OpNetSubstrateGatherDelivery>& mergedGatherDelivery = std::nullopt,
    const std::optional<std::string>& signalSourceRequestId = std::nullopt,
    const std::optional<std::string>& signalSourcePath = std::nullopt) {
  if (runtimeState == nullptr || waiter == nullptr) {
    return;
  }
  const uint64_t activeLeaderEpoch =
      runtimeState->activeLeaderEpoch.load(std::memory_order_acquire);
  if (activeLeaderEpoch == 0 ||
      waiter->leaderEpochAtRegistration != activeLeaderEpoch) {
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate dropped waiter signal for stale leader epoch"
        << " waiter_id=" << waiter->waiterId
        << " stream_id=" << waiter->streamId
        << " queue_key=" << waiter->queueKeyToken
        << " waiter_epoch=" << waiter->leaderEpochAtRegistration
        << " active_leader_epoch=" << activeLeaderEpoch;
    return;
  }
  const bool waiterActiveBeforeSignal = waiter->active.load(std::memory_order_acquire);
  if (
      !waiterActiveBeforeSignal &&
      (mergedDequeuedMessage.has_value() || mergedGatherDelivery.has_value())) {
    runtimeState->stalePopSignalInactiveCount.fetch_add(
        1, std::memory_order_relaxed);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate stale-pop candidate: signaling inactive waiter"
        << " waiter_id=" << waiter->waiterId
        << " stream_id=" << waiter->streamId
        << " queue_key=" << waiter->queueKeyToken
        << " dequeue_connection_id=" << secretFingerprint(waiter->consumerConnectionId)
        << " merged_dequeue_message_id="
        << (mergedDequeuedMessage.has_value()
                ? mergedDequeuedMessage->message_id()
                : "")
        << " merged_gather_message_id="
        << (mergedGatherDelivery.has_value()
                ? mergedGatherDelivery->gather_message_id()
                : "");
  }
  bool waiterAlreadyTerminal = false;
  {
    std::lock_guard<std::mutex> waiterLock(waiter->mutex);
    waiterAlreadyTerminal = waiter->terminalResponseChosen;
    waiter->signaled = true;
    if (mergedDequeuedMessage.has_value()) {
      waiter->mergedDequeuedMessageReady = true;
      waiter->mergedDequeuedMessage = *mergedDequeuedMessage;
      waiter->mergedDequeuedMessageSignalSourceRequestId =
          signalSourceRequestId.has_value() ? *signalSourceRequestId : "";
      waiter->mergedDequeuedMessageSignalSourcePath =
          signalSourcePath.has_value() ? *signalSourcePath : "";
    } else {
      waiter->mergedDequeuedMessageReady = false;
      waiter->mergedDequeuedMessageSignalSourceRequestId.clear();
      waiter->mergedDequeuedMessageSignalSourcePath.clear();
    }
    if (mergedGatherDelivery.has_value()) {
      waiter->mergedGatherDeliveryReady = true;
      waiter->mergedGatherDelivery = *mergedGatherDelivery;
      waiter->mergedGatherDeliverySignalSourceRequestId =
          signalSourceRequestId.has_value() ? *signalSourceRequestId : "";
      waiter->mergedGatherDeliverySignalSourcePath =
          signalSourcePath.has_value() ? *signalSourcePath : "";
    } else {
      waiter->mergedGatherDeliveryReady = false;
      waiter->mergedGatherDeliverySignalSourceRequestId.clear();
      waiter->mergedGatherDeliverySignalSourcePath.clear();
    }
  }
  if (
      waiterAlreadyTerminal &&
      (mergedDequeuedMessage.has_value() || mergedGatherDelivery.has_value())) {
    runtimeState->stalePopSignalTerminalWaiterCount.fetch_add(
        1, std::memory_order_relaxed);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate stale-pop candidate: signaling waiter with terminal response chosen"
        << " waiter_id=" << waiter->waiterId
        << " stream_id=" << waiter->streamId
        << " queue_key=" << waiter->queueKeyToken
        << " dequeue_connection_id=" << secretFingerprint(waiter->consumerConnectionId)
        << " merged_dequeue_message_id="
        << (mergedDequeuedMessage.has_value()
                ? mergedDequeuedMessage->message_id()
                : "")
        << " merged_gather_message_id="
        << (mergedGatherDelivery.has_value()
                ? mergedGatherDelivery->gather_message_id()
                : "")
        << " signal_source_request_id="
        << (signalSourceRequestId.has_value() ? *signalSourceRequestId : "")
        << " signal_source_path="
        << (signalSourcePath.has_value() ? *signalSourcePath : "");
  }
  waiter->cv.notify_one();
  waiter->baton.post();
  runtimeState->waiterWokenCount.fetch_add(1, std::memory_order_relaxed);
}

bool notifyOneWaiterForQueue(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken,
    WakeNotifyAttempt* attempt = nullptr) {
  constexpr int32_t kWakeRetryAttempts = 5;
  constexpr auto kWakeRetrySleep = std::chrono::milliseconds(1);
  uint64_t inactiveOrNullSkipped = 0;
  WaiterClaimDiagnostics claimDiagnostics;
  if (attempt != nullptr) {
    attempt->queueToken = queueToken;
    const WaiterQueueStats beforeStats = waiterQueueStatsForToken(runtimeState, queueToken);
    attempt->activeWaitersBefore = beforeStats.activeEntries;
    attempt->totalEntriesBefore = beforeStats.totalEntries;
  }
  const std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord> waiter =
      [&]() {
        std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord> claimed =
            claimOneWaiterForQueue(
                runtimeState,
                queueToken,
                WaiterClaimMode::kSignalOnly,
                &inactiveOrNullSkipped,
                &claimDiagnostics);
        if (claimed != nullptr) {
          return claimed;
        }
        for (int32_t attemptIndex = 0; attemptIndex < kWakeRetryAttempts; ++attemptIndex) {
          const WaiterQueueStats queueStats = waiterQueueStatsForToken(runtimeState, queueToken);
          if (queueStats.claimableEntries == 0 && queueStats.unclaimableEntries == 0) {
            break;
          }
          if (queueStats.claimableEntries == 0 && queueStats.unclaimableEntries > 0) {
            std::this_thread::sleep_for(kWakeRetrySleep);
          }
          claimed = claimOneWaiterForQueue(
              runtimeState,
              queueToken,
              WaiterClaimMode::kSignalOnly,
              &inactiveOrNullSkipped,
              &claimDiagnostics);
          if (claimed != nullptr) {
            break;
          }
        }
        return claimed;
      }();
  if (attempt != nullptr) {
    attempt->inactiveOrNullSkipped = inactiveOrNullSkipped;
    attempt->claimedWaiter = waiter != nullptr;
    attempt->skippedOwnedByWaiter = claimDiagnostics.skippedOwnedByWaiter;
    attempt->skippedOwnedByMerged = claimDiagnostics.skippedOwnedByMerged;
    attempt->skippedOwnedByOther = claimDiagnostics.skippedOwnedByOther;
    attempt->firstBlockedWaiterId = claimDiagnostics.firstBlockedWaiterId;
    attempt->firstBlockedOwnerState = claimDiagnostics.firstBlockedOwnerState;
  }
  signalWaiter(runtimeState, waiter);
  return waiter != nullptr;
}

bool queueHasParkedWaiters(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    const std::string& queueToken) {
  if (runtimeState == nullptr) {
    return false;
  }
  OpNetSubstrateNodeGrpcService::RuntimeState::WaiterShard* shard =
      waiterShardForIndex(runtimeState, waiterShardIndexForQueue(runtimeState, queueToken));
  if (shard == nullptr) {
    return false;
  }
  std::shared_lock<std::shared_mutex> lock(shard->mutex);
  const auto claimableIt = shard->claimableWaitersByQueue.find(queueToken);
  if (claimableIt != shard->claimableWaitersByQueue.end() && !claimableIt->second.empty()) {
    return true;
  }
  const auto unclaimableIt = shard->unclaimableWaitersByQueue.find(queueToken);
  return unclaimableIt != shard->unclaimableWaitersByQueue.end() &&
      !unclaimableIt->second.empty();
}

void cancelWaitersForStream(
    OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
    DataPlaneStreamRuntime* streamRuntime) {
  if (runtimeState == nullptr || streamRuntime == nullptr) {
    return;
  }
  std::vector<std::shared_ptr<OpNetSubstrateNodeGrpcService::RuntimeState::WaiterRecord>>
      waiters;
  {
    std::lock_guard<std::mutex> lock(streamRuntime->waitersMutex);
    waiters.reserve(streamRuntime->waiters.size());
    for (const auto& waiter : streamRuntime->waiters) {
      if (waiter != nullptr) {
        waiters.push_back(waiter);
      }
    }
  }
  for (const auto& waiter : waiters) {
    {
      std::lock_guard<std::mutex> waiterLock(waiter->mutex);
      waiter->cancelled = true;
      waiter->ownershipState.store(
          static_cast<uint8_t>(
              OpNetSubstrateNodeGrpcService::RuntimeState::WaiterOwnershipState::kCancelled),
          std::memory_order_release);
    }
    waiter->cv.notify_one();
    waiter->baton.post();
    runtimeState->waiterCancelledCount.fetch_add(1, std::memory_order_relaxed);
  }
}

class ActiveDataPlaneSession final {
 public:
  ActiveDataPlaneSession(
      OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState,
      std::shared_ptr<DataPlaneStreamRuntime> streamRuntime,
      ::grpc::ServerReaderWriter<
          OpNetSubstrateDataPlaneResponse,
          OpNetSubstrateDataPlaneRequest>* stream)
      : runtimeState_(runtimeState),
        streamRuntime_(std::move(streamRuntime)),
        stream_(stream) {
    registerActiveStream(runtimeState_, streamRuntime_);
    writerThread_ = std::thread([this]() {
      while (true) {
        OpNetSubstrateDataPlaneResponse response;
        {
          std::unique_lock<std::mutex> lock(streamRuntime_->responseMutex);
          streamRuntime_->responseCv.wait(
              lock,
              [&]() {
                return streamRuntime_->stopRequested.load(
                           std::memory_order_acquire) ||
                    !streamRuntime_->pendingResponses.empty();
              });
          if (streamRuntime_->pendingResponses.empty()) {
            if (streamRuntime_->stopRequested.load(std::memory_order_relaxed)) {
              break;
            }
            continue;
          }
          response = std::move(streamRuntime_->pendingResponses.front());
          streamRuntime_->pendingResponses.pop_front();
        }
        if (!stream_->Write(response)) {
          OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
              << "substrate DataPlaneStream writer failed"
              << " stream_id=" << streamRuntime_->streamId
              << " request_id=" << response.request_id();
          streamRuntime_->writerFailed.store(true, std::memory_order_release);
          requestStop();
          break;
        }
      }
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream writer exited"
          << " stream_id=" << streamRuntime_->streamId;
    });
  }

  ~ActiveDataPlaneSession() {
    close();
  }

  ActiveDataPlaneSession(const ActiveDataPlaneSession&) = delete;
  ActiveDataPlaneSession& operator=(const ActiveDataPlaneSession&) = delete;

  bool enqueueResponse(OpNetSubstrateDataPlaneResponse response) const {
    if (streamRuntime_->stopRequested.load(std::memory_order_acquire)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream response dropped: stop requested"
          << " stream_id=" << streamRuntime_->streamId
          << " request_id=" << response.request_id();
      return false;
    }
    std::lock_guard<std::mutex> lock(streamRuntime_->responseMutex);
    if (streamRuntime_->stopRequested.load(std::memory_order_relaxed)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream response dropped after lock: stop requested"
          << " stream_id=" << streamRuntime_->streamId
          << " request_id=" << response.request_id();
      return false;
    }
    streamRuntime_->pendingResponses.push_back(std::move(response));
    streamRuntime_->responseCv.notify_one();
    return true;
  }

  void requestStop() const {
    const bool alreadyStopped = streamRuntime_->stopRequested.exchange(
        true, std::memory_order_acq_rel);
    if (!alreadyStopped) {
      streamRuntime_->cancellationSource.requestCancellation();
      cancelWaitersForStream(runtimeState_, streamRuntime_.get());
    }
    streamRuntime_->responseCv.notify_all();
  }

  void waitForInFlightRequests() const {
    std::unique_lock<std::mutex> lock(streamRuntime_->inFlightMutex);
    streamRuntime_->inFlightCv.wait(
        lock,
        [&]() {
          return streamRuntime_->inFlightRequests.load(
                     std::memory_order_acquire) == 0;
        });
  }

  void waitForBackgroundTasks() const {
    std::unique_lock<std::mutex> lock(streamRuntime_->inFlightMutex);
    streamRuntime_->inFlightCv.wait(
        lock,
        [&]() {
          return streamRuntime_->backgroundTasks.load(
                     std::memory_order_acquire) == 0;
        });
  }

  void waitForQuiescence() const {
    std::unique_lock<std::mutex> lock(streamRuntime_->inFlightMutex);
    streamRuntime_->inFlightCv.wait(
        lock,
        [&]() {
          return streamRuntime_->inFlightRequests.load(
                     std::memory_order_acquire) == 0 &&
              streamRuntime_->backgroundTasks.load(
                  std::memory_order_acquire) == 0;
        });
  }

  void finishGracefully() {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    waitForInFlightRequests();
    streamRuntime_->cancellationSource.requestCancellation();
    waitForBackgroundTasks();
    streamRuntime_->stopRequested.store(true, std::memory_order_release);
    streamRuntime_->responseCv.notify_all();
    if (writerThread_.joinable()) {
      writerThread_.join();
    }
    unregisterActiveStream(runtimeState_, streamRuntime_);
  }

  void close() {
    if (closed_.exchange(true, std::memory_order_acq_rel)) {
      return;
    }
    requestStop();
    waitForQuiescence();
    if (writerThread_.joinable()) {
      writerThread_.join();
    }
    unregisterActiveStream(runtimeState_, streamRuntime_);
  }

  uint64_t streamId() const {
    return streamRuntime_ == nullptr ? 0 : streamRuntime_->streamId;
  }

  bool writerFailed() const {
    return streamRuntime_ != nullptr &&
        streamRuntime_->writerFailed.load(std::memory_order_acquire);
  }

  std::shared_ptr<DataPlaneStreamRuntime> streamRuntime() const {
    return streamRuntime_;
  }

 private:
  OpNetSubstrateNodeGrpcService::RuntimeState* runtimeState_ = nullptr;
  std::shared_ptr<DataPlaneStreamRuntime> streamRuntime_;
  ::grpc::ServerReaderWriter<
      OpNetSubstrateDataPlaneResponse,
      OpNetSubstrateDataPlaneRequest>* stream_ = nullptr;
  std::thread writerThread_;
  std::atomic<bool> closed_{false};
};

}  // namespace

OpNetSubstrateNodeGrpcService::OpNetSubstrateNodeGrpcService(
  OpNetSubstrateStateMachineAdapter* adapter)
    : adapter_(adapter),
      redirectGroup1LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup1ReachableAddressHints_(makeEmptyReachableAddressHints()),
      redirectGroup2LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup2ReachableAddressHints_(makeEmptyReachableAddressHints()),
      redirectGroup3LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup3ReachableAddressHints_(makeEmptyReachableAddressHints()),
      runtimeState_(std::make_unique<RuntimeState>(
          FLAGS_braft_opnet_substrate_connection_queue_cache_capacity)) {
  _initializeLeadershipTracking();
}

OpNetSubstrateNodeGrpcService::OpNetSubstrateNodeGrpcService(
    OpNetSubstrateStateMachineAdapter* adapter,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        leaderTargets)
    : adapter_(adapter),
      redirectGroup1LeaderTargets_(
          leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets),
      redirectGroup1ReachableAddressHints_(
          buildReachableAddressHintsFromLeaderTargets(
              leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets)),
      redirectGroup2LeaderTargets_(
          leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets),
      redirectGroup2ReachableAddressHints_(
          buildReachableAddressHintsFromLeaderTargets(
              leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets)),
      redirectGroup3LeaderTargets_(
          leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets),
      redirectGroup3ReachableAddressHints_(
          buildReachableAddressHintsFromLeaderTargets(
              leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets)),
      runtimeState_(std::make_unique<RuntimeState>(
          FLAGS_braft_opnet_substrate_connection_queue_cache_capacity)) {
  _initializeLeadershipTracking();
}

OpNetSubstrateNodeGrpcService::OpNetSubstrateNodeGrpcService(
    OpNetSubstrateStateMachineAdapter* adapter,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        primaryLeaderTargets,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        secondaryLeaderTargets)
    : adapter_(adapter),
      redirectGroup1LeaderTargets_(
          primaryLeaderTargets == nullptr ? makeEmptyLeaderTargets()
                                          : std::move(primaryLeaderTargets)),
      redirectGroup1ReachableAddressHints_(
          buildReachableAddressHintsFromLeaderTargets(redirectGroup1LeaderTargets_)),
      redirectGroup2LeaderTargets_(
          secondaryLeaderTargets == nullptr ? makeEmptyLeaderTargets()
                                            : std::move(secondaryLeaderTargets)),
      redirectGroup2ReachableAddressHints_(
          buildReachableAddressHintsFromLeaderTargets(redirectGroup2LeaderTargets_)),
      redirectGroup3LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup3ReachableAddressHints_(makeEmptyReachableAddressHints()),
      runtimeState_(std::make_unique<RuntimeState>(
          FLAGS_braft_opnet_substrate_connection_queue_cache_capacity)) {
  _initializeLeadershipTracking();
}

OpNetSubstrateNodeGrpcService::OpNetSubstrateNodeGrpcService(
    OpNetSubstrateStateMachineAdapter* adapter,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        redirectGroup1LeaderTargets,
    std::shared_ptr<const std::unordered_set<std::string>>
        redirectGroup1ReachableAddressHints,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        redirectGroup2LeaderTargets,
    std::shared_ptr<const std::unordered_set<std::string>>
        redirectGroup2ReachableAddressHints,
    std::shared_ptr<const std::unordered_map<std::string, std::string>>
        redirectGroup3LeaderTargets,
    std::shared_ptr<const std::unordered_set<std::string>>
        redirectGroup3ReachableAddressHints)
    : adapter_(adapter),
      redirectGroup1LeaderTargets_(
          redirectGroup1LeaderTargets == nullptr
              ? makeEmptyLeaderTargets()
              : std::move(redirectGroup1LeaderTargets)),
      redirectGroup1ReachableAddressHints_(
          resolveReachableAddressHints(
              std::move(redirectGroup1ReachableAddressHints),
              redirectGroup1LeaderTargets_)),
      redirectGroup2LeaderTargets_(
          redirectGroup2LeaderTargets == nullptr
              ? makeEmptyLeaderTargets()
              : std::move(redirectGroup2LeaderTargets)),
      redirectGroup2ReachableAddressHints_(
          resolveReachableAddressHints(
              std::move(redirectGroup2ReachableAddressHints),
              redirectGroup2LeaderTargets_)),
      redirectGroup3LeaderTargets_(
          redirectGroup3LeaderTargets == nullptr
              ? makeEmptyLeaderTargets()
              : std::move(redirectGroup3LeaderTargets)),
      redirectGroup3ReachableAddressHints_(
          resolveReachableAddressHints(
              std::move(redirectGroup3ReachableAddressHints),
              redirectGroup3LeaderTargets_)),
      runtimeState_(std::make_unique<RuntimeState>(
          FLAGS_braft_opnet_substrate_connection_queue_cache_capacity)) {
  _initializeLeadershipTracking();
}

OpNetSubstrateNodeGrpcService::~OpNetSubstrateNodeGrpcService() {
  stopCallDeadlockDetector();
  if (adapter_ != nullptr) {
    adapter_->setPromiseRootChangedCallback(nullptr);
    adapter_->removeLeadershipObserver(this);
  }
}

void OpNetSubstrateNodeGrpcService::onLeaderStart(
    const lumesof::braft_utils::LeadershipStateSnapshot& snapshot) {
  if (runtimeState_ == nullptr) {
    return;
  }
  runtimeState_->activeLeaderEpoch.store(
      snapshot.leaderEpoch, std::memory_order_release);
  runtimeState_->activeLeaderTerm.store(snapshot.term, std::memory_order_release);
  // Substrate design §15.2: a new leader starts with no timers.
  _resetCallDeadlockDetector();
  OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
      << "substrate leader epoch activated"
      << " replica=" << currentReplicaTag(runtimeState_.get())
      << " leader_epoch=" << snapshot.leaderEpoch
      << " term=" << snapshot.term;
}

void OpNetSubstrateNodeGrpcService::onLeaderStop(
    const lumesof::braft_utils::LeadershipStateSnapshot& snapshot,
    const absl::Status& status) {
  if (runtimeState_ == nullptr) {
    return;
  }
  runtimeState_->activeLeaderEpoch.store(0, std::memory_order_release);
  runtimeState_->activeLeaderTerm.store(snapshot.term, std::memory_order_release);
  ABSL_LOG(WARNING)
      << "substrate leader epoch lost"
      << " replica=" << currentReplicaTag(runtimeState_.get())
      << " leader_epoch=" << snapshot.leaderEpoch
      << " term=" << snapshot.term
      << " status=" << status;
  invalidateWaitersForLeaderEpoch(
      runtimeState_.get(), snapshot.leaderEpoch, snapshot.term);
  clearFutureWaiters(runtimeState_.get());
  _resetCallDeadlockDetector();
}

void OpNetSubstrateNodeGrpcService::_initializeLeadershipTracking() {
  if (adapter_ == nullptr || runtimeState_ == nullptr) {
    return;
  }
  const lumesof::braft_utils::LeadershipStateSnapshot snapshot =
      adapter_->leadershipStateSnapshot();
  runtimeState_->activeLeaderEpoch.store(
      snapshot.isLeader ? snapshot.leaderEpoch : 0,
      std::memory_order_release);
  runtimeState_->activeLeaderTerm.store(snapshot.term, std::memory_order_release);
  adapter_->addLeadershipObserver(this);
  adapter_->setPromiseRootChangedCallback(
      [runtimeState = runtimeState_.get()](const std::string& rootId) {
        wakeFutureWaiters(runtimeState, rootId);
      });
}

OpNetSubstrateNodeGrpcService::MergedOpTelemetrySnapshot
OpNetSubstrateNodeGrpcService::mergedOpTelemetrySnapshotForTest() const {
  if (runtimeState_ == nullptr) {
    return MergedOpTelemetrySnapshot{};
  }
  return MergedOpTelemetrySnapshot{
      .attemptCount =
          runtimeState_->mergedEnqueueAttemptCount.load(std::memory_order_relaxed),
      .hitCount =
          runtimeState_->mergedEnqueueHitCount.load(std::memory_order_relaxed),
      .fallbackCount =
          runtimeState_->mergedEnqueueFallbackCount.load(std::memory_order_relaxed),
  };
}

OpNetSubstrateNodeGrpcService::ScatterGatherTelemetrySnapshot
OpNetSubstrateNodeGrpcService::scatterGatherTelemetrySnapshotForTest() const {
  if (runtimeState_ == nullptr) {
    return ScatterGatherTelemetrySnapshot{};
  }
  return ScatterGatherTelemetrySnapshot{
      .addScattererCount = runtimeState_->addScattererCount.load(
          std::memory_order_relaxed),
      .addGathererCount = runtimeState_->addGathererCount.load(
          std::memory_order_relaxed),
      .scatterRequestCount = runtimeState_->scatterRequestCount.load(
          std::memory_order_relaxed),
      .scatterSuccessCount = runtimeState_->scatterSuccessCount.load(
          std::memory_order_relaxed),
      .gatherRequestCount = runtimeState_->gatherRequestCount.load(
          std::memory_order_relaxed),
      .gatherDeliveryCount = runtimeState_->gatherDeliveryCount.load(
          std::memory_order_relaxed),
      .gathererTicketCreatedCount = runtimeState_->gathererTicketCreatedCount.load(
          std::memory_order_relaxed),
      .gathererTicketFulfilledCount = runtimeState_->gathererTicketFulfilledCount.load(
          std::memory_order_relaxed),
      .gatherWaitMicrosTotal = runtimeState_->gatherWaitMicrosTotal.load(
          std::memory_order_relaxed),
      .gatherWaitSampleCount = runtimeState_->gatherWaitSampleCount.load(
          std::memory_order_relaxed),
      .gatherNotReadyTimeoutCount = runtimeState_->gatherNotReadyTimeoutCount.load(
          std::memory_order_relaxed),
      .scattererSubportCacheLookupCount =
          runtimeState_->scattererSubportCacheLookupCount.load(
              std::memory_order_relaxed),
      .scattererSubportCacheHitCount = runtimeState_->scattererSubportCacheHitCount.load(
          std::memory_order_relaxed),
      .scattererSubportCacheMissCount = runtimeState_->scattererSubportCacheMissCount.load(
          std::memory_order_relaxed),
      .scattererSubportCacheInsertCount =
          runtimeState_->scattererSubportCacheInsertCount.load(
              std::memory_order_relaxed),
      .connectionCacheLookupCount = runtimeState_->connectionCacheLookupCount.load(
          std::memory_order_relaxed),
      .connectionCacheHitCount = runtimeState_->connectionCacheHitCount.load(
          std::memory_order_relaxed),
      .connectionCacheMissCount = runtimeState_->connectionCacheMissCount.load(
          std::memory_order_relaxed),
      .connectionCacheMissRecoveredCount =
          runtimeState_->connectionCacheMissRecoveredCount.load(
              std::memory_order_relaxed),
      .connectionCacheMissFatalCount =
          runtimeState_->connectionCacheMissFatalCount.load(
              std::memory_order_relaxed),
      .connectionCacheInsertCount = runtimeState_->connectionCacheInsertCount.load(
          std::memory_order_relaxed),
      .connectionCacheEvictCountCapacity =
          runtimeState_->connectionCacheEvictCountCapacity.load(
              std::memory_order_relaxed),
      .connectionCacheEraseExplicitCount =
          runtimeState_->connectionCacheEraseExplicitCount.load(
              std::memory_order_relaxed),
      .leaderObservationCount = runtimeState_->leaderObservationCount.load(
          std::memory_order_relaxed),
      .leaderObservationErrorCount =
          runtimeState_->leaderObservationErrorCount.load(
              std::memory_order_relaxed),
      .leaderChangeCount = runtimeState_->leaderChangeCount.load(
          std::memory_order_relaxed),
      .totalProducerHandles = runtimeState_->totalProducerHandles.load(
          std::memory_order_relaxed),
      .totalConsumerHandles = runtimeState_->totalConsumerHandles.load(
          std::memory_order_relaxed),
      .totalScattererHandles = runtimeState_->totalScattererHandles.load(
          std::memory_order_relaxed),
      .totalHandlesAllTypes = runtimeState_->totalHandlesAllTypes.load(
          std::memory_order_relaxed),
  };
}

::grpc::Status OpNetSubstrateNodeGrpcService::AddProducer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateAddProducerRequest* request,
    OpNetSubstrateAddProducerResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    // Substrate design §16: the node's bind token, checked before anything
    // is validated further or proposed.
    const absl::Status bindTokenStatus = _checkNodeBindToken(
        request->job_id(), request->node_id(), request->node_bind_token());
    if (!bindTokenStatus.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              bindTokenStatus,
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), bindTokenStatus);
      }
      return ::grpc::Status::OK;
    }

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus =
        state_machine::validateUuidField("job_id", request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status linkRefStatus = validateProducerLinkRef(request->link_ref());
    if (!linkRefStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), linkRefStatus);
      return ::grpc::Status::OK;
    }
    if (request->port_name().empty()) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("port_name must not be empty"));
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<std::string> producerHandle =
        adapter_->addProducer(
            request->node_id(),
            request->job_id(),
            request->link_ref(),
            request->port_name());
    if (!producerHandle.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              producerHandle.status(),
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), producerHandle.status());
      }
      return ::grpc::Status::OK;
    }
    _setResultFromStatus(response->mutable_result(), absl::OkStatus());
    response->set_producer_handle(*producerHandle);
    recordHandleForTelemetry(
        runtimeState_.get(), *producerHandle, HandleTelemetryType::kProducer);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "AddProducer success"
        << " replica=" << currentReplicaTag(runtimeState_.get())
        << " node_id=" << request->node_id()
        << " job_id=" << request->job_id()
        << " link_ref=" << request->link_ref()
        << " port_name=" << request->port_name()
        << " producer_handle=" << secretFingerprint(*producerHandle);
    {
      std::optional<state_machine::MultiQueueQueueKey> queueKey = std::nullopt;
      bool gathererTarget = false;
      const absl::Status linkRefUuidStatus =
          state_machine::validateUuidField("link_ref", request->link_ref());
      if (linkRefUuidStatus.ok()) {
        state_machine::MultiQueueQueueKey resolvedQueueKey;
        resolvedQueueKey.set_job_id(request->job_id());
        resolvedQueueKey.set_queue_id(request->link_ref());
        queueKey = resolvedQueueKey;
      } else {
        const absl::StatusOr<state_machine::MultiQueueQueueKey>
            gathererDeliveryQueueKey =
                gathererDeliveryQueueKeyFromGathererLinkRef(request->link_ref());
        if (gathererDeliveryQueueKey.ok()) {
          queueKey = *gathererDeliveryQueueKey;
          gathererTarget = true;
        }
      }
      cacheConnectionMetadata(
          runtimeState_.get(),
          *producerHandle,
          RuntimeState::ConnectionMetadata{
              .queueKey = queueKey,
              .gathererTarget = gathererTarget,
              .connectionType = state_machine::MultiQueueConnectionType::PRODUCER,
          });
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate AddProducer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate AddProducer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate AddProducer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate AddProducer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::AddConsumer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateAddConsumerRequest* request,
    OpNetSubstrateAddConsumerResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    // Substrate design §16: the node's bind token, checked before anything
    // is validated further or proposed.
    const absl::Status bindTokenStatus = _checkNodeBindToken(
        request->job_id(), request->node_id(), request->node_bind_token());
    if (!bindTokenStatus.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              bindTokenStatus,
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), bindTokenStatus);
      }
      return ::grpc::Status::OK;
    }

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus =
        state_machine::validateUuidField("job_id", request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status linkRefStatus =
        state_machine::validateUuidField("link_ref", request->link_ref());
    if (!linkRefStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), linkRefStatus);
      return ::grpc::Status::OK;
    }
    if (request->port_name().empty()) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("port_name must not be empty"));
      return ::grpc::Status::OK;
    }
    if (request->max_concurrency() <= 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("max_concurrency must be > 0"));
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<std::string> consumerHandle = adapter_->addConsumer(
        request->node_id(),
        request->job_id(),
        request->link_ref(),
        request->port_name(),
        request->max_concurrency());
    if (!consumerHandle.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              consumerHandle.status(),
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), consumerHandle.status());
      }
      return ::grpc::Status::OK;
    }
    _setResultFromStatus(response->mutable_result(), absl::OkStatus());
    response->set_consumer_handle(*consumerHandle);
    recordHandleForTelemetry(
        runtimeState_.get(), *consumerHandle, HandleTelemetryType::kConsumer);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "AddConsumer success"
        << " replica=" << currentReplicaTag(runtimeState_.get())
        << " node_id=" << request->node_id()
        << " job_id=" << request->job_id()
        << " link_ref=" << request->link_ref()
        << " port_name=" << request->port_name()
        << " max_concurrency=" << request->max_concurrency()
        << " consumer_handle=" << secretFingerprint(*consumerHandle);
    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(request->job_id());
    queueKey.set_queue_id(request->link_ref());
    cacheConnectionMetadata(
        runtimeState_.get(),
        *consumerHandle,
        RuntimeState::ConnectionMetadata{
            .queueKey = queueKey,
            .connectionType = state_machine::MultiQueueConnectionType::CONSUMER,
        });
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate AddConsumer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate AddConsumer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate AddConsumer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate AddConsumer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::AddScatterer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateAddScattererRequest* request,
    OpNetSubstrateAddScattererResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    // Substrate design §16: the node's bind token, checked before anything
    // is validated further or proposed.
    const absl::Status bindTokenStatus = _checkNodeBindToken(
        request->job_id(), request->node_id(), request->node_bind_token());
    if (!bindTokenStatus.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              bindTokenStatus,
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), bindTokenStatus);
      }
      return ::grpc::Status::OK;
    }

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus =
        state_machine::validateUuidField("job_id", request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status scattererLinkRefStatus = state_machine::validateUuidField(
        "scatterer_link_ref", request->scatterer_link_ref());
    if (!scattererLinkRefStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), scattererLinkRefStatus);
      return ::grpc::Status::OK;
    }
    if (request->port_name().empty()) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("port_name must not be empty"));
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::ScattererAttachResult>
        scattererAttachResult = adapter_->addScatterer(
        request->node_id(),
        request->job_id(),
        request->scatterer_link_ref(),
        request->port_name());
    const absl::Status status = scattererAttachResult.ok() ? absl::OkStatus()
                                                        : scattererAttachResult.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
    }
    if (status.ok()) {
      response->set_connection_id(scattererAttachResult->connectionId);
      std::unordered_map<std::string, std::string> subportQueueTokens;
      subportQueueTokens.reserve(
          scattererAttachResult->queueBackedSubportBindings.size());
      for (const auto& binding : scattererAttachResult->queueBackedSubportBindings) {
        subportQueueTokens[binding.subportName] = queueKeyToken(binding.queueKey);
      }
      cacheScattererSubportQueueTokens(
          runtimeState_.get(),
          scattererAttachResult->connectionId,
          std::move(subportQueueTokens));
      recordHandleForTelemetry(
          runtimeState_.get(),
          scattererAttachResult->connectionId,
          HandleTelemetryType::kScatterer);
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "AddScatterer success"
          << " replica=" << currentReplicaTag(runtimeState_.get())
          << " node_id=" << request->node_id()
          << " job_id=" << request->job_id()
          << " scatterer_link_ref=" << request->scatterer_link_ref()
          << " port_name=" << request->port_name()
          << " connection_id=" << secretFingerprint(scattererAttachResult->connectionId)
          << " queue_binding_count="
          << scattererAttachResult->queueBackedSubportBindings.size();
      if (runtimeState_ != nullptr) {
        runtimeState_->addScattererCount.fetch_add(1, std::memory_order_relaxed);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate AddScatterer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate AddScatterer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate AddScatterer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate AddScatterer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::AddGatherer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateAddGathererRequest* request,
    OpNetSubstrateAddGathererResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    // Substrate design §16: the node's bind token, checked before anything
    // is validated further or proposed.
    const absl::Status bindTokenStatus = _checkNodeBindToken(
        request->job_id(), request->node_id(), request->node_bind_token());
    if (!bindTokenStatus.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              bindTokenStatus,
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), bindTokenStatus);
      }
      return ::grpc::Status::OK;
    }

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus =
        state_machine::validateUuidField("job_id", request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status gathererLinkRefStatus = state_machine::validateUuidField(
        "gatherer_link_ref", request->gatherer_link_ref());
    if (!gathererLinkRefStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), gathererLinkRefStatus);
      return ::grpc::Status::OK;
    }
    if (request->port_name().empty()) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("port_name must not be empty"));
      return ::grpc::Status::OK;
    }
    if (request->max_concurrency() <= 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("max_concurrency must be > 0"));
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<std::string> gathererConsumerHandle = adapter_->addGatherer(
        request->node_id(),
        request->job_id(),
        request->gatherer_link_ref(),
        request->port_name(),
        request->max_concurrency());
    const absl::Status status = gathererConsumerHandle.ok() ? absl::OkStatus()
                                                           : gathererConsumerHandle.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
    }
    if (status.ok()) {
      response->set_consumer_handle(*gathererConsumerHandle);
      recordHandleForTelemetry(
          runtimeState_.get(),
          *gathererConsumerHandle,
          HandleTelemetryType::kConsumer);
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "AddGatherer success"
          << " replica=" << currentReplicaTag(runtimeState_.get())
          << " node_id=" << request->node_id()
          << " job_id=" << request->job_id()
          << " gatherer_link_ref=" << request->gatherer_link_ref()
          << " port_name=" << request->port_name()
          << " max_concurrency=" << request->max_concurrency()
          << " consumer_handle=" << secretFingerprint(*gathererConsumerHandle);
      if (runtimeState_ != nullptr) {
        runtimeState_->addGathererCount.fetch_add(1, std::memory_order_relaxed);
        state_machine::MultiQueueQueueKey gathererDeliveryQueueKey;
        gathererDeliveryQueueKey.set_job_id(request->job_id());
        gathererDeliveryQueueKey.set_queue_id(
            state_machine::DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
                state_machine::DeterministicMultiQueue::GathererKey{
                    .jobId = request->job_id(),
                    .gathererId = request->gatherer_link_ref(),
                }));
        cacheConnectionMetadata(
            runtimeState_.get(),
            *gathererConsumerHandle,
            RuntimeState::ConnectionMetadata{
                .queueKey = gathererDeliveryQueueKey,
                .connectionType = state_machine::MultiQueueConnectionType::CONSUMER,
            });
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate AddGatherer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate AddGatherer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate AddGatherer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate AddGatherer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::AttachKv(
    ::grpc::ServerContext* context,
    const OpNetSubstrateAttachKvRequest* request,
    OpNetSubstrateAttachKvResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    // Substrate design §16, §17: the node's bind token, checked as for a
    // bind, before anything is validated further or proposed.
    const absl::Status bindTokenStatus = _checkNodeBindToken(
        request->job_id(), request->node_id(), request->node_bind_token());
    if (!bindTokenStatus.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              bindTokenStatus,
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), bindTokenStatus);
      }
      return ::grpc::Status::OK;
    }

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus =
        state_machine::validateUuidField("job_id", request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    // Validated before any log line names it.
    const absl::Status kvNameStatus =
        state_machine::KvStoreTable::validateKvName(request->kv_name());
    if (!kvNameStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), kvNameStatus);
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<std::string> kvHandle = adapter_->attachKv(
        request->node_id(), request->job_id(), request->kv_name());
    if (!kvHandle.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              kvHandle.status(),
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), kvHandle.status());
      }
      return ::grpc::Status::OK;
    }
    _setResultFromStatus(response->mutable_result(), absl::OkStatus());
    response->set_kv_handle(*kvHandle);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "AttachKv success"
        << " replica=" << currentReplicaTag(runtimeState_.get())
        << " node_id=" << request->node_id()
        << " job_id=" << request->job_id()
        << " kv_name=" << request->kv_name()
        << " kv_handle=" << secretFingerprint(*kvHandle);
    cacheConnectionMetadata(
        runtimeState_.get(),
        *kvHandle,
        RuntimeState::ConnectionMetadata{
            .queueKey = std::nullopt,
            .connectionType = state_machine::MultiQueueConnectionType::KV,
        });
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate AttachKv exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate AttachKv exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate AttachKv threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate AttachKv threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::DeleteConnection(
    ::grpc::ServerContext* context,
    const OpNetSubstrateDeleteConnectionRequest* request,
    OpNetSubstrateDeleteConnectionResponse* response) {
  try {
    (void)context;
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        request->reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      return reachableAddressStatus;
    }
    updateReplicaTagFromReachableAddress(runtimeState_.get(), canonicalReachableAddress);
    observeLeaderForTelemetry(runtimeState_.get(), adapter_);

    const absl::Status connectionIdStatus =
        validateConnectionId(request->connection_id());
    if (!connectionIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), connectionIdStatus);
      return ::grpc::Status::OK;
    }

    const absl::Status status = adapter_->deleteConnection(request->connection_id());
    if (status.ok() || status.code() == absl::StatusCode::kNotFound) {
      eraseConnectionMetadata(
          runtimeState_.get(),
          request->connection_id(),
          status.ok() ? "delete_connection_ok"
                      : "delete_connection_not_found",
          true);
      eraseScattererSubportQueueTokens(runtimeState_.get(), request->connection_id());
    }
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate DeleteConnection exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate DeleteConnection exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate DeleteConnection threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate DeleteConnection threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::CheckpointReplica(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCheckpointReplicaRequest* request,
    OpNetSubstrateCheckpointReplicaResponse* response) {
  try {
    if (context == nullptr || request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "context, request and response must be provided");
    }
    IOpNetSubstrateReplicaCheckpointer* checkpointer =
        replicaCheckpointer_.load(std::memory_order_acquire);
    if (checkpointer == nullptr) {
      ABSL_LOG(WARNING) << "substrate CheckpointReplica refused: no replica "
                           "checkpointer is configured";
      return ::grpc::Status(
          ::grpc::StatusCode::UNIMPLEMENTED,
          "CheckpointReplica is not served: no replica checkpointer");
    }
    std::optional<int64_t> fenceIndex;
    if (request->has_fence_index()) {
      if (request->fence_index() >
          static_cast<uint64_t>(std::numeric_limits<int64_t>::max())) {
        return ::grpc::Status(
            ::grpc::StatusCode::INVALID_ARGUMENT,
            absl::StrCat(
                "fence_index ", request->fence_index(), " is not a log index"));
      }
      fenceIndex = static_cast<int64_t>(request->fence_index());
    }
    const IOpNetSubstrateReplicaCheckpointer::CheckpointResult result =
        checkpointer->checkpoint(
            fenceIndex, context->deadline(), [context]() {
              return context->IsCancelled();
            });
    response->set_snapshot_index(static_cast<uint64_t>(result.snapshotIndex));
    response->set_fsync_complete(result.fsyncComplete);
    return ::grpc::Status::OK;
  } catch (const OpNetSubstrateCheckpointError& error) {
    return ::grpc::Status(
        static_cast<::grpc::StatusCode>(error.code()), error.what());
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate CheckpointReplica exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CheckpointReplica exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CheckpointReplica threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CheckpointReplica threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateNodeGrpcService::GetReplicaStatus(
    ::grpc::ServerContext* context,
    const OpNetSubstrateGetReplicaStatusRequest* request,
    OpNetSubstrateGetReplicaStatusResponse* response) {
  try {
    static_cast<void>(context);
    if (request == nullptr || response == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "request and response must be provided");
    }
    const IOpNetSubstrateReplicaCheckpointer* checkpointer =
        replicaCheckpointer_.load(std::memory_order_acquire);
    if (checkpointer == nullptr) {
      ABSL_LOG(WARNING) << "substrate GetReplicaStatus refused: no replica "
                           "checkpointer is configured";
      return ::grpc::Status(
          ::grpc::StatusCode::UNIMPLEMENTED,
          "GetReplicaStatus is not served: no replica checkpointer");
    }
    const IOpNetSubstrateReplicaCheckpointer::ReplicaStatus status =
        checkpointer->status();
    response->set_node_id(status.nodeId);
    response->set_applied_index(static_cast<uint64_t>(status.appliedIndex));
    response->set_snapshot_index(static_cast<uint64_t>(status.snapshotIndex));
    response->set_fsync_complete(status.fsyncComplete);
    response->set_claim_name(status.claimName);
    return ::grpc::Status::OK;
  } catch (const OpNetSubstrateCheckpointError& error) {
    return ::grpc::Status(
        static_cast<::grpc::StatusCode>(error.code()), error.what());
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate GetReplicaStatus exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate GetReplicaStatus exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate GetReplicaStatus threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate GetReplicaStatus threw non-std exception");
  }
}

std::vector<OpNetSubstrateNodeGrpcService::AwaitRegistration>
OpNetSubstrateNodeGrpcService::awaitRegistrationsForTest() const {
  return _awaitRegistrations();
}

std::vector<OpNetSubstrateNodeGrpcService::AwaitRegistration>
OpNetSubstrateNodeGrpcService::_awaitRegistrations() const {
  std::vector<AwaitRegistration> registrations;
  if (runtimeState_ == nullptr) {
    return registrations;
  }
  std::lock_guard<std::mutex> lock(runtimeState_->futureWaitersMutex);
  for (const auto& [rootId, waiters] : runtimeState_->futureWaitersByRootId) {
    for (const std::shared_ptr<FutureWaiter>& waiter : waiters) {
      registrations.push_back(AwaitRegistration{
          .rootId = rootId.toString(),
          .awaitingConnectionId = waiter->awaitingConnectionId,
          .awaitingMessageId = waiter->awaitingMessageId,
      });
    }
  }
  return registrations;
}

void OpNetSubstrateNodeGrpcService::_resetCallDeadlockDetector() {
  std::lock_guard<std::mutex> lock(callDeadlockMutex_);
  callDeadlockDetector_.reset();
}

void OpNetSubstrateNodeGrpcService::startCallDeadlockDetector() {
  std::lock_guard<std::mutex> lock(callDeadlockTimerMutex_);
  if (callDeadlockTimer_.joinable()) {
    return;
  }
  callDeadlockTimerStopRequested_ = false;
  const std::chrono::milliseconds interval(std::max(
      FLAGS_braft_opnet_substrate_call_deadlock_check_interval_millis, 1));
  ABSL_LOG(INFO) << "substrate call deadlock detector started"
                 << " interval_ms=" << interval.count() << " grace_period_ms="
                 << FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis;
  callDeadlockTimer_ = std::thread([this, interval]() {
    while (true) {
      {
        std::unique_lock<std::mutex> timerLock(callDeadlockTimerMutex_);
        if (callDeadlockTimerCv_.wait_for(timerLock, interval, [this]() {
              return callDeadlockTimerStopRequested_;
            })) {
          return;
        }
      }
      // A thread entry point: a failed tick is logged and the next one runs
      // (docs/cpp/AGENTS_CPP.md, Exceptions). No ids in the message.
      try {
        runCallDeadlockCheck(OpNetCallDeadlockDetector::Clock::now());
      } catch (const std::exception& error) {
        ABSL_LOG(ERROR) << "substrate call deadlock check failed: "
                        << error.what();
      } catch (...) {
        ABSL_LOG(ERROR) << "substrate call deadlock check failed with a "
                           "non-standard exception";
      }
    }
  });
}

void OpNetSubstrateNodeGrpcService::stopCallDeadlockDetector() {
  std::thread timer;
  {
    std::lock_guard<std::mutex> lock(callDeadlockTimerMutex_);
    callDeadlockTimerStopRequested_ = true;
    timer = std::move(callDeadlockTimer_);
  }
  callDeadlockTimerCv_.notify_all();
  if (timer.joinable()) {
    timer.join();
    ABSL_LOG(INFO) << "substrate call deadlock detector stopped";
  }
  _resetCallDeadlockDetector();
}

std::vector<OpNetSubstrateNodeGrpcService::CallDeadlockVictim>
OpNetSubstrateNodeGrpcService::detectCallDeadlocks(
    const OpNetCallDeadlockDetector::Clock::time_point now) {
  if (adapter_ == nullptr || runtimeState_ == nullptr) {
    return {};
  }
  // Leader only, and not while fenced: the fence refuses the abort anyway
  // (substrate design §14.1). Leadership is read before callDeadlockMutex_
  // is taken; see its comment.
  const uint64_t leaderEpoch =
      runtimeState_->activeLeaderEpoch.load(std::memory_order_acquire);
  if (leaderEpoch == 0 || !adapter_->isLeader() ||
      adapter_->appliedFence().has_value()) {
    _resetCallDeadlockDetector();
    return {};
  }
  // Registrations first: with none naming an awaiting delivery no chain
  // exists, and the view, read under the apply mutex, is not built.
  const std::vector<AwaitRegistration> registrations = _awaitRegistrations();
  const bool anyAwaitingDelivery = std::any_of(
      registrations.begin(),
      registrations.end(),
      [](const AwaitRegistration& registration) {
        return !registration.awaitingConnectionId.empty() &&
            !registration.awaitingMessageId.empty();
      });
  if (!anyAwaitingDelivery) {
    _resetCallDeadlockDetector();
    return {};
  }
  const state_machine::DeterministicMultiQueue::CallWaitView view =
      adapter_->readCallWaitView();
  std::lock_guard<std::mutex> lock(callDeadlockMutex_);
  // A leader change since the epoch was read cleared the registrations and
  // the timers; this tick's view belongs to no current leadership.
  if (runtimeState_->activeLeaderEpoch.load(std::memory_order_acquire) !=
      leaderEpoch) {
    callDeadlockDetector_.reset();
    return {};
  }
  return callDeadlockDetector_.observe(
      view,
      registrations,
      now,
      std::chrono::milliseconds(std::max(
          FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis, 0)));
}

size_t OpNetSubstrateNodeGrpcService::abortDeadlockedCalls(
    const std::vector<CallDeadlockVictim>& victims) {
  size_t acceptedCount = 0;
  for (const CallDeadlockVictim& victim : victims) {
    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
        outcome = adapter_->abortCall(
            victim.jobId,
            victim.calleeNamespaceId,
            victim.calleeRootId,
            state_machine::MultiQueuePromiseErrorKind::DEADLOCK);
    if (!outcome.ok()) {
      ABSL_LOG(WARNING) << "substrate call deadlock abort failed"
                        << " job_id=" << victim.jobId
                        << " callee_namespace_id=" << victim.calleeNamespaceId
                        << " callee_root_id=" << victim.calleeRootId
                        << " status=" << outcome.status();
      continue;
    }
    if (outcome->promise.accepted()) {
      ++acceptedCount;
    }
    ABSL_LOG(INFO) << "substrate call deadlock abort proposed"
                   << " job_id=" << victim.jobId
                   << " callee_namespace_id=" << victim.calleeNamespaceId
                   << " callee_root_id=" << victim.calleeRootId
                   << " accepted=" << outcome->promise.accepted();
  }
  return acceptedCount;
}

size_t OpNetSubstrateNodeGrpcService::runCallDeadlockCheck(
    const OpNetCallDeadlockDetector::Clock::time_point now) {
  const std::vector<CallDeadlockVictim> victims = detectCallDeadlocks(now);
  if (victims.empty()) {
    return 0;
  }
  return abortDeadlockedCalls(victims);
}

void OpNetSubstrateNodeGrpcService::setReplicaCheckpointer(
    IOpNetSubstrateReplicaCheckpointer* checkpointer) {
  replicaCheckpointer_.store(checkpointer, std::memory_order_release);
}

::grpc::Status OpNetSubstrateNodeGrpcService::DataPlaneStream(
    ::grpc::ServerContext* context,
    ::grpc::ServerReaderWriter<
        OpNetSubstrateDataPlaneResponse,
        OpNetSubstrateDataPlaneRequest>* stream) {
  try {
    if (stream == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::INVALID_ARGUMENT,
          "stream must be provided");
    }
    if (adapter_ == nullptr) {
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "adapter must be provided");
    }
    const uint64_t streamId =
        runtimeState_ == nullptr
            ? 0
            : runtimeState_->nextStreamId.fetch_add(1, std::memory_order_relaxed);
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate DataPlaneStream opened stream_id=" << streamId;

    OpNetSubstrateDataPlaneRequest initialRequest;
    if (!stream->Read(&initialRequest)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream returning failed precondition: hello missing"
          << " stream_id=" << streamId;
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "first stream request must be hello");
    }
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate DataPlaneStream handshake request received"
        << " stream_id=" << streamId
        << " request_id=" << initialRequest.request_id()
        << " operation=" << dataPlaneOperationName(initialRequest.operation_case());
    if (initialRequest.operation_case() !=
        OpNetSubstrateDataPlaneRequest::kHello) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream rejecting stream: first request is not hello"
          << " stream_id=" << streamId
          << " request_id=" << initialRequest.request_id()
          << " operation="
          << dataPlaneOperationName(initialRequest.operation_case());
      return ::grpc::Status(
          ::grpc::StatusCode::FAILED_PRECONDITION,
          "first stream request must be hello");
    }

    std::string canonicalReachableAddress;
    const ::grpc::Status reachableAddressStatus = validateReachableAddress(
        initialRequest.hello().reachable_address(), &canonicalReachableAddress);
    if (!reachableAddressStatus.ok()) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream hello validation failed"
          << " stream_id=" << streamId
          << " request_id=" << initialRequest.request_id()
          << " status_code=" << reachableAddressStatus.error_code()
          << " status_message=" << reachableAddressStatus.error_message();
      return reachableAddressStatus;
    }

    OpNetSubstrateDataPlaneResponse helloResponse;
    helloResponse.set_request_id(initialRequest.request_id());
    helloResponse.mutable_hello();
    if (!stream->Write(helloResponse)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream handshake write failed"
          << " stream_id=" << streamId
          << " request_id=" << initialRequest.request_id();
      return ::grpc::Status(
          ::grpc::StatusCode::UNAVAILABLE,
          "failed writing data-plane response to stream");
    }
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate DataPlaneStream hello accepted"
        << " stream_id=" << streamId
        << " request_id=" << initialRequest.request_id()
        << " reachable_address=" << canonicalReachableAddress;

    auto streamRuntime = std::make_shared<DataPlaneStreamRuntime>();
    streamRuntime->streamId = streamId;
    ActiveDataPlaneSession session(runtimeState_.get(), streamRuntime, stream);

    const auto enqueueResponse =
        [&session](OpNetSubstrateDataPlaneResponse response) -> bool {
      return session.enqueueResponse(std::move(response));
    };

    const bool wakeDiagnosticsEnabledForStream =
        shouldCollectWakeDiagnostics(runtimeState_.get());
    const auto resolveConnectionMetadataForStream = [this](
                                                        const std::string& connectionId)
        -> absl::StatusOr<RuntimeState::ConnectionMetadata> {
      absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
          getCachedConnectionMetadata(runtimeState_.get(), connectionId);
      if (metadata.ok()) {
        return metadata;
      }
      if (runtimeState_ != nullptr &&
          metadata.status().code() != absl::StatusCode::kNotFound) {
        runtimeState_->connectionCacheMissFatalCount.fetch_add(
            1, std::memory_order_relaxed);
        return metadata.status();
      }
      const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
          adapter_->getConnectionBinding(
              connectionId,
              OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
      if (!binding.ok()) {
        if (runtimeState_ != nullptr) {
          runtimeState_->connectionCacheMissFatalCount.fetch_add(
              1, std::memory_order_relaxed);
        }
        return binding.status();
      }
      RuntimeState::ConnectionMetadata recovered;
      if (!binding->queue_key().job_id().empty() &&
          !binding->queue_key().queue_id().empty()) {
        recovered.queueKey = binding->queue_key();
      } else {
        const absl::StatusOr<state_machine::MultiQueueQueueKey>
            gathererDeliveryQueueKey =
                adapter_->resolveGathererDeliveryQueueKeyForIngressConnection(
                    connectionId,
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
        // A routing read, from local state: the binding was just found, and a
        // gatherer ingress binding is created only after its gatherer, so the
        // gatherer is applied here too (substrate design §7, the read audit).
        // NOT_FOUND means the binding is not a gatherer ingress. Any other
        // failure is returned, not cached past: the metadata would lack the
        // gatherer's delivery queue.
        if (gathererDeliveryQueueKey.ok()) {
          recovered.queueKey = *gathererDeliveryQueueKey;
          recovered.gathererTarget = true;
        } else if (gathererDeliveryQueueKey.status().code() !=
                   absl::StatusCode::kNotFound) {
          ABSL_LOG(WARNING)
              << "substrate connection metadata recovery: gatherer delivery queue "
                 "read failed connection_id="
              << secretFingerprint(connectionId)
              << " status=" << gathererDeliveryQueueKey.status();
          if (runtimeState_ != nullptr) {
            runtimeState_->connectionCacheMissFatalCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          return gathererDeliveryQueueKey.status();
        }
      }
      recovered.connectionType = binding->connection_type();
      cacheConnectionMetadata(runtimeState_.get(), connectionId, recovered);
      if (runtimeState_ != nullptr) {
        runtimeState_->connectionCacheMissRecoveredCount.fetch_add(
            1, std::memory_order_relaxed);
      }
      return recovered;
    };
    const auto maybeNotifyImpactsForStream =
        [&](const OpNetSubstrateStateMachineAdapter::OperationImpact& impact) {
          if (runtimeState_ == nullptr) {
            return;
          }
          for (const state_machine::MultiQueueQueueKey& queueKey :
               impact.impactedQueueKeys) {
            static_cast<void>(notifyOneWaiterForQueue(
                runtimeState_.get(), queueKeyToken(queueKey), nullptr));
          }
        };
    const auto nackSpuriousPopForStream =
        [this, &maybeNotifyImpactsForStream](
            const std::string& connectionId,
            const std::string& messageId,
            const std::string& context) {
          if (connectionId.empty() || messageId.empty()) {
            return;
          }
          if (runtimeState_ != nullptr) {
            runtimeState_->stalePopNackAttemptCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
              nackOutcome = adapter_->nackWithOutcome(connectionId, messageId);
          if (!nackOutcome.ok()) {
            if (runtimeState_ != nullptr) {
              runtimeState_->stalePopNackFailureCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            ABSL_LOG(WARNING) << "stale-pop nack submit failed"
                              << " context=" << context
                              << " connection_id=" << secretFingerprint(connectionId)
                              << " message_id=" << messageId
                              << " status=" << nackOutcome.status();
            return;
          }
          if (!nackOutcome->status.ok()) {
            if (runtimeState_ != nullptr) {
              runtimeState_->stalePopNackFailureCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            ABSL_LOG(WARNING) << "stale-pop nack operation failed"
                              << " context=" << context
                              << " connection_id=" << secretFingerprint(connectionId)
                              << " message_id=" << messageId
                              << " status=" << nackOutcome->status;
            return;
          }
          if (runtimeState_ != nullptr) {
            runtimeState_->stalePopNackSuccessCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          maybeNotifyImpactsForStream(nackOutcome->impact);
          OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
              << "stale-pop nacked immediately"
              << " context=" << context
              << " connection_id=" << secretFingerprint(connectionId)
              << " message_id=" << messageId;
        };
    const auto emitDirectSignalTraceForStream =
        [runtimeState = runtimeState_.get(),
         streamRuntime,
         wakeDiagnosticsEnabledForStream](
            const absl::string_view phase,
            const absl::string_view signalMessageId,
            const uint64_t waiterId,
            const absl::string_view queueToken,
            const absl::string_view dequeueConnectionId,
            const absl::string_view requestId,
            const absl::string_view sourceRequestId,
            const absl::string_view sourcePath) {
          if (!wakeDiagnosticsEnabledForStream) {
            return;
          }
          const int64_t nowUnixMicros =
              std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::system_clock::now().time_since_epoch())
                  .count();
          const uint64_t traceSeq =
              runtimeState == nullptr
                  ? 0
                  : runtimeState->directSignalTraceCounter.fetch_add(
                        1, std::memory_order_relaxed);
          const std::string traceLine = absl::StrCat(
              "direct_signal_trace",
              " stream_id=",
              streamRuntime->streamId,
              " request_id=",
              requestId,
              " phase=",
              phase,
              " waiter_id=",
              waiterId,
              " queue_key=",
              queueToken,
              " dequeue_connection_id=",
              secretFingerprint(dequeueConnectionId),
              " signal_message_id=",
              signalMessageId,
              " source_request_id=",
              sourceRequestId,
              " source_path=",
              sourcePath,
              " ts_unix_micros=",
              nowUnixMicros,
              " trace_seq=",
              traceSeq);
          ABSL_LOG(WARNING) << traceLine;
          std::fprintf(stderr, "%s\n", traceLine.c_str());
          std::fflush(stderr);
        };

    auto processRequest = [this,
                           streamRuntime,
                           enqueueResponse](
                              const OpNetSubstrateDataPlaneRequest request,
                              const std::string canonicalReachableAddressSnapshot) {
      const auto requestStart = std::chrono::steady_clock::now();
      updateReplicaTagFromReachableAddress(
          runtimeState_.get(), canonicalReachableAddressSnapshot);
      observeLeaderForTelemetry(runtimeState_.get(), adapter_);
      OpNetSubstrateDataPlaneResponse response;
      response.set_request_id(request.request_id());
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream request begin"
          << " stream_id=" << streamRuntime->streamId
          << " request_id=" << request.request_id()
          << " operation="
          << dataPlaneOperationName(request.operation_case())
          << " reachable_address=" << canonicalReachableAddressSnapshot;
      const auto setResponseFromStatus = [this,
                                          &response,
                                          &canonicalReachableAddressSnapshot](
                                             const absl::Status& status) {
        if (!maybeSetRedirectOutcome(
                &response,
                status,
                [this, &canonicalReachableAddressSnapshot]() {
                  return _resolveLeaderTarget(canonicalReachableAddressSnapshot);
                })) {
          _setResultFromStatus(response.mutable_result(), status);
        }
      };
      const auto maybeEraseCacheOnNotFound = [](
                                                 const std::string& connectionId,
                                                 const absl::Status& status,
                                                 const absl::string_view opName) {
        (void)connectionId;
        (void)status;
        (void)opName;
      };
      const bool wakeDiagnosticsEnabled = shouldCollectWakeDiagnostics(runtimeState_.get());
      const bool wakeDiagSnapshotReads =
          wakeDiagnosticsEnabled &&
          FLAGS_braft_opnet_substrate_enable_wake_diag_snapshot_reads;
      const auto resolveConnectionMetadata = [this](
                                                 const std::string& connectionId)
          -> absl::StatusOr<RuntimeState::ConnectionMetadata> {
        absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
            getCachedConnectionMetadata(runtimeState_.get(), connectionId);
        if (metadata.ok()) {
          return metadata;
        }
        if (runtimeState_ != nullptr &&
            metadata.status().code() != absl::StatusCode::kNotFound) {
          runtimeState_->connectionCacheMissFatalCount.fetch_add(
              1, std::memory_order_relaxed);
          return metadata.status();
        }
        const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
            adapter_->getConnectionBinding(
                connectionId,
                OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
        if (!binding.ok()) {
          if (runtimeState_ != nullptr) {
            runtimeState_->connectionCacheMissFatalCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          return binding.status();
        }
        RuntimeState::ConnectionMetadata recovered;
        if (!binding->queue_key().job_id().empty() &&
            !binding->queue_key().queue_id().empty()) {
          recovered.queueKey = binding->queue_key();
        } else {
          const absl::StatusOr<state_machine::MultiQueueQueueKey> gathererDeliveryQueueKey =
              adapter_->resolveGathererDeliveryQueueKeyForIngressConnection(
                  connectionId,
                  OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
          // A routing read, from local state: the binding was just found, and a
          // gatherer ingress binding is created only after its gatherer, so the
          // gatherer is applied here too (substrate design §7, the read audit).
          // NOT_FOUND means the binding is not a gatherer ingress. Any other
          // failure is returned, not cached past: the metadata would lack the
          // gatherer's delivery queue.
          if (gathererDeliveryQueueKey.ok()) {
            recovered.queueKey = *gathererDeliveryQueueKey;
            recovered.gathererTarget = true;
          } else if (gathererDeliveryQueueKey.status().code() !=
                     absl::StatusCode::kNotFound) {
            ABSL_LOG(WARNING)
                << "substrate connection metadata recovery: gatherer delivery queue "
                   "read failed connection_id="
                << secretFingerprint(connectionId)
                << " status=" << gathererDeliveryQueueKey.status();
            if (runtimeState_ != nullptr) {
              runtimeState_->connectionCacheMissFatalCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            return gathererDeliveryQueueKey.status();
          }
        }
        recovered.connectionType = binding->connection_type();
        cacheConnectionMetadata(runtimeState_.get(), connectionId, recovered);
        if (runtimeState_ != nullptr) {
          runtimeState_->connectionCacheMissRecoveredCount.fetch_add(
              1, std::memory_order_relaxed);
        }
        return recovered;
      };
      const auto maybeNotifyImpacts = [&](const OpNetSubstrateStateMachineAdapter::OperationImpact& impact,
                                          std::vector<WakeNotifyAttempt>* notifyAttemptsOut) {
        if (runtimeState_ == nullptr) {
          return;
        }
        for (const state_machine::MultiQueueQueueKey& queueKey : impact.impactedQueueKeys) {
          WakeNotifyAttempt attempt;
          WakeNotifyAttempt* attemptPtr = notifyAttemptsOut == nullptr ? nullptr : &attempt;
          static_cast<void>(
              notifyOneWaiterForQueue(runtimeState_.get(), queueKeyToken(queueKey), attemptPtr));
          if (notifyAttemptsOut != nullptr) {
            notifyAttemptsOut->push_back(std::move(attempt));
          }
        }
      };
      const auto nackSpuriousPop = [this, &maybeNotifyImpacts](
                                        const std::string& connectionId,
                                        const std::string& messageId,
                                        const std::string& context) {
        if (connectionId.empty() || messageId.empty()) {
          return;
        }
        if (runtimeState_ != nullptr) {
          runtimeState_->stalePopNackAttemptCount.fetch_add(
              1, std::memory_order_relaxed);
        }
        const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
            nackOutcome = adapter_->nackWithOutcome(connectionId, messageId);
        if (!nackOutcome.ok()) {
          if (runtimeState_ != nullptr) {
            runtimeState_->stalePopNackFailureCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          ABSL_LOG(WARNING) << "stale-pop nack submit failed"
                            << " context=" << context
                            << " connection_id=" << secretFingerprint(connectionId)
                            << " message_id=" << messageId
                            << " status=" << nackOutcome.status();
          return;
        }
        if (!nackOutcome->status.ok()) {
          if (runtimeState_ != nullptr) {
            runtimeState_->stalePopNackFailureCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          ABSL_LOG(WARNING) << "stale-pop nack operation failed"
                            << " context=" << context
                            << " connection_id=" << secretFingerprint(connectionId)
                            << " message_id=" << messageId
                            << " status=" << nackOutcome->status;
          return;
        }
        if (runtimeState_ != nullptr) {
          runtimeState_->stalePopNackSuccessCount.fetch_add(
              1, std::memory_order_relaxed);
        }
        maybeNotifyImpacts(nackOutcome->impact, nullptr);
        OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
            << "stale-pop nacked immediately"
            << " context=" << context
            << " connection_id=" << secretFingerprint(connectionId)
            << " message_id=" << messageId;
      };
      const auto emitWakeDiagnostics =
          [&](const absl::string_view opName,
              std::vector<std::string> productionExpectedTokens,
              std::vector<std::string> productionImpactTokens,
              std::vector<std::string> snapshotAuthoritativeTokens,
              const std::vector<WakeNotifyAttempt>& notifyAttempts,
              const std::vector<std::string>& cacheNotes) {
            if (!wakeDiagnosticsEnabled) {
              return;
            }
            productionExpectedTokens =
                normalizeWakeTokens(std::move(productionExpectedTokens));
            productionImpactTokens =
                normalizeWakeTokens(std::move(productionImpactTokens));
            snapshotAuthoritativeTokens =
                normalizeWakeTokens(std::move(snapshotAuthoritativeTokens));
            const std::vector<std::string> expectedMissingFromImpact =
                tokenDiff(productionExpectedTokens, productionImpactTokens);
            const std::vector<std::string> impactNotExpected =
                tokenDiff(productionImpactTokens, productionExpectedTokens);
            const std::vector<std::string> expectedMissingFromSnapshot =
                tokenDiff(productionExpectedTokens, snapshotAuthoritativeTokens);
            const std::vector<std::string> snapshotNotExpected =
                tokenDiff(snapshotAuthoritativeTokens, productionExpectedTokens);
            const std::string wakeDiagLine = absl::StrCat(
                "wake_diag",
                " stream_id=",
                streamRuntime->streamId,
                " request_id=",
                request.request_id(),
                " op=",
                opName,
                " prod_expected=",
                formatTokenList(productionExpectedTokens),
                " prod_impact=",
                formatTokenList(productionImpactTokens),
                " snapshot_authoritative=",
                formatTokenList(snapshotAuthoritativeTokens),
                " expected_not_in_impact=",
                formatTokenList(expectedMissingFromImpact),
                " impact_not_in_expected=",
                formatTokenList(impactNotExpected),
                " expected_not_in_snapshot=",
                formatTokenList(expectedMissingFromSnapshot),
                " snapshot_not_in_expected=",
                formatTokenList(snapshotNotExpected),
                " notify_attempts=",
                formatNotifyAttempts(notifyAttempts),
                " cache_notes=[",
                absl::StrJoin(cacheNotes, ";"),
                "]");
            ABSL_LOG(WARNING) << wakeDiagLine;
            std::fprintf(stderr, "%s\n", wakeDiagLine.c_str());
            std::fflush(stderr);
          };
      const auto emitDirectSignalTrace =
          [&](const absl::string_view phase,
              const absl::string_view signalMessageId,
              const uint64_t waiterId,
              const absl::string_view queueToken,
              const absl::string_view dequeueConnectionId,
              const absl::string_view sourceRequestId,
              const absl::string_view sourcePath) {
            if (!wakeDiagnosticsEnabled) {
              return;
            }
            const int64_t nowUnixMicros =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count();
            const uint64_t traceSeq =
                runtimeState_ == nullptr
                    ? 0
                    : runtimeState_->directSignalTraceCounter.fetch_add(
                          1, std::memory_order_relaxed);
            const std::string traceLine = absl::StrCat(
                "direct_signal_trace",
                " trace_seq=",
                traceSeq,
                " ts_unix_us=",
                nowUnixMicros,
                " phase=",
                phase,
                " message_id=",
                signalMessageId,
                " waiter_id=",
                waiterId,
                " queue_key=",
                queueToken,
                " dequeue_connection_id=",
                secretFingerprint(dequeueConnectionId),
                " source_request_id=",
                sourceRequestId,
                " source_path=",
                sourcePath);
            ABSL_LOG(WARNING) << traceLine;
            std::fprintf(stderr, "%s\n", traceLine.c_str());
            std::fflush(stderr);
          };
      const auto emitLinkEnqueueTrace =
          [&](const absl::string_view phase,
              const absl::string_view queueToken,
              const absl::string_view messageId,
              const absl::string_view sourceRequestId,
              const absl::string_view sourcePath) {
            if (!wakeDiagnosticsEnabled || queueToken.empty() || messageId.empty()) {
              return;
            }
            const int64_t nowUnixMicros =
                std::chrono::duration_cast<std::chrono::microseconds>(
                    std::chrono::system_clock::now().time_since_epoch())
                    .count();
            const std::string traceLine = absl::StrCat(
                "link_enqueue_trace",
                " ts_unix_us=",
                nowUnixMicros,
                " phase=",
                phase,
                " queue_key=",
                queueToken,
                " message_id=",
                messageId,
                " source_request_id=",
                sourceRequestId,
                " source_path=",
                sourcePath);
            ABSL_LOG(WARNING) << traceLine;
            std::fprintf(stderr, "%s\n", traceLine.c_str());
            std::fflush(stderr);
          };

      // Checked again here: leadership may have moved since the read loop's
      // guard (substrate design §7, the read invariant).
      if (const absl::Status leaderStatus = adapter_->ensureLeaderForRequest();
          !leaderStatus.ok()) {
        setResponseFromStatus(leaderStatus);
        static_cast<void>(enqueueResponse(std::move(response)));
        return;
      }

      // Substrate design §17: a KV write answers `kv` when it reached its
      // KV, a write refused for its key's version included.
      const auto setKvWriteResponse =
          [&](const absl::StatusOr<
              OpNetSubstrateStateMachineAdapter::KvWriteOutcome>& outcome) {
            if (!outcome.ok()) {
              setResponseFromStatus(outcome.status());
              return;
            }
            OpNetSubstrateKvResponse* kv = response.mutable_kv();
            kv->set_code(resultCodeFromStatusCode(outcome->status.code()));
            kv->set_message(
                outcome->status.ok() ? std::string("ok")
                                     : std::string(outcome->status.message()));
            *kv->mutable_kv() = outcome->kv;
          };
      const auto setKvReadResponse =
          [&](const absl::StatusOr<state_machine::MultiQueueKvResult>& read) {
            if (!read.ok()) {
              setResponseFromStatus(read.status());
              return;
            }
            OpNetSubstrateKvResponse* kv = response.mutable_kv();
            kv->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
            kv->set_message("ok");
            *kv->mutable_kv() = *read;
          };

      // A Promise command that enqueued task deliveries reports the
      // namespace task queue as impacted; wake its consumers.
      const auto setPromiseOperationResponse =
          [&](const absl::StatusOr<
              OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>&
                  outcome) {
            if (!outcome.ok()) {
              setResponseFromStatus(outcome.status());
              return;
            }
            maybeNotifyImpacts(outcome->impact, nullptr);
            *response.mutable_promise() = outcome->promise;
          };

      switch (request.operation_case()) {
        case OpNetSubstrateDataPlaneRequest::kEnqueue: {
          const std::string connectionId = request.enqueue().connection_id();
          const absl::Status connectionIdStatus =
              validateEnqueueConnectionId(connectionId);
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          const absl::Status messageIdStatus =
              validateMessageId(request.enqueue().message().message_id());
          if (!messageIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), messageIdStatus);
            break;
          }
          absl::Status status = absl::UnknownError("enqueue status not set");
          bool mergedAttempted = false;
          bool mergedHit = false;
          bool mergedFallback = false;
          bool mergedEnqueueTryGatherAttempted = false;
          bool mergedEnqueueTryGatherHit = false;
          std::string enqueuePath = "unclassified";
          bool directSignalSent = false;
          std::string directSignalKind = "none";
          OpNetSubstrateStateMachineAdapter::OperationImpact enqueueImpact;
          std::vector<WakeNotifyAttempt> enqueueNotifyAttempts;
          std::vector<std::string> enqueueProductionExpectedTokens;
          std::vector<std::string> enqueueSnapshotAuthoritativeTokens;
          std::vector<std::string> enqueueCacheNotes;

          if (wakeDiagnosticsEnabled) {
            const absl::StatusOr<RuntimeState::ConnectionMetadata> cachedMetadata =
                getCachedConnectionMetadata(runtimeState_.get(), connectionId);
            enqueueCacheNotes.push_back(
                cachedMetadata.ok() ? "connection_cache=hit" : "connection_cache=miss");
            if (cachedMetadata.ok() && cachedMetadata->queueKey.has_value()) {
              enqueueProductionExpectedTokens.push_back(
                  queueKeyToken(*(cachedMetadata->queueKey)));
            }
            if (cachedMetadata.ok() && cachedMetadata->gathererTarget &&
                cachedMetadata->queueKey.has_value()) {
              enqueueCacheNotes.push_back("gatherer_queue_cache=hit");
              enqueueProductionExpectedTokens.push_back(
                  queueKeyToken(*(cachedMetadata->queueKey)));
            } else {
              enqueueCacheNotes.push_back("gatherer_queue_cache=miss");
            }
          }

          if (wakeDiagSnapshotReads) {
            const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
                adapter_->getConnectionBinding(
                    connectionId,
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (binding.ok()) {
              enqueueCacheNotes.push_back("snapshot_binding=ok");
              if (!binding->queue_key().job_id().empty() &&
                  !binding->queue_key().queue_id().empty()) {
                enqueueSnapshotAuthoritativeTokens.push_back(
                    queueKeyToken(binding->queue_key()));
              }
            } else {
              enqueueCacheNotes.push_back(
                  absl::StrCat("snapshot_binding=", binding.status()));
            }
            const absl::StatusOr<state_machine::MultiQueueQueueKey> gathererDeliveryQueueKey =
                adapter_->resolveGathererDeliveryQueueKeyForIngressConnection(
                    connectionId,
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (gathererDeliveryQueueKey.ok()) {
              enqueueSnapshotAuthoritativeTokens.push_back(
                  queueKeyToken(*gathererDeliveryQueueKey));
            } else {
              enqueueCacheNotes.push_back(
                  absl::StrCat(
                      "snapshot_gatherer_queue_lookup=",
                      gathererDeliveryQueueKey.status()));
            }
          }

          std::shared_ptr<RuntimeState::WaiterRecord> claimedWaiter;
          std::shared_ptr<RuntimeState::WaiterRecord> claimedGathererWaiter;
          std::optional<std::string> gathererDeliveryQueueTokenForEnqueue;

          if (
              runtimeState_ != nullptr &&
              FLAGS_braft_opnet_substrate_enable_enqueue_try_gather_merge) {
            absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
                resolveConnectionMetadata(connectionId);
            if (metadata.ok() && metadata->gathererTarget &&
                metadata->queueKey.has_value()) {
              gathererDeliveryQueueTokenForEnqueue =
                  queueKeyToken(*(metadata->queueKey));
              claimedGathererWaiter = claimOneWaiterForQueue(
                  runtimeState_.get(),
                  *gathererDeliveryQueueTokenForEnqueue,
                  WaiterClaimMode::kMergedOwnership);
            }
          }

          if (claimedGathererWaiter != nullptr &&
              gathererDeliveryQueueTokenForEnqueue.has_value()) {
            enqueuePath = "enqueue_try_gather_merge";
            mergedEnqueueTryGatherAttempted = true;
            std::optional<OpNetSubstrateGatherDelivery> mergedGatherDelivery;
            const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
                mergedOutcome = adapter_->enqueueTryGather(
                    connectionId,
                    request.enqueue().message(),
                    claimedGathererWaiter->consumerConnectionId,
                    &mergedGatherDelivery);
            if (mergedOutcome.ok()) {
              status = mergedOutcome->status;
              enqueueImpact = mergedOutcome->impact;
            } else {
              status = mergedOutcome.status();
            }
            if (status.ok()) {
              mergedEnqueueTryGatherHit = mergedGatherDelivery.has_value();
              if (mergedEnqueueTryGatherHit) {
                if (markWaiterCompletedFromMergedPath(claimedGathererWaiter)) {
                  signalWaiter(
                      runtimeState_.get(),
                      claimedGathererWaiter,
                      std::nullopt,
                      mergedGatherDelivery,
                      std::string(request.request_id()),
                      "enqueue_try_gather_merge");
                  emitDirectSignalTrace(
                      "signal_emit_merged_gather_delivery",
                      mergedGatherDelivery->gather_message_id(),
                      claimedGathererWaiter->waiterId,
                      claimedGathererWaiter->queueKeyToken,
                      claimedGathererWaiter->consumerConnectionId,
                      request.request_id(),
                      "enqueue_try_gather_merge");
                  directSignalSent = true;
                  directSignalKind = "enqueue_try_gather_gather_delivery";
                } else {
                  nackSpuriousPop(
                      claimedGathererWaiter->consumerConnectionId,
                      mergedGatherDelivery->gather_message_id(),
                      "enqueue_try_gather_merge_stale_owner");
                  directSignalKind = "enqueue_try_gather_stale_owner_nack";
                }
              } else {
                static_cast<void>(releaseWaiterOwnershipFromMergedPath(claimedGathererWaiter));
                signalWaiter(
                    runtimeState_.get(),
                    claimedGathererWaiter,
                    std::nullopt,
                    std::nullopt,
                    std::string(request.request_id()),
                    "enqueue_try_gather_merge_no_delivery");
                emitDirectSignalTrace(
                    "signal_emit_no_gather_delivery",
                    request.enqueue().message().message_id(),
                    claimedGathererWaiter->waiterId,
                    claimedGathererWaiter->queueKeyToken,
                    claimedGathererWaiter->consumerConnectionId,
                    request.request_id(),
                    "enqueue_try_gather_merge");
                directSignalSent = true;
                directSignalKind = "enqueue_try_gather_signal_no_delivery";
              }
            } else {
              enqueuePath = "enqueue_try_gather_merge_error_requeued";
              static_cast<void>(releaseWaiterOwnershipFromMergedPath(claimedGathererWaiter));
              requeueClaimedWaiterFront(runtimeState_.get(), claimedGathererWaiter);
            }
          } else {
            if (FLAGS_braft_opnet_substrate_enable_enqueue_then_dequeue_merge) {
              absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
                  resolveConnectionMetadata(connectionId);
              if (metadata.ok() &&
                  metadata->connectionType ==
                      state_machine::MultiQueueConnectionType::PRODUCER &&
                  metadata->queueKey.has_value()) {
                claimedWaiter = claimOneWaiterForQueue(
                    runtimeState_.get(),
                    queueKeyToken(*(metadata->queueKey)),
                    WaiterClaimMode::kMergedOwnership);
              } else if (!metadata.ok() &&
                         metadata.status().code() != absl::StatusCode::kNotFound) {
                ABSL_VLOG(1) << "connection metadata lookup before enqueue failed"
                             << " connection_id=" << secretFingerprint(connectionId)
                             << " status=" << metadata.status();
              }
            }

            if (claimedWaiter != nullptr) {
              emitDirectSignalTrace(
                  "claim_for_enqueue_then_dequeue_merge",
                  request.enqueue().message().message_id(),
                  claimedWaiter->waiterId,
                  claimedWaiter->queueKeyToken,
                  claimedWaiter->consumerConnectionId,
                  request.request_id(),
                  "enqueue_then_dequeue_merge");
              enqueuePath = "enqueue_then_dequeue_merge_attempt";
              mergedAttempted = true;
              if (runtimeState_ != nullptr) {
                runtimeState_->mergedEnqueueAttemptCount.fetch_add(
                    1, std::memory_order_relaxed);
              }
	              const absl::StatusOr<
                      OpNetSubstrateStateMachineAdapter::EnqueueThenDequeueOutcome>
                      mergedStatus =
	                  adapter_->enqueueThenDequeueToConsumer(
	                      connectionId,
	                      claimedWaiter->consumerConnectionId,
	                      request.enqueue().message());
              if (mergedStatus.ok()) {
                enqueuePath = "enqueue_then_dequeue_merge_hit";
                mergedHit = true;
                status = mergedStatus->status;
                enqueueImpact = mergedStatus->impact;
                if (runtimeState_ != nullptr) {
                  runtimeState_->mergedEnqueueHitCount.fetch_add(
                      1, std::memory_order_relaxed);
                }
                if (markWaiterCompletedFromMergedPath(claimedWaiter)) {
                  signalWaiter(
                      runtimeState_.get(),
                      claimedWaiter,
                      mergedStatus->dequeuedMessage,
                      std::nullopt,
                      std::string(request.request_id()),
                      "enqueue_then_dequeue_merge_hit");
                  emitDirectSignalTrace(
                      "signal_emit_merged_payload",
                      mergedStatus->dequeuedMessage.message_id(),
                      claimedWaiter->waiterId,
                      claimedWaiter->queueKeyToken,
                      claimedWaiter->consumerConnectionId,
                      request.request_id(),
                      "enqueue_then_dequeue_merge_hit");
                  directSignalSent = true;
                  directSignalKind = "enqueue_then_dequeue_merged_payload";
                } else {
                  nackSpuriousPop(
                      claimedWaiter->consumerConnectionId,
                      mergedStatus->dequeuedMessage.message_id(),
                      "enqueue_then_dequeue_merge_stale_owner");
                  directSignalKind = "enqueue_then_dequeue_stale_owner_nack";
                }
	              } else {
	                ABSL_LOG(WARNING)
	                    << "merge_invariant_violation_enqueue claimed waiter but merged "
	                       "enqueueThenDequeue did not return payload"
	                    << " stream_id=" << streamRuntime->streamId
	                    << " request_id=" << request.request_id()
	                    << " enqueue_connection_id=" << secretFingerprint(connectionId)
	                    << " dequeue_connection_id=" << secretFingerprint(claimedWaiter->consumerConnectionId)
	                    << " queue_key=" << claimedWaiter->queueKeyToken
	                    << " waiter_id=" << claimedWaiter->waiterId
	                    << " source_message_id="
	                    << request.enqueue().message().message_id()
	                    << " merged_status=" << mergedStatus.status();
	                if (FLAGS_braft_opnet_substrate_fail_on_merge_miss) {
	                  ABSL_LOG(FATAL)
	                      << "merge invariant violated for enqueue_then_dequeue merged path"
	                      << " request_id=" << request.request_id()
	                      << " enqueue_connection_id=" << secretFingerprint(connectionId)
	                      << " dequeue_connection_id="
	                      << secretFingerprint(claimedWaiter->consumerConnectionId)
	                      << " queue_key=" << claimedWaiter->queueKeyToken
	                      << " waiter_id=" << claimedWaiter->waiterId
	                      << " merged_status=" << mergedStatus.status();
	                }
	                enqueuePath = "enqueue_then_dequeue_merge_fallback";
	                mergedFallback = true;
	                if (runtimeState_ != nullptr) {
	                  runtimeState_->mergedEnqueueFallbackCount.fetch_add(
	                      1, std::memory_order_relaxed);
                }
                const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
                    enqueueOutcome = adapter_->enqueueWithOutcome(
                        connectionId, request.enqueue().message());
                if (enqueueOutcome.ok()) {
                  status = enqueueOutcome->status;
                  enqueueImpact = enqueueOutcome->impact;
                } else {
                  status = enqueueOutcome.status();
                }
                if (status.ok()) {
                  static_cast<void>(releaseWaiterOwnershipFromMergedPath(claimedWaiter));
                  signalWaiter(runtimeState_.get(), claimedWaiter);
                  emitDirectSignalTrace(
                      "signal_emit_no_payload",
                      request.enqueue().message().message_id(),
                      claimedWaiter->waiterId,
                      claimedWaiter->queueKeyToken,
                      claimedWaiter->consumerConnectionId,
                      request.request_id(),
                      "enqueue_then_dequeue_merge_fallback");
                  directSignalSent = true;
                  directSignalKind = "enqueue_then_dequeue_fallback_signal_no_payload";
                  enqueuePath = "enqueue_then_dequeue_merge_fallback_enqueue_ok";
                } else {
                  enqueuePath = "enqueue_then_dequeue_merge_fallback_enqueue_error_requeued";
                  static_cast<void>(releaseWaiterOwnershipFromMergedPath(claimedWaiter));
                  requeueClaimedWaiterFront(runtimeState_.get(), claimedWaiter);
                }
              }
            } else {
              enqueuePath = "plain_enqueue_with_outcome";
              const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
                  enqueueOutcome = adapter_->enqueueWithOutcome(
                      connectionId, request.enqueue().message());
              if (enqueueOutcome.ok()) {
                status = enqueueOutcome->status;
                enqueueImpact = enqueueOutcome->impact;
              } else {
                status = enqueueOutcome.status();
              }
            }
          }
          if (status.ok()) {
            maybeNotifyImpacts(
                enqueueImpact,
                wakeDiagnosticsEnabled ? &enqueueNotifyAttempts : nullptr);
          }
	          std::vector<std::string> enqueueImpactTokens = impactedTokensFromImpact(enqueueImpact);
          if (status.ok()) {
            for (const std::string& impactedToken : enqueueImpactTokens) {
              emitLinkEnqueueTrace(
                  "enqueue_commit",
                  impactedToken,
                  request.enqueue().message().message_id(),
                  request.request_id(),
                  enqueuePath);
            }
          }
	          if (claimedWaiter != nullptr && status.ok()) {
	            const bool claimedQueuePresentInImpact =
	                std::find(
	                    enqueueImpactTokens.begin(),
	                    enqueueImpactTokens.end(),
	                    claimedWaiter->queueKeyToken) != enqueueImpactTokens.end();
	            if (!claimedQueuePresentInImpact) {
	              ABSL_LOG(WARNING)
	                  << "merge_claim_impact_mismatch_enqueue"
	                  << " stream_id=" << streamRuntime->streamId
	                  << " request_id=" << request.request_id()
	                  << " enqueue_connection_id=" << secretFingerprint(connectionId)
	                  << " dequeue_connection_id=" << secretFingerprint(claimedWaiter->consumerConnectionId)
	                  << " claimed_queue_key=" << claimedWaiter->queueKeyToken
	                  << " waiter_id=" << claimedWaiter->waiterId
	                  << " impact_tokens=" << formatTokenList(enqueueImpactTokens)
	                  << " enqueue_path=" << enqueuePath;
	            }
	          }
	          const bool enqueueImpactEmpty = enqueueImpactTokens.empty();
          std::string emptyImpactPathReason = "non_empty_impact";
          if (enqueueImpactEmpty) {
            if (!status.ok()) {
              emptyImpactPathReason = "status_not_ok";
            } else if (directSignalSent) {
              emptyImpactPathReason = "direct_signal_path";
            } else if (enqueuePath == "plain_enqueue_with_outcome") {
              emptyImpactPathReason = "plain_enqueue_status_ok_empty_impact";
            } else if (absl::StartsWith(enqueuePath, "enqueue_then_dequeue_merge_fallback")) {
              emptyImpactPathReason = "merge_fallback_path";
            } else {
              emptyImpactPathReason = "other_status_ok_empty_impact";
            }
          }
          enqueueCacheNotes.push_back(absl::StrCat("enqueue_path=", enqueuePath));
          enqueueCacheNotes.push_back(
              absl::StrCat("status_ok=", status.ok() ? "true" : "false"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "claimed_waiter=", claimedWaiter == nullptr ? "false" : "true"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "claimed_gatherer_waiter=",
              claimedGathererWaiter == nullptr ? "false" : "true"));
          enqueueCacheNotes.push_back(
              absl::StrCat("direct_signal_sent=", directSignalSent ? "true" : "false"));
          enqueueCacheNotes.push_back(
              absl::StrCat("direct_signal_kind=", directSignalKind));
          enqueueCacheNotes.push_back(absl::StrCat(
              "merged_attempted=", mergedAttempted ? "true" : "false"));
          enqueueCacheNotes.push_back(
              absl::StrCat("merged_hit=", mergedHit ? "true" : "false"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "merged_fallback=", mergedFallback ? "true" : "false"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "merged_try_gather_attempted=",
              mergedEnqueueTryGatherAttempted ? "true" : "false"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "merged_try_gather_hit=",
              mergedEnqueueTryGatherHit ? "true" : "false"));
          enqueueCacheNotes.push_back(absl::StrCat(
              "impact_empty=", enqueueImpactEmpty ? "true" : "false"));
          enqueueCacheNotes.push_back(
              absl::StrCat("empty_impact_path_reason=", emptyImpactPathReason));

          emitWakeDiagnostics(
              "enqueue",
              enqueueProductionExpectedTokens,
              enqueueImpactTokens,
              enqueueSnapshotAuthoritativeTokens,
              enqueueNotifyAttempts,
              enqueueCacheNotes);

          setResponseFromStatus(status);
          maybeEraseCacheOnNotFound(connectionId, status, "enqueue");
          if (mergedAttempted) {
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate enqueue merged-op outcome"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " enqueue_connection_id=" << secretFingerprint(connectionId)
                << " dequeued_connection_id="
                << (claimedWaiter == nullptr
                        ? ""
                        : secretFingerprint(claimedWaiter->consumerConnectionId))
                << " merged_hit=" << mergedHit
                << " merged_fallback=" << mergedFallback
                << " status=" << status;
          }
          if (mergedEnqueueTryGatherAttempted) {
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate enqueue_try_gather merged-op outcome"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " enqueue_connection_id=" << secretFingerprint(connectionId)
                << " gather_connection_id="
                << (claimedGathererWaiter == nullptr
                        ? std::string("")
                        : secretFingerprint(
                              claimedGathererWaiter->consumerConnectionId))
                << " merged_gather_hit=" << mergedEnqueueTryGatherHit
                << " status=" << status;
          }
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kScatter: {
          if (runtimeState_ != nullptr) {
            runtimeState_->scatterRequestCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          if (request.scatter().connection_id().empty()) {
            _setResultFromStatus(
                response.mutable_result(),
                absl::InvalidArgumentError("connection_id must not be empty"));
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
            break;
          }
          if (request.scatter().subport_messages_size() == 0) {
            _setResultFromStatus(
                response.mutable_result(),
                absl::InvalidArgumentError("scatter subport_messages must not be empty"));
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
            break;
          }
          for (const OpNetSubstrateScatterSubportMessage& subportMessage :
               request.scatter().subport_messages()) {
            if (subportMessage.subport_name().empty()) {
              _setResultFromStatus(
                  response.mutable_result(),
                  absl::InvalidArgumentError("scatter subport_name must not be empty"));
              response.mutable_result()->set_validation_error_code(
                  OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
              break;
            }
            const absl::Status messageIdStatus =
                validateMessageId(subportMessage.message().message_id());
            if (!messageIdStatus.ok()) {
              _setResultFromStatus(response.mutable_result(), messageIdStatus);
              break;
            }
          }
          if (response.has_result() && response.result().code() != OPNET_SUBSTRATE_RESULT_CODE_OK) {
            break;
          }
          absl::Status scatterStatus = absl::UnknownError("scatter status not set");
          OpNetSubstrateStateMachineAdapter::OperationImpact scatterImpact;
          std::vector<WakeNotifyAttempt> scatterNotifyAttempts;
          std::vector<std::string> scatterProductionExpectedTokens;
          std::vector<std::string> scatterSnapshotAuthoritativeTokens;
          std::vector<std::string> scatterCacheNotes;
          struct ClaimedScatterWaiter {
            std::string queueToken;
            std::string dequeueConnectionId;
            std::string sourceMessageId;
            std::shared_ptr<RuntimeState::WaiterRecord> waiter;
          };
          std::vector<ClaimedScatterWaiter> claimedScatterWaiters;
          std::vector<std::pair<std::string, state_machine::QueueMessage>>
              mergedDequeuedMessages;
          bool attemptedMergedScatterDequeue = false;

          if (wakeDiagnosticsEnabled) {
            const ScattererSubportQueueTokenLookupResult cachedSubportQueueTokens =
                lookupScattererSubportQueueTokens(
                    runtimeState_.get(), request.scatter().connection_id());
            scatterCacheNotes.push_back(
                !cachedSubportQueueTokens.present
                    ? "scatterer_subport_cache=miss"
                    : (cachedSubportQueueTokens.subportQueueTokens.empty()
                           ? "scatterer_subport_cache=hit_empty"
                           : "scatterer_subport_cache=hit"));
            for (const auto& [subportName, queueToken] :
                 cachedSubportQueueTokens.subportQueueTokens) {
              (void)subportName;
              scatterProductionExpectedTokens.push_back(queueToken);
            }
          }
          if (wakeDiagSnapshotReads) {
            const absl::StatusOr<std::vector<OpNetSubstrateStateMachineAdapter::ScattererSubportQueueBinding>>
                scattererSubportBindings = adapter_->resolveScattererSubportQueueBindings(
                    request.scatter().connection_id(),
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (scattererSubportBindings.ok()) {
              scatterCacheNotes.push_back("snapshot_scatterer_subports=ok");
              for (const auto& binding : *scattererSubportBindings) {
                scatterSnapshotAuthoritativeTokens.push_back(queueKeyToken(binding.queueKey));
              }
            } else {
              scatterCacheNotes.push_back(
                  absl::StrCat("snapshot_scatterer_subports=", scattererSubportBindings.status()));
            }
            const absl::StatusOr<std::vector<state_machine::MultiQueueQueueKey>>
                gathererDeliveryQueueKeys =
                    adapter_->resolveGathererDeliveryQueueKeysForScattererDirectBindings(
                    request.scatter().connection_id(),
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (gathererDeliveryQueueKeys.ok()) {
              scatterCacheNotes.push_back("snapshot_scatterer_direct_gatherers=ok");
              for (const state_machine::MultiQueueQueueKey& queueKey :
                   *gathererDeliveryQueueKeys) {
                scatterSnapshotAuthoritativeTokens.push_back(
                    queueKeyToken(queueKey));
              }
            } else {
              scatterCacheNotes.push_back(
                  absl::StrCat(
                      "snapshot_scatterer_direct_gatherers=",
                      gathererDeliveryQueueKeys.status()));
            }
          }

          if (
              runtimeState_ != nullptr &&
              FLAGS_braft_opnet_substrate_enable_scatter_then_dequeue_merge) {
            const ScattererSubportQueueTokenLookupResult cachedSubportQueueTokens =
                lookupScattererSubportQueueTokens(
                    runtimeState_.get(), request.scatter().connection_id());
            for (const OpNetSubstrateScatterSubportMessage& subportMessage :
                 request.scatter().subport_messages()) {
              const auto queueTokenIt =
                  cachedSubportQueueTokens.subportQueueTokens.find(
                      subportMessage.subport_name());
              if (queueTokenIt ==
                  cachedSubportQueueTokens.subportQueueTokens.end()) {
                continue;
              }
              std::shared_ptr<RuntimeState::WaiterRecord> waiter =
                  claimOneWaiterForQueue(
                      runtimeState_.get(),
                      queueTokenIt->second,
                      WaiterClaimMode::kMergedOwnership);
              if (waiter == nullptr) {
                continue;
              }
              claimedScatterWaiters.push_back(
                  ClaimedScatterWaiter{
                      .queueToken = queueTokenIt->second,
                      .dequeueConnectionId = waiter->consumerConnectionId,
                      .sourceMessageId = subportMessage.message().message_id(),
                      .waiter = waiter,
                  });
              emitDirectSignalTrace(
                  "claim_for_scatter_then_dequeue_merge",
                  subportMessage.message().message_id(),
                  waiter->waiterId,
                  queueTokenIt->second,
                  waiter->consumerConnectionId,
                  request.request_id(),
                  "scatter_then_dequeue_merge");
            }
          }

          if (!claimedScatterWaiters.empty()) {
            attemptedMergedScatterDequeue = true;
            std::vector<std::string> dequeueConnectionIds;
            dequeueConnectionIds.reserve(claimedScatterWaiters.size());
            for (const ClaimedScatterWaiter& claimedWaiter : claimedScatterWaiters) {
              dequeueConnectionIds.push_back(claimedWaiter.dequeueConnectionId);
            }
            const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
                scatterOutcome = adapter_->scatterThenDequeueToConsumers(
                    request.scatter().connection_id(),
                    request.scatter().subport_messages(),
                    request.scatter().master_message_context(),
                    request.scatter().timeout_millis_override(),
                    dequeueConnectionIds,
                    &mergedDequeuedMessages);
            if (scatterOutcome.ok()) {
              scatterStatus = scatterOutcome->status;
              scatterImpact = scatterOutcome->impact;
            } else {
              scatterStatus = scatterOutcome.status();
            }
          } else {
            const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
                scatterOutcome = adapter_->scatterWithOutcome(
                    request.scatter().connection_id(),
                    request.scatter().subport_messages(),
                    request.scatter().master_message_context(),
                    request.scatter().timeout_millis_override());
            if (scatterOutcome.ok()) {
              scatterStatus = scatterOutcome->status;
              scatterImpact = scatterOutcome->impact;
            } else {
              scatterStatus = scatterOutcome.status();
            }
          }

	          if (!claimedScatterWaiters.empty()) {
	            std::unordered_map<std::string, state_machine::QueueMessage>
	                mergedMessageByConnectionId;
            for (const auto& mergedDequeuedMessage : mergedDequeuedMessages) {
              mergedMessageByConnectionId.emplace(
                  mergedDequeuedMessage.first, mergedDequeuedMessage.second);
            }
            for (const ClaimedScatterWaiter& claimedWaiter : claimedScatterWaiters) {
              const auto mergedMessageIt = mergedMessageByConnectionId.find(
                  claimedWaiter.dequeueConnectionId);
              if (mergedMessageIt != mergedMessageByConnectionId.end()) {
                if (markWaiterCompletedFromMergedPath(claimedWaiter.waiter)) {
                  signalWaiter(
                      runtimeState_.get(),
                      claimedWaiter.waiter,
                      mergedMessageIt->second,
                      std::nullopt,
                      std::string(request.request_id()),
                      "scatter_then_dequeue_merge_hit");
                  emitDirectSignalTrace(
                      "signal_emit_merged_payload",
                      mergedMessageIt->second.message_id(),
                      claimedWaiter.waiter->waiterId,
                      claimedWaiter.queueToken,
                      claimedWaiter.dequeueConnectionId,
                      request.request_id(),
                      "scatter_then_dequeue_merge_hit");
                } else {
                  nackSpuriousPop(
                      claimedWaiter.dequeueConnectionId,
                      mergedMessageIt->second.message_id(),
                      "scatter_then_dequeue_merge_stale_owner");
                }
                continue;
              }
	              emitDirectSignalTrace(
	                  "signal_miss_requeue_waiter",
	                  claimedWaiter.sourceMessageId,
	                  claimedWaiter.waiter->waiterId,
	                  claimedWaiter.queueToken,
	                  claimedWaiter.dequeueConnectionId,
	                  request.request_id(),
	                  "scatter_then_dequeue_merge_no_message");
	              ABSL_LOG(WARNING)
	                  << "merge_invariant_violation_map claimed waiter but merged "
	                     "scatterThenDequeue did not return payload"
	                  << " stream_id=" << streamRuntime->streamId
	                  << " request_id=" << request.request_id()
	                  << " connection_id=" << secretFingerprint(request.scatter().connection_id())
	                  << " queue_key=" << claimedWaiter.queueToken
	                  << " dequeue_connection_id=" << secretFingerprint(claimedWaiter.dequeueConnectionId)
	                  << " waiter_id=" << claimedWaiter.waiter->waiterId
	                  << " source_message_id=" << claimedWaiter.sourceMessageId
	                  << " merged_dequeued_count=" << mergedDequeuedMessages.size()
	                  << " claimed_waiter_count=" << claimedScatterWaiters.size();
	              if (FLAGS_braft_opnet_substrate_fail_on_merge_miss) {
	                ABSL_LOG(FATAL)
	                    << "merge invariant violated for scatter_then_dequeue merged path"
	                    << " request_id=" << request.request_id()
	                    << " connection_id=" << secretFingerprint(request.scatter().connection_id())
	                    << " queue_key=" << claimedWaiter.queueToken
	                    << " dequeue_connection_id=" << secretFingerprint(claimedWaiter.dequeueConnectionId)
	                    << " waiter_id=" << claimedWaiter.waiter->waiterId
	                    << " source_message_id=" << claimedWaiter.sourceMessageId
	                    << " merged_dequeued_count=" << mergedDequeuedMessages.size()
	                    << " claimed_waiter_count=" << claimedScatterWaiters.size();
	              }
	              static_cast<void>(releaseWaiterOwnershipFromMergedPath(claimedWaiter.waiter));
	              requeueClaimedWaiterFront(runtimeState_.get(), claimedWaiter.waiter);
	            }
	          }
          setResponseFromStatus(scatterStatus);
          if (scatterStatus.code() == absl::StatusCode::kInvalidArgument) {
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
          } else if (scatterStatus.code() == absl::StatusCode::kFailedPrecondition) {
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
          } else if (scatterStatus.code() == absl::StatusCode::kNotFound) {
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_INVALID_GATHERER_CHILD_TICKET);
          }
	          if (scatterStatus.ok()) {
            if (runtimeState_ != nullptr) {
              runtimeState_->scatterSuccessCount.fetch_add(
                  1, std::memory_order_relaxed);
              runtimeState_->gathererTicketCreatedCount.fetch_add(
                  static_cast<uint64_t>(1 + request.scatter().subport_messages_size()),
                  std::memory_order_relaxed);
            }
            const std::string masterTraceId =
                request.scatter().master_message_context().has_trace_id()
                    ? request.scatter().master_message_context().trace_id()
                    : request.scatter().master_message_context().message_id();
            OPNET_SUBSTRATE_CONDITIONAL_LOG(
                INFO, true)
                << "substrate scatter accepted connection_id="
                << secretFingerprint(request.scatter().connection_id())
                << " request_id=" << request.request_id()
                << " master_trace_id=" << masterTraceId
                << " subport_count=" << request.scatter().subport_messages_size();
            if (attemptedMergedScatterDequeue) {
              OPNET_SUBSTRATE_CONDITIONAL_LOG(
                  INFO, true)
                  << "substrate scatter merged-op summary connection_id="
                  << secretFingerprint(request.scatter().connection_id())
                  << " request_id=" << request.request_id()
                  << " claimed_waiters=" << claimedScatterWaiters.size()
                  << " merged_dequeued=" << mergedDequeuedMessages.size();
            }
            const ScattererSubportQueueTokenLookupResult cachedSubportQueueTokens =
                lookupScattererSubportQueueTokens(
                    runtimeState_.get(), request.scatter().connection_id());
            for (const OpNetSubstrateScatterSubportMessage& subportMessage :
                 request.scatter().subport_messages()) {
              const auto queueTokenIt =
                  cachedSubportQueueTokens.subportQueueTokens.find(
                      subportMessage.subport_name());
              if (queueTokenIt ==
                  cachedSubportQueueTokens.subportQueueTokens.end()) {
                continue;
              }
              emitLinkEnqueueTrace(
                  "scatter_subport_enqueue_commit",
                  queueTokenIt->second,
                  subportMessage.message().message_id(),
                  request.request_id(),
                  absl::StrCat("scatter_subport:", subportMessage.subport_name()));
            }
	            maybeNotifyImpacts(
	                scatterImpact,
	                wakeDiagnosticsEnabled ? &scatterNotifyAttempts : nullptr);
	            const std::vector<std::string> scatterImpactTokens = impactedTokensFromImpact(scatterImpact);
	            for (const ClaimedScatterWaiter& claimedWaiter : claimedScatterWaiters) {
	              const bool claimedQueuePresentInImpact =
	                  std::find(
	                      scatterImpactTokens.begin(),
	                      scatterImpactTokens.end(),
	                      claimedWaiter.queueToken) != scatterImpactTokens.end();
	              if (!claimedQueuePresentInImpact) {
	                ABSL_LOG(WARNING)
	                    << "merge_claim_impact_mismatch_map"
	                    << " stream_id=" << streamRuntime->streamId
	                    << " request_id=" << request.request_id()
	                    << " connection_id=" << secretFingerprint(request.scatter().connection_id())
	                    << " claimed_queue_key=" << claimedWaiter.queueToken
	                    << " dequeue_connection_id=" << secretFingerprint(claimedWaiter.dequeueConnectionId)
	                    << " waiter_id=" << claimedWaiter.waiter->waiterId
	                    << " source_message_id=" << claimedWaiter.sourceMessageId
	                    << " impact_tokens=" << formatTokenList(scatterImpactTokens);
	              }
	            }
	          }
          emitWakeDiagnostics(
              "scatter",
              scatterProductionExpectedTokens,
              impactedTokensFromImpact(scatterImpact),
              scatterSnapshotAuthoritativeTokens,
              scatterNotifyAttempts,
              scatterCacheNotes);
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kGather: {
          if (runtimeState_ != nullptr) {
            runtimeState_->gatherRequestCount.fetch_add(
                1, std::memory_order_relaxed);
          }
          const auto gatherStartTime = std::chrono::steady_clock::now();
          const std::string connectionId = request.gather().connection_id();
          if (connectionId.empty()) {
            _setResultFromStatus(
                response.mutable_result(),
                absl::InvalidArgumentError("connection_id must not be empty"));
            response.mutable_result()->set_validation_error_code(
                OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
            break;
          }
          const int32_t longPollTimeoutMillis =
              runtimeState_ == nullptr ? 30000 : runtimeState_->dequeueLongPollTimeoutMillis;
          const auto gatherDeadline =
              std::chrono::steady_clock::now() +
              std::chrono::milliseconds(std::max(longPollTimeoutMillis, 1));
          absl::Status finalGatherStatus =
              absl::UnknownError("gather result not set");

          while (!streamRuntime->stopRequested.load(std::memory_order_acquire)) {
            if (runtimeState_ == nullptr) {
              finalGatherStatus =
                  absl::FailedPreconditionError("runtime state unavailable");
              break;
            }

            absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
                resolveConnectionMetadata(connectionId);
            if (!metadata.ok()) {
              finalGatherStatus = metadata.status();
              break;
            }
            if (!metadata->queueKey.has_value()) {
              finalGatherStatus = absl::FailedPreconditionError(
                  absl::StrCat(
                      "gather connection_id is not queue-bound: ",
                      secretFingerprint(connectionId)));
              break;
            }

            const std::string queueToken = queueKeyToken(*(metadata->queueKey));
            const absl::StatusOr<std::shared_ptr<RuntimeState::WaiterRecord>> waiter =
                registerWaiter(
                    runtimeState_.get(),
                    streamRuntime.get(),
                    queueToken,
                    connectionId);
            if (!waiter.ok()) {
              finalGatherStatus = waiter.status();
              break;
            }
            static_cast<void>(
                moveWaiterToQueueKind(
                    runtimeState_.get(), *waiter, WaiterQueueKind::kUnclaimable));

            const bool waiterOwnsPop = tryAcquireWaiterOwnershipForWaiterPath(*waiter);
            absl::StatusOr<OpNetSubstrateGatherDelivery> gatherStatus =
                absl::NotFoundError("gather waiter pop ownership not acquired");
            if (waiterOwnsPop) {
              gatherStatus = adapter_->gather(connectionId);
            }
            if (gatherStatus.ok()) {
              if (!markWaiterCompletedFromWaiterPath(*waiter)) {
                if (waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kLeadershipLost) {
                  finalGatherStatus = leaderLossStatus();
                } else {
                  nackSpuriousPop(
                      (*waiter)->consumerConnectionId,
                      gatherStatus->gather_message_id(),
                      "gather_direct_stale_owner");
                  finalGatherStatus = absl::NotFoundError(
                      "gather delivery consumed by stale waiter owner");
                }
                unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
                break;
              }
              std::string droppedMergedGatherMessageId;
              std::string droppedMergedGatherSignalSourceRequestId;
              std::string droppedMergedGatherSignalSourcePath;
              {
                std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
                if ((*waiter)->signaled && (*waiter)->mergedGatherDeliveryReady) {
                  droppedMergedGatherMessageId =
                      (*waiter)->mergedGatherDelivery.gather_message_id();
                  droppedMergedGatherSignalSourceRequestId =
                      (*waiter)->mergedGatherDeliverySignalSourceRequestId;
                  droppedMergedGatherSignalSourcePath =
                      (*waiter)->mergedGatherDeliverySignalSourcePath;
                }
                (*waiter)->terminalResponseChosen = true;
              }
              if (!droppedMergedGatherMessageId.empty()) {
                emitDirectSignalTrace(
                    "gather_direct_success_dropped_merged_delivery",
                    droppedMergedGatherMessageId,
                    (*waiter)->waiterId,
                    queueToken,
                    connectionId,
                    droppedMergedGatherSignalSourceRequestId,
                    droppedMergedGatherSignalSourcePath);
              }
              *response.mutable_gather_delivery() = *gatherStatus;
              emitDirectSignalTrace(
                  "gather_direct_success",
                  gatherStatus->gather_message_id(),
                  (*waiter)->waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  "gather_direct");
              finalGatherStatus = absl::OkStatus();
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            if (gatherStatus.status().code() != absl::StatusCode::kNotFound ||
                std::chrono::steady_clock::now() >= gatherDeadline) {
              finalGatherStatus = gatherStatus.status();
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            if (waiterHasLostLeadership(runtimeState_.get(), *waiter)) {
              finalGatherStatus = leaderLossStatus();
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            if (waiterOwnsPop) {
              static_cast<void>(releaseWaiterOwnershipFromWaiterPath(*waiter));
              static_cast<void>(
                  moveWaiterToQueueKind(
                      runtimeState_.get(), *waiter, WaiterQueueKind::kClaimable));
            } else if (
                waiterOwnershipState(*waiter) ==
                RuntimeState::WaiterOwnershipState::kUnowned) {
              static_cast<void>(
                  moveWaiterToQueueKind(
                      runtimeState_.get(), *waiter, WaiterQueueKind::kClaimable));
            }

            bool waiterTimedOut = false;
            bool waiterCancelled = false;
            bool waiterLeadershipLost = false;
            std::optional<OpNetSubstrateGatherDelivery> mergedGatherDelivery;
            std::string mergedGatherSignalSourceRequestId;
            std::string mergedGatherSignalSourcePath;
            const uint64_t waiterId = (*waiter)->waiterId;
            {
              std::unique_lock<std::mutex> waiterLock((*waiter)->mutex);
              const auto now = std::chrono::steady_clock::now();
              if (now >= gatherDeadline) {
                waiterTimedOut = true;
              } else {
                const auto remaining =
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        gatherDeadline - now);
                const bool wakeObserved = (*waiter)->cv.wait_for(
                    waiterLock,
                    remaining,
                    [&waiter, &streamRuntime]() {
                      return (*waiter)->signaled || (*waiter)->cancelled ||
                             waiterOwnershipState(*waiter) ==
                                 RuntimeState::WaiterOwnershipState::kLeadershipLost ||
                             streamRuntime->stopRequested.load(
                                 std::memory_order_acquire);
                    });
                waiterCancelled =
                    (*waiter)->cancelled ||
                    streamRuntime->stopRequested.load(std::memory_order_acquire);
                waiterTimedOut = !wakeObserved && !waiterCancelled;
                waiterLeadershipLost =
                    waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kLeadershipLost;
                if (wakeObserved && (*waiter)->signaled &&
                    (*waiter)->mergedGatherDeliveryReady) {
                  mergedGatherDelivery = (*waiter)->mergedGatherDelivery;
                  mergedGatherSignalSourceRequestId =
                      (*waiter)->mergedGatherDeliverySignalSourceRequestId;
                  mergedGatherSignalSourcePath =
                      (*waiter)->mergedGatherDeliverySignalSourcePath;
                }
              }
            }
            unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
            if (mergedGatherDelivery.has_value()) {
              emitDirectSignalTrace(
                  "waiter_woke_with_merged_gather_delivery",
                  mergedGatherDelivery->gather_message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  mergedGatherSignalSourceRequestId,
                  mergedGatherSignalSourcePath);
              *response.mutable_gather_delivery() = *mergedGatherDelivery;
              finalGatherStatus = absl::OkStatus();
              emitDirectSignalTrace(
                  "gather_return_merged_delivery",
                  mergedGatherDelivery->gather_message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  mergedGatherSignalSourceRequestId,
                  mergedGatherSignalSourcePath);
              break;
            }
            if (waiterCancelled) {
              (*waiter)->ownershipState.store(
                  static_cast<uint8_t>(RuntimeState::WaiterOwnershipState::kCancelled),
                  std::memory_order_release);
              finalGatherStatus = absl::CancelledError("gather waiter cancelled");
              break;
            }
            if (waiterLeadershipLost) {
              finalGatherStatus = leaderLossStatus();
              break;
            }
            if (waiterTimedOut) {
              if (runtimeState_ != nullptr) {
                runtimeState_->waiterTimeoutCount.fetch_add(
                    1, std::memory_order_relaxed);
              }
              (*waiter)->ownershipState.store(
                  static_cast<uint8_t>(RuntimeState::WaiterOwnershipState::kTimedOut),
                  std::memory_order_release);
              finalGatherStatus =
                  absl::NotFoundError("gather delivery not ready before timeout");
              break;
            }
          }

          const uint64_t gatherWaitMicros = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - gatherStartTime)
                  .count());
          if (runtimeState_ != nullptr) {
            runtimeState_->gatherWaitMicrosTotal.fetch_add(
                gatherWaitMicros, std::memory_order_relaxed);
            runtimeState_->gatherWaitSampleCount.fetch_add(
                1, std::memory_order_relaxed);
          }

          if (!finalGatherStatus.ok()) {
            setResponseFromStatus(finalGatherStatus);
            if (finalGatherStatus.code() == absl::StatusCode::kFailedPrecondition) {
              response.mutable_result()->set_validation_error_code(
                  OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
            } else if (finalGatherStatus.code() == absl::StatusCode::kInvalidArgument) {
              response.mutable_result()->set_validation_error_code(
                  OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
            } else if (
                finalGatherStatus.code() == absl::StatusCode::kNotFound &&
                runtimeState_ != nullptr) {
              runtimeState_->gatherNotReadyTimeoutCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            OPNET_SUBSTRATE_CONDITIONAL_LOG(
                INFO, true)
                << "substrate gather not ready connection_id=" << secretFingerprint(connectionId)
                << " request_id=" << request.request_id()
                << " wait_micros=" << gatherWaitMicros
                << " status=" << finalGatherStatus;
          } else {
            if (runtimeState_ != nullptr) {
              runtimeState_->gatherDeliveryCount.fetch_add(
                  1, std::memory_order_relaxed);
              runtimeState_->gathererTicketFulfilledCount.fetch_add(
                  static_cast<uint64_t>(
                      1 + response.gather_delivery().subport_messages_size()),
                  std::memory_order_relaxed);
            }
            const std::string masterTraceId =
                response.gather_delivery().master_message_context().has_trace_id()
                    ? response.gather_delivery().master_message_context().trace_id()
                    : response.gather_delivery().master_message_context().message_id();
            OPNET_SUBSTRATE_CONDITIONAL_LOG(
                INFO, true)
                << "substrate gather delivered connection_id=" << secretFingerprint(connectionId)
                << " request_id=" << request.request_id()
                << " gather_message_id="
                << response.gather_delivery().gather_message_id()
                << " master_trace_id=" << masterTraceId
                << " subport_count="
                << response.gather_delivery().subport_messages_size()
                << " wait_micros=" << gatherWaitMicros;
          }
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kDequeue: {
          const std::string connectionId = request.dequeue().connection_id();
          const absl::Status connectionIdStatus =
              validateConnectionId(connectionId);
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          const int32_t longPollTimeoutMillis =
              runtimeState_ == nullptr ? 30000 : runtimeState_->dequeueLongPollTimeoutMillis;
          const auto dequeueDeadline =
              std::chrono::steady_clock::now() +
              std::chrono::milliseconds(std::max(longPollTimeoutMillis, 1));

          absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
              resolveConnectionMetadata(connectionId);
          if (!metadata.ok() && metadata.status().code() != absl::StatusCode::kNotFound) {
            ABSL_VLOG(1) << "connection metadata lookup before dequeue failed"
                         << " connection_id=" << secretFingerprint(connectionId)
                         << " status=" << metadata.status();
          }

          absl::Status finalDequeueStatus = absl::UnknownError("dequeue result not set");
          while (!streamRuntime->stopRequested.load(std::memory_order_acquire)) {
            if (!metadata.ok()) {
              metadata = resolveConnectionMetadata(connectionId);
            }
            if (!metadata.ok()) {
              finalDequeueStatus = metadata.status();
              break;
            }
            if (!metadata->queueKey.has_value()) {
              finalDequeueStatus = absl::FailedPreconditionError(
                  absl::StrCat(
                      "connection_id is not queue-bound consumer: ",
                      secretFingerprint(connectionId)));
              break;
            }

            const std::string queueToken = queueKeyToken(*(metadata->queueKey));
            const absl::StatusOr<std::shared_ptr<RuntimeState::WaiterRecord>> waiter =
                registerWaiter(
                    runtimeState_.get(),
                    streamRuntime.get(),
                    queueToken,
                    connectionId);
            if (!waiter.ok()) {
              if (waiter.status().code() == absl::StatusCode::kResourceExhausted) {
                ABSL_LOG(WARNING) << "dequeue waiter registration rejected"
                                  << " stream_id=" << streamRuntime->streamId
                                  << " queue_key=" << queueToken
                                  << " connection_id=" << secretFingerprint(connectionId)
                                  << " error=" << waiter.status();
              }
              finalDequeueStatus = waiter.status();
              break;
            }
            static_cast<void>(
                moveWaiterToQueueKind(
                    runtimeState_.get(), *waiter, WaiterQueueKind::kUnclaimable));

            const bool waiterOwnsPop = tryAcquireWaiterOwnershipForWaiterPath(*waiter);
            absl::StatusOr<state_machine::QueueMessage> dequeueStatus =
                absl::NotFoundError("dequeue waiter pop ownership not acquired");
            if (waiterOwnsPop) {
              dequeueStatus = adapter_->dequeue(connectionId);
            }
            if (dequeueStatus.ok()) {
              if (!markWaiterCompletedFromWaiterPath(*waiter)) {
                if (waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kLeadershipLost) {
                  finalDequeueStatus = leaderLossStatus();
                } else {
                  nackSpuriousPop(
                      connectionId,
                      dequeueStatus->message_id(),
                      "dequeue_direct_stale_owner");
                  finalDequeueStatus = absl::NotFoundError(
                      "dequeue delivery consumed by stale waiter owner");
                }
                unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
                break;
              }
              std::string droppedMergedMessageId;
              std::string droppedMergedSignalSourceRequestId;
              std::string droppedMergedSignalSourcePath;
              {
                std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
                if ((*waiter)->signaled && (*waiter)->mergedDequeuedMessageReady) {
                  droppedMergedMessageId = (*waiter)->mergedDequeuedMessage.message_id();
                  droppedMergedSignalSourceRequestId =
                      (*waiter)->mergedDequeuedMessageSignalSourceRequestId;
                  droppedMergedSignalSourcePath =
                      (*waiter)->mergedDequeuedMessageSignalSourcePath;
                }
                (*waiter)->terminalResponseChosen = true;
              }
              if (!droppedMergedMessageId.empty()) {
                emitDirectSignalTrace(
                    "dequeue_direct_success_dropped_merged_payload",
                    droppedMergedMessageId,
                    (*waiter)->waiterId,
                    queueToken,
                    connectionId,
                    droppedMergedSignalSourceRequestId,
                    droppedMergedSignalSourcePath);
              }
              *response.mutable_dequeued_message() = *dequeueStatus;
              emitDirectSignalTrace(
                  "dequeue_direct_success",
                  dequeueStatus->message_id(),
                  (*waiter)->waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  "dequeue_direct");
              finalDequeueStatus = absl::OkStatus();
              notifyOneWaiterForQueue(runtimeState_.get(), queueToken);
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            if (dequeueStatus.status().code() != absl::StatusCode::kNotFound) {
              finalDequeueStatus = dequeueStatus.status();
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            finalDequeueStatus = dequeueStatus.status();
            if (waiterHasLostLeadership(runtimeState_.get(), *waiter)) {
              finalDequeueStatus = leaderLossStatus();
              unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);
              break;
            }
            if (waiterOwnsPop) {
              static_cast<void>(releaseWaiterOwnershipFromWaiterPath(*waiter));
              static_cast<void>(
                  moveWaiterToQueueKind(
                      runtimeState_.get(), *waiter, WaiterQueueKind::kClaimable));
            } else if (
                waiterOwnershipState(*waiter) ==
                RuntimeState::WaiterOwnershipState::kUnowned) {
              static_cast<void>(
                  moveWaiterToQueueKind(
                      runtimeState_.get(), *waiter, WaiterQueueKind::kClaimable));
            }

            bool waiterTimedOut = false;
            bool waiterCancelled = false;
            bool waiterLeadershipLost = false;
            bool waiterSignaled = false;
            std::optional<state_machine::QueueMessage> mergedDequeuedMessage;
            std::string mergedSignalSourceRequestId;
            std::string mergedSignalSourcePath;
            const uint64_t waiterId = (*waiter)->waiterId;
            {
              std::unique_lock<std::mutex> waiterLock((*waiter)->mutex);
              const auto now = std::chrono::steady_clock::now();
              if (now >= dequeueDeadline) {
                waiterTimedOut = true;
              } else {
                const auto waitDuration = dequeueDeadline - now;
                const bool wakeObserved = (*waiter)->cv.wait_for(
                    waiterLock,
                    waitDuration,
                    [&]() {
                      return (*waiter)->signaled || (*waiter)->cancelled ||
                          waiterOwnershipState(*waiter) ==
                              RuntimeState::WaiterOwnershipState::kLeadershipLost ||
                          streamRuntime->stopRequested.load(
                              std::memory_order_acquire);
                    });
                waiterSignaled = wakeObserved && (*waiter)->signaled;
                if (waiterSignaled && (*waiter)->mergedDequeuedMessageReady) {
                  mergedDequeuedMessage = (*waiter)->mergedDequeuedMessage;
                  mergedSignalSourceRequestId =
                      (*waiter)->mergedDequeuedMessageSignalSourceRequestId;
                  mergedSignalSourcePath =
                      (*waiter)->mergedDequeuedMessageSignalSourcePath;
                }
                waiterCancelled =
                    (*waiter)->cancelled ||
                    streamRuntime->stopRequested.load(std::memory_order_acquire);
                waiterLeadershipLost =
                    waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kLeadershipLost;
                waiterTimedOut = !waiterSignaled && !waiterCancelled;
              }
            }
            unregisterWaiter(runtimeState_.get(), streamRuntime.get(), *waiter);

            if (mergedDequeuedMessage.has_value()) {
              emitDirectSignalTrace(
                  "waiter_woke_with_merged_payload",
                  mergedDequeuedMessage->message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  mergedSignalSourceRequestId,
                  mergedSignalSourcePath);
              *response.mutable_dequeued_message() = *mergedDequeuedMessage;
              finalDequeueStatus = absl::OkStatus();
              emitDirectSignalTrace(
                  "dequeue_return_merged_payload",
                  mergedDequeuedMessage->message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  mergedSignalSourceRequestId,
                  mergedSignalSourcePath);
              break;
            }
            if (waiterSignaled && !waiterCancelled) {
              if (runtimeState_ != nullptr) {
                runtimeState_->stalePopWakeWithoutPayloadCount.fetch_add(
                    1, std::memory_order_relaxed);
              }
              OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                  << "substrate stale-pop candidate: waiter signaled without payload"
                  << " stream_id=" << streamRuntime->streamId
                  << " request_id=" << request.request_id()
                  << " queue_key=" << queueToken
                  << " connection_id=" << secretFingerprint(connectionId);
            }

            if (waiterCancelled) {
              (*waiter)->ownershipState.store(
                  static_cast<uint8_t>(RuntimeState::WaiterOwnershipState::kCancelled),
                  std::memory_order_release);
              OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                  << "substrate dequeue waiter cancelled"
                  << " stream_id=" << streamRuntime->streamId
                  << " request_id=" << request.request_id()
                  << " queue_key=" << queueToken
                  << " connection_id=" << secretFingerprint(connectionId);
              finalDequeueStatus = absl::CancelledError("dequeue waiter cancelled");
              break;
            }
            if (waiterLeadershipLost) {
              finalDequeueStatus = leaderLossStatus();
              break;
            }
            if (waiterTimedOut) {
              if (runtimeState_ != nullptr) {
                runtimeState_->waiterTimeoutCount.fetch_add(
                    1, std::memory_order_relaxed);
              }
              (*waiter)->ownershipState.store(
                  static_cast<uint8_t>(RuntimeState::WaiterOwnershipState::kTimedOut),
                  std::memory_order_release);
              OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                  << "substrate dequeue waiter timed out"
                  << " stream_id=" << streamRuntime->streamId
                  << " request_id=" << request.request_id()
                  << " queue_key=" << queueToken
                  << " connection_id=" << secretFingerprint(connectionId)
                  << " timeout_ms=" << longPollTimeoutMillis;
              finalDequeueStatus =
                  absl::NotFoundError("dequeue long-poll timeout");
              break;
            }
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate dequeue waiter signaled"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " queue_key=" << queueToken
                << " connection_id=" << secretFingerprint(connectionId);
          }

          if (response.outcome_case() != OpNetSubstrateDataPlaneResponse::kDequeuedMessage) {
            setResponseFromStatus(finalDequeueStatus);
          }
          maybeEraseCacheOnNotFound(connectionId, finalDequeueStatus, "dequeue");
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kAck: {
          const absl::Status connectionIdStatus =
              validateConnectionId(request.ack().connection_id());
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          const absl::Status messageIdStatus =
              validateMessageId(request.ack().message_id());
          if (!messageIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), messageIdStatus);
            break;
          }
          const absl::Status status = adapter_->ack(
              request.ack().connection_id(), request.ack().message_id());
          setResponseFromStatus(status);
          maybeEraseCacheOnNotFound(request.ack().connection_id(), status, "ack");
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kExtendAck: {
          const absl::Status connectionIdStatus =
              validateConnectionId(request.extend_ack().connection_id());
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          const absl::Status messageIdStatus =
              validateMessageId(request.extend_ack().message_id());
          if (!messageIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), messageIdStatus);
            break;
          }
          const absl::Status status = adapter_->extendAck(
              request.extend_ack().connection_id(),
              request.extend_ack().message_id());
          setResponseFromStatus(status);
          maybeEraseCacheOnNotFound(
              request.extend_ack().connection_id(), status, "extend_ack");
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kNack: {
          const absl::Status connectionIdStatus =
              validateConnectionId(request.nack().connection_id());
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          const absl::Status messageIdStatus =
              validateMessageId(request.nack().message_id());
          if (!messageIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), messageIdStatus);
            break;
          }
          absl::Status status = absl::UnknownError("nack status not set");
          OpNetSubstrateStateMachineAdapter::OperationImpact nackImpact;
          std::vector<WakeNotifyAttempt> nackNotifyAttempts;
          std::vector<std::string> nackProductionExpectedTokens;
          std::vector<std::string> nackSnapshotAuthoritativeTokens;
          std::vector<std::string> nackCacheNotes;
          const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
              nackOutcome = adapter_->nackWithOutcome(
                  request.nack().connection_id(), request.nack().message_id());
          if (nackOutcome.ok()) {
            status = nackOutcome->status;
            nackImpact = nackOutcome->impact;
          } else {
            status = nackOutcome.status();
          }
          setResponseFromStatus(status);
          maybeEraseCacheOnNotFound(request.nack().connection_id(), status, "nack");
          if (status.ok()) {
            maybeNotifyImpacts(
                nackImpact,
                wakeDiagnosticsEnabled ? &nackNotifyAttempts : nullptr);
          }
          if (wakeDiagnosticsEnabled) {
            const absl::StatusOr<RuntimeState::ConnectionMetadata> cachedMetadata =
                getCachedConnectionMetadata(runtimeState_.get(), request.nack().connection_id());
            nackCacheNotes.push_back(
                cachedMetadata.ok() ? "connection_cache=hit" : "connection_cache=miss");
            if (cachedMetadata.ok() && cachedMetadata->queueKey.has_value()) {
              nackProductionExpectedTokens.push_back(queueKeyToken(*(cachedMetadata->queueKey)));
            }
          }
          if (wakeDiagSnapshotReads) {
            const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
                adapter_->getConnectionBinding(
                    request.nack().connection_id(),
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (binding.ok() &&
                !binding->queue_key().job_id().empty() &&
                !binding->queue_key().queue_id().empty()) {
              nackSnapshotAuthoritativeTokens.push_back(queueKeyToken(binding->queue_key()));
            } else if (!binding.ok()) {
              nackCacheNotes.push_back(absl::StrCat("snapshot_binding=", binding.status()));
            }
          }
          emitWakeDiagnostics(
              "nack",
              nackProductionExpectedTokens,
              impactedTokensFromImpact(nackImpact),
              nackSnapshotAuthoritativeTokens,
              nackNotifyAttempts,
              nackCacheNotes);
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kNackAll: {
          const absl::Status connectionIdStatus =
              validateConnectionId(request.nack_all().connection_id());
          if (!connectionIdStatus.ok()) {
            _setResultFromStatus(response.mutable_result(), connectionIdStatus);
            break;
          }
          absl::Status status = absl::UnknownError("nack_all status not set");
          OpNetSubstrateStateMachineAdapter::OperationImpact nackAllImpact;
          std::vector<WakeNotifyAttempt> nackAllNotifyAttempts;
          std::vector<std::string> nackAllProductionExpectedTokens;
          std::vector<std::string> nackAllSnapshotAuthoritativeTokens;
          std::vector<std::string> nackAllCacheNotes;
          const absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
              nackAllOutcome = adapter_->nackAllWithOutcome(
                  request.nack_all().connection_id());
          if (nackAllOutcome.ok()) {
            status = nackAllOutcome->status;
            nackAllImpact = nackAllOutcome->impact;
          } else {
            status = nackAllOutcome.status();
          }
          setResponseFromStatus(status);
          maybeEraseCacheOnNotFound(request.nack_all().connection_id(), status, "nack_all");
          if (status.ok()) {
            maybeNotifyImpacts(
                nackAllImpact,
                wakeDiagnosticsEnabled ? &nackAllNotifyAttempts : nullptr);
          }
          if (wakeDiagnosticsEnabled) {
            const absl::StatusOr<RuntimeState::ConnectionMetadata> cachedMetadata =
                getCachedConnectionMetadata(
                    runtimeState_.get(), request.nack_all().connection_id());
            nackAllCacheNotes.push_back(
                cachedMetadata.ok() ? "connection_cache=hit" : "connection_cache=miss");
            if (cachedMetadata.ok() && cachedMetadata->queueKey.has_value()) {
              nackAllProductionExpectedTokens.push_back(
                  queueKeyToken(*(cachedMetadata->queueKey)));
            }
          }
          if (wakeDiagSnapshotReads) {
            const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
                adapter_->getConnectionBinding(
                    request.nack_all().connection_id(),
                    OpNetSubstrateStateMachineAdapter::ReadConsistency::kLocal);
            if (binding.ok() &&
                !binding->queue_key().job_id().empty() &&
                !binding->queue_key().queue_id().empty()) {
              nackAllSnapshotAuthoritativeTokens.push_back(
                  queueKeyToken(binding->queue_key()));
            } else if (!binding.ok()) {
              nackAllCacheNotes.push_back(
                  absl::StrCat("snapshot_binding=", binding.status()));
            }
          }
          emitWakeDiagnostics(
              "nack_all",
              nackAllProductionExpectedTokens,
              impactedTokensFromImpact(nackAllImpact),
              nackAllSnapshotAuthoritativeTokens,
              nackAllNotifyAttempts,
              nackAllCacheNotes);
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kCreatePromise: {
          setPromiseOperationResponse(
              adapter_->createPromise(request.create_promise()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kFulfillPromise: {
          setPromiseOperationResponse(
              adapter_->fulfillPromise(request.fulfill_promise()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kFailPromise: {
          setPromiseOperationResponse(
              adapter_->failPromise(request.fail_promise()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kCancelFuture: {
          setPromiseOperationResponse(
              adapter_->cancelFuture(request.cancel_future()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kRetireFuture: {
          setPromiseOperationResponse(
              adapter_->retireFuture(request.retire_future()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kResolvePromiseNode: {
          const absl::StatusOr<state_machine::MultiQueuePromiseResult>
              resolved = adapter_->resolvePromiseNode(
                  request.resolve_promise_node());
          if (!resolved.ok()) {
            setResponseFromStatus(resolved.status());
            break;
          }
          *response.mutable_promise() = *resolved;
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kAwaitFuture: {
          // The read loop sends await requests to their own coroutine.
          _setResultFromStatus(
              response.mutable_result(),
              absl::InternalError("await_future reached the unary path"));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kCreateCall: {
          // Substrate design §15.1: as create_promise, the adapter fills the
          // server time and the limits; the call delivery wakes the callee's
          // consumers through the impact.
          setPromiseOperationResponse(
              adapter_->createCall(request.create_call()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kKvGet: {
          setKvReadResponse(adapter_->kvGet(request.kv_get()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kKvList: {
          setKvReadResponse(adapter_->kvList(request.kv_list()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kKvCreateIfAbsent: {
          setKvWriteResponse(
              adapter_->kvCreateIfAbsent(request.kv_create_if_absent()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kKvCompareAndSet: {
          setKvWriteResponse(
              adapter_->kvCompareAndSet(request.kv_compare_and_set()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kKvDelete: {
          setKvWriteResponse(adapter_->kvDelete(request.kv_delete()));
          break;
        }
        case OpNetSubstrateDataPlaneRequest::kHello:
        case OpNetSubstrateDataPlaneRequest::OPERATION_NOT_SET: {
          _setResultFromStatus(
              response.mutable_result(),
              absl::InvalidArgumentError("data-plane operation is not set"));
          break;
        }
      }

      const auto elapsedMs = std::chrono::duration_cast<std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() - requestStart)
                                 .count();
      const int resultCode =
          response.has_result() ? static_cast<int>(response.result().code()) : -1;
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream request completed"
          << " stream_id=" << streamRuntime->streamId
          << " request_id=" << request.request_id()
          << " operation="
          << dataPlaneOperationName(request.operation_case())
          << " outcome=" << dataPlaneOutcomeName(response.outcome_case())
          << " result_code=" << resultCode
          << " elapsed_ms=" << elapsedMs;
      static_cast<void>(enqueueResponse(std::move(response)));
    };

    const auto requestExecutor =
        folly::getKeepAliveToken(*runtimeState_->requestExecutor);
    const auto completeInFlightRequest = [streamRuntime]() {
      static_cast<void>(
          streamRuntime->inFlightRequests.fetch_sub(
              1, std::memory_order_acq_rel));
      std::lock_guard<std::mutex> lock(streamRuntime->inFlightMutex);
      streamRuntime->inFlightCv.notify_all();
    };
    const auto completeBackgroundTask = [streamRuntime]() {
      static_cast<void>(
          streamRuntime->backgroundTasks.fetch_sub(
              1, std::memory_order_acq_rel));
      std::lock_guard<std::mutex> lock(streamRuntime->inFlightMutex);
      streamRuntime->inFlightCv.notify_all();
    };
    const auto startBackgroundCoroutine =
        [requestExecutor, streamRuntime, completeBackgroundTask](
            folly::coro::Task<void> task) {
          streamRuntime->backgroundTasks.fetch_add(
              1, std::memory_order_acq_rel);
          std::move(task).scheduleOn(requestExecutor).start(
              [completeBackgroundTask](folly::Try<void>&& result) {
                if (result.hasException()) {
                  ABSL_LOG(ERROR)
                      << "substrate background waiter coroutine failed";
                }
                completeBackgroundTask();
              },
              streamRuntime->cancellationSource.getToken());
        };
    const auto startTrackedCoroutine =
        [requestExecutor, streamRuntime, completeInFlightRequest](
            folly::coro::Task<void> task) {
          streamRuntime->inFlightRequests.fetch_add(
              1, std::memory_order_acq_rel);
          std::move(task).scheduleOn(requestExecutor).start(
              [completeInFlightRequest](folly::Try<void>&& result) {
                if (result.hasException()) {
                  ABSL_LOG(ERROR)
                      << "substrate tracked waiter coroutine failed";
                }
                completeInFlightRequest();
              },
              streamRuntime->cancellationSource.getToken());
        };
    const auto co_timeoutWaiter =
        [runtimeState = runtimeState_.get()](
            std::shared_ptr<RuntimeState::WaiterRecord> waiter,
            const std::chrono::milliseconds timeoutDuration)
        -> folly::coro::Task<void> {
      try {
        co_await folly::coro::sleep(
            timeoutDuration,
            runtimeState == nullptr ? nullptr : runtimeState->requestTimekeeper.get());
      } catch (const folly::OperationCancelled&) {
        co_return;
      }
      if (runtimeState == nullptr || waiter == nullptr ||
          !waiter->active.load(std::memory_order_acquire)) {
        co_return;
      }
      {
        std::lock_guard<std::mutex> waiterLock(waiter->mutex);
        if (waiter->signaled || waiter->cancelled ||
            waiter->terminalResponseChosen) {
          co_return;
        }
      }
      if (!transitionWaiterOwnership(
              waiter,
              RuntimeState::WaiterOwnershipState::kUnowned,
              RuntimeState::WaiterOwnershipState::kTimedOut)) {
        co_return;
      }
      runtimeState->waiterTimeoutCount.fetch_add(1, std::memory_order_relaxed);
      waiter->baton.post();
    };
    // These coroutine request handlers must capture raw service/runtime pointers
    // because the synchronous gRPC stream API owns the surrounding lifetime.
    const auto co_processDequeueRequest =
        [this,
         runtimeState = runtimeState_.get(),
         streamRuntime,
         enqueueResponse,
         resolveConnectionMetadataForStream,
         emitDirectSignalTraceForStream,
         nackSpuriousPopForStream,
         startBackgroundCoroutine,
         co_timeoutWaiter](
            OpNetSubstrateDataPlaneRequest request,
            std::string reachableAddressSnapshot) -> folly::coro::Task<void> {
      const auto requestStart = std::chrono::steady_clock::now();
      updateReplicaTagFromReachableAddress(
          runtimeState, reachableAddressSnapshot);
      observeLeaderForTelemetry(runtimeState, adapter_);
      OpNetSubstrateDataPlaneResponse response;
      response.set_request_id(request.request_id());
      const auto setResponseFromStatusForCoroutine =
          [this, &response, &reachableAddressSnapshot](
              const absl::Status& status) {
            if (!maybeSetRedirectOutcome(
                    &response,
                    status,
                    [this, &reachableAddressSnapshot]() {
                      return _resolveLeaderTarget(reachableAddressSnapshot);
                    })) {
              _setResultFromStatus(response.mutable_result(), status);
            }
          };
      const auto maybeEraseCacheOnNotFoundForCoroutine = [](
                                                             const std::string& connectionId,
                                                             const absl::Status& status,
                                                             const absl::string_view opName) {
        (void)connectionId;
        (void)status;
        (void)opName;
      };
      try {
        const std::string connectionId = request.dequeue().connection_id();
        const absl::Status connectionIdStatus =
            validateConnectionId(connectionId);
        if (!connectionIdStatus.ok()) {
          _setResultFromStatus(
              response.mutable_result(), connectionIdStatus);
          static_cast<void>(enqueueResponse(std::move(response)));
          co_return;
        }
        const int32_t longPollTimeoutMillis =
            runtimeState == nullptr ? 30000
                                    : runtimeState->dequeueLongPollTimeoutMillis;
        const auto dequeueDeadline =
            std::chrono::steady_clock::now() +
            std::chrono::milliseconds(std::max(longPollTimeoutMillis, 1));

        absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
            resolveConnectionMetadataForStream(connectionId);
        if (!metadata.ok() &&
            metadata.status().code() != absl::StatusCode::kNotFound) {
          ABSL_VLOG(1)
              << "connection metadata lookup before dequeue failed"
              << " connection_id=" << secretFingerprint(connectionId)
              << " status=" << metadata.status();
        }

        absl::Status finalDequeueStatus =
            absl::UnknownError("dequeue result not set");
        while (!streamRuntime->stopRequested.load(std::memory_order_acquire)) {
          if (!metadata.ok()) {
            metadata = resolveConnectionMetadataForStream(connectionId);
          }
          if (!metadata.ok()) {
            finalDequeueStatus = metadata.status();
            break;
          }
          if (!metadata->queueKey.has_value()) {
            finalDequeueStatus = absl::FailedPreconditionError(absl::StrCat(
                "connection_id is not queue-bound consumer: ",
                secretFingerprint(connectionId)));
            break;
          }

          const std::string queueToken = queueKeyToken(*(metadata->queueKey));
          const absl::StatusOr<std::shared_ptr<RuntimeState::WaiterRecord>>
              waiter = registerWaiter(
                  runtimeState, streamRuntime.get(), queueToken, connectionId);
          if (!waiter.ok()) {
            if (waiter.status().code() ==
                absl::StatusCode::kResourceExhausted) {
              ABSL_LOG(WARNING) << "dequeue waiter registration rejected"
                                << " stream_id=" << streamRuntime->streamId
                                << " queue_key=" << queueToken
                                << " connection_id=" << secretFingerprint(connectionId)
                                << " error=" << waiter.status();
            }
            finalDequeueStatus = waiter.status();
            break;
          }
          static_cast<void>(moveWaiterToQueueKind(
              runtimeState, *waiter, WaiterQueueKind::kUnclaimable));

          const bool waiterOwnsPop =
              tryAcquireWaiterOwnershipForWaiterPath(*waiter);
          absl::StatusOr<state_machine::QueueMessage> dequeueStatus =
              absl::NotFoundError(
                  "dequeue waiter pop ownership not acquired");
          if (waiterOwnsPop) {
            dequeueStatus = adapter_->dequeue(connectionId);
          }
          if (dequeueStatus.ok()) {
            if (!markWaiterCompletedFromWaiterPath(*waiter)) {
              if (waiterOwnershipState(*waiter) ==
                  RuntimeState::WaiterOwnershipState::kLeadershipLost) {
                finalDequeueStatus = leaderLossStatus();
              } else {
                nackSpuriousPopForStream(
                    connectionId,
                    dequeueStatus->message_id(),
                    "dequeue_direct_stale_owner");
                finalDequeueStatus = absl::NotFoundError(
                    "dequeue delivery consumed by stale waiter owner");
              }
              unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
              break;
            }
            std::string droppedMergedMessageId;
            std::string droppedMergedSignalSourceRequestId;
            std::string droppedMergedSignalSourcePath;
            {
              std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
              if ((*waiter)->signaled &&
                  (*waiter)->mergedDequeuedMessageReady) {
                droppedMergedMessageId =
                    (*waiter)->mergedDequeuedMessage.message_id();
                droppedMergedSignalSourceRequestId =
                    (*waiter)
                        ->mergedDequeuedMessageSignalSourceRequestId;
                droppedMergedSignalSourcePath =
                    (*waiter)->mergedDequeuedMessageSignalSourcePath;
              }
              (*waiter)->terminalResponseChosen = true;
            }
            if (!droppedMergedMessageId.empty()) {
              emitDirectSignalTraceForStream(
                  "dequeue_direct_success_dropped_merged_payload",
                  droppedMergedMessageId,
                  (*waiter)->waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  droppedMergedSignalSourceRequestId,
                  droppedMergedSignalSourcePath);
            }
            *response.mutable_dequeued_message() = *dequeueStatus;
            emitDirectSignalTraceForStream(
                "dequeue_direct_success",
                dequeueStatus->message_id(),
                (*waiter)->waiterId,
                queueToken,
                connectionId,
                request.request_id(),
                request.request_id(),
                "dequeue_direct");
            finalDequeueStatus = absl::OkStatus();
            notifyOneWaiterForQueue(runtimeState, queueToken);
            unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
            break;
          }
          if (dequeueStatus.status().code() !=
              absl::StatusCode::kNotFound) {
            finalDequeueStatus = dequeueStatus.status();
            unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
            break;
          }
          finalDequeueStatus = dequeueStatus.status();
          if (waiterHasLostLeadership(runtimeState, *waiter)) {
            finalDequeueStatus = leaderLossStatus();
            unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
            break;
          }
          if (waiterOwnsPop) {
            static_cast<void>(
                releaseWaiterOwnershipFromWaiterPath(*waiter));
            static_cast<void>(moveWaiterToQueueKind(
                runtimeState, *waiter, WaiterQueueKind::kClaimable));
          } else if (
              waiterOwnershipState(*waiter) ==
              RuntimeState::WaiterOwnershipState::kUnowned) {
            static_cast<void>(moveWaiterToQueueKind(
                runtimeState, *waiter, WaiterQueueKind::kClaimable));
          }

          std::optional<state_machine::QueueMessage> mergedDequeuedMessage;
          std::string mergedSignalSourceRequestId;
          std::string mergedSignalSourcePath;
          bool waiterCancelled = false;
          bool waiterLeadershipLost = false;
          bool waiterSignaled = false;
          bool waiterTimedOut = false;
          const uint64_t waiterId = (*waiter)->waiterId;
          const auto now = std::chrono::steady_clock::now();
          if (now >= dequeueDeadline) {
            waiterTimedOut = true;
          } else {
              startBackgroundCoroutine(co_timeoutWaiter(
                  *waiter,
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      dequeueDeadline - now)));
            co_await (*waiter)->baton;
            {
              std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
              waiterSignaled = (*waiter)->signaled;
              if (waiterSignaled &&
                  (*waiter)->mergedDequeuedMessageReady) {
                mergedDequeuedMessage = (*waiter)->mergedDequeuedMessage;
                mergedSignalSourceRequestId =
                    (*waiter)
                        ->mergedDequeuedMessageSignalSourceRequestId;
                mergedSignalSourcePath =
                    (*waiter)->mergedDequeuedMessageSignalSourcePath;
              }
              waiterCancelled =
                  (*waiter)->cancelled ||
                  streamRuntime->stopRequested.load(
                      std::memory_order_acquire);
            }
            waiterLeadershipLost =
                waiterOwnershipState(*waiter) ==
                RuntimeState::WaiterOwnershipState::kLeadershipLost;
            waiterTimedOut =
                waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kTimedOut &&
                !waiterCancelled;
          }
          unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);

          if (mergedDequeuedMessage.has_value()) {
            emitDirectSignalTraceForStream(
                "waiter_woke_with_merged_payload",
                mergedDequeuedMessage->message_id(),
                waiterId,
                queueToken,
                connectionId,
                request.request_id(),
                mergedSignalSourceRequestId,
                mergedSignalSourcePath);
            *response.mutable_dequeued_message() =
                *mergedDequeuedMessage;
            finalDequeueStatus = absl::OkStatus();
            emitDirectSignalTraceForStream(
                "dequeue_return_merged_payload",
                mergedDequeuedMessage->message_id(),
                waiterId,
                queueToken,
                connectionId,
                request.request_id(),
                mergedSignalSourceRequestId,
                mergedSignalSourcePath);
            break;
          }
          if (waiterSignaled && !waiterCancelled) {
            if (runtimeState != nullptr) {
              runtimeState->stalePopWakeWithoutPayloadCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate stale-pop candidate: waiter signaled without payload"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " queue_key=" << queueToken
                << " connection_id=" << secretFingerprint(connectionId);
          }
          if (waiterCancelled) {
            (*waiter)->ownershipState.store(
                static_cast<uint8_t>(
                    RuntimeState::WaiterOwnershipState::kCancelled),
                std::memory_order_release);
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate dequeue waiter cancelled"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " queue_key=" << queueToken
                << " connection_id=" << secretFingerprint(connectionId);
            finalDequeueStatus =
                absl::CancelledError("dequeue waiter cancelled");
            break;
          }
          if (waiterLeadershipLost) {
            finalDequeueStatus = leaderLossStatus();
            break;
          }
          if (waiterTimedOut) {
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate dequeue waiter timed out"
                << " stream_id=" << streamRuntime->streamId
                << " request_id=" << request.request_id()
                << " queue_key=" << queueToken
                << " connection_id=" << secretFingerprint(connectionId)
                << " timeout_ms=" << longPollTimeoutMillis;
            finalDequeueStatus =
                absl::NotFoundError("dequeue long-poll timeout");
            break;
          }
          OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
              << "substrate dequeue waiter signaled"
              << " stream_id=" << streamRuntime->streamId
              << " request_id=" << request.request_id()
              << " queue_key=" << queueToken
              << " connection_id=" << secretFingerprint(connectionId);
        }

        if (response.outcome_case() !=
            OpNetSubstrateDataPlaneResponse::kDequeuedMessage) {
          setResponseFromStatusForCoroutine(finalDequeueStatus);
        }
        maybeEraseCacheOnNotFoundForCoroutine(
            connectionId, finalDequeueStatus, "dequeue");
      } catch (const std::exception& ex) {
        _setResultFromStatus(
            response.mutable_result(),
            absl::InternalError(
                absl::StrCat("dequeue coroutine failure: ", ex.what())));
      } catch (...) {
        _setResultFromStatus(
            response.mutable_result(),
            absl::InternalError("dequeue coroutine failure"));
      }

      const auto elapsedMs = std::chrono::duration_cast<
          std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() -
                                 requestStart)
                                 .count();
      const int resultCode = response.has_result()
          ? static_cast<int>(response.result().code())
          : -1;
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream request completed"
          << " stream_id=" << streamRuntime->streamId
          << " request_id=" << request.request_id()
          << " operation="
          << dataPlaneOperationName(request.operation_case())
          << " outcome=" << dataPlaneOutcomeName(response.outcome_case())
          << " result_code=" << resultCode
          << " elapsed_ms=" << elapsedMs;
      static_cast<void>(enqueueResponse(std::move(response)));
    };
    // AwaitFuture (Promise state design §7): reads the root, and while it is
    // neither terminal nor ready, waits for a wake from the adapter's future
    // waiter registry or for the timeout, then reads again. A leader change
    // during the wait answers ready=false; the caller reads again.
    const auto co_processAwaitFutureRequest =
        [this,
         runtimeState = runtimeState_.get(),
         enqueueResponse,
         startBackgroundCoroutine](
            OpNetSubstrateDataPlaneRequest request,
            std::string reachableAddressSnapshot) -> folly::coro::Task<void> {
      OpNetSubstrateDataPlaneResponse response;
      response.set_request_id(request.request_id());
      const OpNetSubstrateAwaitFutureRequest& awaitRequest =
          request.await_future();
      const uint64_t leaderEpoch = runtimeState == nullptr
          ? 0
          : runtimeState->activeLeaderEpoch.load(std::memory_order_acquire);
      if (leaderEpoch == 0 || !adapter_->isLeader()) {
        if (!maybeSetRedirectOutcome(
                &response,
                absl::UnavailableError("leader required"),
                [this, &reachableAddressSnapshot]() {
                  return _resolveLeaderTarget(reachableAddressSnapshot);
                })) {
          _setResultFromStatus(
              response.mutable_result(),
              absl::UnavailableError("leader required"));
        }
        static_cast<void>(enqueueResponse(std::move(response)));
        co_return;
      }
      struct WaitState {
        std::atomic<bool> timedOut{false};
        folly::coro::Baton baton;
      };
      const auto waitState = std::make_shared<WaitState>();
      const absl::StatusOr<state_machine::PackedUuid> rootId =
          state_machine::PackedUuid::parse(awaitRequest.root_id());
      if (!rootId.ok() || runtimeState == nullptr) {
        _setResultFromStatus(
            response.mutable_result(),
            rootId.ok() ? absl::FailedPreconditionError("runtime state missing")
                        : absl::InvalidArgumentError(absl::StrCat(
                              "root_id is not a UUID: ", awaitRequest.root_id())));
        static_cast<void>(enqueueResponse(std::move(response)));
        co_return;
      }
      // Substrate design §15.2: the awaiting delivery is both fields or
      // neither, and its connection is a connection ID, never a token.
      if (awaitRequest.awaiting_connection_id().empty() !=
          awaitRequest.awaiting_message_id().empty()) {
        _setResultFromStatus(
            response.mutable_result(),
            absl::InvalidArgumentError(
                "awaiting_connection_id and awaiting_message_id must be set "
                "together"));
        static_cast<void>(enqueueResponse(std::move(response)));
        co_return;
      }
      if (!awaitRequest.awaiting_connection_id().empty()) {
        const absl::Status awaitingConnectionIdStatus =
            validateConnectionId(awaitRequest.awaiting_connection_id());
        if (!awaitingConnectionIdStatus.ok()) {
          _setResultFromStatus(
              response.mutable_result(),
              absl::InvalidArgumentError(
                  "awaiting_connection_id must be a valid UUID"));
          static_cast<void>(enqueueResponse(std::move(response)));
          co_return;
        }
        const absl::Status awaitingMessageIdStatus =
            validateMessageId(awaitRequest.awaiting_message_id());
        if (!awaitingMessageIdStatus.ok()) {
          _setResultFromStatus(
              response.mutable_result(),
              absl::InvalidArgumentError(
                  "awaiting_message_id must be a valid UUID"));
          static_cast<void>(enqueueResponse(std::move(response)));
          co_return;
        }
      }
      // Registered before the first read, so a wake between that read and
      // the wait is not lost.
      const auto waiter = std::make_shared<FutureWaiter>();
      waiter->leaderEpochAtRegistration = leaderEpoch;
      waiter->awaitingConnectionId = awaitRequest.awaiting_connection_id();
      waiter->awaitingMessageId = awaitRequest.awaiting_message_id();
      waiter->wake = [weakState = std::weak_ptr<WaitState>(waitState)]() {
        if (const std::shared_ptr<WaitState> state = weakState.lock()) {
          state->baton.post();
        }
      };
      addFutureWaiter(runtimeState, *rootId, waiter);
      const auto timeout = std::chrono::milliseconds(
          std::max<int64_t>(awaitRequest.timeout_millis(), 0));
      startBackgroundCoroutine(
          [](std::shared_ptr<WaitState> state,
             std::chrono::milliseconds sleepFor,
             folly::Timekeeper* timekeeper) -> folly::coro::Task<void> {
            try {
              co_await folly::coro::sleep(sleepFor, timekeeper);
            } catch (const folly::OperationCancelled&) {
              // The stream is closing; wake the waiting request so it ends.
            }
            state->timedOut.store(true, std::memory_order_release);
            state->baton.post();
          }(waitState,
            timeout,
            runtimeState == nullptr ? nullptr
                                    : runtimeState->requestTimekeeper.get()));
      while (true) {
        // A step-down empties the registry, so after any leader change this
        // waiter would get no more wakes, even if this replica leads again.
        if (runtimeState->activeLeaderEpoch.load(std::memory_order_acquire) !=
            waiter->leaderEpochAtRegistration) {
          response.mutable_promise()->set_root_id(awaitRequest.root_id());
          response.mutable_promise()->set_ready(false);
          break;
        }
        waitState->baton.reset();
        const bool timedOut = waitState->timedOut.load(std::memory_order_acquire);
        const absl::StatusOr<state_machine::MultiQueuePromiseResult> read =
            adapter_->readFuture(
                awaitRequest.connection_id(), awaitRequest.root_id());
        if (!read.ok()) {
          _setResultFromStatus(response.mutable_result(), read.status());
          break;
        }
        if (read->ready() || read->obsolete() || timedOut) {
          *response.mutable_promise() = *read;
          break;
        }
        co_await waitState->baton;
        const folly::CancellationToken& token =
            co_await folly::coro::co_current_cancellation_token;
        if (token.isCancellationRequested()) {
          removeFutureWaiter(runtimeState, *rootId, waiter);
          co_return;
        }
      }
      removeFutureWaiter(runtimeState, *rootId, waiter);
      ABSL_VLOG(1) << "substrate await_future completed request_id="
                   << request.request_id()
                   << " root_id=" << awaitRequest.root_id()
                   << " outcome=" << dataPlaneOutcomeName(response.outcome_case())
                   << " ready="
                   << (response.has_promise() && response.promise().ready());
      static_cast<void>(enqueueResponse(std::move(response)));
    };
    const auto co_processGatherRequest =
        [this,
         runtimeState = runtimeState_.get(),
         streamRuntime,
         enqueueResponse,
         resolveConnectionMetadataForStream,
         emitDirectSignalTraceForStream,
         nackSpuriousPopForStream,
         startBackgroundCoroutine,
         co_timeoutWaiter](
            OpNetSubstrateDataPlaneRequest request,
            std::string reachableAddressSnapshot) -> folly::coro::Task<void> {
      const auto requestStart = std::chrono::steady_clock::now();
      updateReplicaTagFromReachableAddress(
          runtimeState, reachableAddressSnapshot);
      observeLeaderForTelemetry(runtimeState, adapter_);
      OpNetSubstrateDataPlaneResponse response;
      response.set_request_id(request.request_id());
      const auto setResponseFromStatusForCoroutine =
          [this, &response, &reachableAddressSnapshot](
              const absl::Status& status) {
            if (!maybeSetRedirectOutcome(
                    &response,
                    status,
                    [this, &reachableAddressSnapshot]() {
                      return _resolveLeaderTarget(reachableAddressSnapshot);
                    })) {
              _setResultFromStatus(response.mutable_result(), status);
            }
          };
      try {
        if (runtimeState != nullptr) {
          runtimeState->gatherRequestCount.fetch_add(
              1, std::memory_order_relaxed);
        }
        const auto gatherStartTime = std::chrono::steady_clock::now();
        const std::string connectionId = request.gather().connection_id();
        if (connectionId.empty()) {
          _setResultFromStatus(
              response.mutable_result(),
              absl::InvalidArgumentError(
                  "connection_id must not be empty"));
          response.mutable_result()->set_validation_error_code(
              OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
        } else {
          const int32_t longPollTimeoutMillis =
              runtimeState == nullptr ? 30000
                                      : runtimeState->dequeueLongPollTimeoutMillis;
          const auto gatherDeadline =
              std::chrono::steady_clock::now() +
              std::chrono::milliseconds(std::max(longPollTimeoutMillis, 1));
          absl::Status finalGatherStatus =
              absl::UnknownError("gather result not set");

          while (!streamRuntime->stopRequested.load(
              std::memory_order_acquire)) {
            if (runtimeState == nullptr) {
              finalGatherStatus = absl::FailedPreconditionError(
                  "runtime state unavailable");
              break;
            }

            absl::StatusOr<RuntimeState::ConnectionMetadata> metadata =
                resolveConnectionMetadataForStream(connectionId);
            if (!metadata.ok()) {
              finalGatherStatus = metadata.status();
              break;
            }
            if (!metadata->queueKey.has_value()) {
              finalGatherStatus = absl::FailedPreconditionError(absl::StrCat(
                  "gather connection_id is not queue-bound: ",
                  secretFingerprint(connectionId)));
              break;
            }

            const std::string queueToken =
                queueKeyToken(*(metadata->queueKey));
            const absl::StatusOr<std::shared_ptr<RuntimeState::WaiterRecord>>
                waiter = registerWaiter(
                    runtimeState, streamRuntime.get(), queueToken, connectionId);
            if (!waiter.ok()) {
              finalGatherStatus = waiter.status();
              break;
            }
            static_cast<void>(moveWaiterToQueueKind(
                runtimeState, *waiter, WaiterQueueKind::kUnclaimable));

            const bool waiterOwnsPop =
                tryAcquireWaiterOwnershipForWaiterPath(*waiter);
            absl::StatusOr<OpNetSubstrateGatherDelivery> gatherStatus =
                absl::NotFoundError(
                    "gather waiter pop ownership not acquired");
            if (waiterOwnsPop) {
              gatherStatus = adapter_->gather(connectionId);
            }
            if (gatherStatus.ok()) {
              if (!markWaiterCompletedFromWaiterPath(*waiter)) {
                if (waiterOwnershipState(*waiter) ==
                    RuntimeState::WaiterOwnershipState::kLeadershipLost) {
                  finalGatherStatus = leaderLossStatus();
                } else {
                  nackSpuriousPopForStream(
                      (*waiter)->consumerConnectionId,
                      gatherStatus->gather_message_id(),
                      "gather_direct_stale_owner");
                  finalGatherStatus = absl::NotFoundError(
                      "gather delivery consumed by stale waiter owner");
                }
                unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
                break;
              }
              std::string droppedMergedGatherMessageId;
              std::string droppedMergedGatherSignalSourceRequestId;
              std::string droppedMergedGatherSignalSourcePath;
              {
                std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
                if ((*waiter)->signaled &&
                    (*waiter)->mergedGatherDeliveryReady) {
                  droppedMergedGatherMessageId =
                      (*waiter)->mergedGatherDelivery.gather_message_id();
                  droppedMergedGatherSignalSourceRequestId =
                      (*waiter)
                          ->mergedGatherDeliverySignalSourceRequestId;
                  droppedMergedGatherSignalSourcePath =
                      (*waiter)->mergedGatherDeliverySignalSourcePath;
                }
                (*waiter)->terminalResponseChosen = true;
              }
              if (!droppedMergedGatherMessageId.empty()) {
                emitDirectSignalTraceForStream(
                    "gather_direct_success_dropped_merged_delivery",
                    droppedMergedGatherMessageId,
                    (*waiter)->waiterId,
                    queueToken,
                    connectionId,
                    request.request_id(),
                    droppedMergedGatherSignalSourceRequestId,
                    droppedMergedGatherSignalSourcePath);
              }
              *response.mutable_gather_delivery() = *gatherStatus;
              emitDirectSignalTraceForStream(
                  "gather_direct_success",
                  gatherStatus->gather_message_id(),
                  (*waiter)->waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  request.request_id(),
                  "gather_direct");
              finalGatherStatus = absl::OkStatus();
              unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
              break;
            }
            if (gatherStatus.status().code() !=
                    absl::StatusCode::kNotFound ||
                std::chrono::steady_clock::now() >= gatherDeadline) {
              finalGatherStatus = gatherStatus.status();
              unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
              break;
            }
            if (waiterHasLostLeadership(runtimeState, *waiter)) {
              finalGatherStatus = leaderLossStatus();
              unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
              break;
            }
            if (waiterOwnsPop) {
              static_cast<void>(
                  releaseWaiterOwnershipFromWaiterPath(*waiter));
              static_cast<void>(moveWaiterToQueueKind(
                  runtimeState, *waiter, WaiterQueueKind::kClaimable));
            } else if (
                waiterOwnershipState(*waiter) ==
                RuntimeState::WaiterOwnershipState::kUnowned) {
              static_cast<void>(moveWaiterToQueueKind(
                  runtimeState, *waiter, WaiterQueueKind::kClaimable));
            }

            std::optional<OpNetSubstrateGatherDelivery> mergedGatherDelivery;
            std::string mergedGatherSignalSourceRequestId;
            std::string mergedGatherSignalSourcePath;
            bool waiterCancelled = false;
            bool waiterLeadershipLost = false;
            bool waiterTimedOut = false;
            const uint64_t waiterId = (*waiter)->waiterId;
            const auto now = std::chrono::steady_clock::now();
            if (now >= gatherDeadline) {
              waiterTimedOut = true;
            } else {
              startBackgroundCoroutine(co_timeoutWaiter(
                  *waiter,
                  std::chrono::duration_cast<std::chrono::milliseconds>(
                      gatherDeadline - now)));
              co_await (*waiter)->baton;
              {
                std::lock_guard<std::mutex> waiterLock((*waiter)->mutex);
                waiterCancelled =
                    (*waiter)->cancelled ||
                    streamRuntime->stopRequested.load(
                        std::memory_order_acquire);
                if ((*waiter)->signaled &&
                    (*waiter)->mergedGatherDeliveryReady) {
                  mergedGatherDelivery =
                      (*waiter)->mergedGatherDelivery;
                  mergedGatherSignalSourceRequestId =
                      (*waiter)
                          ->mergedGatherDeliverySignalSourceRequestId;
                  mergedGatherSignalSourcePath =
                      (*waiter)->mergedGatherDeliverySignalSourcePath;
                }
              }
              waiterLeadershipLost =
                  waiterOwnershipState(*waiter) ==
                  RuntimeState::WaiterOwnershipState::kLeadershipLost;
              waiterTimedOut =
                  waiterOwnershipState(*waiter) ==
                      RuntimeState::WaiterOwnershipState::kTimedOut &&
                  !waiterCancelled;
            }
            unregisterWaiter(runtimeState, streamRuntime.get(), *waiter);
            if (mergedGatherDelivery.has_value()) {
              emitDirectSignalTraceForStream(
                  "waiter_woke_with_merged_gather_delivery",
                  mergedGatherDelivery->gather_message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  mergedGatherSignalSourceRequestId,
                  mergedGatherSignalSourcePath);
              *response.mutable_gather_delivery() = *mergedGatherDelivery;
              finalGatherStatus = absl::OkStatus();
              emitDirectSignalTraceForStream(
                  "gather_return_merged_delivery",
                  mergedGatherDelivery->gather_message_id(),
                  waiterId,
                  queueToken,
                  connectionId,
                  request.request_id(),
                  mergedGatherSignalSourceRequestId,
                  mergedGatherSignalSourcePath);
              break;
            }
            if (waiterCancelled) {
              (*waiter)->ownershipState.store(
                  static_cast<uint8_t>(
                      RuntimeState::WaiterOwnershipState::kCancelled),
                  std::memory_order_release);
              finalGatherStatus =
                  absl::CancelledError("gather waiter cancelled");
              break;
            }
            if (waiterLeadershipLost) {
              finalGatherStatus = leaderLossStatus();
              break;
            }
            if (waiterTimedOut) {
              finalGatherStatus = absl::NotFoundError(
                  "gather delivery not ready before timeout");
              break;
            }
          }

          const uint64_t gatherWaitMicros = static_cast<uint64_t>(
              std::chrono::duration_cast<std::chrono::microseconds>(
                  std::chrono::steady_clock::now() - gatherStartTime)
                  .count());
          if (runtimeState != nullptr) {
            runtimeState->gatherWaitMicrosTotal.fetch_add(
                gatherWaitMicros, std::memory_order_relaxed);
            runtimeState->gatherWaitSampleCount.fetch_add(
                1, std::memory_order_relaxed);
          }

          if (!finalGatherStatus.ok()) {
            setResponseFromStatusForCoroutine(finalGatherStatus);
            if (finalGatherStatus.code() ==
                absl::StatusCode::kFailedPrecondition) {
              response.mutable_result()->set_validation_error_code(
                  OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
            } else if (finalGatherStatus.code() ==
                absl::StatusCode::kInvalidArgument) {
              response.mutable_result()->set_validation_error_code(
                  OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
            } else if (
                finalGatherStatus.code() == absl::StatusCode::kNotFound &&
                runtimeState != nullptr) {
              runtimeState->gatherNotReadyTimeoutCount.fetch_add(
                  1, std::memory_order_relaxed);
            }
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate gather not ready connection_id="
                << secretFingerprint(connectionId)
                << " request_id=" << request.request_id()
                << " wait_micros=" << gatherWaitMicros
                << " status=" << finalGatherStatus;
          } else {
            if (runtimeState != nullptr) {
              runtimeState->gatherDeliveryCount.fetch_add(
                  1, std::memory_order_relaxed);
              runtimeState->gathererTicketFulfilledCount.fetch_add(
                  static_cast<uint64_t>(
                      1 + response.gather_delivery().subport_messages_size()),
                  std::memory_order_relaxed);
            }
            const std::string masterTraceId =
                response.gather_delivery().master_message_context()
                        .has_trace_id()
                    ? response.gather_delivery()
                          .master_message_context()
                          .trace_id()
                    : response.gather_delivery()
                          .master_message_context()
                          .message_id();
            OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
                << "substrate gather delivered connection_id="
                << secretFingerprint(connectionId)
                << " request_id=" << request.request_id()
                << " gather_message_id="
                << response.gather_delivery().gather_message_id()
                << " master_trace_id=" << masterTraceId
                << " subport_count="
                << response.gather_delivery().subport_messages_size()
                << " wait_micros=" << gatherWaitMicros;
          }
        }
      } catch (const std::exception& ex) {
        _setResultFromStatus(
            response.mutable_result(),
            absl::InternalError(
                absl::StrCat("gather coroutine failure: ", ex.what())));
      } catch (...) {
        _setResultFromStatus(
            response.mutable_result(),
            absl::InternalError("gather coroutine failure"));
      }

      const auto elapsedMs = std::chrono::duration_cast<
          std::chrono::milliseconds>(
                                 std::chrono::steady_clock::now() -
                                 requestStart)
                                 .count();
      const int resultCode = response.has_result()
          ? static_cast<int>(response.result().code())
          : -1;
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream request completed"
          << " stream_id=" << streamRuntime->streamId
          << " request_id=" << request.request_id()
          << " operation="
          << dataPlaneOperationName(request.operation_case())
          << " outcome=" << dataPlaneOutcomeName(response.outcome_case())
          << " result_code=" << resultCode
          << " elapsed_ms=" << elapsedMs;
      static_cast<void>(enqueueResponse(std::move(response)));
    };

    ::grpc::Status streamTerminalStatus = ::grpc::Status::OK;
    OpNetSubstrateDataPlaneRequest request;
    while (!streamRuntime->stopRequested.load(std::memory_order_acquire) &&
           stream->Read(&request)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream request received"
          << " stream_id=" << streamRuntime->streamId
          << " request_id=" << request.request_id()
          << " operation=" << dataPlaneOperationName(request.operation_case());
      if (request.operation_case() == OpNetSubstrateDataPlaneRequest::kHello) {
        const ::grpc::Status reachableAddressStatus = validateReachableAddress(
            request.hello().reachable_address(), &canonicalReachableAddress);
        if (!reachableAddressStatus.ok()) {
          OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
              << "substrate DataPlaneStream repeated hello validation failed"
              << " stream_id=" << streamRuntime->streamId
              << " request_id=" << request.request_id()
              << " status_code=" << reachableAddressStatus.error_code()
              << " status_message=" << reachableAddressStatus.error_message();
          streamTerminalStatus = reachableAddressStatus;
          session.requestStop();
          break;
        }
        OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
            << "substrate DataPlaneStream repeated hello accepted"
            << " stream_id=" << streamRuntime->streamId
            << " request_id=" << request.request_id()
            << " reachable_address=" << canonicalReachableAddress;
      }

      if (request.operation_case() == OpNetSubstrateDataPlaneRequest::kHello) {
        OpNetSubstrateDataPlaneResponse helloResponse;
        helloResponse.set_request_id(request.request_id());
        helloResponse.mutable_hello();
        static_cast<void>(enqueueResponse(std::move(helloResponse)));
        continue;
      }

      const std::string reachableAddressSnapshot = canonicalReachableAddress;
      // Substrate design §7, the read invariant: only a leader that has
      // applied its term's first entry serves a data-plane request. A
      // follower redirects; a new leader still applying earlier-term entries
      // answers Unavailable, which the client retries. Checked once here for
      // every request, before the dequeue, gather and await coroutines fork;
      // the reads that answer with data then pass the adapter's read barrier.
      if (const absl::Status leaderStatus = adapter_->ensureLeaderForRequest();
          !leaderStatus.ok()) {
        OpNetSubstrateDataPlaneResponse refusal;
        refusal.set_request_id(request.request_id());
        if (!maybeSetRedirectOutcome(
                &refusal,
                leaderStatus,
                [this, &reachableAddressSnapshot]() {
                  return _resolveLeaderTarget(reachableAddressSnapshot);
                })) {
          _setResultFromStatus(refusal.mutable_result(), leaderStatus);
        }
        static_cast<void>(enqueueResponse(std::move(refusal)));
        continue;
      }
      if (request.operation_case() ==
          OpNetSubstrateDataPlaneRequest::kDequeue) {
        startTrackedCoroutine(
            co_processDequeueRequest(request, reachableAddressSnapshot));
        continue;
      }
      if (request.operation_case() ==
          OpNetSubstrateDataPlaneRequest::kGather) {
        startTrackedCoroutine(
            co_processGatherRequest(request, reachableAddressSnapshot));
        continue;
      }
      if (request.operation_case() ==
          OpNetSubstrateDataPlaneRequest::kAwaitFuture) {
        startTrackedCoroutine(
            co_processAwaitFutureRequest(request, reachableAddressSnapshot));
        continue;
      }
      streamRuntime->inFlightRequests.fetch_add(1, std::memory_order_acq_rel);
      try {
        runtimeState_->requestExecutor->add(
            [processRequest, request, reachableAddressSnapshot, streamRuntime]() {
              const auto completeRequest = [&streamRuntime]() {
                static_cast<void>(
                    streamRuntime->inFlightRequests.fetch_sub(
                        1, std::memory_order_acq_rel));
                std::lock_guard<std::mutex> lock(streamRuntime->inFlightMutex);
                streamRuntime->inFlightCv.notify_all();
              };
              try {
                processRequest(request, reachableAddressSnapshot);
              } catch (...) {
                completeRequest();
                throw;
              }
              completeRequest();
            });
      } catch (...) {
        static_cast<void>(
            streamRuntime->inFlightRequests.fetch_sub(
                1, std::memory_order_acq_rel));
        std::lock_guard<std::mutex> lock(streamRuntime->inFlightMutex);
        streamRuntime->inFlightCv.notify_all();
        throw;
      }
    }
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate DataPlaneStream read loop exited"
        << " stream_id=" << streamRuntime->streamId
        << " hello_completed=true"
        << " stop_requested="
        << streamRuntime->stopRequested.load(std::memory_order_acquire);

    if (!streamRuntime->stopRequested.load(std::memory_order_acquire)) {
      if (context != nullptr && context->IsCancelled()) {
        session.requestStop();
      }
    }
    const bool abortiveClose =
        streamRuntime->stopRequested.load(std::memory_order_acquire) ||
        !streamTerminalStatus.ok();
    if (streamRuntime->stopRequested.load(std::memory_order_acquire)) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream cancelling waiters"
          << " stream_id=" << streamRuntime->streamId;
    }
    if (abortiveClose) {
      session.close();
    } else {
      session.finishGracefully();
    }

    if (!streamTerminalStatus.ok()) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream returning terminal status"
          << " stream_id=" << streamRuntime->streamId
          << " status_code=" << streamTerminalStatus.error_code()
          << " status_message=" << streamTerminalStatus.error_message();
      return streamTerminalStatus;
    }
    if (session.writerFailed()) {
      OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
          << "substrate DataPlaneStream returning unavailable: writer failed"
          << " stream_id=" << streamRuntime->streamId;
      return ::grpc::Status(
          ::grpc::StatusCode::UNAVAILABLE,
          "failed writing data-plane response to stream");
    }
    OPNET_SUBSTRATE_CONDITIONAL_LOG(INFO, true)
        << "substrate DataPlaneStream closed cleanly stream_id="
        << streamRuntime->streamId
        << " stale_pop_signal_inactive_count="
        << runtimeState_->stalePopSignalInactiveCount.load(
               std::memory_order_relaxed)
        << " stale_pop_wake_without_payload_count="
        << runtimeState_->stalePopWakeWithoutPayloadCount.load(
               std::memory_order_relaxed);
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate DataPlaneStream exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate DataPlaneStream exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate DataPlaneStream threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate DataPlaneStream threw non-std exception");
  }
}

absl::Status OpNetSubstrateNodeGrpcService::_checkNodeBindToken(
    const std::string& jobId,
    const std::string& nodeId,
    const std::string& presentedToken) const {
  // The ids are validated before any log line, so a request cannot write an
  // arbitrary value (a huge or multi-line string) into the log, and the
  // refusal lines carry only their fingerprints: a UUID-shaped id may be a
  // connection ID put in the wrong field. The refusal does not echo them.
  if (!state_machine::isValidUuid(jobId) || !state_machine::isValidUuid(nodeId)) {
    ABSL_LOG(WARNING) << "substrate bind refused: job_id or node_id is not a "
                         "valid UUID";
    return absl::InvalidArgumentError(
        "job_id and node_id must be valid UUIDs");
  }
  // A missing or malformed token is refused without deriving anything; a
  // connection ID presented as a token is malformed (K1's validator).
  if (!validateNodeBindToken(presentedToken).ok()) {
    ABSL_LOG(WARNING) << "substrate bind refused: no valid node bind token"
                      << " job_fp=" << secretFingerprint(jobId)
                      << " node_fp=" << secretFingerprint(nodeId)
                      << " token_present=" << !presentedToken.empty();
    return absl::PermissionDeniedError(
        "a bind requires the node's node_bind_token");
  }
  // Leader-routed: a follower answers Unavailable, which the caller turns
  // into a redirect. A malformed job or node id is InvalidArgument.
  absl::StatusOr<std::string> expectedToken =
      adapter_->deriveNodeBindToken(jobId, nodeId);
  if (!expectedToken.ok()) {
    if (expectedToken.status().code() == absl::StatusCode::kNotFound) {
      // No token authorizes a bind in a job that does not exist.
      ABSL_LOG(WARNING) << "substrate bind refused: unknown job"
                        << " job_fp=" << secretFingerprint(jobId)
                        << " node_fp=" << secretFingerprint(nodeId)
                        << " token_fingerprint="
                        << secretFingerprint(presentedToken);
      return absl::PermissionDeniedError(
          "node_bind_token does not authorize binds for this node");
    }
    return expectedToken.status();
  }
  const ScopedSecretWipe expectedTokenWipe(&*expectedToken);
  if (!constantTimeEquals(*expectedToken, presentedToken)) {
    // The local key may be stale: a job id can be deleted and created again
    // with a new key, and this replica may not have applied that yet. A
    // refusal is final for the client, so it is answered from the committed
    // key, after the read barrier (substrate design §7).
    absl::StatusOr<std::string> committedToken =
        adapter_->deriveCommittedNodeBindToken(jobId, nodeId);
    if (!committedToken.ok() &&
        committedToken.status().code() != absl::StatusCode::kNotFound) {
      return committedToken.status();
    }
    if (committedToken.ok()) {
      const ScopedSecretWipe committedTokenWipe(&*committedToken);
      if (constantTimeEquals(*committedToken, presentedToken)) {
        return absl::OkStatus();
      }
    }
    ABSL_LOG(WARNING) << "substrate bind refused: wrong node bind token"
                      << " job_fp=" << secretFingerprint(jobId)
                      << " node_fp=" << secretFingerprint(nodeId)
                      << " token_fingerprint="
                      << secretFingerprint(presentedToken);
    return absl::PermissionDeniedError(
        "node_bind_token does not authorize binds for this node");
  }
  return absl::OkStatus();
}

void OpNetSubstrateNodeGrpcService::_setResultFromStatus(
    OpNetSubstrateResult* result,
    const absl::Status& status) const {
  if (result == nullptr) {
    return;
  }
  result->set_code(resultCodeFromStatusCode(status.code()));
  if (status.ok()) {
    result->set_message("ok");
    return;
  }
  result->set_message(std::string(status.message()));
}

absl::StatusOr<std::shared_ptr<const std::unordered_map<std::string, std::string>>>
OpNetSubstrateNodeGrpcService::_selectLeaderTargetsForReachableAddress(
    const std::string& reachableAddress) const {
  if (reachableAddress.empty()) {
    return absl::InvalidArgumentError("reachable_address must be provided");
  }
  if (redirectGroup1LeaderTargets_ == nullptr ||
      redirectGroup1ReachableAddressHints_ == nullptr ||
      redirectGroup2LeaderTargets_ == nullptr ||
      redirectGroup2ReachableAddressHints_ == nullptr ||
      redirectGroup3LeaderTargets_ == nullptr ||
      redirectGroup3ReachableAddressHints_ == nullptr) {
    return absl::FailedPreconditionError("leader target views must be provided");
  }
  const bool inRedirectGroup1 = reachableAddressMatchesHints(
      reachableAddress, *redirectGroup1ReachableAddressHints_);
  const bool inRedirectGroup2 = reachableAddressMatchesHints(
      reachableAddress, *redirectGroup2ReachableAddressHints_);
  const bool inRedirectGroup3 = reachableAddressMatchesHints(
      reachableAddress, *redirectGroup3ReachableAddressHints_);
  if (!inRedirectGroup1 && !inRedirectGroup2 && !inRedirectGroup3) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "reachable_address is not recognized by any redirect view: ",
            reachableAddress));
  }
  const int matchedRedirectGroups = static_cast<int>(inRedirectGroup1) +
                                    static_cast<int>(inRedirectGroup2) +
                                    static_cast<int>(inRedirectGroup3);
  if (matchedRedirectGroups > 1) {
    ABSL_LOG(WARNING)
        << "reachable_address matched multiple redirect views; "
        << "defaulting to lowest-index view reachable_address="
        << reachableAddress << " matched_groups="
        << (inRedirectGroup1 ? "1" : "")
        << (inRedirectGroup2 ? "2" : "")
        << (inRedirectGroup3 ? "3" : "");
  }
  if (inRedirectGroup1) {
    return redirectGroup1LeaderTargets_;
  }
  if (inRedirectGroup2) {
    return redirectGroup2LeaderTargets_;
  }
  return redirectGroup3LeaderTargets_;
}

absl::StatusOr<std::string>
OpNetSubstrateNodeGrpcService::_resolveLeaderTarget(
    const std::string& reachableAddress) const {
  if (adapter_ == nullptr) {
    return absl::FailedPreconditionError("adapter must be provided");
  }
  const absl::StatusOr<std::shared_ptr<const std::unordered_map<std::string, std::string>>>
      selectedTargets = _selectLeaderTargetsForReachableAddress(reachableAddress);
  if (!selectedTargets.ok()) {
    return selectedTargets.status();
  }
  const absl::StatusOr<std::string> leaderAddress = adapter_->currentLeaderAddress();
  if (!leaderAddress.ok()) {
    return leaderAddress.status();
  }
  return resolveLeaderTargetFromSelectedTargets(*leaderAddress, **selectedTargets);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
