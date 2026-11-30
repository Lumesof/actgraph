#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"

#include <arpa/inet.h>
#include <exception>
#include <netdb.h>
#include <sys/socket.h>
#include <cstring>
#include <unordered_map>
#include <unordered_set>
#include <utility>
#include <vector>

#include <grpcpp/grpcpp.h>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"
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

absl::Status validateJobId(const absl::string_view jobId) {
  return state_machine::validateUuidField("job_id", jobId);
}

absl::Status validateQueueKey(const state_machine::MultiQueueQueueKey& queueKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("queue_key.job_id", queueKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField("queue_key.queue_id", queueKey.queue_id());
}

absl::Status validateScattererKey(
    const state_machine::MultiQueueScattererKey& scattererKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("scatterer_key.job_id", scattererKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField(
      "scatterer_key.scatterer_id", scattererKey.scatterer_id());
}

absl::Status validateGathererKey(
    const state_machine::MultiQueueGathererKey& gathererKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("gatherer_key.job_id", gathererKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField(
      "gatherer_key.gatherer_id", gathererKey.gatherer_id());
}

absl::Status validateScatterSubportBindings(
    const google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>& subportBindings) {
  std::unordered_set<std::string> seenSubportNames;
  for (const state_machine::MultiQueueScatterSubportBinding& subportBinding :
       subportBindings) {
    if (subportBinding.subport_name().empty()) {
      return absl::InvalidArgumentError("subport_name must not be empty");
    }
    if (!seenSubportNames.insert(subportBinding.subport_name()).second) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "duplicate subport_name in scatterer bindings: ",
              subportBinding.subport_name()));
    }
    if (subportBinding.child_link_ref().empty()) {
      return absl::InvalidArgumentError("child_link_ref must not be empty");
    }
  }
  return absl::OkStatus();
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

}  // namespace

OpNetSubstrateManagerGrpcService::OpNetSubstrateManagerGrpcService(
    OpNetSubstrateStateMachineAdapter* adapter)
    : adapter_(adapter),
      redirectGroup1LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup1ReachableAddressHints_(makeEmptyReachableAddressHints()),
      redirectGroup2LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup2ReachableAddressHints_(makeEmptyReachableAddressHints()),
      redirectGroup3LeaderTargets_(makeEmptyLeaderTargets()),
      redirectGroup3ReachableAddressHints_(makeEmptyReachableAddressHints()) {}

OpNetSubstrateManagerGrpcService::OpNetSubstrateManagerGrpcService(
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
              leaderTargets == nullptr ? makeEmptyLeaderTargets() : leaderTargets)) {}

OpNetSubstrateManagerGrpcService::OpNetSubstrateManagerGrpcService(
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
      redirectGroup3ReachableAddressHints_(makeEmptyReachableAddressHints()) {}

OpNetSubstrateManagerGrpcService::OpNetSubstrateManagerGrpcService(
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
              redirectGroup3LeaderTargets_)) {}

template <typename ResponseT>
bool OpNetSubstrateManagerGrpcService::_refuseUnlessLeader(
    ResponseT* response,
    const std::string& canonicalReachableAddress) const {
  const absl::Status leaderStatus = adapter_->ensureLeaderForRequest();
  if (leaderStatus.ok()) {
    return false;
  }
  if (!maybeSetRedirectOutcome(
          response,
          leaderStatus,
          [this, &canonicalReachableAddress]() {
            return _resolveLeaderTarget(canonicalReachableAddress);
          })) {
    _setResultFromStatus(response->mutable_result(), leaderStatus);
  }
  return true;
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreateJobId(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreateJobIdRequest* request,
    OpNetSubstrateCreateJobIdResponse* response) {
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

    const absl::Status jobIdStatus = validateJobId(request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status = adapter_->createJobId(request->job_id());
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
    ABSL_LOG(ERROR) << "substrate CreateJobId exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreateJobId exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreateJobId threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreateJobId threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::DeleteJobId(
    ::grpc::ServerContext* context,
    const OpNetSubstrateDeleteJobIdRequest* request,
    OpNetSubstrateDeleteJobIdResponse* response) {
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

    const absl::Status jobIdStatus = validateJobId(request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status =
        adapter_->deleteJobId(request->job_id(), request->cascade());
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
    ABSL_LOG(ERROR) << "substrate DeleteJobId exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate DeleteJobId exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate DeleteJobId threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate DeleteJobId threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreateNodeId(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreateNodeIdRequest* request,
    OpNetSubstrateCreateNodeIdResponse* response) {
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

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status jobIdStatus = validateJobId(request->job_id());
    if (!jobIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), jobIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status =
        adapter_->createNodeId(request->node_id(), request->job_id());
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
    ABSL_LOG(ERROR) << "substrate CreateNodeId exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreateNodeId exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreateNodeId threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreateNodeId threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::DeleteNodeId(
    ::grpc::ServerContext* context,
    const OpNetSubstrateDeleteNodeIdRequest* request,
    OpNetSubstrateDeleteNodeIdResponse* response) {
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

    const absl::Status nodeIdStatus = validateNodeId(request->node_id());
    if (!nodeIdStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), nodeIdStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status =
        adapter_->deleteNodeId(request->node_id(), request->cascade());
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
    ABSL_LOG(ERROR) << "substrate DeleteNodeId exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate DeleteNodeId exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate DeleteNodeId threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate DeleteNodeId threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreateQueue(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreateQueueRequest* request,
    OpNetSubstrateCreateQueueResponse* response) {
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

    const absl::Status queueKeyStatus = validateQueueKey(request->queue_key());
    if (!queueKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), queueKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status = adapter_->createQueue(
        request->queue_key(),
        request->pending_ack_max_duration_millis(),
        request->queue_kind());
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
    ABSL_LOG(ERROR) << "substrate CreateQueue exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreateQueue exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreateQueue threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreateQueue threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::DeleteQueue(
    ::grpc::ServerContext* context,
    const OpNetSubstrateDeleteQueueRequest* request,
    OpNetSubstrateDeleteQueueResponse* response) {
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

    const absl::Status queueKeyStatus = validateQueueKey(request->queue_key());
    if (!queueKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), queueKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status status = adapter_->deleteQueue(request->queue_key());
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
    ABSL_LOG(ERROR) << "substrate DeleteQueue exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate DeleteQueue exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate DeleteQueue threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate DeleteQueue threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreateScatterer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreateScattererRequest* request,
    OpNetSubstrateCreateScattererResponse* response) {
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

    const absl::Status scattererKeyStatus = validateScattererKey(request->scatterer_key());
    if (!scattererKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), scattererKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status gathererKeyStatus =
        validateGathererKey(request->gatherer_key());
    if (!gathererKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), gathererKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status subportBindingsStatus = validateScatterSubportBindings(
        request->subport_bindings());
    if (!subportBindingsStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), subportBindingsStatus);
      response->mutable_result()->set_validation_error_code(
          OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
      return ::grpc::Status::OK;
    }
    if (request->default_timeout_millis() <= 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("default_timeout_millis must be > 0"));
      return ::grpc::Status::OK;
    }

    const absl::Status status = adapter_->createScatterer(
        request->scatterer_key(),
        request->gatherer_key(),
        request->subport_bindings(),
        request->default_timeout_millis());
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (status.code() == absl::StatusCode::kInvalidArgument) {
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
      } else if (status.code() == absl::StatusCode::kFailedPrecondition) {
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate CreateScatterer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreateScatterer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreateScatterer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreateScatterer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreateGatherer(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreateGathererRequest* request,
    OpNetSubstrateCreateGathererResponse* response) {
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

    const absl::Status gathererKeyStatus =
        validateGathererKey(request->gatherer_key());
    if (!gathererKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), gathererKeyStatus);
      return ::grpc::Status::OK;
    }
    if (request->subport_names_size() == 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("subport_names must not be empty"));
      return ::grpc::Status::OK;
    }
    std::unordered_set<std::string> seenSubportNames;
    for (const std::string& subportName : request->subport_names()) {
      if (subportName.empty()) {
        _setResultFromStatus(
            response->mutable_result(),
            absl::InvalidArgumentError("subport_names must not contain empty names"));
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
        return ::grpc::Status::OK;
      }
      if (!seenSubportNames.insert(subportName).second) {
        _setResultFromStatus(
            response->mutable_result(),
            absl::InvalidArgumentError(
                absl::StrCat("duplicate gatherer subport_name: ", subportName)));
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
        return ::grpc::Status::OK;
      }
    }
    if (request->default_timeout_millis() <= 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError("default_timeout_millis must be > 0"));
      return ::grpc::Status::OK;
    }
    if (request->pending_ack_max_duration_millis() <= 0) {
      _setResultFromStatus(
          response->mutable_result(),
          absl::InvalidArgumentError(
              "pending_ack_max_duration_millis must be > 0"));
      return ::grpc::Status::OK;
    }

    const absl::StatusOr<std::string> gathererHandle = adapter_->createGatherer(
        request->gatherer_key(),
        request->subport_names(),
        request->default_timeout_millis(),
        request->pending_ack_max_duration_millis());
    const absl::Status status = gathererHandle.ok() ? absl::OkStatus()
                                                   : gathererHandle.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (status.code() == absl::StatusCode::kInvalidArgument) {
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SUBPORT_MISMATCH);
      } else if (status.code() == absl::StatusCode::kFailedPrecondition) {
        response->mutable_result()->set_validation_error_code(
            OPNET_SUBSTRATE_VALIDATION_ERROR_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate CreateGatherer exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreateGatherer exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreateGatherer threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreateGatherer threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::CreatePromiseNamespace(
    ::grpc::ServerContext* context,
    const OpNetSubstrateCreatePromiseNamespaceRequest* request,
    OpNetSubstrateCreatePromiseNamespaceResponse* response) {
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
    const std::vector<std::string> nodeIds(
        request->node_ids().begin(), request->node_ids().end());
    const absl::StatusOr<std::string> taskQueueId =
        adapter_->createPromiseNamespace(
            request->job_id(),
            request->namespace_id(),
            nodeIds,
            request->pending_ack_max_duration_millis());
    const absl::Status status =
        taskQueueId.ok() ? absl::OkStatus() : taskQueueId.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (taskQueueId.ok()) {
        response->set_task_queue_id(*taskQueueId);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate CreatePromiseNamespace exception: "
                    << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate CreatePromiseNamespace exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate CreatePromiseNamespace threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate CreatePromiseNamespace threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::IsQueueEmpty(
    ::grpc::ServerContext* context,
    const OpNetSubstrateIsQueueEmptyRequest* request,
    OpNetSubstrateIsQueueEmptyResponse* response) {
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

    const absl::Status queueKeyStatus = validateQueueKey(request->queue_key());
    if (!queueKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), queueKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status readConsistencyStatus =
        _validateReadConsistency(request->read_consistency());
    if (!readConsistencyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), readConsistencyStatus);
      return ::grpc::Status::OK;
    }
    if (_refuseUnlessLeader(response, canonicalReachableAddress)) {
      return ::grpc::Status::OK;
    }
    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueEmptyReadResult>
        readResult = adapter_->isQueueEmpty(request->queue_key());
    if (!readResult.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              readResult.status(),
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), readResult.status());
      }
      return ::grpc::Status::OK;
    }

    _setResultFromStatus(response->mutable_result(), absl::OkStatus());
    response->set_queue_empty(readResult->queueEmpty);
    response->mutable_read_metadata()->set_last_applied_index(
        readResult->readMetadata.lastAppliedIndex);
    response->mutable_read_metadata()->set_last_applied_term(
        readResult->readMetadata.lastAppliedTerm);
    response->mutable_read_metadata()->set_has_applied_term(
        readResult->readMetadata.hasAppliedTerm);
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate IsQueueEmpty exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate IsQueueEmpty exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate IsQueueEmpty threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate IsQueueEmpty threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::GetQueueStats(
    ::grpc::ServerContext* context,
    const OpNetSubstrateGetQueueStatsRequest* request,
    OpNetSubstrateGetQueueStatsResponse* response) {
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

    const absl::Status queueKeyStatus = validateQueueKey(request->queue_key());
    if (!queueKeyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), queueKeyStatus);
      return ::grpc::Status::OK;
    }
    const absl::Status readConsistencyStatus =
        _validateReadConsistency(request->read_consistency());
    if (!readConsistencyStatus.ok()) {
      _setResultFromStatus(response->mutable_result(), readConsistencyStatus);
      return ::grpc::Status::OK;
    }
    if (_refuseUnlessLeader(response, canonicalReachableAddress)) {
      return ::grpc::Status::OK;
    }
    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueStatsReadResult>
        readResult = adapter_->getQueueStats(request->queue_key());
    if (!readResult.ok()) {
      if (!maybeSetRedirectOutcome(
              response,
              readResult.status(),
              [this, &canonicalReachableAddress]() {
                return _resolveLeaderTarget(canonicalReachableAddress);
              })) {
        _setResultFromStatus(response->mutable_result(), readResult.status());
      }
      return ::grpc::Status::OK;
    }

    _setResultFromStatus(response->mutable_result(), absl::OkStatus());
    *response->mutable_queue_stats() = readResult->queueStats;
    response->mutable_read_metadata()->set_last_applied_index(
        readResult->readMetadata.lastAppliedIndex);
    response->mutable_read_metadata()->set_last_applied_term(
        readResult->readMetadata.lastAppliedTerm);
    response->mutable_read_metadata()->set_has_applied_term(
        readResult->readMetadata.hasAppliedTerm);
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate GetQueueStats exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate GetQueueStats exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate GetQueueStats threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate GetQueueStats threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::GetPromiseNamespaceForNode(
    ::grpc::ServerContext* context,
    const OpNetSubstrateGetPromiseNamespaceForNodeRequest* request,
    OpNetSubstrateGetPromiseNamespaceForNodeResponse* response) {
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
    if (_refuseUnlessLeader(response, canonicalReachableAddress)) {
      return ::grpc::Status::OK;
    }
    const absl::StatusOr<
        state_machine::DeterministicMultiQueue::PromiseNamespaceForNode>
        found = adapter_->getPromiseNamespaceForNode(
            request->job_id(), request->node_id());
    const absl::Status status = found.ok() ? absl::OkStatus() : found.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (found.ok()) {
        response->set_namespace_id(found->namespaceKey.namespaceId);
        response->set_task_queue_id(found->taskQueueId);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate GetPromiseNamespaceForNode exception: "
                    << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat(
            "substrate GetPromiseNamespaceForNode exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR)
        << "substrate GetPromiseNamespaceForNode threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate GetPromiseNamespaceForNode threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::SetMutationFence(
    ::grpc::ServerContext* context,
    const OpNetSubstrateSetMutationFenceRequest* request,
    OpNetSubstrateSetMutationFenceResponse* response) {
  try {
    static_cast<void>(context);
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
    const absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
        outcome = adapter_->setMutationFence(
            request->hibernation_id(), request->generation());
    const absl::Status status = outcome.ok() ? absl::OkStatus() : outcome.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (outcome.ok()) {
        response->set_fence_index(static_cast<uint64_t>(outcome->fenceIndex));
        response->set_fence_term(static_cast<uint64_t>(outcome->fenceTerm));
        response->set_replayed(outcome->replayed);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate SetMutationFence exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate SetMutationFence exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate SetMutationFence threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate SetMutationFence threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::ClearMutationFence(
    ::grpc::ServerContext* context,
    const OpNetSubstrateClearMutationFenceRequest* request,
    OpNetSubstrateClearMutationFenceResponse* response) {
  try {
    static_cast<void>(context);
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
    const absl::StatusOr<
        OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome>
        outcome = adapter_->clearMutationFence(
            request->hibernation_id(), request->generation());
    const absl::Status status = outcome.ok() ? absl::OkStatus() : outcome.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (outcome.ok()) {
        response->set_clear_index(static_cast<uint64_t>(outcome->clearIndex));
        response->set_replayed(outcome->replayed);
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate ClearMutationFence exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate ClearMutationFence exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate ClearMutationFence threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate ClearMutationFence threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::RegisterCallLink(
    ::grpc::ServerContext* context,
    const OpNetSubstrateRegisterCallLinkRequest* request,
    OpNetSubstrateRegisterCallLinkResponse* response) {
  try {
    static_cast<void>(context);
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
    const std::vector<std::string> producerNamespaceIds(
        request->producer_namespace_ids().begin(),
        request->producer_namespace_ids().end());
    const absl::Status status = adapter_->registerCallLink(
        request->job_id(),
        request->call_link(),
        request->callee_namespace_id(),
        request->service_port(),
        producerNamespaceIds,
        request->pending_ack_max_duration_millis());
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
    ABSL_LOG(ERROR) << "substrate RegisterCallLink exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate RegisterCallLink exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate RegisterCallLink threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate RegisterCallLink threw non-std exception");
  }
}

::grpc::Status OpNetSubstrateManagerGrpcService::GetNodeBindToken(
    ::grpc::ServerContext* context,
    const OpNetSubstrateGetNodeBindTokenRequest* request,
    OpNetSubstrateGetNodeBindTokenResponse* response) {
  try {
    static_cast<void>(context);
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
    // A follower redirects; the adapter's read barrier then proves this
    // replica still leads and has applied through the read point.
    if (_refuseUnlessLeader(response, canonicalReachableAddress)) {
      return ::grpc::Status::OK;
    }
    absl::StatusOr<std::string> token =
        adapter_->getNodeBindToken(request->job_id(), request->node_id());
    const absl::Status status = token.ok() ? absl::OkStatus() : token.status();
    if (!maybeSetRedirectOutcome(
            response,
            status,
            [this, &canonicalReachableAddress]() {
              return _resolveLeaderTarget(canonicalReachableAddress);
            })) {
      _setResultFromStatus(response->mutable_result(), status);
      if (token.ok()) {
        // Substrate design §16: the token never reaches a log; only its
        // fingerprint does.
        ABSL_LOG(INFO) << "substrate GetNodeBindToken issued job_id="
                       << request->job_id()
                       << " node_id=" << request->node_id()
                       << " token_fingerprint=" << secretFingerprint(*token);
        response->set_node_bind_token(std::move(*token));
      }
    }
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "substrate GetNodeBindToken exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("substrate GetNodeBindToken exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "substrate GetNodeBindToken threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "substrate GetNodeBindToken threw non-std exception");
  }
}

void OpNetSubstrateManagerGrpcService::_setResultFromStatus(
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
OpNetSubstrateManagerGrpcService::_selectLeaderTargetsForReachableAddress(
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
OpNetSubstrateManagerGrpcService::_resolveLeaderTarget(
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

absl::Status OpNetSubstrateManagerGrpcService::_validateReadConsistency(
    const OpNetSubstrateReadConsistency readConsistency) {
  switch (readConsistency) {
    case OPNET_SUBSTRATE_READ_CONSISTENCY_UNSPECIFIED:
    case OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE:
      return absl::OkStatus();
    default:
      return absl::InvalidArgumentError(absl::StrCat(
          "read_consistency=", static_cast<int>(readConsistency),
          " is not supported: every read is linearizable"));
  }
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
