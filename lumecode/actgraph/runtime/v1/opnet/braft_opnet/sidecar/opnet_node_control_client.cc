#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_node_control_client.h"

#include <algorithm>
#include <array>
#include <chrono>
#include <cstdint>
#include <memory>
#include <string>
#include <thread>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/link_ref_util.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

constexpr uint64_t kFnvOffsetBasis = 14695981039346656037ULL;
constexpr uint64_t kFnvPrime = 1099511628211ULL;
constexpr int64_t kRetryInitialBackoffMillis = 10;
constexpr int64_t kRetryMaxBackoffMillis = 250;
constexpr int32_t kRetryMaxAttempts = 3;

uint64_t fnv1a64(const absl::string_view value, const uint64_t seed) {
  uint64_t hash = seed;
  for (const char c : value) {
    hash ^= static_cast<uint8_t>(c);
    hash *= kFnvPrime;
  }
  return hash;
}

std::string uuidFromHashes(const uint64_t firstHash, const uint64_t secondHash) {
  std::array<uint8_t, 16> bytes{};
  for (size_t i = 0; i < 8; ++i) {
    bytes[i] = static_cast<uint8_t>((firstHash >> ((7 - i) * 8)) & 0xFF);
    bytes[8 + i] = static_cast<uint8_t>((secondHash >> ((7 - i) * 8)) & 0xFF);
  }

  bytes[6] = static_cast<uint8_t>((bytes[6] & 0x0F) | 0x50);
  bytes[8] = static_cast<uint8_t>((bytes[8] & 0x3F) | 0x80);

  return absl::StrFormat(
      "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
      bytes[0],
      bytes[1],
      bytes[2],
      bytes[3],
      bytes[4],
      bytes[5],
      bytes[6],
      bytes[7],
      bytes[8],
      bytes[9],
      bytes[10],
      bytes[11],
      bytes[12],
      bytes[13],
      bytes[14],
      bytes[15]);
}

absl::Status validateGathererSubportProducerLinkRef(
    const absl::string_view linkRef) {
  const size_t firstSlash = linkRef.find('/');
  const size_t secondSlash =
      firstSlash == std::string::npos
          ? std::string::npos
          : linkRef.find('/', firstSlash + 1);
  const size_t trailingSlash =
      secondSlash == std::string::npos
          ? std::string::npos
          : linkRef.find('/', secondSlash + 1);
  if (firstSlash == std::string::npos || secondSlash == std::string::npos ||
      secondSlash + 1 >= linkRef.size() || trailingSlash != std::string::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "link_ref must have gatherer-subport format <job>/<gatherer>/<subport>: ",
            linkRef));
  }

  const absl::string_view jobId = linkRef.substr(0, firstSlash);
  const absl::string_view gathererId =
      linkRef.substr(firstSlash + 1, secondSlash - firstSlash - 1);
  const absl::string_view subportName = linkRef.substr(secondSlash + 1);
  if (subportName.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat("gatherer subport must not be empty in link_ref: ", linkRef));
  }

  const absl::Status jobIdStatus =
      state_machine::validateUuidField("link_ref.job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField("link_ref.gatherer_id", gathererId);
}

absl::StatusOr<std::string> normalizeScattererOrGathererLinkRefToId(
    const absl::string_view linkRef,
    const absl::string_view fieldName) {
  const absl::StatusOr<NormalizedLinkRef> normalized = normalizeLinkRef(linkRef);
  if (!normalized.ok()) {
    return normalized.status();
  }
  if (normalized->kind == LinkRefKind::kQueue) {
    return normalized->normalizedLinkRef;
  }
  if (normalized->kind != LinkRefKind::kScatterGatherHandle) {
    return absl::InvalidArgumentError(
        absl::StrCat(fieldName, " must be UUID or <job>/<id>: ", linkRef));
  }

  const size_t slashPos = normalized->normalizedLinkRef.find('/');
  if (slashPos == std::string::npos ||
      slashPos + 1 >= normalized->normalizedLinkRef.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat(fieldName, " must have format <job>/<id>: ", linkRef));
  }
  const std::string extractedId =
      normalized->normalizedLinkRef.substr(slashPos + 1);
  const absl::Status extractedIdStatus =
      state_machine::validateUuidField(std::string(fieldName), extractedId);
  if (!extractedIdStatus.ok()) {
    return extractedIdStatus;
  }
  return extractedId;
}

}  // namespace

OpNetNodeControlClient::OpNetNodeControlClient(
    std::unique_ptr<ISubstrateNodeControlApi> api)
    : api_(std::move(api)) {}

absl::StatusOr<std::string> OpNetNodeControlClient::addProducer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }

  const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
      normalizeLinkRef(linkRef);
  if (!normalizedLinkRef.ok()) {
    return normalizedLinkRef.status();
  }
  if (normalizedLinkRef->kind != LinkRefKind::kQueue &&
      normalizedLinkRef->kind != LinkRefKind::kGathererSubport) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "producer link_ref must normalize to queue UUID or gatherer subport: ",
            linkRef));
  }

  absl::Status inputStatus = absl::OkStatus();
  if (normalizedLinkRef->kind == LinkRefKind::kQueue) {
    inputStatus =
        _validateBindInputs(
            nodeId, jobId, normalizedLinkRef->normalizedLinkRef, portName);
  } else {
    inputStatus = _validateScatterGatherBindInputs(
        nodeId, jobId, normalizedLinkRef->normalizedLinkRef, portName);
    if (inputStatus.ok()) {
      inputStatus = validateGathererSubportProducerLinkRef(
          normalizedLinkRef->normalizedLinkRef);
    }
  }
  if (!inputStatus.ok()) {
    return inputStatus;
  }

  const std::string cacheKey =
      _makeProducerTupleKey(
          nodeId, jobId, normalizedLinkRef->normalizedLinkRef, portName);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = bindTupleToHandle_.find(cacheKey);
    if (it != bindTupleToHandle_.end()) {
      return it->second;
    }
  }

  const absl::StatusOr<std::string> handle = _addWithRetry<std::string>(
      "AddProducer",
      [this, &nodeId, &jobId, &normalizedLinkRef, &portName]() {
        return api_->addProducer(
            nodeId,
            jobId,
            normalizedLinkRef->normalizedLinkRef,
            portName);
      });
  if (!handle.ok()) {
    return handle.status();
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    bindTupleToHandle_.emplace(cacheKey, *handle);
  }
  return *handle;
}

absl::StatusOr<std::string> OpNetNodeControlClient::addConsumer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const int32_t maxConcurrency) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }
  if (maxConcurrency <= 0) {
    return absl::InvalidArgumentError("max_concurrency must be > 0");
  }

  const absl::StatusOr<std::string> normalizedLinkRef =
      normalizeLinkRefToQueueId(linkRef);
  if (!normalizedLinkRef.ok()) {
    return normalizedLinkRef.status();
  }

  const absl::Status inputStatus =
      _validateBindInputs(nodeId, jobId, *normalizedLinkRef, portName);
  if (!inputStatus.ok()) {
    return inputStatus;
  }

  const std::string cacheKey =
      _makeConsumerTupleKey(
          nodeId, jobId, *normalizedLinkRef, portName, maxConcurrency);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = bindTupleToHandle_.find(cacheKey);
    if (it != bindTupleToHandle_.end()) {
      return it->second;
    }
  }

  const absl::StatusOr<std::string> handle = _addWithRetry<std::string>(
      "AddConsumer",
      [this, &nodeId, &jobId, &normalizedLinkRef, &portName, maxConcurrency]() {
        return api_->addConsumer(
            nodeId, jobId, *normalizedLinkRef, portName, maxConcurrency);
      });
  if (!handle.ok()) {
    return handle.status();
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    bindTupleToHandle_.emplace(cacheKey, *handle);
  }
  return *handle;
}

absl::StatusOr<std::string> OpNetNodeControlClient::addScatterer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& scattererLinkRef,
    const std::string& portName) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }

  const absl::StatusOr<std::string> normalizedScattererLinkRef =
      normalizeScattererOrGathererLinkRefToId(scattererLinkRef, "scatterer_link_ref");
  if (!normalizedScattererLinkRef.ok()) {
    return normalizedScattererLinkRef.status();
  }

  const absl::Status inputStatus = _validateScatterGatherBindInputs(
      nodeId, jobId, *normalizedScattererLinkRef, portName);
  if (!inputStatus.ok()) {
    return inputStatus;
  }

  const std::string cacheKey = _makeScattererTupleKey(
      nodeId, jobId, *normalizedScattererLinkRef, portName);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = bindTupleToHandle_.find(cacheKey);
    if (it != bindTupleToHandle_.end()) {
      return it->second;
    }
  }

  const absl::StatusOr<std::string> handle = _addWithRetry<std::string>(
      "AddScatterer",
      [this, &nodeId, &jobId, &normalizedScattererLinkRef, &portName]() {
        return api_->addScatterer(
            nodeId, jobId, *normalizedScattererLinkRef, portName);
      });
  if (!handle.ok()) {
    return handle.status();
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    bindTupleToHandle_.emplace(cacheKey, *handle);
  }
  return *handle;
}

absl::StatusOr<std::string> OpNetNodeControlClient::addGatherer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& gathererLinkRef,
    const std::string& portName,
    const int32_t maxConcurrency) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }
  if (maxConcurrency <= 0) {
    return absl::InvalidArgumentError("max_concurrency must be > 0");
  }

  const absl::StatusOr<std::string> normalizedGathererLinkRef =
      normalizeScattererOrGathererLinkRefToId(gathererLinkRef, "gatherer_link_ref");
  if (!normalizedGathererLinkRef.ok()) {
    return normalizedGathererLinkRef.status();
  }

  const absl::Status inputStatus = _validateScatterGatherBindInputs(
      nodeId, jobId, *normalizedGathererLinkRef, portName);
  if (!inputStatus.ok()) {
    return inputStatus;
  }

  const std::string cacheKey = _makeGathererTupleKey(
      nodeId,
      jobId,
      *normalizedGathererLinkRef,
      portName,
      maxConcurrency);
  {
    std::lock_guard<std::mutex> lock(mutex_);
    auto it = gathererBindTupleToHandle_.find(cacheKey);
    if (it != gathererBindTupleToHandle_.end()) {
      return it->second;
    }
  }

  const absl::StatusOr<std::string> handle = _addWithRetry<std::string>(
      "AddGatherer",
      [this, &nodeId, &jobId, &normalizedGathererLinkRef, &portName, maxConcurrency]() {
        return api_->addGatherer(
            nodeId,
            jobId,
            *normalizedGathererLinkRef,
            portName,
            maxConcurrency);
      });
  if (!handle.ok()) {
    return handle.status();
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    gathererBindTupleToHandle_.emplace(cacheKey, *handle);
  }
  return *handle;
}

absl::Status OpNetNodeControlClient::deleteConnection(
    const std::string& connectionId) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }

  const absl::Status connectionIdStatus =
      state_machine::validateUuidField("connection_id", connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const absl::Status status = api_->deleteConnection(connectionId);
  if (!status.ok() && status.code() != absl::StatusCode::kNotFound) {
    return status;
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    _eraseCachedHandleLocked(connectionId);
  }
  return absl::OkStatus();
}

absl::StatusOr<std::string> OpNetNodeControlClient::attachKv(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& kvName) {
  if (api_ == nullptr) {
    return absl::FailedPreconditionError("node control api must be provided");
  }
  const absl::Status nodeIdStatus =
      state_machine::validateUuidField("node_id", nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  if (kvName.empty()) {
    return absl::InvalidArgumentError("kv_name must not be empty");
  }
  return _addWithRetry<std::string>(
      "AttachKv",
      [this, &nodeId, &jobId, &kvName]() {
        return api_->attachKv(nodeId, jobId, kvName);
      });
}

std::string OpNetNodeControlClient::deriveBridgeProducerHandle(
    const absl::string_view nodeId,
    const absl::string_view linkRef,
    const absl::string_view portName) {
  const std::string tuple = absl::StrCat(
      "bridge_producer|node_id=", nodeId,
      "|link_ref=", linkRef,
      "|port_name=", portName);
  const uint64_t firstHash = fnv1a64(tuple, kFnvOffsetBasis);
  const uint64_t secondHash = fnv1a64(
      tuple,
      kFnvOffsetBasis ^ 0x9e3779b97f4a7c15ULL);
  return uuidFromHashes(firstHash, secondHash);
}

absl::Status OpNetNodeControlClient::_validateBindInputs(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view linkRef,
    const absl::string_view portName) {
  const absl::Status nodeStatus =
      state_machine::validateUuidField("node_id", nodeId);
  if (!nodeStatus.ok()) {
    return nodeStatus;
  }

  const absl::Status jobStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobStatus.ok()) {
    return jobStatus;
  }

  const absl::Status linkStatus =
      state_machine::validateUuidField("link_ref", linkRef);
  if (!linkStatus.ok()) {
    return linkStatus;
  }

  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }

  return absl::OkStatus();
}

absl::Status OpNetNodeControlClient::_validateScatterGatherBindInputs(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view linkRef,
    const absl::string_view portName) {
  const absl::Status nodeStatus =
      state_machine::validateUuidField("node_id", nodeId);
  if (!nodeStatus.ok()) {
    return nodeStatus;
  }

  const absl::Status jobStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobStatus.ok()) {
    return jobStatus;
  }

  if (linkRef.empty()) {
    return absl::InvalidArgumentError("link_ref must not be empty");
  }
  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }
  return absl::OkStatus();
}

bool OpNetNodeControlClient::_isRetryableStatus(const absl::Status& status) {
  return status.code() == absl::StatusCode::kUnavailable ||
      status.code() == absl::StatusCode::kDeadlineExceeded ||
      status.code() == absl::StatusCode::kCancelled;
}

void OpNetNodeControlClient::_sleepForRetryBackoff(const int64_t backoffMillis) {
  std::this_thread::sleep_for(std::chrono::milliseconds(backoffMillis));
}

std::string OpNetNodeControlClient::_makeProducerTupleKey(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view linkRef,
    const absl::string_view portName) {
  return absl::StrCat("P|", nodeId, "|", jobId, "|", linkRef, "|", portName);
}

std::string OpNetNodeControlClient::_makeConsumerTupleKey(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view linkRef,
    const absl::string_view portName,
    const int32_t maxConcurrency) {
  return absl::StrCat(
      "C|",
      nodeId,
      "|",
      jobId,
      "|",
      linkRef,
      "|",
      portName,
      "|",
      maxConcurrency);
}

std::string OpNetNodeControlClient::_makeScattererTupleKey(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view scattererLinkRef,
    const absl::string_view portName) {
  return absl::StrCat(
      "M|", nodeId, "|", jobId, "|", scattererLinkRef, "|", portName);
}

std::string OpNetNodeControlClient::_makeGathererTupleKey(
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view gathererLinkRef,
    const absl::string_view portName,
    const int32_t maxConcurrency) {
  return absl::StrCat(
      "R|",
      nodeId,
      "|",
      jobId,
      "|",
      gathererLinkRef,
      "|",
      portName,
      "|",
      maxConcurrency);
}

void OpNetNodeControlClient::_eraseCachedHandleLocked(
    const absl::string_view connectionId) {
  for (auto it = bindTupleToHandle_.begin(); it != bindTupleToHandle_.end();) {
    if (it->second == connectionId) {
      auto eraseIt = it;
      ++it;
      bindTupleToHandle_.erase(eraseIt);
      continue;
    }
    ++it;
  }
  for (auto it = gathererBindTupleToHandle_.begin();
       it != gathererBindTupleToHandle_.end();) {
    if (it->second == connectionId) {
      auto eraseIt = it;
      ++it;
      gathererBindTupleToHandle_.erase(eraseIt);
      continue;
    }
    ++it;
  }
}

template <typename T>
absl::StatusOr<T> OpNetNodeControlClient::_addWithRetry(
    const absl::string_view operation,
    const std::function<absl::StatusOr<T>()>& addFn) const {
  int64_t backoffMillis = kRetryInitialBackoffMillis;
  for (int32_t attempt = 1; attempt <= kRetryMaxAttempts; ++attempt) {
    const absl::StatusOr<T> result = addFn();
    if (result.ok()) {
      return result;
    }
    if (!_isRetryableStatus(result.status()) || attempt == kRetryMaxAttempts) {
      return result.status();
    }

    ABSL_VLOG(1) << "sidecar node-control retry operation=" << operation
                 << " attempt=" << attempt
                 << " status=" << result.status()
                 << " backoff_ms=" << backoffMillis;
    _sleepForRetryBackoff(backoffMillis);
    backoffMillis = std::min(backoffMillis * 2, kRetryMaxBackoffMillis);
  }

  return absl::InternalError(
      absl::StrCat("retry loop exhausted unexpectedly for operation=", operation));
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
