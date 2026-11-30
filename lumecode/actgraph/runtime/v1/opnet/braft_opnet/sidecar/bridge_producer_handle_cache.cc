#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/bridge_producer_handle_cache.h"

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/link_ref_util.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

BridgeProducerHandleCache::BridgeProducerHandleCache(
    const size_t maxEntries,
    CreateHandleFn createHandleFn)
    : maxEntries_(maxEntries), createHandleFn_(std::move(createHandleFn)) {}

absl::StatusOr<std::string> BridgeProducerHandleCache::getOrCreate(
    const std::string& linkRef) {
  const absl::StatusOr<std::string> normalizedLinkRef =
      normalizeLinkRefForBridgeProducer(linkRef);
  if (!normalizedLinkRef.ok()) {
    return normalizedLinkRef.status();
  }
  const std::string& cacheKey = *normalizedLinkRef;
  if (maxEntries_ == 0) {
    return absl::FailedPreconditionError("maxEntries must be > 0");
  }
  if (!createHandleFn_) {
    return absl::FailedPreconditionError("createHandleFn must be provided");
  }

  std::shared_ptr<InFlightCreate> inFlight;
  {
    std::unique_lock<std::mutex> lock(mutex_);

    auto cacheIt = cacheByLinkRef_.find(cacheKey);
    if (cacheIt != cacheByLinkRef_.end()) {
      _touchLruLocked(cacheIt);
      return cacheIt->second.producerHandle;
    }

    auto inFlightIt = inFlightByLinkRef_.find(cacheKey);
    if (inFlightIt != inFlightByLinkRef_.end()) {
      inFlight = inFlightIt->second;
      while (!inFlight->isReady) {
        inFlight->condition.wait(lock);
      }
      if (!inFlight->status.ok()) {
        return inFlight->status;
      }

      cacheIt = cacheByLinkRef_.find(cacheKey);
      if (cacheIt != cacheByLinkRef_.end()) {
        _touchLruLocked(cacheIt);
        return cacheIt->second.producerHandle;
      }
      return inFlight->producerHandle;
    }

    inFlight = std::make_shared<InFlightCreate>();
    inFlightByLinkRef_[cacheKey] = inFlight;
  }

  absl::StatusOr<std::string> createdHandle = createHandleFn_(cacheKey);
  if (createdHandle.ok()) {
    const absl::Status handleStatus =
        state_machine::validateUuidField("connection_id", *createdHandle);
    if (!handleStatus.ok()) {
      createdHandle = handleStatus;
    }
  }

  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (createdHandle.ok()) {
      _insertOrRefreshLocked(cacheKey, *createdHandle);
      inFlight->producerHandle = *createdHandle;
      inFlight->status = absl::OkStatus();
    } else {
      inFlight->status = createdHandle.status();
    }
    inFlight->isReady = true;
    inFlightByLinkRef_.erase(cacheKey);
  }
  inFlight->condition.notify_all();

  if (!createdHandle.ok()) {
    return createdHandle.status();
  }
  return *createdHandle;
}

void BridgeProducerHandleCache::invalidate(const absl::string_view linkRef) {
  const absl::StatusOr<std::string> normalizedLinkRef =
      normalizeLinkRefForBridgeProducer(linkRef);
  if (!normalizedLinkRef.ok()) {
    return;
  }
  std::lock_guard<std::mutex> lock(mutex_);
  auto cacheIt = cacheByLinkRef_.find(*normalizedLinkRef);
  if (cacheIt == cacheByLinkRef_.end()) {
    return;
  }
  lruOrder_.erase(cacheIt->second.lruIt);
  cacheByLinkRef_.erase(cacheIt);
}

size_t BridgeProducerHandleCache::size() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return cacheByLinkRef_.size();
}

void BridgeProducerHandleCache::_touchLruLocked(
    absl::flat_hash_map<std::string, CacheEntry>::iterator cacheIt) {
  lruOrder_.splice(lruOrder_.end(), lruOrder_, cacheIt->second.lruIt);
  cacheIt->second.lruIt = std::prev(lruOrder_.end());
}

void BridgeProducerHandleCache::_insertOrRefreshLocked(
    const std::string& linkRef,
    const std::string& producerHandle) {
  auto existingIt = cacheByLinkRef_.find(linkRef);
  if (existingIt != cacheByLinkRef_.end()) {
    existingIt->second.producerHandle = producerHandle;
    _touchLruLocked(existingIt);
    return;
  }

  while (cacheByLinkRef_.size() >= maxEntries_) {
    const std::string oldestLinkRef = lruOrder_.front();
    lruOrder_.pop_front();
    cacheByLinkRef_.erase(oldestLinkRef);
  }

  auto lruIt = lruOrder_.insert(lruOrder_.end(), linkRef);
  cacheByLinkRef_.emplace(
      linkRef,
      CacheEntry{
          .producerHandle = producerHandle,
          .lruIt = lruIt,
      });
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
