#pragma once

#include <condition_variable>
#include <cstddef>
#include <functional>
#include <list>
#include <memory>
#include <mutex>
#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Bounded bridge producer-handle cache with concurrent miss deduplication.
 *
 * Responsibilities:
 * - Cache `link_ref -> producer_handle` for bridge fanout routing.
 * - Deduplicate concurrent misses so only one handle-creation call runs for a
 *   given `link_ref`.
 * - Evict old entries with LRU policy when capacity is reached.
 *
 * Thread safety:
 * - Thread-safe for concurrent get/invalidate callers.
 * - Handle creation callback executes outside internal locks.
 */
class BridgeProducerHandleCache final {
 public:
  using CreateHandleFn =
      std::function<absl::StatusOr<std::string>(const std::string& linkRef)>;

  /**
   * Build cache with strict max entry count and creation callback.
   */
  BridgeProducerHandleCache(size_t maxEntries, CreateHandleFn createHandleFn);

  /**
   * Get cached handle or create-and-cache one for `link_ref`.
   */
  absl::StatusOr<std::string> getOrCreate(const std::string& linkRef);

  /**
   * Remove one cached entry so subsequent lookup will rebind.
   */
  void invalidate(absl::string_view linkRef);

  /**
   * Current number of cached entries.
   */
  size_t size() const;

 private:
  struct CacheEntry {
    std::string producerHandle;
    std::list<std::string>::iterator lruIt;
  };

  struct InFlightCreate final {
    bool isReady = false;
    absl::Status status = absl::UnknownError("bridge handle creation pending");
    std::string producerHandle;
    std::condition_variable condition;
  };

  void _touchLruLocked(
      absl::flat_hash_map<std::string, CacheEntry>::iterator cacheIt);
  void _insertOrRefreshLocked(
      const std::string& linkRef,
      const std::string& producerHandle);

  size_t maxEntries_;
  CreateHandleFn createHandleFn_;

  mutable std::mutex mutex_;
  std::list<std::string> lruOrder_;
  absl::flat_hash_map<std::string, CacheEntry> cacheByLinkRef_;
  absl::flat_hash_map<std::string, std::shared_ptr<InFlightCreate>>
      inFlightByLinkRef_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
