#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <tuple>

#include "absl/container/btree_set.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * One entry of a per-gatherer ticket expiry index (multi-queue design §5,
 * "Expiry indexes"): a parent or child ticket's expiry and a pointer to the
 * ticket's key in its owning `std::map`.
 *
 * Lifecycle:
 * - Inserted when the ticket is inserted into its map and erased before the
 *   map entry is erased, so `key` always points at a live map key. The maps
 *   are ordered maps with stable nodes.
 * - Derived state: never serialized, rebuilt on snapshot restore.
 *
 * Thread safety:
 * - A plain value; the owning `DeterministicMultiQueue` is not thread-safe.
 */
struct TicketExpiryEntry {
  int64_t time = 0;
  const std::string* key = nullptr;
};

static_assert(sizeof(TicketExpiryEntry) == 16);

/** Orders ticket entries by time, then by the ticket key they point at. */
struct TicketExpiryEntryLess {
  bool operator()(
      const TicketExpiryEntry& left,
      const TicketExpiryEntry& right) const {
    if (left.time != right.time) {
      return left.time < right.time;
    }
    return *left.key < *right.key;
  }
};

/**
 * One entry of an owner expiry index (multi-queue design §5): the earliest
 * expiry time of one queue or one gatherer, with pointers to the job's key in
 * `jobsById_` and to the owner's key in that job's `queuesById` or
 * `gatherersById`. One entry per owner that has anything to expire.
 *
 * Lifecycle:
 * - Replaced whenever the owner's earliest time changes, and erased before the
 *   owner's or its job's map entry is erased.
 * - Derived state: never serialized, rebuilt on snapshot restore.
 *
 * Thread safety:
 * - A plain value; the owning `DeterministicMultiQueue` is not thread-safe.
 */
struct OwnerExpiryEntry {
  int64_t time = 0;
  const std::string* jobKey = nullptr;
  const std::string* ownerKey = nullptr;
};

static_assert(sizeof(OwnerExpiryEntry) == 24);

/**
 * Orders owner entries by time, then job id, then owner id: within one time,
 * the full scan's job-then-owner order.
 */
struct OwnerExpiryEntryLess {
  bool operator()(
      const OwnerExpiryEntry& left,
      const OwnerExpiryEntry& right) const {
    if (left.time != right.time) {
      return left.time < right.time;
    }
    return std::tie(*left.jobKey, *left.ownerKey) <
           std::tie(*right.jobKey, *right.ownerKey);
  }
};

/**
 * A per-gatherer parent or child ticket expiry index. The allocator parameter
 * exists so the memory test can measure the real type with a counting
 * allocator; state uses the default.
 */
template <typename Allocator = std::allocator<TicketExpiryEntry>>
using TicketExpirySet =
    absl::btree_set<TicketExpiryEntry, TicketExpiryEntryLess, Allocator>;

/**
 * The queue or gatherer owner expiry index; the allocator parameter is as for
 * `TicketExpirySet`.
 */
template <typename Allocator = std::allocator<OwnerExpiryEntry>>
using OwnerExpirySet =
    absl::btree_set<OwnerExpiryEntry, OwnerExpiryEntryLess, Allocator>;

/**
 * A Promise arena's reclaim candidates (Promise state design §4, §8): root
 * ids, ordered by id, of the roots changed since the last maintenance tick
 * checked them. One 16-byte `PackedUuid` per candidate, since `rootsById` is
 * keyed by packed ids (multi-queue design §5). The allocator parameter is as
 * for `TicketExpirySet`.
 *
 * The Promise tick's two owner sets use `OwnerExpirySet`: the root-deadline
 * set points at the two strings of an arena's `PromiseNamespaceKey` in the
 * multi-queue's arena map, so its order is (time, namespace key); the
 * ready-deadline set points at a job key and a queue key, as the queue
 * auto-nack set does.
 */
template <typename Allocator = std::allocator<PackedUuid>>
using ReclaimCandidateSet =
    absl::btree_set<PackedUuid, std::less<PackedUuid>, Allocator>;

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
