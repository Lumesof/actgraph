#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/expiry_index.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"

#include <algorithm>
#include <cstddef>
#include <cstdio>
#include <iostream>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <stdexcept>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/btree_set.h"
#include "absl/status/statusor.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr std::size_t kFormerEpochCapacity = 1024;
constexpr std::size_t kExpandedEpochCapacity = 8192;

/** Requested allocator bytes for one isolated container population. */
struct AllocationCounter {
  std::size_t currentBytes = 0;
  std::size_t peakBytes = 0;
};

thread_local AllocationCounter* gAllocationCounter = nullptr;

/**
 * Stateless allocator that accounts for requested bytes in the active scope.
 *
 * Lifecycle:
 * - Used only by one test-thread container while a ScopedAllocationCounter is
 *   active.
 *
 * Thread safety:
 * - Independent test threads use independent thread-local counters.
 */
template <typename T>
class CountingAllocator {
 public:
  using value_type = T;

  /** Creates a stateless allocator. */
  CountingAllocator() noexcept = default;

  /** Allows standard containers to rebind this allocator to internal nodes. */
  template <typename U>
  explicit CountingAllocator(const CountingAllocator<U>&) noexcept {}

  /** Allocates storage and records its requested byte count. */
  T* allocate(const std::size_t count) {
    const std::size_t bytes = count * sizeof(T);
    if (gAllocationCounter != nullptr) {
      gAllocationCounter->currentBytes += bytes;
      gAllocationCounter->peakBytes = std::max(
          gAllocationCounter->peakBytes,
          gAllocationCounter->currentBytes);
    }
    return std::allocator<T>{}.allocate(count);
  }

  /** Deallocates storage and removes its requested bytes from the live total. */
  void deallocate(T* pointer, const std::size_t count) noexcept {
    if (gAllocationCounter != nullptr) {
      gAllocationCounter->currentBytes -= count * sizeof(T);
    }
    std::allocator<T>{}.deallocate(pointer, count);
  }

  /** Stateless instances are interchangeable. */
  template <typename U>
  bool operator==(const CountingAllocator<U>&) const noexcept {
    return true;
  }
};

/**
 * Selects one allocation counter for the current test thread.
 *
 * Lifecycle:
 * - Stack-scoped around construction, population, and destruction of one
 *   measured container.
 *
 * Thread safety:
 * - Changes only thread-local state.
 */
class ScopedAllocationCounter final {
 public:
  /** Activates counter until this scope is destroyed. */
  explicit ScopedAllocationCounter(AllocationCounter* counter)
      : previous_(gAllocationCounter) {
    gAllocationCounter = counter;
  }

  /** Restores the counter that was active before this scope. */
  ~ScopedAllocationCounter() { gAllocationCounter = previous_; }

  ScopedAllocationCounter(const ScopedAllocationCounter&) = delete;
  ScopedAllocationCounter& operator=(const ScopedAllocationCounter&) = delete;

 private:
  AllocationCounter* previous_;
};

using CountedString = std::basic_string<
    char,
    std::char_traits<char>,
    CountingAllocator<char>>;

static_assert(sizeof(CountedString) == sizeof(std::string));

/** Metadata modeled after the former string-backed terminal outcome. */
struct FormerChildOutcome {
  CountedString parentMessageId;
  CountedString subportName;
  bool completed;
  std::optional<CountedString> acceptedOutputMessageId;
};

/** Metadata modeled after the packed terminal outcome. */
struct PackedChildOutcome {
  PackedUuid parentMessageId;
  CountedString subportName;
  bool completed;
  std::optional<PackedUuid> acceptedOutputMessageId;
};

std::size_t maxRetainedEntries(const std::size_t epochCapacity) {
  return (2 * epochCapacity) - 1;
}

std::string uuidText(const std::size_t index) {
  char text[37];
  const int written = std::snprintf(
      text,
      sizeof(text),
      "10000000-0000-4000-8000-%012llx",
      static_cast<unsigned long long>(index + 1));
  if (written != 36) {
    throw std::runtime_error("failed generating UUID text");
  }
  return std::string(text, 36);
}

std::vector<std::string> buildUuidTexts(const std::size_t count) {
  std::vector<std::string> values;
  values.reserve(count);
  for (std::size_t index = 0; index < count; ++index) {
    values.push_back(uuidText(index));
  }
  return values;
}

std::vector<PackedUuid> packUuids(const std::vector<std::string>& values) {
  std::vector<PackedUuid> packed;
  packed.reserve(values.size());
  for (const std::string& value : values) {
    const absl::StatusOr<PackedUuid> uuid = PackedUuid::parse(value);
    if (!uuid.ok()) {
      throw std::runtime_error(std::string(uuid.status().message()));
    }
    packed.push_back(*uuid);
  }
  return packed;
}

CountedString countedString(const std::string_view value) {
  return CountedString(value.begin(), value.end());
}

std::size_t measureFormerTombstones(
    const std::vector<std::string>& values) {
  using TombstoneSet = std::set<
      CountedString,
      std::less<CountedString>,
      CountingAllocator<CountedString>>;

  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    TombstoneSet tombstones;
    for (const std::string& value : values) {
      tombstones.insert(countedString(value));
    }
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

std::size_t measurePackedTombstones(const std::vector<PackedUuid>& values) {
  using TombstoneSet = absl::btree_set<
      PackedUuid,
      std::less<PackedUuid>,
      CountingAllocator<PackedUuid>>;

  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    TombstoneSet tombstones;
    tombstones.insert(values.begin(), values.end());
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

std::size_t measureFormerChildOutcomes(
    const std::vector<std::string>& values) {
  using OutcomeEntry = std::pair<const CountedString, FormerChildOutcome>;
  using OutcomeMap = std::map<
      CountedString,
      FormerChildOutcome,
      std::less<CountedString>,
      CountingAllocator<OutcomeEntry>>;

  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    OutcomeMap outcomes;
    for (std::size_t index = 0; index < values.size(); ++index) {
      const bool completed = index % 2 == 0;
      outcomes.insert(
          {countedString(values[index]),
           FormerChildOutcome{
               .parentMessageId = countedString(values[index]),
               .subportName = countedString(completed ? "left" : "right"),
               .completed = completed,
               .acceptedOutputMessageId =
                   completed
                       ? std::optional<CountedString>(
                             countedString(values[index]))
                       : std::nullopt,
           }});
    }
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

std::size_t measurePackedChildOutcomes(
    const std::vector<PackedUuid>& values) {
  using OutcomeEntry = std::pair<const PackedUuid, PackedChildOutcome>;
  using OutcomeMap = absl::btree_map<
      PackedUuid,
      PackedChildOutcome,
      std::less<PackedUuid>,
      CountingAllocator<OutcomeEntry>>;

  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    OutcomeMap outcomes;
    for (std::size_t index = 0; index < values.size(); ++index) {
      const bool completed = index % 2 == 0;
      outcomes.insert(
          {values[index],
           PackedChildOutcome{
               .parentMessageId = values[index],
               .subportName = countedString(completed ? "left" : "right"),
               .completed = completed,
               .acceptedOutputMessageId =
                   completed ? std::optional<PackedUuid>(values[index])
                             : std::nullopt,
           }});
    }
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

TEST(ReplayStateMemoryTest, test_expandedPackedTombstonesMeetMemoryGate) {
  const std::vector<std::string> formerValues =
      buildUuidTexts(maxRetainedEntries(kFormerEpochCapacity));
  const std::vector<std::string> expandedValues =
      buildUuidTexts(maxRetainedEntries(kExpandedEpochCapacity));
  const std::vector<PackedUuid> packedValues = packUuids(expandedValues);

  const std::size_t formerBytes = measureFormerTombstones(formerValues);
  const std::size_t packedBytes = measurePackedTombstones(packedValues);
  std::cout << "replay_state_memory kind=queue_tombstones "
            << "former_entries=" << formerValues.size()
            << " former_requested_bytes=" << formerBytes
            << " packed_entries=" << packedValues.size()
            << " packed_requested_bytes=" << packedBytes << '\n';

  EXPECT_LE(packedBytes, 2 * formerBytes);
}

TEST(ReplayStateMemoryTest, test_reportExpandedChildOutcomeMemory) {
  const std::vector<std::string> formerValues =
      buildUuidTexts(maxRetainedEntries(kFormerEpochCapacity));
  const std::vector<std::string> expandedValues =
      buildUuidTexts(maxRetainedEntries(kExpandedEpochCapacity));
  const std::vector<PackedUuid> packedValues = packUuids(expandedValues);

  const std::size_t formerBytes = measureFormerChildOutcomes(formerValues);
  const std::size_t packedBytes = measurePackedChildOutcomes(packedValues);
  std::cout << "replay_state_memory kind=gatherer_child_outcomes "
            << "former_entries=" << formerValues.size()
            << " former_requested_bytes=" << formerBytes
            << " packed_entries=" << packedValues.size()
            << " packed_requested_bytes=" << packedBytes
            << " disposition_mix=completed_and_expired\n";

  EXPECT_GT(formerBytes, 0);
  EXPECT_GT(packedBytes, 0);
}

// Multi-queue design §5 and §13 item 14: the expiry indexes' memory gate.
constexpr std::size_t kExpiryIndexEntryCount = 10'000;
constexpr std::size_t kMaxRequestedBytesPerTicketEntry = 48;
constexpr std::size_t kMaxRequestedBytesPerOwnerEntry = 64;
// Coprime with kExpiryIndexEntryCount: visits every index once, out of key
// and time order, so the sets fill as they do under real churn rather than
// by appending.
constexpr std::size_t kScrambleStride = 7'919;
// Distinct expiry times among the entries; several entries share each time.
constexpr std::size_t kDistinctExpiryTimes = 1'000;

std::size_t scrambledIndex(const std::size_t step) {
  return (step * kScrambleStride) % kExpiryIndexEntryCount;
}

/** Requested bytes of the real ticket index type holding every key. */
std::size_t measureTicketExpiryIndex(const std::vector<std::string>& keys) {
  using MeasuredSet =
      TicketExpirySet<CountingAllocator<TicketExpiryEntry>>;
  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    MeasuredSet entries;
    for (std::size_t step = 0; step < keys.size(); ++step) {
      const std::size_t index = scrambledIndex(step);
      entries.insert(TicketExpiryEntry{
          .time = static_cast<int64_t>(index % kDistinctExpiryTimes),
          .key = &keys[index],
      });
    }
    EXPECT_EQ(entries.size(), keys.size());
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

/**
 * Requested bytes of the real owner index type, one entry per owner key,
 * spread over a few jobs.
 */
std::size_t measureOwnerExpiryIndex(
    const std::vector<std::string>& jobKeys,
    const std::vector<std::string>& ownerKeys) {
  using MeasuredSet = OwnerExpirySet<CountingAllocator<OwnerExpiryEntry>>;
  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    MeasuredSet entries;
    for (std::size_t step = 0; step < ownerKeys.size(); ++step) {
      const std::size_t index = scrambledIndex(step);
      entries.insert(OwnerExpiryEntry{
          .time = static_cast<int64_t>(index % kDistinctExpiryTimes),
          .jobKey = &jobKeys[index % jobKeys.size()],
          .ownerKey = &ownerKeys[index],
      });
    }
    EXPECT_EQ(entries.size(), ownerKeys.size());
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

TEST(ReplayStateMemoryTest, test_expiryIndexEntriesMeetMemoryGate) {
  // The keys live in the owning maps, not in the indexes: built outside the
  // measured scope.
  const std::vector<std::string> keys = buildUuidTexts(kExpiryIndexEntryCount);
  const std::vector<std::string> jobKeys = buildUuidTexts(8);

  const std::size_t ticketBytes = measureTicketExpiryIndex(keys);
  const std::size_t ownerBytes = measureOwnerExpiryIndex(jobKeys, keys);
  const double ticketBytesPerEntry =
      static_cast<double>(ticketBytes) / static_cast<double>(keys.size());
  const double ownerBytesPerEntry =
      static_cast<double>(ownerBytes) / static_cast<double>(keys.size());
  std::cout << "replay_state_memory kind=expiry_indexes entries="
            << keys.size() << " ticket_requested_bytes=" << ticketBytes
            << " ticket_bytes_per_entry=" << ticketBytesPerEntry
            << " owner_requested_bytes=" << ownerBytes
            << " owner_bytes_per_entry=" << ownerBytesPerEntry << '\n';

  EXPECT_LE(ticketBytes, kMaxRequestedBytesPerTicketEntry * keys.size());
  EXPECT_LE(ownerBytes, kMaxRequestedBytesPerOwnerEntry * keys.size());
}

// Promise state design §4 and §13: the reclaim candidates and the Promise
// tick's owner sets.
constexpr std::size_t kMaxRequestedBytesPerReclaimCandidate = 48;

/** Requested bytes of the real candidate set type holding every root id. */
std::size_t measureReclaimCandidates(const std::vector<PackedUuid>& rootIds) {
  using MeasuredSet = ReclaimCandidateSet<CountingAllocator<PackedUuid>>;
  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    MeasuredSet candidates;
    for (std::size_t step = 0; step < rootIds.size(); ++step) {
      candidates.insert(rootIds[scrambledIndex(step)]);
    }
    EXPECT_EQ(candidates.size(), rootIds.size());
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

/**
 * Requested bytes of the root-deadline owner set: one entry per arena,
 * pointing at the two strings of its namespace key, as
 * `DeterministicMultiQueue` keeps it.
 */
std::size_t measurePromiseDeadlineOwners(
    const std::vector<std::string>& jobKeys,
    const std::vector<std::string>& namespaceIds) {
  using MeasuredSet = OwnerExpirySet<CountingAllocator<OwnerExpiryEntry>>;
  AllocationCounter counter;
  std::size_t populatedBytes = 0;
  {
    ScopedAllocationCounter scopedCounter(&counter);
    MeasuredSet entries;
    for (std::size_t step = 0; step < namespaceIds.size(); ++step) {
      const std::size_t index = scrambledIndex(step);
      entries.insert(OwnerExpiryEntry{
          .time = static_cast<int64_t>(index % kDistinctExpiryTimes),
          .jobKey = &jobKeys[index % jobKeys.size()],
          .ownerKey = &namespaceIds[index],
      });
    }
    EXPECT_EQ(entries.size(), namespaceIds.size());
    populatedBytes = counter.currentBytes;
  }
  EXPECT_EQ(counter.currentBytes, 0);
  return populatedBytes;
}

TEST(ReplayStateMemoryTest, test_promiseReclaimIndexesMeetMemoryGate) {
  // The root ids and keys live in the arenas and maps, not in the indexes:
  // built outside the measured scope.
  const std::vector<PackedUuid> rootIds =
      packUuids(buildUuidTexts(kExpiryIndexEntryCount));
  const std::vector<std::string> keys = buildUuidTexts(kExpiryIndexEntryCount);
  const std::vector<std::string> jobKeys = buildUuidTexts(8);

  const std::size_t candidateBytes = measureReclaimCandidates(rootIds);
  const std::size_t deadlineOwnerBytes =
      measurePromiseDeadlineOwners(jobKeys, keys);
  // The ready-deadline owner set is the queue owner type keyed by job and
  // queue, measured by test_expiryIndexEntriesMeetMemoryGate's owner set.
  const std::size_t readyOwnerBytes = measureOwnerExpiryIndex(jobKeys, keys);
  const auto perEntry = [](const std::size_t bytes, const std::size_t count) {
    return static_cast<double>(bytes) / static_cast<double>(count);
  };
  std::cout << "replay_state_memory kind=promise_reclaim_indexes entries="
            << rootIds.size() << " candidate_requested_bytes=" << candidateBytes
            << " candidate_bytes_per_entry="
            << perEntry(candidateBytes, rootIds.size())
            << " deadline_owner_requested_bytes=" << deadlineOwnerBytes
            << " deadline_owner_bytes_per_entry="
            << perEntry(deadlineOwnerBytes, keys.size())
            << " ready_owner_requested_bytes=" << readyOwnerBytes
            << " ready_owner_bytes_per_entry="
            << perEntry(readyOwnerBytes, keys.size()) << '\n';

  EXPECT_LE(
      candidateBytes, kMaxRequestedBytesPerReclaimCandidate * rootIds.size());
  EXPECT_LE(deadlineOwnerBytes, kMaxRequestedBytesPerOwnerEntry * keys.size());
  EXPECT_LE(readyOwnerBytes, kMaxRequestedBytesPerOwnerEntry * keys.size());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
