#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"

#include <algorithm>
#include <array>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <iterator>
#include <limits>
#include <map>
#include <memory>
#include <optional>
#include <set>
#include <string>
#include <tuple>
#include <utility>
#include <vector>

#include "absl/container/btree_map.h"
#include "absl/container/btree_set.h"
#include "absl/container/inlined_vector.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Collect.h>
#include <google/protobuf/unknown_field_set.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_capability_id.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

// Substrate design §16: logs and errors carry a fingerprint of a connection
// ID, never the ID.
using ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common::
    secretFingerprint;
namespace {

struct NackExpiredOnQueueResult {
  uint64_t nackCount = 0;
  std::vector<std::string> droppedMessageIds;
};

folly::coro::Task<absl::StatusOr<NackExpiredOnQueueResult>>
co_nackExpiredOnQueue(
    const std::shared_ptr<DeterministicQueue>& queue,
    const int64_t currentTimeUnixMicros) {
  NackExpiredOnQueueResult result;
  const absl::StatusOr<uint64_t> nackCount =
      queue->nackExpired(currentTimeUnixMicros, &result.droppedMessageIds);
  if (!nackCount.ok()) {
    co_return nackCount.status();
  }
  result.nackCount = *nackCount;
  co_return result;
}

QueueMessage toProtoQueueMessage(const DeterministicQueue::Message& message) {
  QueueMessage protoMessage;
  protoMessage.set_message_id(message.messageId);
  protoMessage.set_payload(message.payload);
  if (message.traceId.has_value()) {
    protoMessage.set_trace_id(*message.traceId);
  }
  if (message.deadlineUnixMicros.has_value()) {
    protoMessage.set_deadline_unix_micros(*message.deadlineUnixMicros);
  }
  protoMessage.set_attempt_count(message.attemptCount);
  return protoMessage;
}

DeterministicQueue::Message fromProtoQueueMessage(
    const QueueMessage& protoMessage) {
  DeterministicQueue::Message message{
      .messageId = protoMessage.message_id(),
      .payload = protoMessage.payload(),
      .deadlineUnixMicros = std::nullopt,
      .traceId = std::nullopt,
      .attemptCount = protoMessage.attempt_count(),
  };
  if (protoMessage.has_trace_id()) {
    message.traceId = protoMessage.trace_id();
  }
  if (protoMessage.has_deadline_unix_micros()) {
    message.deadlineUnixMicros = protoMessage.deadline_unix_micros();
  }
  return message;
}

constexpr absl::string_view kGathererDeliveryQueueCapabilityNamespace =
    "gatherer_delivery_queue_capability_v1";

DeterministicQueue::Message toPromiseTaskMessage(
    const PromiseTaskDelivery& delivery) {
  MultiQueuePromiseTaskDelivery payload;
  payload.set_root_id(delivery.rootId);
  payload.set_index(delivery.index);
  payload.set_task_spec(delivery.taskSpec);
  return DeterministicQueue::Message{
      .messageId = delivery.messageId,
      .payload = payload.SerializeAsString(),
      .deadlineUnixMicros = delivery.deadlineUnixMicros,
      .traceId = std::nullopt,
      .attemptCount = 0,
  };
}

// attemptCount is queue-owned and not part of a message's identity.
bool deterministicMessagesEqual(
    const DeterministicQueue::Message& left,
    const DeterministicQueue::Message& right) {
  return left.messageId == right.messageId && left.payload == right.payload &&
         left.traceId == right.traceId &&
         left.deadlineUnixMicros == right.deadlineUnixMicros;
}

// A namespace_id is only hashed into the task queue and root ids, so an
// uppercase spelling of a known namespace_id must not name a second namespace.
absl::Status validateCanonicalUuidField(
    const absl::string_view fieldName,
    const absl::string_view value) {
  const absl::StatusOr<PackedUuid> parsed = PackedUuid::parse(value);
  if (!parsed.ok() || parsed->toString() != value) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s must be canonical lowercase UUID text, got=%s",
            fieldName,
            value));
  }
  return absl::OkStatus();
}

// Multi-queue design §8 item 7: snapshot field 9 is a removed field. An older
// state machine wrote one entry of it per Promise namespace, of the form
// {1: namespace key, 2: generation counter, 3: a flag, 4: a list}. An entry
// with the flag unset and the list empty holds nothing this state machine
// would lose, so it is ignored. One with the flag set or a list item holds
// state that has no meaning here, so the snapshot is refused rather than
// restored into something else.
constexpr int kRemovedSnapshotFieldNumber = 9;
constexpr int kRemovedSnapshotEntryFlagFieldNumber = 3;
constexpr int kRemovedSnapshotEntryListFieldNumber = 4;

absl::Status checkRemovedSnapshotField(
    const MultiQueueSnapshotState& snapshotState) {
  const google::protobuf::UnknownFieldSet& unknownFields =
      snapshotState.GetReflection()->GetUnknownFields(snapshotState);
  for (int i = 0; i < unknownFields.field_count(); ++i) {
    const google::protobuf::UnknownField& field = unknownFields.field(i);
    if (field.number() != kRemovedSnapshotFieldNumber) {
      continue;
    }
    google::protobuf::UnknownFieldSet entry;
    if (field.type() != google::protobuf::UnknownField::TYPE_LENGTH_DELIMITED ||
        !entry.ParseFromString(field.length_delimited())) {
      return absl::InvalidArgumentError(
          "snapshot has a malformed entry in the reserved thread tables field "
          "(multi-queue design §8 item 7)");
    }
    for (int j = 0; j < entry.field_count(); ++j) {
      const google::protobuf::UnknownField& entryField = entry.field(j);
      const bool driver =
          entryField.number() == kRemovedSnapshotEntryFlagFieldNumber &&
          entryField.type() == google::protobuf::UnknownField::TYPE_VARINT &&
          entryField.varint() != 0;
      const bool head =
          entryField.number() == kRemovedSnapshotEntryListFieldNumber;
      if (driver || head) {
        ABSL_LOG(ERROR) << "snapshot refused: its reserved thread tables field "
                        << "holds a " << (driver ? "thread driver" : "thread head");
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot holds a %s in the reserved thread tables field 9; "
                "thread heads were removed (multi-queue design §8 item 7) and "
                "this state does not restore",
                driver ? "thread driver" : "thread head"));
      }
    }
  }
  return absl::OkStatus();
}

}  // namespace

template <typename Callable>
std::invoke_result_t<Callable&> DeterministicMultiQueue::_withQueueExpiryTracked(
    const QueueKey& queueKey,
    const DeterministicQueue* const queue,
    Callable&& callable) {
  // Every queue a caller reaches is its key's entry in jobsById_: bindings
  // are erased with their queue, and a gatherer's delivery queue is removed
  // only with its job. Anything else is a broken invariant.
  const auto notNamed = [&queueKey]() -> absl::Status {
    ABSL_LOG(ERROR) << "queue call on a queue its key does not name: queue="
                    << _formatQueueKey(queueKey);
    return absl::InternalError(
        absl::StrFormat(
            "queue=%s does not name the queue being called",
            _formatQueueKey(queueKey)));
  };
  const auto jobIt = jobsById_.find(queueKey.jobId);
  if (jobIt == jobsById_.end()) {
    return notNamed();
  }
  const auto queueIt = jobIt->second.queuesById.find(queueKey.queueId);
  if (queueIt == jobIt->second.queuesById.end() ||
      queueIt->second.get() != queue) {
    return notNamed();
  }
  const std::optional<int64_t> before = queue->earliestAutoNackAfterUnixMicros();
  const std::optional<int64_t> readyBefore =
      queue->earliestReadyDeadlineUnixMicros();
  std::invoke_result_t<Callable&> result = callable();
  const std::optional<int64_t> after = queue->earliestAutoNackAfterUnixMicros();
  const std::optional<int64_t> readyAfter =
      queue->earliestReadyDeadlineUnixMicros();
  if (readyBefore != readyAfter) {
    // Only Promise task and call queues have a ready owner entry; erasing
    // one a plain queue never had is a no-op. A queue becomes a task or call
    // queue only while it is empty (createPromiseNamespace and
    // registerCallLink create it then), so the entry is never missed.
    if (readyBefore.has_value()) {
      promiseReadyOwners_.erase(OwnerExpiryEntry{
          .time = *readyBefore,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
    if (readyAfter.has_value() &&
        _findPromiseArenaByReservedQueue(queueKey) != nullptr) {
      promiseReadyOwners_.insert(OwnerExpiryEntry{
          .time = *readyAfter,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
  }
  if (before != after) {
    if (before.has_value()) {
      queueExpiryOwners_.erase(OwnerExpiryEntry{
          .time = *before,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
    if (after.has_value()) {
      queueExpiryOwners_.insert(OwnerExpiryEntry{
          .time = *after,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
  }
  return result;
}

void DeterministicMultiQueue::_eraseQueueExpiryOwner(
    const std::string& jobKey,
    const std::string& queueKey,
    const DeterministicQueue& queue) {
  const std::optional<int64_t> earliest = queue.earliestAutoNackAfterUnixMicros();
  if (earliest.has_value()) {
    queueExpiryOwners_.erase(OwnerExpiryEntry{
        .time = *earliest,
        .jobKey = &jobKey,
        .ownerKey = &queueKey,
    });
  }
  // A no-op for a plain queue, which has no ready owner entry.
  const std::optional<int64_t> readyEarliest =
      queue.earliestReadyDeadlineUnixMicros();
  if (readyEarliest.has_value()) {
    promiseReadyOwners_.erase(OwnerExpiryEntry{
        .time = *readyEarliest,
        .jobKey = &jobKey,
        .ownerKey = &queueKey,
    });
  }
}

namespace {

/** The first key of an arena's root-deadline index, or nullopt. */
std::optional<int64_t> earliestRootDeadline(const PromiseArena& arena) {
  if (arena.promiseRootIdsByDeadline().empty()) {
    return std::nullopt;
  }
  return arena.promiseRootIdsByDeadline().begin()->first;
}

}  // namespace

template <typename Callable>
std::invoke_result_t<Callable&>
DeterministicMultiQueue::_withPromiseDeadlineTracked(
    PromiseArena* const arena,
    Callable&& callable) {
  const auto arenaIt = promiseArenasByNamespace_.find(arena->namespaceKey());
  if (arenaIt == promiseArenasByNamespace_.end() || &arenaIt->second != arena) {
    ABSL_LOG(ERROR) << "promise arena call on an arena its key does not name: "
                    << "job_id=" << arena->namespaceKey().jobId
                    << " namespace_id=" << arena->namespaceKey().namespaceId;
    return absl::InternalError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s does not name the "
            "arena being called",
            arena->namespaceKey().jobId,
            arena->namespaceKey().namespaceId));
  }
  const std::optional<int64_t> before = earliestRootDeadline(*arena);
  std::invoke_result_t<Callable&> result = callable();
  const std::optional<int64_t> after = earliestRootDeadline(*arena);
  if (before != after) {
    if (before.has_value()) {
      promiseDeadlineOwners_.erase(OwnerExpiryEntry{
          .time = *before,
          .jobKey = &arenaIt->first.jobId,
          .ownerKey = &arenaIt->first.namespaceId,
      });
    }
    if (after.has_value()) {
      promiseDeadlineOwners_.insert(OwnerExpiryEntry{
          .time = *after,
          .jobKey = &arenaIt->first.jobId,
          .ownerKey = &arenaIt->first.namespaceId,
      });
    }
  }
  return result;
}

absl::StatusOr<DeterministicMultiQueue::GathererTicketOwner>
DeterministicMultiQueue::_gathererTicketOwner(const GathererKey& gathererKey) {
  const auto jobIt = jobsById_.find(gathererKey.jobId);
  if (jobIt != jobsById_.end()) {
    const auto gathererIt =
        jobIt->second.gatherersById.find(gathererKey.gathererId);
    if (gathererIt != jobIt->second.gatherersById.end()) {
      return GathererTicketOwner{
          .jobKey = &jobIt->first,
          .gathererKey = &gathererIt->first,
          .state = &gathererIt->second,
      };
    }
  }
  ABSL_LOG(ERROR) << "gatherer missing for a ticket change: gatherer_key="
                  << gathererKey.jobId << ":" << gathererKey.gathererId;
  return absl::InternalError(
      absl::StrFormat(
          "gatherer_key=%s:%s missing for a ticket change",
          gathererKey.jobId,
          gathererKey.gathererId));
}

std::optional<int64_t> DeterministicMultiQueue::_earliestTicketExpiry(
    const GathererState& gathererState) {
  std::optional<int64_t> earliest;
  if (!gathererState.parentTicketExpiries.empty()) {
    earliest = gathererState.parentTicketExpiries.begin()->time;
  }
  if (!gathererState.childTicketExpiries.empty()) {
    const int64_t childTime = gathererState.childTicketExpiries.begin()->time;
    if (!earliest.has_value() || childTime < *earliest) {
      earliest = childTime;
    }
  }
  return earliest;
}

void DeterministicMultiQueue::_updateGathererExpiryOwner(
    const GathererTicketOwner& owner,
    const std::optional<int64_t> before) {
  const std::optional<int64_t> after = _earliestTicketExpiry(*owner.state);
  if (before == after) {
    return;
  }
  if (before.has_value()) {
    gathererExpiryOwners_.erase(OwnerExpiryEntry{
        .time = *before,
        .jobKey = owner.jobKey,
        .ownerKey = owner.gathererKey,
    });
  }
  if (after.has_value()) {
    gathererExpiryOwners_.insert(OwnerExpiryEntry{
        .time = *after,
        .jobKey = owner.jobKey,
        .ownerKey = owner.gathererKey,
    });
  }
}

void DeterministicMultiQueue::_insertParentTicket(
    const GathererTicketOwner& owner,
    std::string masterMessageId,
    GathererParentTicketState ticket) {
  const std::optional<int64_t> before = _earliestTicketExpiry(*owner.state);
  const int64_t expiresAtUnixMicros = ticket.expiresAtUnixMicros;
  const auto [ticketIt, inserted] =
      owner.state->parentTicketsByMasterMessageId.insert(
          {std::move(masterMessageId), std::move(ticket)});
  if (!inserted) {
    return;
  }
  owner.state->parentTicketExpiries.insert(TicketExpiryEntry{
      .time = expiresAtUnixMicros,
      .key = &ticketIt->first,
  });
  _updateGathererExpiryOwner(owner, before);
}

DeterministicMultiQueue::ParentTicketTable::iterator
DeterministicMultiQueue::_eraseParentTicket(
    const GathererTicketOwner& owner,
    const ParentTicketTable::iterator ticketIt) {
  const std::optional<int64_t> before = _earliestTicketExpiry(*owner.state);
  owner.state->parentTicketExpiries.erase(TicketExpiryEntry{
      .time = ticketIt->second.expiresAtUnixMicros,
      .key = &ticketIt->first,
  });
  const auto nextIt =
      owner.state->parentTicketsByMasterMessageId.erase(ticketIt);
  _updateGathererExpiryOwner(owner, before);
  return nextIt;
}

void DeterministicMultiQueue::_insertChildTicket(
    const GathererTicketOwner& owner,
    std::string childToken,
    GathererChildTicketState ticket) {
  const std::optional<int64_t> before = _earliestTicketExpiry(*owner.state);
  const int64_t expiresAtUnixMicros = ticket.expiresAtUnixMicros;
  const auto [ticketIt, inserted] = owner.state->childTicketsByChildToken.insert(
      {std::move(childToken), std::move(ticket)});
  if (!inserted) {
    return;
  }
  owner.state->childTicketExpiries.insert(TicketExpiryEntry{
      .time = expiresAtUnixMicros,
      .key = &ticketIt->first,
  });
  _updateGathererExpiryOwner(owner, before);
}

DeterministicMultiQueue::ChildTicketTable::iterator
DeterministicMultiQueue::_eraseChildTicket(
    const GathererTicketOwner& owner,
    const ChildTicketTable::iterator ticketIt) {
  const std::optional<int64_t> before = _earliestTicketExpiry(*owner.state);
  owner.state->childTicketExpiries.erase(TicketExpiryEntry{
      .time = ticketIt->second.expiresAtUnixMicros,
      .key = &ticketIt->first,
  });
  const auto nextIt = owner.state->childTicketsByChildToken.erase(ticketIt);
  _updateGathererExpiryOwner(owner, before);
  return nextIt;
}

void DeterministicMultiQueue::_eraseJobExpiryIndexes(
    const std::map<std::string, JobState>::iterator jobIt) {
  for (const auto& [queueId, queue] : jobIt->second.queuesById) {
    _eraseQueueExpiryOwner(jobIt->first, queueId, *queue);
  }
  for (auto& [gathererId, gathererState] : jobIt->second.gatherersById) {
    const std::optional<int64_t> earliest = _earliestTicketExpiry(gathererState);
    if (earliest.has_value()) {
      gathererExpiryOwners_.erase(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &jobIt->first,
          .ownerKey = &gathererId,
      });
    }
    gathererState.parentTicketExpiries.clear();
    gathererState.childTicketExpiries.clear();
  }
}

void DeterministicMultiQueue::_rebuildExpiryIndexes() {
  queueExpiryOwners_.clear();
  gathererExpiryOwners_.clear();
  for (auto& [jobId, jobState] : jobsById_) {
    for (const auto& [queueId, queue] : jobState.queuesById) {
      const std::optional<int64_t> earliest =
          queue->earliestAutoNackAfterUnixMicros();
      if (earliest.has_value()) {
        queueExpiryOwners_.insert(OwnerExpiryEntry{
            .time = *earliest,
            .jobKey = &jobId,
            .ownerKey = &queueId,
        });
      }
    }
    for (auto& [gathererId, gathererState] : jobState.gatherersById) {
      gathererState.parentTicketExpiries.clear();
      gathererState.childTicketExpiries.clear();
      for (const auto& [masterMessageId, ticket] :
           gathererState.parentTicketsByMasterMessageId) {
        gathererState.parentTicketExpiries.insert(TicketExpiryEntry{
            .time = ticket.expiresAtUnixMicros,
            .key = &masterMessageId,
        });
      }
      for (const auto& [childToken, ticket] :
           gathererState.childTicketsByChildToken) {
        gathererState.childTicketExpiries.insert(TicketExpiryEntry{
            .time = ticket.expiresAtUnixMicros,
            .key = &childToken,
        });
      }
      const std::optional<int64_t> earliest = _earliestTicketExpiry(gathererState);
      if (earliest.has_value()) {
        gathererExpiryOwners_.insert(OwnerExpiryEntry{
            .time = *earliest,
            .jobKey = &jobId,
            .ownerKey = &gathererId,
        });
      }
    }
  }
}

namespace {

bool sameExpiryEntry(
    const TicketExpiryEntry& left,
    const TicketExpiryEntry& right) {
  return left.time == right.time && left.key == right.key;
}

bool sameExpiryEntry(
    const OwnerExpiryEntry& left,
    const OwnerExpiryEntry& right) {
  return left.time == right.time && left.jobKey == right.jobKey &&
         left.ownerKey == right.ownerKey;
}

/**
 * A ticket entry as text. Reads the key only for an entry recomputed from the
 * maps; a maintained entry may hold a stale pointer, so it shows addresses.
 */
std::string describeExpiryEntry(
    const TicketExpiryEntry& entry,
    const bool readKeys) {
  if (!readKeys) {
    return absl::StrFormat("(time=%d key at %p)", entry.time, entry.key);
  }
  return absl::StrFormat(
      "(time=%d key=%s at %p)", entry.time, *entry.key, entry.key);
}

/** An owner entry as text; `readKeys` as for a ticket entry. */
std::string describeExpiryEntry(
    const OwnerExpiryEntry& entry,
    const bool readKeys) {
  if (!readKeys) {
    return absl::StrFormat(
        "(time=%d job at %p owner at %p)",
        entry.time,
        entry.jobKey,
        entry.ownerKey);
  }
  return absl::StrFormat(
      "(time=%d job=%s at %p owner=%s at %p)",
      entry.time,
      *entry.jobKey,
      entry.jobKey,
      *entry.ownerKey,
      entry.ownerKey);
}

/**
 * Internal when a maintained expiry index differs from the one recomputed
 * from the maps, naming the first difference. Compares times and pointer
 * values, so a pointer at a stale copy of a key is a difference.
 */
template <typename Set>
absl::Status compareExpiryIndex(
    const absl::string_view indexName,
    const Set& expected,
    const Set& actual) {
  if (expected.size() != actual.size()) {
    ABSL_LOG(ERROR) << "expiry index " << indexName << " holds "
                    << actual.size() << " entries, expected "
                    << expected.size();
    return absl::InternalError(
        absl::StrFormat(
            "expiry index %s holds %d entries, expected %d",
            indexName,
            actual.size(),
            expected.size()));
  }
  auto expectedIt = expected.begin();
  auto actualIt = actual.begin();
  for (; expectedIt != expected.end(); ++expectedIt, ++actualIt) {
    if (!sameExpiryEntry(*expectedIt, *actualIt)) {
      ABSL_LOG(ERROR) << "expiry index " << indexName << " holds "
                      << describeExpiryEntry(*actualIt, false)
                      << ", expected " << describeExpiryEntry(*expectedIt, true);
      return absl::InternalError(
          absl::StrFormat(
              "expiry index %s holds %s, expected %s",
              indexName,
              describeExpiryEntry(*actualIt, false),
              describeExpiryEntry(*expectedIt, true)));
    }
  }
  return absl::OkStatus();
}

}  // namespace

absl::Status DeterministicMultiQueue::checkExpiryIndexesForTest() const {
  OwnerExpirySet<> expectedQueueOwners;
  OwnerExpirySet<> expectedGathererOwners;
  for (const auto& [jobId, jobState] : jobsById_) {
    for (const auto& [queueId, queue] : jobState.queuesById) {
      const std::optional<int64_t> earliest =
          queue->earliestAutoNackAfterUnixMicros();
      if (earliest.has_value()) {
        expectedQueueOwners.insert(OwnerExpiryEntry{
            .time = *earliest,
            .jobKey = &jobId,
            .ownerKey = &queueId,
        });
      }
    }
    for (const auto& [gathererId, gathererState] : jobState.gatherersById) {
      TicketExpirySet<> expectedParents;
      for (const auto& [masterMessageId, ticket] :
           gathererState.parentTicketsByMasterMessageId) {
        expectedParents.insert(TicketExpiryEntry{
            .time = ticket.expiresAtUnixMicros,
            .key = &masterMessageId,
        });
      }
      TicketExpirySet<> expectedChildren;
      for (const auto& [childToken, ticket] :
           gathererState.childTicketsByChildToken) {
        expectedChildren.insert(TicketExpiryEntry{
            .time = ticket.expiresAtUnixMicros,
            .key = &childToken,
        });
      }
      const std::string gathererName =
          absl::StrFormat("%s:%s", jobId, gathererId);
      const absl::Status parentStatus = compareExpiryIndex(
          absl::StrFormat("parent tickets of gatherer %s", gathererName),
          expectedParents,
          gathererState.parentTicketExpiries);
      if (!parentStatus.ok()) {
        return parentStatus;
      }
      const absl::Status childStatus = compareExpiryIndex(
          absl::StrFormat("child tickets of gatherer %s", gathererName),
          expectedChildren,
          gathererState.childTicketExpiries);
      if (!childStatus.ok()) {
        return childStatus;
      }
      const std::optional<int64_t> earliest = _earliestTicketExpiry(gathererState);
      if (earliest.has_value()) {
        expectedGathererOwners.insert(OwnerExpiryEntry{
            .time = *earliest,
            .jobKey = &jobId,
            .ownerKey = &gathererId,
        });
      }
    }
  }
  const absl::Status queueStatus = compareExpiryIndex(
      "queue owners", expectedQueueOwners, queueExpiryOwners_);
  if (!queueStatus.ok()) {
    return queueStatus;
  }
  return compareExpiryIndex(
      "gatherer owners",
      expectedGathererOwners,
      gathererExpiryOwners_);
}

uint64_t DeterministicMultiQueue::lastNackExpiredVisitCount() const {
  return lastNackExpiredVisitCount_;
}

void DeterministicMultiQueue::_rebuildPromiseIndexes() {
  promiseDeadlineOwners_.clear();
  promiseReadyOwners_.clear();
  const auto insertReadyOwner = [this](const QueueKey& queueKey) {
    const auto jobIt = jobsById_.find(queueKey.jobId);
    if (jobIt == jobsById_.end()) {
      return;
    }
    const auto queueIt = jobIt->second.queuesById.find(queueKey.queueId);
    if (queueIt == jobIt->second.queuesById.end()) {
      return;
    }
    const std::optional<int64_t> earliest =
        queueIt->second->earliestReadyDeadlineUnixMicros();
    if (earliest.has_value()) {
      promiseReadyOwners_.insert(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
  };
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    const std::optional<int64_t> earliest = earliestRootDeadline(arena);
    if (earliest.has_value()) {
      promiseDeadlineOwners_.insert(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &namespaceKey.jobId,
          .ownerKey = &namespaceKey.namespaceId,
      });
    }
    insertReadyOwner(
        QueueKey{.jobId = namespaceKey.jobId, .queueId = arena.taskQueueId()});
    // Restore has checked that every namespace has its task queue; a
    // missing one holds no delivery.
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> taskQueue =
        _getPromiseTaskQueue(arena);
    const std::shared_ptr<DeterministicQueue> queue =
        taskQueue.ok() ? *taskQueue : nullptr;
    arena.rebuildReclaimCandidates(
        [&queue](const absl::string_view messageId) {
          return queue != nullptr && queue->contains(messageId);
        },
        _linkedServiceReclaim(namespaceKey.jobId));
  }
  for (const auto& [callQueueKey, calleeKey] : promiseNamespaceByCallQueue_) {
    insertReadyOwner(callQueueKey);
  }
}

absl::Status DeterministicMultiQueue::checkPromiseIndexesForTest() const {
  OwnerExpirySet<> expectedDeadlineOwners;
  OwnerExpirySet<> expectedReadyOwners;
  const auto insertReadyOwner = [this, &expectedReadyOwners](
                                    const QueueKey& queueKey) {
    const auto jobIt = jobsById_.find(queueKey.jobId);
    if (jobIt == jobsById_.end()) {
      return;
    }
    const auto queueIt = jobIt->second.queuesById.find(queueKey.queueId);
    if (queueIt == jobIt->second.queuesById.end()) {
      return;
    }
    const std::optional<int64_t> earliest =
        queueIt->second->earliestReadyDeadlineUnixMicros();
    if (earliest.has_value()) {
      expectedReadyOwners.insert(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &jobIt->first,
          .ownerKey = &queueIt->first,
      });
    }
  };
  for (const auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    const std::optional<int64_t> earliest = earliestRootDeadline(arena);
    if (earliest.has_value()) {
      expectedDeadlineOwners.insert(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &namespaceKey.jobId,
          .ownerKey = &namespaceKey.namespaceId,
      });
    }
    insertReadyOwner(
        QueueKey{.jobId = namespaceKey.jobId, .queueId = arena.taskQueueId()});
  }
  for (const auto& [callQueueKey, calleeKey] : promiseNamespaceByCallQueue_) {
    insertReadyOwner(callQueueKey);
  }
  const absl::Status deadlineStatus = compareExpiryIndex(
      "promise root-deadline owners",
      expectedDeadlineOwners,
      promiseDeadlineOwners_);
  if (!deadlineStatus.ok()) {
    return deadlineStatus;
  }
  const absl::Status readyStatus = compareExpiryIndex(
      "promise ready-deadline owners", expectedReadyOwners, promiseReadyOwners_);
  if (!readyStatus.ok()) {
    return readyStatus;
  }

  // Invariant 1 (Promise state design §8).
  for (const auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> taskQueue =
        _getPromiseTaskQueue(arena);
    if (!taskQueue.ok()) {
      return taskQueue.status();
    }
    const std::shared_ptr<DeterministicQueue>& queue = *taskQueue;
    const PromiseQueuedDeliveryCheck isQueued =
        [&queue](const absl::string_view messageId) {
          return queue->contains(messageId);
        };
    const PromiseLinkedServiceReclaim linkedService{
        .isReclaimable = _linkedServiceIsReclaimable(namespaceKey.jobId),
        .reclaim = {},
    };
    for (const auto& [rootId, root] : arena.rootsById()) {
      if (arena.reclaimCandidates().contains(rootId) ||
          !arena.isReclaimable(rootId, isQueued, linkedService)) {
        continue;
      }
      if (root.kind == PromiseRootKind::kCall && root.linkedRoot.has_value()) {
        const PromiseArena* const calleeArena =
            findPromiseArena(PromiseNamespaceKey{
                .jobId = namespaceKey.jobId,
                .namespaceId = root.linkedRoot->namespaceId,
            });
        if (calleeArena != nullptr &&
            calleeArena->serviceReclaimCandidates().contains(
                root.linkedRoot->rootId)) {
          continue;
        }
      }
      ABSL_LOG(ERROR) << "reclaimable promise root is no reclaim candidate: "
                      << "job_id=" << namespaceKey.jobId
                      << " namespace_id=" << namespaceKey.namespaceId
                      << " root_id=" << rootId.toString();
      return absl::InternalError(
          absl::StrFormat(
              "promise namespace job_id=%s namespace_id=%s: reclaimable "
              "root_id=%s is not a reclaim candidate",
              namespaceKey.jobId,
              namespaceKey.namespaceId,
              rootId.toString()));
    }
  }
  return absl::OkStatus();
}

uint64_t DeterministicMultiQueue::lastPromiseTickVisitCount() const {
  return lastPromiseTickStats_.visitCount;
}

const DeterministicMultiQueue::PromiseTickStats&
DeterministicMultiQueue::lastPromiseTickStatsForTest() const {
  return lastPromiseTickStats_;
}

absl::Status DeterministicMultiQueue::createJobId(
    const absl::string_view jobId,
    const absl::string_view connectionIdKey) {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  if (connectionIdKey.size() != kConnectionIdKeySize) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "connection_id_key must be %d bytes for job_id=%s, got %d bytes",
            kConnectionIdKeySize,
            jobId,
            connectionIdKey.size()));
  }
  // A repeat keeps the first key (multi-queue design §6.1).
  const auto [jobIt, inserted] =
      jobsById_.try_emplace(std::string(jobId), JobState{});
  if (inserted) {
    jobIt->second.connectionIdKey = std::string(connectionIdKey);
  }
  return absl::OkStatus();
}

absl::StatusOr<std::string> DeterministicMultiQueue::findConnectionIdKey(
    const absl::string_view jobId) const {
  const auto jobIt = jobsById_.find(std::string(jobId));
  if (jobIt == jobsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("job not found for job_id=%s", jobId));
  }
  return jobIt->second.connectionIdKey;
}

folly::coro::Task<absl::Status> DeterministicMultiQueue::co_deleteJobId(
    const absl::string_view jobId,
    const bool cascade) {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    co_return jobIdStatus;
  }

  const auto jobIt = jobsById_.find(std::string(jobId));
  if (jobIt == jobsById_.end()) {
    co_return absl::OkStatus();
  }

  const size_t queueCount = jobIt->second.queuesById.size();
  const size_t nodeCount = jobIt->second.nodeIds.size();
  const size_t scattererCount = jobIt->second.scatterersById.size();
  const size_t gathererCount = jobIt->second.gatherersById.size();
  size_t gathererParentTicketCount = 0;
  size_t gathererChildTicketCount = 0;
  for (const auto& [gathererId, gathererState] : jobIt->second.gatherersById) {
    (void)gathererId;
    gathererParentTicketCount += gathererState.parentTicketsByMasterMessageId.size();
    gathererChildTicketCount += gathererState.childTicketsByChildToken.size();
  }
  const size_t connectionCount = jobIt->second.connectionIds.size();

  if (!cascade) {
    if (queueCount != 0 || nodeCount != 0 || connectionCount != 0 ||
        scattererCount != 0 || gathererCount != 0 ||
        gathererParentTicketCount != 0 || gathererChildTicketCount != 0) {
      co_return absl::FailedPreconditionError(
          absl::StrFormat(
              "job_id=%s still owns queue_count=%d node_count=%d connection_count=%d "
              "scatterer_count=%d gatherer_count=%d gatherer_parent_ticket_count=%d "
              "gatherer_child_ticket_count=%d",
              jobId,
              queueCount,
              nodeCount,
              connectionCount,
              scattererCount,
              gathererCount,
              gathererParentTicketCount,
              gathererChildTicketCount));
    }
    _deletePromiseNamespacesOfJob(jobId);
    _eraseJobExpiryIndexes(jobIt);
    jobsById_.erase(jobIt);
    co_return absl::OkStatus();
  }

  std::vector<std::shared_ptr<DeterministicQueue>> queuesToDelete;
  queuesToDelete.reserve(queueCount);
  for (const auto& [queueId, queue] : jobIt->second.queuesById) {
    (void)queueId;
    queuesToDelete.push_back(queue);
  }

  for (const std::string& connectionId : jobIt->second.connectionIds) {
    const size_t erased = connectionBindingsById_.erase(connectionId);
    if (erased != 1) {
      co_return absl::InternalError(
          absl::StrFormat(
              "connection_id missing during cascade job delete: %s",
              secretFingerprint(connectionId)));
    }
  }

  for (const std::string& nodeId : jobIt->second.nodeIds) {
    const auto nodeIt = nodeBindingsById_.find(nodeId);
    if (nodeIt == nodeBindingsById_.end()) {
      co_return absl::InternalError(
          absl::StrFormat(
              "node_id missing during cascade job delete: %s",
              nodeId));
    }
    if (nodeIt->second.jobId != jobId) {
      co_return absl::InternalError(
          absl::StrFormat(
              "node_id=%s bound to unexpected job_id=%s during job delete for job_id=%s",
              nodeId,
              nodeIt->second.jobId,
              jobId));
    }
    nodeBindingsById_.erase(nodeIt);
  }

  _deletePromiseNamespacesOfJob(jobId);
  // The job's queues and gatherers leave the expiry indexes before their
  // keys go; the queues deleted below are then in no index.
  _eraseJobExpiryIndexes(jobIt);
  jobsById_.erase(jobIt);

  std::vector<folly::coro::Task<absl::Status>> deleteTasks;
  deleteTasks.reserve(queuesToDelete.size());
  for (const std::shared_ptr<DeterministicQueue>& queue : queuesToDelete) {
    deleteTasks.push_back(queue->co_deleteQueueState());
  }

  const std::vector<absl::Status> deleteStatuses =
      co_await folly::coro::collectAllRange(std::move(deleteTasks));
  for (const absl::Status& status : deleteStatuses) {
    if (!status.ok()) {
      co_return status;
    }
  }

  co_return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::createNodeId(
    const absl::string_view nodeId,
    const absl::string_view jobId) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }

  const absl::StatusOr<JobState*> job = _getJobById(jobId);
  if (!job.ok()) {
    return job.status();
  }

  auto nodeIt = nodeBindingsById_.find(std::string(nodeId));
  if (nodeIt != nodeBindingsById_.end()) {
    if (nodeIt->second.jobId == jobId) {
      (*job)->nodeIds.insert(std::string(nodeId));
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s already bound to job_id=%s",
            nodeId,
            nodeIt->second.jobId));
  }

  nodeBindingsById_.insert(
      {std::string(nodeId),
       NodeBinding{
           .jobId = std::string(jobId),
           .connectionIds = {},
           .connectionIdsByQueueId = {},
       }});
  (*job)->nodeIds.insert(std::string(nodeId));
  return absl::OkStatus();
}

folly::coro::Task<absl::Status> DeterministicMultiQueue::co_deleteNodeId(
    const absl::string_view nodeId,
    const bool cascade) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    co_return nodeIdStatus;
  }

  const auto nodeIt = nodeBindingsById_.find(std::string(nodeId));
  if (nodeIt == nodeBindingsById_.end()) {
    co_return absl::OkStatus();
  }

  const std::string nodeJobId = nodeIt->second.jobId;
  const absl::StatusOr<JobState*> job = _getJobById(nodeJobId);
  if (!job.ok()) {
    co_return absl::Status(
        job.status().code(),
        absl::StrFormat(
            "node_id=%s references missing job_id=%s",
            nodeId,
            nodeJobId));
  }

  const size_t connectionCount = nodeIt->second.connectionIds.size();

  if (!cascade) {
    if (connectionCount != 0) {
      co_return absl::FailedPreconditionError(
          absl::StrFormat(
              "node_id=%s still owns connection_count=%d",
              nodeId,
              connectionCount));
    }

    const size_t erasedFromJob = (*job)->nodeIds.erase(std::string(nodeId));
    if (erasedFromJob != 1) {
      co_return absl::InternalError(
          absl::StrFormat(
              "node_id=%s missing from job_id=%s reverse index",
              nodeId,
              nodeJobId));
    }
    nodeBindingsById_.erase(nodeIt);
    _removeNodeFromPromiseNamespace(nodeId);
    co_return absl::OkStatus();
  }

  std::map<std::string, std::set<std::string>> queueConnectionsByQueueId;
  for (const std::string& connectionId : nodeIt->second.connectionIds) {
    const auto bindingIt = connectionBindingsById_.find(connectionId);
    if (bindingIt == connectionBindingsById_.end()) {
      co_return absl::InternalError(
          absl::StrFormat(
              "connection_id=%s missing during node cascade delete",
              secretFingerprint(connectionId)));
    }
    if (!bindingIt->second.queueKey.has_value()) {
      continue;
    }
    queueConnectionsByQueueId[bindingIt->second.queueKey->queueId].insert(
        connectionId);
  }

  // Every queue is nacked, in queue id order, before the first failure is
  // returned; each queue stops at its own first failure.
  std::vector<absl::Status> nackStatuses;
  nackStatuses.reserve(queueConnectionsByQueueId.size());
  for (const auto& [queueId, connectionIds] : queueConnectionsByQueueId) {
    const auto queueIt = (*job)->queuesById.find(queueId);
    if (queueIt == (*job)->queuesById.end()) {
      co_return absl::InternalError(
          absl::StrFormat(
              "queue_id=%s missing for node_id=%s during cascade node delete",
              queueId,
              nodeId));
    }
    const std::shared_ptr<DeterministicQueue>& queue = queueIt->second;
    nackStatuses.push_back(_withQueueExpiryTracked(
        QueueKey{.jobId = nodeJobId, .queueId = queueId},
        queue.get(),
        [&queue, &connectionIds] {
          for (const std::string& connectionId : connectionIds) {
            const absl::Status nackStatus = queue->nackAll(connectionId);
            if (!nackStatus.ok()) {
              return nackStatus;
            }
          }
          return absl::OkStatus();
        }));
  }

  for (const absl::Status& status : nackStatuses) {
    if (!status.ok()) {
      co_return status;
    }
  }

  for (const auto& [queueId, connectionIds] : queueConnectionsByQueueId) {
    auto queueConnectionsIt = (*job)->connectionIdsByQueueId.find(queueId);
    if (queueConnectionsIt == (*job)->connectionIdsByQueueId.end()) {
      co_return absl::InternalError(
          absl::StrFormat(
              "job_id=%s missing queue reverse index for queue_id=%s during node delete",
              nodeJobId,
              queueId));
    }

    for (const std::string& connectionId : connectionIds) {
      const size_t erasedQueueConnection = queueConnectionsIt->second.erase(connectionId);
      if (erasedQueueConnection != 1) {
        co_return absl::InternalError(
            absl::StrFormat(
                "connection_id=%s missing from job queue reverse index during node delete",
                secretFingerprint(connectionId)));
      }
    }

    if (queueConnectionsIt->second.empty()) {
      (*job)->connectionIdsByQueueId.erase(queueConnectionsIt);
    }
  }

  for (const std::string& connectionId : nodeIt->second.connectionIds) {
    const size_t erasedBinding = connectionBindingsById_.erase(connectionId);
    if (erasedBinding != 1) {
      co_return absl::InternalError(
          absl::StrFormat(
              "connection_id=%s missing during node cascade delete",
              secretFingerprint(connectionId)));
    }
    (*job)->connectionIds.erase(connectionId);
  }

  const size_t erasedFromJob = (*job)->nodeIds.erase(std::string(nodeId));
  if (erasedFromJob != 1) {
    co_return absl::InternalError(
        absl::StrFormat(
            "node_id=%s missing from job_id=%s reverse index",
            nodeId,
            nodeJobId));
  }

  nodeBindingsById_.erase(nodeIt);
  _removeNodeFromPromiseNamespace(nodeId);
  co_return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::createQueue(
    const absl::string_view jobId,
    const absl::string_view queueId,
    const int64_t pendingAckMaxDurationMillis,
    const QueueKind queueKind) {
  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(queueId),
  };
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }

  const absl::StatusOr<JobState*> job = _getJobById(jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto queueIt = (*job)->queuesById.find(queueKey.queueId);
  if (queueIt != (*job)->queuesById.end()) {
    const auto kindIt = (*job)->queueKindsById.find(queueKey.queueId);
    if (kindIt == (*job)->queueKindsById.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "queue=%s missing queue kind metadata", _formatQueueKey(queueKey)));
    }
    if (kindIt->second != queueKind) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "queue=%s already configured with queue_kind=%d (requested=%d)",
              _formatQueueKey(queueKey),
              static_cast<int>(kindIt->second),
              static_cast<int>(queueKind)));
    }
    if (queueIt->second->pendingAckMaxDurationMillis() !=
        pendingAckMaxDurationMillis) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "queue=%s already configured with pending_ack_max_duration_millis=%d "
              "(requested=%d)",
              _formatQueueKey(queueKey),
              queueIt->second->pendingAckMaxDurationMillis(),
              pendingAckMaxDurationMillis));
    }
    (*job)->connectionIdsByQueueId.try_emplace(
        queueKey.queueId, std::set<std::string>());
    return absl::OkStatus();
  }

  const auto queue = std::make_shared<DeterministicQueue>(
      pendingAckMaxDurationMillis, _formatQueueKey(queueKey));
  (*job)->queuesById.try_emplace(queueKey.queueId, queue);
  (*job)->queueKindsById.try_emplace(queueKey.queueId, queueKind);
  (*job)->connectionIdsByQueueId.try_emplace(
      queueKey.queueId, std::set<std::string>());
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::deleteQueue(
    const absl::string_view jobId,
    const absl::string_view queueId) {
  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(queueId),
  };
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  // A Promise namespace task queue is removed only with its arena, by
  // DeleteJobId.
  const PromiseArena* const arena = _findPromiseArenaByReservedQueue(queueKey);
  if (arena != nullptr) {
    ABSL_LOG(WARNING) << "deleteQueue rejected for a promise namespace "
                      << "reserved queue: " << _formatQueueKey(queueKey)
                      << " namespace_id=" << arena->namespaceKey().namespaceId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "queue %s is a reserved queue of promise namespace job_id=%s "
            "namespace_id=%s; it is removed only by DeleteJobId",
            _formatQueueKey(queueKey),
            arena->namespaceKey().jobId,
            arena->namespaceKey().namespaceId));
  }

  auto jobIt = jobsById_.find(queueKey.jobId);
  if (jobIt == jobsById_.end()) {
    return absl::OkStatus();
  }

  // A gatherer's delivery queue is removed only with its job, by
  // DeleteJobId: its gatherer keeps using it until then.
  for (const auto& [gathererId, gathererState] : jobIt->second.gatherersById) {
    const GathererKey gathererKey{
        .jobId = queueKey.jobId,
        .gathererId = gathererId,
    };
    if (gathererDeliveryQueueIdFromKey(gathererKey) == queueKey.queueId) {
      ABSL_LOG(WARNING) << "deleteQueue rejected for a gatherer delivery "
                        << "queue: " << _formatQueueKey(queueKey)
                        << " gatherer_id=" << gathererId;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "queue %s is the delivery queue of gatherer_key=%s:%s; it is "
              "removed only by DeleteJobId",
              _formatQueueKey(queueKey),
              gathererKey.jobId,
              gathererKey.gathererId));
    }
  }

  const auto queueIt = jobIt->second.queuesById.find(queueKey.queueId);
  if (queueIt == jobIt->second.queuesById.end()) {
    return absl::OkStatus();
  }

  const auto reverseIndexIt =
      jobIt->second.connectionIdsByQueueId.find(queueKey.queueId);
  if (reverseIndexIt != jobIt->second.connectionIdsByQueueId.end()) {
    for (const std::string& connectionId : reverseIndexIt->second) {
      const auto bindingIt = connectionBindingsById_.find(connectionId);
      if (bindingIt == connectionBindingsById_.end()) {
        return absl::InternalError(
            absl::StrFormat(
                "connection_id missing during deleteQueue: %s",
                secretFingerprint(connectionId)));
      }

      const auto nodeIt = nodeBindingsById_.find(bindingIt->second.nodeId);
      if (nodeIt == nodeBindingsById_.end()) {
        return absl::InternalError(
            absl::StrFormat(
                "node_id missing during deleteQueue for connection_id=%s",
                secretFingerprint(connectionId)));
      }

      auto nodeQueueConnectionsIt =
          nodeIt->second.connectionIdsByQueueId.find(queueKey.queueId);
      if (nodeQueueConnectionsIt == nodeIt->second.connectionIdsByQueueId.end()) {
        return absl::InternalError(
            absl::StrFormat(
                "node reverse index missing queue_id=%s for connection_id=%s",
                queueKey.queueId,
                secretFingerprint(connectionId)));
      }

      const size_t erasedFromNode =
          nodeQueueConnectionsIt->second.erase(connectionId);
      if (erasedFromNode != 1) {
        return absl::InternalError(
            absl::StrFormat(
                "connection_id=%s missing from node reverse index",
                secretFingerprint(connectionId)));
      }
      if (nodeQueueConnectionsIt->second.empty()) {
        nodeIt->second.connectionIdsByQueueId.erase(nodeQueueConnectionsIt);
      }
      nodeIt->second.connectionIds.erase(connectionId);

      connectionBindingsById_.erase(bindingIt);
      jobIt->second.connectionIds.erase(connectionId);
    }
    jobIt->second.connectionIdsByQueueId.erase(reverseIndexIt);
  }

  _eraseQueueExpiryOwner(jobIt->first, queueIt->first, *queueIt->second);
  jobIt->second.queuesById.erase(queueIt);
  jobIt->second.queueKindsById.erase(queueKey.queueId);
  return absl::OkStatus();
}

absl::StatusOr<bool> DeterministicMultiQueue::isQueueEmpty(
    const absl::string_view jobId,
    const absl::string_view queueId) const {
  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(queueId),
  };
  const absl::StatusOr<std::shared_ptr<const DeterministicQueue>> queue =
      _getQueueByKey(queueKey);
  if (!queue.ok()) {
    return queue.status();
  }
  return (*queue)->empty();
}

absl::StatusOr<DeterministicMultiQueue::QueueStats>
DeterministicMultiQueue::getQueueStats(
    const absl::string_view jobId,
    const absl::string_view queueId) const {
  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(queueId),
  };
  const absl::StatusOr<std::shared_ptr<const DeterministicQueue>> queue =
      _getQueueByKey(queueKey);
  if (!queue.ok()) {
    return queue.status();
  }

  const DeterministicQueue::QueueStats queueStats = (*queue)->stats();
  return QueueStats{
      .readyCount = queueStats.readyCount,
      .pendingCount = queueStats.pendingCount,
      .totalTrackedCount = queueStats.totalTrackedCount,
      .expiredDropCount = queueStats.expiredDropCount,
      .attemptCapDropCount = queueStats.attemptCapDropCount,
  };
}

absl::Status DeterministicMultiQueue::createConnection(
    const absl::string_view connectionId,
    const absl::string_view nodeId,
    const absl::string_view jobId,
    const absl::string_view queueId,
    const ConnectionType connectionType,
    const int32_t maxConcurrency) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  // Multi-queue design §5 item 3: a consumer's maxConcurrency, 0 otherwise.
  if (maxConcurrency < 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "connection_id=%s: max_concurrency must be >= 0, got %d",
            secretFingerprint(connectionId),
            maxConcurrency));
  }
  if (connectionType != ConnectionType::kConsumer && maxConcurrency != 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "connection_id=%s: max_concurrency is a consumer's; it must be 0 "
            "for type=%d, got %d",
            secretFingerprint(connectionId),
            static_cast<int>(connectionType),
            maxConcurrency));
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }

  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(queueId),
  };
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
      _getQueueByKey(queueKey);
  if (!queue.ok()) {
    return queue.status();
  }

  // Only the state machine enqueues on a Promise namespace task queue. A
  // producer there could use up message ids that the
  // namespace reads as already run. A call queue takes producer bindings,
  // whose only write is CreateCall (checked below, once the node is known).
  if (connectionType == ConnectionType::kProducer &&
      _findPromiseArenaByCallQueue(queueKey) == nullptr) {
    const PromiseArena* const arena = _findPromiseArenaByReservedQueue(queueKey);
    if (arena != nullptr) {
      ABSL_LOG(WARNING) << "createConnection rejected a producer on a promise "
                        << "namespace reserved queue: " << _formatQueueKey(queueKey)
                        << " connection_id=" << secretFingerprint(connectionId)
                        << " namespace_id=" << arena->namespaceKey().namespaceId;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "queue %s is a reserved queue of promise namespace job_id=%s "
              "namespace_id=%s; it does not accept producer connections",
              _formatQueueKey(queueKey),
              arena->namespaceKey().jobId,
              arena->namespaceKey().namespaceId));
    }
  }

  const absl::StatusOr<NodeBinding*> node = _getNodeById(nodeId);
  if (!node.ok()) {
    return node.status();
  }
  if ((*node)->jobId != queueKey.jobId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s belongs to job_id=%s, cannot bind to queue job_id=%s",
            nodeId,
            (*node)->jobId,
            queueKey.jobId));
  }

  // Multi-queue design §6.4 item 6: a call queue producer binding only for a
  // node of the call link's producer namespaces.
  if (connectionType == ConnectionType::kProducer) {
    const absl::Status callProducerStatus =
        _checkCallQueueProducer(queueKey, connectionId, nodeId);
    if (!callProducerStatus.ok()) {
      return callProducerStatus;
    }
  }

  // Only nodes of the namespace consume its task and call queues.
  if (connectionType == ConnectionType::kConsumer) {
    const PromiseArena* const arena = _findPromiseArenaByReservedQueue(queueKey);
    if (arena != nullptr) {
      const auto namespaceIt =
          promiseNamespaceByNodeId_.find(std::string(nodeId));
      if (namespaceIt == promiseNamespaceByNodeId_.end() ||
          !(namespaceIt->second == arena->namespaceKey())) {
        ABSL_LOG(WARNING) << "createConnection rejected a consumer outside the "
                          << "promise namespace: " << _formatQueueKey(queueKey)
                          << " connection_id=" << secretFingerprint(connectionId)
                          << " node_id=" << nodeId << " namespace_id="
                          << arena->namespaceKey().namespaceId;
        return absl::FailedPreconditionError(
            absl::StrFormat(
                "queue %s is a reserved queue of promise namespace job_id=%s "
                "namespace_id=%s; node_id=%s is not in that namespace and "
                "cannot consume from it",
                _formatQueueKey(queueKey),
                arena->namespaceKey().jobId,
                arena->namespaceKey().namespaceId,
                nodeId));
      }
    }
  }

  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt != connectionBindingsById_.end()) {
    if (bindingIt->second.nodeId == nodeId &&
        bindingIt->second.queueKey.has_value() &&
        bindingIt->second.queueKey->jobId == queueKey.jobId &&
        bindingIt->second.queueKey->queueId == queueKey.queueId &&
        !bindingIt->second.scattererKey.has_value() &&
        !bindingIt->second.gathererSubportRef.has_value() &&
        bindingIt->second.connectionType == connectionType &&
        bindingIt->second.maxConcurrency == maxConcurrency) {
      bindingIt->second.queueRef = *queue;
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s already bound to node_id=%s queue=%s with type=%d "
            "max_concurrency=%d",
            secretFingerprint(connectionId),
            bindingIt->second.nodeId,
            bindingIt->second.queueKey.has_value()
                ? _formatQueueKey(*(bindingIt->second.queueKey))
                : std::string("<none>"),
            static_cast<int>(bindingIt->second.connectionType),
            bindingIt->second.maxConcurrency));
  }

  connectionBindingsById_.insert(
      {std::string(connectionId),
       ConnectionBinding{
           .nodeId = std::string(nodeId),
           .queueKey = queueKey,
           .gathererSubportRef = std::nullopt,
           .scattererKey = std::nullopt,
           .connectionType = connectionType,
           .queueRef = *queue,
           .maxConcurrency = maxConcurrency,
       }});

  auto jobIt = jobsById_.find(queueKey.jobId);
  if (jobIt == jobsById_.end()) {
    return absl::InternalError(
        absl::StrFormat(
            "job_id disappeared during createConnection: %s", queueKey.jobId));
  }
  jobIt->second.connectionIds.insert(std::string(connectionId));
  jobIt->second.connectionIdsByQueueId[queueKey.queueId].insert(
      std::string(connectionId));

  (*node)->connectionIds.insert(std::string(connectionId));
  (*node)->connectionIdsByQueueId[queueKey.queueId].insert(std::string(connectionId));
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::createGathererSubportConnection(
    const absl::string_view connectionId,
    const absl::string_view nodeId,
    const absl::string_view gathererSubportRef,
    const ConnectionType connectionType) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::StatusOr<GathererSubportRef> parsedGathererSubportRef =
      parseGathererSubportRef(gathererSubportRef);
  if (!parsedGathererSubportRef.ok()) {
    return parsedGathererSubportRef.status();
  }
  const absl::StatusOr<GathererKey> gathererKey =
      _parseGathererLinkRef(parsedGathererSubportRef->gathererLinkRef);
  if (!gathererKey.ok()) {
    return gathererKey.status();
  }
  const absl::StatusOr<NodeBinding*> node = _getNodeById(nodeId);
  if (!node.ok()) {
    return node.status();
  }
  if ((*node)->jobId != gathererKey->jobId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s belongs to job_id=%s, cannot bind to gatherer job_id=%s",
            nodeId,
            (*node)->jobId,
            gathererKey->jobId));
  }
  const absl::StatusOr<JobState*> job = _getJobById(gathererKey->jobId);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey->gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  if (!gathererIt->second.subportNames.contains(parsedGathererSubportRef->subportName)) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer subport does not exist for gatherer_key=%s:%s subport_name=%s",
            gathererKey->jobId,
            gathererKey->gathererId,
            parsedGathererSubportRef->subportName));
  }

  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt != connectionBindingsById_.end()) {
    if (bindingIt->second.nodeId == nodeId &&
        bindingIt->second.gathererSubportRef.has_value() &&
        bindingIt->second.gathererSubportRef->gathererLinkRef ==
            parsedGathererSubportRef->gathererLinkRef &&
        bindingIt->second.gathererSubportRef->subportName ==
            parsedGathererSubportRef->subportName &&
        !bindingIt->second.scattererKey.has_value() &&
        !bindingIt->second.queueKey.has_value() &&
        bindingIt->second.connectionType == connectionType) {
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s already bound with incompatible target/type",
            secretFingerprint(connectionId)));
  }

  connectionBindingsById_.insert(
      {std::string(connectionId),
       ConnectionBinding{
           .nodeId = std::string(nodeId),
           .queueKey = std::nullopt,
           .gathererSubportRef = *parsedGathererSubportRef,
           .scattererKey = std::nullopt,
           .connectionType = connectionType,
           .queueRef = {},
       }});
  (*job)->connectionIds.insert(std::string(connectionId));
  (*node)->connectionIds.insert(std::string(connectionId));
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::createScattererConnection(
    const absl::string_view connectionId,
    const absl::string_view nodeId,
    const ScattererKey& scattererKey) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }

  const absl::StatusOr<NodeBinding*> node = _getNodeById(nodeId);
  if (!node.ok()) {
    return node.status();
  }
  if ((*node)->jobId != scattererKey.jobId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s belongs to job_id=%s, cannot bind to scatterer job_id=%s",
            nodeId,
            (*node)->jobId,
            scattererKey.jobId));
  }
  const absl::StatusOr<JobState*> job = _getJobById(scattererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }
  const auto scattererIt = (*job)->scatterersById.find(scattererKey.scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s does not exist",
            scattererKey.jobId,
            scattererKey.scattererId));
  }

  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt != connectionBindingsById_.end()) {
    if (bindingIt->second.nodeId == nodeId &&
        bindingIt->second.scattererKey.has_value() &&
        bindingIt->second.scattererKey->jobId == scattererKey.jobId &&
        bindingIt->second.scattererKey->scattererId == scattererKey.scattererId &&
        !bindingIt->second.queueKey.has_value() &&
        !bindingIt->second.gathererSubportRef.has_value() &&
        bindingIt->second.connectionType == ConnectionType::kScatterer) {
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s already bound with incompatible scatterer target",
            secretFingerprint(connectionId)));
  }

  connectionBindingsById_.insert(
      {std::string(connectionId),
       ConnectionBinding{
           .nodeId = std::string(nodeId),
           .queueKey = std::nullopt,
           .gathererSubportRef = std::nullopt,
           .scattererKey = scattererKey,
           .connectionType = ConnectionType::kScatterer,
           .queueRef = {},
       }});
  (*job)->connectionIds.insert(std::string(connectionId));
  (*node)->connectionIds.insert(std::string(connectionId));
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::createKvConnection(
    const absl::string_view connectionId,
    const absl::string_view jobId,
    const absl::string_view nodeId,
    const absl::string_view kvName) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status kvNameStatus = KvStoreTable::validateKvName(kvName);
  if (!kvNameStatus.ok()) {
    return kvNameStatus;
  }
  const absl::StatusOr<NodeBinding*> node = _getNodeById(nodeId);
  if (!node.ok()) {
    return node.status();
  }
  // As for the other binds: the attach names the job, and only that job's
  // nodes bind in it.
  if ((*node)->jobId != jobId) {
    ABSL_LOG(WARNING) << "createKvConnection rejected a node of another job: "
                      << "connection_id=" << secretFingerprint(connectionId)
                      << " node_id=" << nodeId << " job_id=" << jobId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s is not a node of job_id=%s", nodeId, jobId));
  }
  // A KV is scoped to the Promise namespace of the operator's node.
  if (!promiseNamespaceByNodeId_.contains(std::string(nodeId))) {
    ABSL_LOG(WARNING) << "createKvConnection rejected a node without a "
                      << "promise namespace: connection_id="
                      << secretFingerprint(connectionId)
                      << " node_id=" << nodeId << " kv_name=" << kvName;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "node_id=%s belongs to no promise namespace; it cannot bind KV "
            "kv_name=%s",
            nodeId,
            kvName));
  }

  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt != connectionBindingsById_.end()) {
    if (bindingIt->second.nodeId == nodeId &&
        bindingIt->second.connectionType == ConnectionType::kKv &&
        bindingIt->second.kvName == kvName) {
      return absl::OkStatus();
    }
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s already bound with an incompatible target",
            secretFingerprint(connectionId)));
  }

  const absl::StatusOr<JobState*> job = _getJobById((*node)->jobId);
  if (!job.ok()) {
    return job.status();
  }
  connectionBindingsById_.insert(
      {std::string(connectionId),
       ConnectionBinding{
           .nodeId = std::string(nodeId),
           .queueKey = std::nullopt,
           .gathererSubportRef = std::nullopt,
           .scattererKey = std::nullopt,
           .connectionType = ConnectionType::kKv,
           .queueRef = {},
           .maxConcurrency = 0,
           .kvName = std::string(kvName),
       }});
  (*job)->connectionIds.insert(std::string(connectionId));
  (*node)->connectionIds.insert(std::string(connectionId));
  // The first binding of a KV creates its store; it outlives its bindings.
  kvStoreTable_.ensureStore(KvStoreKey{
      .namespaceKey = promiseNamespaceByNodeId_.at(std::string(nodeId)),
      .kvName = std::string(kvName),
  });
  ABSL_LOG(INFO) << "KV binding created: connection_id="
                 << secretFingerprint(connectionId) << " node_id=" << nodeId
                 << " kv_name=" << kvName;
  return absl::OkStatus();
}

absl::StatusOr<KvStoreKey> DeterministicMultiQueue::_resolveKvStore(
    const absl::string_view connectionId) const {
  // KV operations are admitted only on a KV binding, and act only on its KV.
  const absl::StatusOr<const ConnectionBinding*> binding =
      _getKvBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  const auto namespaceIt = promiseNamespaceByNodeId_.find((*binding)->nodeId);
  if (namespaceIt == promiseNamespaceByNodeId_.end()) {
    ABSL_LOG(ERROR) << "KV binding whose node has no promise namespace: "
                    << "connection_id=" << secretFingerprint(connectionId)
                    << " node_id=" << (*binding)->nodeId;
    return absl::InternalError(
        absl::StrFormat(
            "KV binding connection_id=%s: node_id=%s belongs to no promise "
            "namespace",
            secretFingerprint(connectionId),
            (*binding)->nodeId));
  }
  return KvStoreKey{
      .namespaceKey = namespaceIt->second,
      .kvName = *(*binding)->kvName,
  };
}

KvOutcome DeterministicMultiQueue::kvCreateIfAbsent(
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  const absl::StatusOr<KvStoreKey> storeKey =
      _resolveKvStore(command.connection_id());
  if (!storeKey.ok()) {
    return KvOutcome{.status = storeKey.status(), .result = {}};
  }
  return kvStoreTable_.createIfAbsent(*storeKey, command, logIndex);
}

KvOutcome DeterministicMultiQueue::kvCompareAndSet(
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  const absl::StatusOr<KvStoreKey> storeKey =
      _resolveKvStore(command.connection_id());
  if (!storeKey.ok()) {
    return KvOutcome{.status = storeKey.status(), .result = {}};
  }
  return kvStoreTable_.compareAndSet(*storeKey, command, logIndex);
}

KvOutcome DeterministicMultiQueue::kvDelete(
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  const absl::StatusOr<KvStoreKey> storeKey =
      _resolveKvStore(command.connection_id());
  if (!storeKey.ok()) {
    return KvOutcome{.status = storeKey.status(), .result = {}};
  }
  return kvStoreTable_.deleteKey(*storeKey, command, logIndex);
}

KvOutcome DeterministicMultiQueue::kvGet(
    const MultiQueueKvGetRequest& request) const {
  const absl::StatusOr<KvStoreKey> storeKey =
      _resolveKvStore(request.connection_id());
  if (!storeKey.ok()) {
    return KvOutcome{.status = storeKey.status(), .result = {}};
  }
  return kvStoreTable_.get(*storeKey, request.key());
}

KvOutcome DeterministicMultiQueue::kvList(
    const MultiQueueKvListRequest& request) const {
  const absl::StatusOr<KvStoreKey> storeKey =
      _resolveKvStore(request.connection_id());
  if (!storeKey.ok()) {
    return KvOutcome{.status = storeKey.status(), .result = {}};
  }
  return kvStoreTable_.list(
      *storeKey, request, FLAGS_braft_opnet_state_machine_kv_max_list_page_bytes);
}

const KvStoreTable& DeterministicMultiQueue::kvStoreTable() const {
  return kvStoreTable_;
}

absl::Status DeterministicMultiQueue::deleteConnection(
    const absl::string_view connectionId) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt == connectionBindingsById_.end()) {
    return absl::OkStatus();
  }

  const std::shared_ptr<DeterministicQueue> queue = bindingIt->second.queueRef.lock();
  if (queue != nullptr) {
    // Only createConnection and restore set a queue reference, and both set
    // the queue key with it.
    if (!bindingIt->second.queueKey.has_value()) {
      ABSL_LOG(ERROR) << "deleteConnection found a queue reference without a "
                      << "queue key: connection_id="
                      << secretFingerprint(connectionId);
      return absl::InternalError(
          absl::StrFormat(
              "connection_id=%s has a queue reference without a queue key",
              secretFingerprint(connectionId)));
    }
    const absl::Status nackStatus = _withQueueExpiryTracked(
        *bindingIt->second.queueKey,
        queue.get(),
        [&queue, connectionId] { return queue->nackAll(connectionId); });
    if (!nackStatus.ok()) {
      return nackStatus;
    }
  }

  auto nodeIt = nodeBindingsById_.find(bindingIt->second.nodeId);
  if (nodeIt != nodeBindingsById_.end()) {
    nodeIt->second.connectionIds.erase(std::string(connectionId));
    if (bindingIt->second.queueKey.has_value()) {
      auto nodeQueueConnectionsIt = nodeIt->second.connectionIdsByQueueId.find(
          bindingIt->second.queueKey->queueId);
      if (nodeQueueConnectionsIt != nodeIt->second.connectionIdsByQueueId.end()) {
        nodeQueueConnectionsIt->second.erase(std::string(connectionId));
        if (nodeQueueConnectionsIt->second.empty()) {
          nodeIt->second.connectionIdsByQueueId.erase(nodeQueueConnectionsIt);
        }
      }
    }
  }

  if (bindingIt->second.queueKey.has_value()) {
    auto jobIt = jobsById_.find(bindingIt->second.queueKey->jobId);
    if (jobIt != jobsById_.end()) {
      jobIt->second.connectionIds.erase(std::string(connectionId));
      auto queueConnectionsIt =
          jobIt->second.connectionIdsByQueueId.find(bindingIt->second.queueKey->queueId);
      if (queueConnectionsIt != jobIt->second.connectionIdsByQueueId.end()) {
        queueConnectionsIt->second.erase(std::string(connectionId));
        if (queueConnectionsIt->second.empty()) {
          jobIt->second.connectionIdsByQueueId.erase(queueConnectionsIt);
        }
      }
    }
  } else if (bindingIt->second.scattererKey.has_value()) {
    auto jobIt = jobsById_.find(bindingIt->second.scattererKey->jobId);
    if (jobIt != jobsById_.end()) {
      jobIt->second.connectionIds.erase(std::string(connectionId));
    }
  } else if (nodeIt != nodeBindingsById_.end()) {
    auto jobIt = jobsById_.find(nodeIt->second.jobId);
    if (jobIt != jobsById_.end()) {
      jobIt->second.connectionIds.erase(std::string(connectionId));
    }
  }

  connectionBindingsById_.erase(bindingIt);
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::enqueue(
    const absl::string_view connectionId,
    const DeterministicQueue::Message& message) {
  const absl::Status messageStatus = _validateMessageShape(message, "message");
  if (!messageStatus.ok()) {
    return messageStatus;
  }

  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kProducer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a producer connection",
            secretFingerprint(connectionId)));
  }
  if ((*binding)->gathererSubportRef.has_value()) {
    return _enqueueToGathererSubportRef(*((*binding)->gathererSubportRef), message);
  }
  if (!(*binding)->queueKey.has_value()) {
    return absl::InternalError(
        absl::StrFormat(
            "connection_id=%s missing queue target",
            secretFingerprint(connectionId)));
  }
  // The state machine is the only writer of a Promise namespace task queue.
  // No producer binding should exist there; if one does, its enqueue is
  // refused.
  const PromiseArena* const arena =
      _findPromiseArenaByReservedQueue(*((*binding)->queueKey));
  if (arena != nullptr) {
    ABSL_LOG(WARNING) << "enqueue rejected on a promise namespace reserved queue: "
                      << _formatQueueKey(*((*binding)->queueKey))
                      << " connection_id=" << secretFingerprint(connectionId)
                      << " namespace_id=" << arena->namespaceKey().namespaceId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "queue %s is a reserved queue of promise namespace job_id=%s "
            "namespace_id=%s; only the namespace enqueues on it",
            _formatQueueKey(*((*binding)->queueKey)),
            arena->namespaceKey().jobId,
            arena->namespaceKey().namespaceId));
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }

  return queue->enqueue(message);
}

absl::StatusOr<DeterministicQueue::Message>
DeterministicMultiQueue::enqueueThenDequeueToConsumer(
    const absl::string_view enqueueConnectionId,
    const absl::string_view dequeueConnectionId,
    const DeterministicQueue::Message& message,
    const int64_t currentTimeUnixMicros,
    const int32_t maxDeliveryAttempts) {
  const absl::StatusOr<const ConnectionBinding*> enqueueBinding =
      _getBinding(enqueueConnectionId);
  if (!enqueueBinding.ok()) {
    return enqueueBinding.status();
  }
  if ((*enqueueBinding)->connectionType != ConnectionType::kProducer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a producer connection",
            secretFingerprint(enqueueConnectionId)));
  }
  if (!(*enqueueBinding)->queueKey.has_value() ||
      (*enqueueBinding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound producer connection",
            secretFingerprint(enqueueConnectionId)));
  }

  const absl::StatusOr<const ConnectionBinding*> dequeueBinding =
      _getBinding(dequeueConnectionId);
  if (!dequeueBinding.ok()) {
    return dequeueBinding.status();
  }
  if ((*dequeueBinding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(dequeueConnectionId)));
  }
  if (!(*dequeueBinding)->queueKey.has_value() ||
      (*dequeueBinding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(dequeueConnectionId)));
  }

  if (*((*enqueueBinding)->queueKey) < *((*dequeueBinding)->queueKey) ||
      *((*dequeueBinding)->queueKey) < *((*enqueueBinding)->queueKey)) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "enqueue_connection_id=%s and dequeue_connection_id=%s are bound to different queues",
            secretFingerprint(enqueueConnectionId),
            secretFingerprint(dequeueConnectionId)));
  }

  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError("max_delivery_attempts must be >= 0");
  }
  const absl::Status enqueueStatus = enqueue(enqueueConnectionId, message);
  if (!enqueueStatus.ok()) {
    return enqueueStatus;
  }
  return dequeue(
      dequeueConnectionId, currentTimeUnixMicros, maxDeliveryAttempts);
}

absl::StatusOr<DeterministicQueue::Message> DeterministicMultiQueue::dequeue(
    const absl::string_view connectionId,
    const int64_t currentTimeUnixMicros,
    const int32_t maxDeliveryAttempts) {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(connectionId)));
  }
  if (!(*binding)->queueKey.has_value() ||
      (*binding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(connectionId)));
  }
  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError("max_delivery_attempts must be >= 0");
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }
  PromiseArena* const callArena =
      _findPromiseArenaByCallQueue(*((*binding)->queueKey));
  if (callArena != nullptr) {
    // A call queue: drops fail their SERVICE roots and a handed-out call
    // delivery sets its SERVICE root's epoch, in this same entry (Promise
    // state design §6).
    std::vector<std::string> droppedMessageIds;
    absl::StatusOr<DeterministicQueue::Message> dequeued =
        _withQueueExpiryTracked(
            *((*binding)->queueKey),
            queue.get(),
            [&queue,
             connectionId,
             currentTimeUnixMicros,
             maxDeliveryAttempts,
             &droppedMessageIds] {
              return queue->dequeue(
                  connectionId,
                  currentTimeUnixMicros,
                  maxDeliveryAttempts,
                  &droppedMessageIds);
            });
    const absl::Status dropStatus =
        _applyPromiseCallDrops(callArena, droppedMessageIds);
    if (!dropStatus.ok()) {
      return dropStatus;
    }
    if (dequeued.ok()) {
      callArena->recordCallDequeued(dequeued->messageId, dequeued->attemptCount);
    }
    return dequeued;
  }
  PromiseArena* const arena =
      _findPromiseArenaByTaskQueue(*((*binding)->queueKey));
  if (arena == nullptr) {
    return _withQueueExpiryTracked(
        *((*binding)->queueKey),
        queue.get(),
        [&queue, connectionId, currentTimeUnixMicros, maxDeliveryAttempts] {
          return queue->dequeue(
              connectionId, currentTimeUnixMicros, maxDeliveryAttempts, nullptr);
        });
  }

  // A Promise task queue: drops fail their roots and a handed-out delivery
  // sets its root's epoch, in this same entry (Promise state design §6).
  std::vector<std::string> droppedMessageIds;
  absl::StatusOr<DeterministicQueue::Message> dequeued = _withQueueExpiryTracked(
      *((*binding)->queueKey),
      queue.get(),
      [&queue,
       connectionId,
       currentTimeUnixMicros,
       maxDeliveryAttempts,
       &droppedMessageIds] {
        return queue->dequeue(
            connectionId,
            currentTimeUnixMicros,
            maxDeliveryAttempts,
            &droppedMessageIds);
      });
  const absl::Status dropStatus =
      _applyPromiseTaskDrops(arena, droppedMessageIds);
  if (!dropStatus.ok()) {
    return dropStatus;
  }
  if (dequeued.ok()) {
    arena->recordTaskDequeued(dequeued->messageId, dequeued->attemptCount);
  }
  return dequeued;
}

absl::Status DeterministicMultiQueue::ack(
    const absl::string_view connectionId,
    const absl::string_view messageId) {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(connectionId)));
  }
  if (!(*binding)->queueKey.has_value() ||
      (*binding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(connectionId)));
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }
  const absl::Status ackStatus = _withQueueExpiryTracked(
      *((*binding)->queueKey),
      queue.get(),
      [&queue, connectionId, messageId] {
        return queue->ack(connectionId, messageId);
      });
  if (!ackStatus.ok()) {
    return ackStatus;
  }
  // An acked task or call delivery may leave its root reclaimable (Promise
  // state design §8).
  PromiseArena* const callArena =
      _findPromiseArenaByCallQueue(*((*binding)->queueKey));
  if (callArena != nullptr) {
    _promiseDeliveryLeftQueue(callArena, true, messageId);
    return ackStatus;
  }
  PromiseArena* const taskArena =
      _findPromiseArenaByTaskQueue(*((*binding)->queueKey));
  if (taskArena != nullptr) {
    _promiseDeliveryLeftQueue(taskArena, false, messageId);
  }
  return ackStatus;
}

absl::Status DeterministicMultiQueue::extendAck(
    const absl::string_view connectionId,
    const absl::string_view messageId,
    const int64_t currentTimeUnixMicros) {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(connectionId)));
  }
  if (!(*binding)->queueKey.has_value() ||
      (*binding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(connectionId)));
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }
  return _withQueueExpiryTracked(
      *((*binding)->queueKey),
      queue.get(),
      [&queue, connectionId, messageId, currentTimeUnixMicros] {
        return queue->extendAck(connectionId, messageId, currentTimeUnixMicros);
      });
}

absl::Status DeterministicMultiQueue::nack(
    const absl::string_view connectionId,
    const absl::string_view messageId) {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(connectionId)));
  }
  if (!(*binding)->queueKey.has_value() ||
      (*binding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(connectionId)));
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }
  return _withQueueExpiryTracked(
      *((*binding)->queueKey),
      queue.get(),
      [&queue, connectionId, messageId] {
        return queue->nack(connectionId, messageId);
      });
}

absl::Status DeterministicMultiQueue::nackAll(
    const absl::string_view connectionId) {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kConsumer) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a consumer connection",
            secretFingerprint(connectionId)));
  }
  if (!(*binding)->queueKey.has_value() ||
      (*binding)->gathererSubportRef.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound consumer connection",
            secretFingerprint(connectionId)));
  }

  const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
  if (queue == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat(
            "queue does not exist: %s",
            _formatQueueKey(*((*binding)->queueKey))));
  }
  return _withQueueExpiryTracked(
      *((*binding)->queueKey),
      queue.get(),
      [&queue, connectionId] { return queue->nackAll(connectionId); });
}

absl::StatusOr<uint64_t> DeterministicMultiQueue::graceLeases(
    const int64_t leaderStartUnixMicros) {
  if (leaderStartUnixMicros < 0) {
    return absl::InvalidArgumentError("leader_start_unix_micros must be >= 0");
  }
  uint64_t gracedCount = 0;
  for (const auto& [jobId, jobState] : jobsById_) {
    for (const auto& [queueId, queue] : jobState.queuesById) {
      const absl::StatusOr<uint64_t> queueGraced = _withQueueExpiryTracked(
          QueueKey{.jobId = jobId, .queueId = queueId},
          queue.get(),
          [&queue, leaderStartUnixMicros] {
            return queue->graceLeases(leaderStartUnixMicros);
          });
      if (!queueGraced.ok()) {
        return queueGraced.status();
      }
      gracedCount += *queueGraced;
    }
  }
  return gracedCount;
}

folly::coro::Task<absl::StatusOr<uint64_t>> DeterministicMultiQueue::co_nackExpired(
    const int64_t currentTimeUnixMicros) {
  lastNackExpiredVisitCount_ = 0;
  if (currentTimeUnixMicros < 0) {
    co_return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }
  co_return _nackExpiredFromIndexes(currentTimeUnixMicros);
}

// Invariant (iii) of the expiry indexes holds for every OK result: state,
// results and outcome epochs equal the full scan's. Every error here is a
// broken invariant: Internal, or InvalidArgument or FailedPrecondition from
// `PackedUuid::parse` and `_recordGathererChildOutcome`. On any of them the
// sweep stops where it is, so the state it leaves may differ from the scan's
// (the scan ran every queue first). The state machine answers the entry with
// the sweep's status and keeps applying (`DeterministicMultiQueueStateMachine
// ::apply` returns the result, so the adapter sees no apply failure); every
// replica runs this same sweep, so replicas stay identical to each other.
absl::StatusOr<uint64_t> DeterministicMultiQueue::_nackExpiredFromIndexes(
    const int64_t currentTimeUnixMicros) {
  const auto ownerKeyLess = [](const OwnerExpiryEntry& left,
                               const OwnerExpiryEntry& right) {
    return std::tie(*left.jobKey, *left.ownerKey) <
           std::tie(*right.jobKey, *right.ownerKey);
  };

  // Due queues, in the full scan's (job id, queue id) order. The entries'
  // pointers stay valid through the batch: nothing below adds or removes a
  // job or a queue.
  std::vector<OwnerExpiryEntry> dueQueues;
  for (const OwnerExpiryEntry& entry : queueExpiryOwners_) {
    ++lastNackExpiredVisitCount_;
    if (entry.time > currentTimeUnixMicros) {
      break;
    }
    dueQueues.push_back(entry);
  }
  std::sort(dueQueues.begin(), dueQueues.end(), ownerKeyLess);

  uint64_t totalNacked = 0;
  for (const OwnerExpiryEntry& entry : dueQueues) {
    const QueueKey queueKey{.jobId = *entry.jobKey, .queueId = *entry.ownerKey};
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
        _getQueueByKey(queueKey);
    if (!queue.ok()) {
      ABSL_LOG(ERROR) << "queue expiry index names a missing queue: "
                      << _formatQueueKey(queueKey);
      return absl::InternalError(
          absl::StrFormat(
              "queue expiry index names missing queue=%s",
              _formatQueueKey(queueKey)));
    }
    std::vector<std::string> droppedMessageIds;
    const absl::StatusOr<uint64_t> nackCount = _withQueueExpiryTracked(
        queueKey,
        queue->get(),
        [&queue, &droppedMessageIds, currentTimeUnixMicros] {
          return (*queue)->nackExpired(
              currentTimeUnixMicros, &droppedMessageIds);
        });
    if (!nackCount.ok()) {
      return nackCount.status();
    }
    PromiseArena* const arena = _findPromiseArenaByTaskQueue(queueKey);
    if (arena != nullptr) {
      const absl::Status dropStatus =
          _applyPromiseTaskDrops(arena, droppedMessageIds);
      if (!dropStatus.ok()) {
        return dropStatus;
      }
    }
    PromiseArena* const callArena = _findPromiseArenaByCallQueue(queueKey);
    if (callArena != nullptr) {
      const absl::Status dropStatus =
          _applyPromiseCallDrops(callArena, droppedMessageIds);
      if (!dropStatus.ok()) {
        return dropStatus;
      }
    }
    if (totalNacked > std::numeric_limits<uint64_t>::max() - *nackCount) {
      ABSL_LOG(ERROR) << "expired nack count overflow at queue="
                      << _formatQueueKey(queueKey);
      return absl::InternalError("expired nack count overflow");
    }
    totalNacked += *nackCount;
  }

  // Due gatherers, in the full scan's (job id, gatherer id) order.
  std::vector<OwnerExpiryEntry> dueGatherers;
  for (const OwnerExpiryEntry& entry : gathererExpiryOwners_) {
    ++lastNackExpiredVisitCount_;
    if (entry.time > currentTimeUnixMicros) {
      break;
    }
    dueGatherers.push_back(entry);
  }
  std::sort(dueGatherers.begin(), dueGatherers.end(), ownerKeyLess);

  for (const OwnerExpiryEntry& entry : dueGatherers) {
    const absl::StatusOr<GathererTicketOwner> owner =
        _gathererTicketOwner(GathererKey{
            .jobId = *entry.jobKey,
            .gathererId = *entry.ownerKey,
        });
    if (!owner.ok()) {
      return owner.status();
    }
    GathererState* const gathererState = owner->state;

    absl::btree_set<std::string> expiredParentIds;
    for (const TicketExpiryEntry& ticketEntry :
         gathererState->parentTicketExpiries) {
      ++lastNackExpiredVisitCount_;
      if (ticketEntry.time > currentTimeUnixMicros) {
        break;
      }
      expiredParentIds.insert(*ticketEntry.key);
    }
    for (const std::string& parentMessageId : expiredParentIds) {
      _eraseParentTicket(
          *owner,
          gathererState->parentTicketsByMasterMessageId.find(parentMessageId));
    }

    const auto expireChild =
        [this, &owner, gathererState](
            const ChildTicketTable::iterator childIt)
        -> absl::StatusOr<ChildTicketTable::iterator> {
      const absl::StatusOr<PackedUuid> packedParentMessageId =
          PackedUuid::parse(childIt->second.parentMessageId);
      if (!packedParentMessageId.ok()) {
        return packedParentMessageId.status();
      }
      const absl::Status outcomeStatus = _recordGathererChildOutcome(
          gathererState,
          childIt->first,
          GathererChildOutcomeState{
              .parentMessageId = *packedParentMessageId,
              .subportName = childIt->second.subportName,
              .disposition = GathererChildOutcomeDisposition::kExpired,
              .acceptedOutputMessageId = std::nullopt,
          });
      if (!outcomeStatus.ok()) {
        return outcomeStatus;
      }
      return _eraseChildTicket(*owner, childIt);
    };

    if (!expiredParentIds.empty()) {
      // A parent expired: its children expire with it, whatever their own
      // expiry, so scan every child once, in child-token order.
      for (auto childIt = gathererState->childTicketsByChildToken.begin();
           childIt != gathererState->childTicketsByChildToken.end();) {
        ++lastNackExpiredVisitCount_;
        const bool parentExpired =
            expiredParentIds.contains(childIt->second.parentMessageId);
        const bool childExpired =
            childIt->second.expiresAtUnixMicros <= currentTimeUnixMicros;
        if (!parentExpired && !childExpired) {
          ++childIt;
          continue;
        }
        const absl::StatusOr<ChildTicketTable::iterator> nextIt =
            expireChild(childIt);
        if (!nextIt.ok()) {
          return nextIt.status();
        }
        childIt = *nextIt;
      }
      continue;
    }

    // Only children are due: take them from the index and expire them in
    // child-token order.
    std::vector<std::string> dueChildTokens;
    for (const TicketExpiryEntry& ticketEntry :
         gathererState->childTicketExpiries) {
      ++lastNackExpiredVisitCount_;
      if (ticketEntry.time > currentTimeUnixMicros) {
        break;
      }
      dueChildTokens.push_back(*ticketEntry.key);
    }
    std::sort(dueChildTokens.begin(), dueChildTokens.end());
    for (const std::string& childToken : dueChildTokens) {
      const absl::StatusOr<ChildTicketTable::iterator> nextIt = expireChild(
          gathererState->childTicketsByChildToken.find(childToken));
      if (!nextIt.ok()) {
        return nextIt.status();
      }
    }
  }

  return totalNacked;
}

folly::coro::Task<absl::StatusOr<uint64_t>>
DeterministicMultiQueue::co_nackExpiredByFullScanForTest(
    const int64_t currentTimeUnixMicros) {
  const absl::StatusOr<uint64_t> result =
      co_await _co_nackExpiredByFullScan(currentTimeUnixMicros);
  // The scan changes queues and ticket maps without the index helpers; the
  // rebuild brings the indexes back in line, on success and on failure. It
  // moves ready keys too, so the Promise owner sets are rebuilt with them.
  _rebuildExpiryIndexes();
  _rebuildPromiseIndexes();
  co_return result;
}

// The full scan as it was before the expiry indexes, unchanged: the test
// oracle's body. Never called in production.
folly::coro::Task<absl::StatusOr<uint64_t>>
DeterministicMultiQueue::_co_nackExpiredByFullScan(
    const int64_t currentTimeUnixMicros) {
  if (currentTimeUnixMicros < 0) {
    co_return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }

  std::vector<std::shared_ptr<DeterministicQueue>> queues;
  // The Promise arena of each queue, or nullptr; same order as `queues`.
  // These raw pointers live across the co_await below. They stay valid
  // because nothing adds or removes entries of promiseArenasByNamespace_
  // during the sweep: the state machine applies one entry at a time.
  std::vector<PromiseArena*> queueArenas;
  // The callee arena of each call queue, or nullptr; same order and the same
  // lifetime argument as `queueArenas`.
  std::vector<PromiseArena*> queueCallArenas;
  for (const auto& [jobId, jobState] : jobsById_) {
    for (const auto& [queueId, queue] : jobState.queuesById) {
      queues.push_back(queue);
      queueCallArenas.push_back(_findPromiseArenaByCallQueue(
          QueueKey{.jobId = jobId, .queueId = queueId}));
      queueArenas.push_back(_findPromiseArenaByTaskQueue(
          QueueKey{.jobId = jobId, .queueId = queueId}));
    }
  }

  std::vector<folly::coro::Task<absl::StatusOr<NackExpiredOnQueueResult>>>
      tasks;
  tasks.reserve(queues.size());
  for (const std::shared_ptr<DeterministicQueue>& queue : queues) {
    tasks.push_back(co_nackExpiredOnQueue(queue, currentTimeUnixMicros));
  }

  const std::vector<absl::StatusOr<NackExpiredOnQueueResult>> statuses =
      co_await folly::coro::collectAllRange(std::move(tasks));

  uint64_t totalNacked = 0;
  for (size_t i = 0; i < statuses.size(); ++i) {
    const absl::StatusOr<NackExpiredOnQueueResult>& status = statuses[i];
    if (!status.ok()) {
      co_return status.status();
    }
    if (queueArenas[i] != nullptr) {
      const absl::Status dropStatus =
          _applyPromiseTaskDrops(queueArenas[i], status->droppedMessageIds);
      if (!dropStatus.ok()) {
        co_return dropStatus;
      }
    }
    if (queueCallArenas[i] != nullptr) {
      const absl::Status dropStatus =
          _applyPromiseCallDrops(queueCallArenas[i], status->droppedMessageIds);
      if (!dropStatus.ok()) {
        co_return dropStatus;
      }
    }
    if (totalNacked > std::numeric_limits<uint64_t>::max() - status->nackCount) {
      co_return absl::InternalError("expired nack count overflow");
    }
    totalNacked += status->nackCount;
  }

  for (auto& [jobId, jobState] : jobsById_) {
    (void)jobId;
    for (auto& [gathererId, gathererState] : jobState.gatherersById) {
      (void)gathererId;
      std::set<std::string> expiredParentTraceIds;
      for (const auto& [parentMessageId, parentTicket] :
           gathererState.parentTicketsByMasterMessageId) {
        if (parentTicket.expiresAtUnixMicros <= currentTimeUnixMicros) {
          expiredParentTraceIds.insert(parentMessageId);
        }
      }
      for (const std::string& parentMessageId : expiredParentTraceIds) {
        gathererState.parentTicketsByMasterMessageId.erase(parentMessageId);
      }

      for (auto childIt = gathererState.childTicketsByChildToken.begin();
           childIt != gathererState.childTicketsByChildToken.end();) {
        const bool parentExpired =
            expiredParentTraceIds.contains(childIt->second.parentMessageId);
        const bool childExpired =
            childIt->second.expiresAtUnixMicros <= currentTimeUnixMicros;
        if (parentExpired || childExpired) {
          const absl::StatusOr<PackedUuid> packedParentMessageId =
              PackedUuid::parse(childIt->second.parentMessageId);
          if (!packedParentMessageId.ok()) {
            co_return packedParentMessageId.status();
          }
          const absl::Status outcomeStatus = _recordGathererChildOutcome(
              &gathererState,
              childIt->first,
              GathererChildOutcomeState{
                  .parentMessageId = *packedParentMessageId,
                  .subportName = childIt->second.subportName,
                  .disposition = GathererChildOutcomeDisposition::kExpired,
                  .acceptedOutputMessageId = std::nullopt,
              });
          if (!outcomeStatus.ok()) {
            co_return outcomeStatus;
          }
          childIt = gathererState.childTicketsByChildToken.erase(childIt);
        } else {
          ++childIt;
        }
      }
    }
  }

  co_return totalNacked;
}

absl::Status DeterministicMultiQueue::createGatherer(
    const GathererKey& gathererKey,
    const std::vector<std::string>& subportNames,
    const int64_t defaultTimeoutMillis,
    const int64_t pendingAckMaxDurationMillis) {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  if (defaultTimeoutMillis <= 0) {
    return absl::InvalidArgumentError("default_timeout_millis must be > 0");
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }
  const absl::StatusOr<std::set<std::string>> normalizedSubportNames =
      _normalizeSubportNames(subportNames);
  if (!normalizedSubportNames.ok()) {
    return normalizedSubportNames.status();
  }

  const absl::StatusOr<JobState*> job = _getJobById(gathererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    const QueueKey deliveryQueueKey{
        .jobId = gathererKey.jobId,
        .queueId = gathererDeliveryQueueIdFromKey(gathererKey),
    };
    auto queueIt = (*job)->queuesById.find(deliveryQueueKey.queueId);
    if (queueIt == (*job)->queuesById.end()) {
      const absl::Status createQueueStatus = createQueue(
          deliveryQueueKey.jobId,
          deliveryQueueKey.queueId,
          pendingAckMaxDurationMillis,
          QueueKind::kDeterministic);
      if (!createQueueStatus.ok()) {
        return createQueueStatus;
      }
      queueIt = (*job)->queuesById.find(deliveryQueueKey.queueId);
      if (queueIt == (*job)->queuesById.end()) {
        return absl::InternalError(
            absl::StrFormat(
                "gatherer delivery queue missing after create queue=%s",
                _formatQueueKey(deliveryQueueKey)));
      }
    }
    (*job)->gatherersById.insert(
        {gathererKey.gathererId,
         GathererState{
             .subportNames = *normalizedSubportNames,
             .defaultTimeoutMillis = defaultTimeoutMillis,
             .pendingAckMaxDurationMillis = pendingAckMaxDurationMillis,
             .parentTicketsByMasterMessageId = {},
             .childTicketsByChildToken = {},
             .currentEpochChildOutcomesByChildToken = {},
             .previousEpochChildOutcomesByChildToken = {},
             .currentEpochChildOutcomeCount = 0,
             .childOutcomeCompletedRecordedCount = 0,
             .childOutcomeExpiredRecordedCount = 0,
             .childOutcomeCompletedReplayHitCount = 0,
             .childOutcomeExpiredLateReplyCount = 0,
             .childOutcomeIdentityConflictCount = 0,
             .childOutcomeUnknownTokenCount = 0,
             .childOutcomeRotationCount = 0,
             .childOutcomeEvictionCount = 0,
             .deliveryQueue = queueIt->second,
         }});
    return absl::OkStatus();
  }

  const bool sameConfig =
      gathererIt->second.subportNames == *normalizedSubportNames &&
      gathererIt->second.defaultTimeoutMillis == defaultTimeoutMillis &&
      gathererIt->second.pendingAckMaxDurationMillis == pendingAckMaxDurationMillis;
  if (sameConfig) {
    const QueueKey deliveryQueueKey{
        .jobId = gathererKey.jobId,
        .queueId = gathererDeliveryQueueIdFromKey(gathererKey),
    };
    auto queueIt = (*job)->queuesById.find(deliveryQueueKey.queueId);
    if (queueIt == (*job)->queuesById.end()) {
      const absl::Status createQueueStatus = createQueue(
          deliveryQueueKey.jobId,
          deliveryQueueKey.queueId,
          pendingAckMaxDurationMillis,
          QueueKind::kDeterministic);
      if (!createQueueStatus.ok()) {
        return createQueueStatus;
      }
      queueIt = (*job)->queuesById.find(deliveryQueueKey.queueId);
      if (queueIt == (*job)->queuesById.end()) {
        return absl::InternalError(
            absl::StrFormat(
                "gatherer delivery queue missing after create queue=%s",
                _formatQueueKey(deliveryQueueKey)));
      }
    }
    gathererIt->second.deliveryQueue = queueIt->second;
    return absl::OkStatus();
  }
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "gatherer_key=%s:%s already exists with different config",
          gathererKey.jobId,
          gathererKey.gathererId));
}

absl::Status DeterministicMultiQueue::createScatterer(
    const ScattererKey& scattererKey,
    const GathererKey& gathererKey,
    const std::vector<ScatterSubportBinding>& subportBindings,
    const int64_t defaultTimeoutMillis) {
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  if (scattererKey.jobId != gathererKey.jobId) {
    return absl::InvalidArgumentError(
        "scatterer_key.job_id must match gatherer_key.job_id");
  }
  if (defaultTimeoutMillis <= 0) {
    return absl::InvalidArgumentError("default_timeout_millis must be > 0");
  }
  const absl::StatusOr<std::map<std::string, std::string>> normalizedBindings =
      _normalizeSubportBindings(subportBindings);
  if (!normalizedBindings.ok()) {
    return normalizedBindings.status();
  }

  const absl::StatusOr<JobState*> job = _getJobById(scattererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s references unknown gatherer_id=%s",
            scattererKey.jobId,
            scattererKey.scattererId,
            gathererKey.gathererId));
  }
  if (normalizedBindings->size() != gathererIt->second.subportNames.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "scatterer_key=%s:%s has %d subport_bindings but gatherer_id=%s expects %d "
            "subports",
            scattererKey.jobId,
            scattererKey.scattererId,
            normalizedBindings->size(),
            gathererKey.gathererId,
            gathererIt->second.subportNames.size()));
  }
  for (const auto& [subportName, childLinkRef] : *normalizedBindings) {
    if (!gathererIt->second.subportNames.contains(subportName)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "scatterer_key=%s:%s subport_name=%s does not exist on gatherer_id=%s",
              scattererKey.jobId,
              scattererKey.scattererId,
              subportName,
              gathererKey.gathererId));
    }
    const absl::Status promiseStatus =
        _checkScattererChildLinkNotPromiseTaskQueue(scattererKey.jobId, childLinkRef);
    if (!promiseStatus.ok()) {
      return promiseStatus;
    }
  }

  const auto scattererIt = (*job)->scatterersById.find(scattererKey.scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    (*job)->scatterersById.insert(
        {scattererKey.scattererId,
         ScattererState{
             .gathererId = gathererKey.gathererId,
             .subportToChildLinkRef = *normalizedBindings,
             .defaultTimeoutMillis = defaultTimeoutMillis,
         }});
    return absl::OkStatus();
  }

  const bool sameConfig =
      scattererIt->second.gathererId == gathererKey.gathererId &&
      scattererIt->second.subportToChildLinkRef == *normalizedBindings &&
      scattererIt->second.defaultTimeoutMillis == defaultTimeoutMillis;
  if (sameConfig) {
    return absl::OkStatus();
  }
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "scatterer_key=%s:%s already exists with different config",
          scattererKey.jobId,
          scattererKey.scattererId));
}

absl::Status DeterministicMultiQueue::_canCreateGathererParentTicket(
    const GathererKey& gathererKey,
    const absl::string_view masterMessageId,
    const std::vector<std::string>& expectedSubportNames,
    const DeterministicQueue::Message& masterMessageContext,
    const int64_t expiresAtUnixMicros) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::Status masterMessageIdStatus =
      _validateCorrelationId("master_message_id", masterMessageId);
  if (!masterMessageIdStatus.ok()) {
    return masterMessageIdStatus;
  }
  if (expiresAtUnixMicros < 0) {
    return absl::InvalidArgumentError("expires_at_unix_micros must be >= 0");
  }
  const absl::Status masterContextStatus = _validateMessageShape(
      masterMessageContext, "master_message_context");
  if (!masterContextStatus.ok()) {
    return masterContextStatus;
  }
  const absl::StatusOr<std::set<std::string>> normalizedExpected =
      _normalizeSubportNames(expectedSubportNames);
  if (!normalizedExpected.ok()) {
    return normalizedExpected.status();
  }

  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  for (const std::string& subportName : *normalizedExpected) {
    if (!gathererIt->second.subportNames.contains(subportName)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "expected_subport_name=%s does not exist on gatherer_key=%s:%s",
              subportName,
              gathererKey.jobId,
              gathererKey.gathererId));
    }
  }

  const auto existingTicketIt =
      gathererIt->second.parentTicketsByMasterMessageId.find(
          std::string(masterMessageId));
  if (existingTicketIt ==
      gathererIt->second.parentTicketsByMasterMessageId.end()) {
    return absl::OkStatus();
  }
  if (existingTicketIt->second.expectedSubportNames == *normalizedExpected &&
      existingTicketIt->second.expiresAtUnixMicros == expiresAtUnixMicros &&
      deterministicMessagesEqual(
          existingTicketIt->second.masterMessageContext,
          masterMessageContext)) {
    return absl::OkStatus();
  }
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "parent ticket already exists with different config for gatherer_key=%s:%s "
          "master_message_id=%s",
          gathererKey.jobId,
          gathererKey.gathererId,
          masterMessageId));
}

absl::Status DeterministicMultiQueue::createGathererParentTicket(
    const GathererKey& gathererKey,
    const absl::string_view masterMessageId,
    const std::vector<std::string>& expectedSubportNames,
    const DeterministicQueue::Message& masterMessageContext,
    const int64_t expiresAtUnixMicros) {
  const absl::Status preflightStatus = _canCreateGathererParentTicket(
      gathererKey,
      masterMessageId,
      expectedSubportNames,
      masterMessageContext,
      expiresAtUnixMicros);
  if (!preflightStatus.ok()) {
    return preflightStatus;
  }
  const absl::StatusOr<std::set<std::string>> normalizedExpected =
      _normalizeSubportNames(expectedSubportNames);
  if (!normalizedExpected.ok()) {
    return normalizedExpected.status();
  }

  const absl::StatusOr<JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  if (gathererIt->second.parentTicketsByMasterMessageId.contains(
          std::string(masterMessageId))) {
    // Preflight already established the existing ticket is config-identical, so
    // this repeat is an accepted no-op.
    return absl::OkStatus();
  }

  const absl::StatusOr<GathererTicketOwner> owner =
      _gathererTicketOwner(gathererKey);
  if (!owner.ok()) {
    return owner.status();
  }
  GathererParentTicketState candidateTicket;
  candidateTicket.expectedSubportNames = *normalizedExpected;
  candidateTicket.masterMessageContext = masterMessageContext;
  candidateTicket.expiresAtUnixMicros = expiresAtUnixMicros;
  for (const std::string& subportName : *normalizedExpected) {
    candidateTicket.subportSlotsByName.insert(
        {subportName, GathererParentSubportSlotState{}});
  }
  _insertParentTicket(
      *owner, std::string(masterMessageId), std::move(candidateTicket));
  return absl::OkStatus();
}

absl::Status
DeterministicMultiQueue::_canCreateGathererChildTicketAgainstExpectedSubports(
    const GathererKey& gathererKey,
    const absl::string_view childToken,
    const absl::string_view parentMessageId,
    const absl::string_view subportName,
    const std::set<std::string>& expectedSubportNames,
    const int64_t expiresAtUnixMicros) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::Status childTokenStatus =
      _validateCorrelationId("child_token", childToken);
  if (!childTokenStatus.ok()) {
    return childTokenStatus;
  }
  const absl::Status parentMessageIdStatus =
      _validateCorrelationId("parent_message_id", parentMessageId);
  if (!parentMessageIdStatus.ok()) {
    return parentMessageIdStatus;
  }
  const absl::Status subportStatus = _validateSubportName(subportName);
  if (!subportStatus.ok()) {
    return subportStatus;
  }
  if (expiresAtUnixMicros < 0) {
    return absl::InvalidArgumentError("expires_at_unix_micros must be >= 0");
  }

  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  if (!expectedSubportNames.contains(std::string(subportName))) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "subport_name=%s is not expected by parent_message_id=%s on gatherer_key=%s:%s",
            subportName,
            parentMessageId,
            gathererKey.jobId,
            gathererKey.gathererId));
  }

  const auto existingChildIt =
      gathererIt->second.childTicketsByChildToken.find(std::string(childToken));
  if (existingChildIt == gathererIt->second.childTicketsByChildToken.end()) {
    if (_findGathererChildOutcome(gathererIt->second, childToken) != nullptr) {
      return absl::AlreadyExistsError(
          absl::StrFormat(
              "child_token=%s has a retained terminal outcome on "
              "gatherer_key=%s:%s",
              childToken,
              gathererKey.jobId,
              gathererKey.gathererId));
    }
    return absl::OkStatus();
  }
  if (existingChildIt->second.parentMessageId == parentMessageId &&
      existingChildIt->second.subportName == subportName &&
      existingChildIt->second.expiresAtUnixMicros == expiresAtUnixMicros) {
    return absl::OkStatus();
  }
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "child_token=%s already exists with different config on gatherer_key=%s:%s",
          childToken,
          gathererKey.jobId,
          gathererKey.gathererId));
}

absl::Status DeterministicMultiQueue::_canCreateGathererChildTicket(
    const GathererKey& gathererKey,
    const absl::string_view childToken,
    const absl::string_view parentMessageId,
    const absl::string_view subportName,
    const int64_t expiresAtUnixMicros) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::Status parentMessageIdStatus =
      _validateCorrelationId("parent_message_id", parentMessageId);
  if (!parentMessageIdStatus.ok()) {
    return parentMessageIdStatus;
  }
  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  const auto parentTicketIt =
      gathererIt->second.parentTicketsByMasterMessageId.find(
          std::string(parentMessageId));
  if (parentTicketIt ==
      gathererIt->second.parentTicketsByMasterMessageId.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "parent_message_id=%s does not exist on gatherer_key=%s:%s",
            parentMessageId,
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  return _canCreateGathererChildTicketAgainstExpectedSubports(
      gathererKey,
      childToken,
      parentMessageId,
      subportName,
      parentTicketIt->second.expectedSubportNames,
      expiresAtUnixMicros);
}

absl::Status DeterministicMultiQueue::createGathererChildTicket(
    const GathererKey& gathererKey,
    const absl::string_view childToken,
    const absl::string_view parentMessageId,
    const absl::string_view subportName,
    const int64_t expiresAtUnixMicros) {
  const absl::Status preflightStatus = _canCreateGathererChildTicket(
      gathererKey,
      childToken,
      parentMessageId,
      subportName,
      expiresAtUnixMicros);
  if (!preflightStatus.ok()) {
    return preflightStatus;
  }

  const absl::StatusOr<JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  if (gathererIt->second.childTicketsByChildToken.contains(
          std::string(childToken))) {
    // Preflight already established the existing ticket is config-identical.
    return absl::OkStatus();
  }
  const absl::StatusOr<GathererTicketOwner> owner =
      _gathererTicketOwner(gathererKey);
  if (!owner.ok()) {
    return owner.status();
  }
  _insertChildTicket(
      *owner,
      std::string(childToken),
      GathererChildTicketState{
          .parentMessageId = std::string(parentMessageId),
          .subportName = std::string(subportName),
          .expiresAtUnixMicros = expiresAtUnixMicros,
      });
  return absl::OkStatus();
}


absl::Status DeterministicMultiQueue::fillGathererParentSubportSlot(
    const GathererKey& gathererKey,
    const absl::string_view parentMessageId,
    const absl::string_view subportName,
    const DeterministicQueue::Message& message) {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::Status parentTraceStatus =
      _validateCorrelationId("parent_message_id", parentMessageId);
  if (!parentTraceStatus.ok()) {
    return parentTraceStatus;
  }
  const absl::Status subportStatus = _validateSubportName(subportName);
  if (!subportStatus.ok()) {
    return subportStatus;
  }
  const absl::Status messageStatus = _validateMessageShape(message, "slot_message");
  if (!messageStatus.ok()) {
    return messageStatus;
  }

  const absl::StatusOr<JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  auto parentTicketIt =
      gathererIt->second.parentTicketsByMasterMessageId.find(std::string(parentMessageId));
  if (parentTicketIt == gathererIt->second.parentTicketsByMasterMessageId.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "parent_message_id=%s does not exist on gatherer_key=%s:%s",
            parentMessageId,
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  auto slotIt =
      parentTicketIt->second.subportSlotsByName.find(std::string(subportName));
  if (slotIt == parentTicketIt->second.subportSlotsByName.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "subport_name=%s does not exist on parent_message_id=%s",
            subportName,
            parentMessageId));
  }

  if (!slotIt->second.filled) {
    slotIt->second.filled = true;
    slotIt->second.message = message;
    return absl::OkStatus();
  }
  if (deterministicMessagesEqual(slotIt->second.message, message)) {
    return absl::OkStatus();
  }
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "subport_name=%s already filled for parent_message_id=%s on gatherer_key=%s:%s",
          subportName,
          parentMessageId,
          gathererKey.jobId,
          gathererKey.gathererId));
}

absl::Status DeterministicMultiQueue::scatter(
    const absl::string_view connectionId,
    const std::vector<ScatterSubportMessage>& subportMessages,
    const DeterministicQueue::Message& masterMessageContext,
    const int64_t timeoutMillisOverride,
    const int64_t currentTimeUnixMicros) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::StatusOr<ScattererKey> scattererKey =
      resolveConnectionScattererKey(connectionId);
  if (!scattererKey.ok()) {
    return scattererKey.status();
  }
  return _scatterForScattererKey(
      *scattererKey,
      subportMessages,
      masterMessageContext,
      timeoutMillisOverride,
      currentTimeUnixMicros);
}

absl::Status DeterministicMultiQueue::_scatterForScattererKey(
    const ScattererKey& scattererKey,
    const std::vector<ScatterSubportMessage>& subportMessages,
    const DeterministicQueue::Message& masterMessageContext,
    const int64_t timeoutMillisOverride,
    const int64_t currentTimeUnixMicros) {
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::Status masterContextStatus = _validateMessageShape(
      masterMessageContext, "master_message_context");
  if (!masterContextStatus.ok()) {
    return masterContextStatus;
  }
  if (currentTimeUnixMicros < 0) {
    return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }

  const absl::StatusOr<JobState*> job = _getJobById(scattererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }
  const auto scattererIt = (*job)->scatterersById.find(scattererKey.scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s does not exist",
            scattererKey.jobId,
            scattererKey.scattererId));
  }

  // Replay recognition runs before anything else can mutate state and before a
  // deadline is computed from the freshly sampled server time. A recognized
  // replay therefore creates no tickets, enqueues no children, emits no queue
  // wake impact, and leaves the first accepted scatter's expiry byte-for-byte
  // intact. Payload bytes are deliberately not compared: two scatters sharing a
  // master message ID are substitutable by contract.
  if (_hasScatterReceipt(scattererIt->second, masterMessageContext.messageId)) {
    return absl::AlreadyExistsError(
        absl::StrFormat(
            "scatter already accepted for scatterer_key=%s:%s master_message_id=%s",
            scattererKey.jobId,
            scattererKey.scattererId,
            masterMessageContext.messageId));
  }

  const auto gathererIt = (*job)->gatherersById.find(scattererIt->second.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s references missing gatherer_id=%s",
            scattererKey.jobId,
            scattererKey.scattererId,
            scattererIt->second.gathererId));
  }

  if (subportMessages.size() != scattererIt->second.subportToChildLinkRef.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "scatterer_key=%s:%s expected %d subport messages, got %d",
            scattererKey.jobId,
            scattererKey.scattererId,
            scattererIt->second.subportToChildLinkRef.size(),
            subportMessages.size()));
  }

  std::map<std::string, DeterministicQueue::Message> messagesBySubport;
  for (const ScatterSubportMessage& subportMessage : subportMessages) {
    const absl::Status subportStatus =
        _validateSubportName(subportMessage.subportName);
    if (!subportStatus.ok()) {
      return subportStatus;
    }
    const absl::Status messageStatus = _validateMessageShape(
        subportMessage.message,
        absl::StrFormat("subport_message[%s]", subportMessage.subportName));
    if (!messageStatus.ok()) {
      return messageStatus;
    }
    const bool inserted =
        messagesBySubport.insert({subportMessage.subportName, subportMessage.message})
            .second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "duplicate subport_name=%s in scatter request",
              subportMessage.subportName));
    }
  }

  for (const auto& [subportName, childLinkRef] :
       scattererIt->second.subportToChildLinkRef) {
    (void)childLinkRef;
    if (!messagesBySubport.contains(subportName)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "scatter request missing subport_name=%s",
              subportName));
    }
  }

  int64_t timeoutMillis = scattererIt->second.defaultTimeoutMillis;
  if (timeoutMillisOverride > 0) {
    timeoutMillis = timeoutMillisOverride;
  } else if (timeoutMillis <= 0) {
    timeoutMillis = gathererIt->second.defaultTimeoutMillis;
  }
  if (timeoutMillis <= 0) {
    return absl::InvalidArgumentError("resolved timeout_millis must be > 0");
  }
  const int64_t timeoutMicros = timeoutMillis * 1000;
  if (timeoutMicros < timeoutMillis) {
    return absl::InvalidArgumentError("timeout_millis overflow");
  }
  const int64_t expiresAtUnixMicros = currentTimeUnixMicros + timeoutMicros;
  if (expiresAtUnixMicros < currentTimeUnixMicros) {
    return absl::InvalidArgumentError("computed expiry overflow");
  }

  // The parent ticket is keyed by the scatter master message ID. It must not fall
  // back to masterMessageContext.traceId: an operator inherits one trace ID
  // from its input delivery, so two async_scatter() calls in a single handler
  // invocation would otherwise collide on one parent ticket.
  const std::string masterMessageId = masterMessageContext.messageId;

  const GathererKey gathererKey{
      .jobId = scattererKey.jobId,
      .gathererId = scattererIt->second.gathererId,
  };
  std::vector<std::string> expectedSubportNames(
      gathererIt->second.subportNames.begin(),
      gathererIt->second.subportNames.end());

  // Resolve every child message and its correlation token up front. The child
  // ticket is keyed by the sidecar-derived child correlation token, which the
  // sidecar derives from the master message ID rather than from any application
  // trace. It is keyed on the token instead of the child message ID because a
  // branch operator replies with a message of its own; the token is inherited
  // through that reply, the child message ID is not.
  struct PlannedChild {
    std::string subportName;
    std::string childLinkRef;
    std::string childToken;
    DeterministicQueue::Message childMessage;
  };
  std::vector<PlannedChild> plannedChildren;
  plannedChildren.reserve(scattererIt->second.subportToChildLinkRef.size());
  for (const auto& [subportName, childLinkRef] :
       scattererIt->second.subportToChildLinkRef) {
    const auto messageIt = messagesBySubport.find(subportName);
    if (messageIt == messagesBySubport.end()) {
      return absl::InternalError(
          absl::StrFormat(
              "internal scatter validation missed subport_name=%s",
              subportName));
    }

    DeterministicQueue::Message childMessage = messageIt->second;
    std::string childToken;
    if (childMessage.traceId.has_value()) {
      childToken = *childMessage.traceId;
    } else {
      childToken = childMessage.messageId;
      childMessage.traceId = childToken;
    }
    plannedChildren.push_back(
        PlannedChild{
            .subportName = subportName,
            .childLinkRef = childLinkRef,
            .childToken = childToken,
            .childMessage = std::move(childMessage),
        });
  }

  // Preflight pass. Every structural check, ticket conflict, child identity, and
  // target queue is validated before the first mutation, so a rejected scatter
  // cannot leave a partially materialized fanout behind.
  const absl::Status parentTicketPreflight = _canCreateGathererParentTicket(
      gathererKey,
      masterMessageId,
      expectedSubportNames,
      masterMessageContext,
      expiresAtUnixMicros);
  if (!parentTicketPreflight.ok()) {
    return parentTicketPreflight;
  }
  std::set<std::string> preflightChildTokens;
  for (const PlannedChild& plannedChild : plannedChildren) {
    if (!preflightChildTokens.insert(plannedChild.childToken).second) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "duplicate child correlation token=%s in scatter request",
              plannedChild.childToken));
    }
    const absl::Status childTicketPreflight =
        _canCreateGathererChildTicketAgainstExpectedSubports(
            gathererKey,
            plannedChild.childToken,
            masterMessageId,
            plannedChild.subportName,
            gathererIt->second.subportNames,
            expiresAtUnixMicros);
    if (!childTicketPreflight.ok()) {
      return childTicketPreflight;
    }
    const absl::Status childTargetPreflight =
        _canEnqueueToScattererChildTargetForNewScatter(
            scattererKey.jobId,
            plannedChild.childLinkRef,
            plannedChild.subportName,
            plannedChild.childMessage);
    if (!childTargetPreflight.ok()) {
      return childTargetPreflight;
    }
  }

  // Mutation pass. Nothing below is allowed to fail for a reason the preflight
  // could have caught; anything that does is an internal invariant break.
  const absl::Status receiptStatus =
      _recordScatterReceipt(&scattererIt->second, masterMessageId);
  if (!receiptStatus.ok()) {
    return absl::InternalError(
        absl::StrFormat(
            "preflighted scatter receipt creation failed for "
            "master_message_id=%s: %s",
            masterMessageId,
            receiptStatus.message()));
  }
  const absl::Status parentTicketStatus = createGathererParentTicket(
      gathererKey,
      masterMessageId,
      expectedSubportNames,
      masterMessageContext,
      expiresAtUnixMicros);
  if (!parentTicketStatus.ok()) {
    return absl::InternalError(
        absl::StrFormat(
            "preflighted parent ticket creation failed for master_message_id=%s: %s",
            masterMessageId,
            parentTicketStatus.message()));
  }
  for (const PlannedChild& plannedChild : plannedChildren) {
    const absl::Status childTicketStatus = createGathererChildTicket(
        gathererKey,
        plannedChild.childToken,
        masterMessageId,
        plannedChild.subportName,
        expiresAtUnixMicros);
    if (!childTicketStatus.ok()) {
      return absl::InternalError(
          absl::StrFormat(
              "preflighted child ticket creation failed for child_token=%s: %s",
              plannedChild.childToken,
              childTicketStatus.message()));
    }

    const absl::Status enqueueStatus = _enqueueToScattererChildTarget(
        scattererKey.jobId,
        plannedChild.childLinkRef,
        plannedChild.childMessage);
    if (!enqueueStatus.ok()) {
      return absl::InternalError(
          absl::StrFormat(
              "preflighted child enqueue failed for child_link_ref=%s: %s",
              plannedChild.childLinkRef,
              enqueueStatus.message()));
    }
  }

  return absl::OkStatus();
}

absl::StatusOr<std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
DeterministicMultiQueue::scatterThenDequeueToConsumers(
    const absl::string_view connectionId,
    const std::vector<ScatterSubportMessage>& subportMessages,
    const DeterministicQueue::Message& masterMessageContext,
    const int64_t timeoutMillisOverride,
    const int64_t currentTimeUnixMicros,
    const std::vector<std::string>& dequeueConnectionIds,
    const int32_t maxDeliveryAttempts) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError("max_delivery_attempts must be >= 0");
  }
  const absl::StatusOr<ScattererKey> scattererKey =
      resolveConnectionScattererKey(connectionId);
  if (!scattererKey.ok()) {
    return scattererKey.status();
  }
  std::set<QueueKey> allowedQueueKeys;
  {
    const absl::Status scattererKeyStatus = _validateScattererKey(*scattererKey);
    if (!scattererKeyStatus.ok()) {
      return scattererKeyStatus;
    }
    const absl::StatusOr<JobState*> job = _getJobById(scattererKey->jobId);
    if (!job.ok()) {
      return job.status();
    }
    const auto scattererIt = (*job)->scatterersById.find(scattererKey->scattererId);
    if (scattererIt == (*job)->scatterersById.end()) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "scatterer_key=%s:%s does not exist",
              scattererKey->jobId,
              scattererKey->scattererId));
    }
    for (const auto& [subportName, childTargetRef] :
         scattererIt->second.subportToChildLinkRef) {
      (void)subportName;
      const absl::StatusOr<GathererSubportRef> gathererSubportRef =
          parseGathererSubportRef(childTargetRef);
      if (gathererSubportRef.ok()) {
        continue;
      }

      // A lookup, not an admission: a child bound as anything but a queue
      // producer, a KV binding included, is skipped.
      const absl::StatusOr<const ConnectionBinding*> binding =
          _findAnyBinding(childTargetRef);
      if (binding.ok()) {
        if ((*binding)->connectionType == ConnectionType::kProducer &&
            (*binding)->queueKey.has_value()) {
          allowedQueueKeys.insert(*((*binding)->queueKey));
        }
        continue;
      }
      if (binding.status().code() != absl::StatusCode::kNotFound) {
        return binding.status();
      }
      if (validateUuidField("child_link_ref", childTargetRef).ok()) {
        allowedQueueKeys.insert(
            QueueKey{
                .jobId = scattererKey->jobId,
                .queueId = childTargetRef,
            });
      }
    }
  }

  for (const std::string& dequeueConnectionId : dequeueConnectionIds) {
    const absl::StatusOr<const ConnectionBinding*> binding =
        _getBinding(dequeueConnectionId);
    if (!binding.ok()) {
      return binding.status();
    }
    if ((*binding)->connectionType != ConnectionType::kConsumer) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "dequeue_connection_id=%s is not a consumer connection",
              secretFingerprint(dequeueConnectionId)));
    }
    if (!(*binding)->queueKey.has_value() ||
        allowedQueueKeys.find(*((*binding)->queueKey)) == allowedQueueKeys.end()) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "dequeue_connection_id=%s queue is not a scatterer child target queue",
              secretFingerprint(dequeueConnectionId)));
    }
  }

  const absl::Status scatterStatus = _scatterForScattererKey(
      *scattererKey,
      subportMessages,
      masterMessageContext,
      timeoutMillisOverride,
      currentTimeUnixMicros);
  if (!scatterStatus.ok()) {
    return scatterStatus;
  }

  std::vector<MergedDequeuedMessage> mergedDequeuedMessages;
  mergedDequeuedMessages.reserve(dequeueConnectionIds.size());
  for (const std::string& dequeueConnectionId : dequeueConnectionIds) {
    const absl::StatusOr<DeterministicQueue::Message> dequeueStatus =
        dequeue(
            dequeueConnectionId, currentTimeUnixMicros, maxDeliveryAttempts);
    if (dequeueStatus.ok()) {
      mergedDequeuedMessages.push_back(
          MergedDequeuedMessage{
              .connectionId = dequeueConnectionId,
              .message = *dequeueStatus,
          });
      continue;
    }
    if (dequeueStatus.status().code() == absl::StatusCode::kNotFound) {
      continue;
    }
    return dequeueStatus.status();
  }
  return mergedDequeuedMessages;
}

absl::StatusOr<DeterministicMultiQueue::GatherDelivery>
DeterministicMultiQueue::gather(
    const absl::string_view connectionId,
    const int64_t currentTimeUnixMicros,
    const int32_t maxDeliveryAttempts) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError("max_delivery_attempts must be >= 0");
  }
  const absl::StatusOr<GathererKey> gathererKey =
      resolveGathererKeyForDeliveryConnectionId(connectionId);
  if (!gathererKey.ok()) {
    return gathererKey.status();
  }
  const absl::Status gathererKeyStatus = _validateGathererKey(*gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  if (currentTimeUnixMicros < 0) {
    return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }
  const absl::StatusOr<JobState*> job = _getJobByGathererKey(*gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey->gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  if (gathererIt->second.deliveryQueue == nullptr) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s missing gatherer delivery queue",
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  const absl::Status materializeStatus = _materializeSatisfiedGathererParentTickets(
      *gathererKey, &(gathererIt->second));
  if (!materializeStatus.ok()) {
    return materializeStatus;
  }
  const std::shared_ptr<DeterministicQueue>& deliveryQueue =
      gathererIt->second.deliveryQueue;
  const absl::StatusOr<DeterministicQueue::Message> queueDelivery =
      _withQueueExpiryTracked(
          QueueKey{
              .jobId = gathererKey->jobId,
              .queueId = gathererDeliveryQueueIdFromKey(*gathererKey),
          },
          deliveryQueue.get(),
          [&deliveryQueue,
           connectionId,
           currentTimeUnixMicros,
           maxDeliveryAttempts] {
            return deliveryQueue->dequeue(
                std::string(connectionId),
                currentTimeUnixMicros,
                maxDeliveryAttempts,
                nullptr);
          });
  if (!queueDelivery.ok()) {
    if (queueDelivery.status().code() == absl::StatusCode::kNotFound) {
      return absl::NotFoundError(
          absl::StrFormat(
              "gatherer_key=%s:%s has no completed gather delivery",
              gathererKey->jobId,
              gathererKey->gathererId));
    }
    return queueDelivery.status();
  }
  return _fromGathererDeliveryQueueMessage(*queueDelivery);
}

absl::StatusOr<std::optional<DeterministicMultiQueue::GatherDelivery>>
DeterministicMultiQueue::enqueueTryGather(
    const absl::string_view connectionId,
    const DeterministicQueue::Message& message,
    const absl::string_view gatherConnectionId,
    const int64_t currentTimeUnixMicros,
    const int32_t maxDeliveryAttempts) {
  const absl::Status gatherConnectionIdStatus =
      _validateConnectionId(gatherConnectionId);
  if (!gatherConnectionIdStatus.ok()) {
    return gatherConnectionIdStatus;
  }
  if (maxDeliveryAttempts < 0) {
    return absl::InvalidArgumentError("max_delivery_attempts must be >= 0");
  }
  if (currentTimeUnixMicros < 0) {
    return absl::InvalidArgumentError("current_time_unix_micros must be >= 0");
  }
  const absl::StatusOr<std::optional<GathererSubportRef>> gathererSubportRef =
      resolveConnectionGathererSubportRef(connectionId);
  if (!gathererSubportRef.ok()) {
    return gathererSubportRef.status();
  }
  if (!gathererSubportRef->has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not gatherer-targeted ingress",
            secretFingerprint(connectionId)));
  }
  const absl::StatusOr<GathererKey> ingressGathererKey =
      _parseGathererLinkRef((*gathererSubportRef)->gathererLinkRef);
  if (!ingressGathererKey.ok()) {
    return ingressGathererKey.status();
  }
  const absl::StatusOr<GathererKey> gatherGathererKey =
      resolveGathererKeyForDeliveryConnectionId(gatherConnectionId);
  if (!gatherGathererKey.ok()) {
    return gatherGathererKey.status();
  }
  if (ingressGathererKey->jobId != gatherGathererKey->jobId ||
      ingressGathererKey->gathererId != gatherGathererKey->gathererId) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gather connection_id=%s is not bound to gatherer target for ingress connection_id=%s",
            secretFingerprint(gatherConnectionId),
            secretFingerprint(connectionId)));
  }
  const absl::Status enqueueStatus = enqueue(connectionId, message);
  if (!enqueueStatus.ok()) {
    return enqueueStatus;
  }
  const absl::StatusOr<GatherDelivery> gatherStatus =
      gather(gatherConnectionId, currentTimeUnixMicros, maxDeliveryAttempts);
  if (gatherStatus.ok()) {
    return std::optional<GatherDelivery>(*gatherStatus);
  }
  if (gatherStatus.status().code() == absl::StatusCode::kNotFound) {
    return std::optional<GatherDelivery>();
  }
  return gatherStatus.status();
}

absl::StatusOr<DeterministicMultiQueue::ScattererKey>
DeterministicMultiQueue::resolveConnectionScattererKey(
    const absl::string_view connectionId) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kScatterer ||
      !(*binding)->scattererKey.has_value()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a scatterer connection",
            secretFingerprint(connectionId)));
  }
  return *((*binding)->scattererKey);
}

absl::StatusOr<std::vector<std::pair<std::string, DeterministicMultiQueue::QueueKey>>>
DeterministicMultiQueue::getScattererQueueBindingsForConnection(
    const absl::string_view connectionId) const {
  const absl::StatusOr<ScattererKey> scattererKey =
      resolveConnectionScattererKey(connectionId);
  if (!scattererKey.ok()) {
    return scattererKey.status();
  }
  const absl::StatusOr<const JobState*> job = _getJobById(scattererKey->jobId);
  if (!job.ok()) {
    return job.status();
  }
  const auto scattererIt = (*job)->scatterersById.find(scattererKey->scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s does not exist",
            scattererKey->jobId,
            scattererKey->scattererId));
  }
  std::vector<std::pair<std::string, QueueKey>> bindings;
  for (const auto& [subportName, childTargetRef] :
       scattererIt->second.subportToChildLinkRef) {
    const absl::StatusOr<GathererSubportRef> gathererSubportRef =
        parseGathererSubportRef(childTargetRef);
    if (gathererSubportRef.ok()) {
      continue;
    }
    // A lookup, not an admission: a child bound as anything but a queue
    // producer, a KV binding included, is skipped.
    const absl::StatusOr<const ConnectionBinding*> binding =
        _findAnyBinding(childTargetRef);
    if (binding.ok()) {
      if ((*binding)->connectionType == ConnectionType::kProducer &&
          (*binding)->queueKey.has_value()) {
        bindings.push_back({subportName, *((*binding)->queueKey)});
      }
      continue;
    }
    if (binding.status().code() != absl::StatusCode::kNotFound) {
      return binding.status();
    }
    if (validateUuidField("child_link_ref", childTargetRef).ok()) {
      bindings.push_back(
          {subportName,
           QueueKey{
               .jobId = scattererKey->jobId,
               .queueId = childTargetRef,
           }});
    }
  }
  return bindings;
}

absl::StatusOr<DeterministicMultiQueue::GathererTicketStats>
DeterministicMultiQueue::getGathererTicketStats(const GathererKey& gathererKey) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  return GathererTicketStats{
      .parentTicketCount = gathererIt->second.parentTicketsByMasterMessageId.size(),
      .childTicketCount = gathererIt->second.childTicketsByChildToken.size(),
  };
}

absl::StatusOr<DeterministicMultiQueue::QueueKey>
DeterministicMultiQueue::resolveConnectionQueueKey(
    const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if (!(*binding)->queueKey.has_value()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "connection_id=%s is not queue-bound",
            secretFingerprint(connectionId)));
  }
  return *((*binding)->queueKey);
}

absl::StatusOr<DeterministicMultiQueue::GathererKey>
DeterministicMultiQueue::resolveGathererKeyForDeliveryConnectionId(
    const absl::string_view connectionId) const {
  const absl::StatusOr<QueueKey> queueKey = resolveConnectionQueueKey(connectionId);
  if (!queueKey.ok()) {
    return queueKey.status();
  }
  for (const auto& [jobId, jobState] : jobsById_) {
    for (const auto& [gathererId, gathererState] : jobState.gatherersById) {
      (void)gathererState;
      const GathererKey gathererKey{
          .jobId = jobId,
          .gathererId = gathererId,
      };
      const QueueKey deliveryQueueKey{
          .jobId = gathererKey.jobId,
          .queueId = gathererDeliveryQueueIdFromKey(gathererKey),
      };
      if (deliveryQueueKey.jobId == queueKey->jobId &&
          deliveryQueueKey.queueId == queueKey->queueId) {
        return gathererKey;
      }
    }
  }
  return absl::NotFoundError(
      absl::StrFormat(
          "connection_id=%s is not bound to a gatherer delivery queue",
          secretFingerprint(connectionId)));
}

absl::StatusOr<std::optional<DeterministicMultiQueue::GathererSubportRef>>
DeterministicMultiQueue::resolveConnectionGathererSubportRef(
    const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  if (!(*binding)->gathererSubportRef.has_value()) {
    return std::optional<GathererSubportRef>(std::nullopt);
  }
  return std::optional<GathererSubportRef>(*((*binding)->gathererSubportRef));
}

absl::StatusOr<std::vector<std::string>> DeterministicMultiQueue::listScattererChildTargetRefs(
    const ScattererKey& scattererKey) const {
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::StatusOr<const JobState*> job = _getJobById(scattererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }
  const auto scattererIt = (*job)->scatterersById.find(scattererKey.scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "scatterer_key=%s:%s does not exist",
            scattererKey.jobId,
            scattererKey.scattererId));
  }

  std::vector<std::string> childTargets;
  childTargets.reserve(scattererIt->second.subportToChildLinkRef.size());
  for (const auto& [subportName, childTarget] : scattererIt->second.subportToChildLinkRef) {
    (void)subportName;
    childTargets.push_back(childTarget);
  }
  return childTargets;
}

std::string DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
    const GathererKey& gathererKey) {
  const std::string payload = absl::StrFormat(
      "job_id=%s|gatherer_id=%s", gathererKey.jobId, gathererKey.gathererId);
  return deriveDeterministicCapabilityId(
      kGathererDeliveryQueueCapabilityNamespace, payload);
}

DeterministicQueue::Message DeterministicMultiQueue::_toGathererDeliveryQueueMessage(
    const GatherDelivery& delivery) {
  MultiQueueGatherDelivery gathererDelivery;
  gathererDelivery.set_gather_message_id(delivery.masterMessageContext.messageId);
  *gathererDelivery.mutable_master_message_context() =
      toProtoQueueMessage(delivery.masterMessageContext);
  for (const auto& [subportName, subportMessage] : delivery.subportMessages) {
    MultiQueueGatheredSubportMessage* gatheredSubport =
        gathererDelivery.add_subport_messages();
    gatheredSubport->set_subport_name(subportName);
    *gatheredSubport->mutable_message() = toProtoQueueMessage(subportMessage);
  }

  DeterministicQueue::Message queueMessage{
      .messageId = delivery.masterMessageContext.messageId,
      .payload = gathererDelivery.SerializeAsString(),
      .deadlineUnixMicros = delivery.masterMessageContext.deadlineUnixMicros,
      .traceId = delivery.masterMessageContext.traceId,
  };
  return queueMessage;
}

absl::StatusOr<DeterministicMultiQueue::GatherDelivery>
DeterministicMultiQueue::_fromGathererDeliveryQueueMessage(
    const DeterministicQueue::Message& message) {
  MultiQueueGatherDelivery gathererDelivery;
  if (!gathererDelivery.ParseFromString(message.payload)) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "failed parsing gatherer delivery queue payload message_id=%s",
            message.messageId));
  }

  const DeterministicQueue::Message masterMessageContext =
      fromProtoQueueMessage(gathererDelivery.master_message_context());
  if (masterMessageContext.messageId.empty()) {
    return absl::InvalidArgumentError(
        "gatherer delivery master_message_context.message_id must not be empty");
  }
  const absl::Status masterMessageIdStatus = validateUuidField(
      "master_message_context.message_id", masterMessageContext.messageId);
  if (!masterMessageIdStatus.ok()) {
    return masterMessageIdStatus;
  }
  if (masterMessageContext.payload.empty()) {
    return absl::InvalidArgumentError(
        "gatherer delivery master_message_context.payload must not be empty");
  }
  if (masterMessageContext.traceId.has_value()) {
    const absl::Status traceIdStatus =
        validateUuidField("master_message_context.trace_id", *masterMessageContext.traceId);
    if (!traceIdStatus.ok()) {
      return traceIdStatus;
    }
  }

  GatherDelivery delivery{
      .masterMessageContext = masterMessageContext,
      .subportMessages = {},
  };
  for (const MultiQueueGatheredSubportMessage& subportMessage :
       gathererDelivery.subport_messages()) {
    if (subportMessage.subport_name().empty()) {
      return absl::InvalidArgumentError(
          "gatherer delivery subport_name must not be empty");
    }
    const DeterministicQueue::Message convertedSubportMessage =
        fromProtoQueueMessage(subportMessage.message());
    if (convertedSubportMessage.messageId.empty()) {
      return absl::InvalidArgumentError(
          "gatherer delivery subport_message.message_id must not be empty");
    }
    const absl::Status subportMessageIdStatus = validateUuidField(
        "subport_message.message_id", convertedSubportMessage.messageId);
    if (!subportMessageIdStatus.ok()) {
      return subportMessageIdStatus;
    }
    if (convertedSubportMessage.payload.empty()) {
      return absl::InvalidArgumentError(
          "gatherer delivery subport_message.payload must not be empty");
    }
    if (convertedSubportMessage.traceId.has_value()) {
      const absl::Status subportTraceIdStatus =
          validateUuidField("subport_message.trace_id", *convertedSubportMessage.traceId);
      if (!subportTraceIdStatus.ok()) {
        return subportTraceIdStatus;
      }
    }
    delivery.subportMessages.insert(
        {subportMessage.subport_name(), convertedSubportMessage});
  }
  return delivery;
}

absl::Status DeterministicMultiQueue::_materializeSatisfiedGathererParentTickets(
    const GathererKey& gathererKey,
    GathererState* gathererState) {
  if (gathererState == nullptr) {
    return absl::InvalidArgumentError("gatherer_state must be provided");
  }
  if (gathererState->deliveryQueue == nullptr) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s missing gatherer delivery queue",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  const absl::Status promiseStatus = _checkNotPromiseTaskQueue(
      QueueKey{
          .jobId = gathererKey.jobId,
          .queueId = gathererDeliveryQueueIdFromKey(gathererKey),
      },
      absl::StrFormat(
          "gatherer_key=%s:%s", gathererKey.jobId, gathererKey.gathererId));
  if (!promiseStatus.ok()) {
    return promiseStatus;
  }

  const absl::StatusOr<GathererTicketOwner> owner =
      _gathererTicketOwner(gathererKey);
  if (!owner.ok()) {
    return owner.status();
  }
  if (owner->state != gathererState) {
    ABSL_LOG(ERROR) << "materialize given a gatherer state its key does not "
                    << "name: gatherer_key=" << gathererKey.jobId << ":"
                    << gathererKey.gathererId;
    return absl::InternalError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not name the gatherer state to "
            "materialize",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  for (auto parentIt = gathererState->parentTicketsByMasterMessageId.begin();
       parentIt != gathererState->parentTicketsByMasterMessageId.end();) {
    bool allFilled = true;
    for (const auto& [subportName, slot] : parentIt->second.subportSlotsByName) {
      (void)subportName;
      if (!slot.filled) {
        allFilled = false;
        break;
      }
    }
    if (!allFilled) {
      ++parentIt;
      continue;
    }

    GatherDelivery delivery{
        .masterMessageContext = parentIt->second.masterMessageContext,
        .subportMessages = {},
    };
    for (const auto& [subportName, slot] : parentIt->second.subportSlotsByName) {
      delivery.subportMessages.insert({subportName, slot.message});
    }
    const DeterministicQueue::Message queueMessage =
        _toGathererDeliveryQueueMessage(delivery);
    const absl::Status enqueueStatus = gathererState->deliveryQueue->enqueue(queueMessage);
    if (!enqueueStatus.ok()) {
      return enqueueStatus;
    }
    const std::string parentMessageId = parentIt->first;
    parentIt = _eraseParentTicket(*owner, parentIt);
    for (auto childIt = gathererState->childTicketsByChildToken.begin();
         childIt != gathererState->childTicketsByChildToken.end();) {
      if (childIt->second.parentMessageId == parentMessageId) {
        childIt = _eraseChildTicket(*owner, childIt);
      } else {
        ++childIt;
      }
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<DeterministicMultiQueue::GathererSubportRef>
DeterministicMultiQueue::parseGathererSubportRef(
    const absl::string_view gathererSubportRef) {
  if (gathererSubportRef.empty()) {
    return absl::InvalidArgumentError("gatherer_subport_ref must be non-empty");
  }
  const size_t slashPos = gathererSubportRef.rfind('/');
  if (slashPos == absl::string_view::npos || slashPos == 0 ||
      slashPos == gathererSubportRef.size() - 1) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "gatherer_subport_ref=%s must have format <gatherer_link_ref>/<subport_name>",
            gathererSubportRef));
  }
  const absl::string_view gathererLinkRef = gathererSubportRef.substr(0, slashPos);
  const absl::string_view subportName = gathererSubportRef.substr(slashPos + 1);
  if (gathererLinkRef.empty() || subportName.empty()) {
    return absl::InvalidArgumentError(
        "gatherer_subport_ref parts must be non-empty");
  }
  return GathererSubportRef{
      .gathererLinkRef = std::string(gathererLinkRef),
      .subportName = std::string(subportName),
  };
}

folly::coro::Task<absl::StatusOr<MultiQueueSnapshotState>>
DeterministicMultiQueue::co_buildSnapshotState(
    const SnapshotScope scope) const {
  MultiQueueSnapshotState snapshot;
  for (const auto& [jobId, jobState] : jobsById_) {
    snapshot.add_job_ids_sorted(jobId);
    // Multi-queue design §8 item 9: one key entry per job, in job order.
    MultiQueueJobKeyEntry* keyEntry = snapshot.add_job_keys_sorted_by_job_id();
    keyEntry->set_job_id(jobId);
    keyEntry->set_connection_id_key(jobState.connectionIdKey);
    for (const auto& [queueId, queue] : jobState.queuesById) {
      QueueKind queueKind = QueueKind::kDeterministic;
      const auto queueKindIt = jobState.queueKindsById.find(queueId);
      if (queueKindIt != jobState.queueKindsById.end()) {
        queueKind = queueKindIt->second;
      }
      MultiQueueQueueEntry* queueEntry =
          snapshot.add_queues_sorted_by_job_id_and_queue_id();
      queueEntry->mutable_queue_key()->set_job_id(jobId);
      queueEntry->mutable_queue_key()->set_queue_id(queueId);
      queueEntry->set_queue_kind(_toProtoQueueKind(queueKind));
      *queueEntry->mutable_queue_snapshot_state() =
          co_await queue->co_buildSnapshotState();
    }

    for (const auto& [scattererId, scattererState] : jobState.scatterersById) {
      MultiQueueScattererEntry* scattererEntry =
          snapshot.add_scatterers_sorted_by_job_id_and_scatterer_id();
      scattererEntry->mutable_scatterer_key()->set_job_id(jobId);
      scattererEntry->mutable_scatterer_key()->set_scatterer_id(scattererId);
      scattererEntry->mutable_gatherer_key()->set_job_id(jobId);
      scattererEntry->mutable_gatherer_key()->set_gatherer_id(scattererState.gathererId);
      scattererEntry->set_default_timeout_millis(scattererState.defaultTimeoutMillis);
      for (const auto& [subportName, childLinkRef] :
           scattererState.subportToChildLinkRef) {
        MultiQueueScatterSubportBinding* binding =
            scattererEntry->add_subport_bindings();
        binding->set_subport_name(subportName);
        binding->set_child_link_ref(childLinkRef);
      }
      // B-tree iteration is ordered by packed UUID bytes.
      for (const PackedUuid& masterMessageId :
           scattererState.currentEpochScatterReceipts) {
        scattererEntry->add_current_epoch_scatter_receipts_sorted(
            masterMessageId.toString());
      }
      for (const PackedUuid& masterMessageId :
           scattererState.previousEpochScatterReceipts) {
        scattererEntry->add_previous_epoch_scatter_receipts_sorted(
            masterMessageId.toString());
      }
      scattererEntry->set_current_epoch_scatter_receipt_count(
          scattererState.currentEpochScatterReceiptCount);
    }

    for (const auto& [gathererId, gathererState] : jobState.gatherersById) {
      MultiQueueGathererEntry* gathererEntry =
          snapshot.add_gatherers_sorted_by_job_id_and_gatherer_id();
      gathererEntry->mutable_gatherer_key()->set_job_id(jobId);
      gathererEntry->mutable_gatherer_key()->set_gatherer_id(gathererId);
      gathererEntry->set_default_timeout_millis(gathererState.defaultTimeoutMillis);
      gathererEntry->set_pending_ack_max_duration_millis(
          gathererState.pendingAckMaxDurationMillis);
      for (const std::string& subportName : gathererState.subportNames) {
        gathererEntry->add_subport_names_sorted(subportName);
      }
      if (gathererState.deliveryQueue != nullptr) {
        *gathererEntry->mutable_gatherer_delivery_queue_snapshot_state() =
            co_await gathererState.deliveryQueue->co_buildSnapshotState();
      }
      for (const auto& [masterMessageId, parentTicket] :
           gathererState.parentTicketsByMasterMessageId) {
        MultiQueueGathererParentTicketEntry* parentEntry =
            gathererEntry->add_parent_tickets_sorted();
        parentEntry->set_master_message_id(masterMessageId);
        parentEntry->set_expires_at_unix_micros(parentTicket.expiresAtUnixMicros);
        for (const std::string& expectedSubportName :
             parentTicket.expectedSubportNames) {
          parentEntry->add_expected_subport_names_sorted(expectedSubportName);
        }
        *parentEntry->mutable_master_message_context() =
            toProtoQueueMessage(parentTicket.masterMessageContext);

        for (const auto& [subportName, subportSlot] :
             parentTicket.subportSlotsByName) {
          MultiQueueGathererParentSubportSlot* slotEntry =
              parentEntry->add_subport_slots_sorted();
          slotEntry->set_subport_name(subportName);
          slotEntry->set_filled(subportSlot.filled);
          if (subportSlot.filled) {
            *slotEntry->mutable_message() = toProtoQueueMessage(subportSlot.message);
          }
        }
      }

      for (const auto& [childToken, childTicket] :
           gathererState.childTicketsByChildToken) {
        MultiQueueGathererChildTicketEntry* childEntry =
            gathererEntry->add_child_tickets_sorted();
        childEntry->set_child_token(childToken);
        childEntry->set_parent_message_id(childTicket.parentMessageId);
        childEntry->set_subport_name(childTicket.subportName);
        childEntry->set_expires_at_unix_micros(childTicket.expiresAtUnixMicros);
      }
      const auto appendOutcome = [](
                                     const PackedUuid& childToken,
                                     const GathererChildOutcomeState& outcome,
                                     MultiQueueGathererChildOutcomeEntry* entry) {
        entry->set_child_token(childToken.toString());
        entry->set_parent_message_id(outcome.parentMessageId.toString());
        entry->set_subport_name(outcome.subportName);
        entry->set_disposition(
            outcome.disposition == GathererChildOutcomeDisposition::kCompleted
                ? MultiQueueGathererChildOutcomeDisposition::
                      MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_COMPLETED
                : MultiQueueGathererChildOutcomeDisposition::
                      MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_EXPIRED);
        if (outcome.acceptedOutputMessageId.has_value()) {
          entry->set_accepted_output_message_id(
              outcome.acceptedOutputMessageId->toString());
        }
      };
      for (const auto& [childToken, outcome] :
           gathererState.currentEpochChildOutcomesByChildToken) {
        appendOutcome(
            childToken,
            outcome,
            gathererEntry->add_current_epoch_child_outcomes_sorted());
      }
      for (const auto& [childToken, outcome] :
           gathererState.previousEpochChildOutcomesByChildToken) {
        appendOutcome(
            childToken,
            outcome,
            gathererEntry->add_previous_epoch_child_outcomes_sorted());
      }
      gathererEntry->set_current_epoch_child_outcome_count(
          gathererState.currentEpochChildOutcomeCount);
      gathererEntry->set_child_outcome_completed_recorded_count(
          gathererState.childOutcomeCompletedRecordedCount);
      gathererEntry->set_child_outcome_expired_recorded_count(
          gathererState.childOutcomeExpiredRecordedCount);
      gathererEntry->set_child_outcome_completed_replay_hit_count(
          gathererState.childOutcomeCompletedReplayHitCount);
      gathererEntry->set_child_outcome_expired_late_reply_count(
          gathererState.childOutcomeExpiredLateReplyCount);
      gathererEntry->set_child_outcome_identity_conflict_count(
          gathererState.childOutcomeIdentityConflictCount);
      gathererEntry->set_child_outcome_unknown_token_count(
          gathererState.childOutcomeUnknownTokenCount);
      gathererEntry->set_child_outcome_rotation_count(
          gathererState.childOutcomeRotationCount);
      gathererEntry->set_child_outcome_eviction_count(
          gathererState.childOutcomeEvictionCount);
    }
  }

  for (const auto& [connectionId, binding] : connectionBindingsById_) {
    *snapshot.add_connections_sorted_by_connection_id() =
        _toProtoConnectionBinding(connectionId, binding);
  }

  for (const auto& [nodeId, nodeBinding] : nodeBindingsById_) {
    MultiQueueNodeBinding* nodeEntry = snapshot.add_nodes_sorted_by_node_id();
    nodeEntry->set_node_id(nodeId);
    nodeEntry->set_job_id(nodeBinding.jobId);
  }

  // The map is ordered by (job_id, namespace_id).
  for (const auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    *snapshot.add_promise_namespaces_sorted_by_job_id_and_namespace_id() =
        arena.buildSnapshotEntry();
  }
  if (scope == SnapshotScope::kFull) {
    kvStoreTable_.appendSnapshotEntries(&snapshot);
  }
  co_return snapshot;
}

folly::coro::Task<absl::Status> DeterministicMultiQueue::co_restoreSnapshotState(
    const MultiQueueSnapshotState& snapshotState) {
  const absl::Status reservedStatus = checkRemovedSnapshotField(snapshotState);
  if (!reservedStatus.ok()) {
    co_return reservedStatus;
  }
  std::map<std::string, JobState> candidateJobsById;
  std::map<std::string, NodeBinding> candidateNodeBindingsById;
  std::map<std::string, ConnectionBinding> candidateConnectionBindingsById;

  for (const std::string& jobId : snapshotState.job_ids_sorted()) {
    const absl::Status jobIdStatus = _validateJobId(jobId);
    if (!jobIdStatus.ok()) {
      co_return absl::Status(
          jobIdStatus.code(),
          absl::StrFormat(
              "snapshot contains invalid job_id=%s: %s",
              jobId,
              jobIdStatus.message()));
    }
    if (!candidateJobsById.insert({jobId, JobState{}}).second) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat("snapshot contains duplicate job_id=%s", jobId));
    }
  }

  // Multi-queue design §8 restore rejection 6: every job has exactly one key
  // entry, every key entry names a known job, and every key is 32 bytes.
  std::set<std::string> keyedJobIds;
  for (const MultiQueueJobKeyEntry& keyEntry :
       snapshotState.job_keys_sorted_by_job_id()) {
    auto candidateJobIt = candidateJobsById.find(keyEntry.job_id());
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot job key entry references unknown job_id=%s",
              keyEntry.job_id()));
    }
    if (!keyedJobIds.insert(keyEntry.job_id()).second) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains more than one key entry for job_id=%s",
              keyEntry.job_id()));
    }
    if (keyEntry.connection_id_key().size() != kConnectionIdKeySize) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id_key for job_id=%s must be %d bytes, "
              "got %d bytes",
              keyEntry.job_id(),
              kConnectionIdKeySize,
              keyEntry.connection_id_key().size()));
    }
    candidateJobIt->second.connectionIdKey = keyEntry.connection_id_key();
  }
  for (const auto& [jobId, jobState] : candidateJobsById) {
    (void)jobState;
    if (!keyedJobIds.contains(jobId)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat("snapshot job_id=%s has no key entry", jobId));
    }
  }

  for (const MultiQueueQueueEntry& queueEntry :
       snapshotState.queues_sorted_by_job_id_and_queue_id()) {
    if (!queueEntry.has_queue_key()) {
      co_return absl::InvalidArgumentError(
          "snapshot queue entry missing queue_key");
    }
    const QueueKey queueKey{
        .jobId = queueEntry.queue_key().job_id(),
        .queueId = queueEntry.queue_key().queue_id(),
    };
    const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
    if (!queueKeyStatus.ok()) {
      co_return absl::Status(
          queueKeyStatus.code(),
          absl::StrFormat(
              "invalid snapshot queue_key=%s: %s",
              _formatQueueKey(queueKey),
              queueKeyStatus.message()));
    }

    auto candidateJobIt = candidateJobsById.find(queueKey.jobId);
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot queue references unknown job_id=%s",
              queueKey.jobId));
    }

    const absl::StatusOr<QueueKind> queueKind =
        _fromProtoQueueKind(queueEntry.queue_kind());
    if (!queueKind.ok()) {
      co_return absl::Status(
          queueKind.status().code(),
          absl::StrFormat(
              "invalid snapshot queue kind for queue=%s: %s",
              _formatQueueKey(queueKey),
              queueKind.status().message()));
    }

    const auto [candidateQueueIt, inserted] =
        candidateJobIt->second.queuesById.insert(
            {queueKey.queueId,
             std::make_shared<DeterministicQueue>(
                 0, _formatQueueKey(queueKey))});
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate queue=%s",
              _formatQueueKey(queueKey)));
    }

    candidateJobIt->second.queueKindsById.insert({queueKey.queueId, *queueKind});
    candidateJobIt->second.connectionIdsByQueueId.try_emplace(
        queueKey.queueId, std::set<std::string>());

    const absl::Status restoreStatus =
        co_await candidateQueueIt->second->co_restoreSnapshotState(
            queueEntry.queue_snapshot_state());
    if (!restoreStatus.ok()) {
      co_return absl::Status(
          restoreStatus.code(),
          absl::StrFormat(
              "failed restoring queue=%s snapshot: %s",
              _formatQueueKey(queueKey),
              restoreStatus.message()));
    }

  }

  for (const MultiQueueGathererEntry& gathererEntry :
       snapshotState.gatherers_sorted_by_job_id_and_gatherer_id()) {
    if (!gathererEntry.has_gatherer_key()) {
      co_return absl::InvalidArgumentError(
          "snapshot gatherer entry missing gatherer_key");
    }
    const GathererKey gathererKey{
        .jobId = gathererEntry.gatherer_key().job_id(),
        .gathererId = gathererEntry.gatherer_key().gatherer_id(),
    };
    const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
    if (!gathererKeyStatus.ok()) {
      co_return absl::Status(
          gathererKeyStatus.code(),
          absl::StrFormat(
              "invalid snapshot gatherer_key=%s:%s: %s",
              gathererKey.jobId,
              gathererKey.gathererId,
              gathererKeyStatus.message()));
    }
    if (gathererEntry.default_timeout_millis() <= 0) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot gatherer_key=%s:%s has non-positive default_timeout_millis",
              gathererKey.jobId,
              gathererKey.gathererId));
    }
    if (gathererEntry.pending_ack_max_duration_millis() <= 0) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot gatherer_key=%s:%s has non-positive "
              "pending_ack_max_duration_millis",
              gathererKey.jobId,
              gathererKey.gathererId));
    }

    auto candidateJobIt = candidateJobsById.find(gathererKey.jobId);
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot gatherer_key=%s:%s references unknown job_id=%s",
              gathererKey.jobId,
              gathererKey.gathererId,
              gathererKey.jobId));
    }

    std::vector<std::string> gathererSubportNames;
    gathererSubportNames.reserve(gathererEntry.subport_names_sorted_size());
    for (const std::string& subportName : gathererEntry.subport_names_sorted()) {
      gathererSubportNames.push_back(subportName);
    }
    const absl::StatusOr<std::set<std::string>> normalizedGathererSubportNames =
        _normalizeSubportNames(gathererSubportNames);
    if (!normalizedGathererSubportNames.ok()) {
      co_return absl::Status(
          normalizedGathererSubportNames.status().code(),
          absl::StrFormat(
              "snapshot gatherer_key=%s:%s has invalid subport_names: %s",
              gathererKey.jobId,
              gathererKey.gathererId,
              normalizedGathererSubportNames.status().message()));
    }

    GathererState gathererState{
        .subportNames = *normalizedGathererSubportNames,
        .defaultTimeoutMillis = gathererEntry.default_timeout_millis(),
        .pendingAckMaxDurationMillis =
            gathererEntry.pending_ack_max_duration_millis(),
        .parentTicketsByMasterMessageId = {},
        .childTicketsByChildToken = {},
        .currentEpochChildOutcomesByChildToken = {},
        .previousEpochChildOutcomesByChildToken = {},
        .currentEpochChildOutcomeCount = 0,
        .childOutcomeCompletedRecordedCount =
            gathererEntry.child_outcome_completed_recorded_count(),
        .childOutcomeExpiredRecordedCount =
            gathererEntry.child_outcome_expired_recorded_count(),
        .childOutcomeCompletedReplayHitCount =
            gathererEntry.child_outcome_completed_replay_hit_count(),
        .childOutcomeExpiredLateReplyCount =
            gathererEntry.child_outcome_expired_late_reply_count(),
        .childOutcomeIdentityConflictCount =
            gathererEntry.child_outcome_identity_conflict_count(),
        .childOutcomeUnknownTokenCount =
            gathererEntry.child_outcome_unknown_token_count(),
        .childOutcomeRotationCount =
            gathererEntry.child_outcome_rotation_count(),
        .childOutcomeEvictionCount =
            gathererEntry.child_outcome_eviction_count(),
        .deliveryQueue = nullptr,
    };

    const QueueKey gathererDeliveryQueueKey{
        .jobId = gathererKey.jobId,
        .queueId = gathererDeliveryQueueIdFromKey(gathererKey),
    };
    auto gathererDeliveryQueueIt =
        candidateJobIt->second.queuesById.find(gathererDeliveryQueueKey.queueId);
    bool gathererDeliveryQueueInserted = false;
    if (gathererDeliveryQueueIt == candidateJobIt->second.queuesById.end()) {
      gathererDeliveryQueueIt =
          candidateJobIt->second.queuesById
              .insert(
                  {gathererDeliveryQueueKey.queueId,
                   std::make_shared<DeterministicQueue>(
                       0, _formatQueueKey(gathererDeliveryQueueKey))})
              .first;
      gathererDeliveryQueueInserted = true;
    }
    candidateJobIt->second.queueKindsById[gathererDeliveryQueueKey.queueId] =
        QueueKind::kDeterministic;
    candidateJobIt->second.connectionIdsByQueueId.try_emplace(
        gathererDeliveryQueueKey.queueId, std::set<std::string>());
    gathererState.deliveryQueue = gathererDeliveryQueueIt->second;
    if (gathererEntry.has_gatherer_delivery_queue_snapshot_state()) {
      const absl::Status gathererDeliveryRestoreStatus =
          co_await gathererState.deliveryQueue->co_restoreSnapshotState(
              gathererEntry.gatherer_delivery_queue_snapshot_state());
      if (!gathererDeliveryRestoreStatus.ok()) {
        co_return absl::Status(
            gathererDeliveryRestoreStatus.code(),
            absl::StrFormat(
                "failed restoring gatherer delivery queue gatherer_key=%s:%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                gathererDeliveryRestoreStatus.message()));
      }
    } else if (gathererDeliveryQueueInserted) {
      QueueSnapshotState gathererDeliveryQueueSnapshot;
      gathererDeliveryQueueSnapshot.set_pending_ack_max_duration_millis(
          gathererEntry.pending_ack_max_duration_millis());
      const absl::Status gathererDeliveryRestoreStatus =
          co_await gathererState.deliveryQueue->co_restoreSnapshotState(
              gathererDeliveryQueueSnapshot);
      if (!gathererDeliveryRestoreStatus.ok()) {
        co_return absl::Status(
            gathererDeliveryRestoreStatus.code(),
            absl::StrFormat(
                "failed initializing gatherer delivery queue gatherer_key=%s:%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                gathererDeliveryRestoreStatus.message()));
      }
    }
    for (const MultiQueueGathererParentTicketEntry& parentEntry :
         gathererEntry.parent_tickets_sorted()) {
      const absl::Status parentTraceStatus = _validateCorrelationId(
          "master_message_id", parentEntry.master_message_id());
      if (!parentTraceStatus.ok()) {
        co_return absl::Status(
            parentTraceStatus.code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s has invalid master_message_id=%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                parentEntry.master_message_id(),
                parentTraceStatus.message()));
      }
      if (parentEntry.expires_at_unix_micros() < 0) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s master_message_id=%s has negative "
                "expires_at_unix_micros",
                gathererKey.jobId,
                gathererKey.gathererId,
                parentEntry.master_message_id()));
      }
      const absl::Status masterContextStatus = _validateMessageShape(
          fromProtoQueueMessage(parentEntry.master_message_context()),
          "master_message_context");
      if (!masterContextStatus.ok()) {
        co_return absl::Status(
            masterContextStatus.code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s master_message_id=%s has invalid "
                "master_message_context: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                parentEntry.master_message_id(),
                masterContextStatus.message()));
      }

      std::vector<std::string> expectedSubportNames;
      expectedSubportNames.reserve(parentEntry.expected_subport_names_sorted_size());
      for (const std::string& subportName :
           parentEntry.expected_subport_names_sorted()) {
        expectedSubportNames.push_back(subportName);
      }
      const absl::StatusOr<std::set<std::string>> normalizedExpectedSubports =
          _normalizeSubportNames(expectedSubportNames);
      if (!normalizedExpectedSubports.ok()) {
        co_return absl::Status(
            normalizedExpectedSubports.status().code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s master_message_id=%s has invalid expected "
                "subport names: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                parentEntry.master_message_id(),
                normalizedExpectedSubports.status().message()));
      }
      for (const std::string& expectedSubport : *normalizedExpectedSubports) {
        if (!gathererState.subportNames.contains(expectedSubport)) {
          co_return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot gatherer_key=%s:%s master_message_id=%s expected subport=%s "
                  "is unknown",
                  gathererKey.jobId,
                  gathererKey.gathererId,
                  parentEntry.master_message_id(),
                  expectedSubport));
        }
      }

      GathererParentTicketState parentState{
          .expectedSubportNames = *normalizedExpectedSubports,
          .subportSlotsByName = {},
          .masterMessageContext =
              fromProtoQueueMessage(parentEntry.master_message_context()),
          .expiresAtUnixMicros = parentEntry.expires_at_unix_micros(),
      };
      for (const std::string& expectedSubport : *normalizedExpectedSubports) {
        parentState.subportSlotsByName.insert(
            {expectedSubport, GathererParentSubportSlotState{}});
      }

      for (const MultiQueueGathererParentSubportSlot& slotEntry :
           parentEntry.subport_slots_sorted()) {
        const absl::Status subportStatus =
            _validateSubportName(slotEntry.subport_name());
        if (!subportStatus.ok()) {
          co_return absl::Status(
              subportStatus.code(),
              absl::StrFormat(
                  "snapshot gatherer_key=%s:%s master_message_id=%s has invalid slot "
                  "subport_name=%s: %s",
                  gathererKey.jobId,
                  gathererKey.gathererId,
                  parentEntry.master_message_id(),
                  slotEntry.subport_name(),
                  subportStatus.message()));
        }
        auto parentSlotIt =
            parentState.subportSlotsByName.find(slotEntry.subport_name());
        if (parentSlotIt == parentState.subportSlotsByName.end()) {
          co_return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot gatherer_key=%s:%s master_message_id=%s contains slot "
                  "subport_name=%s outside expected set",
                  gathererKey.jobId,
                  gathererKey.gathererId,
                  parentEntry.master_message_id(),
                  slotEntry.subport_name()));
        }
        if (slotEntry.filled()) {
          const DeterministicQueue::Message slotMessage =
              fromProtoQueueMessage(slotEntry.message());
          const absl::Status slotMessageStatus =
              _validateMessageShape(slotMessage, "slot_message");
          if (!slotMessageStatus.ok()) {
            co_return absl::Status(
                slotMessageStatus.code(),
                absl::StrFormat(
                    "snapshot gatherer_key=%s:%s master_message_id=%s slot "
                    "subport_name=%s has invalid message: %s",
                    gathererKey.jobId,
                    gathererKey.gathererId,
                    parentEntry.master_message_id(),
                    slotEntry.subport_name(),
                    slotMessageStatus.message()));
          }
          parentSlotIt->second.filled = true;
          parentSlotIt->second.message = slotMessage;
        }
      }

      const bool parentInserted = gathererState.parentTicketsByMasterMessageId
                                      .insert(
                                          {parentEntry.master_message_id(),
                                           std::move(parentState)})
                                      .second;
      if (!parentInserted) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s contains duplicate master_message_id=%s",
                gathererKey.jobId,
                gathererKey.gathererId,
                parentEntry.master_message_id()));
      }
    }

    for (const MultiQueueGathererChildTicketEntry& childEntry :
         gathererEntry.child_tickets_sorted()) {
      const absl::Status childTraceStatus =
          _validateCorrelationId("child_token", childEntry.child_token());
      if (!childTraceStatus.ok()) {
        co_return absl::Status(
            childTraceStatus.code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s has invalid child_token=%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token(),
                childTraceStatus.message()));
      }
      const absl::Status parentTraceStatus =
          _validateCorrelationId("parent_message_id", childEntry.parent_message_id());
      if (!parentTraceStatus.ok()) {
        co_return absl::Status(
            parentTraceStatus.code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s child_token=%s has invalid "
                "parent_message_id=%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token(),
                childEntry.parent_message_id(),
                parentTraceStatus.message()));
      }
      const absl::Status subportStatus =
          _validateSubportName(childEntry.subport_name());
      if (!subportStatus.ok()) {
        co_return absl::Status(
            subportStatus.code(),
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s child_token=%s has invalid "
                "subport_name=%s: %s",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token(),
                childEntry.subport_name(),
                subportStatus.message()));
      }
      if (childEntry.expires_at_unix_micros() < 0) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s child_token=%s has negative "
                "expires_at_unix_micros",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token()));
      }
      const auto parentIt = gathererState.parentTicketsByMasterMessageId.find(
          childEntry.parent_message_id());
      if (parentIt == gathererState.parentTicketsByMasterMessageId.end()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s child_token=%s references missing "
                "parent_message_id=%s",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token(),
                childEntry.parent_message_id()));
      }
      if (!parentIt->second.expectedSubportNames.contains(childEntry.subport_name())) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s child_token=%s references subport_name=%s "
                "outside parent expected set",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token(),
                childEntry.subport_name()));
      }

      const bool childInserted =
          gathererState.childTicketsByChildToken
              .insert(
                  {childEntry.child_token(),
                   GathererChildTicketState{
                       .parentMessageId = childEntry.parent_message_id(),
                       .subportName = childEntry.subport_name(),
                       .expiresAtUnixMicros = childEntry.expires_at_unix_micros(),
                   }})
              .second;
      if (!childInserted) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot gatherer_key=%s:%s contains duplicate child_token=%s",
                gathererKey.jobId,
                gathererKey.gathererId,
                childEntry.child_token()));
      }
    }

    absl::btree_set<PackedUuid> activeChildTokens;
    for (const auto& [childToken, childTicket] :
         gathererState.childTicketsByChildToken) {
      static_cast<void>(childTicket);
      const absl::StatusOr<PackedUuid> packedChildToken =
          PackedUuid::parse(childToken);
      if (!packedChildToken.ok()) {
        co_return packedChildToken.status();
      }
      activeChildTokens.insert(*packedChildToken);
    }

    const auto restoreOutcomes = [this,
                                  &activeChildTokens,
                                  &gathererKey,
                                  &gathererState](
                                     const google::protobuf::RepeatedPtrField<
                                         MultiQueueGathererChildOutcomeEntry>&
                                         entries,
                                     absl::btree_map<
                                         PackedUuid,
                                         GathererChildOutcomeState>* target)
        -> absl::Status {
      if (target == nullptr) {
        return absl::InvalidArgumentError("outcome target must be provided");
      }
      for (const MultiQueueGathererChildOutcomeEntry& entry : entries) {
        const absl::StatusOr<PackedUuid> childToken =
            PackedUuid::parse(entry.child_token());
        if (!childToken.ok()) {
          return childToken.status();
        }
        const absl::StatusOr<PackedUuid> parentMessageId =
            PackedUuid::parse(entry.parent_message_id());
        if (!parentMessageId.ok()) {
          return parentMessageId.status();
        }
        const absl::Status subportStatus =
            _validateSubportName(entry.subport_name());
        if (!subportStatus.ok()) {
          return subportStatus;
        }
        if (!gathererState.subportNames.contains(entry.subport_name())) {
          return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot gatherer_key=%s:%s child outcome token=%s "
                  "references unknown subport_name=%s",
                  gathererKey.jobId,
                  gathererKey.gathererId,
                  entry.child_token(),
                  entry.subport_name()));
        }
        if (activeChildTokens.contains(*childToken)) {
          return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot child_token=%s appears in active and terminal "
                  "state",
                  entry.child_token()));
        }
        GathererChildOutcomeState outcome{
            .parentMessageId = *parentMessageId,
            .subportName = entry.subport_name(),
            .disposition = GathererChildOutcomeDisposition::kExpired,
            .acceptedOutputMessageId = std::nullopt,
        };
        switch (entry.disposition()) {
          case MultiQueueGathererChildOutcomeDisposition::
              MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_COMPLETED: {
            const absl::StatusOr<PackedUuid> acceptedOutputMessageId =
                PackedUuid::parse(entry.accepted_output_message_id());
            if (!acceptedOutputMessageId.ok()) {
              return acceptedOutputMessageId.status();
            }
            outcome.disposition = GathererChildOutcomeDisposition::kCompleted;
            outcome.acceptedOutputMessageId =
                *acceptedOutputMessageId;
            break;
          }
          case MultiQueueGathererChildOutcomeDisposition::
              MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_EXPIRED:
            if (!entry.accepted_output_message_id().empty()) {
              return absl::InvalidArgumentError(
                  absl::StrFormat(
                      "snapshot expired child_token=%s claims accepted "
                      "output_message_id=%s",
                      entry.child_token(),
                      entry.accepted_output_message_id()));
            }
            break;
          case MultiQueueGathererChildOutcomeDisposition::
              MULTI_QUEUE_GATHERER_CHILD_OUTCOME_DISPOSITION_UNSPECIFIED:
          default:
            return absl::InvalidArgumentError(
                absl::StrFormat(
                    "snapshot child_token=%s has invalid disposition=%d",
                    entry.child_token(),
                    static_cast<int>(entry.disposition())));
        }
        if (!target->insert({*childToken, std::move(outcome)}).second) {
          return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot contains duplicate child outcome token=%s",
                  entry.child_token()));
        }
      }
      return absl::OkStatus();
    };

    const absl::Status currentOutcomeStatus = restoreOutcomes(
        gathererEntry.current_epoch_child_outcomes_sorted(),
        &gathererState.currentEpochChildOutcomesByChildToken);
    if (!currentOutcomeStatus.ok()) {
      co_return currentOutcomeStatus;
    }
    const absl::Status previousOutcomeStatus = restoreOutcomes(
        gathererEntry.previous_epoch_child_outcomes_sorted(),
        &gathererState.previousEpochChildOutcomesByChildToken);
    if (!previousOutcomeStatus.ok()) {
      co_return previousOutcomeStatus;
    }
    for (const auto& [childToken, outcome] :
         gathererState.currentEpochChildOutcomesByChildToken) {
      static_cast<void>(outcome);
      if (
          gathererState.previousEpochChildOutcomesByChildToken.contains(
              childToken)) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot child_token=%s appears in both outcome epochs",
                childToken.toString()));
      }
    }
    gathererState.currentEpochChildOutcomeCount =
        gathererEntry.current_epoch_child_outcome_count();
    if (
        gathererState.currentEpochChildOutcomeCount !=
        gathererState.currentEpochChildOutcomesByChildToken.size()) {
      co_return absl::InvalidArgumentError(
          "snapshot current child outcome count does not match entries");
    }
    if (
        gathererState.currentEpochChildOutcomeCount >=
        _gathererChildOutcomeEpochCapacity()) {
      co_return absl::InvalidArgumentError(
          "snapshot current child outcome count reaches epoch capacity");
    }

    const bool gathererInserted = candidateJobIt->second.gatherersById
                                     .insert({gathererKey.gathererId, std::move(gathererState)})
                                     .second;
    if (!gathererInserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate gatherer_key=%s:%s",
              gathererKey.jobId,
              gathererKey.gathererId));
    }
  }

  for (const MultiQueueScattererEntry& scattererEntry :
       snapshotState.scatterers_sorted_by_job_id_and_scatterer_id()) {
    if (!scattererEntry.has_scatterer_key()) {
      co_return absl::InvalidArgumentError(
          "snapshot scatterer entry missing scatterer_key");
    }
    if (!scattererEntry.has_gatherer_key()) {
      co_return absl::InvalidArgumentError(
          "snapshot scatterer entry missing gatherer_key");
    }
    const ScattererKey scattererKey{
        .jobId = scattererEntry.scatterer_key().job_id(),
        .scattererId = scattererEntry.scatterer_key().scatterer_id(),
    };
    const GathererKey gathererKey{
        .jobId = scattererEntry.gatherer_key().job_id(),
        .gathererId = scattererEntry.gatherer_key().gatherer_id(),
    };
    const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
    if (!scattererKeyStatus.ok()) {
      co_return absl::Status(
          scattererKeyStatus.code(),
          absl::StrFormat(
              "invalid snapshot scatterer_key=%s:%s: %s",
              scattererKey.jobId,
              scattererKey.scattererId,
              scattererKeyStatus.message()));
    }
    const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
    if (!gathererKeyStatus.ok()) {
      co_return absl::Status(
          gathererKeyStatus.code(),
          absl::StrFormat(
              "invalid snapshot gatherer_key=%s:%s on scatterer_key=%s:%s: %s",
              gathererKey.jobId,
              gathererKey.gathererId,
              scattererKey.jobId,
              scattererKey.scattererId,
              gathererKeyStatus.message()));
    }
    if (scattererKey.jobId != gathererKey.jobId) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s has mismatched gatherer job_id=%s",
              scattererKey.jobId,
              scattererKey.scattererId,
              gathererKey.jobId));
    }
    if (scattererEntry.default_timeout_millis() <= 0) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s has non-positive default_timeout_millis",
              scattererKey.jobId,
              scattererKey.scattererId));
    }

    auto candidateJobIt = candidateJobsById.find(scattererKey.jobId);
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s references unknown job_id=%s",
              scattererKey.jobId,
              scattererKey.scattererId,
              scattererKey.jobId));
    }
    const auto gathererIt =
        candidateJobIt->second.gatherersById.find(gathererKey.gathererId);
    if (gathererIt == candidateJobIt->second.gatherersById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s references unknown gatherer_id=%s",
              scattererKey.jobId,
              scattererKey.scattererId,
              gathererKey.gathererId));
    }

    std::vector<ScatterSubportBinding> scattererBindings;
    scattererBindings.reserve(scattererEntry.subport_bindings_size());
    for (const MultiQueueScatterSubportBinding& binding : scattererEntry.subport_bindings()) {
      scattererBindings.push_back(
          ScatterSubportBinding{
              .subportName = binding.subport_name(),
              .childLinkRef = binding.child_link_ref(),
          });
    }
    const absl::StatusOr<std::map<std::string, std::string>> normalizedBindings =
        _normalizeSubportBindings(scattererBindings);
    if (!normalizedBindings.ok()) {
      co_return absl::Status(
          normalizedBindings.status().code(),
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s has invalid subport bindings: %s",
              scattererKey.jobId,
              scattererKey.scattererId,
              normalizedBindings.status().message()));
    }
    if (normalizedBindings->size() != gathererIt->second.subportNames.size()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s has %d subport bindings but gatherer_id=%s "
              "expects %d",
              scattererKey.jobId,
              scattererKey.scattererId,
              normalizedBindings->size(),
              gathererKey.gathererId,
              gathererIt->second.subportNames.size()));
    }
    for (const auto& [subportName, childLinkRef] : *normalizedBindings) {
      (void)childLinkRef;
      if (!gathererIt->second.subportNames.contains(subportName)) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s subport_name=%s missing from gatherer_id=%s",
                scattererKey.jobId,
                scattererKey.scattererId,
                subportName,
                gathererKey.gathererId));
      }
    }

    absl::btree_set<PackedUuid> currentEpochScatterReceipts;
    for (const std::string& masterMessageId :
         scattererEntry.current_epoch_scatter_receipts_sorted()) {
      const absl::StatusOr<PackedUuid> packedMasterMessageId =
          PackedUuid::parse(masterMessageId);
      if (!packedMasterMessageId.ok()) {
        co_return absl::Status(
            packedMasterMessageId.status().code(),
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s has invalid scatter receipt=%s: %s",
                scattererKey.jobId,
                scattererKey.scattererId,
                masterMessageId,
                packedMasterMessageId.status().message()));
      }
      if (!currentEpochScatterReceipts.insert(*packedMasterMessageId).second) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s has duplicate current epoch scatter receipt=%s",
                scattererKey.jobId,
                scattererKey.scattererId,
                masterMessageId));
      }
    }
    absl::btree_set<PackedUuid> previousEpochScatterReceipts;
    for (const std::string& masterMessageId :
         scattererEntry.previous_epoch_scatter_receipts_sorted()) {
      const absl::StatusOr<PackedUuid> packedMasterMessageId =
          PackedUuid::parse(masterMessageId);
      if (!packedMasterMessageId.ok()) {
        co_return absl::Status(
            packedMasterMessageId.status().code(),
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s has invalid scatter receipt=%s: %s",
                scattererKey.jobId,
                scattererKey.scattererId,
                masterMessageId,
                packedMasterMessageId.status().message()));
      }
      if (!previousEpochScatterReceipts.insert(*packedMasterMessageId).second) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s has duplicate previous epoch scatter receipt=%s",
                scattererKey.jobId,
                scattererKey.scattererId,
                masterMessageId));
      }
    }
    for (const PackedUuid& masterMessageId : currentEpochScatterReceipts) {
      if (previousEpochScatterReceipts.contains(masterMessageId)) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot scatterer_key=%s:%s scatter receipt=%s appears in both "
                "epochs",
                scattererKey.jobId,
                scattererKey.scattererId,
                masterMessageId.toString()));
      }
    }
    if (scattererEntry.current_epoch_scatter_receipt_count() <
        currentEpochScatterReceipts.size()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot scatterer_key=%s:%s current_epoch_scatter_receipt_count=%d is "
              "below its %d recorded receipts",
              scattererKey.jobId,
              scattererKey.scattererId,
              scattererEntry.current_epoch_scatter_receipt_count(),
              currentEpochScatterReceipts.size()));
    }

    const bool scattererInserted = candidateJobIt->second.scatterersById
                                    .insert(
                                        {scattererKey.scattererId,
                                         ScattererState{
                                             .gathererId = gathererKey.gathererId,
                                             .subportToChildLinkRef =
                                                 *normalizedBindings,
                                             .defaultTimeoutMillis =
                                                 scattererEntry.default_timeout_millis(),
                                             .currentEpochScatterReceipts =
                                                 std::move(currentEpochScatterReceipts),
                                             .previousEpochScatterReceipts =
                                                 std::move(previousEpochScatterReceipts),
                                             .currentEpochScatterReceiptCount =
                                                 scattererEntry
                                                     .current_epoch_scatter_receipt_count(),
                                         }})
                                    .second;
    if (!scattererInserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate scatterer_key=%s:%s",
              scattererKey.jobId,
              scattererKey.scattererId));
    }
  }

  for (const MultiQueueNodeBinding& nodeEntry :
       snapshotState.nodes_sorted_by_node_id()) {
    const absl::Status nodeIdStatus = _validateNodeId(nodeEntry.node_id());
    if (!nodeIdStatus.ok()) {
      co_return absl::Status(
          nodeIdStatus.code(),
          absl::StrFormat(
              "invalid snapshot node_id=%s: %s",
              nodeEntry.node_id(),
              nodeIdStatus.message()));
    }

    const absl::Status jobIdStatus = _validateJobId(nodeEntry.job_id());
    if (!jobIdStatus.ok()) {
      co_return absl::Status(
          jobIdStatus.code(),
          absl::StrFormat(
              "invalid snapshot job_id for node_id=%s: %s",
              nodeEntry.node_id(),
              jobIdStatus.message()));
    }

    auto candidateJobIt = candidateJobsById.find(nodeEntry.job_id());
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot node_id=%s references unknown job_id=%s",
              nodeEntry.node_id(),
              nodeEntry.job_id()));
    }

    const bool inserted =
        candidateNodeBindingsById
            .insert(
                {nodeEntry.node_id(),
                 NodeBinding{
                     .jobId = nodeEntry.job_id(),
                     .connectionIds = {},
                     .connectionIdsByQueueId = {},
                 }})
            .second;
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate node_id=%s",
              nodeEntry.node_id()));
    }

    candidateJobIt->second.nodeIds.insert(nodeEntry.node_id());
  }

  for (const MultiQueueConnectionBinding& connectionEntry :
       snapshotState.connections_sorted_by_connection_id()) {
    const absl::Status connectionIdStatus =
        _validateConnectionId(connectionEntry.connection_id());
    if (!connectionIdStatus.ok()) {
      co_return absl::Status(
          connectionIdStatus.code(),
          absl::StrFormat(
              "snapshot has invalid connection_id=%s: %s",
              secretFingerprint(connectionEntry.connection_id()),
              connectionIdStatus.message()));
    }
    const absl::Status nodeIdStatus = _validateNodeId(connectionEntry.node_id());
    if (!nodeIdStatus.ok()) {
      co_return absl::Status(
          nodeIdStatus.code(),
          absl::StrFormat(
              "snapshot connection_id=%s has invalid node_id=%s: %s",
              secretFingerprint(connectionEntry.connection_id()),
              connectionEntry.node_id(),
              nodeIdStatus.message()));
    }

    auto candidateNodeIt = candidateNodeBindingsById.find(connectionEntry.node_id());
    if (candidateNodeIt == candidateNodeBindingsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id=%s references unknown node_id=%s",
              secretFingerprint(connectionEntry.connection_id()),
              connectionEntry.node_id()));
    }

    const absl::StatusOr<ConnectionType> connectionType =
        _fromProtoConnectionType(connectionEntry.connection_type());
    if (!connectionType.ok()) {
      co_return absl::Status(
          connectionType.status().code(),
          absl::StrFormat(
              "snapshot connection_id=%s has invalid connection_type: %s",
              secretFingerprint(connectionEntry.connection_id()),
              connectionType.status().message()));
    }

    const bool hasQueueTarget =
        connectionEntry.has_queue_key() &&
        !connectionEntry.queue_key().job_id().empty() &&
        !connectionEntry.queue_key().queue_id().empty();
    const bool hasGathererSubportTarget = !connectionEntry.gatherer_subport_ref().empty();
    const bool hasScattererTarget =
        connectionEntry.has_scatterer_key() &&
        !connectionEntry.scatterer_key().job_id().empty() &&
        !connectionEntry.scatterer_key().scatterer_id().empty();
    const bool hasKvTarget = !connectionEntry.kv_name().empty();
    const int targetCount =
        static_cast<int>(hasQueueTarget) +
        static_cast<int>(hasGathererSubportTarget) +
        static_cast<int>(hasScattererTarget) + static_cast<int>(hasKvTarget);
    if (targetCount != 1) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id=%s must set exactly one target: queue_key, gatherer_subport_ref, scatterer_key, or kv_name",
              secretFingerprint(connectionEntry.connection_id())));
    }
    // A KV binding names a KV and nothing else; no other type names one.
    if (hasKvTarget != (*connectionType == ConnectionType::kKv)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id=%s: kv_name is set exactly on a KV "
              "binding",
              secretFingerprint(connectionEntry.connection_id())));
    }

    std::optional<QueueKey> queueKey = std::nullopt;
    std::optional<GathererSubportRef> gathererSubportRef = std::nullopt;
    std::optional<ScattererKey> scattererKey = std::nullopt;
    std::optional<std::string> kvName = std::nullopt;
    std::shared_ptr<DeterministicQueue> queueRef;
    auto candidateJobIt = candidateJobsById.find(candidateNodeIt->second.jobId);
    if (candidateJobIt == candidateJobsById.end()) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id=%s references unknown node job_id=%s",
              secretFingerprint(connectionEntry.connection_id()),
              candidateNodeIt->second.jobId));
    }
    if (hasQueueTarget) {
      queueKey = QueueKey{
          .jobId = connectionEntry.queue_key().job_id(),
          .queueId = connectionEntry.queue_key().queue_id(),
      };
      const absl::Status queueKeyStatus = _validateQueueKey(*queueKey);
      if (!queueKeyStatus.ok()) {
        co_return absl::Status(
            queueKeyStatus.code(),
            absl::StrFormat(
                "snapshot connection_id=%s has invalid queue_key=%s: %s",
                secretFingerprint(connectionEntry.connection_id()),
                _formatQueueKey(*queueKey),
                queueKeyStatus.message()));
      }
      if (candidateNodeIt->second.jobId != queueKey->jobId) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s node_id=%s belongs to job_id=%s but queue job_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                connectionEntry.node_id(),
                candidateNodeIt->second.jobId,
                queueKey->jobId));
      }
      candidateJobIt = candidateJobsById.find(queueKey->jobId);
      if (candidateJobIt == candidateJobsById.end()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s references unknown job_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                queueKey->jobId));
      }
      const auto candidateQueueIt =
          candidateJobIt->second.queuesById.find(queueKey->queueId);
      if (candidateQueueIt == candidateJobIt->second.queuesById.end()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s references unknown queue=%s",
                secretFingerprint(connectionEntry.connection_id()),
                _formatQueueKey(*queueKey)));
      }
      queueRef = candidateQueueIt->second;
    } else if (hasGathererSubportTarget) {
      const absl::StatusOr<GathererSubportRef> parsedGathererSubportRef =
          parseGathererSubportRef(connectionEntry.gatherer_subport_ref());
      if (!parsedGathererSubportRef.ok()) {
        co_return absl::Status(
            parsedGathererSubportRef.status().code(),
            absl::StrFormat(
                "snapshot connection_id=%s has invalid gatherer_subport_ref=%s: %s",
                secretFingerprint(connectionEntry.connection_id()),
                connectionEntry.gatherer_subport_ref(),
                parsedGathererSubportRef.status().message()));
      }
      gathererSubportRef = *parsedGathererSubportRef;
      const absl::StatusOr<GathererKey> gathererKey =
          _parseGathererLinkRef(gathererSubportRef->gathererLinkRef);
      if (!gathererKey.ok()) {
        co_return absl::Status(
            gathererKey.status().code(),
            absl::StrFormat(
                "snapshot connection_id=%s has invalid gatherer target=%s: %s",
                secretFingerprint(connectionEntry.connection_id()),
                gathererSubportRef->gathererLinkRef,
                gathererKey.status().message()));
      }
      if (candidateNodeIt->second.jobId != gathererKey->jobId) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s node_id=%s belongs to job_id=%s but gatherer job_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                connectionEntry.node_id(),
                candidateNodeIt->second.jobId,
                gathererKey->jobId));
      }
      auto gathererIt =
          candidateJobIt->second.gatherersById.find(gathererKey->gathererId);
      if (gathererIt == candidateJobIt->second.gatherersById.end()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s references unknown gatherer_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                gathererKey->gathererId));
      }
      if (!gathererIt->second.subportNames.contains(gathererSubportRef->subportName)) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s references unknown gatherer subport=%s",
                secretFingerprint(connectionEntry.connection_id()),
                gathererSubportRef->subportName));
      }
    } else if (hasKvTarget) {
      const absl::Status kvNameStatus =
          KvStoreTable::validateKvName(connectionEntry.kv_name());
      if (!kvNameStatus.ok()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s: %s",
                secretFingerprint(connectionEntry.connection_id()),
                kvNameStatus.message()));
      }
      // Its node's namespace is checked once the namespaces are restored.
      kvName = connectionEntry.kv_name();
    } else {
      scattererKey = ScattererKey{
          .jobId = connectionEntry.scatterer_key().job_id(),
          .scattererId = connectionEntry.scatterer_key().scatterer_id(),
      };
      const absl::Status scattererKeyStatus = _validateScattererKey(*scattererKey);
      if (!scattererKeyStatus.ok()) {
        co_return absl::Status(
            scattererKeyStatus.code(),
            absl::StrFormat(
                "snapshot connection_id=%s has invalid scatterer_key=%s:%s: %s",
                secretFingerprint(connectionEntry.connection_id()),
                scattererKey->jobId,
                scattererKey->scattererId,
                scattererKeyStatus.message()));
      }
      if (candidateNodeIt->second.jobId != scattererKey->jobId) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s node_id=%s belongs to job_id=%s but scatterer job_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                connectionEntry.node_id(),
                candidateNodeIt->second.jobId,
                scattererKey->jobId));
      }
      const auto scattererIt =
          candidateJobIt->second.scatterersById.find(scattererKey->scattererId);
      if (scattererIt == candidateJobIt->second.scatterersById.end()) {
        co_return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot connection_id=%s references unknown scatterer_id=%s",
                secretFingerprint(connectionEntry.connection_id()),
                scattererKey->scattererId));
      }
    }

    // Restore accepts only a maxConcurrency createConnection could store.
    if (connectionEntry.max_concurrency() < 0 ||
        (*connectionType != ConnectionType::kConsumer &&
         connectionEntry.max_concurrency() != 0)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot connection_id=%s has max_concurrency=%d; it must be >= 0 "
              "on a consumer and 0 on any other type",
              secretFingerprint(connectionEntry.connection_id()),
              connectionEntry.max_concurrency()));
    }

    const bool inserted = candidateConnectionBindingsById
                              .insert(
                                  {connectionEntry.connection_id(),
                                   ConnectionBinding{
                                       .nodeId = connectionEntry.node_id(),
                                       .queueKey = queueKey,
                                       .gathererSubportRef = gathererSubportRef,
                                       .scattererKey = scattererKey,
                                       .connectionType = *connectionType,
                                       .queueRef = queueRef,
                                       .maxConcurrency =
                                           connectionEntry.max_concurrency(),
                                       .kvName = kvName,
                                   }})
                              .second;
    if (!inserted) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot contains duplicate connection_id=%s",
              secretFingerprint(connectionEntry.connection_id())));
    }

    candidateJobIt->second.connectionIds.insert(connectionEntry.connection_id());
    candidateNodeIt->second.connectionIds.insert(connectionEntry.connection_id());
    if (queueKey.has_value()) {
      candidateJobIt->second.connectionIdsByQueueId[queueKey->queueId].insert(
          connectionEntry.connection_id());
      candidateNodeIt->second.connectionIdsByQueueId[queueKey->queueId].insert(
          connectionEntry.connection_id());
    }
  }

  std::map<PromiseNamespaceKey, PromiseArena> candidatePromiseArenas;
  std::map<std::string, PromiseNamespaceKey> candidatePromiseNamespaceByNodeId;
  std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>
      candidateCalleeNamespaceByCallLink;
  std::map<QueueKey, PromiseNamespaceKey> candidatePromiseNamespaceByCallQueue;
  const absl::Status promiseStatus = _restorePromiseNamespaces(
      snapshotState,
      candidateJobsById,
      candidateNodeBindingsById,
      &candidatePromiseArenas,
      &candidatePromiseNamespaceByNodeId,
      &candidateCalleeNamespaceByCallLink,
      &candidatePromiseNamespaceByCallQueue);
  if (!promiseStatus.ok()) {
    co_return promiseStatus;
  }
  // Declared KV stores: a KV binding's node is in a Promise namespace, and
  // each store's namespace is restored.
  for (const auto& [connectionId, binding] : candidateConnectionBindingsById) {
    if (binding.connectionType == ConnectionType::kKv &&
        !candidatePromiseNamespaceByNodeId.contains(binding.nodeId)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot KV binding connection_id=%s: node_id=%s belongs to no "
              "promise namespace",
              secretFingerprint(connectionId),
              binding.nodeId));
    }
  }
  absl::StatusOr<KvStoreTable> candidateKvStoreTable =
      KvStoreTable::restoreFromSnapshot(
          snapshotState,
          [&candidatePromiseArenas](const PromiseNamespaceKey& namespaceKey) {
            return candidatePromiseArenas.contains(namespaceKey);
          });
  if (!candidateKvStoreTable.ok()) {
    co_return candidateKvStoreTable.status();
  }
  // The first binding of a KV created its store, so every KV binding has one.
  for (const auto& [connectionId, binding] : candidateConnectionBindingsById) {
    if (binding.connectionType != ConnectionType::kKv) {
      continue;
    }
    const KvStoreKey storeKey{
        .namespaceKey = candidatePromiseNamespaceByNodeId.at(binding.nodeId),
        .kvName = *binding.kvName,
    };
    if (!candidateKvStoreTable->storesByKey().contains(storeKey)) {
      co_return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot KV binding connection_id=%s: its store job_id=%s "
              "namespace_id=%s kv_name=%s is not in the snapshot",
              secretFingerprint(connectionId),
              storeKey.namespaceKey.jobId,
              storeKey.namespaceKey.namespaceId,
              storeKey.kvName));
    }
  }

  // The indexes point into the jobs being replaced: clear them first, then
  // rebuild them over the restored jobs (multi-queue design §8).
  queueExpiryOwners_.clear();
  gathererExpiryOwners_.clear();
  promiseDeadlineOwners_.clear();
  promiseReadyOwners_.clear();
  jobsById_ = std::move(candidateJobsById);
  nodeBindingsById_ = std::move(candidateNodeBindingsById);
  connectionBindingsById_ = std::move(candidateConnectionBindingsById);
  promiseArenasByNamespace_ = std::move(candidatePromiseArenas);
  // The replaced arenas' flags go with them; the restored arenas report to
  // this multi-queue's sink from now on.
  changedArenaSink_->namespaceKeys.clear();
  for (auto& [unusedNamespaceKey, arena] : promiseArenasByNamespace_) {
    arena.attachChangedArenaSink(changedArenaSink_.get());
  }
  promiseNamespaceByNodeId_ = std::move(candidatePromiseNamespaceByNodeId);
  calleeNamespaceByCallLink_ = std::move(candidateCalleeNamespaceByCallLink);
  promiseNamespaceByCallQueue_ = std::move(candidatePromiseNamespaceByCallQueue);
  kvStoreTable_ = *std::move(candidateKvStoreTable);
  _rebuildExpiryIndexes();
  // Promise state design §10: the owner sets, and each arena's candidates as
  // every root reclaimable now (§8 invariant 1).
  _rebuildPromiseIndexes();
  co_return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::_restorePromiseNamespaces(
    const MultiQueueSnapshotState& snapshotState,
    const std::map<std::string, JobState>& candidateJobsById,
    const std::map<std::string, NodeBinding>& candidateNodeBindingsById,
    std::map<PromiseNamespaceKey, PromiseArena>* candidatePromiseArenas,
    std::map<std::string, PromiseNamespaceKey>* candidatePromiseNamespaceByNodeId,
    std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>*
        candidateCalleeNamespaceByCallLink,
    std::map<QueueKey, PromiseNamespaceKey>* candidatePromiseNamespaceByCallQueue)
    const {
  // The queue entries hold the task queue messages a namespace must account
  // for.
  std::map<QueueKey, const QueueSnapshotState*> queueSnapshotsByKey;
  for (const MultiQueueQueueEntry& queueEntry :
       snapshotState.queues_sorted_by_job_id_and_queue_id()) {
    queueSnapshotsByKey.insert_or_assign(
        QueueKey{
            .jobId = queueEntry.queue_key().job_id(),
            .queueId = queueEntry.queue_key().queue_id(),
        },
        &queueEntry.queue_snapshot_state());
  }

  std::optional<std::pair<PackedUuid, PackedUuid>> previousKey;
  for (const MultiQueuePromiseNamespaceEntry& namespaceEntry :
       snapshotState.promise_namespaces_sorted_by_job_id_and_namespace_id()) {
    if (!namespaceEntry.has_namespace_key()) {
      return absl::InvalidArgumentError(
          "snapshot promise namespace entry missing namespace_key");
    }
    const PromiseNamespaceKey namespaceKey{
        .jobId = namespaceEntry.namespace_key().job_id(),
        .namespaceId = namespaceEntry.namespace_key().namespace_id(),
    };
    const std::string context = absl::StrFormat(
        "promise namespace job_id=%s namespace_id=%s",
        namespaceKey.jobId,
        namespaceKey.namespaceId);
    // Job ids may be UUID text in any case, as at creation. Creation accepts
    // only a canonical lowercase namespace_id, so restore rejects any other
    // spelling of it.
    absl::Status keyStatus = validateUuidField("job_id", namespaceKey.jobId);
    if (keyStatus.ok()) {
      keyStatus =
          validateCanonicalUuidField("namespace_id", namespaceKey.namespaceId);
    }
    if (!keyStatus.ok()) {
      return absl::Status(
          keyStatus.code(),
          absl::StrFormat(
              "snapshot %s has an invalid key: %s", context, keyStatus.message()));
    }
    const PackedUuid packedJobId = *PackedUuid::parse(namespaceKey.jobId);
    const std::pair<PackedUuid, PackedUuid> packedKey{
        packedJobId, *PackedUuid::parse(namespaceKey.namespaceId)};
    if (previousKey.has_value() && !(*previousKey < packedKey)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a duplicate or out of order", context));
    }
    previousKey = packedKey;

    const auto jobIt = candidateJobsById.find(namespaceKey.jobId);
    if (jobIt == candidateJobsById.end()) {
      return absl::InvalidArgumentError(
          absl::StrFormat("snapshot %s references unknown job", context));
    }

    absl::StatusOr<PromiseArena> arena =
        PromiseArena::restoreFromSnapshotEntry(namespaceEntry);
    if (!arena.ok()) {
      return arena.status();
    }

    for (const std::string& nodeId : arena->nodeIds()) {
      const auto nodeIt = candidateNodeBindingsById.find(nodeId);
      bool isNodeOfJob = false;
      if (nodeIt != candidateNodeBindingsById.end()) {
        const absl::StatusOr<PackedUuid> nodeJobId =
            PackedUuid::parse(nodeIt->second.jobId);
        isNodeOfJob = nodeJobId.ok() && *nodeJobId == packedJobId;
      }
      if (!isNodeOfJob) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s names node_id=%s, which is not a node of the job",
                context,
                nodeId));
      }
      const auto [boundIt, bound] =
          candidatePromiseNamespaceByNodeId->try_emplace(nodeId, namespaceKey);
      if (!bound) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s names node_id=%s, which also belongs to "
                "namespace_id=%s",
                context,
                nodeId,
                boundIt->second.namespaceId));
      }
    }

    const QueueKey taskQueueKey{
        .jobId = namespaceKey.jobId,
        .queueId = arena->taskQueueId(),
    };
    const auto queueSnapshotIt = queueSnapshotsByKey.find(taskQueueKey);
    if (!jobIt->second.queuesById.contains(taskQueueKey.queueId) ||
        queueSnapshotIt == queueSnapshotsByKey.end()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s: task queue %s is missing from the job's queues",
              context,
              _formatQueueKey(taskQueueKey)));
    }
    for (const QueueMessage& message :
         queueSnapshotIt->second->messages_sorted_by_id()) {
      if (!arena->isTaskDeliveryMessageId(message.message_id())) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s: task queue message_id=%s is not the task "
                "delivery of a node of the namespace",
                context,
                message.message_id()));
      }
    }

    candidatePromiseArenas->emplace(namespaceKey, *std::move(arena));
  }
  return _restorePromiseCallLinks(
      candidateJobsById,
      queueSnapshotsByKey,
      *candidatePromiseArenas,
      candidateCalleeNamespaceByCallLink,
      candidatePromiseNamespaceByCallQueue);
}

absl::Status DeterministicMultiQueue::_restorePromiseCallLinks(
    const std::map<std::string, JobState>& candidateJobsById,
    const std::map<QueueKey, const QueueSnapshotState*>& queueSnapshotsByKey,
    const std::map<PromiseNamespaceKey, PromiseArena>& candidatePromiseArenas,
    std::map<std::pair<std::string, std::string>, PromiseNamespaceKey>*
        candidateCalleeNamespaceByCallLink,
    std::map<QueueKey, PromiseNamespaceKey>* candidatePromiseNamespaceByCallQueue)
    const {
  // The allowed-links tables: every name once per job, every namespace known,
  // every call queue present.
  for (const auto& [namespaceKey, arena] : candidatePromiseArenas) {
    const std::string context = absl::StrFormat(
        "promise namespace job_id=%s namespace_id=%s",
        namespaceKey.jobId,
        namespaceKey.namespaceId);
    for (const auto& [callLink, record] : arena.callLinksByName()) {
      const auto [linkIt, inserted] =
          candidateCalleeNamespaceByCallLink->try_emplace(
              std::pair<std::string, std::string>(namespaceKey.jobId, callLink),
              namespaceKey);
      if (!inserted) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s: call_link=%s is also registered by "
                "namespace_id=%s",
                context,
                callLink,
                linkIt->second.namespaceId));
      }
      for (const std::string& producerNamespaceId : record.producerNamespaceIds) {
        if (!candidatePromiseArenas.contains(PromiseNamespaceKey{
                .jobId = namespaceKey.jobId,
                .namespaceId = producerNamespaceId})) {
          return absl::InvalidArgumentError(
              absl::StrFormat(
                  "snapshot %s: call_link=%s names unknown producer "
                  "namespace_id=%s",
                  context,
                  callLink,
                  producerNamespaceId));
        }
      }
      const QueueKey callQueueKey{
          .jobId = namespaceKey.jobId,
          .queueId =
              PromiseArena::callQueueIdFor(namespaceKey, record.servicePort),
      };
      const auto jobIt = candidateJobsById.find(namespaceKey.jobId);
      if (jobIt == candidateJobsById.end() ||
          !jobIt->second.queuesById.contains(callQueueKey.queueId) ||
          !queueSnapshotsByKey.contains(callQueueKey)) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s: call queue %s of call_link=%s is missing from the "
                "job's queues",
                context,
                _formatQueueKey(callQueueKey),
                callLink));
      }
      candidatePromiseNamespaceByCallQueue->insert_or_assign(
          callQueueKey, namespaceKey);
    }
  }

  // Each call queue holds only deliveries of SERVICE roots of its arena.
  for (const auto& [callQueueKey, namespaceKey] :
       *candidatePromiseNamespaceByCallQueue) {
    const PromiseArena& arena = candidatePromiseArenas.at(namespaceKey);
    for (const QueueMessage& message :
         queueSnapshotsByKey.at(callQueueKey)->messages_sorted_by_id()) {
      if (!arena.isCallDeliveryMessageId(message.message_id())) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot promise namespace job_id=%s namespace_id=%s: call "
                "queue message_id=%s is not the call delivery of a SERVICE "
                "root of the namespace",
                namespaceKey.jobId,
                namespaceKey.namespaceId,
                message.message_id()));
      }
    }
  }

  // Both halves of every call, linked to each other; each CALL root on a
  // registered link whose callee namespace holds its SERVICE root.
  for (const auto& [namespaceKey, arena] : candidatePromiseArenas) {
    for (const auto& [rootId, root] : arena.rootsById()) {
      if (root.kind == PromiseRootKind::kCreate) {
        continue;
      }
      const std::string context = absl::StrFormat(
          "promise namespace job_id=%s namespace_id=%s root_id=%s",
          namespaceKey.jobId,
          namespaceKey.namespaceId,
          rootId.toString());
      const PromiseRootKind otherKind = root.kind == PromiseRootKind::kCall
          ? PromiseRootKind::kService
          : PromiseRootKind::kCall;
      const auto linkedArenaIt = candidatePromiseArenas.find(PromiseNamespaceKey{
          .jobId = namespaceKey.jobId,
          .namespaceId = root.linkedRoot->namespaceId,
      });
      const PromiseRoot* linked = nullptr;
      if (linkedArenaIt != candidatePromiseArenas.end()) {
        const auto linkedIt =
            linkedArenaIt->second.rootsById().find(root.linkedRoot->rootId);
        if (linkedIt != linkedArenaIt->second.rootsById().end()) {
          linked = &linkedIt->second;
        }
      }
      if (linked == nullptr || linked->kind != otherKind ||
          !linked->linkedRoot.has_value() ||
          linked->linkedRoot->namespaceId != namespaceKey.namespaceId ||
          !(linked->linkedRoot->rootId == rootId)) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s: linked root namespace_id=%s root_id=%s is missing, "
                "is not the other kind of a call, or does not link back",
                context,
                root.linkedRoot->namespaceId,
                root.linkedRoot->rootId.toString()));
      }
      if (root.kind != PromiseRootKind::kCall) {
        continue;
      }
      const auto calleeIt = candidateCalleeNamespaceByCallLink->find(
          std::pair<std::string, std::string>(namespaceKey.jobId, root.callLink));
      if (calleeIt == candidateCalleeNamespaceByCallLink->end() ||
          calleeIt->second.namespaceId != root.linkedRoot->namespaceId) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s: call_link=%s is unregistered, or its callee "
                "namespace does not hold the linked root",
                context,
                root.callLink));
      }
    }
  }
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::_validateJobId(
    const absl::string_view jobId) const {
  return validateUuidField("job_id", jobId);
}

absl::Status DeterministicMultiQueue::_validateNodeId(
    const absl::string_view nodeId) const {
  return validateUuidField("node_id", nodeId);
}

absl::Status DeterministicMultiQueue::_validateQueueId(
    const absl::string_view queueId) const {
  return validateUuidField("queue_id", queueId);
}

absl::Status DeterministicMultiQueue::_validateQueueKey(
    const QueueKey& queueKey) const {
  const absl::Status jobIdStatus = _validateJobId(queueKey.jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status queueIdStatus = _validateQueueId(queueKey.queueId);
  if (!queueIdStatus.ok()) {
    return queueIdStatus;
  }
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::_validateConnectionId(
    const absl::string_view connectionId) const {
  return validateUuidField("connection_id", connectionId);
}

absl::Status DeterministicMultiQueue::_validateScattererId(
    const absl::string_view scattererId) const {
  return validateUuidField("scatterer_id", scattererId);
}

absl::Status DeterministicMultiQueue::_validateGathererId(
    const absl::string_view gathererId) const {
  return validateUuidField("gatherer_id", gathererId);
}

absl::Status DeterministicMultiQueue::_validateScattererKey(
    const ScattererKey& scattererKey) const {
  const absl::Status jobIdStatus = _validateJobId(scattererKey.jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return _validateScattererId(scattererKey.scattererId);
}

absl::Status DeterministicMultiQueue::_validateGathererKey(
    const GathererKey& gathererKey) const {
  const absl::Status jobIdStatus = _validateJobId(gathererKey.jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return _validateGathererId(gathererKey.gathererId);
}

absl::Status DeterministicMultiQueue::_validateCorrelationId(
    const absl::string_view fieldName,
    const absl::string_view correlationId) const {
  return validateUuidField(fieldName, correlationId);
}

absl::Status DeterministicMultiQueue::_validateSubportName(
    const absl::string_view subportName) const {
  if (subportName.empty()) {
    return absl::InvalidArgumentError("subport_name must be non-empty");
  }
  if (subportName.find('/') != absl::string_view::npos) {
    return absl::InvalidArgumentError("subport_name cannot contain '/'");
  }
  return absl::OkStatus();
}

absl::StatusOr<std::map<std::string, std::string>>
DeterministicMultiQueue::_normalizeSubportBindings(
    const std::vector<ScatterSubportBinding>& subportBindings) const {
  if (subportBindings.empty()) {
    return absl::InvalidArgumentError("subport_bindings must be non-empty");
  }
  std::map<std::string, std::string> normalized;
  for (const ScatterSubportBinding& binding : subportBindings) {
    const absl::Status subportStatus = _validateSubportName(binding.subportName);
    if (!subportStatus.ok()) {
      return subportStatus;
    }
    if (binding.childLinkRef.empty()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "subport_name=%s has empty child_link_ref", binding.subportName));
    }
    const bool inserted =
        normalized.insert({binding.subportName, binding.childLinkRef}).second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "duplicate subport_name in subport_bindings: %s",
              binding.subportName));
    }
  }
  return normalized;
}

absl::StatusOr<std::set<std::string>> DeterministicMultiQueue::_normalizeSubportNames(
    const std::vector<std::string>& subportNames) const {
  if (subportNames.empty()) {
    return absl::InvalidArgumentError("subport_names must be non-empty");
  }
  std::set<std::string> normalized;
  for (const std::string& subportName : subportNames) {
    const absl::Status subportStatus = _validateSubportName(subportName);
    if (!subportStatus.ok()) {
      return subportStatus;
    }
    const bool inserted = normalized.insert(subportName).second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrFormat("duplicate subport_name=%s", subportName));
    }
  }
  return normalized;
}

absl::Status DeterministicMultiQueue::_validateMessageShape(
    const DeterministicQueue::Message& message,
    const absl::string_view fieldPrefix) const {
  if (message.messageId.empty()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("%s.message_id must be non-empty", fieldPrefix));
  }
  if (message.payload.empty()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("%s.payload must be non-empty", fieldPrefix));
  }
  if (message.traceId.has_value()) {
    const absl::Status traceStatus =
        _validateCorrelationId(absl::StrFormat("%s.trace_id", fieldPrefix), *message.traceId);
    if (!traceStatus.ok()) {
      return traceStatus;
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<DeterministicMultiQueue::GathererKey>
DeterministicMultiQueue::_parseGathererLinkRef(
    const absl::string_view gathererLinkRef) const {
  if (gathererLinkRef.empty()) {
    return absl::InvalidArgumentError("gatherer_link_ref must be non-empty");
  }
  const size_t slashPos = gathererLinkRef.find('/');
  if (slashPos == absl::string_view::npos || slashPos == 0 ||
      slashPos == gathererLinkRef.size() - 1) {
    return absl::InvalidArgumentError(
        "gatherer_link_ref must have format <job_id>/<gatherer_id>");
  }
  const GathererKey gathererKey{
      .jobId = std::string(gathererLinkRef.substr(0, slashPos)),
      .gathererId = std::string(gathererLinkRef.substr(slashPos + 1)),
  };
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  return gathererKey;
}

absl::Status DeterministicMultiQueue::_enqueueToGathererSubportRef(
    const GathererSubportRef& gathererSubportRef,
    const DeterministicQueue::Message& message) {
  if (!message.traceId.has_value()) {
    return absl::InvalidArgumentError(
        "gatherer subport enqueue requires message.trace_id");
  }
  const absl::Status traceStatus =
      _validateCorrelationId("child_token", *message.traceId);
  if (!traceStatus.ok()) {
    return traceStatus;
  }
  const absl::StatusOr<PackedUuid> packedOutputMessageId =
      PackedUuid::parse(message.messageId);
  if (!packedOutputMessageId.ok()) {
    return packedOutputMessageId.status();
  }
  const absl::StatusOr<GathererKey> gathererKey =
      _parseGathererLinkRef(gathererSubportRef.gathererLinkRef);
  if (!gathererKey.ok()) {
    return gathererKey.status();
  }
  const absl::StatusOr<JobState*> job = _getJobByGathererKey(*gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  auto gathererIt = (*job)->gatherersById.find(gathererKey->gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey->jobId,
            gathererKey->gathererId));
  }

  const auto childTicketIt =
      gathererIt->second.childTicketsByChildToken.find(*message.traceId);
  if (childTicketIt == gathererIt->second.childTicketsByChildToken.end()) {
    const GathererChildOutcomeState* outcome = _findGathererChildOutcome(
        gathererIt->second, *message.traceId);
    if (outcome != nullptr) {
      if (outcome->subportName != gathererSubportRef.subportName) {
        ++gathererIt->second.childOutcomeIdentityConflictCount;
        return absl::FailedPreconditionError(
            absl::StrFormat(
                "child_token=%s terminal outcome expected subport_name=%s, "
                "got=%s",
                *message.traceId,
                outcome->subportName,
                gathererSubportRef.subportName));
      }
      if (
          outcome->disposition ==
          GathererChildOutcomeDisposition::kExpired) {
        ++gathererIt->second.childOutcomeExpiredLateReplyCount;
        return absl::DeadlineExceededError(
            absl::StrFormat(
                "child_token=%s expired on gatherer_key=%s:%s",
                *message.traceId,
                gathererKey->jobId,
                gathererKey->gathererId));
      }
      if (
          outcome->acceptedOutputMessageId.has_value() &&
          *outcome->acceptedOutputMessageId == *packedOutputMessageId) {
        ++gathererIt->second.childOutcomeCompletedReplayHitCount;
        return absl::AlreadyExistsError(
            absl::StrFormat(
                "child_token=%s output_message_id=%s already completed on "
                "gatherer_key=%s:%s",
                *message.traceId,
                message.messageId,
                gathererKey->jobId,
                gathererKey->gathererId));
      }
      ++gathererIt->second.childOutcomeIdentityConflictCount;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "child_token=%s completed with a different output identity on "
              "gatherer_key=%s:%s",
              *message.traceId,
              gathererKey->jobId,
              gathererKey->gathererId));
    }
    ++gathererIt->second.childOutcomeUnknownTokenCount;
    return absl::NotFoundError(
        absl::StrFormat(
            "child_token=%s does not exist on gatherer_key=%s:%s",
            *message.traceId,
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  if (childTicketIt->second.subportName != gathererSubportRef.subportName) {
    return absl::NotFoundError(
        absl::StrFormat(
            "child_token=%s expected subport_name=%s, got=%s",
            *message.traceId,
            childTicketIt->second.subportName,
            gathererSubportRef.subportName));
  }

  auto parentTicketIt = gathererIt->second.parentTicketsByMasterMessageId.find(
      childTicketIt->second.parentMessageId);
  if (parentTicketIt == gathererIt->second.parentTicketsByMasterMessageId.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "parent_message_id=%s missing for child_token=%s on gatherer_key=%s:%s",
            childTicketIt->second.parentMessageId,
            *message.traceId,
            gathererKey->jobId,
            gathererKey->gathererId));
  }

  auto slotIt = parentTicketIt->second.subportSlotsByName.find(
      gathererSubportRef.subportName);
  if (slotIt == parentTicketIt->second.subportSlotsByName.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "subport_name=%s missing for parent_message_id=%s",
            gathererSubportRef.subportName,
            childTicketIt->second.parentMessageId));
  }
  if (slotIt->second.filled) {
    return absl::NotFoundError(
        absl::StrFormat(
            "subport_name=%s already filled for parent_message_id=%s",
            gathererSubportRef.subportName,
            childTicketIt->second.parentMessageId));
  }

  const absl::StatusOr<GathererTicketOwner> owner =
      _gathererTicketOwner(*gathererKey);
  if (!owner.ok()) {
    return owner.status();
  }
  slotIt->second.filled = true;
  slotIt->second.message = message;
  const absl::StatusOr<PackedUuid> packedParentMessageId =
      PackedUuid::parse(childTicketIt->second.parentMessageId);
  if (!packedParentMessageId.ok()) {
    slotIt->second.filled = false;
    slotIt->second.message = DeterministicQueue::Message{};
    return packedParentMessageId.status();
  }
  const absl::Status outcomeStatus = _recordGathererChildOutcome(
      &gathererIt->second,
      *message.traceId,
      GathererChildOutcomeState{
          .parentMessageId = *packedParentMessageId,
          .subportName = childTicketIt->second.subportName,
          .disposition = GathererChildOutcomeDisposition::kCompleted,
          .acceptedOutputMessageId = *packedOutputMessageId,
      });
  if (!outcomeStatus.ok()) {
    slotIt->second.filled = false;
    slotIt->second.message = DeterministicQueue::Message{};
    return outcomeStatus;
  }
  _eraseChildTicket(*owner, childTicketIt);
  return absl::OkStatus();
}

uint32_t DeterministicMultiQueue::_gathererChildOutcomeEpochCapacity() {
  const int32_t configuredCapacity =
      FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity;
  return configuredCapacity > 0 ? static_cast<uint32_t>(configuredCapacity) : 1U;
}

const DeterministicMultiQueue::GathererChildOutcomeState*
DeterministicMultiQueue::_findGathererChildOutcome(
    const GathererState& gathererState,
    const absl::string_view childToken) {
  const absl::StatusOr<PackedUuid> key = PackedUuid::parse(childToken);
  if (!key.ok()) {
    return nullptr;
  }
  const auto currentIt =
      gathererState.currentEpochChildOutcomesByChildToken.find(*key);
  if (currentIt != gathererState.currentEpochChildOutcomesByChildToken.end()) {
    return &currentIt->second;
  }
  const auto previousIt =
      gathererState.previousEpochChildOutcomesByChildToken.find(*key);
  if (previousIt != gathererState.previousEpochChildOutcomesByChildToken.end()) {
    return &previousIt->second;
  }
  return nullptr;
}

absl::Status DeterministicMultiQueue::_recordGathererChildOutcome(
    GathererState* gathererState,
    const absl::string_view childToken,
    GathererChildOutcomeState outcome) {
  if (gathererState == nullptr) {
    return absl::InvalidArgumentError("gatherer_state must be provided");
  }
  const absl::StatusOr<PackedUuid> packedChildToken =
      PackedUuid::parse(childToken);
  if (!packedChildToken.ok()) {
    return packedChildToken.status();
  }
  if (_findGathererChildOutcome(*gathererState, childToken) != nullptr) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "child_token=%s already has a terminal outcome", childToken));
  }
  const auto [insertedIt, inserted] =
      gathererState->currentEpochChildOutcomesByChildToken.insert(
          {*packedChildToken, std::move(outcome)});
  if (!inserted) {
    return absl::InternalError(
        absl::StrFormat(
            "failed recording terminal outcome for child_token=%s",
            childToken));
  }
  ++gathererState->currentEpochChildOutcomeCount;
  if (
      insertedIt->second.disposition ==
      GathererChildOutcomeDisposition::kCompleted) {
    ++gathererState->childOutcomeCompletedRecordedCount;
  } else {
    ++gathererState->childOutcomeExpiredRecordedCount;
  }
  if (
      gathererState->currentEpochChildOutcomeCount <
      _gathererChildOutcomeEpochCapacity()) {
    return absl::OkStatus();
  }
  gathererState->childOutcomeEvictionCount +=
      gathererState->previousEpochChildOutcomesByChildToken.size();
  ++gathererState->childOutcomeRotationCount;
  gathererState->previousEpochChildOutcomesByChildToken.clear();
  gathererState->previousEpochChildOutcomesByChildToken.swap(
      gathererState->currentEpochChildOutcomesByChildToken);
  gathererState->currentEpochChildOutcomesByChildToken.clear();
  gathererState->currentEpochChildOutcomeCount = 0;
  return absl::OkStatus();
}

uint32_t DeterministicMultiQueue::_scatterReceiptEpochCapacity() {
  const int32_t configuredCapacity =
      FLAGS_braft_opnet_state_machine_scatter_receipt_capacity;
  return configuredCapacity > 0 ? static_cast<uint32_t>(configuredCapacity) : 1U;
}

bool DeterministicMultiQueue::_hasScatterReceipt(
    const ScattererState& scattererState,
    const absl::string_view masterMessageId) {
  const absl::StatusOr<PackedUuid> packedMasterMessageId =
      PackedUuid::parse(masterMessageId);
  return packedMasterMessageId.ok() &&
      (scattererState.currentEpochScatterReceipts.contains(*packedMasterMessageId) ||
       scattererState.previousEpochScatterReceipts.contains(*packedMasterMessageId));
}

absl::Status DeterministicMultiQueue::_recordScatterReceipt(
    ScattererState* scattererState,
    const absl::string_view masterMessageId) {
  const absl::StatusOr<PackedUuid> packedMasterMessageId =
      PackedUuid::parse(masterMessageId);
  if (!packedMasterMessageId.ok()) {
    return packedMasterMessageId.status();
  }
  const auto [_, inserted] =
      scattererState->currentEpochScatterReceipts.insert(*packedMasterMessageId);
  if (inserted) {
    ++scattererState->currentEpochScatterReceiptCount;
  }

  if (scattererState->currentEpochScatterReceiptCount < _scatterReceiptEpochCapacity()) {
    return absl::OkStatus();
  }

  scattererState->previousEpochScatterReceipts.clear();
  scattererState->previousEpochScatterReceipts.swap(
      scattererState->currentEpochScatterReceipts);
  scattererState->currentEpochScatterReceipts.clear();
  scattererState->currentEpochScatterReceiptCount = 0;
  return absl::OkStatus();
}

absl::StatusOr<DeterministicMultiQueue::ScatterReceiptStats>
DeterministicMultiQueue::getScatterReceiptStats(const ScattererKey& scattererKey) const {
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::StatusOr<const JobState*> job = _getJobById(scattererKey.jobId);
  if (!job.ok()) {
    return job.status();
  }
  const auto scattererIt = (*job)->scatterersById.find(scattererKey.scattererId);
  if (scattererIt == (*job)->scatterersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "scatterer_key=%s:%s does not exist",
            scattererKey.jobId,
            scattererKey.scattererId));
  }
  return ScatterReceiptStats{
      .currentEpochCount = scattererIt->second.currentEpochScatterReceipts.size(),
      .previousEpochCount = scattererIt->second.previousEpochScatterReceipts.size(),
      .epochCapacity = _scatterReceiptEpochCapacity(),
  };
}

absl::StatusOr<DeterministicMultiQueue::GathererChildOutcomeStats>
DeterministicMultiQueue::getGathererChildOutcomeStats(
    const GathererKey& gathererKey) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey.gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey.jobId,
            gathererKey.gathererId));
  }
  return GathererChildOutcomeStats{
      .currentEpochCount =
          gathererIt->second.currentEpochChildOutcomesByChildToken.size(),
      .previousEpochCount =
          gathererIt->second.previousEpochChildOutcomesByChildToken.size(),
      .epochCapacity = _gathererChildOutcomeEpochCapacity(),
      .completedRecordedCount =
          gathererIt->second.childOutcomeCompletedRecordedCount,
      .expiredRecordedCount =
          gathererIt->second.childOutcomeExpiredRecordedCount,
      .completedReplayHitCount =
          gathererIt->second.childOutcomeCompletedReplayHitCount,
      .expiredLateReplyCount =
          gathererIt->second.childOutcomeExpiredLateReplyCount,
      .identityConflictCount =
          gathererIt->second.childOutcomeIdentityConflictCount,
      .unknownChildTokenCount =
          gathererIt->second.childOutcomeUnknownTokenCount,
      .rotationCount = gathererIt->second.childOutcomeRotationCount,
      .evictionCount = gathererIt->second.childOutcomeEvictionCount,
  };
}

absl::Status DeterministicMultiQueue::_canEnqueueToGathererSubportRefForNewScatter(
    const GathererSubportRef& gathererSubportRef,
    const absl::string_view plannedSubportName,
    const DeterministicQueue::Message& message) const {
  if (!message.traceId.has_value()) {
    return absl::InvalidArgumentError(
        "gatherer subport enqueue requires message.trace_id");
  }
  const absl::Status childTokenStatus =
      _validateCorrelationId("child_token", *message.traceId);
  if (!childTokenStatus.ok()) {
    return childTokenStatus;
  }
  const absl::StatusOr<GathererKey> gathererKey =
      _parseGathererLinkRef(gathererSubportRef.gathererLinkRef);
  if (!gathererKey.ok()) {
    return gathererKey.status();
  }
  const absl::StatusOr<const JobState*> job = _getJobByGathererKey(*gathererKey);
  if (!job.ok()) {
    return job.status();
  }
  const auto gathererIt = (*job)->gatherersById.find(gathererKey->gathererId);
  if (gathererIt == (*job)->gatherersById.end()) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "gatherer_key=%s:%s does not exist",
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  // The child ticket this enqueue will match is created by the same scatter
  // operation, so its absence is expected. What must line up now is that the
  // target subport is the one this planned child is for.
  if (gathererSubportRef.subportName != plannedSubportName) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "scatterer child target subport_name=%s does not match planned subport_name=%s",
            gathererSubportRef.subportName,
            plannedSubportName));
  }
  if (!gathererIt->second.subportNames.contains(gathererSubportRef.subportName)) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "subport_name=%s does not exist on gatherer_key=%s:%s",
            gathererSubportRef.subportName,
            gathererKey->jobId,
            gathererKey->gathererId));
  }
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::_canEnqueueToScattererChildTargetForNewScatter(
    const absl::string_view jobId,
    const absl::string_view childTargetRef,
    const absl::string_view plannedSubportName,
    const DeterministicQueue::Message& message) const {
  const absl::StatusOr<GathererSubportRef> gathererSubportRef =
      parseGathererSubportRef(childTargetRef);
  if (gathererSubportRef.ok()) {
    return _canEnqueueToGathererSubportRefForNewScatter(
        *gathererSubportRef, plannedSubportName, message);
  }

  const absl::StatusOr<const ConnectionBinding*> binding =
      _getBinding(childTargetRef);
  if (binding.ok()) {
    if ((*binding)->connectionType != ConnectionType::kProducer) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "scatterer child target=%s is not a producer connection",
              childTargetRef));
    }
    if ((*binding)->gathererSubportRef.has_value()) {
      return _canEnqueueToGathererSubportRefForNewScatter(
          *((*binding)->gathererSubportRef), plannedSubportName, message);
    }
    if (!(*binding)->queueKey.has_value()) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "scatterer child target=%s is producer without valid target",
              childTargetRef));
    }
    const absl::Status promiseStatus =
        _checkNotPromiseTaskQueue(*((*binding)->queueKey), childTargetRef);
    if (!promiseStatus.ok()) {
      return promiseStatus;
    }
    const std::shared_ptr<DeterministicQueue> queue =
        (*binding)->queueRef.lock();
    if (queue == nullptr) {
      return absl::NotFoundError(
          absl::StrFormat(
              "queue does not exist: %s",
              _formatQueueKey(*((*binding)->queueKey))));
    }
    return queue->canEnqueue(message);
  }
  if (binding.status().code() != absl::StatusCode::kNotFound) {
    return binding.status();
  }

  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(childTargetRef),
  };
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  const absl::Status promiseStatus =
      _checkNotPromiseTaskQueue(queueKey, childTargetRef);
  if (!promiseStatus.ok()) {
    return promiseStatus;
  }
  const absl::StatusOr<std::shared_ptr<const DeterministicQueue>> queue =
      _getQueueByKey(queueKey);
  if (!queue.ok()) {
    return queue.status();
  }
  return (*queue)->canEnqueue(message);
}


absl::Status DeterministicMultiQueue::_enqueueToScattererChildTarget(
    const absl::string_view jobId,
    const absl::string_view childTargetRef,
    const DeterministicQueue::Message& message) {
  const absl::StatusOr<GathererSubportRef> gathererSubportRef =
      parseGathererSubportRef(childTargetRef);
  if (gathererSubportRef.ok()) {
    return _enqueueToGathererSubportRef(*gathererSubportRef, message);
  }

  const absl::StatusOr<const ConnectionBinding*> binding = _getBinding(childTargetRef);
  if (binding.ok()) {
    if ((*binding)->connectionType != ConnectionType::kProducer) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "scatterer child target=%s is not a producer connection",
              childTargetRef));
    }
    if ((*binding)->gathererSubportRef.has_value()) {
      return _enqueueToGathererSubportRef(*((*binding)->gathererSubportRef), message);
    }
    if (!(*binding)->queueKey.has_value()) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "scatterer child target=%s is producer without valid target",
              childTargetRef));
    }

    const std::shared_ptr<DeterministicQueue> queue = (*binding)->queueRef.lock();
    if (queue == nullptr) {
      return absl::NotFoundError(
          absl::StrFormat(
              "queue does not exist: %s",
              _formatQueueKey(*((*binding)->queueKey))));
    }

    return queue->enqueue(message);
  }
  if (binding.status().code() != absl::StatusCode::kNotFound) {
    return binding.status();
  }

  const QueueKey queueKey{
      .jobId = std::string(jobId),
      .queueId = std::string(childTargetRef),
  };
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
      _getQueueByKey(queueKey);
  if (!queue.ok()) {
    return queue.status();
  }
  return (*queue)->enqueue(message);
}

MultiQueueConnectionBinding DeterministicMultiQueue::_toProtoConnectionBinding(
    const std::string& connectionId,
    const ConnectionBinding& binding) {
  MultiQueueConnectionBinding entry;
  entry.set_connection_id(connectionId);
  if (binding.queueKey.has_value()) {
    entry.mutable_queue_key()->set_job_id(binding.queueKey->jobId);
    entry.mutable_queue_key()->set_queue_id(binding.queueKey->queueId);
  }
  if (binding.gathererSubportRef.has_value()) {
    entry.set_gatherer_subport_ref(
        absl::StrCat(
            binding.gathererSubportRef->gathererLinkRef,
            "/",
            binding.gathererSubportRef->subportName));
  }
  if (binding.scattererKey.has_value()) {
    entry.mutable_scatterer_key()->set_job_id(binding.scattererKey->jobId);
    entry.mutable_scatterer_key()->set_scatterer_id(
        binding.scattererKey->scattererId);
  }
  entry.set_connection_type(
      _toProtoConnectionType(binding.connectionType));
  entry.set_node_id(binding.nodeId);
  entry.set_max_concurrency(binding.maxConcurrency);
  if (binding.kvName.has_value()) {
    entry.set_kv_name(*binding.kvName);
  }
  return entry;
}

absl::StatusOr<MultiQueueConnectionBinding>
DeterministicMultiQueue::findConnectionBinding(
    const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding =
      _findAnyBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  return _toProtoConnectionBinding(std::string(connectionId), **binding);
}

uint64_t DeterministicMultiQueue::gathererTicketCount() const {
  uint64_t count = 0;
  for (const auto& [jobId, jobState] : jobsById_) {
    for (const auto& [gathererId, gathererState] : jobState.gatherersById) {
      count += gathererState.parentTicketsByMasterMessageId.size();
      count += gathererState.childTicketsByChildToken.size();
    }
  }
  return count;
}

absl::StatusOr<MultiQueueConnectionType>
DeterministicMultiQueue::findConnectionType(
    const absl::string_view connectionId) const {
  // Any binding type, a KV binding included: this reads; it admits nothing.
  const absl::StatusOr<const ConnectionBinding*> binding =
      _findAnyBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  return _toProtoConnectionType((*binding)->connectionType);
}

absl::StatusOr<const DeterministicMultiQueue::ConnectionBinding*>
DeterministicMultiQueue::_findAnyBinding(
    const absl::string_view connectionId) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const auto bindingIt = connectionBindingsById_.find(std::string(connectionId));
  if (bindingIt == connectionBindingsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat(
            "connection_id does not exist: %s", secretFingerprint(connectionId)));
  }
  return &bindingIt->second;
}

absl::StatusOr<const DeterministicMultiQueue::ConnectionBinding*>
DeterministicMultiQueue::_getBinding(const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding =
      _findAnyBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  // A KV handle is a bearer capability for its KV only.
  if ((*binding)->connectionType == ConnectionType::kKv) {
    ABSL_LOG(WARNING) << "non-KV operation refused on a KV binding: "
                      << "connection_id=" << secretFingerprint(connectionId);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is a KV binding; only KV operations use it",
            secretFingerprint(connectionId)));
  }
  return *binding;
}

absl::StatusOr<const DeterministicMultiQueue::ConnectionBinding*>
DeterministicMultiQueue::_getKvBinding(const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding =
      _findAnyBinding(connectionId);
  if (!binding.ok()) {
    ABSL_LOG(WARNING) << "KV operation on an unknown connection: "
                      << "connection_id=" << secretFingerprint(connectionId);
    return binding.status();
  }
  if ((*binding)->connectionType != ConnectionType::kKv ||
      !(*binding)->kvName.has_value()) {
    ABSL_LOG(WARNING) << "KV operation on a connection that is not a KV "
                      << "binding: connection_id="
                      << secretFingerprint(connectionId);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a KV binding",
            secretFingerprint(connectionId)));
  }
  return *binding;
}

absl::StatusOr<DeterministicMultiQueue::NodeBinding*> DeterministicMultiQueue::_getNodeById(
    const absl::string_view nodeId) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const auto nodeIt = nodeBindingsById_.find(std::string(nodeId));
  if (nodeIt == nodeBindingsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("node_id does not exist: %s", nodeId));
  }
  return &nodeIt->second;
}

absl::StatusOr<const DeterministicMultiQueue::NodeBinding*>
DeterministicMultiQueue::_getNodeById(const absl::string_view nodeId) const {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const auto nodeIt = nodeBindingsById_.find(std::string(nodeId));
  if (nodeIt == nodeBindingsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("node_id does not exist: %s", nodeId));
  }
  return &nodeIt->second;
}

absl::StatusOr<DeterministicMultiQueue::JobState*> DeterministicMultiQueue::_getJobById(
    const absl::string_view jobId) {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const auto jobIt = jobsById_.find(std::string(jobId));
  if (jobIt == jobsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("job_id does not exist: %s", jobId));
  }
  return &jobIt->second;
}

absl::StatusOr<const DeterministicMultiQueue::JobState*>
DeterministicMultiQueue::_getJobById(const absl::string_view jobId) const {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const auto jobIt = jobsById_.find(std::string(jobId));
  if (jobIt == jobsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("job_id does not exist: %s", jobId));
  }
  return &jobIt->second;
}

absl::StatusOr<DeterministicMultiQueue::QueueKind>
DeterministicMultiQueue::_getQueueKindByKey(const QueueKey& queueKey) const {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<const JobState*> job = _getJobById(queueKey.jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto queueKindIt = (*job)->queueKindsById.find(queueKey.queueId);
  if (queueKindIt == (*job)->queueKindsById.end()) {
    return absl::NotFoundError(
        absl::StrFormat("queue kind does not exist: %s", _formatQueueKey(queueKey)));
  }
  return queueKindIt->second;
}

absl::StatusOr<std::shared_ptr<DeterministicQueue>>
DeterministicMultiQueue::_getQueueByKey(const QueueKey& queueKey) {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<JobState*> job = _getJobById(queueKey.jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto queueIt = (*job)->queuesById.find(queueKey.queueId);
  if (queueIt == (*job)->queuesById.end()) {
    return absl::NotFoundError(
        absl::StrFormat("queue does not exist: %s", _formatQueueKey(queueKey)));
  }
  return queueIt->second;
}

absl::StatusOr<std::shared_ptr<const DeterministicQueue>>
DeterministicMultiQueue::_getQueueByKey(const QueueKey& queueKey) const {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<const JobState*> job = _getJobById(queueKey.jobId);
  if (!job.ok()) {
    return job.status();
  }

  const auto queueIt = (*job)->queuesById.find(queueKey.queueId);
  if (queueIt == (*job)->queuesById.end()) {
    return absl::NotFoundError(
        absl::StrFormat("queue does not exist: %s", _formatQueueKey(queueKey)));
  }
  return queueIt->second;
}

absl::StatusOr<DeterministicMultiQueue::JobState*>
DeterministicMultiQueue::_getJobByGathererKey(const GathererKey& gathererKey) {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  return _getJobById(gathererKey.jobId);
}

absl::StatusOr<const DeterministicMultiQueue::JobState*>
DeterministicMultiQueue::_getJobByGathererKey(const GathererKey& gathererKey) const {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  return _getJobById(gathererKey.jobId);
}

absl::StatusOr<DeterministicMultiQueue::ConnectionType>
DeterministicMultiQueue::_fromProtoConnectionType(
    const MultiQueueConnectionType connectionType) {
  switch (connectionType) {
    case MultiQueueConnectionType::PRODUCER:
      return ConnectionType::kProducer;
    case MultiQueueConnectionType::CONSUMER:
      return ConnectionType::kConsumer;
    case MultiQueueConnectionType::SCATTERER:
      return ConnectionType::kScatterer;
    case MultiQueueConnectionType::KV:
      return ConnectionType::kKv;
    case MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED:
      return absl::InvalidArgumentError(
          "connection_type must be PRODUCER, CONSUMER, SCATTERER, or KV");
    default:
      return absl::InvalidArgumentError("unknown connection_type value");
  }
}

absl::StatusOr<DeterministicMultiQueue::QueueKind>
DeterministicMultiQueue::_fromProtoQueueKind(const MultiQueueQueueKind queueKind) {
  switch (queueKind) {
    case MultiQueueQueueKind::MULTI_QUEUE_QUEUE_KIND_UNSPECIFIED:
    case MultiQueueQueueKind::DETERMINISTIC:
      return QueueKind::kDeterministic;
    default:
      return absl::InvalidArgumentError("unknown queue_kind value");
  }
}

MultiQueueConnectionType DeterministicMultiQueue::_toProtoConnectionType(
    const ConnectionType connectionType) {
  switch (connectionType) {
    case ConnectionType::kProducer:
      return MultiQueueConnectionType::PRODUCER;
    case ConnectionType::kConsumer:
      return MultiQueueConnectionType::CONSUMER;
    case ConnectionType::kScatterer:
      return MultiQueueConnectionType::SCATTERER;
    case ConnectionType::kKv:
      return MultiQueueConnectionType::KV;
  }
  return MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED;
}

MultiQueueQueueKind DeterministicMultiQueue::_toProtoQueueKind(
    const QueueKind queueKind) {
  switch (queueKind) {
    case QueueKind::kDeterministic:
      return MultiQueueQueueKind::DETERMINISTIC;
  }
  return MultiQueueQueueKind::MULTI_QUEUE_QUEUE_KIND_UNSPECIFIED;
}

std::string DeterministicMultiQueue::_formatQueueKey(const QueueKey& queueKey) {
  return absl::StrFormat("%s:%s", queueKey.jobId, queueKey.queueId);
}

absl::Status DeterministicMultiQueue::createPromiseNamespace(
    const PromiseNamespaceKey& namespaceKey,
    const std::vector<std::string>& nodeIds,
    const int64_t pendingAckMaxDurationMillis) {
  // Job and node ids use the same check as createJobId and createNodeId;
  // they are looked up by their exact registered text.
  const absl::Status jobIdStatus = _validateJobId(namespaceKey.jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status namespaceIdStatus =
      validateCanonicalUuidField("namespace_id", namespaceKey.namespaceId);
  if (!namespaceIdStatus.ok()) {
    return namespaceIdStatus;
  }
  for (const std::string& nodeId : nodeIds) {
    const absl::Status nodeIdStatus = _validateNodeId(nodeId);
    if (!nodeIdStatus.ok()) {
      return nodeIdStatus;
    }
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }
  const absl::StatusOr<JobState*> job = _getJobById(namespaceKey.jobId);
  if (!job.ok()) {
    return job.status();
  }
  for (const std::string& nodeId : nodeIds) {
    const absl::StatusOr<const NodeBinding*> node =
        static_cast<const DeterministicMultiQueue*>(this)->_getNodeById(nodeId);
    if (!node.ok()) {
      return node.status();
    }
    if ((*node)->jobId != namespaceKey.jobId) {
      ABSL_LOG(WARNING) << "promise namespace names a node of another job: "
                        << "job_id=" << namespaceKey.jobId
                        << " namespace_id=" << namespaceKey.namespaceId
                        << " node_id=" << nodeId;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "promise namespace job_id=%s namespace_id=%s: node_id=%s "
              "belongs to job_id=%s",
              namespaceKey.jobId,
              namespaceKey.namespaceId,
              nodeId,
              (*node)->jobId));
    }
    const auto boundIt = promiseNamespaceByNodeId_.find(nodeId);
    if (boundIt != promiseNamespaceByNodeId_.end() &&
        !(boundIt->second == namespaceKey)) {
      ABSL_LOG(WARNING) << "promise namespace names a node of another "
                        << "namespace: job_id=" << namespaceKey.jobId
                        << " namespace_id=" << namespaceKey.namespaceId
                        << " node_id=" << nodeId;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "promise namespace job_id=%s namespace_id=%s: node_id=%s "
              "already belongs to namespace_id=%s; a node belongs to at most "
              "one namespace",
              namespaceKey.jobId,
              namespaceKey.namespaceId,
              nodeId,
              boundIt->second.namespaceId));
    }
  }

  // A new namespace does not adopt a queue that already exists under its
  // task queue id: producers bound to that queue could use up message ids. A
  // repeat call for an existing namespace finds its own queue, and
  // createQueue is idempotent on the same ack window; a
  // different window is FailedPrecondition, as for any queue.
  const std::string taskQueueId = PromiseArena::taskQueueIdFromKey(namespaceKey);
  if (!promiseArenasByNamespace_.contains(namespaceKey) &&
      (*job)->queuesById.contains(taskQueueId)) {
    ABSL_LOG(WARNING) << "promise namespace task queue id already in use: "
                      << "job_id=" << namespaceKey.jobId
                      << " namespace_id=" << namespaceKey.namespaceId
                      << " task_queue_id=" << taskQueueId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s: task queue id %s "
            "already in use",
            namespaceKey.jobId,
            namespaceKey.namespaceId,
            taskQueueId));
  }
  const absl::Status createQueueStatus = createQueue(
      namespaceKey.jobId,
      taskQueueId,
      pendingAckMaxDurationMillis,
      QueueKind::kDeterministic);
  if (!createQueueStatus.ok()) {
    ABSL_LOG(WARNING) << "promise namespace task queue rejected: job_id="
                      << namespaceKey.jobId
                      << " namespace_id=" << namespaceKey.namespaceId
                      << " status=" << createQueueStatus;
    return createQueueStatus;
  }
  auto [arenaIt, created] =
      promiseArenasByNamespace_.try_emplace(namespaceKey, namespaceKey);
  if (created) {
    arenaIt->second.attachChangedArenaSink(changedArenaSink_.get());
  }
  for (const std::string& nodeId : nodeIds) {
    arenaIt->second.addNodeId(nodeId);
    promiseNamespaceByNodeId_.insert_or_assign(nodeId, namespaceKey);
  }
  // Created once per namespace: INFO. Adding nodes is per entry: VLOG(1)
  // (multi-queue design §9, apply-path logging).
  if (created) {
    ABSL_LOG(INFO) << "promise namespace created: job_id=" << namespaceKey.jobId
                   << " namespace_id=" << namespaceKey.namespaceId
                   << " task_queue_id=" << taskQueueId
                   << " node_count=" << arenaIt->second.nodeIds().size();
  } else {
    ABSL_VLOG(1) << "promise namespace nodes added: job_id="
                 << namespaceKey.jobId
                 << " namespace_id=" << namespaceKey.namespaceId
                 << " task_queue_id=" << taskQueueId
                 << " node_count=" << arenaIt->second.nodeIds().size();
  }
  return absl::OkStatus();
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::createPromise(
    const absl::string_view connectionId,
    const absl::string_view activationId,
    const uint32_t ordinal,
    const absl::string_view taskSpec,
    const std::optional<int64_t> deadlineUnixMicros,
    const int64_t serverTimeUnixMicros,
    const PromiseLimits& limits,
    const std::optional<std::string>& explicitKey) {
  const absl::StatusOr<PromiseArena*> arena = _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
      _getPromiseTaskQueue(**arena);
  if (!queue.ok()) {
    return queue.status();
  }
  std::vector<PromiseTaskDelivery> deliveries;
  absl::StatusOr<PromiseResultData> result = _withPromiseDeadlineTracked(
      *arena, [&] {
        return (*arena)->createPromise(
            activationId,
            ordinal,
            taskSpec,
            deadlineUnixMicros,
            serverTimeUnixMicros,
            limits,
            (*queue)->stats().totalTrackedCount,
            _promiseDeliveryCheck(*queue),
            &deliveries,
            explicitKey);
      });
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status enqueueStatus =
      _enqueuePromiseTaskDeliveries(**arena, queue->get(), deliveries);
  if (!enqueueStatus.ok()) {
    return enqueueStatus;
  }
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::fulfillPromise(
    const absl::string_view connectionId,
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& value,
    const PromiseLimits& limits) {
  return _completePromise(
      connectionId, rootId, index, epoch, value, false, limits);
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::failPromise(
    const absl::string_view connectionId,
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& error,
    const PromiseLimits& limits) {
  return _completePromise(
      connectionId, rootId, index, epoch, error, true, limits);
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::_completePromise(
    const absl::string_view connectionId,
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& outcome,
    const bool failure,
    const PromiseLimits& limits) {
  const absl::StatusOr<PromiseArena*> arena = _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  // A pending SERVICE root is completed only through a consumer binding on
  // its call queue (Promise state design §3, §5).
  const PromiseServiceRootCheck canCompleteServiceRoot =
      [this, connectionId, calleeArena = *arena](
          const PackedUuid& serviceRootId,
          const PromiseRoot& serviceRoot) -> absl::Status {
    const absl::StatusOr<QueueKey> callQueueKey =
        _serviceRootCallQueueKey(*calleeArena, serviceRootId, serviceRoot);
    if (!callQueueKey.ok()) {
      return callQueueKey.status();
    }
    const absl::StatusOr<const ConnectionBinding*> binding =
        _getBinding(connectionId);
    if (!binding.ok()) {
      return binding.status();
    }
    const bool onCallQueue = (*binding)->queueKey.has_value() &&
        !(*((*binding)->queueKey) < *callQueueKey) &&
        !(*callQueueKey < *((*binding)->queueKey));
    if ((*binding)->connectionType != ConnectionType::kConsumer || !onCallQueue) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "connection_id=%s is not a consumer binding on call queue %s of "
              "service root_id=%s",
              secretFingerprint(connectionId),
              _formatQueueKey(*callQueueKey),
              serviceRootId.toString()));
    }
    return absl::OkStatus();
  };
  absl::StatusOr<PromiseResultData> result =
      failure ? (*arena)->failPromise(
                    rootId, index, epoch, outcome, limits, canCompleteServiceRoot)
              : (*arena)->fulfillPromise(
                    rootId, index, epoch, outcome, limits, canCompleteServiceRoot);
  if (!result.ok()) {
    return result.status();
  }
  // A SERVICE root that just became terminal gives its CALL root the same
  // outcome in this entry (design §5). A SERVICE root has one node.
  if (result->accepted) {
    const absl::StatusOr<PackedUuid> packedRootId = PackedUuid::parse(rootId);
    if (packedRootId.ok()) {
      const auto rootIt = (*arena)->rootsById().find(*packedRootId);
      if (rootIt != (*arena)->rootsById().end() &&
          rootIt->second.kind == PromiseRootKind::kService) {
        const absl::Status linkedStatus =
            _completeLinkedCallRoot(**arena, *packedRootId);
        if (!linkedStatus.ok()) {
          return linkedStatus;
        }
      }
    }
  }
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::cancelFuture(
    const absl::string_view connectionId,
    const absl::string_view rootId,
    const absl::string_view reason) {
  const absl::StatusOr<PromiseArena*> arena = _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  // Only a first cancel cascades: a repeat finds the cascade already done.
  const absl::StatusOr<PackedUuid> packedRootId = PackedUuid::parse(rootId);
  bool wasCancelled = true;
  if (packedRootId.ok()) {
    const auto rootIt = (*arena)->rootsById().find(*packedRootId);
    wasCancelled =
        rootIt == (*arena)->rootsById().end() || rootIt->second.cancelled;
  }
  const absl::StatusOr<PromiseResultData> result =
      (*arena)->cancelFuture(rootId, reason);
  if (!result.ok() || wasCancelled) {
    return result;
  }
  const absl::Status cascadeStatus =
      _cascadeCancel((*arena)->namespaceKey(), *packedRootId, reason);
  if (!cascadeStatus.ok()) {
    return cascadeStatus;
  }
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::abortCall(
    const absl::string_view jobId,
    const absl::string_view namespaceId,
    const absl::string_view rootId,
    const MultiQueuePromiseErrorKind kind) {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status namespaceStatus =
      validateCanonicalUuidField("namespace_id", namespaceId);
  if (!namespaceStatus.ok()) {
    return namespaceStatus;
  }
  if (!MultiQueuePromiseErrorKind_IsValid(kind) ||
      kind == MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "abort_call kind must be a known error kind, got %d",
            static_cast<int>(kind)));
  }
  const auto arenaIt = promiseArenasByNamespace_.find(PromiseNamespaceKey{
      .jobId = std::string(jobId), .namespaceId = std::string(namespaceId)});
  if (arenaIt == promiseArenasByNamespace_.end()) {
    ABSL_LOG(WARNING) << "call abort for unknown promise namespace: job_id="
                      << jobId << " namespace_id=" << namespaceId;
    return absl::NotFoundError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s does not exist",
            jobId,
            namespaceId));
  }
  PromiseArena& arena = arenaIt->second;
  // Still ready in its call queue: present and handed out to no consumer.
  const PromiseCallDeliveryReadyCheck isCallDeliveryReady =
      [this, &arena](const PackedUuid& serviceRootId,
                     const PromiseRoot& serviceRoot) -> bool {
    const absl::StatusOr<QueueKey> callQueueKey =
        _serviceRootCallQueueKey(arena, serviceRootId, serviceRoot);
    if (!callQueueKey.ok()) {
      return false;
    }
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> callQueue =
        _getQueueByKey(*callQueueKey);
    if (!callQueue.ok()) {
      ABSL_LOG(ERROR) << "call queue of a service root is missing: "
                      << _formatQueueKey(*callQueueKey);
      return false;
    }
    const std::string messageId =
        PromiseArena::callDeliveryMessageId(serviceRootId.toString());
    return (*callQueue)->contains(messageId) &&
           !(*callQueue)->pendingConnectionId(messageId).has_value();
  };
  const absl::StatusOr<PromiseResultData> result =
      arena.abortCall(rootId, kind, isCallDeliveryReady);
  if (!result.ok() || !result->accepted) {
    return result;
  }
  const absl::Status linkedStatus =
      _completeLinkedCallRoot(arena, *PackedUuid::parse(result->rootId));
  if (!linkedStatus.ok()) {
    return linkedStatus;
  }
  ABSL_VLOG(1) << "call aborted: job_id=" << jobId
               << " callee_namespace_id=" << namespaceId
               << " callee_root_id=" << result->rootId
               << " kind=" << MultiQueuePromiseErrorKind_Name(kind);
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::retireFuture(
    const absl::string_view connectionId,
    const absl::string_view rootId) {
  const absl::StatusOr<PromiseArena*> arena = _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  return (*arena)->retireFuture(rootId);
}

absl::Status DeterministicMultiQueue::registerCallLink(
    const absl::string_view jobId,
    const absl::string_view callLink,
    const absl::string_view calleeNamespaceId,
    const absl::string_view servicePort,
    const std::vector<std::string>& producerNamespaceIds,
    const int64_t pendingAckMaxDurationMillis) {
  const absl::Status jobIdStatus = _validateJobId(jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  if (callLink.empty()) {
    return absl::InvalidArgumentError("call_link must not be empty");
  }
  if (servicePort.empty()) {
    return absl::InvalidArgumentError("service_port must not be empty");
  }
  const absl::Status calleeStatus =
      validateCanonicalUuidField("callee_namespace_id", calleeNamespaceId);
  if (!calleeStatus.ok()) {
    return calleeStatus;
  }
  if (producerNamespaceIds.empty()) {
    return absl::InvalidArgumentError(
        "producer_namespace_ids must name at least one namespace");
  }
  // The set is the record: order and repeats in the command do not matter.
  PromiseCallLinkRecord record{.servicePort = std::string(servicePort)};
  for (const std::string& namespaceId : producerNamespaceIds) {
    const absl::Status producerStatus =
        validateCanonicalUuidField("producer_namespace_ids", namespaceId);
    if (!producerStatus.ok()) {
      return producerStatus;
    }
    record.producerNamespaceIds.insert(namespaceId);
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }
  const absl::StatusOr<JobState*> job = _getJobById(jobId);
  if (!job.ok()) {
    return job.status();
  }

  const PromiseNamespaceKey calleeKey{
      .jobId = std::string(jobId),
      .namespaceId = std::string(calleeNamespaceId),
  };
  const QueueKey callQueueKey{
      .jobId = std::string(jobId),
      .queueId = PromiseArena::callQueueIdFor(calleeKey, servicePort),
  };
  const std::pair<std::string, std::string> linkKey{
      std::string(jobId), std::string(callLink)};

  // A repeat must match the registered link in every field, the call
  // queue's ack window included.
  if (const auto registeredIt = calleeNamespaceByCallLink_.find(linkKey);
      registeredIt != calleeNamespaceByCallLink_.end()) {
    const PromiseArena* const registeredArena =
        findPromiseArena(registeredIt->second);
    if (registeredArena == nullptr) {
      return absl::InternalError(
          absl::StrFormat(
              "call_link=%s maps to missing promise namespace job_id=%s "
              "namespace_id=%s",
              callLink,
              registeredIt->second.jobId,
              registeredIt->second.namespaceId));
    }
    const auto linkIt = registeredArena->callLinksByName().find(linkKey.second);
    const auto queueIt = (*job)->queuesById.find(callQueueKey.queueId);
    const bool same = registeredIt->second == calleeKey &&
        linkIt != registeredArena->callLinksByName().end() &&
        linkIt->second == record && queueIt != (*job)->queuesById.end() &&
        queueIt->second->pendingAckMaxDurationMillis() ==
            pendingAckMaxDurationMillis;
    if (!same) {
      ABSL_LOG(WARNING) << "call link repeat differs from its registration: "
                        << "job_id=" << jobId << " call_link=" << callLink;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "job_id=%s call_link=%s is registered with other fields; a "
              "repeat must be identical",
              jobId,
              callLink));
    }
    return absl::OkStatus();
  }

  PromiseArena* calleeArena = nullptr;
  if (const auto arenaIt = promiseArenasByNamespace_.find(calleeKey);
      arenaIt != promiseArenasByNamespace_.end()) {
    calleeArena = &arenaIt->second;
  }
  if (calleeArena == nullptr) {
    ABSL_LOG(WARNING) << "call link names an unknown callee namespace: job_id="
                      << jobId << " call_link=" << callLink
                      << " callee_namespace_id=" << calleeNamespaceId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "job_id=%s call_link=%s: callee namespace_id=%s does not exist",
            jobId,
            callLink,
            calleeNamespaceId));
  }
  for (const std::string& namespaceId : record.producerNamespaceIds) {
    if (!promiseArenasByNamespace_.contains(PromiseNamespaceKey{
            .jobId = std::string(jobId), .namespaceId = namespaceId})) {
      ABSL_LOG(WARNING) << "call link names an unknown producer namespace: "
                        << "job_id=" << jobId << " call_link=" << callLink
                        << " producer_namespace_id=" << namespaceId;
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "job_id=%s call_link=%s: producer namespace_id=%s does not exist",
              jobId,
              callLink,
              namespaceId));
    }
  }
  // The call queue id is free, or already this callee's call queue for the
  // same SERVICE port (another call link to it): a queue anyone else made
  // there is not adopted, as for a task queue.
  if ((*job)->queuesById.contains(callQueueKey.queueId) &&
      _findPromiseArenaByCallQueue(callQueueKey) != calleeArena) {
    ABSL_LOG(WARNING) << "call queue id already in use: job_id=" << jobId
                      << " call_link=" << callLink
                      << " call_queue_id=" << callQueueKey.queueId;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "job_id=%s call_link=%s: call queue id %s already in use",
            jobId,
            callLink,
            callQueueKey.queueId));
  }
  if (calleeArena->callLinksByName().contains(linkKey.second)) {
    return absl::InternalError(
        absl::StrFormat(
            "job_id=%s call_link=%s is in the allowed-links table of "
            "namespace_id=%s but not in the call link index",
            jobId,
            callLink,
            calleeNamespaceId));
  }
  const absl::Status createQueueStatus = createQueue(
      jobId, callQueueKey.queueId, pendingAckMaxDurationMillis,
      QueueKind::kDeterministic);
  if (!createQueueStatus.ok()) {
    ABSL_LOG(WARNING) << "call queue rejected: job_id=" << jobId
                      << " call_link=" << callLink
                      << " status=" << createQueueStatus;
    return createQueueStatus;
  }
  const absl::Status putStatus = calleeArena->putCallLink(callLink, record);
  if (!putStatus.ok()) {
    return absl::InternalError(
        absl::StrFormat(
            "job_id=%s call_link=%s: allowed-links table rejected a checked "
            "link: %s",
            jobId,
            callLink,
            putStatus.message()));
  }
  calleeNamespaceByCallLink_.insert_or_assign(linkKey, calleeKey);
  promiseNamespaceByCallQueue_.insert_or_assign(callQueueKey, calleeKey);
  ABSL_VLOG(1) << "call link registered: job_id=" << jobId
               << " call_link=" << callLink
               << " callee_namespace_id=" << calleeNamespaceId
               << " service_port=" << servicePort
               << " call_queue_id=" << callQueueKey.queueId
               << " producer_namespace_count="
               << record.producerNamespaceIds.size();
  return absl::OkStatus();
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::createCall(
    const absl::string_view connectionId,
    const absl::string_view activationId,
    const uint32_t ordinal,
    const absl::string_view request,
    const std::optional<int64_t> deadlineUnixMicros,
    const int64_t serverTimeUnixMicros,
    const PromiseLimits& limits) {
  const absl::StatusOr<PromiseArena*> callerArena =
      _resolvePromiseArena(connectionId);
  if (!callerArena.ok()) {
    return callerArena.status();
  }
  const absl::StatusOr<const ConnectionBinding*> binding =
      _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  PromiseArena* const calleeArena =
      (*binding)->connectionType == ConnectionType::kProducer &&
              (*binding)->queueKey.has_value()
          ? _findPromiseArenaByCallQueue(*((*binding)->queueKey))
          : nullptr;
  if (calleeArena == nullptr) {
    ABSL_LOG(WARNING) << "call create on a connection that is not a call queue "
                      << "producer binding: connection_id=" << secretFingerprint(connectionId);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s is not a producer binding on a call queue",
            secretFingerprint(connectionId)));
  }
  const QueueKey callQueueKey = *((*binding)->queueKey);
  const PromiseNamespaceKey& callerKey = (*callerArena)->namespaceKey();
  const PromiseNamespaceKey& calleeKey = calleeArena->namespaceKey();
  // The call link called: one of this queue's links that admits the caller,
  // the first by name when several do, so every replica picks the same one.
  std::optional<std::string> callLink;
  for (const auto& [name, record] : calleeArena->callLinksByName()) {
    if (PromiseArena::callQueueIdFor(calleeKey, record.servicePort) ==
            callQueueKey.queueId &&
        record.producerNamespaceIds.contains(callerKey.namespaceId)) {
      callLink = name;
      break;
    }
  }
  if (!callLink.has_value()) {
    ABSL_LOG(WARNING) << "call create from a namespace no call link of the "
                      << "queue admits: connection_id=" << secretFingerprint(connectionId)
                      << " namespace_id=" << callerKey.namespaceId << " "
                      << _formatQueueKey(callQueueKey);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "connection_id=%s: no call link of call queue %s admits "
            "namespace_id=%s",
            secretFingerprint(connectionId),
            _formatQueueKey(callQueueKey),
            callerKey.namespaceId));
  }
  const absl::StatusOr<std::shared_ptr<DeterministicQueue>> callQueue =
      _getQueueByKey(callQueueKey);
  if (!callQueue.ok()) {
    return absl::InternalError(
        absl::StrFormat(
            "call queue %s of a registered call link is missing: %s",
            _formatQueueKey(callQueueKey),
            callQueue.status().message()));
  }

  const absl::StatusOr<PromiseCallAdmission> admission =
      (*callerArena)->admitCall(activationId, ordinal);
  if (!admission.ok()) {
    return admission.status();
  }
  if (!admission->newCallerRootId.has_value()) {
    return admission->result;
  }
  const PackedUuid callerRootId = *admission->newCallerRootId;
  const std::string callerRootIdText = callerRootId.toString();
  const std::string calleeRootIdText =
      PromiseArena::serviceRootIdFor(calleeKey, callerRootIdText);
  const absl::StatusOr<PackedUuid> calleeRootId =
      PackedUuid::parse(calleeRootIdText);
  if (!calleeRootId.ok()) {
    return absl::InternalError(
        absl::StrFormat("derived callee root id is not a UUID: %s", calleeRootIdText));
  }
  PromiseResultData result = admission->result;
  if (calleeArena->isReclaimedRootId(*calleeRootId)) {
    ABSL_VLOG(1) << "call create whose callee root was reclaimed is obsolete: "
                 << "caller_root_id=" << callerRootIdText
                 << " callee_root_id=" << calleeRootIdText;
    result.obsolete = true;
    return result;
  }
  if (calleeArena->rootsById().contains(*calleeRootId)) {
    return absl::InternalError(
        absl::StrFormat(
            "callee root_id=%s exists while its caller root_id=%s does not",
            calleeRootIdText,
            callerRootIdText));
  }

  // Preflight the call delivery before anything changes and before the
  // quotas, as create does (design §6 Preflight).
  MultiQueuePromiseCallDelivery payload;
  payload.set_callee_root_id(calleeRootIdText);
  payload.set_request(std::string(request));
  const DeterministicQueue::Message callDelivery{
      .messageId = PromiseArena::callDeliveryMessageId(calleeRootIdText),
      .payload = payload.SerializeAsString(),
      .deadlineUnixMicros = deadlineUnixMicros,
      .traceId = std::nullopt,
      .attemptCount = 0,
  };
  const absl::Status deliverStatus = (*callQueue)->canEnqueue(callDelivery);
  if (deliverStatus.code() == absl::StatusCode::kAlreadyExists) {
    ABSL_VLOG(1) << "call create with a used call delivery id is obsolete: "
                 << "caller_root_id=" << callerRootIdText
                 << " message_id=" << callDelivery.messageId;
    result.obsolete = true;
    return result;
  }
  if (!deliverStatus.ok()) {
    ABSL_LOG(WARNING) << "call create delivery rejected: caller_root_id="
                      << callerRootIdText << " status=" << deliverStatus;
    return deliverStatus;
  }

  // Both namespaces' live roots (two in one namespace for a self call) and
  // the caller's outstanding calls (design §9).
  const bool selfCall = calleeArena == *callerArena;
  absl::Status quotaStatus =
      (*callerArena)->checkLiveRootQuota(callerRootId, selfCall ? 2 : 1, limits);
  if (quotaStatus.ok() && !selfCall) {
    quotaStatus = calleeArena->checkLiveRootQuota(*calleeRootId, 1, limits);
  }
  if (quotaStatus.ok()) {
    quotaStatus = (*callerArena)->checkOutstandingCallQuota(callerRootId, limits);
  }
  if (!quotaStatus.ok()) {
    return quotaStatus;
  }

  // Every check passed; from here on the call applies fully.
  absl::Status applyStatus = (*callerArena)->insertCallRoot(
      callerRootId,
      activationId,
      *callLink,
      PromiseLinkedRoot{
          .namespaceId = calleeKey.namespaceId, .rootId = *calleeRootId},
      deadlineUnixMicros,
      serverTimeUnixMicros);
  if (applyStatus.ok()) {
    applyStatus = calleeArena->insertServiceRoot(
        *calleeRootId,
        PromiseLinkedRoot{
            .namespaceId = callerKey.namespaceId, .rootId = callerRootId},
        deadlineUnixMicros,
        serverTimeUnixMicros);
  }
  if (applyStatus.ok()) {
    applyStatus = _withQueueExpiryTracked(
        callQueueKey, callQueue->get(), [&callQueue, &callDelivery] {
          return (*callQueue)->enqueue(callDelivery);
        });
  }
  if (!applyStatus.ok()) {
    ABSL_LOG(ERROR) << "call create failed after its checks passed: "
                    << "caller_root_id=" << callerRootIdText
                    << " status=" << applyStatus;
    return absl::InternalError(
        absl::StrFormat(
            "call create caller_root_id=%s failed after its checks passed: %s",
            callerRootIdText,
            applyStatus.message()));
  }
  ABSL_VLOG(1) << "call created: job_id=" << callerKey.jobId
               << " call_link=" << *callLink
               << " caller_namespace_id=" << callerKey.namespaceId
               << " caller_root_id=" << callerRootIdText
               << " callee_namespace_id=" << calleeKey.namespaceId
               << " callee_root_id=" << calleeRootIdText
               << " activation_id=" << activationId << " ordinal=" << ordinal;
  result.deadlineUnixMicros = deadlineUnixMicros;
  return result;
}

std::function<bool(const PromiseLinkedRoot&)>
DeterministicMultiQueue::_linkedServiceIsReclaimable(
    const std::string& jobId) const {
  return [this, jobId](const PromiseLinkedRoot& serviceRoot) -> bool {
    const PromiseArena* const calleeArena = findPromiseArena(PromiseNamespaceKey{
        .jobId = jobId, .namespaceId = serviceRoot.namespaceId});
    if (calleeArena == nullptr) {
      return false;
    }
    const auto rootIt = calleeArena->rootsById().find(serviceRoot.rootId);
    if (rootIt == calleeArena->rootsById().end() ||
        rootIt->second.kind != PromiseRootKind::kService) {
      return false;
    }
    if (rootIt->second.node.state == PromiseNodeState::kPending) {
      return false;
    }
    const absl::StatusOr<QueueKey> callQueueKey = _serviceRootCallQueueKey(
        *calleeArena, serviceRoot.rootId, rootIt->second);
    if (!callQueueKey.ok()) {
      return false;
    }
    const absl::StatusOr<std::shared_ptr<const DeterministicQueue>> callQueue =
        _getQueueByKey(*callQueueKey);
    return callQueue.ok() &&
           !(*callQueue)->contains(PromiseArena::callDeliveryMessageId(
               serviceRoot.rootId.toString()));
  };
}

PromiseLinkedServiceReclaim DeterministicMultiQueue::_linkedServiceReclaim(
    const std::string& jobId) {
  return PromiseLinkedServiceReclaim{
      .isReclaimable = _linkedServiceIsReclaimable(jobId),
      .reclaim = [this, jobId](const PromiseLinkedRoot& serviceRoot)
          -> absl::Status {
        const auto calleeIt = promiseArenasByNamespace_.find(PromiseNamespaceKey{
            .jobId = jobId, .namespaceId = serviceRoot.namespaceId});
        if (calleeIt == promiseArenasByNamespace_.end()) {
          ABSL_LOG(ERROR) << "callee namespace of a reclaimable call is "
                          << "missing: job_id=" << jobId
                          << " namespace_id=" << serviceRoot.namespaceId;
          return absl::InternalError(
              absl::StrFormat(
                  "callee namespace_id=%s is missing",
                  serviceRoot.namespaceId));
        }
        PromiseArena* const calleeArena = &calleeIt->second;
        return _withPromiseDeadlineTracked(calleeArena, [&] {
          return calleeArena->reclaimServiceRoot(serviceRoot.rootId);
        });
      },
  };
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::promiseMaintenanceTick(
    const PromiseLimits& limits,
    const int64_t serverTimeUnixMicros) {
  lastPromiseTickStats_ = PromiseTickStats{};
  PromiseTickStats* const stats = &lastPromiseTickStats_;
  if (serverTimeUnixMicros < 0) {
    ABSL_LOG(WARNING) << "promise maintenance tick rejected: "
                      << "server_time_unix_micros=" << serverTimeUnixMicros;
    return absl::InvalidArgumentError("server_time_unix_micros must be >= 0");
  }
  const uint64_t budget = limits.maintenanceBudgetPerTick;
  PromiseResultData result;
  // Every reclaimed root and every swept message spends one unit.
  uint64_t spent = 0;
  const auto budgetSpent = [&]() { return budget != 0 && spent >= budget; };
  const auto budgetLeft = [&]() -> uint64_t {
    return budget == 0 ? 0 : budget - spent;
  };
  const auto namespaceKeyLess = [](const OwnerExpiryEntry& left,
                                   const OwnerExpiryEntry& right) {
    return std::tie(*left.jobKey, *left.ownerKey) <
           std::tie(*right.jobKey, *right.ownerKey);
  };

  // Deadline expiry first, then the expired-ready sweep, then the candidate
  // walks with what is left of the budget (design §6, §8). Each phase visits
  // only what its index names, in the full scan's namespace key order, so a
  // budget that runs out stops at the same item (§8 invariant 3). A time of
  // 0 does no deadline expiry, as reclaimExpiredRoots does.
  if (serverTimeUnixMicros > 0) {
    // Due arenas: their entries' pointers stay valid through the batch,
    // since nothing below adds or removes an arena.
    std::vector<OwnerExpiryEntry> dueArenas;
    for (const OwnerExpiryEntry& entry : promiseDeadlineOwners_) {
      ++stats->visitCount;
      if (entry.time > serverTimeUnixMicros) {
        break;
      }
      dueArenas.push_back(entry);
    }
    std::sort(dueArenas.begin(), dueArenas.end(), namespaceKeyLess);
    for (const OwnerExpiryEntry& entry : dueArenas) {
      if (budgetSpent()) {
        break;
      }
      const auto arenaIt = promiseArenasByNamespace_.find(PromiseNamespaceKey{
          .jobId = *entry.jobKey, .namespaceId = *entry.ownerKey});
      if (arenaIt == promiseArenasByNamespace_.end()) {
        ABSL_LOG(ERROR) << "promise deadline index names a missing arena: "
                        << "job_id=" << *entry.jobKey
                        << " namespace_id=" << *entry.ownerKey;
        return absl::InternalError(
            absl::StrFormat(
                "promise deadline index names missing namespace job_id=%s "
                "namespace_id=%s",
                *entry.jobKey,
                *entry.ownerKey));
      }
      PromiseArena* const arena = &arenaIt->second;
      const absl::StatusOr<uint64_t> expired =
          _withPromiseDeadlineTracked(arena, [&] {
            return arena->reclaimExpiredRoots(budgetLeft(), serverTimeUnixMicros);
          });
      if (!expired.ok()) {
        return expired.status();
      }
      result.reclaimedRootCount += *expired;
      spent += *expired;
    }
  }
  const uint64_t expiredCount = result.reclaimedRootCount;
  stats->expiredRootCount = expiredCount;
  const uint64_t spentBeforeSweep = spent;
  if (!budgetSpent()) {
    const absl::Status sweepStatus =
        _sweepExpiredReadyDeliveries(budget, serverTimeUnixMicros, &spent);
    if (!sweepStatus.ok()) {
      return sweepStatus;
    }
  }
  const uint64_t sweptCount = spent - spentBeforeSweep;

  // A SERVICE root is never reclaimed alone: before any walk, each SERVICE
  // candidate moves onto its CALL root in the caller arena (design §8).
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    if (arena.serviceReclaimCandidates().empty()) {
      continue;
    }
    const uint64_t visitedBefore = stats->visitCount;
    const std::vector<PromiseLinkedRoot> callRoots =
        arena.takeServiceRootCandidates(&stats->visitCount);
    stats->serviceStepVisitCount += stats->visitCount - visitedBefore;
    for (const PromiseLinkedRoot& callRoot : callRoots) {
      const auto callerIt = promiseArenasByNamespace_.find(PromiseNamespaceKey{
          .jobId = namespaceKey.jobId, .namespaceId = callRoot.namespaceId});
      if (callerIt == promiseArenasByNamespace_.end()) {
        continue;
      }
      callerIt->second.addReclaimCandidate(callRoot.rootId);
      ++stats->propagatedCallRootCount;
    }
  }
  // An arena with no candidate has no reclaimable root (invariant 1), so the
  // full scan reclaims nothing there and leaves its cursor.
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    if (budgetSpent()) {
      break;
    }
    if (arena.reclaimCandidates().empty()) {
      continue;
    }
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
        _getPromiseTaskQueue(arena);
    if (!queue.ok()) {
      return queue.status();
    }
    const std::shared_ptr<DeterministicQueue>& taskQueue = *queue;
    const PromiseLinkedServiceReclaim linkedService =
        _linkedServiceReclaim(namespaceKey.jobId);
    PromiseReclaimWalkStats walk;
    PromiseArena* const arenaPointer = &arena;
    const absl::StatusOr<uint64_t> reclaimed =
        _withPromiseDeadlineTracked(arenaPointer, [&] {
          return arenaPointer->reclaimRetiredRoots(
              budgetLeft(),
              [&taskQueue](const absl::string_view messageId) {
                return taskQueue->contains(messageId);
              },
              linkedService,
              &walk);
        });
    stats->visitCount += walk.candidatesVisited;
    stats->budgetStoppedWalkCount += walk.budgetStopped ? 1 : 0;
    stats->wrappedWalkCount += walk.reclaimedAfterWrap ? 1 : 0;
    stats->pairOvershootWalkCount += walk.pairOvershotBudget ? 1 : 0;
    stats->firstRangeEndedOnBudgetWalkCount +=
        walk.firstRangeEndedOnBudget ? 1 : 0;
    if (!reclaimed.ok()) {
      return reclaimed.status();
    }
    result.reclaimedRootCount += *reclaimed;
    spent += *reclaimed;
  }
  stats->visitCount += result.reclaimedRootCount;
  // Logged only when the tick did work (multi-queue design §9).
  if (result.reclaimedRootCount != 0 || expiredCount != 0 || sweptCount != 0) {
    ABSL_LOG(INFO) << "promise maintenance tick applied: reclaimed="
                   << result.reclaimedRootCount << " expired=" << expiredCount
                   << " swept=" << sweptCount << " budget=" << budget
                   << " server_time_unix_micros=" << serverTimeUnixMicros
                   << " namespace_count=" << promiseArenasByNamespace_.size()
                   << " visited=" << stats->visitCount;
  }
  return result;
}

absl::StatusOr<PromiseResultData>
DeterministicMultiQueue::promiseMaintenanceTickByFullScanForTest(
    const PromiseLimits& limits,
    const int64_t serverTimeUnixMicros) {
  const absl::StatusOr<PromiseResultData> result =
      _promiseMaintenanceTickByFullScan(limits, serverTimeUnixMicros);
  // The scan changes arenas and queues without the index helpers; the
  // rebuild brings the owner sets and candidates back in line, on success
  // and on failure.
  _rebuildPromiseIndexes();
  return result;
}

// The tick as it was before the reclaim candidates and the owner sets,
// unchanged: the test oracle's body. Never called in production.
absl::StatusOr<PromiseResultData> DeterministicMultiQueue::_promiseMaintenanceTickByFullScan(
    const PromiseLimits& limits,
    const int64_t serverTimeUnixMicros) {
  if (serverTimeUnixMicros < 0) {
    ABSL_LOG(WARNING) << "promise maintenance tick rejected: "
                      << "server_time_unix_micros=" << serverTimeUnixMicros;
    return absl::InvalidArgumentError("server_time_unix_micros must be >= 0");
  }
  const uint64_t budget = limits.maintenanceBudgetPerTick;
  PromiseResultData result;
  // Every reclaimed root and every swept message spends one unit.
  uint64_t spent = 0;
  const auto budgetSpent = [&]() { return budget != 0 && spent >= budget; };
  const auto budgetLeft = [&]() -> uint64_t {
    return budget == 0 ? 0 : budget - spent;
  };
  // Deadline expiry in every namespace first, then the expired-ready sweep,
  // then the retired-root scans with what is left of the budget (design §6,
  // §8). Every phase visits the arenas in namespace key order.
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    if (budgetSpent()) {
      break;
    }
    const absl::StatusOr<uint64_t> expired =
        arena.reclaimExpiredRoots(budgetLeft(), serverTimeUnixMicros);
    if (!expired.ok()) {
      return expired.status();
    }
    result.reclaimedRootCount += *expired;
    spent += *expired;
  }
  const uint64_t expiredCount = result.reclaimedRootCount;
  const uint64_t spentBeforeSweep = spent;
  if (!budgetSpent()) {
    const absl::Status sweepStatus =
        _sweepExpiredReadyDeliveriesByFullScan(budget, serverTimeUnixMicros, &spent);
    if (!sweepStatus.ok()) {
      return sweepStatus;
    }
  }
  const uint64_t sweptCount = spent - spentBeforeSweep;
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    if (budgetSpent()) {
      break;
    }
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
        _getPromiseTaskQueue(arena);
    if (!queue.ok()) {
      return queue.status();
    }
    const std::shared_ptr<DeterministicQueue>& taskQueue = *queue;
    const std::string jobId = namespaceKey.jobId;
    // The SERVICE half of a call goes with its CALL root once it is terminal
    // and no delivery of it is left in its call queue (design §8).
    const PromiseLinkedServiceReclaim linkedService{
        .isReclaimable =
            [this, jobId](const PromiseLinkedRoot& serviceRoot) -> bool {
          const PromiseArena* const calleeArena =
              findPromiseArena(PromiseNamespaceKey{
                  .jobId = jobId, .namespaceId = serviceRoot.namespaceId});
          if (calleeArena == nullptr) {
            return false;
          }
          const auto rootIt = calleeArena->rootsById().find(serviceRoot.rootId);
          if (rootIt == calleeArena->rootsById().end() ||
              rootIt->second.kind != PromiseRootKind::kService) {
            return false;
          }
          if (rootIt->second.node.state == PromiseNodeState::kPending) {
            return false;
          }
          const absl::StatusOr<QueueKey> callQueueKey = _serviceRootCallQueueKey(
              *calleeArena, serviceRoot.rootId, rootIt->second);
          if (!callQueueKey.ok()) {
            return false;
          }
          const absl::StatusOr<std::shared_ptr<DeterministicQueue>> callQueue =
              _getQueueByKey(*callQueueKey);
          return callQueue.ok() &&
                 !(*callQueue)->contains(PromiseArena::callDeliveryMessageId(
                     serviceRoot.rootId.toString()));
        },
        .reclaim = [this, jobId](const PromiseLinkedRoot& serviceRoot)
            -> absl::Status {
          const auto calleeIt = promiseArenasByNamespace_.find(
              PromiseNamespaceKey{
                  .jobId = jobId, .namespaceId = serviceRoot.namespaceId});
          if (calleeIt == promiseArenasByNamespace_.end()) {
            return absl::InternalError(
                absl::StrFormat(
                    "callee namespace_id=%s is missing",
                    serviceRoot.namespaceId));
          }
          return calleeIt->second.reclaimServiceRoot(serviceRoot.rootId);
        },
    };
    const absl::StatusOr<uint64_t> reclaimed = arena.reclaimRetiredRootsByFullScanForTest(
        budgetLeft(),
        [&taskQueue](const absl::string_view messageId) {
          return taskQueue->contains(messageId);
        },
        linkedService);
    if (!reclaimed.ok()) {
      return reclaimed.status();
    }
    result.reclaimedRootCount += *reclaimed;
    spent += *reclaimed;
  }
  // Logged only when the tick did work (multi-queue design §9).
  if (result.reclaimedRootCount != 0 || expiredCount != 0 || sweptCount != 0) {
    ABSL_LOG(INFO) << "promise maintenance tick applied: reclaimed="
                   << result.reclaimedRootCount << " expired=" << expiredCount
                   << " swept=" << sweptCount << " budget=" << budget
                   << " server_time_unix_micros=" << serverTimeUnixMicros
                   << " namespace_count=" << promiseArenasByNamespace_.size();
  }
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::resolvePromiseNode(
    const absl::string_view connectionId,
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch) const {
  const absl::StatusOr<const PromiseArena*> arena =
      _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  const absl::StatusOr<PromiseResultData> result =
      (*arena)->resolvePromiseNode(rootId, index);
  if (result.ok() && result->deliveryEpoch > epoch) {
    ABSL_LOG(INFO) << "promise resolve with stale epoch: root_id=" << rootId
                   << " index=" << index << " epoch=" << epoch
                   << " delivery_epoch=" << result->deliveryEpoch;
  }
  return result;
}

absl::StatusOr<PromiseResultData> DeterministicMultiQueue::readFuture(
    const absl::string_view connectionId,
    const absl::string_view rootId) const {
  const absl::StatusOr<const PromiseArena*> arena =
      _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  return (*arena)->readFuture(rootId);
}

absl::StatusOr<DeterministicMultiQueue::QueueKey>
DeterministicMultiQueue::resolvePromiseTaskQueueKey(
    const absl::string_view connectionId) const {
  const absl::StatusOr<const PromiseArena*> arena =
      _resolvePromiseArena(connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  return QueueKey{
      .jobId = (*arena)->namespaceKey().jobId,
      .queueId = (*arena)->taskQueueId(),
  };
}

absl::StatusOr<DeterministicMultiQueue::PromiseNamespaceForNode>
DeterministicMultiQueue::findPromiseNamespaceForNode(
    const absl::string_view jobId,
    const absl::string_view nodeId) const {
  const auto namespaceIt = promiseNamespaceByNodeId_.find(std::string(nodeId));
  if (namespaceIt == promiseNamespaceByNodeId_.end() ||
      namespaceIt->second.jobId != jobId) {
    return absl::NotFoundError(
        absl::StrCat(
            "node is in no promise namespace: job_id=",
            jobId,
            " node_id=",
            nodeId));
  }
  return PromiseNamespaceForNode{
      .namespaceKey = namespaceIt->second,
      .taskQueueId = PromiseArena::taskQueueIdFromKey(namespaceIt->second),
  };
}

const PromiseArena* DeterministicMultiQueue::findPromiseArena(
    const PromiseNamespaceKey& namespaceKey) const {
  const auto arenaIt = promiseArenasByNamespace_.find(namespaceKey);
  if (arenaIt == promiseArenasByNamespace_.end()) {
    return nullptr;
  }
  return &arenaIt->second;
}

DeterministicMultiQueue::CallWaitView
DeterministicMultiQueue::buildCallWaitView() const {
  CallWaitView view;
  for (const auto& [queueKey, calleeNamespaceKey] :
       promiseNamespaceByCallQueue_) {
    CallWaitView::CallQueue callQueue{.queueKey = queueKey};
    const auto jobIt = jobsById_.find(queueKey.jobId);
    if (jobIt != jobsById_.end()) {
      const auto connectionsIt =
          jobIt->second.connectionIdsByQueueId.find(queueKey.queueId);
      if (connectionsIt != jobIt->second.connectionIdsByQueueId.end()) {
        for (const std::string& connectionId : connectionsIt->second) {
          const auto bindingIt = connectionBindingsById_.find(connectionId);
          if (bindingIt == connectionBindingsById_.end() ||
              bindingIt->second.connectionType != ConnectionType::kConsumer) {
            continue;
          }
          callQueue.consumers.push_back(CallWaitView::ServiceConsumer{
              .connectionId = connectionId,
              .maxConcurrency = bindingIt->second.maxConcurrency,
          });
        }
      }
    }
    view.callQueues.push_back(std::move(callQueue));
    // Only the deliveries in the queue: the call queue's ready and pending
    // messages, mapped to their SERVICE roots by the arena's index.
    const PromiseArena* const arena = findPromiseArena(calleeNamespaceKey);
    const absl::StatusOr<std::shared_ptr<const DeterministicQueue>> queue =
        _getQueueByKey(queueKey);
    if (arena == nullptr || !queue.ok()) {
      continue;
    }
    (*queue)->forEachMessage(
        [&](const std::string& messageId,
            const std::optional<std::string>& pendingConnectionId) {
          const std::optional<PackedUuid> rootId =
              arena->findServiceRootByCallMessageId(messageId);
          if (!rootId.has_value()) {
            return;
          }
          const auto rootIt = arena->rootsById().find(*rootId);
          if (rootIt == arena->rootsById().end() ||
              !rootIt->second.linkedRoot.has_value()) {
            return;
          }
          const PromiseRoot& root = rootIt->second;
          view.callDeliveries.push_back(CallWaitView::CallDelivery{
              .jobId = calleeNamespaceKey.jobId,
              .calleeNamespaceId = calleeNamespaceKey.namespaceId,
              .calleeRootId = rootId->toString(),
              .callerRootId = root.linkedRoot->rootId.toString(),
              .messageId = messageId,
              .callQueueKey = queueKey,
              .pendingConnectionId = pendingConnectionId,
              .outstanding = !root.cancelled &&
                  root.node.state == PromiseNodeState::kPending,
          });
        });
  }
  return view;
}

absl::StatusOr<PromiseArena*> DeterministicMultiQueue::_resolvePromiseArena(
    const absl::string_view connectionId) {
  const absl::StatusOr<const PromiseArena*> arena =
      static_cast<const DeterministicMultiQueue*>(this)->_resolvePromiseArena(
          connectionId);
  if (!arena.ok()) {
    return arena.status();
  }
  return &promiseArenasByNamespace_.at((*arena)->namespaceKey());
}

absl::StatusOr<const PromiseArena*> DeterministicMultiQueue::_resolvePromiseArena(
    const absl::string_view connectionId) const {
  const absl::StatusOr<const ConnectionBinding*> binding =
      _getBinding(connectionId);
  if (!binding.ok()) {
    return binding.status();
  }
  const auto namespaceIt =
      promiseNamespaceByNodeId_.find((*binding)->nodeId);
  if (namespaceIt == promiseNamespaceByNodeId_.end()) {
    ABSL_LOG(WARNING) << "promise command from a node without a namespace: "
                      << "connection_id=" << secretFingerprint(connectionId)
                      << " node_id=" << (*binding)->nodeId;
    return absl::NotFoundError(
        absl::StrFormat(
            "connection_id=%s: node_id=%s belongs to no promise namespace",
            secretFingerprint(connectionId),
            (*binding)->nodeId));
  }
  const auto arenaIt = promiseArenasByNamespace_.find(namespaceIt->second);
  if (arenaIt == promiseArenasByNamespace_.end()) {
    return absl::InternalError(
        absl::StrFormat(
            "node_id=%s maps to missing promise namespace job_id=%s "
            "namespace_id=%s",
            (*binding)->nodeId,
            namespaceIt->second.jobId,
            namespaceIt->second.namespaceId));
  }
  return &arenaIt->second;
}

absl::StatusOr<std::shared_ptr<DeterministicQueue>>
DeterministicMultiQueue::_getPromiseTaskQueue(const PromiseArena& arena) const {
  const auto jobIt = jobsById_.find(arena.namespaceKey().jobId);
  if (jobIt != jobsById_.end()) {
    const auto queueIt = jobIt->second.queuesById.find(arena.taskQueueId());
    if (queueIt != jobIt->second.queuesById.end()) {
      return queueIt->second;
    }
  }
  ABSL_LOG(ERROR) << "promise namespace task queue is missing: job_id="
                  << arena.namespaceKey().jobId
                  << " namespace_id=" << arena.namespaceKey().namespaceId
                  << " task_queue_id=" << arena.taskQueueId();
  return absl::InternalError(
      absl::StrFormat(
          "promise namespace job_id=%s namespace_id=%s: task queue %s is "
          "missing",
          arena.namespaceKey().jobId,
          arena.namespaceKey().namespaceId,
          arena.taskQueueId()));
}

PromiseArena* DeterministicMultiQueue::_findPromiseArenaByTaskQueue(
    const QueueKey& queueKey) {
  const PromiseArena* const arena =
      static_cast<const DeterministicMultiQueue*>(this)
          ->_findPromiseArenaByTaskQueue(queueKey);
  if (arena == nullptr) {
    return nullptr;
  }
  return &promiseArenasByNamespace_.at(arena->namespaceKey());
}

const PromiseArena* DeterministicMultiQueue::_findPromiseArenaByTaskQueue(
    const QueueKey& queueKey) const {
  for (auto arenaIt = promiseArenasByNamespace_.lower_bound(
           PromiseNamespaceKey{.jobId = queueKey.jobId, .namespaceId = ""});
       arenaIt != promiseArenasByNamespace_.end() &&
       arenaIt->first.jobId == queueKey.jobId;
       ++arenaIt) {
    if (arenaIt->second.taskQueueId() == queueKey.queueId) {
      return &arenaIt->second;
    }
  }
  return nullptr;
}

absl::Status DeterministicMultiQueue::_checkNotPromiseTaskQueue(
    const QueueKey& queueKey,
    const absl::string_view writer) const {
  const PromiseArena* const arena = _findPromiseArenaByReservedQueue(queueKey);
  if (arena == nullptr) {
    return absl::OkStatus();
  }
  ABSL_LOG(WARNING) << "write rejected on a promise namespace reserved queue: "
                    << _formatQueueKey(queueKey) << " writer=" << writer
                    << " namespace_id=" << arena->namespaceKey().namespaceId;
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "queue %s is a reserved queue of promise namespace job_id=%s "
          "namespace_id=%s; only the namespace enqueues on it",
          _formatQueueKey(queueKey),
          arena->namespaceKey().jobId,
          arena->namespaceKey().namespaceId));
}

absl::Status DeterministicMultiQueue::_checkScattererChildLinkNotPromiseTaskQueue(
    const absl::string_view jobId,
    const absl::string_view childLinkRef) const {
  if (parseGathererSubportRef(childLinkRef).ok()) {
    return absl::OkStatus();
  }
  const absl::StatusOr<const ConnectionBinding*> binding =
      _getBinding(childLinkRef);
  if (binding.ok()) {
    if (!(*binding)->queueKey.has_value()) {
      return absl::OkStatus();
    }
    return _checkNotPromiseTaskQueue(*((*binding)->queueKey), childLinkRef);
  }
  // A child link that names a KV handle is refused, not read as a queue id.
  if (binding.status().code() == absl::StatusCode::kFailedPrecondition) {
    return binding.status();
  }
  return _checkNotPromiseTaskQueue(
      QueueKey{.jobId = std::string(jobId), .queueId = std::string(childLinkRef)},
      childLinkRef);
}

PromiseDeliveryCheck DeterministicMultiQueue::_promiseDeliveryCheck(
    const std::shared_ptr<DeterministicQueue>& queue) {
  return [queue](const PromiseTaskDelivery& delivery) {
    return queue->canEnqueue(toPromiseTaskMessage(delivery));
  };
}

absl::Status DeterministicMultiQueue::_enqueuePromiseTaskDeliveries(
    const PromiseArena& arena,
    DeterministicQueue* const queue,
    const std::vector<PromiseTaskDelivery>& deliveries) {
  const QueueKey taskQueueKey{
      .jobId = arena.namespaceKey().jobId,
      .queueId = arena.taskQueueId(),
  };
  for (const PromiseTaskDelivery& delivery : deliveries) {
    const absl::Status enqueueStatus =
        _withQueueExpiryTracked(taskQueueKey, queue, [queue, &delivery] {
          return queue->enqueue(toPromiseTaskMessage(delivery));
        });
    if (!enqueueStatus.ok()) {
      ABSL_LOG(ERROR) << "promise task delivery enqueue failed after its "
                      << "check passed: job_id=" << arena.namespaceKey().jobId
                      << " namespace_id=" << arena.namespaceKey().namespaceId
                      << " root_id=" << delivery.rootId
                      << " index=" << delivery.index
                      << " message_id=" << delivery.messageId
                      << " status=" << enqueueStatus;
      return absl::InternalError(
          absl::StrFormat(
              "promise namespace job_id=%s namespace_id=%s root_id=%s "
              "index=%d: task delivery message_id=%s enqueue failed after "
              "its check passed: %s",
              arena.namespaceKey().jobId,
              arena.namespaceKey().namespaceId,
              delivery.rootId,
              delivery.index,
              delivery.messageId,
              enqueueStatus.message()));
    }
  }
  return absl::OkStatus();
}

void DeterministicMultiQueue::_promiseDeliveryLeftQueue(
    PromiseArena* const arena,
    const bool callQueue,
    const absl::string_view messageId) {
  const std::optional<PackedUuid> rootId = callQueue
      ? arena->findServiceRootByCallMessageId(messageId)
      : arena->findRootByTaskMessageId(messageId);
  if (rootId.has_value()) {
    arena->addReclaimCandidate(*rootId);
  }
}

absl::Status DeterministicMultiQueue::_applyPromiseTaskDrops(
    PromiseArena* const arena,
    const std::vector<std::string>& droppedMessageIds) {
  for (const std::string& messageId : droppedMessageIds) {
    _promiseDeliveryLeftQueue(arena, false, messageId);
    const absl::Status dropStatus = arena->failDroppedTask(messageId);
    if (!dropStatus.ok()) {
      return dropStatus;
    }
  }
  return absl::OkStatus();
}

void DeterministicMultiQueue::_removeNodeFromPromiseNamespace(
    const absl::string_view nodeId) {
  const auto namespaceIt = promiseNamespaceByNodeId_.find(std::string(nodeId));
  if (namespaceIt == promiseNamespaceByNodeId_.end()) {
    return;
  }
  const auto arenaIt = promiseArenasByNamespace_.find(namespaceIt->second);
  if (arenaIt != promiseArenasByNamespace_.end()) {
    arenaIt->second.removeNodeId(nodeId);
    // Reads through the removed node's connections now fail.
    arenaIt->second.markAllRootsChanged();
  }
  ABSL_VLOG(1) << "node removed from promise namespace: node_id=" << nodeId
               << " job_id=" << namespaceIt->second.jobId
               << " namespace_id=" << namespaceIt->second.namespaceId;
  promiseNamespaceByNodeId_.erase(namespaceIt);
}

void DeterministicMultiQueue::_deletePromiseNamespacesOfJob(
    const absl::string_view jobId) {
  kvStoreTable_.eraseJob(jobId);
  auto arenaIt = promiseArenasByNamespace_.lower_bound(
      PromiseNamespaceKey{.jobId = std::string(jobId), .namespaceId = ""});
  while (arenaIt != promiseArenasByNamespace_.end() &&
         arenaIt->first.jobId == jobId) {
    for (const std::string& nodeId : arenaIt->second.nodeIds()) {
      promiseNamespaceByNodeId_.erase(nodeId);
    }
    for (const auto& [callLink, record] : arenaIt->second.callLinksByName()) {
      calleeNamespaceByCallLink_.erase({std::string(jobId), callLink});
      promiseNamespaceByCallQueue_.erase(QueueKey{
          .jobId = std::string(jobId),
          .queueId =
              PromiseArena::callQueueIdFor(arenaIt->first, record.servicePort),
      });
    }
    ABSL_LOG(INFO) << "promise namespace deleted with its job: job_id="
                   << jobId << " namespace_id=" << arenaIt->first.namespaceId
                   << " root_count=" << arenaIt->second.rootsById().size();
    arenaIt->second.markAllRootsChanged();
    for (std::string& rootId : arenaIt->second.takeChangedRootIds()) {
      changedRootIdsOfDeletedArenas_.insert(std::move(rootId));
    }
    // The owner entry points at this map key: it goes first.
    const std::optional<int64_t> earliest = earliestRootDeadline(arenaIt->second);
    if (earliest.has_value()) {
      promiseDeadlineOwners_.erase(OwnerExpiryEntry{
          .time = *earliest,
          .jobKey = &arenaIt->first.jobId,
          .ownerKey = &arenaIt->first.namespaceId,
      });
    }
    arenaIt = promiseArenasByNamespace_.erase(arenaIt);
  }
}

PromiseArena* DeterministicMultiQueue::_findPromiseArenaByCallQueue(
    const QueueKey& queueKey) {
  const auto namespaceIt = promiseNamespaceByCallQueue_.find(queueKey);
  if (namespaceIt == promiseNamespaceByCallQueue_.end()) {
    return nullptr;
  }
  const auto arenaIt = promiseArenasByNamespace_.find(namespaceIt->second);
  return arenaIt == promiseArenasByNamespace_.end() ? nullptr : &arenaIt->second;
}

const PromiseArena* DeterministicMultiQueue::_findPromiseArenaByCallQueue(
    const QueueKey& queueKey) const {
  const auto namespaceIt = promiseNamespaceByCallQueue_.find(queueKey);
  if (namespaceIt == promiseNamespaceByCallQueue_.end()) {
    return nullptr;
  }
  return findPromiseArena(namespaceIt->second);
}

absl::Status DeterministicMultiQueue::_checkCallQueueProducer(
    const QueueKey& queueKey,
    const absl::string_view connectionId,
    const absl::string_view nodeId) const {
  const PromiseArena* const calleeArena = _findPromiseArenaByCallQueue(queueKey);
  if (calleeArena == nullptr) {
    return absl::OkStatus();
  }
  const auto namespaceIt = promiseNamespaceByNodeId_.find(std::string(nodeId));
  if (namespaceIt != promiseNamespaceByNodeId_.end() &&
      namespaceIt->second.jobId == queueKey.jobId) {
    for (const auto& [callLink, record] : calleeArena->callLinksByName()) {
      if (PromiseArena::callQueueIdFor(
              calleeArena->namespaceKey(), record.servicePort) ==
              queueKey.queueId &&
          record.producerNamespaceIds.contains(namespaceIt->second.namespaceId)) {
        return absl::OkStatus();
      }
    }
  }
  ABSL_LOG(WARNING) << "createConnection rejected a call queue producer outside "
                    << "the call link's producer namespaces: "
                    << _formatQueueKey(queueKey)
                    << " connection_id=" << secretFingerprint(connectionId) << " node_id=" << nodeId;
  return absl::FailedPreconditionError(
      absl::StrFormat(
          "queue %s is a call queue of promise namespace job_id=%s "
          "namespace_id=%s; node_id=%s is in no producer namespace of its call "
          "links and cannot produce to it",
          _formatQueueKey(queueKey),
          calleeArena->namespaceKey().jobId,
          calleeArena->namespaceKey().namespaceId,
          nodeId));
}

absl::StatusOr<DeterministicMultiQueue::QueueKey>
DeterministicMultiQueue::_serviceRootCallQueueKey(
    const PromiseArena& calleeArena,
    const PackedUuid& rootId,
    const PromiseRoot& root) const {
  const auto broken = [&](const absl::string_view what) {
    ABSL_LOG(ERROR) << "service root call link is broken: job_id="
                    << calleeArena.namespaceKey().jobId
                    << " namespace_id=" << calleeArena.namespaceKey().namespaceId
                    << " root_id=" << rootId.toString() << " reason=" << what;
    return absl::InternalError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s root_id=%s: %s",
            calleeArena.namespaceKey().jobId,
            calleeArena.namespaceKey().namespaceId,
            rootId.toString(),
            what));
  };
  if (!root.linkedRoot.has_value()) {
    return broken("SERVICE root has no linked root");
  }
  const PromiseArena* const callerArena = findPromiseArena(PromiseNamespaceKey{
      .jobId = calleeArena.namespaceKey().jobId,
      .namespaceId = root.linkedRoot->namespaceId,
  });
  if (callerArena == nullptr) {
    return broken("caller namespace is missing");
  }
  const auto callerIt = callerArena->rootsById().find(root.linkedRoot->rootId);
  if (callerIt == callerArena->rootsById().end()) {
    return broken("caller root is missing");
  }
  const auto linkIt =
      calleeArena.callLinksByName().find(callerIt->second.callLink);
  if (linkIt == calleeArena.callLinksByName().end()) {
    return broken("caller root's call link is not registered here");
  }
  return QueueKey{
      .jobId = calleeArena.namespaceKey().jobId,
      .queueId = PromiseArena::callQueueIdFor(
          calleeArena.namespaceKey(), linkIt->second.servicePort),
  };
}

absl::Status DeterministicMultiQueue::_applyPromiseCallDrops(
    PromiseArena* const arena,
    const std::vector<std::string>& droppedMessageIds) {
  for (const std::string& messageId : droppedMessageIds) {
    _promiseDeliveryLeftQueue(arena, true, messageId);
    const std::optional<PackedUuid> failedRootId =
        arena->failDroppedCall(messageId);
    if (!failedRootId.has_value()) {
      continue;
    }
    const absl::Status linkedStatus =
        _completeLinkedCallRoot(*arena, *failedRootId);
    if (!linkedStatus.ok()) {
      return linkedStatus;
    }
  }
  return absl::OkStatus();
}

absl::Status DeterministicMultiQueue::_completeLinkedCallRoot(
    const PromiseArena& calleeArena,
    const PackedUuid& serviceRootId) {
  const auto rootIt = calleeArena.rootsById().find(serviceRootId);
  if (rootIt == calleeArena.rootsById().end() ||
      rootIt->second.kind != PromiseRootKind::kService ||
      !rootIt->second.linkedRoot.has_value()) {
    ABSL_LOG(ERROR) << "linked completion from a missing service root: job_id="
                    << calleeArena.namespaceKey().jobId
                    << " namespace_id=" << calleeArena.namespaceKey().namespaceId
                    << " root_id=" << serviceRootId.toString();
    return absl::InternalError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s root_id=%s: linked "
            "completion needs a SERVICE root with a linked root",
            calleeArena.namespaceKey().jobId,
            calleeArena.namespaceKey().namespaceId,
            serviceRootId.toString()));
  }
  // Copied: in a self call both roots live in one arena.
  const PromiseNode serviceRootNode = rootIt->second.node;
  const PromiseLinkedRoot callerRoot = *rootIt->second.linkedRoot;
  const auto callerArenaIt = promiseArenasByNamespace_.find(PromiseNamespaceKey{
      .jobId = calleeArena.namespaceKey().jobId,
      .namespaceId = callerRoot.namespaceId,
  });
  if (callerArenaIt == promiseArenasByNamespace_.end()) {
    return absl::InternalError(
        absl::StrFormat(
            "promise namespace job_id=%s namespace_id=%s root_id=%s: caller "
            "namespace_id=%s is missing",
            calleeArena.namespaceKey().jobId,
            calleeArena.namespaceKey().namespaceId,
            serviceRootId.toString(),
            callerRoot.namespaceId));
  }
  return callerArenaIt->second.completeLinkedCallRoot(
      callerRoot.rootId, serviceRootNode);
}

absl::Status DeterministicMultiQueue::_cascadeCancel(
    const PromiseNamespaceKey& namespaceKey,
    const PackedUuid& rootId,
    const absl::string_view reason) {
  // Breadth first over (namespace, root); every root it names exists, since
  // linked roots are reclaimed together and the activation index holds only
  // live roots.
  std::deque<std::pair<PromiseNamespaceKey, PackedUuid>> work;
  const auto followUp = [&](const PromiseNamespaceKey& key,
                            const PackedUuid& cancelledRootId) -> absl::Status {
    PromiseArena& arena = promiseArenasByNamespace_.at(key);
    const PromiseRoot& root = arena.rootsById().at(cancelledRootId);
    if (root.kind == PromiseRootKind::kCall) {
      work.emplace_back(
          PromiseNamespaceKey{
              .jobId = key.jobId, .namespaceId = root.linkedRoot->namespaceId},
          root.linkedRoot->rootId);
      return absl::OkStatus();
    }
    if (root.kind != PromiseRootKind::kService) {
      return absl::OkStatus();
    }
    const absl::Status linkedStatus =
        _completeLinkedCallRoot(arena, cancelledRootId);
    if (!linkedStatus.ok()) {
      return linkedStatus;
    }
    for (const PackedUuid& activationRootId : arena.rootIdsOfActivation(
             PromiseArena::callDeliveryMessageId(cancelledRootId.toString()))) {
      work.emplace_back(key, activationRootId);
    }
    return absl::OkStatus();
  };
  absl::Status status = followUp(namespaceKey, rootId);
  uint64_t cascadedCount = 0;
  while (status.ok() && !work.empty()) {
    const auto [key, nextRootId] = work.front();
    work.pop_front();
    const auto arenaIt = promiseArenasByNamespace_.find(key);
    if (arenaIt == promiseArenasByNamespace_.end() ||
        !arenaIt->second.rootsById().contains(nextRootId)) {
      return absl::InternalError(
          absl::StrFormat(
              "cancel cascade names a missing root: job_id=%s namespace_id=%s "
              "root_id=%s",
              key.jobId,
              key.namespaceId,
              nextRootId.toString()));
    }
    if (arenaIt->second.rootsById().at(nextRootId).cancelled) {
      continue;
    }
    const absl::StatusOr<PromiseResultData> cancelled =
        arenaIt->second.cancelFuture(nextRootId.toString(), reason);
    if (!cancelled.ok()) {
      return cancelled.status();
    }
    ++cascadedCount;
    status = followUp(key, nextRootId);
  }
  if (status.ok() && cascadedCount > 0) {
    ABSL_VLOG(1) << "cancel cascaded: job_id=" << namespaceKey.jobId
                 << " namespace_id=" << namespaceKey.namespaceId
                 << " root_id=" << rootId.toString()
                 << " cascaded_root_count=" << cascadedCount;
  }
  return status;
}

absl::Status DeterministicMultiQueue::_sweepExpiredReadyDeliveries(
    const uint64_t budget,
    const int64_t serverTimeUnixMicros,
    uint64_t* const spent) {
  if (serverTimeUnixMicros <= 0) {
    return absl::OkStatus();
  }
  const auto left = [&]() -> uint64_t {
    return budget == 0 ? 0 : budget - *spent;
  };
  const auto spentAll = [&]() { return budget != 0 && *spent >= budget; };

  // A due queue, placed where the full scan reaches it: its arena's
  // namespace key, then the task queue before the call queues, then the
  // call queue id.
  struct DueQueue {
    const PromiseNamespaceKey* namespaceKey = nullptr;
    bool callQueue = false;
    const std::string* queueId = nullptr;
    const std::string* jobId = nullptr;
    PromiseArena* arena = nullptr;
  };
  std::vector<DueQueue> dueQueues;
  for (const OwnerExpiryEntry& entry : promiseReadyOwners_) {
    ++lastPromiseTickStats_.visitCount;
    if (entry.time > serverTimeUnixMicros) {
      break;
    }
    const QueueKey queueKey{.jobId = *entry.jobKey, .queueId = *entry.ownerKey};
    DueQueue due{
        .namespaceKey = nullptr,
        .callQueue = false,
        .queueId = entry.ownerKey,
        .jobId = entry.jobKey,
        .arena = _findPromiseArenaByCallQueue(queueKey),
    };
    if (due.arena != nullptr) {
      due.callQueue = true;
    } else {
      due.arena = _findPromiseArenaByTaskQueue(queueKey);
    }
    if (due.arena == nullptr) {
      ABSL_LOG(ERROR) << "promise ready index names a queue no arena owns: "
                      << _formatQueueKey(queueKey);
      return absl::InternalError(
          absl::StrFormat(
              "promise ready index names queue=%s, which no promise namespace "
              "owns",
              _formatQueueKey(queueKey)));
    }
    due.namespaceKey = &due.arena->namespaceKey();
    dueQueues.push_back(due);
  }
  std::sort(
      dueQueues.begin(),
      dueQueues.end(),
      [](const DueQueue& left, const DueQueue& right) {
        return std::tie(*left.namespaceKey, left.callQueue, *left.queueId) <
               std::tie(*right.namespaceKey, right.callQueue, *right.queueId);
      });

  for (const DueQueue& due : dueQueues) {
    if (spentAll()) {
      break;
    }
    const QueueKey queueKey{.jobId = *due.jobId, .queueId = *due.queueId};
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> queue =
        _getQueueByKey(queueKey);
    if (!queue.ok()) {
      ABSL_LOG(ERROR) << "promise ready index names a missing queue: "
                      << _formatQueueKey(queueKey);
      return absl::InternalError(
          absl::StrFormat(
              "promise ready index names missing queue=%s: %s",
              _formatQueueKey(queueKey),
              queue.status().message()));
    }
    std::vector<std::string> droppedIds;
    const absl::StatusOr<uint64_t> drops = _withQueueExpiryTracked(
        queueKey, queue->get(), [&queue, &left, &droppedIds, serverTimeUnixMicros] {
          return (*queue)->dropExpiredReady(
              serverTimeUnixMicros, left(), &droppedIds);
        });
    if (!drops.ok()) {
      return drops.status();
    }
    *spent += *drops;
    if (due.callQueue) {
      lastPromiseTickStats_.sweptCallMessageCount += *drops;
      const absl::Status callDropStatus =
          _applyPromiseCallDrops(due.arena, droppedIds);
      if (!callDropStatus.ok()) {
        return callDropStatus;
      }
    } else {
      lastPromiseTickStats_.sweptTaskMessageCount += *drops;
      const absl::Status taskDropStatus =
          _applyPromiseTaskDrops(due.arena, droppedIds);
      if (!taskDropStatus.ok()) {
        return taskDropStatus;
      }
    }
  }
  return absl::OkStatus();
}

// The sweep as it was before the ready owner set, unchanged: the oracle's.
absl::Status DeterministicMultiQueue::_sweepExpiredReadyDeliveriesByFullScan(
    const uint64_t budget,
    const int64_t serverTimeUnixMicros,
    uint64_t* const spent) {
  if (serverTimeUnixMicros <= 0) {
    return absl::OkStatus();
  }
  const auto left = [&]() -> uint64_t {
    return budget == 0 ? 0 : budget - *spent;
  };
  const auto spentAll = [&]() { return budget != 0 && *spent >= budget; };
  for (auto& [namespaceKey, arena] : promiseArenasByNamespace_) {
    if (spentAll()) {
      break;
    }
    const absl::StatusOr<std::shared_ptr<DeterministicQueue>> taskQueue =
        _getPromiseTaskQueue(arena);
    if (!taskQueue.ok()) {
      return taskQueue.status();
    }
    std::vector<std::string> droppedTaskIds;
    const absl::StatusOr<uint64_t> taskDrops = (*taskQueue)->dropExpiredReady(
        serverTimeUnixMicros, left(), &droppedTaskIds);
    if (!taskDrops.ok()) {
      return taskDrops.status();
    }
    *spent += *taskDrops;
    const absl::Status taskDropStatus =
        _applyPromiseTaskDrops(&arena, droppedTaskIds);
    if (!taskDropStatus.ok()) {
      return taskDropStatus;
    }
    // The arena's call queues, one per SERVICE port, by queue id.
    std::set<std::string> callQueueIds;
    for (const auto& [callLink, record] : arena.callLinksByName()) {
      callQueueIds.insert(
          PromiseArena::callQueueIdFor(namespaceKey, record.servicePort));
    }
    for (const std::string& callQueueId : callQueueIds) {
      if (spentAll()) {
        break;
      }
      const absl::StatusOr<std::shared_ptr<DeterministicQueue>> callQueue =
          _getQueueByKey(
              QueueKey{.jobId = namespaceKey.jobId, .queueId = callQueueId});
      if (!callQueue.ok()) {
        return absl::InternalError(
            absl::StrFormat(
                "promise namespace job_id=%s namespace_id=%s: call queue %s "
                "is missing: %s",
                namespaceKey.jobId,
                namespaceKey.namespaceId,
                callQueueId,
                callQueue.status().message()));
      }
      std::vector<std::string> droppedCallIds;
      const absl::StatusOr<uint64_t> callDrops = (*callQueue)->dropExpiredReady(
          serverTimeUnixMicros, left(), &droppedCallIds);
      if (!callDrops.ok()) {
        return callDrops.status();
      }
      *spent += *callDrops;
      const absl::Status callDropStatus =
          _applyPromiseCallDrops(&arena, droppedCallIds);
      if (!callDropStatus.ok()) {
        return callDropStatus;
      }
    }
  }
  return absl::OkStatus();
}

const PromiseArena* DeterministicMultiQueue::_findPromiseArenaByReservedQueue(
    const QueueKey& queueKey) const {
  const PromiseArena* const arena = _findPromiseArenaByTaskQueue(queueKey);
  if (arena != nullptr) {
    return arena;
  }
  return _findPromiseArenaByCallQueue(queueKey);
}

std::vector<std::string> DeterministicMultiQueue::takeChangedPromiseRootIds() {
  absl::InlinedVector<std::string, 8> rootIds;
  for (const std::string& rootId : changedRootIdsOfDeletedArenas_) {
    rootIds.push_back(rootId);
  }
  changedRootIdsOfDeletedArenas_.clear();
  lastChangedRootArenaVisitCount_ = 0;
  // Only the arenas flagged by this entry (Promise state design §4, §7). A
  // flagged namespace deleted in the same entry is gone from the map; its
  // roots are already in changedRootIdsOfDeletedArenas_.
  for (const PromiseNamespaceKey& namespaceKey :
       changedArenaSink_->namespaceKeys) {
    const auto arenaIt = promiseArenasByNamespace_.find(namespaceKey);
    if (arenaIt == promiseArenasByNamespace_.end()) {
      continue;
    }
    ++lastChangedRootArenaVisitCount_;
    for (std::string& rootId : arenaIt->second.takeChangedRootIds()) {
      rootIds.push_back(std::move(rootId));
    }
  }
  changedArenaSink_->namespaceKeys.clear();
  // The result is replicated in MultiQueueResult: sorted and unique.
  std::sort(rootIds.begin(), rootIds.end());
  rootIds.erase(std::unique(rootIds.begin(), rootIds.end()), rootIds.end());
  return std::vector<std::string>(
      std::make_move_iterator(rootIds.begin()),
      std::make_move_iterator(rootIds.end()));
}

uint64_t DeterministicMultiQueue::lastChangedRootArenaVisitCount() const {
  return lastChangedRootArenaVisitCount_;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
