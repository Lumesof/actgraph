#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"

#include <memory>
#include <mutex>
#include <optional>
#include <set>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/message.h>
#include <google/protobuf/unknown_field_set.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §8 item 7: field 5 of CreatePromiseNamespace is a
// removed field. An entry written before the removal that sets it cannot be
// honoured, so every replica refuses it from the parsed unknown field set, as
// restore refuses a snapshot whose removed field 9 holds state.
constexpr int kRemovedCreateNamespaceFieldNumber = 5;

bool setsRemovedCreateNamespaceField(
    const MultiQueueCreatePromiseNamespaceCommand& command) {
  const google::protobuf::UnknownFieldSet& unknownFields =
      command.GetReflection()->GetUnknownFields(command);
  for (int i = 0; i < unknownFields.field_count(); ++i) {
    const google::protobuf::UnknownField& field = unknownFields.field(i);
    if (field.number() == kRemovedCreateNamespaceFieldNumber &&
        (field.type() != google::protobuf::UnknownField::TYPE_VARINT ||
         field.varint() != 0)) {
      return true;
    }
  }
  return false;
}

MultiQueueResult::Code mapStatusCodeToResultCode(const absl::StatusCode code) {
  switch (code) {
    case absl::StatusCode::kOk:
      return MultiQueueResult::OK;
    case absl::StatusCode::kInvalidArgument:
      return MultiQueueResult::INVALID_ARGUMENT;
    case absl::StatusCode::kNotFound:
      return MultiQueueResult::NOT_FOUND;
    case absl::StatusCode::kAlreadyExists:
      return MultiQueueResult::ALREADY_EXISTS;
    case absl::StatusCode::kFailedPrecondition:
      return MultiQueueResult::FAILED_PRECONDITION;
    case absl::StatusCode::kDeadlineExceeded:
      return MultiQueueResult::DEADLINE_EXCEEDED;
    case absl::StatusCode::kResourceExhausted:
      return MultiQueueResult::RESOURCE_EXHAUSTED;
    case absl::StatusCode::kUnavailable:
      return MultiQueueResult::UNAVAILABLE;
    default:
      return MultiQueueResult::INTERNAL;
  }
}

MultiQueueResult::Code mapValidationCodeToResultCode(
    const MultiQueueScatterGatherValidationCode validationCode) {
  switch (validationCode) {
    case MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH:
      return MultiQueueResult::INVALID_ARGUMENT;
    case MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING:
      return MultiQueueResult::FAILED_PRECONDITION;
    case MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_INVALID_GATHERER_CHILD_TICKET:
      return MultiQueueResult::NOT_FOUND;
    case MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED:
      return MultiQueueResult::INTERNAL;
    default:
      return MultiQueueResult::INTERNAL;
  }
}

void setStatusResult(MultiQueueResult* result, const absl::Status& status) {
  result->set_code(mapStatusCodeToResultCode(status.code()));
  if (status.ok()) {
    result->set_message("ok");
    return;
  }
  result->set_message(std::string(status.message()));
}

void setValidationResult(
    MultiQueueResult* result,
    const MultiQueueScatterGatherValidationCode validationCode,
    const std::string& message) {
  result->set_validation_code(validationCode);
  result->set_code(mapValidationCodeToResultCode(validationCode));
  result->set_message(message);
}

QueueMessage toProtoMessage(const DeterministicQueue::Message& message) {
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

DeterministicQueue::Message fromProtoMessage(const QueueMessage& protoMessage) {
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

void addImpactedQueue(
    MultiQueueResult* result,
    const DeterministicMultiQueue::QueueKey& queueKey,
    std::set<std::string>* seenQueueTokens,
    const DeterministicMultiQueue* multiQueue = nullptr,
    const bool queueDeleted = false) {
  if (result == nullptr || seenQueueTokens == nullptr) {
    return;
  }
  const std::string token = queueKey.jobId + "/" + queueKey.queueId;
  if (!seenQueueTokens->insert(token).second) {
    return;
  }
  MultiQueueImpactedQueue* impactedQueue = result->add_impacted_queues();
  impactedQueue->mutable_queue_key()->set_job_id(queueKey.jobId);
  impactedQueue->mutable_queue_key()->set_queue_id(queueKey.queueId);
  impactedQueue->set_queue_deleted(queueDeleted);
  if (queueDeleted || multiQueue == nullptr) {
    return;
  }
  const absl::StatusOr<DeterministicMultiQueue::QueueStats> queueStats =
      multiQueue->getQueueStats(queueKey.jobId, queueKey.queueId);
  if (!queueStats.ok()) {
    return;
  }
  impactedQueue->mutable_queue_stats()->set_ready_count(queueStats->readyCount);
  impactedQueue->mutable_queue_stats()->set_pending_count(queueStats->pendingCount);
  impactedQueue->mutable_queue_stats()->set_total_tracked_count(
      queueStats->totalTrackedCount);
  impactedQueue->mutable_queue_stats()->set_expired_drop_count(
      queueStats->expiredDropCount);
  impactedQueue->mutable_queue_stats()->set_attempt_cap_drop_count(
      queueStats->attemptCapDropCount);
}

void addImpactedGathererDeliveryQueue(
    MultiQueueResult* result,
    const DeterministicMultiQueue::GathererKey& gathererKey,
    std::set<std::string>* seenQueueTokens,
    const DeterministicMultiQueue* multiQueue) {
  if (result == nullptr || seenQueueTokens == nullptr || multiQueue == nullptr) {
    return;
  }
  addImpactedQueue(
      result,
      DeterministicMultiQueue::QueueKey{
          .jobId = gathererKey.jobId,
          .queueId = DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
              gathererKey),
      },
      seenQueueTokens,
      multiQueue);
}

absl::StatusOr<DeterministicMultiQueue::GathererKey> parseGathererKeyFromLinkRef(
    const absl::string_view gathererLinkRef) {
  if (gathererLinkRef.empty()) {
    return absl::InvalidArgumentError("gatherer_link_ref must be non-empty");
  }
  const size_t slashPos = gathererLinkRef.find('/');
  if (slashPos == absl::string_view::npos || slashPos == 0 ||
      slashPos == gathererLinkRef.size() - 1) {
    return absl::InvalidArgumentError(
        "gatherer_link_ref must have format <job_id>/<gatherer_id>");
  }
  const absl::string_view jobId = gathererLinkRef.substr(0, slashPos);
  const absl::string_view gathererId = gathererLinkRef.substr(slashPos + 1);
  const absl::Status jobStatus = validateUuidField("gatherer_link_ref.job_id", jobId);
  if (!jobStatus.ok()) {
    return jobStatus;
  }
  const absl::Status gathererStatus =
      validateUuidField("gatherer_link_ref.gatherer_id", gathererId);
  if (!gathererStatus.ok()) {
    return gathererStatus;
  }
  return DeterministicMultiQueue::GathererKey{
      .jobId = std::string(jobId),
      .gathererId = std::string(gathererId),
  };
}

absl::StatusOr<DeterministicMultiQueue::ConnectionType> fromProtoConnectionType(
    const MultiQueueConnectionType connectionType) {
  switch (connectionType) {
    case MultiQueueConnectionType::PRODUCER:
      return DeterministicMultiQueue::ConnectionType::kProducer;
    case MultiQueueConnectionType::CONSUMER:
      return DeterministicMultiQueue::ConnectionType::kConsumer;
    case MultiQueueConnectionType::SCATTERER:
      return DeterministicMultiQueue::ConnectionType::kScatterer;
    case MultiQueueConnectionType::KV:
      return DeterministicMultiQueue::ConnectionType::kKv;
    case MultiQueueConnectionType::MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED:
      return absl::InvalidArgumentError(
          "connection_type must be PRODUCER, CONSUMER, SCATTERER, or KV");
    default:
      return absl::InvalidArgumentError("unknown connection_type value");
  }
}

absl::StatusOr<DeterministicMultiQueue::QueueKind> fromProtoQueueKind(
    const MultiQueueQueueKind queueKind) {
  switch (queueKind) {
    case MultiQueueQueueKind::MULTI_QUEUE_QUEUE_KIND_UNSPECIFIED:
    case MultiQueueQueueKind::DETERMINISTIC:
      return DeterministicMultiQueue::QueueKind::kDeterministic;
    default:
      return absl::InvalidArgumentError("unknown queue_kind value");
  }
}

PromiseLimits fromProtoPromiseLimits(const MultiQueuePromiseLimits& limits) {
  return PromiseLimits{
      .maxLiveRootsPerNamespace = limits.max_live_roots_per_namespace(),
      .maxInlineOutcomeBytes = limits.max_inline_outcome_bytes(),
      .maxOutstandingTasksPerNamespace =
          limits.max_outstanding_tasks_per_namespace(),
      .maintenanceBudgetPerTick = limits.maintenance_budget_per_tick(),
      .maxOutstandingCallsPerNamespace =
          limits.max_outstanding_calls_per_namespace(),
  };
}

MultiQueuePromiseNodeState toProtoPromiseNodeState(
    const PromiseNodeState state) {
  switch (state) {
    case PromiseNodeState::kPending:
      return MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_PENDING;
    case PromiseNodeState::kFulfilledValue:
      return MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE;
    case PromiseNodeState::kFulfilledError:
      return MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR;
    case PromiseNodeState::kCancelled:
      return MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED;
  }
  return MultiQueuePromiseNodeState::MULTI_QUEUE_PROMISE_NODE_STATE_UNSPECIFIED;
}

// Sets the code and, on success, the Promise result fields.
void setPromiseResult(
    MultiQueueResult* result,
    const absl::StatusOr<PromiseResultData>& promiseResult) {
  if (!promiseResult.ok()) {
    setStatusResult(result, promiseResult.status());
    return;
  }
  setStatusResult(result, absl::OkStatus());
  MultiQueuePromiseResult* promise = result->mutable_promise();
  promise->set_root_id(promiseResult->rootId);
  promise->set_replayed(promiseResult->replayed);
  promise->set_obsolete(promiseResult->obsolete);
  promise->set_accepted(promiseResult->accepted);
  if (promiseResult->nodeState.has_value()) {
    promise->set_node_state(toProtoPromiseNodeState(*promiseResult->nodeState));
  }
  promise->set_delivery_epoch(promiseResult->deliveryEpoch);
  promise->set_cancelled(promiseResult->cancelled);
  promise->set_ready(promiseResult->ready);
  if (promiseResult->outcome.has_value()) {
    *promise->mutable_outcome() = *promiseResult->outcome;
  }
  promise->set_reclaimed_root_count(promiseResult->reclaimedRootCount);
  if (promiseResult->deadlineUnixMicros.has_value()) {
    promise->set_deadline_unix_micros(*promiseResult->deadlineUnixMicros);
  }
}

// Reports the namespace task queue of a connection as impacted, so waiters
// on that queue see deliveries a Promise command enqueued.
void addImpactedPromiseTaskQueue(
    MultiQueueResult* result,
    const DeterministicMultiQueue& multiQueue,
    const std::string& connectionId) {
  if (result->code() != MultiQueueResult::OK) {
    return;
  }
  const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
      multiQueue.resolvePromiseTaskQueueKey(connectionId);
  if (!queueKey.ok()) {
    return;
  }
  std::set<std::string> seenQueueTokens;
  addImpactedQueue(result, *queueKey, &seenQueueTokens, &multiQueue);
}

// Multi-queue design §12 item 6: the answer to every entry the mutation
// fence rejects. The substrate carries it as MUTATION_FENCED (substrate
// design §8).
absl::Status mutationFencedStatus() {
  return absl::UnavailableError(kMutationFencedMessage);
}

absl::Status validateMutationFenceCommand(
    const MultiQueueMutationFenceCommand& command) {
  if (command.hibernation_id().empty()) {
    return absl::InvalidArgumentError(
        "mutation fence hibernation_id is empty");
  }
  if (command.generation() == 0) {
    return absl::InvalidArgumentError("mutation fence generation is zero");
  }
  if (command.mode() != MultiQueueMutationFenceCommand::SET &&
      command.mode() != MultiQueueMutationFenceCommand::CLEAR) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "mutation fence mode %d is neither SET nor CLEAR",
            static_cast<int>(command.mode())));
  }
  return absl::OkStatus();
}

// Multi-queue design §8 rule 1 for one snapshot fence pair: an empty
// hibernation_id or a generation of 0 is rejected.
absl::Status validateSnapshotFencePair(
    const absl::string_view fieldName,
    const MultiQueueFencePair& pair) {
  if (pair.hibernation_id().empty()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("snapshot %s hibernation_id is empty", fieldName));
  }
  if (pair.generation() == 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat("snapshot %s generation is zero", fieldName));
  }
  return absl::OkStatus();
}

// Declared KV stores: the outcome's status becomes the code, and its KV
// result the `kv` field.
void setKvResult(MultiQueueResult* result, const KvOutcome& outcome) {
  setStatusResult(result, outcome.status);
  *result->mutable_kv() = outcome.result;
}

}  // namespace

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
DeterministicMultiQueueStateMachine::apply(
    const google::protobuf::Message& command,
    const int64_t entryLogIndex) {
  std::lock_guard<std::mutex> lock(mutex_);
  if (entryLogIndex < 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat("apply log index %d is negative", entryLogIndex));
  }
  const uint64_t logIndex = static_cast<uint64_t>(entryLogIndex);
  // The mutation fence (multi-queue design §11.1), before any multi-queue
  // call. A command of the wrong type falls through to _apply's error.
  if (const auto* typedCommand =
          dynamic_cast<const MultiQueueCommand*>(&command);
      typedCommand != nullptr) {
    if (typedCommand->has_mutation_fence()) {
      return _applyMutationFence(typedCommand->mutation_fence());
    }
    // A KV read barrier changes nothing, so the fence does not refuse it:
    // KV reads stay available while a hibernation fence is set.
    if (typedCommand->has_read_barrier()) {
      auto barrierResult = std::make_unique<MultiQueueResult>();
      setStatusResult(barrierResult.get(), absl::OkStatus());
      return barrierResult;
    }
    if (fence_.has_value()) {
      auto fencedResult = std::make_unique<MultiQueueResult>();
      setStatusResult(fencedResult.get(), mutationFencedStatus());
      return fencedResult;
    }
  }
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
      _apply(command, logIndex);
  // Taken after every entry, failed ones included, so no root carries over
  // into the next entry's result.
  const std::vector<std::string> changedRootIds =
      multiQueue_.takeChangedPromiseRootIds();
  if (result.ok()) {
    auto* typedResult = static_cast<MultiQueueResult*>(result->get());
    for (const std::string& rootId : changedRootIds) {
      typedResult->add_changed_promise_root_ids(rootId);
    }
  }
  return result;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
DeterministicMultiQueueStateMachine::_apply(
    const google::protobuf::Message& command,
    const uint64_t logIndex) {
  const auto* typedCommand = dynamic_cast<const MultiQueueCommand*>(&command);
  if (typedCommand == nullptr) {
    return absl::InvalidArgumentError(
        "DeterministicMultiQueueStateMachine expected MultiQueueCommand");
  }

  auto result = std::make_unique<MultiQueueResult>();
  result->set_code(MultiQueueResult::CODE_UNSPECIFIED);
  switch (typedCommand->operation_case()) {
    case MultiQueueCommand::kCreateQueue: {
      const DeterministicMultiQueue::QueueKey queueKey{
          .jobId = typedCommand->create_queue().queue_key().job_id(),
          .queueId = typedCommand->create_queue().queue_key().queue_id(),
      };
      const auto queueKind =
          fromProtoQueueKind(typedCommand->create_queue().queue_kind());
      if (!queueKind.ok()) {
        setStatusResult(result.get(), queueKind.status());
        break;
      }
      setStatusResult(
          result.get(),
          multiQueue_.createQueue(
              typedCommand->create_queue().queue_key().job_id(),
              typedCommand->create_queue().queue_key().queue_id(),
              typedCommand->create_queue().pending_ack_max_duration_millis(),
              *queueKind));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        addImpactedQueue(result.get(), queueKey, &seenQueueTokens, &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kCreateJobId: {
      setStatusResult(
          result.get(),
          multiQueue_.createJobId(
              typedCommand->create_job_id().job_id(),
              typedCommand->create_job_id().connection_id_key()));
      break;
    }
    case MultiQueueCommand::kDeleteJobId: {
      setStatusResult(
          result.get(),
          folly::coro::blockingWait(multiQueue_.co_deleteJobId(
              typedCommand->delete_job_id().job_id(),
              typedCommand->delete_job_id().cascade())));
      break;
    }
    case MultiQueueCommand::kCreateNodeId: {
      setStatusResult(
          result.get(),
          multiQueue_.createNodeId(
              typedCommand->create_node_id().node_id(),
              typedCommand->create_node_id().job_id()));
      break;
    }
    case MultiQueueCommand::kDeleteNodeId: {
      setStatusResult(
          result.get(),
          folly::coro::blockingWait(multiQueue_.co_deleteNodeId(
              typedCommand->delete_node_id().node_id(),
              typedCommand->delete_node_id().cascade())));
      break;
    }
    case MultiQueueCommand::kDeleteQueue: {
      const DeterministicMultiQueue::QueueKey queueKey{
          .jobId = typedCommand->delete_queue().queue_key().job_id(),
          .queueId = typedCommand->delete_queue().queue_key().queue_id(),
      };
      setStatusResult(
          result.get(),
          multiQueue_.deleteQueue(
              typedCommand->delete_queue().queue_key().job_id(),
              typedCommand->delete_queue().queue_key().queue_id()));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        addImpactedQueue(
            result.get(), queueKey, &seenQueueTokens, &multiQueue_, true);
      }
      break;
    }
    case MultiQueueCommand::kIsQueueEmpty: {
      const auto empty = multiQueue_.isQueueEmpty(
          typedCommand->is_queue_empty().queue_key().job_id(),
          typedCommand->is_queue_empty().queue_key().queue_id());
      if (!empty.ok()) {
        setStatusResult(result.get(), empty.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        result->set_queue_empty(*empty);
      }
      break;
    }
    case MultiQueueCommand::kGetQueueStats: {
      const auto stats = multiQueue_.getQueueStats(
          typedCommand->get_queue_stats().queue_key().job_id(),
          typedCommand->get_queue_stats().queue_key().queue_id());
      if (!stats.ok()) {
        setStatusResult(result.get(), stats.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        result->mutable_queue_stats()->set_ready_count(stats->readyCount);
        result->mutable_queue_stats()->set_pending_count(stats->pendingCount);
        result->mutable_queue_stats()->set_total_tracked_count(
            stats->totalTrackedCount);
        result->mutable_queue_stats()->set_expired_drop_count(
            stats->expiredDropCount);
        result->mutable_queue_stats()->set_attempt_cap_drop_count(
            stats->attemptCapDropCount);
      }
      break;
    }
    case MultiQueueCommand::kCreateConnection: {
      const auto connectionType = fromProtoConnectionType(
          typedCommand->create_connection().connection_type());
      if (!connectionType.ok()) {
        setStatusResult(result.get(), connectionType.status());
        break;
      }
      const bool hasQueueTarget =
          !typedCommand->create_connection().queue_key().job_id().empty() &&
          !typedCommand->create_connection().queue_key().queue_id().empty();
      const bool hasGathererSubportTarget =
          !typedCommand->create_connection().gatherer_subport_ref().empty();
      const bool hasScattererTarget =
          typedCommand->create_connection().has_scatterer_key() &&
          !typedCommand->create_connection().scatterer_key().job_id().empty() &&
          !typedCommand->create_connection().scatterer_key().scatterer_id().empty();
      // Declared KV stores: a KV binding names its KV and has no other target
      // (and no max_concurrency); no other type names a KV.
      const bool hasKvTarget =
          !typedCommand->create_connection().kv_name().empty() ||
          !typedCommand->create_connection().kv_job_id().empty();
      if (*connectionType == DeterministicMultiQueue::ConnectionType::kKv ||
          hasKvTarget) {
        if (*connectionType != DeterministicMultiQueue::ConnectionType::kKv ||
            !hasKvTarget || hasQueueTarget || hasGathererSubportTarget ||
            hasScattererTarget ||
            typedCommand->create_connection().max_concurrency() != 0) {
          setStatusResult(
              result.get(),
              absl::InvalidArgumentError(
                  "create_connection sets kv_name and kv_job_id exactly on a "
                  "KV binding, "
                  "which has no other target and no max_concurrency"));
          break;
        }
        setStatusResult(
            result.get(),
            multiQueue_.createKvConnection(
                typedCommand->create_connection().connection_id(),
                typedCommand->create_connection().kv_job_id(),
                typedCommand->create_connection().node_id(),
                typedCommand->create_connection().kv_name()));
        break;
      }
      const int targetCount =
          static_cast<int>(hasQueueTarget) +
          static_cast<int>(hasGathererSubportTarget) +
          static_cast<int>(hasScattererTarget);
      if (targetCount != 1) {
        setStatusResult(
            result.get(),
            absl::InvalidArgumentError(
                "create_connection must set exactly one target: queue_key, gatherer_subport_ref, or scatterer_key"));
        break;
      }
      if (hasQueueTarget) {
        setStatusResult(
            result.get(),
            multiQueue_.createConnection(
                typedCommand->create_connection().connection_id(),
                typedCommand->create_connection().node_id(),
                typedCommand->create_connection().queue_key().job_id(),
                typedCommand->create_connection().queue_key().queue_id(),
                *connectionType,
                typedCommand->create_connection().max_concurrency()));
        break;
      }
      // Only a queue binding carries a consumer's max_concurrency (multi-queue
      // design §6.4).
      if (typedCommand->create_connection().max_concurrency() != 0) {
        setStatusResult(
            result.get(),
            absl::InvalidArgumentError(
                "create_connection max_concurrency is set only on a queue_key "
                "consumer binding"));
        break;
      }
      if (hasScattererTarget) {
        setStatusResult(
            result.get(),
            multiQueue_.createScattererConnection(
                typedCommand->create_connection().connection_id(),
                typedCommand->create_connection().node_id(),
                DeterministicMultiQueue::ScattererKey{
                    .jobId = typedCommand->create_connection().scatterer_key().job_id(),
                    .scattererId =
                        typedCommand->create_connection().scatterer_key().scatterer_id(),
                }));
        if (result->code() == MultiQueueResult::OK) {
          const auto bindings = multiQueue_.getScattererQueueBindingsForConnection(
              typedCommand->create_connection().connection_id());
          if (!bindings.ok()) {
            setStatusResult(result.get(), bindings.status());
            break;
          }
          for (const auto& [subportName, queueKey] : *bindings) {
            MultiQueueScattererQueueBinding* binding =
                result->add_scatterer_queue_bindings();
            binding->set_subport_name(subportName);
            binding->mutable_queue_key()->set_job_id(queueKey.jobId);
            binding->mutable_queue_key()->set_queue_id(queueKey.queueId);
          }
        }
        break;
      }
      setStatusResult(
          result.get(),
          multiQueue_.createGathererSubportConnection(
              typedCommand->create_connection().connection_id(),
              typedCommand->create_connection().node_id(),
              typedCommand->create_connection().gatherer_subport_ref(),
              *connectionType));
      break;
    }
    case MultiQueueCommand::kDeleteConnection: {
      setStatusResult(
          result.get(),
          multiQueue_.deleteConnection(
              typedCommand->delete_connection().connection_id()));
      break;
    }
    case MultiQueueCommand::kEnqueue: {
      const std::string connectionId = typedCommand->enqueue().connection_id();
      setStatusResult(
          result.get(),
          multiQueue_.enqueue(
              connectionId,
              fromProtoMessage(typedCommand->enqueue().message())));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(connectionId);
        if (queueKey.ok()) {
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
          const absl::StatusOr<DeterministicMultiQueue::GathererSubportRef>
              gathererSubportFromQueueId =
                  DeterministicMultiQueue::parseGathererSubportRef(
                      queueKey->queueId);
          if (gathererSubportFromQueueId.ok()) {
            const absl::StatusOr<DeterministicMultiQueue::GathererKey> gathererKey =
                parseGathererKeyFromLinkRef(gathererSubportFromQueueId->gathererLinkRef);
            if (gathererKey.ok()) {
              addImpactedGathererDeliveryQueue(
                  result.get(),
                  *gathererKey,
                  &seenQueueTokens,
                  &multiQueue_);
            }
          }
        }
        const absl::StatusOr<std::optional<DeterministicMultiQueue::GathererSubportRef>>
            gathererSubportRef =
                multiQueue_.resolveConnectionGathererSubportRef(connectionId);
        if (gathererSubportRef.ok() && gathererSubportRef->has_value()) {
          const absl::StatusOr<DeterministicMultiQueue::GathererKey> gathererKey =
              parseGathererKeyFromLinkRef(gathererSubportRef->value().gathererLinkRef);
          if (gathererKey.ok()) {
            addImpactedGathererDeliveryQueue(
                result.get(),
                *gathererKey,
                &seenQueueTokens,
                &multiQueue_);
          }
        }
      }
      break;
    }
    case MultiQueueCommand::kEnqueueThenDequeueToConsumer: {
      const auto dequeued = multiQueue_.enqueueThenDequeueToConsumer(
          typedCommand->enqueue_then_dequeue_to_consumer()
              .enqueue_connection_id(),
          typedCommand->enqueue_then_dequeue_to_consumer()
              .dequeue_connection_id(),
          fromProtoMessage(
              typedCommand->enqueue_then_dequeue_to_consumer().message()),
          typedCommand->enqueue_then_dequeue_to_consumer()
              .server_time_unix_micros(),
          typedCommand->enqueue_then_dequeue_to_consumer()
              .max_delivery_attempts());
      if (!dequeued.ok()) {
        setStatusResult(result.get(), dequeued.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        *result->mutable_dequeued_message() = toProtoMessage(*dequeued);
      }
      // Report the queue even on failure: a NotFound dequeue may have
      // dropped expired messages.
      std::set<std::string> seenQueueTokens;
      const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
          multiQueue_.resolveConnectionQueueKey(
              typedCommand->enqueue_then_dequeue_to_consumer()
                  .dequeue_connection_id());
      if (queueKey.ok()) {
        addImpactedQueue(
            result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kDequeue: {
      const auto dequeued = multiQueue_.dequeue(
          typedCommand->dequeue().connection_id(),
          typedCommand->dequeue().server_time_unix_micros(),
          typedCommand->dequeue().max_delivery_attempts());
      if (!dequeued.ok()) {
        setStatusResult(result.get(), dequeued.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        *result->mutable_dequeued_message() = toProtoMessage(*dequeued);
      }
      // Report the queue even on failure: a NotFound dequeue may have
      // dropped expired messages.
      std::set<std::string> seenQueueTokens;
      const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
          multiQueue_.resolveConnectionQueueKey(
              typedCommand->dequeue().connection_id());
      if (queueKey.ok()) {
        addImpactedQueue(
            result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kAck: {
      const std::string connectionId = typedCommand->ack().connection_id();
      setStatusResult(
          result.get(),
          multiQueue_.ack(
              connectionId,
              typedCommand->ack().message_id()));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(connectionId);
        if (queueKey.ok()) {
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      break;
    }
    case MultiQueueCommand::kExtendAck: {
      const std::string connectionId =
          typedCommand->extend_ack().connection_id();
      setStatusResult(
          result.get(),
          multiQueue_.extendAck(
              connectionId,
              typedCommand->extend_ack().message_id(),
              typedCommand->extend_ack().server_time_unix_micros()));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(connectionId);
        if (queueKey.ok()) {
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      break;
    }
    case MultiQueueCommand::kNack: {
      const std::string connectionId = typedCommand->nack().connection_id();
      setStatusResult(
          result.get(),
          multiQueue_.nack(
              connectionId,
              typedCommand->nack().message_id()));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(connectionId);
        if (queueKey.ok()) {
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      break;
    }
    case MultiQueueCommand::kNackAll: {
      const std::string connectionId = typedCommand->nack_all().connection_id();
      setStatusResult(
          result.get(),
          multiQueue_.nackAll(connectionId));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(connectionId);
        if (queueKey.ok()) {
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      break;
    }
    case MultiQueueCommand::kNackExpired: {
      const auto nackResult = folly::coro::blockingWait(multiQueue_.co_nackExpired(
          typedCommand->nack_expired().server_time_unix_micros()));
      if (!nackResult.ok()) {
        setStatusResult(result.get(), nackResult.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        result->set_expired_nack_count(*nackResult);
      }
      break;
    }
    case MultiQueueCommand::kLeaseGrace: {
      const absl::StatusOr<uint64_t> graced = multiQueue_.graceLeases(
          typedCommand->lease_grace().leader_start_unix_micros());
      if (!graced.ok()) {
        setStatusResult(result.get(), graced.status());
      } else {
        setStatusResult(result.get(), absl::OkStatus());
        result->set_lease_grace_count(*graced);
      }
      break;
    }
    case MultiQueueCommand::kTimeFenceTick: {
      lastFencedUnixMicros_.store(
          std::max(
              lastFencedUnixMicros_.load(std::memory_order_relaxed),
              typedCommand->time_fence_tick().fenced_unix_micros()),
          std::memory_order_release);
      setStatusResult(result.get(), absl::OkStatus());
      break;
    }
    case MultiQueueCommand::kCreateScatterer: {
      const MultiQueueCreateScattererCommand& createScatterer =
          typedCommand->create_scatterer();
      std::vector<DeterministicMultiQueue::ScatterSubportBinding> bindings;
      bindings.reserve(createScatterer.subport_bindings_size());
      for (const MultiQueueScatterSubportBinding& binding :
           createScatterer.subport_bindings()) {
        bindings.push_back(
            DeterministicMultiQueue::ScatterSubportBinding{
                .subportName = binding.subport_name(),
                .childLinkRef = binding.child_link_ref(),
            });
      }
      setStatusResult(
          result.get(),
          multiQueue_.createScatterer(
              DeterministicMultiQueue::ScattererKey{
                  .jobId = createScatterer.scatterer_key().job_id(),
                  .scattererId = createScatterer.scatterer_key().scatterer_id(),
              },
              DeterministicMultiQueue::GathererKey{
                  .jobId = createScatterer.gatherer_key().job_id(),
                  .gathererId = createScatterer.gatherer_key().gatherer_id(),
              },
              bindings,
              createScatterer.default_timeout_millis()));
      break;
    }
    case MultiQueueCommand::kCreateGatherer: {
      const MultiQueueCreateGathererCommand& createGatherer =
          typedCommand->create_gatherer();
      std::vector<std::string> subportNames;
      subportNames.reserve(createGatherer.subport_names_size());
      for (const std::string& subportName : createGatherer.subport_names()) {
        subportNames.push_back(subportName);
      }
      setStatusResult(
          result.get(),
          multiQueue_.createGatherer(
              DeterministicMultiQueue::GathererKey{
                  .jobId = createGatherer.gatherer_key().job_id(),
                  .gathererId = createGatherer.gatherer_key().gatherer_id(),
              },
              subportNames,
              createGatherer.default_timeout_millis(),
              createGatherer.pending_ack_max_duration_millis()));
      break;
    }
    case MultiQueueCommand::kScatter: {
      const absl::StatusOr<DeterministicMultiQueue::ScattererKey> scattererKey =
          multiQueue_.resolveConnectionScattererKey(
              typedCommand->scatter().connection_id());
      if (!scattererKey.ok()) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
            std::string(scattererKey.status().message()));
        break;
      }

      std::vector<DeterministicMultiQueue::ScatterSubportMessage> subportMessages;
      subportMessages.reserve(typedCommand->scatter().subport_messages_size());
      for (const MultiQueueScatterSubportMessage& subportMessage :
           typedCommand->scatter().subport_messages()) {
        subportMessages.push_back(
            DeterministicMultiQueue::ScatterSubportMessage{
                .subportName = subportMessage.subport_name(),
                .message = fromProtoMessage(subportMessage.message()),
            });
      }
      const absl::Status scatterStatus = multiQueue_.scatter(
          typedCommand->scatter().connection_id(),
          subportMessages,
          fromProtoMessage(typedCommand->scatter().master_message_context()),
          typedCommand->scatter().timeout_millis_override(),
          typedCommand->scatter().server_time_unix_micros());
      if (scatterStatus.ok()) {
        setStatusResult(result.get(), absl::OkStatus());
        std::set<std::string> seenQueueTokens;
        const absl::StatusOr<std::vector<std::string>> childTargets =
            multiQueue_.listScattererChildTargetRefs(*scattererKey);
        if (childTargets.ok()) {
          for (const std::string& childTarget : *childTargets) {
            const absl::StatusOr<DeterministicMultiQueue::GathererSubportRef>
                gathererSubportRef =
                    DeterministicMultiQueue::parseGathererSubportRef(childTarget);
            if (gathererSubportRef.ok()) {
              const size_t slashPos = gathererSubportRef->gathererLinkRef.find('/');
              if (slashPos != std::string::npos && slashPos > 0 &&
                  slashPos + 1 < gathererSubportRef->gathererLinkRef.size()) {
                addImpactedGathererDeliveryQueue(
                    result.get(),
                    DeterministicMultiQueue::GathererKey{
                        .jobId =
                            gathererSubportRef->gathererLinkRef.substr(0, slashPos),
                        .gathererId = gathererSubportRef->gathererLinkRef.substr(
                            slashPos + 1),
                    },
                    &seenQueueTokens,
                    &multiQueue_);
              }
              continue;
            }

            const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKeyFromBinding =
                multiQueue_.resolveConnectionQueueKey(childTarget);
            if (queueKeyFromBinding.ok()) {
              addImpactedQueue(
                  result.get(),
                  *queueKeyFromBinding,
                  &seenQueueTokens,
                  &multiQueue_);
              continue;
            }

            if (validateUuidField("child_link_ref", childTarget).ok()) {
              addImpactedQueue(
                  result.get(),
                  DeterministicMultiQueue::QueueKey{
                      .jobId = (*scattererKey).jobId,
                      .queueId = childTarget,
                  },
                  &seenQueueTokens,
                  &multiQueue_);
            }
          }
        }
        break;
      }
      if (scatterStatus.code() == absl::StatusCode::kInvalidArgument) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH,
            std::string(scatterStatus.message()));
      } else if (scatterStatus.code() == absl::StatusCode::kFailedPrecondition) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
            std::string(scatterStatus.message()));
      } else if (scatterStatus.code() == absl::StatusCode::kNotFound) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_INVALID_GATHERER_CHILD_TICKET,
            std::string(scatterStatus.message()));
      } else {
        setStatusResult(result.get(), scatterStatus);
      }
      break;
    }
    case MultiQueueCommand::kScatterThenDequeueToConsumers: {
      const MultiQueueScatterThenDequeueToConsumersCommand& command =
          typedCommand->scatter_then_dequeue_to_consumers();
      const absl::StatusOr<DeterministicMultiQueue::ScattererKey> scattererKey =
          multiQueue_.resolveConnectionScattererKey(command.connection_id());
      if (!scattererKey.ok()) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
            std::string(scattererKey.status().message()));
        break;
      }

      std::vector<DeterministicMultiQueue::ScatterSubportMessage> subportMessages;
      subportMessages.reserve(command.subport_messages_size());
      for (const MultiQueueScatterSubportMessage& subportMessage :
           command.subport_messages()) {
        subportMessages.push_back(
            DeterministicMultiQueue::ScatterSubportMessage{
                .subportName = subportMessage.subport_name(),
                .message = fromProtoMessage(subportMessage.message()),
            });
      }
      std::vector<std::string> dequeueConnectionIds;
      dequeueConnectionIds.reserve(command.dequeue_connection_ids_size());
      for (const std::string& dequeueConnectionId :
           command.dequeue_connection_ids()) {
        dequeueConnectionIds.push_back(dequeueConnectionId);
      }

      const absl::StatusOr<
          std::vector<DeterministicMultiQueue::MergedDequeuedMessage>>
          mergedDequeued = multiQueue_.scatterThenDequeueToConsumers(
              command.connection_id(),
              subportMessages,
              fromProtoMessage(command.master_message_context()),
              command.timeout_millis_override(),
              command.server_time_unix_micros(),
              dequeueConnectionIds,
              command.max_delivery_attempts());
      if (!mergedDequeued.ok()) {
        const absl::Status& status = mergedDequeued.status();
        if (status.code() == absl::StatusCode::kInvalidArgument) {
          setValidationResult(
              result.get(),
              MultiQueueScatterGatherValidationCode::
                  MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH,
              std::string(status.message()));
        } else if (status.code() == absl::StatusCode::kFailedPrecondition) {
          setValidationResult(
              result.get(),
              MultiQueueScatterGatherValidationCode::
                  MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
              std::string(status.message()));
        } else if (status.code() == absl::StatusCode::kNotFound) {
          setValidationResult(
              result.get(),
              MultiQueueScatterGatherValidationCode::
                  MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_INVALID_GATHERER_CHILD_TICKET,
              std::string(status.message()));
        } else {
          setStatusResult(result.get(), status);
        }
        break;
      }

      setStatusResult(result.get(), absl::OkStatus());
      std::set<std::string> seenQueueTokens;
      const absl::StatusOr<std::vector<std::string>> childTargets =
          multiQueue_.listScattererChildTargetRefs(*scattererKey);
      if (childTargets.ok()) {
        for (const std::string& childTarget : *childTargets) {
          const absl::StatusOr<DeterministicMultiQueue::GathererSubportRef>
              gathererSubportRef =
                  DeterministicMultiQueue::parseGathererSubportRef(childTarget);
          if (gathererSubportRef.ok()) {
            const size_t slashPos = gathererSubportRef->gathererLinkRef.find('/');
            if (slashPos != std::string::npos && slashPos > 0 &&
                slashPos + 1 < gathererSubportRef->gathererLinkRef.size()) {
              addImpactedGathererDeliveryQueue(
                  result.get(),
                  DeterministicMultiQueue::GathererKey{
                      .jobId =
                          gathererSubportRef->gathererLinkRef.substr(0, slashPos),
                      .gathererId = gathererSubportRef->gathererLinkRef.substr(
                          slashPos + 1),
                  },
                  &seenQueueTokens,
                  &multiQueue_);
            }
            continue;
          }

          const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKeyFromBinding =
              multiQueue_.resolveConnectionQueueKey(childTarget);
          if (queueKeyFromBinding.ok()) {
            addImpactedQueue(
                result.get(),
                *queueKeyFromBinding,
                &seenQueueTokens,
                &multiQueue_);
            continue;
          }
          if (validateUuidField("child_link_ref", childTarget).ok()) {
            addImpactedQueue(
                result.get(),
                DeterministicMultiQueue::QueueKey{
                    .jobId = (*scattererKey).jobId,
                    .queueId = childTarget,
                },
                &seenQueueTokens,
                &multiQueue_);
          }
        }
      }
      for (const std::string& dequeueConnectionId : dequeueConnectionIds) {
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> dequeueQueueKey =
            multiQueue_.resolveConnectionQueueKey(dequeueConnectionId);
        if (dequeueQueueKey.ok()) {
          addImpactedQueue(
              result.get(), *dequeueQueueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      for (const DeterministicMultiQueue::MergedDequeuedMessage& mergedMessage :
           *mergedDequeued) {
        MultiQueueMergedDequeuedMessage* resultMessage =
            result->add_merged_dequeued_messages();
        resultMessage->set_connection_id(mergedMessage.connectionId);
        *resultMessage->mutable_message() = toProtoMessage(mergedMessage.message);
      }
      break;
    }
    case MultiQueueCommand::kGather: {
      const std::string connectionId = typedCommand->gather().connection_id();
      const absl::StatusOr<DeterministicMultiQueue::GathererKey> gathererKey =
          multiQueue_.resolveGathererKeyForDeliveryConnectionId(connectionId);
      if (!gathererKey.ok()) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
            std::string(gathererKey.status().message()));
        break;
      }

      const absl::StatusOr<DeterministicMultiQueue::GatherDelivery> delivery =
          multiQueue_.gather(
              connectionId,
              typedCommand->gather().server_time_unix_micros(),
              typedCommand->gather().max_delivery_attempts());
      if (!delivery.ok()) {
        if (delivery.status().code() == absl::StatusCode::kFailedPrecondition) {
          setValidationResult(
              result.get(),
              MultiQueueScatterGatherValidationCode::
                  MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
              std::string(delivery.status().message()));
        } else {
          setStatusResult(result.get(), delivery.status());
        }
        break;
      }

      setStatusResult(result.get(), absl::OkStatus());
      MultiQueueGatherDelivery* gatherDelivery = result->mutable_gather_delivery();
      *gatherDelivery->mutable_master_message_context() =
          toProtoMessage(delivery->masterMessageContext);
      gatherDelivery->set_gather_message_id(delivery->masterMessageContext.messageId);
      for (const auto& [subportName, message] : delivery->subportMessages) {
        MultiQueueGatheredSubportMessage* subportMessage =
            gatherDelivery->add_subport_messages();
        subportMessage->set_subport_name(subportName);
        *subportMessage->mutable_message() = toProtoMessage(message);
      }
      std::set<std::string> seenQueueTokens;
      addImpactedQueue(
          result.get(),
          DeterministicMultiQueue::QueueKey{
              .jobId = gathererKey->jobId,
              .queueId = DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
                  *gathererKey),
          },
          &seenQueueTokens,
          &multiQueue_);
      break;
    }
    case MultiQueueCommand::kEnqueueTryGather: {
      const MultiQueueEnqueueTryGatherCommand& command =
          typedCommand->enqueue_try_gather();
      const absl::StatusOr<DeterministicMultiQueue::GathererKey> gathererKey =
          multiQueue_.resolveGathererKeyForDeliveryConnectionId(
              command.gather_connection_id());
      if (!gathererKey.ok()) {
        setValidationResult(
            result.get(),
            MultiQueueScatterGatherValidationCode::
                MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING,
            std::string(gathererKey.status().message()));
        break;
      }
      const absl::StatusOr<std::optional<DeterministicMultiQueue::GatherDelivery>>
          enqueueTryGather = multiQueue_.enqueueTryGather(
              command.connection_id(),
              fromProtoMessage(command.message()),
              command.gather_connection_id(),
              command.server_time_unix_micros(),
              command.max_delivery_attempts());
      if (!enqueueTryGather.ok()) {
        setStatusResult(result.get(), enqueueTryGather.status());
        break;
      }

      setStatusResult(result.get(), absl::OkStatus());
      std::set<std::string> seenQueueTokens;
      const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
          multiQueue_.resolveConnectionQueueKey(command.connection_id());
      if (queueKey.ok()) {
        addImpactedQueue(
            result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
      }
      addImpactedGathererDeliveryQueue(
          result.get(),
          *gathererKey,
          &seenQueueTokens,
          &multiQueue_);
      if (enqueueTryGather->has_value()) {
        MultiQueueGatherDelivery* gatherDelivery = result->mutable_gather_delivery();
        *gatherDelivery->mutable_master_message_context() =
            toProtoMessage(enqueueTryGather->value().masterMessageContext);
        gatherDelivery->set_gather_message_id(
            enqueueTryGather->value().masterMessageContext.messageId);
        for (const auto& [subportName, subportMessage] :
             enqueueTryGather->value().subportMessages) {
          MultiQueueGatheredSubportMessage* gatheredSubport =
              gatherDelivery->add_subport_messages();
          gatheredSubport->set_subport_name(subportName);
          *gatheredSubport->mutable_message() = toProtoMessage(subportMessage);
        }
        addImpactedGathererDeliveryQueue(
            result.get(),
            *gathererKey,
            &seenQueueTokens,
            &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kCreatePromiseNamespace: {
      const MultiQueueCreatePromiseNamespaceCommand& command =
          typedCommand->create_promise_namespace();
      if (setsRemovedCreateNamespaceField(command)) {
        setStatusResult(
            result.get(),
            absl::InvalidArgumentError(
                "create_promise_namespace asks for a thread driver (reserved "
                "field 5); thread heads were removed (multi-queue design §8 "
                "item 7)"));
        break;
      }
      const std::vector<std::string> nodeIds(
          command.node_ids().begin(), command.node_ids().end());
      setStatusResult(
          result.get(),
          multiQueue_.createPromiseNamespace(
              PromiseNamespaceKey{
                  .jobId = command.job_id(),
                  .namespaceId = command.namespace_id(),
              },
              nodeIds,
              command.pending_ack_max_duration_millis()));
      if (result->code() == MultiQueueResult::OK) {
        const PromiseNamespaceKey namespaceKey{
            .jobId = command.job_id(),
            .namespaceId = command.namespace_id(),
        };
        std::set<std::string> seenQueueTokens;
        addImpactedQueue(
            result.get(),
            DeterministicMultiQueue::QueueKey{
                .jobId = command.job_id(),
                .queueId = PromiseArena::taskQueueIdFromKey(namespaceKey),
            },
            &seenQueueTokens,
            &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kCreatePromise: {
      const MultiQueueCreatePromiseCommand& command =
          typedCommand->create_promise();
      std::optional<int64_t> deadlineUnixMicros;
      if (command.has_deadline_unix_micros()) {
        deadlineUnixMicros = command.deadline_unix_micros();
      }
      setPromiseResult(
          result.get(),
          multiQueue_.createPromise(
              command.connection_id(),
              command.activation_id(),
              command.ordinal(),
              command.task_spec(),
              deadlineUnixMicros,
              command.server_time_unix_micros(),
              fromProtoPromiseLimits(command.limits()),
              command.has_explicit_key()
                  ? std::optional<std::string>(command.explicit_key())
                  : std::nullopt));
      addImpactedPromiseTaskQueue(
          result.get(), multiQueue_, command.connection_id());
      break;
    }
    case MultiQueueCommand::kFulfillPromise: {
      const MultiQueueFulfillPromiseCommand& command =
          typedCommand->fulfill_promise();
      setPromiseResult(
          result.get(),
          multiQueue_.fulfillPromise(
              command.connection_id(),
              command.root_id(),
              command.index(),
              command.epoch(),
              command.value(),
              fromProtoPromiseLimits(command.limits())));
      addImpactedPromiseTaskQueue(
          result.get(), multiQueue_, command.connection_id());
      break;
    }
    case MultiQueueCommand::kFailPromise: {
      const MultiQueueFailPromiseCommand& command = typedCommand->fail_promise();
      setPromiseResult(
          result.get(),
          multiQueue_.failPromise(
              command.connection_id(),
              command.root_id(),
              command.index(),
              command.epoch(),
              command.error(),
              fromProtoPromiseLimits(command.limits())));
      addImpactedPromiseTaskQueue(
          result.get(), multiQueue_, command.connection_id());
      break;
    }
    case MultiQueueCommand::kCancelFuture: {
      const MultiQueueCancelFutureCommand& command =
          typedCommand->cancel_future();
      setPromiseResult(
          result.get(),
          multiQueue_.cancelFuture(
              command.connection_id(), command.root_id(), command.reason()));
      break;
    }
    case MultiQueueCommand::kRetireFuture: {
      const MultiQueueRetireFutureCommand& command =
          typedCommand->retire_future();
      setPromiseResult(
          result.get(),
          multiQueue_.retireFuture(command.connection_id(), command.root_id()));
      break;
    }
    case MultiQueueCommand::kPromiseMaintenanceTick: {
      const MultiQueuePromiseMaintenanceTickCommand& command =
          typedCommand->promise_maintenance_tick();
      setPromiseResult(
          result.get(),
          multiQueue_.promiseMaintenanceTick(
              fromProtoPromiseLimits(command.limits()),
              command.server_time_unix_micros()));
      break;
    }
    case MultiQueueCommand::kMutationFence: {
      // apply decides the fence before _apply; reaching here is a bug.
      setStatusResult(
          result.get(),
          absl::InternalError("mutation fence command reached _apply"));
      break;
    }
    case MultiQueueCommand::kCreateCall: {
      const MultiQueueCreateCallCommand& command = typedCommand->create_call();
      std::optional<int64_t> deadlineUnixMicros;
      if (command.has_deadline_unix_micros()) {
        deadlineUnixMicros = command.deadline_unix_micros();
      }
      setPromiseResult(
          result.get(),
          multiQueue_.createCall(
              command.connection_id(),
              command.activation_id(),
              command.ordinal(),
              command.request(),
              deadlineUnixMicros,
              command.server_time_unix_micros(),
              fromProtoPromiseLimits(command.limits())));
      // The call queue is the producer binding's queue; its consumers wake on
      // the new call delivery.
      if (result->code() == MultiQueueResult::OK) {
        const absl::StatusOr<DeterministicMultiQueue::QueueKey> queueKey =
            multiQueue_.resolveConnectionQueueKey(command.connection_id());
        if (queueKey.ok()) {
          std::set<std::string> seenQueueTokens;
          addImpactedQueue(
              result.get(), *queueKey, &seenQueueTokens, &multiQueue_);
        }
      }
      break;
    }
    case MultiQueueCommand::kAbortCall: {
      const MultiQueueAbortCallCommand& command = typedCommand->abort_call();
      setPromiseResult(
          result.get(),
          multiQueue_.abortCall(
              command.job_id(),
              command.namespace_id(),
              command.root_id(),
              command.kind()));
      break;
    }
    case MultiQueueCommand::kRegisterCallLink: {
      const MultiQueueRegisterCallLinkCommand& command =
          typedCommand->register_call_link();
      const std::vector<std::string> producerNamespaceIds(
          command.producer_namespace_ids().begin(),
          command.producer_namespace_ids().end());
      setStatusResult(
          result.get(),
          multiQueue_.registerCallLink(
              command.job_id(),
              command.call_link(),
              command.callee_namespace_id(),
              command.service_port(),
              producerNamespaceIds,
              command.pending_ack_max_duration_millis()));
      if (result->code() == MultiQueueResult::OK) {
        std::set<std::string> seenQueueTokens;
        addImpactedQueue(
            result.get(),
            DeterministicMultiQueue::QueueKey{
                .jobId = command.job_id(),
                .queueId = PromiseArena::callQueueIdFor(
                    PromiseNamespaceKey{
                        .jobId = command.job_id(),
                        .namespaceId = command.callee_namespace_id(),
                    },
                    command.service_port()),
            },
            &seenQueueTokens,
            &multiQueue_);
      }
      break;
    }
    case MultiQueueCommand::kKvCreateIfAbsent: {
      setKvResult(
          result.get(),
          multiQueue_.kvCreateIfAbsent(
              typedCommand->kv_create_if_absent(), logIndex));
      break;
    }
    case MultiQueueCommand::kKvCompareAndSet: {
      setKvResult(
          result.get(),
          multiQueue_.kvCompareAndSet(
              typedCommand->kv_compare_and_set(), logIndex));
      break;
    }
    case MultiQueueCommand::kKvDelete: {
      setKvResult(
          result.get(),
          multiQueue_.kvDelete(typedCommand->kv_delete(), logIndex));
      break;
    }
    case MultiQueueCommand::kReadBarrier: {
      // apply answers the barrier before _apply; reaching here is a bug.
      setStatusResult(
          result.get(),
          absl::InternalError("read barrier command reached _apply"));
      break;
    }
    case MultiQueueCommand::OPERATION_NOT_SET: {
      setStatusResult(result.get(), absl::InvalidArgumentError("operation is not set"));
      break;
    }
  }
  return result;
}

std::unique_ptr<MultiQueueResult>
DeterministicMultiQueueStateMachine::_applyMutationFence(
    const MultiQueueMutationFenceCommand& command) {
  auto result = std::make_unique<MultiQueueResult>();
  const absl::Status validation = validateMutationFenceCommand(command);
  if (!validation.ok()) {
    setStatusResult(result.get(), validation);
    return result;
  }
  const FencePair pair{
      .hibernationId = command.hibernation_id(),
      .generation = command.generation(),
  };
  bool replayed = false;
  if (command.mode() == MultiQueueMutationFenceCommand::SET) {
    if (lastCleared_.has_value() &&
        pair.generation <= lastCleared_->generation) {
      setStatusResult(
          result.get(),
          absl::FailedPreconditionError(
              absl::StrFormat(
                  "FENCE_GENERATION_STALE: generation %d is not above the "
                  "last cleared generation %d",
                  pair.generation,
                  lastCleared_->generation)));
      return result;
    }
    if (!fence_.has_value()) {
      fence_ = pair;
    } else if (*fence_ == pair) {
      replayed = true;
    } else {
      setStatusResult(result.get(), mutationFencedStatus());
      return result;
    }
  } else if (!fence_.has_value()) {
    // CLEAR with no fence set.
    if (lastCleared_.has_value() && *lastCleared_ == pair) {
      replayed = true;
    } else if (
        !lastCleared_.has_value() ||
        pair.generation > lastCleared_->generation) {
      // An abort before its fence applied: record the pair, so a delayed SET
      // of it is refused.
      lastCleared_ = pair;
    } else {
      setStatusResult(
          result.get(),
          absl::FailedPreconditionError(
              absl::StrFormat(
                  "FENCE_CLEAR_REFUSED: no fence is set and generation %d is "
                  "not above the last cleared generation %d",
                  pair.generation,
                  lastCleared_->generation)));
      return result;
    }
  } else if (*fence_ == pair) {
    // CLEAR of the fence that is set.
    fence_.reset();
    lastCleared_ = pair;
  } else {
    setStatusResult(
        result.get(),
        absl::FailedPreconditionError(
            "FENCE_CLEAR_REFUSED: the fence is set to another pair"));
    return result;
  }
  setStatusResult(result.get(), absl::OkStatus());
  result->mutable_mutation_fence()->set_replayed(replayed);
  return result;
}

std::optional<DeterministicMultiQueueStateMachine::FencePair>
DeterministicMultiQueueStateMachine::appliedFence() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return fence_;
}

DeterministicMultiQueueStateMachine::AppliedFencedTime
DeterministicMultiQueueStateMachine::appliedFencedTime() const {
  while (true) {
    const uint64_t before = restoreSequence_.load();
    const int64_t unixMicros = lastFencedUnixMicros_.load();
    const uint64_t after = restoreSequence_.load();
    if (before == after && before % 2 == 0) {
      return AppliedFencedTime{
          .unixMicros = unixMicros,
          .restoreCount = before / 2,
      };
    }
    std::this_thread::yield();
  }
}

DeterministicMultiQueue::CallWaitView
DeterministicMultiQueueStateMachine::buildCallWaitView() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.buildCallWaitView();
}

MultiQueueResult DeterministicMultiQueueStateMachine::resolvePromiseNode(
    const MultiQueueResolvePromiseNodeRequest& request) const {
  std::lock_guard<std::mutex> lock(mutex_);
  MultiQueueResult result;
  setPromiseResult(
      &result,
      multiQueue_.resolvePromiseNode(
          request.connection_id(),
          request.root_id(),
          request.index(),
          request.epoch()));
  return result;
}

MultiQueueResult DeterministicMultiQueueStateMachine::readFuture(
    const MultiQueueAwaitFutureRequest& request) const {
  std::lock_guard<std::mutex> lock(mutex_);
  MultiQueueResult result;
  setPromiseResult(
      &result,
      multiQueue_.readFuture(request.connection_id(), request.root_id()));
  return result;
}

MultiQueueResult DeterministicMultiQueueStateMachine::kvGet(
    const MultiQueueKvGetRequest& request) const {
  std::lock_guard<std::mutex> lock(mutex_);
  MultiQueueResult result;
  setKvResult(&result, multiQueue_.kvGet(request));
  return result;
}

MultiQueueResult DeterministicMultiQueueStateMachine::kvList(
    const MultiQueueKvListRequest& request) const {
  std::lock_guard<std::mutex> lock(mutex_);
  MultiQueueResult result;
  setKvResult(&result, multiQueue_.kvList(request));
  return result;
}

absl::StatusOr<DeterministicMultiQueue::PromiseNamespaceForNode>
DeterministicMultiQueueStateMachine::getPromiseNamespaceForNode(
    const absl::string_view jobId,
    const absl::string_view nodeId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.findPromiseNamespaceForNode(jobId, nodeId);
}

absl::StatusOr<std::string>
DeterministicMultiQueueStateMachine::getConnectionIdKey(
    const absl::string_view jobId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.findConnectionIdKey(jobId);
}

absl::StatusOr<MultiQueueConnectionType>
DeterministicMultiQueueStateMachine::getConnectionType(
    const absl::string_view connectionId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.findConnectionType(connectionId);
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
DeterministicMultiQueueStateMachine::buildSnapshot() const {
  return buildSnapshot(DeterministicMultiQueue::SnapshotScope::kFull);
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
DeterministicMultiQueueStateMachine::buildReadSnapshot() const {
  // Under the mutex apply holds, so the copy is the state between two
  // entries even while the Raft apply thread runs.
  std::lock_guard<std::mutex> lock(mutex_);
  return buildSnapshot(DeterministicMultiQueue::SnapshotScope::kWithoutKvStores);
}

bool DeterministicMultiQueueStateMachine::readSnapshotsAreAtomicWithApply()
    const {
  return true;
}

absl::StatusOr<MultiQueueConnectionBinding>
DeterministicMultiQueueStateMachine::getConnectionBinding(
    const absl::string_view connectionId) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.findConnectionBinding(connectionId);
}

uint64_t DeterministicMultiQueueStateMachine::gathererTicketCount() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return multiQueue_.gathererTicketCount();
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
DeterministicMultiQueueStateMachine::buildSnapshot(
    const DeterministicMultiQueue::SnapshotScope scope) const {
  absl::StatusOr<MultiQueueSnapshotState> snapshot =
      folly::coro::blockingWait(multiQueue_.co_buildSnapshotState(scope));
  if (!snapshot.ok()) {
    return snapshot.status();
  }
  snapshot->set_last_fenced_unix_micros(
      lastFencedUnixMicros_.load(std::memory_order_acquire));
  // Absent when there is none, so a machine never fenced snapshots exactly as
  // before the fence existed.
  if (fence_.has_value()) {
    snapshot->mutable_fence()->set_hibernation_id(fence_->hibernationId);
    snapshot->mutable_fence()->set_generation(fence_->generation);
  }
  if (lastCleared_.has_value()) {
    snapshot->mutable_last_cleared_fence()->set_hibernation_id(
        lastCleared_->hibernationId);
    snapshot->mutable_last_cleared_fence()->set_generation(
        lastCleared_->generation);
  }
  auto snapshotMessage =
      std::make_unique<MultiQueueSnapshotState>(*std::move(snapshot));
  return snapshotMessage;
}

absl::Status DeterministicMultiQueueStateMachine::restoreSnapshot(
    const google::protobuf::Message& snapshot) {
  const auto* typedSnapshot = dynamic_cast<const MultiQueueSnapshotState*>(&snapshot);
  if (typedSnapshot == nullptr) {
    return absl::InvalidArgumentError(
        "DeterministicMultiQueueStateMachine expected MultiQueueSnapshotState");
  }
  std::optional<FencePair> restoredFence;
  if (typedSnapshot->has_fence()) {
    const absl::Status fenceStatus =
        validateSnapshotFencePair("fence", typedSnapshot->fence());
    if (!fenceStatus.ok()) {
      return fenceStatus;
    }
    restoredFence = FencePair{
        .hibernationId = typedSnapshot->fence().hibernation_id(),
        .generation = typedSnapshot->fence().generation(),
    };
  }
  std::optional<FencePair> restoredLastCleared;
  if (typedSnapshot->has_last_cleared_fence()) {
    const absl::Status lastClearedStatus = validateSnapshotFencePair(
        "last_cleared_fence", typedSnapshot->last_cleared_fence());
    if (!lastClearedStatus.ok()) {
      return lastClearedStatus;
    }
    restoredLastCleared = FencePair{
        .hibernationId = typedSnapshot->last_cleared_fence().hibernation_id(),
        .generation = typedSnapshot->last_cleared_fence().generation(),
    };
  }
  std::lock_guard<std::mutex> lock(mutex_);
  const absl::Status restoreStatus = folly::coro::blockingWait(
      multiQueue_.co_restoreSnapshotState(*typedSnapshot));
  if (!restoreStatus.ok()) {
    // A refused snapshot leaves the wrapper's state as it was.
    return restoreStatus;
  }
  // A restored C is a new baseline for the time sampler, not an advance.
  restoreSequence_.fetch_add(1);
  lastFencedUnixMicros_.store(typedSnapshot->last_fenced_unix_micros());
  restoreSequence_.fetch_add(1);
  // Set before any later entry applies, so a replica restored from a fenced
  // checkpoint comes up fenced (multi-queue design §11.1). An absent field
  // clears the state it replaces.
  fence_ = std::move(restoredFence);
  lastCleared_ = std::move(restoredLastCleared);
  return absl::OkStatus();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
