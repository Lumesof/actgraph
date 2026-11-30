#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"

#include <algorithm>
#include <cstdint>
#include <limits>
#include <optional>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/escaping.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_capability_id.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr absl::string_view kPromiseRootCapabilityNamespace =
    "promise_root_capability_v1";
constexpr absl::string_view kPromiseTaskDeliveryCapabilityNamespace =
    "promise_task_delivery_v1";
constexpr absl::string_view kPromiseTaskQueueCapabilityNamespace =
    "promise_task_queue_v1";
constexpr absl::string_view kPromiseCallQueueCapabilityNamespace =
    "promise_call_queue_v1";
constexpr absl::string_view kPromiseCallDeliveryCapabilityNamespace =
    "promise_call_delivery_v1";

const char* rootKindName(const PromiseRootKind kind) {
  switch (kind) {
    case PromiseRootKind::kCreate:
      return "CREATE";
    case PromiseRootKind::kCall:
      return "CALL";
    case PromiseRootKind::kService:
      return "SERVICE";
  }
  return "UNKNOWN";
}

std::optional<PromiseRootKind> fromProtoRootKind(
    const MultiQueuePromiseRootKind kind) {
  switch (kind) {
    case MultiQueuePromiseRootKind::CREATE:
      return PromiseRootKind::kCreate;
    case MultiQueuePromiseRootKind::CALL:
      return PromiseRootKind::kCall;
    case MultiQueuePromiseRootKind::SERVICE:
      return PromiseRootKind::kService;
    default:
      return std::nullopt;
  }
}

// Namespace ids are only hashed into derived ids, so they are canonical
// lowercase UUID text wherever they are stored (design §3).
bool isCanonicalUuid(const absl::string_view value) {
  const absl::StatusOr<PackedUuid> parsed = PackedUuid::parse(value);
  return parsed.ok() && parsed->toString() == value;
}

const char* nodeStateName(const PromiseNodeState state) {
  switch (state) {
    case PromiseNodeState::kPending:
      return "PENDING";
    case PromiseNodeState::kFulfilledValue:
      return "FULFILLED_VALUE";
    case PromiseNodeState::kFulfilledError:
      return "FULFILLED_ERROR";
    case PromiseNodeState::kCancelled:
      return "CANCELLED";
  }
  return "UNKNOWN";
}

bool isTerminal(const PromiseNodeState state) {
  return state == PromiseNodeState::kFulfilledValue ||
         state == PromiseNodeState::kFulfilledError ||
         state == PromiseNodeState::kCancelled;
}

MultiQueuePromiseOutcome errorOutcome(const MultiQueuePromiseErrorKind kind) {
  MultiQueuePromiseOutcome outcome;
  outcome.set_error_kind(kind);
  return outcome;
}

bool exceeds(const uint64_t value, const uint64_t limit) {
  return limit != 0 && value > limit;
}

std::string describeOutcome(const std::optional<MultiQueuePromiseOutcome>& outcome) {
  if (!outcome.has_value()) {
    return "none";
  }
  std::string text = absl::StrCat(
      "error_kind=", MultiQueuePromiseErrorKind_Name(outcome->error_kind()));
  if (outcome->has_inline_bytes()) {
    absl::StrAppend(&text, " inline_bytes=", absl::CHexEscape(outcome->inline_bytes()));
  } else if (outcome->has_blob_ref()) {
    absl::StrAppend(
        &text,
        " blob_ref.key=",
        outcome->blob_ref().key(),
        " blob_ref.size=",
        outcome->blob_ref().size(),
        " blob_ref.checksum=",
        absl::CHexEscape(outcome->blob_ref().checksum()));
  }
  return text;
}

// Version of the root entry layout written by `buildSnapshotEntry`. A root is
// one node, so an entry with another node count does not restore (design §10).
constexpr uint32_t kPromiseRootRecordVersion = 1;

std::optional<PromiseNodeState> fromProtoNodeState(
    const MultiQueuePromiseNodeState state) {
  switch (state) {
    case MULTI_QUEUE_PROMISE_NODE_STATE_PENDING:
      return PromiseNodeState::kPending;
    case MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE:
      return PromiseNodeState::kFulfilledValue;
    case MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR:
      return PromiseNodeState::kFulfilledError;
    case MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED:
      return PromiseNodeState::kCancelled;
    default:
      return std::nullopt;
  }
}

// Parses a sorted list of UUIDs. Rejects a malformed, duplicate, or
// out-of-order id; ids that differ only in case are duplicates.
absl::StatusOr<std::vector<PackedUuid>> parseSortedUuids(
    const google::protobuf::RepeatedPtrField<std::string>& ids,
    const absl::string_view fieldName,
    const absl::string_view context) {
  std::vector<PackedUuid> parsed;
  parsed.reserve(ids.size());
  for (const std::string& id : ids) {
    const absl::StatusOr<PackedUuid> packed = PackedUuid::parse(id);
    if (!packed.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has invalid %s entry %s: %s",
              context,
              fieldName,
              id,
              packed.status().message()));
    }
    if (!parsed.empty() && !(parsed.back() < *packed)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has duplicate or unsorted %s entry %s",
              context,
              fieldName,
              id));
    }
    parsed.push_back(*packed);
  }
  return parsed;
}

}  // namespace

PromiseArena::PromiseArena(PromiseNamespaceKey namespaceKey)
    : namespaceKey_(std::move(namespaceKey)),
      taskQueueId_(taskQueueIdFromKey(namespaceKey_)) {}

std::string PromiseArena::taskQueueIdFromKey(const PromiseNamespaceKey& key) {
  return deriveDeterministicCapabilityId(
      kPromiseTaskQueueCapabilityNamespace,
      absl::StrFormat("job_id=%s|namespace_id=%s", key.jobId, key.namespaceId));
}

std::string PromiseArena::rootIdFor(
    const PromiseNamespaceKey& key,
    const absl::string_view activationId,
    const uint32_t ordinal) {
  return deriveDeterministicCapabilityId(
      kPromiseRootCapabilityNamespace,
      absl::StrFormat(
          "job_id=%s|namespace_id=%s|activation_id=%s|ordinal=%d|kind=create",
          key.jobId,
          key.namespaceId,
          activationId,
          ordinal));
}

std::string PromiseArena::keyedRootIdFor(
    const PromiseNamespaceKey& key,
    const absl::string_view activationId,
    const absl::string_view explicitKey) {
  // The activation id and the key are free-form, so each is prefixed with its
  // byte length: the payload then parses one way only, and no two
  // (activation, key) pairs share it (Promise state design §3).
  return deriveDeterministicCapabilityId(
      kPromiseRootCapabilityNamespace,
      absl::StrFormat(
          "job_id=%s|namespace_id=%s|activation_id_len=%d|activation_id=%s|"
          "key_len=%d|key=%s|kind=keyed",
          key.jobId,
          key.namespaceId,
          activationId.size(),
          activationId,
          explicitKey.size(),
          explicitKey));
}

std::string PromiseArena::taskDeliveryMessageId(
    const absl::string_view rootId,
    const uint32_t index) {
  return deriveDeterministicCapabilityId(
      kPromiseTaskDeliveryCapabilityNamespace,
      absl::StrFormat("root_id=%s|index=%d", rootId, index));
}

std::string PromiseArena::callRootIdFor(
    const PromiseNamespaceKey& key,
    const absl::string_view activationId,
    const uint32_t ordinal) {
  return deriveDeterministicCapabilityId(
      kPromiseRootCapabilityNamespace,
      absl::StrFormat(
          "job_id=%s|namespace_id=%s|activation_id=%s|ordinal=%d|kind=call",
          key.jobId,
          key.namespaceId,
          activationId,
          ordinal));
}

std::string PromiseArena::serviceRootIdFor(
    const PromiseNamespaceKey& key,
    const absl::string_view callerRootId) {
  return deriveDeterministicCapabilityId(
      kPromiseRootCapabilityNamespace,
      absl::StrFormat(
          "job_id=%s|namespace_id=%s|caller_root_id=%s|kind=service",
          key.jobId,
          key.namespaceId,
          callerRootId));
}

std::string PromiseArena::callQueueIdFor(
    const PromiseNamespaceKey& key,
    const absl::string_view servicePort) {
  return deriveDeterministicCapabilityId(
      kPromiseCallQueueCapabilityNamespace,
      absl::StrFormat(
          "job_id=%s|namespace_id=%s|service_port=%s",
          key.jobId,
          key.namespaceId,
          servicePort));
}

std::string PromiseArena::callDeliveryMessageId(
    const absl::string_view calleeRootId) {
  return deriveDeterministicCapabilityId(
      kPromiseCallDeliveryCapabilityNamespace,
      absl::StrFormat("root_id=%s", calleeRootId));
}

const PromiseNamespaceKey& PromiseArena::namespaceKey() const {
  return namespaceKey_;
}

const std::string& PromiseArena::taskQueueId() const {
  return taskQueueId_;
}

const std::set<std::string>& PromiseArena::nodeIds() const {
  return nodeIds_;
}

void PromiseArena::addNodeId(const absl::string_view nodeId) {
  nodeIds_.insert(std::string(nodeId));
}

bool PromiseArena::removeNodeId(const absl::string_view nodeId) {
  return nodeIds_.erase(std::string(nodeId)) == 1;
}

const absl::btree_map<PackedUuid, PromiseRoot>& PromiseArena::rootsById() const {
  return rootsById_;
}

std::optional<PackedUuid> PromiseArena::findServiceRootByCallMessageId(
    const absl::string_view messageId) const {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  if (!packedMessageId.ok()) {
    return std::nullopt;
  }
  const auto rootIdIt = rootByCallMessageId_.find(*packedMessageId);
  if (rootIdIt == rootByCallMessageId_.end()) {
    return std::nullopt;
  }
  return rootIdIt->second;
}

const absl::btree_map<std::string, PromiseCallLinkRecord>&
PromiseArena::callLinksByName() const {
  return callLinksByName_;
}

absl::Status PromiseArena::putCallLink(
    const absl::string_view callLink,
    const PromiseCallLinkRecord& record) {
  const auto [linkIt, inserted] =
      callLinksByName_.try_emplace(std::string(callLink), record);
  if (!inserted && !(linkIt->second == record)) {
    ABSL_LOG(WARNING) << "call link registered with a different record: "
                      << _describe() << " call_link=" << callLink;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: call_link=%s is already registered with another record",
            _describe(),
            callLink));
  }
  if (inserted) {
    ABSL_VLOG(1) << "call link registered: " << _describe()
                 << " call_link=" << callLink
                 << " service_port=" << record.servicePort
                 << " producer_namespace_count="
                 << record.producerNamespaceIds.size();
  }
  return absl::OkStatus();
}

bool PromiseArena::isReclaimedRootId(const PackedUuid& rootId) const {
  return _isReclaimed(rootId);
}

absl::StatusOr<PromiseCallAdmission> PromiseArena::admitCall(
    const absl::string_view activationId,
    const uint32_t ordinal) const {
  if (activationId.empty()) {
    ABSL_LOG(WARNING) << "call create rejected: empty activation_id in "
                      << _describe();
    return absl::InvalidArgumentError(
        absl::StrFormat("%s: activation_id must not be empty", _describe()));
  }
  const std::string rootIdText =
      callRootIdFor(namespaceKey_, activationId, ordinal);
  const absl::StatusOr<PackedUuid> rootId = PackedUuid::parse(rootIdText);
  if (!rootId.ok()) {
    return absl::InternalError(
        absl::StrFormat("derived caller root id is not a UUID: %s", rootIdText));
  }
  PromiseCallAdmission admission;
  admission.result.rootId = rootIdText;
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "call create for reclaimed caller root is obsolete: "
                 << _describe(*rootId);
    admission.result.obsolete = true;
    return admission;
  }
  if (const auto existing = rootsById_.find(*rootId);
      existing != rootsById_.end()) {
    ABSL_VLOG(1) << "call create replayed: " << _describe(*rootId);
    admission.result.replayed = true;
    // The stored deadline, not the request's: a replay changes nothing.
    admission.result.deadlineUnixMicros = existing->second.deadlineUnixMicros;
    return admission;
  }
  if (_isSettledCalleeActivation(activationId)) {
    ABSL_VLOG(1) << "call create from a settled callee activation is "
                 << "obsolete: " << _describe(*rootId)
                 << " activation_id=" << activationId;
    admission.result.obsolete = true;
    return admission;
  }
  admission.newCallerRootId = *rootId;
  return admission;
}

absl::Status PromiseArena::checkLiveRootQuota(
    const PackedUuid& rootId,
    const uint64_t newRootCount,
    const PromiseLimits& limits) const {
  if (exceeds(rootsById_.size() + newRootCount, limits.maxLiveRootsPerNamespace)) {
    ABSL_LOG(WARNING) << "promise create over live root quota: "
                      << _describe(rootId);
    return absl::ResourceExhaustedError(
        absl::StrFormat(
            "%s: live roots would exceed max_live_roots_per_namespace=%d",
            _describe(rootId),
            limits.maxLiveRootsPerNamespace));
  }
  return absl::OkStatus();
}

absl::Status PromiseArena::checkOutstandingCallQuota(
    const PackedUuid& rootId,
    const PromiseLimits& limits) const {
  const uint64_t outstanding = outstandingCallCount_;
  if (exceeds(outstanding + 1, limits.maxOutstandingCallsPerNamespace)) {
    ABSL_LOG(WARNING) << "call create over outstanding call quota: "
                      << _describe(rootId) << " outstanding=" << outstanding;
    return absl::ResourceExhaustedError(
        absl::StrFormat(
            "%s: %d outstanding calls would exceed "
            "max_outstanding_calls_per_namespace=%d",
            _describe(rootId),
            outstanding + 1,
            limits.maxOutstandingCallsPerNamespace));
  }
  return absl::OkStatus();
}

absl::Status PromiseArena::insertCallRoot(
    const PackedUuid& rootId,
    const absl::string_view activationId,
    const absl::string_view callLink,
    const PromiseLinkedRoot& linkedRoot,
    const std::optional<int64_t> deadlineUnixMicros,
    const int64_t serverTimeUnixMicros) {
  if (activationId.empty() || callLink.empty()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s: a CALL root needs an activation id and a call link",
            _describe(rootId)));
  }
  PromiseRoot root;
  root.kind = PromiseRootKind::kCall;
  root.lifetimeRef = true;
  root.createdUnixMicros = serverTimeUnixMicros;
  root.deadlineUnixMicros = deadlineUnixMicros;
  root.linkedRoot = linkedRoot;
  root.activationId = std::string(activationId);
  root.callLink = std::string(callLink);
  const auto [rootIt, inserted] = rootsById_.emplace(rootId, std::move(root));
  if (!inserted) {
    return absl::InternalError(
        absl::StrFormat("%s: caller root inserted twice", _describe(rootId)));
  }
  ++outstandingCallCount_;
  _indexActivation(rootId, rootIt->second);
  _markRootChanged(rootId);
  ABSL_VLOG(1) << "call root created: " << _describe(rootId)
               << " activation_id=" << activationId
               << " call_link=" << callLink
               << " callee_namespace_id=" << linkedRoot.namespaceId
               << " callee_root_id=" << linkedRoot.rootId.toString();
  return absl::OkStatus();
}

absl::Status PromiseArena::insertServiceRoot(
    const PackedUuid& rootId,
    const PromiseLinkedRoot& linkedRoot,
    const std::optional<int64_t> deadlineUnixMicros,
    const int64_t serverTimeUnixMicros) {
  const std::string rootIdText = rootId.toString();
  const absl::StatusOr<PackedUuid> messageId =
      PackedUuid::parse(callDeliveryMessageId(rootIdText));
  if (!messageId.ok()) {
    return absl::InternalError(
        absl::StrFormat(
            "%s: derived call delivery id is not a UUID", _describe(rootId)));
  }
  PromiseRoot root;
  root.kind = PromiseRootKind::kService;
  root.lifetimeRef = false;
  root.createdUnixMicros = serverTimeUnixMicros;
  root.deadlineUnixMicros = deadlineUnixMicros;
  root.linkedRoot = linkedRoot;
  if (!rootsById_.emplace(rootId, std::move(root)).second) {
    return absl::InternalError(
        absl::StrFormat("%s: callee root inserted twice", _describe(rootId)));
  }
  rootByCallMessageId_.insert_or_assign(*messageId, rootId);
  _markRootChanged(rootId);
  ABSL_VLOG(1) << "service root created: " << _describe(rootId)
               << " caller_namespace_id=" << linkedRoot.namespaceId
               << " caller_root_id=" << linkedRoot.rootId.toString();
  return absl::OkStatus();
}

const absl::btree_map<int64_t, absl::btree_set<PackedUuid>>&
PromiseArena::promiseRootIdsByDeadline() const {
  return promiseRootIdsByDeadline_;
}

uint64_t PromiseArena::outstandingCallCount() const {
  return outstandingCallCount_;
}

absl::StatusOr<PromiseResultData> PromiseArena::createPromise(
    const absl::string_view activationId,
    const uint32_t ordinal,
    const absl::string_view taskSpec,
    const std::optional<int64_t> deadlineUnixMicros,
    const int64_t serverTimeUnixMicros,
    const PromiseLimits& limits,
    const uint64_t queuedTaskCount,
    const PromiseDeliveryCheck& canDeliver,
    std::vector<PromiseTaskDelivery>* const deliveries,
    const std::optional<std::string>& explicitKey) {
  if (activationId.empty()) {
    ABSL_LOG(WARNING) << "promise create rejected: empty activation_id in "
                      << _describe();
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s: activation_id must not be empty", _describe()));
  }
  if (explicitKey.has_value() && ordinal != 0) {
    ABSL_LOG(WARNING) << "promise create rejected: both an ordinal and an "
                      << "explicit key in " << _describe();
    return absl::InvalidArgumentError(absl::StrFormat(
        "%s: a create carries an ordinal or an explicit_key, never both",
        _describe()));
  }
  if (explicitKey.has_value() &&
      (explicitKey->empty() || explicitKey->size() > kMaxExplicitKeyBytes)) {
    ABSL_LOG(WARNING) << "promise create rejected: explicit key of "
                      << explicitKey->size() << " bytes in " << _describe();
    return absl::InvalidArgumentError(absl::StrFormat(
        "%s: explicit_key must be 1 to %d bytes, got %d",
        _describe(),
        kMaxExplicitKeyBytes,
        explicitKey->size()));
  }
  const std::string rootIdText = explicitKey.has_value()
      ? keyedRootIdFor(namespaceKey_, activationId, *explicitKey)
      : rootIdFor(namespaceKey_, activationId, ordinal);
  const absl::StatusOr<PackedUuid> rootId = PackedUuid::parse(rootIdText);
  if (!rootId.ok()) {
    return absl::InternalError(
        absl::StrFormat("derived root id is not a UUID: %s", rootIdText));
  }

  PromiseResultData result;
  result.rootId = rootIdText;
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "promise create for reclaimed root is obsolete: "
                 << _describe(*rootId);
    result.obsolete = true;
    return result;
  }
  if (const auto existing = rootsById_.find(*rootId);
      existing != rootsById_.end()) {
    ABSL_VLOG(1) << "promise create replayed: " << _describe(*rootId);
    result.replayed = true;
    // The stored deadline, not the request's: a replay changes nothing.
    result.deadlineUnixMicros = existing->second.deadlineUnixMicros;
    return result;
  }
  if (_isSettledCalleeActivation(activationId)) {
    ABSL_VLOG(1) << "promise create from a settled callee activation is "
                 << "obsolete: " << _describe(*rootId)
                 << " activation_id=" << activationId;
    result.obsolete = true;
    return result;
  }

  // Check the root task delivery before anything changes and before the
  // quotas, so an obsolete create never reports RESOURCE_EXHAUSTED. A used
  // message id means an earlier incarnation of this root already ran its task.
  std::optional<PromiseTaskDelivery> rootDelivery;
  if (!taskSpec.empty()) {
    rootDelivery = PromiseTaskDelivery{
        .messageId = taskDeliveryMessageId(rootIdText, 0),
        .rootId = rootIdText,
        .index = 0,
        .taskSpec = std::string(taskSpec),
        .deadlineUnixMicros = deadlineUnixMicros,
    };
    const absl::Status deliverStatus = canDeliver(*rootDelivery);
    if (deliverStatus.code() == absl::StatusCode::kAlreadyExists) {
      ABSL_VLOG(1) << "promise create with a used task delivery id is "
                   << "obsolete: " << _describe(*rootId)
                   << " message_id=" << rootDelivery->messageId;
      result.obsolete = true;
      return result;
    }
    if (!deliverStatus.ok()) {
      ABSL_LOG(WARNING) << "promise create task delivery rejected: "
                        << _describe(*rootId) << " status=" << deliverStatus;
      return deliverStatus;
    }
  }

  if (exceeds(rootsById_.size() + 1, limits.maxLiveRootsPerNamespace)) {
    ABSL_LOG(WARNING) << "promise create over live root quota: "
                      << _describe(*rootId);
    return absl::ResourceExhaustedError(
        absl::StrFormat(
            "%s: live roots would exceed max_live_roots_per_namespace=%d",
            _describe(*rootId),
            limits.maxLiveRootsPerNamespace));
  }
  const absl::Status outstandingStatus =
      _checkOutstandingTasks(*rootId, queuedTaskCount, 1, limits);
  if (!outstandingStatus.ok()) {
    return outstandingStatus;
  }

  PromiseRoot root;
  root.kind = PromiseRootKind::kCreate;
  root.lifetimeRef = true;
  root.cancelled = false;
  root.createdUnixMicros = serverTimeUnixMicros;
  root.deadlineUnixMicros = deadlineUnixMicros;
  root.activationId = std::string(activationId);
  root.node.taskSpec = std::string(taskSpec);
  const auto [rootIt, inserted] = rootsById_.emplace(*rootId, std::move(root));
  if (!inserted) {
    return absl::InternalError(
        absl::StrFormat("%s: root inserted twice", _describe(*rootId)));
  }
  _markRootChanged(*rootId);
  _indexActivation(*rootId, rootIt->second);
  if (_isDeadlineIndexed(rootIt->second)) {
    promiseRootIdsByDeadline_[*rootIt->second.deadlineUnixMicros].insert(
        *rootId);
  }
  if (rootDelivery.has_value()) {
    const absl::StatusOr<PackedUuid> messageId =
        PackedUuid::parse(rootDelivery->messageId);
    if (!messageId.ok()) {
      return messageId.status();
    }
    rootByTaskMessageId_.insert_or_assign(*messageId, *rootId);
    deliveries->push_back(*std::move(rootDelivery));
  }
  result.deadlineUnixMicros = deadlineUnixMicros;
  ABSL_VLOG(1) << "promise root created: " << _describe(*rootId)
               << " activation_id=" << activationId << " ordinal=" << ordinal
               << " keyed=" << explicitKey.has_value();
  return result;
}

absl::StatusOr<PromiseResultData> PromiseArena::fulfillPromise(
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& value,
    const PromiseLimits& limits,
    const PromiseServiceRootCheck& canCompleteServiceRoot) {
  // A value is not a failure: the error fields belong to FailPromise.
  if (value.error_kind() !=
          MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED ||
      !value.error_type().empty() || !value.error_message().empty()) {
    ABSL_LOG(WARNING) << "promise fulfil with error fields refused: "
                      << _describe() << " root_id=" << rootId
                      << " index=" << index;
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s root_id=%s index=%d: a fulfilled value must not carry "
            "error_kind, error_type, or error_message",
            _describe(),
            rootId,
            index));
  }
  return _complete(
      rootId,
      index,
      epoch,
      value,
      PromiseNodeState::kFulfilledValue,
      limits,
      canCompleteServiceRoot);
}

absl::StatusOr<PromiseResultData> PromiseArena::failPromise(
    const absl::string_view rootId,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& error,
    const PromiseLimits& limits,
    const PromiseServiceRootCheck& canCompleteServiceRoot) {
  // Every failure has a kind (model §7.4): a fail that names none is user
  // code failing the Promise. Type name and message are kept with any kind,
  // since a re-raised PromiseFailedError keeps all three.
  if (!MultiQueuePromiseErrorKind_IsValid(error.error_kind())) {
    ABSL_LOG(WARNING) << "promise fail with unknown error kind: " << _describe()
                      << " root_id=" << rootId << " index=" << index
                      << " error_kind=" << static_cast<int>(error.error_kind());
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s root_id=%s index=%d: unknown error_kind=%d",
            _describe(),
            rootId,
            index,
            static_cast<int>(error.error_kind())));
  }
  MultiQueuePromiseOutcome typedError = error;
  if (typedError.error_kind() ==
      MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED) {
    typedError.set_error_kind(MultiQueuePromiseErrorKind::APPLICATION);
  }
  return _complete(
      rootId,
      index,
      epoch,
      typedError,
      PromiseNodeState::kFulfilledError,
      limits,
      canCompleteServiceRoot);
}

absl::StatusOr<PromiseResultData> PromiseArena::_complete(
    const absl::string_view rootIdText,
    const uint32_t index,
    const uint32_t epoch,
    const MultiQueuePromiseOutcome& outcome,
    const PromiseNodeState terminalState,
    const PromiseLimits& limits,
    const PromiseServiceRootCheck& canCompleteServiceRoot) {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "promise completion for reclaimed root is obsolete: "
                 << _describe(*rootId, index);
    result.obsolete = true;
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(WARNING) << "promise completion for unknown root: "
                      << _describe(*rootId);
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  PromiseRoot& root = rootIt->second;
  const absl::Status indexStatus = _checkIndex(*rootId, root, index);
  if (!indexStatus.ok()) {
    return indexStatus;
  }
  result.cancelled = root.cancelled;
  if (root.cancelled) {
    ABSL_VLOG(1) << "promise completion under cancelled root is obsolete: "
                 << _describe(*rootId, index);
    result.obsolete = true;
    return result;
  }
  if (outcome.has_inline_bytes() &&
      exceeds(outcome.inline_bytes().size(), limits.maxInlineOutcomeBytes)) {
    ABSL_LOG(WARNING) << "promise completion inline outcome too large: "
                      << _describe(*rootId, index);
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s: inline outcome of %d bytes exceeds max_inline_outcome_bytes=%d; "
            "store it and pass a blob reference",
            _describe(*rootId, index),
            outcome.inline_bytes().size(),
            limits.maxInlineOutcomeBytes));
  }

  PromiseNode& node = root.node;
  if (isTerminal(node.state)) {
    // The node keeps the epoch it completed at. A higher epoch comes from a
    // delivery handed out after completion, so it is a replay too.
    if (epoch >= node.deliveryEpoch) {
      ABSL_VLOG(1) << "promise completion replayed: "
                   << _describe(*rootId, index);
      result.replayed = true;
      result.accepted = false;
      return result;
    }
    ABSL_LOG(WARNING) << "promise completion of a terminal node with a lower "
                      << "epoch: " << _describe(*rootId, index);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: node is already %s at delivery epoch %d; epoch %d is lower",
            _describe(*rootId, index),
            nodeStateName(node.state),
            node.deliveryEpoch,
            epoch));
  }
  // A node is PENDING or terminal, so it is PENDING here.
  if (root.kind == PromiseRootKind::kCall) {
    // The caller root takes its outcome from its callee (design §5).
    ABSL_LOG(WARNING) << "promise completion of a pending caller root refused: "
                      << _describe(*rootId, index);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: a CALL root is completed only by its callee",
            _describe(*rootId, index)));
  }
  if (root.kind == PromiseRootKind::kService) {
    // Only a consumer binding on the root's call queue completes it, as only
    // a task's consumer completes a task (design §3, §5).
    const absl::Status bindingStatus =
        canCompleteServiceRoot
            ? canCompleteServiceRoot(*rootId, root)
            : absl::FailedPreconditionError(
                  absl::StrFormat(
                      "%s: no call queue consumer binding was presented",
                      _describe(*rootId, index)));
    if (!bindingStatus.ok()) {
      ABSL_LOG(WARNING) << "promise completion of a service root refused: "
                        << _describe(*rootId, index)
                        << " status=" << bindingStatus;
      return bindingStatus;
    }
  }
  const absl::Status epochStatus = _checkEpoch(*rootId, root, epoch);
  if (!epochStatus.ok()) {
    return epochStatus;
  }

  node.state = terminalState;
  node.outcome = outcome;
  _markRootChanged(*rootId);
  ABSL_VLOG(1) << "promise node completed: " << _describe(*rootId, index)
               << " state=" << nodeStateName(terminalState)
               << " epoch=" << epoch;
  result.accepted = true;
  return result;
}

absl::StatusOr<PromiseResultData> PromiseArena::cancelFuture(
    const absl::string_view rootIdText,
    const absl::string_view reason) {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "promise cancel for reclaimed root is obsolete: "
                 << _describe(*rootId);
    result.obsolete = true;
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(WARNING) << "promise cancel for unknown root: " << _describe(*rootId);
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  PromiseRoot& root = rootIt->second;
  result.cancelled = true;
  if (root.cancelled) {
    ABSL_VLOG(1) << "promise root already cancelled: " << _describe(*rootId);
    return result;
  }

  if (root.kind == PromiseRootKind::kCall &&
      root.node.state == PromiseNodeState::kPending &&
      outstandingCallCount_ > 0) {
    // The root node becomes CANCELLED below, so the call is no longer
    // outstanding.
    --outstandingCallCount_;
  }
  root.cancelled = true;
  const bool wasPending = root.node.state == PromiseNodeState::kPending;
  if (wasPending) {
    root.node.state = PromiseNodeState::kCancelled;
    root.node.outcome = errorOutcome(MultiQueuePromiseErrorKind::CANCELLED);
    _markRootChanged(*rootId);
  }
  ABSL_VLOG(1) << "promise root cancelled: " << _describe(*rootId)
               << " was_pending=" << wasPending << " reason=" << reason;
  return result;
}

absl::StatusOr<PromiseResultData> PromiseArena::retireFuture(
    const absl::string_view rootIdText) {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "promise retire for reclaimed root is obsolete: "
                 << _describe(*rootId);
    result.obsolete = true;
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(WARNING) << "promise retire for unknown root: " << _describe(*rootId);
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  rootIt->second.lifetimeRef = false;
  // Retire is an input of reclaimability (design §8 Reclaim candidates).
  addReclaimCandidate(*rootId);
  result.cancelled = rootIt->second.cancelled;
  ABSL_VLOG(1) << "promise root retired: " << _describe(*rootId);
  return result;
}

absl::StatusOr<PromiseResultData> PromiseArena::resolvePromiseNode(
    const absl::string_view rootIdText,
    const uint32_t index) const {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    result.obsolete = true;
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  const absl::Status indexStatus = _checkIndex(*rootId, rootIt->second, index);
  if (!indexStatus.ok()) {
    return indexStatus;
  }
  const PromiseNode& node = rootIt->second.node;
  result.nodeState = node.state;
  result.deliveryEpoch = node.deliveryEpoch;
  result.cancelled = rootIt->second.cancelled;
  result.ready = isTerminal(node.state);
  return result;
}

absl::StatusOr<PromiseResultData> PromiseArena::readFuture(
    const absl::string_view rootIdText) const {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    result.obsolete = true;
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  const PromiseRoot& root = rootIt->second;
  result.cancelled = root.cancelled;
  const PromiseNode& node = root.node;
  result.nodeState = node.state;
  result.ready = isTerminal(node.state);
  if (result.ready) {
    result.outcome = node.outcome;
  }
  return result;
}

void PromiseArena::recordTaskDequeued(
    const absl::string_view messageId,
    const uint32_t attemptCount) {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  if (!packedMessageId.ok()) {
    ABSL_VLOG(1) << "task queue message is not a promise delivery: "
                 << _describe() << " message_id=" << messageId;
    return;
  }
  const auto rootIdIt = rootByTaskMessageId_.find(*packedMessageId);
  if (rootIdIt == rootByTaskMessageId_.end()) {
    ABSL_VLOG(1) << "task queue message is not a promise delivery: "
                 << _describe() << " message_id=" << messageId;
    return;
  }
  const auto rootIt = rootsById_.find(rootIdIt->second);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(ERROR) << "promise delivery index names a missing root: "
                    << _describe(rootIdIt->second);
    return;
  }
  PromiseNode& node = rootIt->second.node;
  if (isTerminal(node.state)) {
    // A terminal node keeps the epoch it completed at, so a late replay of
    // that completion is still recognized.
    ABSL_VLOG(1) << "promise task delivered for a terminal node; epoch kept: "
                 << _describe(rootIdIt->second)
                 << " delivery_epoch=" << node.deliveryEpoch
                 << " attempt=" << attemptCount;
    return;
  }
  node.deliveryEpoch = attemptCount;
  ABSL_VLOG(1) << "promise task delivered: " << _describe(rootIdIt->second)
               << " delivery_epoch=" << attemptCount;
}

void PromiseArena::recordCallDequeued(
    const absl::string_view messageId,
    const uint32_t attemptCount) {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  const auto rootIdIt = packedMessageId.ok()
      ? rootByCallMessageId_.find(*packedMessageId)
      : rootByCallMessageId_.end();
  if (rootIdIt == rootByCallMessageId_.end()) {
    ABSL_VLOG(1) << "call queue message is not a call delivery: "
                 << _describe() << " message_id=" << messageId;
    return;
  }
  const auto rootIt = rootsById_.find(rootIdIt->second);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(ERROR) << "call delivery index names a missing root: "
                    << _describe(rootIdIt->second);
    return;
  }
  PromiseNode& node = rootIt->second.node;
  if (isTerminal(node.state)) {
    // A terminal root keeps the epoch it completed at, so a late replay of
    // that completion is still recognized.
    ABSL_VLOG(1) << "call delivered for a terminal service root; epoch "
                 << "kept: " << _describe(rootIdIt->second)
                 << " delivery_epoch=" << node.deliveryEpoch
                 << " attempt=" << attemptCount;
    return;
  }
  node.deliveryEpoch = attemptCount;
  ABSL_VLOG(1) << "call delivered: " << _describe(rootIdIt->second)
               << " delivery_epoch=" << attemptCount;
}

std::optional<PackedUuid> PromiseArena::failDroppedCall(
    const absl::string_view messageId) {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  const auto rootIdIt = packedMessageId.ok()
      ? rootByCallMessageId_.find(*packedMessageId)
      : rootByCallMessageId_.end();
  if (rootIdIt == rootByCallMessageId_.end()) {
    ABSL_VLOG(1) << "dropped call queue message is not a call delivery: "
                 << _describe() << " message_id=" << messageId;
    return std::nullopt;
  }
  const auto rootIt = rootsById_.find(rootIdIt->second);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(ERROR) << "call delivery index names a missing root: "
                    << _describe(rootIdIt->second);
    return std::nullopt;
  }
  PromiseNode& node = rootIt->second.node;
  if (node.state != PromiseNodeState::kPending) {
    ABSL_VLOG(1) << "dropped call delivery leaves a service root that is "
                 << "not pending unchanged: " << _describe(rootIdIt->second)
                 << " state=" << nodeStateName(node.state);
    return std::nullopt;
  }
  node.state = PromiseNodeState::kFulfilledError;
  node.outcome = errorOutcome(MultiQueuePromiseErrorKind::DROPPED);
  _markRootChanged(rootIdIt->second);
  ABSL_VLOG(1) << "service root failed by dropped call delivery: "
               << _describe(rootIdIt->second)
               << " delivery_epoch=" << node.deliveryEpoch;
  return rootIdIt->second;
}

absl::Status PromiseArena::completeLinkedCallRoot(
    const PackedUuid& rootId,
    const PromiseNode& serviceRootNode) {
  const auto rootIt = rootsById_.find(rootId);
  if (rootIt == rootsById_.end() ||
      rootIt->second.kind != PromiseRootKind::kCall) {
    ABSL_LOG(ERROR) << "linked completion names a missing caller root: "
                    << _describe(rootId);
    return absl::InternalError(
        absl::StrFormat(
            "%s: linked completion names no CALL root of this namespace",
            _describe(rootId)));
  }
  if (!isTerminal(serviceRootNode.state)) {
    return absl::InternalError(
        absl::StrFormat(
            "%s: linked completion from a service root that is %s",
            _describe(rootId),
            nodeStateName(serviceRootNode.state)));
  }
  PromiseNode& node = rootIt->second.node;
  if (node.state != PromiseNodeState::kPending) {
    ABSL_VLOG(1) << "linked completion leaves a caller root that is not "
                 << "pending unchanged: " << _describe(rootId)
                 << " state=" << nodeStateName(node.state);
    return absl::OkStatus();
  }
  // The answer an await of the SERVICE root gives (design §5, §7): its state
  // and outcome, with the kind, type and message its fail carried.
  node.state = serviceRootNode.state;
  node.outcome = serviceRootNode.outcome;
  // The call is settled, so it is no longer outstanding (design §9).
  if (outstandingCallCount_ > 0) {
    --outstandingCallCount_;
  }
  _markRootChanged(rootId);
  ABSL_VLOG(1) << "caller root completed by its callee: " << _describe(rootId)
               << " state=" << nodeStateName(node.state)
               << " outcome={" << describeOutcome(node.outcome) << "}";
  return absl::OkStatus();
}

absl::StatusOr<PromiseResultData> PromiseArena::abortCall(
    const absl::string_view rootIdText,
    const MultiQueuePromiseErrorKind kind,
    const PromiseCallDeliveryReadyCheck& isCallDeliveryReady) {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  PromiseResultData result;
  result.rootId = rootId->toString();
  if (_isReclaimed(*rootId)) {
    ABSL_VLOG(1) << "call abort for a reclaimed root changes nothing: "
                 << _describe(*rootId);
    return result;
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(WARNING) << "call abort for unknown root: " << _describe(*rootId);
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  PromiseRoot& root = rootIt->second;
  PromiseNode& node = root.node;
  result.cancelled = root.cancelled;
  // The apply-time re-check (design §5): the proposal may be stale.
  const char* staleReason = nullptr;
  if (root.kind != PromiseRootKind::kService) {
    staleReason = "not a SERVICE root";
  } else if (root.cancelled) {
    staleReason = "cancelled";
  } else if (node.state != PromiseNodeState::kPending) {
    staleReason = "not PENDING";
  } else if (!isCallDeliveryReady(*rootId, root)) {
    // Ready is queued and not pending: a delivery nacked back to ready is
    // not being handled, whatever its delivery epoch.
    staleReason = "its call delivery is not ready";
  }
  if (staleReason != nullptr) {
    ABSL_VLOG(1) << "call abort changes nothing: " << _describe(*rootId)
                 << " reason=" << staleReason
                 << " kind=" << MultiQueuePromiseErrorKind_Name(kind);
    return result;
  }
  node.state = PromiseNodeState::kFulfilledError;
  node.outcome = errorOutcome(kind);
  _markRootChanged(*rootId);
  ABSL_VLOG(1) << "service root aborted: " << _describe(*rootId)
               << " kind=" << MultiQueuePromiseErrorKind_Name(kind);
  result.accepted = true;
  return result;
}

std::vector<PackedUuid> PromiseArena::rootIdsOfActivation(
    const absl::string_view activationId) const {
  const absl::StatusOr<PackedUuid> packedActivationId =
      PackedUuid::parse(activationId);
  if (!packedActivationId.ok()) {
    return {};
  }
  const auto indexIt = rootIdsByActivationId_.find(*packedActivationId);
  if (indexIt == rootIdsByActivationId_.end()) {
    return {};
  }
  return std::vector<PackedUuid>(indexIt->second.begin(), indexIt->second.end());
}

absl::Status PromiseArena::reclaimServiceRoot(const PackedUuid& rootId) {
  const auto rootIt = rootsById_.find(rootId);
  if (rootIt == rootsById_.end() ||
      rootIt->second.kind != PromiseRootKind::kService ||
      !isTerminal(rootIt->second.node.state)) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: only a terminal SERVICE root is reclaimed with its CALL root",
            _describe(rootId)));
  }
  _reclaimRootUnchecked(rootIt);
  return absl::OkStatus();
}

bool PromiseArena::isCallDeliveryMessageId(
    const absl::string_view messageId) const {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  return packedMessageId.ok() && rootByCallMessageId_.contains(*packedMessageId);
}

absl::Status PromiseArena::failDroppedTask(const absl::string_view messageId) {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  if (!packedMessageId.ok()) {
    ABSL_VLOG(1) << "dropped task queue message is not a promise delivery: "
                 << _describe() << " message_id=" << messageId;
    return absl::OkStatus();
  }
  const auto rootIdIt = rootByTaskMessageId_.find(*packedMessageId);
  if (rootIdIt == rootByTaskMessageId_.end()) {
    ABSL_VLOG(1) << "dropped task queue message is not a promise delivery: "
                 << _describe() << " message_id=" << messageId;
    return absl::OkStatus();
  }
  const PackedUuid rootId = rootIdIt->second;
  const auto rootIt = rootsById_.find(rootId);
  if (rootIt == rootsById_.end()) {
    ABSL_LOG(ERROR) << "promise delivery index names a missing root: "
                    << _describe(rootId);
    return absl::InternalError(
        absl::StrFormat(
            "%s: task delivery index names a missing root", _describe(rootId)));
  }
  PromiseNode& node = rootIt->second.node;
  if (node.state != PromiseNodeState::kPending) {
    ABSL_VLOG(1) << "dropped promise delivery leaves a node that is not "
                 << "pending unchanged: " << _describe(rootId)
                 << " state=" << nodeStateName(node.state);
    return absl::OkStatus();
  }
  node.state = PromiseNodeState::kFulfilledError;
  node.outcome = errorOutcome(MultiQueuePromiseErrorKind::DROPPED);
  _markRootChanged(rootId);
  ABSL_VLOG(1) << "promise node failed by dropped delivery: "
               << _describe(rootId)
               << " delivery_epoch=" << node.deliveryEpoch;
  return absl::OkStatus();
}

absl::Status PromiseArena::reclaimRoot(const absl::string_view rootIdText) {
  const absl::StatusOr<PackedUuid> rootId = _parseRootId(rootIdText);
  if (!rootId.ok()) {
    return rootId.status();
  }
  const auto rootIt = rootsById_.find(*rootId);
  if (rootIt == rootsById_.end()) {
    return absl::NotFoundError(
        absl::StrFormat("%s: root does not exist", _describe(*rootId)));
  }
  const PromiseRoot& root = rootIt->second;
  if (root.kind != PromiseRootKind::kCreate) {
    // Reclaiming one root of a call would leave its linked root dangling
    // (design §10): a call is reclaimed as a pair by reclaimRetiredRoots.
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: a %s root is not reclaimed",
            _describe(*rootId),
            rootKindName(root.kind)));
  }
  if (root.lifetimeRef || !isTerminal(root.node.state)) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: only a retired root that is terminal can be reclaimed",
            _describe(*rootId)));
  }
  _reclaimRootUnchecked(rootIt);
  return absl::OkStatus();
}

void PromiseArena::_reclaimRootUnchecked(
    const absl::btree_map<PackedUuid, PromiseRoot>::iterator rootIt) {
  const PackedUuid rootId = rootIt->first;
  const PromiseRoot& root = rootIt->second;
  if (_hasTask(root.node)) {
    const absl::StatusOr<PackedUuid> messageId =
        PackedUuid::parse(taskDeliveryMessageId(rootId.toString(), 0));
    if (messageId.ok()) {
      rootByTaskMessageId_.erase(*messageId);
    }
  }
  _eraseFromDeadlineIndex(rootId, root);
  if (root.kind == PromiseRootKind::kCall && !isTerminal(root.node.state) &&
      outstandingCallCount_ > 0) {
    --outstandingCallCount_;
  }
  _unindexActivation(rootId, root);
  if (root.kind == PromiseRootKind::kService) {
    const absl::StatusOr<PackedUuid> messageId =
        PackedUuid::parse(callDeliveryMessageId(rootId.toString()));
    if (messageId.ok()) {
      rootByCallMessageId_.erase(*messageId);
      // The callee activation stays settled for as long as the root id is
      // tombstoned, so its late creates stay obsolete (design §8).
      currentEpochReclaimedCalleeActivationIds_.insert(*messageId);
    }
  }
  rootsById_.erase(rootIt);
  // Its waiters wake; a reclaimed root is no candidate.
  _flagRootChanged(rootId);
  reclaimCandidates_.erase(rootId);
  serviceReclaimCandidates_.erase(rootId);

  const auto [_, inserted] = currentEpochReclaimedRootIds_.insert(rootId);
  if (inserted) {
    ++currentEpochReclaimedRootCount_;
  }
  if (currentEpochReclaimedRootCount_ >= _reclaimedRootEpochCapacity()) {
    previousEpochReclaimedRootIds_.clear();
    previousEpochReclaimedRootIds_.swap(currentEpochReclaimedRootIds_);
    currentEpochReclaimedRootIds_.clear();
    currentEpochReclaimedRootCount_ = 0;
    previousEpochReclaimedCalleeActivationIds_.clear();
    previousEpochReclaimedCalleeActivationIds_.swap(
        currentEpochReclaimedCalleeActivationIds_);
    currentEpochReclaimedCalleeActivationIds_.clear();
  }
  ABSL_VLOG(1) << "promise root reclaimed: " << _describe(rootId);
}

absl::StatusOr<uint64_t> PromiseArena::reclaimExpiredRoots(
    const uint64_t budget,
    const int64_t serverTimeUnixMicros) {
  if (serverTimeUnixMicros <= 0) {
    return 0;
  }
  uint64_t reclaimedCount = 0;
  while (!promiseRootIdsByDeadline_.empty() &&
         (budget == 0 || reclaimedCount < budget)) {
    const auto deadlineIt = promiseRootIdsByDeadline_.begin();
    const int64_t deadlineUnixMicros = deadlineIt->first;
    if (deadlineUnixMicros > serverTimeUnixMicros) {
      break;
    }
    // Copied: reclaiming erases it from the set it lives in.
    const PackedUuid rootId = *deadlineIt->second.begin();
    const auto rootIt = rootsById_.find(rootId);
    if (rootIt == rootsById_.end()) {
      // The index only holds live roots: anything else is corruption.
      return absl::InternalError(
          absl::StrFormat(
              "%s: deadline index holds a root the arena does not hold "
              "(deadline_unix_micros=%d)",
              _describe(rootId),
              deadlineUnixMicros));
    }
    ABSL_VLOG(1) << "promise root past its deadline: " << _describe(rootId)
                 << " deadline_unix_micros=" << deadlineUnixMicros
                 << " server_time_unix_micros=" << serverTimeUnixMicros;
    _reclaimRootUnchecked(rootIt);
    ++reclaimedCount;
  }
  if (reclaimedCount > 0) {
    ABSL_VLOG(1) << "promise maintenance reclaimed expired roots: "
                 << _describe() << " reclaimed=" << reclaimedCount
                 << " budget=" << budget
                 << " server_time_unix_micros=" << serverTimeUnixMicros;
  }
  return reclaimedCount;
}

// The cursor phase as it was before the reclaim candidates, unchanged: the
// test oracle. Never called in production.
absl::StatusOr<uint64_t> PromiseArena::reclaimRetiredRootsByFullScanForTest(
    const uint64_t budget,
    const PromiseQueuedDeliveryCheck& isQueued,
    const PromiseLinkedServiceReclaim& linkedService) {
  uint64_t reclaimedCount = 0;
  // Visits [cursor, end) and then [begin, cursor). Stops at the first root
  // not visited once the budget is spent and leaves the cursor on it.
  const auto scan = [&](const std::optional<PackedUuid>& from,
                        const std::optional<PackedUuid>& until,
                        bool* stopped) -> absl::Status {
    auto rootIt =
        from.has_value() ? rootsById_.lower_bound(*from) : rootsById_.begin();
    while (rootIt != rootsById_.end() &&
           (!until.has_value() || rootIt->first < *until)) {
      if (budget != 0 && reclaimedCount >= budget) {
        maintenanceCursor_ = rootIt->first;
        *stopped = true;
        return absl::OkStatus();
      }
      const PackedUuid rootId = rootIt->first;
      if (!_isReclaimable(rootId, rootIt->second, isQueued, linkedService)) {
        ++rootIt;
        continue;
      }
      if (rootIt->second.kind == PromiseRootKind::kCall) {
        // The pair goes in this entry: the SERVICE root first, then its CALL
        // root, so no snapshot holds one half (design §8, §10). Copied: the
        // SERVICE root may live in this arena, and removing it moves roots.
        const PromiseLinkedRoot serviceRoot = *rootIt->second.linkedRoot;
        const absl::Status serviceStatus = linkedService.reclaim(serviceRoot);
        if (!serviceStatus.ok()) {
          return absl::InternalError(
              absl::StrFormat(
                  "%s: reclaim of the eligible service root namespace_id=%s "
                  "root_id=%s failed: %s",
                  _describe(rootId),
                  serviceRoot.namespaceId,
                  serviceRoot.rootId.toString(),
                  serviceStatus.message()));
        }
        const auto callIt = rootsById_.find(rootId);
        if (callIt == rootsById_.end()) {
          return absl::InternalError(
              absl::StrFormat(
                  "%s: caller root vanished while its service root was "
                  "reclaimed",
                  _describe(rootId)));
        }
        _reclaimRootUnchecked(callIt);
        reclaimedCount += 2;
        ABSL_VLOG(1) << "call reclaimed with its service root: "
                     << _describe(rootId)
                     << " service_namespace_id=" << serviceRoot.namespaceId
                     << " service_root_id=" << serviceRoot.rootId.toString();
        rootIt = rootsById_.upper_bound(rootId);
        continue;
      }
      const absl::Status reclaimStatus = reclaimRoot(rootId.toString());
      if (!reclaimStatus.ok()) {
        return absl::InternalError(
            absl::StrFormat(
                "%s: reclaim of an eligible root failed: %s",
                _describe(rootId),
                reclaimStatus.message()));
      }
      ++reclaimedCount;
      rootIt = rootsById_.upper_bound(rootId);
    }
    return absl::OkStatus();
  };

  const std::optional<PackedUuid> start = maintenanceCursor_;
  bool stopped = false;
  absl::Status scanStatus = scan(start, std::nullopt, &stopped);
  if (scanStatus.ok() && !stopped && start.has_value()) {
    scanStatus = scan(std::nullopt, start, &stopped);
  }
  if (!scanStatus.ok()) {
    return scanStatus;
  }
  if (reclaimedCount > 0) {
    ABSL_VLOG(1) << "promise maintenance reclaimed roots: " << _describe()
                 << " reclaimed=" << reclaimedCount << " budget=" << budget
                 << " remaining_roots=" << rootsById_.size() << " cursor="
                 << (maintenanceCursor_.has_value()
                         ? maintenanceCursor_->toString()
                         : std::string("start"));
  }
  return reclaimedCount;
}

absl::StatusOr<uint64_t> PromiseArena::reclaimRetiredRoots(
    const uint64_t budget,
    const PromiseQueuedDeliveryCheck& isQueued,
    const PromiseLinkedServiceReclaim& linkedService,
    PromiseReclaimWalkStats* const stats) {
  PromiseReclaimWalkStats unusedStats;
  PromiseReclaimWalkStats* const walk = stats != nullptr ? stats : &unusedStats;
  uint64_t reclaimedCount = 0;
  const std::optional<PackedUuid> start = maintenanceCursor_;
  // Design §8 invariant 2: the cursor depends only on rootsById_ and on what
  // was reclaimed, never on the candidates. The full scan visits
  // [start, end) and then [begin, start), and stops at the first root it
  // reaches once the budget is spent. That root is the successor in
  // rootsById_ of the last root reclaimed (upper_bound), or, when that is
  // the end of the first range, the first root of the second range if it is
  // before `start`. When the budget does not stop the walk, the cursor stays.
  const auto stopAfter = [&](const PackedUuid& lastReclaimed,
                             const bool secondRange) {
    const auto nextIt = rootsById_.upper_bound(lastReclaimed);
    if (!secondRange) {
      if (nextIt != rootsById_.end()) {
        maintenanceCursor_ = nextIt->first;
        walk->budgetStopped = true;
        return;
      }
      if (!start.has_value()) {
        return;
      }
      walk->firstRangeEndedOnBudget = true;
      const auto firstIt = rootsById_.begin();
      if (firstIt != rootsById_.end() && firstIt->first < *start) {
        maintenanceCursor_ = firstIt->first;
        walk->budgetStopped = true;
      }
      return;
    }
    if (nextIt != rootsById_.end() && nextIt->first < *start) {
      maintenanceCursor_ = nextIt->first;
      walk->budgetStopped = true;
    }
  };

  for (const bool secondRange : {false, true}) {
    if (secondRange && !start.has_value()) {
      break;
    }
    auto candidateIt = !secondRange && start.has_value()
        ? reclaimCandidates_.lower_bound(*start)
        : reclaimCandidates_.begin();
    while (candidateIt != reclaimCandidates_.end() &&
           (!secondRange || *candidateIt < *start)) {
      ++walk->candidatesVisited;
      // Copied: reclaiming erases it from the set it lives in.
      const PackedUuid rootId = *candidateIt;
      const auto rootIt = rootsById_.find(rootId);
      if (rootIt == rootsById_.end() ||
          !_isReclaimable(rootId, rootIt->second, isQueued, linkedService)) {
        // Stale or not yet reclaimable: a later event adds it again.
        candidateIt = reclaimCandidates_.erase(candidateIt);
        continue;
      }
      if (rootIt->second.kind == PromiseRootKind::kCall) {
        // The pair goes in this entry: the SERVICE root first, then its CALL
        // root, so no snapshot holds one half (design §8, §10). Copied: the
        // SERVICE root may live in this arena, and removing it moves roots.
        const PromiseLinkedRoot serviceRoot = *rootIt->second.linkedRoot;
        const absl::Status serviceStatus = linkedService.reclaim(serviceRoot);
        if (!serviceStatus.ok()) {
          ABSL_LOG(ERROR) << "reclaim of an eligible service root failed: "
                          << _describe(rootId)
                          << " service_namespace_id=" << serviceRoot.namespaceId
                          << " service_root_id=" << serviceRoot.rootId.toString()
                          << " status=" << serviceStatus;
          return absl::InternalError(
              absl::StrFormat(
                  "%s: reclaim of the eligible service root namespace_id=%s "
                  "root_id=%s failed: %s",
                  _describe(rootId),
                  serviceRoot.namespaceId,
                  serviceRoot.rootId.toString(),
                  serviceStatus.message()));
        }
        const auto callIt = rootsById_.find(rootId);
        if (callIt == rootsById_.end()) {
          ABSL_LOG(ERROR) << "caller root vanished while its service root was "
                          << "reclaimed: " << _describe(rootId);
          return absl::InternalError(
              absl::StrFormat(
                  "%s: caller root vanished while its service root was "
                  "reclaimed",
                  _describe(rootId)));
        }
        _reclaimRootUnchecked(callIt);
        reclaimedCount += 2;
        if (budget != 0 && reclaimedCount > budget) {
          walk->pairOvershotBudget = true;
        }
        ABSL_VLOG(1) << "call reclaimed with its service root: "
                     << _describe(rootId)
                     << " service_namespace_id=" << serviceRoot.namespaceId
                     << " service_root_id=" << serviceRoot.rootId.toString();
      } else {
        const absl::Status reclaimStatus = reclaimRoot(rootId.toString());
        if (!reclaimStatus.ok()) {
          ABSL_LOG(ERROR) << "reclaim of an eligible root failed: "
                          << _describe(rootId) << " status=" << reclaimStatus;
          return absl::InternalError(
              absl::StrFormat(
                  "%s: reclaim of an eligible root failed: %s",
                  _describe(rootId),
                  reclaimStatus.message()));
        }
        ++reclaimedCount;
      }
      if (secondRange) {
        walk->reclaimedAfterWrap = true;
      }
      if (budget != 0 && reclaimedCount >= budget) {
        stopAfter(rootId, secondRange);
        _logReclaimed(reclaimedCount, budget);
        return reclaimedCount;
      }
      candidateIt = reclaimCandidates_.upper_bound(rootId);
    }
  }
  _logReclaimed(reclaimedCount, budget);
  return reclaimedCount;
}

void PromiseArena::_logReclaimed(
    const uint64_t reclaimedCount,
    const uint64_t budget) const {
  if (reclaimedCount == 0) {
    return;
  }
  ABSL_VLOG(1) << "promise maintenance reclaimed roots: " << _describe()
               << " reclaimed=" << reclaimedCount << " budget=" << budget
               << " remaining_roots=" << rootsById_.size()
               << " remaining_candidates=" << reclaimCandidates_.size()
               << " cursor="
               << (maintenanceCursor_.has_value()
                       ? maintenanceCursor_->toString()
                       : std::string("start"));
}

void PromiseArena::addReclaimCandidate(const PackedUuid& rootId) {
  const auto rootIt = rootsById_.find(rootId);
  if (rootIt == rootsById_.end()) {
    return;
  }
  if (rootIt->second.kind == PromiseRootKind::kService) {
    serviceReclaimCandidates_.insert(rootId);
    return;
  }
  reclaimCandidates_.insert(rootId);
}

const ReclaimCandidateSet<>& PromiseArena::reclaimCandidates() const {
  return reclaimCandidates_;
}

const ReclaimCandidateSet<>& PromiseArena::serviceReclaimCandidates() const {
  return serviceReclaimCandidates_;
}

std::vector<PromiseLinkedRoot> PromiseArena::takeServiceRootCandidates(
    uint64_t* const visitCount) {
  std::vector<PromiseLinkedRoot> callRoots;
  for (const PackedUuid& rootId : serviceReclaimCandidates_) {
    ++*visitCount;
    const auto rootIt = rootsById_.find(rootId);
    if (rootIt != rootsById_.end() && rootIt->second.linkedRoot.has_value()) {
      callRoots.push_back(*rootIt->second.linkedRoot);
    }
  }
  serviceReclaimCandidates_.clear();
  return callRoots;
}

void PromiseArena::rebuildReclaimCandidates(
    const PromiseQueuedDeliveryCheck& isQueued,
    const PromiseLinkedServiceReclaim& linkedService) {
  reclaimCandidates_.clear();
  serviceReclaimCandidates_.clear();
  for (const auto& [rootId, root] : rootsById_) {
    const bool reclaimable = root.kind == PromiseRootKind::kService
        ? linkedService.isReclaimable &&
              linkedService.isReclaimable(PromiseLinkedRoot{
                  .namespaceId = namespaceKey_.namespaceId, .rootId = rootId})
        : _isReclaimable(rootId, root, isQueued, linkedService);
    if (reclaimable) {
      addReclaimCandidate(rootId);
    }
  }
}

bool PromiseArena::isReclaimable(
    const PackedUuid& rootId,
    const PromiseQueuedDeliveryCheck& isQueued,
    const PromiseLinkedServiceReclaim& linkedService) const {
  const auto rootIt = rootsById_.find(rootId);
  return rootIt != rootsById_.end() &&
         _isReclaimable(rootId, rootIt->second, isQueued, linkedService);
}

std::optional<PackedUuid> PromiseArena::findRootByTaskMessageId(
    const absl::string_view messageId) const {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  if (!packedMessageId.ok()) {
    return std::nullopt;
  }
  const auto rootIdIt = rootByTaskMessageId_.find(*packedMessageId);
  if (rootIdIt == rootByTaskMessageId_.end()) {
    return std::nullopt;
  }
  return rootIdIt->second;
}

const std::optional<PackedUuid>& PromiseArena::maintenanceCursor() const {
  return maintenanceCursor_;
}

bool PromiseArena::isTaskDeliveryMessageId(
    const absl::string_view messageId) const {
  const absl::StatusOr<PackedUuid> packedMessageId = PackedUuid::parse(messageId);
  return packedMessageId.ok() && rootByTaskMessageId_.contains(*packedMessageId);
}

void PromiseArena::markAllRootsChanged() {
  // What the reads answer changed, not what a tick may reclaim: no
  // candidates.
  for (const auto& [rootId, unusedRoot] : rootsById_) {
    _flagRootChanged(rootId);
  }
}

void PromiseArena::_markRootChanged(const PackedUuid& rootId) {
  _flagRootChanged(rootId);
  addReclaimCandidate(rootId);
}

void PromiseArena::_flagRootChanged(const PackedUuid& rootId) {
  const bool wasEmpty = changedRootIds_.empty();
  changedRootIds_.insert(rootId);
  if (wasEmpty && changedArenaSink_ != nullptr) {
    changedArenaSink_->namespaceKeys.push_back(namespaceKey_);
  }
}

void PromiseArena::attachChangedArenaSink(PromiseChangedArenaSink* const sink) {
  changedArenaSink_ = sink;
  if (changedArenaSink_ != nullptr && !changedRootIds_.empty()) {
    changedArenaSink_->namespaceKeys.push_back(namespaceKey_);
  }
}

std::vector<std::string> PromiseArena::takeChangedRootIds() {
  std::vector<std::string> rootIds;
  rootIds.reserve(changedRootIds_.size());
  for (const PackedUuid& rootId : changedRootIds_) {
    rootIds.push_back(rootId.toString());
  }
  changedRootIds_.clear();
  return rootIds;
}

MultiQueuePromiseNamespaceEntry PromiseArena::buildSnapshotEntry() const {
  MultiQueuePromiseNamespaceEntry entry;
  entry.mutable_namespace_key()->set_job_id(namespaceKey_.jobId);
  entry.mutable_namespace_key()->set_namespace_id(namespaceKey_.namespaceId);
  for (const std::string& nodeId : nodeIds_) {
    entry.add_node_ids_sorted(nodeId);
  }
  // B-tree iteration is ordered by packed UUID bytes.
  for (const PackedUuid& rootId : currentEpochReclaimedRootIds_) {
    entry.add_current_epoch_reclaimed_root_ids_sorted(rootId.toString());
  }
  for (const PackedUuid& rootId : previousEpochReclaimedRootIds_) {
    entry.add_previous_epoch_reclaimed_root_ids_sorted(rootId.toString());
  }
  entry.set_current_epoch_reclaimed_root_count(currentEpochReclaimedRootCount_);
  for (const PackedUuid& activationId : currentEpochReclaimedCalleeActivationIds_) {
    entry.add_current_epoch_reclaimed_callee_activation_ids_sorted(
        activationId.toString());
  }
  for (const PackedUuid& activationId : previousEpochReclaimedCalleeActivationIds_) {
    entry.add_previous_epoch_reclaimed_callee_activation_ids_sorted(
        activationId.toString());
  }
  if (maintenanceCursor_.has_value()) {
    entry.set_maintenance_cursor_root_id(maintenanceCursor_->toString());
  }
  for (const auto& [rootId, root] : rootsById_) {
    MultiQueuePromiseRootEntry* rootEntry = entry.add_roots_sorted_by_root_id();
    rootEntry->set_root_id(rootId.toString());
    rootEntry->set_record_version(kPromiseRootRecordVersion);
    rootEntry->set_lifetime_ref(root.lifetimeRef);
    rootEntry->set_cancelled(root.cancelled);
    rootEntry->set_created_unix_micros(root.createdUnixMicros);
    if (root.deadlineUnixMicros.has_value()) {
      rootEntry->set_deadline_unix_micros(*root.deadlineUnixMicros);
    }
    // PromiseRootKind values match the proto enum.
    rootEntry->set_kind(static_cast<MultiQueuePromiseRootKind>(root.kind));
    if (root.linkedRoot.has_value()) {
      rootEntry->set_linked_namespace_id(root.linkedRoot->namespaceId);
      rootEntry->set_linked_root_id(root.linkedRoot->rootId.toString());
    }
    rootEntry->set_activation_id(root.activationId);
    rootEntry->set_call_link(root.callLink);
    MultiQueuePromiseNodeRecord* record = rootEntry->add_nodes();
    record->set_state(static_cast<MultiQueuePromiseNodeState>(root.node.state));
    if (root.node.outcome.has_value()) {
      *record->mutable_outcome() = *root.node.outcome;
    }
    record->set_task_spec(root.node.taskSpec);
    record->set_delivery_epoch(root.node.deliveryEpoch);
  }
  // Ordered by name.
  for (const auto& [callLink, record] : callLinksByName_) {
    MultiQueuePromiseCallLinkEntry* linkEntry =
        entry.add_call_links_sorted_by_name();
    linkEntry->set_call_link(callLink);
    linkEntry->set_service_port(record.servicePort);
    for (const std::string& namespaceId : record.producerNamespaceIds) {
      linkEntry->add_producer_namespace_ids_sorted(namespaceId);
    }
  }
  return entry;
}

absl::StatusOr<PromiseArena> PromiseArena::restoreFromSnapshotEntry(
    const MultiQueuePromiseNamespaceEntry& entry) {
  if (!entry.has_namespace_key()) {
    return absl::InvalidArgumentError(
        "snapshot promise namespace entry missing namespace_key");
  }
  PromiseArena arena(PromiseNamespaceKey{
      .jobId = entry.namespace_key().job_id(),
      .namespaceId = entry.namespace_key().namespace_id(),
  });
  const std::string context = arena._describe();

  const absl::StatusOr<std::vector<PackedUuid>> nodeIds =
      parseSortedUuids(entry.node_ids_sorted(), "node_ids_sorted", context);
  if (!nodeIds.ok()) {
    return nodeIds.status();
  }
  // Node ids may be UUID text in any case. Node bindings are keyed by the id
  // text, so restore keeps the text as given.
  for (const std::string& nodeId : entry.node_ids_sorted()) {
    arena.nodeIds_.insert(nodeId);
  }

  const absl::StatusOr<std::vector<PackedUuid>> currentTombstones =
      parseSortedUuids(
          entry.current_epoch_reclaimed_root_ids_sorted(),
          "current_epoch_reclaimed_root_ids_sorted",
          context);
  if (!currentTombstones.ok()) {
    return currentTombstones.status();
  }
  const absl::StatusOr<std::vector<PackedUuid>> previousTombstones =
      parseSortedUuids(
          entry.previous_epoch_reclaimed_root_ids_sorted(),
          "previous_epoch_reclaimed_root_ids_sorted",
          context);
  if (!previousTombstones.ok()) {
    return previousTombstones.status();
  }
  arena.currentEpochReclaimedRootIds_.insert(
      currentTombstones->begin(), currentTombstones->end());
  for (const PackedUuid& rootId : *previousTombstones) {
    if (arena.currentEpochReclaimedRootIds_.contains(rootId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s: reclaimed root id %s is in both tombstone epochs",
              context,
              rootId.toString()));
    }
    arena.previousEpochReclaimedRootIds_.insert(rootId);
  }
  if (entry.current_epoch_reclaimed_root_count() <
      arena.currentEpochReclaimedRootIds_.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s: current_epoch_reclaimed_root_count=%d is below its "
            "%d tombstones",
            context,
            entry.current_epoch_reclaimed_root_count(),
            arena.currentEpochReclaimedRootIds_.size()));
  }
  arena.currentEpochReclaimedRootCount_ =
      entry.current_epoch_reclaimed_root_count();

  const absl::StatusOr<std::vector<PackedUuid>> currentActivations =
      parseSortedUuids(
          entry.current_epoch_reclaimed_callee_activation_ids_sorted(),
          "current_epoch_reclaimed_callee_activation_ids_sorted",
          context);
  if (!currentActivations.ok()) {
    return currentActivations.status();
  }
  const absl::StatusOr<std::vector<PackedUuid>> previousActivations =
      parseSortedUuids(
          entry.previous_epoch_reclaimed_callee_activation_ids_sorted(),
          "previous_epoch_reclaimed_callee_activation_ids_sorted",
          context);
  if (!previousActivations.ok()) {
    return previousActivations.status();
  }
  // Each one went in with a reclaimed root id of the same epoch, so an epoch
  // never holds more of them than of root ids.
  if (currentActivations->size() > arena.currentEpochReclaimedRootIds_.size() ||
      previousActivations->size() > arena.previousEpochReclaimedRootIds_.size()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s: an epoch holds more reclaimed callee activation ids "
            "than reclaimed root ids",
            context));
  }
  arena.currentEpochReclaimedCalleeActivationIds_.insert(
      currentActivations->begin(), currentActivations->end());
  for (const PackedUuid& activationId : *previousActivations) {
    if (arena.currentEpochReclaimedCalleeActivationIds_.contains(activationId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s: reclaimed callee activation id %s is in both "
              "tombstone epochs",
              context,
              activationId.toString()));
    }
    arena.previousEpochReclaimedCalleeActivationIds_.insert(activationId);
  }

  if (!entry.maintenance_cursor_root_id().empty()) {
    const absl::StatusOr<PackedUuid> cursor =
        PackedUuid::parse(entry.maintenance_cursor_root_id());
    if (!cursor.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has invalid maintenance_cursor_root_id=%s: %s",
              context,
              entry.maintenance_cursor_root_id(),
              cursor.status().message()));
    }
    arena.maintenanceCursor_ = *cursor;
  }

  const absl::Status callLinkStatus = arena._restoreCallLinks(entry);
  if (!callLinkStatus.ok()) {
    return callLinkStatus;
  }

  std::optional<PackedUuid> previousRootId;
  for (const MultiQueuePromiseRootEntry& rootEntry :
       entry.roots_sorted_by_root_id()) {
    const absl::StatusOr<PackedUuid> rootId = PackedUuid::parse(rootEntry.root_id());
    if (!rootId.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has invalid root_id=%s: %s",
              context,
              rootEntry.root_id(),
              rootId.status().message()));
    }
    if (previousRootId.has_value() && !(*previousRootId < *rootId)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has duplicate or unsorted root_id=%s",
              context,
              rootEntry.root_id()));
    }
    previousRootId = *rootId;
    const absl::Status rootStatus = arena._restoreRoot(*rootId, rootEntry);
    if (!rootStatus.ok()) {
      return rootStatus;
    }
  }
  ABSL_LOG(INFO) << "promise namespace restored: " << context
                 << " node_count=" << arena.nodeIds_.size()
                 << " root_count=" << arena.rootsById_.size();
  return arena;
}

absl::Status PromiseArena::_restoreCallLinks(
    const MultiQueuePromiseNamespaceEntry& entry) {
  const std::string context = _describe();
  const std::string* previousName = nullptr;
  for (const MultiQueuePromiseCallLinkEntry& linkEntry :
       entry.call_links_sorted_by_name()) {
    if (linkEntry.call_link().empty() || linkEntry.service_port().empty()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has a call link with an empty name or service port: "
              "call_link=%s",
              context,
              linkEntry.call_link()));
    }
    if (previousName != nullptr && !(*previousName < linkEntry.call_link())) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s has duplicate or unsorted call_link=%s",
              context,
              linkEntry.call_link()));
    }
    previousName = &linkEntry.call_link();
    PromiseCallLinkRecord record{.servicePort = linkEntry.service_port()};
    const std::string* previousProducer = nullptr;
    for (const std::string& namespaceId :
         linkEntry.producer_namespace_ids_sorted()) {
      if (!isCanonicalUuid(namespaceId)) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s call_link=%s has producer namespace_id=%s that is "
                "not canonical lowercase UUID text",
                context,
                linkEntry.call_link(),
                namespaceId));
      }
      if (previousProducer != nullptr && !(*previousProducer < namespaceId)) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "snapshot %s call_link=%s has duplicate or unsorted producer "
                "namespace_id=%s",
                context,
                linkEntry.call_link(),
                namespaceId));
      }
      previousProducer = &namespaceId;
      record.producerNamespaceIds.insert(namespaceId);
    }
    if (record.producerNamespaceIds.empty()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s call_link=%s has no producer namespace",
              context,
              linkEntry.call_link()));
    }
    callLinksByName_.emplace(linkEntry.call_link(), std::move(record));
  }
  return absl::OkStatus();
}

absl::Status PromiseArena::_restoreRoot(
    const PackedUuid& rootId,
    const MultiQueuePromiseRootEntry& rootEntry) {
  const std::string context = _describe(rootId);
  if (rootEntry.record_version() != kPromiseRootRecordVersion) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s has unknown record_version=%d",
            context,
            rootEntry.record_version()));
  }
  // A root is one node (design §4, §10): a root expanded before expansion
  // was removed holds more and does not restore.
  if (rootEntry.nodes_size() != 1) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s has %d nodes; a root holds exactly one",
            context,
            rootEntry.nodes_size()));
  }

  const std::optional<PromiseRootKind> kind = fromProtoRootKind(rootEntry.kind());
  if (!kind.has_value()) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s has unknown root kind=%d",
            context,
            static_cast<int>(rootEntry.kind())));
  }

  PromiseRoot root;
  root.kind = *kind;
  root.activationId = rootEntry.activation_id();
  root.callLink = rootEntry.call_link();
  // Each kind carries exactly the fields its command writes; anything else
  // is an arena this component could not have produced (design §1, §10).
  const bool hasLink = !rootEntry.linked_namespace_id().empty() ||
                       !rootEntry.linked_root_id().empty();
  if (*kind == PromiseRootKind::kCreate) {
    if (hasLink || !rootEntry.call_link().empty()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a CREATE root with a linked root or call link",
              context));
    }
  } else {
    if (!isCanonicalUuid(rootEntry.linked_namespace_id())) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a %s root whose linked_namespace_id=%s is not "
              "canonical lowercase UUID text",
              context,
              rootKindName(*kind),
              rootEntry.linked_namespace_id()));
    }
    const absl::StatusOr<PackedUuid> linkedRootId =
        PackedUuid::parse(rootEntry.linked_root_id());
    if (!linkedRootId.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a %s root with invalid linked_root_id=%s",
              context,
              rootKindName(*kind),
              rootEntry.linked_root_id()));
    }
    root.linkedRoot = PromiseLinkedRoot{
        .namespaceId = rootEntry.linked_namespace_id(),
        .rootId = *linkedRootId,
    };
    if (!rootEntry.nodes(0).task_spec().empty()) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a %s root with a task",
              context,
              rootKindName(*kind)));
    }
    if (*kind == PromiseRootKind::kCall &&
        (rootEntry.activation_id().empty() || rootEntry.call_link().empty())) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a CALL root without an activation id or call link",
              context));
    }
    if (*kind == PromiseRootKind::kService &&
        (!rootEntry.activation_id().empty() || !rootEntry.call_link().empty() ||
         rootEntry.lifetime_ref())) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "snapshot %s is a SERVICE root with an activation id, a call "
              "link, or a lifetime reference",
              context));
    }
  }
  root.lifetimeRef = rootEntry.lifetime_ref();
  root.cancelled = rootEntry.cancelled();
  root.createdUnixMicros = rootEntry.created_unix_micros();
  if (rootEntry.has_deadline_unix_micros()) {
    root.deadlineUnixMicros = rootEntry.deadline_unix_micros();
  }
  const MultiQueuePromiseNodeRecord& record = rootEntry.nodes(0);
  const std::optional<PromiseNodeState> state = fromProtoNodeState(record.state());
  if (!state.has_value()) {
    // EXPANDED (2) is unknown since expansion was removed.
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s has unknown node state=%d",
            context,
            static_cast<int>(record.state())));
  }
  if (*state == PromiseNodeState::kPending && record.has_outcome()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("snapshot %s is PENDING but has an outcome", context));
  }
  // Every failure has a kind (design §10); type name and message may come
  // with any kind (model §7.4).
  if (!MultiQueuePromiseErrorKind_IsValid(record.outcome().error_kind())) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s has unknown error_kind=%d",
            context,
            static_cast<int>(record.outcome().error_kind())));
  }
  if ((*state == PromiseNodeState::kFulfilledError ||
       *state == PromiseNodeState::kCancelled) &&
      record.outcome().error_kind() ==
          MultiQueuePromiseErrorKind::PROMISE_ERROR_KIND_UNSPECIFIED) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "snapshot %s is %s with an error outcome of no kind",
            context,
            nodeStateName(*state)));
  }
  root.node.state = *state;
  if (record.has_outcome()) {
    root.node.outcome = record.outcome();
  }
  root.node.taskSpec = record.task_spec();
  root.node.deliveryEpoch = record.delivery_epoch();

  // Rebuild the derived state: the task message index.
  const std::string rootIdText = rootId.toString();
  if (_hasTask(root.node)) {
    const absl::StatusOr<PackedUuid> messageId =
        PackedUuid::parse(taskDeliveryMessageId(rootIdText, 0));
    if (!messageId.ok()) {
      return absl::InternalError(
          absl::StrFormat("%s: derived task delivery id is not a UUID", context));
    }
    rootByTaskMessageId_.insert_or_assign(*messageId, rootId);
  }
  if (_isDeadlineIndexed(root)) {
    promiseRootIdsByDeadline_[*root.deadlineUnixMicros].insert(rootId);
  }
  if (root.kind == PromiseRootKind::kCall && !isTerminal(root.node.state)) {
    ++outstandingCallCount_;
  }
  if (root.kind == PromiseRootKind::kService) {
    const absl::StatusOr<PackedUuid> messageId =
        PackedUuid::parse(callDeliveryMessageId(rootIdText));
    if (!messageId.ok()) {
      return absl::InternalError(
          absl::StrFormat("%s: derived call delivery id is not a UUID", context));
    }
    rootByCallMessageId_.insert_or_assign(*messageId, rootId);
  }
  _indexActivation(rootId, root);
  rootsById_.emplace(rootId, std::move(root));
  return absl::OkStatus();
}

std::string PromiseArena::debugString() const {
  std::string text = absl::StrFormat(
      "namespace job_id=%s namespace_id=%s task_queue_id=%s\n",
      namespaceKey_.jobId,
      namespaceKey_.namespaceId,
      taskQueueId_);
  for (const std::string& nodeId : nodeIds_) {
    absl::StrAppend(&text, "node_id ", nodeId, "\n");
  }
  for (const PackedUuid& rootId : currentEpochReclaimedRootIds_) {
    absl::StrAppend(&text, "reclaimed_current ", rootId.toString(), "\n");
  }
  for (const PackedUuid& rootId : previousEpochReclaimedRootIds_) {
    absl::StrAppend(&text, "reclaimed_previous ", rootId.toString(), "\n");
  }
  for (const PackedUuid& activationId : currentEpochReclaimedCalleeActivationIds_) {
    absl::StrAppend(
        &text, "reclaimed_callee_activation_current ", activationId.toString(), "\n");
  }
  for (const PackedUuid& activationId : previousEpochReclaimedCalleeActivationIds_) {
    absl::StrAppend(
        &text, "reclaimed_callee_activation_previous ", activationId.toString(), "\n");
  }
  absl::StrAppend(
      &text,
      "reclaimed_current_count ",
      currentEpochReclaimedRootCount_,
      "\nmaintenance_cursor ",
      maintenanceCursor_.has_value() ? maintenanceCursor_->toString()
                                     : std::string("start"),
      "\noutstanding_calls ",
      outstandingCallCount_,
      "\n");
  for (const auto& [callLink, record] : callLinksByName_) {
    absl::StrAppend(
        &text,
        "call_link ",
        callLink,
        " service_port=",
        record.servicePort,
        " producers=",
        absl::StrJoin(record.producerNamespaceIds, ","),
        "\n");
  }
  for (const auto& [rootId, root] : rootsById_) {
    absl::StrAppend(
        &text,
        absl::StrFormat(
            "root %s kind=%s lifetime_ref=%d cancelled=%d created=%d "
            "deadline=%s activation_id=%s call_link=%s linked=%s\n",
            rootId.toString(),
            rootKindName(root.kind),
            root.lifetimeRef ? 1 : 0,
            root.cancelled ? 1 : 0,
            root.createdUnixMicros,
            root.deadlineUnixMicros.has_value()
                ? absl::StrCat(*root.deadlineUnixMicros)
                : std::string("none"),
            root.activationId,
            root.callLink,
            root.linkedRoot.has_value()
                ? absl::StrCat(
                      root.linkedRoot->namespaceId,
                      "/",
                      root.linkedRoot->rootId.toString())
                : std::string("none")));
    absl::StrAppend(
        &text,
        absl::StrFormat(
            "  node state=%s epoch=%d task=%s outcome={%s}\n",
            nodeStateName(root.node.state),
            root.node.deliveryEpoch,
            absl::CHexEscape(root.node.taskSpec),
            describeOutcome(root.node.outcome)));
  }
  return text;
}

absl::StatusOr<PackedUuid> PromiseArena::_parseRootId(
    const absl::string_view rootId) const {
  const absl::StatusOr<PackedUuid> packed = PackedUuid::parse(rootId);
  if (!packed.ok()) {
    ABSL_LOG(WARNING) << "promise command with malformed root_id: "
                      << _describe() << " root_id=" << rootId;
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s: root_id must be a valid UUID: %s", _describe(), rootId));
  }
  return *packed;
}

bool PromiseArena::_isReclaimed(const PackedUuid& rootId) const {
  return currentEpochReclaimedRootIds_.contains(rootId) ||
         previousEpochReclaimedRootIds_.contains(rootId);
}

absl::Status PromiseArena::_checkIndex(
    const PackedUuid& rootId,
    const PromiseRoot& root,
    const uint32_t index) const {
  // A root is one node, at index 0 (design §4).
  if (index != 0) {
    ABSL_LOG(WARNING) << "promise command index names no node: "
                      << _describe(rootId, index);
    return absl::NotFoundError(
        absl::StrFormat(
            "%s: a root has one node, at index 0", _describe(rootId, index)));
  }
  return absl::OkStatus();
}

bool PromiseArena::_hasDelivery(const PromiseRoot& root) {
  return _hasTask(root.node) || root.kind == PromiseRootKind::kService;
}

bool PromiseArena::_isSettledCalleeActivation(
    const absl::string_view activationId) const {
  const absl::StatusOr<PackedUuid> messageId = PackedUuid::parse(activationId);
  if (!messageId.ok()) {
    return false;
  }
  if (currentEpochReclaimedCalleeActivationIds_.contains(*messageId) ||
      previousEpochReclaimedCalleeActivationIds_.contains(*messageId)) {
    return true;
  }
  const auto rootIdIt = rootByCallMessageId_.find(*messageId);
  if (rootIdIt == rootByCallMessageId_.end()) {
    return false;
  }
  const auto rootIt = rootsById_.find(rootIdIt->second);
  if (rootIt == rootsById_.end()) {
    return false;
  }
  return rootIt->second.cancelled || isTerminal(rootIt->second.node.state);
}

absl::Status PromiseArena::_checkEpoch(
    const PackedUuid& rootId,
    const PromiseRoot& root,
    const uint32_t epoch) const {
  const PromiseNode& node = root.node;
  if (_hasDelivery(root) && node.deliveryEpoch == 0) {
    ABSL_LOG(WARNING) << "promise command before the node task was delivered: "
                      << _describe(rootId);
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: the node task has not been delivered yet, so no epoch is valid",
            _describe(rootId)));
  }
  if (epoch < node.deliveryEpoch) {
    ABSL_LOG(WARNING) << "promise command with stale epoch: "
                      << _describe(rootId) << " epoch=" << epoch
                      << " delivery_epoch=" << node.deliveryEpoch;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: epoch %d is older than delivery epoch %d; the task was "
            "redelivered",
            _describe(rootId),
            epoch,
            node.deliveryEpoch));
  }
  if (epoch > node.deliveryEpoch) {
    ABSL_LOG(WARNING) << "promise command with epoch ahead of delivery: "
                      << _describe(rootId) << " epoch=" << epoch
                      << " delivery_epoch=" << node.deliveryEpoch;
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s: epoch %d is ahead of delivery epoch %d",
            _describe(rootId),
            epoch,
            node.deliveryEpoch));
  }
  return absl::OkStatus();
}

absl::Status PromiseArena::_checkOutstandingTasks(
    const PackedUuid& rootId,
    const uint64_t queuedTaskCount,
    const uint64_t newTaskCount,
    const PromiseLimits& limits) const {
  const uint64_t outstanding = queuedTaskCount + newTaskCount;
  if (exceeds(outstanding, limits.maxOutstandingTasksPerNamespace)) {
    ABSL_LOG(WARNING) << "promise command over outstanding task quota: "
                      << _describe(rootId);
    return absl::ResourceExhaustedError(
        absl::StrFormat(
            "%s: %d outstanding tasks would exceed "
            "max_outstanding_tasks_per_namespace=%d",
            _describe(rootId),
            outstanding,
            limits.maxOutstandingTasksPerNamespace));
  }
  return absl::OkStatus();
}

bool PromiseArena::_hasTask(const PromiseNode& node) {
  return !node.taskSpec.empty();
}

bool PromiseArena::_isDeadlineIndexed(const PromiseRoot& root) {
  // A call delivery counts as the callee root's task, and the caller root
  // ends through its callee, so neither root of a call expires by deadline
  // (design §8).
  return root.kind == PromiseRootKind::kCreate &&
         root.deadlineUnixMicros.has_value() && !_hasTask(root.node);
}

void PromiseArena::_eraseFromDeadlineIndex(
    const PackedUuid& rootId,
    const PromiseRoot& root) {
  if (!root.deadlineUnixMicros.has_value()) {
    return;
  }
  const auto deadlineIt =
      promiseRootIdsByDeadline_.find(*root.deadlineUnixMicros);
  if (deadlineIt == promiseRootIdsByDeadline_.end()) {
    return;
  }
  deadlineIt->second.erase(rootId);
  if (deadlineIt->second.empty()) {
    promiseRootIdsByDeadline_.erase(deadlineIt);
  }
}

std::string PromiseArena::_describe() const {
  return absl::StrFormat(
      "promise namespace job_id=%s namespace_id=%s",
      namespaceKey_.jobId,
      namespaceKey_.namespaceId);
}

std::string PromiseArena::_describe(const PackedUuid& rootId) const {
  return absl::StrFormat("%s root_id=%s", _describe(), rootId.toString());
}

std::string PromiseArena::_describe(
    const PackedUuid& rootId,
    const uint32_t index) const {
  return absl::StrFormat("%s index=%d", _describe(rootId), index);
}

bool PromiseArena::_isReclaimable(
    const PackedUuid& rootId,
    const PromiseRoot& root,
    const PromiseQueuedDeliveryCheck& isQueued,
    const PromiseLinkedServiceReclaim& linkedService) const {
  if (root.kind == PromiseRootKind::kService || root.lifetimeRef ||
      !isTerminal(root.node.state)) {
    return false;
  }
  if (root.kind == PromiseRootKind::kCall) {
    // A CALL root has no task; it goes only with its SERVICE root (design
    // §8 Call root reclaim).
    return root.linkedRoot.has_value() && linkedService.isReclaimable &&
           linkedService.isReclaimable(*root.linkedRoot);
  }
  // A delivery still in the task queue would lose its node; the root waits
  // until the queue acks or drops it.
  return !_hasTask(root.node) ||
         !isQueued(taskDeliveryMessageId(rootId.toString(), 0));
}

void PromiseArena::_indexActivation(
    const PackedUuid& rootId,
    const PromiseRoot& root) {
  const absl::StatusOr<PackedUuid> activationId =
      PackedUuid::parse(root.activationId);
  if (activationId.ok()) {
    rootIdsByActivationId_[*activationId].insert(rootId);
  }
}

void PromiseArena::_unindexActivation(
    const PackedUuid& rootId,
    const PromiseRoot& root) {
  const absl::StatusOr<PackedUuid> activationId =
      PackedUuid::parse(root.activationId);
  if (!activationId.ok()) {
    return;
  }
  const auto indexIt = rootIdsByActivationId_.find(*activationId);
  if (indexIt == rootIdsByActivationId_.end()) {
    return;
  }
  indexIt->second.erase(rootId);
  if (indexIt->second.empty()) {
    rootIdsByActivationId_.erase(indexIt);
  }
}

uint32_t PromiseArena::_reclaimedRootEpochCapacity() {
  const int32_t configuredCapacity =
      FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity;
  return configuredCapacity > 0 ? static_cast<uint32_t>(configuredCapacity) : 1U;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
