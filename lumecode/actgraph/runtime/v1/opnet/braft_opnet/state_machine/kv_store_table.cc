#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/kv_store_table.h"

#include <cstdint>
#include <optional>
#include <string>
#include <utility>

#include "absl/container/btree_set.h"
#include "absl/log/absl_log.h"
#include "absl/strings/escaping.h"
#include "absl/strings/match.h"
#include "absl/strings/str_format.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

std::string describeStore(const KvStoreKey& storeKey) {
  return absl::StrFormat(
      "job_id=%s namespace_id=%s kv_name=%s",
      storeKey.namespaceKey.jobId,
      storeKey.namespaceKey.namespaceId,
      storeKey.kvName);
}

bool isKvNameByte(const char byte) {
  return (byte >= 'a' && byte <= 'z') || (byte >= 'A' && byte <= 'Z') ||
         (byte >= '0' && byte <= '9') || byte == '_' || byte == '.' ||
         byte == '-';
}

}  // namespace

absl::Status KvStoreTable::validateKvName(const absl::string_view kvName) {
  if (kvName.empty() || kvName.size() > kMaxKvNameBytes) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "kv_name must be 1 to %d bytes, got %d",
            kMaxKvNameBytes,
            kvName.size()));
  }
  for (const char byte : kvName) {
    if (!isKvNameByte(byte)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "kv_name=%s must use only letters, digits, '_', '.', and '-'",
              absl::CHexEscape(kvName)));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<KvStoreTable::EffectiveLimits> KvStoreTable::_effectiveLimits(
    const MultiQueueKvLimits& limits) {
  if (limits.max_value_bytes() > kMaxValueBytesCeiling ||
      limits.max_keys_per_store() > kMaxKeysPerStoreCeiling ||
      limits.max_key_bytes() > kMaxKeyBytesCeiling) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "KV limits max_value_bytes=%d max_keys_per_store=%d max_key_bytes=%d "
            "exceed the ceilings %d, %d, %d",
            limits.max_value_bytes(),
            limits.max_keys_per_store(),
            limits.max_key_bytes(),
            kMaxValueBytesCeiling,
            kMaxKeysPerStoreCeiling,
            kMaxKeyBytesCeiling));
  }
  return EffectiveLimits{
      .maxValueBytes = limits.max_value_bytes() == 0 ? kMaxValueBytesCeiling
                                                     : limits.max_value_bytes(),
      .maxKeysPerStore = limits.max_keys_per_store() == 0 ? kMaxKeysPerStoreCeiling
                                                    : limits.max_keys_per_store(),
      .maxKeyBytes = limits.max_key_bytes() == 0 ? kMaxKeyBytesCeiling
                                                 : limits.max_key_bytes(),
  };
}

absl::Status KvStoreTable::_checkKey(
    const absl::string_view key,
    const uint64_t maxKeyBytes) {
  if (key.empty()) {
    return absl::InvalidArgumentError("KV key must not be empty");
  }
  if (key.size() > maxKeyBytes) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "KV key is %d bytes, above the limit of %d",
            key.size(),
            maxKeyBytes));
  }
  return absl::OkStatus();
}

absl::Status KvStoreTable::_checkWrite(
    const KvStoreKey& storeKey,
    const MultiQueueKvCommand& command,
    const absl::string_view operation,
    const uint64_t logIndex,
    const EffectiveLimits& limits,
    const uint64_t maxKeyBytes) {
  // The version of a write is its entry's log index; an entry applied outside
  // a Raft log has none.
  if (logIndex == 0) {
    return absl::FailedPreconditionError(
        absl::StrFormat(
            "%s needs the Raft log index of its entry; it has none",
            operation));
  }
  const absl::Status keyStatus = _checkKey(command.key(), maxKeyBytes);
  if (!keyStatus.ok()) {
    return keyStatus;
  }
  if (command.value().size() > limits.maxValueBytes) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "%s value is %d bytes, above the limit of %d for %s",
            operation,
            command.value().size(),
            limits.maxValueBytes,
            describeStore(storeKey)));
  }
  return absl::OkStatus();
}

KvOutcome KvStoreTable::_failure(
    absl::Status status,
    const absl::string_view operation,
    const KvStoreKey& storeKey) {
  ABSL_LOG(WARNING) << "KV " << operation << " refused: "
                    << describeStore(storeKey) << " status=" << status;
  return KvOutcome{.status = std::move(status), .result = {}};
}

KvOutcome KvStoreTable::_versionMismatch(
    const absl::StatusCode code,
    const absl::string_view operation,
    const KvStoreKey& storeKey,
    const KvEntryState* current,
    const uint64_t expectedVersion) {
  KvOutcome outcome;
  outcome.result.set_found(current != nullptr);
  outcome.result.set_current_version(
      current == nullptr ? 0 : current->version);
  const std::string currentText =
      current == nullptr ? std::string("absent")
                         : absl::StrFormat("at version %d", current->version);
  outcome.status = absl::Status(
      code,
      absl::StrFormat(
          "%s refused: the key is %s, expected version %d, in %s",
          operation,
          currentText,
          expectedVersion,
          describeStore(storeKey)));
  ABSL_VLOG(1) << "KV " << operation << " refused on version: "
               << describeStore(storeKey) << " current=" << currentText
               << " expected_version=" << expectedVersion;
  return outcome;
}

absl::Status KvStoreTable::_checkVersionGrows(
    const KvStoreKey& storeKey,
    const uint64_t logIndex) const {
  if (logIndex > versionHighWater_) {
    return absl::OkStatus();
  }
  ABSL_LOG(ERROR) << "KV write at log index " << logIndex
                  << " is not above the last KV version " << versionHighWater_
                  << ": " << describeStore(storeKey);
  return absl::InternalError(
      absl::StrFormat(
          "KV write at log index %d is not above the last KV version %d",
          logIndex,
          versionHighWater_));
}

KvOutcome KvStoreTable::createIfAbsent(
    const KvStoreKey& storeKey,
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  constexpr absl::string_view kOperation = "kv_create_if_absent";
  const absl::StatusOr<EffectiveLimits> limits =
      _effectiveLimits(command.limits());
  if (!limits.ok()) {
    return _failure(limits.status(), kOperation, storeKey);
  }
  absl::Status status =
      _checkWrite(
          storeKey, command, kOperation, logIndex, *limits, limits->maxKeyBytes);
  if (status.ok() && command.expected_version() != 0) {
    status = absl::InvalidArgumentError(
        "kv_create_if_absent takes no expected_version");
  }
  if (!status.ok()) {
    return _failure(std::move(status), kOperation, storeKey);
  }
  status = _checkVersionGrows(storeKey, logIndex);
  if (!status.ok()) {
    return KvOutcome{.status = std::move(status), .result = {}};
  }
  const auto storeIt = storesByKey_.find(storeKey);
  if (storeIt != storesByKey_.end()) {
    const auto entryIt = storeIt->second.find(command.key());
    if (entryIt != storeIt->second.end()) {
      return _versionMismatch(
          absl::StatusCode::kAlreadyExists,
          kOperation,
          storeKey,
          &entryIt->second,
          0);
    }
    if (storeIt->second.size() >= limits->maxKeysPerStore) {
      return _failure(
          absl::ResourceExhaustedError(
              absl::StrFormat(
                  "%s holds %d keys, the limit", describeStore(storeKey),
                  storeIt->second.size())),
          kOperation,
          storeKey);
    }
  }
  storesByKey_[storeKey].emplace(
      command.key(),
      KvEntryState{.value = command.value(), .version = logIndex});
  versionHighWater_ = logIndex;
  KvOutcome outcome;
  outcome.result.set_version(logIndex);
  return outcome;
}

KvOutcome KvStoreTable::compareAndSet(
    const KvStoreKey& storeKey,
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  constexpr absl::string_view kOperation = "kv_compare_and_set";
  const absl::StatusOr<EffectiveLimits> limits =
      _effectiveLimits(command.limits());
  if (!limits.ok()) {
    return _failure(limits.status(), kOperation, storeKey);
  }
  absl::Status status =
      _checkWrite(
          storeKey, command, kOperation, logIndex, *limits, kMaxKeyBytesCeiling);
  if (status.ok() && command.expected_version() == 0) {
    status = absl::InvalidArgumentError(
        "kv_compare_and_set needs an expected_version of at least 1");
  }
  if (!status.ok()) {
    return _failure(std::move(status), kOperation, storeKey);
  }
  const auto storeIt = storesByKey_.find(storeKey);
  KvEntryState* current = nullptr;
  if (storeIt != storesByKey_.end()) {
    const auto entryIt = storeIt->second.find(command.key());
    if (entryIt != storeIt->second.end()) {
      current = &entryIt->second;
    }
  }
  // An absent key matches no version.
  if (current == nullptr || current->version != command.expected_version()) {
    return _versionMismatch(
        absl::StatusCode::kFailedPrecondition,
        kOperation,
        storeKey,
        current,
        command.expected_version());
  }
  status = _checkVersionGrows(storeKey, logIndex);
  if (!status.ok()) {
    return KvOutcome{.status = std::move(status), .result = {}};
  }
  current->value = command.value();
  current->version = logIndex;
  versionHighWater_ = logIndex;
  KvOutcome outcome;
  outcome.result.set_version(logIndex);
  return outcome;
}

KvOutcome KvStoreTable::deleteKey(
    const KvStoreKey& storeKey,
    const MultiQueueKvCommand& command,
    const uint64_t logIndex) {
  constexpr absl::string_view kOperation = "kv_delete";
  const absl::StatusOr<EffectiveLimits> limits =
      _effectiveLimits(command.limits());
  if (!limits.ok()) {
    return _failure(limits.status(), kOperation, storeKey);
  }
  absl::Status status =
      _checkWrite(
          storeKey, command, kOperation, logIndex, *limits, kMaxKeyBytesCeiling);
  if (status.ok() && command.expected_version() == 0) {
    status = absl::InvalidArgumentError(
        "kv_delete needs an expected_version of at least 1");
  }
  if (status.ok() && !command.value().empty()) {
    status = absl::InvalidArgumentError("kv_delete takes no value");
  }
  if (!status.ok()) {
    return _failure(std::move(status), kOperation, storeKey);
  }
  const auto storeIt = storesByKey_.find(storeKey);
  if (storeIt == storesByKey_.end()) {
    return _versionMismatch(
        absl::StatusCode::kFailedPrecondition,
        kOperation,
        storeKey,
        nullptr,
        command.expected_version());
  }
  const auto entryIt = storeIt->second.find(command.key());
  if (entryIt == storeIt->second.end() ||
      entryIt->second.version != command.expected_version()) {
    return _versionMismatch(
        absl::StatusCode::kFailedPrecondition,
        kOperation,
        storeKey,
        entryIt == storeIt->second.end() ? nullptr : &entryIt->second,
        command.expected_version());
  }
  status = _checkVersionGrows(storeKey, logIndex);
  if (!status.ok()) {
    return KvOutcome{.status = std::move(status), .result = {}};
  }
  storeIt->second.erase(entryIt);
  versionHighWater_ = logIndex;
  return KvOutcome{.status = absl::OkStatus(), .result = {}};
}

KvOutcome KvStoreTable::get(
    const KvStoreKey& storeKey,
    const absl::string_view key) const {
  absl::Status status = _checkKey(key, kMaxKeyBytesCeiling);
  if (!status.ok()) {
    return _failure(std::move(status), "kv_get", storeKey);
  }
  KvOutcome outcome;
  const auto storeIt = storesByKey_.find(storeKey);
  if (storeIt == storesByKey_.end()) {
    return outcome;
  }
  const auto entryIt = storeIt->second.find(std::string(key));
  if (entryIt == storeIt->second.end()) {
    return outcome;
  }
  outcome.result.set_found(true);
  outcome.result.set_value(entryIt->second.value);
  outcome.result.set_version(entryIt->second.version);
  return outcome;
}

KvOutcome KvStoreTable::list(
    const KvStoreKey& storeKey,
    const MultiQueueKvListRequest& request,
    const uint64_t maxPageBytes) const {
  constexpr absl::string_view kOperation = "kv_list";
  if (request.limit() > kMaxListLimit) {
    return _failure(
        absl::InvalidArgumentError(
            absl::StrFormat(
                "kv_list limit %d is above %d", request.limit(),
                kMaxListLimit)),
        kOperation,
        storeKey);
  }
  if (!request.page_token().empty() &&
      !absl::StartsWith(request.page_token(), request.prefix())) {
    return _failure(
        absl::InvalidArgumentError(
            "kv_list page_token is not a page of this prefix"),
        kOperation,
        storeKey);
  }
  const uint32_t limit =
      request.limit() == 0 ? kDefaultListLimit : request.limit();
  KvOutcome outcome;
  const auto storeIt = storesByKey_.find(storeKey);
  if (storeIt == storesByKey_.end()) {
    return outcome;
  }
  const absl::btree_map<std::string, KvEntryState>& entries = storeIt->second;
  auto entryIt = request.page_token().empty()
                     ? entries.lower_bound(request.prefix())
                     : entries.upper_bound(request.page_token());
  uint64_t pageBytes = 0;
  for (; entryIt != entries.end() &&
         absl::StartsWith(entryIt->first, request.prefix());
       ++entryIt) {
    const uint64_t entryBytes =
        entryIt->first.size() + entryIt->second.value.size();
    if (static_cast<uint32_t>(outcome.result.entries_size()) == limit ||
        (maxPageBytes != 0 && outcome.result.entries_size() > 0 &&
         pageBytes + entryBytes > maxPageBytes)) {
      break;
    }
    MultiQueueKvEntry* entry = outcome.result.add_entries();
    entry->set_key(entryIt->first);
    entry->set_value(entryIt->second.value);
    entry->set_version(entryIt->second.version);
    pageBytes += entryBytes;
  }
  if (entryIt != entries.end() &&
      absl::StartsWith(entryIt->first, request.prefix())) {
    outcome.result.set_next_page_token(
        outcome.result.entries(outcome.result.entries_size() - 1).key());
  }
  return outcome;
}

void KvStoreTable::ensureStore(const KvStoreKey& storeKey) {
  if (storesByKey_.try_emplace(storeKey).second) {
    ABSL_LOG(INFO) << "KV store created by its first binding: "
                   << describeStore(storeKey);
  }
}

void KvStoreTable::eraseJob(const absl::string_view jobId) {
  auto storeIt = storesByKey_.lower_bound(KvStoreKey{
      .namespaceKey = {.jobId = std::string(jobId), .namespaceId = ""},
      .kvName = "",
  });
  while (storeIt != storesByKey_.end() &&
         storeIt->first.namespaceKey.jobId == jobId) {
    ABSL_LOG(INFO) << "KV store deleted with its job: "
                   << describeStore(storeIt->first)
                   << " key_count=" << storeIt->second.size();
    storeIt = storesByKey_.erase(storeIt);
  }
}

const absl::btree_map<KvStoreKey, absl::btree_map<std::string, KvEntryState>>&
KvStoreTable::storesByKey() const {
  return storesByKey_;
}

void KvStoreTable::appendSnapshotEntries(
    MultiQueueSnapshotState* snapshotState) const {
  snapshotState->set_kv_version_high_water(versionHighWater_);
  for (const auto& [storeKey, entries] : storesByKey_) {
    MultiQueueKvStoreSnapshotEntry* storeEntry =
        snapshotState->add_kv_stores_sorted_by_job_id_namespace_id_and_kv_name();
    storeEntry->mutable_namespace_key()->set_job_id(storeKey.namespaceKey.jobId);
    storeEntry->mutable_namespace_key()->set_namespace_id(
        storeKey.namespaceKey.namespaceId);
    storeEntry->set_kv_name(storeKey.kvName);
    for (const auto& [key, entry] : entries) {
      MultiQueueKvEntryRecord* record = storeEntry->add_entries_sorted_by_key();
      record->set_key(key);
      record->set_value(entry.value);
      record->set_version(entry.version);
    }
  }
}

absl::StatusOr<KvStoreTable> KvStoreTable::restoreFromSnapshot(
    const MultiQueueSnapshotState& snapshotState,
    const std::function<bool(const PromiseNamespaceKey&)>& namespaceExists) {
  KvStoreTable table;
  const uint64_t versionHighWater = snapshotState.kv_version_high_water();
  table.versionHighWater_ = versionHighWater;
  // Each entry writes one key, so a version names one key in the cluster.
  absl::btree_set<uint64_t> versions;
  std::optional<KvStoreKey> previousStoreKey;
  for (const MultiQueueKvStoreSnapshotEntry& storeEntry :
       snapshotState.kv_stores_sorted_by_job_id_namespace_id_and_kv_name()) {
    const KvStoreKey storeKey{
        .namespaceKey =
            {.jobId = storeEntry.namespace_key().job_id(),
             .namespaceId = storeEntry.namespace_key().namespace_id()},
        .kvName = storeEntry.kv_name(),
    };
    const std::string context =
        absl::StrFormat("snapshot KV store %s", describeStore(storeKey));
    if (!storeEntry.has_namespace_key()) {
      return absl::InvalidArgumentError(
          absl::StrFormat("%s has no namespace_key", context));
    }
    if (previousStoreKey.has_value() && !(*previousStoreKey < storeKey)) {
      return absl::InvalidArgumentError(
          absl::StrFormat("%s is a duplicate or out of order", context));
    }
    previousStoreKey = storeKey;
    const absl::Status nameStatus = validateKvName(storeKey.kvName);
    if (!nameStatus.ok()) {
      return absl::InvalidArgumentError(
          absl::StrFormat("%s: %s", context, nameStatus.message()));
    }
    if (!namespaceExists(storeKey.namespaceKey)) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "%s: its promise namespace is not in the snapshot", context));
    }
    if (static_cast<uint64_t>(storeEntry.entries_sorted_by_key_size()) >
        kMaxKeysPerStoreCeiling) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "%s holds %d keys, above the ceiling %d",
              context,
              storeEntry.entries_sorted_by_key_size(),
              kMaxKeysPerStoreCeiling));
    }
    absl::btree_map<std::string, KvEntryState> entries;
    const std::string* previousKey = nullptr;
    for (const MultiQueueKvEntryRecord& record :
         storeEntry.entries_sorted_by_key()) {
      const absl::Status keyStatus =
          _checkKey(record.key(), kMaxKeyBytesCeiling);
      if (!keyStatus.ok()) {
        return absl::InvalidArgumentError(
            absl::StrFormat("%s: %s", context, keyStatus.message()));
      }
      if (previousKey != nullptr && !(*previousKey < record.key())) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "%s: its keys are duplicated or out of order", context));
      }
      previousKey = &record.key();
      if (record.value().size() > kMaxValueBytesCeiling) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "%s: a value is %d bytes, above the ceiling %d",
                context,
                record.value().size(),
                kMaxValueBytesCeiling));
      }
      if (record.version() == 0 || record.version() > versionHighWater) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "%s: version %d is not in [1, kv_version_high_water %d]",
                context,
                record.version(),
                versionHighWater));
      }
      if (!versions.insert(record.version()).second) {
        return absl::InvalidArgumentError(
            absl::StrFormat(
                "%s: version %d is used by two keys",
                context,
                record.version()));
      }
      entries.emplace_hint(
          entries.end(),
          record.key(),
          KvEntryState{.value = record.value(), .version = record.version()});
    }
    table.storesByKey_.emplace_hint(
        table.storesByKey_.end(), storeKey, std::move(entries));
  }
  return table;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
