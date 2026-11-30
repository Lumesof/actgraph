#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <tuple>

#include "absl/container/btree_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/** One declared KV: a KV name in a Promise namespace of a job. */
struct KvStoreKey {
  PromiseNamespaceKey namespaceKey;
  std::string kvName;

  bool operator<(const KvStoreKey& other) const {
    return std::tie(namespaceKey.jobId, namespaceKey.namespaceId, kvName) <
           std::tie(
               other.namespaceKey.jobId,
               other.namespaceKey.namespaceId,
               other.kvName);
  }
  bool operator==(const KvStoreKey& other) const = default;
};

/** One key of a KV: its value and version. */
struct KvEntryState {
  std::string value;
  // The Raft log index of the entry that wrote the value; at least 1.
  uint64_t version = 0;
};

/**
 * The outcome of a KV operation: `status` becomes the result code, and
 * `result` the `kv` field of the result. A refused write still fills
 * `result` (found, current version).
 */
struct KvOutcome {
  absl::Status status;
  MultiQueueKvResult result;
};

/**
 * The declared KV stores of the cluster: per job, per Promise namespace, per
 * declared KV name, `key -> {value, version}`.
 *
 * A version is the Raft log index of the entry that wrote it, which the
 * caller passes in. It is unique across the cluster and grows on every write,
 * a delete and re-create included, so a version never names two values (no
 * ABA). Apply reads no clock.
 *
 * Writes are conditional: createIfAbsent against an absent key,
 * compareAndSet and delete against the key's current version. A refused or
 * failed write changes nothing. The first KV binding of a KV creates the
 * store (`ensureStore`); it stays, empty or not, until its job is deleted.
 *
 * The caller resolves the KV binding to its `KvStoreKey` first; the table
 * starts at the input checks.
 *
 * Lifecycle: owned by value by `DeterministicMultiQueue`; the KV stores of a
 * job are erased with the job's Promise namespaces.
 *
 * Thread safety: not thread-safe. Callers serialize every call, as for
 * `DeterministicMultiQueue`.
 */
class KvStoreTable final {
 public:
  /**
   * Hard ceiling on a value, whatever the limits say: 3 MiB, so a get reply
   * or a one-entry list page stays under gRPC's 4 MiB message default.
   */
  static constexpr uint64_t kMaxValueBytesCeiling = 3145728;
  /** Hard ceiling on the keys of one KV, whatever the limits say. */
  static constexpr uint64_t kMaxKeysPerStoreCeiling = 1048576;
  /** Hard ceiling on a key, whatever the limits say. */
  static constexpr uint64_t kMaxKeyBytesCeiling = 4096;
  /** Longest KV name. */
  static constexpr size_t kMaxKvNameBytes = 128;
  /** Page size of a list whose `limit` is 0. */
  static constexpr uint32_t kDefaultListLimit = 100;
  /** Largest `limit` of a list. */
  static constexpr uint32_t kMaxListLimit = 1000;

  /**
   * InvalidArgument unless `kvName` is 1 to `kMaxKvNameBytes` bytes of
   * `[A-Za-z0-9_.-]`.
   */
  static absl::Status validateKvName(absl::string_view kvName);

  /**
   * Creates the store of `storeKey` if it does not exist; the first KV
   * binding of a KV calls it. A store outlives its bindings.
   */
  void ensureStore(const KvStoreKey& storeKey);

  /**
   * `kv_create_if_absent`. `logIndex` is the Raft log index of the entry and
   * becomes the version. OK with the version when the key was absent;
   * ALREADY_EXISTS with the current version when it is present. Every
   * failure changes nothing.
   */
  KvOutcome createIfAbsent(
      const KvStoreKey& storeKey,
      const MultiQueueKvCommand& command,
      uint64_t logIndex);

  /**
   * `kv_compare_and_set`. OK with the new version when the key's current
   * version is `expected_version`; FAILED_PRECONDITION with the current
   * version (0 and not found for an absent key) otherwise.
   */
  KvOutcome compareAndSet(
      const KvStoreKey& storeKey,
      const MultiQueueKvCommand& command,
      uint64_t logIndex);

  /**
   * `kv_delete`. OK when the key's current version is `expected_version`;
   * FAILED_PRECONDITION with the current version otherwise.
   */
  KvOutcome deleteKey(
      const KvStoreKey& storeKey,
      const MultiQueueKvCommand& command,
      uint64_t logIndex);

  /**
   * The get read. OK with `found`, and the value and version of a present
   * key. Changes nothing.
   */
  KvOutcome get(const KvStoreKey& storeKey, absl::string_view key) const;

  /**
   * The list read: the keys that start with `prefix` and follow
   * `page_token`, in key order, at most `limit` (0 is `kDefaultListLimit`).
   * The page ends early before an entry whose key and value bytes would take
   * the page's key and value bytes above `maxPageBytes` (0 is no bound); a
   * page always holds at least one entry. `next_page_token` is the last key of
   * the page when more keys follow. InvalidArgument for a limit above
   * `kMaxListLimit` or a token that does not start with `prefix`. Changes
   * nothing.
   */
  KvOutcome list(
      const KvStoreKey& storeKey,
      const MultiQueueKvListRequest& request,
      uint64_t maxPageBytes) const;

  /** Erases the KV stores of every namespace of `jobId`. */
  void eraseJob(absl::string_view jobId);

  /** Returns the stores. */
  const absl::btree_map<KvStoreKey, absl::btree_map<std::string, KvEntryState>>&
  storesByKey() const;

  /**
   * Appends one snapshot entry per store, empty ones included, in order, and
   * the version high-water mark.
   */
  void appendSnapshotEntries(MultiQueueSnapshotState* snapshotState) const;

  /**
   * Restores the stores of `snapshotState`. Rejects, with InvalidArgument:
   * stores out of order or duplicated, a store whose namespace
   * `namespaceExists` does not know, an invalid KV name, keys out of order or duplicated, an empty key, a key, value, or key count
   * above its hard ceiling, and a version that is 0, above
   * `kv_version_high_water`, or used twice in the snapshot.
   */
  static absl::StatusOr<KvStoreTable> restoreFromSnapshot(
      const MultiQueueSnapshotState& snapshotState,
      const std::function<bool(const PromiseNamespaceKey&)>& namespaceExists);

 private:
  struct EffectiveLimits {
    uint64_t maxValueBytes = 0;
    uint64_t maxKeysPerStore = 0;
    uint64_t maxKeyBytes = 0;
  };

  /** The limits of a write, each 0 replaced by its ceiling. */
  static absl::StatusOr<EffectiveLimits> _effectiveLimits(
      const MultiQueueKvLimits& limits);
  /**
   * The checks every write runs before it reads the store. `maxKeyBytes` is
   * the key bound of this write: the configured limit for a create, and the
   * hard ceiling for a compare-and-set or delete, so a key created under a
   * larger limit stays writable and deletable after the limit is lowered.
   */
  static absl::Status _checkWrite(
      const KvStoreKey& storeKey,
      const MultiQueueKvCommand& command,
      absl::string_view operation,
      uint64_t logIndex,
      const EffectiveLimits& limits,
      uint64_t maxKeyBytes);
  static absl::Status _checkKey(absl::string_view key, uint64_t maxKeyBytes);
  /** Fails a write refused for its version; fills found and current_version. */
  static KvOutcome _versionMismatch(
      absl::StatusCode code,
      absl::string_view operation,
      const KvStoreKey& storeKey,
      const KvEntryState* current,
      uint64_t expectedVersion);
  static KvOutcome _failure(absl::Status status, absl::string_view operation,
                            const KvStoreKey& storeKey);
  /**
   * Internal unless `logIndex` is above every version written so far. Raft
   * applies each index once, in order, so a log index that does not grow
   * would reuse a version.
   */
  absl::Status _checkVersionGrows(
      const KvStoreKey& storeKey,
      uint64_t logIndex) const;

  absl::btree_map<KvStoreKey, absl::btree_map<std::string, KvEntryState>>
      storesByKey_;
  // The highest version ever written: the log index of the last KV write.
  uint64_t versionHighWater_ = 0;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
