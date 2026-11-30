#pragma once

#include <cstdint>
#include <functional>
#include <memory>
#include <mutex>
#include <string>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Interface for node-control operations required by OpNetNodeControlClient.
 *
 * Thread safety:
 * - Implementations must be thread-safe when used concurrently.
 */
class ISubstrateNodeControlApi {
 public:
  virtual ~ISubstrateNodeControlApi() = default;

  /**
   * Request producer handle creation/bind on substrate node service.
   */
  virtual absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName) = 0;

  /**
   * Request consumer handle creation/bind on substrate node service.
   */
  virtual absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      int32_t maxConcurrency) = 0;

  /**
   * Request scatterer-handle bind on substrate node service.
   */
  virtual absl::StatusOr<std::string> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName) = 0;

  /**
   * Request gatherer-handle bind on substrate node service.
   */
  virtual absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      int32_t maxConcurrency) = 0;

  /**
   * Delete an existing producer/consumer handle.
   */
  virtual absl::Status deleteConnection(const std::string& connectionId) = 0;

  /**
   * Attaches the node to its Promise namespace's KV store `kvName` with the
   * substrate's AttachKv (sidecar design §13.5) and returns the KV handle, a
   * bearer capability: never log it.
   */
  virtual absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName) = 0;
};

/**
 * Sidecar node-control client for bind and delete operations.
 *
 * Responsibilities:
 * - Expose AddProducer/AddConsumer/AddScatterer/AddGatherer cold-path calls.
 * - Provide tuple-idempotent bind behavior within a sidecar process.
 * - Map delete-not-found to success for idempotent teardown semantics.
 * - Provide deterministic bridge producer handle derivation helper.
 *
 * Thread safety:
 * - Thread-safe. Internal bind cache is protected by a mutex.
 */
class OpNetNodeControlClient final {
 public:
  explicit OpNetNodeControlClient(std::unique_ptr<ISubstrateNodeControlApi> api);

  /**
   * Bind or resolve producer handle for (node_id, link_ref, port_name).
   */
  absl::StatusOr<std::string> addProducer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName);

  /**
   * Bind or resolve consumer handle for
   * (node_id, link_ref, port_name, max_concurrency).
   */
  absl::StatusOr<std::string> addConsumer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& linkRef,
      const std::string& portName,
      int32_t maxConcurrency);

  /**
   * Bind or resolve scatterer handle for (node_id, scatterer_link_ref, port_name).
   */
  absl::StatusOr<std::string> addScatterer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& scattererLinkRef,
      const std::string& portName);

  /**
   * Bind or resolve gatherer handle for
   * (node_id, gatherer_link_ref, port_name, max_concurrency).
   */
  absl::StatusOr<std::string> addGatherer(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& gathererLinkRef,
      const std::string& portName,
      int32_t maxConcurrency);

  /**
   * Delete producer/consumer handle. NotFound is treated as success.
   */
  absl::Status deleteConnection(const std::string& connectionId);

  /**
   * Attach the node to the KV store `kvName` of its Promise namespace
   * (sidecar design §13.5), retrying transient failures, and return the KV
   * handle. The substrate returns the same handle for a repeat attach. The
   * handle is a bearer capability: never log it.
   */
  absl::StatusOr<std::string> attachKv(
      const std::string& nodeId,
      const std::string& jobId,
      const std::string& kvName);

  /**
   * Deterministically derive a bridge producer handle UUID from bind tuple.
   */
  static std::string deriveBridgeProducerHandle(
      absl::string_view nodeId,
      absl::string_view linkRef,
      absl::string_view portName);

 private:
  static absl::Status _validateBindInputs(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view linkRef,
      absl::string_view portName);
  static absl::Status _validateScatterGatherBindInputs(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view linkRef,
      absl::string_view portName);
  static bool _isRetryableStatus(const absl::Status& status);
  static void _sleepForRetryBackoff(int64_t backoffMillis);

  static std::string _makeProducerTupleKey(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view linkRef,
      absl::string_view portName);
  static std::string _makeConsumerTupleKey(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view linkRef,
      absl::string_view portName,
      int32_t maxConcurrency);
  static std::string _makeScattererTupleKey(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view scattererLinkRef,
      absl::string_view portName);
  static std::string _makeGathererTupleKey(
      absl::string_view nodeId,
      absl::string_view jobId,
      absl::string_view gathererLinkRef,
      absl::string_view portName,
      int32_t maxConcurrency);

  void _eraseCachedHandleLocked(absl::string_view connectionId);
  template <typename T>
  absl::StatusOr<T> _addWithRetry(
      absl::string_view operation,
      const std::function<absl::StatusOr<T>()>& addFn) const;

  std::unique_ptr<ISubstrateNodeControlApi> api_;

  std::mutex mutex_;
  absl::flat_hash_map<std::string, std::string> bindTupleToHandle_;
  absl::flat_hash_map<std::string, std::string> gathererBindTupleToHandle_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
