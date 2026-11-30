#pragma once

#include <mutex>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/link_ref_util.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Supported OpNet port roles tracked by PortBindingRegistry.
 */
enum class PortBindingType {
  /** Ingress port backed by a single queue consumer binding. */
  kIngress = 0,
  /** Egress port backed by a single queue producer binding. */
  kEgress = 1,
  /** Ingress bridge port that consumes from a queue. */
  kIngressBridge = 2,
  /** Egress bridge port that publishes to bridge link refs dynamically. */
  kEgressBridge = 3,
  /** Scatter port backed by a scatterer handle. */
  kScatter = 4,
  /** Gather port backed by a gatherer handle. */
  kGather = 5,
  /** CALL port: a producer binding on its call link's call queue (§13.3). */
  kCall = 6,
  /** SERVICE port: a consumer binding on its own call queue (§13.1). */
  kService = 7,
};

/**
 * Immutable metadata for one sidecar port binding.
 */
struct PortBinding {
  std::string portName;
  std::string linkRef;
  PortBindingType bindingType = PortBindingType::kIngress;
  std::vector<std::string> subportNames;
};

/**
 * Read-mostly registry for port binding metadata and resolved handles.
 *
 * Responsibilities:
 * - Store immutable per-port metadata (port name, link ref, binding type).
 * - Store resolved producer and consumer handles by port name.
 * - Store resolved scatterer and gatherer handles by port name.
 * - Provide constant-time lookup for publish/dequeue routing paths.
 *
 * Thread safety:
 * - Thread-safe for concurrent readers/writers.
 * - Writes are expected during startup/rebind. Hot-path usage is read-mostly.
 */
class PortBindingRegistry final {
 public:
  /**
   * Replace all port binding metadata atomically.
   *
   * Existing producer/consumer handle maps are cleared because they are bound
   * to the prior metadata set.
   */
  absl::Status setPortBindings(std::vector<PortBinding> bindings);

  /**
   * Set producer handle for an egress port.
   */
  absl::Status setProducerHandle(
      const std::string& portName,
      const std::string& producerHandle);

  /**
   * Set consumer handle for an ingress port.
   */
  absl::Status setConsumerHandle(
      const std::string& portName,
      const std::string& consumerHandle);

  /**
   * Set scatterer handle for a scatter port.
   */
  absl::Status setScattererHandle(
      const std::string& portName,
      const std::string& scattererHandle);

  /**
   * Set gatherer handle for a gather port.
   */
  absl::Status setGathererHandle(
      const std::string& portName,
      const std::string& gathererHandle);

  /**
   * Lookup producer handle by port name.
   */
  absl::StatusOr<std::string> getProducerHandle(
      absl::string_view portName) const;

  /**
   * Lookup consumer handle by port name.
   */
  absl::StatusOr<std::string> getConsumerHandle(
      absl::string_view portName) const;

  /**
   * Lookup scatterer handle by port name.
   */
  absl::StatusOr<std::string> getScattererHandle(
      absl::string_view portName) const;

  /**
   * Lookup gatherer handle by port name.
   */
  absl::StatusOr<std::string> getGathererHandle(
      absl::string_view portName) const;

  /**
   * Lookup immutable binding metadata by port name.
   */
  absl::StatusOr<PortBinding> getPortBinding(absl::string_view portName) const;

 private:
  static absl::Status _validatePortBinding(
      const PortBinding& binding,
      LinkRefKind linkRefKind);
  static absl::Status _validateSubportNames(
      const std::vector<std::string>& subportNames);
  static bool _isScatterGatherBindingType(PortBindingType bindingType);
  static bool _isProducerBindingType(PortBindingType bindingType);
  static bool _isConsumerBindingType(PortBindingType bindingType);

  mutable std::mutex mutex_;
  absl::flat_hash_map<std::string, PortBinding> bindingsByPortName_;
  absl::flat_hash_map<std::string, std::string> producerHandleByPortName_;
  absl::flat_hash_map<std::string, std::string> consumerHandleByPortName_;
  absl::flat_hash_map<std::string, std::string> scattererHandleByPortName_;
  absl::flat_hash_map<std::string, std::string> gathererHandleByPortName_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
