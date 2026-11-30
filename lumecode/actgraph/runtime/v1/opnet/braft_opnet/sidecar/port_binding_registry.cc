#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/port_binding_registry.h"

#include <algorithm>
#include <mutex>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

std::string subportSetKey(const std::vector<std::string>& subportNames) {
  std::vector<std::string> sortedSubports = subportNames;
  std::sort(sortedSubports.begin(), sortedSubports.end());
  return absl::StrJoin(sortedSubports, ",");
}

}  // namespace

absl::Status PortBindingRegistry::setPortBindings(std::vector<PortBinding> bindings) {
  absl::flat_hash_map<std::string, PortBinding> validatedBindings;
  validatedBindings.reserve(bindings.size());
  absl::flat_hash_map<std::string, PortBindingType> scatterGatherTypeByLinkRef;
  absl::flat_hash_map<std::string, std::string> scatterGatherSubportsByLinkRef;

  for (PortBinding& binding : bindings) {
    const absl::StatusOr<NormalizedLinkRef> normalizedLinkRef =
        normalizeLinkRef(binding.linkRef);
    if (!normalizedLinkRef.ok()) {
      return normalizedLinkRef.status();
    }
    binding.linkRef = normalizedLinkRef->normalizedLinkRef;

    const absl::Status bindingStatus =
        _validatePortBinding(binding, normalizedLinkRef->kind);
    if (!bindingStatus.ok()) {
      return bindingStatus;
    }

    if (_isScatterGatherBindingType(binding.bindingType)) {
      const std::string subportKey = subportSetKey(binding.subportNames);
      auto existingTypeIt = scatterGatherTypeByLinkRef.find(binding.linkRef);
      if (existingTypeIt == scatterGatherTypeByLinkRef.end()) {
        scatterGatherTypeByLinkRef.emplace(binding.linkRef, binding.bindingType);
        scatterGatherSubportsByLinkRef.emplace(binding.linkRef, subportKey);
      } else {
        if (existingTypeIt->second != binding.bindingType) {
          return absl::AlreadyExistsError(
              absl::StrCat(
                  "scatter/gather link_ref is reused across binding types: ",
                  binding.linkRef));
        }
        auto existingSubportsIt = scatterGatherSubportsByLinkRef.find(binding.linkRef);
        if (existingSubportsIt != scatterGatherSubportsByLinkRef.end() &&
            existingSubportsIt->second != subportKey) {
          return absl::AlreadyExistsError(
              absl::StrCat(
                  "scatter/gather link_ref has conflicting subport metadata: ",
                  binding.linkRef));
        }
      }
    }

    auto [it, inserted] = validatedBindings.emplace(binding.portName, binding);
    if (!inserted) {
      return absl::AlreadyExistsError(
          absl::StrCat("duplicate port_name in bindings: ", binding.portName));
    }
    static_cast<void>(it);
  }

  std::lock_guard<std::mutex> lock(mutex_);
  bindingsByPortName_ = std::move(validatedBindings);
  producerHandleByPortName_.clear();
  consumerHandleByPortName_.clear();
  scattererHandleByPortName_.clear();
  gathererHandleByPortName_.clear();
  return absl::OkStatus();
}

absl::Status PortBindingRegistry::setProducerHandle(
    const std::string& portName,
    const std::string& producerHandle) {
  const absl::Status handleStatus =
      state_machine::validateUuidField("connection_id", producerHandle);
  if (!handleStatus.ok()) {
    return handleStatus;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  auto bindingIt = bindingsByPortName_.find(portName);
  if (bindingIt == bindingsByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("port is not registered: ", portName));
  }
  if (!_isProducerBindingType(bindingIt->second.bindingType)) {
    return absl::FailedPreconditionError(
        absl::StrCat("port does not accept producer handle: ", portName));
  }
  producerHandleByPortName_[portName] = producerHandle;
  return absl::OkStatus();
}

absl::Status PortBindingRegistry::setConsumerHandle(
    const std::string& portName,
    const std::string& consumerHandle) {
  const absl::Status handleStatus =
      state_machine::validateUuidField("connection_id", consumerHandle);
  if (!handleStatus.ok()) {
    return handleStatus;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  auto bindingIt = bindingsByPortName_.find(portName);
  if (bindingIt == bindingsByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("port is not registered: ", portName));
  }
  if (!_isConsumerBindingType(bindingIt->second.bindingType)) {
    return absl::FailedPreconditionError(
        absl::StrCat("port does not accept consumer handle: ", portName));
  }

  consumerHandleByPortName_[portName] = consumerHandle;
  return absl::OkStatus();
}

absl::Status PortBindingRegistry::setScattererHandle(
    const std::string& portName,
    const std::string& scattererHandle) {
  const absl::Status scattererHandleStatus =
      state_machine::validateUuidField("connection_id", scattererHandle);
  if (!scattererHandleStatus.ok()) {
    return scattererHandleStatus;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  auto bindingIt = bindingsByPortName_.find(portName);
  if (bindingIt == bindingsByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("port is not registered: ", portName));
  }
  if (bindingIt->second.bindingType != PortBindingType::kScatter) {
    return absl::FailedPreconditionError(
        absl::StrCat("port does not accept scatterer handle: ", portName));
  }

  scattererHandleByPortName_[portName] = scattererHandle;
  return absl::OkStatus();
}

absl::Status PortBindingRegistry::setGathererHandle(
    const std::string& portName,
    const std::string& gathererHandle) {
  const absl::Status gathererHandleStatus =
      state_machine::validateUuidField("connection_id", gathererHandle);
  if (!gathererHandleStatus.ok()) {
    return gathererHandleStatus;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  auto bindingIt = bindingsByPortName_.find(portName);
  if (bindingIt == bindingsByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("port is not registered: ", portName));
  }
  if (bindingIt->second.bindingType != PortBindingType::kGather) {
    return absl::FailedPreconditionError(
        absl::StrCat("port does not accept gatherer handle: ", portName));
  }

  gathererHandleByPortName_[portName] = gathererHandle;
  return absl::OkStatus();
}

absl::StatusOr<std::string> PortBindingRegistry::getProducerHandle(
    const absl::string_view portName) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = producerHandleByPortName_.find(std::string(portName));
  if (it == producerHandleByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("producer handle is not registered for port: ", portName));
  }
  return it->second;
}

absl::StatusOr<std::string> PortBindingRegistry::getConsumerHandle(
    const absl::string_view portName) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = consumerHandleByPortName_.find(std::string(portName));
  if (it == consumerHandleByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("consumer handle is not registered for port: ", portName));
  }
  return it->second;
}

absl::StatusOr<std::string> PortBindingRegistry::getScattererHandle(
    const absl::string_view portName) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = scattererHandleByPortName_.find(std::string(portName));
  if (it == scattererHandleByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("scatterer handle is not registered for port: ", portName));
  }
  return it->second;
}

absl::StatusOr<std::string> PortBindingRegistry::getGathererHandle(
    const absl::string_view portName) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = gathererHandleByPortName_.find(std::string(portName));
  if (it == gathererHandleByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("gatherer handle is not registered for port: ", portName));
  }
  return it->second;
}

absl::StatusOr<PortBinding> PortBindingRegistry::getPortBinding(
    const absl::string_view portName) const {
  std::lock_guard<std::mutex> lock(mutex_);
  auto it = bindingsByPortName_.find(std::string(portName));
  if (it == bindingsByPortName_.end()) {
    return absl::NotFoundError(
        absl::StrCat("port is not registered: ", portName));
  }
  return it->second;
}

absl::Status PortBindingRegistry::_validatePortBinding(
    const PortBinding& binding,
    const LinkRefKind linkRefKind) {
  if (binding.portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }

  const absl::Status subportStatus = _validateSubportNames(binding.subportNames);
  if (!subportStatus.ok()) {
    return subportStatus;
  }

  const bool isScatterGatherBinding = _isScatterGatherBindingType(binding.bindingType);
  if (isScatterGatherBinding && binding.subportNames.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "scatter/gather binding requires non-empty subport metadata: ",
            binding.portName));
  }
  if (!isScatterGatherBinding && !binding.subportNames.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "subport metadata is only supported for scatter/gather bindings: ",
            binding.portName));
  }

  switch (binding.bindingType) {
    case PortBindingType::kIngress:
    case PortBindingType::kIngressBridge:
    case PortBindingType::kEgressBridge:
    case PortBindingType::kCall:
    case PortBindingType::kService:
      if (linkRefKind != LinkRefKind::kQueue) {
        return absl::InvalidArgumentError(
            absl::StrCat(
                "binding type requires queue link_ref: ",
                binding.portName));
      }
      return absl::OkStatus();
    case PortBindingType::kEgress:
      if (linkRefKind != LinkRefKind::kQueue &&
          linkRefKind != LinkRefKind::kGathererSubport) {
        return absl::InvalidArgumentError(
            absl::StrCat(
                "egress link_ref must be queue or gatherer-subport ref: ",
                binding.portName));
      }
      return absl::OkStatus();
    case PortBindingType::kScatter:
    case PortBindingType::kGather:
      if (linkRefKind != LinkRefKind::kScatterGatherHandle &&
          linkRefKind != LinkRefKind::kQueue) {
        return absl::InvalidArgumentError(
            absl::StrCat(
                "scatter/gather link_ref must be UUID or <job>/<handle>: ",
                binding.portName));
      }
      return absl::OkStatus();
  }
  return absl::InvalidArgumentError(
      absl::StrCat("unsupported binding_type for port: ", binding.portName));
}

absl::Status PortBindingRegistry::_validateSubportNames(
    const std::vector<std::string>& subportNames) {
  absl::flat_hash_set<std::string> seenSubports;
  for (const std::string& subportName : subportNames) {
    if (subportName.empty()) {
      return absl::InvalidArgumentError("subport_name must not be empty");
    }
    if (subportName.find('/') != std::string::npos) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "subport_name must not contain '/': ",
              subportName));
    }
    const bool inserted = seenSubports.insert(subportName).second;
    if (!inserted) {
      return absl::AlreadyExistsError(
          absl::StrCat("duplicate subport_name metadata: ", subportName));
    }
  }
  return absl::OkStatus();
}

bool PortBindingRegistry::_isScatterGatherBindingType(
    const PortBindingType bindingType) {
  return bindingType == PortBindingType::kScatter ||
      bindingType == PortBindingType::kGather;
}

bool PortBindingRegistry::_isProducerBindingType(const PortBindingType bindingType) {
  return bindingType == PortBindingType::kEgress ||
      bindingType == PortBindingType::kEgressBridge ||
      bindingType == PortBindingType::kCall;
}

bool PortBindingRegistry::_isConsumerBindingType(const PortBindingType bindingType) {
  return bindingType == PortBindingType::kIngress ||
      bindingType == PortBindingType::kIngressBridge ||
      bindingType == PortBindingType::kGather ||
      bindingType == PortBindingType::kService;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
