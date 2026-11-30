#pragma once

#include <stdexcept>
#include <string>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Single domain exception for the braft OpNet sidecar subsystem.
 *
 * Lifecycle role:
 * - Thrown by sidecar components that use exception-based error transport
 *   (signal installation, the Kubernetes healthcheck probe) and caught at
 *   binary and thread entry points, where it is logged and translated.
 * - Deliberately flat: the sidecar has no need for a hierarchy of failure
 *   kinds, and callers that must distinguish causes read the message.
 *
 * Thread safety:
 * - Immutable after construction and safe to read concurrently. Copying and
 *   rethrowing across threads is safe.
 */
class SidecarError final : public std::runtime_error {
 public:
  /**
   * Construct with a human-readable message that names the failing operation
   * and any stable identifier needed to trace it.
   */
  explicit SidecarError(const std::string& message)
      : std::runtime_error(message) {}
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
