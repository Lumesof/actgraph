#pragma once

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {

/**
 * Shared error classes used by braft_utils interfaces.
 *
 * Thread safety: enum values are immutable and thread-safe.
 */
enum class ErrorClass {
  kInvalidArgument,
  kFailedPrecondition,
  kUnavailable,
  kInternal,
};

/**
 * Canonical status mapping contract:
 * - kInvalidArgument: schema validation/decode and parameter errors.
 * - kFailedPrecondition: lifecycle/role/state requirements not satisfied.
 * - kUnavailable: leader/quorum/transient availability failures.
 * - kInternal: invariant violations and unexpected internal failures.
 */

/**
 * Maps a braft_utils error class to the canonical absl status code.
 */
absl::StatusCode errorClassToStatusCode(ErrorClass errorClass);

/**
 * Creates an absl::Status using the shared error mapping.
 */
absl::Status makeStatus(ErrorClass errorClass, absl::string_view message);

}  // namespace lumesof::braft_utils
