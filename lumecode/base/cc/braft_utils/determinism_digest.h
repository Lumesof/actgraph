#pragma once

#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>

namespace lumesof::braft_utils {

/**
 * Computes a lowercase SHA-256 hex digest for `bytes`.
 */
absl::StatusOr<std::string> computeDeterminismDigest(absl::string_view bytes);

/**
 * Computes determinism digest of protobuf payload encoded with deterministic
 * serialization.
 */
absl::StatusOr<std::string> computeDeterminismDigestForProto(
    const google::protobuf::Message& message);

}  // namespace lumesof::braft_utils
