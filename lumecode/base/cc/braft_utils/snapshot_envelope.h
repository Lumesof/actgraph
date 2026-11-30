#pragma once

#include <cstdint>
#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {

/**
 * Versioned snapshot envelope used for persisted raft snapshots.
 *
 * Thread safety: value type. Immutable after construction in normal use.
 */
struct SnapshotEnvelope {
  uint32_t snapshotVersion = 0;
  int64_t lastAppliedIndex = 0;
  int64_t lastAppliedTerm = 0;
  std::string checksum;
  std::string payloadBytes;
};

inline constexpr uint32_t kSnapshotEnvelopeVersion = 1;

/**
 * Computes a lowercase SHA-256 hex digest for `bytes`.
 */
absl::StatusOr<std::string> computeSha256DigestHex(absl::string_view bytes);

/**
 * Constructs a v1 envelope and computes checksum for `payloadBytes`.
 */
absl::StatusOr<SnapshotEnvelope> buildSnapshotEnvelope(
    absl::string_view payloadBytes,
    int64_t lastAppliedIndex,
    int64_t lastAppliedTerm);

/**
 * Encodes snapshot envelope into canonical binary bytes.
 */
absl::StatusOr<std::string> encodeSnapshotEnvelope(
    const SnapshotEnvelope& envelope);

/**
 * Decodes envelope from canonical binary bytes.
 */
absl::StatusOr<SnapshotEnvelope> decodeSnapshotEnvelope(absl::string_view bytes);

}  // namespace lumesof::braft_utils
