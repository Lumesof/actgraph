#pragma once

#include <array>
#include <compare>
#include <cstdint>
#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * Compact, deterministically ordered representation of a UUID identity.
 *
 * Lifecycle:
 * - Constructed by parsing UUID text at an RPC or snapshot boundary.
 * - Stored by value in deterministic state-machine containers.
 * - Converted back to canonical lowercase text at serialization boundaries.
 *
 * Thread safety:
 * - Immutable after construction and safe to read concurrently.
 */
class PackedUuid final {
 public:
  /**
   * Parses a 36-character hyphenated UUID.
   *
   * Uppercase and lowercase hexadecimal digits are accepted and normalize to
   * the same packed identity. Returns InvalidArgumentError for malformed text.
   */
  static absl::StatusOr<PackedUuid> parse(absl::string_view value);

  /** Returns the canonical lowercase hyphenated UUID text. */
  std::string toString() const;

  /** Compares UUID identities by their packed bytes. */
  bool operator==(const PackedUuid& other) const = default;

  /** Orders UUID identities lexicographically by their packed bytes. */
  std::strong_ordering operator<=>(const PackedUuid& other) const = default;

 private:
  explicit PackedUuid(std::array<std::uint8_t, 16> bytes);

  std::array<std::uint8_t, 16> bytes_;
};

static_assert(sizeof(PackedUuid) == 16);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
