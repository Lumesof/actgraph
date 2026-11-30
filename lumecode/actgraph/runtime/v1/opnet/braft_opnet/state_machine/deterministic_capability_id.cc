#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_capability_id.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr uint64_t kFnvOffsetBasis = 14695981039346656037ULL;
constexpr uint64_t kFnvPrime = 1099511628211ULL;

uint64_t fnv1a64(const absl::string_view value, uint64_t seed) {
  uint64_t hash = seed;
  for (const char c : value) {
    hash ^= static_cast<uint8_t>(c);
    hash *= kFnvPrime;
  }
  return hash;
}

std::string uuidFromHashes(const uint64_t firstHash, const uint64_t secondHash) {
  std::array<uint8_t, 16> bytes{};
  for (size_t i = 0; i < 8; ++i) {
    bytes[i] = static_cast<uint8_t>((firstHash >> ((7 - i) * 8)) & 0xFF);
    bytes[8 + i] = static_cast<uint8_t>((secondHash >> ((7 - i) * 8)) & 0xFF);
  }
  bytes[6] = static_cast<uint8_t>((bytes[6] & 0x0F) | 0x50);
  bytes[8] = static_cast<uint8_t>((bytes[8] & 0x3F) | 0x80);
  return absl::StrFormat(
      "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
      bytes[0],
      bytes[1],
      bytes[2],
      bytes[3],
      bytes[4],
      bytes[5],
      bytes[6],
      bytes[7],
      bytes[8],
      bytes[9],
      bytes[10],
      bytes[11],
      bytes[12],
      bytes[13],
      bytes[14],
      bytes[15]);
}

}  // namespace

std::string deriveDeterministicCapabilityId(
    const absl::string_view capabilityNamespace,
    const absl::string_view payload) {
  const std::string tuple = absl::StrFormat(
      "namespace=%s|payload=%s", capabilityNamespace, payload);
  const uint64_t firstHash = fnv1a64(tuple, kFnvOffsetBasis);
  const uint64_t secondHash =
      fnv1a64(tuple, kFnvOffsetBasis ^ 0x9e3779b97f4a7c15ULL);
  return uuidFromHashes(firstHash, secondHash);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
