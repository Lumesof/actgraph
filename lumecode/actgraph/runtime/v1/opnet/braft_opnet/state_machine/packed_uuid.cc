#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"

#include <array>
#include <cstddef>
#include <cstdint>
#include <string>

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr std::size_t kUuidTextLength = 36;
constexpr std::size_t kPackedUuidLength = 16;
constexpr char kHexDigits[] = "0123456789abcdef";

int hexNibble(const char value) {
  if (value >= '0' && value <= '9') {
    return value - '0';
  }
  if (value >= 'a' && value <= 'f') {
    return value - 'a' + 10;
  }
  if (value >= 'A' && value <= 'F') {
    return value - 'A' + 10;
  }
  return -1;
}

bool isHyphenPosition(const std::size_t index) {
  return index == 8 || index == 13 || index == 18 || index == 23;
}

}  // namespace

PackedUuid::PackedUuid(std::array<std::uint8_t, 16> bytes)
    : bytes_(bytes) {}

absl::StatusOr<PackedUuid> PackedUuid::parse(
    const absl::string_view value) {
  if (value.size() != kUuidTextLength) {
    return absl::InvalidArgumentError("UUID must contain 36 characters");
  }

  std::array<std::uint8_t, kPackedUuidLength> bytes{};
  std::size_t nibbleIndex = 0;
  for (std::size_t textIndex = 0; textIndex < value.size(); ++textIndex) {
    if (isHyphenPosition(textIndex)) {
      if (value[textIndex] != '-') {
        return absl::InvalidArgumentError(
            "UUID must use canonical hyphen positions");
      }
      continue;
    }

    const int nibble = hexNibble(value[textIndex]);
    if (nibble < 0) {
      return absl::InvalidArgumentError(
          "UUID must contain only hexadecimal digits");
    }
    const std::size_t byteIndex = nibbleIndex / 2;
    if (nibbleIndex % 2 == 0) {
      bytes[byteIndex] = static_cast<std::uint8_t>(nibble << 4);
    } else {
      bytes[byteIndex] = static_cast<std::uint8_t>(
          bytes[byteIndex] | static_cast<std::uint8_t>(nibble));
    }
    ++nibbleIndex;
  }

  return PackedUuid(bytes);
}

std::string PackedUuid::toString() const {
  std::array<char, kUuidTextLength> text{};
  std::size_t textIndex = 0;
  for (const std::uint8_t byte : bytes_) {
    if (isHyphenPosition(textIndex)) {
      text[textIndex] = '-';
      ++textIndex;
    }
    text[textIndex] = kHexDigits[byte >> 4];
    text[textIndex + 1] = kHexDigits[byte & 0x0f];
    textIndex += 2;
  }
  return std::string(text.data(), text.size());
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
