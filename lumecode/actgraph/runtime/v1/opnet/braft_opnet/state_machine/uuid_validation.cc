#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

#include <cctype>
#include <string>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

bool isAsciiHex(const char c) {
  return std::isdigit(c) != 0 ||
      (c >= 'a' && c <= 'f') ||
      (c >= 'A' && c <= 'F');
}

}  // namespace

bool isValidUuid(const absl::string_view value) {
  constexpr size_t kUuidLength = 36;
  if (value.size() != kUuidLength) {
    return false;
  }

  for (size_t i = 0; i < value.size(); ++i) {
    const char c = value[i];
    if (i == 8 || i == 13 || i == 18 || i == 23) {
      if (c != '-') {
        return false;
      }
      continue;
    }
    if (!isAsciiHex(c)) {
      return false;
    }
  }
  return true;
}

absl::Status validateUuidField(
    const absl::string_view fieldName,
    const absl::string_view value) {
  if (!isValidUuid(value)) {
    return absl::InvalidArgumentError(
        std::string(fieldName) + " must be a valid UUID");
  }
  return absl::OkStatus();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
