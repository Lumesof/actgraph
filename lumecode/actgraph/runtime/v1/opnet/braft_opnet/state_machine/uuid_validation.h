#pragma once

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * Returns true when value is a canonical UUID string:
 * xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx.
 */
bool isValidUuid(absl::string_view value);

/**
 * Validates a UUID field and returns InvalidArgumentError on mismatch.
 */
absl::Status validateUuidField(
    absl::string_view fieldName,
    absl::string_view value);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
