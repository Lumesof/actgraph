#pragma once

#include <string>

#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {

/**
 * Derives a UUID from a capability namespace string and a payload string.
 *
 * The same inputs give the same UUID on every replica, so state-machine code
 * uses it for ids that must be the same everywhere (gatherer delivery queues,
 * Promise roots, Promise task deliveries, Promise task queues). Returns
 * canonical lowercase UUID text. The function is pure and thread-safe.
 */
std::string deriveDeterministicCapabilityId(
    absl::string_view capabilityNamespace,
    absl::string_view payload);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
