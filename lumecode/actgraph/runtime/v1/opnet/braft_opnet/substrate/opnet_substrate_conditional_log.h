#pragma once

#include "absl/log/absl_log.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

// Runtime gate for high-signal substrate diagnostics that should remain
// independent from global vlog levels.
//
// Enable with:
//   LUMESOF_OPNET_SUBSTRATE_CONDITIONAL_LOG_ENABLED=true
bool isOpNetSubstrateConditionalLogEnabled();

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate

#define OPNET_SUBSTRATE_CONDITIONAL_LOG(LEVEL, CONDITION)                  \
  ABSL_LOG_IF(                                                              \
      LEVEL,                                                                \
      (CONDITION) &&                                                        \
          ::lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate \
              ::isOpNetSubstrateConditionalLogEnabled())

