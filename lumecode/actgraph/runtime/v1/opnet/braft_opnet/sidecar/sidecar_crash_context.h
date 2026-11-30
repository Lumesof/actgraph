#pragma once

#include <string>

#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

void setCrashPhase(absl::string_view phase);
void setCrashNodeId(absl::string_view nodeId);
void setCrashBindTarget(absl::string_view bindTarget);
void setCrashNodeControlTarget(absl::string_view nodeControlTarget);
void setCrashDataPlaneTarget(absl::string_view dataPlaneTarget);
void setCrashControllerTarget(absl::string_view controllerTarget);

std::string crashContextSummary();

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
