#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_crash_context.h"

#include <mutex>
#include <string>
#include <vector>

#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

struct CrashContextState {
  std::mutex mutex;
  std::string phase;
  std::string nodeId;
  std::string bindTarget;
  std::string nodeControlTarget;
  std::string dataPlaneTarget;
  std::string controllerTarget;
};

CrashContextState& state() {
  static CrashContextState instance;
  return instance;
}

void setField(
    std::string CrashContextState::* field,
    const absl::string_view value) {
  CrashContextState& crashState = state();
  std::lock_guard<std::mutex> lock(crashState.mutex);
  crashState.*field = std::string(value);
}

}  // namespace

void setCrashPhase(const absl::string_view phase) {
  setField(&CrashContextState::phase, phase);
}

void setCrashNodeId(const absl::string_view nodeId) {
  setField(&CrashContextState::nodeId, nodeId);
}

void setCrashBindTarget(const absl::string_view bindTarget) {
  setField(&CrashContextState::bindTarget, bindTarget);
}

void setCrashNodeControlTarget(const absl::string_view nodeControlTarget) {
  setField(&CrashContextState::nodeControlTarget, nodeControlTarget);
}

void setCrashDataPlaneTarget(const absl::string_view dataPlaneTarget) {
  setField(&CrashContextState::dataPlaneTarget, dataPlaneTarget);
}

void setCrashControllerTarget(const absl::string_view controllerTarget) {
  setField(&CrashContextState::controllerTarget, controllerTarget);
}

std::string crashContextSummary() {
  CrashContextState& crashState = state();
  std::vector<std::string> fields;
  {
    std::lock_guard<std::mutex> lock(crashState.mutex);
    if (!crashState.phase.empty()) {
      fields.push_back(absl::StrCat("phase=", crashState.phase));
    }
    if (!crashState.nodeId.empty()) {
      fields.push_back(absl::StrCat("node_id=", crashState.nodeId));
    }
    if (!crashState.bindTarget.empty()) {
      fields.push_back(absl::StrCat("bind_target=", crashState.bindTarget));
    }
    if (!crashState.nodeControlTarget.empty()) {
      fields.push_back(
          absl::StrCat("node_control_target=", crashState.nodeControlTarget));
    }
    if (!crashState.dataPlaneTarget.empty()) {
      fields.push_back(
          absl::StrCat("data_plane_target=", crashState.dataPlaneTarget));
    }
    if (!crashState.controllerTarget.empty()) {
      fields.push_back(
          absl::StrCat("controller_target=", crashState.controllerTarget));
    }
  }
  return absl::StrCat("{", absl::StrJoin(fields, " "), "}");
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
