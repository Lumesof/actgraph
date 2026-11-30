#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_conditional_log.h"

#include <cstdlib>
#include <string>

#include "absl/strings/ascii.h"
#include "absl/strings/strip.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

bool parseBoolEnv(const std::string& raw) {
  std::string normalized = std::string(absl::StripAsciiWhitespace(raw));
  absl::AsciiStrToLower(&normalized);
  return normalized == "1" || normalized == "true" || normalized == "yes" ||
      normalized == "on";
}

}  // namespace

bool isOpNetSubstrateConditionalLogEnabled() {
  static const bool enabled = []() -> bool {
    const char* raw =
        std::getenv("LUMESOF_OPNET_SUBSTRATE_CONDITIONAL_LOG_ENABLED");
    if (raw == nullptr) {
      return false;
    }
    return parseBoolEnv(raw);
  }();
  return enabled;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate

