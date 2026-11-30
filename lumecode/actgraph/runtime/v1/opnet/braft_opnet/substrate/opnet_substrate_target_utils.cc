#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "absl/strings/string_view.h"

#include "lumecode/base/cc/net/net_targets.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

absl::string_view targetSchemePrefix(const absl::string_view target) {
  if (absl::StartsWith(target, "tcp://")) {
    return "tcp://";
  }
  if (absl::StartsWith(target, "tls://")) {
    return "tls://";
  }
  return "";
}

absl::StatusOr<std::string> canonicalizeTargetInternal(
    const absl::string_view target,
    const bool allowHostPortFallback) {
  const std::string cleaned = std::string(absl::StripAsciiWhitespace(target));
  if (cleaned.empty()) {
    return absl::InvalidArgumentError("target must be provided");
  }

  try {
    const absl::StatusOr<std::string> canonicalTarget =
        lumesof::base::net::canonicalizeSingleTarget(cleaned);
    if (canonicalTarget.ok()) {
      return *canonicalTarget;
    }
    ABSL_LOG(ERROR) << "canonicalizeTarget parse failure target=" << cleaned
                    << " error=" << canonicalTarget.status();
    if (
        allowHostPortFallback && cleaned.find("://") == std::string::npos &&
        cleaned.find(':') != std::string::npos) {
      return canonicalizeTargetInternal(
          absl::StrCat("tcp://", cleaned), false);
    }
    return absl::InvalidArgumentError(
        absl::StrCat("invalid target: ", canonicalTarget.status().message()));
  } catch (const std::exception& ex) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid target: ", ex.what()));
  }
}

}  // namespace

absl::StatusOr<std::string> canonicalizeTarget(const absl::string_view target) {
  return canonicalizeTargetInternal(target, true);
}

absl::StatusOr<std::vector<std::string>> canonicalizeTargetList(
    const absl::string_view rawTargets) {
  std::vector<std::string> orderedTargets;
  std::unordered_set<std::string> seenTargets;
  for (absl::string_view token :
       absl::StrSplit(rawTargets, ',', absl::SkipWhitespace())) {
    const absl::StatusOr<std::string> canonicalTarget =
        canonicalizeTarget(token);
    if (!canonicalTarget.ok()) {
      return canonicalTarget.status();
    }
    if (!seenTargets.insert(*canonicalTarget).second) {
      continue;
    }
    orderedTargets.push_back(*canonicalTarget);
  }
  if (orderedTargets.empty()) {
    return absl::InvalidArgumentError("at least one target must be provided");
  }
  return orderedTargets;
}

absl::StatusOr<std::string> normalizeDialTarget(const absl::string_view target) {
  return canonicalizeTarget(target);
}

absl::StatusOr<std::string> canonicalizeReachableTargetForScheme(
    const absl::string_view target,
    const absl::string_view referenceTarget) {
  const absl::StatusOr<std::string> canonicalTarget = canonicalizeTarget(target);
  if (!canonicalTarget.ok()) {
    return canonicalTarget;
  }
  const absl::string_view schemePrefix = targetSchemePrefix(referenceTarget);
  if (
      schemePrefix.empty() ||
      !absl::StartsWith(*canonicalTarget, "tcp://")) {
    return *canonicalTarget;
  }
  return absl::StrCat(
      schemePrefix,
      canonicalTarget->substr(std::string("tcp://").size()));
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
