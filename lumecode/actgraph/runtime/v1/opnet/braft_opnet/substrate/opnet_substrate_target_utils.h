#pragma once

#include <vector>
#include <string>
#include <utility>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/string_view.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

absl::StatusOr<std::string> canonicalizeTarget(absl::string_view target);
absl::StatusOr<std::vector<std::string>> canonicalizeTargetList(
    absl::string_view rawTargets);
absl::StatusOr<std::string> normalizeDialTarget(absl::string_view target);
absl::StatusOr<std::string> canonicalizeReachableTargetForScheme(
    absl::string_view target,
    absl::string_view referenceTarget);

template <typename ResponseT, typename ResolveTargetFnT>
bool maybeSetRedirectOutcome(
    ResponseT* response,
    const absl::Status& status,
    ResolveTargetFnT&& resolveTargetFn) {
  auto isLeaderRedirectStatus = [](const absl::Status& candidate) -> bool {
    if (
        candidate.code() != absl::StatusCode::kUnavailable &&
        candidate.code() != absl::StatusCode::kFailedPrecondition) {
      return false;
    }
    const absl::string_view message = candidate.message();
    return message == "leader required" || message == "not leader" ||
        absl::StartsWith(message, "write requires leader");
  };
  if (
      response == nullptr ||
      !isLeaderRedirectStatus(status)) {
    // A MUTATION_FENCED refusal is expected for as long as the fence is set;
    // the adapter logs it, rate limited, so it is not warned per request.
    if (response != nullptr &&
        (status.code() == absl::StatusCode::kUnavailable ||
         status.code() == absl::StatusCode::kFailedPrecondition) &&
        !absl::StartsWith(
            status.message(), state_machine::kMutationFencedPrefix)) {
      ABSL_LOG(WARNING)
          << "substrate non-redirectable availability/precondition status="
          << status;
    }
    return false;
  }
  ABSL_LOG(WARNING) << "substrate redirect candidate status=" << status;
  const absl::StatusOr<std::string> leaderTarget = resolveTargetFn();
  if (!leaderTarget.ok()) {
    ABSL_LOG(ERROR) << "substrate redirect resolution failed status="
                    << leaderTarget.status()
                    << " original_status=" << status;
    return false;
  }
  const absl::StatusOr<std::string> canonicalTarget =
      canonicalizeTarget(*leaderTarget);
  if (!canonicalTarget.ok()) {
    ABSL_LOG(ERROR) << "substrate redirect canonicalization failed target="
                    << *leaderTarget
                    << " status=" << canonicalTarget.status()
                    << " original_status=" << status;
    return false;
  }
  response->mutable_redirect()->set_target(*canonicalTarget);
  ABSL_LOG(WARNING) << "substrate redirect emitted target=" << *canonicalTarget
                    << " original_status=" << status;
  return true;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
