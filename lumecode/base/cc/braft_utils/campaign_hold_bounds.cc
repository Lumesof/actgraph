#include "lumecode/base/cc/braft_utils/campaign_hold_bounds.h"

#include <algorithm>
#include <string>

#include "absl/strings/numbers.h"

namespace lumesof::braft_utils {
namespace {

// braft/raft.h: NodeOptions() sets max_clock_drift_ms(1000); braft/node.cpp:
// DEFINE_int32(raft_max_election_delay_ms, 1000, ...).
constexpr int kBraftDefaultMaxClockDriftMs = 1000;
constexpr int kBraftDefaultMaxElectionDelayMs = 1000;

}  // namespace

int braftDefaultMaxClockDriftMs() {
  return kBraftDefaultMaxClockDriftMs;
}

int braftMaxElectionDelayMs() {
  std::string value;
  int delayMs = 0;
  if (gflags::GetCommandLineOption("raft_max_election_delay_ms", &value) &&
      absl::SimpleAtoi(value, &delayMs)) {
    return delayMs;
  }
  return kBraftDefaultMaxElectionDelayMs;
}

int minimumCampaignHoldTimeoutMs(
    const int electionTimeoutMs, const int maxClockDriftMs) {
  // random_timeout (braft/node.cpp): each election timer period is drawn
  // from [T, T + min(T, raft_max_election_delay_ms)].
  const int latestCaughtUpCampaignMs = electionTimeoutMs + maxClockDriftMs +
      electionTimeoutMs + std::min(electionTimeoutMs, braftMaxElectionDelayMs());
  return latestCaughtUpCampaignMs + kCampaignHoldMarginMs;
}

}  // namespace lumesof::braft_utils
