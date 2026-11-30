#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/pump_backoff.h"

#include <chrono>
#include <vector>

#include "absl/status/status.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using std::chrono::milliseconds;

// A long-poll window well past the expiry floor: an idle poll returns
// NOT_FOUND after the full window.
constexpr milliseconds kFullLongPoll{20000};
// A NOT_FOUND the substrate answered without holding the poll.
constexpr milliseconds kImmediate{1};

PumpBackoff makeBackoff() {
  PumpBackoffPolicy policy;
  policy.cap = milliseconds(100);
  return PumpBackoff(policy);
}

std::vector<int64_t> fastNotFoundDelays(PumpBackoff* backoff, const int count) {
  std::vector<int64_t> delays;
  for (int index = 0; index < count; ++index) {
    delays.push_back(
        backoff->recordPoll(absl::NotFoundError("no such connection"), kImmediate)
            .delay.count());
  }
  return delays;
}

TEST(PumpBackoffTest, test_longPollExpiryRepollsAtOnce) {
  PumpBackoff backoff = makeBackoff();
  for (int index = 0; index < 5; ++index) {
    const PumpBackoffDecision decision = backoff.recordPoll(
        absl::NotFoundError("dequeue long-poll timeout"), kFullLongPoll);
    EXPECT_EQ(decision.outcome, PumpPollOutcome::kLongPollExpired);
    EXPECT_EQ(decision.delay, milliseconds(0))
        << "the substrate already held the poll; waiting again is a dead window";
  }
}

TEST(PumpBackoffTest, test_fastNotFoundRepollsOnceThenDoublesToTheCap) {
  PumpBackoff backoff = makeBackoff();
  EXPECT_EQ(
      fastNotFoundDelays(&backoff, 8),
      (std::vector<int64_t>{0, 5, 10, 20, 40, 80, 100, 100}));
}

TEST(PumpBackoffTest, test_deliveryResetsTheFastNotFoundRun) {
  PumpBackoff backoff = makeBackoff();
  fastNotFoundDelays(&backoff, 4);
  const PumpBackoffDecision delivered =
      backoff.recordPoll(absl::OkStatus(), kImmediate);
  EXPECT_EQ(delivered.outcome, PumpPollOutcome::kDelivered);
  EXPECT_EQ(delivered.delay, milliseconds(0));
  EXPECT_EQ(
      fastNotFoundDelays(&backoff, 3), (std::vector<int64_t>{0, 5, 10}));
}

TEST(PumpBackoffTest, test_transientErrorsBackOffFromTenMillis) {
  PumpBackoff backoff = makeBackoff();
  std::vector<int64_t> delays;
  for (int index = 0; index < 6; ++index) {
    delays.push_back(
        backoff.recordPoll(absl::UnavailableError("substrate down"), kImmediate)
            .delay.count());
  }
  EXPECT_EQ(delays, (std::vector<int64_t>{10, 20, 40, 80, 100, 100}));
  backoff.recordPoll(absl::OkStatus(), kImmediate);
  EXPECT_EQ(
      backoff.recordPoll(absl::UnavailableError("substrate down"), kImmediate)
          .delay,
      milliseconds(10));
}

TEST(PumpBackoffTest, test_zeroCapDisablesEveryWait) {
  PumpBackoffPolicy policy;
  policy.cap = milliseconds(0);
  PumpBackoff backoff(policy);
  for (int index = 0; index < 4; ++index) {
    EXPECT_EQ(
        backoff.recordPoll(absl::NotFoundError("missing"), kImmediate).delay,
        milliseconds(0));
    EXPECT_EQ(
        backoff.recordPoll(absl::UnavailableError("down"), kImmediate).delay,
        milliseconds(0));
  }
}

TEST(PumpBackoffTest, test_classifySeparatesExpiryFromFastNotFoundByDuration) {
  const milliseconds expiryMin(50);
  EXPECT_EQ(
      PumpBackoff::classify(absl::NotFoundError("x"), milliseconds(50), expiryMin),
      PumpPollOutcome::kLongPollExpired);
  EXPECT_EQ(
      PumpBackoff::classify(absl::NotFoundError("x"), milliseconds(49), expiryMin),
      PumpPollOutcome::kFastNotFound);
  EXPECT_EQ(
      PumpBackoff::classify(absl::CancelledError("x"), kImmediate, expiryMin),
      PumpPollOutcome::kTransientError);
  EXPECT_EQ(
      PumpBackoff::classify(absl::InvalidArgumentError("x"), kImmediate, expiryMin),
      PumpPollOutcome::kOtherError);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
