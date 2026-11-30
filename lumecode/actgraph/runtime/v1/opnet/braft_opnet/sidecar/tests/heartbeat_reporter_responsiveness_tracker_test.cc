#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/heartbeat_reporter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/responsiveness_tracker.h"

#include <cstdint>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

class FakeHeartbeatTransport final : public IHeartbeatTransport {
 public:
  absl::Status sendHeartbeat(const HeartbeatPayload& payload) override {
    sentPayloads.push_back(payload);
    if (callCount < static_cast<int>(statuses.size())) {
      return statuses[callCount++];
    }
    ++callCount;
    return absl::OkStatus();
  }

  std::vector<absl::Status> statuses;
  std::vector<HeartbeatPayload> sentPayloads;
  int callCount = 0;
};

TEST(ResponsivenessTrackerTest, transitionsToNotResponsiveOnlyWhenWorkExists) {
  int64_t nowMillis = 0;
  ResponsivenessTracker tracker(1000, [&nowMillis]() { return nowMillis; });

  tracker.refresh();
  ResponsivenessSnapshot snapshot = tracker.snapshot();
  EXPECT_EQ(snapshot.state, ResponsivenessState::kUnknown);

  nowMillis = 100;
  tracker.recordOperatorActivity();
  tracker.setHasWork(true);

  nowMillis = 800;
  tracker.refresh();
  snapshot = tracker.snapshot();
  EXPECT_EQ(snapshot.state, ResponsivenessState::kRunning);

  nowMillis = 1501;
  tracker.refresh();
  snapshot = tracker.snapshot();
  EXPECT_EQ(snapshot.state, ResponsivenessState::kNotResponsive);

  tracker.setHasWork(false);
  tracker.refresh();
  snapshot = tracker.snapshot();
  EXPECT_EQ(snapshot.state, ResponsivenessState::kRunning);
}

TEST(HeartbeatReporterTest, appliesBackoffThenResetsAfterSuccess) {
  int64_t nowMillis = 1000;
  ResponsivenessTracker tracker(2000, [&nowMillis]() { return nowMillis; });
  tracker.recordOperatorActivity();
  tracker.setHasWork(true);

  FakeHeartbeatTransport transport;
  transport.statuses = {
      absl::UnavailableError("temporary-a"),
      absl::UnavailableError("temporary-b"),
      absl::OkStatus(),
  };

  std::vector<int64_t> sleepDurations;
  HeartbeatReporter reporter(
      HeartbeatReporterConfig{
          .nodeId = "node-1",
          .heartbeatIntervalMillis = 1000,
          .initialBackoffMillis = 50,
          .maxBackoffMillis = 200,
          .maxConsecutiveFailures = 5,
      },
      &transport,
      &tracker,
      {},
      [&sleepDurations](const int64_t sleepMillis) {
        sleepDurations.push_back(sleepMillis);
      },
      [&nowMillis]() { return nowMillis; });

  const absl::Status runStatus = reporter.runIterations(3);
  EXPECT_TRUE(runStatus.ok()) << runStatus;
  EXPECT_EQ(sleepDurations, std::vector<int64_t>({50, 100, 1000}));
  EXPECT_EQ(reporter.consecutiveFailureCount(), 0);
  EXPECT_EQ(reporter.currentBackoffMillis(), 50);

  ASSERT_FALSE(transport.sentPayloads.empty());
  EXPECT_EQ(transport.sentPayloads.front().nodeId, "node-1");
  EXPECT_TRUE(transport.sentPayloads.front().hasWork);
}

TEST(HeartbeatReporterTest, returnsErrorWhenFailureThresholdExceeded) {
  int64_t nowMillis = 2000;
  ResponsivenessTracker tracker(1000, [&nowMillis]() { return nowMillis; });
  tracker.recordOperatorActivity();
  tracker.setHasWork(true);

  FakeHeartbeatTransport transport;
  transport.statuses = {
      absl::UnavailableError("f1"),
      absl::UnavailableError("f2"),
      absl::UnavailableError("f3"),
  };

  std::vector<int64_t> sleepDurations;
  HeartbeatReporter reporter(
      HeartbeatReporterConfig{
          .nodeId = "node-2",
          .heartbeatIntervalMillis = 1000,
          .initialBackoffMillis = 40,
          .maxBackoffMillis = 160,
          .maxConsecutiveFailures = 3,
      },
      &transport,
      &tracker,
      {},
      [&sleepDurations](const int64_t sleepMillis) {
        sleepDurations.push_back(sleepMillis);
      },
      [&nowMillis]() { return nowMillis; });

  const absl::Status runStatus = reporter.runIterations(3);
  EXPECT_EQ(runStatus.code(), absl::StatusCode::kUnavailable);
  EXPECT_EQ(sleepDurations, std::vector<int64_t>({40, 80}));
  EXPECT_EQ(reporter.consecutiveFailureCount(), 3);
}

TEST(HeartbeatReporterTest, forwardsOperatorStatusFromProvider) {
  int64_t nowMillis = 3000;
  ResponsivenessTracker tracker(1000, [&nowMillis]() { return nowMillis; });
  tracker.recordOperatorActivity();
  tracker.setHasWork(true);

  FakeHeartbeatTransport transport;
  std::vector<int64_t> sleepDurations;
  HeartbeatReporter reporter(
      HeartbeatReporterConfig{
          .nodeId = "node-3",
          .heartbeatIntervalMillis = 1000,
          .initialBackoffMillis = 10,
          .maxBackoffMillis = 20,
          .maxConsecutiveFailures = 3,
      },
      &transport,
      &tracker,
      [](const ResponsivenessSnapshot&) {
        return HeartbeatOperatorStatus{
            .statusCode = 5,
            .message = "operator launch failed",
        };
      },
      [&sleepDurations](const int64_t sleepMillis) {
        sleepDurations.push_back(sleepMillis);
      },
      [&nowMillis]() { return nowMillis; });

  const absl::Status runStatus = reporter.runIterations(1);
  EXPECT_TRUE(runStatus.ok()) << runStatus;
  ASSERT_EQ(transport.sentPayloads.size(), 1);
  EXPECT_EQ(transport.sentPayloads.front().operatorStatusCode, 5);
  EXPECT_EQ(transport.sentPayloads.front().statusMessage, "operator launch failed");
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
