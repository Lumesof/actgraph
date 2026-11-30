#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/heartbeat_reporter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/responsiveness_tracker.h"

#include <cstddef>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/base/log_severity.h"
#include "absl/log/log_entry.h"
#include "absl/log/log_sink.h"
#include "absl/log/log_sink_registry.h"
#include "absl/status/status.h"
#include "absl/strings/match.h"
#include "absl/strings/string_view.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

/**
 * Heartbeat transport that returns scripted statuses, then OK.
 *
 * Thread safety: not thread-safe; used from the single test thread.
 */
class ScriptedHeartbeatTransport final : public IHeartbeatTransport {
 public:
  // From IHeartbeatTransport interface.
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

/**
 * Log sink that keeps every line logged while it is registered.
 *
 * Thread safety: thread-safe; Send() is called from any logging thread.
 */
class CapturingLogSink final : public absl::LogSink {
 public:
  CapturingLogSink() { absl::AddLogSink(this); }
  ~CapturingLogSink() override { absl::RemoveLogSink(this); }

  // From absl::LogSink interface.
  void Send(const absl::LogEntry& entry) override {
    std::lock_guard<std::mutex> lock(mutex_);
    lines_.push_back(Line{
        .severity = entry.log_severity(),
        .message = std::string(entry.text_message()),
    });
  }

  // Number of captured lines at any severity containing `needle`.
  size_t countContaining(const absl::string_view needle) const {
    std::lock_guard<std::mutex> lock(mutex_);
    size_t count = 0;
    for (const Line& line : lines_) {
      if (absl::StrContains(line.message, needle)) {
        ++count;
      }
    }
    return count;
  }

  // Number of captured lines at exactly `severity` containing every needle.
  size_t countAt(
      const absl::LogSeverity severity,
      const std::vector<absl::string_view>& needles) const {
    std::lock_guard<std::mutex> lock(mutex_);
    size_t count = 0;
    for (const Line& line : lines_) {
      if (line.severity != severity) {
        continue;
      }
      bool matches = true;
      for (const absl::string_view needle : needles) {
        matches = matches && absl::StrContains(line.message, needle);
      }
      if (matches) {
        ++count;
      }
    }
    return count;
  }

 private:
  struct Line {
    absl::LogSeverity severity;
    std::string message;
  };

  mutable std::mutex mutex_;
  std::vector<Line> lines_;
};

/**
 * One test's reporter wired to a scripted transport, a real responsiveness
 * tracker, a controllable clock, a no-op sleep and a capturing summary sink.
 */
struct ReporterHarness {
  ReporterHarness(
      const std::string& nodeId,
      const int64_t summaryIntervalMillis,
      const int32_t maxConsecutiveFailures = 100)
      : tracker(60000, [this]() { return nowMillis; }) {
    reporter = std::make_unique<HeartbeatReporter>(
        HeartbeatReporterConfig{
            .nodeId = nodeId,
            .heartbeatIntervalMillis = 100,
            .initialBackoffMillis = 10,
            .maxBackoffMillis = 40,
            .maxConsecutiveFailures = maxConsecutiveFailures,
            .logSummaryIntervalMillis = summaryIntervalMillis,
        },
        &transport,
        &tracker,
        HeartbeatReporter::OperatorStatusProviderFn{},
        [](int64_t /*sleepMillis*/) {},
        [this]() { return nowMillis; },
        [this](const HeartbeatLogSummary& summary) { summaries.push_back(summary); });
  }

  // Runs one reporter iteration at the current clock, then advances the clock.
  void runOneIterationThenAdvance(const int64_t advanceMillis) {
    const absl::Status status = reporter->runIterations(1);
    EXPECT_TRUE(status.ok()) << status;
    nowMillis += advanceMillis;
  }

  int64_t nowMillis = 1000000;
  ScriptedHeartbeatTransport transport;
  ResponsivenessTracker tracker;
  std::vector<HeartbeatLogSummary> summaries;
  std::unique_ptr<HeartbeatReporter> reporter;
};

TEST(HeartbeatReporterLogSummaryTest, SummaryAggregatesSuccessfulSends) {
  ReporterHarness harness("node-summary-ok", 1000);

  for (int i = 0; i < 25; ++i) {
    harness.runOneIterationThenAdvance(100);
  }

  // Iterations run at offsets 0, 100, ..., 2400 ms. The window started at 0
  // closes at 1000 (11 sends) and the next one at 2000 (10 sends); the four
  // sends at 2100..2400 are still pending.
  ASSERT_EQ(harness.summaries.size(), 2U);
  EXPECT_EQ(harness.summaries[0].sentCount, 11);
  EXPECT_EQ(harness.summaries[1].sentCount, 10);
  EXPECT_EQ(harness.summaries[0].sentCount + harness.summaries[1].sentCount, 21);
  EXPECT_EQ(harness.summaries[0].failedCount, 0);
  EXPECT_EQ(harness.summaries[1].failedCount, 0);
  EXPECT_EQ(harness.summaries[0].windowStartUnixMillis, 1000000);
  EXPECT_EQ(harness.summaries[0].windowEndUnixMillis, 1001000);
  EXPECT_EQ(harness.summaries[1].windowStartUnixMillis, 1001000);
  EXPECT_EQ(harness.summaries[1].windowEndUnixMillis, 1002000);
  EXPECT_EQ(harness.summaries[1].lastOperatorStatus, "code=-1 state=UNKNOWN");
  EXPECT_EQ(harness.transport.callCount, 25);
}

TEST(HeartbeatReporterLogSummaryTest, SummaryCountsFailures) {
  ReporterHarness harness("node-summary-fail", 1000);
  harness.transport.statuses = {
      absl::OkStatus(),
      absl::UnavailableError("controller down a"),
      absl::OkStatus(),
      absl::UnavailableError("controller down b"),
  };

  for (int i = 0; i < 3; ++i) {
    harness.runOneIterationThenAdvance(100);
  }
  EXPECT_TRUE(harness.summaries.empty());

  // The fourth iteration (a failed send) lands on the window boundary and
  // closes the window.
  harness.nowMillis = 1001000;
  harness.runOneIterationThenAdvance(0);

  ASSERT_EQ(harness.summaries.size(), 1U);
  EXPECT_EQ(harness.summaries[0].sentCount, 2);
  EXPECT_EQ(harness.summaries[0].failedCount, 2);
  EXPECT_EQ(harness.summaries[0].windowStartUnixMillis, 1000000);
  EXPECT_EQ(harness.summaries[0].windowEndUnixMillis, 1001000);
}

TEST(HeartbeatReporterLogSummaryTest, NoSummaryForEmptyWindow) {
  ReporterHarness harness("node-summary-empty", 1000);

  harness.nowMillis += 10 * 1000;
  harness.reporter->requestStop();
  harness.reporter.reset();

  EXPECT_TRUE(harness.summaries.empty());
  EXPECT_EQ(harness.transport.callCount, 0);
}

TEST(HeartbeatReporterLogSummaryTest, PendingWindowFlushedOnStop) {
  ReporterHarness harness("node-summary-stop", 1000);

  for (int i = 0; i < 3; ++i) {
    harness.runOneIterationThenAdvance(100);
  }
  EXPECT_TRUE(harness.summaries.empty());

  harness.reporter->requestStop();
  ASSERT_EQ(harness.summaries.size(), 1U);
  EXPECT_EQ(harness.summaries[0].sentCount, 3);
  EXPECT_EQ(harness.summaries[0].failedCount, 0);

  // Destruction after the flush does not emit the same window again.
  harness.reporter.reset();
  EXPECT_EQ(harness.summaries.size(), 1U);
}

TEST(HeartbeatReporterLogSummaryTest, EachFailureAndStatusChangeIsLogged) {
  CapturingLogSink logSink;
  // Threshold above the three scripted failures: every failure sleeps a
  // backoff and is logged on its own.
  ReporterHarness harness("node-summary-log", 1000, /*maxConsecutiveFailures=*/5);
  harness.transport.statuses = {
      absl::OkStatus(),
      absl::UnavailableError("controller down a"),
      absl::OkStatus(),
      absl::UnavailableError("controller down b"),
      absl::UnavailableError("controller down c"),
  };

  for (int i = 0; i < 5; ++i) {
    harness.runOneIterationThenAdvance(100);
  }
  // Responsiveness moves from UNKNOWN to RUNNING once the operator is active.
  harness.tracker.recordOperatorActivity();
  harness.runOneIterationThenAdvance(100);
  harness.runOneIterationThenAdvance(100);

  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kWarning,
          {"sidecar heartbeat send failed", "node_id=node-summary-log"}),
      3U);
  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kWarning,
          {"node_id=node-summary-log", "consecutive_failures=2", "controller down c"}),
      1U);
  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kInfo,
          {"sidecar heartbeat status change", "node_id=node-summary-log"}),
      2U);
  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kInfo,
          {"node_id=node-summary-log",
           "from=none",
           "to=code=-1 state=UNKNOWN",
           "message=operator activity has not been observed yet"}),
      1U);
  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kInfo,
          {"node_id=node-summary-log",
           "from=code=-1 state=UNKNOWN",
           "to=code=-1 state=RUNNING"}),
      1U);
}

TEST(HeartbeatReporterLogSummaryTest, ThresholdFailureIsCountedButNotLogged) {
  CapturingLogSink logSink;
  ReporterHarness harness("node-summary-threshold", 1000, /*maxConsecutiveFailures=*/2);
  harness.transport.statuses = {
      absl::UnavailableError("controller down a"),
      absl::UnavailableError("controller down b"),
  };

  harness.runOneIterationThenAdvance(100);
  const absl::Status thresholdStatus = harness.reporter->runIterations(1);
  EXPECT_EQ(thresholdStatus.code(), absl::StatusCode::kUnavailable) << thresholdStatus;

  // Only the first failure (below the threshold) writes a "send failed" line;
  // the caller logs the returned threshold error.
  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kWarning,
          {"sidecar heartbeat send failed", "node_id=node-summary-threshold"}),
      1U);
  EXPECT_EQ(logSink.countContaining("controller down b"), 0U);

  harness.reporter->requestStop();
  ASSERT_EQ(harness.summaries.size(), 1U);
  EXPECT_EQ(harness.summaries[0].sentCount, 0);
  EXPECT_EQ(harness.summaries[0].failedCount, 2);
}

TEST(HeartbeatReporterLogSummaryTest, DefaultSinkWritesOneSummaryLine) {
  CapturingLogSink logSink;
  int64_t nowMillis = 5000;
  ResponsivenessTracker tracker(60000, [&nowMillis]() { return nowMillis; });
  ScriptedHeartbeatTransport transport;
  HeartbeatReporter reporter(
      HeartbeatReporterConfig{
          .nodeId = "node-summary-default",
          .heartbeatIntervalMillis = 100,
          .logSummaryIntervalMillis = 1000,
      },
      &transport,
      &tracker,
      {},
      [](int64_t /*sleepMillis*/) {},
      [&nowMillis]() { return nowMillis; });

  for (int i = 0; i < 5; ++i) {
    const absl::Status status = reporter.runIterations(1);
    ASSERT_TRUE(status.ok()) << status;
    nowMillis += 100;
  }
  reporter.requestStop();

  EXPECT_EQ(
      logSink.countAt(
          absl::LogSeverity::kInfo,
          {"sidecar heartbeat summary", "node_id=node-summary-default", "sent=5",
           "failed=0"}),
      1U);
  // Normal sends are not logged one by one: the only lines for this node are
  // the first status change and the summary.
  EXPECT_EQ(logSink.countContaining("node_id=node-summary-default"), 2U);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
