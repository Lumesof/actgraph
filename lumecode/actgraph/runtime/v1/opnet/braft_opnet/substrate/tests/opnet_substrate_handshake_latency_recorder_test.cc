#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_handshake_latency_recorder.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using Recorder = OpNetSubstrateHandshakeLatencyRecorder;
using std::chrono::milliseconds;

Recorder::Attempt attemptOf(
    const Recorder::Outcome outcome,
    const bool afterFailure,
    const int64_t connectMs,
    const int64_t handshakeMs) {
  return Recorder::Attempt{
      .target = "unix:///tmp/replica.sock",
      .afterFailure = afterFailure,
      .outcome = outcome,
      .connect = milliseconds(connectMs),
      .handshake = milliseconds(handshakeMs),
  };
}

TEST(OpNetSubstrateHandshakeLatencyRecorderTest,
     test_summaryIsDueOnlyOnceTheIntervalHasPassed) {
  Recorder recorder(milliseconds(60000), 100);
  const auto start = Recorder::Clock::time_point{} + std::chrono::hours(1);
  EXPECT_EQ(
      recorder.recordAt(attemptOf(Recorder::Outcome::kOk, false, 1, 2), start),
      "");
  EXPECT_EQ(
      recorder.recordAt(
          attemptOf(Recorder::Outcome::kOk, false, 1, 2),
          start + milliseconds(59999)),
      "");
  // The attempt that finds the window due is reported in the next window,
  // not merged into the due one.
  const std::string summary = recorder.recordAt(
      attemptOf(Recorder::Outcome::kOk, true, 1, 2), start + milliseconds(60000));
  EXPECT_NE(summary, "");
  EXPECT_NE(summary.find("attempts=2"), std::string::npos) << summary;
  EXPECT_NE(summary.find("first_open/ok=2"), std::string::npos) << summary;
  EXPECT_EQ(summary.find("reconnect/ok"), std::string::npos) << summary;
  EXPECT_EQ(
      recorder.recordAt(
          attemptOf(Recorder::Outcome::kOk, false, 1, 2),
          start + milliseconds(60001)),
      "");
  const std::string next = recorder.flushAt(start + milliseconds(60002));
  EXPECT_NE(next.find("attempts=2"), std::string::npos) << next;
  EXPECT_NE(next.find("reconnect/ok=1"), std::string::npos) << next;
}

// A reconnect episode's end reports the window at once, whatever its age, and
// an empty window reports nothing.
TEST(OpNetSubstrateHandshakeLatencyRecorderTest,
     test_flushReportsTheWindowWhateverItsAge) {
  Recorder recorder(milliseconds(60000), 100);
  const auto start = Recorder::Clock::time_point{} + std::chrono::hours(1);
  EXPECT_EQ(recorder.flushAt(start), "");
  recorder.recordAt(
      attemptOf(Recorder::Outcome::kHelloTimeout, true, 1, 500), start);
  const std::string summary = recorder.flushAt(start + milliseconds(1));
  EXPECT_NE(summary.find("attempts=1"), std::string::npos) << summary;
  EXPECT_NE(summary.find("reconnect/hello_timeout=1"), std::string::npos)
      << summary;
  EXPECT_EQ(recorder.flushAt(start + milliseconds(2)), "");
  EXPECT_EQ(recorder.flushIfDueAt(start + milliseconds(120000)), "");
}

// Lets the periodic flush run one check at a time and tells the test when
// that check is done.
class TickGate final {
 public:
  bool waitForTick() {
    std::unique_lock<std::mutex> lock(mutex_);
    ++entries_;
    changed_.notify_all();
    changed_.wait(lock, [this] { return closed_ || released_ > consumed_; });
    if (closed_) {
      return false;
    }
    ++consumed_;
    return true;
  }

  // Runs one check of the flush loop and waits until it finished.
  bool tick() {
    std::unique_lock<std::mutex> lock(mutex_);
    ++released_;
    changed_.notify_all();
    return changed_.wait_for(lock, kHangGuard, [this] {
      return consumed_ == released_ && entries_ > consumed_;
    });
  }

  void close() {
    std::lock_guard<std::mutex> lock(mutex_);
    closed_ = true;
    changed_.notify_all();
  }

 private:
  static constexpr auto kHangGuard = std::chrono::seconds(60);

  std::mutex mutex_;
  std::condition_variable changed_;
  int entries_ = 0;
  int released_ = 0;
  int consumed_ = 0;
  bool closed_ = false;
};

// A window is reported once it is due even when no further attempt comes,
// as after the last failover of a quiet process.
TEST(OpNetSubstrateHandshakeLatencyRecorderTest,
     test_periodicFlushReportsADueWindowWithoutAnotherAttempt) {
  const auto start = Recorder::Clock::time_point{} + std::chrono::hours(1);
  std::atomic<int64_t> nowMillis{0};
  std::mutex summariesMutex;
  std::vector<std::string> summaries;
  TickGate gate;
  Recorder recorder(milliseconds(60000), 100);
  // Destroyed before the recorder, whose destructor joins the flush thread.
  struct CloseGate {
    TickGate* gate;
    ~CloseGate() { gate->close(); }
  } closeGate{&gate};
  recorder.startPeriodicFlush(
      [&gate] { return gate.waitForTick(); },
      [&nowMillis, start] { return start + milliseconds(nowMillis.load()); },
      [&summariesMutex, &summaries](const std::string& summary) {
        std::lock_guard<std::mutex> lock(summariesMutex);
        summaries.push_back(summary);
      });
  const auto summariesSoFar = [&summariesMutex, &summaries] {
    std::lock_guard<std::mutex> lock(summariesMutex);
    return summaries;
  };

  recorder.recordAt(attemptOf(Recorder::Outcome::kOk, true, 1, 2), start);
  nowMillis.store(59999);
  ASSERT_TRUE(gate.tick());
  EXPECT_TRUE(summariesSoFar().empty());

  nowMillis.store(60000);
  ASSERT_TRUE(gate.tick());
  const std::vector<std::string> reported = summariesSoFar();
  ASSERT_EQ(reported.size(), 1u);
  EXPECT_NE(reported[0].find("attempts=1"), std::string::npos) << reported[0];

  // Nothing is left to report.
  nowMillis.store(180000);
  ASSERT_TRUE(gate.tick());
  EXPECT_EQ(summariesSoFar().size(), 1u);
}

TEST(OpNetSubstrateHandshakeLatencyRecorderTest,
     test_summaryReportsPercentilesAndOutcomes) {
  Recorder recorder(milliseconds(1000), 1000);
  const auto start = Recorder::Clock::time_point{} + std::chrono::hours(1);
  // Handshakes of 1..100 ms, every tenth a reconnect after a failure.
  for (int index = 1; index <= 100; ++index) {
    EXPECT_EQ(
        recorder.recordAt(
            attemptOf(Recorder::Outcome::kOk, index % 10 == 0, 1, index),
            start),
        "");
  }
  // A connect that timed out reached no handshake.
  EXPECT_EQ(
      recorder.recordAt(
          attemptOf(Recorder::Outcome::kConnectTimeout, true, 1000, -1), start),
      "");
  const std::string summary = recorder.flushIfDueAt(start + milliseconds(1000));
  EXPECT_NE(summary.find("attempts=101"), std::string::npos) << summary;
  EXPECT_NE(
      summary.find("outcomes=first_open/ok=90,reconnect/connect_timeout=1,"
                   "reconnect/ok=10"),
      std::string::npos)
      << summary;
  EXPECT_NE(
      summary.find("handshake_ms[n=100 p50=50 p90=90 p99=99 max=100]"),
      std::string::npos)
      << summary;
  EXPECT_NE(
      summary.find("reconnect_handshake_ms[n=10 p50=50 p90=90 p99=100 "
                   "max=100]"),
      std::string::npos)
      << summary;
  EXPECT_NE(
      summary.find("connect_ms[n=101 p50=1 p90=1 p99=1 max=1000]"),
      std::string::npos)
      << summary;
}

TEST(OpNetSubstrateHandshakeLatencyRecorderTest,
     test_samplesPastTheCapAreCountedButNotKept) {
  Recorder recorder(milliseconds(1000), 2);
  const auto start = Recorder::Clock::time_point{} + std::chrono::hours(1);
  recorder.recordAt(attemptOf(Recorder::Outcome::kOk, false, 1, 5), start);
  recorder.recordAt(attemptOf(Recorder::Outcome::kOk, false, 1, 6), start);
  recorder.recordAt(attemptOf(Recorder::Outcome::kOk, false, 1, 7), start);
  const std::string summary = recorder.flushIfDueAt(start + milliseconds(1000));
  EXPECT_NE(summary.find("attempts=3"), std::string::npos) << summary;
  EXPECT_NE(summary.find("handshake_ms[n=2 "), std::string::npos) << summary;
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
