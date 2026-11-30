#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"

#include <chrono>
#include <string>
#include <vector>

#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

using Stats = LeaderStartLatencyStats;
using std::chrono::microseconds;
using std::chrono::milliseconds;
using std::chrono::seconds;

Stats::Clock::time_point at(const milliseconds offset) {
  return Stats::Clock::time_point{} + std::chrono::hours(1) + offset;
}

bool contains(const std::string& line, const std::string& fragment) {
  return line.find(fragment) != std::string::npos;
}

TEST(LeaderStartLatencyStatsTest, test_nothingIsRecordedOrLoggedOutsideALeaderWindow) {
  Stats stats(Stats::Options{.window = seconds(60), .reportInterval = seconds(5)});
  // A follower: no leader start yet.
  EXPECT_TRUE(stats.recordCommitAt(microseconds(10), at(milliseconds(0))).empty());
  EXPECT_TRUE(stats.recordCommitAt(microseconds(10), at(seconds(30))).empty());
  EXPECT_TRUE(stats.onLeaderStopAt(at(seconds(31))).empty());
}

TEST(LeaderStartLatencyStatsTest, test_periodLinesAreRateLimitedAndCarryEveryComponent) {
  Stats stats(Stats::Options{.window = seconds(60), .reportInterval = seconds(5)});
  EXPECT_TRUE(stats.onLeaderStartAt(9, at(milliseconds(0))).empty());
  // Within the first period nothing is logged however much is recorded.
  for (int index = 1; index <= 100; ++index) {
    EXPECT_TRUE(stats.recordQueueWaitAt(microseconds(index), at(milliseconds(10))).empty());
    EXPECT_TRUE(stats.recordWriteLockWaitAt(microseconds(2 * index), at(milliseconds(10))).empty());
    EXPECT_TRUE(stats.recordCommitAt(microseconds(1000 * index), at(milliseconds(10))).empty());
    EXPECT_TRUE(stats.recordApplyAt(microseconds(3), at(milliseconds(10))).empty());
  }
  EXPECT_TRUE(stats.recordReadAt(
      Stats::ReadKind::kConnectionBinding, microseconds(0), microseconds(7),
      at(milliseconds(20))).empty());
  EXPECT_TRUE(stats.recordReadAt(
      Stats::ReadKind::kLocalSnapshot, microseconds(500), microseconds(40000),
      at(milliseconds(20))).empty());

  // The first record after the interval logs the period.
  const std::vector<std::string> lines =
      stats.recordApplyAt(microseconds(3), at(seconds(5)));
  ASSERT_EQ(lines.size(), 1u);
  const std::string& line = lines[0];
  EXPECT_TRUE(contains(line, "[braft_utils][event=leader_start_latency] term=9"))
      << line;
  EXPECT_TRUE(contains(line, "since_leader_start_ms=5000 span_ms=5000")) << line;
  EXPECT_TRUE(contains(line, "proposals=100")) << line;
  EXPECT_TRUE(contains(line, "queue_wait_us[n=100 p50=50 p90=90 p99=99 max=100]"))
      << line;
  EXPECT_TRUE(contains(line, "lock_wait_us[n=100 p50=100 p90=180 p99=198 max=200]"))
      << line;
  EXPECT_TRUE(contains(line, "commit_us[n=100 p50=50000 p90=90000 p99=99000 max=100000]"))
      << line;
  EXPECT_TRUE(contains(line, "apply_us[n=100 ")) << line;
  EXPECT_TRUE(contains(
      line,
      "reads=local_snapshot=1,linearizable_snapshot=0,connection_binding=1,"
      "ticket_count=0"))
      << line;
  EXPECT_TRUE(contains(line, "read_build_us[n=2 p50=7 p90=40000 p99=40000 max=40000]"))
      << line;

  // The next period starts empty, apart from the record that closed the last.
  const std::vector<std::string> next =
      stats.recordApplyAt(microseconds(3), at(seconds(10)));
  ASSERT_EQ(next.size(), 1u);
  EXPECT_TRUE(contains(next[0], "proposals=0")) << next[0];
  EXPECT_TRUE(contains(next[0], "apply_us[n=1 ")) << next[0];
}

TEST(LeaderStartLatencyStatsTest, test_theWindowEndsWithOneSummaryAndThenStaysQuiet) {
  Stats stats(Stats::Options{.window = seconds(60), .reportInterval = seconds(5)});
  stats.onLeaderStartAt(9, at(milliseconds(0)));
  stats.recordCommitAt(microseconds(10), at(seconds(1)));
  stats.recordCommitAt(microseconds(20), at(seconds(30)));

  const std::vector<std::string> lines =
      stats.recordCommitAt(microseconds(30), at(seconds(61)));
  ASSERT_EQ(lines.size(), 2u);
  EXPECT_TRUE(contains(lines[0], "event=leader_start_latency]")) << lines[0];
  EXPECT_TRUE(contains(lines[1], "event=leader_start_latency_window] term=9"))
      << lines[1];
  EXPECT_TRUE(contains(lines[1], "since_leader_start_ms=60000 span_ms=60000"))
      << lines[1];
  EXPECT_TRUE(contains(lines[1], "proposals=2")) << lines[1];

  EXPECT_TRUE(stats.recordCommitAt(microseconds(30), at(seconds(70))).empty());
  EXPECT_TRUE(stats.onLeaderStopAt(at(seconds(71))).empty());
}

TEST(LeaderStartLatencyStatsTest, test_losingLeadershipClosesTheWindowAndANewTermOpensOne) {
  Stats stats(Stats::Options{.window = seconds(60), .reportInterval = seconds(5)});
  stats.onLeaderStartAt(9, at(milliseconds(0)));
  stats.recordCommitAt(microseconds(10), at(seconds(1)));
  const std::vector<std::string> stopped = stats.onLeaderStopAt(at(seconds(2)));
  ASSERT_EQ(stopped.size(), 1u);
  EXPECT_TRUE(contains(stopped[0], "event=leader_start_latency_window] term=9"))
      << stopped[0];
  EXPECT_TRUE(contains(stopped[0], "span_ms=2000 proposals=1")) << stopped[0];

  EXPECT_TRUE(stats.recordCommitAt(microseconds(10), at(seconds(3))).empty());
  EXPECT_TRUE(stats.onLeaderStartAt(11, at(seconds(4))).empty());
  stats.recordCommitAt(microseconds(10), at(seconds(5)));
  const std::vector<std::string> lines =
      stats.recordCommitAt(microseconds(10), at(seconds(9)));
  ASSERT_EQ(lines.size(), 1u);
  EXPECT_TRUE(contains(lines[0], "term=11 since_leader_start_ms=5000")) << lines[0];
}

TEST(LeaderStartLatencyStatsTest, test_theWindowSummaryCoversEveryProposalOfABusyLeader) {
  // A busy leader proposes far more than the samples kept for percentiles.
  // Its window line must still describe the whole window, not its first
  // proposals: here the first half is fast and the second half slow.
  constexpr int kHalf = 20000;
  Stats stats(Stats::Options{
      .window = seconds(60), .reportInterval = seconds(60), .maxSamples = 1024});
  stats.onLeaderStartAt(9, at(milliseconds(0)));
  for (int index = 0; index < kHalf; ++index) {
    stats.recordCommitAt(microseconds(1000), at(seconds(1)));
  }
  for (int index = 0; index < kHalf; ++index) {
    stats.recordCommitAt(microseconds(100000), at(seconds(50)));
  }

  const std::vector<std::string> lines = stats.onLeaderStopAt(at(seconds(55)));
  ASSERT_EQ(lines.size(), 1u);
  const std::string& line = lines[0];
  EXPECT_TRUE(contains(line, "proposals=40000")) << line;
  EXPECT_TRUE(contains(line, "commit_us[n=40000 ")) << line;
  // Half the window's proposals took 100 ms: p90, p99 and max say so.
  EXPECT_TRUE(contains(line, " p90=100000 p99=100000 max=100000]")) << line;
}

TEST(LeaderStartLatencyStatsTest, test_noKeptSamplesReportsCountAndMaxWithoutPercentiles) {
  // maxSamples = 0 keeps no value for percentiles; the line still reports
  // how many were recorded and the largest, and reads no kept value.
  Stats stats(Stats::Options{
      .window = seconds(60), .reportInterval = seconds(60), .maxSamples = 0});
  stats.onLeaderStartAt(9, at(milliseconds(0)));
  stats.recordCommitAt(microseconds(1000), at(seconds(1)));
  stats.recordCommitAt(microseconds(3000), at(seconds(2)));

  const std::vector<std::string> lines = stats.onLeaderStopAt(at(seconds(5)));
  ASSERT_EQ(lines.size(), 1u);
  EXPECT_TRUE(contains(lines[0], "commit_us[n=2 max=3000]")) << lines[0];
}

}  // namespace
}  // namespace lumesof::braft_utils
