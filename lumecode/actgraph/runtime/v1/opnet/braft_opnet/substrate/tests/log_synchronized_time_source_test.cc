// Substrate design §7.1 (replicated time) on simulated nodes: each node has
// its own monotonic and wall clocks (offsets from one true time), its own
// applied last-fenced time C and snapshot restore count, and a real
// LogSynchronizedTimeSource. The simulation advances 1 ms at a time; every
// millisecond each node applies the fences due to it and runs its sampler
// once. The leader stamps a fence every fence interval; the fence applies on
// each node one commit latency (plus that node's extra lag) later.

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/log_synchronized_time_source.h"

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <deque>
#include <memory>
#include <optional>
#include <vector>

#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr int64_t kMillisecond = 1000;
constexpr int64_t kSecond = 1000 * kMillisecond;
constexpr int64_t kMinute = 60 * kSecond;
constexpr int64_t kHour = 60 * kMinute;
// The configured fence interval I. The simulated leader stamps a fence every I
// unless a test gives the cluster a slower loop period; each time source gets
// it to tell a silence from a rejected increase (the starvation warning).
constexpr int64_t kFenceIntervalMicros = 100 * kMillisecond;
constexpr int64_t kCommitLatencyMicros = 7 * kMillisecond;
// An arbitrary true time in 2026, in Unix microseconds.
constexpr int64_t kTrueStartMicros = 1'790'000'000LL * kSecond;
// Longer than the 1000-fence window (100 s), so a follower's window holds
// samples from the current leadership only when it takes over.
constexpr int64_t kLeadershipMicros = 101 * kSecond;

using FencedTime = LogSynchronizedTimeSource::FencedTime;

struct NodeClocks {
  int64_t monotonicOffsetMicros = 0;
  int64_t wallOffsetMicros = 0;
  // How much later than the commit latency this node applies each fence.
  int64_t extraLagMicros = 0;
  // Up to this much more, varying fence to fence (deterministic).
  int64_t lagJitterMicros = 0;
};

using Freeze = LogSynchronizedTimeSource::Freeze;
constexpr size_t kSpan = LogSynchronizedTimeSource::kVelocitySpanIncreases;

class SimulatedCluster {
 public:
  explicit SimulatedCluster(
      const std::vector<NodeClocks>& clocks,
      const int64_t loopPeriodMicros = kFenceIntervalMicros)
      : loopPeriodMicros_(loopPeriodMicros) {
    for (const NodeClocks& nodeClocks : clocks) {
      auto node = std::make_unique<Node>();
      node->clocks = nodeClocks;
      Node* rawNode = node.get();
      node->timeSource = std::make_unique<LogSynchronizedTimeSource>(
          [rawNode]() { return rawNode->applied; },
          kFenceIntervalMicros,
          LogSynchronizedTimeSource::Clocks{
              .wallUnixMicros =
                  [this, rawNode]() {
                    return trueMicros_ + rawNode->clocks.wallOffsetMicros;
                  },
              .monotonicMicros =
                  [this, rawNode]() {
                    // Boot-relative, like steady_clock: far from Unix time.
                    return trueMicros_ - kTrueStartMicros + 42 * kSecond +
                        rawNode->clocks.monotonicOffsetMicros;
                  },
          },
          [rawNode]() { return rawNode->caughtUp; });
      nodes_.push_back(std::move(node));
    }
  }

  // Ends the current leadership, if any, as braft's leader stop does.
  void stopLeader() {
    if (leader_.has_value()) {
      nodes_[*leader_]->timeSource->onLeaderStop(epoch_);
      leader_.reset();
    }
  }

  // Makes `index` leader for a new epoch, after the previous leader stops.
  std::optional<Freeze> handOffTo(const size_t index) {
    stopLeader();
    leader_ = index;
    ++epoch_;
    return nodes_[index]->timeSource->onLeaderStart(epoch_);
  }

  // Restarts `index`: a new process clears its samples, then braft restores
  // its snapshot, whose C is `snapshotFencedMicros`.
  void restartNode(const size_t index, const int64_t snapshotFencedMicros) {
    Node& node = *nodes_[index];
    node.timeSource->clearSamples();
    node.timeSource->sampleOnce();
    node.applied.unixMicros = snapshotFencedMicros;
    ++node.applied.restoreCount;
    node.pending.clear();
  }

  // Replays every stamped fence after `fromMicros` on `index`, reading C
  // after each, as braft applies a restarted replica's committed backlog:
  // behind the commit index until the last entry, whose read sees the
  // replica caught up.
  void replayBacklog(const size_t index, const int64_t fromMicros) {
    Node& node = *nodes_[index];
    node.caughtUp = false;
    for (const int64_t fence : stampedFences_) {
      if (fence > fromMicros) {
        node.applied.unixMicros = fence;
        if (fence == stampedFences_.back()) {
          node.caughtUp = true;
        }
        node.timeSource->sampleOnce();
      }
    }
    node.caughtUp = true;
  }

  // Cuts `index` off: it applies no fence until chunkedCatchUp.
  void partition(const size_t index) {
    nodes_[index]->detached = true;
    nodes_[index]->pending.clear();
  }

  // Brings `index` up to the newest stamped fence as braft sends a lagging
  // follower its backlog: `chunks` AppendEntries `chunkGapMicros` apart, or
  // one fence per AppendEntries when `chunks` is 0.
  // braft clamps a follower's commit index to what it has appended, so the
  // replica reads caught up after every chunk. Fences stamped meanwhile
  // arrive with the last chunk; then it applies live fences again.
  void chunkedCatchUp(
      const size_t index,
      const int chunks,
      const int64_t chunkGapMicros) {
    Node& node = *nodes_[index];
    node.detached = true;
    node.pending.clear();
    std::vector<int64_t> backlog;
    for (const int64_t fence : stampedFences_) {
      if (fence > node.applied.unixMicros) {
        backlog.push_back(fence);
      }
    }
    const int chunkCount =
        chunks > 0 ? chunks : static_cast<int>(backlog.size());
    for (int chunk = 1; chunk <= chunkCount && !backlog.empty(); ++chunk) {
      const size_t end = backlog.size() * static_cast<size_t>(chunk) /
          static_cast<size_t>(chunkCount);
      if (end > 0) {
        node.applied.unixMicros =
            std::max(node.applied.unixMicros, backlog[end - 1]);
      }
      node.caughtUp = true;
      advance(chunkGapMicros);
    }
    node.applied.unixMicros =
        std::max(node.applied.unixMicros, stampedFences_.back());
    node.detached = false;
  }

  // Brings `index` from its applied fence up to the newest stamped one,
  // applying the backlog one fence at a time at `rate` times real time (C
  // advances `rate` times as fast as T), reading caught up throughout as
  // braft's commit-index clamp makes it. Fences stamped meanwhile join the
  // backlog; then it applies live fences again.
  void replayAtRate(const size_t index, const double rate) {
    Node& node = *nodes_[index];
    node.detached = true;
    node.pending.clear();
    node.caughtUp = true;
    size_t next = 0;
    while (true) {
      while (next < stampedFences_.size() &&
             stampedFences_[next] <= node.applied.unixMicros) {
        ++next;
      }
      if (next == stampedFences_.size()) {
        break;
      }
      const int64_t gap = stampedFences_[next] - node.applied.unixMicros;
      advance(std::max<int64_t>(
          kMillisecond,
          static_cast<int64_t>(static_cast<double>(gap) / rate) /
              kMillisecond * kMillisecond));
      node.applied.unixMicros = stampedFences_[next];
    }
    node.detached = false;
  }

  size_t sampleCount(const size_t index) const {
    return nodes_[index]->timeSource->sampleCount();
  }

  // Installs the newest committed fence on `index` by snapshot, as braft does
  // for a follower too far behind the log.
  void installSnapshot(const size_t index) {
    Node& node = *nodes_[index];
    node.applied.unixMicros = committedFence();
    ++node.applied.restoreCount;
    node.pending.clear();
  }

  // Advances true time by `micros`, one millisecond at a time. Each step:
  // due fences apply, the leader stamps a fence when one is due, then every
  // node samples.
  void advance(const int64_t micros) {
    for (int64_t step = 0; step < micros; step += kMillisecond) {
      trueMicros_ += kMillisecond;
      for (const std::unique_ptr<Node>& node : nodes_) {
        while (!node->pending.empty() &&
               node->pending.front().applyAtMicros <= trueMicros_) {
          node->applied.unixMicros = std::max(
              node->applied.unixMicros, node->pending.front().fencedUnixMicros);
          node->pending.pop_front();
        }
      }
      if (leader_.has_value() && trueMicros_ >= nextFenceMicros_) {
        nextFenceMicros_ = trueMicros_ + loopPeriodMicros_;
        const int64_t fenced = leaderTime();
        stampedFences_.push_back(fenced);
        committedFence_ = std::max(committedFence_, fenced);
        for (const std::unique_ptr<Node>& node : nodes_) {
          if (node->detached) {
            continue;
          }
          const int64_t jitter = node->clocks.lagJitterMicros == 0
              ? 0
              : static_cast<int64_t>(stampedFences_.size() * 7919 % 101) *
                  node->clocks.lagJitterMicros / 100;
          node->pending.push_back(
              PendingFence{
                  .applyAtMicros = trueMicros_ + kCommitLatencyMicros +
                      node->clocks.extraLagMicros + jitter,
                  .fencedUnixMicros = fenced,
              });
        }
      }
      for (const std::unique_ptr<Node>& node : nodes_) {
        node->timeSource->sampleOnce();
      }
    }
  }

  // What the leader stamps a command with now.
  int64_t leaderTime() {
    return nodes_[*leader_]->timeSource->sampleServerUnixMicros();
  }

  // The largest fence stamped so far (each commits; the sim loses none).
  int64_t committedFence() const { return committedFence_; }
  // The largest fence applied on `index`.
  int64_t appliedFence(const size_t index) const {
    return nodes_[index]->applied.unixMicros;
  }

  int64_t trueMicros() const { return trueMicros_; }
  const std::vector<int64_t>& stampedFences() const { return stampedFences_; }
  NodeClocks& clocks(const size_t index) { return nodes_[index]->clocks; }

 private:
  struct PendingFence {
    int64_t applyAtMicros = 0;
    int64_t fencedUnixMicros = 0;
  };

  struct Node {
    NodeClocks clocks;
    FencedTime applied;
    bool caughtUp = true;
    bool detached = false;
    std::deque<PendingFence> pending;
    std::unique_ptr<LogSynchronizedTimeSource> timeSource;
  };

  const int64_t loopPeriodMicros_;
  int64_t trueMicros_ = kTrueStartMicros;
  int64_t nextFenceMicros_ = 0;
  int64_t committedFence_ = 0;
  uint64_t epoch_ = 0;
  std::optional<size_t> leader_;
  std::vector<std::unique_ptr<Node>> nodes_;
  std::vector<int64_t> stampedFences_;
};

// Test 1: an hour of fence ticks with a fixed commit latency, one leader.
// Cluster time tracks the leader's clock exactly; the decaying skew this
// replaced lost L/8 per tick here (31.5 s over the hour).
TEST(LogSynchronizedTimeSourceTest, test_leaderFenceTicksDoNotDrift) {
  SimulatedCluster cluster({NodeClocks{}});
  cluster.handOffTo(0);
  const int64_t clusterMinusTrue = cluster.leaderTime() - cluster.trueMicros();
  // Bootstrap seeds the wall clock.
  EXPECT_EQ(clusterMinusTrue, 0);
  for (int minute = 0; minute < 60; ++minute) {
    cluster.advance(kMinute);
    EXPECT_EQ(cluster.leaderTime() - cluster.trueMicros(), clusterMinusTrue)
        << "after " << minute + 1 << " min";
  }
  EXPECT_EQ(cluster.stampedFences().size(), 36000U);
  EXPECT_GT(cluster.committedFence(), 0);
}

// Test 2: a follower that sampled with lag L takes over: its first stamp is
// at or above its last applied fence and exactly L behind continuous (each
// sample sees its fence L after it was stamped); then 30 handoffs among
// three nodes at varied phases.
TEST(LogSynchronizedTimeSourceTest, test_leaderChangeStepsBackByTheLag) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  // Mid-period, well after the last fence applied.
  cluster.advance(53 * kMillisecond);
  cluster.handOffTo(1);
  const int64_t firstStamp = cluster.leaderTime();
  EXPECT_GE(firstStamp, cluster.appliedFence(1));
  EXPECT_EQ(
      firstStamp,
      cluster.trueMicros() + continuousOffset - kCommitLatencyMicros);

  size_t leader = 1;
  int64_t lastStamp = firstStamp;
  constexpr int kHandoffs = 30;
  for (int handoff = 0; handoff < kHandoffs; ++handoff) {
    // Each handoff lands at a different phase of the fence period.
    const int64_t leadership =
        kLeadershipMicros + (handoff * 37 % 100) * kMillisecond;
    for (int64_t elapsed = 0; elapsed < leadership; elapsed += kMillisecond) {
      cluster.advance(kMillisecond);
      const int64_t stamp = cluster.leaderTime();
      // Within one leadership a stamp never decreases, and never falls below
      // the leader's last applied fence.
      ASSERT_GE(stamp, lastStamp) << "handoff " << handoff;
      ASSERT_GE(stamp, cluster.appliedFence(leader)) << "handoff " << handoff;
      lastStamp = stamp;
    }
    leader = (leader + 1 + static_cast<size_t>(handoff % 2)) % 3;
    cluster.handOffTo(leader);
    const int64_t stamp = cluster.leaderTime();
    ASSERT_GE(stamp, cluster.appliedFence(leader)) << "handoff " << handoff;
    // A handoff steps back by at most the lag.
    ASSERT_EQ(stamp, lastStamp - kCommitLatencyMicros) << "handoff " << handoff;
    lastStamp = stamp;
  }
  // Fences only ever increase.
  const std::vector<int64_t>& fences = cluster.stampedFences();
  for (size_t index = 1; index < fences.size(); ++index) {
    ASSERT_GT(fences[index], fences[index - 1]) << "fence " << index;
  }
  // Never ahead of continuous, and behind by at most the lag per handoff.
  const int64_t drift =
      cluster.leaderTime() - (cluster.trueMicros() + continuousOffset);
  EXPECT_EQ(drift, -(kHandoffs + 1) * kCommitLatencyMicros);
}

// Test 3: the leader's wall clock steps by an hour, both ways, mid
// leadership; so does a follower's while it samples. Cluster time does not
// move: only the monotonic clock feeds it.
TEST(LogSynchronizedTimeSourceTest, test_wallClockStepHasNoEffect) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(3 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  cluster.clocks(0).wallOffsetMicros = kHour;
  cluster.clocks(1).wallOffsetMicros = -kHour;
  cluster.advance(3 * kSecond);
  EXPECT_EQ(cluster.leaderTime() - cluster.trueMicros(), continuousOffset);

  cluster.clocks(0).wallOffsetMicros = -kHour;
  cluster.advance(2 * kSecond);
  EXPECT_EQ(cluster.leaderTime() - cluster.trueMicros(), continuousOffset);

  // The follower whose wall clock stepped takes over: still continuous.
  cluster.handOffTo(1);
  EXPECT_EQ(
      cluster.leaderTime() - cluster.trueMicros(),
      continuousOffset - kCommitLatencyMicros);
}

// Test 4: nodes whose monotonic clocks differ by seconds and minutes and
// whose wall clocks differ by seconds. S = C - T absorbs each node's offsets,
// so every handoff steps back by exactly the lag, and cluster time follows
// the first leader's wall clock whichever node leads later.
TEST(LogSynchronizedTimeSourceTest, test_nodeClockOffsetsDoNotBreakHandoffs) {
  SimulatedCluster cluster({
      NodeClocks{
          .monotonicOffsetMicros = -3 * kMinute,
          .wallOffsetMicros = -4 * kSecond,
      },
      NodeClocks{
          .monotonicOffsetMicros = 5 * kMinute,
          .wallOffsetMicros = 9 * kSecond,
      },
      NodeClocks{
          .monotonicOffsetMicros = 7 * kSecond,
          .wallOffsetMicros = 3 * kSecond,
      },
  });
  cluster.handOffTo(0);
  EXPECT_EQ(cluster.leaderTime() - cluster.trueMicros(), -4 * kSecond);
  cluster.advance(2 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();
  EXPECT_EQ(continuousOffset, -4 * kSecond);

  int64_t previousOffset = continuousOffset;
  constexpr int kHandoffs = 30;
  for (int handoff = 0; handoff < kHandoffs; ++handoff) {
    cluster.handOffTo(static_cast<size_t>((handoff + 1) % 3));
    const int64_t offset = cluster.leaderTime() - cluster.trueMicros();
    EXPECT_EQ(offset, previousOffset - kCommitLatencyMicros)
        << "handoff " << handoff;
    cluster.advance(kLeadershipMicros + handoff * 11 * kMillisecond);
    previousOffset = cluster.leaderTime() - cluster.trueMicros();
  }
  // Seconds of wall offset and minutes of monotonic offset never showed.
  EXPECT_EQ(previousOffset, continuousOffset - kHandoffs * kCommitLatencyMicros);
}

// Test 5: no leader for several seconds. No fences means no samples, so the
// next leader's offset is the one the window held, and the gap counts in
// cluster time. (The 1 ms-sampled window this replaced kept sampling the
// stopped C and lost the gap.)
TEST(LogSynchronizedTimeSourceTest, test_leaderlessGapCountsInClusterTime) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  for (const int64_t gap : {7 * kSecond, 30 * kSecond, kHour}) {
    const int64_t before = cluster.leaderTime();
    cluster.stopLeader();
    cluster.advance(gap);
    cluster.handOffTo(gap == 30 * kSecond ? 2 : 1);
    const int64_t after = cluster.leaderTime();
    EXPECT_EQ(after - before, gap - kCommitLatencyMicros) << "gap " << gap;
    cluster.advance(kLeadershipMicros);
  }
  // Three handoffs, each a lag behind; every gap counted.
  EXPECT_EQ(
      cluster.leaderTime() - cluster.trueMicros(),
      continuousOffset - 3 * kCommitLatencyMicros);
}

// Test 6: a full-cluster restart from snapshots whose C is 30 s old, after
// 20 s down. Restore is a baseline, not an advance, so no node has a sample:
// the first leader seeds from its wall clock, counting the downtime, and its
// time advances from there (no freeze at the old C).
TEST(LogSynchronizedTimeSourceTest, test_fullRestartFromAnOldSnapshotStartsAtWallTime) {
  SimulatedCluster cluster({
      NodeClocks{.wallOffsetMicros = 2 * kSecond},
      NodeClocks{.wallOffsetMicros = -1 * kSecond},
      NodeClocks{.wallOffsetMicros = 3 * kSecond},
  });
  cluster.handOffTo(0);
  cluster.advance(60 * kSecond);
  const int64_t snapshotFenced = cluster.committedFence() - 30 * kSecond;

  cluster.stopLeader();
  cluster.advance(20 * kSecond);
  for (size_t index = 0; index < 3; ++index) {
    cluster.restartNode(index, snapshotFenced);
  }
  // The election takes a second; reads see only the restored C.
  cluster.advance(1 * kSecond);
  cluster.handOffTo(1);
  const int64_t first = cluster.leaderTime();
  EXPECT_EQ(first, cluster.trueMicros() - 1 * kSecond);
  EXPECT_GE(first, cluster.appliedFence(1));
  cluster.advance(1 * kSecond);
  EXPECT_EQ(cluster.leaderTime(), first + 1 * kSecond);
}

// Test 6b: the same full-cluster restart, but braft replays the 60 s of
// committed fences after the snapshot before the first leader starts (20 s
// down). Replayed fences apply behind the commit index and the one that ends
// the replay is the first increase after a baseline, so none is a sample:
// the leader seeds from its wall clock, counting the downtime, and does not
// freeze at the last replayed fence.
TEST(LogSynchronizedTimeSourceTest, test_fullRestartReplayingItsLogStartsAtWallTime) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  const int64_t snapshotFenced = cluster.committedFence() - 60 * kSecond;

  cluster.stopLeader();
  cluster.advance(20 * kSecond);
  for (size_t index = 0; index < 3; ++index) {
    cluster.restartNode(index, snapshotFenced);
  }
  cluster.advance(1 * kSecond);
  cluster.replayBacklog(1, snapshotFenced);
  cluster.handOffTo(1);
  const int64_t first = cluster.leaderTime();
  EXPECT_EQ(first, cluster.trueMicros());
  cluster.advance(10 * kSecond);
  EXPECT_EQ(cluster.leaderTime(), first + 10 * kSecond);
}

// Test 6c: one replica restarts from a 60 s-old snapshot while the cluster
// runs and replays its backlog. It fills its window only from fences applied
// after it caught up, so when it leads it steps back by the lag only.
TEST(LogSynchronizedTimeSourceTest, test_restartedReplicaSamplesOnlyAfterCatchingUp) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  const int64_t snapshotFenced = cluster.committedFence() - 60 * kSecond;
  cluster.restartNode(2, snapshotFenced);
  cluster.replayBacklog(2, snapshotFenced);
  cluster.advance(3 * kSecond);
  cluster.handOffTo(2);
  EXPECT_EQ(
      cluster.leaderTime() - cluster.trueMicros(),
      continuousOffset - kCommitLatencyMicros);
}

// Test 6f: a slow leader loop. Its work takes 2I after each sleep of I, so
// fences arrive 3I apart. C and T still advance together between fences, so
// followers sample them, and a follower whose wall clock is 3 s off leads a
// lag behind continuous (not from its wall clock).
TEST(LogSynchronizedTimeSourceTest, test_slowLoopPeriodIsStillSampled) {
  SimulatedCluster cluster(
      {NodeClocks{}, NodeClocks{.wallOffsetMicros = 3 * kSecond}, NodeClocks{}},
      3 * kFenceIntervalMicros);
  cluster.handOffTo(0);
  cluster.advance(10 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();
  EXPECT_GT(cluster.sampleCount(1), 20U);
  const std::optional<Freeze> freeze = cluster.handOffTo(1);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_TRUE(freeze->confident);
  EXPECT_EQ(
      cluster.leaderTime() - cluster.trueMicros(),
      continuousOffset - kCommitLatencyMicros);
}

// A fence stamped while a follower catches up reaches it with the last chunk,
// one fence (dC = I) after the previous chunk was read 1-2 ms before: within
// the tolerance, so it is a sample, low by its time in the backlog (here at
// most the 30 ms catch-up). It is one sample among about twenty, so a leader
// right after sits a lag behind continuous to within this slack.
constexpr int64_t kCatchUpSlackMicros = 5 * kMillisecond;

void expectLagBehind(const int64_t offset, const int64_t continuousOffset) {
  EXPECT_LE(offset, continuousOffset - kCommitLatencyMicros);
  EXPECT_GE(
      offset, continuousOffset - kCommitLatencyMicros - kCatchUpSlackMicros);
}

// Test 6d: a partitioned follower catches up in 15 AppendEntries chunks
// 2 ms apart, reading caught up between chunks. The first increase comes
// after 20 s in which C did not move, the rest move C far faster than T, so
// none is a sample. When it leads 2 s later it is a lag behind, as if never
// partitioned, give or take the catch-up's last fence (kCatchUpSlackMicros).
TEST(LogSynchronizedTimeSourceTest, test_chunkedCatchUpAfterAPartitionIsNotSampled) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(5 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  cluster.partition(2);
  cluster.advance(20 * kSecond);
  const size_t samplesBefore = cluster.sampleCount(2);
  ASSERT_GT(samplesBefore, 0U);
  cluster.chunkedCatchUp(2, 15, 2 * kMillisecond);
  EXPECT_EQ(cluster.sampleCount(2), samplesBefore);

  cluster.advance(3 * kSecond);
  cluster.handOffTo(2);
  expectLagBehind(cluster.leaderTime() - cluster.trueMicros(), continuousOffset);
}

// Test 6d2: the same partition, caught up one fence per AppendEntries (large
// entries), 2 ms and then 20 ms apart: each increase moves C one interval
// while T moves 2 or 20 ms, within the absolute noise bound I but more than
// twice as fast as T, so none is a sample.
TEST(LogSynchronizedTimeSourceTest, test_oneFencePerChunkCatchUpIsNotSampled) {
  for (const int64_t chunkGap : {2 * kMillisecond, 20 * kMillisecond}) {
    SCOPED_TRACE(chunkGap);
    SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
    cluster.handOffTo(0);
    cluster.advance(5 * kSecond);
    const int64_t continuousOffset =
        cluster.leaderTime() - cluster.trueMicros();

    cluster.partition(2);
    cluster.advance(20 * kSecond);
    const size_t samplesBefore = cluster.sampleCount(2);
    ASSERT_GT(samplesBefore, 0U);
    cluster.chunkedCatchUp(2, 0, chunkGap);
    EXPECT_EQ(cluster.sampleCount(2), samplesBefore);

    cluster.advance(3 * kSecond);
    cluster.handOffTo(2);
    expectLagBehind(cluster.leaderTime() - cluster.trueMicros(), continuousOffset);
  }
}

// Test 6g: a follower partitioned for 20 s catches up replaying its backlog
// at 1.2x real time, one fence at a time, caught up throughout. C runs 20%
// faster than T over every span, so none of it is a sample.
TEST(LogSynchronizedTimeSourceTest, test_slowReplayAtOnePointTwoIsRejected) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(5 * kSecond);
  cluster.partition(2);
  cluster.advance(20 * kSecond);
  const size_t samplesBefore = cluster.sampleCount(2);
  ASSERT_GT(samplesBefore, 0U);
  cluster.replayAtRate(2, 1.2);
  EXPECT_EQ(cluster.sampleCount(2), samplesBefore);
}

// Test 6h: a replica restarts from a 10 s-old snapshot, replays its backlog
// at 1.2x real time and is elected the moment it catches up: its window
// holds only catch-up increases, none good, so it is not confident and
// seeds from its wall clock (2 s ahead here), and its time runs from there
// rather than waiting at C.
TEST(LogSynchronizedTimeSourceTest, test_electedRightAfterCatchUpSeedsFromTheWallClock) {
  SimulatedCluster cluster({
      NodeClocks{},
      NodeClocks{},
      NodeClocks{.wallOffsetMicros = 2 * kSecond},
  });
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  cluster.restartNode(2, cluster.committedFence() - 10 * kSecond);
  cluster.replayAtRate(2, 1.2);
  EXPECT_EQ(cluster.sampleCount(2), 0U);
  const std::optional<Freeze> freeze = cluster.handOffTo(2);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_FALSE(freeze->confident);
  const int64_t first = cluster.leaderTime();
  EXPECT_EQ(first, cluster.trueMicros() + 2 * kSecond);
  cluster.advance(1 * kSecond);
  EXPECT_EQ(cluster.leaderTime(), first + 1 * kSecond);
}

// Test 6i: a live follower whose lag varies by up to 30 ms fence to fence.
// Over a ten-fence span v stays within about 3% of 1, so it samples, leads
// confident, and steps back by at most its worst lag.
TEST(LogSynchronizedTimeSourceTest, test_liveFollowerWithLagJitterIsConfident) {
  constexpr int64_t kJitterMicros = 30 * kMillisecond;
  SimulatedCluster cluster({
      NodeClocks{},
      NodeClocks{.lagJitterMicros = kJitterMicros},
      NodeClocks{},
  });
  cluster.handOffTo(0);
  cluster.advance(20 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();
  EXPECT_GT(cluster.sampleCount(1), 150U);
  const std::optional<Freeze> freeze = cluster.handOffTo(1);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_TRUE(freeze->confident);
  const int64_t offset = cluster.leaderTime() - cluster.trueMicros();
  EXPECT_LE(offset, continuousOffset - kCommitLatencyMicros);
  EXPECT_GE(offset, continuousOffset - kCommitLatencyMicros - kJitterMicros);
}

// Test 6e: the same chunked catch-up after a restart from a 60 s-old
// snapshot. The restore is a baseline and the chunks move C far faster than
// T: nothing is sampled until live fences resume.
TEST(LogSynchronizedTimeSourceTest, test_chunkedCatchUpAfterARestartIsNotSampled) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(kLeadershipMicros);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  cluster.restartNode(2, cluster.committedFence() - 60 * kSecond);
  cluster.chunkedCatchUp(2, 15, 2 * kMillisecond);
  EXPECT_EQ(cluster.sampleCount(2), 0U);

  cluster.advance(3 * kSecond);
  EXPECT_GT(cluster.sampleCount(2), 0U);
  cluster.handOffTo(2);
  expectLagBehind(cluster.leaderTime() - cluster.trueMicros(), continuousOffset);
}

// Test 7: one follower restarts from an old snapshot while the cluster runs,
// then a snapshot from the leader brings it up to date. Neither restore is
// a sample; the live fences after them are, so when it leads it steps back
// by the lag only.
TEST(LogSynchronizedTimeSourceTest, test_followerRestartAndSnapshotInstallAreBaselines) {
  SimulatedCluster cluster({NodeClocks{}, NodeClocks{}, NodeClocks{}});
  cluster.handOffTo(0);
  cluster.advance(10 * kSecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();

  cluster.restartNode(2, cluster.committedFence() - 8 * kSecond);
  cluster.advance(50 * kMillisecond);
  cluster.installSnapshot(2);
  cluster.advance(3 * kSecond);
  cluster.handOffTo(2);
  EXPECT_EQ(
      cluster.leaderTime() - cluster.trueMicros(),
      continuousOffset - kCommitLatencyMicros);
}

// Test 8: a follower that applies every fence 40 ms after the others takes
// over: it steps back by its own lag, never below its applied fence.
TEST(LogSynchronizedTimeSourceTest, test_laggingFollowerStepsBackByItsLag) {
  constexpr int64_t kExtraLagMicros = 40 * kMillisecond;
  SimulatedCluster cluster({
      NodeClocks{},
      NodeClocks{},
      NodeClocks{.extraLagMicros = kExtraLagMicros},
  });
  cluster.handOffTo(0);
  cluster.advance(5 * kSecond + 25 * kMillisecond);
  const int64_t continuousOffset = cluster.leaderTime() - cluster.trueMicros();
  cluster.handOffTo(2);
  const int64_t stamp = cluster.leaderTime();
  EXPECT_GE(stamp, cluster.appliedFence(2));
  EXPECT_EQ(
      stamp - cluster.trueMicros(),
      continuousOffset - kCommitLatencyMicros - kExtraLagMicros);
}

// One time source driven by hand: C, the caught-up flag and both clocks
// are fields the test sets.
struct DirectTimeSource {
  FencedTime fenced;
  bool caughtUp = true;
  int64_t monotonic = 10 * kSecond;
  int64_t wall = kTrueStartMicros;
  LogSynchronizedTimeSource timeSource{
      [this]() { return fenced; },
      kFenceIntervalMicros,
      LogSynchronizedTimeSource::Clocks{
          .wallUnixMicros = [this]() { return wall; },
          .monotonicMicros = [this]() { return monotonic; },
      },
      [this]() { return caughtUp; }};

  // One fence interval later, a fence with S = C - T = `offset` applies and
  // is read (several times; only the first read sees C increase).
  void fence(const int64_t offset, const int64_t stepMicros = kFenceIntervalMicros) {
    monotonic += stepMicros;
    wall += stepMicros;
    fenced.unixMicros = monotonic + offset;
    for (int read = 0; read < 3; ++read) {
      timeSource.sampleOnce();
    }
  }

  // `count` fences at offset `offset`, one interval apart.
  void fill(const int64_t offset, const size_t count) {
    for (size_t fenceIndex = 0; fenceIndex < count; ++fenceIndex) {
      fence(offset);
    }
  }

  // A snapshot restore that leaves C where it is: empties the window and
  // restarts v.
  void restartGate() {
    ++fenced.restoreCount;
    timeSource.sampleOnce();
  }

  // T advances by `deltaT` and C by `deltaC`; the new C is read.
  void step(const int64_t deltaT, const int64_t deltaC) {
    monotonic += deltaT;
    wall += deltaT;
    fenced.unixMicros += deltaC;
    timeSource.sampleOnce();
  }

  // The leader's stamp, after moving T on past the clamp to C.
  int64_t stampAfter(const int64_t micros) {
    monotonic += micros;
    wall += micros;
    return timeSource.sampleServerUnixMicros();
  }
};

// Test 9a: with no samples the leader seeds S_frozen = wall - monotonic and
// clamps to C; reads that never see C increase (no fence, or fence ticks
// disabled) record nothing.
TEST(LogSynchronizedTimeSourceTest, test_bootstrapWithZeroSamplesSeedsTheWallClock) {
  DirectTimeSource source;
  source.fenced.unixMicros = source.wall - 5 * kSecond;
  for (int read = 0; read < 50; ++read) {
    source.timeSource.sampleOnce();
    source.monotonic += kMillisecond;
    source.wall += kMillisecond;
  }
  const std::optional<LogSynchronizedTimeSource::Freeze> freeze =
      source.timeSource.onLeaderStart(1);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_EQ(freeze->sampleCount, 0U);
  const int64_t wallAtFreeze = source.wall;
  EXPECT_EQ(source.timeSource.sampleServerUnixMicros(), wallAtFreeze);
  source.monotonic += 10 * kSecond;
  source.wall += 3 * kHour;  // The wall clock is read once, at the freeze.
  EXPECT_EQ(source.timeSource.sampleServerUnixMicros(), wallAtFreeze + 10 * kSecond);
  // An applied fence ahead of T + S_frozen wins.
  source.fenced.unixMicros = source.wall;
  EXPECT_EQ(source.timeSource.sampleServerUnixMicros(), source.wall);
}

// Test 9b: the velocity gate. v exists from the (kSpan + 1)th increase after a
// baseline; an increase is a sample when the replica is caught up now and at
// the previous increase and |v - 1| <= 5%.
TEST(LogSynchronizedTimeSourceTest, test_velocityGateAdmitsOnlyRealTimeSpans) {
  constexpr int64_t kI = kFenceIntervalMicros;
  DirectTimeSource source;
  source.fenced.unixMicros = source.monotonic + kSecond;
  source.timeSource.sampleOnce();  // Baseline.
  for (size_t increase = 0; increase < kSpan; ++increase) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 0U) << "no v before the span";
  source.step(kI, kI);
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);

  // v exactly 1.05 is admitted; 1.05 plus one part in a million is not.
  source.restartGate();
  for (size_t increase = 0; increase <= kSpan; ++increase) {
    source.step(100'000, 105'000);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);
  source.step(100'000, 105'001);
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);
  // v exactly 0.95 is admitted; just under is not.
  source.restartGate();
  for (size_t increase = 0; increase <= kSpan; ++increase) {
    source.step(100'000, 95'000);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);
  source.step(100'000, 94'999);
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);

  // A replay at 1.2x: never.
  source.restartGate();
  for (int increase = 0; increase < 30; ++increase) {
    source.step(83'333, 100'000);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 0U);

  // One fence per AppendEntries, 2 ms and 20 ms apart: never.
  for (const int64_t chunkGap : {2 * kMillisecond, 20 * kMillisecond}) {
    source.restartGate();
    for (int increase = 0; increase < 30; ++increase) {
      source.step(chunkGap, kI);
    }
    EXPECT_EQ(source.timeSource.sampleCount(), 0U);
  }

  // A slow loop, 5I between fences: v = 1.
  source.restartGate();
  for (size_t increase = 0; increase <= kSpan; ++increase) {
    source.step(5 * kI, 5 * kI);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);

  // A partition: 20 s with C moving one interval. Every span that includes
  // it is rejected; the next span clear of it is good again.
  source.step(20 * kSecond, kI);
  for (size_t increase = 1; increase < kSpan; ++increase) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.sampleCount(), 1U);
  source.step(kI, kI);
  EXPECT_EQ(source.timeSource.sampleCount(), 2U);

  // Behind the commit index: not a sample, nor the next caught-up increase.
  source.caughtUp = false;
  source.step(kI, kI);
  source.caughtUp = true;
  source.step(kI, kI);
  EXPECT_EQ(source.timeSource.sampleCount(), 2U);
  source.step(kI, kI);
  EXPECT_EQ(source.timeSource.sampleCount(), 3U);
}

// Test 9b2: the starvation WARNING. A run of rejected increases warns after
// 30 s, then at most once a minute. The first increase after a baseline, and
// the first after 40 s of silence, do not start the run, so neither the
// silence nor the restore counts as starvation.
TEST(LogSynchronizedTimeSourceTest, test_starvationWarningCountsOnlyRejectedIncreases) {
  constexpr int64_t kI = kFenceIntervalMicros;
  DirectTimeSource source;
  source.fenced.unixMicros = source.monotonic + kSecond;
  source.timeSource.sampleOnce();  // Baseline.
  source.step(kI, kI);  // The first increase: no run starts.
  // 40 s of silence, then increases behind the commit index.
  source.monotonic += 40 * kSecond;
  source.caughtUp = false;
  source.step(kI, kI);  // The first after the gap: rejected, no run starts.
  source.step(kI, kI);  // The run starts here.
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 0U);
  for (int fence = 0; fence < 290; ++fence) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 0U);
  for (int fence = 0; fence < 20; ++fence) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 1U);
  // Not again within a minute; again after it.
  for (int fence = 0; fence < 590; ++fence) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 1U);
  for (int fence = 0; fence < 20; ++fence) {
    source.step(kI, kI);
  }
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 2U);

  // A snapshot restore resets the run; 40 s later the first increase and a
  // few rejected ones do not warn.
  source.restartGate();
  source.monotonic += 40 * kSecond;
  source.step(kI, kI);
  source.step(kI, kI);
  source.step(kI, kI);
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 2U);
  // Samples end the run.
  source.caughtUp = true;
  for (size_t increase = 0; increase <= kSpan; ++increase) {
    source.step(kI, kI);
  }
  EXPECT_GT(source.timeSource.sampleCount(), 0U);
  EXPECT_EQ(source.timeSource.starvationWarningCount(), 2U);
}

// Test 9c: a replayed backlog after a restart, read behind the commit index,
// then the read that ends it caught up: nothing recorded, and a leader start
// then seeds from the wall clock. Later, enough good samples make the next
// leader start confident.
TEST(LogSynchronizedTimeSourceTest, test_increasesBehindTheCommitIndexAreNotSamples) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.caughtUp = false;
  for (int replayed = 1; replayed <= 5; ++replayed) {
    source.fenced.unixMicros = source.monotonic + replayed * kSecond;
    source.timeSource.sampleOnce();
  }
  source.caughtUp = true;
  source.fence(300 * kSecond);
  EXPECT_EQ(source.timeSource.sampleCount(), 0U);
  const std::optional<Freeze> unsure = source.timeSource.onLeaderStart(1);
  ASSERT_TRUE(unsure.has_value());
  EXPECT_FALSE(unsure->confident);
  EXPECT_EQ(
      unsure->notConfidentReason,
      LogSynchronizedTimeSource::NotConfidentReason::kNoSamples);
  EXPECT_EQ(unsure->fencedUnixMicros, source.fenced.unixMicros);
  EXPECT_EQ(unsure->wallUnixMicros, source.wall);
  EXPECT_EQ(source.timeSource.sampleServerUnixMicros(), source.wall);
  source.timeSource.onLeaderStop(1);
  source.fill(800 * kSecond, kSpan + LogSynchronizedTimeSource::kConfidentSamples);
  EXPECT_EQ(
      source.timeSource.sampleCount(), LogSynchronizedTimeSource::kConfidentSamples);
  const std::optional<Freeze> sure = source.timeSource.onLeaderStart(2);
  ASSERT_TRUE(sure.has_value());
  EXPECT_TRUE(sure->confident);
  EXPECT_FALSE(sure->notConfidentReason.has_value());
  ASSERT_TRUE(sure->velocity.has_value());
  EXPECT_DOUBLE_EQ(*sure->velocity, 1.0);
  {
    // stampAfter advances the clocks `source.monotonic + 800 * kSecond` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + 800 * kSecond);
  }
}

// Test 9c2: fewer than kConfidentSamples good samples, or a latest span that
// is not good, is not confident: the leader seeds from the wall clock.
TEST(LogSynchronizedTimeSourceTest, test_leaderStartNeedsTenSamplesAndAGoodLatestSpan) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.fill(300 * kSecond, kSpan + LogSynchronizedTimeSource::kConfidentSamples - 1);
  const std::optional<Freeze> nine = source.timeSource.onLeaderStart(1);
  ASSERT_TRUE(nine.has_value());
  EXPECT_EQ(nine->sampleCount, LogSynchronizedTimeSource::kConfidentSamples - 1);
  EXPECT_FALSE(nine->confident);
  EXPECT_EQ(
      nine->notConfidentReason,
      LogSynchronizedTimeSource::NotConfidentReason::kTooFewSamples);
  {
    // stampAfter advances the clocks `source.wall` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.wall);
  }
  source.timeSource.onLeaderStop(1);

  // Twenty good samples, then a catch-up burst as the latest span.
  source.fill(300 * kSecond, kSpan + 20);
  source.step(2 * kMillisecond, kSecond);
  const std::optional<Freeze> burst = source.timeSource.onLeaderStart(2);
  ASSERT_TRUE(burst.has_value());
  EXPECT_GE(burst->sampleCount, 20U);
  EXPECT_FALSE(burst->confident);
  EXPECT_EQ(
      burst->notConfidentReason,
      LogSynchronizedTimeSource::NotConfidentReason::kLatestSpanNotRealTime);
  ASSERT_TRUE(burst->velocity.has_value());
  EXPECT_GT(*burst->velocity, 1.05);
  {
    // stampAfter advances the clocks `source.wall` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.wall);
  }
}

// Test 9d: the leader averages the samples it has; a repeated start for the
// same epoch does not re-freeze; after a stop the kept window gains new
// samples.
TEST(LogSynchronizedTimeSourceTest, test_partialWindowAveragesWhatExists) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.fill(1000 * kSecond, kSpan);  // Fills the span.
  // Ten samples, S = 1000 s - k ms for k = 0..9; average 1000 s - 4.5 ms.
  for (int sample = 0; sample < 10; ++sample) {
    source.fence(1000 * kSecond - sample * kMillisecond);
  }
  const std::optional<Freeze> freeze = source.timeSource.onLeaderStart(1);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_EQ(freeze->sampleCount, 10U);
  EXPECT_TRUE(freeze->confident);
  const int64_t frozen = 1000 * kSecond - 4500;
  {
    // stampAfter advances the clocks `source.monotonic + frozen` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + frozen);
  }
  // While leader its own fences are not samples.
  source.fence(frozen);
  EXPECT_FALSE(source.timeSource.onLeaderStart(1).has_value());
  {
    // stampAfter advances the clocks `source.monotonic + frozen` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + frozen);
  }

  source.timeSource.onLeaderStop(1);
  source.fill(1002 * kSecond, kSpan + 10);
  source.timeSource.onLeaderStart(2);
  const int64_t refrozen =
      (10 * (1000 * kSecond - 4500) + 10 * 1002 * kSecond) / 20;
  {
    // stampAfter advances the clocks `source.monotonic + refrozen` reads, so it runs first.
    const int64_t stamped = source.stampAfter(10 * kSecond);
    EXPECT_EQ(stamped, source.monotonic + refrozen);
  }
}

// Test 9e: the window holds the last 1000 samples; older ones fall out.
TEST(LogSynchronizedTimeSourceTest, test_windowKeepsTheLastThousandSamples) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.fill(5 * kSecond, kSpan + 500);
  // The spans across the 4 s step in S are rejected.
  source.fill(9 * kSecond, kSpan + LogSynchronizedTimeSource::kSampleWindow);
  EXPECT_EQ(source.timeSource.sampleCount(), LogSynchronizedTimeSource::kSampleWindow);
  source.timeSource.onLeaderStart(1);
  {
    // stampAfter advances the clocks `source.monotonic + 9 * kSecond` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + 9 * kSecond);
  }
}

// Test 9f: a snapshot restore replaces C; whether it moves C up or down it
// empties the window, is not a sample, and restarts v.
TEST(LogSynchronizedTimeSourceTest, test_snapshotRestoreIsABaselineNotASample) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.fill(500 * kSecond, kSpan + 1);
  ASSERT_EQ(source.timeSource.sampleCount(), 1U);
  // A restore that moves C forward: the window empties.
  source.fenced.unixMicros += 60 * kSecond;
  ++source.fenced.restoreCount;
  source.timeSource.sampleOnce();
  EXPECT_EQ(source.timeSource.sampleCount(), 0U);
  source.fill(700 * kSecond, kSpan);
  EXPECT_EQ(source.timeSource.sampleCount(), 0U);
  source.fill(700 * kSecond, LogSynchronizedTimeSource::kConfidentSamples);
  EXPECT_EQ(
      source.timeSource.sampleCount(), LogSynchronizedTimeSource::kConfidentSamples);
  const std::optional<Freeze> freeze = source.timeSource.onLeaderStart(1);
  ASSERT_TRUE(freeze.has_value());
  EXPECT_TRUE(freeze->confident);
  {
    // stampAfter advances the clocks `source.monotonic + 700 * kSecond` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + 700 * kSecond);
  }
}

// Test 9g: a leader start for an epoch that has already stopped is ignored
// (the adapter's start() can read leadership before a stop runs), and a stop
// for an earlier epoch does not end a later one.
TEST(LogSynchronizedTimeSourceTest, test_staleLeaderStartIsIgnored) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.timeSource.onLeaderStop(3);
  EXPECT_FALSE(source.timeSource.onLeaderStart(3).has_value());
  // Not leader: still sampling.
  source.fill(400 * kSecond, kSpan + 10);
  ASSERT_EQ(source.timeSource.sampleCount(), 10U);
  ASSERT_TRUE(source.timeSource.onLeaderStart(4).has_value());
  source.wall += kHour;
  {
    // stampAfter advances the clocks `source.monotonic + 400 * kSecond` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + 400 * kSecond);
  }
  source.timeSource.onLeaderStop(3);
  source.fill(600 * kSecond, kSpan + 10);
  EXPECT_EQ(source.timeSource.sampleCount(), 10U) << "epoch 4 still leads";
}

// Test 9h: a leader that stops while its own fence is in flight does not
// sample that fence when it applies: the stop clears the increase history,
// so v restarts and that fence has none. Leading again right away is not
// confident (no good latest span); after a span of live fences it is.
TEST(LogSynchronizedTimeSourceTest, test_stoppedLeaderDoesNotSampleItsInFlightFence) {
  DirectTimeSource source;
  source.timeSource.sampleOnce();
  source.fill(50 * kSecond, kSpan + 10);
  ASSERT_EQ(source.timeSource.sampleCount(), 10U);
  ASSERT_TRUE(source.timeSource.onLeaderStart(1).has_value());
  // Its own fences, caught up and at T's rate: not samples while leader.
  source.fill(50 * kSecond, 20);
  source.timeSource.onLeaderStop(1);
  // The fence it stamped just before stopping applies 60 ms later.
  source.fence(50 * kSecond + 50 * kMillisecond, 60 * kMillisecond);
  EXPECT_EQ(source.timeSource.sampleCount(), 10U);
  const std::optional<Freeze> again = source.timeSource.onLeaderStart(2);
  ASSERT_TRUE(again.has_value());
  EXPECT_FALSE(again->confident);
  EXPECT_EQ(
      again->notConfidentReason,
      LogSynchronizedTimeSource::NotConfidentReason::kNoVelocityYet);
  source.timeSource.onLeaderStop(2);
  source.fill(50 * kSecond, kSpan + 1);
  const std::optional<Freeze> later = source.timeSource.onLeaderStart(3);
  ASSERT_TRUE(later.has_value());
  EXPECT_TRUE(later->confident);
  {
    // stampAfter advances the clocks `source.monotonic + 50 * kSecond` reads, so it runs first.
    const int64_t stamped = source.stampAfter(kSecond);
    EXPECT_EQ(stamped, source.monotonic + 50 * kSecond);
  }
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
