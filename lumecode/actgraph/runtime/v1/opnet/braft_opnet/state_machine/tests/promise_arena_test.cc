#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"

#include <algorithm>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr int64_t kNowUnixMicros = 1000000;
constexpr uint64_t kNoQueuedTasks = 0;

// The task queue accepts every delivery.
const PromiseDeliveryCheck kAcceptAll = [](const PromiseTaskDelivery&) {
  return absl::OkStatus();
};

const PromiseNamespaceKey kNamespaceKey{
    .jobId = "10000000-0000-4000-8000-000000000001",
    .namespaceId = "60000000-0000-4000-8000-000000000001",
};

MultiQueuePromiseOutcome inlineOutcome(const std::string& bytes) {
  MultiQueuePromiseOutcome outcome;
  outcome.set_inline_bytes(bytes);
  return outcome;
}

class PromiseArenaTest : public ::testing::Test {
 protected:
  PromiseArenaTest() : arena_(kNamespaceKey) {}

  // Creates a root with no limits and returns its id.
  std::string createRoot(
      const std::string& activationId,
      const uint32_t ordinal = 0,
      const std::optional<int64_t> deadlineUnixMicros = std::nullopt) {
    std::vector<PromiseTaskDelivery> deliveries;
    const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
        activationId,
        ordinal,
        "root-task",
        deadlineUnixMicros,
        kNowUnixMicros,
        PromiseLimits{},
        kNoQueuedTasks,
        kAcceptAll,
        &deliveries);
    EXPECT_TRUE(created.ok()) << created.status();
    EXPECT_EQ(deliveries.size(), 1);
    return created->rootId;
  }

  // Simulates the dequeue that hands out the node's task with `epoch`.
  void deliver(const std::string& rootId, const uint32_t index, const uint32_t epoch) {
    arena_.recordTaskDequeued(
        PromiseArena::taskDeliveryMessageId(rootId, index), epoch);
  }

  absl::StatusOr<PromiseResultData> fulfill(
      const std::string& rootId,
      const uint32_t index,
      const uint32_t epoch,
      const std::string& value = "value",
      const PromiseLimits& limits = PromiseLimits{}) {
    return arena_.fulfillPromise(
        rootId, index, epoch, inlineOutcome(value), limits);
  }

  // Delivers and fulfills the root at epoch 1.
  void deliverAndFulfill(const std::string& rootId, const uint32_t index) {
    deliver(rootId, index, 1);
    const absl::StatusOr<PromiseResultData> fulfilled =
        fulfill(rootId, index, 1);
    EXPECT_TRUE(fulfilled.ok()) << fulfilled.status();
    EXPECT_TRUE(fulfilled->accepted);
  }

  const PromiseNode& node(const std::string& rootId) {
    const absl::StatusOr<PackedUuid> packed = PackedUuid::parse(rootId);
    return arena_.rootsById().at(*packed).node;
  }

  PromiseArena arena_;
};

TEST_F(PromiseArenaTest, test_createDispatchesRootTaskOnceAndReplayReturnsSameRoot) {
  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
      "activation-a",
      7,
      "root-task",
      kNowUnixMicros + 5,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_FALSE(created->replayed);
  EXPECT_EQ(created->rootId, PromiseArena::rootIdFor(kNamespaceKey, "activation-a", 7));
  ASSERT_EQ(deliveries.size(), 1);
  EXPECT_EQ(deliveries[0].index, 0);
  EXPECT_EQ(
      deliveries[0].messageId,
      PromiseArena::taskDeliveryMessageId(created->rootId, 0));
  EXPECT_EQ(deliveries[0].taskSpec, "root-task");
  EXPECT_EQ(deliveries[0].deadlineUnixMicros, kNowUnixMicros + 5);
  EXPECT_EQ(node(created->rootId).state, PromiseNodeState::kPending);

  std::vector<PromiseTaskDelivery> replayDeliveries;
  const absl::StatusOr<PromiseResultData> replayed = arena_.createPromise(
      "activation-a",
      7,
      "root-task",
      kNowUnixMicros + 5,
      kNowUnixMicros + 1,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &replayDeliveries);
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_EQ(replayed->rootId, created->rootId);
  EXPECT_TRUE(replayDeliveries.empty());
  EXPECT_EQ(arena_.rootsById().size(), 1);
}

TEST_F(PromiseArenaTest, test_createRejectsEmptyActivationId) {
  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
      "", 0, "task", std::nullopt, kNowUnixMicros, PromiseLimits{}, 0,
      kAcceptAll, &deliveries);
  EXPECT_EQ(created.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_TRUE(arena_.rootsById().empty());
}

// Promise state design §3, kind=keyed: a keyed create derives its root from
// the activation and the key, never the ordinal, and replays like any create.
TEST_F(PromiseArenaTest, test_keyedCreateDerivesItsRootFromTheKeyAndReplays) {
  const auto createKeyed = [this](
                               const std::string& activationId,
                               const uint32_t ordinal,
                               const std::optional<std::string>& key,
                               std::vector<PromiseTaskDelivery>* deliveries) {
    return arena_.createPromise(
        activationId, ordinal, "root-task", std::nullopt, kNowUnixMicros,
        PromiseLimits{}, kNoQueuedTasks, kAcceptAll, deliveries, key);
  };
  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> keyed =
      createKeyed("activation-a", 0, std::string("task-1"), &deliveries);
  ASSERT_TRUE(keyed.ok()) << keyed.status();
  EXPECT_FALSE(keyed->replayed);
  EXPECT_EQ(
      keyed->rootId,
      PromiseArena::keyedRootIdFor(kNamespaceKey, "activation-a", "task-1"));
  EXPECT_NE(keyed->rootId, PromiseArena::rootIdFor(kNamespaceKey, "activation-a", 0));
  ASSERT_EQ(deliveries.size(), 1);
  EXPECT_EQ(deliveries[0].messageId, PromiseArena::taskDeliveryMessageId(keyed->rootId, 0));

  // A redelivery that reaches the key gets the same root back.
  std::vector<PromiseTaskDelivery> replayDeliveries;
  const absl::StatusOr<PromiseResultData> replayed =
      createKeyed("activation-a", 0, std::string("task-1"), &replayDeliveries);
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_EQ(replayed->rootId, keyed->rootId);
  EXPECT_TRUE(replayDeliveries.empty());

  // Another key, or another activation, is another root; an unkeyed create
  // at ordinal 0 is yet another.
  std::vector<PromiseTaskDelivery> others;
  const absl::StatusOr<PromiseResultData> otherKey =
      createKeyed("activation-a", 0, std::string("task-2"), &others);
  const absl::StatusOr<PromiseResultData> otherActivation =
      createKeyed("activation-b", 0, std::string("task-1"), &others);
  const absl::StatusOr<PromiseResultData> unkeyed =
      createKeyed("activation-a", 0, std::nullopt, &others);
  ASSERT_TRUE(otherKey.ok() && otherActivation.ok() && unkeyed.ok());
  EXPECT_FALSE(otherKey->replayed || otherActivation->replayed || unkeyed->replayed);
  EXPECT_EQ(unkeyed->rootId, PromiseArena::rootIdFor(kNamespaceKey, "activation-a", 0));
  EXPECT_EQ(arena_.rootsById().size(), 4);
}

// Promise state design §3: the activation id and the key are length-prefixed,
// so pairs whose plain concatenation is the same derive different roots.
TEST_F(PromiseArenaTest, test_keyedDerivationDelimitsTheActivationAndTheKey) {
  EXPECT_NE(
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A|key=x", "y"),
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A", "x|key=y"));
  EXPECT_NE(
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A|key_len=1|key=x", "y"),
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A", "x"));
  EXPECT_EQ(
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A", "x|key=y"),
      PromiseArena::keyedRootIdFor(kNamespaceKey, "A", "x|key=y"));
}

TEST_F(PromiseArenaTest, test_keyedCreateRejectsAnEmptyOrOversizedKey) {
  std::vector<PromiseTaskDelivery> deliveries;
  for (const std::string& key :
       {std::string(), std::string(PromiseArena::kMaxExplicitKeyBytes + 1, 'k')}) {
    const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
        "activation-a", 0, "task", std::nullopt, kNowUnixMicros, PromiseLimits{},
        kNoQueuedTasks, kAcceptAll, &deliveries, key);
    EXPECT_EQ(created.status().code(), absl::StatusCode::kInvalidArgument) << key.size();
  }
  const absl::StatusOr<PromiseResultData> longest = arena_.createPromise(
      "activation-a", 0, "task", std::nullopt, kNowUnixMicros, PromiseLimits{},
      kNoQueuedTasks, kAcceptAll, &deliveries,
      std::string(PromiseArena::kMaxExplicitKeyBytes, 'k'));
  EXPECT_TRUE(longest.ok()) << longest.status();
  // A create carries an ordinal or a key, never both.
  const absl::StatusOr<PromiseResultData> both = arena_.createPromise(
      "activation-a", 3, "task", std::nullopt, kNowUnixMicros, PromiseLimits{},
      kNoQueuedTasks, kAcceptAll, &deliveries, std::string("k"));
  EXPECT_EQ(both.status().code(), absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(arena_.rootsById().size(), 1);
}

TEST_F(PromiseArenaTest, test_createReportsTheNewRootDeadline) {
  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> withDeadline = arena_.createPromise(
      "activation-a",
      0,
      "root-task",
      kNowUnixMicros + 50,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(withDeadline.ok()) << withDeadline.status();
  EXPECT_FALSE(withDeadline->replayed);
  EXPECT_EQ(withDeadline->deadlineUnixMicros, kNowUnixMicros + 50);

  const absl::StatusOr<PromiseResultData> withoutDeadline = arena_.createPromise(
      "activation-b",
      0,
      "root-task",
      std::nullopt,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(withoutDeadline.ok()) << withoutDeadline.status();
  EXPECT_FALSE(withoutDeadline->replayed);
  EXPECT_FALSE(withoutDeadline->deadlineUnixMicros.has_value());
}

TEST_F(PromiseArenaTest, test_replayedCreateReportsTheStoredDeadlineNotTheRequests) {
  const std::string rootId = createRoot("activation-a", 0, kNowUnixMicros + 50);

  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> replayed = arena_.createPromise(
      "activation-a",
      0,
      "root-task",
      kNowUnixMicros + 900,
      kNowUnixMicros + 1,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_EQ(replayed->rootId, rootId);
  EXPECT_EQ(replayed->deadlineUnixMicros, kNowUnixMicros + 50);
  EXPECT_TRUE(deliveries.empty());
  const absl::StatusOr<PackedUuid> packed = PackedUuid::parse(rootId);
  ASSERT_TRUE(packed.ok()) << packed.status();
  EXPECT_EQ(
      arena_.rootsById().at(*packed).deadlineUnixMicros, kNowUnixMicros + 50);

  // A replay without a deadline still reports the stored one.
  const absl::StatusOr<PromiseResultData> replayedWithout = arena_.createPromise(
      "activation-a",
      0,
      "root-task",
      std::nullopt,
      kNowUnixMicros + 2,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(replayedWithout.ok()) << replayedWithout.status();
  EXPECT_TRUE(replayedWithout->replayed);
  EXPECT_EQ(replayedWithout->deadlineUnixMicros, kNowUnixMicros + 50);

  // A root stored without a deadline replays without one, whatever the
  // request asks for.
  createRoot("activation-b");
  const absl::StatusOr<PromiseResultData> replayedNone = arena_.createPromise(
      "activation-b",
      0,
      "root-task",
      kNowUnixMicros + 900,
      kNowUnixMicros + 3,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(replayedNone.ok()) << replayedNone.status();
  EXPECT_TRUE(replayedNone->replayed);
  EXPECT_FALSE(replayedNone->deadlineUnixMicros.has_value());
  EXPECT_TRUE(deliveries.empty());
}

TEST_F(PromiseArenaTest, test_obsoleteCreateReportsNoDeadline) {
  // A reclaimed root id.
  const std::string rootId = createRoot("activation-a", 0, kNowUnixMicros + 50);
  deliverAndFulfill(rootId, 0);
  ASSERT_TRUE(arena_.retireFuture(rootId).ok());
  ASSERT_TRUE(arena_.reclaimRoot(rootId).ok());
  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> reclaimed = arena_.createPromise(
      "activation-a",
      0,
      "root-task",
      kNowUnixMicros + 50,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(reclaimed.ok()) << reclaimed.status();
  EXPECT_TRUE(reclaimed->obsolete);
  EXPECT_FALSE(reclaimed->deadlineUnixMicros.has_value());

  // A root task delivery id an earlier incarnation already used.
  const PromiseDeliveryCheck usedDelivery = [](const PromiseTaskDelivery&) {
    return absl::AlreadyExistsError("message id already used");
  };
  const absl::StatusOr<PromiseResultData> usedId = arena_.createPromise(
      "activation-b",
      0,
      "root-task",
      kNowUnixMicros + 50,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      usedDelivery,
      &deliveries);
  ASSERT_TRUE(usedId.ok()) << usedId.status();
  EXPECT_TRUE(usedId->obsolete);
  EXPECT_FALSE(usedId->deadlineUnixMicros.has_value());
  EXPECT_TRUE(deliveries.empty());
}

TEST_F(PromiseArenaTest, test_fulfillWithStaleEpochIsFencedAndCurrentEpochIsAccepted) {
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  // The ack window expired and the task was handed out again.
  deliver(rootId, 0, 2);

  const absl::StatusOr<PromiseResultData> stale = fulfill(rootId, 0, 1);
  EXPECT_EQ(stale.status().code(), absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kPending);

  const absl::StatusOr<PromiseResultData> current = fulfill(rootId, 0, 2);
  ASSERT_TRUE(current.ok()) << current.status();
  EXPECT_TRUE(current->accepted);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kFulfilledValue);
}

TEST_F(PromiseArenaTest, test_completionBeforeTaskDeliveryIsRejected) {
  const std::string rootId = createRoot("activation-a");
  EXPECT_EQ(
      fulfill(rootId, 0, 0).status().code(),
      absl::StatusCode::kFailedPrecondition);
}

TEST_F(PromiseArenaTest, test_completionReplayOnTerminalNodeWithSameEpochIsNotAccepted) {
  const std::string rootId = createRoot("activation-a");
  deliverAndFulfill(rootId, 0);
  const absl::StatusOr<PromiseResultData> replayed =
      fulfill(rootId, 0, 1, "other");
  ASSERT_TRUE(replayed.ok()) << replayed.status();
  EXPECT_TRUE(replayed->replayed);
  EXPECT_FALSE(replayed->accepted);
  const absl::StatusOr<PromiseResultData> failReplay = arena_.failPromise(
      rootId, 0, 1, inlineOutcome("err"), PromiseLimits{});
  ASSERT_TRUE(failReplay.ok()) << failReplay.status();
  EXPECT_TRUE(failReplay->replayed);
  EXPECT_FALSE(failReplay->accepted);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kFulfilledValue);
  EXPECT_EQ(node(rootId).outcome->inline_bytes(), "value");
}

TEST_F(PromiseArenaTest, test_redeliveryOfTerminalNodeKeepsCompletionEpochForReplay) {
  const std::string rootId = createRoot("activation-a");
  deliverAndFulfill(rootId, 0);
  // The ack was lost; the delivery is requeued and handed out again.
  deliver(rootId, 0, 2);
  EXPECT_EQ(node(rootId).deliveryEpoch, 1);

  const absl::StatusOr<PromiseResultData> lateReplay =
      fulfill(rootId, 0, 1);
  ASSERT_TRUE(lateReplay.ok()) << lateReplay.status();
  EXPECT_FALSE(lateReplay->accepted);
  EXPECT_TRUE(lateReplay->replayed);

  const absl::StatusOr<PromiseResultData> redeliveredFulfill =
      fulfill(rootId, 0, 2, "other");
  ASSERT_TRUE(redeliveredFulfill.ok()) << redeliveredFulfill.status();
  EXPECT_FALSE(redeliveredFulfill->accepted);
  EXPECT_TRUE(redeliveredFulfill->replayed);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kFulfilledValue);
  EXPECT_EQ(node(rootId).outcome->inline_bytes(), "value");
}

TEST_F(PromiseArenaTest, test_eachRootMakesOneTransition) {
  const std::string rootId = createRoot("activation-a");
  deliverAndFulfill(rootId, 0);
  // A fail at the completion epoch is a replay, not a second transition.
  const absl::StatusOr<PromiseResultData> failed = arena_.failPromise(
      rootId, 0, 1, inlineOutcome("err"), PromiseLimits{});
  ASSERT_TRUE(failed.ok()) << failed.status();
  EXPECT_TRUE(failed->replayed);
  EXPECT_FALSE(failed->accepted);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kFulfilledValue);
}

// A root is one node, at index 0 (design §4): fulfil and fail at index 1 are
// NOT_FOUND and change nothing.
TEST_F(PromiseArenaTest, test_completionAtANonZeroIndexIsNotFound) {
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  const std::string before = arena_.debugString();
  EXPECT_EQ(fulfill(rootId, 1, 1).status().code(), absl::StatusCode::kNotFound);
  EXPECT_EQ(
      arena_.failPromise(rootId, 1, 1, inlineOutcome("err"), PromiseLimits{})
          .status()
          .code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(arena_.debugString(), before);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kPending);
}

TEST_F(PromiseArenaTest, test_completionUnderCancelledRootIsObsolete) {
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  ASSERT_TRUE(arena_.cancelFuture(rootId, "user").ok());
  const absl::StatusOr<PromiseResultData> fulfilled = fulfill(rootId, 0, 1);
  ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
  EXPECT_TRUE(fulfilled->obsolete);
  EXPECT_FALSE(fulfilled->accepted);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kCancelled);
}

TEST_F(PromiseArenaTest, test_unknownRootIsNotFoundAndIndexOutsideArrayIsNotFound) {
  const std::string rootId = createRoot("activation-a");
  const std::string unknownRoot = "70000000-0000-4000-8000-000000000001";
  EXPECT_EQ(
      fulfill(unknownRoot, 0, 1).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      arena_.cancelFuture(unknownRoot, "x").status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      arena_.resolvePromiseNode(rootId, 5).status().code(),
      absl::StatusCode::kNotFound);
  EXPECT_EQ(
      fulfill("not-a-uuid", 0, 1).status().code(),
      absl::StatusCode::kInvalidArgument);
}

TEST_F(PromiseArenaTest, test_dropFailsPendingRootWithKindDropped) {
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  ASSERT_TRUE(arena_
                  .failDroppedTask(PromiseArena::taskDeliveryMessageId(rootId, 0))
                  .ok());
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kFulfilledError);
  ASSERT_TRUE(node(rootId).outcome.has_value());
  EXPECT_EQ(node(rootId).outcome->error_kind(), MultiQueuePromiseErrorKind::DROPPED);
  EXPECT_EQ(
      node(rootId).outcome->body_case(), MultiQueuePromiseOutcome::BODY_NOT_SET);
  EXPECT_TRUE(arena_.readFuture(rootId)->ready);
}

TEST_F(PromiseArenaTest, test_dropOfRootThatIsNotPendingChangesNothing) {
  const std::string rootId = createRoot("activation-a");
  deliverAndFulfill(rootId, 0);
  const std::string before = arena_.debugString();
  ASSERT_TRUE(arena_
                  .failDroppedTask(PromiseArena::taskDeliveryMessageId(rootId, 0))
                  .ok());
  EXPECT_EQ(arena_.debugString(), before);
}

TEST_F(PromiseArenaTest, test_cancelSettlesAPendingRootWithKindCancelled) {
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  const absl::StatusOr<PromiseResultData> cancelled =
      arena_.cancelFuture(rootId, "user");
  ASSERT_TRUE(cancelled.ok()) << cancelled.status();
  EXPECT_TRUE(cancelled->cancelled);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kCancelled);
  ASSERT_TRUE(node(rootId).outcome.has_value());
  EXPECT_EQ(node(rootId).outcome->error_kind(), MultiQueuePromiseErrorKind::CANCELLED);
  EXPECT_TRUE(arena_.resolvePromiseNode(rootId, 0)->ready);
  EXPECT_TRUE(arena_.resolvePromiseNode(rootId, 0)->cancelled);
}

TEST_F(PromiseArenaTest, test_retiredRootKeepsAcceptingCompletionUntilReclaimed) {
  const std::string rootId = createRoot("activation-a");
  ASSERT_TRUE(arena_.retireFuture(rootId).ok());
  EXPECT_FALSE(arena_.rootsById().begin()->second.lifetimeRef);
  // A running retired root is not reclaimed.
  EXPECT_EQ(
      arena_.reclaimRoot(rootId).code(), absl::StatusCode::kFailedPrecondition);
  deliverAndFulfill(rootId, 0);
  ASSERT_TRUE(arena_.reclaimRoot(rootId).ok());

  const absl::StatusOr<PromiseResultData> late = fulfill(rootId, 0, 1);
  ASSERT_TRUE(late.ok()) << late.status();
  EXPECT_TRUE(late->obsolete);
}

TEST_F(PromiseArenaTest, test_reclaimedRootIdIsObsoleteForEveryCommand) {
  const std::string rootId = createRoot("activation-a", 3);
  deliverAndFulfill(rootId, 0);
  ASSERT_TRUE(arena_.retireFuture(rootId).ok());
  ASSERT_TRUE(arena_.reclaimRoot(rootId).ok());

  std::vector<PromiseTaskDelivery> deliveries;
  const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
      "activation-a",
      3,
      "root-task",
      std::nullopt,
      kNowUnixMicros,
      PromiseLimits{},
      kNoQueuedTasks,
      kAcceptAll,
      &deliveries);
  ASSERT_TRUE(created.ok()) << created.status();
  EXPECT_TRUE(created->obsolete);
  EXPECT_TRUE(deliveries.empty());
  EXPECT_TRUE(arena_.rootsById().empty());
  EXPECT_TRUE(fulfill(rootId, 0, 1)->obsolete);
  EXPECT_TRUE(arena_.cancelFuture(rootId, "x")->obsolete);
  EXPECT_TRUE(arena_.retireFuture(rootId)->obsolete);
  EXPECT_TRUE(arena_.resolvePromiseNode(rootId, 0)->obsolete);
}

TEST_F(PromiseArenaTest, test_reclaimedRootIdIsForgottenPastTheTombstoneHorizon) {
  const int32_t savedCapacity =
      FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity;
  FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = 2;
  PromiseArena arena(kNamespaceKey);
  const auto createAndReclaim = [&arena](const std::string& activationId) {
    std::vector<PromiseTaskDelivery> deliveries;
    const absl::StatusOr<PromiseResultData> created = arena.createPromise(
        activationId,
        0,
        "",
        std::nullopt,
        kNowUnixMicros,
        PromiseLimits{},
        kNoQueuedTasks,
        kAcceptAll,
        &deliveries);
    EXPECT_TRUE(created.ok()) << created.status();
    // A root with no task is fulfilled at epoch 0.
    EXPECT_TRUE(arena
                    .fulfillPromise(
                        created->rootId,
                        0,
                        0,
                        inlineOutcome("v"),
                        PromiseLimits{})
                    .ok());
    EXPECT_TRUE(arena.retireFuture(created->rootId).ok());
    EXPECT_TRUE(arena.reclaimRoot(created->rootId).ok());
    return created->rootId;
  };
  const std::string first = createAndReclaim("activation-1");
  // The second reclaim fills the epoch and rotates it to the previous epoch.
  createAndReclaim("activation-2");
  createAndReclaim("activation-3");
  const absl::StatusOr<PromiseResultData> insideHorizon = arena.retireFuture(first);
  ASSERT_TRUE(insideHorizon.ok()) << insideHorizon.status();
  EXPECT_TRUE(insideHorizon->obsolete);
  // The fourth reclaim rotates again and the first id leaves both epochs.
  createAndReclaim("activation-4");
  EXPECT_EQ(
      arena.retireFuture(first).status().code(), absl::StatusCode::kNotFound);
  FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = savedCapacity;
}

TEST_F(PromiseArenaTest, test_liveRootLimitRejectsAtNPlusOneAndAcceptsAtN) {
  const PromiseLimits limits{.maxLiveRootsPerNamespace = 2};
  std::vector<PromiseTaskDelivery> deliveries;
  for (const std::string activation : {"a1", "a2"}) {
    ASSERT_TRUE(arena_
                    .createPromise(
                        activation, 0, "t", std::nullopt, kNowUnixMicros, limits, 0,
                        kAcceptAll,
                        &deliveries)
                    .ok());
  }
  const absl::StatusOr<PromiseResultData> third = arena_.createPromise(
      "a3", 0, "t", std::nullopt, kNowUnixMicros, limits, 0, kAcceptAll,
      &deliveries);
  EXPECT_EQ(third.status().code(), absl::StatusCode::kResourceExhausted);
  EXPECT_EQ(arena_.rootsById().size(), 2);
  EXPECT_EQ(deliveries.size(), 2);
}

TEST_F(PromiseArenaTest, test_inlineOutcomeLimitRejectsAtNPlusOneAndAcceptsAtN) {
  const PromiseLimits limits{.maxInlineOutcomeBytes = 4};
  const std::string rootId = createRoot("activation-a");
  deliver(rootId, 0, 1);
  EXPECT_EQ(
      fulfill(rootId, 0, 1, "12345", limits).status().code(),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(node(rootId).state, PromiseNodeState::kPending);
  EXPECT_TRUE(fulfill(rootId, 0, 1, "1234", limits).ok());
}

TEST_F(PromiseArenaTest, test_outstandingTaskLimitRejectsAtNPlusOneAndAcceptsAtN) {
  const PromiseLimits limits{.maxOutstandingTasksPerNamespace = 4};
  std::vector<PromiseTaskDelivery> deliveries;
  // Three deliveries queued: a create makes four.
  ASSERT_TRUE(arena_
                  .createPromise(
                      "b1", 0, "t", std::nullopt, kNowUnixMicros, limits, 3,
                      kAcceptAll,
                      &deliveries)
                  .ok());
  EXPECT_EQ(
      arena_
          .createPromise(
              "b2", 0, "t", std::nullopt, kNowUnixMicros, limits, 4,
              kAcceptAll, &deliveries)
          .status()
          .code(),
      absl::StatusCode::kResourceExhausted);
}

// ---------------------------------------------------------------------------
// Deadline reclaim of task-less roots (design §8).

constexpr int64_t kDeadlineUnixMicros = kNowUnixMicros + 100;

// No task delivery is ever queued: deadline-indexed roots have no task.
const PromiseQueuedDeliveryCheck kNothingQueued = [](absl::string_view) {
  return false;
};

class PromiseArenaDeadlineTest : public PromiseArenaTest {
 protected:
  // Creates a root with no task and returns its id.
  std::string createTasklessRoot(
      const std::string& activationId,
      const std::optional<int64_t> deadlineUnixMicros) {
    std::vector<PromiseTaskDelivery> deliveries;
    const absl::StatusOr<PromiseResultData> created = arena_.createPromise(
        activationId,
        0,
        "",
        deadlineUnixMicros,
        kNowUnixMicros,
        PromiseLimits{},
        kNoQueuedTasks,
        kAcceptAll,
        &deliveries);
    EXPECT_TRUE(created.ok()) << created.status();
    EXPECT_TRUE(deliveries.empty());
    return created->rootId;
  }

  // Fulfills the task-less root node at epoch 0.
  void settle(const std::string& rootId) {
    const absl::StatusOr<PromiseResultData> fulfilled =
        fulfill(rootId, 0, 0);
    ASSERT_TRUE(fulfilled.ok()) << fulfilled.status();
    ASSERT_TRUE(fulfilled->accepted);
  }

  // The arena's part of a tick, as DeterministicMultiQueue runs it for a
  // single namespace: deadline expiry, then the cursor scan with the rest.
  uint64_t tick(const uint64_t budget, const int64_t serverTimeUnixMicros) {
    const absl::StatusOr<uint64_t> expired =
        arena_.reclaimExpiredRoots(budget, serverTimeUnixMicros);
    EXPECT_TRUE(expired.ok()) << expired.status();
    if (!expired.ok()) {
      return 0;
    }
    if (budget != 0 && *expired >= budget) {
      return *expired;
    }
    const absl::StatusOr<uint64_t> retired = arena_.reclaimRetiredRoots(
        budget == 0 ? 0 : budget - *expired, kNothingQueued);
    EXPECT_TRUE(retired.ok()) << retired.status();
    return *expired + (retired.ok() ? *retired : 0);
  }

  bool hasRoot(const std::string& rootId) {
    return arena_.rootsById().contains(*PackedUuid::parse(rootId));
  }

  // Checks the root is reclaimed: tombstoned, so a create of the same
  // activation and a read both answer obsolete.
  void expectReclaimed(const std::string& rootId, const std::string& activationId) {
    EXPECT_FALSE(hasRoot(rootId));
    std::vector<PromiseTaskDelivery> deliveries;
    const absl::StatusOr<PromiseResultData> recreated = arena_.createPromise(
        activationId,
        0,
        "",
        kDeadlineUnixMicros,
        kNowUnixMicros,
        PromiseLimits{},
        kNoQueuedTasks,
        kAcceptAll,
        &deliveries);
    ASSERT_TRUE(recreated.ok()) << recreated.status();
    EXPECT_TRUE(recreated->obsolete);
    EXPECT_FALSE(hasRoot(rootId));
    const absl::StatusOr<PromiseResultData> read = arena_.readFuture(rootId);
    ASSERT_TRUE(read.ok()) << read.status();
    EXPECT_TRUE(read->obsolete);
  }
};

TEST_F(PromiseArenaDeadlineTest, test_pendingTasklessRootIsReclaimedAtItsDeadlineNotBefore) {
  const std::string rootId = createTasklessRoot("activation-a", kDeadlineUnixMicros);
  arena_.takeChangedRootIds();

  EXPECT_EQ(tick(0, kDeadlineUnixMicros - 1), 0);
  EXPECT_TRUE(hasRoot(rootId));
  EXPECT_TRUE(arena_.takeChangedRootIds().empty());

  EXPECT_EQ(tick(0, kDeadlineUnixMicros), 1);
  // Listed as changed, so its waiters wake (design §7).
  EXPECT_EQ(arena_.takeChangedRootIds(), std::vector<std::string>{rootId});
  expectReclaimed(rootId, "activation-a");
}

TEST_F(PromiseArenaDeadlineTest, test_settledTasklessRootIsReclaimedAtItsDeadlineWithoutRetire) {
  const std::string rootId = createTasklessRoot("activation-a", kDeadlineUnixMicros);
  settle(rootId);
  // Settled but not retired: the cursor scan alone would keep it.
  EXPECT_EQ(tick(0, kDeadlineUnixMicros - 1), 0);
  EXPECT_TRUE(hasRoot(rootId));

  EXPECT_EQ(tick(0, kDeadlineUnixMicros), 1);
  expectReclaimed(rootId, "activation-a");
}

TEST_F(PromiseArenaDeadlineTest, test_rootWithATaskIsNeverReclaimedByItsDeadline) {
  const std::string withTask = createRoot("activation-task", 0, kDeadlineUnixMicros);
  const std::string withoutDeadline = createTasklessRoot("activation-none", std::nullopt);

  EXPECT_EQ(tick(0, kDeadlineUnixMicros + 1000000), 0);
  EXPECT_TRUE(hasRoot(withTask));
  EXPECT_TRUE(hasRoot(withoutDeadline));
  // reclaimRoot keeps its precondition: a running root is refused.
  EXPECT_EQ(
      arena_.reclaimRoot(withTask).code(), absl::StatusCode::kFailedPrecondition);
}

TEST_F(PromiseArenaDeadlineTest, test_budgetReclaimsExpiredRootsInDeadlineOrderAcrossTicks) {
  // Created out of deadline order, so root id order and creation order do
  // not give the deadline order by accident.
  const std::string third = createTasklessRoot("activation-3", kDeadlineUnixMicros + 3);
  const std::string first = createTasklessRoot("activation-1", kDeadlineUnixMicros + 1);
  const std::string second = createTasklessRoot("activation-2", kDeadlineUnixMicros + 2);

  EXPECT_EQ(tick(2, kDeadlineUnixMicros + 10), 2);
  EXPECT_FALSE(hasRoot(first));
  EXPECT_FALSE(hasRoot(second));
  EXPECT_TRUE(hasRoot(third));

  EXPECT_EQ(tick(2, kDeadlineUnixMicros + 10), 1);
  EXPECT_FALSE(hasRoot(third));
  EXPECT_TRUE(arena_.rootsById().empty());
}

TEST_F(PromiseArenaDeadlineTest, test_retiredRootsGetOnlyTheRemainderOfTheBudget) {
  const std::string expiredA = createTasklessRoot("expired-a", kDeadlineUnixMicros);
  const std::string expiredB = createTasklessRoot("expired-b", kDeadlineUnixMicros);
  // The retired roots have a later deadline, so they sit in the deadline
  // index too but are reclaimed by the cursor scan, not by expiry.
  const std::string retiredA =
      createTasklessRoot("retired-a", kDeadlineUnixMicros + 1000);
  const std::string retiredB =
      createTasklessRoot("retired-b", kDeadlineUnixMicros + 1000);
  for (const std::string& rootId : {retiredA, retiredB}) {
    settle(rootId);
    ASSERT_TRUE(arena_.retireFuture(rootId).ok());
  }
  EXPECT_EQ(arena_.promiseRootIdsByDeadline().size(), 2);

  // Expiry spends the whole budget; the cursor scan gets nothing.
  EXPECT_EQ(tick(2, kDeadlineUnixMicros), 2);
  EXPECT_FALSE(hasRoot(expiredA));
  EXPECT_FALSE(hasRoot(expiredB));
  EXPECT_TRUE(hasRoot(retiredA));
  EXPECT_TRUE(hasRoot(retiredB));

  // With nothing left to expire, the scan gets the whole budget.
  EXPECT_EQ(tick(2, kDeadlineUnixMicros), 2);
  EXPECT_TRUE(arena_.rootsById().empty());
  // A cursor-scan reclaim removes the root from the deadline index too.
  EXPECT_TRUE(arena_.promiseRootIdsByDeadline().empty());
}

TEST_F(PromiseArenaDeadlineTest, test_expiryAndRetiredScanShareOneBudget) {
  const std::string expired = createTasklessRoot("expired", kDeadlineUnixMicros);
  const std::string retiredA = createTasklessRoot("retired-a", std::nullopt);
  const std::string retiredB = createTasklessRoot("retired-b", std::nullopt);
  for (const std::string& rootId : {retiredA, retiredB}) {
    settle(rootId);
    ASSERT_TRUE(arena_.retireFuture(rootId).ok());
  }
  EXPECT_EQ(tick(2, kDeadlineUnixMicros), 2);
  EXPECT_FALSE(hasRoot(expired));
  EXPECT_EQ(arena_.rootsById().size(), 1);
  EXPECT_EQ(tick(2, kDeadlineUnixMicros), 1);
  EXPECT_TRUE(arena_.rootsById().empty());
}

TEST_F(PromiseArenaDeadlineTest, test_tickWithoutServerTimeExpiresNothing) {
  // A tick from an entry written before the field existed carries 0; even a
  // deadline of 0 is not expired by it.
  const std::string rootId = createTasklessRoot("activation-a", 0);
  EXPECT_EQ(tick(0, 0), 0);
  EXPECT_TRUE(hasRoot(rootId));
  EXPECT_EQ(tick(0, 1), 1);
  EXPECT_FALSE(hasRoot(rootId));
}

// An arena built alone has no sink: it flags nothing and still reports its
// changed roots (design §4, §7).
TEST_F(PromiseArenaTest, test_anArenaWithNoSinkStillReportsItsChangedRoots) {
  const std::string first = createRoot("activation-a");
  const std::string second = createRoot("activation-b");
  std::vector<std::string> expected{first, second};
  std::sort(expected.begin(), expected.end());
  EXPECT_EQ(arena_.takeChangedRootIds(), expected);
  EXPECT_TRUE(arena_.takeChangedRootIds().empty());
}

// With a sink, the arena appends its key once when its changed roots go from
// none to some, and at once when attached with changed roots pending.
TEST_F(PromiseArenaTest, test_anArenaFlagsItsSinkOnItsFirstChangedRoot) {
  const std::string pending = createRoot("activation-a");
  PromiseChangedArenaSink sink;
  arena_.attachChangedArenaSink(&sink);
  ASSERT_EQ(sink.namespaceKeys.size(), 1);
  EXPECT_EQ(sink.namespaceKeys[0], kNamespaceKey);
  createRoot("activation-b");
  EXPECT_EQ(sink.namespaceKeys.size(), 1);

  sink.namespaceKeys.clear();
  EXPECT_EQ(arena_.takeChangedRootIds().size(), 2);
  deliverAndFulfill(pending, 0);
  createRoot("activation-c");
  ASSERT_EQ(sink.namespaceKeys.size(), 1);
  EXPECT_EQ(sink.namespaceKeys[0], kNamespaceKey);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
