// The delivery pump through the real data-plane session and substrate stream
// client, against scripted replicas: a dequeue parked in a long poll when the
// leader dies is not sent again before the pump releases what the old stream
// may have stranded.

#include <unistd.h>

#include <chrono>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <future>
#include <string>
#include <thread>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_pump.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/scripted_substrate_node.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using substrate::test_support::kScriptedNodeHangGuard;
using substrate::test_support::ScriptedReplica;
using substrate::test_support::ScriptedSubstrateNode;

constexpr char kConsumer[] = "70000000-0000-4000-8000-00000000000a";
// How often the test repeats cancelLongPolls() while it waits for the pump: a
// long poll whose send raced one call is released by the next.
constexpr auto kCancelRepeatInterval = std::chrono::milliseconds(10);

std::filesystem::path socketPath(const std::string& name, const void* owner) {
  return std::filesystem::temp_directory_path() /
      ("sidecar_pump_failover_" + name + "_" + std::to_string(::getpid()) +
       "_" + std::to_string(reinterpret_cast<uintptr_t>(owner)) + ".sock");
}

TEST(DeliveryPumpFailoverTest, test_releaseRunsRightAfterTheReconnectNotAfterTheLongPoll) {
  // Both replicas hold every dequeue, as a leader with nothing ready holds a
  // long poll until it expires; the test never lets one expire. Every other
  // operation is answered OK.
  ScriptedReplica leader(
      socketPath("leader", this), ScriptedSubstrateNode::Mode::kHoldLongPolls);
  ScriptedReplica survivor(
      socketPath("survivor", this), ScriptedSubstrateNode::Mode::kHoldLongPolls);
  ASSERT_TRUE(leader.start());
  ASSERT_TRUE(survivor.start());
  OpNetSubstrateDataPlaneSession session(leader.target() + "," + survivor.target());
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);
  DeliveryPump pump(&session, &buffer, &router);
  ASSERT_TRUE(pump.registerConsumer(kConsumer).ok());

  std::packaged_task<absl::Status()> pumpTask([&pump]() {
    return folly::coro::blockingWait(pump.co_pumpConsumerOnce(kConsumer));
  });
  std::future<absl::Status> pumped = pumpTask.get_future();
  std::thread pumpThread(std::move(pumpTask));
  // Ends the parked dequeue as sidecar shutdown does, on every path out of
  // the test, so the pump thread always returns.
  absl::Cleanup stopPump = [&session, &pumped, &pumpThread]() {
    const auto hangGuardEnd =
        std::chrono::steady_clock::now() + kScriptedNodeHangGuard;
    while (pumped.wait_for(kCancelRepeatInterval) != std::future_status::ready) {
      if (std::chrono::steady_clock::now() >= hangGuardEnd) {
        ADD_FAILURE() << "the pump did not return after its long poll was cancelled";
        std::abort();
      }
      session.cancelLongPolls();
    }
    pumpThread.join();
  };

  // The pump's dequeue parks on the leader.
  ASSERT_TRUE(leader.node->waitForOperationsReceived(1));
  EXPECT_EQ(leader.node->operationKinds(), std::vector<std::string>{"dequeue"});

  // The leader dies with the dequeue parked: its reply, had it delivered
  // something, would be lost with the stream. The stream client reconnects to
  // the survivor.
  leader.kill();

  // The first thing the survivor sees is the release, not the dequeue sent
  // again: a dequeue parked first would hold the release back for a whole
  // long poll.
  ASSERT_TRUE(survivor.node->waitForOperationsReceived(1));
  ASSERT_EQ(survivor.node->operationKinds().front(), "nack_all")
      << "the dequeue was sent again before the release";
  ASSERT_TRUE(survivor.node->waitForOperationsReceived(2));
  EXPECT_EQ(
      survivor.node->operationKinds(),
      (std::vector<std::string>{"nack_all", "dequeue"}));

  std::move(stopPump).Invoke();
  EXPECT_EQ(pumped.get().code(), absl::StatusCode::kCancelled);

  const absl::StatusOr<ConsumerDeliveryPumpState> state = pump.getConsumerState(kConsumer);
  ASSERT_TRUE(state.ok()) << state.status();
  EXPECT_EQ(state->reconnectReleaseCount, 1u);

  folly::coro::blockingWait(session.co_shutdown());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
