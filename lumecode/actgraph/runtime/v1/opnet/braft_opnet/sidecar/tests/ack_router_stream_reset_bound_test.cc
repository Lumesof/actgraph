// An operator Ack stream reset, or shutdown, nacks every consumer through the
// real data-plane session and substrate stream client while the substrate has
// no leader (sidecar design §8.4): the shared deadline bounds how long it waits.

#include <unistd.h>

#include <chrono>
#include <cstdint>
#include <filesystem>
#include <memory>
#include <string>

#include "absl/status/status.h"
#include <folly/coro/BlockingWait.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/tests/scripted_substrate_node.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

using substrate::test_support::ScriptedReplica;
using substrate::test_support::ScriptedSubstrateNode;

constexpr char kConsumerA[] = "60000000-0000-4000-8000-00000000000a";
constexpr char kConsumerB[] = "60000000-0000-4000-8000-00000000000b";
constexpr char kConsumerC[] = "60000000-0000-4000-8000-00000000000c";

std::filesystem::path socketPath(const std::string& name, const void* owner) {
  return std::filesystem::temp_directory_path() /
      ("sidecar_reset_bound_" + name + "_" + std::to_string(::getpid()) + "_" +
       std::to_string(reinterpret_cast<uintptr_t>(owner)) + ".sock");
}

TEST(AckRouterStreamResetBoundTest, test_streamResetNackAllStopsAtItsSharedDeadline) {
  // Both replicas answer "leader required" for the whole test, as during an
  // election; the stream client's retry budget is the default 60 s.
  ScriptedReplica first(socketPath("first", this), ScriptedSubstrateNode::Mode::kLeaderRequired);
  ScriptedReplica second(socketPath("second", this), ScriptedSubstrateNode::Mode::kLeaderRequired);
  ASSERT_TRUE(first.start());
  ASSERT_TRUE(second.start());
  OpNetSubstrateDataPlaneSession session(first.target() + "," + second.target());
  ASSERT_TRUE(folly::coro::blockingWait(session.co_start()).ok());
  DeliveryBuffer buffer;
  AckRouter router(&session, &buffer);

  const auto start = std::chrono::steady_clock::now();
  const absl::Status status = folly::coro::blockingWait(router.co_handleStreamReset(
      {kConsumerA, kConsumerB, kConsumerC}, start + std::chrono::seconds(2)));
  const auto elapsed = std::chrono::steady_clock::now() - start;

  EXPECT_FALSE(status.ok());
  // Three consumers at 60 s each would hold a shutdown for three minutes; all
  // three share the 2 s instead.
  EXPECT_LT(elapsed, std::chrono::seconds(20))
      << "stream reset nackAll took "
      << std::chrono::duration_cast<std::chrono::milliseconds>(elapsed).count()
      << " ms";
  EXPECT_GE(first.node->streamsOpened() + second.node->streamsOpened(), 1);

  folly::coro::blockingWait(session.co_shutdown());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
