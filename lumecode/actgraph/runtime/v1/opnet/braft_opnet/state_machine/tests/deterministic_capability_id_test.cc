#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_capability_id.h"

#include <string>

#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// The cross-language vector for a keyed call's Promise root. The cluster API's
// sync client derives the same id in Python (`_keyedRootId` in
// `substrate/opnet_substrate_sync_client.py`, pinned by
// `test_keyedRootIdMatchesTheSubstrateVector` in its unit test) so its gather
// worker can fulfil the root from the job id and the reply's master message id
// alone. A change to the derivation or the payload format must change both.
constexpr char kJobId[] = "6f1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d";
// `ingressPromiseNamespaceId(kJobId)` (opnet/ingress_promise_namespace.py).
constexpr char kIngressNamespaceId[] = "a66de3ce-63c7-5fc6-a174-64740a380572";
constexpr char kMasterMessageId[] = "0b5c2a8e-7d6f-4e3a-9b1c-2d4e6f8a0b1c";
constexpr char kExpectedRootId[] = "316bfffb-0869-5042-b2d3-267323b68005";

TEST(DeterministicCapabilityIdTest, test_promiseRootVectorMatchesThePythonPort) {
  EXPECT_EQ(
      deriveDeterministicCapabilityId(
          "promise_root_capability_v1",
          "job_id=6f1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
          "|namespace_id=a66de3ce-63c7-5fc6-a174-64740a380572"
          "|activation_id=0b5c2a8e-7d6f-4e3a-9b1c-2d4e6f8a0b1c"
          "|ordinal=0|kind=create"),
      kExpectedRootId);
}

TEST(DeterministicCapabilityIdTest, test_rootIdForBuildsTheVectorPayload) {
  const PromiseNamespaceKey key{
      .jobId = kJobId,
      .namespaceId = kIngressNamespaceId,
  };
  EXPECT_EQ(PromiseArena::rootIdFor(key, kMasterMessageId, 0), kExpectedRootId);
}

// The cross-language vector for a SERVICE port's call queue (Promise state
// design §6). The OpNet server derives the same id in Python (`callQueueId` in
// `substrate/opnet_substrate_sync_client.py`, pinned by
// `test_callQueueIdMatchesTheSubstrateVector`) to bind a sidecar's CALL and
// SERVICE ports to it.
TEST(DeterministicCapabilityIdTest, test_callQueueVectorMatchesThePythonPort) {
  EXPECT_EQ(
      deriveDeterministicCapabilityId(
          "promise_call_queue_v1",
          "job_id=6f1b2c3d-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
          "|namespace_id=2f6b8c1a-3d4e-4f5a-9b6c-7d8e9f0a1b2c"
          "|service_port=serve"),
      "4aa918e3-201e-5bfa-8def-e32e00027b43");
}

TEST(DeterministicCapabilityIdTest, test_derivedIdIsAVersionFiveRfcUuid) {
  const std::string id =
      deriveDeterministicCapabilityId("promise_root_capability_v1", "payload");
  ASSERT_EQ(id.size(), 36u);
  EXPECT_EQ(id[14], '5');
  EXPECT_TRUE(id[19] == '8' || id[19] == '9' || id[19] == 'a' || id[19] == 'b')
      << id;
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
