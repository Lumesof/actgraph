#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

TEST(OpNetSubstrateTargetUtilsTest, canonicalizeTargetSupportsTcpAndUds) {
  const absl::StatusOr<std::string> tcpCanonical =
      canonicalizeTarget("tcp://127.0.0.1:50062");
  ASSERT_TRUE(tcpCanonical.ok()) << tcpCanonical.status();
  EXPECT_EQ(*tcpCanonical, "tcp://127.0.0.1:50062");

  const absl::StatusOr<std::string> tlsCanonical =
      canonicalizeTarget("tls://127.0.0.1:50064");
  ASSERT_TRUE(tlsCanonical.ok()) << tlsCanonical.status();
  EXPECT_EQ(*tlsCanonical, "tls://127.0.0.1:50064");

  const absl::StatusOr<std::string> udsCanonical =
      canonicalizeTarget("unix:///tmp/opnet.sock");
  ASSERT_TRUE(udsCanonical.ok()) << udsCanonical.status();
  EXPECT_EQ(*udsCanonical, "unix:///tmp/opnet.sock");

  const absl::StatusOr<std::string> bareHostCanonical =
      canonicalizeTarget("127.0.0.1:50063");
  ASSERT_TRUE(bareHostCanonical.ok()) << bareHostCanonical.status();
  EXPECT_EQ(*bareHostCanonical, "tcp://127.0.0.1:50063");
}

TEST(OpNetSubstrateTargetUtilsTest, normalizeDialTargetSupportsTcpAndUds) {
  const absl::StatusOr<std::string> tcpDial =
      normalizeDialTarget("tcp://127.0.0.1:50062");
  ASSERT_TRUE(tcpDial.ok()) << tcpDial.status();
  EXPECT_EQ(*tcpDial, "tcp://127.0.0.1:50062");

  const absl::StatusOr<std::string> tlsDial =
      normalizeDialTarget("tls://127.0.0.1:50064");
  ASSERT_TRUE(tlsDial.ok()) << tlsDial.status();
  EXPECT_EQ(*tlsDial, "tls://127.0.0.1:50064");

  const absl::StatusOr<std::string> udsDial =
      normalizeDialTarget("unix:///tmp/opnet.sock");
  ASSERT_TRUE(udsDial.ok()) << udsDial.status();
  EXPECT_EQ(*udsDial, "unix:///tmp/opnet.sock");
}

TEST(OpNetSubstrateTargetUtilsTest, canonicalizeReachableTargetForSchemePreservesTls) {
  const absl::StatusOr<std::string> canonicalTarget =
      canonicalizeReachableTargetForScheme(
          "172.17.0.2:30062",
          "tls://opnet-substrate-node:50062");
  ASSERT_TRUE(canonicalTarget.ok()) << canonicalTarget.status();
  EXPECT_EQ(*canonicalTarget, "tls://172.17.0.2:30062");
}

TEST(OpNetSubstrateTargetUtilsTest, canonicalizeTargetListDeduplicatesAndPreservesOrder) {
  const absl::StatusOr<std::vector<std::string>> canonicalTargets =
      canonicalizeTargetList(
          " tcp://127.0.0.1:50062,unix:///tmp/opnet.sock,127.0.0.1:50062 ");
  ASSERT_TRUE(canonicalTargets.ok()) << canonicalTargets.status();
  ASSERT_EQ(canonicalTargets->size(), 2);
  EXPECT_EQ((*canonicalTargets)[0], "tcp://127.0.0.1:50062");
  EXPECT_EQ((*canonicalTargets)[1], "unix:///tmp/opnet.sock");
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
