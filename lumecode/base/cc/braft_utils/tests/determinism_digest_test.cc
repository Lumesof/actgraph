#include "lumecode/base/cc/braft_utils/determinism_digest.h"

#include <string>

#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

TEST(DeterminismDigestTest, test_computeDeterminismDigestUsesSha256LowerHex) {
  const absl::StatusOr<std::string> digest = computeDeterminismDigest("abc");
  ASSERT_TRUE(digest.ok()) << digest.status();
  EXPECT_EQ(
      *digest,
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad");
}

TEST(
    DeterminismDigestTest,
    test_computeDeterminismDigestForProtoUsesDeterministicSerialization) {
  google::protobuf::BoolValue value;
  value.set_value(true);

  const absl::StatusOr<std::string> digest =
      computeDeterminismDigestForProto(value);
  ASSERT_TRUE(digest.ok()) << digest.status();
  EXPECT_EQ(
      *digest,
      "fb8da7eb5b1b399e7321179dac9e9f65773d7331e1e30554e3911e4325e1ef19");
}

}  // namespace
}  // namespace lumesof::braft_utils
