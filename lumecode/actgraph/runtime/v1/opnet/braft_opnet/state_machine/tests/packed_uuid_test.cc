#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/packed_uuid.h"

#include <string>

#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

TEST(PackedUuidTest, test_parseRoundTripsCanonicalLowercaseText) {
  const absl::StatusOr<PackedUuid> uuid =
      PackedUuid::parse("12345678-9abc-4def-8012-3456789abcde");

  ASSERT_TRUE(uuid.ok()) << uuid.status();
  EXPECT_EQ(uuid->toString(), "12345678-9abc-4def-8012-3456789abcde");
}

TEST(PackedUuidTest, test_parseNormalizesUppercaseText) {
  const absl::StatusOr<PackedUuid> lowercase =
      PackedUuid::parse("abcdef01-2345-4678-9abc-def012345678");
  const absl::StatusOr<PackedUuid> uppercase =
      PackedUuid::parse("ABCDEF01-2345-4678-9ABC-DEF012345678");

  ASSERT_TRUE(lowercase.ok()) << lowercase.status();
  ASSERT_TRUE(uppercase.ok()) << uppercase.status();
  EXPECT_EQ(*lowercase, *uppercase);
  EXPECT_EQ(uppercase->toString(), "abcdef01-2345-4678-9abc-def012345678");
}

TEST(PackedUuidTest, test_parseRejectsMalformedText) {
  EXPECT_FALSE(PackedUuid::parse("12345678-9abc-4def-8012-3456789abcd").ok());
  EXPECT_FALSE(PackedUuid::parse("123456789abc-4def-8012-3456789abcde").ok());
  EXPECT_FALSE(PackedUuid::parse("12345678-9abc-4def-8012-3456789abcdg").ok());
}

TEST(PackedUuidTest, test_orderUsesPackedBytes) {
  const absl::StatusOr<PackedUuid> lower =
      PackedUuid::parse("00000000-0000-4000-8000-00000000000f");
  const absl::StatusOr<PackedUuid> higher =
      PackedUuid::parse("00000000-0000-4000-8000-000000000010");

  ASSERT_TRUE(lower.ok()) << lower.status();
  ASSERT_TRUE(higher.ok()) << higher.status();
  EXPECT_LT(*lower, *higher);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
