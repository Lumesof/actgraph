#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"

#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common {
namespace {

// Golden values shared with the Python sync client's test
// (substrate:opnet_substrate_sync_client_test): the same input gives the same
// fingerprint in both languages. SHA-256("") starts e3b0c442.
TEST(SecretFingerprintTest, test_goldenValuesMatchThePythonFingerprint) {
  EXPECT_EQ(secretFingerprint(""), "e3b0c442");
  EXPECT_EQ(
      secretFingerprint("50000000-0000-4000-8000-0000000000a1"),
      "9624d538");
}

TEST(SecretFingerprintTest, test_fingerprintIsEightHexCharacters) {
  const std::string fingerprint =
      secretFingerprint("opnb1_AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA");
  ASSERT_EQ(fingerprint.size(), 8u);
  EXPECT_EQ(fingerprint.find_first_not_of("0123456789abcdef"), std::string::npos);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common
