#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"

#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using state_machine::MultiQueueConnectionType;

constexpr absl::string_view kJobId = "10000000-0000-4000-8000-000000000001";
constexpr absl::string_view kOtherJobId = "10000000-0000-4000-8000-000000000002";
constexpr absl::string_view kNodeId = "30000000-0000-4000-8000-000000000001";
constexpr absl::string_view kLinkRef = "20000000-0000-4000-8000-000000000001";

// The key bytes 0x00..0x1f.
std::string goldenKey() {
  std::string key;
  for (int i = 0; i < 32; ++i) {
    key.push_back(static_cast<char>(i));
  }
  return key;
}

std::string otherKey() {
  return std::string(32, '\x5a');
}

// Golden vectors from an independent implementation (Python's hmac and
// hashlib, with RFC 5869 HKDF written out and checked against RFC 5869 test
// case 1), so the encoding cannot drift silently (multi-queue design §6.4).
TEST(OpNetConnectionCapabilityTest, test_connectionIdGoldenVectors) {
  const absl::StatusOr<std::string> producer = deriveConnectionId(
      goldenKey(),
      kJobId,
      kNodeId,
      kLinkRef,
      "out",
      MultiQueueConnectionType::PRODUCER,
      0);
  ASSERT_TRUE(producer.ok()) << producer.status();
  EXPECT_EQ(*producer, "58411399-14a2-9e25-9500-840b56fff86b");

  const absl::StatusOr<std::string> consumer = deriveConnectionId(
      goldenKey(),
      kJobId,
      kNodeId,
      kLinkRef,
      "in",
      MultiQueueConnectionType::CONSUMER,
      4);
  ASSERT_TRUE(consumer.ok()) << consumer.status();
  EXPECT_EQ(*consumer, "f3b02b1b-daf0-92c6-5f21-c4722c87c4e3");
}

TEST(OpNetConnectionCapabilityTest, test_nodeBindTokenGoldenVector) {
  const absl::StatusOr<std::string> token =
      deriveNodeBindToken(goldenKey(), kJobId, kNodeId);
  ASSERT_TRUE(token.ok()) << token.status();
  EXPECT_EQ(*token, "opnb1_twjegXdHfHphVLQ6L5YfLZOW_2nYT2nijvi-l6XNIqA");
}

// Each field of the tuple changes the ID; a length-delimited encoding keeps
// a shifted boundary between two fields from colliding.
TEST(OpNetConnectionCapabilityTest, test_everyTupleFieldChangesTheConnectionId) {
  const auto derive = [](absl::string_view key,
                         absl::string_view jobId,
                         absl::string_view nodeId,
                         absl::string_view linkRef,
                         absl::string_view portName,
                         MultiQueueConnectionType type,
                         int32_t maxConcurrency) {
    const absl::StatusOr<std::string> id = deriveConnectionId(
        key, jobId, nodeId, linkRef, portName, type, maxConcurrency);
    EXPECT_TRUE(id.ok()) << id.status();
    return id.value_or("");
  };
  const std::string base = derive(
      goldenKey(), kJobId, kNodeId, kLinkRef, "port",
      MultiQueueConnectionType::CONSUMER, 2);
  EXPECT_NE(base, derive(otherKey(), kJobId, kNodeId, kLinkRef, "port",
                         MultiQueueConnectionType::CONSUMER, 2));
  EXPECT_NE(base, derive(goldenKey(), kOtherJobId, kNodeId, kLinkRef, "port",
                         MultiQueueConnectionType::CONSUMER, 2));
  EXPECT_NE(base, derive(goldenKey(), kJobId, kJobId, kLinkRef, "port",
                         MultiQueueConnectionType::CONSUMER, 2));
  EXPECT_NE(base, derive(goldenKey(), kJobId, kNodeId, kJobId, "port",
                         MultiQueueConnectionType::CONSUMER, 2));
  EXPECT_NE(base, derive(goldenKey(), kJobId, kNodeId, kLinkRef, "port2",
                         MultiQueueConnectionType::CONSUMER, 2));
  EXPECT_NE(base, derive(goldenKey(), kJobId, kNodeId, kLinkRef, "port",
                         MultiQueueConnectionType::PRODUCER, 2));
  EXPECT_NE(base, derive(goldenKey(), kJobId, kNodeId, kLinkRef, "port",
                         MultiQueueConnectionType::CONSUMER, 3));
  // Moving a byte across the port/link boundary is a different input.
  EXPECT_NE(
      derive(goldenKey(), kJobId, "a", "bc", "d",
             MultiQueueConnectionType::PRODUCER, 0),
      derive(goldenKey(), kJobId, "ab", "c", "d",
             MultiQueueConnectionType::PRODUCER, 0));
  // Deterministic: the same input derives the same ID.
  EXPECT_EQ(base, derive(goldenKey(), kJobId, kNodeId, kLinkRef, "port",
                         MultiQueueConnectionType::CONSUMER, 2));
}

// MQ §13 item 11: the same binding tuple in two jobs, and the same node in
// two jobs, derive different values. The job ID salts the subkeys, so this
// holds even if two jobs held the same key.
TEST(OpNetConnectionCapabilityTest, test_twoJobsDeriveDifferentValues) {
  for (const std::string& otherJobKey : {goldenKey(), otherKey()}) {
    const absl::StatusOr<std::string> idA = deriveConnectionId(
        goldenKey(), kJobId, kNodeId, kLinkRef, "out",
        MultiQueueConnectionType::PRODUCER, 0);
    const absl::StatusOr<std::string> idB = deriveConnectionId(
        otherJobKey, kOtherJobId, kNodeId, kLinkRef, "out",
        MultiQueueConnectionType::PRODUCER, 0);
    ASSERT_TRUE(idA.ok() && idB.ok());
    EXPECT_NE(*idA, *idB);

    const absl::StatusOr<std::string> tokenA =
        deriveNodeBindToken(goldenKey(), kJobId, kNodeId);
    const absl::StatusOr<std::string> tokenB =
        deriveNodeBindToken(otherJobKey, kOtherJobId, kNodeId);
    ASSERT_TRUE(tokenA.ok() && tokenB.ok());
    EXPECT_NE(*tokenA, *tokenB);
  }
}

TEST(OpNetConnectionCapabilityTest, test_validatorsRejectEachOthersValues) {
  const absl::StatusOr<std::string> connectionId = deriveConnectionId(
      goldenKey(), kJobId, kNodeId, kLinkRef, "out",
      MultiQueueConnectionType::PRODUCER, 0);
  const absl::StatusOr<std::string> token =
      deriveNodeBindToken(goldenKey(), kJobId, kNodeId);
  ASSERT_TRUE(connectionId.ok() && token.ok());

  EXPECT_TRUE(validateConnectionId(*connectionId).ok());
  EXPECT_TRUE(validateNodeBindToken(*token).ok());

  const absl::Status tokenAsId = validateConnectionId(*token);
  EXPECT_EQ(tokenAsId.code(), absl::StatusCode::kInvalidArgument);
  const absl::Status idAsToken = validateNodeBindToken(*connectionId);
  EXPECT_EQ(idAsToken.code(), absl::StatusCode::kInvalidArgument);
  // The token without its prefix is not a connection ID either.
  EXPECT_FALSE(
      validateConnectionId(absl::string_view(*token).substr(6)).ok());
  // Neither error echoes the secret.
  EXPECT_EQ(tokenAsId.message().find(*token), absl::string_view::npos);
  EXPECT_EQ(idAsToken.message().find(*connectionId), absl::string_view::npos);

  // Malformed tokens.
  EXPECT_FALSE(validateNodeBindToken("").ok());
  EXPECT_FALSE(validateNodeBindToken("opnb1_").ok());
  EXPECT_FALSE(validateNodeBindToken(token->substr(0, token->size() - 1)).ok());
  EXPECT_FALSE(validateNodeBindToken(*token + "A").ok());
  EXPECT_FALSE(validateNodeBindToken(*token + "=").ok());
  std::string wrongPrefix = *token;
  wrongPrefix[4] = '2';
  EXPECT_FALSE(validateNodeBindToken(wrongPrefix).ok());
  std::string padded = *token;
  padded.back() = '=';
  EXPECT_FALSE(validateNodeBindToken(padded).ok());
  std::string standardAlphabet = *token;
  standardAlphabet[10] = '+';
  EXPECT_FALSE(validateNodeBindToken(standardAlphabet).ok());
}

TEST(OpNetConnectionCapabilityTest, test_derivationRejectsABadKeyOrEmptyJob) {
  for (const std::string& badKey :
       {std::string(), std::string(31, 'k'), std::string(33, 'k')}) {
    const absl::StatusOr<std::string> id = deriveConnectionId(
        badKey, kJobId, kNodeId, kLinkRef, "out",
        MultiQueueConnectionType::PRODUCER, 0);
    EXPECT_EQ(id.status().code(), absl::StatusCode::kInvalidArgument);
    const absl::StatusOr<std::string> token =
        deriveNodeBindToken(badKey, kJobId, kNodeId);
    EXPECT_EQ(token.status().code(), absl::StatusCode::kInvalidArgument);
  }
  EXPECT_EQ(
      deriveNodeBindToken(goldenKey(), "", kNodeId).status().code(),
      absl::StatusCode::kInvalidArgument);
}

TEST(OpNetConnectionCapabilityTest, test_generatedKeysAre32RandomBytes) {
  const absl::StatusOr<std::string> first = generateConnectionIdKey();
  const absl::StatusOr<std::string> second = generateConnectionIdKey();
  ASSERT_TRUE(first.ok() && second.ok());
  EXPECT_EQ(first->size(), kConnectionIdKeySize);
  EXPECT_EQ(second->size(), kConnectionIdKeySize);
  EXPECT_NE(*first, *second);
  EXPECT_NE(*first, std::string(kConnectionIdKeySize, '\0'));
}

TEST(OpNetConnectionCapabilityTest, test_constantTimeEquals) {
  EXPECT_TRUE(constantTimeEquals("", ""));
  EXPECT_TRUE(constantTimeEquals("opnb1_abc", "opnb1_abc"));
  EXPECT_FALSE(constantTimeEquals("opnb1_abc", "opnb1_abd"));
  EXPECT_FALSE(constantTimeEquals("opnb1_abc", "opnb1_ab"));
  EXPECT_FALSE(constantTimeEquals("", "x"));
}

TEST(OpNetConnectionCapabilityTest, test_secretFingerprintIsShortSha256Prefix) {
  // SHA-256("opnb1_x") begins 9e3eb204.
  EXPECT_EQ(secretFingerprint("opnb1_x"), "9e3eb204");
  const absl::StatusOr<std::string> token =
      deriveNodeBindToken(goldenKey(), kJobId, kNodeId);
  ASSERT_TRUE(token.ok());
  const std::string fingerprint = secretFingerprint(*token);
  EXPECT_EQ(fingerprint.size(), 8U);
  EXPECT_EQ(token->find(fingerprint), std::string::npos);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
