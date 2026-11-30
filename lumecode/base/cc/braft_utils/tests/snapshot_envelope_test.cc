#include "lumecode/base/cc/braft_utils/snapshot_envelope.h"

#include <cstdint>
#include <string>

#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

TEST(SnapshotEnvelopeTest, test_roundTripEncodeDecode) {
  const absl::StatusOr<SnapshotEnvelope> envelope = buildSnapshotEnvelope(
      "payload_bytes",
      42,
      7);
  ASSERT_TRUE(envelope.ok()) << envelope.status();

  const absl::StatusOr<std::string> encoded = encodeSnapshotEnvelope(*envelope);
  ASSERT_TRUE(encoded.ok()) << encoded.status();

  const absl::StatusOr<SnapshotEnvelope> decoded =
      decodeSnapshotEnvelope(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();
  EXPECT_EQ(decoded->snapshotVersion, kSnapshotEnvelopeVersion);
  EXPECT_EQ(decoded->lastAppliedIndex, 42);
  EXPECT_EQ(decoded->lastAppliedTerm, 7);
  EXPECT_EQ(decoded->payloadBytes, "payload_bytes");
  EXPECT_EQ(decoded->checksum, envelope->checksum);
}

TEST(SnapshotEnvelopeTest, test_decodeRejectsInvalidMagic) {
  const absl::StatusOr<SnapshotEnvelope> envelope = buildSnapshotEnvelope(
      "payload",
      1,
      1);
  ASSERT_TRUE(envelope.ok()) << envelope.status();
  const absl::StatusOr<std::string> encoded = encodeSnapshotEnvelope(*envelope);
  ASSERT_TRUE(encoded.ok()) << encoded.status();

  std::string invalid = *encoded;
  invalid[0] = 'X';

  const absl::StatusOr<SnapshotEnvelope> decoded =
      decodeSnapshotEnvelope(invalid);
  ASSERT_FALSE(decoded.ok());
  EXPECT_EQ(decoded.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(SnapshotEnvelopeTest, test_encodeRejectsInvalidChecksumLength) {
  SnapshotEnvelope invalidEnvelope{
      .snapshotVersion = kSnapshotEnvelopeVersion,
      .lastAppliedIndex = 0,
      .lastAppliedTerm = 0,
      .checksum = "abc",
      .payloadBytes = "payload",
  };
  const absl::StatusOr<std::string> encoded =
      encodeSnapshotEnvelope(invalidEnvelope);
  ASSERT_FALSE(encoded.ok());
  EXPECT_EQ(encoded.status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
}  // namespace lumesof::braft_utils
