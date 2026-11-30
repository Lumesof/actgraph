#include "lumecode/base/cc/net/net_targets.h"

#include <stdexcept>

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

namespace lumesof::base::net {
namespace {

TEST(NetTargetsTest, parseUnixPath) {
  const NetTargets targets = NetTargets::parse("unix:///tmp/opnet.sock");
  ASSERT_EQ(targets.count(), 1);
  EXPECT_EQ(targets.primaryGrpcListenAddress(), "unix:///tmp/opnet.sock");
  ASSERT_TRUE(targets.primaryUdsPath().has_value());
  EXPECT_EQ(*targets.primaryUdsPath(), "/tmp/opnet.sock");
}

TEST(NetTargetsTest, parseBareUnixPath) {
  const NetTargets targets = NetTargets::parse("/tmp/opnet.sock");
  ASSERT_EQ(targets.count(), 1);
  EXPECT_EQ(targets.primaryGrpcListenAddress(), "unix:///tmp/opnet.sock");
  ASSERT_TRUE(targets.primaryUdsPath().has_value());
  EXPECT_EQ(*targets.primaryUdsPath(), "/tmp/opnet.sock");
}

TEST(NetTargetsTest, parseTcpTarget) {
  const NetTargets targets = NetTargets::parse("tcp://127.0.0.1:50052");
  ASSERT_EQ(targets.count(), 1);
  EXPECT_EQ(targets.primaryGrpcListenAddress(), "127.0.0.1:50052");
  EXPECT_EQ(targets.primaryCanonicalTarget(), "tcp://127.0.0.1:50052");
  EXPECT_FALSE(targets.usesTls());
  EXPECT_FALSE(targets.primaryUdsPath().has_value());
}

TEST(NetTargetsTest, parseTlsTarget) {
  const NetTargets targets = NetTargets::parse("tls://127.0.0.1:50052");
  ASSERT_EQ(targets.count(), 1);
  EXPECT_EQ(targets.primaryGrpcListenAddress(), "127.0.0.1:50052");
  EXPECT_EQ(targets.primaryCanonicalTarget(), "tls://127.0.0.1:50052");
  EXPECT_TRUE(targets.usesTls());
}

TEST(NetTargetsTest, parseMultipleTargets) {
  const NetTargets targets = NetTargets::parse(
      "unix:///tmp/a.sock,tcp://127.0.0.1:50052,unix:///tmp/b.sock");
  ASSERT_EQ(targets.count(), 3);

  const std::vector<std::string> expectedListenAddresses = {
      "unix:///tmp/a.sock", "127.0.0.1:50052", "unix:///tmp/b.sock"};
  EXPECT_EQ(targets.grpcListenAddresses(), expectedListenAddresses);

  const std::vector<std::string> expectedUdsPaths = {
      "/tmp/a.sock", "/tmp/b.sock"};
  EXPECT_EQ(targets.udsPaths(), expectedUdsPaths);
}

TEST(NetTargetsTest, parseRejectsMissingScheme) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("localhost:1234")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsMissingPort) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("tcp://localhost")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsInvalidPort) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("tcp://localhost:not_a_port")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsEmptyUnixPath) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("unix:///")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsUnixSingleSlash) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("unix:/tmp/opnet.sock")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsUnixDoubleSlash) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("unix://tmp/opnet.sock")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsEmptySegment) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse("tcp://127.0.0.1:1,,/tmp/a.sock")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsDuplicateTarget) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse(
          "tcp://127.0.0.1:50052,tcp://127.0.0.1:50052")),
      std::invalid_argument);
}

TEST(NetTargetsTest, parseRejectsMixedTlsAndPlaintextTargets) {
  EXPECT_THROW(
      static_cast<void>(NetTargets::parse(
          "tls://127.0.0.1:50052,tcp://127.0.0.1:50053")),
      std::invalid_argument);
}

TEST(NetTargetsTest, addListeningPortsRejectsNullBuilder) {
  const NetTargets targets = NetTargets::parse("tcp://127.0.0.1:0");
  EXPECT_THROW(
      targets.addListeningPorts(
          nullptr, grpc::InsecureServerCredentials(), "test-server", nullptr),
      std::invalid_argument);
}

TEST(NetTargetsTest, addListeningPortsRejectsNullCredentials) {
  const NetTargets targets = NetTargets::parse("tcp://127.0.0.1:0");
  grpc::ServerBuilder builder;
  EXPECT_THROW(targets.addListeningPorts(&builder, nullptr, "test-server",
                                         nullptr),
               std::invalid_argument);
}

TEST(NetTargetsTest, addListeningPortsRejectsEmptyServerName) {
  const NetTargets targets = NetTargets::parse("tcp://127.0.0.1:0");
  grpc::ServerBuilder builder;
  EXPECT_THROW(targets.addListeningPorts(
                   &builder, grpc::InsecureServerCredentials(), "", nullptr),
               std::invalid_argument);
}

TEST(NetTargetsTest, normalizeSingleGrpcTargetTcpParserFormat) {
  const absl::StatusOr<std::string> normalizedTarget =
      normalizeSingleGrpcTarget("tcp://127.0.0.1:50052");
  ASSERT_TRUE(normalizedTarget.ok()) << normalizedTarget.status();
  EXPECT_EQ(*normalizedTarget, "127.0.0.1:50052");
}

TEST(NetTargetsTest, normalizeSingleGrpcTargetTcpGrpcAddress) {
  const absl::StatusOr<std::string> normalizedTarget =
      normalizeSingleGrpcTarget("127.0.0.1:50052");
  ASSERT_TRUE(normalizedTarget.ok()) << normalizedTarget.status();
  EXPECT_EQ(*normalizedTarget, "127.0.0.1:50052");
}

TEST(NetTargetsTest, normalizeSingleGrpcTargetUnixTarget) {
  const absl::StatusOr<std::string> normalizedTarget =
      normalizeSingleGrpcTarget("unix:///tmp/opnet.sock");
  ASSERT_TRUE(normalizedTarget.ok()) << normalizedTarget.status();
  EXPECT_EQ(*normalizedTarget, "unix:///tmp/opnet.sock");
}

TEST(NetTargetsTest, canonicalizeSingleTargetPreservesTlsScheme) {
  const absl::StatusOr<std::string> canonicalTarget =
      canonicalizeSingleTarget("tls://127.0.0.1:50052");
  ASSERT_TRUE(canonicalTarget.ok()) << canonicalTarget.status();
  EXPECT_EQ(*canonicalTarget, "tls://127.0.0.1:50052");
}

TEST(NetTargetsTest, buildInsecureGrpcChannelRejectsInvalidTarget) {
  const absl::StatusOr<std::shared_ptr<grpc::Channel>> channel =
      buildInsecureGrpcChannel("unix://tmp/opnet.sock");
  EXPECT_FALSE(channel.ok());
  EXPECT_EQ(channel.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(NetTargetsTest, buildGrpcChannelDefaultsTlsToBundledCa) {
  const absl::StatusOr<std::shared_ptr<grpc::Channel>> channel =
      buildGrpcChannel("tls://127.0.0.1:50052");
  ASSERT_TRUE(channel.ok()) << channel.status();
  EXPECT_NE(*channel, nullptr);
}

TEST(NetTargetsTest, buildServerCredentialsRejectsTlsWithoutPaths) {
  const NetTargets targets = NetTargets::parse("tls://127.0.0.1:50052");
  const absl::StatusOr<std::shared_ptr<grpc::ServerCredentials>> credentials =
      buildServerCredentials(targets);
  EXPECT_FALSE(credentials.ok());
  EXPECT_EQ(credentials.status().code(), absl::StatusCode::kInvalidArgument);
}

}  // namespace
}  // namespace lumesof::base::net
