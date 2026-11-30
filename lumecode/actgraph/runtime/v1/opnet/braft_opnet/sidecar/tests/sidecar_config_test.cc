#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_config.h"

#include <unistd.h>

#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <gflags/gflags.h>
#include "absl/strings/str_cat.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

SidecarConfig makeConfig() {
  SidecarConfig config;
  config.bindTarget = "unix:///var/run/lumeflow/opnet/sidecar.sock";
  return config;
}

TEST(SidecarConfigTest, test_explicitUdsBindTargetIsAccepted) {
  const absl::Status status = validateOperatorBindTarget(makeConfig());
  EXPECT_TRUE(status.ok()) << status;
}

TEST(SidecarConfigTest, test_bindTargetIsRequired) {
  SidecarConfig config = makeConfig();
  config.bindTarget.clear();
  const absl::Status status = validateOperatorBindTarget(config);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
}

TEST(SidecarConfigTest, test_tcpBindTargetIsRejected) {
  SidecarConfig config = makeConfig();
  config.bindTarget = "tcp://127.0.0.1:50080";
  const absl::Status status = validateOperatorBindTarget(config);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_NE(status.message().find("unix:///"), std::string::npos) << status;
}

TEST(SidecarConfigTest, test_shutdownGraceWindowHasABoundedDefault) {
  const SidecarConfig config;
  EXPECT_EQ(config.shutdownGraceMillis, kDefaultSidecarShutdownGraceMillis);
  EXPECT_GT(config.shutdownGraceMillis, 0);
}

TEST(SidecarConfigTest, test_dataPlaneRetryDefaultsFitInsideTheShutdownGrace) {
  const SidecarConfig config;
  EXPECT_TRUE(validateDataPlaneRetryConfig(config).ok());
  EXPECT_EQ(config.dataPlaneRetryBudgetMillis, kDefaultDataPlaneRetryBudgetMillis);
  // The stream-reset nackAll runs during shutdown, so its bound must leave
  // the rest of the grace window to the other shutdown steps.
  EXPECT_LT(config.streamResetNackAllBudgetMillis, config.shutdownGraceMillis);
}

TEST(SidecarConfigTest, test_dataPlaneRetryConfigRejectsBadValues) {
  SidecarConfig config;
  config.dataPlaneRetryBudgetMillis = 0;
  EXPECT_EQ(validateDataPlaneRetryConfig(config).code(), absl::StatusCode::kInvalidArgument);
  config = SidecarConfig();
  config.dataPlaneRetryInitialBackoffMillis = 0;
  EXPECT_EQ(validateDataPlaneRetryConfig(config).code(), absl::StatusCode::kInvalidArgument);
  config = SidecarConfig();
  config.dataPlaneRetryMaxBackoffMillis = config.dataPlaneRetryInitialBackoffMillis - 1;
  EXPECT_EQ(validateDataPlaneRetryConfig(config).code(), absl::StatusCode::kInvalidArgument);
  config = SidecarConfig();
  config.streamResetNackAllBudgetMillis = 0;
  EXPECT_EQ(validateDataPlaneRetryConfig(config).code(), absl::StatusCode::kInvalidArgument);
}

TEST(SidecarConfigTest, test_dataPlaneRetryBudgetMustOutlastTheDeliveryLease) {
  SidecarConfig config;
  config.deliveryLeaseMillis = 10000;
  config.dataPlaneRetryBudgetMillis = 10000;
  EXPECT_TRUE(validateDataPlaneRetryConfig(config).ok());
  config.dataPlaneRetryBudgetMillis = 9999;
  const absl::Status status = validateDataPlaneRetryConfig(config);
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
  EXPECT_NE(status.message().find("delivery_lease_ms"), std::string::npos) << status;
  config = SidecarConfig();
  config.deliveryLeaseMillis = 0;
  EXPECT_EQ(validateDataPlaneRetryConfig(config).code(), absl::StatusCode::kInvalidArgument);
}

TEST(SidecarConfigTest, test_eachShapeDeliveryLeaseFitsTheDefaultRetryBudget) {
  // The built-in shapes' delivery leases (test 15 s, small 15 s, standard
  // 10 s), which Flow Server renders into --braft_opnet_sidecar_delivery_lease_ms
  // beside the default data-plane retry budget.
  for (const int64_t leaseMillis : {15000, 10000}) {
    SidecarConfig config;
    config.deliveryLeaseMillis = leaseMillis;
    const absl::Status status = validateDataPlaneRetryConfig(config);
    EXPECT_TRUE(status.ok()) << "lease " << leaseMillis << ": " << status;
  }
}

std::string testTmpDir() {
  const char* dir = std::getenv("TEST_TMPDIR");
  return dir != nullptr ? std::string(dir) : std::string("/tmp");
}

std::string writeFile(const std::string& name, const std::string& contents) {
  const std::string path = testTmpDir() + "/" + name;
  std::ofstream out(path, std::ios::out | std::ios::binary | std::ios::trunc);
  out << contents;
  return path;
}

constexpr char kToken[] = "nbt-5e1d0c9a8b7f4e3d2c1b0a9f8e7d6c5b";

TEST(SidecarConfigTest, test_readNodeBindTokenTrimsSurroundingWhitespace) {
  const std::string path = writeFile("token_trim", std::string("  ") + kToken + "\n");
  const absl::StatusOr<std::string> token = readNodeBindToken(path);
  ASSERT_TRUE(token.ok()) << token.status();
  EXPECT_EQ(*token, kToken);
}

TEST(SidecarConfigTest, test_readNodeBindTokenRefusesAMissingFileNamingThePath) {
  const std::string path = testTmpDir() + "/token_absent";
  std::filesystem::remove(path);
  const absl::StatusOr<std::string> token = readNodeBindToken(path);
  ASSERT_EQ(token.status().code(), absl::StatusCode::kFailedPrecondition)
      << token.status();
  EXPECT_NE(token.status().message().find(path), std::string::npos);
}

TEST(SidecarConfigTest, test_readNodeBindTokenRefusesAnEmptyOrBlankFile) {
  for (const std::string& contents : {std::string(""), std::string(" \n\t\n")}) {
    const std::string path = writeFile("token_blank", contents);
    const absl::StatusOr<std::string> token = readNodeBindToken(path);
    ASSERT_EQ(token.status().code(), absl::StatusCode::kFailedPrecondition)
        << token.status();
    EXPECT_NE(token.status().message().find(path), std::string::npos);
  }
}

TEST(SidecarConfigTest, test_readNodeBindTokenRefusesAnEmptyPath) {
  const absl::StatusOr<std::string> token = readNodeBindToken("");
  EXPECT_EQ(token.status().code(), absl::StatusCode::kFailedPrecondition)
      << token.status();
}

TEST(SidecarConfigTest, test_readNodeBindTokenRefusesAnUnreadableFileWithoutItsContent) {
  if (::geteuid() == 0) {
    GTEST_SKIP() << "root reads a 0000 file; the mode cannot make it unreadable";
  }
  const std::string path = writeFile("token_unreadable", kToken);
  std::filesystem::permissions(path, std::filesystem::perms::none);
  const absl::StatusOr<std::string> token = readNodeBindToken(path);
  std::filesystem::permissions(path, std::filesystem::perms::owner_all);
  ASSERT_EQ(token.status().code(), absl::StatusCode::kFailedPrecondition)
      << token.status();
  EXPECT_NE(token.status().message().find(path), std::string::npos);
  EXPECT_EQ(token.status().message().find(kToken), std::string::npos);
}

// parseFromFlags with the process-global flags a real sidecar is started with.
class SidecarConfigFlagsTest : public ::testing::Test {
 protected:
  void SetUp() override {
    setFlag("braft_opnet_sidecar_bind", "unix:///tmp/sidecar-config-test.sock");
    setFlag("braft_opnet_sidecar_node_id", "30000000-0000-4000-8000-000000000001");
    setFlag("braft_opnet_sidecar_job_id", "40000000-0000-4000-8000-000000000002");
    setFlag("braft_opnet_sidecar_node_control_target", "unix:///tmp/node.sock");
    setFlag("braft_opnet_sidecar_data_plane_target", "unix:///tmp/node.sock");
    setFlag("braft_opnet_sidecar_opnet_controller_target", "unix:///tmp/ctl.sock");
    setFlag("braft_opnet_sidecar_node_bind_token_path", "");
  }

  void TearDown() override { setFlag("braft_opnet_sidecar_node_bind_token_path", ""); }

  static void setFlag(const char* name, const std::string& value) {
    ASSERT_FALSE(gflags::SetCommandLineOption(name, value.c_str()).empty()) << name;
  }
};

TEST_F(SidecarConfigFlagsTest, test_theTokenIsReadOnceAtStartupAndHeld) {
  const std::string path = writeFile("token_flag", std::string(kToken) + "\n");
  setFlag("braft_opnet_sidecar_node_bind_token_path", path);
  const absl::StatusOr<SidecarConfig> config = SidecarConfigParser::parseFromFlags();
  ASSERT_TRUE(config.ok()) << config.status();
  EXPECT_EQ(config->nodeBindTokenPath, path);
  EXPECT_EQ(config->nodeBindToken, kToken);
  // Held: removing the file afterwards changes nothing already parsed.
  std::filesystem::remove(path);
  EXPECT_EQ(config->nodeBindToken, kToken);
}

TEST_F(SidecarConfigFlagsTest, test_aBadTokenFileStopsStartup) {
  const std::string path = testTmpDir() + "/token_flag_absent";
  std::filesystem::remove(path);
  setFlag("braft_opnet_sidecar_node_bind_token_path", path);
  const absl::StatusOr<SidecarConfig> config = SidecarConfigParser::parseFromFlags();
  ASSERT_EQ(config.status().code(), absl::StatusCode::kFailedPrecondition)
      << config.status();
  EXPECT_NE(config.status().message().find(path), std::string::npos);
}

// Sidecar design §9.1: the flag is required; a sidecar without its token
// cannot bind.
TEST_F(SidecarConfigFlagsTest, test_withoutTheFlagTheSidecarDoesNotStart) {
  const absl::StatusOr<SidecarConfig> config = SidecarConfigParser::parseFromFlags();
  ASSERT_EQ(config.status().code(), absl::StatusCode::kInvalidArgument)
      << config.status();
  EXPECT_NE(config.status().message().find("node_bind_token_path"), std::string::npos)
      << config.status();
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
