#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_uds_bind_policy.h"

#include <sys/socket.h>
#include <sys/stat.h>
#include <sys/un.h>
#include <unistd.h>

#include <cstdlib>
#include <cstring>
#include <filesystem>
#include <fstream>
#include <string>
#include <system_error>

#include "absl/status/status.h"
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

// Deliberately not TEST_TMPDIR: sockaddr_un::sun_path holds 108 bytes and the
// Bazel test tmpdir alone exceeds that, so a bind() there always fails.
std::string makeTestDirectory() {
  std::string mutablePrefix = "/tmp/lfsc-XXXXXX";
  char* const created = mkdtemp(mutablePrefix.data());
  EXPECT_NE(created, nullptr) << std::strerror(errno);
  return created == nullptr ? std::string() : std::string(created);
}

// Fixture that removes the per-test directory so repeated runs never inherit a
// socket from a previous run.
class SidecarUdsBindPolicyTest : public ::testing::Test {
 protected:
  void SetUp() override {
    testDirectory_ = makeTestDirectory();
    ASSERT_FALSE(testDirectory_.empty());
  }

  void TearDown() override {
    if (!testDirectory_.empty()) {
      std::error_code ignored;
      std::filesystem::remove_all(testDirectory_, ignored);
    }
  }

  std::string testDirectory_;
};

// Creates a real AF_UNIX listening socket so the strict removal path is
// exercised against an actual socket inode, not a stand-in regular file.
int bindUnixSocket(const std::string& socketPath) {
  const int socketFd = socket(AF_UNIX, SOCK_STREAM, 0);
  EXPECT_GE(socketFd, 0) << std::strerror(errno);
  if (socketFd < 0) {
    return -1;
  }
  struct sockaddr_un address {};
  address.sun_family = AF_UNIX;
  EXPECT_LT(socketPath.size(), sizeof(address.sun_path));
  std::snprintf(address.sun_path, sizeof(address.sun_path), "%s",
                socketPath.c_str());
  const int bindResult = bind(
      socketFd,
      reinterpret_cast<const struct sockaddr*>(&address),
      sizeof(address));
  EXPECT_EQ(bindResult, 0) << std::strerror(errno);
  return socketFd;
}

TEST_F(SidecarUdsBindPolicyTest, test_operatorSocketModeIsOwnerGroupOnly) {
  EXPECT_EQ(operatorSocketMode(), static_cast<mode_t>(0660));
  EXPECT_EQ(operatorSocketMode() & static_cast<mode_t>(0007), 0u)
      << "the operator socket lives on a shared volume and must not be "
         "world-accessible";
}

TEST_F(SidecarUdsBindPolicyTest, test_strictRemovalRejectsEmptyPath) {
  const absl::Status status = removeStaleOperatorSocketStrict("");
  EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument) << status;
}

TEST_F(SidecarUdsBindPolicyTest, test_strictRemovalAcceptsMissingPath) {
  const std::string socketPath = testDirectory_ + "/absent.sock";
  EXPECT_TRUE(removeStaleOperatorSocketStrict(socketPath).ok());
}

TEST_F(SidecarUdsBindPolicyTest, test_strictRemovalDeletesStaleSocket) {
  const std::string socketPath = testDirectory_ + "/sidecar.sock";
  const int socketFd = bindUnixSocket(socketPath);
  ASSERT_GE(socketFd, 0);
  ASSERT_TRUE(std::filesystem::exists(socketPath));

  const absl::Status status = removeStaleOperatorSocketStrict(socketPath);
  EXPECT_TRUE(status.ok()) << status;
  EXPECT_FALSE(std::filesystem::exists(socketPath));
  static_cast<void>(close(socketFd));
}

TEST_F(
    SidecarUdsBindPolicyTest,
    test_strictRemovalRefusesToDeleteNonSocketAtSocketPath) {
  const std::string socketPath = testDirectory_ + "/sidecar.sock";
  {
    std::ofstream regularFile(socketPath);
    ASSERT_TRUE(regularFile.is_open());
    regularFile << "not a socket";
  }
  ASSERT_TRUE(std::filesystem::exists(socketPath));

  const absl::Status status = removeStaleOperatorSocketStrict(socketPath);
  EXPECT_EQ(status.code(), absl::StatusCode::kFailedPrecondition) << status;
  EXPECT_TRUE(std::filesystem::exists(socketPath))
      << "strict removal must not delete a non-socket file";
}

TEST_F(
    SidecarUdsBindPolicyTest,
    test_bestEffortRemovalIgnoresMissingPathAndDeletesSocket) {
  const std::string socketPath = testDirectory_ + "/sidecar.sock";
  removeStaleOperatorSocketBestEffort(socketPath);
  removeStaleOperatorSocketBestEffort("");

  const int socketFd = bindUnixSocket(socketPath);
  ASSERT_GE(socketFd, 0);
  removeStaleOperatorSocketBestEffort(socketPath);
  EXPECT_FALSE(std::filesystem::exists(socketPath));
  static_cast<void>(close(socketFd));
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
