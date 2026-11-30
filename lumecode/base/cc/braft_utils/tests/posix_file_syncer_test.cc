#include "lumecode/base/cc/braft_utils/posix_file_syncer.h"

#include <stdlib.h>

#include <filesystem>
#include <fstream>
#include <string>

#include "absl/status/status.h"
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

std::string createTempDir() {
  char pathTemplate[] = "/tmp/posix_file_syncer_test_XXXXXX";
  char* dir = mkdtemp(pathTemplate);
  EXPECT_NE(dir, nullptr);
  return std::string(dir);
}

TEST(PosixFileSyncerTest, test_syncsARealFileAndDirectory) {
  const std::string tempDir = createTempDir();
  const std::string filePath = tempDir + "/data.bin";
  {
    std::ofstream file(filePath, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(file.is_open());
    file << "payload";
  }

  PosixFileSyncer* syncer = PosixFileSyncer::instance();
  ASSERT_NE(syncer, nullptr);
  EXPECT_EQ(syncer, PosixFileSyncer::instance());
  const absl::Status fileStatus = syncer->syncFile(filePath);
  EXPECT_TRUE(fileStatus.ok()) << fileStatus;
  const absl::Status directoryStatus = syncer->syncDirectory(tempDir);
  EXPECT_TRUE(directoryStatus.ok()) << directoryStatus;

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(PosixFileSyncerTest, test_missingPathReturnsAnErrorNamingIt) {
  const std::string tempDir = createTempDir();
  const std::string missingFile = tempDir + "/missing.bin";
  const std::string missingDirectory = tempDir + "/missing_dir";

  PosixFileSyncer* syncer = PosixFileSyncer::instance();
  const absl::Status fileStatus = syncer->syncFile(missingFile);
  EXPECT_EQ(fileStatus.code(), absl::StatusCode::kInternal) << fileStatus;
  EXPECT_NE(fileStatus.message().find(missingFile), absl::string_view::npos)
      << fileStatus;
  EXPECT_NE(fileStatus.message().find("errno=2"), absl::string_view::npos)
      << fileStatus;

  const absl::Status directoryStatus = syncer->syncDirectory(missingDirectory);
  EXPECT_EQ(directoryStatus.code(), absl::StatusCode::kInternal)
      << directoryStatus;
  EXPECT_NE(
      directoryStatus.message().find(missingDirectory),
      absl::string_view::npos)
      << directoryStatus;

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(PosixFileSyncerTest, test_syncDirectoryRefusesARegularFile) {
  const std::string tempDir = createTempDir();
  const std::string filePath = tempDir + "/data.bin";
  {
    std::ofstream file(filePath, std::ios::binary | std::ios::trunc);
    ASSERT_TRUE(file.is_open());
    file << "payload";
  }

  const absl::Status status =
      PosixFileSyncer::instance()->syncDirectory(filePath);
  EXPECT_EQ(status.code(), absl::StatusCode::kInternal) << status;
  EXPECT_NE(status.message().find(filePath), absl::string_view::npos)
      << status;

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

}  // namespace
}  // namespace lumesof::braft_utils
