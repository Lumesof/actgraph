#include "lumecode/base/cc/braft_utils/types.h"

#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

TEST(BraftUtilsTypesTest, test_errorClassToStatusCodeMapsExpectedCodes) {
  EXPECT_EQ(
      errorClassToStatusCode(ErrorClass::kInvalidArgument),
      absl::StatusCode::kInvalidArgument);
  EXPECT_EQ(
      errorClassToStatusCode(ErrorClass::kFailedPrecondition),
      absl::StatusCode::kFailedPrecondition);
  EXPECT_EQ(
      errorClassToStatusCode(ErrorClass::kUnavailable),
      absl::StatusCode::kUnavailable);
  EXPECT_EQ(
      errorClassToStatusCode(ErrorClass::kInternal),
      absl::StatusCode::kInternal);
}

TEST(BraftUtilsTypesTest, test_makeStatusUsesMappedCodeAndMessage) {
  const absl::Status status =
      makeStatus(ErrorClass::kUnavailable, "leader not available");

  EXPECT_EQ(status.code(), absl::StatusCode::kUnavailable);
  EXPECT_EQ(status.message(), "leader not available");
}

}  // namespace
}  // namespace lumesof::braft_utils
