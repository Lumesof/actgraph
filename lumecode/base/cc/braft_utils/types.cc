#include "lumecode/base/cc/braft_utils/types.h"

#include <string>

namespace lumesof::braft_utils {

absl::StatusCode errorClassToStatusCode(const ErrorClass errorClass) {
  switch (errorClass) {
    case ErrorClass::kInvalidArgument:
      return absl::StatusCode::kInvalidArgument;
    case ErrorClass::kFailedPrecondition:
      return absl::StatusCode::kFailedPrecondition;
    case ErrorClass::kUnavailable:
      return absl::StatusCode::kUnavailable;
    case ErrorClass::kInternal:
      return absl::StatusCode::kInternal;
  }
}

absl::Status makeStatus(
    const ErrorClass errorClass,
    const absl::string_view message) {
  return absl::Status(errorClassToStatusCode(errorClass), std::string(message));
}

}  // namespace lumesof::braft_utils
