#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_uds_bind_policy.h"

#include <sys/stat.h>
#include <sys/types.h>

#include <cerrno>
#include <cstring>
#include <filesystem>
#include <string>
#include <system_error>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"

#include "lumecode/base/cc/logging/log_macros.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

mode_t operatorSocketMode() { return kOperatorSocketMode; }

absl::Status removeStaleOperatorSocketStrict(
    const std::string& unixSocketPath) {
  if (unixSocketPath.empty()) {
    ABSL_LOG(ERROR) << "sidecar stale socket removal requires a non-empty path";
    return absl::InvalidArgumentError(
        "operator socket path must not be empty");
  }

  struct stat socketStat {};
  if (stat(unixSocketPath.c_str(), &socketStat) != 0) {
    if (errno == ENOENT) {
      LOG_DEBUG(2) << "sidecar operator socket path absent before bind path="
                   << unixSocketPath;
      return absl::OkStatus();
    }
    const int statErrno = errno;
    ABSL_LOG(ERROR) << "sidecar failed stat() on operator socket path="
                    << unixSocketPath << " errno=" << statErrno
                    << " message=" << std::strerror(statErrno);
    return absl::InternalError(
        absl::StrCat(
            "failed stat() on sidecar operator socket path=",
            unixSocketPath,
            " errno=",
            statErrno,
            " message=",
            std::strerror(statErrno)));
  }

  if (!S_ISSOCK(socketStat.st_mode)) {
    ABSL_LOG(ERROR)
        << "sidecar operator socket path exists but is not a socket path="
        << unixSocketPath << " mode=" << socketStat.st_mode;
    return absl::FailedPreconditionError(
        absl::StrCat(
            "sidecar operator socket path exists but is not a socket path=",
            unixSocketPath,
            " mode=",
            socketStat.st_mode));
  }

  std::error_code removeError;
  std::filesystem::remove(unixSocketPath, removeError);
  if (removeError) {
    ABSL_LOG(ERROR) << "sidecar failed removing stale operator socket path="
                    << unixSocketPath << " error=" << removeError.message();
    return absl::InternalError(
        absl::StrCat(
            "failed removing stale sidecar operator socket path=",
            unixSocketPath,
            " error=",
            removeError.message()));
  }

  ABSL_LOG(INFO) << "sidecar removed stale operator socket path="
                 << unixSocketPath;
  return absl::OkStatus();
}

void removeStaleOperatorSocketBestEffort(const std::string& unixSocketPath) {
  if (unixSocketPath.empty()) {
    return;
  }
  std::error_code ignored;
  std::filesystem::remove(unixSocketPath, ignored);
  LOG_DEBUG(2) << "sidecar best-effort stale socket removal path="
               << unixSocketPath << " error=" << ignored.message();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
