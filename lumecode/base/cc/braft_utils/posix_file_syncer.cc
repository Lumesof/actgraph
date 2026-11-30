#include "lumecode/base/cc/braft_utils/posix_file_syncer.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <string>
#include <system_error>

#include "absl/base/no_destructor.h"
#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {
namespace {

absl::Status _errnoStatus(
    const absl::string_view operation,
    const absl::string_view kind,
    const absl::string_view path,
    const int errorNumber) {
  return absl::InternalError(absl::StrFormat(
      "%s of %s '%s' failed: errno=%d (%s)",
      operation,
      kind,
      path,
      errorNumber,
      std::generic_category().message(errorNumber)));
}

}  // namespace

PosixFileSyncer* PosixFileSyncer::instance() {
  static absl::NoDestructor<PosixFileSyncer> syncer;
  return syncer.get();
}

absl::Status PosixFileSyncer::syncFile(const absl::string_view path) {
  return _syncPath(path, O_RDONLY, "file");
}

absl::Status PosixFileSyncer::syncDirectory(const absl::string_view path) {
  return _syncPath(path, O_RDONLY | O_DIRECTORY, "directory");
}

absl::Status PosixFileSyncer::_syncPath(
    const absl::string_view path,
    const int openFlags,
    const absl::string_view kind) {
  const std::string pathString(path);
  int fd = -1;
  do {
    fd = ::open(pathString.c_str(), openFlags | O_CLOEXEC);
  } while (fd < 0 && errno == EINTR);
  if (fd < 0) {
    return _errnoStatus("open for fsync", kind, path, errno);
  }

  int syncResult = 0;
  do {
    syncResult = ::fsync(fd);
  } while (syncResult != 0 && errno == EINTR);
  const int syncErrno = (syncResult != 0) ? errno : 0;

  // close is not retried: on Linux the descriptor is released even when close
  // reports EINTR, and a retry could close a descriptor another thread opened.
  const int closeResult = ::close(fd);
  const int closeErrno = (closeResult != 0) ? errno : 0;

  if (syncResult != 0) {
    return _errnoStatus("fsync", kind, path, syncErrno);
  }
  if (closeResult != 0 && closeErrno != EINTR) {
    return _errnoStatus("close after fsync", kind, path, closeErrno);
  }
  return absl::OkStatus();
}

}  // namespace lumesof::braft_utils
