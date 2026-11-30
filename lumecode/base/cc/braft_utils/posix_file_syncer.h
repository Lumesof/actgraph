#pragma once

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

#include "lumecode/base/cc/braft_utils/file_syncer.h"

namespace lumesof::braft_utils {

/**
 * FileSyncer backed by POSIX `open`, `fsync` and `close`.
 *
 * Each call opens the path read-only (with `O_DIRECTORY` for directories),
 * fsyncs the descriptor and closes it. `open` and `fsync` are retried on
 * `EINTR`. Failures are `absl::InternalError` naming the path and `errno`.
 *
 * Lifecycle: stateless. Use instance() for the process-wide default.
 *
 * Thread safety: thread-safe; holds no state.
 */
class PosixFileSyncer final : public FileSyncer {
 public:
  /**
   * Returns the process-wide instance used when no syncer is injected. It is
   * never destroyed.
   */
  static PosixFileSyncer* instance();

  /** From FileSyncer interface. */
  absl::Status syncFile(absl::string_view path) override;

  /** From FileSyncer interface. */
  absl::Status syncDirectory(absl::string_view path) override;

 private:
  static absl::Status _syncPath(
      absl::string_view path,
      int openFlags,
      absl::string_view kind);
};

}  // namespace lumesof::braft_utils
