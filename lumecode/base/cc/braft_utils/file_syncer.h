#pragma once

#include "absl/status/status.h"
#include "absl/strings/string_view.h"

namespace lumesof::braft_utils {

/**
 * Seam for flushing a file or a directory's entries to stable storage.
 *
 * The braft adapter fsyncs each snapshot file and its directory through this
 * interface, and BraftNode::syncLogTail fsyncs the raft log and metadata
 * directories through it. Production code uses PosixFileSyncer; tests inject a
 * recorder to observe the order of syncs.
 *
 * Lifecycle: callers hold a non-owning pointer, and the syncer must outlive
 * every object it is passed to.
 *
 * Thread safety: implementations must be safe to call concurrently.
 */
class FileSyncer {
 public:
  virtual ~FileSyncer() = default;

  /**
   * Flushes the data and metadata of the file at `path` to stable storage.
   *
   * Returns OK once the flush has completed, or an error naming `path` when
   * the file cannot be opened, flushed or closed.
   */
  virtual absl::Status syncFile(absl::string_view path) = 0;

  /**
   * Flushes the entries of the directory at `path` (file creations, renames
   * and removals) to stable storage.
   *
   * Returns OK once the flush has completed, or an error naming `path` when
   * the directory cannot be opened, flushed or closed.
   */
  virtual absl::Status syncDirectory(absl::string_view path) = 0;
};

}  // namespace lumesof::braft_utils
