#pragma once

#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"

#include "lumecode/base/cc/braft_utils/file_syncer.h"

namespace lumesof::braft_utils {

/**
 * Ordered, thread-safe event log shared by a RecordingFileSyncer and whatever
 * else a test wants ordered against its syncs (for example a braft closure).
 *
 * Thread safety: thread-safe.
 */
class SyncEventLog {
 public:
  /** Appends `event` after every event already recorded. */
  void append(std::string event) {
    std::lock_guard<std::mutex> lock(mutex_);
    events_.push_back(std::move(event));
  }

  /** Returns a copy of every event recorded so far, in order. */
  std::vector<std::string> events() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return events_;
  }

  /** Forgets every recorded event. */
  void clear() {
    std::lock_guard<std::mutex> lock(mutex_);
    events_.clear();
  }

 private:
  mutable std::mutex mutex_;
  std::vector<std::string> events_;
};

/**
 * Test FileSyncer that records each call as `syncFile:<path>` or
 * `syncDirectory:<path>` in a SyncEventLog and can be told to fail either
 * kind of call. It performs no fsync.
 *
 * Lifecycle: the log must outlive the syncer.
 *
 * Thread safety: thread-safe; configure failures and the file hook before the
 * syncer is used concurrently.
 */
class RecordingFileSyncer final : public FileSyncer {
 public:
  explicit RecordingFileSyncer(SyncEventLog* log) : log_(log) {}

  /** From FileSyncer interface. */
  absl::Status syncFile(const absl::string_view path) override {
    log_->append(absl::StrCat("syncFile:", path));
    if (onSyncFile_) {
      onSyncFile_(path);
    }
    if (failSyncFile_.load()) {
      return absl::InternalError(
          absl::StrCat("injected syncFile failure for '", path, "'"));
    }
    return absl::OkStatus();
  }

  /** From FileSyncer interface. */
  absl::Status syncDirectory(const absl::string_view path) override {
    log_->append(absl::StrCat("syncDirectory:", path));
    if (failSyncDirectory_.load()) {
      return absl::InternalError(
          absl::StrCat("injected syncDirectory failure for '", path, "'"));
    }
    return absl::OkStatus();
  }

  /** Makes every later syncFile call fail with InternalError. */
  void setFailSyncFile(const bool fail) {
    failSyncFile_.store(fail);
  }

  /** Makes every later syncDirectory call fail with InternalError. */
  void setFailSyncDirectory(const bool fail) {
    failSyncDirectory_.store(fail);
  }

  /** Runs `hook` with the path inside every later syncFile call. */
  void setOnSyncFile(std::function<void(absl::string_view)> hook) {
    onSyncFile_ = std::move(hook);
  }

 private:
  SyncEventLog* log_ = nullptr;
  std::atomic<bool> failSyncFile_{false};
  std::atomic<bool> failSyncDirectory_{false};
  std::function<void(absl::string_view)> onSyncFile_;
};

}  // namespace lumesof::braft_utils
