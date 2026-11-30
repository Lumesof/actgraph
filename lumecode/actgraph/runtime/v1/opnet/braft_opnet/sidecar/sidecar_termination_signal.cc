#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_termination_signal.h"

#include <fcntl.h>
#include <signal.h>
#include <unistd.h>

#include <atomic>
#include <cerrno>
#include <cstddef>
#include <cstring>
#include <exception>
#include <functional>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"

#include "lumecode/base/cc/logging/log_macros.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_error.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

// Sentinel byte written by shutdown() to wake the watcher thread. Zero is
// never a valid signal number, so it cannot collide with a delivered signal.
constexpr unsigned char kWatcherWakeSentinel = 0;

// Signal handling is process-global, so the write end of the self-pipe must be
// reachable from a plain function with no context. -1 means "not installed".
std::atomic<int> gSignalPipeWriteFd{-1};

extern "C" void sidecarTerminationSignalHandler(const int signalNumber) {
  const int writeFd = gSignalPipeWriteFd.load(std::memory_order_acquire);
  if (writeFd < 0) {
    return;
  }
  const unsigned char encoded = static_cast<unsigned char>(signalNumber);
  // write() is async-signal-safe; nothing else in this handler is allowed.
  const ssize_t written = write(writeFd, &encoded, 1);
  static_cast<void>(written);
}

}  // namespace

SidecarTerminationSignal::SidecarTerminationSignal() = default;

SidecarTerminationSignal::~SidecarTerminationSignal() { shutdown(); }

void SidecarTerminationSignal::install(
    std::vector<int> signalNumbers,
    TerminationCallback callback) {
  if (installed_) {
    throw SidecarError("sidecar termination signal handler already installed");
  }
  if (signalNumbers.empty()) {
    throw SidecarError(
        "sidecar termination signal handler requires at least one signal");
  }
  if (!callback) {
    throw SidecarError(
        "sidecar termination signal handler requires a callback");
  }
  if (gSignalPipeWriteFd.load(std::memory_order_acquire) >= 0) {
    throw SidecarError(
        "another sidecar termination signal handler is already installed for "
        "this process");
  }

  int pipeFds[2] = {-1, -1};
  // O_CLOEXEC so the self-pipe can never leak into a child across a future
  // fork/exec; the sidecar has none today, but a leaked write end would keep
  // the watcher's read end alive forever.
  if (pipe2(pipeFds, O_CLOEXEC) != 0) {
    const int pipeErrno = errno;
    throw SidecarError(
        absl::StrCat(
            "failed creating sidecar termination signal pipe errno=",
            pipeErrno,
            " message=",
            std::strerror(pipeErrno)));
  }
  readFd_ = pipeFds[0];
  writeFd_ = pipeFds[1];

  signalNumbers_ = std::move(signalNumbers);
  callback_ = std::move(callback);
  previousActions_.clear();
  previousActions_.resize(signalNumbers_.size());

  gSignalPipeWriteFd.store(writeFd_, std::memory_order_release);

  struct sigaction action {};
  action.sa_handler = &sidecarTerminationSignalHandler;
  sigemptyset(&action.sa_mask);
  action.sa_flags = SA_RESTART;
  for (size_t index = 0; index < signalNumbers_.size(); ++index) {
    if (sigaction(
            signalNumbers_[index], &action, &previousActions_[index]) != 0) {
      const int sigactionErrno = errno;
      const int failedSignalNumber = signalNumbers_[index];
      // Roll back the handlers already installed. Leaving them in place while
      // the self-pipe is closed would give those signals a handler that
      // silently returns, swallowing them instead of terminating.
      for (size_t installed = 0; installed < index; ++installed) {
        if (sigaction(
                signalNumbers_[installed],
                &previousActions_[installed],
                nullptr) != 0) {
          const int rollbackErrno = errno;
          ABSL_LOG(ERROR)
              << "failed rolling back signal handler after partial install"
              << " signal=" << signalNumbers_[installed]
              << " errno=" << rollbackErrno
              << " message=" << std::strerror(rollbackErrno);
        }
      }
      gSignalPipeWriteFd.store(-1, std::memory_order_release);
      _closePipe();
      signalNumbers_.clear();
      previousActions_.clear();
      callback_ = nullptr;
      throw SidecarError(
          absl::StrCat(
              "failed installing sidecar termination signal handler signal=",
              failedSignalNumber,
              " errno=",
              sigactionErrno,
              " message=",
              std::strerror(sigactionErrno)));
    }
  }

  installed_ = true;
  watcherThread_ = std::thread([this]() { _runWatcherLoop(); });
  ABSL_LOG(INFO) << "sidecar termination signal handler installed signal_count="
                 << signalNumbers_.size();
}

void SidecarTerminationSignal::shutdown() {
  if (!installed_) {
    return;
  }
  installed_ = false;

  for (size_t index = 0; index < signalNumbers_.size(); ++index) {
    if (sigaction(signalNumbers_[index], &previousActions_[index], nullptr) !=
        0) {
      const int sigactionErrno = errno;
      ABSL_LOG(WARNING)
          << "failed restoring previous signal handler signal="
          << signalNumbers_[index] << " errno=" << sigactionErrno
          << " message=" << std::strerror(sigactionErrno);
    }
  }

  gSignalPipeWriteFd.store(-1, std::memory_order_release);
  if (writeFd_ >= 0) {
    const ssize_t written = write(writeFd_, &kWatcherWakeSentinel, 1);
    static_cast<void>(written);
  }
  if (watcherThread_.joinable()) {
    watcherThread_.join();
  }
  _closePipe();
  signalNumbers_.clear();
  previousActions_.clear();
  callback_ = nullptr;
  ABSL_LOG(INFO) << "sidecar termination signal handler shut down last_signal="
                 << lastSignalNumber_.load();
}

int SidecarTerminationSignal::lastSignalNumber() const {
  return lastSignalNumber_.load();
}

void SidecarTerminationSignal::_runWatcherLoop() {
  while (true) {
    unsigned char encoded = kWatcherWakeSentinel;
    const ssize_t readCount = read(readFd_, &encoded, 1);
    if (readCount < 0) {
      if (errno == EINTR) {
        continue;
      }
      const int readErrno = errno;
      ABSL_LOG(ERROR) << "sidecar termination signal watcher read failed errno="
                      << readErrno << " message=" << std::strerror(readErrno);
      return;
    }
    if (readCount == 0) {
      LOG_DEBUG(1) << "sidecar termination signal pipe closed by writer";
      return;
    }
    if (encoded == kWatcherWakeSentinel) {
      LOG_DEBUG(2) << "sidecar termination signal watcher woken for shutdown";
      return;
    }

    const int signalNumber = static_cast<int>(encoded);
    lastSignalNumber_.store(signalNumber);
    ABSL_LOG(INFO) << "sidecar received termination signal signal="
                   << signalNumber << "; starting ordered shutdown";
    try {
      callback_(signalNumber);
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "sidecar termination callback threw signal="
                      << signalNumber << " error=" << ex.what();
    } catch (...) {
      ABSL_LOG(ERROR)
          << "sidecar termination callback threw non-std exception signal="
          << signalNumber;
    }
  }
}

void SidecarTerminationSignal::_closePipe() {
  if (readFd_ >= 0) {
    static_cast<void>(close(readFd_));
    readFd_ = -1;
  }
  if (writeFd_ >= 0) {
    static_cast<void>(close(writeFd_));
    writeFd_ = -1;
  }
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
