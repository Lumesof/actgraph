#pragma once

#include <signal.h>

#include <atomic>
#include <functional>
#include <thread>
#include <vector>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Installs deterministic termination-signal handling for the sidecar process.
 *
 * Lifecycle role:
 * - Constructed once by the binary entrypoint after the runtime exists and
 *   before the runtime blocks waiting for shutdown.
 * - The installed signal handler does nothing but write one byte to a
 *   self-pipe, which is async-signal-safe. A dedicated watcher thread reads
 *   that byte and invokes the caller's shutdown callback from ordinary thread
 *   context, so the ordered shutdown sequence runs with no restriction on
 *   what it may call.
 * - shutdown() is idempotent and is also called by the destructor; it
 *   restores the previous handlers and joins the watcher thread.
 *
 * Signal handling is process-global, so at most one instance may be installed
 * at a time. install() throws SidecarError if another instance is already
 * installed.
 *
 * Thread safety:
 * - install() and shutdown() must be called from one control thread.
 * - lastSignalNumber() is safe to call concurrently.
 */
class SidecarTerminationSignal final {
 public:
  /**
   * Callback invoked once per delivered termination signal, from the watcher
   * thread. Must be safe to call more than once.
   */
  using TerminationCallback = std::function<void(int signalNumber)>;

  SidecarTerminationSignal();
  ~SidecarTerminationSignal();

  SidecarTerminationSignal(const SidecarTerminationSignal&) = delete;
  SidecarTerminationSignal& operator=(const SidecarTerminationSignal&) = delete;
  SidecarTerminationSignal(SidecarTerminationSignal&&) = delete;
  SidecarTerminationSignal& operator=(SidecarTerminationSignal&&) = delete;

  /**
   * Installs handlers for the given signals and starts the watcher thread.
   *
   * @param signalNumbers signals to handle; must not be empty.
   * @param callback invoked once per delivered signal from the watcher
   *     thread; must not be empty.
   * @throws SidecarError when another instance is already installed, when the
   *     arguments are empty, or when pipe()/sigaction() fails.
   */
  void install(std::vector<int> signalNumbers, TerminationCallback callback);

  /**
   * Restores the previous signal handlers, wakes and joins the watcher
   * thread, and closes the self-pipe. Idempotent.
   */
  void shutdown();

  /**
   * Returns the number of the most recently delivered handled signal, or zero
   * when no handled signal has been delivered.
   */
  int lastSignalNumber() const;

 private:
  void _runWatcherLoop();
  void _closePipe();

  std::vector<int> signalNumbers_;
  std::vector<struct sigaction> previousActions_;
  TerminationCallback callback_;
  std::thread watcherThread_;
  bool installed_ = false;
  int readFd_ = -1;
  int writeFd_ = -1;
  std::atomic<int> lastSignalNumber_{0};
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
