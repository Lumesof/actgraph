#pragma once

#include <algorithm>
#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include "absl/time/time.h"
#include <folly/coro/Baton.h>
#include <folly/coro/Mutex.h>
#include <folly/coro/Sleep.h>
#include <folly/coro/Task.h>
#include <grpcpp/grpcpp.h>

namespace lumesof::base::grpc_utils {

template <typename ResponseEnvelopeT>
struct GrpcStreamPendingEntry {
  folly::coro::Baton baton;
  absl::StatusOr<ResponseEnvelopeT> response;
  // Set, with `response`, under the session's pendingMutex_ once the request
  // has its outcome. A completed entry is never written again, so its waiting
  // caller reads `response` without the lock and without racing a write.
  bool completed = false;
};

struct GrpcMultiplexedStreamRetryPolicy {
  int maxAttempts = 3;
  absl::Duration initialBackoff = absl::Milliseconds(10);
  absl::Duration maxBackoff = absl::Milliseconds(250);
  absl::flat_hash_set<absl::StatusCode> retryableCodes = {
      absl::StatusCode::kUnavailable,
      absl::StatusCode::kDeadlineExceeded,
      absl::StatusCode::kCancelled,
  };
};

struct GrpcMultiplexedStreamSessionOptions {
  // When false, send-path retries must not implicitly reopen a closed stream.
  // Callers must perform explicit reconnect/handshake outside this helper.
  bool allowAutoReopenOnSend = true;
};

// Generic multiplexed gRPC stream session.
//
// Traits contract:
// - static std::unique_ptr<::grpc::ClientReaderWriter<RequestEnvelopeT, ResponseEnvelopeT>>
//     openStream(StubT* stub, ::grpc::ClientContext* context);
// - static std::string makeRequestId(uint64_t seq);
// - static void setRequestId(RequestEnvelopeT* envelope, absl::string_view id);
// - static absl::string_view getRequestId(const ResponseEnvelopeT& response);
// - static absl::Status statusFromGrpc(const ::grpc::Status& status,
//                                      absl::string_view context);
// - template <typename RequestT>
//   static void fillEnvelope(const RequestT& request, RequestEnvelopeT* envelope);
// - template <typename RequestT>
//   using Response = ...;
// - template <typename RequestT>
//   static absl::StatusOr<Response<RequestT>> parseEnvelope(
//       const ResponseEnvelopeT& response);

template <
    typename StubT,
    typename RequestEnvelopeT,
    typename ResponseEnvelopeT,
    typename TraitsT>
class GrpcMultiplexedStreamSession final {
 public:
  explicit GrpcMultiplexedStreamSession(
      std::shared_ptr<StubT> stub,
      GrpcMultiplexedStreamRetryPolicy retryPolicy = {},
      GrpcMultiplexedStreamSessionOptions options = {})
      : stub_(std::move(stub)),
        retryPolicy_(std::move(retryPolicy)),
        options_(std::move(options)) {}

  ~GrpcMultiplexedStreamSession() { _shutdownSync(); }

  folly::coro::Task<absl::Status> co_start() {
    if (started_.load()) {
      co_return absl::OkStatus();
    }
    absl::Status status = _openStream();
    if (!status.ok()) {
      co_return status;
    }
    started_.store(true);
    _ensureReaderThread();
    co_return absl::OkStatus();
  }

  folly::coro::Task<void> co_shutdown() {
    _shutdownSync();
    co_return;
  }

  /**
   * Cancels the call and fails every pending request with `status`, without
   * blocking: no join of the reader and no Finish(). For a caller that must
   * not wait, such as a cancellation callback bounding a handshake, which
   * runs on a timer thread other clients share. The session is spent
   * afterwards; its owner still calls co_shutdown(), which joins the reader.
   *
   * @param status Non-OK status returned to each pending caller.
   */
  void cancelCallNow(const absl::Status& status) {
    {
      // Under streamMutex_: _openStream() replaces context_ under it.
      std::lock_guard<std::mutex> lock(streamMutex_);
      if (context_) {
        context_->TryCancel();
      }
    }
    static_cast<void>(_failAllPending(status));
  }

  /**
   * Fails every request currently awaiting a response with `status` and
   * leaves the stream open.
   *
   * A request whose response the reader has already recorded keeps that
   * response, even if its caller has not resumed yet.
   *
   * Unlike co_shutdown(), the session stays usable: a request sent after this
   * call travels on the same stream. The server still finishes the cancelled
   * requests, and the reader drops those responses because no caller awaits
   * them any more. A request whose send races this call may still be
   * registered after it, so a caller that must release every waiter repeats
   * the call until its waiters have returned.
   *
   * @param status Non-OK status returned to each cancelled caller.
   */
  void cancelInFlightRequests(const absl::Status& status) {
    static_cast<void>(_failAllPending(status));
  }

  template <typename RequestT>
  folly::coro::Task<absl::StatusOr<typename TraitsT::template Response<RequestT>>>
  co_sendRequest(RequestT request, std::string requestId = "") {
    if (!started_.load()) {
      const absl::Status startStatus = co_await _co_ensureStream();
      if (!startStatus.ok()) {
        co_return startStatus;
      }
    }

    if (requestId.empty()) {
      requestId = TraitsT::makeRequestId(nextRequestId_.fetch_add(1));
    }

    auto entry = std::make_shared<GrpcStreamPendingEntry<ResponseEnvelopeT>>();
    bool inserted = false;
    {
      std::lock_guard<std::mutex> lock(pendingMutex_);
      inserted = pending_.emplace(requestId, entry).second;
    }
    if (!inserted) {
      co_return absl::AlreadyExistsError("request_id already in flight");
    }

    RequestEnvelopeT envelope;
    TraitsT::setRequestId(&envelope, requestId);
    TraitsT::template fillEnvelope<RequestT>(request, &envelope);

    const absl::Status writeStatus = co_await _co_writeEnvelope(envelope);
    if (!writeStatus.ok()) {
      {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        pending_.erase(requestId);
      }
      co_return writeStatus;
    }

    co_await entry->baton;
    const absl::StatusOr<ResponseEnvelopeT> response = entry->response;
    {
      std::lock_guard<std::mutex> lock(pendingMutex_);
      pending_.erase(requestId);
    }

    if (!response.ok()) {
      co_return response.status();
    }
    co_return TraitsT::template parseEnvelope<RequestT>(*response);
  }

 private:
  bool _isRetryable(const absl::Status& status) const {
    return retryPolicy_.retryableCodes.contains(status.code());
  }

  folly::coro::Task<absl::Status> _co_ensureStream() {
    if (shuttingDown_.load()) {
      co_return absl::CancelledError("stream session is shutting down");
    }

    const bool wasStarted = started_.load();
    if (wasStarted && _hasActiveStream()) {
      co_return absl::OkStatus();
    }
    if (wasStarted && !options_.allowAutoReopenOnSend) {
      co_return absl::UnavailableError(
          "multiplexed stream inactive; explicit reconnect required");
    }

    absl::Duration backoff = retryPolicy_.initialBackoff;
    for (int attempt = 0; attempt < retryPolicy_.maxAttempts; ++attempt) {
      if (shuttingDown_.load()) {
        co_return absl::CancelledError("stream session is shutting down");
      }
      const absl::Status status = _openStream();
      if (status.ok()) {
        started_.store(true);
        _ensureReaderThread();
        co_return absl::OkStatus();
      }
      if (!_isRetryable(status)) {
        co_return status;
      }
      co_await folly::coro::sleep(
          std::chrono::milliseconds(absl::ToInt64Milliseconds(backoff)));
      backoff = std::min(retryPolicy_.maxBackoff, backoff * 2);
    }
    co_return absl::UnavailableError("multiplexed stream retries exhausted");
  }

  folly::coro::Task<absl::Status> _co_writeEnvelope(
      const RequestEnvelopeT& envelope) {
    absl::Duration backoff = retryPolicy_.initialBackoff;
    for (int attempt = 0; attempt < retryPolicy_.maxAttempts; ++attempt) {
      const absl::Status ensureStatus = co_await _co_ensureStream();
      if (!ensureStatus.ok()) {
        co_return ensureStatus;
      }
      auto writeLock = co_await writeMutex_.co_scoped_lock();
      {
        std::lock_guard<std::mutex> lock(streamMutex_);
        if (stream_ && stream_->Write(envelope)) {
          co_return absl::OkStatus();
        }
      }
      const absl::Status writeStatus =
          absl::UnavailableError("multiplexed stream rejected write");
      static_cast<void>(_failAllPending(writeStatus));
      if (!_isRetryable(writeStatus) || attempt + 1 >= retryPolicy_.maxAttempts) {
        co_return writeStatus;
      }
      co_await folly::coro::sleep(
          std::chrono::milliseconds(absl::ToInt64Milliseconds(backoff)));
      backoff = std::min(retryPolicy_.maxBackoff, backoff * 2);
    }
    co_return absl::UnavailableError("multiplexed stream write retries exhausted");
  }

  bool _hasActiveStream() {
    std::lock_guard<std::mutex> lock(streamMutex_);
    return stream_ != nullptr;
  }

  void _readerLoop() {
    ResponseEnvelopeT response;
    while (true) {
      {
        std::lock_guard<std::mutex> lock(streamMutex_);
        if (!stream_) {
          break;
        }
      }
      if (!stream_->Read(&response)) {
        break;
      }
      const std::string requestId(TraitsT::getRequestId(response));
      if (requestId.empty()) {
        continue;
      }
      {
        std::lock_guard<std::mutex> lock(pendingMutex_);
        auto it = pending_.find(requestId);
        if (it == pending_.end() || it->second->completed) {
          continue;
        }
        it->second->response = response;
        it->second->completed = true;
        it->second->baton.post();
      }
    }

    absl::Status status = absl::UnavailableError("multiplexed stream closed");
    std::unique_ptr<::grpc::ClientReaderWriter<RequestEnvelopeT, ResponseEnvelopeT>>
        streamToFinish;
    {
      std::lock_guard<std::mutex> lock(streamMutex_);
      streamToFinish = std::move(stream_);
    }
    if (streamToFinish && context_) {
      const ::grpc::Status finishStatus = streamToFinish->Finish();
      status =
          TraitsT::statusFromGrpc(finishStatus, "multiplexed stream finished");
    }
    static_cast<void>(_failAllPending(status));
    readerRunning_.store(false);
  }

  absl::Status _openStream() {
    if (!stub_) {
      return absl::FailedPreconditionError("stub must be provided");
    }
    {
      std::lock_guard<std::mutex> lock(streamMutex_);
      context_ = std::make_unique<::grpc::ClientContext>();
      stream_ = TraitsT::openStream(stub_.get(), context_.get());
      if (!stream_) {
        return absl::UnavailableError("multiplexed stream open failed");
      }
    }
    return absl::OkStatus();
  }

  void _ensureReaderThread() {
    if (readerRunning_.exchange(true)) {
      return;
    }
    if (readerThread_.joinable()) {
      readerThread_.join();
    }
    readerThread_ = std::thread([this]() { _readerLoop(); });
  }

  // Fails every entry still awaiting its response. A completed entry keeps
  // the response the reader gave it: its caller may be reading it right now.
  absl::Status _failAllPending(const absl::Status& status) {
    {
      std::lock_guard<std::mutex> lock(pendingMutex_);
      for (auto& [requestId, entry] : pending_) {
        if (entry->completed) {
          continue;
        }
        entry->response = status;
        entry->completed = true;
        entry->baton.post();
      }
      pending_.clear();
    }
    return status;
  }

  void _shutdownSync() {
    if (shuttingDown_.exchange(true)) {
      return;
    }
    {
      // Under streamMutex_: _openStream() replaces context_ under it, and a
      // shutdown may now come from another thread than the one opening.
      std::lock_guard<std::mutex> lock(streamMutex_);
      if (context_) {
        context_->TryCancel();
      }
    }
    {
      std::lock_guard<std::mutex> lock(streamMutex_);
      if (stream_) {
        stream_->WritesDone();
      }
    }
    if (readerThread_.joinable()) {
      readerThread_.join();
    }
    static_cast<void>(
        _failAllPending(absl::CancelledError("stream session shutdown")));
    started_.store(false);
  }

  std::shared_ptr<StubT> stub_;
  GrpcMultiplexedStreamRetryPolicy retryPolicy_;
  GrpcMultiplexedStreamSessionOptions options_;
  std::unique_ptr<::grpc::ClientContext> context_;
  std::unique_ptr<::grpc::ClientReaderWriter<RequestEnvelopeT, ResponseEnvelopeT>>
      stream_;
  std::thread readerThread_;
  folly::coro::Mutex writeMutex_;
  mutable std::mutex streamMutex_;
  std::mutex pendingMutex_;
  absl::flat_hash_map<std::string,
                      std::shared_ptr<GrpcStreamPendingEntry<ResponseEnvelopeT>>>
      pending_;
  std::atomic<bool> started_{false};
  std::atomic<bool> shuttingDown_{false};
  std::atomic<bool> readerRunning_{false};
  std::atomic<uint64_t> nextRequestId_{1};
};

}  // namespace lumesof::base::grpc_utils
