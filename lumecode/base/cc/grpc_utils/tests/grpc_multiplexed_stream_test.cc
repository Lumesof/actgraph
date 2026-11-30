#include "lumecode/base/cc/grpc_utils/grpc_multiplexed_stream.h"

#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <deque>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <utility>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/synchronization/notification.h"
#include <folly/Executor.h>
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Task.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>
#include <unistd.h>

#include "lumecode/base/cc/grpc_utils/tests/grpc_multiplexed_stream_test.grpc.pb.h"

namespace lumesof::base::grpc_utils {
namespace {

using ::lumesof::base::grpc_utils::test::EchoEnvelope;
using ::lumesof::base::grpc_utils::test::EchoStream;

// Hang guard for waits on the real server and reader thread; a passing run
// never comes close.
constexpr auto kHangGuard = std::chrono::seconds(30);

struct EchoTraits {
  template <typename RequestT>
  using Response = EchoEnvelope;

  static std::unique_ptr<::grpc::ClientReaderWriter<EchoEnvelope, EchoEnvelope>>
  openStream(EchoStream::Stub* stub, ::grpc::ClientContext* context) {
    return stub->Stream(context);
  }

  static std::string makeRequestId(const uint64_t seq) {
    return absl::StrCat("request-", seq);
  }

  static void setRequestId(EchoEnvelope* envelope, const absl::string_view id) {
    envelope->set_request_id(std::string(id));
  }

  static absl::string_view getRequestId(const EchoEnvelope& response) {
    return response.request_id();
  }

  static absl::Status statusFromGrpc(
      const ::grpc::Status& status,
      const absl::string_view context) {
    if (status.ok()) {
      return absl::OkStatus();
    }
    return absl::Status(
        static_cast<absl::StatusCode>(status.error_code()),
        absl::StrCat(context, ": ", status.error_message()));
  }

  template <typename RequestT>
  static void fillEnvelope(const RequestT& request, EchoEnvelope* envelope) {
    envelope->set_payload(request.payload());
  }

  template <typename RequestT>
  static absl::StatusOr<EchoEnvelope> parseEnvelope(const EchoEnvelope& response) {
    return response;
  }
};

using EchoSession =
    GrpcMultiplexedStreamSession<EchoStream::Stub, EchoEnvelope, EchoEnvelope, EchoTraits>;

// Echoes every envelope back on the stream, but only once the test releases
// it, so a test decides when each response reaches the client's reader.
//
// Thread safety: thread-safe; Stream() runs on a gRPC server thread.
class GatedEchoService final : public EchoStream::Service {
 public:
  ::grpc::Status Stream(
      ::grpc::ServerContext* context,
      ::grpc::ServerReaderWriter<EchoEnvelope, EchoEnvelope>* stream) override {
    EchoEnvelope envelope;
    while (stream->Read(&envelope)) {
      requestReceived_.Notify();
      while (!responseReleased_.WaitForNotificationWithTimeout(
          absl::Milliseconds(100))) {
        if (context->IsCancelled()) {
          return ::grpc::Status::CANCELLED;
        }
      }
      if (!stream->Write(envelope)) {
        break;
      }
    }
    return ::grpc::Status::OK;
  }

  bool waitForRequest() {
    return requestReceived_.WaitForNotificationWithTimeout(
        absl::FromChrono(kHangGuard));
  }

  void releaseResponse() {
    if (!responseReleased_.HasBeenNotified()) {
      responseReleased_.Notify();
    }
  }

 private:
  absl::Notification requestReceived_;
  absl::Notification responseReleased_;
};

// Runs scheduled work only when the test asks, so the test decides when a
// coroutine woken by the session's reader thread resumes.
//
// Thread safety: thread-safe; add() is called from any thread.
class StepExecutor final : public folly::Executor {
 public:
  void add(folly::Func func) override {
    std::lock_guard<std::mutex> lock(mutex_);
    queue_.push_back(std::move(func));
    workAdded_.notify_all();
  }

  // Waits until work is queued; false if none arrives within the hang guard.
  bool waitForWork() {
    std::unique_lock<std::mutex> lock(mutex_);
    return workAdded_.wait_for(lock, kHangGuard, [this]() { return !queue_.empty(); });
  }

  // Runs all queued work, including work queued while it runs.
  void drain() {
    while (true) {
      folly::Func func;
      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (queue_.empty()) {
          return;
        }
        func = std::move(queue_.front());
        queue_.pop_front();
      }
      func();
    }
  }

 private:
  std::mutex mutex_;
  std::condition_variable workAdded_;
  std::deque<folly::Func> queue_;
};

class GrpcMultiplexedStreamTest : public ::testing::Test {
 protected:
  void SetUp() override {
    // The system temp directory, not the test's own: a UDS path is limited to
    // 107 characters.
    socketPath_ = std::filesystem::temp_directory_path() /
        absl::StrCat("grpc_multiplexed_stream_", ::getpid(), ".sock");
    std::filesystem::remove(socketPath_);
    const std::string target = absl::StrCat("unix://", socketPath_.string());
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(target, ::grpc::InsecureServerCredentials());
    builder.RegisterService(&service_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr) << "server failed to listen on " << target;
    std::shared_ptr<EchoStream::Stub> stub = EchoStream::NewStub(
        ::grpc::CreateChannel(target, ::grpc::InsecureChannelCredentials()));
    session_ = std::make_unique<EchoSession>(std::move(stub));
    ASSERT_TRUE(folly::coro::blockingWait(session_->co_start()).ok());
  }

  void TearDown() override {
    service_.releaseResponse();
    session_.reset();
    if (server_ != nullptr) {
      server_->Shutdown();
      server_->Wait();
    }
    std::filesystem::remove(socketPath_);
  }

  // Starts one request on the step executor and runs it until the server has
  // it, leaving the caller suspended on its response.
  folly::SemiFuture<absl::StatusOr<EchoEnvelope>> _sendHeldRequest(
      const std::string& payload) {
    EchoEnvelope request;
    request.set_payload(payload);
    folly::SemiFuture<absl::StatusOr<EchoEnvelope>> result =
        session_->co_sendRequest(request)
            .scheduleOn(folly::getKeepAliveToken(executor_))
            .start();
    executor_.drain();
    EXPECT_TRUE(service_.waitForRequest()) << "the server never got the request";
    executor_.drain();
    EXPECT_FALSE(result.isReady()) << "the caller finished before its response";
    return result;
  }

  // Resumes the caller and returns its result.
  absl::StatusOr<EchoEnvelope> _finish(
      folly::SemiFuture<absl::StatusOr<EchoEnvelope>> result) {
    executor_.drain();
    EXPECT_TRUE(result.isReady()) << "the caller did not finish once resumed";
    if (!result.isReady()) {
      return absl::InternalError("caller did not finish");
    }
    return std::move(result).get();
  }

  std::filesystem::path socketPath_;
  GatedEchoService service_;
  std::unique_ptr<::grpc::Server> server_;
  std::unique_ptr<EchoSession> session_;
  StepExecutor executor_;
};

// The reader has recorded a response and woken the caller, but the caller has
// not resumed yet when the requests in flight are cancelled. The caller must
// get the response it was answered with, not CANCELLED.
TEST_F(
    GrpcMultiplexedStreamTest,
    test_cancelAfterTheResponseArrivedKeepsTheResponse) {
  folly::SemiFuture<absl::StatusOr<EchoEnvelope>> result =
      _sendHeldRequest("answered");

  service_.releaseResponse();
  // The reader's wake-up of the caller is the step executor's next work item;
  // until the test runs it, the caller has not resumed.
  ASSERT_TRUE(executor_.waitForWork()) << "the reader never woke the caller";
  session_->cancelInFlightRequests(absl::CancelledError("test cancel"));

  const absl::StatusOr<EchoEnvelope> response = _finish(std::move(result));
  ASSERT_TRUE(response.ok()) << response.status();
  EXPECT_EQ(response->payload(), "answered");
}

// A request still awaiting its response is released with the cancel status.
TEST_F(
    GrpcMultiplexedStreamTest,
    test_cancelFailsARequestStillAwaitingItsResponse) {
  folly::SemiFuture<absl::StatusOr<EchoEnvelope>> result =
      _sendHeldRequest("unanswered");

  session_->cancelInFlightRequests(absl::CancelledError("test cancel"));
  ASSERT_TRUE(executor_.waitForWork()) << "the cancel never woke the caller";

  const absl::StatusOr<EchoEnvelope> response = _finish(std::move(result));
  EXPECT_EQ(response.status().code(), absl::StatusCode::kCancelled)
      << response.status();
}

}  // namespace
}  // namespace lumesof::base::grpc_utils
