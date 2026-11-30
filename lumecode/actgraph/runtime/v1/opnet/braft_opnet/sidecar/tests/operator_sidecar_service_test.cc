#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/operator_sidecar_service.h"

#include <algorithm>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include <google/protobuf/any.pb.h>
#include <google/rpc/code.pb.h>
#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/operator/operator.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/operator/operator.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

class FakeDataplaneHandler final : public IOperatorDataplaneHandler {
 public:
  void handleOperatorStreamEstablished() override {
    streamEstablishedCount_.fetch_add(1);
  }

  absl::Status handlePublish(const DeliverRequest& request) override {
    std::lock_guard<std::mutex> lock(mutex_);
    published_.push_back(request);
    if (!nextPublishStatus_.ok()) {
      const absl::Status status = nextPublishStatus_;
      nextPublishStatus_ = absl::OkStatus();
      return status;
    }
    return absl::OkStatus();
  }

  absl::Status completeAckLocally(const AckRequest& request) override {
    std::lock_guard<std::mutex> lock(mutex_);
    locallyCompleted_.push_back(request);
    hasInFlightDelivery_ = false;
    if (!nextLocalAckStatus_.ok()) {
      const absl::Status status = nextLocalAckStatus_;
      nextLocalAckStatus_ = absl::OkStatus();
      return status;
    }
    return absl::OkStatus();
  }

  absl::Status forwardAckToSubstrate(const AckRequest& request) override {
    std::unique_lock<std::mutex> lock(mutex_);
    if (blockForwardAcks_) {
      forwardAckCv_.wait(lock, [&]() { return !blockForwardAcks_; });
    }
    forwardedAcks_.push_back(request);
    if (!nextForwardAckStatus_.ok()) {
      const absl::Status status = nextForwardAckStatus_;
      nextForwardAckStatus_ = absl::OkStatus();
      return status;
    }
    return absl::OkStatus();
  }

  void abandonAckForward(const AckRequest&) override {}

  std::vector<DeliverRequest> drainDeliveries() override {
    std::lock_guard<std::mutex> lock(mutex_);
    std::vector<DeliverRequest> drained;
    if (hasInFlightDelivery_ || deliveries_.empty()) {
      return drained;
    }
    do {
      drained.push_back(std::move(deliveries_.front()));
      deliveries_.pop_front();
    } while (drainAllAtOnce_ && !deliveries_.empty());
    hasInFlightDelivery_ = true;
    return drained;
  }

  absl::Status discardDelivery(const DeliverRequest& request) override {
    std::lock_guard<std::mutex> lock(mutex_);
    discarded_.push_back(request);
    hasInFlightDelivery_ = false;
    return absl::OkStatus();
  }

  void handleAckStreamEstablished() override {
    ackStreamEstablishedCount_.fetch_add(1);
  }

  bool handleAckStreamClosed() override {
    // The close is reported before the reset that nacks what it had.
    closedBeforeResetCount_.fetch_add(resetCount_.load() == closedCount_.load() ? 1 : 0);
    closedCount_.fetch_add(1);
    return closeIsLastAckStream_.load();
  }

  // Whether drainDeliveries() hands out everything queued in one batch.
  void setDrainAllAtOnce(const bool all) {
    std::lock_guard<std::mutex> lock(mutex_);
    drainAllAtOnce_ = all;
  }

  // What handleAckStreamClosed() answers: whether the closed stream was the
  // last one open.
  void setCloseIsLastAckStream(const bool last) {
    closeIsLastAckStream_.store(last);
  }

  absl::Status handleAckStreamReset() override {
    resetCount_.fetch_add(1);
    return absl::OkStatus();
  }

  void releaseAbandonedDelivery(const DeliverRequest& delivery) override {
    std::lock_guard<std::mutex> lock(mutex_);
    releasedAbandoned_.push_back(delivery);
    hasInFlightDelivery_ = false;
  }

  std::vector<DeliverRequest> releasedAbandoned() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return releasedAbandoned_;
  }

  absl::StatusOr<KvResponse> handleKv(const KvRequest&) override {
    return absl::UnimplementedError("not used by this test");
  }

  // An await polls the cancel check, as the sidecar runtime does between
  // slices, and answers ready=false once it reports true or after
  // kFakeAwaitPollBound.
  absl::StatusOr<state_machine::MultiQueuePromiseResult> handlePromise(
      const PromiseRequest& request,
      const std::function<bool()>& callerCancelled) override {
    if (!request.has_await_future()) {
      return absl::UnimplementedError("not used by this test");
    }
    {
      std::lock_guard<std::mutex> lock(mutex_);
      awaitStarted_ = true;
    }
    promiseCv_.notify_all();
    const auto pollEnd = std::chrono::steady_clock::now() + kFakeAwaitPollBound;
    bool sawCancel = false;
    while (std::chrono::steady_clock::now() < pollEnd) {
      if (callerCancelled()) {
        sawCancel = true;
        break;
      }
      std::this_thread::sleep_for(kFakeAwaitPollInterval);
    }
    {
      std::lock_guard<std::mutex> lock(mutex_);
      awaitSawCancel_ = sawCancel;
      awaitReturnedAt_ = std::chrono::steady_clock::now();
      awaitReturned_ = true;
    }
    promiseCv_.notify_all();
    state_machine::MultiQueuePromiseResult result;
    result.set_root_id(request.await_future().root_id());
    result.set_ready(false);
    return result;
  }

  bool waitForAwaitStarted(const std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return promiseCv_.wait_for(lock, timeout, [&]() { return awaitStarted_; });
  }

  bool waitForAwaitReturned(const std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return promiseCv_.wait_for(lock, timeout, [&]() { return awaitReturned_; });
  }

  bool awaitSawCancel() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return awaitSawCancel_;
  }

  std::chrono::steady_clock::time_point awaitReturnedAt() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return awaitReturnedAt_;
  }

  void enqueueDelivery(const DeliverRequest& delivery) {
    std::lock_guard<std::mutex> lock(mutex_);
    deliveries_.push_back(delivery);
  }

  std::vector<DeliverRequest> published() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return published_;
  }

  std::vector<AckRequest> locallyCompletedAcks() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return locallyCompleted_;
  }

  std::vector<DeliverRequest> discarded() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return discarded_;
  }

  bool hasInFlightDelivery() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return hasInFlightDelivery_;
  }

  std::vector<AckRequest> forwardedAcks() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return forwardedAcks_;
  }

  int ackStreamEstablishedCount() const {
    return ackStreamEstablishedCount_.load();
  }

  int closedCount() const {
    return closedCount_.load();
  }

  int closedBeforeResetCount() const {
    return closedBeforeResetCount_.load();
  }

  int resetCount() const {
    return resetCount_.load();
  }

  int streamEstablishedCount() const {
    return streamEstablishedCount_.load();
  }

  void setNextLocalAckStatus(const absl::Status status) {
    std::lock_guard<std::mutex> lock(mutex_);
    nextLocalAckStatus_ = status;
  }

  void setNextPublishStatus(const absl::Status status) {
    std::lock_guard<std::mutex> lock(mutex_);
    nextPublishStatus_ = status;
  }

  void setNextForwardAckStatus(const absl::Status status) {
    std::lock_guard<std::mutex> lock(mutex_);
    nextForwardAckStatus_ = status;
  }

  void setBlockForwardAcks(const bool block) {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      blockForwardAcks_ = block;
    }
    if (!block) {
      forwardAckCv_.notify_all();
    }
  }

 private:
  static constexpr std::chrono::milliseconds kFakeAwaitPollBound{5000};
  static constexpr std::chrono::milliseconds kFakeAwaitPollInterval{10};

  mutable std::mutex mutex_;
  std::condition_variable forwardAckCv_;
  std::condition_variable promiseCv_;
  bool awaitStarted_ = false;
  bool awaitReturned_ = false;
  bool awaitSawCancel_ = false;
  std::chrono::steady_clock::time_point awaitReturnedAt_;
  std::deque<DeliverRequest> deliveries_;
  std::vector<DeliverRequest> published_;
  std::vector<AckRequest> locallyCompleted_;
  std::vector<AckRequest> forwardedAcks_;
  std::vector<DeliverRequest> discarded_;
  absl::Status nextLocalAckStatus_ = absl::OkStatus();
  absl::Status nextPublishStatus_ = absl::OkStatus();
  absl::Status nextForwardAckStatus_ = absl::OkStatus();
  bool blockForwardAcks_ = false;
  bool hasInFlightDelivery_ = false;
  std::atomic<int> resetCount_{0};
  std::atomic<int> ackStreamEstablishedCount_{0};
  std::atomic<int> closedCount_{0};
  std::atomic<int> closedBeforeResetCount_{0};
  std::atomic<bool> closeIsLastAckStream_{true};
  std::vector<DeliverRequest> releasedAbandoned_;
  bool drainAllAtOnce_ = false;
  std::atomic<int> streamEstablishedCount_{0};
};

class OperatorSidecarServiceTest : public ::testing::Test {
 protected:
  void SetUp() override {
    service_ = std::make_unique<OperatorSidecarGrpcService>(&handler_);

    ::grpc::ServerBuilder builder;
    if (_maxSendMessageBytes() > 0) {
      builder.SetMaxSendMessageSize(_maxSendMessageBytes());
    }
    builder.RegisterService(service_.get());
    builder.AddListeningPort(
        "127.0.0.1:0",
        ::grpc::InsecureServerCredentials(),
        &port_);
    server_ = builder.BuildAndStart();
    ASSERT_NE(server_, nullptr);

    channel_ = ::grpc::CreateChannel(
        absl::StrCat("127.0.0.1:", port_),
        ::grpc::InsecureChannelCredentials());
    stub_ = OperatorSidecar::NewStub(channel_);
  }

  void TearDown() override {
    if (server_ != nullptr) {
      server_->Shutdown();
    }
  }

  // The server's send limit; 0 keeps gRPC's default.
  virtual int _maxSendMessageBytes() const { return 0; }

  static DeliverRequest makeValidDeliverRequest() {
    DeliverRequest request;
    request.set_port("input");
    request.set_message_id("11111111-1111-4111-8111-111111111111");
    request.mutable_payload()->set_type_url("type.googleapis.com/example.Message");
    request.mutable_payload()->set_value("payload-bytes");
    return request;
  }

  static AckRequest makeValidAckRequest() {
    AckRequest request;
    request.set_port("input");
    request.set_message_id("22222222-2222-4222-8222-222222222222");
    request.mutable_error()->set_code(google::rpc::Code::OK);
    return request;
  }

  FakeDataplaneHandler handler_;
  std::unique_ptr<OperatorSidecarGrpcService> service_;
  std::unique_ptr<::grpc::Server> server_;
  std::shared_ptr<::grpc::Channel> channel_;
  std::unique_ptr<OperatorSidecar::Stub> stub_;
  int port_ = 0;
};

TEST_F(OperatorSidecarServiceTest, publishRejectsInvalidMessageId) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<DeliverRequest, PublishResponse>>
      stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest request = makeValidDeliverRequest();
  request.set_message_id("not-a-uuid");

  ASSERT_TRUE(stream->Write(request));

  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::INVALID_ARGUMENT);
  EXPECT_EQ(response.message_id(), "not-a-uuid");

  stream->WritesDone();
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok());
  EXPECT_TRUE(handler_.published().empty());
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

TEST_F(OperatorSidecarServiceTest, publishClassifiesAcceptedDisposition) {
  ::grpc::ClientContext context;
  auto stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);
  ASSERT_TRUE(stream->Write(makeValidDeliverRequest()));

  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::OK);
  EXPECT_EQ(response.disposition(), PUBLISH_DISPOSITION_ACCEPTED);

  stream->WritesDone();
  EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(OperatorSidecarServiceTest, publishClassifiesDuplicateDisposition) {
  handler_.setNextPublishStatus(absl::AlreadyExistsError("duplicate"));
  ::grpc::ClientContext context;
  auto stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);
  ASSERT_TRUE(stream->Write(makeValidDeliverRequest()));

  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::ALREADY_EXISTS);
  EXPECT_EQ(response.disposition(), PUBLISH_DISPOSITION_DUPLICATE);

  stream->WritesDone();
  EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(OperatorSidecarServiceTest, publishClassifiesObsoleteDisposition) {
  handler_.setNextPublishStatus(absl::DeadlineExceededError("ticket expired"));
  ::grpc::ClientContext context;
  auto stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);
  ASSERT_TRUE(stream->Write(makeValidDeliverRequest()));

  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::DEADLINE_EXCEEDED);
  EXPECT_EQ(response.disposition(), PUBLISH_DISPOSITION_OBSOLETE);

  stream->WritesDone();
  EXPECT_TRUE(stream->Finish().ok());
}

TEST_F(OperatorSidecarServiceTest, publishAcceptsScatterPayloadEnvelope) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<DeliverRequest, PublishResponse>>
      stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest request;
  request.set_port("scatter_out");
  request.set_message_id("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa");
  ScatterSubportPayload* left = request.mutable_scatter_payload()->add_subport_payloads();
  left->set_subport_name("left");
  left->mutable_payload()->set_type_url("type.googleapis.com/example.Left");
  left->mutable_payload()->set_value("left-bytes");
  ScatterSubportPayload* right = request.mutable_scatter_payload()->add_subport_payloads();
  right->set_subport_name("right");
  right->mutable_payload()->set_type_url("type.googleapis.com/example.Right");
  right->mutable_payload()->set_value("right-bytes");
  request.mutable_scatter_payload()->set_timeout_millis_override(5000);

  ASSERT_TRUE(stream->Write(request));
  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::OK);
  EXPECT_EQ(response.message_id(), request.message_id());

  stream->WritesDone();
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();

  const std::vector<DeliverRequest> published = handler_.published();
  ASSERT_EQ(published.size(), 1);
  EXPECT_TRUE(published[0].has_scatter_payload());
  EXPECT_EQ(published[0].scatter_payload().subport_payloads_size(), 2);
  EXPECT_EQ(published[0].scatter_payload().timeout_millis_override(), 5000);
}

TEST_F(OperatorSidecarServiceTest, publishRejectsScatterPayloadWithEmptySubportName) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<DeliverRequest, PublishResponse>>
      stream = stub_->Publish(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest request;
  request.set_port("scatter_out");
  request.set_message_id("dddddddd-dddd-4ddd-8ddd-dddddddddddd");
  ScatterSubportPayload* subport = request.mutable_scatter_payload()->add_subport_payloads();
  subport->set_subport_name("");
  subport->mutable_payload()->set_type_url("type.googleapis.com/example.Left");
  subport->mutable_payload()->set_value("left-bytes");

  ASSERT_TRUE(stream->Write(request));
  PublishResponse response;
  ASSERT_TRUE(stream->Read(&response));
  EXPECT_EQ(response.error().code(), google::rpc::Code::INVALID_ARGUMENT);

  stream->WritesDone();
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  EXPECT_TRUE(handler_.published().empty());
}

TEST_F(OperatorSidecarServiceTest, ackStreamResetIsInvokedOnClientClose) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  stream->WritesDone();

  DeliverRequest response;
  while (stream->Read(&response)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  EXPECT_EQ(handler_.resetCount(), 1);
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
  // Sidecar design §8.4: the runtime learns the stream opened and closed,
  // the close before the reset.
  EXPECT_EQ(handler_.ackStreamEstablishedCount(), 1);
  EXPECT_EQ(handler_.closedCount(), 1);
  EXPECT_EQ(handler_.closedBeforeResetCount(), 1);
}

// Sidecar design §8.4: a stream that closes while another Ack stream is open
// runs no reset (the open stream may hold any of the deliveries) and releases
// only what it was handed and never answered.
TEST_F(OperatorSidecarServiceTest, test_ackStreamCloseWithAnotherStreamOpenReleasesOnlyItsOwnDeliveries) {
  handler_.setCloseIsLastAckStream(false);
  DeliverRequest answered = makeValidDeliverRequest();
  answered.set_message_id("33333333-3333-4333-8333-333333333333");
  DeliverRequest abandoned = makeValidDeliverRequest();
  abandoned.set_message_id("44444444-4444-4444-8444-444444444444");
  handler_.enqueueDelivery(answered);
  handler_.enqueueDelivery(abandoned);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.message_id(), answered.message_id());
  AckRequest ack;
  ack.set_port(received.port());
  ack.set_message_id(received.message_id());
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(stream->Write(ack));
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.message_id(), abandoned.message_id());

  stream->WritesDone();
  while (stream->Read(&received)) {
  }
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  EXPECT_EQ(handler_.closedCount(), 1);
  EXPECT_EQ(handler_.resetCount(), 0)
      << "the reset released deliveries another open Ack stream may hold";
  const std::vector<DeliverRequest> released = handler_.releasedAbandoned();
  ASSERT_EQ(released.size(), 1u)
      << "the closed stream's unanswered delivery was not released";
  EXPECT_EQ(released[0].message_id(), abandoned.message_id());
}

// A server whose send limit a large delivery exceeds, so its Write fails.
class OperatorSidecarServiceSmallSendTest : public OperatorSidecarServiceTest {
 protected:
  int _maxSendMessageBytes() const override { return 1024; }
};

// A Write that fails ends the writer with the rest of the drained batch
// unwritten. Those deliveries are this stream's too: a close while another
// stream is open releases every one of them, not only the one whose Write
// failed.
TEST_F(OperatorSidecarServiceSmallSendTest, test_aFailedWriteLeavesNoDrainedDeliveryUnreleased) {
  handler_.setCloseIsLastAckStream(false);
  handler_.setDrainAllAtOnce(true);
  DeliverRequest tooLarge = makeValidDeliverRequest();
  tooLarge.set_message_id("33333333-3333-4333-8333-333333333333");
  tooLarge.mutable_payload()->set_value(std::string(4096, 'x'));
  DeliverRequest neverWritten = makeValidDeliverRequest();
  neverWritten.set_message_id("44444444-4444-4444-8444-444444444444");
  handler_.enqueueDelivery(tooLarge);
  handler_.enqueueDelivery(neverWritten);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(30));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);
  DeliverRequest received;
  while (stream->Read(&received)) {
  }
  static_cast<void>(stream->Finish());

  // Hang guard only: the close releases what the stream was handed.
  const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
  while (handler_.releasedAbandoned().size() < 2 &&
         std::chrono::steady_clock::now() < deadline) {
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  EXPECT_EQ(handler_.resetCount(), 0);
  std::vector<std::string> released;
  for (const DeliverRequest& delivery : handler_.releasedAbandoned()) {
    released.push_back(delivery.message_id());
  }
  std::sort(released.begin(), released.end());
  EXPECT_EQ(
      released,
      (std::vector<std::string>{tooLarge.message_id(), neverWritten.message_id()}))
      << "a drained delivery that was never written was not released";
}

TEST_F(OperatorSidecarServiceTest, ackValidatesAndForwardsDeliveriesAndAcks) {
  DeliverRequest delivery = makeValidDeliverRequest();
  delivery.set_message_id("33333333-3333-4333-8333-333333333333");
  handler_.enqueueDelivery(delivery);

  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  AckRequest ack = makeValidAckRequest();
  ASSERT_TRUE(stream->Write(ack));

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.message_id(), delivery.message_id());

  stream->WritesDone();
  while (stream->Read(&received)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();

  const std::vector<AckRequest> locallyCompleted = handler_.locallyCompletedAcks();
  ASSERT_EQ(locallyCompleted.size(), 1);
  EXPECT_EQ(locallyCompleted[0].message_id(), ack.message_id());
  const std::vector<AckRequest> forwarded = handler_.forwardedAcks();
  ASSERT_EQ(forwarded.size(), 1);
  EXPECT_EQ(forwarded[0].message_id(), ack.message_id());
  EXPECT_EQ(handler_.resetCount(), 1);
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

TEST_F(OperatorSidecarServiceTest, dataplaneDeliversWithoutInboundFrames) {
  DeliverRequest delivery = makeValidDeliverRequest();
  delivery.set_port("even_in");
  delivery.set_message_id("44444444-4444-4444-8444-444444444444");
  handler_.enqueueDelivery(delivery);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.port(), "even_in");
  EXPECT_EQ(received.message_id(), delivery.message_id());

  stream->WritesDone();
  while (stream->Read(&received)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  EXPECT_TRUE(handler_.locallyCompletedAcks().empty());
  EXPECT_EQ(handler_.resetCount(), 1);
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

// A drained delivery that fails validation is never written to the operator.
// The writer hands it back to the handler to nack, which frees the port, so
// the next delivery still reaches the operator.
TEST_F(OperatorSidecarServiceTest, test_invalidDeliveryIsDiscardedAndPortKeepsDelivering) {
  DeliverRequest invalid = makeValidDeliverRequest();
  invalid.set_message_id("55555555-5555-4555-8555-555555555555");
  invalid.mutable_payload()->clear_type_url();
  handler_.enqueueDelivery(invalid);
  DeliverRequest valid = makeValidDeliverRequest();
  valid.set_message_id("66666666-6666-4666-8666-666666666666");
  handler_.enqueueDelivery(valid);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received))
      << "the port stalled behind the invalid delivery";
  EXPECT_EQ(received.message_id(), valid.message_id());

  const std::vector<DeliverRequest> discarded = handler_.discarded();
  ASSERT_EQ(discarded.size(), 1u);
  EXPECT_EQ(discarded[0].port(), invalid.port());
  EXPECT_EQ(discarded[0].message_id(), invalid.message_id());

  AckRequest ack;
  ack.set_port(valid.port());
  ack.set_message_id(valid.message_id());
  ack.mutable_error()->set_code(google::rpc::Code::OK);
  ASSERT_TRUE(stream->Write(ack));
  stream->WritesDone();
  while (stream->Read(&received)) {
  }
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
}

TEST_F(OperatorSidecarServiceTest, ackStreamDeliversGroupedGatherPayloadEnvelope) {
  DeliverRequest delivery;
  delivery.set_port("gather_in");
  delivery.set_message_id("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb");
  delivery.mutable_message_context()->set_trace_id(
      "cccccccc-cccc-4ccc-8ccc-cccccccccccc");
  delivery.mutable_gather_payload()->mutable_master_message_context()->set_trace_id(
      "cccccccc-cccc-4ccc-8ccc-cccccccccccc");
  (*delivery.mutable_gather_payload()->mutable_subport_payloads())["left"]
      .set_type_url("type.googleapis.com/example.Left");
  (*delivery.mutable_gather_payload()->mutable_subport_payloads())["left"]
      .set_value("left-bytes");
  (*delivery.mutable_gather_payload()->mutable_subport_payloads())["right"]
      .set_type_url("type.googleapis.com/example.Right");
  (*delivery.mutable_gather_payload()->mutable_subport_payloads())["right"]
      .set_value("right-bytes");
  handler_.enqueueDelivery(delivery);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.port(), "gather_in");
  EXPECT_EQ(received.message_id(), delivery.message_id());
  EXPECT_TRUE(received.has_gather_payload());
  EXPECT_EQ(received.gather_payload().subport_payloads_size(), 2);

  stream->WritesDone();
  while (stream->Read(&received)) {
  }
  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
}

TEST_F(OperatorSidecarServiceTest, ackRejectsInvalidMessageId) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  AckRequest ack = makeValidAckRequest();
  ack.set_message_id("invalid-uuid");
  ASSERT_TRUE(stream->Write(ack));
  stream->WritesDone();

  DeliverRequest response;
  while (stream->Read(&response)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_EQ(finishStatus.error_code(), ::grpc::StatusCode::INVALID_ARGUMENT);
  EXPECT_EQ(handler_.resetCount(), 1);
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

TEST_F(OperatorSidecarServiceTest, ackAcceptsInitialHandshakeFrame) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  AckRequest handshake;
  ASSERT_TRUE(stream->Write(handshake));
  AckRequest ack = makeValidAckRequest();
  ASSERT_TRUE(stream->Write(ack));

  stream->WritesDone();
  DeliverRequest response;
  while (stream->Read(&response)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  const std::vector<AckRequest> locallyCompleted = handler_.locallyCompletedAcks();
  ASSERT_EQ(locallyCompleted.size(), 1);
  EXPECT_EQ(locallyCompleted[0].message_id(), ack.message_id());
  const std::vector<AckRequest> forwarded = handler_.forwardedAcks();
  ASSERT_EQ(forwarded.size(), 1);
  EXPECT_EQ(forwarded[0].message_id(), ack.message_id());
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

TEST_F(OperatorSidecarServiceTest, ackHandlerFailureDoesNotTerminateStream) {
  ::grpc::ClientContext context;
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  handler_.setNextForwardAckStatus(
      absl::CancelledError("transient substrate cancel"));

  AckRequest firstAck = makeValidAckRequest();
  ASSERT_TRUE(stream->Write(firstAck));

  AckRequest secondAck = makeValidAckRequest();
  secondAck.set_message_id("55555555-5555-4555-8555-555555555555");
  ASSERT_TRUE(stream->Write(secondAck));

  stream->WritesDone();
  DeliverRequest response;
  while (stream->Read(&response)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  const std::vector<AckRequest> locallyCompleted = handler_.locallyCompletedAcks();
  ASSERT_EQ(locallyCompleted.size(), 2);
  EXPECT_EQ(locallyCompleted[0].message_id(), firstAck.message_id());
  EXPECT_EQ(locallyCompleted[1].message_id(), secondAck.message_id());
  const std::vector<AckRequest> forwarded = handler_.forwardedAcks();
  ASSERT_EQ(forwarded.size(), 2);
  std::vector<std::string> forwardedMessageIds{
      forwarded[0].message_id(), forwarded[1].message_id()};
  std::sort(forwardedMessageIds.begin(), forwardedMessageIds.end());
  std::vector<std::string> expectedMessageIds{
      firstAck.message_id(), secondAck.message_id()};
  std::sort(expectedMessageIds.begin(), expectedMessageIds.end());
  EXPECT_EQ(forwardedMessageIds, expectedMessageIds);
  EXPECT_EQ(handler_.streamEstablishedCount(), 1);
}

TEST_F(OperatorSidecarServiceTest, ackLocalCompletionUnblocksNextDeliveryBeforeForwardFinishes) {
  DeliverRequest firstDelivery = makeValidDeliverRequest();
  firstDelivery.set_message_id("66666666-6666-4666-8666-666666666666");
  DeliverRequest secondDelivery = makeValidDeliverRequest();
  secondDelivery.set_message_id("77777777-7777-4777-8777-777777777777");
  handler_.enqueueDelivery(firstDelivery);
  handler_.enqueueDelivery(secondDelivery);
  handler_.setBlockForwardAcks(true);

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() + std::chrono::seconds(5));
  std::unique_ptr<::grpc::ClientReaderWriter<AckRequest, DeliverRequest>> stream =
      stub_->Ack(&context);
  ASSERT_NE(stream, nullptr);

  DeliverRequest received;
  ASSERT_TRUE(stream->Read(&received));
  EXPECT_EQ(received.message_id(), firstDelivery.message_id());

  AckRequest firstAck = makeValidAckRequest();
  firstAck.set_message_id(firstDelivery.message_id());
  ASSERT_TRUE(stream->Write(firstAck));

  DeliverRequest secondReceived;
  ASSERT_TRUE(stream->Read(&secondReceived));
  EXPECT_EQ(secondReceived.message_id(), secondDelivery.message_id());

  handler_.setBlockForwardAcks(false);
  stream->WritesDone();
  while (stream->Read(&received)) {
  }

  const ::grpc::Status finishStatus = stream->Finish();
  EXPECT_TRUE(finishStatus.ok()) << finishStatus.error_message();
  const std::vector<AckRequest> locallyCompleted = handler_.locallyCompletedAcks();
  ASSERT_EQ(locallyCompleted.size(), 1);
  EXPECT_EQ(locallyCompleted[0].message_id(), firstAck.message_id());
}

TEST_F(OperatorSidecarServiceTest, promiseAwaitPassesCallerCancelToTheHandler) {
  // The sidecar runtime serves an await in slices of one second and checks
  // for a cancel between them, so the handler must see the cancel and
  // return within one slice.
  constexpr std::chrono::milliseconds kOneSlice{1000};
  constexpr std::chrono::milliseconds kWaitBound{10000};

  PromiseRequest request;
  request.mutable_await_future()->set_root_id("root-1");
  request.mutable_await_future()->set_timeout_millis(60000);

  ::grpc::ClientContext context;
  PromiseResponse response;
  ::grpc::Status callStatus;
  // Cancels the call and joins the caller thread on every exit, so a failed
  // ASSERT does not leave a joinable thread behind.
  struct CallerJoiner {
    ::grpc::ClientContext& context;
    std::thread thread;
    void join() {
      if (thread.joinable()) {
        thread.join();
      }
    }
    ~CallerJoiner() {
      context.TryCancel();
      join();
    }
  };
  CallerJoiner caller{context, std::thread([&]() {
    callStatus = stub_->Promise(&context, request, &response);
  })};

  ASSERT_TRUE(handler_.waitForAwaitStarted(kWaitBound));
  const auto cancelledAt = std::chrono::steady_clock::now();
  context.TryCancel();
  caller.join();
  EXPECT_EQ(callStatus.error_code(), ::grpc::StatusCode::CANCELLED);

  ASSERT_TRUE(handler_.waitForAwaitReturned(kWaitBound));
  EXPECT_TRUE(handler_.awaitSawCancel());
  EXPECT_LT(handler_.awaitReturnedAt() - cancelledAt, kOneSlice);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
