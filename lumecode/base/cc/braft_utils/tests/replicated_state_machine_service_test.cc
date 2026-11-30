#include "lumecode/base/cc/braft_utils/replicated_state_machine_service.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <future>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

class BoolCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "bool-service-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    return boolCommand->value() ? "1" : "0";
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      const absl::string_view bytes) const override {
    if (bytes != "0" && bytes != "1") {
      return absl::InvalidArgumentError("invalid bool command bytes");
    }
    auto command = std::make_unique<google::protobuf::BoolValue>();
    command->set_value(bytes == "1");
    return command;
  }

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    return boolSnapshot->value() ? "1" : "0";
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      const absl::string_view bytes) const override {
    if (bytes != "0" && bytes != "1") {
      return absl::InvalidArgumentError("invalid bool snapshot bytes");
    }
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(bytes == "1");
    return snapshot;
  }
};

class ToggleStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    ++applyCount_;
    value_ = value_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(value_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(value_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    value_ = boolSnapshot->value();
    return absl::OkStatus();
  }

  int applyCount() const {
    return applyCount_;
  }

 private:
  bool value_ = false;
  int applyCount_ = 0;
};

class FakeExecutor final : public IReplicatedCommandExecutor,
                           public IReplicatedCommandExecutorReadiness,
                           public IReplicatedCommandExecutorAppliedIndex {
 public:
  absl::Status start() override {
    started_ = true;
    return absl::OkStatus();
  }

  absl::Status stop() override {
    started_ = false;
    return absl::OkStatus();
  }

  bool isLeader() const override {
    return started_ && leader_;
  }

  absl::StatusOr<std::string> currentLeaderAddress() const override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (!leaderAddress_.empty()) {
      return leaderAddress_;
    }
    return absl::NotFoundError("leader not known");
  }

  absl::Status replicate(const absl::string_view commandBytes) override {
    absl::StatusOr<ReplicationResult> result = replicateWithResult(commandBytes);
    if (!result.ok()) {
      return result.status();
    }
    return absl::OkStatus();
  }

  absl::StatusOr<ReplicationResult> replicateWithResult(
      const absl::string_view commandBytes) override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (!leader_) {
      return absl::UnavailableError("not leader");
    }
    replicatedCommands_.push_back(std::string(commandBytes));

    if (commitCommandCodec_ == nullptr || commitStateMachine_ == nullptr) {
      return ReplicationResult{};
    }

    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedCommand =
        commitCommandCodec_->decodeCommand(commandBytes);
    if (!decodedCommand.ok()) {
      return decodedCommand.status();
    }
    ++nextLogIndex_;
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applyResult =
        commitStateMachine_->apply(*decodedCommand->get(), nextLogIndex_);
    if (!applyResult.ok()) {
      return applyResult.status();
    }
    absl::StatusOr<std::string> applyResultBytes =
        commitCommandCodec_->encodeCommand(*applyResult->get());
    if (!applyResultBytes.ok()) {
      return applyResultBytes.status();
    }
    return ReplicationResult{
        .applyResultBytes = *applyResultBytes,
        .logIndex = nextLogIndex_,
        .logTerm = 1,
    };
  }

  absl::Status readFence() override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return readFenceStatus_;
  }

  bool isReady() const override {
    return readinessStatus().ok();
  }

  absl::Status readinessStatus() const override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return readinessStatus_;
  }

  void setLeader(const bool leader) {
    leader_ = leader;
  }

  void setLeaderAddress(const std::string& leaderAddress) {
    leaderAddress_ = leaderAddress;
  }

  void setReadFenceStatus(const absl::Status status) {
    readFenceStatus_ = status;
  }

  void setReadinessStatus(const absl::Status status) {
    readinessStatus_ = status;
  }

  AppliedIndexInfo appliedIndexInfo() const override {
    AppliedIndexInfo info;
    info.status = appliedIndexStatus_;
    info.lastAppliedIndex = lastAppliedIndex_;
    info.lastAppliedTerm = lastAppliedTerm_;
    info.hasAppliedTerm = hasAppliedTerm_;
    return info;
  }

  void setAppliedIndexInfo(
      const int64_t lastAppliedIndex,
      const int64_t lastAppliedTerm,
      const bool hasAppliedTerm) {
    lastAppliedIndex_ = lastAppliedIndex;
    lastAppliedTerm_ = lastAppliedTerm;
    hasAppliedTerm_ = hasAppliedTerm;
  }

  void setAppliedIndexStatus(const absl::Status status) {
    appliedIndexStatus_ = status;
  }

  void bindCommitApplyPath(
      const ICommandCodec* commandCodec,
      IDeterministicStateMachine* stateMachine) {
    commitCommandCodec_ = commandCodec;
    commitStateMachine_ = stateMachine;
  }

  const std::vector<std::string>& replicatedCommands() const {
    return replicatedCommands_;
  }

 private:
  bool started_ = false;
  bool leader_ = false;
  std::string leaderAddress_ = "127.0.0.1:7101";
  absl::Status readFenceStatus_ = absl::OkStatus();
  absl::Status readinessStatus_ = absl::OkStatus();
  absl::Status appliedIndexStatus_ = absl::OkStatus();
  std::vector<std::string> replicatedCommands_;
  const ICommandCodec* commitCommandCodec_ = nullptr;
  IDeterministicStateMachine* commitStateMachine_ = nullptr;
  int64_t nextLogIndex_ = 0;
  int64_t lastAppliedIndex_ = 0;
  int64_t lastAppliedTerm_ = 0;
  bool hasAppliedTerm_ = false;
};

class ConcurrencyProbeExecutor final : public IReplicatedCommandExecutor {
 public:
  explicit ConcurrencyProbeExecutor(const int expectedConcurrentCalls)
      : expectedConcurrentCalls_(expectedConcurrentCalls) {}

  absl::Status start() override {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = true;
    return absl::OkStatus();
  }

  absl::Status stop() override {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = false;
    return absl::OkStatus();
  }

  bool isLeader() const override {
    std::lock_guard<std::mutex> lock(mutex_);
    return started_ && leader_;
  }

  absl::StatusOr<std::string> currentLeaderAddress() const override {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return "127.0.0.1:7101";
  }

  absl::Status replicate(const absl::string_view commandBytes) override {
    absl::StatusOr<ReplicationResult> result = replicateWithResult(commandBytes);
    if (!result.ok()) {
      return result.status();
    }
    return absl::OkStatus();
  }

  absl::StatusOr<ReplicationResult> replicateWithResult(
      const absl::string_view commandBytes) override {
    (void)commandBytes;
    std::unique_lock<std::mutex> lock(mutex_);
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (!leader_) {
      return absl::UnavailableError("not leader");
    }
    ++enteredCalls_;
    ++activeCalls_;
    maxActiveCalls_ = std::max(maxActiveCalls_, activeCalls_);
    if (enteredCalls_ < expectedConcurrentCalls_) {
      const bool sawPeer = cv_.wait_for(
          lock,
          std::chrono::seconds(2),
          [&]() { return enteredCalls_ >= expectedConcurrentCalls_; });
      if (!sawPeer) {
        --activeCalls_;
        return absl::DeadlineExceededError(
            "timed out waiting for concurrent replicate call");
      }
    }
    cv_.notify_all();
    --activeCalls_;
    ++nextLogIndex_;
    return ReplicationResult{
        .applyResultBytes = "1",
        .logIndex = nextLogIndex_,
        .logTerm = 1,
    };
  }

  absl::Status readFence() override {
    return absl::OkStatus();
  }

  int maxActiveCalls() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return maxActiveCalls_;
  }

 private:
  const int expectedConcurrentCalls_ = 2;
  mutable std::mutex mutex_;
  std::condition_variable cv_;
  bool started_ = false;
  bool leader_ = true;
  int enteredCalls_ = 0;
  int activeCalls_ = 0;
  int maxActiveCalls_ = 0;
  int64_t nextLogIndex_ = 0;
};

class BlockingReplicateExecutor final : public IReplicatedCommandExecutor {
 public:
  absl::Status start() override {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = true;
    return absl::OkStatus();
  }

  absl::Status stop() override {
    std::lock_guard<std::mutex> lock(mutex_);
    started_ = false;
    return absl::OkStatus();
  }

  bool isLeader() const override {
    std::lock_guard<std::mutex> lock(mutex_);
    return started_ && leader_;
  }

  absl::StatusOr<std::string> currentLeaderAddress() const override {
    std::lock_guard<std::mutex> lock(mutex_);
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return "127.0.0.1:7101";
  }

  absl::Status replicate(const absl::string_view commandBytes) override {
    absl::StatusOr<ReplicationResult> result = replicateWithResult(commandBytes);
    if (!result.ok()) {
      return result.status();
    }
    return absl::OkStatus();
  }

  absl::StatusOr<ReplicationResult> replicateWithResult(
      const absl::string_view commandBytes) override {
    (void)commandBytes;
    std::unique_lock<std::mutex> lock(mutex_);
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (!leader_) {
      return absl::UnavailableError("not leader");
    }
    replicateEntered_ = true;
    enteredCv_.notify_all();
    const bool released = releaseCv_.wait_for(
        lock,
        std::chrono::seconds(5),
        [&]() { return !holdReplicate_; });
    if (!released) {
      return absl::DeadlineExceededError("timed out waiting to release replicate");
    }
    ++nextLogIndex_;
    return ReplicationResult{
        .applyResultBytes = "1",
        .logIndex = nextLogIndex_,
        .logTerm = 1,
    };
  }

  absl::Status readFence() override {
    return absl::OkStatus();
  }

  bool waitForReplicateEntry(const std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(mutex_);
    return enteredCv_.wait_for(lock, timeout, [&]() { return replicateEntered_; });
  }

  void releaseReplicate() {
    std::lock_guard<std::mutex> lock(mutex_);
    holdReplicate_ = false;
    releaseCv_.notify_all();
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable enteredCv_;
  std::condition_variable releaseCv_;
  bool started_ = false;
  bool leader_ = true;
  bool replicateEntered_ = false;
  bool holdReplicate_ = true;
  int64_t nextLogIndex_ = 0;
};

TEST(
    ReplicatedStateMachineServiceTest,
    test_submitCommandReplicatesAndAppliesWhenLeader) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);

  google::protobuf::BoolValue command;
  command.set_value(true);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
      service.submitCommand(command);
  ASSERT_TRUE(result.ok()) << result.status();

  const auto* bytesResult =
      dynamic_cast<const google::protobuf::BytesValue*>(result->get());
  ASSERT_NE(bytesResult, nullptr);
  EXPECT_EQ(bytesResult->value(), "1");
  EXPECT_EQ(stateMachine.applyCount(), 1);
  ASSERT_EQ(executor.replicatedCommands().size(), 1);
  EXPECT_EQ(executor.replicatedCommands()[0], "1");
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_submitCommandWithReplicationResultReturnsTheAppliedIndex) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);

  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(service.submitCommand(command).ok());

  const absl::StatusOr<ReplicationResult> result =
      service.submitCommandWithReplicationResult(command);
  ASSERT_TRUE(result.ok()) << result.status();
  // The second toggle answers false.
  EXPECT_EQ(result->applyResultBytes, "0");
  EXPECT_EQ(result->logIndex, 2);
  EXPECT_EQ(result->logTerm, 1);
  EXPECT_EQ(stateMachine.applyCount(), 2);

  executor.setLeader(false);
  const absl::StatusOr<ReplicationResult> refused =
      service.submitCommandWithReplicationResult(command);
  ASSERT_FALSE(refused.ok());
  EXPECT_EQ(refused.status().code(), absl::StatusCode::kUnavailable);
  EXPECT_EQ(executor.replicatedCommands().size(), 2);
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_submitCommandRejectsWhenNotLeader) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(false);
  executor.setLeaderAddress("127.0.0.1:7201");

  google::protobuf::BoolValue command;
  command.set_value(true);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
      service.submitCommand(command);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kUnavailable);
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_submitCommandRejectsWhenNotReady) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);
  executor.setReadinessStatus(
      absl::FailedPreconditionError("replay in progress"));

  google::protobuf::BoolValue command;
  command.set_value(true);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
      service.submitCommand(command);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kFailedPrecondition);
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_linearizableReadRequiresReadFenceSuccess) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);
  executor.setReadFenceStatus(
      absl::UnavailableError("read fence temporarily unavailable"));

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> failedRead =
      service.linearizableRead();
  ASSERT_FALSE(failedRead.ok());
  EXPECT_EQ(failedRead.status().code(), absl::StatusCode::kUnavailable);

  executor.setReadFenceStatus(absl::OkStatus());
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> successfulRead =
      service.linearizableRead();
  ASSERT_TRUE(successfulRead.ok()) << successfulRead.status();
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_readMetadataIncludesAppliedIndex) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);
  executor.setAppliedIndexInfo(12, 8, true);

  ReplicatedStateMachineService::ReadSnapshotResult readResult =
      service.linearizableReadWithMetadata();
  ASSERT_TRUE(readResult.status.ok()) << readResult.status;
  ASSERT_NE(readResult.snapshot, nullptr);
  EXPECT_EQ(readResult.lastAppliedIndex, 12);
  EXPECT_EQ(readResult.lastAppliedTerm, 8);
  EXPECT_TRUE(readResult.hasAppliedTerm);
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_readsRejectWhenNotReady) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);
  executor.setReadinessStatus(
      absl::FailedPreconditionError("replay in progress"));

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> failedLocalRead =
      service.localRead();
  ASSERT_FALSE(failedLocalRead.ok());
  EXPECT_EQ(failedLocalRead.status().code(),
            absl::StatusCode::kFailedPrecondition);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
      failedLinearizableRead = service.linearizableRead();
  ASSERT_FALSE(failedLinearizableRead.ok());
  EXPECT_EQ(failedLinearizableRead.status().code(),
            absl::StatusCode::kFailedPrecondition);
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_buildAndRestoreEncodedSnapshotRoundTrip) {
  FakeExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);

  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(service.submitCommand(command).ok());

  absl::StatusOr<std::string> snapshotBytes = service.buildEncodedSnapshot();
  ASSERT_TRUE(snapshotBytes.ok()) << snapshotBytes.status();
  EXPECT_EQ(*snapshotBytes, "1");

  google::protobuf::BoolValue clearCommand;
  clearCommand.set_value(true);
  ASSERT_TRUE(service.submitCommand(clearCommand).ok());

  ASSERT_TRUE(service.restoreFromEncodedSnapshot(*snapshotBytes).ok());
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> restoredSnapshot =
      service.localRead();
  ASSERT_TRUE(restoredSnapshot.ok()) << restoredSnapshot.status();
  const auto* boolSnapshot =
      dynamic_cast<const google::protobuf::BoolValue*>(restoredSnapshot->get());
  ASSERT_NE(boolSnapshot, nullptr);
  EXPECT_TRUE(boolSnapshot->value());
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_submitCommandAllowsConcurrentReplicateCalls) {
  ConcurrencyProbeExecutor executor(/*expectedConcurrentCalls=*/2);
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  auto submitCall = [&service]() -> absl::Status {
    google::protobuf::BoolValue command;
    command.set_value(true);
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
        service.submitCommand(command);
    if (!result.ok()) {
      return result.status();
    }
    return absl::OkStatus();
  };

  std::future<absl::Status> firstSubmit =
      std::async(std::launch::async, submitCall);
  std::future<absl::Status> secondSubmit =
      std::async(std::launch::async, submitCall);
  EXPECT_TRUE(firstSubmit.get().ok());
  EXPECT_TRUE(secondSubmit.get().ok());
  EXPECT_GE(executor.maxActiveCalls(), 2);
  EXPECT_TRUE(service.stop().ok());
}

TEST(
    ReplicatedStateMachineServiceTest,
    test_stopWaitsForInFlightSubmitCommand) {
  BlockingReplicateExecutor executor;
  BoolCodec codec;
  ToggleStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);

  ASSERT_TRUE(service.start().ok());
  absl::Status submitStatus = absl::UnknownError("submit not completed");
  std::thread submitThread([&]() {
    google::protobuf::BoolValue command;
    command.set_value(true);
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
        service.submitCommand(command);
    submitStatus = result.ok() ? absl::OkStatus() : result.status();
  });

  ASSERT_TRUE(executor.waitForReplicateEntry(std::chrono::seconds(2)));
  std::future<absl::Status> stopFuture =
      std::async(std::launch::async, [&service]() { return service.stop(); });
  EXPECT_EQ(stopFuture.wait_for(std::chrono::milliseconds(100)),
            std::future_status::timeout);

  executor.releaseReplicate();
  submitThread.join();
  EXPECT_TRUE(submitStatus.ok()) << submitStatus;
  EXPECT_TRUE(stopFuture.get().ok());
}

// Longest a test below waits for a step before failing instead of hanging.
constexpr auto kHangGuard = std::chrono::seconds(30);

// A toggle whose read snapshot is atomic with apply (both take one mutex),
// and whose buildReadSnapshot parks until the test opens a gate, so a test
// holds reads in flight for as long as it needs.
class GatedReadStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    std::lock_guard<std::mutex> lock(stateMutex_);
    value_ = value_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(value_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    std::lock_guard<std::mutex> lock(stateMutex_);
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(value_);
    return snapshot;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildReadSnapshot()
      const override {
    {
      std::unique_lock<std::mutex> lock(gateMutex_);
      ++readsEntered_;
      gateChanged_.notify_all();
      if (!gateChanged_.wait_for(lock, kHangGuard, [this] { return gateOpen_; })) {
        return absl::DeadlineExceededError("read gate never opened");
      }
    }
    return buildSnapshot();
  }

  bool readSnapshotsAreAtomicWithApply() const override {
    return true;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    std::lock_guard<std::mutex> lock(stateMutex_);
    value_ = boolSnapshot->value();
    return absl::OkStatus();
  }

  bool waitForReadsEntered(const int expected) const {
    std::unique_lock<std::mutex> lock(gateMutex_);
    return gateChanged_.wait_for(
        lock, kHangGuard, [this, expected] { return readsEntered_ >= expected; });
  }

  void openGate() {
    std::lock_guard<std::mutex> lock(gateMutex_);
    gateOpen_ = true;
    gateChanged_.notify_all();
  }

 private:
  mutable std::mutex stateMutex_;
  bool value_ = false;
  mutable std::mutex gateMutex_;
  mutable std::condition_variable gateChanged_;
  mutable int readsEntered_ = 0;
  bool gateOpen_ = false;
};

TEST(
    ReplicatedStateMachineServiceTest,
    test_writesCompleteWhileLocalAndLinearizableReadsAreInFlight) {
  FakeExecutor executor;
  BoolCodec codec;
  GatedReadStateMachine stateMachine;
  ReplicatedStateMachineService service(
      &executor, &codec, &codec, &stateMachine);
  executor.bindCommitApplyPath(&codec, &stateMachine);
  ASSERT_TRUE(service.start().ok());
  executor.setLeader(true);

  google::protobuf::BoolValue command;
  command.set_value(true);
  const auto submit = [&service, &command]() {
    return service.submitCommand(command).status();
  };

  // A local read parks inside its snapshot build.
  std::future<ReplicatedStateMachineService::ReadSnapshotResult> localRead =
      std::async(std::launch::async, [&service] {
        return service.localReadWithMetadata();
      });
  ASSERT_TRUE(stateMachine.waitForReadsEntered(1));

  // A write completes while it is parked.
  std::future<absl::Status> firstWrite = std::async(std::launch::async, submit);
  ASSERT_EQ(firstWrite.wait_for(kHangGuard), std::future_status::ready)
      << "a write waited for a local read";
  EXPECT_TRUE(firstWrite.get().ok());

  // A linearizable read parks beside it, and a second write still completes.
  std::future<ReplicatedStateMachineService::ReadSnapshotResult>
      linearizableRead = std::async(std::launch::async, [&service] {
        return service.linearizableReadWithMetadata();
      });
  ASSERT_TRUE(stateMachine.waitForReadsEntered(2));
  std::future<absl::Status> secondWrite = std::async(std::launch::async, submit);
  ASSERT_EQ(secondWrite.wait_for(kHangGuard), std::future_status::ready)
      << "a write waited for a linearizable read";
  EXPECT_TRUE(secondWrite.get().ok());

  // Both reads finish once released, each with a state between two entries.
  stateMachine.openGate();
  ASSERT_EQ(localRead.wait_for(kHangGuard), std::future_status::ready);
  ASSERT_EQ(linearizableRead.wait_for(kHangGuard), std::future_status::ready);
  const ReplicatedStateMachineService::ReadSnapshotResult local = localRead.get();
  const ReplicatedStateMachineService::ReadSnapshotResult linearizable =
      linearizableRead.get();
  ASSERT_TRUE(local.status.ok()) << local.status;
  ASSERT_TRUE(linearizable.status.ok()) << linearizable.status;
  // Two toggles applied before the gate opened: the state is back to false.
  for (const auto* snapshot : {local.snapshot.get(), linearizable.snapshot.get()}) {
    const auto* value = dynamic_cast<const google::protobuf::BoolValue*>(snapshot);
    ASSERT_NE(value, nullptr);
    EXPECT_FALSE(value->value());
  }
}

}  // namespace
}  // namespace lumesof::braft_utils
