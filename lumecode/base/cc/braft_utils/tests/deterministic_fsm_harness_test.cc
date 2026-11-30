#include "lumecode/base/cc/braft_utils/deterministic_fsm_harness.h"

#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

class XorStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    state_ = state_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(state_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(state_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    state_ = boolSnapshot->value();
    return absl::OkStatus();
  }

 private:
  bool state_ = false;
};

class ReplicaTaggedResultStateMachine final : public IDeterministicStateMachine {
 public:
  explicit ReplicaTaggedResultStateMachine(const int replicaTag)
      : replicaTag_(replicaTag) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    state_ = state_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::StringValue>();
    result->set_value(
        std::string("state=") + (state_ ? "1" : "0") +
        ",replica=" + std::to_string(replicaTag_));
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(state_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    state_ = boolSnapshot->value();
    return absl::OkStatus();
  }

 private:
  int replicaTag_ = 0;
  bool state_ = false;
};

class SnapshotSkewStateMachine final : public IDeterministicStateMachine {
 public:
  explicit SnapshotSkewStateMachine(const bool skewSnapshot)
      : skewSnapshot_(skewSnapshot) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    state_ = state_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(state_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(skewSnapshot_ ? !state_ : state_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    state_ = boolSnapshot->value();
    return absl::OkStatus();
  }

 private:
  bool skewSnapshot_ = false;
  bool state_ = false;
};

TEST(DeterministicFsmHarnessTest, test_runAndVerifyAcceptsDeterministicReplicas) {
  XorStateMachine replica0;
  XorStateMachine replica1;
  XorStateMachine replica2;
  std::vector<IDeterministicStateMachine*> replicas = {
      &replica0,
      &replica1,
      &replica2,
  };

  google::protobuf::BoolValue command0;
  command0.set_value(true);
  google::protobuf::BoolValue command1;
  command1.set_value(false);
  google::protobuf::BoolValue command2;
  command2.set_value(true);
  std::vector<const google::protobuf::Message*> commands = {
      &command0,
      &command1,
      &command2,
  };

  DeterministicFsmHarness harness;
  absl::StatusOr<DeterministicTraceResult> result =
      harness.runAndVerify(replicas, commands);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->finalSnapshotBytesByReplica.size(), 3);
  EXPECT_EQ(result->finalSnapshotDigestByReplica.size(), 3);
  EXPECT_EQ(result->applyResultDigestByCommand.size(), 3);
  for (const std::string& digest : result->finalSnapshotDigestByReplica) {
    EXPECT_EQ(digest.size(), 64);
  }
  for (const std::string& digest : result->applyResultDigestByCommand) {
    EXPECT_EQ(digest.size(), 64);
  }
}

TEST(
    DeterministicFsmHarnessTest,
    test_runAndVerifyRejectsApplyResultMismatch) {
  ReplicaTaggedResultStateMachine replica0(0);
  ReplicaTaggedResultStateMachine replica1(1);
  std::vector<IDeterministicStateMachine*> replicas = {
      &replica0,
      &replica1,
  };

  google::protobuf::BoolValue command;
  command.set_value(true);
  std::vector<const google::protobuf::Message*> commands = {&command};

  DeterministicFsmHarness harness;
  absl::StatusOr<DeterministicTraceResult> result =
      harness.runAndVerify(replicas, commands);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kFailedPrecondition);
}

TEST(
    DeterministicFsmHarnessTest,
    test_runAndVerifyRejectsFinalSnapshotMismatch) {
  SnapshotSkewStateMachine replica0(false);
  SnapshotSkewStateMachine replica1(true);
  std::vector<IDeterministicStateMachine*> replicas = {
      &replica0,
      &replica1,
  };

  google::protobuf::BoolValue command;
  command.set_value(true);
  std::vector<const google::protobuf::Message*> commands = {&command};

  DeterministicFsmHarness harness;
  absl::StatusOr<DeterministicTraceResult> result =
      harness.runAndVerify(replicas, commands);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kFailedPrecondition);
}

}  // namespace
}  // namespace lumesof::braft_utils
