#include "lumecode/base/cc/braft_utils/snapshot_harness.h"

#include <memory>
#include <vector>

#include "absl/status/status.h"
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

class Mod7StateMachine : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* intCommand =
        dynamic_cast<const google::protobuf::Int32Value*>(&command);
    if (intCommand == nullptr) {
      return absl::InvalidArgumentError("expected Int32Value command");
    }
    if (intCommand->value() < 0 || intCommand->value() > 6) {
      return absl::InvalidArgumentError("command value must be in [0, 6]");
    }
    state_ = (state_ + intCommand->value()) % 7;
    auto result = std::make_unique<google::protobuf::Int32Value>();
    result->set_value(state_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::Int32Value>();
    snapshot->set_value(state_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* intSnapshot =
        dynamic_cast<const google::protobuf::Int32Value*>(&snapshot);
    if (intSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected Int32Value snapshot");
    }
    if (intSnapshot->value() < 0 || intSnapshot->value() > 6) {
      return absl::InvalidArgumentError("snapshot value must be in [0, 6]");
    }
    state_ = intSnapshot->value();
    return absl::OkStatus();
  }

 protected:
  int state_ = 0;
};

class BuggyRestoreStateMachine final : public Mod7StateMachine {
 public:
  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    absl::Status restoreStatus = Mod7StateMachine::restoreSnapshot(snapshot);
    if (!restoreStatus.ok()) {
      return restoreStatus;
    }
    state_ = (state_ + 1) % 7;
    return absl::OkStatus();
  }
};

TEST(SnapshotHarnessTest, test_verifySnapshotAndReplayMatchesFullReplay) {
  Mod7StateMachine snapshotSource;
  Mod7StateMachine snapshotRestore;
  Mod7StateMachine fullReplay;

  google::protobuf::Int32Value command0;
  command0.set_value(1);
  google::protobuf::Int32Value command1;
  command1.set_value(3);
  google::protobuf::Int32Value command2;
  command2.set_value(6);
  google::protobuf::Int32Value command3;
  command3.set_value(2);
  google::protobuf::Int32Value command4;
  command4.set_value(4);
  std::vector<const google::protobuf::Message*> commands = {
      &command0,
      &command1,
      &command2,
      &command3,
      &command4,
  };

  SnapshotHarness harness;
  absl::StatusOr<SnapshotReplayResult> result = harness.verifySnapshotAndReplay(
      &snapshotSource,
      &snapshotRestore,
      &fullReplay,
      commands,
      3);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_EQ(result->snapshotPlusTailBytes, result->fullReplayBytes);
}

TEST(
    SnapshotHarnessTest,
    test_verifySnapshotAndReplayRejectsOutOfRangeSnapshotIndex) {
  Mod7StateMachine snapshotSource;
  Mod7StateMachine snapshotRestore;
  Mod7StateMachine fullReplay;

  google::protobuf::Int32Value command;
  command.set_value(1);
  std::vector<const google::protobuf::Message*> commands = {&command};

  SnapshotHarness harness;
  absl::StatusOr<SnapshotReplayResult> result = harness.verifySnapshotAndReplay(
      &snapshotSource,
      &snapshotRestore,
      &fullReplay,
      commands,
      2);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(SnapshotHarnessTest, test_verifySnapshotAndReplayDetectsRestoreMismatch) {
  Mod7StateMachine snapshotSource;
  BuggyRestoreStateMachine snapshotRestore;
  Mod7StateMachine fullReplay;

  google::protobuf::Int32Value command0;
  command0.set_value(1);
  google::protobuf::Int32Value command1;
  command1.set_value(2);
  google::protobuf::Int32Value command2;
  command2.set_value(4);
  std::vector<const google::protobuf::Message*> commands = {
      &command0,
      &command1,
      &command2,
  };

  SnapshotHarness harness;
  absl::StatusOr<SnapshotReplayResult> result = harness.verifySnapshotAndReplay(
      &snapshotSource,
      &snapshotRestore,
      &fullReplay,
      commands,
      1);
  ASSERT_FALSE(result.ok());
  EXPECT_EQ(result.status().code(), absl::StatusCode::kFailedPrecondition);
}

}  // namespace
}  // namespace lumesof::braft_utils
