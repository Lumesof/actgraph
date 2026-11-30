#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

#include <memory>
#include <string>
#include <type_traits>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

class TestCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "test-rev-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override {
    std::string bytes;
    if (!command.SerializeToString(&bytes)) {
      return absl::InvalidArgumentError("failed to serialize command");
    }
    return bytes;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      const absl::string_view bytes) const override {
    auto decoded = std::make_unique<google::protobuf::StringValue>();
    if (!decoded->ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
      return absl::InvalidArgumentError("failed to decode command");
    }
    return decoded;
  }

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override {
    std::string bytes;
    if (!snapshot.SerializeToString(&bytes)) {
      return absl::InvalidArgumentError("failed to serialize snapshot");
    }
    return bytes;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      const absl::string_view bytes) const override {
    auto decoded = std::make_unique<google::protobuf::BoolValue>();
    if (!decoded->ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
      return absl::InvalidArgumentError("failed to decode snapshot");
    }
    return decoded;
  }
};

class VersionedBoolCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "versioned-bool-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    return std::string("v1:") + (boolCommand->value() ? "1" : "0");
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      const absl::string_view bytes) const override {
    return _decodeBoolValue(bytes, "command");
  }

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    return std::string("v1:") + (boolSnapshot->value() ? "1" : "0");
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      const absl::string_view bytes) const override {
    return _decodeBoolValue(bytes, "snapshot");
  }

 private:
  static absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  _decodeBoolValue(const absl::string_view bytes, const absl::string_view kind) {
    if (bytes.size() < 4 || !bytes.starts_with("v")) {
      return absl::InvalidArgumentError(
          std::string("invalid ") + std::string(kind) + " encoding");
    }
    if (!bytes.starts_with("v1:")) {
      return absl::InvalidArgumentError(
          std::string("unsupported ") + std::string(kind) + " version");
    }
    const absl::string_view payload = bytes.substr(3);
    if (payload != "0" && payload != "1") {
      return absl::InvalidArgumentError(
          std::string("corrupt ") + std::string(kind) + " payload");
    }
    auto message = std::make_unique<google::protobuf::BoolValue>();
    message->set_value(payload == "1");
    return message;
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

 private:
  bool value_ = false;
};

class TestExecutor final : public IReplicatedCommandExecutor {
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
    return started_;
  }

  absl::StatusOr<std::string> currentLeaderAddress() const override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return "127.0.0.1:7001";
  }

  absl::Status replicate(const absl::string_view commandBytes) override {
    if (commandBytes.empty()) {
      return absl::InvalidArgumentError("command must not be empty");
    }
    return absl::OkStatus();
  }

  absl::Status readFence() override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return absl::OkStatus();
  }

 private:
  bool started_ = false;
};

TEST(BraftUtilsInterfacesTest, test_interfacesRemainAbstract) {
  static_assert(std::is_abstract_v<ICommandCodec>);
  static_assert(std::is_abstract_v<ISnapshotCodec>);
  static_assert(std::is_abstract_v<IDeterministicStateMachine>);
  static_assert(std::is_abstract_v<IReplicatedCommandExecutor>);
}

TEST(BraftUtilsInterfacesTest, test_legacyBraftNodeShimIsExecutor) {
  static_assert(std::is_base_of_v<IReplicatedCommandExecutor, IBraftNode>);
}

TEST(BraftUtilsInterfacesTest, test_testCodecRoundTripsCommand) {
  TestCodec codec;
  EXPECT_FALSE(codec.schemaRevision().empty());

  google::protobuf::StringValue command;
  command.set_value("hello");

  absl::StatusOr<std::string> encoded = codec.encodeCommand(command);
  ASSERT_TRUE(encoded.ok()) << encoded.status();

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decoded =
      codec.decodeCommand(*encoded);
  ASSERT_TRUE(decoded.ok()) << decoded.status();

  const auto* decodedString =
      dynamic_cast<const google::protobuf::StringValue*>(decoded->get());
  ASSERT_NE(decodedString, nullptr);
  EXPECT_EQ(decodedString->value(), "hello");
}

TEST(BraftUtilsInterfacesTest, test_stateMachineAppliesToggleCommand) {
  ToggleStateMachine stateMachine;

  google::protobuf::BoolValue command;
  command.set_value(true);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> firstApply =
      stateMachine.apply(command, 1);
  ASSERT_TRUE(firstApply.ok()) << firstApply.status();
  const auto* firstValue =
      dynamic_cast<const google::protobuf::BoolValue*>(firstApply->get());
  ASSERT_NE(firstValue, nullptr);
  EXPECT_TRUE(firstValue->value());

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> secondApply =
      stateMachine.apply(command, 2);
  ASSERT_TRUE(secondApply.ok()) << secondApply.status();
  const auto* secondValue =
      dynamic_cast<const google::protobuf::BoolValue*>(secondApply->get());
  ASSERT_NE(secondValue, nullptr);
  EXPECT_FALSE(secondValue->value());
}

// A machine that does not override buildReadSnapshot reads what it
// snapshots.
TEST(BraftUtilsInterfacesTest, test_defaultReadSnapshotIsTheSnapshot) {
  ToggleStateMachine stateMachine;
  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(stateMachine.apply(command, 1).ok());
  const IDeterministicStateMachine& asInterface = stateMachine;

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      asInterface.buildSnapshot();
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> read =
      asInterface.buildReadSnapshot();
  ASSERT_TRUE(snapshot.ok()) << snapshot.status();
  ASSERT_TRUE(read.ok()) << read.status();
  EXPECT_EQ((*read)->SerializeAsString(), (*snapshot)->SerializeAsString());
  const auto* readValue =
      dynamic_cast<const google::protobuf::BoolValue*>(read->get());
  ASSERT_NE(readValue, nullptr);
  EXPECT_TRUE(readValue->value());
}

TEST(BraftUtilsInterfacesTest, test_versionedCodecRejectsUnknownVersion) {
  VersionedBoolCodec codec;
  EXPECT_FALSE(codec.schemaRevision().empty());

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedCommand =
      codec.decodeCommand("v2:1");
  ASSERT_FALSE(decodedCommand.ok());
  EXPECT_EQ(decodedCommand.status().code(), absl::StatusCode::kInvalidArgument);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedSnapshot =
      codec.decodeSnapshot("v9:0");
  ASSERT_FALSE(decodedSnapshot.ok());
  EXPECT_EQ(
      decodedSnapshot.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(BraftUtilsInterfacesTest, test_versionedCodecRejectsCorruptPayload) {
  VersionedBoolCodec codec;

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedCommand =
      codec.decodeCommand("v1:x");
  ASSERT_FALSE(decodedCommand.ok());
  EXPECT_EQ(decodedCommand.status().code(), absl::StatusCode::kInvalidArgument);

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedSnapshot =
      codec.decodeSnapshot("v1:garbage");
  ASSERT_FALSE(decodedSnapshot.ok());
  EXPECT_EQ(
      decodedSnapshot.status().code(), absl::StatusCode::kInvalidArgument);
}

TEST(BraftUtilsInterfacesTest, test_executorContractsAreCallable) {
  TestExecutor executor;

  EXPECT_FALSE(executor.isLeader());
  EXPECT_FALSE(executor.currentLeaderAddress().ok());

  EXPECT_TRUE(executor.start().ok());
  EXPECT_TRUE(executor.isLeader());

  absl::StatusOr<std::string> leaderAddress = executor.currentLeaderAddress();
  ASSERT_TRUE(leaderAddress.ok()) << leaderAddress.status();
  EXPECT_EQ(*leaderAddress, "127.0.0.1:7001");

  EXPECT_TRUE(executor.replicate("abc").ok());
  absl::StatusOr<ReplicationResult> replicationResult =
      executor.replicateWithResult("abc");
  ASSERT_TRUE(replicationResult.ok()) << replicationResult.status();
  EXPECT_TRUE(replicationResult->applyResultBytes.empty());
  EXPECT_EQ(replicationResult->logIndex, 0);
  EXPECT_EQ(replicationResult->logTerm, 0);
  EXPECT_TRUE(executor.readFence().ok());
  EXPECT_TRUE(executor.stop().ok());
}

}  // namespace
}  // namespace lumesof::braft_utils
