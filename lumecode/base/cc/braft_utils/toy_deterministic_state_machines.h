#pragma once

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/wrappers.pb.h>

#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumesof::braft_utils {

class XorDeterministicCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "toy-xor-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      absl::string_view bytes) const override;
  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      absl::string_view bytes) const override;

  static std::string encodeAction(bool action);
  static absl::StatusOr<bool> decodeAction(absl::string_view bytes);
};

class XorDeterministicStateMachine final : public IDeterministicStateMachine {
 public:
  explicit XorDeterministicStateMachine(bool initialState)
      : state_(initialState ? 1 : 0) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      int64_t logIndex) override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override;
  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override;

  bool stateValue() const;

 private:
  std::atomic<int> state_ = 0;
};

class Mod7DeterministicCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "toy-mod7-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      absl::string_view bytes) const override;
  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      absl::string_view bytes) const override;

  static std::string encodeAction(int action);
  static absl::StatusOr<int> decodeAction(absl::string_view bytes);
};

class Mod7DeterministicStateMachine final : public IDeterministicStateMachine {
 public:
  explicit Mod7DeterministicStateMachine(int initialState)
      : state_(normalize(initialState)) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      int64_t logIndex) override;
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override;
  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override;

  int stateValue() const;

  static int normalize(int value);

 private:
  std::atomic<int> state_ = 0;
};

}  // namespace lumesof::braft_utils
