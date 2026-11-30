#include "lumecode/base/cc/braft_utils/toy_deterministic_state_machines.h"

#include <memory>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/wrappers.pb.h>

namespace lumesof::braft_utils {

absl::StatusOr<std::string> XorDeterministicCodec::encodeCommand(
    const google::protobuf::Message& command) const {
  const auto* boolCommand =
      dynamic_cast<const google::protobuf::BoolValue*>(&command);
  if (boolCommand == nullptr) {
    return absl::InvalidArgumentError("expected BoolValue command");
  }
  return encodeAction(boolCommand->value());
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
XorDeterministicCodec::decodeCommand(const absl::string_view bytes) const {
  absl::StatusOr<bool> decoded = decodeAction(bytes);
  if (!decoded.ok()) {
    return decoded.status();
  }
  auto message = std::make_unique<google::protobuf::BoolValue>();
  message->set_value(*decoded);
  return message;
}

absl::StatusOr<std::string> XorDeterministicCodec::encodeSnapshot(
    const google::protobuf::Message& snapshot) const {
  const auto* boolSnapshot =
      dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
  if (boolSnapshot == nullptr) {
    return absl::InvalidArgumentError("expected BoolValue snapshot");
  }
  return encodeAction(boolSnapshot->value());
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
XorDeterministicCodec::decodeSnapshot(const absl::string_view bytes) const {
  absl::StatusOr<bool> decoded = decodeAction(bytes);
  if (!decoded.ok()) {
    return decoded.status();
  }
  auto message = std::make_unique<google::protobuf::BoolValue>();
  message->set_value(*decoded);
  return message;
}

std::string XorDeterministicCodec::encodeAction(const bool action) {
  return action ? "1" : "0";
}

absl::StatusOr<bool> XorDeterministicCodec::decodeAction(
    const absl::string_view bytes) {
  if (bytes == "0") {
    return false;
  }
  if (bytes == "1") {
    return true;
  }
  return absl::InvalidArgumentError("xor action bytes must be '0' or '1'");
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
XorDeterministicStateMachine::apply(
    const google::protobuf::Message& command,
    const int64_t /*logIndex*/) {
  const auto* boolCommand =
      dynamic_cast<const google::protobuf::BoolValue*>(&command);
  if (boolCommand == nullptr) {
    return absl::InvalidArgumentError("expected BoolValue command");
  }
  const bool next = stateValue() ^ boolCommand->value();
  state_.store(next ? 1 : 0);
  auto result = std::make_unique<google::protobuf::BoolValue>();
  result->set_value(next);
  return result;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
XorDeterministicStateMachine::buildSnapshot() const {
  auto snapshot = std::make_unique<google::protobuf::BoolValue>();
  snapshot->set_value(stateValue());
  return snapshot;
}

absl::Status XorDeterministicStateMachine::restoreSnapshot(
    const google::protobuf::Message& snapshot) {
  const auto* boolSnapshot =
      dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
  if (boolSnapshot == nullptr) {
    return absl::InvalidArgumentError("expected BoolValue snapshot");
  }
  state_.store(boolSnapshot->value() ? 1 : 0);
  return absl::OkStatus();
}

bool XorDeterministicStateMachine::stateValue() const {
  return state_.load() != 0;
}

absl::StatusOr<std::string> Mod7DeterministicCodec::encodeCommand(
    const google::protobuf::Message& command) const {
  const auto* intCommand =
      dynamic_cast<const google::protobuf::Int32Value*>(&command);
  if (intCommand == nullptr) {
    return absl::InvalidArgumentError("expected Int32Value command");
  }
  return encodeAction(intCommand->value());
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
Mod7DeterministicCodec::decodeCommand(const absl::string_view bytes) const {
  absl::StatusOr<int> decoded = decodeAction(bytes);
  if (!decoded.ok()) {
    return decoded.status();
  }
  auto message = std::make_unique<google::protobuf::Int32Value>();
  message->set_value(*decoded);
  return message;
}

absl::StatusOr<std::string> Mod7DeterministicCodec::encodeSnapshot(
    const google::protobuf::Message& snapshot) const {
  const auto* intSnapshot =
      dynamic_cast<const google::protobuf::Int32Value*>(&snapshot);
  if (intSnapshot == nullptr) {
    return absl::InvalidArgumentError("expected Int32Value snapshot");
  }
  return encodeAction(intSnapshot->value());
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
Mod7DeterministicCodec::decodeSnapshot(const absl::string_view bytes) const {
  absl::StatusOr<int> decoded = decodeAction(bytes);
  if (!decoded.ok()) {
    return decoded.status();
  }
  auto message = std::make_unique<google::protobuf::Int32Value>();
  message->set_value(*decoded);
  return message;
}

std::string Mod7DeterministicCodec::encodeAction(const int action) {
  const int normalized = Mod7DeterministicStateMachine::normalize(action);
  return std::to_string(normalized);
}

absl::StatusOr<int> Mod7DeterministicCodec::decodeAction(
    const absl::string_view bytes) {
  if (bytes.empty()) {
    return absl::InvalidArgumentError("mod7 action bytes must not be empty");
  }
  const char c = bytes[0];
  if (bytes.size() != 1 || c < '0' || c > '6') {
    return absl::InvalidArgumentError(
        "mod7 action bytes must be one char in ['0','6']");
  }
  return static_cast<int>(c - '0');
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
Mod7DeterministicStateMachine::apply(
    const google::protobuf::Message& command,
    const int64_t /*logIndex*/) {
  const auto* intCommand =
      dynamic_cast<const google::protobuf::Int32Value*>(&command);
  if (intCommand == nullptr) {
    return absl::InvalidArgumentError("expected Int32Value command");
  }
  const int next = normalize(stateValue() + intCommand->value());
  state_.store(next);
  auto result = std::make_unique<google::protobuf::Int32Value>();
  result->set_value(next);
  return result;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
Mod7DeterministicStateMachine::buildSnapshot() const {
  auto snapshot = std::make_unique<google::protobuf::Int32Value>();
  snapshot->set_value(stateValue());
  return snapshot;
}

absl::Status Mod7DeterministicStateMachine::restoreSnapshot(
    const google::protobuf::Message& snapshot) {
  const auto* intSnapshot =
      dynamic_cast<const google::protobuf::Int32Value*>(&snapshot);
  if (intSnapshot == nullptr) {
    return absl::InvalidArgumentError("expected Int32Value snapshot");
  }
  const int value = intSnapshot->value();
  if (value < 0 || value > 6) {
    return absl::InvalidArgumentError("snapshot value must be in [0, 6]");
  }
  state_.store(normalize(value));
  return absl::OkStatus();
}

int Mod7DeterministicStateMachine::stateValue() const {
  return state_.load();
}

int Mod7DeterministicStateMachine::normalize(const int value) {
  int normalized = value % 7;
  if (normalized < 0) {
    normalized += 7;
  }
  return normalized;
}

}  // namespace lumesof::braft_utils
