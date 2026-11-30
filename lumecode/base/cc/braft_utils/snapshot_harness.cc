#include "lumecode/base/cc/braft_utils/snapshot_harness.h"

#include <cstddef>
#include <memory>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/message.h>

namespace lumesof::braft_utils {
namespace {

absl::StatusOr<std::string> _serializeDeterministic(
    const google::protobuf::Message& message) {
  const size_t size = message.ByteSizeLong();
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream outputStream(bytes.data(), size);
  google::protobuf::io::CodedOutputStream codedOutput(&outputStream);
  codedOutput.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&codedOutput)) {
    return absl::InternalError("failed to serialize message deterministically");
  }
  if (codedOutput.HadError()) {
    return absl::InternalError("coded output stream reported an error");
  }
  return bytes;
}

absl::StatusOr<std::string> _buildSnapshotBytes(
    IDeterministicStateMachine* stateMachine,
    const absl::string_view machineName) {
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine->buildSnapshot();
  if (!snapshot.ok()) {
    return absl::Status(
        snapshot.status().code(),
        absl::StrFormat(
            "%s buildSnapshot failed: %s",
            machineName,
            snapshot.status().message()));
  }
  absl::StatusOr<std::string> snapshotBytes =
      _serializeDeterministic(*snapshot->get());
  if (!snapshotBytes.ok()) {
    return absl::Status(
        snapshotBytes.status().code(),
        absl::StrFormat(
            "%s snapshot serialization failed: %s",
            machineName,
            snapshotBytes.status().message()));
  }
  return snapshotBytes;
}

}  // namespace

absl::StatusOr<SnapshotReplayResult> SnapshotHarness::verifySnapshotAndReplay(
    IDeterministicStateMachine* snapshotSourceMachine,
    IDeterministicStateMachine* snapshotRestoreMachine,
    IDeterministicStateMachine* fullReplayMachine,
    const std::vector<const google::protobuf::Message*>& commands,
    const size_t snapshotCommandCount) const {
  if (snapshotSourceMachine == nullptr) {
    return absl::InvalidArgumentError("snapshotSourceMachine must not be null");
  }
  if (snapshotRestoreMachine == nullptr) {
    return absl::InvalidArgumentError("snapshotRestoreMachine must not be null");
  }
  if (fullReplayMachine == nullptr) {
    return absl::InvalidArgumentError("fullReplayMachine must not be null");
  }
  if (snapshotCommandCount > commands.size()) {
    return absl::InvalidArgumentError(
        "snapshotCommandCount must be <= commands.size()");
  }
  for (size_t i = 0; i < commands.size(); ++i) {
    if (commands[i] == nullptr) {
      return absl::InvalidArgumentError(
          absl::StrFormat("commands[%d] must not be null", i));
    }
  }

  for (size_t i = 0; i < snapshotCommandCount; ++i) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> sourceResult =
        snapshotSourceMachine->apply(
            *commands[i], static_cast<int64_t>(i) + 1);
    if (!sourceResult.ok()) {
      return absl::Status(
          sourceResult.status().code(),
          absl::StrFormat(
              "snapshotSourceMachine apply failed at index %d: %s",
              i,
              sourceResult.status().message()));
    }
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> fullResult =
        fullReplayMachine->apply(
            *commands[i], static_cast<int64_t>(i) + 1);
    if (!fullResult.ok()) {
      return absl::Status(
          fullResult.status().code(),
          absl::StrFormat(
              "fullReplayMachine apply failed at index %d: %s",
              i,
              fullResult.status().message()));
    }
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      snapshotSourceMachine->buildSnapshot();
  if (!snapshot.ok()) {
    return absl::Status(
        snapshot.status().code(),
        absl::StrFormat(
            "snapshotSourceMachine buildSnapshot failed: %s",
            snapshot.status().message()));
  }
  absl::Status restoreStatus =
      snapshotRestoreMachine->restoreSnapshot(*snapshot->get());
  if (!restoreStatus.ok()) {
    return absl::Status(
        restoreStatus.code(),
        absl::StrFormat(
            "snapshotRestoreMachine restoreSnapshot failed: %s",
            restoreStatus.message()));
  }

  for (size_t i = snapshotCommandCount; i < commands.size(); ++i) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> restoreResult =
        snapshotRestoreMachine->apply(
            *commands[i], static_cast<int64_t>(i) + 1);
    if (!restoreResult.ok()) {
      return absl::Status(
          restoreResult.status().code(),
          absl::StrFormat(
              "snapshotRestoreMachine apply failed at index %d: %s",
              i,
              restoreResult.status().message()));
    }
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> fullResult =
        fullReplayMachine->apply(
            *commands[i], static_cast<int64_t>(i) + 1);
    if (!fullResult.ok()) {
      return absl::Status(
          fullResult.status().code(),
          absl::StrFormat(
              "fullReplayMachine apply failed at index %d: %s",
              i,
              fullResult.status().message()));
    }

    absl::StatusOr<std::string> restoreResultBytes =
        _serializeDeterministic(*restoreResult->get());
    if (!restoreResultBytes.ok()) {
      return restoreResultBytes.status();
    }
    absl::StatusOr<std::string> fullResultBytes =
        _serializeDeterministic(*fullResult->get());
    if (!fullResultBytes.ok()) {
      return fullResultBytes.status();
    }
    if (*restoreResultBytes != *fullResultBytes) {
      return absl::FailedPreconditionError(
          absl::StrFormat("tail replay result mismatch at index %d", i));
    }
  }

  absl::StatusOr<std::string> snapshotPlusTailBytes =
      _buildSnapshotBytes(snapshotRestoreMachine, "snapshotRestoreMachine");
  if (!snapshotPlusTailBytes.ok()) {
    return snapshotPlusTailBytes.status();
  }
  absl::StatusOr<std::string> fullReplayBytes =
      _buildSnapshotBytes(fullReplayMachine, "fullReplayMachine");
  if (!fullReplayBytes.ok()) {
    return fullReplayBytes.status();
  }
  if (*snapshotPlusTailBytes != *fullReplayBytes) {
    return absl::FailedPreconditionError(
        "snapshot+tail final snapshot does not match full replay");
  }

  return SnapshotReplayResult{
      .snapshotPlusTailBytes = *snapshotPlusTailBytes,
      .fullReplayBytes = *fullReplayBytes,
  };
}

}  // namespace lumesof::braft_utils
