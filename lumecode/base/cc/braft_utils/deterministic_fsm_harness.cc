#include "lumecode/base/cc/braft_utils/deterministic_fsm_harness.h"

#include <cstddef>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_format.h"
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/determinism_digest.h"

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

absl::Status _validateInputs(
    const std::vector<IDeterministicStateMachine*>& stateMachines,
    const std::vector<const google::protobuf::Message*>& commands) {
  if (stateMachines.empty()) {
    return absl::InvalidArgumentError("stateMachines must not be empty");
  }
  for (size_t i = 0; i < stateMachines.size(); ++i) {
    if (stateMachines[i] == nullptr) {
      return absl::InvalidArgumentError(
          absl::StrFormat("stateMachines[%d] must not be null", i));
    }
  }
  for (size_t i = 0; i < commands.size(); ++i) {
    if (commands[i] == nullptr) {
      return absl::InvalidArgumentError(
          absl::StrFormat("commands[%d] must not be null", i));
    }
  }
  return absl::OkStatus();
}

}  // namespace

absl::StatusOr<DeterministicTraceResult> DeterministicFsmHarness::runAndVerify(
    const std::vector<IDeterministicStateMachine*>& stateMachines,
    const std::vector<const google::protobuf::Message*>& commands) const {
  absl::Status validationStatus = _validateInputs(stateMachines, commands);
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  DeterministicTraceResult result;
  result.applyResultDigestByCommand.reserve(commands.size());

  for (size_t commandIndex = 0; commandIndex < commands.size(); ++commandIndex) {
    std::string expectedResultDigest;
    bool expectedDigestSet = false;
    for (size_t replicaIndex = 0; replicaIndex < stateMachines.size();
         ++replicaIndex) {
      absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applyResult =
          stateMachines[replicaIndex]->apply(
              *commands[commandIndex], static_cast<int64_t>(commandIndex) + 1);
      if (!applyResult.ok()) {
        return absl::Status(
            applyResult.status().code(),
            absl::StrFormat(
                "apply failed at command index %d replica index %d: %s",
                commandIndex,
                replicaIndex,
                applyResult.status().message()));
      }
      absl::StatusOr<std::string> resultBytes =
          _serializeDeterministic(*applyResult->get());
      if (!resultBytes.ok()) {
        return absl::Status(
            resultBytes.status().code(),
            absl::StrFormat(
                "failed to serialize apply result at command index %d replica "
                "index %d: %s",
                commandIndex,
                replicaIndex,
                resultBytes.status().message()));
      }
      absl::StatusOr<std::string> resultDigest =
          computeDeterminismDigest(*resultBytes);
      if (!resultDigest.ok()) {
        return absl::Status(
            resultDigest.status().code(),
            absl::StrFormat(
                "failed to hash apply result at command index %d replica "
                "index %d: %s",
                commandIndex,
                replicaIndex,
                resultDigest.status().message()));
      }
      if (!expectedDigestSet) {
        expectedResultDigest = *resultDigest;
        expectedDigestSet = true;
        result.applyResultDigestByCommand.push_back(*resultDigest);
        continue;
      }
      if (*resultDigest != expectedResultDigest) {
        return absl::FailedPreconditionError(
            absl::StrFormat(
                "non-deterministic apply result at command index %d replica "
                "index %d",
                commandIndex,
                replicaIndex));
      }
    }
  }

  result.finalSnapshotBytesByReplica.reserve(stateMachines.size());
  result.finalSnapshotDigestByReplica.reserve(stateMachines.size());

  std::string expectedSnapshotDigest;
  bool expectedSnapshotDigestSet = false;
  for (size_t replicaIndex = 0; replicaIndex < stateMachines.size();
       ++replicaIndex) {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        stateMachines[replicaIndex]->buildSnapshot();
    if (!snapshot.ok()) {
      return absl::Status(
          snapshot.status().code(),
          absl::StrFormat(
              "buildSnapshot failed at replica index %d: %s",
              replicaIndex,
              snapshot.status().message()));
    }
    absl::StatusOr<std::string> snapshotBytes =
        _serializeDeterministic(*snapshot->get());
    if (!snapshotBytes.ok()) {
      return absl::Status(
          snapshotBytes.status().code(),
          absl::StrFormat(
              "failed to serialize snapshot at replica index %d: %s",
              replicaIndex,
              snapshotBytes.status().message()));
    }
    absl::StatusOr<std::string> snapshotDigest =
        computeDeterminismDigest(*snapshotBytes);
    if (!snapshotDigest.ok()) {
      return absl::Status(
          snapshotDigest.status().code(),
          absl::StrFormat(
              "failed to hash snapshot at replica index %d: %s",
              replicaIndex,
              snapshotDigest.status().message()));
    }
    if (!expectedSnapshotDigestSet) {
      expectedSnapshotDigest = *snapshotDigest;
      expectedSnapshotDigestSet = true;
    } else if (*snapshotDigest != expectedSnapshotDigest) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "non-deterministic final snapshot at replica index %d",
              replicaIndex));
    }
    result.finalSnapshotBytesByReplica.push_back(*snapshotBytes);
    result.finalSnapshotDigestByReplica.push_back(*snapshotDigest);
  }

  return result;
}

}  // namespace lumesof::braft_utils
