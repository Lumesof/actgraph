#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"

#include <memory>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr char kSchemaRevision[] = "opnet-substrate-v1";

// The type name of a MultiQueueCommand with no operation set.
constexpr char kOperationNotSet[] = "operation_not_set";

}  // namespace

std::string OpNetSubstrateCommandCodecAdapter::schemaRevision() const {
  return kSchemaRevision;
}

absl::StatusOr<std::string> OpNetSubstrateCommandCodecAdapter::encodeCommand(
    const google::protobuf::Message& command) const {
  const auto* typedCommand =
      dynamic_cast<
          const state_machine::MultiQueueCommand*>(&command);
  if (typedCommand == nullptr) {
    return absl::InvalidArgumentError(
        "OpNetSubstrateCommandCodecAdapter expected MultiQueueCommand");
  }
  std::string bytes;
  if (!typedCommand->SerializeToString(&bytes)) {
    return absl::InternalError("failed to serialize MultiQueueCommand");
  }
  return bytes;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
OpNetSubstrateCommandCodecAdapter::decodeCommand(const absl::string_view bytes)
    const {
  auto command = std::make_unique<state_machine::MultiQueueCommand>();
  if (!command->ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
    return absl::InvalidArgumentError("failed to parse MultiQueueCommand bytes");
  }
  return command;
}

std::string OpNetSubstrateCommandCodecAdapter::commandTypeName(
    const google::protobuf::Message& command) const {
  const auto* typedCommand =
      dynamic_cast<const state_machine::MultiQueueCommand*>(&command);
  if (typedCommand == nullptr) {
    return ICommandCodec::commandTypeName(command);
  }
  static const google::protobuf::OneofDescriptor* const operation =
      state_machine::MultiQueueCommand::descriptor()->FindOneofByName(
          "operation");
  const google::protobuf::FieldDescriptor* const field =
      typedCommand->GetReflection()->GetOneofFieldDescriptor(
          *typedCommand, operation);
  if (field == nullptr) {
    return kOperationNotSet;
  }
  return std::string(field->name());
}

std::string OpNetSubstrateSnapshotCodecAdapter::schemaRevision() const {
  return kSchemaRevision;
}

absl::StatusOr<std::string> OpNetSubstrateSnapshotCodecAdapter::encodeSnapshot(
    const google::protobuf::Message& snapshot) const {
  const auto* typedSnapshot =
      dynamic_cast<
          const state_machine::MultiQueueSnapshotState*>(&snapshot);
  if (typedSnapshot == nullptr) {
    return absl::InvalidArgumentError(
        "OpNetSubstrateSnapshotCodecAdapter expected MultiQueueSnapshotState");
  }
  std::string bytes;
  if (!typedSnapshot->SerializeToString(&bytes)) {
    return absl::InternalError(
        "failed to serialize MultiQueueSnapshotState");
  }
  return bytes;
}

absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
OpNetSubstrateSnapshotCodecAdapter::decodeSnapshot(
    const absl::string_view bytes) const {
  auto snapshot =
      std::make_unique<state_machine::MultiQueueSnapshotState>();
  if (!snapshot->ParseFromArray(bytes.data(), static_cast<int>(bytes.size()))) {
    return absl::InvalidArgumentError(
        "failed to parse MultiQueueSnapshotState bytes");
  }
  return snapshot;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
