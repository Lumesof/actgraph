#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * Command codec adapter for MultiQueueCommand.
 *
 * Thread safety: stateless and thread-safe.
 */
class OpNetSubstrateCommandCodecAdapter final
    : public lumesof::braft_utils::ICommandCodec {
 public:
  std::string schemaRevision() const override;

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override;

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      absl::string_view bytes) const override;

  /**
   * From ICommandCodec. A MultiQueueCommand's type is the name of the set
   * field of its `operation` oneof (so the three kv_* operations, which share
   * one message type, are told apart); `operation_not_set` when none is set.
   * Any other message falls back to its descriptor name.
   */
  std::string commandTypeName(
      const google::protobuf::Message& command) const override;
};

/**
 * Snapshot codec adapter for MultiQueueSnapshotState.
 *
 * Thread safety: stateless and thread-safe.
 */
class OpNetSubstrateSnapshotCodecAdapter final
    : public lumesof::braft_utils::ISnapshotCodec {
 public:
  std::string schemaRevision() const override;

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override;

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      absl::string_view bytes) const override;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
