#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>

namespace lumesof::braft_utils {

/**
 * Command codec interface for replicated command payloads.
 *
 * Lifecycle: implemented by service-specific adapters and owned by the
 * service wrapper.
 *
 * Thread safety: implementations must be thread-safe for concurrent encode and
 * decode calls.
 */
class ICommandCodec {
 public:
  virtual ~ICommandCodec() = default;

  /**
   * Returns a schema revision identifier for offline compatibility testing.
   *
   * The revision is typically a commit hash or other build identifier.
   */
  virtual std::string schemaRevision() const = 0;

  /**
   * Encodes a typed command message into canonical wire bytes.
   */
  virtual absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const = 0;

  /**
   * Decodes command wire bytes into a typed command message.
   */
  virtual absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  decodeCommand(absl::string_view bytes) const = 0;

  /**
   * Returns the type name of an already decoded command, the key its apply
   * latency is recorded under (DeterministicStateMachineAdapter, design §10).
   *
   * `command` is a message this codec's decodeCommand returned. The name
   * should come from a small fixed set (one per command kind), since each
   * distinct name gets its own metric. The default returns the message's
   * descriptor name; a codec whose commands share one message type and
   * differ by a oneof case overrides it.
   */
  virtual std::string commandTypeName(
      const google::protobuf::Message& command) const {
    return std::string(command.GetDescriptor()->name());
  }
};

}  // namespace lumesof::braft_utils
