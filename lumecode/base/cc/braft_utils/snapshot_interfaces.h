#pragma once

#include <memory>
#include <string>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>

namespace lumesof::braft_utils {

/**
 * Snapshot codec interface for state checkpoint payloads.
 *
 * Lifecycle: implemented by service-specific adapters and owned by the
 * service wrapper.
 *
 * Thread safety: implementations must be thread-safe for concurrent encode and
 * decode calls.
 */
class ISnapshotCodec {
 public:
  virtual ~ISnapshotCodec() = default;

  /**
   * Returns a schema revision identifier for offline compatibility testing.
   *
   * The revision is typically a commit hash or other build identifier.
   */
  virtual std::string schemaRevision() const = 0;

  /**
   * Encodes a typed snapshot message into canonical wire bytes.
   */
  virtual absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const = 0;

  /**
   * Decodes snapshot wire bytes into a typed snapshot message.
   */
  virtual absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
  decodeSnapshot(absl::string_view bytes) const = 0;
};

}  // namespace lumesof::braft_utils
