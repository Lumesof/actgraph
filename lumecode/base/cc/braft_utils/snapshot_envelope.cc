#include "lumecode/base/cc/braft_utils/snapshot_envelope.h"

#include <cstdint>
#include <limits>
#include <string>

#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"

#include "lumecode/base/cc/braft_utils/determinism_digest.h"

namespace lumesof::braft_utils {
namespace {

inline constexpr char kSnapshotEnvelopeMagic[] = "BSNP";
inline constexpr size_t kSnapshotEnvelopeMagicSize = 4;
inline constexpr size_t kSha256HexSize = 64;

void _appendUint32(const uint32_t value, std::string* out) {
  for (int shift = 0; shift < 32; shift += 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xFFu));
  }
}

void _appendUint64(const uint64_t value, std::string* out) {
  for (int shift = 0; shift < 64; shift += 8) {
    out->push_back(static_cast<char>((value >> shift) & 0xFFu));
  }
}

void _appendInt64(const int64_t value, std::string* out) {
  _appendUint64(static_cast<uint64_t>(value), out);
}

absl::StatusOr<uint32_t> _readUint32(
    absl::string_view bytes,
    size_t* cursor) {
  if (*cursor + sizeof(uint32_t) > bytes.size()) {
    return absl::InvalidArgumentError("snapshot envelope is truncated");
  }
  uint32_t value = 0;
  for (int shift = 0; shift < 32; shift += 8) {
    value |= static_cast<uint32_t>(
                 static_cast<unsigned char>(bytes[*cursor + shift / 8]))
             << shift;
  }
  *cursor += sizeof(uint32_t);
  return value;
}

absl::StatusOr<uint64_t> _readUint64(
    absl::string_view bytes,
    size_t* cursor) {
  if (*cursor + sizeof(uint64_t) > bytes.size()) {
    return absl::InvalidArgumentError("snapshot envelope is truncated");
  }
  uint64_t value = 0;
  for (int shift = 0; shift < 64; shift += 8) {
    value |= static_cast<uint64_t>(
                 static_cast<unsigned char>(bytes[*cursor + shift / 8]))
             << shift;
  }
  *cursor += sizeof(uint64_t);
  return value;
}

absl::StatusOr<int64_t> _readInt64(
    absl::string_view bytes,
    size_t* cursor) {
  absl::StatusOr<uint64_t> value = _readUint64(bytes, cursor);
  if (!value.ok()) {
    return value.status();
  }
  return static_cast<int64_t>(*value);
}

absl::Status _validateEnvelope(const SnapshotEnvelope& envelope) {
  if (envelope.snapshotVersion == 0) {
    return absl::InvalidArgumentError("snapshotVersion must be > 0");
  }
  if (envelope.lastAppliedIndex < 0) {
    return absl::InvalidArgumentError("lastAppliedIndex must be >= 0");
  }
  if (envelope.lastAppliedTerm < 0) {
    return absl::InvalidArgumentError("lastAppliedTerm must be >= 0");
  }
  if (envelope.checksum.size() != kSha256HexSize) {
    return absl::InvalidArgumentError(
        "checksum must be a 64-char lowercase SHA-256 hex string");
  }
  return absl::OkStatus();
}

}  // namespace

absl::StatusOr<std::string> computeSha256DigestHex(const absl::string_view bytes) {
  return computeDeterminismDigest(bytes);
}

absl::StatusOr<SnapshotEnvelope> buildSnapshotEnvelope(
    const absl::string_view payloadBytes,
    const int64_t lastAppliedIndex,
    const int64_t lastAppliedTerm) {
  absl::StatusOr<std::string> checksum = computeSha256DigestHex(payloadBytes);
  if (!checksum.ok()) {
    return checksum.status();
  }
  SnapshotEnvelope envelope{
      .snapshotVersion = kSnapshotEnvelopeVersion,
      .lastAppliedIndex = lastAppliedIndex,
      .lastAppliedTerm = lastAppliedTerm,
      .checksum = *checksum,
      .payloadBytes = std::string(payloadBytes),
  };
  const absl::Status validationStatus = _validateEnvelope(envelope);
  if (!validationStatus.ok()) {
    return validationStatus;
  }
  return envelope;
}

absl::StatusOr<std::string> encodeSnapshotEnvelope(
    const SnapshotEnvelope& envelope) {
  const absl::Status validationStatus = _validateEnvelope(envelope);
  if (!validationStatus.ok()) {
    return validationStatus;
  }
  if (envelope.payloadBytes.size() >
      static_cast<size_t>(std::numeric_limits<uint64_t>::max())) {
    return absl::InvalidArgumentError("payloadBytes exceeds uint64_t size");
  }

  std::string bytes;
  bytes.reserve(
      kSnapshotEnvelopeMagicSize + sizeof(uint32_t) + sizeof(int64_t) * 2 +
      sizeof(uint32_t) + sizeof(uint64_t) + envelope.checksum.size() +
      envelope.payloadBytes.size());

  bytes.append(kSnapshotEnvelopeMagic, kSnapshotEnvelopeMagicSize);
  _appendUint32(envelope.snapshotVersion, &bytes);
  _appendInt64(envelope.lastAppliedIndex, &bytes);
  _appendInt64(envelope.lastAppliedTerm, &bytes);
  _appendUint32(static_cast<uint32_t>(envelope.checksum.size()), &bytes);
  _appendUint64(static_cast<uint64_t>(envelope.payloadBytes.size()), &bytes);
  bytes.append(envelope.checksum);
  bytes.append(envelope.payloadBytes);
  return bytes;
}

absl::StatusOr<SnapshotEnvelope> decodeSnapshotEnvelope(const absl::string_view bytes) {
  if (bytes.size() <
      kSnapshotEnvelopeMagicSize + sizeof(uint32_t) + sizeof(int64_t) * 2 +
          sizeof(uint32_t) + sizeof(uint64_t)) {
    return absl::InvalidArgumentError("snapshot envelope is too small");
  }
  if (bytes.substr(0, kSnapshotEnvelopeMagicSize) !=
      absl::string_view(kSnapshotEnvelopeMagic, kSnapshotEnvelopeMagicSize)) {
    return absl::InvalidArgumentError("snapshot envelope has invalid magic");
  }

  size_t cursor = kSnapshotEnvelopeMagicSize;
  absl::StatusOr<uint32_t> snapshotVersion = _readUint32(bytes, &cursor);
  if (!snapshotVersion.ok()) {
    return snapshotVersion.status();
  }
  absl::StatusOr<int64_t> lastAppliedIndex = _readInt64(bytes, &cursor);
  if (!lastAppliedIndex.ok()) {
    return lastAppliedIndex.status();
  }
  absl::StatusOr<int64_t> lastAppliedTerm = _readInt64(bytes, &cursor);
  if (!lastAppliedTerm.ok()) {
    return lastAppliedTerm.status();
  }
  absl::StatusOr<uint32_t> checksumSize = _readUint32(bytes, &cursor);
  if (!checksumSize.ok()) {
    return checksumSize.status();
  }
  absl::StatusOr<uint64_t> payloadSize = _readUint64(bytes, &cursor);
  if (!payloadSize.ok()) {
    return payloadSize.status();
  }

  if (*checksumSize > bytes.size() - cursor) {
    return absl::InvalidArgumentError("snapshot envelope checksum is truncated");
  }
  if (*payloadSize >
      static_cast<uint64_t>(bytes.size() - cursor - *checksumSize)) {
    return absl::InvalidArgumentError("snapshot envelope payload is truncated");
  }

  const absl::string_view checksumView = bytes.substr(cursor, *checksumSize);
  cursor += *checksumSize;
  const absl::string_view payloadView =
      bytes.substr(cursor, static_cast<size_t>(*payloadSize));
  cursor += static_cast<size_t>(*payloadSize);
  if (cursor != bytes.size()) {
    return absl::InvalidArgumentError(
        "snapshot envelope has trailing bytes");
  }

  SnapshotEnvelope envelope{
      .snapshotVersion = *snapshotVersion,
      .lastAppliedIndex = *lastAppliedIndex,
      .lastAppliedTerm = *lastAppliedTerm,
      .checksum = std::string(checksumView),
      .payloadBytes = std::string(payloadView),
  };
  const absl::Status validationStatus = _validateEnvelope(envelope);
  if (!validationStatus.ok()) {
    return validationStatus;
  }
  return envelope;
}

}  // namespace lumesof::braft_utils
