#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_state.h"

#include <cstddef>
#include <cstdint>
#include <limits>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/resumable_hash_state.pb.h"

namespace lumesof::crypto::openssl {
namespace {

using ::lumesof::crypto::v1::HASH_SCHEME_SHA256;
using ::lumesof::crypto::v1::MerkleDamgardState;
using ::lumesof::crypto::v1::ResumableHashState;

constexpr std::string_view kProviderName = "openssl";
constexpr std::string_view kSchemeName = "SHA-256";

/** Bytes per chaining word in the encoding. */
constexpr std::size_t kBytesPerWord = 4;

/** Serialized chaining value length: eight big-endian 32-bit words. */
constexpr std::size_t kChainingValueBytes =
    OpenSslResumableHashState::kChainingWordCount * kBytesPerWord;

/** Bits per byte, for big-endian word packing. */
constexpr unsigned kBitsPerByte = 8;

/** Mask selecting the low byte of a word. */
constexpr std::uint32_t kLowByteMask = 0xFFU;

[[noreturn]] void rejectState(std::string_view reason) {
  ABSL_LOG(WARNING) << "rejecting serialized resumable hash state"
                    << " provider=" << kProviderName
                    << " scheme=" << kSchemeName << " reason=" << reason;
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kParseError,
      .message = "invalid resumable hash state: " + std::string(reason),
      .provider = std::string(kProviderName),
      .scheme = std::string(kSchemeName),
  });
}

[[noreturn]] void throwInternal(std::string_view reason) {
  ABSL_LOG(ERROR) << "resumable hash state invariant violated"
                  << " provider=" << kProviderName
                  << " scheme=" << kSchemeName << " reason=" << reason;
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kInternalError,
      .message = "resumable hash state invariant violated: " +
          std::string(reason),
      .provider = std::string(kProviderName),
      .scheme = std::string(kSchemeName),
  });
}

/** Returns the reason the parts violate the state invariants, or empty. */
std::string_view invariantViolation(
    std::uint64_t totalInputBytes, std::size_t pendingLength) {
  if (pendingLength >= OpenSslResumableHashState::kBlockSize) {
    return "pending_block_bytes is not shorter than the block size";
  }
  if (totalInputBytes % OpenSslResumableHashState::kBlockSize !=
      pendingLength) {
    return "total_input_bytes modulo the block size differs from the "
           "pending_block_bytes length";
  }
  if (totalInputBytes >=
      OpenSslResumableHashState::kMaxTotalInputBytesExclusive) {
    return "total_input_bytes exceeds the SHA-256 message limit";
  }
  return {};
}

std::string encodeChainingValue(
    const OpenSslResumableHashState::ChainingWords& words) {
  std::string out;
  out.reserve(kChainingValueBytes);
  for (const std::uint32_t word : words) {
    for (std::size_t shift = kBytesPerWord; shift > 0; --shift) {
      out.push_back(static_cast<char>(
          (word >> ((shift - 1) * kBitsPerByte)) & kLowByteMask));
    }
  }
  return out;
}

OpenSslResumableHashState::ChainingWords decodeChainingValue(
    std::string_view bytes) {
  OpenSslResumableHashState::ChainingWords words{};
  for (std::size_t i = 0; i < words.size(); ++i) {
    std::uint32_t word = 0;
    for (std::size_t j = 0; j < kBytesPerWord; ++j) {
      word = (word << kBitsPerByte) |
          static_cast<std::uint8_t>(bytes[i * kBytesPerWord + j]);
    }
    words[i] = word;
  }
  return words;
}

ResumableHashState toProto(const OpenSslResumableHashState& state) {
  ResumableHashState proto;
  proto.set_hash_scheme(HASH_SCHEME_SHA256);
  MerkleDamgardState* merkleDamgard = proto.mutable_merkle_damgard();
  merkleDamgard->set_chaining_value(
      encodeChainingValue(state.chainingWords()));
  merkleDamgard->set_total_input_bytes(state.totalInputBytes());
  const ByteSpan pending = state.pendingBlockBytes();
  merkleDamgard->set_pending_block_bytes(
      std::string(pending.begin(), pending.end()));
  return proto;
}

}  // namespace

OpenSslResumableHashState::OpenSslResumableHashState(
    const ChainingWords& chainingWords,
    std::uint64_t totalInputBytes,
    std::vector<std::uint8_t> pendingBlockBytes)
    : chainingWords_(chainingWords),
      totalInputBytes_(totalInputBytes),
      pendingBlockBytes_(std::move(pendingBlockBytes)) {
  const std::string_view violation =
      invariantViolation(totalInputBytes_, pendingBlockBytes_.size());
  if (!violation.empty()) {
    throwInternal(violation);
  }
}

std::unique_ptr<OpenSslResumableHashState> OpenSslResumableHashState::parse(
    ByteSpan serializedState) {
  if (serializedState.size() >
      static_cast<std::size_t>(std::numeric_limits<int>::max())) {
    rejectState("payload is too large to parse");
  }
  ResumableHashState proto;
  if (!proto.ParseFromArray(
          serializedState.data(), static_cast<int>(serializedState.size()))) {
    rejectState("payload does not parse as ResumableHashState");
  }
  if (proto.hash_scheme() != HASH_SCHEME_SHA256) {
    rejectState("hash_scheme is not HASH_SCHEME_SHA256");
  }
  if (!proto.has_merkle_damgard()) {
    rejectState("merkle_damgard is unset");
  }
  const MerkleDamgardState& merkleDamgard = proto.merkle_damgard();
  if (merkleDamgard.chaining_value().size() != kChainingValueBytes) {
    rejectState("chaining_value is not 32 bytes");
  }
  const std::string& pending = merkleDamgard.pending_block_bytes();
  const std::string_view violation =
      invariantViolation(merkleDamgard.total_input_bytes(), pending.size());
  if (!violation.empty()) {
    rejectState(violation);
  }
  return std::make_unique<OpenSslResumableHashState>(
      decodeChainingValue(merkleDamgard.chaining_value()),
      merkleDamgard.total_input_bytes(),
      std::vector<std::uint8_t>(pending.begin(), pending.end()));
}

std::string_view OpenSslResumableHashState::objectType() const noexcept {
  return "resumable-hash-state";
}

std::string_view OpenSslResumableHashState::providerName() const noexcept {
  return kProviderName;
}

std::string_view OpenSslResumableHashState::schemeName() const noexcept {
  return kSchemeName;
}

void OpenSslResumableHashState::serialize(
    MutableByteSpan out, std::size_t* bytesWritten) const {
  const ResumableHashState proto = toProto(*this);
  const std::size_t required = proto.ByteSizeLong();
  if (out.size() < required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "resumable hash state output buffer too small",
        .provider = std::string(kProviderName),
        .scheme = std::string(kSchemeName),
        .requiredOutputSize = required,
    });
  }
  if (!proto.SerializeToArray(out.data(), static_cast<int>(required))) {
    ABSL_LOG(ERROR) << "ResumableHashState serialization failed"
                    << " provider=" << kProviderName
                    << " scheme=" << kSchemeName;
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kEncodingError,
        .message = "ResumableHashState serialization failed",
        .provider = std::string(kProviderName),
        .scheme = std::string(kSchemeName),
    });
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = required;
  }
}

std::vector<std::uint8_t> OpenSslResumableHashState::serializeBytes() const {
  std::vector<std::uint8_t> output(toProto(*this).ByteSizeLong());
  std::size_t written = 0;
  serialize(MutableByteSpan(output.data(), output.size()), &written);
  output.resize(written);
  return output;
}

const OpenSslResumableHashState::ChainingWords&
OpenSslResumableHashState::chainingWords() const noexcept {
  return chainingWords_;
}

std::uint64_t OpenSslResumableHashState::totalInputBytes() const noexcept {
  return totalInputBytes_;
}

ByteSpan OpenSslResumableHashState::pendingBlockBytes() const noexcept {
  return ByteSpan(pendingBlockBytes_.data(), pendingBlockBytes_.size());
}

}  // namespace lumesof::crypto::openssl
