#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hash_state.h"

namespace lumesof::crypto::openssl {

/**
 * SHA-256 resumable hash state, serialized as a
 * `lumesof.crypto.v1.ResumableHashState` with a `MerkleDamgardState` member.
 *
 * Holds the state as plain values (chaining words, total input bytes, pending
 * block bytes), so it is independent of any `SHA256_CTX`. `parse` is the one
 * place a serialized state is validated; every state it returns, and every
 * state a hasher exports, satisfies the invariants it checks.
 *
 * Lifecycle: value snapshot created by `OpenSslResumableHasher::exportState()`
 * or `parse(...)`.
 *
 * Thread safety: immutable after construction; thread-safe.
 */
class OpenSslResumableHashState final : public IResumableHashState {
 public:
  /** Number of 32-bit words in the SHA-256 chaining value. */
  static constexpr std::size_t kChainingWordCount = 8;

  /** Block size of SHA-256 in bytes. */
  static constexpr std::size_t kBlockSize = 64;

  /**
   * Largest SHA-256 input in bytes plus one: FIPS 180-4 caps the message at
   * 2^64 - 1 bits, and the state carries a 64-bit bit count.
   */
  static constexpr std::uint64_t kMaxTotalInputBytesExclusive =
      std::uint64_t{1} << 61;

  using ChainingWords = std::array<std::uint32_t, kChainingWordCount>;

  /**
   * Builds a state from its parts. The caller guarantees the invariants
   * `parse` enforces; violating them throws `kInternalError`.
   */
  OpenSslResumableHashState(
      const ChainingWords& chainingWords,
      std::uint64_t totalInputBytes,
      std::vector<std::uint8_t> pendingBlockBytes);

  /**
   * Parses and validates a serialized `ResumableHashState`.
   *
   * Throws `CryptoException(kParseError)` when the payload does not parse,
   * `hash_scheme` is not `HASH_SCHEME_SHA256`, `merkle_damgard` is unset,
   * `chaining_value` is not 32 bytes, `pending_block_bytes` is 64 bytes or
   * longer, `total_input_bytes % 64` differs from the pending length, or
   * `total_input_bytes` exceeds the SHA-256 message limit.
   */
  [[nodiscard]] static std::unique_ptr<OpenSslResumableHashState> parse(
      ByteSpan serializedState);

  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view objectType() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view providerName() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view schemeName() const noexcept override;

  /** From IResumableHashState interface. */
  void serialize(
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;
  /** From IResumableHashState interface. */
  [[nodiscard]] std::vector<std::uint8_t> serializeBytes() const override;

  /** Returns the chaining value as host-order 32-bit words. */
  [[nodiscard]] const ChainingWords& chainingWords() const noexcept;

  /** Returns the number of input bytes absorbed, including pending ones. */
  [[nodiscard]] std::uint64_t totalInputBytes() const noexcept;

  /** Returns the absorbed but not yet compressed bytes. */
  [[nodiscard]] ByteSpan pendingBlockBytes() const noexcept;

 private:
  ChainingWords chainingWords_;
  std::uint64_t totalInputBytes_;
  std::vector<std::uint8_t> pendingBlockBytes_;
};

}  // namespace lumesof::crypto::openssl
