#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"

namespace lumesof::crypto {

/**
 * Immutable hash scheme interface.
 *
 * Lifecycle: provider-owned singleton-like scheme descriptor.
 *
 * Thread safety: expected to be thread-safe.
 */
class IHashScheme : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IHashScheme() override = default;

  /** Returns digest length in bytes for this scheme. */
  [[nodiscard]] virtual std::size_t digestSize() const noexcept = 0;

  /** Creates a mutable hasher worker bound to this scheme. */
  [[nodiscard]] virtual std::unique_ptr<class IHasher> createHasher() const = 0;
};

/**
 * Stateful hash worker interface.
 *
 * Lifecycle: short-lived operation object for incremental hashing.
 *
 * Thread safety: not thread-safe.
 */
class IHasher : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IHasher() override = default;

  /** Returns digest length in bytes for this worker's scheme. */
  [[nodiscard]] virtual std::size_t digestSize() const noexcept = 0;

  /** Resets worker state for a new digest operation. */
  virtual void reset() = 0;

  /** Adds input bytes to the running digest state. */
  virtual void update(ByteSpan data) = 0;

  /** Finalizes the running digest into caller-provided output buffer. */
  virtual void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Computes a one-shot digest into caller-provided output buffer. */
  virtual void digest(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Convenience wrapper that allocates output and finalizes digest. */
  [[nodiscard]] std::vector<uint8_t> finalBytes() {
    std::vector<uint8_t> output(digestSize());
    std::size_t written = 0;
    final(MutableByteSpan(output.data(), output.size()), &written);
    output.resize(written);
    return output;
  }

  /** Convenience wrapper that allocates output and computes one-shot digest. */
  [[nodiscard]] std::vector<uint8_t> digestBytes(ByteSpan data) {
    std::vector<uint8_t> output(digestSize());
    std::size_t written = 0;
    digest(data, MutableByteSpan(output.data(), output.size()), &written);
    output.resize(written);
    return output;
  }
};

}  // namespace lumesof::crypto
