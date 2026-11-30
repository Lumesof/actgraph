#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_bytes.h"
#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"

namespace lumesof::crypto {

/**
 * Stateful message authentication worker.
 *
 * Lifecycle: short-lived operation object for incremental tag computation.
 *
 * Thread safety: not thread-safe.
 */
class IMac : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IMac() override = default;

  /** Returns tag length in bytes for this MAC worker. */
  [[nodiscard]] virtual std::size_t tagSize() const noexcept = 0;

  /** Resets worker state for a new MAC operation. */
  virtual void reset() = 0;

  /** Adds input bytes to the running MAC state. */
  virtual void update(ByteSpan data) = 0;

  /** Finalizes the running MAC into caller-provided output buffer. */
  virtual void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Computes one-shot MAC into caller-provided output buffer. */
  virtual void mac(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Convenience wrapper that allocates output and finalizes MAC. */
  [[nodiscard]] std::vector<uint8_t> finalBytes() {
    std::vector<uint8_t> output(tagSize());
    std::size_t written = 0;
    final(MutableByteSpan(output.data(), output.size()), &written);
    output.resize(written);
    return output;
  }

  /** Convenience wrapper that allocates output and computes one-shot MAC. */
  [[nodiscard]] std::vector<uint8_t> macBytes(ByteSpan data) {
    std::vector<uint8_t> output(tagSize());
    std::size_t written = 0;
    mac(data, MutableByteSpan(output.data(), output.size()), &written);
    output.resize(written);
    return output;
  }
};

/**
 * HMAC worker interface bound to a specific hash scheme.
 *
 * Lifecycle: same as IMac.
 *
 * Thread safety: not thread-safe.
 */
class IHmac : public IMac {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IHmac() override = default;

  /** Returns hash scheme used by this HMAC worker. */
  [[nodiscard]] virtual const IHashScheme& hashScheme() const noexcept = 0;
};

/**
 * Factory for creating HMAC workers.
 *
 * Lifecycle: provider-owned object with deterministic scheme behavior.
 *
 * Thread safety: expected to be thread-safe.
 */
class IHmacFactory : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IHmacFactory() override = default;

  /** Creates an HMAC worker bound to `hashScheme` and `key`. */
  [[nodiscard]] virtual std::unique_ptr<IHmac> createHmac(
      std::shared_ptr<IHashScheme> hashScheme,
      CryptoBytes key) const = 0;
};

}  // namespace lumesof::crypto
