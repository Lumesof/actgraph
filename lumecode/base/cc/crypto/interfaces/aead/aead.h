#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

namespace lumesof::crypto {

/**
 * Immutable AEAD scheme factory.
 */
class IAeadScheme : public ICryptoObject {
 public:
  ~IAeadScheme() override = default;

  /** Returns required key length in bytes. */
  [[nodiscard]] virtual std::size_t keySize() const noexcept = 0;

  /** Returns required nonce length in bytes. */
  [[nodiscard]] virtual std::size_t nonceSize() const noexcept = 0;

  /** Returns authentication tag length in bytes. */
  [[nodiscard]] virtual std::size_t tagSize() const noexcept = 0;

  /** Creates an AEAD cipher worker for `key`. */
  [[nodiscard]] virtual std::unique_ptr<class IAeadCipher> createCipher(
      std::shared_ptr<ISymmetricKey> key) const = 0;
};

/**
 * AEAD encrypt/decrypt worker.
 */
class IAeadCipher : public ICryptoObject {
 public:
  ~IAeadCipher() override = default;

  [[nodiscard]] virtual std::size_t keySize() const noexcept = 0;
  [[nodiscard]] virtual std::size_t nonceSize() const noexcept = 0;
  [[nodiscard]] virtual std::size_t tagSize() const noexcept = 0;

  /** Returns ciphertext+tag size for a given plaintext length. */
  [[nodiscard]] virtual std::size_t ciphertextSize(
      std::size_t plaintextSize) const noexcept = 0;

  /** Returns upper bound plaintext size for ciphertext+tag length. */
  [[nodiscard]] virtual std::size_t maxPlaintextSize(
      std::size_t ciphertextAndTagSize) const noexcept = 0;

  /** Seals `plaintext` with `nonce` and `aad` into caller-provided output. */
  virtual void seal(
      ByteSpan plaintext,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /** Opens `ciphertextAndTag` with `nonce` and `aad` into output. */
  virtual void open(
      ByteSpan ciphertextAndTag,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /** Convenience wrapper for one-shot seal. */
  [[nodiscard]] std::vector<uint8_t> sealBytes(
      ByteSpan plaintext,
      ByteSpan nonce,
      ByteSpan aad) const {
    std::vector<uint8_t> output(ciphertextSize(plaintext.size()));
    std::size_t written = 0;
    seal(
        plaintext, nonce, aad, MutableByteSpan(output.data(), output.size()),
        &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "aead seal wrote past allocated output",
      });
    }
    output.resize(written);
    return output;
  }

  /** Convenience wrapper for one-shot open. */
  [[nodiscard]] std::vector<uint8_t> openBytes(
      ByteSpan ciphertextAndTag,
      ByteSpan nonce,
      ByteSpan aad) const {
    std::vector<uint8_t> output(maxPlaintextSize(ciphertextAndTag.size()));
    std::size_t written = 0;
    open(
        ciphertextAndTag,
        nonce,
        aad,
        MutableByteSpan(output.data(), output.size()),
        &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "aead open wrote past allocated output",
      });
    }
    output.resize(written);
    return output;
  }
};

/**
 * AEAD cipher that discloses an internal composition strategy.
 */
class IComposedAeadCipher : public IAeadCipher {
 public:
  ~IComposedAeadCipher() override = default;

  [[nodiscard]] virtual std::string compositionDescription() const = 0;
};

}  // namespace lumesof::crypto
