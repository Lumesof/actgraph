#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

namespace lumesof::crypto {

/**
 * Immutable signature scheme factory.
 */
class ISignatureScheme : public ICryptoObject {
 public:
  ~ISignatureScheme() override = default;

  /** Creates a signing worker for `key`. */
  [[nodiscard]] virtual std::unique_ptr<class ISigner> createSigner(
      std::shared_ptr<IPrivateKey> key) const = 0;

  /** Creates a verification worker for `key`. */
  [[nodiscard]] virtual std::unique_ptr<class IVerifier> createVerifier(
      std::shared_ptr<IPublicKey> key) const = 0;
};

/**
 * Stateful signing worker.
 */
class ISigner : public ICryptoObject {
 public:
  ~ISigner() override = default;

  /** Returns upper bound for signature output size in bytes. */
  [[nodiscard]] virtual std::size_t maxSignatureSize() const noexcept = 0;

  /** Resets signer state for a new operation. */
  virtual void reset() = 0;

  /** Adds bytes to the running sign operation. */
  virtual void update(ByteSpan data) = 0;

  /** Finalizes the running sign operation into caller-provided output. */
  virtual void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Computes one-shot signature into caller-provided output. */
  virtual void sign(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) = 0;

  /** Convenience wrapper that allocates output and finalizes signature. */
  [[nodiscard]] std::vector<uint8_t> finalBytes() {
    std::vector<uint8_t> output(maxSignatureSize());
    std::size_t written = 0;
    final(MutableByteSpan(output.data(), output.size()), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "signature final wrote past allocated output",
      });
    }

    output.resize(written);
    return output;
  }

  /** Convenience wrapper that allocates output and computes one-shot sign. */
  [[nodiscard]] std::vector<uint8_t> signBytes(ByteSpan data) {
    std::vector<uint8_t> output(maxSignatureSize());
    std::size_t written = 0;
    sign(data, MutableByteSpan(output.data(), output.size()), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "signature one-shot wrote past allocated output",
      });
    }

    output.resize(written);
    return output;
  }
};

/**
 * Stateful signature verification worker.
 */
class IVerifier : public ICryptoObject {
 public:
  ~IVerifier() override = default;

  /** Resets verifier state for a new operation. */
  virtual void reset() = 0;

  /** Adds bytes to the running verify operation. */
  virtual void update(ByteSpan data) = 0;

  /** Finalizes incremental verify against `signature`. */
  [[nodiscard]] virtual bool finalVerify(
      ByteSpan signature) = 0;

  /** One-shot verify over `data` and `signature`. */
  [[nodiscard]] virtual bool verify(
      ByteSpan data,
      ByteSpan signature) = 0;
};

/**
 * Signer that exposes composed digest signing dependencies.
 */
class IDigestSigner : public ISigner {
 public:
  ~IDigestSigner() override = default;

  /** Returns bound private key. */
  [[nodiscard]] virtual const IPrivateKey& privateKey() const noexcept = 0;

  /** Returns bound hash scheme. */
  [[nodiscard]] virtual const IHashScheme& hashScheme() const noexcept = 0;
};

/**
 * Verifier that exposes composed digest verification dependencies.
 */
class IDigestVerifier : public IVerifier {
 public:
  ~IDigestVerifier() override = default;

  /** Returns bound public key. */
  [[nodiscard]] virtual const IPublicKey& publicKey() const noexcept = 0;

  /** Returns bound hash scheme. */
  [[nodiscard]] virtual const IHashScheme& hashScheme() const noexcept = 0;
};

}  // namespace lumesof::crypto
