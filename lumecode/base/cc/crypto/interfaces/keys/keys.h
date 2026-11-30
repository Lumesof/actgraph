#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_bytes.h"
#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"

namespace lumesof::crypto {

/**
 * Canonical key algorithm families.
 */
enum class KeyAlgorithm {
  kUnknown,
  kRsa,
  kEcdsa,
  kEd25519,
  kX25519,
  kAes,
  kHmac,
};

/**
 * Shared key metadata contract.
 */
class IKeyMaterial : public ICryptoObject {
 public:
  ~IKeyMaterial() override = default;

  /** Returns the key algorithm family. */
  [[nodiscard]] virtual KeyAlgorithm keyAlgorithm() const noexcept = 0;

  /** Returns the key size in bytes where applicable. */
  [[nodiscard]] virtual std::size_t getKeySize() const noexcept = 0;
};

/**
 * Export interface for public keys.
 */
class IPublicKey : public IKeyMaterial {
 public:
  ~IPublicKey() override = default;

  /** Returns encoded SPKI size for `format`. */
  [[nodiscard]] virtual std::size_t subjectPublicKeyInfoSize(
      KeyFormat format) const = 0;

  /** Exports SPKI bytes into caller-provided output buffer. */
  virtual void exportSubjectPublicKeyInfo(
      KeyFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /** Convenience wrapper for SPKI export. */
  [[nodiscard]] std::vector<uint8_t> exportSubjectPublicKeyInfoBytes(
      KeyFormat format) const {
    std::vector<uint8_t> output(subjectPublicKeyInfoSize(format));
    std::size_t written = 0;
    exportSubjectPublicKeyInfo(
        format, MutableByteSpan(output.data(), output.size()), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "public key export wrote past allocated output",
      });
    }

    output.resize(written);
    return output;
  }
};

/**
 * Export interface for private keys.
 */
class IPrivateKey : public IKeyMaterial {
 public:
  ~IPrivateKey() override = default;

  /** Returns associated public key. */
  [[nodiscard]] virtual std::shared_ptr<IPublicKey> getPubKey() const = 0;

  /** Returns PKCS#8 encoded size for `format`. */
  [[nodiscard]] virtual std::size_t pkcs8Size(KeyFormat format) const = 0;

  /** Exports PKCS#8 bytes into caller-provided output buffer. */
  virtual void exportPkcs8(
      KeyFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /** Convenience wrapper for PKCS#8 export. */
  [[nodiscard]] CryptoBytes exportPkcs8Bytes(
      KeyFormat format) const {
    CryptoBytes output(pkcs8Size(format));
    std::size_t written = 0;
    exportPkcs8(format, output.mutableByteSpan(), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "private key export wrote past allocated output",
      });
    }

    output.resize(written);
    return output;
  }
};

/**
 * Export interface for symmetric keys.
 */
class ISymmetricKey : public IKeyMaterial {
 public:
  ~ISymmetricKey() override = default;

  /** Exports raw key bytes into caller-provided output buffer. */
  virtual void exportKey(
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /** Convenience wrapper for raw key export. */
  [[nodiscard]] CryptoBytes exportKeyBytes() const {
    CryptoBytes output(getKeySize());
    std::size_t written = 0;
    exportKey(output.mutableByteSpan(), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "symmetric key export wrote past allocated output",
      });
    }

    output.resize(written);
    return output;
  }
};

}  // namespace lumesof::crypto
