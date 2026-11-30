#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"

namespace lumesof::crypto {

class IAeadScheme;
class ICertificateCodec;
class ICertificateChain;
class ICertificateIssuer;
class ICertificatePathValidator;
class ICertificateRequestBuilder;
class ICertificateStore;
class CryptoBytes;
class IHashScheme;
class IKeyCodec;
class IPrivateKey;
class IResumableHashScheme;
class ISignatureScheme;
class ISymmetricKey;

/**
 * Top-level provider interface for constructing crypto capabilities.
 *
 * Lifecycle: long-lived factory object with stable scheme registry semantics.
 *
 * Thread safety: provider implementations should be safe for concurrent lookup
 * and factory calls.
 */
class ICryptoProvider : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~ICryptoProvider() override = default;

  /** Resolves a hash scheme by canonical scheme name. */
  [[nodiscard]] virtual std::shared_ptr<IHashScheme> getHashScheme(
      std::string_view scheme) const = 0;

  /**
   * Resolves a resumable hash scheme by canonical scheme name.
   *
   * The default implementation supports no scheme and throws
   * `CryptoException(kUnsupportedScheme)`, so providers without resumable
   * hashing need not override it. Providers that support it return a
   * thread-safe scheme and throw `kUnsupportedScheme` for names they do not
   * register.
   */
  [[nodiscard]] virtual std::shared_ptr<IResumableHashScheme>
  getResumableHashScheme(std::string_view scheme) const {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "getResumableHashScheme: provider has no resumable hash "
                   "schemes: " +
            std::string(scheme),
        .provider = std::string(providerName()),
        .scheme = std::string(scheme),
    });
  }

  /** Resolves a signature scheme by canonical scheme name. */
  [[nodiscard]] virtual std::shared_ptr<ISignatureScheme> getSignatureScheme(
      std::string_view scheme) const = 0;

  /** Resolves an AEAD scheme by canonical scheme name. */
  [[nodiscard]] virtual std::shared_ptr<IAeadScheme> getAeadScheme(
      std::string_view scheme) const = 0;

  /** Returns the provider certificate codec. */
  [[nodiscard]] virtual std::shared_ptr<ICertificateCodec> getCertificateCodec()
      const = 0;

  /** Returns the provider key codec. */
  [[nodiscard]] virtual std::shared_ptr<IKeyCodec> getKeyCodec() const = 0;

  /** Creates a certificate trust store. */
  [[nodiscard]] virtual std::shared_ptr<ICertificateStore>
  createCertificateStore() const = 0;

  /** Creates an empty certificate chain container. */
  [[nodiscard]] virtual std::shared_ptr<ICertificateChain>
  createCertificateChain() const = 0;

  /** Creates a certificate path validator. */
  [[nodiscard]] virtual std::shared_ptr<ICertificatePathValidator>
  createCertificatePathValidator() const = 0;

  /** Creates a certificate issuer worker. */
  [[nodiscard]] virtual std::shared_ptr<ICertificateIssuer>
  createCertificateIssuer() const = 0;

  /** Fills `out` with cryptographically secure random bytes. */
  virtual void fillRandomBytes(MutableByteSpan out) const = 0;

  /** Generates an asymmetric private key for the requested keygen scheme. */
  [[nodiscard]] virtual std::shared_ptr<IPrivateKey> generatePrivateKey(
      std::string_view scheme) const = 0;

  /** Imports symmetric key bytes for the requested scheme. */
  [[nodiscard]] virtual std::shared_ptr<ISymmetricKey> createSymmetricKey(
      CryptoBytes keyBytes,
      std::string_view scheme) const = 0;

  /** Generates a symmetric key for the requested scheme. */
  [[nodiscard]] virtual std::shared_ptr<ISymmetricKey> generateSymmetricKey(
      std::string_view scheme) const = 0;

  /** Creates a certificate request builder. */
  [[nodiscard]] virtual std::shared_ptr<ICertificateRequestBuilder>
  createCertificateRequestBuilder() const = 0;
};

}  // namespace lumesof::crypto
