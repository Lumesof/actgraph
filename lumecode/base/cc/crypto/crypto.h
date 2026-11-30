#pragma once

#include <cstdint>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <vector>

#include <folly/Singleton.h>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/interfaces/aead/aead.h"
#include "lumecode/base/cc/crypto/interfaces/codec/certificate_codec.h"
#include "lumecode/base/cc/crypto/interfaces/codec/key_codec.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_provider.h"
#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hash_scheme.h"
#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hasher.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"
#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"
#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"

namespace lumesof::crypto {

/**
 * High-level certificate validation profile presets.
 */
enum class ValidationProfile {
  /** Server TLS profile (DNS SAN expected identity). */
  kServerTls,
  /** Client TLS profile (subject distinguished name expected identity). */
  kClientTls,
  /** SPIFFE profile (URI SAN expected identity). */
  kSpiffe,
};

/**
 * Process-global crypto entrypoint and provider registry.
 *
 * Lifecycle: singleton owned by `folly::Singleton`. Callers may inject a
 * provider exactly as needed via `initCrypto(...)`; otherwise a default
 * OpenSSL provider is installed during singleton construction.
 *
 * Thread safety: thread-safe. Provider access and replacement are serialized
 * by an internal mutex. Returned worker objects follow their own interface
 * thread-safety contracts.
 */
class Crypto final {
 public:
  /**
 * Replaces the process-global provider with `provider`.
 *
 * Throws `CryptoException(kInvalidArgument)` when `provider` is null.
  */
  static void initCrypto(std::unique_ptr<ICryptoProvider> provider);

  /** Returns a shared snapshot of the current provider. */
  [[nodiscard]] static std::shared_ptr<ICryptoProvider> provider();

  /** Resolves a hash scheme by canonical name. */
  [[nodiscard]] static std::shared_ptr<IHashScheme> hashScheme(
      std::string_view scheme);

  /** Creates a hasher for `scheme`. */
  [[nodiscard]] static std::unique_ptr<IHasher> createHasher(
      std::string_view scheme);

  /** Convenience helper for SHA-256 hasher creation. */
  [[nodiscard]] static std::unique_ptr<IHasher> sha256Hasher();

  /** Convenience helper for SHA-224 hasher creation. */
  [[nodiscard]] static std::unique_ptr<IHasher> sha224Hasher();

  /** Convenience helper for SHA-384 hasher creation. */
  [[nodiscard]] static std::unique_ptr<IHasher> sha384Hasher();

  /** Convenience helper for SHA-512 hasher creation. */
  [[nodiscard]] static std::unique_ptr<IHasher> sha512Hasher();

  /** Alias for `sha224Hasher()` following explicit create-style naming. */
  [[nodiscard]] static std::unique_ptr<IHasher> createSha224Hasher();

  /** Alias for `sha256Hasher()` following explicit create-style naming. */
  [[nodiscard]] static std::unique_ptr<IHasher> createSha256Hasher();

  /** Alias for `sha384Hasher()` following explicit create-style naming. */
  [[nodiscard]] static std::unique_ptr<IHasher> createSha384Hasher();

  /** Alias for `sha512Hasher()` following explicit create-style naming. */
  [[nodiscard]] static std::unique_ptr<IHasher> createSha512Hasher();

  /**
   * Resolves a resumable hash scheme by canonical name.
   *
   * Throws `CryptoException(kUnsupportedScheme)` when the active provider
   * does not register `scheme`.
   */
  [[nodiscard]] static std::shared_ptr<IResumableHashScheme>
  resumableHashScheme(std::string_view scheme);

  /**
   * Convenience helper creating a SHA-256 resumable hasher in the initial
   * state. Resume a serialized state with
   * `resumableHashScheme("SHA-256")->resumeHasher(...)`.
   */
  [[nodiscard]] static std::unique_ptr<IResumableHasher>
  sha256ResumableHasher();

  /** Resolves a signature scheme by canonical name. */
  [[nodiscard]] static std::shared_ptr<ISignatureScheme>
  signatureScheme(std::string_view scheme);

  /** Generates an asymmetric private key for key-generation `scheme`. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> generatePrivateKey(
      std::string_view scheme);

  /** Convenience helper for 2048-bit RSA private key generation. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> rsa2048PrivateKey();

  /** Convenience helper for 3072-bit RSA private key generation. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> rsa3072PrivateKey();

  /** Convenience helper for ECDSA P-256 private key generation. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> ecdsaP256PrivateKey();

  /** Convenience helper for ECDSA P-384 private key generation. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> ecdsaP384PrivateKey();

  /** Convenience helper for Ed25519 private key generation. */
  [[nodiscard]] static std::shared_ptr<IPrivateKey> ed25519PrivateKey();

  /** Creates a signer for `scheme` using `privateKey`. */
  [[nodiscard]] static std::unique_ptr<ISigner> createSigner(
      std::string_view scheme,
      const std::shared_ptr<IPrivateKey>& privateKey);

  /** Creates a verifier for `scheme` using `publicKey`. */
  [[nodiscard]] static std::unique_ptr<IVerifier> createVerifier(
      std::string_view scheme,
      const std::shared_ptr<IPublicKey>& publicKey);

  /** Suite B helper for ECDSA P-256 with SHA-256. */
  [[nodiscard]] static std::shared_ptr<ISignatureScheme>
  ecdsaP256Sha256SignatureScheme();

  /** Suite B helper for ECDSA P-384 with SHA-384. */
  [[nodiscard]] static std::shared_ptr<ISignatureScheme>
  ecdsaP384Sha384SignatureScheme();

  /** Convenience helper for RSA-PSS with SHA-256. */
  [[nodiscard]] static std::shared_ptr<ISignatureScheme>
  rsaPssSha256SignatureScheme();

  /** Convenience helper for RSA PKCS#1 v1.5 with SHA-256 (RS256). */
  [[nodiscard]] static std::shared_ptr<ISignatureScheme>
  rsaPkcs1Sha256SignatureScheme();

  /** Resolves an AEAD scheme by canonical name. */
  [[nodiscard]] static std::shared_ptr<IAeadScheme> aeadScheme(
      std::string_view scheme);

  /** Fills `out` with cryptographically secure random bytes. */
  static void fillRandomBytes(MutableByteSpan out);

  /** Returns `size` cryptographically secure random bytes. */
  [[nodiscard]] static CryptoBytes randomBytes(std::size_t size);

  /** Imports symmetric key bytes for `scheme`. */
  [[nodiscard]] static std::shared_ptr<ISymmetricKey> createSymmetricKey(
      CryptoBytes keyBytes,
      std::string_view scheme);

  /** Generates a symmetric key for `scheme`. */
  [[nodiscard]] static std::shared_ptr<ISymmetricKey> generateSymmetricKey(
      std::string_view scheme);

  /** Creates an AEAD cipher worker for `scheme` and `key`. */
  [[nodiscard]] static std::unique_ptr<IAeadCipher> createAeadCipher(
      std::string_view scheme,
      const std::shared_ptr<ISymmetricKey>& key);

  /** Suite B helper for AES-128-GCM scheme lookup. */
  [[nodiscard]] static std::shared_ptr<IAeadScheme> aes128GcmAeadScheme();

  /** Suite B helper for AES-256-GCM scheme lookup. */
  [[nodiscard]] static std::shared_ptr<IAeadScheme> aes256GcmAeadScheme();

  /** Suite B helper for AES-128-GCM key generation. */
  [[nodiscard]] static std::shared_ptr<ISymmetricKey> aes128GcmKey();

  /** Suite B helper for AES-256-GCM key generation. */
  [[nodiscard]] static std::shared_ptr<ISymmetricKey> aes256GcmKey();

  /** Suite B helper for AES-128-GCM cipher creation from `key`. */
  [[nodiscard]] static std::unique_ptr<IAeadCipher> aes128GcmCipher(
      const std::shared_ptr<ISymmetricKey>& key);

  /** Suite B helper for AES-256-GCM cipher creation from `key`. */
  [[nodiscard]] static std::unique_ptr<IAeadCipher> aes256GcmCipher(
      const std::shared_ptr<ISymmetricKey>& key);

  /** Returns provider key codec. */
  [[nodiscard]] static std::shared_ptr<IKeyCodec> keyCodec();

  /** Returns provider certificate/CSR codec. */
  [[nodiscard]] static std::shared_ptr<ICertificateCodec> certificateCodec();

  /** Creates a certificate store from the active provider. */
  [[nodiscard]] static std::shared_ptr<ICertificateStore>
  certificateStore();

  /** Creates an empty certificate chain from the active provider. */
  [[nodiscard]] static std::shared_ptr<ICertificateChain>
  certificateChain();

  /** Creates a certificate path validator from the active provider. */
  [[nodiscard]] static std::shared_ptr<ICertificatePathValidator>
  certificatePathValidator();

  /** Creates a certificate issuer from the active provider. */
  [[nodiscard]] static std::shared_ptr<ICertificateIssuer>
  certificateIssuer();

  /** Creates a certificate request builder from the active provider. */
  [[nodiscard]] static std::shared_ptr<ICertificateRequestBuilder>
  certificateRequestBuilder();

  /**
 * Validates `leaf` against `presentedChain` and `trustedRoots`.
 *
 * Throws `CryptoException(kInvalidArgument)` when `leaf` is null, when any
 * chain/root entry is null, or when `trustedRoots` is empty.
  */
  [[nodiscard]] static CertificateValidationResult validateCertificateChain(
      const std::shared_ptr<ICertificate>& leaf,
      const std::vector<std::shared_ptr<ICertificate>>& presentedChain,
      const std::vector<std::shared_ptr<ICertificate>>& trustedRoots,
      const CertificateValidationParams& params = CertificateValidationParams{});

  /**
 * Parses PEM-encoded certificates and validates `leafPem` against roots.
 *
 * Throws `CryptoException(kInvalidArgument)` when `leafPem` is empty.
  */
  [[nodiscard]] static CertificateValidationResult validateCertificateChainPem(
      std::string_view leafPem,
      const std::vector<std::string_view>& presentedChainPem,
      const std::vector<std::string_view>& trustedRootsPem,
      const CertificateValidationParams& params = CertificateValidationParams{});

  /**
 * Returns true when `cert` contains `uriSan` in its URI SAN extension.
 *
 * Throws `CryptoException(kInvalidArgument)` when `cert` is null or
 * `uriSan` is empty.
  */
  [[nodiscard]] static bool hasUriSan(
      const std::shared_ptr<ICertificate>& cert,
      std::string_view uriSan);

  /**
 * Returns true when `csr` contains `uriSan` in its URI SAN extension.
 *
 * Throws `CryptoException(kInvalidArgument)` when `csr` is null or
 * `uriSan` is empty.
  */
  [[nodiscard]] static bool hasUriSan(
      const std::shared_ptr<ICertificateRequest>& csr,
      std::string_view uriSan);

  /**
 * Builds validation parameters from a preset profile and expected identity.
 *
 * For `kServerTls`, `expectedIdentity` maps to `expectedDnsName`.
 * For `kClientTls`, `expectedIdentity` maps to `expectedSubjectName`.
 * For `kSpiffe`, `expectedIdentity` maps to `expectedUri`.
 *
 * Throws `CryptoException(kInvalidArgument)` when `expectedIdentity` is empty.
  */
  [[nodiscard]] static CertificateValidationParams validationProfileParams(
      ValidationProfile profile,
      std::string_view expectedIdentity,
      std::optional<std::int64_t> validationTimeUnixSeconds = std::nullopt);

  /**
 * Validates a server certificate chain using the server TLS profile.
 *
 * `expectedDnsName` is matched against DNS SAN/CN using provider validator
 * semantics.
  */
  [[nodiscard]] static CertificateValidationResult validateServerCertificateChain(
      const std::shared_ptr<ICertificate>& leaf,
      const std::vector<std::shared_ptr<ICertificate>>& presentedChain,
      const std::vector<std::shared_ptr<ICertificate>>& trustedRoots,
      std::string_view expectedDnsName,
      std::optional<std::int64_t> validationTimeUnixSeconds = std::nullopt);

 private:
  friend class folly::Singleton<Crypto>;

  Crypto();

  [[nodiscard]] static Crypto& _instance();
  [[nodiscard]] std::shared_ptr<ICryptoProvider> _providerSnapshot() const;

  void _initCrypto(std::unique_ptr<ICryptoProvider> provider);

  mutable std::mutex mutex_;
  std::shared_ptr<ICryptoProvider> provider_;
};

}  // namespace lumesof::crypto
