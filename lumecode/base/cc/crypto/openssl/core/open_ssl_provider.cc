#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"

#include <openssl/ec.h>
#include <openssl/rand.h>
#include <openssl/rsa.h>

#include <limits>
#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aead_scheme.h"
#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_certificate_codec.h"
#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_key_codec.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hash_scheme.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_scheme.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_symmetric_key.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_issuer.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_path_validator.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_chain.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request_builder.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_store.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_signature_scheme.h"

namespace lumesof::crypto::openssl {
namespace {

std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> makePkeyCtx(
    int keyType) {
  return {EVP_PKEY_CTX_new_id(keyType, nullptr), &EVP_PKEY_CTX_free};
}

EvpPkeyPtr generateRsaKey(int bits, std::string_view providerName) {
  auto ctx = makePkeyCtx(EVP_PKEY_RSA);
  if (ctx == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_CTX_new_id failed for RSA key generation",
        .provider = std::string(providerName),
        .scheme = "RSA",
    });
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1 ||
      EVP_PKEY_CTX_set_rsa_keygen_bits(ctx.get(), bits) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "RSA key generation initialization failed",
        .provider = std::string(providerName),
        .scheme = "RSA",
    });
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_keygen failed for RSA",
        .provider = std::string(providerName),
        .scheme = "RSA",
    });
  }
  return makeEvpPkeyPtr(key);
}

EvpPkeyPtr generateEcKey(int curveNid, std::string_view providerName) {
  auto ctx = makePkeyCtx(EVP_PKEY_EC);
  if (ctx == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_CTX_new_id failed for EC key generation",
        .provider = std::string(providerName),
        .scheme = "EC",
    });
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1 ||
      EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), curveNid) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EC key generation initialization failed",
        .provider = std::string(providerName),
        .scheme = "EC",
    });
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_keygen failed for EC",
        .provider = std::string(providerName),
        .scheme = "EC",
    });
  }
  return makeEvpPkeyPtr(key);
}

EvpPkeyPtr generateEd25519Key(std::string_view providerName) {
  auto ctx = makePkeyCtx(EVP_PKEY_ED25519);
  if (ctx == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_CTX_new_id failed for ED25519 key generation",
        .provider = std::string(providerName),
        .scheme = "ED25519",
    });
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "ED25519 key generation initialization failed",
        .provider = std::string(providerName),
        .scheme = "ED25519",
    });
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "EVP_PKEY_keygen failed for ED25519",
        .provider = std::string(providerName),
        .scheme = "ED25519",
    });
  }
  return makeEvpPkeyPtr(key);
}

}  // namespace

OpenSslProvider::OpenSslProvider(std::string providerName)
    : providerName_(std::move(providerName)),
      hashSchemes_({"SHA-224", "SHA-256", "SHA-384", "SHA-512"}),
      signatureSchemes_({
          "RSA-PSS-SHA256",
          "RSA-PKCS1-SHA256",
          "ECDSA-P256-SHA256",
          "ECDSA-P384-SHA384",
          "ED25519",
      }),
      aeadSchemes_({"AES-128-GCM", "AES-256-GCM"}),
      keyGenerationSchemes_(
          {"RSA-2048", "RSA-3072", "ECDSA-P256", "ECDSA-P384", "ED25519"}) {}

std::string_view OpenSslProvider::objectType() const noexcept {
  return "provider";
}

std::string_view OpenSslProvider::providerName() const noexcept {
  return providerName_;
}

std::string_view OpenSslProvider::schemeName() const noexcept {
  return "OpenSSL";
}

std::shared_ptr<IHashScheme> OpenSslProvider::getHashScheme(
    std::string_view scheme) const {
  if (!_isSupportedHash(scheme)) {
    _unsupported("getHashScheme", "scheme is not registered: " + std::string(scheme));
  }
  if (scheme == "SHA-256") {
    return std::make_shared<OpenSslHashScheme>("SHA-256", "SHA256");
  }
  if (scheme == "SHA-224") {
    return std::make_shared<OpenSslHashScheme>("SHA-224", "SHA224");
  }
  if (scheme == "SHA-384") {
    return std::make_shared<OpenSslHashScheme>("SHA-384", "SHA384");
  }
  if (scheme == "SHA-512") {
    return std::make_shared<OpenSslHashScheme>("SHA-512", "SHA512");
  }
  _unsupported("getHashScheme", "hash scheme not implemented");
}

std::shared_ptr<IResumableHashScheme> OpenSslProvider::getResumableHashScheme(
    std::string_view scheme) const {
  if (scheme == "SHA-256") {
    return std::make_shared<OpenSslResumableHashScheme>();
  }
  _unsupported(
      "getResumableHashScheme",
      "scheme is not registered: " + std::string(scheme));
}

std::shared_ptr<ISignatureScheme> OpenSslProvider::getSignatureScheme(
    std::string_view scheme) const {
  if (!_isSupportedSignature(scheme)) {
    _unsupported(
        "getSignatureScheme", "scheme is not registered: " + std::string(scheme));
  }
  return std::make_shared<OpenSslSignatureScheme>(std::string(scheme));
}

std::shared_ptr<IAeadScheme> OpenSslProvider::getAeadScheme(
    std::string_view scheme) const {
  if (!_isSupportedAead(scheme)) {
    _unsupported(
        "getAeadScheme", "scheme is not registered: " + std::string(scheme));
  }
  if (scheme == "AES-128-GCM") {
    return std::make_shared<OpenSslAeadScheme>("AES-128-GCM", 16);
  }
  if (scheme == "AES-256-GCM") {
    return std::make_shared<OpenSslAeadScheme>("AES-256-GCM", 32);
  }
  _unsupported("getAeadScheme", "AEAD scheme not implemented");
}

std::shared_ptr<ICertificateCodec> OpenSslProvider::getCertificateCodec() const {
  return std::make_shared<OpenSslCertificateCodec>();
}

std::shared_ptr<IKeyCodec> OpenSslProvider::getKeyCodec() const {
  return std::make_shared<OpenSslKeyCodec>();
}

std::shared_ptr<ICertificateStore> OpenSslProvider::createCertificateStore() const {
  return std::make_shared<OpenSslCertificateStore>();
}

std::shared_ptr<ICertificateChain> OpenSslProvider::createCertificateChain() const {
  return std::make_shared<OpenSslCertificateChain>();
}

std::shared_ptr<ICertificatePathValidator>
OpenSslProvider::createCertificatePathValidator() const {
  return std::make_shared<OpenSslCertificatePathValidator>();
}

std::shared_ptr<ICertificateIssuer> OpenSslProvider::createCertificateIssuer() const {
  return std::make_shared<OpenSslCertificateIssuer>();
}

void OpenSslProvider::fillRandomBytes(MutableByteSpan out) const {
  if (out.empty()) {
    return;
  }
  if (out.size() > static_cast<std::size_t>(std::numeric_limits<int>::max())) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "random output buffer is too large for RAND_bytes",
        .provider = providerName_,
    });
  }
  if (RAND_bytes(out.data(), static_cast<int>(out.size())) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kOpenSslError,
        .message = "RAND_bytes failed",
        .provider = providerName_,
        .scheme = "RNG",
    });
  }
}

std::shared_ptr<IPrivateKey> OpenSslProvider::generatePrivateKey(
    std::string_view scheme) const {
  if (!_isSupportedKeyGeneration(scheme)) {
    _unsupported(
        "generatePrivateKey",
        "scheme is not registered: " + std::string(scheme));
  }

  EvpPkeyPtr key = makeEvpPkeyPtr(nullptr);
  if (scheme == "RSA-2048") {
    key = generateRsaKey(2048, providerName_);
  } else if (scheme == "RSA-3072") {
    key = generateRsaKey(3072, providerName_);
  } else if (scheme == "ECDSA-P256") {
    key = generateEcKey(NID_X9_62_prime256v1, providerName_);
  } else if (scheme == "ECDSA-P384") {
    key = generateEcKey(NID_secp384r1, providerName_);
  } else if (scheme == "ED25519") {
    key = generateEd25519Key(providerName_);
  } else {
    _unsupported("generatePrivateKey", "key generation scheme not implemented");
  }

  return std::make_shared<OpenSslPrivateKey>(std::move(key));
}

std::shared_ptr<ISymmetricKey> OpenSslProvider::createSymmetricKey(
    CryptoBytes keyBytes, std::string_view scheme) const {
  if (scheme != "AES-128-GCM" && scheme != "AES-256-GCM") {
    _unsupported(
        "createSymmetricKey",
        "scheme not implemented for import: " + std::string(scheme));
  }
  const std::size_t required = scheme == "AES-128-GCM" ? 16 : 32;
  if (keyBytes.size() != required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "invalid symmetric key size",
        .provider = providerName_,
        .scheme = std::string(scheme),
    });
  }
  return std::make_shared<OpenSslSymmetricKey>(
      std::move(keyBytes), std::string(scheme));
}

std::shared_ptr<ISymmetricKey> OpenSslProvider::generateSymmetricKey(
    std::string_view scheme) const {
  std::size_t size = 0;
  if (scheme == "AES-128-GCM") {
    size = 16;
  } else if (scheme == "AES-256-GCM") {
    size = 32;
  } else {
    _unsupported(
        "generateSymmetricKey",
        "scheme not implemented for generation: " + std::string(scheme));
  }
  CryptoBytes key(size);
  fillRandomBytes(key.mutableByteSpan());
  return std::make_shared<OpenSslSymmetricKey>(
      std::move(key), std::string(scheme));
}

std::shared_ptr<ICertificateRequestBuilder>
OpenSslProvider::createCertificateRequestBuilder() const {
  return std::make_shared<OpenSslCertificateRequestBuilder>();
}

bool OpenSslProvider::_isSupportedHash(std::string_view scheme) const {
  return hashSchemes_.contains(std::string(scheme));
}

bool OpenSslProvider::_isSupportedSignature(std::string_view scheme) const {
  return signatureSchemes_.contains(std::string(scheme));
}

bool OpenSslProvider::_isSupportedAead(std::string_view scheme) const {
  return aeadSchemes_.contains(std::string(scheme));
}

bool OpenSslProvider::_isSupportedKeyGeneration(std::string_view scheme) const {
  return keyGenerationSchemes_.contains(std::string(scheme));
}

}  // namespace lumesof::crypto::openssl
