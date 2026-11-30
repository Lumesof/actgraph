#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_signature_scheme.h"

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_digest_signer.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_digest_verifier.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_ed25519_signer.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_ed25519_verifier.h"

namespace lumesof::crypto::openssl {
namespace {

std::shared_ptr<OpenSslHashScheme> hashForSignatureScheme(
    std::string_view schemeName) {
  if (
      schemeName == "RSA-PSS-SHA256" ||
      schemeName == "RSA-PKCS1-SHA256" ||
      schemeName == "ECDSA-P256-SHA256") {
    return std::make_shared<OpenSslHashScheme>("SHA-256", "SHA256");
  }
  if (schemeName == "ECDSA-P384-SHA384") {
    return std::make_shared<OpenSslHashScheme>("SHA-384", "SHA384");
  }
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kUnsupportedScheme,
      .message = "signature scheme does not use digest signer",
      .provider = "openssl",
      .scheme = std::string(schemeName),
  });
}

}  // namespace

OpenSslSignatureScheme::OpenSslSignatureScheme(std::string schemeName)
    : schemeName_(std::move(schemeName)) {}

std::string_view OpenSslSignatureScheme::objectType() const noexcept {
  return "signature-scheme";
}

std::string_view OpenSslSignatureScheme::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslSignatureScheme::schemeName() const noexcept {
  return schemeName_;
}

std::unique_ptr<ISigner> OpenSslSignatureScheme::createSigner(
    std::shared_ptr<IPrivateKey> key) const {
  auto openSslKey = std::dynamic_pointer_cast<OpenSslPrivateKey>(key);
  if (openSslKey == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "signer expects OpenSSL private key",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }

  if (schemeName_ == "ED25519") {
    auto signer = std::make_unique<OpenSslEd25519Signer>(openSslKey);
    signer->reset();
    return signer;
  }

  std::shared_ptr<OpenSslHashScheme> hash = hashForSignatureScheme(schemeName_);
  auto signer = std::make_unique<OpenSslDigestSigner>(
      openSslKey,
      hash,
      schemeName_,
      std::string(hash->digestName()),
      schemeName_ == "RSA-PSS-SHA256");
  signer->reset();
  return signer;
}

std::unique_ptr<IVerifier> OpenSslSignatureScheme::createVerifier(
    std::shared_ptr<IPublicKey> key) const {
  auto openSslKey = std::dynamic_pointer_cast<OpenSslPublicKey>(key);
  if (openSslKey == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "verifier expects OpenSSL public key",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }

  if (schemeName_ == "ED25519") {
    auto verifier = std::make_unique<OpenSslEd25519Verifier>(openSslKey);
    verifier->reset();
    return verifier;
  }

  std::shared_ptr<OpenSslHashScheme> hash = hashForSignatureScheme(schemeName_);
  auto verifier = std::make_unique<OpenSslDigestVerifier>(
      openSslKey,
      hash,
      schemeName_,
      std::string(hash->digestName()),
      schemeName_ == "RSA-PSS-SHA256");
  verifier->reset();
  return verifier;
}

}  // namespace lumesof::crypto::openssl
