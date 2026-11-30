#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aead_scheme.h"

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aes_gcm_cipher.h"

namespace lumesof::crypto::openssl {

OpenSslAeadScheme::OpenSslAeadScheme(std::string schemeName, std::size_t keySizeBytes)
    : schemeName_(std::move(schemeName)), keySizeBytes_(keySizeBytes) {}

std::string_view OpenSslAeadScheme::objectType() const noexcept {
  return "aead-scheme";
}

std::string_view OpenSslAeadScheme::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslAeadScheme::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslAeadScheme::keySize() const noexcept {
  return keySizeBytes_;
}

std::size_t OpenSslAeadScheme::nonceSize() const noexcept {
  return 12;
}

std::size_t OpenSslAeadScheme::tagSize() const noexcept {
  return 16;
}

std::unique_ptr<IAeadCipher> OpenSslAeadScheme::createCipher(
    std::shared_ptr<ISymmetricKey> key) const {
  if (key == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "symmetric key is required",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  CryptoBytes keyBytes = key->exportKeyBytes();
  if (keyBytes.size() != keySizeBytes_) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "unexpected key size",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  return std::make_unique<OpenSslAesGcmCipher>(schemeName_, std::move(keyBytes));
}

}  // namespace lumesof::crypto::openssl
