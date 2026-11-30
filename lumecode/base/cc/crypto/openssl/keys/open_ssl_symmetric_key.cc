#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_symmetric_key.h"

#include <algorithm>
#include <memory>
#include <string>
#include <utility>


namespace lumesof::crypto::openssl {

OpenSslSymmetricKey::OpenSslSymmetricKey(CryptoBytes key, std::string schemeName)
    : key_(std::move(key)), schemeName_(std::move(schemeName)) {}

std::string_view OpenSslSymmetricKey::objectType() const noexcept {
  return "symmetric-key";
}

std::string_view OpenSslSymmetricKey::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslSymmetricKey::schemeName() const noexcept {
  return schemeName_;
}

KeyAlgorithm OpenSslSymmetricKey::keyAlgorithm() const noexcept {
  if (schemeName_.find("HMAC") != std::string::npos) {
    return KeyAlgorithm::kHmac;
  }
  return KeyAlgorithm::kAes;
}

std::size_t OpenSslSymmetricKey::getKeySize() const noexcept {
  return key_.size();
}

void OpenSslSymmetricKey::exportKey(
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  if (out.size() < key_.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "symmetric key output buffer too small",
        .provider = "openssl",
        .scheme = schemeName_,
        .requiredOutputSize = key_.size(),
    });
  }
  std::copy(key_.begin(), key_.end(), out.begin());
  if (bytesWritten != nullptr) {
    *bytesWritten = key_.size();
  }
  return;
}

}  // namespace lumesof::crypto::openssl
