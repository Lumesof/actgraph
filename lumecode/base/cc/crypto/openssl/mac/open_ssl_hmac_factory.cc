#include "lumecode/base/cc/crypto/openssl/mac/open_ssl_hmac_factory.h"

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/mac/open_ssl_hmac.h"

namespace lumesof::crypto::openssl {
namespace {

std::string digestNameForHashScheme(std::string_view schemeName) {
  if (schemeName == "SHA-256") {
    return "SHA256";
  }
  if (schemeName == "SHA-384") {
    return "SHA384";
  }
  if (schemeName == "SHA-512") {
    return "SHA512";
  }
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kUnsupportedScheme,
      .message = "unsupported HMAC hash scheme: " + std::string(schemeName),
      .provider = "openssl",
  });
}

}  // namespace

std::string_view OpenSslHmacFactory::objectType() const noexcept {
  return "hmac-factory";
}

std::string_view OpenSslHmacFactory::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslHmacFactory::schemeName() const noexcept {
  return "HMAC";
}

std::unique_ptr<IHmac> OpenSslHmacFactory::createHmac(
    std::shared_ptr<IHashScheme> hashScheme,
    CryptoBytes key) const {
  if (hashScheme == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "hashScheme is required",
        .provider = "openssl",
    });
  }

  std::string digestName = digestNameForHashScheme(hashScheme->schemeName());

  auto hmac = std::make_unique<OpenSslHmac>(
      hashScheme, std::move(digestName), std::move(key));
  hmac->reset();
  return hmac;
}

}  // namespace lumesof::crypto::openssl
