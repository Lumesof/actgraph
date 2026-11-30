#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hash_scheme.h"

#include <openssl/evp.h>

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hasher.h"

namespace lumesof::crypto::openssl {

OpenSslHashScheme::OpenSslHashScheme(std::string schemeName, std::string digestName)
    : schemeName_(std::move(schemeName)), digestName_(std::move(digestName)) {}

std::string_view OpenSslHashScheme::objectType() const noexcept {
  return "hash-scheme";
}

std::string_view OpenSslHashScheme::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslHashScheme::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslHashScheme::digestSize() const noexcept {
  const EVP_MD* md = EVP_get_digestbyname(digestName_.c_str());
  if (md == nullptr) {
    return 0;
  }
  return static_cast<std::size_t>(EVP_MD_get_size(md));
}

std::unique_ptr<IHasher> OpenSslHashScheme::createHasher() const {
  auto hasher = std::make_unique<OpenSslHasher>(schemeName_, digestName_);
  hasher->reset();
  return hasher;
}

std::string_view OpenSslHashScheme::digestName() const noexcept {
  return digestName_;
}

}  // namespace lumesof::crypto::openssl
