#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_scheme.h"

#include <cstddef>
#include <memory>
#include <string_view>

#include <openssl/sha.h>

#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_state.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hasher.h"

namespace lumesof::crypto::openssl {

std::string_view OpenSslResumableHashScheme::objectType() const noexcept {
  return "resumable-hash-scheme";
}

std::string_view OpenSslResumableHashScheme::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslResumableHashScheme::schemeName() const noexcept {
  return "SHA-256";
}

std::size_t OpenSslResumableHashScheme::digestSize() const noexcept {
  return SHA256_DIGEST_LENGTH;
}

std::size_t OpenSslResumableHashScheme::blockSize() const noexcept {
  return OpenSslResumableHashState::kBlockSize;
}

std::unique_ptr<IResumableHasher> OpenSslResumableHashScheme::createHasher()
    const {
  return std::make_unique<OpenSslResumableHasher>();
}

std::unique_ptr<IResumableHasher> OpenSslResumableHashScheme::resumeHasher(
    ByteSpan serializedState) const {
  const std::unique_ptr<OpenSslResumableHashState> state =
      OpenSslResumableHashState::parse(serializedState);
  return std::make_unique<OpenSslResumableHasher>(*state);
}

}  // namespace lumesof::crypto::openssl
