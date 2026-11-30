#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_ed25519_verifier.h"

#include <openssl/evp.h>

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

OpenSslEd25519Verifier::OpenSslEd25519Verifier(std::shared_ptr<OpenSslPublicKey> key)
    : key_(std::move(key)) {}

std::string_view OpenSslEd25519Verifier::objectType() const noexcept {
  return "verifier";
}

std::string_view OpenSslEd25519Verifier::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslEd25519Verifier::schemeName() const noexcept {
  return "ED25519";
}

void OpenSslEd25519Verifier::reset() {
  pending_.clear();
  return;
}

void OpenSslEd25519Verifier::update(
    ByteSpan data) {
  pending_.insert(pending_.end(), data.begin(), data.end());
  return;
}

bool OpenSslEd25519Verifier::finalVerify(
    ByteSpan signature) {
  bool result = verify(ByteSpan(pending_.data(), pending_.size()), signature);
  pending_.clear();
  return result;
}

bool OpenSslEd25519Verifier::verify(
    ByteSpan data,
    ByteSpan signature) {
  EvpMdCtxPtr mdCtx(makeEvpMdCtxPtr(EVP_MD_CTX_new()));
  if (mdCtx == nullptr) {
    throwCryptoError(
        makeOpenSslError("EVP_MD_CTX_new failed", "openssl", "ED25519"));
  }
  if (EVP_DigestVerifyInit(mdCtx.get(), nullptr, nullptr, nullptr, key_->nativeKey()) != 1) {
    throwCryptoError(
        makeOpenSslError("EVP_DigestVerifyInit failed", "openssl", "ED25519"));
  }

  const int rc =
      EVP_DigestVerify(mdCtx.get(), signature.data(), signature.size(), data.data(), data.size());
  if (rc == 1) {
    return true;
  }
  if (rc == 0) {
    return false;
  }
  throwCryptoError(
      makeOpenSslError("EVP_DigestVerify failed", "openssl", "ED25519"));
}

}  // namespace lumesof::crypto::openssl
