#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_ed25519_signer.h"

#include <openssl/evp.h>

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

OpenSslEd25519Signer::OpenSslEd25519Signer(std::shared_ptr<OpenSslPrivateKey> key)
    : key_(std::move(key)) {}

std::string_view OpenSslEd25519Signer::objectType() const noexcept {
  return "signer";
}

std::string_view OpenSslEd25519Signer::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslEd25519Signer::schemeName() const noexcept {
  return "ED25519";
}

std::size_t OpenSslEd25519Signer::maxSignatureSize() const noexcept {
  return 64;
}

void OpenSslEd25519Signer::reset() {
  pending_.clear();
  return;
}

void OpenSslEd25519Signer::update(
    ByteSpan data) {
  pending_.insert(pending_.end(), data.begin(), data.end());
  return;
}

void OpenSslEd25519Signer::final(
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  sign(ByteSpan(pending_.data(), pending_.size()), out, bytesWritten);
}

void OpenSslEd25519Signer::sign(
    ByteSpan data,
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  if (out.size() < maxSignatureSize()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "ed25519 output buffer too small",
        .provider = "openssl",
        .scheme = "ED25519",
        .requiredOutputSize = maxSignatureSize(),
    });
  }

  EvpMdCtxPtr mdCtx(makeEvpMdCtxPtr(EVP_MD_CTX_new()));
  if (mdCtx == nullptr) {
    throwFromOpenSsl("EVP_MD_CTX_new failed", "openssl", "ED25519");
  }
  if (EVP_DigestSignInit(mdCtx.get(), nullptr, nullptr, nullptr, key_->nativeKey()) != 1) {
    throwFromOpenSsl("EVP_DigestSignInit failed", "openssl", "ED25519");
  }

  std::size_t written = out.size();
  if (EVP_DigestSign(mdCtx.get(), out.data(), &written, data.data(), data.size()) != 1) {
    throwFromOpenSsl("EVP_DigestSign failed", "openssl", "ED25519");
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = written;
  }
  pending_.clear();
  return;
}

}  // namespace lumesof::crypto::openssl
