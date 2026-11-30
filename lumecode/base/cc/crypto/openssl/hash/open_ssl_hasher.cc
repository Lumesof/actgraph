#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hasher.h"

#include <openssl/evp.h>

#include <algorithm>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

namespace lumesof::crypto::openssl {

OpenSslHasher::OpenSslHasher(std::string schemeName, std::string digestName)
    : schemeName_(std::move(schemeName)),
      digestName_(std::move(digestName)),
      mdCtx_(makeEvpMdCtxPtr(EVP_MD_CTX_new())) {}

std::string_view OpenSslHasher::objectType() const noexcept {
  return "hasher";
}

std::string_view OpenSslHasher::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslHasher::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslHasher::digestSize() const noexcept {
  const EVP_MD* md = _resolveDigest();
  if (md == nullptr) {
    return 0;
  }
  return static_cast<std::size_t>(EVP_MD_get_size(md));
}

void OpenSslHasher::reset() {
  const EVP_MD* md = _resolveDigest();
  if (md == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "digest is not available: " + digestName_,
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  if (mdCtx_ == nullptr) {
    mdCtx_ = makeEvpMdCtxPtr(EVP_MD_CTX_new());
    if (mdCtx_ == nullptr) {
      throwFromOpenSsl("EVP_MD_CTX_new failed", "openssl", schemeName_);
    }
  }
  if (EVP_DigestInit_ex(mdCtx_.get(), md, nullptr) != 1) {
    throwFromOpenSsl("EVP_DigestInit_ex failed", "openssl", schemeName_);
  }
  return;
}

void OpenSslHasher::update(
    ByteSpan data) {
  if (mdCtx_ == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "hash context is not initialized",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  if (!data.empty() && EVP_DigestUpdate(mdCtx_.get(), data.data(), data.size()) != 1) {
    throwFromOpenSsl("EVP_DigestUpdate failed", "openssl", schemeName_);
  }
  return;
}

void OpenSslHasher::final(
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  const std::size_t required = digestSize();
  if (out.size() < required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "digest output buffer too small",
        .provider = "openssl",
        .scheme = schemeName_,
        .requiredOutputSize = required,
    });
  }

  unsigned int len = 0;
  if (EVP_DigestFinal_ex(mdCtx_.get(), out.data(), &len) != 1) {
    throwFromOpenSsl("EVP_DigestFinal_ex failed", "openssl", schemeName_);
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = len;
  }
  reset();
  return;
}

void OpenSslHasher::digest(
    ByteSpan data,
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  reset();
  update(data);
  final(out, bytesWritten);
}

const EVP_MD* OpenSslHasher::_resolveDigest() const {
  return EVP_get_digestbyname(digestName_.c_str());
}

}  // namespace lumesof::crypto::openssl
