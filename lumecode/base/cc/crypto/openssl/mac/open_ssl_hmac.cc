#include "lumecode/base/cc/crypto/openssl/mac/open_ssl_hmac.h"

#include <openssl/core_names.h>
#include <openssl/evp.h>
#include <openssl/params.h>

#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

namespace lumesof::crypto::openssl {

OpenSslHmac::OpenSslHmac(
    std::shared_ptr<IHashScheme> hashScheme,
    std::string digestName,
    CryptoBytes key)
    : hashScheme_(std::move(hashScheme)),
      schemeName_("HMAC-" + std::string(hashScheme_->schemeName())),
      digestName_(std::move(digestName)),
      key_(std::move(key)),
      tagSize_(hashScheme_->digestSize()),
      mac_(nullptr, &EVP_MAC_free),
      macCtx_(nullptr, &EVP_MAC_CTX_free) {}

std::string_view OpenSslHmac::objectType() const noexcept {
  return "hmac";
}

std::string_view OpenSslHmac::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslHmac::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslHmac::tagSize() const noexcept {
  return tagSize_;
}

void OpenSslHmac::reset() {
  if (mac_ == nullptr) {
    mac_.reset(EVP_MAC_fetch(nullptr, "HMAC", nullptr));
    if (mac_ == nullptr) {
      throwFromOpenSsl("EVP_MAC_fetch(HMAC) failed", "openssl", schemeName());
    }
  }
  if (macCtx_ == nullptr) {
    macCtx_ = makeEvpMacCtxPtr(EVP_MAC_CTX_new(mac_.get()));
    if (macCtx_ == nullptr) {
      throwFromOpenSsl("EVP_MAC_CTX_new failed", "openssl", schemeName());
    }
  }

  OSSL_PARAM params[2];
  params[0] = OSSL_PARAM_construct_utf8_string(
      OSSL_MAC_PARAM_DIGEST, const_cast<char*>(digestName_.c_str()), 0);
  params[1] = OSSL_PARAM_construct_end();

  if (EVP_MAC_init(macCtx_.get(), key_.data(), key_.size(), params) != 1) {
    throwFromOpenSsl("EVP_MAC_init failed", "openssl", schemeName());
  }
  return;
}

void OpenSslHmac::update(
    ByteSpan data) {
  if (!data.empty() && EVP_MAC_update(macCtx_.get(), data.data(), data.size()) != 1) {
    throwFromOpenSsl("EVP_MAC_update failed", "openssl", schemeName());
  }
  return;
}

void OpenSslHmac::final(
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  if (out.size() < tagSize_) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "hmac output buffer too small",
        .provider = "openssl",
        .scheme = std::string(schemeName()),
        .requiredOutputSize = tagSize_,
    });
  }

  std::size_t outLen = 0;
  if (EVP_MAC_final(macCtx_.get(), out.data(), &outLen, out.size()) != 1) {
    throwFromOpenSsl("EVP_MAC_final failed", "openssl", schemeName());
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = outLen;
  }
  reset();
  return;
}

void OpenSslHmac::mac(
    ByteSpan data,
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  reset();
  update(data);
  final(out, bytesWritten);
}

const IHashScheme& OpenSslHmac::hashScheme() const noexcept {
  return *hashScheme_;
}

}  // namespace lumesof::crypto::openssl
