#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_digest_signer.h"

#include <openssl/evp.h>
#include <openssl/rsa.h>

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

namespace lumesof::crypto::openssl {

OpenSslDigestSigner::OpenSslDigestSigner(
    std::shared_ptr<OpenSslPrivateKey> key,
    std::shared_ptr<IHashScheme> hashScheme,
    std::string schemeName,
    std::string digestName,
    bool rsaPss)
    : key_(std::move(key)),
      hashScheme_(std::move(hashScheme)),
      schemeName_(std::move(schemeName)),
      digestName_(std::move(digestName)),
      rsaPss_(rsaPss),
      mdCtx_(makeEvpMdCtxPtr(EVP_MD_CTX_new())) {}

std::string_view OpenSslDigestSigner::objectType() const noexcept {
  return "signer";
}

std::string_view OpenSslDigestSigner::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslDigestSigner::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslDigestSigner::maxSignatureSize() const noexcept {
  EVP_PKEY* key = key_->nativeKey();
  return key == nullptr ? 0 : static_cast<std::size_t>(EVP_PKEY_size(key));
}

void OpenSslDigestSigner::reset() {
  const EVP_MD* md = EVP_get_digestbyname(digestName_.c_str());
  if (md == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "digest unavailable: " + digestName_,
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  if (mdCtx_ == nullptr) {
    mdCtx_ = makeEvpMdCtxPtr(EVP_MD_CTX_new());
  }
  EVP_PKEY_CTX* pkeyCtx = nullptr;
  if (EVP_DigestSignInit(mdCtx_.get(), &pkeyCtx, md, nullptr, key_->nativeKey()) != 1) {
    throwFromOpenSsl("EVP_DigestSignInit failed", "openssl", schemeName_);
  }
  if (rsaPss_) {
    if (EVP_PKEY_CTX_set_rsa_padding(pkeyCtx, RSA_PKCS1_PSS_PADDING) != 1) {
      throwFromOpenSsl("set RSA-PSS padding failed", "openssl", schemeName_);
    }
    if (EVP_PKEY_CTX_set_rsa_pss_saltlen(pkeyCtx, -1) != 1) {
      throwFromOpenSsl("set RSA-PSS saltlen failed", "openssl", schemeName_);
    }
  }
  return;
}

void OpenSslDigestSigner::update(
    ByteSpan data) {
  if (!data.empty() && EVP_DigestSignUpdate(mdCtx_.get(), data.data(), data.size()) != 1) {
    throwFromOpenSsl("EVP_DigestSignUpdate failed", "openssl", schemeName_);
  }
  return;
}

void OpenSslDigestSigner::final(
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  std::size_t required = 0;
  if (EVP_DigestSignFinal(mdCtx_.get(), nullptr, &required) != 1) {
    throwFromOpenSsl(
        "EVP_DigestSignFinal(size query) failed", "openssl", schemeName_);
  }
  if (out.size() < required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "signature output buffer too small",
        .provider = "openssl",
        .scheme = schemeName_,
        .requiredOutputSize = required,
    });
  }
  std::size_t written = out.size();
  if (EVP_DigestSignFinal(mdCtx_.get(), out.data(), &written) != 1) {
    throwFromOpenSsl("EVP_DigestSignFinal failed", "openssl", schemeName_);
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = written;
  }
  reset();
  return;
}

void OpenSslDigestSigner::sign(
    ByteSpan data,
    MutableByteSpan out,
    std::size_t* bytesWritten) {
  reset();
  update(data);
  final(out, bytesWritten);
}

const IPrivateKey& OpenSslDigestSigner::privateKey() const noexcept {
  return *key_;
}

const IHashScheme& OpenSslDigestSigner::hashScheme() const noexcept {
  return *hashScheme_;
}

}  // namespace lumesof::crypto::openssl
