#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_digest_verifier.h"

#include <openssl/evp.h>
#include <openssl/rsa.h>

#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

namespace lumesof::crypto::openssl {

OpenSslDigestVerifier::OpenSslDigestVerifier(
    std::shared_ptr<OpenSslPublicKey> key,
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

std::string_view OpenSslDigestVerifier::objectType() const noexcept {
  return "verifier";
}

std::string_view OpenSslDigestVerifier::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslDigestVerifier::schemeName() const noexcept {
  return schemeName_;
}

void OpenSslDigestVerifier::reset() {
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
  if (EVP_DigestVerifyInit(mdCtx_.get(), &pkeyCtx, md, nullptr, key_->nativeKey()) != 1) {
    throwFromOpenSsl("EVP_DigestVerifyInit failed", "openssl", schemeName_);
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

void OpenSslDigestVerifier::update(
    ByteSpan data) {
  if (!data.empty() && EVP_DigestVerifyUpdate(mdCtx_.get(), data.data(), data.size()) != 1) {
    throwFromOpenSsl("EVP_DigestVerifyUpdate failed", "openssl", schemeName_);
  }
  return;
}

bool OpenSslDigestVerifier::finalVerify(
    ByteSpan signature) {
  const int rc = EVP_DigestVerifyFinal(
      mdCtx_.get(), signature.data(), signature.size());
  if (rc == 1) {
    reset();
    return true;
  }
  if (rc == 0) {
    reset();
    return false;
  }
  throwCryptoError(
      makeOpenSslError("EVP_DigestVerifyFinal failed", "openssl", schemeName_));
}

bool OpenSslDigestVerifier::verify(
    ByteSpan data,
    ByteSpan signature) {
  reset();
  update(data);
  return finalVerify(signature);
}

const IPublicKey& OpenSslDigestVerifier::publicKey() const noexcept {
  return *key_;
}

const IHashScheme& OpenSslDigestVerifier::hashScheme() const noexcept {
  return *hashScheme_;
}

}  // namespace lumesof::crypto::openssl
