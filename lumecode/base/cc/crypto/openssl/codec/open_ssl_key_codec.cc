#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_key_codec.h"

#include <openssl/evp.h>
#include <openssl/pem.h>

#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"

namespace lumesof::crypto::openssl {
namespace {

using BioPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;

BioPtr newMemBio(ByteSpan encoded) {
  return BioPtr(
      BIO_new_mem_buf(
          const_cast<unsigned char*>(encoded.data()),
          static_cast<int>(encoded.size())),
      &BIO_free);
}

EvpPkeyPtr parsePrivateKeyFromPem(
    ByteSpan encoded, std::optional<ByteSpan> passphrase) {
  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(
        makeOpenSslError("BIO_new_mem_buf failed", "openssl", "PEM-PRIVATE"));
  }
  std::vector<unsigned char> pass;
  void* passData = nullptr;
  if (passphrase.has_value()) {
    pass.assign(passphrase->begin(), passphrase->end());
    pass.push_back(0);
    passData = pass.data();
  }
  EVP_PKEY* pkey =
      PEM_read_bio_PrivateKey(bio.get(), nullptr, nullptr, passData);
  if (pkey == nullptr) {
    throwCryptoError(makeOpenSslError(
        "PEM_read_bio_PrivateKey failed", "openssl", "PEM-PRIVATE"));
  }
  return makeEvpPkeyPtr(pkey);
}

EvpPkeyPtr parsePrivateKeyFromDer(ByteSpan encoded) {
  const unsigned char* p = encoded.data();
  EVP_PKEY* pkey =
      d2i_AutoPrivateKey(nullptr, &p, static_cast<long>(encoded.size()));
  if (pkey == nullptr) {
    throwCryptoError(
        makeOpenSslError("d2i_AutoPrivateKey failed", "openssl", "DER-PRIVATE"));
  }
  return makeEvpPkeyPtr(pkey);
}

EvpPkeyPtr parsePublicKeyFromPem(ByteSpan encoded) {
  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(
        makeOpenSslError("BIO_new_mem_buf failed", "openssl", "PEM-PUBLIC"));
  }
  EVP_PKEY* pkey = PEM_read_bio_PUBKEY(bio.get(), nullptr, nullptr, nullptr);
  if (pkey == nullptr) {
    throwCryptoError(
        makeOpenSslError("PEM_read_bio_PUBKEY failed", "openssl", "PEM-PUBLIC"));
  }
  return makeEvpPkeyPtr(pkey);
}

EvpPkeyPtr parsePublicKeyFromDer(ByteSpan encoded) {
  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(
        makeOpenSslError("BIO_new_mem_buf failed", "openssl", "DER-PUBLIC"));
  }
  EVP_PKEY* pkey = d2i_PUBKEY_bio(bio.get(), nullptr);
  if (pkey == nullptr) {
    throwCryptoError(
        makeOpenSslError("d2i_PUBKEY_bio failed", "openssl", "DER-PUBLIC"));
  }
  return makeEvpPkeyPtr(pkey);
}

}  // namespace

std::string_view OpenSslKeyCodec::objectType() const noexcept {
  return "key-codec";
}

std::string_view OpenSslKeyCodec::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslKeyCodec::schemeName() const noexcept {
  return "KEY";
}

std::shared_ptr<IPrivateKey> OpenSslKeyCodec::parsePrivateKey(
    ByteSpan encoded,
    KeyFormat format,
    std::optional<ByteSpan> passphrase) const {
  if (encoded.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "private key bytes are empty",
        .provider = "openssl",
    });
  }
  EvpPkeyPtr parsed = makeEvpPkeyPtr(nullptr);
  if (format == KeyFormat::kPem || format == KeyFormat::kPkcs8Pem ||
      format == KeyFormat::kTraditionalPem) {
    parsed = parsePrivateKeyFromPem(encoded, passphrase);
  } else if (format == KeyFormat::kDer || format == KeyFormat::kPkcs8Der ||
             format == KeyFormat::kTraditionalDer) {
    parsed = parsePrivateKeyFromDer(encoded);
  } else {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported private key format",
        .provider = "openssl",
    });
  }
  return std::make_shared<OpenSslPrivateKey>(std::move(parsed));
}

std::shared_ptr<IPublicKey> OpenSslKeyCodec::parsePublicKey(
    ByteSpan encoded,
    KeyFormat format) const {
  if (encoded.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "public key bytes are empty",
        .provider = "openssl",
    });
  }
  EvpPkeyPtr parsed = makeEvpPkeyPtr(nullptr);
  if (format == KeyFormat::kPem || format == KeyFormat::kSubjectPublicKeyInfoPem) {
    parsed = parsePublicKeyFromPem(encoded);
  } else if (format == KeyFormat::kDer || format == KeyFormat::kSubjectPublicKeyInfoDer) {
    parsed = parsePublicKeyFromDer(encoded);
  } else {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported public key format",
        .provider = "openssl",
    });
  }
  return std::make_shared<OpenSslPublicKey>(std::move(parsed));
}

}  // namespace lumesof::crypto::openssl
