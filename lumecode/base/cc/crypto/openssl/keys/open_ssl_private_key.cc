#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"

#include <openssl/evp.h>
#include <openssl/pem.h>

#include <algorithm>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_key_util.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"

namespace lumesof::crypto::openssl {
namespace {

using BioPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;

std::vector<uint8_t> bioToBytes(BIO* bio) {
  BUF_MEM* mem = nullptr;
  BIO_get_mem_ptr(bio, &mem);
  if (mem == nullptr || mem->data == nullptr || mem->length == 0) {
    return {};
  }
  std::vector<uint8_t> out(mem->data, mem->data + mem->length);
  return out;
}

EvpPkeyPtr cloneKey(EVP_PKEY* pkey) {
  if (pkey == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY_up_ref(pkey);
  return makeEvpPkeyPtr(pkey);
}

}  // namespace

OpenSslPrivateKey::OpenSslPrivateKey(EvpPkeyPtr pkey) : pkey_(std::move(pkey)) {}

std::string_view OpenSslPrivateKey::objectType() const noexcept {
  return "private-key";
}

std::string_view OpenSslPrivateKey::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslPrivateKey::schemeName() const noexcept {
  switch (keyAlgorithm()) {
    case KeyAlgorithm::kRsa:
      return "RSA";
    case KeyAlgorithm::kEcdsa:
      return "EC";
    case KeyAlgorithm::kEd25519:
      return "ED25519";
    case KeyAlgorithm::kX25519:
      return "X25519";
    default:
      return "UNKNOWN";
  }
}

KeyAlgorithm OpenSslPrivateKey::keyAlgorithm() const noexcept {
  return keyAlgorithmFromEvpPkey(pkey_.get());
}

std::size_t OpenSslPrivateKey::getKeySize() const noexcept {
  return keySizeBytesFromEvpPkey(pkey_.get());
}

std::shared_ptr<IPublicKey> OpenSslPrivateKey::getPubKey() const {
  if (pkey_ == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "private key is null",
        .provider = "openssl",
    });
  }
  EvpPkeyPtr pub = cloneKey(pkey_.get());
  return std::make_shared<OpenSslPublicKey>(std::move(pub));
}

std::size_t OpenSslPrivateKey::pkcs8Size(
    KeyFormat format) const {
  std::vector<uint8_t> encoded = _encodePkcs8(format);
  return encoded.size();
}

void OpenSslPrivateKey::exportPkcs8(
    KeyFormat format,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  std::vector<uint8_t> encoded = _encodePkcs8(format);
  if (out.size() < encoded.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "private key output buffer too small",
        .provider = "openssl",
        .requiredOutputSize = encoded.size(),
    });
  }
  std::copy(encoded.begin(), encoded.end(), out.begin());
  if (bytesWritten != nullptr) {
    *bytesWritten = encoded.size();
  }
  return;
}

EVP_PKEY* OpenSslPrivateKey::nativeKey() const {
  return pkey_.get();
}

std::vector<uint8_t> OpenSslPrivateKey::_encodePkcs8(KeyFormat format) const {
  if (pkey_ == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "private key is null",
        .provider = "openssl",
    });
  }

  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    throwCryptoError(makeOpenSslError("BIO_new failed", "openssl", "PKCS8"));
  }

  if (format == KeyFormat::kPem || format == KeyFormat::kPkcs8Pem ||
      format == KeyFormat::kTraditionalPem) {
    if (PEM_write_bio_PKCS8PrivateKey(bio.get(), pkey_.get(), nullptr, nullptr, 0, nullptr, nullptr) != 1) {
      throwCryptoError(makeOpenSslError(
          "PEM_write_bio_PKCS8PrivateKey failed", "openssl", "PKCS8-PEM"));
    }
    return bioToBytes(bio.get());
  }
  if (format == KeyFormat::kDer || format == KeyFormat::kPkcs8Der ||
      format == KeyFormat::kTraditionalDer) {
    if (i2d_PrivateKey_bio(bio.get(), pkey_.get()) != 1) {
      throwCryptoError(
          makeOpenSslError("i2d_PrivateKey_bio failed", "openssl", "PKCS8-DER"));
    }
    return bioToBytes(bio.get());
  }

  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kUnsupportedScheme,
      .message = "unsupported private key format",
      .provider = "openssl",
  });
}

}  // namespace lumesof::crypto::openssl
