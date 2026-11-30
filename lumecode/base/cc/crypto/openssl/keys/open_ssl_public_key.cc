#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"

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

}  // namespace

OpenSslPublicKey::OpenSslPublicKey(EvpPkeyPtr pkey) : pkey_(std::move(pkey)) {}

std::string_view OpenSslPublicKey::objectType() const noexcept {
  return "public-key";
}

std::string_view OpenSslPublicKey::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslPublicKey::schemeName() const noexcept {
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

KeyAlgorithm OpenSslPublicKey::keyAlgorithm() const noexcept {
  return keyAlgorithmFromEvpPkey(pkey_.get());
}

std::size_t OpenSslPublicKey::getKeySize() const noexcept {
  return keySizeBytesFromEvpPkey(pkey_.get());
}

std::size_t OpenSslPublicKey::subjectPublicKeyInfoSize(
    KeyFormat format) const {
  std::vector<uint8_t> encoded = _encodeSpki(format);
  return encoded.size();
}

void OpenSslPublicKey::exportSubjectPublicKeyInfo(
    KeyFormat format,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  std::vector<uint8_t> encoded = _encodeSpki(format);
  if (out.size() < encoded.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "public key output buffer too small",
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

EVP_PKEY* OpenSslPublicKey::nativeKey() const {
  return pkey_.get();
}

std::vector<uint8_t> OpenSslPublicKey::_encodeSpki(KeyFormat format) const {
  if (pkey_ == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "public key is null",
        .provider = "openssl",
    });
  }

  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    throwCryptoError(makeOpenSslError("BIO_new failed", "openssl", "SPKI"));
  }

  if (format == KeyFormat::kPem || format == KeyFormat::kSubjectPublicKeyInfoPem) {
    if (PEM_write_bio_PUBKEY(bio.get(), pkey_.get()) != 1) {
      throwCryptoError(
          makeOpenSslError("PEM_write_bio_PUBKEY failed", "openssl", "SPKI-PEM"));
    }
    return bioToBytes(bio.get());
  }
  if (format == KeyFormat::kDer || format == KeyFormat::kSubjectPublicKeyInfoDer) {
    if (i2d_PUBKEY_bio(bio.get(), pkey_.get()) != 1) {
      throwCryptoError(
          makeOpenSslError("i2d_PUBKEY_bio failed", "openssl", "SPKI-DER"));
    }
    return bioToBytes(bio.get());
  }

  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kUnsupportedScheme,
      .message = "unsupported public key format",
      .provider = "openssl",
  });
}

}  // namespace lumesof::crypto::openssl
