#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aes_gcm_cipher.h"

#include <openssl/evp.h>

#include <algorithm>
#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

OpenSslAesGcmCipher::OpenSslAesGcmCipher(std::string schemeName, CryptoBytes key)
    : schemeName_(std::move(schemeName)), key_(std::move(key)) {}

std::string_view OpenSslAesGcmCipher::objectType() const noexcept {
  return "aead-cipher";
}

std::string_view OpenSslAesGcmCipher::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslAesGcmCipher::schemeName() const noexcept {
  return schemeName_;
}

std::size_t OpenSslAesGcmCipher::keySize() const noexcept {
  return key_.size();
}

std::size_t OpenSslAesGcmCipher::nonceSize() const noexcept {
  return 12;
}

std::size_t OpenSslAesGcmCipher::tagSize() const noexcept {
  return 16;
}

std::size_t OpenSslAesGcmCipher::ciphertextSize(std::size_t plaintextSize) const noexcept {
  return plaintextSize + tagSize();
}

std::size_t OpenSslAesGcmCipher::maxPlaintextSize(
    std::size_t ciphertextAndTagSize) const noexcept {
  return ciphertextAndTagSize < tagSize() ? 0 : ciphertextAndTagSize - tagSize();
}

void OpenSslAesGcmCipher::seal(
    ByteSpan plaintext,
    ByteSpan nonce,
    ByteSpan aad,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  if (nonce.size() != nonceSize()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "nonce must be 12 bytes",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  const std::size_t required = ciphertextSize(plaintext.size());
  if (out.size() < required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "seal output buffer too small",
        .provider = "openssl",
        .scheme = schemeName_,
        .requiredOutputSize = required,
    });
  }

  EvpCipherCtxPtr ctx = makeEvpCipherCtxPtr(EVP_CIPHER_CTX_new());
  if (ctx == nullptr) {
    throwFromOpenSsl("EVP_CIPHER_CTX_new failed", "openssl", schemeName_);
  }
  const EVP_CIPHER* cipher = _cipher();
  if (cipher == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported AES-GCM key size",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }

  if (EVP_EncryptInit_ex(ctx.get(), cipher, nullptr, nullptr, nullptr) != 1) {
    throwFromOpenSsl("EVP_EncryptInit_ex(cipher) failed", "openssl", schemeName_);
  }
  if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_IVLEN, nonce.size(), nullptr) != 1) {
    throwFromOpenSsl("set IV length failed", "openssl", schemeName_);
  }
  if (EVP_EncryptInit_ex(ctx.get(), nullptr, nullptr, key_.data(), nonce.data()) != 1) {
    throwFromOpenSsl("EVP_EncryptInit_ex(key/iv) failed", "openssl", schemeName_);
  }

  int written = 0;
  if (!aad.empty()) {
    if (EVP_EncryptUpdate(ctx.get(), nullptr, &written, aad.data(), aad.size()) != 1) {
      throwFromOpenSsl("EVP_EncryptUpdate(aad) failed", "openssl", schemeName_);
    }
  }

  int ctLen = 0;
  if (!plaintext.empty()) {
    if (EVP_EncryptUpdate(ctx.get(), out.data(), &ctLen, plaintext.data(), plaintext.size()) !=
        1) {
      throwFromOpenSsl("EVP_EncryptUpdate(data) failed", "openssl", schemeName_);
    }
  }
  int finalLen = 0;
  if (EVP_EncryptFinal_ex(ctx.get(), out.data() + ctLen, &finalLen) != 1) {
    throwFromOpenSsl("EVP_EncryptFinal_ex failed", "openssl", schemeName_);
  }
  std::size_t total = static_cast<std::size_t>(ctLen + finalLen);
  if (EVP_CIPHER_CTX_ctrl(
          ctx.get(), EVP_CTRL_GCM_GET_TAG, tagSize(), out.data() + total) != 1) {
    throwFromOpenSsl("get GCM tag failed", "openssl", schemeName_);
  }
  total += tagSize();

  if (bytesWritten != nullptr) {
    *bytesWritten = total;
  }
  return;
}

void OpenSslAesGcmCipher::open(
    ByteSpan ciphertextAndTag,
    ByteSpan nonce,
    ByteSpan aad,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  if (nonce.size() != nonceSize()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "nonce must be 12 bytes",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  if (ciphertextAndTag.size() < tagSize()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "ciphertext shorter than tag",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  const std::size_t ciphertextLen = ciphertextAndTag.size() - tagSize();
  if (out.size() < ciphertextLen) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "open output buffer too small",
        .provider = "openssl",
        .scheme = schemeName_,
        .requiredOutputSize = ciphertextLen,
    });
  }

  EvpCipherCtxPtr ctx = makeEvpCipherCtxPtr(EVP_CIPHER_CTX_new());
  if (ctx == nullptr) {
    throwFromOpenSsl("EVP_CIPHER_CTX_new failed", "openssl", schemeName_);
  }
  const EVP_CIPHER* cipher = _cipher();
  if (cipher == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported AES-GCM key size",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }

  if (EVP_DecryptInit_ex(ctx.get(), cipher, nullptr, nullptr, nullptr) != 1) {
    throwFromOpenSsl("EVP_DecryptInit_ex(cipher) failed", "openssl", schemeName_);
  }
  if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_IVLEN, nonce.size(), nullptr) != 1) {
    throwFromOpenSsl("set IV length failed", "openssl", schemeName_);
  }
  if (EVP_DecryptInit_ex(ctx.get(), nullptr, nullptr, key_.data(), nonce.data()) != 1) {
    throwFromOpenSsl("EVP_DecryptInit_ex(key/iv) failed", "openssl", schemeName_);
  }

  int written = 0;
  if (!aad.empty()) {
    if (EVP_DecryptUpdate(ctx.get(), nullptr, &written, aad.data(), aad.size()) != 1) {
      throwFromOpenSsl("EVP_DecryptUpdate(aad) failed", "openssl", schemeName_);
    }
  }

  int ptLen = 0;
  if (ciphertextLen > 0) {
    if (EVP_DecryptUpdate(
            ctx.get(), out.data(), &ptLen, ciphertextAndTag.data(), ciphertextLen) != 1) {
      throwFromOpenSsl("EVP_DecryptUpdate(data) failed", "openssl", schemeName_);
    }
  }

  unsigned char tag[16];
  std::copy(
      ciphertextAndTag.data() + ciphertextLen,
      ciphertextAndTag.data() + ciphertextAndTag.size(),
      tag);
  if (EVP_CIPHER_CTX_ctrl(ctx.get(), EVP_CTRL_GCM_SET_TAG, tagSize(), tag) != 1) {
    throwFromOpenSsl("set GCM tag failed", "openssl", schemeName_);
  }

  int finalLen = 0;
  const int rc = EVP_DecryptFinal_ex(ctx.get(), out.data() + ptLen, &finalLen);
  if (rc != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kAuthenticationFailed,
        .message = "GCM tag verification failed",
        .provider = "openssl",
        .scheme = schemeName_,
    });
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = static_cast<std::size_t>(ptLen + finalLen);
  }
  return;
}

const EVP_CIPHER* OpenSslAesGcmCipher::_cipher() const {
  if (key_.size() == 16) {
    return EVP_aes_128_gcm();
  }
  if (key_.size() == 32) {
    return EVP_aes_256_gcm();
  }
  return nullptr;
}

}  // namespace lumesof::crypto::openssl
