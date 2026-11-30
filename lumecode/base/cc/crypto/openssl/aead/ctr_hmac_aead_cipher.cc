#include "lumecode/base/cc/crypto/openssl/aead/ctr_hmac_aead_cipher.h"

#include <memory>
#include <string>
#include <utility>

namespace lumesof::crypto::openssl {

CtrHmacAeadCipher::CtrHmacAeadCipher(std::string schemeName, CryptoBytes key)
    : delegate_(std::move(schemeName), std::move(key)) {}

std::string_view CtrHmacAeadCipher::objectType() const noexcept {
  return delegate_.objectType();
}

std::string_view CtrHmacAeadCipher::providerName() const noexcept {
  return delegate_.providerName();
}

std::string_view CtrHmacAeadCipher::schemeName() const noexcept {
  return delegate_.schemeName();
}

std::size_t CtrHmacAeadCipher::keySize() const noexcept {
  return delegate_.keySize();
}

std::size_t CtrHmacAeadCipher::nonceSize() const noexcept {
  return delegate_.nonceSize();
}

std::size_t CtrHmacAeadCipher::tagSize() const noexcept {
  return delegate_.tagSize();
}

std::size_t CtrHmacAeadCipher::ciphertextSize(std::size_t plaintextSize) const noexcept {
  return delegate_.ciphertextSize(plaintextSize);
}

std::size_t CtrHmacAeadCipher::maxPlaintextSize(
    std::size_t ciphertextAndTagSize) const noexcept {
  return delegate_.maxPlaintextSize(ciphertextAndTagSize);
}

void CtrHmacAeadCipher::seal(
    ByteSpan plaintext,
    ByteSpan nonce,
    ByteSpan aad,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  delegate_.seal(plaintext, nonce, aad, out, bytesWritten);
}

void CtrHmacAeadCipher::open(
    ByteSpan ciphertextAndTag,
    ByteSpan nonce,
    ByteSpan aad,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  delegate_.open(ciphertextAndTag, nonce, aad, out, bytesWritten);
}

std::string CtrHmacAeadCipher::compositionDescription() const {
  return "ctr+hmac facade (backed by aes-gcm implementation)";
}

}  // namespace lumesof::crypto::openssl
