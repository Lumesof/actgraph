#pragma once

#include <openssl/evp.h>

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/aead/aead.h"

namespace lumesof::crypto::openssl {

class OpenSslAesGcmCipher final : public IAeadCipher {
 public:
  OpenSslAesGcmCipher(std::string schemeName, CryptoBytes key);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t keySize() const noexcept override;
  [[nodiscard]] std::size_t nonceSize() const noexcept override;
  [[nodiscard]] std::size_t tagSize() const noexcept override;
  [[nodiscard]] std::size_t ciphertextSize(
      std::size_t plaintextSize) const noexcept override;
  [[nodiscard]] std::size_t maxPlaintextSize(
      std::size_t ciphertextAndTagSize) const noexcept override;

  void seal(
      ByteSpan plaintext,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;

  void open(
      ByteSpan ciphertextAndTag,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;

 private:
  [[nodiscard]] const EVP_CIPHER* _cipher() const;

  std::string schemeName_;
  CryptoBytes key_;
};

}  // namespace lumesof::crypto::openssl
