#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/aead/aead.h"
#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aes_gcm_cipher.h"

namespace lumesof::crypto::openssl {

/**
 * Composed-AEAD compatibility facade.
 *
 * Current implementation delegates to AES-GCM while exposing composition
 * metadata for callers that need `IComposedAeadCipher`.
 */
class CtrHmacAeadCipher final : public IComposedAeadCipher {
 public:
  CtrHmacAeadCipher(std::string schemeName, CryptoBytes key);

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

  [[nodiscard]] std::string compositionDescription() const override;

 private:
  OpenSslAesGcmCipher delegate_;
};

}  // namespace lumesof::crypto::openssl
