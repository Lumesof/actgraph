#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/aead/aead.h"

namespace lumesof::crypto::openssl {

class OpenSslAeadScheme final : public IAeadScheme {
 public:
  OpenSslAeadScheme(std::string schemeName, std::size_t keySizeBytes);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t keySize() const noexcept override;
  [[nodiscard]] std::size_t nonceSize() const noexcept override;
  [[nodiscard]] std::size_t tagSize() const noexcept override;

  [[nodiscard]] std::unique_ptr<IAeadCipher> createCipher(
      std::shared_ptr<ISymmetricKey> key) const override;

 private:
  std::string schemeName_;
  std::size_t keySizeBytes_;
};

}  // namespace lumesof::crypto::openssl
