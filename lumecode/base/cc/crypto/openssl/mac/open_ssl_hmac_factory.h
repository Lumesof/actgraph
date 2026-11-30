#pragma once

#include <memory>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/mac/mac.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL HMAC factory.
 */
class OpenSslHmacFactory final : public IHmacFactory {
 public:
  OpenSslHmacFactory() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::unique_ptr<IHmac> createHmac(
      std::shared_ptr<IHashScheme> hashScheme,
      CryptoBytes key) const override;
};

}  // namespace lumesof::crypto::openssl
