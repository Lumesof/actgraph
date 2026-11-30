#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL hash scheme descriptor and hasher factory.
 */
class OpenSslHashScheme final : public IHashScheme {
 public:
  OpenSslHashScheme(std::string schemeName, std::string digestName);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t digestSize() const noexcept override;
  [[nodiscard]] std::unique_ptr<IHasher> createHasher() const override;

  [[nodiscard]] std::string_view digestName() const noexcept;

 private:
  std::string schemeName_;
  std::string digestName_;
};

}  // namespace lumesof::crypto::openssl
