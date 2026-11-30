#pragma once

#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

namespace lumesof::crypto::openssl {

class OpenSslSymmetricKey final : public ISymmetricKey {
 public:
  OpenSslSymmetricKey(CryptoBytes key, std::string schemeName);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override;
  [[nodiscard]] std::size_t getKeySize() const noexcept override;

  void exportKey(
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;

 private:
  CryptoBytes key_;
  std::string schemeName_;
};

}  // namespace lumesof::crypto::openssl
