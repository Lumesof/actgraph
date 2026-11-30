#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/mac/mac.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL-backed HMAC worker.
 */
class OpenSslHmac final : public IHmac {
 public:
  OpenSslHmac(
      std::shared_ptr<IHashScheme> hashScheme,
      std::string digestName,
      CryptoBytes key);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t tagSize() const noexcept override;

  void reset() override;
  void update(ByteSpan data) override;
  void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) override;
  void mac(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override;

 [[nodiscard]] const IHashScheme& hashScheme() const noexcept override;

 private:
  std::shared_ptr<IHashScheme> hashScheme_;
  std::string schemeName_;
  std::string digestName_;
  CryptoBytes key_;
  std::size_t tagSize_;
  std::unique_ptr<EVP_MAC, decltype(&EVP_MAC_free)> mac_;
  EvpMacCtxPtr macCtx_;
};

}  // namespace lumesof::crypto::openssl
