#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

class OpenSslPrivateKey final : public IPrivateKey {
 public:
  explicit OpenSslPrivateKey(EvpPkeyPtr pkey);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override;
  [[nodiscard]] std::size_t getKeySize() const noexcept override;

  [[nodiscard]] std::shared_ptr<IPublicKey> getPubKey() const override;

  [[nodiscard]] std::size_t pkcs8Size(
      KeyFormat format) const override;

  void exportPkcs8(
      KeyFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;

  [[nodiscard]] EVP_PKEY* nativeKey() const;

 private:
  [[nodiscard]] std::vector<uint8_t> _encodePkcs8(KeyFormat format) const;

  EvpPkeyPtr pkey_;
};

}  // namespace lumesof::crypto::openssl
