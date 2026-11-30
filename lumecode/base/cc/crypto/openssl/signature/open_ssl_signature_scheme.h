#pragma once

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hash_scheme.h"

namespace lumesof::crypto::openssl {

class OpenSslSignatureScheme final : public ISignatureScheme {
 public:
  explicit OpenSslSignatureScheme(std::string schemeName);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::unique_ptr<ISigner> createSigner(
      std::shared_ptr<IPrivateKey> key) const override;

  [[nodiscard]] std::unique_ptr<IVerifier> createVerifier(
      std::shared_ptr<IPublicKey> key) const override;

 private:
  std::string schemeName_;
};

}  // namespace lumesof::crypto::openssl
