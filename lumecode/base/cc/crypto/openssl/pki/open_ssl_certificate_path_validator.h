#pragma once

#include <memory>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificatePathValidator final : public ICertificatePathValidator {
 public:
  OpenSslCertificatePathValidator() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] CertificateValidationResult validate(
      std::shared_ptr<ICertificate> leaf,
      std::shared_ptr<ICertificateChain> presentedChain,
      std::shared_ptr<ICertificateStore> trustStore,
      const CertificateValidationParams& params) const override;
};

}  // namespace lumesof::crypto::openssl
