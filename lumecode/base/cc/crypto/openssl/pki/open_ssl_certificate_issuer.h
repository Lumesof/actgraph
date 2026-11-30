#pragma once

#include <memory>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateIssuer final : public ICertificateIssuer {
 public:
  OpenSslCertificateIssuer() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::shared_ptr<ICertificate> issueCertificate(
      std::shared_ptr<ICertificateRequest> csr,
      std::shared_ptr<ICertificate> issuerCert,
      std::shared_ptr<IPrivateKey> issuerKey,
      std::shared_ptr<ISignatureScheme> signatureScheme,
      const CertificateIssueParams& params) const override;
};

}  // namespace lumesof::crypto::openssl
