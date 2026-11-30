#pragma once

#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateRequestBuilder final : public ICertificateRequestBuilder {
 public:
  OpenSslCertificateRequestBuilder() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  void setSubjectName(std::string subjectName) override;
  void addDnsSan(std::string dnsName) override;
  void addUriSan(std::string uri) override;
  void addIpSan(std::string ipAddress) override;

  [[nodiscard]] std::shared_ptr<ICertificateRequest> build(
      std::shared_ptr<IPublicKey> publicKey,
      std::shared_ptr<IPrivateKey> signingKey,
      std::shared_ptr<ISignatureScheme> signatureScheme) const override;

 private:
  std::string subjectName_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

}  // namespace lumesof::crypto::openssl
