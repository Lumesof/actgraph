#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateChain final : public ICertificateChain {
 public:
  OpenSslCertificateChain() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t size() const noexcept override;
  [[nodiscard]] std::shared_ptr<ICertificate> certificateAt(
      std::size_t index) const override;
  void append(std::shared_ptr<ICertificate> cert) override;

  [[nodiscard]] const std::vector<std::shared_ptr<ICertificate>>& certificates() const;

 private:
  std::vector<std::shared_ptr<ICertificate>> certs_;
};

}  // namespace lumesof::crypto::openssl
