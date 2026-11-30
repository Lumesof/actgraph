#pragma once

#include <memory>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateStore final : public ICertificateStore {
 public:
  OpenSslCertificateStore();

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  void addTrustedRoot(
      std::shared_ptr<ICertificate> cert) override;
  void addIntermediate(
      std::shared_ptr<ICertificate> cert) override;

  [[nodiscard]] X509_STORE* nativeStore() const;
  [[nodiscard]] const std::vector<std::shared_ptr<ICertificate>>& trustedRoots() const;
  [[nodiscard]] const std::vector<std::shared_ptr<ICertificate>>& intermediates() const;

 private:
  void _add(
      std::shared_ptr<ICertificate> cert,
      std::vector<std::shared_ptr<ICertificate>>& target,
      std::string_view what);

  X509StorePtr store_;
  std::vector<std::shared_ptr<ICertificate>> trustedRoots_;
  std::vector<std::shared_ptr<ICertificate>> intermediates_;
};

}  // namespace lumesof::crypto::openssl
