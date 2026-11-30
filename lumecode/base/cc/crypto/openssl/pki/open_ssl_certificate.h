#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificate final : public ICertificate {
 public:
  explicit OpenSslCertificate(X509Ptr cert);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::string_view subjectName() const noexcept override;
  [[nodiscard]] std::string_view issuerName() const noexcept override;
  [[nodiscard]] std::string_view serialNumber() const noexcept override;
  [[nodiscard]] std::size_t version() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& dnsSans() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& uriSans() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& ipSans() const noexcept override;

  [[nodiscard]] std::shared_ptr<IPublicKey> publicKey() const override;
  [[nodiscard]] std::size_t encodedSize(
      CertificateFormat format) const override;
  void exportEncoded(
      CertificateFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;
  void fingerprint(
      std::shared_ptr<IHashScheme> hashScheme,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;
  [[nodiscard]] bool isCa() const override;

  [[nodiscard]] X509* nativeCert() const;

 private:
  [[nodiscard]] std::vector<uint8_t> _encode(CertificateFormat format) const;
  [[nodiscard]] static std::string _nameToString(const X509_NAME* name);
  [[nodiscard]] static std::string _serialToString(const ASN1_INTEGER* serial);
  void _loadSans();

  X509Ptr cert_;
  std::string subjectName_;
  std::string issuerName_;
  std::string serialNumber_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

}  // namespace lumesof::crypto::openssl
