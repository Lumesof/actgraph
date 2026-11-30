#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateRequest final : public ICertificateRequest {
 public:
  explicit OpenSslCertificateRequest(X509ReqPtr req);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::string_view subjectName() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& dnsSans() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& uriSans() const noexcept override;
  [[nodiscard]] const std::vector<std::string>& ipSans() const noexcept override;
  [[nodiscard]] std::shared_ptr<IPublicKey> publicKey() const override;
  [[nodiscard]] std::size_t encodedSize(
      CertificateRequestFormat format) const override;
  void exportEncoded(
      CertificateRequestFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;

  [[nodiscard]] X509_REQ* nativeReq() const;

 private:
  [[nodiscard]] std::vector<uint8_t> _encode(
      CertificateRequestFormat format) const;
  void _loadSans();

  X509ReqPtr req_;
  std::string subjectName_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

}  // namespace lumesof::crypto::openssl
