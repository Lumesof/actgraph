#pragma once

#include <memory>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/codec/certificate_codec.h"

namespace lumesof::crypto::openssl {

class OpenSslCertificateCodec final : public ICertificateCodec {
 public:
  OpenSslCertificateCodec() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::shared_ptr<ICertificate> parseCertificate(
      ByteSpan encoded,
      CertificateFormat format) const override;

  [[nodiscard]] std::shared_ptr<ICertificateChain> parseCertificateChain(
      ByteSpan encoded,
      CertificateFormat format) const override;

  [[nodiscard]] std::shared_ptr<ICertificateRequest> parseCertificateRequest(
      ByteSpan encoded,
      CertificateRequestFormat format) const override;
};

}  // namespace lumesof::crypto::openssl
