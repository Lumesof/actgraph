#pragma once

#include <memory>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/pki/certificate.h"

namespace lumesof::crypto {

/**
 * Parse surface for certificate and CSR encodings.
 */
class ICertificateCodec : public ICryptoObject {
 public:
  ~ICertificateCodec() override = default;

  [[nodiscard]] virtual std::shared_ptr<ICertificate> parseCertificate(
      ByteSpan encoded,
      CertificateFormat format) const = 0;

  [[nodiscard]] virtual std::shared_ptr<ICertificateChain> parseCertificateChain(
      ByteSpan encoded,
      CertificateFormat format) const = 0;

  [[nodiscard]] virtual std::shared_ptr<ICertificateRequest>
  parseCertificateRequest(
      ByteSpan encoded,
      CertificateRequestFormat format) const = 0;
};

}  // namespace lumesof::crypto
