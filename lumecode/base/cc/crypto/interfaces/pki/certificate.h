#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"
#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"

namespace lumesof::crypto {

/**
 * Certificate path validation parameters.
 */
struct CertificateValidationParams {
  std::optional<std::string> expectedSubjectName;
  std::optional<std::string> expectedDnsName;
  std::optional<std::string> expectedUri;
  std::optional<std::string> expectedIpAddress;
  std::optional<std::int64_t> validationTimeUnixSeconds;
};

/**
 * Certificate path validation result.
 */
struct CertificateValidationResult {
  bool isValid = false;
  CryptoErrorCode failureCode = CryptoErrorCode::kNone;
  std::string failureMessage;
};

/**
 * Certificate issuance parameters.
 */
struct CertificateIssueParams {
  std::string serialNumber;
  std::string notBefore;
  std::string notAfter;
  bool isCa = false;
  std::optional<std::uint32_t> pathLengthConstraint;
  std::vector<std::string> dnsSans;
  std::vector<std::string> uriSans;
  std::vector<std::string> ipSans;
};

class ICertificate;

/**
 * Ordered certificate chain container.
 */
class ICertificateChain : public ICryptoObject {
 public:
  ~ICertificateChain() override = default;

  [[nodiscard]] virtual std::size_t size() const noexcept = 0;

  [[nodiscard]] virtual std::shared_ptr<ICertificate> certificateAt(
      std::size_t index) const = 0;

  virtual void append(std::shared_ptr<ICertificate> cert) = 0;
};

/**
 * X.509 certificate interface.
 */
class ICertificate : public ICryptoObject {
 public:
  ~ICertificate() override = default;

  [[nodiscard]] virtual std::string_view subjectName() const noexcept = 0;
  [[nodiscard]] virtual std::string_view issuerName() const noexcept = 0;
  [[nodiscard]] virtual std::string_view serialNumber() const noexcept = 0;
  [[nodiscard]] virtual std::size_t version() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& dnsSans() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& uriSans() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& ipSans() const noexcept = 0;

  [[nodiscard]] virtual std::shared_ptr<IPublicKey> publicKey() const = 0;

  [[nodiscard]] virtual std::size_t encodedSize(
      CertificateFormat format) const = 0;

  virtual void exportEncoded(
      CertificateFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  virtual void fingerprint(
      std::shared_ptr<IHashScheme> hashScheme,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  [[nodiscard]] std::vector<uint8_t> exportEncodedBytes(
      CertificateFormat format) const {
    std::vector<uint8_t> output(encodedSize(format));
    std::size_t written = 0;
    exportEncoded(
        format, MutableByteSpan(output.data(), output.size()), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "certificate export wrote past allocated output",
      });
    }
    output.resize(written);
    return output;
  }

  [[nodiscard]] std::vector<uint8_t> fingerprintBytes(
      std::shared_ptr<IHashScheme> hashScheme) const {
    std::vector<uint8_t> output(hashScheme->digestSize());
    std::size_t written = 0;
    fingerprint(
        std::move(hashScheme),
        MutableByteSpan(output.data(), output.size()),
        &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "fingerprint wrote past allocated output",
      });
    }
    output.resize(written);
    return output;
  }

  [[nodiscard]] virtual bool isCa() const = 0;
};

/**
 * Trust store for path validation.
 */
class ICertificateStore : public ICryptoObject {
 public:
  ~ICertificateStore() override = default;

  virtual void addTrustedRoot(
      std::shared_ptr<ICertificate> cert) = 0;

  virtual void addIntermediate(
      std::shared_ptr<ICertificate> cert) = 0;
};

/**
 * Path validation worker.
 */
class ICertificatePathValidator : public ICryptoObject {
 public:
  ~ICertificatePathValidator() override = default;

  [[nodiscard]] virtual CertificateValidationResult validate(
      std::shared_ptr<ICertificate> leaf,
      std::shared_ptr<ICertificateChain> presentedChain,
      std::shared_ptr<ICertificateStore> trustStore,
      const CertificateValidationParams& params) const = 0;
};

/**
 * Parsed certificate signing request.
 */
class ICertificateRequest : public ICryptoObject {
 public:
  ~ICertificateRequest() override = default;

  [[nodiscard]] virtual std::string_view subjectName() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& dnsSans() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& uriSans() const noexcept = 0;
  [[nodiscard]] virtual const std::vector<std::string>& ipSans() const noexcept = 0;

  [[nodiscard]] virtual std::shared_ptr<IPublicKey> publicKey() const = 0;

  [[nodiscard]] virtual std::size_t encodedSize(
      CertificateRequestFormat format) const = 0;

  virtual void exportEncoded(
      CertificateRequestFormat format,
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  [[nodiscard]] std::vector<uint8_t> exportEncodedBytes(
      CertificateRequestFormat format) const {
    std::vector<uint8_t> output(encodedSize(format));
    std::size_t written = 0;
    exportEncoded(
        format, MutableByteSpan(output.data(), output.size()), &written);
    if (written > output.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "csr export wrote past allocated output",
      });
    }
    output.resize(written);
    return output;
  }
};

/**
 * Certificate request builder.
 */
class ICertificateRequestBuilder : public ICryptoObject {
 public:
  ~ICertificateRequestBuilder() override = default;

  virtual void setSubjectName(std::string subjectName) = 0;
  virtual void addDnsSan(std::string dnsName) = 0;
  virtual void addUriSan(std::string uri) = 0;
  virtual void addIpSan(std::string ipAddress) = 0;

  [[nodiscard]] virtual std::shared_ptr<ICertificateRequest> build(
      std::shared_ptr<IPublicKey> publicKey,
      std::shared_ptr<IPrivateKey> signingKey,
      std::shared_ptr<ISignatureScheme> signatureScheme) const = 0;
};

/**
 * Certificate issuer worker.
 */
class ICertificateIssuer : public ICryptoObject {
 public:
  ~ICertificateIssuer() override = default;

  [[nodiscard]] virtual std::shared_ptr<ICertificate> issueCertificate(
      std::shared_ptr<ICertificateRequest> csr,
      std::shared_ptr<ICertificate> issuerCert,
      std::shared_ptr<IPrivateKey> issuerKey,
      std::shared_ptr<ISignatureScheme> signatureScheme,
      const CertificateIssueParams& params) const = 0;
};

}  // namespace lumesof::crypto
