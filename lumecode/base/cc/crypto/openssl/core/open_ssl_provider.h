#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <unordered_set>

#include "lumecode/base/cc/crypto/crypto_bytes.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_provider.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL provider skeleton with deterministic scheme registry behavior.
 */
class OpenSslProvider final : public ICryptoProvider {
 public:
  explicit OpenSslProvider(std::string providerName = "openssl");

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::shared_ptr<IHashScheme> getHashScheme(
      std::string_view scheme) const override;

  /** From ICryptoProvider interface. Registers `SHA-256` only. */
  [[nodiscard]] std::shared_ptr<IResumableHashScheme> getResumableHashScheme(
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<ISignatureScheme> getSignatureScheme(
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<IAeadScheme> getAeadScheme(
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<ICertificateCodec> getCertificateCodec() const override;

  [[nodiscard]] std::shared_ptr<IKeyCodec> getKeyCodec() const override;

  [[nodiscard]] std::shared_ptr<ICertificateStore>
  createCertificateStore() const override;

  [[nodiscard]] std::shared_ptr<ICertificateChain>
  createCertificateChain() const override;

  [[nodiscard]] std::shared_ptr<ICertificatePathValidator>
  createCertificatePathValidator() const override;

  [[nodiscard]] std::shared_ptr<ICertificateIssuer>
  createCertificateIssuer() const override;

  void fillRandomBytes(MutableByteSpan out) const override;

  [[nodiscard]] std::shared_ptr<IPrivateKey> generatePrivateKey(
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<ISymmetricKey> createSymmetricKey(
      CryptoBytes keyBytes,
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<ISymmetricKey> generateSymmetricKey(
      std::string_view scheme) const override;

  [[nodiscard]] std::shared_ptr<ICertificateRequestBuilder>
  createCertificateRequestBuilder() const override;

 private:
  [[nodiscard]] bool _isSupportedHash(std::string_view scheme) const;
  [[nodiscard]] bool _isSupportedSignature(std::string_view scheme) const;
  [[nodiscard]] bool _isSupportedAead(std::string_view scheme) const;
  [[nodiscard]] bool _isSupportedKeyGeneration(std::string_view scheme) const;

  [[noreturn]] void _unsupported(
      std::string_view operation, std::string_view detail) const {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = std::string(operation) + ": " + std::string(detail),
        .provider = providerName_,
    });
  }

  std::string providerName_;
  std::unordered_set<std::string> hashSchemes_;
  std::unordered_set<std::string> signatureSchemes_;
  std::unordered_set<std::string> aeadSchemes_;
  std::unordered_set<std::string> keyGenerationSchemes_;
};

}  // namespace lumesof::crypto::openssl
