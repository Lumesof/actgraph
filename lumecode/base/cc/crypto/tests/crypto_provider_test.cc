#include "lumecode/base/cc/crypto/interfaces/core/crypto_provider.h"

#include <array>
#include <functional>
#include <memory>
#include <string>
#include <string_view>

#include "gtest/gtest.h"
#include "lumecode/base/cc/crypto/crypto_bytes.h"

namespace lumesof::crypto {
namespace {

/**
 * Fake provider returning deterministic unsupported errors.
 *
 * Thread safety: immutable and thread-safe.
 */
class FakeProvider final : public ICryptoProvider {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "provider";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake-provider";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "provider";
  }
  [[nodiscard]] std::shared_ptr<IHashScheme> getHashScheme(
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ISignatureScheme> getSignatureScheme(
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<IAeadScheme> getAeadScheme(
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificateCodec> getCertificateCodec() const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<IKeyCodec> getKeyCodec() const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificateStore>
  createCertificateStore() const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificateChain>
  createCertificateChain() const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificatePathValidator>
  createCertificatePathValidator() const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificateIssuer>
  createCertificateIssuer() const override {
    _unsupported();
  }

  void fillRandomBytes(MutableByteSpan) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<IPrivateKey> generatePrivateKey(
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ISymmetricKey> createSymmetricKey(
      CryptoBytes,
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ISymmetricKey> generateSymmetricKey(
      std::string_view) const override {
    _unsupported();
  }

  [[nodiscard]] std::shared_ptr<ICertificateRequestBuilder>
  createCertificateRequestBuilder() const override {
    _unsupported();
  }

 private:
  [[noreturn]] static void _unsupported() {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported",
        .provider = "fake-provider",
        .scheme = "provider",
    });
  }
};

void expectUnsupported(const std::function<void()>& fn) {
  try {
    fn();
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
}

TEST(CryptoProviderTest, unsupportedLookupsReturnExpectedError) {
  FakeProvider provider;

  expectUnsupported([&] { static_cast<void>(provider.getHashScheme("SHA-256")); });
  expectUnsupported([&] {
    static_cast<void>(provider.getSignatureScheme("RSA-PSS-SHA-256"));
  });
  expectUnsupported([&] { static_cast<void>(provider.getAeadScheme("AES-256-GCM")); });
}

TEST(CryptoProviderTest, unsupportedFactoriesReturnExpectedError) {
  FakeProvider provider;

  expectUnsupported([&] { static_cast<void>(provider.getCertificateCodec()); });
  expectUnsupported([&] { static_cast<void>(provider.getKeyCodec()); });
  expectUnsupported([&] { static_cast<void>(provider.createCertificateStore()); });
  expectUnsupported([&] { static_cast<void>(provider.createCertificateChain()); });
  expectUnsupported(
      [&] { static_cast<void>(provider.createCertificatePathValidator()); });
  expectUnsupported([&] { static_cast<void>(provider.createCertificateIssuer()); });
  expectUnsupported([&] {
    std::array<uint8_t, 8> bytes{};
    provider.fillRandomBytes(MutableByteSpan(bytes.data(), bytes.size()));
  });
  expectUnsupported([&] { static_cast<void>(provider.generatePrivateKey("RSA-2048")); });
  expectUnsupported([&] {
    static_cast<void>(provider.generateSymmetricKey("AES-256-GCM"));
  });
  expectUnsupported(
      [&] { static_cast<void>(provider.createCertificateRequestBuilder()); });
}

}  // namespace
}  // namespace lumesof::crypto
