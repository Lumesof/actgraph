#include "lumecode/base/cc/lumesof/lumesof.h"

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "absl/status/status.h"
#include <gtest/gtest.h>

#include "lumecode/base/cc/crypto/crypto.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_provider.h"
#include "lumecode/base/cc/crypto/provider_bootstrap.h"

namespace lumesof {
namespace {

class TestCryptoProvider final : public crypto::ICryptoProvider {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "provider";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "test-provider";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "test";
  }

  [[nodiscard]] std::shared_ptr<crypto::IHashScheme> getHashScheme(
      std::string_view scheme) const override {
    _unsupported("getHashScheme", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::ISignatureScheme> getSignatureScheme(
      std::string_view scheme) const override {
    _unsupported("getSignatureScheme", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::IAeadScheme> getAeadScheme(
      std::string_view scheme) const override {
    _unsupported("getAeadScheme", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificateCodec>
  getCertificateCodec() const override {
    _unsupported("getCertificateCodec");
  }

  [[nodiscard]] std::shared_ptr<crypto::IKeyCodec> getKeyCodec()
      const override {
    _unsupported("getKeyCodec");
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificateStore>
  createCertificateStore() const override {
    _unsupported("createCertificateStore");
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificateChain>
  createCertificateChain() const override {
    _unsupported("createCertificateChain");
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificatePathValidator>
  createCertificatePathValidator() const override {
    _unsupported("createCertificatePathValidator");
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificateIssuer>
  createCertificateIssuer() const override {
    _unsupported("createCertificateIssuer");
  }

  void fillRandomBytes(crypto::MutableByteSpan out) const override {
    static_cast<void>(out);
    _unsupported("fillRandomBytes");
  }

  [[nodiscard]] std::shared_ptr<crypto::IPrivateKey> generatePrivateKey(
      std::string_view scheme) const override {
    _unsupported("generatePrivateKey", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::ISymmetricKey> createSymmetricKey(
      crypto::CryptoBytes keyBytes, std::string_view scheme) const override {
    static_cast<void>(keyBytes);
    _unsupported("createSymmetricKey", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::ISymmetricKey> generateSymmetricKey(
      std::string_view scheme) const override {
    _unsupported("generateSymmetricKey", scheme);
  }

  [[nodiscard]] std::shared_ptr<crypto::ICertificateRequestBuilder>
  createCertificateRequestBuilder() const override {
    _unsupported("createCertificateRequestBuilder");
  }

 private:
  [[noreturn]] void _unsupported(std::string_view operation) const {
    crypto::throwCryptoError(crypto::CryptoError{
        .code = crypto::CryptoErrorCode::kUnsupportedScheme,
        .message = std::string(operation) + " not implemented",
        .provider = std::string(providerName()),
        .scheme = std::string(schemeName()),
    });
  }

  [[noreturn]] void _unsupported(
      std::string_view operation, std::string_view scheme) const {
    crypto::throwCryptoError(crypto::CryptoError{
        .code = crypto::CryptoErrorCode::kUnsupportedScheme,
        .message = std::string(operation) + " not implemented",
        .provider = std::string(providerName()),
        .scheme = std::string(scheme),
    });
  }
};

TEST(LumesofTest, test_initLumesofAcceptsInjectedCryptoProvider) {
  int argc = 1;
  char arg0[] = "lumesof_test";
  char* argvStorage[] = {arg0, nullptr};
  char** argv = argvStorage;

  initLumesof(argc, argv, std::make_unique<TestCryptoProvider>());

  std::unique_ptr<crypto::ICryptoProvider> provider =
      crypto::takeBootstrapCryptoProvider();
  ASSERT_NE(provider, nullptr);
  EXPECT_EQ(provider->providerName(), "test-provider");
}

}  // namespace
}  // namespace lumesof
