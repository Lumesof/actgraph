#include "lumecode/base/cc/crypto/crypto.h"

#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"
#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"

namespace lumesof::crypto {
namespace {

class FakeProvider final : public ICryptoProvider {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "provider";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "fake-provider";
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

  [[nodiscard]] std::shared_ptr<ICertificateCodec> getCertificateCodec()
      const override {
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
      CryptoBytes, std::string_view) const override {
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
        .message = "fake provider does not implement crypto objects",
        .provider = "fake",
    });
  }
};

void resetOpenSslProvider() {
  Crypto::initCrypto(std::make_unique<openssl::OpenSslProvider>());
}

TEST(CryptoSingletonTest, defaultProviderBootstrapsOpenSsl) {
  auto provider = Crypto::provider();
  ASSERT_NE(provider, nullptr);
  EXPECT_EQ(provider->providerName(), "openssl");
}

TEST(CryptoSingletonTest, initCryptoRejectsNullProvider) {
  try {
    Crypto::initCrypto(std::unique_ptr<ICryptoProvider>());
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInvalidArgument);
  }
}

TEST(CryptoSingletonTest, initCryptoReplacesProvider) {
  Crypto::initCrypto(std::make_unique<FakeProvider>());
  EXPECT_EQ(Crypto::provider()->providerName(), "fake");

  try {
    static_cast<void>(Crypto::sha256Hasher());
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }

  resetOpenSslProvider();
}

TEST(CryptoSingletonTest, sha256HasherDigestMatchesKnownVector) {
  resetOpenSslProvider();

  auto hasher = Crypto::sha256Hasher();

  const std::vector<uint8_t> input = {'a', 'b', 'c'};
  auto digest = hasher->digestBytes(ByteSpan(input.data(), input.size()));

  const std::vector<uint8_t> expected = {
      0xba, 0x78, 0x16, 0xbf, 0x8f, 0x01, 0xcf, 0xea,
      0x41, 0x41, 0x40, 0xde, 0x5d, 0xae, 0x22, 0x23,
      0xb0, 0x03, 0x61, 0xa3, 0x96, 0x17, 0x7a, 0x9c,
      0xb4, 0x10, 0xff, 0x61, 0xf2, 0x00, 0x15, 0xad,
  };
  EXPECT_EQ(digest, expected);
}

TEST(CryptoSingletonTest, createSha224HasherDigestMatchesKnownVector) {
  resetOpenSslProvider();

  auto hasher = Crypto::createSha224Hasher();

  const std::vector<uint8_t> input = {'a', 'b', 'c'};
  auto digest = hasher->digestBytes(ByteSpan(input.data(), input.size()));

  const std::vector<uint8_t> expected = {
      0x23, 0x09, 0x7d, 0x22, 0x34, 0x05, 0xd8, 0x22,
      0x86, 0x42, 0xa4, 0x77, 0xbd, 0xa2, 0x55, 0xb3,
      0x2a, 0xad, 0xbc, 0xe4, 0xbd, 0xa0, 0xb3, 0xf7,
      0xe3, 0x6c, 0x9d, 0xa7,
  };
  EXPECT_EQ(digest, expected);
}

TEST(CryptoSingletonTest, suiteBFactoriesAreAvailable) {
  resetOpenSslProvider();

  auto sha384 = Crypto::sha384Hasher();
  ASSERT_NE(sha384, nullptr);

  auto ecdsaP256 = Crypto::ecdsaP256Sha256SignatureScheme();
  ASSERT_NE(ecdsaP256, nullptr);

  auto ecdsaP384 = Crypto::ecdsaP384Sha384SignatureScheme();
  ASSERT_NE(ecdsaP384, nullptr);

  auto rsaKey = Crypto::rsa2048PrivateKey();
  ASSERT_NE(rsaKey, nullptr);
  EXPECT_EQ(rsaKey->keyAlgorithm(), KeyAlgorithm::kRsa);

  auto p256Key = Crypto::ecdsaP256PrivateKey();
  ASSERT_NE(p256Key, nullptr);
  EXPECT_EQ(p256Key->keyAlgorithm(), KeyAlgorithm::kEcdsa);

  auto ed25519Key = Crypto::ed25519PrivateKey();
  ASSERT_NE(ed25519Key, nullptr);
  EXPECT_EQ(ed25519Key->keyAlgorithm(), KeyAlgorithm::kEd25519);

  auto aes128Key = Crypto::aes128GcmKey();
  ASSERT_NE(aes128Key, nullptr);
  auto aes128Cipher = Crypto::aes128GcmCipher(aes128Key);
  ASSERT_NE(aes128Cipher, nullptr);

  auto aes256Key = Crypto::aes256GcmKey();
  ASSERT_NE(aes256Key, nullptr);
  auto aes256Cipher = Crypto::aes256GcmCipher(aes256Key);
  ASSERT_NE(aes256Cipher, nullptr);
}

TEST(CryptoSingletonTest, randomBytesApisReturnData) {
  resetOpenSslProvider();

  auto random = Crypto::randomBytes(32);
  ASSERT_EQ(random.size(), 32U);

  std::array<uint8_t, 16> raw{};
  Crypto::fillRandomBytes(MutableByteSpan(raw.data(), raw.size()));
  bool anyNonZero = false;
  for (const uint8_t byte : raw) {
    if (byte != 0) {
      anyNonZero = true;
      break;
    }
  }
  EXPECT_TRUE(anyNonZero);
}

}  // namespace
}  // namespace lumesof::crypto
