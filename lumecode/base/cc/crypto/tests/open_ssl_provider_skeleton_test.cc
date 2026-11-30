#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"

#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

#include <array>
#include <string>

#include "gtest/gtest.h"

namespace lumesof::crypto::openssl {
namespace {

TEST(OpenSslProviderSkeletonTest, providerIdentityIsStable) {
  OpenSslProvider provider;
  EXPECT_EQ(provider.objectType(), "provider");
  EXPECT_EQ(provider.providerName(), "openssl");
  EXPECT_EQ(provider.schemeName(), "OpenSSL");
}

TEST(OpenSslProviderSkeletonTest, providerNameConstructorOverridesDefault) {
  OpenSslProvider provider("openssl-alt");
  EXPECT_EQ(provider.providerName(), "openssl-alt");
}

TEST(OpenSslProviderSkeletonTest, hashLookupIsDeterministicWhenImplemented) {
  OpenSslProvider provider;

  auto first = provider.getHashScheme("SHA-256");
  auto second = provider.getHashScheme("SHA-256");
  auto sha224 = provider.getHashScheme("SHA-224");

  ASSERT_NE(first, nullptr);
  ASSERT_NE(second, nullptr);
  ASSERT_NE(sha224, nullptr);
  EXPECT_EQ(first->schemeName(), "SHA-256");
  EXPECT_EQ(second->schemeName(), "SHA-256");
  EXPECT_EQ(sha224->schemeName(), "SHA-224");
  EXPECT_EQ(first->providerName(), "openssl");
  EXPECT_EQ(second->providerName(), "openssl");
  EXPECT_EQ(sha224->providerName(), "openssl");
}

TEST(OpenSslProviderSkeletonTest, unknownSchemeReturnsUnsupported) {
  OpenSslProvider provider;

  try {
    static_cast<void>(provider.getHashScheme("UNKNOWN-HASH"));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
  try {
    static_cast<void>(provider.getSignatureScheme("UNKNOWN-SIG"));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
  try {
    static_cast<void>(provider.getAeadScheme("UNKNOWN-AEAD"));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
}

TEST(OpenSslProviderSkeletonTest, factoriesCreateImplementedObjects) {
  OpenSslProvider provider;

  auto certCodec = provider.getCertificateCodec();
  auto keyCodec = provider.getKeyCodec();
  auto store = provider.createCertificateStore();
  auto chain = provider.createCertificateChain();
  auto validator = provider.createCertificatePathValidator();
  auto issuer = provider.createCertificateIssuer();
  auto generatedRsa = provider.generatePrivateKey("RSA-2048");
  auto generatedP256 = provider.generatePrivateKey("ECDSA-P256");
  auto generatedEd25519 = provider.generatePrivateKey("ED25519");
  auto genKey = provider.generateSymmetricKey("AES-256-GCM");
  auto builder = provider.createCertificateRequestBuilder();
  std::array<uint8_t, 24> random{};
  provider.fillRandomBytes(MutableByteSpan(random.data(), random.size()));

  EXPECT_NE(certCodec, nullptr);
  EXPECT_NE(keyCodec, nullptr);
  EXPECT_NE(store, nullptr);
  EXPECT_NE(chain, nullptr);
  EXPECT_NE(validator, nullptr);
  EXPECT_NE(issuer, nullptr);
  EXPECT_NE(generatedRsa, nullptr);
  EXPECT_NE(generatedP256, nullptr);
  EXPECT_NE(generatedEd25519, nullptr);
  EXPECT_NE(genKey, nullptr);
  EXPECT_NE(builder, nullptr);
  EXPECT_EQ(generatedRsa->keyAlgorithm(), KeyAlgorithm::kRsa);
  EXPECT_EQ(generatedP256->keyAlgorithm(), KeyAlgorithm::kEcdsa);
  EXPECT_EQ(generatedEd25519->keyAlgorithm(), KeyAlgorithm::kEd25519);
  EXPECT_EQ(genKey->getKeySize(), 32);
  bool anyNonZero = false;
  for (const uint8_t byte : random) {
    if (byte != 0) {
      anyNonZero = true;
      break;
    }
  }
  EXPECT_TRUE(anyNonZero);
  try {
    static_cast<void>(
        provider.createSymmetricKey(CryptoBytes({1, 2, 3, 4}), "AES-128-GCM"));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInvalidKey);
  }
}

}  // namespace
}  // namespace lumesof::crypto::openssl
