#include "lumecode/base/cc/crypto/crypto.h"

#include <algorithm>
#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <functional>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"

namespace lumesof::crypto {
namespace {

struct ProviderSpec {
  std::string name;
  std::function<std::unique_ptr<ICryptoProvider>()> makeProvider;
};

constexpr std::string_view kSha224 = "SHA-224";
constexpr std::string_view kSha256 = "SHA-256";
constexpr std::string_view kSha384 = "SHA-384";
constexpr std::string_view kSha512 = "SHA-512";
constexpr std::string_view kRsaPssSha256 = "RSA-PSS-SHA256";
constexpr std::string_view kRsaPkcs1Sha256 = "RSA-PKCS1-SHA256";
constexpr std::string_view kEcdsaP256Sha256 = "ECDSA-P256-SHA256";
constexpr std::string_view kEcdsaP384Sha384 = "ECDSA-P384-SHA384";
constexpr std::string_view kEd25519 = "ED25519";
constexpr std::string_view kRsa2048 = "RSA-2048";
constexpr std::string_view kRsa3072 = "RSA-3072";
constexpr std::string_view kEcdsaP256 = "ECDSA-P256";
constexpr std::string_view kEcdsaP384 = "ECDSA-P384";
constexpr std::string_view kAes128Gcm = "AES-128-GCM";
constexpr std::string_view kAes256Gcm = "AES-256-GCM";

constexpr std::string_view kRsaPrivateKeyPem = R"(-----BEGIN PRIVATE KEY-----
MIIEvAIBADANBgkqhkiG9w0BAQEFAASCBKYwggSiAgEAAoIBAQDM8CphdCbESiIS
fx0h7v5pVdrrK8iZNiMbCsFAmMIKmRaZuouXAEgJq6r/SuiJWkzPmtidNDa4fNPT
wFgSpknwXHmXV+mSvoXTVmdG0wLQQgwzoB6ey5OlAtD5IicYjyVf2I3Z1gQs/WcX
zg2EWpCaqHM3BGTTUTi+C8bi9/E94/ZszY1xci73t2K1RLgZM/qXbZucP/No2Ejz
Xh8L+z28RkliZFkPyS1YjhXdEOwtBhRDRk+LCIEJ2ZSrybbvlo4fPyjg7STmENF2
bZjwmeqNz21ZtHvlBE8sREFMDC4C+RU8Xj3+el6KNwQndcGgPZ8pd8nAXcPIjDfF
9o0q9f/zAgMBAAECggEABuJcchieQsLAwUFO37hxCGXPbE30t5zXcg2a70oSXpvE
5BYdoU1rnhOLs3a3OAH2CZVIiINcATeEQB06eCno2u+oT/quiHTo9u/0mS72bbuC
QGu1C52IEKd3EJ9ik9MfLMiP/0zOqBo9D9ImpxcJu4BEGomFv4l/b/biT/aHPo5t
8SWBhc/87KSf5prPUky++YhHT1g5IVlm/GXsrBTFVSAVMKvB/toAGj4mHR53nX5y
FUvaqc5NwUr2x3nRX+aw2UlmfiEYgEc2PLK63qvNnd9zgIkScgPYd3tPqtiXfuom
iyW6lSpMJi7V1oVze587bU1MIAxhTexLj/XwFIt9TQKBgQDpDkpVbhBXWs5RaOon
2J4nN0bCl0gzCSH4RDBANL5/eqnc/ACvv5MF7vm03xB88PK3y238piDS8X91TLsu
4w5SrCgEYaZ7ynsYvuuUeVilagXr1lx/D8QVkNZBdflV92OabliZqFxZ5cCHeiwS
klppWPD5zlXATYqFJArNjEGgjwKBgQDhHTmXVFCax+4QDPRMy2vByMc44avv3hwG
ZtxY0ojNni7nsKSWOt+zrmQFcfxlPR14DrszA33arc9jDkk222T4EL4177Zz7B22
3eKzMdAma5W3POzGk4QyArdMn6433ODz/x7ZUPTgA+A+xayGZ4SMjwhNqrCzf+/o
cUGA4vSUXQKBgAXJKAlE6Tzx8StOOnnww8Rfd+8+yDkUIfbC4pvFc3FAv1TQIMg8
Lk84ZpSZ8RPY+32anEloamoyOqLT29XHJ0TgJ0IslnB+T14G51xRQuUgY7M+KB+z
aX/Lj7YiUqVStfNQh/yQlHJa5NO4Mb3oSjxRS/I3sCNNCYJSqb3+nGZ7AoGAeNqn
wIaTf4U2WYea4F+VSkPwMKl3FR+5C/bM9SKSL1Fs/RXoRn70+hH1wLahOfjFiV7f
QVPujSgi3psc00aVvle+xlYbLcDlcvdMbcegZ//6MJWUyEcKAY9TuN9BONxsKJIe
jazYyitKiGi3ZrDMiGmBm7C3jKZyteeXswolJEECgYA+NBCSgAFqqLrPbHFxpIsR
vYStMpjx8j6FIjI0BEMo/h5dRHBtxvLVPXPVjP9w1SEvRQ/g+ySXh92iwqujsT4d
IH3DPSJ01Renh4x9ILNXEGK2o7VGTQg6NjcYd1uGKBq6NnfXBX0V76snemdH9VVB
G6vLn6MMO3fGPqhUv1FS3g==
-----END PRIVATE KEY-----
)";

constexpr std::string_view kRsaPublicKeyPem = R"(-----BEGIN PUBLIC KEY-----
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAzPAqYXQmxEoiEn8dIe7+
aVXa6yvImTYjGwrBQJjCCpkWmbqLlwBICauq/0roiVpMz5rYnTQ2uHzT08BYEqZJ
8Fx5l1fpkr6F01ZnRtMC0EIMM6AensuTpQLQ+SInGI8lX9iN2dYELP1nF84NhFqQ
mqhzNwRk01E4vgvG4vfxPeP2bM2NcXIu97ditUS4GTP6l22bnD/zaNhI814fC/s9
vEZJYmRZD8ktWI4V3RDsLQYUQ0ZPiwiBCdmUq8m275aOHz8o4O0k5hDRdm2Y8Jnq
jc9tWbR75QRPLERBTAwuAvkVPF49/npeijcEJ3XBoD2fKXfJwF3DyIw3xfaNKvX/
8wIDAQAB
-----END PUBLIC KEY-----
)";

constexpr std::string_view kEcdsaP256PrivateKeyPem = R"(-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgN7oqDuMTCeVBUCIn
6HcGkNJc/5O1Ye3FsCQ/5WcUlK6hRANCAAQTfMeDRFMkTYpLBRcxVnLlei8QIVGo
zZm+rKAdYqHIVvxuJllMQKCHRy3Fttku8DUHYq/f7Peec+MAbgyj3APF
-----END PRIVATE KEY-----
)";

constexpr std::string_view kEcdsaP256PublicKeyPem = R"(-----BEGIN PUBLIC KEY-----
MFkwEwYHKoZIzj0CAQYIKoZIzj0DAQcDQgAEE3zHg0RTJE2KSwUXMVZy5XovECFR
qM2ZvqygHWKhyFb8biZZTECgh0ctxbbZLvA1B2Kv3+z3nnPjAG4Mo9wDxQ==
-----END PUBLIC KEY-----
)";

constexpr std::string_view kEcdsaP384PrivateKeyPem = R"(-----BEGIN PRIVATE KEY-----
MIG2AgEAMBAGByqGSM49AgEGBSuBBAAiBIGeMIGbAgEBBDBvq51DUiVm7Pw1bl4t
cuUaYYXhfUomtKs9rYi/Yz2w2AYtQYH+f/xXDJ6Aly/R+o2hZANiAATMxYNqQYdQ
D3Beiv8quSvgp8rh9fGB0MCBU6rKxcj4gZqBFUu5mJe4GPWR+IIliY2DQks+jBeu
0RzQPmlwqwmZR/XK5MKAnLyB7QALX56l7oKVK9WYTWrtrJS5wup3eaI=
-----END PRIVATE KEY-----
)";

constexpr std::string_view kEcdsaP384PublicKeyPem = R"(-----BEGIN PUBLIC KEY-----
MHYwEAYHKoZIzj0CAQYFK4EEACIDYgAEzMWDakGHUA9wXor/Krkr4KfK4fXxgdDA
gVOqysXI+IGagRVLuZiXuBj1kfiCJYmNg0JLPowXrtEc0D5pcKsJmUf1yuTCgJy8
ge0AC1+epe6ClSvVmE1q7ayUucLqd3mi
-----END PUBLIC KEY-----
)";

constexpr std::string_view kEd25519PrivateKeyPem = R"(-----BEGIN PRIVATE KEY-----
MC4CAQAwBQYDK2VwBCIEIByBtfhrhZVfal3eXwe6dQwzUMycCgIposETuD1gb8lt
-----END PRIVATE KEY-----
)";

constexpr std::string_view kEd25519PublicKeyPem = R"(-----BEGIN PUBLIC KEY-----
MCowBQYDK2VwAyEAQIBfi+z62d3U9sEOYDC2VGC+ZFvHJTZq8bPyN6O+W+k=
-----END PUBLIC KEY-----
)";

constexpr std::string_view kRootCertPem = R"(-----BEGIN CERTIFICATE-----
MIIDFTCCAf2gAwIBAgIUfXofdGaEc3LN/3Bwo+2S8Bq2sGQwDQYJKoZIhvcNAQEL
BQAwGjEYMBYGA1UEAwwPQ29uZm9ybWFuY2VSb290MB4XDTI2MDMyMDE5MjEzNVoX
DTM2MDMxNzE5MjEzNVowGjEYMBYGA1UEAwwPQ29uZm9ybWFuY2VSb290MIIBIjAN
BgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEAzPAqYXQmxEoiEn8dIe7+aVXa6yvI
mTYjGwrBQJjCCpkWmbqLlwBICauq/0roiVpMz5rYnTQ2uHzT08BYEqZJ8Fx5l1fp
kr6F01ZnRtMC0EIMM6AensuTpQLQ+SInGI8lX9iN2dYELP1nF84NhFqQmqhzNwRk
01E4vgvG4vfxPeP2bM2NcXIu97ditUS4GTP6l22bnD/zaNhI814fC/s9vEZJYmRZ
D8ktWI4V3RDsLQYUQ0ZPiwiBCdmUq8m275aOHz8o4O0k5hDRdm2Y8Jnqjc9tWbR7
5QRPLERBTAwuAvkVPF49/npeijcEJ3XBoD2fKXfJwF3DyIw3xfaNKvX/8wIDAQAB
o1MwUTAdBgNVHQ4EFgQUmx//L4VQwItKHs/NYVEAbdI/OOgwHwYDVR0jBBgwFoAU
mx//L4VQwItKHs/NYVEAbdI/OOgwDwYDVR0TAQH/BAUwAwEB/zANBgkqhkiG9w0B
AQsFAAOCAQEAEWXim7wsMNlT64QhEEs00SQ2mRHVEg82bJh0vvhzDJ84pNGc5hUp
7Z91/6S5J/yWFWsCU/9Ef3fHd1XRKKG5Gv3PTyc/dcV54o0AYOhrFwQW1tHD/xvN
ktaaxhWURATWZwz1BB4wMNdg72NLeOnZWHl/DdRdr47azD0B0CEyQCt4r45cpDxl
FJLCqdRYL2znroSYAUJ/pyVeX5a9nNSee3D/+H3+9uAwxgqj9YupiUmdvNlMc3IF
hAJ1sNv5A5KnWsV/+a+WScMkTC91sEbwje8xZIxmCF+GWUP6DEyl1PSvH16l/+HB
blxdJajl4VIoADpe5ZskE0hW0yCLIUIc0w==
-----END CERTIFICATE-----
)";

uint8_t hexNibble(char c) {
  if (c >= '0' && c <= '9') {
    return static_cast<uint8_t>(c - '0');
  }
  const char lower = static_cast<char>(std::tolower(c));
  return static_cast<uint8_t>(10 + (lower - 'a'));
}

std::vector<uint8_t> decodeHex(std::string_view hex) {
  EXPECT_EQ(hex.size() % 2, 0U);
  std::vector<uint8_t> out;
  out.reserve(hex.size() / 2);
  for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
    const uint8_t hi = hexNibble(hex[i]);
    const uint8_t lo = hexNibble(hex[i + 1]);
    out.push_back(static_cast<uint8_t>((hi << 4) | lo));
  }
  return out;
}

ByteSpan asByteSpan(std::string_view text) {
  return ByteSpan(
      reinterpret_cast<const uint8_t*>(text.data()),
      text.size());
}

ByteSpan asByteSpan(const std::vector<uint8_t>& bytes) {
  return ByteSpan(bytes.data(), bytes.size());
}

CryptoBytes toCryptoBytes(const std::vector<uint8_t>& input) {
  CryptoBytes output(input.size());
  for (std::size_t i = 0; i < input.size(); ++i) {
    output.data()[i] = input[i];
  }
  return output;
}

bool isUnsupported(const CryptoException& ex) {
  return ex.error().code == CryptoErrorCode::kUnsupportedScheme;
}

std::vector<ProviderSpec> providersUnderTest() {
  return {
      ProviderSpec{
          .name = "openssl",
          .makeProvider = []() {
            return std::make_unique<openssl::OpenSslProvider>();
          },
      },
  };
}

struct SignatureFixture {
  std::string_view scheme;
  std::string_view privateKeyPem;
  std::string_view publicKeyPem;
};

const SignatureFixture* signatureFixture(std::string_view scheme) {
  static const SignatureFixture kFixtures[] = {
      {
          .scheme = kRsaPssSha256,
          .privateKeyPem = kRsaPrivateKeyPem,
          .publicKeyPem = kRsaPublicKeyPem,
      },
      {
          .scheme = kRsaPkcs1Sha256,
          .privateKeyPem = kRsaPrivateKeyPem,
          .publicKeyPem = kRsaPublicKeyPem,
      },
      {
          .scheme = kEcdsaP256Sha256,
          .privateKeyPem = kEcdsaP256PrivateKeyPem,
          .publicKeyPem = kEcdsaP256PublicKeyPem,
      },
      {
          .scheme = kEcdsaP384Sha384,
          .privateKeyPem = kEcdsaP384PrivateKeyPem,
          .publicKeyPem = kEcdsaP384PublicKeyPem,
      },
      {
          .scheme = kEd25519,
          .privateKeyPem = kEd25519PrivateKeyPem,
          .publicKeyPem = kEd25519PublicKeyPem,
      },
  };
  for (const auto& fixture : kFixtures) {
    if (fixture.scheme == scheme) {
      return &fixture;
    }
  }
  return nullptr;
}

class UnknownSignatureScheme final : public ISignatureScheme {
 public:
  explicit UnknownSignatureScheme(std::string scheme)
      : scheme_(std::move(scheme)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "signature-scheme";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "conformance-test";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return scheme_;
  }

  [[nodiscard]] std::unique_ptr<ISigner> createSigner(
      std::shared_ptr<IPrivateKey>) const override {
    return nullptr;
  }

  [[nodiscard]] std::unique_ptr<IVerifier> createVerifier(
      std::shared_ptr<IPublicKey>) const override {
    return nullptr;
  }

 private:
  std::string scheme_;
};

class CryptoConformanceTest : public ::testing::TestWithParam<ProviderSpec> {
 protected:
  void SetUp() override {
    Crypto::initCrypto(GetParam().makeProvider());
  }

  void expectInvalidArgument(CryptoErrorCode expected, auto&& fn) {
    try {
      fn();
      FAIL() << "expected CryptoException";
    } catch (const CryptoException& ex) {
      EXPECT_EQ(ex.error().code, expected);
    }
  }

  void expectError(CryptoErrorCode expected, auto&& fn) {
    try {
      fn();
      FAIL() << "expected CryptoException";
    } catch (const CryptoException& ex) {
      EXPECT_EQ(ex.error().code, expected);
    }
  }

  bool supportsHash(std::string_view scheme) {
    try {
      const auto schemeObj = Crypto::hashScheme(scheme);
      return schemeObj != nullptr;
    } catch (const CryptoException& ex) {
      if (isUnsupported(ex)) {
        return false;
      }
      throw;
    }
  }

  bool supportsSignature(std::string_view scheme) {
    try {
      const auto schemeObj = Crypto::signatureScheme(scheme);
      return schemeObj != nullptr;
    } catch (const CryptoException& ex) {
      if (isUnsupported(ex)) {
        return false;
      }
      throw;
    }
  }

  bool supportsAead(std::string_view scheme) {
    try {
      const auto schemeObj = Crypto::aeadScheme(scheme);
      return schemeObj != nullptr;
    } catch (const CryptoException& ex) {
      if (isUnsupported(ex)) {
        return false;
      }
      throw;
    }
  }

  bool supportsKeyGeneration(std::string_view scheme) {
    try {
      const auto key = Crypto::generatePrivateKey(scheme);
      return key != nullptr;
    } catch (const CryptoException& ex) {
      if (isUnsupported(ex)) {
        return false;
      }
      throw;
    }
  }
};

TEST_P(CryptoConformanceTest, providerLifecycleAndNullGuards) {
  const auto provider = Crypto::provider();
  ASSERT_NE(provider, nullptr);
  EXPECT_FALSE(provider->providerName().empty());
  ASSERT_NE(Crypto::certificateChain(), nullptr);
  ASSERT_NE(Crypto::keyCodec(), nullptr);
  ASSERT_NE(Crypto::certificateCodec(), nullptr);
  ASSERT_NE(Crypto::certificateStore(), nullptr);
  ASSERT_NE(Crypto::certificatePathValidator(), nullptr);
  ASSERT_NE(Crypto::certificateIssuer(), nullptr);
  ASSERT_NE(Crypto::certificateRequestBuilder(), nullptr);

  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    Crypto::initCrypto(std::unique_ptr<ICryptoProvider>());
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::createSigner(kRsaPssSha256, nullptr));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::createVerifier(kRsaPssSha256, nullptr));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::createAeadCipher(kAes128Gcm, nullptr));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::validateCertificateChain(
        nullptr,
        {},
        {},
        CertificateValidationParams{}));
  });
}

TEST_P(CryptoConformanceTest, hashSchemeConformanceVectorsAndFactories) {
  const std::array<std::pair<std::string_view, std::string_view>, 2> vectors = {
      std::pair{
          "",
          "e3b0c44298fc1c149afbf4c8996fb924"
          "27ae41e4649b934ca495991b7852b855",
      },
      std::pair{
          "abc",
          "ba7816bf8f01cfea414140de5dae2223"
          "b00361a396177a9cb410ff61f20015ad",
      },
  };

  if (!supportsHash(kSha256)) {
    GTEST_SKIP() << "Provider does not support SHA-256";
  }

  const auto scheme = Crypto::hashScheme(kSha256);
  ASSERT_NE(scheme, nullptr);
  EXPECT_EQ(scheme->digestSize(), 32U);

  auto hasher = Crypto::createHasher(kSha256);
  ASSERT_NE(hasher, nullptr);
  for (const auto& [message, expectedHex] : vectors) {
    const std::vector<uint8_t> digest = hasher->digestBytes(asByteSpan(message));
    EXPECT_EQ(digest, decodeHex(expectedHex));
  }

  auto explicitHasher = Crypto::createSha256Hasher();
  ASSERT_NE(explicitHasher, nullptr);
  EXPECT_EQ(
      explicitHasher->digestBytes(asByteSpan("abc")),
      decodeHex(vectors[1].second));

  auto aliasHasher = Crypto::sha256Hasher();
  ASSERT_NE(aliasHasher, nullptr);
  EXPECT_EQ(
      aliasHasher->digestBytes(asByteSpan("abc")),
      decodeHex(vectors[1].second));
}

TEST_P(CryptoConformanceTest, hashConvenienceConstructorsMatchSupportMatrix) {
  struct HashCtorCase {
    std::string_view scheme;
    std::function<std::unique_ptr<IHasher>()> createA;
    std::function<std::unique_ptr<IHasher>()> createB;
  };
  const std::array<HashCtorCase, 3> cases = {
      HashCtorCase{
          .scheme = kSha224,
          .createA = []() { return Crypto::sha224Hasher(); },
          .createB = []() { return Crypto::createSha224Hasher(); },
      },
      HashCtorCase{
          .scheme = kSha384,
          .createA = []() { return Crypto::sha384Hasher(); },
          .createB = []() { return Crypto::createSha384Hasher(); },
      },
      HashCtorCase{
          .scheme = kSha512,
          .createA = []() { return Crypto::sha512Hasher(); },
          .createB = []() { return Crypto::createSha512Hasher(); },
      },
  };

  for (const auto& hashCase : cases) {
    if (!supportsHash(hashCase.scheme)) {
      continue;
    }
    auto hasherA = hashCase.createA();
    auto hasherB = hashCase.createB();
    ASSERT_NE(hasherA, nullptr);
    ASSERT_NE(hasherB, nullptr);
    EXPECT_EQ(hasherA->digestSize(), hasherB->digestSize());
  }
}

TEST_P(CryptoConformanceTest, signatureSchemeRoundTripForSupportedAlgorithms) {
  const std::array<std::vector<uint8_t>, 2> messages = {
      std::vector<uint8_t>{'s', 'i', 'g', '-', '1'},
      std::vector<uint8_t>{'s', 'i', 'g', '-', '2', '-', 'x'},
  };
  const std::array<std::string_view, 5> schemes = {
      kRsaPssSha256,
      kRsaPkcs1Sha256,
      kEcdsaP256Sha256,
      kEcdsaP384Sha384,
      kEd25519,
  };

  const auto codec = Crypto::keyCodec();
  ASSERT_NE(codec, nullptr);

  bool executedAny = false;
  for (const std::string_view schemeName : schemes) {
    if (!supportsSignature(schemeName)) {
      continue;
    }
    executedAny = true;

    const SignatureFixture* fixture = signatureFixture(schemeName);
    ASSERT_NE(fixture, nullptr);

    const auto privateKey = codec->parsePrivateKey(
        asByteSpan(fixture->privateKeyPem), KeyFormat::kPem, std::nullopt);
    const auto publicKey = codec->parsePublicKey(
        asByteSpan(fixture->publicKeyPem), KeyFormat::kPem);
    ASSERT_NE(privateKey, nullptr);
    ASSERT_NE(publicKey, nullptr);

    const auto scheme = Crypto::signatureScheme(schemeName);
    ASSERT_NE(scheme, nullptr);

    auto signer = Crypto::createSigner(schemeName, privateKey);
    auto verifier = Crypto::createVerifier(schemeName, publicKey);
    ASSERT_NE(signer, nullptr);
    ASSERT_NE(verifier, nullptr);

    const std::vector<uint8_t> sigOneShot = signer->signBytes(asByteSpan(messages[0]));
    EXPECT_TRUE(verifier->verify(asByteSpan(messages[0]), asByteSpan(sigOneShot)));

    signer->reset();
    const std::size_t split = messages[1].size() / 2;
    signer->update(ByteSpan(messages[1].data(), split));
    signer->update(ByteSpan(messages[1].data() + split, messages[1].size() - split));
    const std::vector<uint8_t> sigIncremental = signer->finalBytes();

    verifier->reset();
    verifier->update(ByteSpan(messages[1].data(), split));
    verifier->update(ByteSpan(messages[1].data() + split, messages[1].size() - split));
    EXPECT_TRUE(verifier->finalVerify(asByteSpan(sigIncremental)));

    std::vector<uint8_t> tampered = sigIncremental;
    tampered[0] ^= 0x01U;
    bool rejected = false;
    try {
      rejected = !verifier->verify(asByteSpan(messages[1]), asByteSpan(tampered));
    } catch (const CryptoException& ex) {
      rejected =
          ex.error().code == CryptoErrorCode::kInvalidSignature ||
          ex.error().code == CryptoErrorCode::kOpenSslError;
    }
    EXPECT_TRUE(rejected);
  }
  if (!executedAny) {
    GTEST_SKIP() << "Provider does not expose any conformance signature scheme";
  }
}

TEST_P(CryptoConformanceTest, signatureConvenienceSchemeFactoriesHonorSupport) {
  if (supportsSignature(kEcdsaP256Sha256)) {
    const auto scheme = Crypto::ecdsaP256Sha256SignatureScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->schemeName(), kEcdsaP256Sha256);
  }
  if (supportsSignature(kEcdsaP384Sha384)) {
    const auto scheme = Crypto::ecdsaP384Sha384SignatureScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->schemeName(), kEcdsaP384Sha384);
  }
  if (supportsSignature(kRsaPssSha256)) {
    const auto scheme = Crypto::rsaPssSha256SignatureScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->schemeName(), kRsaPssSha256);
  }
  if (supportsSignature(kRsaPkcs1Sha256)) {
    const auto scheme = Crypto::rsaPkcs1Sha256SignatureScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->schemeName(), kRsaPkcs1Sha256);
  }
}

TEST_P(CryptoConformanceTest, asymmetricKeyGenerationFactoriesHonorSupport) {
  if (supportsKeyGeneration(kRsa2048)) {
    const auto rsa2048 = Crypto::rsa2048PrivateKey();
    ASSERT_NE(rsa2048, nullptr);
    EXPECT_EQ(rsa2048->keyAlgorithm(), KeyAlgorithm::kRsa);
    EXPECT_GE(rsa2048->getKeySize(), 256U);
  }

  if (supportsKeyGeneration(kRsa3072)) {
    const auto rsa3072 = Crypto::rsa3072PrivateKey();
    ASSERT_NE(rsa3072, nullptr);
    EXPECT_EQ(rsa3072->keyAlgorithm(), KeyAlgorithm::kRsa);
    EXPECT_GE(rsa3072->getKeySize(), 384U);
  }

  if (supportsKeyGeneration(kEcdsaP256)) {
    const auto p256 = Crypto::ecdsaP256PrivateKey();
    ASSERT_NE(p256, nullptr);
    EXPECT_EQ(p256->keyAlgorithm(), KeyAlgorithm::kEcdsa);
  }

  if (supportsKeyGeneration(kEcdsaP384)) {
    const auto p384 = Crypto::ecdsaP384PrivateKey();
    ASSERT_NE(p384, nullptr);
    EXPECT_EQ(p384->keyAlgorithm(), KeyAlgorithm::kEcdsa);
  }

  if (supportsKeyGeneration(kEd25519)) {
    const auto ed25519 = Crypto::ed25519PrivateKey();
    ASSERT_NE(ed25519, nullptr);
    EXPECT_EQ(ed25519->keyAlgorithm(), KeyAlgorithm::kEd25519);
  }
}

TEST_P(CryptoConformanceTest, randomByteApisReturnRequestedSizes) {
  CryptoBytes random = Crypto::randomBytes(32);
  ASSERT_EQ(random.size(), 32U);

  std::array<uint8_t, 24> direct{};
  Crypto::fillRandomBytes(MutableByteSpan(direct.data(), direct.size()));
  bool anyNonZero = false;
  for (const uint8_t byte : direct) {
    if (byte != 0) {
      anyNonZero = true;
      break;
    }
  }
  EXPECT_TRUE(anyNonZero);

  CryptoBytes zero = Crypto::randomBytes(0);
  EXPECT_TRUE(zero.empty());
}

TEST_P(CryptoConformanceTest, aeadConformanceVectorsAndFactories) {
  struct AeadVector {
    std::string_view scheme;
    std::string_view keyHex;
    std::string_view nonceHex;
    std::string_view plaintextHex;
    std::string_view ciphertextAndTagHex;
  };
  const std::array<AeadVector, 2> vectors = {
      AeadVector{
          .scheme = kAes128Gcm,
          .keyHex = "00000000000000000000000000000000",
          .nonceHex = "000000000000000000000000",
          .plaintextHex = "00000000000000000000000000000000",
          .ciphertextAndTagHex =
              "0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf",
      },
      AeadVector{
          .scheme = kAes256Gcm,
          .keyHex =
              "00000000000000000000000000000000"
              "00000000000000000000000000000000",
          .nonceHex = "000000000000000000000000",
          .plaintextHex = "00000000000000000000000000000000",
          .ciphertextAndTagHex =
              "cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919",
      },
  };

  bool executedAny = false;
  for (const auto& vector : vectors) {
    if (!supportsAead(vector.scheme)) {
      continue;
    }
    executedAny = true;

    const std::vector<uint8_t> key = decodeHex(vector.keyHex);
    const std::vector<uint8_t> nonce = decodeHex(vector.nonceHex);
    const std::vector<uint8_t> plaintext = decodeHex(vector.plaintextHex);
    const std::vector<uint8_t> expectedCiphertextAndTag =
        decodeHex(vector.ciphertextAndTagHex);
    const std::vector<uint8_t> aad;

    const auto imported = Crypto::createSymmetricKey(
        toCryptoBytes(key), vector.scheme);
    ASSERT_NE(imported, nullptr);
    EXPECT_EQ(imported->getKeySize(), key.size());

    const auto scheme = Crypto::aeadScheme(vector.scheme);
    ASSERT_NE(scheme, nullptr);

    auto cipher = Crypto::createAeadCipher(vector.scheme, imported);
    ASSERT_NE(cipher, nullptr);
    EXPECT_EQ(cipher->nonceSize(), nonce.size());
    EXPECT_EQ(cipher->keySize(), key.size());

    const std::vector<uint8_t> sealed =
        cipher->sealBytes(asByteSpan(plaintext), asByteSpan(nonce), asByteSpan(aad));
    EXPECT_EQ(sealed, expectedCiphertextAndTag);

    const std::vector<uint8_t> opened =
        cipher->openBytes(asByteSpan(sealed), asByteSpan(nonce), asByteSpan(aad));
    EXPECT_EQ(opened, plaintext);
  }
  if (!executedAny) {
    GTEST_SKIP() << "Provider does not expose conformance AEAD schemes";
  }

  if (supportsAead(kAes128Gcm)) {
    expectError(CryptoErrorCode::kInvalidKey, []() {
      static_cast<void>(Crypto::createSymmetricKey(
          CryptoBytes({1, 2, 3, 4}), kAes128Gcm));
    });
  }
}

TEST_P(CryptoConformanceTest, aeadConvenienceFactoriesHonorSupport) {
  if (supportsAead(kAes128Gcm)) {
    const auto scheme = Crypto::aes128GcmAeadScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->keySize(), 16U);

    const auto key = Crypto::aes128GcmKey();
    ASSERT_NE(key, nullptr);
    EXPECT_EQ(key->getKeySize(), 16U);

    auto cipher = Crypto::aes128GcmCipher(key);
    ASSERT_NE(cipher, nullptr);
    EXPECT_EQ(cipher->keySize(), 16U);
  }
  if (supportsAead(kAes256Gcm)) {
    const auto scheme = Crypto::aes256GcmAeadScheme();
    ASSERT_NE(scheme, nullptr);
    EXPECT_EQ(scheme->keySize(), 32U);

    const auto key = Crypto::aes256GcmKey();
    ASSERT_NE(key, nullptr);
    EXPECT_EQ(key->getKeySize(), 32U);

    auto cipher = Crypto::aes256GcmCipher(key);
    ASSERT_NE(cipher, nullptr);
    EXPECT_EQ(cipher->keySize(), 32U);

    const auto generated = Crypto::generateSymmetricKey(kAes256Gcm);
    ASSERT_NE(generated, nullptr);
    EXPECT_EQ(generated->getKeySize(), 32U);
  }
}

TEST_P(CryptoConformanceTest, keyCodecExportsAndParsesRoundTrip) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto codec = Crypto::keyCodec();
  ASSERT_NE(codec, nullptr);

  const auto privateKey = codec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  ASSERT_NE(privateKey, nullptr);
  const auto publicKey = codec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(publicKey, nullptr);

  const CryptoBytes pkcs8 = privateKey->exportPkcs8Bytes(KeyFormat::kPem);
  EXPECT_FALSE(pkcs8.empty());
  const auto reparsedPrivate = codec->parsePrivateKey(
      pkcs8.byteSpan(), KeyFormat::kPem, std::nullopt);
  ASSERT_NE(reparsedPrivate, nullptr);

  const std::vector<uint8_t> spki =
      publicKey->exportSubjectPublicKeyInfoBytes(KeyFormat::kPem);
  EXPECT_FALSE(spki.empty());
  const auto reparsedPublic =
      codec->parsePublicKey(asByteSpan(spki), KeyFormat::kPem);
  ASSERT_NE(reparsedPublic, nullptr);
}

TEST_P(CryptoConformanceTest, pkiIssueAndValidateWhenAvailable) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert =
      certCodec->parseCertificate(asByteSpan(kRootCertPem), CertificateFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);

  const auto leafPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto leafPublicKey = keyCodec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(leafPrivateKey, nullptr);
  ASSERT_NE(leafPublicKey, nullptr);

  const auto signature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(signature, nullptr);

  requestBuilder->setSubjectName("ConformanceLeaf");
  const auto csr = requestBuilder->build(leafPublicKey, leafPrivateKey, signature);
  ASSERT_NE(csr, nullptr);

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "1001";
  issueParams.isCa = false;
  issueParams.notBefore = "2026-01-01T00:00:00Z";
  issueParams.notAfter = "2031-01-01T00:00:00Z";
  issueParams.dnsSans = {"leaf.example.internal"};
  issueParams.uriSans = {"spiffe://cluster/ns/default/sa/leaf"};
  issueParams.ipSans = {"10.20.30.40"};

  const auto leafCert = issuer->issueCertificate(
      csr, rootCert, rootPrivateKey, signature, issueParams);
  ASSERT_NE(leafCert, nullptr);
  EXPECT_EQ(leafCert->issuerName(), rootCert->subjectName());

  CertificateValidationParams validationParams;
  validationParams.expectedSubjectName = "CN=ConformanceLeaf";
  validationParams.expectedDnsName = "leaf.example.internal";
  validationParams.expectedUri = "spiffe://cluster/ns/default/sa/leaf";
  validationParams.expectedIpAddress = "10.20.30.40";
  validationParams.validationTimeUnixSeconds = 1'798'761'600;  // 2027-01-01
  const CertificateValidationResult result = Crypto::validateCertificateChain(
      leafCert, {}, {rootCert}, validationParams);
  EXPECT_TRUE(result.isValid);
  EXPECT_EQ(result.failureCode, CryptoErrorCode::kNone);

  CertificateValidationParams wrongDns = validationParams;
  wrongDns.expectedDnsName = "wrong.example.internal";
  const CertificateValidationResult mismatchResult = Crypto::validateCertificateChain(
      leafCert, {}, {rootCert}, wrongDns);
  EXPECT_FALSE(mismatchResult.isValid);
  EXPECT_EQ(mismatchResult.failureCode, CryptoErrorCode::kNameMismatch);
}

TEST_P(
    CryptoConformanceTest,
    securityControllerStyleTopLevelFlowIssuesAndValidatesSpiffeLeaf) {
  if (!supportsSignature(kRsaPssSha256) || !supportsKeyGeneration(kRsa2048)) {
    GTEST_SKIP() << "Provider does not support required PKI flow prerequisites";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  const auto signature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);
  ASSERT_NE(signature, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert = certCodec->parseCertificate(
      asByteSpan(kRootCertPem), CertificateFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);

  const auto leafPrivateKey = Crypto::rsa2048PrivateKey();
  ASSERT_NE(leafPrivateKey, nullptr);
  const auto leafPublicKey = leafPrivateKey->getPubKey();
  ASSERT_NE(leafPublicKey, nullptr);

  constexpr std::string_view kSpiffeUri =
      "spiffe://lumeflow/prod-us-central1/image-pipeline/resize/42";
  requestBuilder->setSubjectName("LumesofOperatorLeaf");
  requestBuilder->addUriSan(std::string(kSpiffeUri));
  const auto csr = requestBuilder->build(leafPublicKey, leafPrivateKey, signature);
  ASSERT_NE(csr, nullptr);
  EXPECT_TRUE(Crypto::hasUriSan(csr, kSpiffeUri));

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "4200";
  issueParams.notBefore = "2026-01-01T00:00:00Z";
  issueParams.notAfter = "2027-01-01T00:00:00Z";
  const auto leafCert = issuer->issueCertificate(
      csr, rootCert, rootPrivateKey, signature, issueParams);
  ASSERT_NE(leafCert, nullptr);
  EXPECT_TRUE(Crypto::hasUriSan(leafCert, kSpiffeUri));

  CertificateValidationParams params;
  params.expectedUri = std::string(kSpiffeUri);
  params.validationTimeUnixSeconds = 1'785'388'800;  // 2026-07-01
  const CertificateValidationResult result = Crypto::validateCertificateChain(
      leafCert, {}, {rootCert}, params);
  EXPECT_TRUE(result.isValid);
  EXPECT_EQ(result.failureCode, CryptoErrorCode::kNone);
}

TEST_P(CryptoConformanceTest, pkiRejectsUnknownSignatureSchemeInBuilderAndIssuer) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  const auto supportedSignature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);
  ASSERT_NE(supportedSignature, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert =
      certCodec->parseCertificate(asByteSpan(kRootCertPem), CertificateFormat::kPem);
  const auto leafPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto leafPublicKey = keyCodec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);
  ASSERT_NE(leafPrivateKey, nullptr);
  ASSERT_NE(leafPublicKey, nullptr);

  const auto unknownSignature =
      std::make_shared<UnknownSignatureScheme>("UNSUPPORTED-PKI-SIGNATURE");
  requestBuilder->setSubjectName("UnknownSchemeLeaf");
  expectError(CryptoErrorCode::kUnsupportedScheme, [&]() {
    static_cast<void>(requestBuilder->build(
        leafPublicKey, leafPrivateKey, unknownSignature));
  });

  requestBuilder->setSubjectName("KnownSchemeLeaf");
  const auto csr = requestBuilder->build(
      leafPublicKey, leafPrivateKey, supportedSignature);
  ASSERT_NE(csr, nullptr);

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "1201";
  issueParams.isCa = false;
  expectError(CryptoErrorCode::kUnsupportedScheme, [&]() {
    static_cast<void>(issuer->issueCertificate(
        csr,
        rootCert,
        rootPrivateKey,
        unknownSignature,
        issueParams));
  });
}

TEST_P(CryptoConformanceTest, validationProfileParamsPopulateExpectedIdentity) {
  const CertificateValidationParams server = Crypto::validationProfileParams(
      ValidationProfile::kServerTls,
      "leaf.example.internal",
      1'798'761'600);
  ASSERT_TRUE(server.expectedDnsName.has_value());
  EXPECT_EQ(server.expectedDnsName.value(), "leaf.example.internal");
  ASSERT_TRUE(server.validationTimeUnixSeconds.has_value());
  EXPECT_EQ(server.validationTimeUnixSeconds.value(), 1'798'761'600);

  const CertificateValidationParams client = Crypto::validationProfileParams(
      ValidationProfile::kClientTls,
      "CN=ClientIdentity");
  ASSERT_TRUE(client.expectedSubjectName.has_value());
  EXPECT_EQ(client.expectedSubjectName.value(), "CN=ClientIdentity");

  const CertificateValidationParams spiffe = Crypto::validationProfileParams(
      ValidationProfile::kSpiffe,
      "spiffe://cluster/ns/default/sa/leaf");
  ASSERT_TRUE(spiffe.expectedUri.has_value());
  EXPECT_EQ(spiffe.expectedUri.value(), "spiffe://cluster/ns/default/sa/leaf");
}

TEST_P(CryptoConformanceTest, validateCertificateChainPemAndServerHelper) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  const auto signature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);
  ASSERT_NE(signature, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert = certCodec->parseCertificate(
      asByteSpan(kRootCertPem), CertificateFormat::kPem);
  const auto leafPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto leafPublicKey = keyCodec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);
  ASSERT_NE(leafPrivateKey, nullptr);
  ASSERT_NE(leafPublicKey, nullptr);

  requestBuilder->setSubjectName("PemServerLeaf");
  requestBuilder->addDnsSan("leaf.example.internal");
  const auto csr = requestBuilder->build(leafPublicKey, leafPrivateKey, signature);
  ASSERT_NE(csr, nullptr);

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "1003";
  issueParams.notBefore = "2027-01-01T00:00:00Z";
  issueParams.notAfter = "2031-01-01T00:00:00Z";
  issueParams.dnsSans = {"leaf.example.internal"};
  const auto leafCert = issuer->issueCertificate(
      csr, rootCert, rootPrivateKey, signature, issueParams);
  ASSERT_NE(leafCert, nullptr);

  const std::vector<uint8_t> leafPem = leafCert->exportEncodedBytes(CertificateFormat::kPem);
  const CertificateValidationParams params = Crypto::validationProfileParams(
      ValidationProfile::kServerTls,
      "leaf.example.internal",
      1'798'761'600);
  const CertificateValidationResult pemValidation = Crypto::validateCertificateChainPem(
      std::string_view(
          reinterpret_cast<const char*>(leafPem.data()),
          leafPem.size()),
      {},
      {kRootCertPem},
      params);
  EXPECT_TRUE(pemValidation.isValid);

  const CertificateValidationResult serverValidation = Crypto::validateServerCertificateChain(
      leafCert, {}, {rootCert}, "leaf.example.internal", 1'798'761'600);
  EXPECT_TRUE(serverValidation.isValid);

  const CertificateValidationResult serverMismatch = Crypto::validateServerCertificateChain(
      leafCert, {}, {rootCert}, "wrong.example.internal", 1'798'761'600);
  EXPECT_FALSE(serverMismatch.isValid);
  EXPECT_EQ(serverMismatch.failureCode, CryptoErrorCode::kNameMismatch);
}

TEST_P(CryptoConformanceTest, uriSanHelpersWorkForCertAndCsr) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  const auto signature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);
  ASSERT_NE(signature, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert =
      certCodec->parseCertificate(asByteSpan(kRootCertPem), CertificateFormat::kPem);
  const auto leafPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto leafPublicKey = keyCodec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);
  ASSERT_NE(leafPrivateKey, nullptr);
  ASSERT_NE(leafPublicKey, nullptr);

  constexpr std::string_view kExpectedUri =
      "spiffe://cluster/ns/default/sa/uri-helper";
  requestBuilder->setSubjectName("UriHelperLeaf");
  requestBuilder->addUriSan(std::string(kExpectedUri));
  const auto csr = requestBuilder->build(leafPublicKey, leafPrivateKey, signature);
  ASSERT_NE(csr, nullptr);
  EXPECT_TRUE(Crypto::hasUriSan(csr, kExpectedUri));
  EXPECT_FALSE(Crypto::hasUriSan(csr, "spiffe://cluster/ns/default/sa/wrong"));

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "3001";
  issueParams.isCa = false;
  const auto leafCert = issuer->issueCertificate(
      csr, rootCert, rootPrivateKey, signature, issueParams);
  ASSERT_NE(leafCert, nullptr);
  EXPECT_TRUE(Crypto::hasUriSan(leafCert, kExpectedUri));
  EXPECT_FALSE(Crypto::hasUriSan(leafCert, "spiffe://cluster/ns/default/sa/wrong"));

  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, [&]() {
    static_cast<void>(Crypto::hasUriSan(leafCert, ""));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, [&]() {
    static_cast<void>(Crypto::hasUriSan(csr, ""));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::hasUriSan(std::shared_ptr<ICertificate>(), "spiffe://x"));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::hasUriSan(
        std::shared_ptr<ICertificateRequest>(),
        "spiffe://x"));
  });
}

TEST_P(CryptoConformanceTest, validationHelpersRejectInvalidInputs) {
  const auto certCodec = Crypto::certificateCodec();
  ASSERT_NE(certCodec, nullptr);
  const auto rootCert = certCodec->parseCertificate(
      asByteSpan(kRootCertPem), CertificateFormat::kPem);
  ASSERT_NE(rootCert, nullptr);

  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, [&]() {
    static_cast<void>(Crypto::validateCertificateChain(
        rootCert, {}, {}, CertificateValidationParams{}));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, [&]() {
    static_cast<void>(Crypto::validateCertificateChain(
        rootCert, {nullptr}, {rootCert}, CertificateValidationParams{}));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, [&]() {
    static_cast<void>(Crypto::validateCertificateChain(
        rootCert, {}, {nullptr}, CertificateValidationParams{}));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::validateCertificateChainPem(
        std::string_view(), {}, {kRootCertPem}, CertificateValidationParams{}));
  });
  expectInvalidArgument(CryptoErrorCode::kInvalidArgument, []() {
    static_cast<void>(Crypto::validationProfileParams(
        ValidationProfile::kServerTls, std::string_view()));
  });
}

TEST_P(CryptoConformanceTest, certificateCodecParsesIssuedArtifacts) {
  if (!supportsSignature(kRsaPssSha256)) {
    GTEST_SKIP() << "Provider does not support RSA-PSS-SHA256";
  }

  const auto keyCodec = Crypto::keyCodec();
  const auto certCodec = Crypto::certificateCodec();
  const auto issuer = Crypto::certificateIssuer();
  const auto requestBuilder = Crypto::certificateRequestBuilder();
  const auto signature = Crypto::signatureScheme(kRsaPssSha256);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(requestBuilder, nullptr);
  ASSERT_NE(signature, nullptr);

  const auto rootPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto rootCert =
      certCodec->parseCertificate(asByteSpan(kRootCertPem), CertificateFormat::kPem);
  ASSERT_NE(rootPrivateKey, nullptr);
  ASSERT_NE(rootCert, nullptr);

  const auto leafPrivateKey = keyCodec->parsePrivateKey(
      asByteSpan(kRsaPrivateKeyPem), KeyFormat::kPem, std::nullopt);
  const auto leafPublicKey = keyCodec->parsePublicKey(
      asByteSpan(kRsaPublicKeyPem), KeyFormat::kPem);
  ASSERT_NE(leafPrivateKey, nullptr);
  ASSERT_NE(leafPublicKey, nullptr);

  requestBuilder->setSubjectName("ConformanceCodecLeaf");
  const auto csr = requestBuilder->build(leafPublicKey, leafPrivateKey, signature);
  ASSERT_NE(csr, nullptr);

  CertificateIssueParams issueParams;
  issueParams.serialNumber = "1002";
  issueParams.isCa = false;
  const auto leafCert = issuer->issueCertificate(
      csr, rootCert, rootPrivateKey, signature, issueParams);
  ASSERT_NE(leafCert, nullptr);

  const auto certPem = leafCert->exportEncodedBytes(CertificateFormat::kPem);
  const auto csrPem = csr->exportEncodedBytes(CertificateRequestFormat::kPem);
  ASSERT_FALSE(certPem.empty());
  ASSERT_FALSE(csrPem.empty());

  const auto parsedCert = certCodec->parseCertificate(
      asByteSpan(certPem), CertificateFormat::kPem);
  const auto parsedCsr = certCodec->parseCertificateRequest(
      asByteSpan(csrPem), CertificateRequestFormat::kPem);
  ASSERT_NE(parsedCert, nullptr);
  ASSERT_NE(parsedCsr, nullptr);
  EXPECT_EQ(parsedCert->subjectName(), leafCert->subjectName());
  EXPECT_EQ(parsedCsr->subjectName(), "CN=ConformanceCodecLeaf");
}

std::string paramName(
    const ::testing::TestParamInfo<CryptoConformanceTest::ParamType>& info) {
  std::string normalized = info.param.name;
  std::replace_if(
      normalized.begin(),
      normalized.end(),
      [](char c) {
        return !std::isalnum(static_cast<unsigned char>(c));
      },
      '_');
  return normalized;
}

INSTANTIATE_TEST_SUITE_P(
    ProviderMatrix,
    CryptoConformanceTest,
    ::testing::ValuesIn(providersUnderTest()),
    paramName);

}  // namespace
}  // namespace lumesof::crypto
