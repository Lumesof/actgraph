#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

class FakePublicKey final : public IPublicKey {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "public-key";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-RSA";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kRsa;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 256;
  }

  [[nodiscard]] std::size_t subjectPublicKeyInfoSize(
      KeyFormat) const override {
    return 5;
  }

  void exportSubjectPublicKeyInfo(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 5> kData = {1, 2, 3, 4, 5};
    if (out.size() < kData.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "SPKI buffer too small",
          .requiredOutputSize = kData.size(),
      });
    }
    std::copy(kData.begin(), kData.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kData.size();
    }
  }
};

class FakePrivateKey final : public IPrivateKey {
 public:
  explicit FakePrivateKey(std::shared_ptr<IPublicKey> pubKey)
      : pubKey_(std::move(pubKey)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "private-key";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-RSA";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kRsa;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 256;
  }

  [[nodiscard]] std::shared_ptr<IPublicKey> getPubKey() const override {
    return pubKey_;
  }

  [[nodiscard]] std::size_t pkcs8Size(KeyFormat) const override {
    return 8;
  }

  void exportPkcs8(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 8> kData = {8, 7, 6, 5, 4, 3, 2, 1};
    if (out.size() < kData.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "PKCS8 buffer too small",
          .requiredOutputSize = kData.size(),
      });
    }
    std::copy(kData.begin(), kData.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kData.size();
    }
  }

 private:
  std::shared_ptr<IPublicKey> pubKey_;
};

class FakeSymmetricKey final : public ISymmetricKey {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "symmetric-key";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-AES";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kAes;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 4;
  }

  void exportKey(MutableByteSpan out, std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 4> kData = {0xAA, 0xBB, 0xCC, 0xDD};
    if (out.size() < kData.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "key buffer too small",
          .requiredOutputSize = kData.size(),
      });
    }
    std::copy(kData.begin(), kData.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kData.size();
    }
  }
};

TEST(KeysInterfacesTest, keyMetadataIsExposed) {
  auto pub = std::make_shared<FakePublicKey>();
  FakePrivateKey priv(pub);
  FakeSymmetricKey sym;

  EXPECT_EQ(pub->keyAlgorithm(), KeyAlgorithm::kRsa);
  EXPECT_EQ(priv.keyAlgorithm(), KeyAlgorithm::kRsa);
  EXPECT_EQ(sym.keyAlgorithm(), KeyAlgorithm::kAes);

  EXPECT_EQ(pub->getKeySize(), 256);
  EXPECT_EQ(priv.getKeySize(), 256);
  EXPECT_EQ(sym.getKeySize(), 4);
}

TEST(KeysInterfacesTest, publicKeyExportBytesAndBufferTooSmall) {
  FakePublicKey pub;
  const std::vector<uint8_t> spki = pub.exportSubjectPublicKeyInfoBytes(KeyFormat::kDer);
  EXPECT_EQ(spki, (std::vector<uint8_t>{1, 2, 3, 4, 5}));

  std::array<uint8_t, 2> small{};
  EXPECT_THROW(
      pub.exportSubjectPublicKeyInfo(
          KeyFormat::kDer,
          MutableByteSpan(small.data(), small.size()),
          nullptr),
      CryptoException);
}

TEST(KeysInterfacesTest, privateKeyExportBytesAndPubKeyAccessor) {
  auto pub = std::make_shared<FakePublicKey>();
  FakePrivateKey priv(pub);

  EXPECT_EQ(priv.getPubKey()->schemeName(), "FAKE-RSA");
  const CryptoBytes pkcs8 = priv.exportPkcs8Bytes(KeyFormat::kPem);
  EXPECT_EQ(
      std::vector<uint8_t>(pkcs8.byteSpan().begin(), pkcs8.byteSpan().end()),
      (std::vector<uint8_t>{8, 7, 6, 5, 4, 3, 2, 1}));
}

TEST(KeysInterfacesTest, symmetricKeyExportBytesAndBufferTooSmall) {
  FakeSymmetricKey sym;
  const CryptoBytes key = sym.exportKeyBytes();
  EXPECT_EQ(
      std::vector<uint8_t>(key.byteSpan().begin(), key.byteSpan().end()),
      (std::vector<uint8_t>{0xAA, 0xBB, 0xCC, 0xDD}));

  std::array<uint8_t, 3> small{};
  EXPECT_THROW(
      sym.exportKey(MutableByteSpan(small.data(), small.size()), nullptr),
      CryptoException);
}

}  // namespace
}  // namespace lumesof::crypto
