#include "lumecode/base/cc/crypto/interfaces/aead/aead.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

class FakeSymmetricKey final : public ISymmetricKey {
 public:
  explicit FakeSymmetricKey(std::vector<uint8_t> key) : key_(std::move(key)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "symmetric-key";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-AEAD";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kAes;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return key_.size();
  }

  void exportKey(MutableByteSpan out, std::size_t* bytesWritten) const override {
    if (out.size() < key_.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "key output too small",
          .requiredOutputSize = key_.size(),
      });
    }
    std::copy(key_.begin(), key_.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = key_.size();
    }
  }

 private:
  std::vector<uint8_t> key_;
};

uint8_t computeTag(ByteSpan ciphertext, ByteSpan aad, ByteSpan nonce) {
  uint8_t tag = 0;
  for (uint8_t b : ciphertext) {
    tag ^= b;
  }
  for (uint8_t b : aad) {
    tag ^= b;
  }
  for (uint8_t b : nonce) {
    tag ^= b;
  }
  return tag;
}

class FakeComposedAeadCipher final : public IComposedAeadCipher {
 public:
  explicit FakeComposedAeadCipher(std::shared_ptr<ISymmetricKey> key)
      : key_(std::move(key)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "aead-cipher";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-AEAD";
  }

  [[nodiscard]] std::size_t keySize() const noexcept override {
    return 4;
  }

  [[nodiscard]] std::size_t nonceSize() const noexcept override {
    return 3;
  }

  [[nodiscard]] std::size_t tagSize() const noexcept override {
    return 1;
  }

  [[nodiscard]] std::size_t ciphertextSize(
      std::size_t plaintextSize) const noexcept override {
    return plaintextSize + tagSize();
  }

  [[nodiscard]] std::size_t maxPlaintextSize(
      std::size_t ciphertextAndTagSize) const noexcept override {
    return ciphertextAndTagSize > tagSize() ? ciphertextAndTagSize - tagSize() : 0;
  }

  [[nodiscard]] std::string compositionDescription() const override {
    return "xor-stream + xor-tag";
  }

  void seal(
      ByteSpan plaintext,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    if (nonce.size() != nonceSize()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "invalid nonce size",
      });
    }
    const std::size_t required = ciphertextSize(plaintext.size());
    if (out.size() < required) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "seal buffer too small",
          .requiredOutputSize = required,
      });
    }

    const CryptoBytes keyMaterial = key_->exportKeyBytes();
    const ByteSpan keySpan = keyMaterial.byteSpan();
    for (std::size_t i = 0; i < plaintext.size(); ++i) {
      out[i] = static_cast<uint8_t>(plaintext[i] ^ keySpan[i % keySpan.size()]);
    }
    out[plaintext.size()] =
        computeTag(ByteSpan(out.data(), plaintext.size()), aad, nonce);
    if (bytesWritten != nullptr) {
      *bytesWritten = required;
    }
  }

  void open(
      ByteSpan ciphertextAndTag,
      ByteSpan nonce,
      ByteSpan aad,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    if (ciphertextAndTag.size() < tagSize()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "ciphertext too short",
      });
    }
    if (nonce.size() != nonceSize()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "invalid nonce size",
      });
    }

    const std::size_t plaintextSize = ciphertextAndTag.size() - tagSize();
    if (out.size() < plaintextSize) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "open buffer too small",
          .requiredOutputSize = plaintextSize,
      });
    }

    const ByteSpan ciphertext(ciphertextAndTag.data(), plaintextSize);
    const uint8_t expectedTag = computeTag(ciphertext, aad, nonce);
    if (ciphertextAndTag[plaintextSize] != expectedTag) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kAuthenticationFailed,
          .message = "tag mismatch",
      });
    }

    const CryptoBytes keyMaterial = key_->exportKeyBytes();
    const ByteSpan keySpan = keyMaterial.byteSpan();
    for (std::size_t i = 0; i < plaintextSize; ++i) {
      out[i] = static_cast<uint8_t>(ciphertext[i] ^ keySpan[i % keySpan.size()]);
    }
    if (bytesWritten != nullptr) {
      *bytesWritten = plaintextSize;
    }
  }

 private:
  std::shared_ptr<ISymmetricKey> key_;
};

class FakeAeadScheme final : public IAeadScheme {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "aead-scheme";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-AEAD";
  }

  [[nodiscard]] std::size_t keySize() const noexcept override {
    return 4;
  }

  [[nodiscard]] std::size_t nonceSize() const noexcept override {
    return 3;
  }

  [[nodiscard]] std::size_t tagSize() const noexcept override {
    return 1;
  }

  [[nodiscard]] std::unique_ptr<IAeadCipher> createCipher(
      std::shared_ptr<ISymmetricKey> key) const override {
    if (key == nullptr || key->getKeySize() != keySize()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidKey,
          .message = "invalid key",
      });
    }
    return std::make_unique<FakeComposedAeadCipher>(std::move(key));
  }
};

TEST(AeadInterfacesTest, sealOpenRoundTripUsingConvenienceWrappers) {
  FakeAeadScheme scheme;
  auto key = std::make_shared<FakeSymmetricKey>(std::vector<uint8_t>{1, 2, 3, 4});
  auto cipher = scheme.createCipher(key);

  const std::vector<uint8_t> plaintext = {'h', 'e', 'l', 'l', 'o'};
  const std::vector<uint8_t> nonce = {9, 8, 7};
  const std::vector<uint8_t> aad = {1, 1, 2};

  const std::vector<uint8_t> sealed = cipher->sealBytes(
      ByteSpan(plaintext.data(), plaintext.size()),
      ByteSpan(nonce.data(), nonce.size()),
      ByteSpan(aad.data(), aad.size()));
  const std::vector<uint8_t> opened = cipher->openBytes(
      ByteSpan(sealed.data(), sealed.size()),
      ByteSpan(nonce.data(), nonce.size()),
      ByteSpan(aad.data(), aad.size()));

  EXPECT_EQ(opened, plaintext);
  auto composed = dynamic_cast<IComposedAeadCipher*>(cipher.get());
  ASSERT_NE(composed, nullptr);
  EXPECT_EQ(composed->compositionDescription(), "xor-stream + xor-tag");
}

TEST(AeadInterfacesTest, authenticationFailureAndSmallBufferThrow) {
  FakeAeadScheme scheme;
  auto key = std::make_shared<FakeSymmetricKey>(std::vector<uint8_t>{1, 2, 3, 4});
  auto cipher = scheme.createCipher(key);

  const std::vector<uint8_t> plaintext = {'a', 'b', 'c'};
  const std::vector<uint8_t> nonce = {1, 2, 3};
  const std::vector<uint8_t> aad = {4, 5};

  std::vector<uint8_t> sealed = cipher->sealBytes(
      ByteSpan(plaintext.data(), plaintext.size()),
      ByteSpan(nonce.data(), nonce.size()),
      ByteSpan(aad.data(), aad.size()));
  sealed.back() ^= 0xFF;

  EXPECT_THROW(
      static_cast<void>(cipher->openBytes(
          ByteSpan(sealed.data(), sealed.size()),
          ByteSpan(nonce.data(), nonce.size()),
          ByteSpan(aad.data(), aad.size()))),
      CryptoException);

  std::array<uint8_t, 2> small{};
  EXPECT_THROW(
      cipher->seal(
          ByteSpan(plaintext.data(), plaintext.size()),
          ByteSpan(nonce.data(), nonce.size()),
          ByteSpan(aad.data(), aad.size()),
          MutableByteSpan(small.data(), small.size()),
          nullptr),
      CryptoException);
}

}  // namespace
}  // namespace lumesof::crypto
