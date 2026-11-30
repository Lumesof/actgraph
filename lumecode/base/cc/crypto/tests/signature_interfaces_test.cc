#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

class FakeHashScheme final : public IHashScheme {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "hash-scheme";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-HASH";
  }

  [[nodiscard]] std::size_t digestSize() const noexcept override {
    return 4;
  }

  [[nodiscard]] std::unique_ptr<IHasher> createHasher() const override {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "hasher is not implemented in this fake",
    });
  }
};

class FakePublicKey final : public IPublicKey {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "public-key";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-SIGN";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kEd25519;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 32;
  }

  [[nodiscard]] std::size_t subjectPublicKeyInfoSize(KeyFormat) const override {
    return 1;
  }

  void exportSubjectPublicKeyInfo(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    if (out.empty()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "buffer too small",
          .requiredOutputSize = 1,
      });
    }
    out[0] = 0x42;
    if (bytesWritten != nullptr) {
      *bytesWritten = 1;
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
    return "FAKE-SIGN";
  }

  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kEd25519;
  }

  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 32;
  }

  [[nodiscard]] std::shared_ptr<IPublicKey> getPubKey() const override {
    return pubKey_;
  }

  [[nodiscard]] std::size_t pkcs8Size(KeyFormat) const override {
    return 1;
  }

  void exportPkcs8(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    if (out.empty()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "buffer too small",
          .requiredOutputSize = 1,
      });
    }
    out[0] = 0x99;
    if (bytesWritten != nullptr) {
      *bytesWritten = 1;
    }
  }

 private:
  std::shared_ptr<IPublicKey> pubKey_;
};

std::vector<uint8_t> makeSignature(ByteSpan data) {
  std::vector<uint8_t> signature;
  signature.reserve(data.size() + 1);
  signature.push_back(static_cast<uint8_t>(data.size()));
  for (uint8_t byte : data) {
    signature.push_back(static_cast<uint8_t>(byte ^ 0x5A));
  }
  return signature;
}

class FakeDigestSigner final : public IDigestSigner {
 public:
  FakeDigestSigner(
      std::shared_ptr<FakePrivateKey> privateKey,
      std::shared_ptr<FakeHashScheme> hashScheme)
      : privateKey_(std::move(privateKey)), hashScheme_(std::move(hashScheme)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "signer";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-SIGN";
  }

  [[nodiscard]] std::size_t maxSignatureSize() const noexcept override {
    return 65;
  }

  [[nodiscard]] const IPrivateKey& privateKey() const noexcept override {
    return *privateKey_;
  }

  [[nodiscard]] const IHashScheme& hashScheme() const noexcept override {
    return *hashScheme_;
  }

  void reset() override {
    buffer_.clear();
  }

  void update(ByteSpan data) override {
    buffer_.insert(buffer_.end(), data.begin(), data.end());
  }

  void final(MutableByteSpan out, std::size_t* bytesWritten) override {
    writeSignature(ByteSpan(buffer_.data(), buffer_.size()), out, bytesWritten);
  }

  void sign(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override {
    writeSignature(data, out, bytesWritten);
  }

 private:
  static void writeSignature(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) {
    const std::vector<uint8_t> signature = makeSignature(data);
    if (out.size() < signature.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "signature buffer too small",
          .requiredOutputSize = signature.size(),
      });
    }
    std::copy(signature.begin(), signature.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = signature.size();
    }
  }

  std::shared_ptr<FakePrivateKey> privateKey_;
  std::shared_ptr<FakeHashScheme> hashScheme_;
  std::vector<uint8_t> buffer_;
};

class FakeDigestVerifier final : public IDigestVerifier {
 public:
  FakeDigestVerifier(
      std::shared_ptr<FakePublicKey> publicKey,
      std::shared_ptr<FakeHashScheme> hashScheme)
      : publicKey_(std::move(publicKey)), hashScheme_(std::move(hashScheme)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "verifier";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-SIGN";
  }

  [[nodiscard]] const IPublicKey& publicKey() const noexcept override {
    return *publicKey_;
  }

  [[nodiscard]] const IHashScheme& hashScheme() const noexcept override {
    return *hashScheme_;
  }

  void reset() override {
    buffer_.clear();
  }

  void update(ByteSpan data) override {
    buffer_.insert(buffer_.end(), data.begin(), data.end());
  }

  [[nodiscard]] bool finalVerify(ByteSpan signature) override {
    return verifyImpl(ByteSpan(buffer_.data(), buffer_.size()), signature);
  }

  [[nodiscard]] bool verify(ByteSpan data, ByteSpan signature) override {
    return verifyImpl(data, signature);
  }

 private:
  static bool verifyImpl(ByteSpan data, ByteSpan signature) {
    if (signature.empty()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidSignature,
          .message = "signature is empty",
      });
    }
    const std::vector<uint8_t> expected = makeSignature(data);
    if (signature.size() != expected.size()) {
      return false;
    }
    return std::equal(signature.begin(), signature.end(), expected.begin());
  }

  std::shared_ptr<FakePublicKey> publicKey_;
  std::shared_ptr<FakeHashScheme> hashScheme_;
  std::vector<uint8_t> buffer_;
};

class FakeSignatureScheme final : public ISignatureScheme {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "signature-scheme";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-SIGN";
  }

  [[nodiscard]] std::unique_ptr<ISigner> createSigner(
      std::shared_ptr<IPrivateKey> key) const override {
    auto privateKey = std::dynamic_pointer_cast<FakePrivateKey>(key);
    if (privateKey == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidKey,
          .message = "private key type mismatch",
      });
    }
    return std::make_unique<FakeDigestSigner>(
        std::move(privateKey), std::make_shared<FakeHashScheme>());
  }

  [[nodiscard]] std::unique_ptr<IVerifier> createVerifier(
      std::shared_ptr<IPublicKey> key) const override {
    auto publicKey = std::dynamic_pointer_cast<FakePublicKey>(key);
    if (publicKey == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidKey,
          .message = "public key type mismatch",
      });
    }
    return std::make_unique<FakeDigestVerifier>(
        std::move(publicKey), std::make_shared<FakeHashScheme>());
  }
};

TEST(SignatureInterfacesTest, createSignerVerifierAndOneShotRoundTrip) {
  auto publicKey = std::make_shared<FakePublicKey>();
  auto privateKey = std::make_shared<FakePrivateKey>(publicKey);
  FakeSignatureScheme scheme;

  auto signer = scheme.createSigner(privateKey);
  auto verifier = scheme.createVerifier(publicKey);
  ASSERT_NE(signer, nullptr);
  ASSERT_NE(verifier, nullptr);

  const std::vector<uint8_t> data = {1, 2, 3, 4, 5};
  const std::vector<uint8_t> signature = signer->signBytes(ByteSpan(data.data(), data.size()));
  EXPECT_TRUE(verifier->verify(ByteSpan(data.data(), data.size()), ByteSpan(signature.data(), signature.size())));

  std::vector<uint8_t> tampered = data;
  tampered[0] ^= 0x01;
  EXPECT_FALSE(verifier->verify(ByteSpan(tampered.data(), tampered.size()), ByteSpan(signature.data(), signature.size())));
}

TEST(SignatureInterfacesTest, incrementalSignAndVerifyRoundTrip) {
  auto publicKey = std::make_shared<FakePublicKey>();
  auto privateKey = std::make_shared<FakePrivateKey>(publicKey);
  FakeSignatureScheme scheme;

  auto signer = scheme.createSigner(privateKey);
  auto verifier = scheme.createVerifier(publicKey);

  const std::vector<uint8_t> chunk1 = {10, 11, 12};
  const std::vector<uint8_t> chunk2 = {13, 14};

  signer->update(ByteSpan(chunk1.data(), chunk1.size()));
  signer->update(ByteSpan(chunk2.data(), chunk2.size()));
  const std::vector<uint8_t> signature = signer->finalBytes();

  verifier->update(ByteSpan(chunk1.data(), chunk1.size()));
  verifier->update(ByteSpan(chunk2.data(), chunk2.size()));
  EXPECT_TRUE(verifier->finalVerify(ByteSpan(signature.data(), signature.size())));
}

TEST(SignatureInterfacesTest, signBufferTooSmallAndInvalidSignatureThrow) {
  auto publicKey = std::make_shared<FakePublicKey>();
  auto privateKey = std::make_shared<FakePrivateKey>(publicKey);
  FakeSignatureScheme scheme;

  auto signer = scheme.createSigner(privateKey);
  std::array<uint8_t, 2> small{};
  EXPECT_THROW(
      signer->sign(
          ByteSpan(reinterpret_cast<const uint8_t*>("abc"), 3),
          MutableByteSpan(small.data(), small.size()),
          nullptr),
      CryptoException);

  auto verifier = scheme.createVerifier(publicKey);
  EXPECT_THROW(
      static_cast<void>(verifier->verify(
          ByteSpan(reinterpret_cast<const uint8_t*>("abc"), 3),
          ByteSpan())),
      CryptoException);
}

}  // namespace
}  // namespace lumesof::crypto
