#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/interfaces/mac/mac.h"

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

std::vector<uint8_t> pseudoDigest(ByteSpan data) {
  uint8_t sum = 0;
  for (uint8_t byte : data) {
    sum = static_cast<uint8_t>(sum + byte);
  }
  return {0xAB, 0xCD, sum, static_cast<uint8_t>(data.size())};
}

class FakeHasher final : public IHasher {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "hasher";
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

  void reset() override {
    buffer_.clear();
  }

  void update(ByteSpan data) override {
    buffer_.insert(buffer_.end(), data.begin(), data.end());
  }

  void final(MutableByteSpan out, std::size_t* bytesWritten) override {
    writeDigest(ByteSpan(buffer_.data(), buffer_.size()), out, bytesWritten);
  }

  void digest(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override {
    writeDigest(data, out, bytesWritten);
  }

 private:
  static void writeDigest(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) {
    const std::vector<uint8_t> digest = pseudoDigest(data);
    if (out.size() < digest.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "digest buffer too small",
          .requiredOutputSize = digest.size(),
      });
    }
    std::copy(digest.begin(), digest.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = digest.size();
    }
  }

  std::vector<uint8_t> buffer_;
};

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
    return std::make_unique<FakeHasher>();
  }
};

class FakeHmac final : public IHmac {
 public:
  FakeHmac(std::shared_ptr<IHashScheme> hashScheme, CryptoBytes key)
      : hashScheme_(std::move(hashScheme)), key_(std::move(key)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "hmac";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-HMAC";
  }

  [[nodiscard]] std::size_t tagSize() const noexcept override {
    return 4;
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
    writeTag(ByteSpan(buffer_.data(), buffer_.size()), out, bytesWritten);
  }

  void mac(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override {
    writeTag(data, out, bytesWritten);
  }

 private:
  void writeTag(ByteSpan data, MutableByteSpan out, std::size_t* bytesWritten) {
    std::vector<uint8_t> tag = pseudoDigest(data);
    const ByteSpan keySpan = key_.byteSpan();
    for (std::size_t i = 0; i < tag.size(); ++i) {
      tag[i] = static_cast<uint8_t>(tag[i] ^ keySpan[i % keySpan.size()]);
    }
    if (out.size() < tag.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "tag buffer too small",
          .requiredOutputSize = tag.size(),
      });
    }
    std::copy(tag.begin(), tag.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = tag.size();
    }
  }

  std::shared_ptr<IHashScheme> hashScheme_;
  CryptoBytes key_;
  std::vector<uint8_t> buffer_;
};

class FakeHmacFactory final : public IHmacFactory {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "hmac-factory";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "FAKE-HMAC";
  }

  [[nodiscard]] std::unique_ptr<IHmac> createHmac(
      std::shared_ptr<IHashScheme> hashScheme,
      CryptoBytes key) const override {
    if (hashScheme == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "hash scheme is required",
      });
    }
    if (key.empty()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidKey,
          .message = "key must not be empty",
      });
    }
    return std::make_unique<FakeHmac>(std::move(hashScheme), std::move(key));
  }
};

TEST(HashInterfacesTest, createHasherDigestBytesMatchesExpected) {
  FakeHashScheme scheme;
  auto hasher = scheme.createHasher();

  const std::vector<uint8_t> data = {'a', 'b', 'c'};
  const std::vector<uint8_t> digest =
      hasher->digestBytes(ByteSpan(data.data(), data.size()));

  EXPECT_EQ(digest, pseudoDigest(ByteSpan(data.data(), data.size())));
}

TEST(HashInterfacesTest, finalBytesAndBufferTooSmall) {
  FakeHasher hasher;
  const std::vector<uint8_t> chunk1 = {'a', 'b'};
  const std::vector<uint8_t> chunk2 = {'c'};
  hasher.update(ByteSpan(chunk1.data(), chunk1.size()));
  hasher.update(ByteSpan(chunk2.data(), chunk2.size()));

  const std::vector<uint8_t> digest = hasher.finalBytes();
  EXPECT_EQ(digest, pseudoDigest(ByteSpan(reinterpret_cast<const uint8_t*>("abc"), 3)));

  std::array<uint8_t, 2> small{};
  try {
    hasher.digest(
        ByteSpan(chunk1.data(), chunk1.size()),
        MutableByteSpan(small.data(), small.size()),
        nullptr);
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
  }
}

TEST(MacInterfacesTest, createHmacMacBytesAndFinalBytes) {
  auto hashScheme = std::make_shared<FakeHashScheme>();
  FakeHmacFactory factory;
  auto hmac = factory.createHmac(hashScheme, CryptoBytes({1, 2, 3, 4}));

  const std::vector<uint8_t> data = {'a', 'b', 'c'};
  const std::vector<uint8_t> oneShot =
      hmac->macBytes(ByteSpan(data.data(), data.size()));
  ASSERT_EQ(oneShot.size(), hmac->tagSize());

  hmac->reset();
  hmac->update(ByteSpan(data.data(), data.size()));
  const std::vector<uint8_t> incremental = hmac->finalBytes();
  EXPECT_EQ(incremental, oneShot);
}

TEST(MacInterfacesTest, invalidInputsThrow) {
  auto hashScheme = std::make_shared<FakeHashScheme>();
  FakeHmacFactory factory;

  EXPECT_THROW(
      static_cast<void>(factory.createHmac(nullptr, CryptoBytes({1, 2, 3, 4}))),
      CryptoException);
  EXPECT_THROW(
      static_cast<void>(factory.createHmac(hashScheme, CryptoBytes())),
      CryptoException);
}

}  // namespace
}  // namespace lumesof::crypto
