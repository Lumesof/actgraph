#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_hash_scheme.h"
#include "lumecode/base/cc/crypto/openssl/mac/open_ssl_hmac_factory.h"

#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"

namespace lumesof::crypto::openssl {
namespace {

uint8_t hexNibble(char c) {
  if (c >= '0' && c <= '9') {
    return static_cast<uint8_t>(c - '0');
  }
  c = static_cast<char>(std::tolower(static_cast<unsigned char>(c)));
  return static_cast<uint8_t>(10 + (c - 'a'));
}

std::vector<uint8_t> fromHex(std::string_view hex) {
  std::vector<uint8_t> out;
  out.reserve(hex.size() / 2);
  for (std::size_t i = 0; i + 1 < hex.size(); i += 2) {
    uint8_t hi = hexNibble(hex[i]);
    uint8_t lo = hexNibble(hex[i + 1]);
    out.push_back(static_cast<uint8_t>((hi << 4) | lo));
  }
  return out;
}

std::string toHex(ByteSpan bytes) {
  static constexpr std::array<char, 16> kHex{
      '0', '1', '2', '3', '4', '5', '6', '7',
      '8', '9', 'a', 'b', 'c', 'd', 'e', 'f'};
  std::string out;
  out.reserve(bytes.size() * 2);
  for (uint8_t b : bytes) {
    out.push_back(kHex[(b >> 4) & 0xF]);
    out.push_back(kHex[b & 0xF]);
  }
  return out;
}

std::vector<uint8_t> asBytes(std::string_view s) {
  return std::vector<uint8_t>(s.begin(), s.end());
}

struct HashVector {
  std::string message;
  std::string expectedHex;
};

void runHashVectors(
    const OpenSslHashScheme& scheme,
    const std::vector<HashVector>& vectors) {
  for (std::size_t i = 0; i < vectors.size(); ++i) {
    std::unique_ptr<IHasher> hasher = scheme.createHasher();

    auto msgBytes = asBytes(vectors[i].message);
    if ((i % 2) == 0) {
      auto digest = hasher->digestBytes(ByteSpan(msgBytes.data(), msgBytes.size()));
      EXPECT_EQ(toHex(ByteSpan(digest.data(), digest.size())),
                vectors[i].expectedHex);
    } else {
      hasher->reset();
      std::size_t half = msgBytes.size() / 2;
      hasher->update(ByteSpan(msgBytes.data(), half));
      hasher->update(ByteSpan(msgBytes.data() + half, msgBytes.size() - half));
      std::vector<uint8_t> out(hasher->digestSize());
      std::size_t written = 0;
      hasher->final(MutableByteSpan(out.data(), out.size()), &written);
      out.resize(written);
      EXPECT_EQ(toHex(ByteSpan(out.data(), out.size())), vectors[i].expectedHex);
    }
  }
}

struct HmacVector {
  std::vector<uint8_t> key;
  std::vector<uint8_t> message;
  std::string expectedHex;
};

void runHmacVectors(
    std::shared_ptr<IHashScheme> hashScheme,
    const std::vector<HmacVector>& vectors) {
  OpenSslHmacFactory factory;
  for (std::size_t i = 0; i < vectors.size(); ++i) {
    CryptoBytes key;
    key.resize(vectors[i].key.size());
    for (std::size_t j = 0; j < vectors[i].key.size(); ++j) {
      key.data()[j] = vectors[i].key[j];
    }

    std::unique_ptr<IHmac> hmac = factory.createHmac(hashScheme, std::move(key));

    if ((i % 2) == 0) {
      auto mac = hmac->macBytes(
          ByteSpan(vectors[i].message.data(), vectors[i].message.size()));
      EXPECT_EQ(toHex(ByteSpan(mac.data(), mac.size())),
                vectors[i].expectedHex);
    } else {
      hmac->reset();
      std::size_t half = vectors[i].message.size() / 2;
      hmac->update(ByteSpan(vectors[i].message.data(), half));
      hmac->update(ByteSpan(
          vectors[i].message.data() + half,
          vectors[i].message.size() - half));
      std::vector<uint8_t> out(hmac->tagSize());
      std::size_t written = 0;
      hmac->final(MutableByteSpan(out.data(), out.size()), &written);
      out.resize(written);
      EXPECT_EQ(toHex(ByteSpan(out.data(), out.size())), vectors[i].expectedHex);
    }
  }
}

TEST(OpenSslHashTest, sha256KnownVectors) {
  OpenSslHashScheme scheme("SHA-256", "SHA256");
  runHashVectors(scheme,
                 {
                     {"", "e3b0c44298fc1c149afbf4c8996fb924"
                          "27ae41e4649b934ca495991b7852b855"},
                     {"abc", "ba7816bf8f01cfea414140de5dae2223"
                             "b00361a396177a9cb410ff61f20015ad"},
                 });
}

TEST(OpenSslHashTest, sha224KnownVectors) {
  OpenSslHashScheme scheme("SHA-224", "SHA224");
  runHashVectors(scheme,
                 {
                     {"", "d14a028c2a3a2bc9476102bb288234c4"
                          "15a2b01f828ea62ac5b3e42f"},
                     {"abc", "23097d223405d8228642a477bda255b3"
                             "2aadbce4bda0b3f7e36c9da7"},
                 });
}

TEST(OpenSslHashTest, sha384KnownVectors) {
  OpenSslHashScheme scheme("SHA-384", "SHA384");
  runHashVectors(scheme,
                 {
                     {"", "38b060a751ac96384cd9327eb1b1e36a"
                          "21fdb71114be07434c0cc7bf63f6e1da"
                          "274edebfe76f65fbd51ad2f14898b95b"},
                     {"abc", "cb00753f45a35e8bb5a03d699ac65007"
                             "272c32ab0eded1631a8b605a43ff5bed"
                             "8086072ba1e7cc2358baeca134c825a7"},
                 });
}

TEST(OpenSslHashTest, sha512KnownVectors) {
  OpenSslHashScheme scheme("SHA-512", "SHA512");
  runHashVectors(scheme,
                 {
                     {"", "cf83e1357eefb8bdf1542850d66d8007"
                          "d620e4050b5715dc83f4a921d36ce9ce"
                          "47d0d13c5d85f2b0ff8318d2877eec2f"
                          "63b931bd47417a81a538327af927da3e"},
                     {"abc", "ddaf35a193617abacc417349ae204131"
                             "12e6fa4e89a97ea20a9eeee64b55d39a"
                             "2192992a274fc1a836ba3c23a3feebbd"
                             "454d4423643ce80e2a9ac94fa54ca49f"},
                 });
}

TEST(OpenSslHashTest, hashReportsBufferTooSmall) {
  OpenSslHashScheme scheme("SHA-256", "SHA256");
  std::unique_ptr<IHasher> hasher = scheme.createHasher();

  std::vector<uint8_t> message = asBytes("abc");
  std::array<uint8_t, 16> out{};
  std::size_t written = 0;
  try {
    hasher->digest(
        ByteSpan(message.data(), message.size()),
        MutableByteSpan(out.data(), out.size()),
        &written);
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
    ASSERT_TRUE(ex.error().requiredOutputSize.has_value());
    EXPECT_EQ(ex.error().requiredOutputSize.value(), 32);
  }
}

TEST(OpenSslHmacTest, hmacSha256KnownVectors) {
  auto hash = std::make_shared<OpenSslHashScheme>("SHA-256", "SHA256");
  runHmacVectors(
      hash,
      {
          {fromHex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"),
           asBytes("Hi There"),
           "b0344c61d8db38535ca8afceaf0bf12b"
           "881dc200c9833da726e9376c2e32cff7"},
          {asBytes("Jefe"),
           asBytes("what do ya want for nothing?"),
           "5bdcc146bf60754e6a042426089575c7"
           "5a003f089d2739839dec58b964ec3843"},
      });
}

TEST(OpenSslHmacTest, hmacSha384KnownVectors) {
  auto hash = std::make_shared<OpenSslHashScheme>("SHA-384", "SHA384");
  runHmacVectors(
      hash,
      {
          {fromHex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"),
           asBytes("Hi There"),
           "afd03944d84895626b0825f4ab46907f"
           "15f9dadbe4101ec682aa034c7cebc59c"
           "faea9ea9076ede7f4af152e8b2fa9cb6"},
          {asBytes("Jefe"),
           asBytes("what do ya want for nothing?"),
           "af45d2e376484031617f78d2b58a6b1b"
           "9c7ef464f5a01b47e42ec3736322445e"
           "8e2240ca5e69e2c78b3239ecfab21649"},
      });
}

TEST(OpenSslHmacTest, hmacSha512KnownVectors) {
  auto hash = std::make_shared<OpenSslHashScheme>("SHA-512", "SHA512");
  runHmacVectors(
      hash,
      {
          {fromHex("0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b0b"),
           asBytes("Hi There"),
           "87aa7cdea5ef619d4ff0b4241a1d6cb0"
           "2379f4e2ce4ec2787ad0b30545e17cde"
           "daa833b7d6b8a702038b274eaea3f4e4"
           "be9d914eeb61f1702e696c203a126854"},
          {asBytes("Jefe"),
           asBytes("what do ya want for nothing?"),
           "164b7a7bfcf819e2e395fbe73b56e0a3"
           "87bd64222e831fd610270cd7ea250554"
           "9758bf75c05a994a6d034f65f8f0e6fd"
           "caeab1a34d4a6b4b636e070a38bce737"},
      });
}

TEST(OpenSslHmacTest, hmacReportsBufferTooSmall) {
  auto hash = std::make_shared<OpenSslHashScheme>("SHA-256", "SHA256");
  OpenSslHmacFactory factory;
  std::unique_ptr<IHmac> hmac =
      factory.createHmac(hash, CryptoBytes({1, 2, 3, 4, 5, 6, 7, 8}));

  std::vector<uint8_t> message = asBytes("abc");
  std::array<uint8_t, 8> out{};
  std::size_t written = 0;
  try {
    hmac->mac(
        ByteSpan(message.data(), message.size()),
        MutableByteSpan(out.data(), out.size()),
        &written);
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
    ASSERT_TRUE(ex.error().requiredOutputSize.has_value());
    EXPECT_EQ(ex.error().requiredOutputSize.value(), 32);
  }
}

}  // namespace
}  // namespace lumesof::crypto::openssl
