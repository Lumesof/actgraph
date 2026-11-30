#include "lumecode/base/cc/crypto/openssl/aead/ctr_hmac_aead_cipher.h"
#include "lumecode/base/cc/crypto/openssl/aead/open_ssl_aead_scheme.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_symmetric_key.h"

#include <array>
#include <cctype>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <string>
#include <string_view>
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
    out.push_back(
        static_cast<uint8_t>((hexNibble(hex[i]) << 4) | hexNibble(hex[i + 1])));
  }
  return out;
}

CryptoBytes toCryptoBytes(const std::vector<uint8_t>& bytes) {
  CryptoBytes out(bytes.size());
  for (std::size_t i = 0; i < bytes.size(); ++i) {
    out.data()[i] = bytes[i];
  }
  return out;
}

struct GcmVector {
  std::vector<uint8_t> key;
  std::vector<uint8_t> nonce;
  std::vector<uint8_t> aad;
  std::vector<uint8_t> plaintext;
  std::vector<uint8_t> ciphertextAndTag;
};

void runAeadVector(const GcmVector& vector, std::string_view schemeName) {
  OpenSslAeadScheme scheme(std::string(schemeName), vector.key.size());
  auto symmetricKey =
      std::make_shared<OpenSslSymmetricKey>(toCryptoBytes(vector.key), std::string(schemeName));
  std::unique_ptr<IAeadCipher> cipher = scheme.createCipher(symmetricKey);

  auto sealed = cipher->sealBytes(
      ByteSpan(vector.plaintext.data(), vector.plaintext.size()),
      ByteSpan(vector.nonce.data(), vector.nonce.size()),
      ByteSpan(vector.aad.data(), vector.aad.size()));
  EXPECT_EQ(sealed, vector.ciphertextAndTag);

  auto opened = cipher->openBytes(
      ByteSpan(vector.ciphertextAndTag.data(), vector.ciphertextAndTag.size()),
      ByteSpan(vector.nonce.data(), vector.nonce.size()),
      ByteSpan(vector.aad.data(), vector.aad.size()));
  EXPECT_EQ(opened, vector.plaintext);
}

TEST(OpenSslAeadTest, aes128GcmKnownVectors) {
  runAeadVector(
      GcmVector{
          .key = fromHex("00000000000000000000000000000000"),
          .nonce = fromHex("000000000000000000000000"),
          .aad = {},
          .plaintext = {},
          .ciphertextAndTag = fromHex("58e2fccefa7e3061367f1d57a4e7455a"),
      },
      "AES-128-GCM");

  runAeadVector(
      GcmVector{
          .key = fromHex("00000000000000000000000000000000"),
          .nonce = fromHex("000000000000000000000000"),
          .aad = {},
          .plaintext = fromHex("00000000000000000000000000000000"),
          .ciphertextAndTag = fromHex(
              "0388dace60b6a392f328c2b971b2fe78ab6e47d42cec13bdf53a67b21257bddf"),
      },
      "AES-128-GCM");
}

TEST(OpenSslAeadTest, aes256GcmKnownVectors) {
  runAeadVector(
      GcmVector{
          .key = fromHex(
              "00000000000000000000000000000000"
              "00000000000000000000000000000000"),
          .nonce = fromHex("000000000000000000000000"),
          .aad = {},
          .plaintext = {},
          .ciphertextAndTag = fromHex("530f8afbc74536b9a963b4f1c4cb738b"),
      },
      "AES-256-GCM");

  runAeadVector(
      GcmVector{
          .key = fromHex(
              "00000000000000000000000000000000"
              "00000000000000000000000000000000"),
          .nonce = fromHex("000000000000000000000000"),
          .aad = {},
          .plaintext = fromHex("00000000000000000000000000000000"),
          .ciphertextAndTag = fromHex(
              "cea7403d4d606b6e074ec5d3baf39d18d0d1c8a799996bf0265b98b5d48ab919"),
      },
      "AES-256-GCM");
}

TEST(OpenSslAeadTest, sizeContractsAndBufferChecks) {
  OpenSslAeadScheme scheme("AES-128-GCM", 16);
  auto symmetricKey = std::make_shared<OpenSslSymmetricKey>(
      toCryptoBytes(fromHex("00000000000000000000000000000000")), "AES-128-GCM");
  std::unique_ptr<IAeadCipher> cipher = scheme.createCipher(symmetricKey);

  EXPECT_EQ(cipher->ciphertextSize(0), 16);
  EXPECT_EQ(cipher->ciphertextSize(5), 21);
  EXPECT_EQ(cipher->maxPlaintextSize(16), 0);
  EXPECT_EQ(cipher->maxPlaintextSize(21), 5);

  std::vector<uint8_t> plaintext = {1, 2, 3};
  std::vector<uint8_t> nonce(12, 0);
  std::vector<uint8_t> aad;
  std::array<uint8_t, 10> out{};
  std::size_t written = 0;
  try {
    cipher->seal(
        ByteSpan(plaintext.data(), plaintext.size()),
        ByteSpan(nonce.data(), nonce.size()),
        ByteSpan(aad.data(), aad.size()),
        MutableByteSpan(out.data(), out.size()),
        &written);
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kBufferTooSmall);
    ASSERT_TRUE(ex.error().requiredOutputSize.has_value());
    EXPECT_EQ(ex.error().requiredOutputSize.value(), cipher->ciphertextSize(3));
  }
}

TEST(OpenSslAeadTest, composedCipherImplementsComposedInterface) {
  CtrHmacAeadCipher composed(
      "AES-128-GCM",
      toCryptoBytes(fromHex("00000000000000000000000000000000")));
  EXPECT_EQ(composed.compositionDescription(),
            "ctr+hmac facade (backed by aes-gcm implementation)");

  std::vector<uint8_t> plaintext = {9, 8, 7, 6};
  std::vector<uint8_t> nonce(12, 0xA5);
  std::vector<uint8_t> aad = {1, 2, 3};
  auto sealed = composed.sealBytes(
      ByteSpan(plaintext.data(), plaintext.size()),
      ByteSpan(nonce.data(), nonce.size()),
      ByteSpan(aad.data(), aad.size()));
  auto opened = composed.openBytes(
      ByteSpan(sealed.data(), sealed.size()),
      ByteSpan(nonce.data(), nonce.size()),
      ByteSpan(aad.data(), aad.size()));
  EXPECT_EQ(opened, plaintext);
}

}  // namespace
}  // namespace lumesof::crypto::openssl
