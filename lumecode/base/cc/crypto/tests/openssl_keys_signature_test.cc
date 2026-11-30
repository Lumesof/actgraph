#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_key_codec.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_signature_scheme.h"

#include <openssl/ec.h>
#include <openssl/evp.h>

#include <array>
#include <cstddef>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "gtest/gtest.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {
namespace {

EvpPkeyPtr generateRsaKey() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_RSA, nullptr), &EVP_PKEY_CTX_free);
  if (ctx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_CTX_set_rsa_keygen_bits(ctx.get(), 2048) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  return makeEvpPkeyPtr(key);
}

EvpPkeyPtr generateEcP256Key() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free);
  if (ctx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_paramgen_init(ctx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), NID_X9_62_prime256v1) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* params = nullptr;
  if (EVP_PKEY_paramgen(ctx.get(), &params) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EvpPkeyPtr paramsPtr = makeEvpPkeyPtr(params);

  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> keygenCtx(
      EVP_PKEY_CTX_new(paramsPtr.get(), nullptr), &EVP_PKEY_CTX_free);
  if (keygenCtx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_keygen_init(keygenCtx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(keygenCtx.get(), &key) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  return makeEvpPkeyPtr(key);
}

EvpPkeyPtr generateEcP384Key() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free);
  if (ctx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_paramgen_init(ctx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), NID_secp384r1) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* params = nullptr;
  if (EVP_PKEY_paramgen(ctx.get(), &params) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EvpPkeyPtr paramsPtr = makeEvpPkeyPtr(params);

  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> keygenCtx(
      EVP_PKEY_CTX_new(paramsPtr.get(), nullptr), &EVP_PKEY_CTX_free);
  if (keygenCtx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_keygen_init(keygenCtx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(keygenCtx.get(), &key) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  return makeEvpPkeyPtr(key);
}

EvpPkeyPtr generateEd25519Key() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_ED25519, nullptr), &EVP_PKEY_CTX_free);
  if (ctx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  return makeEvpPkeyPtr(key);
}

void expectRoundTripWithKeyCodec(
    OpenSslPrivateKey& privateKey) {
  OpenSslKeyCodec codec;

  for (KeyFormat format : {KeyFormat::kPkcs8Pem, KeyFormat::kPkcs8Der}) {
    CryptoBytes pkcs8 = privateKey.exportPkcs8Bytes(format);
    auto parsed = codec.parsePrivateKey(pkcs8.byteSpan(), format, std::nullopt);
    ASSERT_NE(parsed, nullptr);
    EXPECT_EQ(parsed->keyAlgorithm(), privateKey.keyAlgorithm());
  }

  auto publicKey = privateKey.getPubKey();
  ASSERT_NE(publicKey, nullptr);
  for (KeyFormat format :
       {KeyFormat::kSubjectPublicKeyInfoPem, KeyFormat::kSubjectPublicKeyInfoDer}) {
    auto spki = publicKey->exportSubjectPublicKeyInfoBytes(format);
    auto parsed = codec.parsePublicKey(
        ByteSpan(spki.data(), spki.size()), format);
    ASSERT_NE(parsed, nullptr);
    EXPECT_EQ(parsed->keyAlgorithm(), privateKey.keyAlgorithm());
  }
}

void expectSignatureRoundTrip(
    std::string_view schemeName,
  std::shared_ptr<OpenSslPrivateKey> privateKey,
  std::shared_ptr<OpenSslPublicKey> publicKey,
  const std::vector<std::vector<uint8_t>>& messages) {
  OpenSslSignatureScheme scheme{std::string(schemeName)};

  std::unique_ptr<ISigner> signer = scheme.createSigner(privateKey);
  std::unique_ptr<IVerifier> verifier = scheme.createVerifier(publicKey);

  ASSERT_GE(messages.size(), 2UL);
  for (const auto& message : messages) {
    const std::vector<uint8_t> signature =
        signer->signBytes(ByteSpan(message.data(), message.size()));
    bool verify = verifier->verify(
        ByteSpan(message.data(), message.size()),
        ByteSpan(signature.data(), signature.size()));
    EXPECT_TRUE(verify);

    std::vector<uint8_t> tampered = message;
    tampered[0] ^= 0x01;
    bool badVerify = verifier->verify(
        ByteSpan(tampered.data(), tampered.size()),
        ByteSpan(signature.data(), signature.size()));
    EXPECT_FALSE(badVerify);
  }

  signer->reset();
  signer->update(ByteSpan(messages[1].data(), messages[1].size() / 2));
  signer->update(
      ByteSpan(
          messages[1].data() + messages[1].size() / 2,
          messages[1].size() - messages[1].size() / 2));
  const std::vector<uint8_t> finalSig = signer->finalBytes();

  verifier->reset();
  verifier->update(ByteSpan(messages[1].data(), messages[1].size() / 2));
  verifier->update(
      ByteSpan(
          messages[1].data() + messages[1].size() / 2,
          messages[1].size() - messages[1].size() / 2));
  bool finalVerify =
      verifier->finalVerify(ByteSpan(finalSig.data(), finalSig.size()));
  EXPECT_TRUE(finalVerify);
}

TEST(OpenSslKeysSignatureTest, rsaCodecRoundTripAndRsaPssSigning) {
  EvpPkeyPtr rsaKey = generateRsaKey();
  ASSERT_NE(rsaKey.get(), nullptr);
  auto privateKey = std::make_shared<OpenSslPrivateKey>(std::move(rsaKey));

  expectRoundTripWithKeyCodec(*privateKey);

  auto pub = privateKey->getPubKey();
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(pub);
  ASSERT_NE(openSslPub, nullptr);

  expectSignatureRoundTrip(
      "RSA-PSS-SHA256",
      privateKey,
      openSslPub,
      {
          {0x01, 0x02, 0x03, 0x04, 0x05},
          {0x10, 0x11, 0x12, 0x13, 0x14, 0x15},
      });
}

TEST(OpenSslKeysSignatureTest, rsaCodecRoundTripAndRsaPkcs1Signing) {
  EvpPkeyPtr rsaKey = generateRsaKey();
  ASSERT_NE(rsaKey.get(), nullptr);
  auto privateKey = std::make_shared<OpenSslPrivateKey>(std::move(rsaKey));

  expectRoundTripWithKeyCodec(*privateKey);

  auto pub = privateKey->getPubKey();
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(pub);
  ASSERT_NE(openSslPub, nullptr);

  expectSignatureRoundTrip(
      "RSA-PKCS1-SHA256",
      privateKey,
      openSslPub,
      {
          {0x81, 0x82, 0x83, 0x84, 0x85},
          {0x91, 0x92, 0x93, 0x94, 0x95, 0x96},
      });
}

TEST(OpenSslKeysSignatureTest, ecdsaCodecRoundTripAndEcdsaSigning) {
  EvpPkeyPtr ecKey = generateEcP256Key();
  ASSERT_NE(ecKey.get(), nullptr);
  auto privateKey = std::make_shared<OpenSslPrivateKey>(std::move(ecKey));

  expectRoundTripWithKeyCodec(*privateKey);

  auto pub = privateKey->getPubKey();
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(pub);
  ASSERT_NE(openSslPub, nullptr);

  expectSignatureRoundTrip(
      "ECDSA-P256-SHA256",
      privateKey,
      openSslPub,
      {
          {0x21, 0x22, 0x23, 0x24, 0x25},
          {0x31, 0x32, 0x33, 0x34, 0x35, 0x36},
      });
}

TEST(OpenSslKeysSignatureTest, ecdsaP384CodecRoundTripAndEcdsaSigning) {
  EvpPkeyPtr ecKey = generateEcP384Key();
  ASSERT_NE(ecKey.get(), nullptr);
  auto privateKey = std::make_shared<OpenSslPrivateKey>(std::move(ecKey));

  expectRoundTripWithKeyCodec(*privateKey);

  auto pub = privateKey->getPubKey();
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(pub);
  ASSERT_NE(openSslPub, nullptr);

  expectSignatureRoundTrip(
      "ECDSA-P384-SHA384",
      privateKey,
      openSslPub,
      {
          {0x61, 0x62, 0x63, 0x64, 0x65},
          {0x71, 0x72, 0x73, 0x74, 0x75, 0x76},
      });
}

TEST(OpenSslKeysSignatureTest, ed25519CodecRoundTripAndSigning) {
  EvpPkeyPtr edKey = generateEd25519Key();
  ASSERT_NE(edKey.get(), nullptr);
  auto privateKey = std::make_shared<OpenSslPrivateKey>(std::move(edKey));

  expectRoundTripWithKeyCodec(*privateKey);

  auto pub = privateKey->getPubKey();
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(pub);
  ASSERT_NE(openSslPub, nullptr);

  expectSignatureRoundTrip(
      "ED25519",
      privateKey,
      openSslPub,
      {
          {0x41, 0x42, 0x43, 0x44, 0x45},
          {0x51, 0x52, 0x53, 0x54, 0x55, 0x56},
      });
}

TEST(OpenSslKeysSignatureTest, keyCodecRejectsEmptyBuffers) {
  OpenSslKeyCodec codec;
  std::vector<uint8_t> empty;

  try {
    static_cast<void>(codec.parsePrivateKey(
        ByteSpan(empty.data(), empty.size()),
        KeyFormat::kPkcs8Der,
        std::nullopt));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kParseError);
  }

  try {
    static_cast<void>(codec.parsePublicKey(
        ByteSpan(empty.data(), empty.size()),
        KeyFormat::kSubjectPublicKeyInfoDer));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kParseError);
  }
}

}  // namespace
}  // namespace lumesof::crypto::openssl
