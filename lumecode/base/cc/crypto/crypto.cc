#include "lumecode/base/cc/crypto/crypto.h"

#include <algorithm>
#include <cstdlib>
#include <memory>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/provider_bootstrap.h"
#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"

namespace lumesof::crypto {
namespace {

constexpr std::string_view kSha256 = "SHA-256";
constexpr std::string_view kSha224 = "SHA-224";
constexpr std::string_view kSha384 = "SHA-384";
constexpr std::string_view kSha512 = "SHA-512";
constexpr std::string_view kRsaPssSha256 = "RSA-PSS-SHA256";
constexpr std::string_view kRsaPkcs1Sha256 = "RSA-PKCS1-SHA256";
constexpr std::string_view kEcdsaP256Sha256 = "ECDSA-P256-SHA256";
constexpr std::string_view kEcdsaP384Sha384 = "ECDSA-P384-SHA384";
constexpr std::string_view kRsa2048 = "RSA-2048";
constexpr std::string_view kRsa3072 = "RSA-3072";
constexpr std::string_view kEcdsaP256 = "ECDSA-P256";
constexpr std::string_view kEcdsaP384 = "ECDSA-P384";
constexpr std::string_view kEd25519 = "ED25519";
constexpr std::string_view kAes128Gcm = "AES-128-GCM";
constexpr std::string_view kAes256Gcm = "AES-256-GCM";

folly::Singleton<Crypto> kCryptoSingleton;

[[noreturn]] void throwInvalidArgument(std::string_view message) {
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kInvalidArgument,
      .message = std::string(message),
  });
}

std::shared_ptr<ICertificate> parsePemCertificateOrThrow(
    std::shared_ptr<ICertificateCodec> codec,
    std::string_view pemBytes) {
  if (pemBytes.empty()) {
    throwInvalidArgument("validateCertificateChainPem received empty PEM payload");
  }
  return codec->parseCertificate(
      ByteSpan(
          reinterpret_cast<const uint8_t*>(pemBytes.data()),
          pemBytes.size()),
      CertificateFormat::kPem);
}

bool containsSan(
    const std::vector<std::string>& sans,
    std::string_view expected) {
  return std::any_of(
      sans.begin(),
      sans.end(),
      [&](const std::string& value) { return value == expected; });
}

}  // namespace

Crypto::Crypto() {
  std::unique_ptr<ICryptoProvider> bootstrapProvider =
      takeBootstrapCryptoProvider();
  if (bootstrapProvider == nullptr) {
    provider_ = std::make_shared<openssl::OpenSslProvider>();
    return;
  }

  provider_ = std::shared_ptr<ICryptoProvider>(std::move(bootstrapProvider));
}

void Crypto::initCrypto(std::unique_ptr<ICryptoProvider> provider) {
  _instance()._initCrypto(std::move(provider));
}

std::shared_ptr<ICryptoProvider> Crypto::provider() {
  return _instance()._providerSnapshot();
}

std::shared_ptr<IHashScheme> Crypto::hashScheme(std::string_view scheme) {
  return provider()->getHashScheme(scheme);
}

std::unique_ptr<IHasher> Crypto::createHasher(std::string_view scheme) {
  return hashScheme(scheme)->createHasher();
}

std::unique_ptr<IHasher> Crypto::sha256Hasher() {
  return createHasher(kSha256);
}

std::unique_ptr<IHasher> Crypto::sha224Hasher() {
  return createHasher(kSha224);
}

std::unique_ptr<IHasher> Crypto::sha384Hasher() {
  return createHasher(kSha384);
}

std::unique_ptr<IHasher> Crypto::sha512Hasher() {
  return createHasher(kSha512);
}

std::unique_ptr<IHasher> Crypto::createSha224Hasher() {
  return sha224Hasher();
}

std::unique_ptr<IHasher> Crypto::createSha256Hasher() {
  return sha256Hasher();
}

std::unique_ptr<IHasher> Crypto::createSha384Hasher() {
  return sha384Hasher();
}

std::unique_ptr<IHasher> Crypto::createSha512Hasher() {
  return sha512Hasher();
}

std::shared_ptr<IResumableHashScheme> Crypto::resumableHashScheme(
    std::string_view scheme) {
  return provider()->getResumableHashScheme(scheme);
}

std::unique_ptr<IResumableHasher> Crypto::sha256ResumableHasher() {
  return resumableHashScheme(kSha256)->createHasher();
}

std::shared_ptr<ISignatureScheme> Crypto::signatureScheme(
    std::string_view scheme) {
  return provider()->getSignatureScheme(scheme);
}

std::shared_ptr<IPrivateKey> Crypto::generatePrivateKey(
    std::string_view scheme) {
  return provider()->generatePrivateKey(scheme);
}

std::shared_ptr<IPrivateKey> Crypto::rsa2048PrivateKey() {
  return generatePrivateKey(kRsa2048);
}

std::shared_ptr<IPrivateKey> Crypto::rsa3072PrivateKey() {
  return generatePrivateKey(kRsa3072);
}

std::shared_ptr<IPrivateKey> Crypto::ecdsaP256PrivateKey() {
  return generatePrivateKey(kEcdsaP256);
}

std::shared_ptr<IPrivateKey> Crypto::ecdsaP384PrivateKey() {
  return generatePrivateKey(kEcdsaP384);
}

std::shared_ptr<IPrivateKey> Crypto::ed25519PrivateKey() {
  return generatePrivateKey(kEd25519);
}

std::unique_ptr<ISigner> Crypto::createSigner(
    std::string_view scheme, const std::shared_ptr<IPrivateKey>& privateKey) {
  if (privateKey == nullptr) {
    throwInvalidArgument("createSigner requires non-null privateKey");
  }
  return signatureScheme(scheme)->createSigner(privateKey);
}

std::unique_ptr<IVerifier> Crypto::createVerifier(
    std::string_view scheme, const std::shared_ptr<IPublicKey>& publicKey) {
  if (publicKey == nullptr) {
    throwInvalidArgument("createVerifier requires non-null publicKey");
  }
  return signatureScheme(scheme)->createVerifier(publicKey);
}

std::shared_ptr<ISignatureScheme> Crypto::ecdsaP256Sha256SignatureScheme() {
  return signatureScheme(kEcdsaP256Sha256);
}

std::shared_ptr<ISignatureScheme> Crypto::ecdsaP384Sha384SignatureScheme() {
  return signatureScheme(kEcdsaP384Sha384);
}

std::shared_ptr<ISignatureScheme> Crypto::rsaPssSha256SignatureScheme() {
  return signatureScheme(kRsaPssSha256);
}

std::shared_ptr<ISignatureScheme> Crypto::rsaPkcs1Sha256SignatureScheme() {
  return signatureScheme(kRsaPkcs1Sha256);
}

std::shared_ptr<IAeadScheme> Crypto::aeadScheme(std::string_view scheme) {
  return provider()->getAeadScheme(scheme);
}

void Crypto::fillRandomBytes(MutableByteSpan out) {
  provider()->fillRandomBytes(out);
}

CryptoBytes Crypto::randomBytes(std::size_t size) {
  CryptoBytes output(size);
  if (size == 0) {
    return output;
  }
  fillRandomBytes(output.mutableByteSpan());
  return output;
}

std::shared_ptr<ISymmetricKey> Crypto::createSymmetricKey(
    CryptoBytes keyBytes, std::string_view scheme) {
  return provider()->createSymmetricKey(std::move(keyBytes), scheme);
}

std::shared_ptr<ISymmetricKey> Crypto::generateSymmetricKey(
    std::string_view scheme) {
  return provider()->generateSymmetricKey(scheme);
}

std::unique_ptr<IAeadCipher> Crypto::createAeadCipher(
    std::string_view scheme, const std::shared_ptr<ISymmetricKey>& key) {
  if (key == nullptr) {
    throwInvalidArgument("createAeadCipher requires non-null key");
  }
  return aeadScheme(scheme)->createCipher(key);
}

std::shared_ptr<IAeadScheme> Crypto::aes128GcmAeadScheme() {
  return aeadScheme(kAes128Gcm);
}

std::shared_ptr<IAeadScheme> Crypto::aes256GcmAeadScheme() {
  return aeadScheme(kAes256Gcm);
}

std::shared_ptr<ISymmetricKey> Crypto::aes128GcmKey() {
  return generateSymmetricKey(kAes128Gcm);
}

std::shared_ptr<ISymmetricKey> Crypto::aes256GcmKey() {
  return generateSymmetricKey(kAes256Gcm);
}

std::unique_ptr<IAeadCipher> Crypto::aes128GcmCipher(
    const std::shared_ptr<ISymmetricKey>& key) {
  return createAeadCipher(kAes128Gcm, key);
}

std::unique_ptr<IAeadCipher> Crypto::aes256GcmCipher(
    const std::shared_ptr<ISymmetricKey>& key) {
  return createAeadCipher(kAes256Gcm, key);
}

std::shared_ptr<IKeyCodec> Crypto::keyCodec() {
  return provider()->getKeyCodec();
}

std::shared_ptr<ICertificateCodec> Crypto::certificateCodec() {
  return provider()->getCertificateCodec();
}

std::shared_ptr<ICertificateStore> Crypto::certificateStore() {
  return provider()->createCertificateStore();
}

std::shared_ptr<ICertificateChain> Crypto::certificateChain() {
  return provider()->createCertificateChain();
}

std::shared_ptr<ICertificatePathValidator> Crypto::certificatePathValidator() {
  return provider()->createCertificatePathValidator();
}

std::shared_ptr<ICertificateIssuer> Crypto::certificateIssuer() {
  return provider()->createCertificateIssuer();
}

std::shared_ptr<ICertificateRequestBuilder> Crypto::certificateRequestBuilder() {
  return provider()->createCertificateRequestBuilder();
}

CertificateValidationResult Crypto::validateCertificateChain(
    const std::shared_ptr<ICertificate>& leaf,
    const std::vector<std::shared_ptr<ICertificate>>& presentedChain,
    const std::vector<std::shared_ptr<ICertificate>>& trustedRoots,
    const CertificateValidationParams& params) {
  if (leaf == nullptr) {
    throwInvalidArgument("validateCertificateChain requires non-null leaf");
  }
  if (trustedRoots.empty()) {
    throwInvalidArgument(
        "validateCertificateChain requires at least one trusted root");
  }

  const auto chain = certificateChain();
  for (const auto& cert : presentedChain) {
    if (cert == nullptr) {
      throwInvalidArgument(
          "validateCertificateChain presentedChain contains null certificate");
    }
    chain->append(cert);
  }

  const auto store = certificateStore();
  for (const auto& root : trustedRoots) {
    if (root == nullptr) {
      throwInvalidArgument(
          "validateCertificateChain trustedRoots contains null certificate");
    }
    store->addTrustedRoot(root);
  }

  return certificatePathValidator()->validate(leaf, chain, store, params);
}

CertificateValidationResult Crypto::validateCertificateChainPem(
    std::string_view leafPem,
    const std::vector<std::string_view>& presentedChainPem,
    const std::vector<std::string_view>& trustedRootsPem,
    const CertificateValidationParams& params) {
  const auto codec = certificateCodec();
  const auto leaf = parsePemCertificateOrThrow(codec, leafPem);

  std::vector<std::shared_ptr<ICertificate>> presentedChain;
  presentedChain.reserve(presentedChainPem.size());
  for (const std::string_view encoded : presentedChainPem) {
    presentedChain.push_back(parsePemCertificateOrThrow(codec, encoded));
  }

  std::vector<std::shared_ptr<ICertificate>> trustedRoots;
  trustedRoots.reserve(trustedRootsPem.size());
  for (const std::string_view encoded : trustedRootsPem) {
    trustedRoots.push_back(parsePemCertificateOrThrow(codec, encoded));
  }

  return validateCertificateChain(leaf, presentedChain, trustedRoots, params);
}

bool Crypto::hasUriSan(
    const std::shared_ptr<ICertificate>& cert, std::string_view uriSan) {
  if (cert == nullptr) {
    throwInvalidArgument("hasUriSan(cert, ...) requires non-null cert");
  }
  if (uriSan.empty()) {
    throwInvalidArgument("hasUriSan(cert, ...) requires non-empty uriSan");
  }
  return containsSan(cert->uriSans(), uriSan);
}

bool Crypto::hasUriSan(
    const std::shared_ptr<ICertificateRequest>& csr,
    std::string_view uriSan) {
  if (csr == nullptr) {
    throwInvalidArgument("hasUriSan(csr, ...) requires non-null csr");
  }
  if (uriSan.empty()) {
    throwInvalidArgument("hasUriSan(csr, ...) requires non-empty uriSan");
  }
  return containsSan(csr->uriSans(), uriSan);
}

CertificateValidationParams Crypto::validationProfileParams(
    ValidationProfile profile,
    std::string_view expectedIdentity,
    std::optional<std::int64_t> validationTimeUnixSeconds) {
  if (expectedIdentity.empty()) {
    throwInvalidArgument("validationProfileParams requires non-empty identity");
  }

  CertificateValidationParams params;
  switch (profile) {
    case ValidationProfile::kServerTls:
      params.expectedDnsName = std::string(expectedIdentity);
      break;
    case ValidationProfile::kClientTls:
      params.expectedSubjectName = std::string(expectedIdentity);
      break;
    case ValidationProfile::kSpiffe:
      params.expectedUri = std::string(expectedIdentity);
      break;
  }
  params.validationTimeUnixSeconds = validationTimeUnixSeconds;
  return params;
}

CertificateValidationResult Crypto::validateServerCertificateChain(
    const std::shared_ptr<ICertificate>& leaf,
    const std::vector<std::shared_ptr<ICertificate>>& presentedChain,
    const std::vector<std::shared_ptr<ICertificate>>& trustedRoots,
    std::string_view expectedDnsName,
    std::optional<std::int64_t> validationTimeUnixSeconds) {
  const CertificateValidationParams params = validationProfileParams(
      ValidationProfile::kServerTls,
      expectedDnsName,
      validationTimeUnixSeconds);
  return validateCertificateChain(leaf, presentedChain, trustedRoots, params);
}

Crypto& Crypto::_instance() {
  static const bool kSingletonRegistrationComplete = []() {
    folly::SingletonVault::singleton()->registrationComplete();
    return true;
  }();
  static_cast<void>(kSingletonRegistrationComplete);

  auto singleton = kCryptoSingleton.try_get();
  if (singleton == nullptr) {
    std::abort();
  }
  return *singleton;
}

std::shared_ptr<ICryptoProvider> Crypto::_providerSnapshot() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return provider_;
}

void Crypto::_initCrypto(std::unique_ptr<ICryptoProvider> provider) {
  if (provider == nullptr) {
    throwInvalidArgument("initCrypto requires non-null provider");
  }

  std::shared_ptr<ICryptoProvider> sharedProvider(std::move(provider));
  {
    std::lock_guard<std::mutex> lock(mutex_);
    provider_ = std::move(sharedProvider);
  }
}

}  // namespace lumesof::crypto
