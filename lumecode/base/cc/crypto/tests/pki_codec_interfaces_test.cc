#include "lumecode/base/cc/crypto/interfaces/codec/certificate_codec.h"
#include "lumecode/base/cc/crypto/interfaces/codec/key_codec.h"

#include <algorithm>
#include <array>
#include <cstdint>
#include <memory>
#include <optional>
#include <string>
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
        .message = "no hasher in this fake",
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
    return "FAKE-RSA";
  }
  [[nodiscard]] KeyAlgorithm keyAlgorithm() const noexcept override {
    return KeyAlgorithm::kRsa;
  }
  [[nodiscard]] std::size_t getKeySize() const noexcept override {
    return 256;
  }
  [[nodiscard]] std::size_t subjectPublicKeyInfoSize(KeyFormat) const override {
    return 3;
  }
  void exportSubjectPublicKeyInfo(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 3> kSpki = {0x01, 0x02, 0x03};
    if (out.size() < kSpki.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "SPKI buffer too small",
          .requiredOutputSize = kSpki.size(),
      });
    }
    std::copy(kSpki.begin(), kSpki.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kSpki.size();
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
    return 4;
  }
  void exportPkcs8(
      KeyFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 4> kPkcs8 = {0xAA, 0xBB, 0xCC, 0xDD};
    if (out.size() < kPkcs8.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "PKCS8 buffer too small",
          .requiredOutputSize = kPkcs8.size(),
      });
    }
    std::copy(kPkcs8.begin(), kPkcs8.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kPkcs8.size();
    }
  }

 private:
  std::shared_ptr<IPublicKey> pubKey_;
};

class FakeCertificate final : public ICertificate {
 public:
  FakeCertificate(
      std::string subject,
      std::string issuer,
      std::string serial,
      bool isCa,
      std::shared_ptr<IPublicKey> pubKey,
      std::vector<std::string> dnsSans = {},
      std::vector<std::string> uriSans = {},
      std::vector<std::string> ipSans = {})
      : subject_(std::move(subject)),
        issuer_(std::move(issuer)),
        serial_(std::move(serial)),
        isCa_(isCa),
        pubKey_(std::move(pubKey)),
        dnsSans_(std::move(dnsSans)),
        uriSans_(std::move(uriSans)),
        ipSans_(std::move(ipSans)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }
  [[nodiscard]] std::string_view subjectName() const noexcept override {
    return subject_;
  }
  [[nodiscard]] std::string_view issuerName() const noexcept override {
    return issuer_;
  }
  [[nodiscard]] std::string_view serialNumber() const noexcept override {
    return serial_;
  }
  [[nodiscard]] std::size_t version() const noexcept override {
    return 3;
  }
  [[nodiscard]] const std::vector<std::string>& dnsSans() const noexcept override {
    return dnsSans_;
  }
  [[nodiscard]] const std::vector<std::string>& uriSans() const noexcept override {
    return uriSans_;
  }
  [[nodiscard]] const std::vector<std::string>& ipSans() const noexcept override {
    return ipSans_;
  }
  [[nodiscard]] std::shared_ptr<IPublicKey> publicKey() const override {
    return pubKey_;
  }
  [[nodiscard]] std::size_t encodedSize(CertificateFormat) const override {
    return 4;
  }
  void exportEncoded(
      CertificateFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 4> kEncoded = {'C', 'E', 'R', 'T'};
    if (out.size() < kEncoded.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "certificate output too small",
          .requiredOutputSize = kEncoded.size(),
      });
    }
    std::copy(kEncoded.begin(), kEncoded.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kEncoded.size();
    }
  }
  void fingerprint(
      std::shared_ptr<IHashScheme> hashScheme,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    const std::size_t size = hashScheme->digestSize();
    if (out.size() < size) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "fingerprint output too small",
          .requiredOutputSize = size,
      });
    }
    std::fill(out.begin(), out.begin() + size, static_cast<uint8_t>(0x5A));
    if (bytesWritten != nullptr) {
      *bytesWritten = size;
    }
  }
  [[nodiscard]] bool isCa() const override {
    return isCa_;
  }

 private:
  std::string subject_;
  std::string issuer_;
  std::string serial_;
  bool isCa_;
  std::shared_ptr<IPublicKey> pubKey_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

class FakeCertificateChain final : public ICertificateChain {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-chain";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }
  [[nodiscard]] std::size_t size() const noexcept override {
    return certs_.size();
  }
  [[nodiscard]] std::shared_ptr<ICertificate> certificateAt(
      std::size_t index) const override {
    if (index >= certs_.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "index out of range",
      });
    }
    return certs_[index];
  }
  void append(std::shared_ptr<ICertificate> cert) override {
    if (cert == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "certificate is null",
      });
    }
    certs_.push_back(std::move(cert));
  }

 private:
  std::vector<std::shared_ptr<ICertificate>> certs_;
};

class FakeCertificateStore final : public ICertificateStore {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-store";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }
  void addTrustedRoot(std::shared_ptr<ICertificate> cert) override {
    trustedRoots_.push_back(std::move(cert));
  }
  void addIntermediate(std::shared_ptr<ICertificate> cert) override {
    intermediates_.push_back(std::move(cert));
  }
  [[nodiscard]] std::size_t trustedRootCount() const noexcept {
    return trustedRoots_.size();
  }
  [[nodiscard]] std::size_t intermediateCount() const noexcept {
    return intermediates_.size();
  }

 private:
  std::vector<std::shared_ptr<ICertificate>> trustedRoots_;
  std::vector<std::shared_ptr<ICertificate>> intermediates_;
};

class FakeCertificatePathValidator final : public ICertificatePathValidator {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-path-validator";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }
  [[nodiscard]] CertificateValidationResult validate(
      std::shared_ptr<ICertificate> leaf,
      std::shared_ptr<ICertificateChain>,
      std::shared_ptr<ICertificateStore>,
      const CertificateValidationParams& params) const override {
    if (leaf == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "leaf is null",
      });
    }
    if (params.expectedSubjectName.has_value() &&
        leaf->subjectName() != params.expectedSubjectName.value()) {
      return CertificateValidationResult{
          .isValid = false,
          .failureCode = CryptoErrorCode::kNameMismatch,
          .failureMessage = "subject mismatch",
      };
    }
    return CertificateValidationResult{
        .isValid = true,
        .failureCode = CryptoErrorCode::kNone,
        .failureMessage = "",
    };
  }
};

class FakeCertificateRequest final : public ICertificateRequest {
 public:
  FakeCertificateRequest(
      std::string subject,
      std::shared_ptr<IPublicKey> pubKey,
      std::vector<std::string> dnsSans = {},
      std::vector<std::string> uriSans = {},
      std::vector<std::string> ipSans = {})
      : subject_(std::move(subject)),
        pubKey_(std::move(pubKey)),
        dnsSans_(std::move(dnsSans)),
        uriSans_(std::move(uriSans)),
        ipSans_(std::move(ipSans)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-request";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "PKCS10";
  }
  [[nodiscard]] std::string_view subjectName() const noexcept override {
    return subject_;
  }
  [[nodiscard]] const std::vector<std::string>& dnsSans() const noexcept override {
    return dnsSans_;
  }
  [[nodiscard]] const std::vector<std::string>& uriSans() const noexcept override {
    return uriSans_;
  }
  [[nodiscard]] const std::vector<std::string>& ipSans() const noexcept override {
    return ipSans_;
  }
  [[nodiscard]] std::shared_ptr<IPublicKey> publicKey() const override {
    return pubKey_;
  }
  [[nodiscard]] std::size_t encodedSize(CertificateRequestFormat) const override {
    return 3;
  }
  void exportEncoded(
      CertificateRequestFormat,
      MutableByteSpan out,
      std::size_t* bytesWritten) const override {
    static constexpr std::array<uint8_t, 3> kEncoded = {'R', 'E', 'Q'};
    if (out.size() < kEncoded.size()) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kBufferTooSmall,
          .message = "csr output too small",
          .requiredOutputSize = kEncoded.size(),
      });
    }
    std::copy(kEncoded.begin(), kEncoded.end(), out.begin());
    if (bytesWritten != nullptr) {
      *bytesWritten = kEncoded.size();
    }
  }

 private:
  std::string subject_;
  std::shared_ptr<IPublicKey> pubKey_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

class FakeCertificateRequestBuilder final : public ICertificateRequestBuilder {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-request-builder";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "PKCS10";
  }
  void setSubjectName(std::string subjectName) override {
    subjectName_ = std::move(subjectName);
  }
  void addDnsSan(std::string dnsName) override {
    dnsSans_.push_back(std::move(dnsName));
  }
  void addUriSan(std::string uri) override {
    uriSans_.push_back(std::move(uri));
  }
  void addIpSan(std::string ipAddress) override {
    ipSans_.push_back(std::move(ipAddress));
  }
  [[nodiscard]] std::shared_ptr<ICertificateRequest> build(
      std::shared_ptr<IPublicKey> publicKey,
      std::shared_ptr<IPrivateKey>,
      std::shared_ptr<ISignatureScheme>) const override {
    if (subjectName_.empty() || publicKey == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "missing subject or public key",
      });
    }
    return std::make_shared<FakeCertificateRequest>(
        subjectName_,
        std::move(publicKey),
        dnsSans_,
        uriSans_,
        ipSans_);
  }

 private:
  std::string subjectName_;
  std::vector<std::string> dnsSans_;
  std::vector<std::string> uriSans_;
  std::vector<std::string> ipSans_;
};

class FakeCertificateIssuer final : public ICertificateIssuer {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-issuer";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }
  [[nodiscard]] std::shared_ptr<ICertificate> issueCertificate(
      std::shared_ptr<ICertificateRequest> csr,
      std::shared_ptr<ICertificate> issuerCert,
      std::shared_ptr<IPrivateKey>,
      std::shared_ptr<ISignatureScheme>,
      const CertificateIssueParams& params) const override {
    if (csr == nullptr || issuerCert == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "missing inputs",
      });
    }
    return std::make_shared<FakeCertificate>(
        std::string(csr->subjectName()),
        std::string(issuerCert->subjectName()),
        params.serialNumber,
        params.isCa,
        csr->publicKey(),
        params.dnsSans,
        params.uriSans,
        params.ipSans);
  }
};

class FakeCertificateCodec final : public ICertificateCodec {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "certificate-codec";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "X509";
  }

  [[nodiscard]] std::shared_ptr<ICertificate> parseCertificate(
      ByteSpan encoded,
      CertificateFormat) const override {
    if (encoded.empty() || encoded[0] != 'C') {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kParseError,
          .message = "invalid certificate payload",
      });
    }
    return std::make_shared<FakeCertificate>(
        "CN=Leaf",
        "CN=Root",
        "42",
        false,
        std::make_shared<FakePublicKey>());
  }

  [[nodiscard]] std::shared_ptr<ICertificateChain> parseCertificateChain(
      ByteSpan encoded,
      CertificateFormat) const override {
    if (encoded.empty() || encoded[0] != 'H') {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kParseError,
          .message = "invalid certificate chain payload",
      });
    }
    auto chain = std::make_shared<FakeCertificateChain>();
    chain->append(std::make_shared<FakeCertificate>(
        "CN=Leaf",
        "CN=Root",
        "100",
        false,
        std::make_shared<FakePublicKey>()));
    chain->append(std::make_shared<FakeCertificate>(
        "CN=Root",
        "CN=Root",
        "1",
        true,
        std::make_shared<FakePublicKey>()));
    return chain;
  }

  [[nodiscard]] std::shared_ptr<ICertificateRequest> parseCertificateRequest(
      ByteSpan encoded,
      CertificateRequestFormat) const override {
    if (encoded.empty() || encoded[0] != 'R') {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kParseError,
          .message = "invalid certificate request payload",
      });
    }
    return std::make_shared<FakeCertificateRequest>(
        "CN=Request",
        std::make_shared<FakePublicKey>());
  }
};

class FakeKeyCodec final : public IKeyCodec {
 public:
  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "key-codec";
  }
  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake";
  }
  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return "KEY-CODEC";
  }
  [[nodiscard]] std::shared_ptr<IPrivateKey> parsePrivateKey(
      ByteSpan encoded,
      KeyFormat,
      std::optional<ByteSpan>) const override {
    if (encoded.empty() || encoded[0] != 'P') {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kParseError,
          .message = "invalid private key payload",
      });
    }
    return std::make_shared<FakePrivateKey>(std::make_shared<FakePublicKey>());
  }
  [[nodiscard]] std::shared_ptr<IPublicKey> parsePublicKey(
      ByteSpan encoded,
      KeyFormat) const override {
    if (encoded.empty() || encoded[0] != 'U') {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kParseError,
          .message = "invalid public key payload",
      });
    }
    return std::make_shared<FakePublicKey>();
  }
};

TEST(PkiCodecInterfacesTest, certificateHelpersAndValidationFlow) {
  auto pub = std::make_shared<FakePublicKey>();
  auto leaf = std::make_shared<FakeCertificate>("CN=Leaf", "CN=Root", "10", false, pub);
  auto root = std::make_shared<FakeCertificate>("CN=Root", "CN=Root", "1", true, pub);

  const std::vector<uint8_t> encoded = leaf->exportEncodedBytes(CertificateFormat::kPem);
  EXPECT_EQ(encoded, (std::vector<uint8_t>{'C', 'E', 'R', 'T'}));

  auto hash = std::make_shared<FakeHashScheme>();
  const std::vector<uint8_t> fingerprint = leaf->fingerprintBytes(hash);
  ASSERT_EQ(fingerprint.size(), hash->digestSize());
  EXPECT_TRUE(std::all_of(fingerprint.begin(), fingerprint.end(), [](uint8_t b) {
    return b == 0x5A;
  }));
  EXPECT_FALSE(leaf->isCa());
  EXPECT_TRUE(root->isCa());

  auto chain = std::make_shared<FakeCertificateChain>();
  chain->append(leaf);
  chain->append(root);
  ASSERT_EQ(chain->size(), 2);
  EXPECT_EQ(chain->certificateAt(1)->subjectName(), "CN=Root");

  auto store = std::make_shared<FakeCertificateStore>();
  store->addIntermediate(leaf);
  store->addTrustedRoot(root);
  EXPECT_EQ(store->intermediateCount(), 1);
  EXPECT_EQ(store->trustedRootCount(), 1);

  FakeCertificatePathValidator validator;
  auto valid = validator.validate(leaf, chain, store, CertificateValidationParams{});
  EXPECT_TRUE(valid.isValid);

  CertificateValidationParams mismatchParams;
  mismatchParams.expectedSubjectName = "CN=Other";
  auto mismatch = validator.validate(leaf, chain, store, mismatchParams);
  EXPECT_FALSE(mismatch.isValid);
  EXPECT_EQ(mismatch.failureCode, CryptoErrorCode::kNameMismatch);
}

TEST(PkiCodecInterfacesTest, requestBuilderAndIssuerFlow) {
  auto pub = std::make_shared<FakePublicKey>();
  auto priv = std::make_shared<FakePrivateKey>(pub);
  auto issuerCert = std::make_shared<FakeCertificate>("CN=Root", "CN=Root", "1", true, pub);

  FakeCertificateRequestBuilder builder;
  builder.setSubjectName("CN=Request");
  builder.addDnsSan("req.example.com");
  builder.addUriSan("spiffe://req");
  builder.addIpSan("10.0.0.1");
  auto csr = builder.build(pub, priv, nullptr);
  EXPECT_EQ(csr->subjectName(), "CN=Request");
  ASSERT_EQ(csr->dnsSans().size(), 1U);
  EXPECT_EQ(csr->dnsSans()[0], "req.example.com");
  ASSERT_EQ(csr->uriSans().size(), 1U);
  EXPECT_EQ(csr->uriSans()[0], "spiffe://req");
  ASSERT_EQ(csr->ipSans().size(), 1U);
  EXPECT_EQ(csr->ipSans()[0], "10.0.0.1");

  const std::vector<uint8_t> csrEncoded = csr->exportEncodedBytes(CertificateRequestFormat::kPem);
  EXPECT_EQ(csrEncoded, (std::vector<uint8_t>{'R', 'E', 'Q'}));

  FakeCertificateIssuer issuer;
  CertificateIssueParams params;
  params.serialNumber = "55";
  params.isCa = false;
  params.dnsSans = {"issued.example.com"};
  params.uriSans = {"spiffe://issued"};
  params.ipSans = {"10.1.2.3"};
  auto issued = issuer.issueCertificate(csr, issuerCert, priv, nullptr, params);
  EXPECT_EQ(issued->subjectName(), "CN=Request");
  EXPECT_EQ(issued->issuerName(), "CN=Root");
  EXPECT_EQ(issued->serialNumber(), "55");
  ASSERT_EQ(issued->dnsSans().size(), 1U);
  EXPECT_EQ(issued->dnsSans()[0], "issued.example.com");
  ASSERT_EQ(issued->uriSans().size(), 1U);
  EXPECT_EQ(issued->uriSans()[0], "spiffe://issued");
  ASSERT_EQ(issued->ipSans().size(), 1U);
  EXPECT_EQ(issued->ipSans()[0], "10.1.2.3");
}

TEST(PkiCodecInterfacesTest, certificateAndKeyCodecsParseAndRejectInvalidInputs) {
  FakeCertificateCodec certCodec;
  FakeKeyCodec keyCodec;

  auto cert = certCodec.parseCertificate(
      ByteSpan(reinterpret_cast<const uint8_t*>("CERT"), 4),
      CertificateFormat::kPem);
  EXPECT_EQ(cert->subjectName(), "CN=Leaf");

  auto chain = certCodec.parseCertificateChain(
      ByteSpan(reinterpret_cast<const uint8_t*>("HDR"), 3),
      CertificateFormat::kPem);
  EXPECT_EQ(chain->size(), 2);

  auto req = certCodec.parseCertificateRequest(
      ByteSpan(reinterpret_cast<const uint8_t*>("REQ"), 3),
      CertificateRequestFormat::kPem);
  EXPECT_EQ(req->subjectName(), "CN=Request");

  auto priv = keyCodec.parsePrivateKey(
      ByteSpan(reinterpret_cast<const uint8_t*>("PK"), 2),
      KeyFormat::kPkcs8Pem,
      std::nullopt);
  EXPECT_EQ(priv->keyAlgorithm(), KeyAlgorithm::kRsa);

  auto pub = keyCodec.parsePublicKey(
      ByteSpan(reinterpret_cast<const uint8_t*>("UK"), 2),
      KeyFormat::kSubjectPublicKeyInfoPem);
  EXPECT_EQ(pub->schemeName(), "FAKE-RSA");

  EXPECT_THROW(
      static_cast<void>(certCodec.parseCertificate(ByteSpan(), CertificateFormat::kPem)),
      CryptoException);
  EXPECT_THROW(
      static_cast<void>(keyCodec.parsePrivateKey(
          ByteSpan(),
          KeyFormat::kPkcs8Pem,
          std::nullopt)),
      CryptoException);
}

}  // namespace
}  // namespace lumesof::crypto
