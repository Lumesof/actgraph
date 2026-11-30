#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_certificate_codec.h"
#include "lumecode/base/cc/crypto/openssl/core/open_ssl_provider.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_chain.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_issuer.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_path_validator.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request_builder.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_store.h"
#include "lumecode/base/cc/crypto/openssl/signature/open_ssl_signature_scheme.h"

#include <openssl/ec.h>
#include <openssl/evp.h>
#include <openssl/obj_mac.h>
#include <openssl/pem.h>
#include <openssl/x509v3.h>

#include <memory>
#include <string>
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

EvpPkeyPtr generateEcP384Key() {
  std::unique_ptr<EVP_PKEY_CTX, decltype(&EVP_PKEY_CTX_free)> ctx(
      EVP_PKEY_CTX_new_id(EVP_PKEY_EC, nullptr), &EVP_PKEY_CTX_free);
  if (ctx == nullptr) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_keygen_init(ctx.get()) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  if (EVP_PKEY_CTX_set_ec_paramgen_curve_nid(ctx.get(), NID_secp384r1) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  EVP_PKEY* key = nullptr;
  if (EVP_PKEY_keygen(ctx.get(), &key) != 1) {
    return makeEvpPkeyPtr(nullptr);
  }
  return makeEvpPkeyPtr(key);
}

std::shared_ptr<OpenSslCertificate> createSelfSignedRoot(
    OpenSslPrivateKey& rootKey, std::string commonName) {
  X509Ptr cert = makeX509Ptr(X509_new());
  if (cert == nullptr) {
    return nullptr;
  }
  X509_set_version(cert.get(), 2L);
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), 1);

  X509_NAME* name = X509_NAME_new();
  if (name == nullptr) {
    return nullptr;
  }
  std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> nameGuard(name, &X509_NAME_free);
  X509_NAME_add_entry_by_txt(
      name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(commonName.c_str()), -1, -1, 0);
  X509_set_subject_name(cert.get(), name);
  X509_set_issuer_name(cert.get(), name);
  X509_set_pubkey(cert.get(), rootKey.nativeKey());

  ASN1_TIME_adj(X509_getm_notBefore(cert.get()), std::time(nullptr), 0, 0);
  ASN1_TIME_adj(X509_getm_notAfter(cert.get()), std::time(nullptr), 3650, 0);

  X509V3_CTX extCtx;
  X509V3_set_ctx(&extCtx, cert.get(), cert.get(), nullptr, nullptr, 0);
  X509_EXTENSION* basic =
      X509V3_EXT_conf_nid(nullptr, &extCtx, NID_basic_constraints, "critical,CA:TRUE,pathlen:2");
  X509_add_ext(cert.get(), basic, -1);
  X509_EXTENSION_free(basic);
  X509_EXTENSION* keyUsage =
      X509V3_EXT_conf_nid(nullptr, &extCtx, NID_key_usage, "critical,keyCertSign,cRLSign");
  X509_add_ext(cert.get(), keyUsage, -1);
  X509_EXTENSION_free(keyUsage);

  if (X509_sign(cert.get(), rootKey.nativeKey(), EVP_sha256()) <= 0) {
    return nullptr;
  }
  return std::make_shared<OpenSslCertificate>(std::move(cert));
}

bool certHasSan(X509* cert, int sanType, std::string_view expected) {
  if (sanType == GEN_IPADD) {
    return X509_check_ip_asc(cert, std::string(expected).c_str(), 0) == 1;
  }
  GENERAL_NAMES* generalNames = static_cast<GENERAL_NAMES*>(
      X509_get_ext_d2i(cert, NID_subject_alt_name, nullptr, nullptr));
  if (generalNames == nullptr) {
    return false;
  }
  std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
      generalNames, &GENERAL_NAMES_free);
  for (int i = 0; i < sk_GENERAL_NAME_num(names.get()); ++i) {
    const GENERAL_NAME* entry = sk_GENERAL_NAME_value(names.get(), i);
    if (entry == nullptr || entry->type != sanType) {
      continue;
    }
    if (sanType == GEN_DNS) {
      const ASN1_IA5STRING* dns = entry->d.dNSName;
      if (dns != nullptr &&
          std::string_view(
              reinterpret_cast<const char*>(ASN1_STRING_get0_data(dns)),
              static_cast<std::size_t>(ASN1_STRING_length(dns))) == expected) {
        return true;
      }
    }
    if (sanType == GEN_URI) {
      const ASN1_IA5STRING* uri = entry->d.uniformResourceIdentifier;
      if (uri != nullptr &&
          std::string_view(
              reinterpret_cast<const char*>(ASN1_STRING_get0_data(uri)),
              static_cast<std::size_t>(ASN1_STRING_length(uri))) == expected) {
        return true;
      }
    }
  }
  return false;
}

bool csrHasDnsSan(X509_REQ* req, std::string_view expectedDns) {
  struct ExtensionsDeleter {
    void operator()(STACK_OF(X509_EXTENSION)* extensions) const {
      if (extensions != nullptr) {
        sk_X509_EXTENSION_pop_free(extensions, X509_EXTENSION_free);
      }
    }
  };
  std::unique_ptr<STACK_OF(X509_EXTENSION), ExtensionsDeleter> extensions(
      X509_REQ_get_extensions(req));
  if (extensions == nullptr) {
    return false;
  }
  for (int i = 0; i < sk_X509_EXTENSION_num(extensions.get()); ++i) {
    X509_EXTENSION* extension = sk_X509_EXTENSION_value(extensions.get(), i);
    if (extension == nullptr ||
        OBJ_obj2nid(X509_EXTENSION_get_object(extension)) !=
            NID_subject_alt_name) {
      continue;
    }
    GENERAL_NAMES* generalNames = static_cast<GENERAL_NAMES*>(
        X509V3_EXT_d2i(extension));
    if (generalNames == nullptr) {
      continue;
    }
    std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
        generalNames, &GENERAL_NAMES_free);
    for (int j = 0; j < sk_GENERAL_NAME_num(names.get()); ++j) {
      const GENERAL_NAME* name = sk_GENERAL_NAME_value(names.get(), j);
      if (name == nullptr || name->type != GEN_DNS) {
        continue;
      }
      const ASN1_IA5STRING* dns = name->d.dNSName;
      if (dns != nullptr &&
          std::string_view(
              reinterpret_cast<const char*>(ASN1_STRING_get0_data(dns)),
              static_cast<std::size_t>(ASN1_STRING_length(dns))) ==
              expectedDns) {
        return true;
      }
    }
  }
  return false;
}

TEST(OpenSslPkiEndToEndTest, issueAndValidateRootIntermediateLeafChain) {
  auto rootKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  auto intermediateKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  auto leafKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  ASSERT_NE(rootKey->nativeKey(), nullptr);
  ASSERT_NE(intermediateKey->nativeKey(), nullptr);
  ASSERT_NE(leafKey->nativeKey(), nullptr);

  auto rootCert = createSelfSignedRoot(*rootKey, "RootCA");
  ASSERT_NE(rootCert, nullptr);

  auto signature = std::make_shared<OpenSslSignatureScheme>("RSA-PSS-SHA256");

  OpenSslCertificateRequestBuilder csrBuilder;
  csrBuilder.setSubjectName("IntermediateCA");
  auto intermediatePub = intermediateKey->getPubKey();
  ASSERT_NE(intermediatePub, nullptr);
  auto intermediateCsr = csrBuilder.build(intermediatePub, intermediateKey, signature);
  ASSERT_NE(intermediateCsr, nullptr);

  OpenSslCertificateIssuer issuer;
  CertificateIssueParams intermediateParams;
  intermediateParams.serialNumber = "2";
  intermediateParams.isCa = true;
  intermediateParams.pathLengthConstraint = 1;
  auto intermediateCert = issuer.issueCertificate(
      intermediateCsr,
      rootCert,
      rootKey,
      signature,
      intermediateParams);
  ASSERT_NE(intermediateCert, nullptr);

  OpenSslCertificateRequestBuilder leafBuilder;
  leafBuilder.setSubjectName("LeafService");
  auto leafPub = leafKey->getPubKey();
  ASSERT_NE(leafPub, nullptr);
  auto leafCsr = leafBuilder.build(leafPub, leafKey, signature);
  ASSERT_NE(leafCsr, nullptr);

  CertificateIssueParams leafParams;
  leafParams.serialNumber = "3";
  leafParams.isCa = false;
  auto leafCert = issuer.issueCertificate(
      leafCsr,
      intermediateCert,
      intermediateKey,
      signature,
      leafParams);
  ASSERT_NE(leafCert, nullptr);

  auto chain = std::make_shared<OpenSslCertificateChain>();
  chain->append(intermediateCert);

  auto trustStore = std::make_shared<OpenSslCertificateStore>();
  trustStore->addTrustedRoot(rootCert);

  OpenSslCertificatePathValidator validator;
  CertificateValidationParams params;
  params.expectedSubjectName = "CN=LeafService";
  auto validation = validator.validate(leafCert, chain, trustStore, params);
  EXPECT_TRUE(validation.isValid);
  EXPECT_EQ(validation.failureCode, CryptoErrorCode::kNone);
}

TEST(OpenSslPkiEndToEndTest, codecParsesExportedCertsAndRequests) {
  auto key = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  ASSERT_NE(key->nativeKey(), nullptr);
  auto cert = createSelfSignedRoot(*key, "CodecRoot");
  ASSERT_NE(cert, nullptr);

  OpenSslCertificateRequestBuilder builder;
  builder.setSubjectName("CodecReq");
  auto pub = key->getPubKey();
  ASSERT_NE(pub, nullptr);
  auto scheme = std::make_shared<OpenSslSignatureScheme>("RSA-PSS-SHA256");
  auto csr = builder.build(pub, key, scheme);
  ASSERT_NE(csr, nullptr);

  auto certPem = cert->exportEncodedBytes(CertificateFormat::kPem);
  auto certDer = cert->exportEncodedBytes(CertificateFormat::kDer);
  auto csrPem = csr->exportEncodedBytes(CertificateRequestFormat::kPem);

  OpenSslCertificateCodec codec;
  auto parsedPem = codec.parseCertificate(
      ByteSpan(certPem.data(), certPem.size()),
      CertificateFormat::kPem);
  ASSERT_NE(parsedPem, nullptr);
  EXPECT_EQ(parsedPem->subjectName(), cert->subjectName());

  auto parsedDer = codec.parseCertificate(
      ByteSpan(certDer.data(), certDer.size()),
      CertificateFormat::kDer);
  ASSERT_NE(parsedDer, nullptr);
  EXPECT_EQ(parsedDer->subjectName(), cert->subjectName());

  auto parsedReq = codec.parseCertificateRequest(
      ByteSpan(csrPem.data(), csrPem.size()),
      CertificateRequestFormat::kPem);
  ASSERT_NE(parsedReq, nullptr);
  EXPECT_EQ(parsedReq->subjectName(), "CN=CodecReq");
}

TEST(OpenSslPkiEndToEndTest, csrBuilderEncodesSubjectAltNameExtensions) {
  auto key = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  ASSERT_NE(key->nativeKey(), nullptr);
  auto pub = key->getPubKey();
  ASSERT_NE(pub, nullptr);

  OpenSslCertificateRequestBuilder builder;
  builder.setSubjectName("SanReq");
  builder.addDnsSan("leaf.example.internal");
  builder.addUriSan("spiffe://cluster/ns/default/sa/leaf");
  builder.addIpSan("10.20.30.40");
  auto scheme = std::make_shared<OpenSslSignatureScheme>("RSA-PSS-SHA256");
  auto csr = builder.build(pub, key, scheme);
  auto openSslCsr = std::dynamic_pointer_cast<OpenSslCertificateRequest>(csr);
  ASSERT_NE(openSslCsr, nullptr);

  EXPECT_TRUE(csrHasDnsSan(openSslCsr->nativeReq(), "leaf.example.internal"));
  ASSERT_EQ(csr->dnsSans().size(), 1U);
  EXPECT_EQ(csr->dnsSans()[0], "leaf.example.internal");
  ASSERT_EQ(csr->uriSans().size(), 1U);
  EXPECT_EQ(csr->uriSans()[0], "spiffe://cluster/ns/default/sa/leaf");
  ASSERT_EQ(csr->ipSans().size(), 1U);
  EXPECT_EQ(csr->ipSans()[0], "10.20.30.40");
}

TEST(OpenSslPkiEndToEndTest, issuerHonorsValidityWindowAndSanExpectations) {
  auto rootKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  auto leafKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  ASSERT_NE(rootKey->nativeKey(), nullptr);
  ASSERT_NE(leafKey->nativeKey(), nullptr);
  auto rootCert = createSelfSignedRoot(*rootKey, "RootCA");
  ASSERT_NE(rootCert, nullptr);

  OpenSslCertificateRequestBuilder builder;
  builder.setSubjectName("LeafWithSan");
  builder.addDnsSan("leaf.example.internal");
  builder.addUriSan("spiffe://cluster/ns/default/sa/leaf");
  builder.addIpSan("10.20.30.40");
  auto leafPub = leafKey->getPubKey();
  ASSERT_NE(leafPub, nullptr);
  auto signature = std::make_shared<OpenSslSignatureScheme>("RSA-PSS-SHA256");
  auto csr = builder.build(leafPub, leafKey, signature);
  ASSERT_NE(csr, nullptr);

  CertificateIssueParams params;
  params.serialNumber = "7";
  params.isCa = false;
  params.notBefore = "20300101000000Z";
  params.notAfter = "20310101000000Z";
  OpenSslCertificateIssuer issuer;
  auto leafCert = issuer.issueCertificate(csr, rootCert, rootKey, signature, params);
  auto openSslLeaf = std::dynamic_pointer_cast<OpenSslCertificate>(leafCert);
  ASSERT_NE(openSslLeaf, nullptr);

  EXPECT_TRUE(certHasSan(openSslLeaf->nativeCert(), GEN_DNS, "leaf.example.internal"));
  EXPECT_TRUE(certHasSan(
      openSslLeaf->nativeCert(),
      GEN_URI,
      "spiffe://cluster/ns/default/sa/leaf"));
  EXPECT_TRUE(certHasSan(openSslLeaf->nativeCert(), GEN_IPADD, "10.20.30.40"));
  ASSERT_EQ(leafCert->dnsSans().size(), 1U);
  EXPECT_EQ(leafCert->dnsSans()[0], "leaf.example.internal");
  ASSERT_EQ(leafCert->uriSans().size(), 1U);
  EXPECT_EQ(leafCert->uriSans()[0], "spiffe://cluster/ns/default/sa/leaf");
  ASSERT_EQ(leafCert->ipSans().size(), 1U);
  EXPECT_EQ(leafCert->ipSans()[0], "10.20.30.40");

  auto trustStore = std::make_shared<OpenSslCertificateStore>();
  trustStore->addTrustedRoot(rootCert);
  auto chain = std::make_shared<OpenSslCertificateChain>();
  OpenSslCertificatePathValidator validator;

  CertificateValidationParams beforeWindow;
  beforeWindow.expectedDnsName = "leaf.example.internal";
  beforeWindow.expectedUri = "spiffe://cluster/ns/default/sa/leaf";
  beforeWindow.expectedIpAddress = "10.20.30.40";
  beforeWindow.validationTimeUnixSeconds = 1'861'920'000;  // 2029-01-01
  auto beforeResult = validator.validate(leafCert, chain, trustStore, beforeWindow);
  EXPECT_FALSE(beforeResult.isValid);
  EXPECT_EQ(beforeResult.failureCode, CryptoErrorCode::kNotYetValid);

  CertificateValidationParams insideWindow = beforeWindow;
  insideWindow.validationTimeUnixSeconds = 1'906'502'400;  // 2030-06-01
  auto insideResult = validator.validate(leafCert, chain, trustStore, insideWindow);
  EXPECT_TRUE(insideResult.isValid);

  CertificateValidationParams mismatchDns = insideWindow;
  mismatchDns.expectedDnsName = "wrong.example.internal";
  auto mismatchResult = validator.validate(leafCert, chain, trustStore, mismatchDns);
  EXPECT_FALSE(mismatchResult.isValid);
  EXPECT_EQ(mismatchResult.failureCode, CryptoErrorCode::kNameMismatch);
}

TEST(OpenSslPkiEndToEndTest, pkiDigestMappingUsesSha384ForEcdsaP384) {
  auto rootKey = std::make_shared<OpenSslPrivateKey>(generateEcP384Key());
  auto leafKey = std::make_shared<OpenSslPrivateKey>(generateEcP384Key());
  ASSERT_NE(rootKey->nativeKey(), nullptr);
  ASSERT_NE(leafKey->nativeKey(), nullptr);

  auto rootCert = createSelfSignedRoot(*rootKey, "P384Root");
  ASSERT_NE(rootCert, nullptr);

  auto scheme = std::make_shared<OpenSslSignatureScheme>("ECDSA-P384-SHA384");
  ASSERT_NE(scheme, nullptr);

  OpenSslCertificateRequestBuilder builder;
  builder.setSubjectName("P384Leaf");
  auto leafPub = leafKey->getPubKey();
  ASSERT_NE(leafPub, nullptr);
  auto csr = builder.build(leafPub, leafKey, scheme);
  auto openSslCsr = std::dynamic_pointer_cast<OpenSslCertificateRequest>(csr);
  ASSERT_NE(openSslCsr, nullptr);
  EXPECT_EQ(
      X509_REQ_get_signature_nid(openSslCsr->nativeReq()),
      NID_ecdsa_with_SHA384);

  CertificateIssueParams params;
  params.serialNumber = "12";
  params.isCa = false;
  OpenSslCertificateIssuer issuer;
  auto issued = issuer.issueCertificate(csr, rootCert, rootKey, scheme, params);
  auto openSslIssued = std::dynamic_pointer_cast<OpenSslCertificate>(issued);
  ASSERT_NE(openSslIssued, nullptr);
  EXPECT_EQ(X509_get_signature_nid(openSslIssued->nativeCert()), NID_ecdsa_with_SHA384);
}

TEST(OpenSslPkiEndToEndTest, pkiRejectsUnsupportedSignatureSchemeMapping) {
  auto rootKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  auto leafKey = std::make_shared<OpenSslPrivateKey>(generateRsaKey());
  ASSERT_NE(rootKey->nativeKey(), nullptr);
  ASSERT_NE(leafKey->nativeKey(), nullptr);

  auto rootCert = createSelfSignedRoot(*rootKey, "UnsupportedRoot");
  ASSERT_NE(rootCert, nullptr);

  auto leafPub = leafKey->getPubKey();
  ASSERT_NE(leafPub, nullptr);
  OpenSslCertificateRequestBuilder builder;
  builder.setSubjectName("UnsupportedLeaf");
  auto unsupported = std::make_shared<OpenSslSignatureScheme>("UNSUPPORTED-PKI-SIGNATURE");
  auto supported = std::make_shared<OpenSslSignatureScheme>("RSA-PSS-SHA256");

  try {
    static_cast<void>(builder.build(leafPub, leafKey, unsupported));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }

  auto csr = builder.build(leafPub, leafKey, supported);
  ASSERT_NE(csr, nullptr);
  CertificateIssueParams params;
  params.serialNumber = "13";
  params.isCa = false;
  OpenSslCertificateIssuer issuer;
  try {
    static_cast<void>(issuer.issueCertificate(csr, rootCert, rootKey, unsupported, params));
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kUnsupportedScheme);
  }
}

TEST(OpenSslPkiEndToEndTest, providerExposesImplementedFactories) {
  OpenSslProvider provider;

  auto hash = provider.getHashScheme("SHA-256");
  auto signature = provider.getSignatureScheme("RSA-PSS-SHA256");
  auto aead = provider.getAeadScheme("AES-256-GCM");
  auto certCodec = provider.getCertificateCodec();
  auto keyCodec = provider.getKeyCodec();
  auto store = provider.createCertificateStore();
  auto chain = provider.createCertificateChain();
  auto validator = provider.createCertificatePathValidator();
  auto issuer = provider.createCertificateIssuer();
  auto csrBuilder = provider.createCertificateRequestBuilder();
  auto generatedKey = provider.generateSymmetricKey("AES-256-GCM");

  ASSERT_NE(hash, nullptr);
  ASSERT_NE(signature, nullptr);
  ASSERT_NE(aead, nullptr);
  ASSERT_NE(certCodec, nullptr);
  ASSERT_NE(keyCodec, nullptr);
  ASSERT_NE(store, nullptr);
  ASSERT_NE(chain, nullptr);
  ASSERT_NE(validator, nullptr);
  ASSERT_NE(issuer, nullptr);
  ASSERT_NE(csrBuilder, nullptr);
  ASSERT_NE(generatedKey, nullptr);
  EXPECT_EQ(generatedKey->getKeySize(), 32);
}

}  // namespace
}  // namespace lumesof::crypto::openssl
