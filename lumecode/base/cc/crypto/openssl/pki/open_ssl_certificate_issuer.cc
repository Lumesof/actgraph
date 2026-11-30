#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_issuer.h"

#include <openssl/asn1.h>
#include <openssl/evp.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <ctime>
#include <memory>
#include <optional>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_signature_digest.h"

namespace lumesof::crypto::openssl {
namespace {

long parseSerialOrDefault(const std::string& serialNumber) {
  if (serialNumber.empty()) {
    return 1;
  }
  try {
    return std::stol(serialNumber);
  } catch (...) {
    return 1;
  }
}

bool isDigitsOnly(std::string_view value) {
  for (const char c : value) {
    if (c < '0' || c > '9') {
      return false;
    }
  }
  return true;
}

std::string normalizeAsn1Time(std::string_view value) {
  if (value.empty()) {
    return {};
  }
  if (value.size() == 15 && value.back() == 'Z' &&
      isDigitsOnly(value.substr(0, 14))) {
    return std::string(value);
  }
  if (value.size() == 20 && value[4] == '-' && value[7] == '-' &&
      value[10] == 'T' && value[13] == ':' && value[16] == ':' &&
      value[19] == 'Z') {
    return std::string(value.substr(0, 4)) +
        std::string(value.substr(5, 2)) +
        std::string(value.substr(8, 2)) +
        std::string(value.substr(11, 2)) +
        std::string(value.substr(14, 2)) +
        std::string(value.substr(17, 2)) + "Z";
  }
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kInvalidArgument,
      .message = "unsupported time format; use YYYYMMDDHHMMSSZ or YYYY-MM-DDTHH:MM:SSZ",
      .provider = "openssl",
  });
}

void setValidityWindow(X509* cert, const CertificateIssueParams& params) {
  const std::time_t now = std::time(nullptr);
  if (params.notBefore.empty()) {
    ASN1_TIME_adj(X509_getm_notBefore(cert), now, 0, 0);
  } else {
    const std::string notBefore = normalizeAsn1Time(params.notBefore);
    if (ASN1_TIME_set_string_X509(
            X509_getm_notBefore(cert), notBefore.c_str()) != 1) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "invalid notBefore value",
          .provider = "openssl",
      });
    }
  }

  if (params.notAfter.empty()) {
    ASN1_TIME_adj(X509_getm_notAfter(cert), now, 365, 0);
  } else {
    const std::string notAfter = normalizeAsn1Time(params.notAfter);
    if (ASN1_TIME_set_string_X509(
            X509_getm_notAfter(cert), notAfter.c_str()) != 1) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidArgument,
          .message = "invalid notAfter value",
          .provider = "openssl",
      });
    }
  }
}

std::string buildSanExtensionValue(
    const std::vector<std::string>& dnsSans,
    const std::vector<std::string>& uriSans,
    const std::vector<std::string>& ipSans) {
  std::string value;
  auto append = [&value](std::string_view prefix, const std::vector<std::string>& names) {
    for (const auto& name : names) {
      if (!value.empty()) {
        value += ",";
      }
      value += prefix;
      value += name;
    }
  };
  append("DNS:", dnsSans);
  append("URI:", uriSans);
  append("IP:", ipSans);
  return value;
}

void addSubjectAltNameExtension(
    X509* cert, X509* issuer, std::string_view sanValue) {
  if (sanValue.empty()) {
    return;
  }
  const std::string sanText(sanValue);
  X509V3_CTX ctx;
  X509V3_set_ctx(&ctx, issuer, cert, nullptr, nullptr, 0);
  X509_EXTENSION* sanExt = X509V3_EXT_conf_nid(
      nullptr, &ctx, NID_subject_alt_name, sanText.c_str());
  if (sanExt == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "failed to build subjectAltName extension",
        .provider = "openssl",
    });
  }
  X509_add_ext(cert, sanExt, -1);
  X509_EXTENSION_free(sanExt);
}

void copyCsrSubjectAltNameIfPresent(X509* cert, X509_REQ* req) {
  struct ExtensionsDeleter {
    void operator()(STACK_OF(X509_EXTENSION)* extensions) const {
      if (extensions != nullptr) {
        sk_X509_EXTENSION_pop_free(extensions, X509_EXTENSION_free);
      }
    }
  };
  std::unique_ptr<STACK_OF(X509_EXTENSION), ExtensionsDeleter> reqExtensions(
      X509_REQ_get_extensions(req));
  if (reqExtensions == nullptr) {
    return;
  }
  for (int i = 0; i < sk_X509_EXTENSION_num(reqExtensions.get()); ++i) {
    X509_EXTENSION* extension =
        sk_X509_EXTENSION_value(reqExtensions.get(), i);
    if (extension == nullptr ||
        OBJ_obj2nid(X509_EXTENSION_get_object(extension)) != NID_subject_alt_name) {
      continue;
    }
    X509_EXTENSION* duplicate = X509_EXTENSION_dup(extension);
    if (duplicate == nullptr) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInternalError,
          .message = "failed to duplicate CSR subjectAltName extension",
          .provider = "openssl",
      });
    }
    X509_add_ext(cert, duplicate, -1);
    X509_EXTENSION_free(duplicate);
  }
}

void addBasicExtensions(
    X509* cert, X509* issuer, X509* subject, bool isCa, std::optional<std::uint32_t> pathLen) {
  X509V3_CTX ctx;
  X509V3_set_ctx(&ctx, issuer, cert, nullptr, nullptr, 0);

  std::string bcValue = isCa ? "critical,CA:TRUE" : "critical,CA:FALSE";
  if (isCa && pathLen.has_value()) {
    bcValue += ",pathlen:" + std::to_string(pathLen.value());
  }
  X509_EXTENSION* basicConstraints =
      X509V3_EXT_conf_nid(nullptr, &ctx, NID_basic_constraints, bcValue.c_str());
  if (basicConstraints == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to create basic constraints extension",
        .provider = "openssl",
    });
  }
  X509_add_ext(cert, basicConstraints, -1);
  X509_EXTENSION_free(basicConstraints);

  const char* keyUsageValue =
      isCa ? "critical,keyCertSign,cRLSign" : "critical,digitalSignature,keyEncipherment";
  X509_EXTENSION* keyUsage =
      X509V3_EXT_conf_nid(nullptr, &ctx, NID_key_usage, keyUsageValue);
  if (keyUsage == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to create key usage extension",
        .provider = "openssl",
    });
  }
  X509_add_ext(cert, keyUsage, -1);
  X509_EXTENSION_free(keyUsage);

  (void)subject;
}

}  // namespace

std::string_view OpenSslCertificateIssuer::objectType() const noexcept {
  return "certificate-issuer";
}

std::string_view OpenSslCertificateIssuer::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateIssuer::schemeName() const noexcept {
  return "X509";
}

std::shared_ptr<ICertificate> OpenSslCertificateIssuer::issueCertificate(
    std::shared_ptr<ICertificateRequest> csr,
    std::shared_ptr<ICertificate> issuerCert,
    std::shared_ptr<IPrivateKey> issuerKey,
    std::shared_ptr<ISignatureScheme> signatureScheme,
    const CertificateIssueParams& params) const {
  auto openSslCsr = std::dynamic_pointer_cast<OpenSslCertificateRequest>(csr);
  auto openSslIssuer = std::dynamic_pointer_cast<OpenSslCertificate>(issuerCert);
  auto openSslIssuerKey = std::dynamic_pointer_cast<OpenSslPrivateKey>(issuerKey);
  if (openSslCsr == nullptr || openSslIssuer == nullptr || openSslIssuerKey == nullptr ||
      signatureScheme == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "issuer expects OpenSSL CSR/cert/key/scheme",
        .provider = "openssl",
    });
  }

  X509Ptr cert = makeX509Ptr(X509_new());
  if (cert == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate X509",
        .provider = "openssl",
    });
  }
  X509_set_version(cert.get(), 2L);
  ASN1_INTEGER_set(X509_get_serialNumber(cert.get()), parseSerialOrDefault(params.serialNumber));

  X509_set_issuer_name(cert.get(), X509_get_subject_name(openSslIssuer->nativeCert()));
  X509_set_subject_name(cert.get(), X509_REQ_get_subject_name(openSslCsr->nativeReq()));

  EVP_PKEY* reqPubKey = X509_REQ_get_pubkey(openSslCsr->nativeReq());
  if (reqPubKey == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidCertificate,
        .message = "failed to get CSR public key",
        .provider = "openssl",
    });
  }
  std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)> reqPubKeyGuard(reqPubKey, &EVP_PKEY_free);
  X509_set_pubkey(cert.get(), reqPubKey);

  setValidityWindow(cert.get(), params);

  addBasicExtensions(
      cert.get(),
      openSslIssuer->nativeCert(),
      cert.get(),
      params.isCa,
      params.pathLengthConstraint);
  const std::string sanValue = buildSanExtensionValue(
      params.dnsSans, params.uriSans, params.ipSans);
  if (!sanValue.empty()) {
    addSubjectAltNameExtension(
        cert.get(), openSslIssuer->nativeCert(), sanValue);
  } else {
    copyCsrSubjectAltNameIfPresent(cert.get(), openSslCsr->nativeReq());
  }

  const EVP_MD* md = digestForSignatureScheme(signatureScheme->schemeName());
  if (X509_sign(cert.get(), openSslIssuerKey->nativeKey(), md) <= 0) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidSignature,
        .message = "failed to sign certificate",
        .provider = "openssl",
    });
  }

  return std::make_shared<OpenSslCertificate>(std::move(cert));
}

}  // namespace lumesof::crypto::openssl
