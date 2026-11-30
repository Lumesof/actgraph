#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_path_validator.h"

#include <openssl/err.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>
#include <openssl/x509v3.h>

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_chain.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_store.h"

namespace lumesof::crypto::openssl {
namespace {

struct X509StackDeleter {
  void operator()(STACK_OF(X509)* stack) const {
    if (stack != nullptr) {
      sk_X509_pop_free(stack, X509_free);
    }
  }
};

CryptoErrorCode mapVerifyError(int err) {
  switch (err) {
    case X509_V_ERR_DEPTH_ZERO_SELF_SIGNED_CERT:
    case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT_LOCALLY:
    case X509_V_ERR_UNABLE_TO_GET_ISSUER_CERT:
      return CryptoErrorCode::kUntrustedRoot;
    case X509_V_ERR_CERT_HAS_EXPIRED:
      return CryptoErrorCode::kExpired;
    case X509_V_ERR_CERT_NOT_YET_VALID:
      return CryptoErrorCode::kNotYetValid;
    case X509_V_ERR_INVALID_CA:
    case X509_V_ERR_PATH_LENGTH_EXCEEDED:
      return CryptoErrorCode::kBasicConstraintsViolation;
    default:
      return CryptoErrorCode::kInvalidCertificate;
  }
}

bool hasExpectedUriSan(X509* certificate, std::string_view expectedUri) {
  GENERAL_NAMES* generalNames = static_cast<GENERAL_NAMES*>(
      X509_get_ext_d2i(certificate, NID_subject_alt_name, nullptr, nullptr));
  if (generalNames == nullptr) {
    return false;
  }
  std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
      generalNames, &GENERAL_NAMES_free);

  for (int i = 0; i < sk_GENERAL_NAME_num(names.get()); ++i) {
    const GENERAL_NAME* name = sk_GENERAL_NAME_value(names.get(), i);
    if (name == nullptr || name->type != GEN_URI) {
      continue;
    }
    const ASN1_IA5STRING* uri = name->d.uniformResourceIdentifier;
    if (uri == nullptr) {
      continue;
    }
    const unsigned char* raw = ASN1_STRING_get0_data(uri);
    if (raw == nullptr) {
      continue;
    }
    const std::string_view uriView(
        reinterpret_cast<const char*>(raw),
        static_cast<std::size_t>(ASN1_STRING_length(uri)));
    if (uriView == expectedUri) {
      return true;
    }
  }
  return false;
}

}  // namespace

std::string_view OpenSslCertificatePathValidator::objectType() const noexcept {
  return "certificate-path-validator";
}

std::string_view OpenSslCertificatePathValidator::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificatePathValidator::schemeName() const noexcept {
  return "X509";
}

CertificateValidationResult OpenSslCertificatePathValidator::validate(
    std::shared_ptr<ICertificate> leaf,
    std::shared_ptr<ICertificateChain> presentedChain,
    std::shared_ptr<ICertificateStore> trustStore,
    const CertificateValidationParams& params) const {
  auto leafCert = std::dynamic_pointer_cast<OpenSslCertificate>(leaf);
  auto chain = std::dynamic_pointer_cast<OpenSslCertificateChain>(presentedChain);
  auto store = std::dynamic_pointer_cast<OpenSslCertificateStore>(trustStore);
  if (leafCert == nullptr || chain == nullptr || store == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "validator expects OpenSSL certificate/chain/store",
        .provider = "openssl",
    });
  }

  std::unique_ptr<STACK_OF(X509), X509StackDeleter> untrusted(sk_X509_new_null());
  if (untrusted == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate untrusted cert stack",
        .provider = "openssl",
    });
  }
  for (const auto& cert : chain->certificates()) {
    auto openSslCert = std::dynamic_pointer_cast<OpenSslCertificate>(cert);
    if (openSslCert == nullptr) {
      continue;
    }
    X509* native = openSslCert->nativeCert();
    X509_up_ref(native);
    sk_X509_push(untrusted.get(), native);
  }

  X509StoreCtxPtr verifyCtx = makeX509StoreCtxPtr(X509_STORE_CTX_new());
  if (verifyCtx == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate X509_STORE_CTX",
        .provider = "openssl",
    });
  }

  if (X509_STORE_CTX_init(
          verifyCtx.get(), store->nativeStore(), leafCert->nativeCert(), untrusted.get()) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "X509_STORE_CTX_init failed",
        .provider = "openssl",
    });
  }

  if (params.validationTimeUnixSeconds.has_value()) {
    X509_STORE_CTX_set_time(
        verifyCtx.get(), 0, static_cast<time_t>(params.validationTimeUnixSeconds.value()));
  }

  const int rc = X509_verify_cert(verifyCtx.get());
  if (rc != 1) {
    const int err = X509_STORE_CTX_get_error(verifyCtx.get());
    return CertificateValidationResult{
        .isValid = false,
        .failureCode = mapVerifyError(err),
        .failureMessage = X509_verify_cert_error_string(err),
    };
  }

  if (params.expectedSubjectName.has_value() &&
      leafCert->subjectName() != params.expectedSubjectName.value()) {
    return CertificateValidationResult{
        .isValid = false,
        .failureCode = CryptoErrorCode::kNameMismatch,
        .failureMessage = "subject name mismatch",
    };
  }
  if (params.expectedDnsName.has_value() &&
      X509_check_host(
          leafCert->nativeCert(),
          params.expectedDnsName->c_str(),
          params.expectedDnsName->size(),
          0,
          nullptr) != 1) {
    return CertificateValidationResult{
        .isValid = false,
        .failureCode = CryptoErrorCode::kNameMismatch,
        .failureMessage = "dns name mismatch",
    };
  }
  if (params.expectedUri.has_value() &&
      !hasExpectedUriSan(leafCert->nativeCert(), params.expectedUri.value())) {
    return CertificateValidationResult{
        .isValid = false,
        .failureCode = CryptoErrorCode::kNameMismatch,
        .failureMessage = "uri SAN mismatch",
    };
  }
  if (params.expectedIpAddress.has_value() &&
      X509_check_ip_asc(
          leafCert->nativeCert(), params.expectedIpAddress->c_str(), 0) != 1) {
    return CertificateValidationResult{
        .isValid = false,
        .failureCode = CryptoErrorCode::kNameMismatch,
        .failureMessage = "ip SAN mismatch",
    };
  }

  return CertificateValidationResult{
      .isValid = true,
      .failureCode = CryptoErrorCode::kNone,
      .failureMessage = "",
  };
}

}  // namespace lumesof::crypto::openssl
