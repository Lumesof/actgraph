#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request_builder.h"

#include <openssl/evp.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_signature_digest.h"

namespace lumesof::crypto::openssl {
namespace {

std::string buildSanExtensionValue(
    const std::vector<std::string>& dnsSans,
    const std::vector<std::string>& uriSans,
    const std::vector<std::string>& ipSans) {
  std::string value;
  auto append = [&value](
                    std::string_view prefix,
                    const std::vector<std::string>& names) {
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

void addSubjectAltNameToRequest(
    X509_REQ* req,
    const std::vector<std::string>& dnsSans,
    const std::vector<std::string>& uriSans,
    const std::vector<std::string>& ipSans) {
  const std::string sanValue = buildSanExtensionValue(dnsSans, uriSans, ipSans);
  if (sanValue.empty()) {
    return;
  }

  X509V3_CTX ctx;
  X509V3_set_ctx_nodb(&ctx);
  X509V3_set_ctx(&ctx, nullptr, nullptr, req, nullptr, 0);
  X509_EXTENSION* sanExt = X509V3_EXT_conf_nid(
      nullptr, &ctx, NID_subject_alt_name, sanValue.c_str());
  if (sanExt == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "failed to build CSR subjectAltName extension",
        .provider = "openssl",
    });
  }

  struct ExtensionsDeleter {
    void operator()(STACK_OF(X509_EXTENSION)* extensions) const {
      if (extensions != nullptr) {
        sk_X509_EXTENSION_pop_free(extensions, X509_EXTENSION_free);
      }
    }
  };
  std::unique_ptr<STACK_OF(X509_EXTENSION), ExtensionsDeleter> extStack(
      sk_X509_EXTENSION_new_null());
  if (extStack == nullptr) {
    X509_EXTENSION_free(sanExt);
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate CSR extension stack",
        .provider = "openssl",
    });
  }
  if (sk_X509_EXTENSION_push(extStack.get(), sanExt) == 0) {
    X509_EXTENSION_free(sanExt);
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to push CSR SAN extension",
        .provider = "openssl",
    });
  }
  if (X509_REQ_add_extensions(req, extStack.get()) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to attach CSR SAN extension",
        .provider = "openssl",
    });
  }
}

}  // namespace

std::string_view OpenSslCertificateRequestBuilder::objectType() const noexcept {
  return "certificate-request-builder";
}

std::string_view OpenSslCertificateRequestBuilder::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateRequestBuilder::schemeName() const noexcept {
  return "PKCS10";
}

void OpenSslCertificateRequestBuilder::setSubjectName(std::string subjectName) {
  subjectName_ = std::move(subjectName);
}

void OpenSslCertificateRequestBuilder::addDnsSan(std::string dnsName) {
  dnsSans_.push_back(std::move(dnsName));
}

void OpenSslCertificateRequestBuilder::addUriSan(std::string uri) {
  uriSans_.push_back(std::move(uri));
}

void OpenSslCertificateRequestBuilder::addIpSan(std::string ipAddress) {
  ipSans_.push_back(std::move(ipAddress));
}

std::shared_ptr<ICertificateRequest> OpenSslCertificateRequestBuilder::build(
    std::shared_ptr<IPublicKey> publicKey,
    std::shared_ptr<IPrivateKey> signingKey,
    std::shared_ptr<ISignatureScheme> signatureScheme) const {
  auto openSslPub = std::dynamic_pointer_cast<OpenSslPublicKey>(publicKey);
  auto openSslPriv = std::dynamic_pointer_cast<OpenSslPrivateKey>(signingKey);
  if (openSslPub == nullptr || openSslPriv == nullptr || signatureScheme == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "builder expects OpenSSL keys and signature scheme",
        .provider = "openssl",
    });
  }
  if (subjectName_.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "subject name is required",
        .provider = "openssl",
    });
  }

  X509ReqPtr req = makeX509ReqPtr(X509_REQ_new());
  if (req == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate X509_REQ",
        .provider = "openssl",
    });
  }
  X509_REQ_set_version(req.get(), 0L);

  X509_NAME* name = X509_NAME_new();
  if (name == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failed to allocate X509_NAME",
        .provider = "openssl",
    });
  }
  std::unique_ptr<X509_NAME, decltype(&X509_NAME_free)> nameGuard(name, &X509_NAME_free);
  X509_NAME_add_entry_by_txt(
      name, "CN", MBSTRING_ASC, reinterpret_cast<const unsigned char*>(subjectName_.c_str()), -1, -1, 0);
  X509_REQ_set_subject_name(req.get(), name);

  if (X509_REQ_set_pubkey(req.get(), openSslPub->nativeKey()) != 1) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidKey,
        .message = "failed to set CSR public key",
        .provider = "openssl",
    });
  }
  addSubjectAltNameToRequest(req.get(), dnsSans_, uriSans_, ipSans_);

  const EVP_MD* md = digestForSignatureScheme(signatureScheme->schemeName());
  if (X509_REQ_sign(req.get(), openSslPriv->nativeKey(), md) <= 0) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidSignature,
        .message = "failed to sign CSR",
        .provider = "openssl",
    });
  }

  return std::make_shared<OpenSslCertificateRequest>(std::move(req));
}

}  // namespace lumesof::crypto::openssl
