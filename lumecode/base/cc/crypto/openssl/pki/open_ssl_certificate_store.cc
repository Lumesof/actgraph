#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_store.h"

#include <openssl/err.h>
#include <openssl/x509_vfy.h>

#include <memory>
#include <string>
#include <string_view>
#include <utility>

#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"

namespace lumesof::crypto::openssl {

OpenSslCertificateStore::OpenSslCertificateStore()
    : store_(makeX509StorePtr(X509_STORE_new())) {}

std::string_view OpenSslCertificateStore::objectType() const noexcept {
  return "certificate-store";
}

std::string_view OpenSslCertificateStore::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateStore::schemeName() const noexcept {
  return "X509";
}

void OpenSslCertificateStore::addTrustedRoot(
    std::shared_ptr<ICertificate> cert) {
  _add(std::move(cert), trustedRoots_, "trusted root");
}

void OpenSslCertificateStore::addIntermediate(
    std::shared_ptr<ICertificate> cert) {
  _add(std::move(cert), intermediates_, "intermediate");
}

X509_STORE* OpenSslCertificateStore::nativeStore() const {
  return store_.get();
}

const std::vector<std::shared_ptr<ICertificate>>& OpenSslCertificateStore::trustedRoots() const {
  return trustedRoots_;
}

const std::vector<std::shared_ptr<ICertificate>>& OpenSslCertificateStore::intermediates() const {
  return intermediates_;
}

void OpenSslCertificateStore::_add(
    std::shared_ptr<ICertificate> cert,
    std::vector<std::shared_ptr<ICertificate>>& target,
    std::string_view what) {
  auto openSslCert = std::dynamic_pointer_cast<OpenSslCertificate>(cert);
  if (openSslCert == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidCertificate,
        .message = "expected OpenSSL certificate for " + std::string(what),
        .provider = "openssl",
    });
  }
  if (X509_STORE_add_cert(store_.get(), openSslCert->nativeCert()) != 1) {
    unsigned long err = ERR_peek_last_error();
    if (ERR_GET_REASON(err) != X509_R_CERT_ALREADY_IN_HASH_TABLE) {
      throwCryptoError(CryptoError{
          .code = CryptoErrorCode::kInvalidCertificate,
          .message = "failed to add certificate to store",
          .provider = "openssl",
      });
    }
    ERR_clear_error();
  }
  target.push_back(std::move(cert));
}

}  // namespace lumesof::crypto::openssl
