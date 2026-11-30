#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_chain.h"

#include <memory>
#include <string>


namespace lumesof::crypto::openssl {

std::string_view OpenSslCertificateChain::objectType() const noexcept {
  return "certificate-chain";
}

std::string_view OpenSslCertificateChain::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateChain::schemeName() const noexcept {
  return "X509";
}

std::size_t OpenSslCertificateChain::size() const noexcept {
  return certs_.size();
}

std::shared_ptr<ICertificate> OpenSslCertificateChain::certificateAt(
    std::size_t index) const {
  if (index >= certs_.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "certificate index out of range",
        .provider = "openssl",
    });
  }
  return certs_[index];
}

void OpenSslCertificateChain::append(std::shared_ptr<ICertificate> cert) {
  if (cert == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "certificate is null",
        .provider = "openssl",
    });
  }
  certs_.push_back(std::move(cert));
}

const std::vector<std::shared_ptr<ICertificate>>& OpenSslCertificateChain::certificates() const {
  return certs_;
}

}  // namespace lumesof::crypto::openssl
