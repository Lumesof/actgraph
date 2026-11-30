#include "lumecode/base/cc/crypto/openssl/codec/open_ssl_certificate_codec.h"

#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/x509.h>

#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_chain.h"
#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request.h"

namespace lumesof::crypto::openssl {
namespace {

using BioPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;

BioPtr newMemBio(ByteSpan encoded) {
  return BioPtr(
      BIO_new_mem_buf(
          const_cast<unsigned char*>(encoded.data()),
          static_cast<int>(encoded.size())),
      &BIO_free);
}

X509Ptr parseOneCert(ByteSpan encoded, CertificateFormat format) {
  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "failed to allocate BIO",
        .provider = "openssl",
    });
  }
  X509* cert = nullptr;
  if (format == CertificateFormat::kPem) {
    cert = PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr);
  } else {
    cert = d2i_X509_bio(bio.get(), nullptr);
  }
  if (cert == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "failed to parse certificate",
        .provider = "openssl",
    });
  }
  return makeX509Ptr(cert);
}

}  // namespace

std::string_view OpenSslCertificateCodec::objectType() const noexcept {
  return "certificate-codec";
}

std::string_view OpenSslCertificateCodec::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateCodec::schemeName() const noexcept {
  return "X509";
}

std::shared_ptr<ICertificate> OpenSslCertificateCodec::parseCertificate(
    ByteSpan encoded,
    CertificateFormat format) const {
  if (encoded.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "certificate payload is empty",
        .provider = "openssl",
    });
  }
  return std::make_shared<OpenSslCertificate>(parseOneCert(encoded, format));
}

std::shared_ptr<ICertificateChain> OpenSslCertificateCodec::parseCertificateChain(
    ByteSpan encoded,
    CertificateFormat format) const {
  if (encoded.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "certificate chain payload is empty",
        .provider = "openssl",
    });
  }
  auto chain = std::make_shared<OpenSslCertificateChain>();
  if (format == CertificateFormat::kDer) {
    chain->append(std::make_shared<OpenSslCertificate>(parseOneCert(encoded, format)));
    return chain;
  }

  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "failed to allocate BIO",
        .provider = "openssl",
    });
  }
  while (true) {
    X509* cert = PEM_read_bio_X509(bio.get(), nullptr, nullptr, nullptr);
    if (cert == nullptr) {
      ERR_clear_error();
      break;
    }
    chain->append(std::make_shared<OpenSslCertificate>(makeX509Ptr(cert)));
  }
  if (chain->size() == 0) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "no certificates parsed from PEM chain",
        .provider = "openssl",
    });
  }
  return chain;
}

std::shared_ptr<ICertificateRequest> OpenSslCertificateCodec::parseCertificateRequest(
    ByteSpan encoded,
    CertificateRequestFormat format) const {
  if (encoded.empty()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "certificate request payload is empty",
        .provider = "openssl",
    });
  }
  BioPtr bio = newMemBio(encoded);
  if (bio == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "failed to allocate BIO",
        .provider = "openssl",
    });
  }
  X509_REQ* req = nullptr;
  if (format == CertificateRequestFormat::kPem) {
    req = PEM_read_bio_X509_REQ(bio.get(), nullptr, nullptr, nullptr);
  } else {
    req = d2i_X509_REQ_bio(bio.get(), nullptr);
  }
  if (req == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kParseError,
        .message = "failed to parse certificate request",
        .provider = "openssl",
    });
  }
  return std::make_shared<OpenSslCertificateRequest>(makeX509ReqPtr(req));
}

}  // namespace lumesof::crypto::openssl
