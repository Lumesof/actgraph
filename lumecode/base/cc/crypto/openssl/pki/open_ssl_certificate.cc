#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate.h"

#include <arpa/inet.h>

#include <openssl/bio.h>
#include <openssl/evp.h>
#include <openssl/pem.h>
#include <openssl/x509.h>
#include <openssl/x509v3.h>

#include <algorithm>
#include <array>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"

namespace lumesof::crypto::openssl {
namespace {

using BioPtr = std::unique_ptr<BIO, decltype(&BIO_free)>;

std::vector<uint8_t> bioToBytes(BIO* bio) {
  BUF_MEM* mem = nullptr;
  BIO_get_mem_ptr(bio, &mem);
  if (mem == nullptr || mem->data == nullptr || mem->length == 0) {
    return {};
  }
  return std::vector<uint8_t>(mem->data, mem->data + mem->length);
}

const EVP_MD* evpDigestForHashScheme(std::string_view schemeName) {
  if (schemeName == "SHA-256") {
    return EVP_sha256();
  }
  if (schemeName == "SHA-384") {
    return EVP_sha384();
  }
  if (schemeName == "SHA-512") {
    return EVP_sha512();
  }
  return nullptr;
}

}  // namespace

OpenSslCertificate::OpenSslCertificate(X509Ptr cert)
    : cert_(std::move(cert)),
      subjectName_(_nameToString(X509_get_subject_name(cert_.get()))),
      issuerName_(_nameToString(X509_get_issuer_name(cert_.get()))),
      serialNumber_(_serialToString(X509_get_serialNumber(cert_.get()))) {
  _loadSans();
}

std::string_view OpenSslCertificate::objectType() const noexcept {
  return "certificate";
}

std::string_view OpenSslCertificate::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificate::schemeName() const noexcept {
  return "X509";
}

std::string_view OpenSslCertificate::subjectName() const noexcept {
  return subjectName_;
}

std::string_view OpenSslCertificate::issuerName() const noexcept {
  return issuerName_;
}

std::string_view OpenSslCertificate::serialNumber() const noexcept {
  return serialNumber_;
}

std::size_t OpenSslCertificate::version() const noexcept {
  return static_cast<std::size_t>(X509_get_version(cert_.get()) + 1);
}

const std::vector<std::string>& OpenSslCertificate::dnsSans() const noexcept {
  return dnsSans_;
}

const std::vector<std::string>& OpenSslCertificate::uriSans() const noexcept {
  return uriSans_;
}

const std::vector<std::string>& OpenSslCertificate::ipSans() const noexcept {
  return ipSans_;
}

std::shared_ptr<IPublicKey> OpenSslCertificate::publicKey() const {
  EVP_PKEY* pkey = X509_get_pubkey(cert_.get());
  if (pkey == nullptr) {
    throwCryptoError(makeOpenSslError("X509_get_pubkey failed", "openssl", "X509"));
  }
  return std::make_shared<OpenSslPublicKey>(makeEvpPkeyPtr(pkey));
}

std::size_t OpenSslCertificate::encodedSize(CertificateFormat format) const {
  return _encode(format).size();
}

void OpenSslCertificate::exportEncoded(
    CertificateFormat format,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  const std::vector<uint8_t> encoded = _encode(format);
  if (out.size() < encoded.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "certificate output buffer too small",
        .provider = "openssl",
        .requiredOutputSize = encoded.size(),
    });
  }
  std::copy(encoded.begin(), encoded.end(), out.begin());
  if (bytesWritten != nullptr) {
    *bytesWritten = encoded.size();
  }
}

void OpenSslCertificate::fingerprint(
    std::shared_ptr<IHashScheme> hashScheme,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  const EVP_MD* md = evpDigestForHashScheme(hashScheme->schemeName());
  if (md == nullptr) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kUnsupportedScheme,
        .message = "unsupported hash for fingerprint",
        .provider = "openssl",
        .scheme = std::string(hashScheme->schemeName()),
    });
  }
  const std::size_t required = static_cast<std::size_t>(EVP_MD_get_size(md));
  if (out.size() < required) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "fingerprint buffer too small",
        .provider = "openssl",
        .requiredOutputSize = required,
    });
  }
  unsigned int mdLen = 0;
  if (X509_digest(cert_.get(), md, out.data(), &mdLen) != 1) {
    throwFromOpenSsl("X509_digest failed", "openssl", "X509");
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = mdLen;
  }
}

bool OpenSslCertificate::isCa() const {
  return X509_check_ca(cert_.get()) > 0;
}

X509* OpenSslCertificate::nativeCert() const {
  return cert_.get();
}

std::vector<uint8_t> OpenSslCertificate::_encode(CertificateFormat format) const {
  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    throwCryptoError(makeOpenSslError("BIO_new failed", "openssl", "X509"));
  }
  if (format == CertificateFormat::kPem) {
    if (PEM_write_bio_X509(bio.get(), cert_.get()) != 1) {
      throwCryptoError(
          makeOpenSslError("PEM_write_bio_X509 failed", "openssl", "X509-PEM"));
    }
  } else {
    if (i2d_X509_bio(bio.get(), cert_.get()) != 1) {
      throwCryptoError(makeOpenSslError("i2d_X509_bio failed", "openssl", "X509-DER"));
    }
  }
  return bioToBytes(bio.get());
}

std::string OpenSslCertificate::_nameToString(const X509_NAME* name) {
  if (name == nullptr) {
    return "";
  }
  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    return "";
  }
  X509_NAME_print_ex(bio.get(), name, 0, XN_FLAG_RFC2253);
  const std::vector<uint8_t> bytes = bioToBytes(bio.get());
  return std::string(bytes.begin(), bytes.end());
}

std::string OpenSslCertificate::_serialToString(const ASN1_INTEGER* serial) {
  if (serial == nullptr) {
    return "";
  }
  BIGNUM* bn = ASN1_INTEGER_to_BN(serial, nullptr);
  if (bn == nullptr) {
    return "";
  }
  std::unique_ptr<BIGNUM, decltype(&BN_free)> bnPtr(bn, &BN_free);
  char* dec = BN_bn2dec(bnPtr.get());
  if (dec == nullptr) {
    return "";
  }
  std::string out(dec);
  OPENSSL_free(dec);
  return out;
}

void OpenSslCertificate::_loadSans() {
  GENERAL_NAMES* generalNames = static_cast<GENERAL_NAMES*>(
      X509_get_ext_d2i(cert_.get(), NID_subject_alt_name, nullptr, nullptr));
  if (generalNames == nullptr) {
    return;
  }
  std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
      generalNames, &GENERAL_NAMES_free);
  for (int i = 0; i < sk_GENERAL_NAME_num(names.get()); ++i) {
    const GENERAL_NAME* name = sk_GENERAL_NAME_value(names.get(), i);
    if (name == nullptr) {
      continue;
    }
    if (name->type == GEN_DNS) {
      const ASN1_IA5STRING* dns = name->d.dNSName;
      if (dns != nullptr) {
        dnsSans_.emplace_back(
            reinterpret_cast<const char*>(ASN1_STRING_get0_data(dns)),
            static_cast<std::size_t>(ASN1_STRING_length(dns)));
      }
      continue;
    }
    if (name->type == GEN_URI) {
      const ASN1_IA5STRING* uri = name->d.uniformResourceIdentifier;
      if (uri != nullptr) {
        uriSans_.emplace_back(
            reinterpret_cast<const char*>(ASN1_STRING_get0_data(uri)),
            static_cast<std::size_t>(ASN1_STRING_length(uri)));
      }
      continue;
    }
    if (name->type == GEN_IPADD) {
      const ASN1_OCTET_STRING* ip = name->d.iPAddress;
      if (ip == nullptr || ip->data == nullptr) {
        continue;
      }
      if (ip->length == 4) {
        std::array<char, INET_ADDRSTRLEN> out{};
        if (inet_ntop(AF_INET, ip->data, out.data(), out.size()) != nullptr) {
          ipSans_.emplace_back(out.data());
        }
      } else if (ip->length == 16) {
        std::array<char, INET6_ADDRSTRLEN> out{};
        if (inet_ntop(AF_INET6, ip->data, out.data(), out.size()) != nullptr) {
          ipSans_.emplace_back(out.data());
        }
      }
    }
  }
}

}  // namespace lumesof::crypto::openssl
