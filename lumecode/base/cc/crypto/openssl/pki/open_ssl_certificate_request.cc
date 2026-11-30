#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_certificate_request.h"

#include <arpa/inet.h>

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

std::string nameToString(const X509_NAME* name) {
  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    return "";
  }
  X509_NAME_print_ex(bio.get(), name, 0, XN_FLAG_RFC2253);
  const std::vector<uint8_t> bytes = bioToBytes(bio.get());
  return std::string(bytes.begin(), bytes.end());
}

}  // namespace

OpenSslCertificateRequest::OpenSslCertificateRequest(X509ReqPtr req)
    : req_(std::move(req)),
      subjectName_(nameToString(X509_REQ_get_subject_name(req_.get()))) {
  _loadSans();
}

std::string_view OpenSslCertificateRequest::objectType() const noexcept {
  return "certificate-request";
}

std::string_view OpenSslCertificateRequest::providerName() const noexcept {
  return "openssl";
}

std::string_view OpenSslCertificateRequest::schemeName() const noexcept {
  return "PKCS10";
}

std::string_view OpenSslCertificateRequest::subjectName() const noexcept {
  return subjectName_;
}

const std::vector<std::string>& OpenSslCertificateRequest::dnsSans()
    const noexcept {
  return dnsSans_;
}

const std::vector<std::string>& OpenSslCertificateRequest::uriSans()
    const noexcept {
  return uriSans_;
}

const std::vector<std::string>& OpenSslCertificateRequest::ipSans()
    const noexcept {
  return ipSans_;
}

std::shared_ptr<IPublicKey> OpenSslCertificateRequest::publicKey() const {
  EVP_PKEY* pkey = X509_REQ_get_pubkey(req_.get());
  if (pkey == nullptr) {
    throwCryptoError(
        makeOpenSslError("X509_REQ_get_pubkey failed", "openssl", "PKCS10"));
  }
  return std::make_shared<OpenSslPublicKey>(makeEvpPkeyPtr(pkey));
}

std::size_t OpenSslCertificateRequest::encodedSize(
    CertificateRequestFormat format) const {
  return _encode(format).size();
}

void OpenSslCertificateRequest::exportEncoded(
    CertificateRequestFormat format,
    MutableByteSpan out,
    std::size_t* bytesWritten) const {
  const std::vector<uint8_t> encoded = _encode(format);
  if (out.size() < encoded.size()) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "csr output buffer too small",
        .provider = "openssl",
        .requiredOutputSize = encoded.size(),
    });
  }
  std::copy(encoded.begin(), encoded.end(), out.begin());
  if (bytesWritten != nullptr) {
    *bytesWritten = encoded.size();
  }
}

X509_REQ* OpenSslCertificateRequest::nativeReq() const {
  return req_.get();
}

std::vector<uint8_t> OpenSslCertificateRequest::_encode(
    CertificateRequestFormat format) const {
  BioPtr bio(BIO_new(BIO_s_mem()), &BIO_free);
  if (bio == nullptr) {
    throwCryptoError(makeOpenSslError("BIO_new failed", "openssl", "PKCS10"));
  }
  if (format == CertificateRequestFormat::kPem) {
    if (PEM_write_bio_X509_REQ(bio.get(), req_.get()) != 1) {
      throwCryptoError(makeOpenSslError(
          "PEM_write_bio_X509_REQ failed", "openssl", "PKCS10-PEM"));
    }
  } else {
    if (i2d_X509_REQ_bio(bio.get(), req_.get()) != 1) {
      throwCryptoError(
          makeOpenSslError("i2d_X509_REQ_bio failed", "openssl", "PKCS10-DER"));
    }
  }
  return bioToBytes(bio.get());
}

void OpenSslCertificateRequest::_loadSans() {
  struct ExtensionsDeleter {
    void operator()(STACK_OF(X509_EXTENSION)* extensions) const {
      if (extensions != nullptr) {
        sk_X509_EXTENSION_pop_free(extensions, X509_EXTENSION_free);
      }
    }
  };

  std::unique_ptr<STACK_OF(X509_EXTENSION), ExtensionsDeleter> extensions(
      X509_REQ_get_extensions(req_.get()));
  if (extensions == nullptr) {
    return;
  }
  for (int i = 0; i < sk_X509_EXTENSION_num(extensions.get()); ++i) {
    X509_EXTENSION* extension = sk_X509_EXTENSION_value(extensions.get(), i);
    if (extension == nullptr ||
        OBJ_obj2nid(X509_EXTENSION_get_object(extension)) !=
            NID_subject_alt_name) {
      continue;
    }
    GENERAL_NAMES* generalNames =
        static_cast<GENERAL_NAMES*>(X509V3_EXT_d2i(extension));
    if (generalNames == nullptr) {
      continue;
    }
    std::unique_ptr<GENERAL_NAMES, decltype(&GENERAL_NAMES_free)> names(
        generalNames, &GENERAL_NAMES_free);
    for (int j = 0; j < sk_GENERAL_NAME_num(names.get()); ++j) {
      const GENERAL_NAME* name = sk_GENERAL_NAME_value(names.get(), j);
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
      } else if (name->type == GEN_URI) {
        const ASN1_IA5STRING* uri = name->d.uniformResourceIdentifier;
        if (uri != nullptr) {
          uriSans_.emplace_back(
              reinterpret_cast<const char*>(ASN1_STRING_get0_data(uri)),
              static_cast<std::size_t>(ASN1_STRING_length(uri)));
        }
      } else if (name->type == GEN_IPADD) {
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
}

}  // namespace lumesof::crypto::openssl
