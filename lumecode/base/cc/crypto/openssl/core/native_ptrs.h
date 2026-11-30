#pragma once

#include <memory>

#include <openssl/evp.h>
#include <openssl/x509.h>
#include <openssl/x509_vfy.h>

namespace lumesof::crypto::openssl {

using EvpPkeyPtr = std::unique_ptr<EVP_PKEY, decltype(&EVP_PKEY_free)>;
using EvpMdCtxPtr = std::unique_ptr<EVP_MD_CTX, decltype(&EVP_MD_CTX_free)>;
using EvpMacCtxPtr = std::unique_ptr<EVP_MAC_CTX, decltype(&EVP_MAC_CTX_free)>;
using EvpCipherCtxPtr =
    std::unique_ptr<EVP_CIPHER_CTX, decltype(&EVP_CIPHER_CTX_free)>;
using X509Ptr = std::unique_ptr<X509, decltype(&X509_free)>;
using X509ReqPtr = std::unique_ptr<X509_REQ, decltype(&X509_REQ_free)>;
using X509StorePtr =
    std::unique_ptr<X509_STORE, decltype(&X509_STORE_free)>;
using X509StoreCtxPtr =
    std::unique_ptr<X509_STORE_CTX, decltype(&X509_STORE_CTX_free)>;

inline EvpPkeyPtr makeEvpPkeyPtr(EVP_PKEY* p) {
  return EvpPkeyPtr(p, &EVP_PKEY_free);
}

inline EvpMdCtxPtr makeEvpMdCtxPtr(EVP_MD_CTX* p) {
  return EvpMdCtxPtr(p, &EVP_MD_CTX_free);
}

inline EvpMacCtxPtr makeEvpMacCtxPtr(EVP_MAC_CTX* p) {
  return EvpMacCtxPtr(p, &EVP_MAC_CTX_free);
}

inline EvpCipherCtxPtr makeEvpCipherCtxPtr(EVP_CIPHER_CTX* p) {
  return EvpCipherCtxPtr(p, &EVP_CIPHER_CTX_free);
}

inline X509Ptr makeX509Ptr(X509* p) {
  return X509Ptr(p, &X509_free);
}

inline X509ReqPtr makeX509ReqPtr(X509_REQ* p) {
  return X509ReqPtr(p, &X509_REQ_free);
}

inline X509StorePtr makeX509StorePtr(X509_STORE* p) {
  return X509StorePtr(p, &X509_STORE_free);
}

inline X509StoreCtxPtr makeX509StoreCtxPtr(X509_STORE_CTX* p) {
  return X509StoreCtxPtr(p, &X509_STORE_CTX_free);
}

}  // namespace lumesof::crypto::openssl
