#include "lumecode/base/cc/crypto/openssl/pki/open_ssl_signature_digest.h"

#include <openssl/evp.h>

#include <string>

#include "lumecode/base/cc/crypto/crypto_exception.h"

namespace lumesof::crypto::openssl {

const EVP_MD* digestForSignatureScheme(std::string_view schemeName) {
  if (
      schemeName == "RSA-PSS-SHA256" ||
      schemeName == "RSA-PKCS1-SHA256" ||
      schemeName == "ECDSA-P256-SHA256") {
    return EVP_sha256();
  }
  if (schemeName == "ECDSA-P384-SHA384") {
    return EVP_sha384();
  }
  if (schemeName == "ED25519") {
    return nullptr;
  }

  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kUnsupportedScheme,
      .message = "unsupported signature scheme for PKI operation: " +
          std::string(schemeName),
      .provider = "openssl",
      .scheme = std::string(schemeName),
  });
}

}  // namespace lumesof::crypto::openssl
