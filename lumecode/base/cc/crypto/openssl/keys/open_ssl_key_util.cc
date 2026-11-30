#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_key_util.h"

namespace lumesof::crypto::openssl {

KeyAlgorithm keyAlgorithmFromEvpPkey(const EVP_PKEY* pkey) noexcept {
  if (pkey == nullptr) {
    return KeyAlgorithm::kUnknown;
  }
  switch (EVP_PKEY_base_id(pkey)) {
    case EVP_PKEY_RSA:
      return KeyAlgorithm::kRsa;
    case EVP_PKEY_EC:
      return KeyAlgorithm::kEcdsa;
    case EVP_PKEY_ED25519:
      return KeyAlgorithm::kEd25519;
    case EVP_PKEY_X25519:
      return KeyAlgorithm::kX25519;
    default:
      return KeyAlgorithm::kUnknown;
  }
}

std::size_t keySizeBytesFromEvpPkey(const EVP_PKEY* pkey) noexcept {
  if (pkey == nullptr) {
    return 0;
  }
  const int bits = EVP_PKEY_bits(pkey);
  if (bits <= 0) {
    return 0;
  }
  return static_cast<std::size_t>((bits + 7) / 8);
}

}  // namespace lumesof::crypto::openssl
