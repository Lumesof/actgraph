#pragma once

#include <openssl/evp.h>

#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

namespace lumesof::crypto::openssl {

KeyAlgorithm keyAlgorithmFromEvpPkey(const EVP_PKEY* pkey) noexcept;
std::size_t keySizeBytesFromEvpPkey(const EVP_PKEY* pkey) noexcept;

}  // namespace lumesof::crypto::openssl
