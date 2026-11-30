#pragma once

#include <openssl/evp.h>

#include <string_view>

namespace lumesof::crypto::openssl {

/**
 * Maps a signature scheme name to the digest required by OpenSSL PKI helpers.
 *
 * Returns nullptr for schemes where OpenSSL expects no external digest
 * (currently ED25519).
 *
 * Throws `CryptoException(kUnsupportedScheme)` for unknown scheme names.
 */
const EVP_MD* digestForSignatureScheme(std::string_view schemeName);

}  // namespace lumesof::crypto::openssl
