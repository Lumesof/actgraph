#pragma once

#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/crypto_exception.h"

namespace lumesof::crypto::openssl {

/**
 * Drains the OpenSSL thread-local error queue into a formatted string.
 */
[[nodiscard]] std::string drainOpenSslErrorQueue();

/**
 * Builds a CryptoError from an operation message and OpenSSL queue details.
 */
[[nodiscard]] CryptoError makeOpenSslError(
    std::string_view operation,
    std::string_view provider = "openssl",
    std::string_view scheme = "");

/**
 * Throws a `CryptoException` built from OpenSSL queue state.
 */
[[noreturn]] void throwFromOpenSsl(
    std::string_view operation,
    std::string_view provider = "openssl",
    std::string_view scheme = "");

}  // namespace lumesof::crypto::openssl
