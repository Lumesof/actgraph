#pragma once

#include <optional>
#include <stdexcept>
#include <string>
#include <utility>

#include "lumecode/base/cc/crypto/crypto_types.h"

namespace lumesof::crypto {

/**
 * Error codes used by crypto interfaces.
 */
enum class CryptoErrorCode {
  /** No error. */
  kNone,
  /** A caller argument is invalid. */
  kInvalidArgument,
  /** Caller-provided output buffer is too small. */
  kBufferTooSmall,
  /** Objects came from incompatible providers/contexts. */
  kProviderMismatch,
  /** Requested algorithm or feature is unsupported. */
  kUnsupportedScheme,
  /** Key material is invalid for the requested operation. */
  kInvalidKey,
  /** Certificate payload is malformed or invalid. */
  kInvalidCertificate,
  /** Signature is malformed. */
  kInvalidSignature,
  /** Signature or MAC verification failed. */
  kVerificationFailed,
  /** Trust anchor is not present in trust store. */
  kUntrustedRoot,
  /** Data is expired. */
  kExpired,
  /** Data is not yet valid. */
  kNotYetValid,
  /** X.509 basic constraints validation failed. */
  kBasicConstraintsViolation,
  /** X.509 key usage validation failed. */
  kKeyUsageViolation,
  /** Identity/name validation failed. */
  kNameMismatch,
  /** Authenticated decryption or authentication failed. */
  kAuthenticationFailed,
  /** Parsing failed. */
  kParseError,
  /** Encoding failed. */
  kEncodingError,
  /** Backend OpenSSL operation failed. */
  kOpenSslError,
  /** Internal invariant or unexpected error. */
  kInternalError,
};

/**
 * Structured error payload returned by crypto interfaces.
 */
struct CryptoError {
  CryptoErrorCode code = CryptoErrorCode::kNone;
  std::string message;
  std::string provider;
  std::string scheme;
  std::optional<std::size_t> requiredOutputSize;
};

/**
 * Exception type used for all crypto operation failures.
 */
class CryptoException : public std::runtime_error {
 public:
  explicit CryptoException(CryptoError error)
      : std::runtime_error(error.message), error_(std::move(error)) {}

  [[nodiscard]] const CryptoError& error() const noexcept {
    return error_;
  }

 private:
  CryptoError error_;
};

/**
 * Throws a typed crypto exception.
 */
[[noreturn]] inline void throwCryptoError(CryptoError error) {
  throw CryptoException(std::move(error));
}

}  // namespace lumesof::crypto
