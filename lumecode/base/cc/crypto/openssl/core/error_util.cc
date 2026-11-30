#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

#include <openssl/err.h>

#include <array>
#include <sstream>
#include <string>

namespace lumesof::crypto::openssl {

std::string drainOpenSslErrorQueue() {
  std::ostringstream out;
  bool first = true;
  while (const unsigned long code = ERR_get_error()) {
    std::array<char, 256> buf{};
    ERR_error_string_n(code, buf.data(), buf.size());
    if (!first) {
      out << "; ";
    }
    out << buf.data();
    first = false;
  }
  return out.str();
}

CryptoError makeOpenSslError(
    std::string_view operation,
    std::string_view provider,
    std::string_view scheme) {
  CryptoError error;
  error.code = CryptoErrorCode::kOpenSslError;
  error.provider = std::string(provider);
  error.scheme = std::string(scheme);

  std::string queueErrors = drainOpenSslErrorQueue();
  if (queueErrors.empty()) {
    error.message = std::string(operation);
  } else {
    error.message = std::string(operation) + ": " + queueErrors;
  }
  return error;
}

void throwFromOpenSsl(
    std::string_view operation,
    std::string_view provider,
    std::string_view scheme) {
  throwCryptoError(makeOpenSslError(operation, provider, scheme));
}

}  // namespace lumesof::crypto::openssl
