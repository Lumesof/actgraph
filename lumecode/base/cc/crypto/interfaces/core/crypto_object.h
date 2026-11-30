#pragma once

#include <string_view>

#include "lumecode/base/cc/crypto/crypto_exception.h"

namespace lumesof::crypto {

/**
 * Base identity contract for crypto objects.
 *
 * Lifecycle: polymorphic interface implemented by provider-owned objects.
 *
 * Thread safety: immutable identity methods should be thread-safe; concrete
 * implementations must document any additional synchronization requirements.
 */
class ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  virtual ~ICryptoObject() = default;

  /** Returns stable object-kind identity (for example: `hasher`, `aead-cipher`). */
  [[nodiscard]] virtual std::string_view objectType() const noexcept = 0;

  /** Returns provider identity associated with this object. */
  [[nodiscard]] virtual std::string_view providerName() const noexcept = 0;

  /** Returns canonical scheme identity implemented by this object. */
  [[nodiscard]] virtual std::string_view schemeName() const noexcept = 0;
};

/**
 * Verifies that `obj` reports the expected canonical scheme name.
 */
inline void verifyScheme(const ICryptoObject& obj, std::string_view expected) {
  if (obj.schemeName() == expected) {
    return;
  }

  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kInvalidArgument,
      .message = "scheme mismatch",
      .provider = std::string(obj.providerName()),
      .scheme = std::string(obj.schemeName()),
  });
}

}  // namespace lumesof::crypto
