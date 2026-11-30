#pragma once

#include <cstddef>
#include <memory>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hash_scheme.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL SHA-256 resumable hash scheme: creates `OpenSslResumableHasher`
 * instances and resumes them from serialized `ResumableHashState` payloads.
 *
 * Lifecycle: stateless descriptor returned by
 * `OpenSslProvider::getResumableHashScheme("SHA-256")`.
 *
 * Thread safety: stateless and thread-safe.
 */
class OpenSslResumableHashScheme final : public IResumableHashScheme {
 public:
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view objectType() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view providerName() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view schemeName() const noexcept override;

  /** From IResumableHashScheme interface. */
  [[nodiscard]] std::size_t digestSize() const noexcept override;
  /** From IResumableHashScheme interface. */
  [[nodiscard]] std::size_t blockSize() const noexcept override;
  /** From IResumableHashScheme interface. */
  [[nodiscard]] std::unique_ptr<IResumableHasher> createHasher()
      const override;
  /** From IResumableHashScheme interface. */
  [[nodiscard]] std::unique_ptr<IResumableHasher> resumeHasher(
      ByteSpan serializedState) const override;
};

}  // namespace lumesof::crypto::openssl
