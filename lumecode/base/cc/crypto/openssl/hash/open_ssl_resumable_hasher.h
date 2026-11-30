#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <string_view>
#include <vector>

#include <openssl/sha.h>

#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hasher.h"
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hash_state.h"

namespace lumesof::crypto::openssl {

/**
 * SHA-256 resumable hasher on OpenSSL's legacy, transparent `SHA256_CTX`.
 *
 * `SHA256_CTX` is the one OpenSSL SHA-256 interface whose state a caller can
 * read and write; the EVP interface keeps its state opaque. `update` is
 * `SHA256_Update`, which dispatches at runtime to SHA-NI, AVX2 or older
 * code paths. Export reads `h`, `Nl:Nh` and the first `num` bytes of `data`;
 * resume calls `SHA256_Init` and overwrites them. `final` runs
 * `SHA256_Final` on a copy of the context. The legacy API is deprecated in
 * OpenSSL 3.0; the struct-layout known-answer tests in
 * `tests/openssl_resumable_hash_test.cc` fail if its layout or field use
 * changes under a future OpenSSL.
 *
 * Lifecycle: short-lived operation object created by
 * `OpenSslResumableHashScheme`.
 *
 * Thread safety: not thread-safe; callers serialize all calls on one instance.
 */
class OpenSslResumableHasher final : public IResumableHasher {
 public:
  /** Creates a hasher in the SHA-256 initial state. */
  OpenSslResumableHasher();

  /** Creates a hasher whose running state is `state`. */
  explicit OpenSslResumableHasher(const OpenSslResumableHashState& state);

  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view objectType() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view providerName() const noexcept override;
  /** From ICryptoObject interface. */
  [[nodiscard]] std::string_view schemeName() const noexcept override;

  /** From IResumableHasher interface. */
  void update(ByteSpan data) override;
  /** From IResumableHasher interface. */
  [[nodiscard]] std::unique_ptr<IResumableHashState> exportState()
      const override;
  /** From IResumableHasher interface. */
  void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) const override;
  /** From IResumableHasher interface. */
  [[nodiscard]] std::vector<std::uint8_t> finalBytes() const override;

 private:
  [[nodiscard]] std::uint64_t _totalInputBytes() const noexcept;

  SHA256_CTX ctx_;
};

}  // namespace lumesof::crypto::openssl
