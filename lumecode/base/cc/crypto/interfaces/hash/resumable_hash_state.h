#pragma once

#include <cstddef>
#include <cstdint>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"

namespace lumesof::crypto {

/**
 * Exported intermediate state of a resumable hash.
 *
 * The state is a value snapshot: it does not track the hasher that produced
 * it. Its serialized form is the scheme's documented state encoding (for
 * the OpenSSL provider, a serialized `lumesof.crypto.v1.ResumableHashState`),
 * which `IResumableHashScheme::resumeHasher` accepts in any process. This
 * interface speaks bytes only; it never exposes the encoding's schema types.
 *
 * Lifecycle: returned by `IResumableHasher::exportState()`; independent of the
 * hasher afterwards and may outlive it.
 *
 * Thread safety: immutable after construction; const methods are safe to call
 * concurrently.
 */
class IResumableHashState : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IResumableHashState() override = default;

  /**
   * Serializes the state into `out` and stores the byte count in
   * `*bytesWritten` (when non-null).
   *
   * Throws `CryptoException(kBufferTooSmall)` carrying `requiredOutputSize`
   * when `out` is shorter than the encoding, and
   * `CryptoException(kEncodingError)` when the state cannot be encoded.
   */
  virtual void serialize(
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /**
   * Returns the serialized state in a newly allocated buffer.
   *
   * Same encoding and failures as `serialize`, without the buffer sizing.
   */
  [[nodiscard]] virtual std::vector<uint8_t> serializeBytes() const = 0;
};

}  // namespace lumesof::crypto
