#pragma once

#include <cstddef>
#include <cstdint>
#include <memory>
#include <vector>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hash_state.h"

namespace lumesof::crypto {

/**
 * Incremental hash worker whose intermediate state can be exported and later
 * resumed, possibly in another process.
 *
 * Unlike `IHasher`, finalizing does not consume or reset the running state:
 * `final` finalizes a copy, so the hasher stays usable and can keep absorbing
 * input or export its state afterwards.
 *
 * Lifecycle: short-lived operation object created by
 * `IResumableHashScheme::createHasher()` or `resumeHasher(...)`.
 *
 * Thread safety: not thread-safe. Callers must serialize all calls on one
 * instance, including const ones.
 */
class IResumableHasher : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IResumableHasher() override = default;

  /**
   * Absorbs `data` into the running state. An empty span is a no-op.
   *
   * Throws `CryptoException(kInvalidArgument)` when the total input would
   * exceed the scheme's maximum message length.
   */
  virtual void update(ByteSpan data) = 0;

  /**
   * Returns a snapshot of the running state. The hasher is unchanged and the
   * snapshot does not observe later updates.
   */
  [[nodiscard]] virtual std::unique_ptr<IResumableHashState> exportState()
      const = 0;

  /**
   * Writes the digest of all input absorbed so far into `out` and stores the
   * byte count in `*bytesWritten` (when non-null). Finalizes a copy of the
   * running state; the hasher itself is unchanged.
   *
   * Throws `CryptoException(kBufferTooSmall)` carrying `requiredOutputSize`
   * when `out` is shorter than the digest.
   */
  virtual void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) const = 0;

  /**
   * Returns the digest of all input absorbed so far in a newly allocated
   * buffer. Same semantics as `final`.
   */
  [[nodiscard]] virtual std::vector<uint8_t> finalBytes() const = 0;
};

}  // namespace lumesof::crypto
