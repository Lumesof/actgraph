#pragma once

#include <cstddef>
#include <memory>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/hash/resumable_hasher.h"

namespace lumesof::crypto {

/**
 * Immutable resumable hash scheme: creates resumable hashers and resumes them
 * from serialized state.
 *
 * Lifecycle: provider-owned singleton-like scheme descriptor.
 *
 * Thread safety: thread-safe. All methods are const and may be called
 * concurrently; the hashers they return are independent objects.
 */
class IResumableHashScheme : public ICryptoObject {
 public:
  /** Virtual destructor for interface cleanup. */
  ~IResumableHashScheme() override = default;

  /** Returns digest length in bytes for this scheme. */
  [[nodiscard]] virtual std::size_t digestSize() const noexcept = 0;

  /** Returns the compression block length in bytes for this scheme. */
  [[nodiscard]] virtual std::size_t blockSize() const noexcept = 0;

  /** Creates a resumable hasher in the scheme's initial state. */
  [[nodiscard]] virtual std::unique_ptr<IResumableHasher> createHasher()
      const = 0;

  /**
   * Creates a resumable hasher whose running state is `serializedState`, the
   * output of `IResumableHashState::serialize` from any process.
   *
   * Throws `CryptoException(kParseError)` for any state it cannot resume
   * from: bytes that do not parse, a state of another scheme, or a state that
   * violates the scheme's invariants. An empty span is not the initial state;
   * use `createHasher()` for that.
   */
  [[nodiscard]] virtual std::unique_ptr<IResumableHasher> resumeHasher(
      ByteSpan serializedState) const = 0;
};

}  // namespace lumesof::crypto
