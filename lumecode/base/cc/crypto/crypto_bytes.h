#pragma once

#include <cstddef>
#include <cstdint>
#include <initializer_list>
#include <iterator>
#include <memory_resource>
#include <span>
#include <vector>

#include "lumecode/base/cc/crypto/cleansing_memory_resource.h"
#include "lumecode/base/cc/crypto/crypto_types.h"

namespace lumesof::crypto {

/**
 * Secure byte container backed by cleansing PMR storage.
 *
 * Lifecycle: value type that owns secret bytes and uses the library-owned
 * cleansing memory resource for all allocations.
 *
 * Thread safety: not thread-safe for concurrent mutation.
 */
class CryptoBytes {
 public:
  using value_type = std::uint8_t;
  using size_type = std::size_t;

  /** Creates an empty secure buffer. */
  CryptoBytes();

  /** Creates a secure buffer sized to `size`. */
  explicit CryptoBytes(size_type size);

  /** Creates a secure buffer initialized from `init`. */
  CryptoBytes(std::initializer_list<value_type> init);

  CryptoBytes(const CryptoBytes&) = default;
  CryptoBytes(CryptoBytes&&) noexcept = default;
  CryptoBytes& operator=(const CryptoBytes&) = default;
  CryptoBytes& operator=(CryptoBytes&&) noexcept = default;
  ~CryptoBytes() = default;

  /** Returns the number of bytes in the buffer. */
  size_type size() const noexcept;

  /** Returns true when the buffer is empty. */
  bool empty() const noexcept;

  /** Returns mutable pointer to underlying bytes. */
  value_type* data() noexcept;

  /** Returns immutable pointer to underlying bytes. */
  const value_type* data() const noexcept;

  /** Returns mutable span over the bytes. */
  std::span<value_type> span() noexcept;

  /** Returns immutable span over the bytes. */
  std::span<const value_type> span() const noexcept;

  /** Returns mutable span aligned with crypto interface argument types. */
  MutableByteSpan mutableByteSpan() noexcept;

  /** Returns immutable span aligned with crypto interface argument types. */
  ByteSpan byteSpan() const noexcept;

  /** Explicit conversion to mutable span. */
  explicit operator MutableByteSpan() noexcept;

  /** Explicit conversion to immutable span. */
  explicit operator ByteSpan() const noexcept;

  /** Resizes the container to `size`. */
  void resize(size_type size);

  /** Resizes the container to `size` and fills new bytes with `fillValue`. */
  void resize(size_type size, value_type fillValue);

  /** Ensures storage capacity is at least `size`. */
  void reserve(size_type size);

  /** Clears the container without explicit pre-clear scrubbing. */
  void clear() noexcept;

  /** Cleanses current live bytes and clears the container. */
  void secureClear() noexcept;

  /** Appends one byte. */
  void push_back(value_type value);

  /** Returns a back-insert iterator for append-style algorithms. */
  std::back_insert_iterator<CryptoBytes> backInserter() noexcept;

  /** Mutable begin iterator. */
  auto begin() noexcept {
    return data_.begin();
  }

  /** Mutable end iterator. */
  auto end() noexcept {
    return data_.end();
  }

  /** Const begin iterator. */
  auto begin() const noexcept {
    return data_.begin();
  }

  /** Const end iterator. */
  auto end() const noexcept {
    return data_.end();
  }

 private:
  /** Returns the singleton secure memory resource. */
  static std::pmr::memory_resource* _secureResource() noexcept;

  std::pmr::vector<value_type> data_;
};

using SecureBytes = CryptoBytes;

/** Returns immutable byte span view over `bytes`. */
ByteSpan asByteSpan(const CryptoBytes& bytes) noexcept;

/** Returns mutable byte span view over `bytes`. */
MutableByteSpan asMutableByteSpan(CryptoBytes& bytes) noexcept;

/** Returns back inserter over `bytes`. */
std::back_insert_iterator<CryptoBytes> asBackInserter(
    CryptoBytes& bytes) noexcept;

}  // namespace lumesof::crypto
