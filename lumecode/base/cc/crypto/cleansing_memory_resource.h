#pragma once

#include <cstddef>
#include <memory_resource>

namespace lumesof::crypto {

/**
 * PMR memory resource that scrubs memory before releasing it upstream.
 *
 * Lifecycle: non-owning wrapper around an upstream `memory_resource`.
 *
 * Thread safety: follows the thread-safety contract of the upstream resource.
 */
class CleansingMemoryResource final : public std::pmr::memory_resource {
 public:
  /**
   * Creates a cleansing resource that forwards allocations to `upstream`.
   */
  explicit CleansingMemoryResource(
      std::pmr::memory_resource* upstream =
          std::pmr::get_default_resource()) noexcept;

 protected:
  /**
   * Allocates memory through the upstream memory resource.
   */
  void* do_allocate(std::size_t bytes, std::size_t alignment) override;

  /**
   * Cleanses non-null memory and forwards deallocation upstream.
   */
  void do_deallocate(void* p, std::size_t bytes, std::size_t alignment)
      override;

  /**
   * Compares memory resources by identity.
   */
  bool do_is_equal(const std::pmr::memory_resource& other)
      const noexcept override;

 private:
  std::pmr::memory_resource* upstream_;
};

}  // namespace lumesof::crypto
