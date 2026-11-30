#include "lumecode/base/cc/crypto/cleansing_memory_resource.h"

#include <openssl/crypto.h>

namespace lumesof::crypto {

CleansingMemoryResource::CleansingMemoryResource(
    std::pmr::memory_resource* upstream) noexcept
    : upstream_(upstream == nullptr ? std::pmr::get_default_resource()
                                    : upstream) {}

void* CleansingMemoryResource::do_allocate(
    std::size_t bytes, std::size_t alignment) {
  return upstream_->allocate(bytes, alignment);
}

void CleansingMemoryResource::do_deallocate(
    void* p, std::size_t bytes, std::size_t alignment) {
  if (p == nullptr || bytes == 0) {
    return;
  }
  OPENSSL_cleanse(p, bytes);
  upstream_->deallocate(p, bytes, alignment);
}

bool CleansingMemoryResource::do_is_equal(
    const std::pmr::memory_resource& other) const noexcept {
  return this == &other;
}

}  // namespace lumesof::crypto
