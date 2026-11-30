#include "lumecode/base/cc/crypto/crypto_bytes.h"

#include <cstddef>
#include <memory_resource>
#include <vector>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

/**
 * Counting upstream resource used to validate deallocation forwarding.
 *
 * Thread safety: test-only and not thread-safe.
 */
class CountingResource final : public std::pmr::memory_resource {
 public:
  [[nodiscard]] int deallocateCount() const {
    return deallocateCount_;
  }

 protected:
  void* do_allocate(std::size_t bytes, std::size_t alignment) override {
    return std::pmr::new_delete_resource()->allocate(bytes, alignment);
  }

  void do_deallocate(
      void* p, std::size_t bytes, std::size_t alignment) override {
    ++deallocateCount_;
    std::pmr::new_delete_resource()->deallocate(p, bytes, alignment);
  }

  [[nodiscard]] bool do_is_equal(
      const std::pmr::memory_resource& other) const noexcept override {
    return this == &other;
  }

 private:
  int deallocateCount_ = 0;
};

TEST(CryptoBytesTest, cleansingResourceHandlesNullAndZero) {
  CountingResource upstream;
  CleansingMemoryResource resource(&upstream);

  void* external = std::pmr::new_delete_resource()->allocate(
      16, alignof(std::max_align_t));
  ASSERT_NE(external, nullptr);
  resource.deallocate(external, 0, alignof(std::max_align_t));
  std::pmr::new_delete_resource()->deallocate(
      external, 16, alignof(std::max_align_t));

  EXPECT_EQ(upstream.deallocateCount(), 0);

  void* p = resource.allocate(32, alignof(std::max_align_t));
  ASSERT_NE(p, nullptr);
  resource.deallocate(p, 32, alignof(std::max_align_t));
  EXPECT_EQ(upstream.deallocateCount(), 1);
}

TEST(CryptoBytesTest, spanAdaptersAndBackInserterWork) {
  CryptoBytes bytes;
  EXPECT_TRUE(bytes.empty());

  bytes.resize(3, 0);
  MutableByteSpan writable = bytes.mutableByteSpan();
  writable[0] = 1;
  writable[1] = 2;
  writable[2] = 3;

  ByteSpan readable = asByteSpan(bytes);
  ASSERT_EQ(readable.size(), 3);
  EXPECT_EQ(readable[0], 1);
  EXPECT_EQ(readable[1], 2);
  EXPECT_EQ(readable[2], 3);

  auto inserter = asBackInserter(bytes);
  *inserter = 4;
  *inserter = 5;

  readable = bytes.byteSpan();
  ASSERT_EQ(readable.size(), 5);
  EXPECT_EQ(readable[3], 4);
  EXPECT_EQ(readable[4], 5);
}

TEST(CryptoBytesTest, secureClearEmptiesContainer) {
  CryptoBytes bytes({10, 11, 12, 13});
  ASSERT_FALSE(bytes.empty());

  bytes.secureClear();

  EXPECT_TRUE(bytes.empty());
  EXPECT_EQ(bytes.size(), 0);
}

}  // namespace
}  // namespace lumesof::crypto
