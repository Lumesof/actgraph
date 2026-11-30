#include <folly/Singleton.h>
#include <gtest/gtest.h>

int main(int argc, char** argv) {
  folly::SingletonVault::singleton()->registrationComplete();
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
