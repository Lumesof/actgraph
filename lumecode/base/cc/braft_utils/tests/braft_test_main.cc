#include <butil/at_exit.h>
#include <gtest/gtest.h>

int main(int argc, char** argv) {
  butil::AtExitManager atExitManager;
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
