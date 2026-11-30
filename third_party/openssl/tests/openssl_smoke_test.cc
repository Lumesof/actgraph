#include <openssl/evp.h>
#include <openssl/sha.h>

#include "gtest/gtest.h"

namespace lumesof::third_party::openssl {

TEST(OpenSslSmokeTest, exposesCryptoSymbols) {
  EXPECT_NE(EVP_sha256(), nullptr);
  EXPECT_EQ(SHA256_DIGEST_LENGTH, 32);
}

}  // namespace lumesof::third_party::openssl
