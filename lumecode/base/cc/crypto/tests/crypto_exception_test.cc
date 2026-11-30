#include "lumecode/base/cc/crypto/crypto_exception.h"

#include <string>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

TEST(CryptoExceptionTest, cryptoExceptionCarriesStructuredError) {
  CryptoError error{
      .code = CryptoErrorCode::kInvalidArgument,
      .message = "bad argument",
      .provider = "test-provider",
      .scheme = "test-scheme",
      .requiredOutputSize = 42,
  };

  try {
    throw CryptoException(error);
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInvalidArgument);
    EXPECT_EQ(ex.error().message, "bad argument");
    EXPECT_EQ(ex.error().provider, "test-provider");
    EXPECT_EQ(ex.error().scheme, "test-scheme");
    ASSERT_TRUE(ex.error().requiredOutputSize.has_value());
    EXPECT_EQ(*ex.error().requiredOutputSize, 42);
    EXPECT_EQ(std::string(ex.what()), "bad argument");
  }
}

TEST(CryptoExceptionTest, throwCryptoErrorThrowsCryptoException) {
  try {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInternalError,
        .message = "failure",
    });
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInternalError);
    EXPECT_EQ(ex.error().message, "failure");
  }
}

}  // namespace
}  // namespace lumesof::crypto
