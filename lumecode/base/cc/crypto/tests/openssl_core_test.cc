#include "lumecode/base/cc/crypto/openssl/core/error_util.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

#include <openssl/err.h>

#include <memory>
#include <string>

#include "gtest/gtest.h"

namespace lumesof::crypto::openssl {
namespace {

TEST(OpenSslCoreTest, nativePtrFactoriesWrapAndOwnOpenSslObjects) {
  auto pkey = makeEvpPkeyPtr(EVP_PKEY_new());
  auto mdCtx = makeEvpMdCtxPtr(EVP_MD_CTX_new());
  auto cipherCtx = makeEvpCipherCtxPtr(EVP_CIPHER_CTX_new());
  auto cert = makeX509Ptr(X509_new());
  auto req = makeX509ReqPtr(X509_REQ_new());
  auto store = makeX509StorePtr(X509_STORE_new());
  auto storeCtx = makeX509StoreCtxPtr(X509_STORE_CTX_new());

  ASSERT_NE(pkey.get(), nullptr);
  ASSERT_NE(mdCtx.get(), nullptr);
  ASSERT_NE(cipherCtx.get(), nullptr);
  ASSERT_NE(cert.get(), nullptr);
  ASSERT_NE(req.get(), nullptr);
  ASSERT_NE(store.get(), nullptr);
  ASSERT_NE(storeCtx.get(), nullptr);

  auto movedPkey = std::move(pkey);
  EXPECT_EQ(pkey.get(), nullptr);
  ASSERT_NE(movedPkey.get(), nullptr);
}

TEST(OpenSslCoreTest, makeOpenSslErrorCapturesAndDrainsErrorQueue) {
  ERR_clear_error();
  EXPECT_TRUE(drainOpenSslErrorQueue().empty());

  ERR_raise(ERR_LIB_EVP, ERR_R_PASSED_NULL_PARAMETER);

  CryptoError error = makeOpenSslError("failed to initialize digest", "openssl", "SHA-256");
  EXPECT_EQ(error.code, CryptoErrorCode::kOpenSslError);
  EXPECT_EQ(error.provider, "openssl");
  EXPECT_EQ(error.scheme, "SHA-256");
  EXPECT_NE(error.message.find("failed to initialize digest"), std::string::npos);
  EXPECT_FALSE(error.message.empty());

  EXPECT_TRUE(drainOpenSslErrorQueue().empty());
}

TEST(OpenSslCoreTest, throwFromOpenSslThrowsCryptoException) {
  ERR_clear_error();
  ERR_raise(ERR_LIB_EVP, ERR_R_PASSED_NULL_PARAMETER);

  try {
    throwFromOpenSsl("mac final failed", "openssl", "HMAC-SHA256");
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kOpenSslError);
    EXPECT_EQ(ex.error().provider, "openssl");
    EXPECT_EQ(ex.error().scheme, "HMAC-SHA256");
    EXPECT_NE(ex.error().message.find("mac final failed"), std::string::npos);
  }
}

}  // namespace
}  // namespace lumesof::crypto::openssl
