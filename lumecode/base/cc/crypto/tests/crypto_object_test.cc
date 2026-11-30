#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"

#include <string>
#include <string_view>

#include "gtest/gtest.h"

namespace lumesof::crypto {
namespace {

/**
 * Minimal test object implementation for scheme verification tests.
 *
 * Thread safety: immutable and thread-safe.
 */
class FakeObject final : public ICryptoObject {
 public:
  explicit FakeObject(std::string scheme) : scheme_(std::move(scheme)) {}

  [[nodiscard]] std::string_view objectType() const noexcept override {
    return "fake-object";
  }

  [[nodiscard]] std::string_view providerName() const noexcept override {
    return "fake-provider";
  }

  [[nodiscard]] std::string_view schemeName() const noexcept override {
    return scheme_;
  }

 private:
  std::string scheme_;
};

TEST(CryptoObjectTest, verifySchemeSucceedsOnMatch) {
  FakeObject object("SHA-256");
  EXPECT_NO_THROW(verifyScheme(object, "SHA-256"));
}

TEST(CryptoObjectTest, verifySchemeFailsOnMismatch) {
  FakeObject object("SHA-512");
  try {
    verifyScheme(object, "SHA-256");
    FAIL() << "expected CryptoException";
  } catch (const CryptoException& ex) {
    EXPECT_EQ(ex.error().code, CryptoErrorCode::kInvalidArgument);
    EXPECT_EQ(ex.error().message, "scheme mismatch");
    EXPECT_EQ(ex.error().provider, "fake-provider");
    EXPECT_EQ(ex.error().scheme, "SHA-512");
  }
}

TEST(CryptoObjectTest, identityAccessorsReturnExpectedValues) {
  FakeObject object("AES-256-GCM");
  EXPECT_EQ(object.objectType(), "fake-object");
  EXPECT_EQ(object.providerName(), "fake-provider");
  EXPECT_EQ(object.schemeName(), "AES-256-GCM");
}

}  // namespace
}  // namespace lumesof::crypto
