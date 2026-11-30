#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/hash/hash.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"

namespace lumesof::crypto::openssl {

/**
 * OpenSSL-backed incremental hasher.
 */
class OpenSslHasher final : public IHasher {
 public:
  OpenSslHasher(std::string schemeName, std::string digestName);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t digestSize() const noexcept override;

  void reset() override;
  void update(ByteSpan data) override;
  void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) override;
  void digest(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override;

 private:
  [[nodiscard]] const EVP_MD* _resolveDigest() const;

  std::string schemeName_;
  std::string digestName_;
  EvpMdCtxPtr mdCtx_;
};

}  // namespace lumesof::crypto::openssl
