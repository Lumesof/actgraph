#pragma once

#include <cstddef>
#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"
#include "lumecode/base/cc/crypto/openssl/core/native_ptrs.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"

namespace lumesof::crypto::openssl {

class OpenSslDigestSigner final : public IDigestSigner {
 public:
  OpenSslDigestSigner(
      std::shared_ptr<OpenSslPrivateKey> key,
      std::shared_ptr<IHashScheme> hashScheme,
      std::string schemeName,
      std::string digestName,
      bool rsaPss);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::size_t maxSignatureSize() const noexcept override;
  void reset() override;
  void update(ByteSpan data) override;
  void final(
      MutableByteSpan out,
      std::size_t* bytesWritten) override;
  void sign(
      ByteSpan data,
      MutableByteSpan out,
      std::size_t* bytesWritten) override;

  [[nodiscard]] const IPrivateKey& privateKey() const noexcept override;
  [[nodiscard]] const IHashScheme& hashScheme() const noexcept override;

 private:
  std::shared_ptr<OpenSslPrivateKey> key_;
  std::shared_ptr<IHashScheme> hashScheme_;
  std::string schemeName_;
  std::string digestName_;
  bool rsaPss_;
  EvpMdCtxPtr mdCtx_;
};

}  // namespace lumesof::crypto::openssl
