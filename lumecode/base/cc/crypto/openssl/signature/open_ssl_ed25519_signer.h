#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_private_key.h"

namespace lumesof::crypto::openssl {

class OpenSslEd25519Signer final : public ISigner {
 public:
  explicit OpenSslEd25519Signer(std::shared_ptr<OpenSslPrivateKey> key);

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

 private:
  std::shared_ptr<OpenSslPrivateKey> key_;
  std::vector<uint8_t> pending_;
};

}  // namespace lumesof::crypto::openssl
