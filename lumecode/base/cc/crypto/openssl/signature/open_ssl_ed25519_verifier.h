#pragma once

#include <memory>
#include <string>
#include <string_view>
#include <vector>

#include "lumecode/base/cc/crypto/interfaces/signature/signature.h"
#include "lumecode/base/cc/crypto/openssl/keys/open_ssl_public_key.h"

namespace lumesof::crypto::openssl {

class OpenSslEd25519Verifier final : public IVerifier {
 public:
  explicit OpenSslEd25519Verifier(std::shared_ptr<OpenSslPublicKey> key);

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  void reset() override;
  void update(ByteSpan data) override;
  [[nodiscard]] bool finalVerify(
      ByteSpan signature) override;
  [[nodiscard]] bool verify(
      ByteSpan data,
      ByteSpan signature) override;

 private:
  std::shared_ptr<OpenSslPublicKey> key_;
  std::vector<uint8_t> pending_;
};

}  // namespace lumesof::crypto::openssl
