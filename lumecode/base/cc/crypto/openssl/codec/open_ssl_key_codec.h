#pragma once

#include <memory>
#include <optional>
#include <string_view>

#include "lumecode/base/cc/crypto/interfaces/codec/key_codec.h"

namespace lumesof::crypto::openssl {

class OpenSslKeyCodec final : public IKeyCodec {
 public:
  OpenSslKeyCodec() = default;

  [[nodiscard]] std::string_view objectType() const noexcept override;
  [[nodiscard]] std::string_view providerName() const noexcept override;
  [[nodiscard]] std::string_view schemeName() const noexcept override;
  [[nodiscard]] std::shared_ptr<IPrivateKey> parsePrivateKey(
      ByteSpan encoded,
      KeyFormat format,
      std::optional<ByteSpan> passphrase) const override;

  [[nodiscard]] std::shared_ptr<IPublicKey> parsePublicKey(
      ByteSpan encoded,
      KeyFormat format) const override;
};

}  // namespace lumesof::crypto::openssl
