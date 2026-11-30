#pragma once

#include <memory>
#include <optional>

#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/crypto_types.h"
#include "lumecode/base/cc/crypto/interfaces/core/crypto_object.h"
#include "lumecode/base/cc/crypto/interfaces/keys/keys.h"

namespace lumesof::crypto {

/**
 * Parse surface for private/public key encodings.
 */
class IKeyCodec : public ICryptoObject {
 public:
  ~IKeyCodec() override = default;

  [[nodiscard]] virtual std::shared_ptr<IPrivateKey> parsePrivateKey(
      ByteSpan encoded,
      KeyFormat format,
      std::optional<ByteSpan> passphrase) const = 0;

  [[nodiscard]] virtual std::shared_ptr<IPublicKey> parsePublicKey(
      ByteSpan encoded,
      KeyFormat format) const = 0;
};

}  // namespace lumesof::crypto
