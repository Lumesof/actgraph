#pragma once

#include <memory>

namespace lumesof::crypto {
class ICryptoProvider;
}  // namespace lumesof::crypto

namespace lumesof::crypto {

/**
 * Sets the process bootstrap provider used by `Crypto` on first construction.
 *
 * Passing null clears any previously configured bootstrap provider.
 */
void setBootstrapCryptoProvider(std::unique_ptr<ICryptoProvider>&& provider);

/**
 * Consumes the configured bootstrap provider.
 *
 * Intended for `Crypto` singleton initialization. Returns null when no
 * bootstrap override is configured.
 */
std::unique_ptr<ICryptoProvider> takeBootstrapCryptoProvider();

}  // namespace lumesof::crypto
