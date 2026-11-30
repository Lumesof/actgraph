#include "lumecode/base/cc/crypto/provider_bootstrap.h"

#include <mutex>
#include <utility>

#include "lumecode/base/cc/crypto/interfaces/core/crypto_provider.h"

namespace lumesof::crypto {
namespace {

std::mutex gBootstrapProviderMutex;
std::unique_ptr<ICryptoProvider> gBootstrapProvider;

}  // namespace

void setBootstrapCryptoProvider(std::unique_ptr<ICryptoProvider>&& provider) {
  std::lock_guard<std::mutex> lock(gBootstrapProviderMutex);
  gBootstrapProvider = std::move(provider);
}

std::unique_ptr<ICryptoProvider> takeBootstrapCryptoProvider() {
  std::lock_guard<std::mutex> lock(gBootstrapProviderMutex);
  return std::move(gBootstrapProvider);
}

}  // namespace lumesof::crypto
