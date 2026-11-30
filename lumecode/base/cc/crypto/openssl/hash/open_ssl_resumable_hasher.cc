// This target compiles with OPENSSL_SUPPRESS_DEPRECATED (BUILD.bazel
// `local_defines`): SHA256_Init/Update/Final are deprecated in OpenSSL 3.0, and
// the transparent SHA256_CTX they operate on is the only OpenSSL SHA-256 state
// a caller can export. The suppression is local to this target.
#include "lumecode/base/cc/crypto/openssl/hash/open_ssl_resumable_hasher.h"

#include <cstddef>
#include <cstdint>
#include <cstring>
#include <iterator>
#include <memory>
#include <string>
#include <string_view>
#include <utility>
#include <vector>

#include <openssl/sha.h>

#include "absl/log/absl_log.h"
#include "lumecode/base/cc/crypto/crypto_exception.h"
#include "lumecode/base/cc/crypto/openssl/core/error_util.h"

namespace lumesof::crypto::openssl {
namespace {

constexpr std::string_view kProviderName = "openssl";
constexpr std::string_view kSchemeName = "SHA-256";

/** `Nh:Nl` count bits; the state counts bytes. */
constexpr unsigned kBitsPerByteShift = 3;

/** `Nl` holds the low 32 bits of the bit count, `Nh` the high 32. */
constexpr unsigned kWordShift = 32;
constexpr std::uint64_t kLowWordMask = 0xFFFFFFFFULL;

static_assert(
    std::size(SHA256_CTX{}.h) ==
        OpenSslResumableHashState::kChainingWordCount,
    "SHA256_CTX.h no longer holds eight chaining words");
static_assert(
    sizeof(SHA256_CTX{}.data) == OpenSslResumableHashState::kBlockSize,
    "SHA256_CTX.data is no longer one 64-byte block");
static_assert(
    SHA256_CBLOCK == OpenSslResumableHashState::kBlockSize,
    "SHA256_CBLOCK is no longer 64");
static_assert(
    sizeof(SHA_LONG) == sizeof(std::uint32_t),
    "SHA_LONG is no longer 32 bits");

[[noreturn]] void throwInternal(std::string_view reason) {
  ABSL_LOG(ERROR) << "SHA256_CTX invariant violated"
                  << " provider=" << kProviderName
                  << " scheme=" << kSchemeName << " reason=" << reason;
  throwCryptoError(CryptoError{
      .code = CryptoErrorCode::kInternalError,
      .message = "SHA256_CTX invariant violated: " + std::string(reason),
      .provider = std::string(kProviderName),
      .scheme = std::string(kSchemeName),
  });
}

void initContext(SHA256_CTX* ctx) {
  if (SHA256_Init(ctx) != 1) {
    throwFromOpenSsl("SHA256_Init failed", kProviderName, kSchemeName);
  }
}

}  // namespace

OpenSslResumableHasher::OpenSslResumableHasher() : ctx_{} {
  initContext(&ctx_);
}

OpenSslResumableHasher::OpenSslResumableHasher(
    const OpenSslResumableHashState& state)
    : ctx_{} {
  // SHA256_Init also sets md_len, which SHA256_Final reads.
  initContext(&ctx_);
  const OpenSslResumableHashState::ChainingWords& words =
      state.chainingWords();
  for (std::size_t i = 0; i < words.size(); ++i) {
    ctx_.h[i] = words[i];
  }
  const std::uint64_t totalBits =
      state.totalInputBytes() << kBitsPerByteShift;
  ctx_.Nl = static_cast<SHA_LONG>(totalBits & kLowWordMask);
  ctx_.Nh = static_cast<SHA_LONG>(totalBits >> kWordShift);
  const ByteSpan pending = state.pendingBlockBytes();
  // An empty span's data() may be null, and memcpy requires valid pointers
  // even for a zero count.
  if (!pending.empty()) {
    std::memcpy(ctx_.data, pending.data(), pending.size());
  }
  ctx_.num = static_cast<unsigned int>(pending.size());
}

std::string_view OpenSslResumableHasher::objectType() const noexcept {
  return "resumable-hasher";
}

std::string_view OpenSslResumableHasher::providerName() const noexcept {
  return kProviderName;
}

std::string_view OpenSslResumableHasher::schemeName() const noexcept {
  return kSchemeName;
}

void OpenSslResumableHasher::update(ByteSpan data) {
  if (data.empty()) {
    return;
  }
  const std::uint64_t remaining =
      OpenSslResumableHashState::kMaxTotalInputBytesExclusive -
      _totalInputBytes();
  if (data.size() >= remaining) {
    ABSL_LOG(WARNING) << "resumable hash update rejected"
                      << " provider=" << kProviderName
                      << " scheme=" << kSchemeName
                      << " reason=input exceeds the SHA-256 message limit";
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kInvalidArgument,
        .message = "input exceeds the SHA-256 message limit",
        .provider = std::string(kProviderName),
        .scheme = std::string(kSchemeName),
    });
  }
  if (SHA256_Update(&ctx_, data.data(), data.size()) != 1) {
    throwFromOpenSsl("SHA256_Update failed", kProviderName, kSchemeName);
  }
}

std::unique_ptr<IResumableHashState> OpenSslResumableHasher::exportState()
    const {
  if (ctx_.num >= OpenSslResumableHashState::kBlockSize) {
    throwInternal("num is not shorter than the block size");
  }
  OpenSslResumableHashState::ChainingWords words{};
  for (std::size_t i = 0; i < words.size(); ++i) {
    words[i] = ctx_.h[i];
  }
  std::vector<std::uint8_t> pending(ctx_.num);
  // An empty vector's data() may be null, and memcpy requires valid pointers
  // even for a zero count.
  if (!pending.empty()) {
    std::memcpy(pending.data(), ctx_.data, pending.size());
  }
  return std::make_unique<OpenSslResumableHashState>(
      words, _totalInputBytes(), std::move(pending));
}

void OpenSslResumableHasher::final(
    MutableByteSpan out, std::size_t* bytesWritten) const {
  if (out.size() < SHA256_DIGEST_LENGTH) {
    throwCryptoError(CryptoError{
        .code = CryptoErrorCode::kBufferTooSmall,
        .message = "digest output buffer too small",
        .provider = std::string(kProviderName),
        .scheme = std::string(kSchemeName),
        .requiredOutputSize = SHA256_DIGEST_LENGTH,
    });
  }
  // SHA256_Final pads and cleanses its context; run it on a copy so this
  // hasher keeps its running state.
  SHA256_CTX copy = ctx_;
  if (SHA256_Final(out.data(), &copy) != 1) {
    throwFromOpenSsl("SHA256_Final failed", kProviderName, kSchemeName);
  }
  if (bytesWritten != nullptr) {
    *bytesWritten = SHA256_DIGEST_LENGTH;
  }
}

std::vector<std::uint8_t> OpenSslResumableHasher::finalBytes() const {
  std::vector<std::uint8_t> output(SHA256_DIGEST_LENGTH);
  std::size_t written = 0;
  final(MutableByteSpan(output.data(), output.size()), &written);
  output.resize(written);
  return output;
}

std::uint64_t OpenSslResumableHasher::_totalInputBytes() const noexcept {
  const std::uint64_t totalBits =
      (static_cast<std::uint64_t>(ctx_.Nh) << kWordShift) |
      static_cast<std::uint64_t>(ctx_.Nl);
  return totalBits >> kBitsPerByteShift;
}

}  // namespace lumesof::crypto::openssl
