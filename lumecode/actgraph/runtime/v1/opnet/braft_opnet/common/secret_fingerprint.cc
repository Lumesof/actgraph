#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/common/secret_fingerprint.h"

#include <array>
#include <cstdint>

#include "absl/strings/str_format.h"
#include <openssl/sha.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common {

std::string secretFingerprint(const absl::string_view secret) {
  std::array<uint8_t, SHA256_DIGEST_LENGTH> digest{};
  SHA256(
      reinterpret_cast<const unsigned char*>(secret.data()),
      secret.size(),
      digest.data());
  return absl::StrFormat(
      "%02x%02x%02x%02x", digest[0], digest[1], digest[2], digest[3]);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common
