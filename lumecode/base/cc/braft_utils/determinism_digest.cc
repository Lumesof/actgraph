#include "lumecode/base/cc/braft_utils/determinism_digest.h"

#include <array>
#include <string>

#include "absl/status/status.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/message.h>
#include <openssl/sha.h>

namespace lumesof::braft_utils {

absl::StatusOr<std::string> computeDeterminismDigest(const absl::string_view bytes) {
  std::array<unsigned char, SHA256_DIGEST_LENGTH> digest{};
  if (SHA256(
          reinterpret_cast<const unsigned char*>(bytes.data()),
          bytes.size(),
          digest.data()) == nullptr) {
    return absl::InternalError("SHA256() returned null");
  }

  static constexpr char kHexDigits[] = "0123456789abcdef";
  std::string hex;
  hex.reserve(SHA256_DIGEST_LENGTH * 2);
  for (const unsigned char byte : digest) {
    hex.push_back(kHexDigits[(byte >> 4) & 0x0F]);
    hex.push_back(kHexDigits[byte & 0x0F]);
  }
  return hex;
}

absl::StatusOr<std::string> computeDeterminismDigestForProto(
    const google::protobuf::Message& message) {
  const size_t size = message.ByteSizeLong();
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream outputStream(bytes.data(), size);
  google::protobuf::io::CodedOutputStream codedOutput(&outputStream);
  codedOutput.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&codedOutput)) {
    return absl::InternalError("failed to serialize message deterministically");
  }
  if (codedOutput.HadError()) {
    return absl::InternalError("coded output stream reported an error");
  }
  return computeDeterminismDigest(bytes);
}

}  // namespace lumesof::braft_utils
