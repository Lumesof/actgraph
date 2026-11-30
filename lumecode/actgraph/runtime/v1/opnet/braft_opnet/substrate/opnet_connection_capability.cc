#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"

#include <array>
#include <cstdint>
#include <memory>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/escaping.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include <openssl/core_names.h>
#include <openssl/crypto.h>
#include <openssl/evp.h>
#include <openssl/hmac.h>
#include <openssl/kdf.h>
#include <openssl/params.h>
#include <openssl/rand.h>
#include <openssl/sha.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

constexpr size_t kSubkeySize = 32;
// 32 bytes in unpadded base64url.
constexpr size_t kNodeBindTokenMacChars = 43;

using Subkey = std::array<uint8_t, kSubkeySize>;
using Mac = std::array<uint8_t, SHA256_DIGEST_LENGTH>;

// Wipes a subkey when it leaves scope.
struct SubkeyCleanser {
  Subkey* subkey;
  ~SubkeyCleanser() {
    OPENSSL_cleanse(subkey->data(), subkey->size());
  }
};

struct KdfDeleter {
  void operator()(EVP_KDF* kdf) const {
    EVP_KDF_free(kdf);
  }
};

struct KdfCtxDeleter {
  void operator()(EVP_KDF_CTX* ctx) const {
    EVP_KDF_CTX_free(ctx);
  }
};

absl::Status validateKeyAndJob(
    const absl::string_view connectionIdKey,
    const absl::string_view jobId) {
  if (connectionIdKey.size() != kConnectionIdKeySize) {
    return absl::InvalidArgumentError(
        absl::StrFormat(
            "connection_id_key must be %d bytes", kConnectionIdKeySize));
  }
  if (jobId.empty()) {
    return absl::InvalidArgumentError("job_id must not be empty");
  }
  return absl::OkStatus();
}

// HKDF-SHA256(IKM = key, salt = job_id, info) to 32 bytes (RFC 5869).
absl::Status deriveSubkey(
    const absl::string_view connectionIdKey,
    const absl::string_view jobId,
    const absl::string_view info,
    Subkey* subkey) {
  const std::unique_ptr<EVP_KDF, KdfDeleter> kdf(
      EVP_KDF_fetch(nullptr, OSSL_KDF_NAME_HKDF, nullptr));
  if (kdf == nullptr) {
    return absl::InternalError("HKDF is unavailable");
  }
  const std::unique_ptr<EVP_KDF_CTX, KdfCtxDeleter> ctx(
      EVP_KDF_CTX_new(kdf.get()));
  if (ctx == nullptr) {
    return absl::InternalError("HKDF context allocation failed");
  }
  char digestName[] = "SHA256";
  const OSSL_PARAM params[] = {
      OSSL_PARAM_construct_utf8_string(
          OSSL_KDF_PARAM_DIGEST, digestName, 0),
      OSSL_PARAM_construct_octet_string(
          OSSL_KDF_PARAM_KEY,
          const_cast<char*>(connectionIdKey.data()),
          connectionIdKey.size()),
      OSSL_PARAM_construct_octet_string(
          OSSL_KDF_PARAM_SALT,
          const_cast<char*>(jobId.data()),
          jobId.size()),
      OSSL_PARAM_construct_octet_string(
          OSSL_KDF_PARAM_INFO,
          const_cast<char*>(info.data()),
          info.size()),
      OSSL_PARAM_construct_end(),
  };
  if (EVP_KDF_derive(ctx.get(), subkey->data(), subkey->size(), params) != 1) {
    return absl::InternalError("HKDF derivation failed");
  }
  return absl::OkStatus();
}

void appendLengthDelimited(std::string* input, const absl::string_view field) {
  const uint64_t length = field.size();
  for (int shift = 56; shift >= 0; shift -= 8) {
    input->push_back(static_cast<char>((length >> shift) & 0xFF));
  }
  input->append(field.data(), field.size());
}

void appendLengthDelimitedInteger(std::string* input, const int64_t value) {
  const uint64_t bits = static_cast<uint64_t>(value);
  std::string field;
  for (int shift = 56; shift >= 0; shift -= 8) {
    field.push_back(static_cast<char>((bits >> shift) & 0xFF));
  }
  appendLengthDelimited(input, field);
}

absl::Status hmacSha256(
    const Subkey& subkey,
    const absl::string_view input,
    Mac* mac) {
  unsigned int macLength = 0;
  const unsigned char* result = HMAC(
      EVP_sha256(),
      subkey.data(),
      static_cast<int>(subkey.size()),
      reinterpret_cast<const unsigned char*>(input.data()),
      input.size(),
      mac->data(),
      &macLength);
  if (result == nullptr || macLength != mac->size()) {
    return absl::InternalError("HMAC-SHA256 failed");
  }
  return absl::OkStatus();
}

// HMAC-SHA256 under the subkey derived for `info`, which is wiped afterwards.
absl::Status keyedMac(
    const absl::string_view connectionIdKey,
    const absl::string_view jobId,
    const absl::string_view info,
    const absl::string_view input,
    Mac* mac) {
  Subkey subkey{};
  const SubkeyCleanser cleanser{&subkey};
  const absl::Status subkeyStatus =
      deriveSubkey(connectionIdKey, jobId, info, &subkey);
  if (!subkeyStatus.ok()) {
    return subkeyStatus;
  }
  return hmacSha256(subkey, input, mac);
}

bool isBase64UrlChar(const char c) {
  return (c >= 'A' && c <= 'Z') || (c >= 'a' && c <= 'z') ||
      (c >= '0' && c <= '9') || c == '-' || c == '_';
}

}  // namespace

ScopedSecretWipe::~ScopedSecretWipe() {
  if (secret_ != nullptr && !secret_->empty()) {
    OPENSSL_cleanse(secret_->data(), secret_->size());
  }
}

absl::StatusOr<std::string> generateConnectionIdKey() {
  std::string key(kConnectionIdKeySize, '\0');
  if (RAND_bytes(
          reinterpret_cast<unsigned char*>(key.data()),
          static_cast<int>(key.size())) != 1) {
    OPENSSL_cleanse(key.data(), key.size());
    return absl::InternalError("CSPRNG failed to generate connection_id_key");
  }
  return key;
}

absl::StatusOr<std::string> deriveConnectionId(
    const absl::string_view connectionIdKey,
    const absl::string_view jobId,
    const absl::string_view nodeId,
    const absl::string_view linkRef,
    const absl::string_view portName,
    const state_machine::MultiQueueConnectionType connectionType,
    const int32_t maxConcurrency) {
  const absl::Status inputStatus = validateKeyAndJob(connectionIdKey, jobId);
  if (!inputStatus.ok()) {
    return inputStatus;
  }
  std::string input;
  appendLengthDelimited(&input, nodeId);
  appendLengthDelimited(&input, linkRef);
  appendLengthDelimited(&input, portName);
  appendLengthDelimitedInteger(&input, static_cast<int64_t>(connectionType));
  appendLengthDelimitedInteger(&input, static_cast<int64_t>(maxConcurrency));

  Mac mac{};
  const absl::Status macStatus =
      keyedMac(connectionIdKey, jobId, kConnectionIdKeyInfo, input, &mac);
  if (!macStatus.ok()) {
    return macStatus;
  }
  return absl::StrFormat(
      "%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
      mac[0], mac[1], mac[2], mac[3],
      mac[4], mac[5],
      mac[6], mac[7],
      mac[8], mac[9],
      mac[10], mac[11], mac[12], mac[13], mac[14], mac[15]);
}

absl::StatusOr<std::string> deriveNodeBindToken(
    const absl::string_view connectionIdKey,
    const absl::string_view jobId,
    const absl::string_view nodeId) {
  const absl::Status inputStatus = validateKeyAndJob(connectionIdKey, jobId);
  if (!inputStatus.ok()) {
    return inputStatus;
  }
  std::string input;
  appendLengthDelimited(&input, jobId);
  appendLengthDelimited(&input, nodeId);

  Mac mac{};
  const absl::Status macStatus =
      keyedMac(connectionIdKey, jobId, kNodeBindTokenKeyInfo, input, &mac);
  if (!macStatus.ok()) {
    return macStatus;
  }
  // absl's web-safe encoding is base64url without padding.
  return absl::StrCat(
      kNodeBindTokenPrefix,
      absl::WebSafeBase64Escape(absl::string_view(
          reinterpret_cast<const char*>(mac.data()), mac.size())));
}

absl::Status validateConnectionId(const absl::string_view connectionId) {
  return state_machine::validateUuidField("connection_id", connectionId);
}

absl::Status validateNodeBindToken(const absl::string_view nodeBindToken) {
  if (nodeBindToken.size() !=
          kNodeBindTokenPrefix.size() + kNodeBindTokenMacChars ||
      !absl::StartsWith(nodeBindToken, kNodeBindTokenPrefix)) {
    return absl::InvalidArgumentError(
        "node_bind_token must be opnb1_ followed by 43 base64url characters");
  }
  for (const char c : nodeBindToken.substr(kNodeBindTokenPrefix.size())) {
    if (!isBase64UrlChar(c)) {
      return absl::InvalidArgumentError(
          "node_bind_token must be opnb1_ followed by 43 base64url characters");
    }
  }
  return absl::OkStatus();
}

bool constantTimeEquals(
    const absl::string_view left,
    const absl::string_view right) {
  if (left.size() != right.size()) {
    return false;
  }
  if (left.empty()) {
    return true;
  }
  return CRYPTO_memcmp(left.data(), right.data(), left.size()) == 0;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
