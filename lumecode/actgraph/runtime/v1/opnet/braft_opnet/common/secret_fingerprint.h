#pragma once

#include <string>

#include "absl/strings/string_view.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common {

/**
 * A short non-reversible fingerprint of a secret for logs and errors
 * (substrate design §16): the first 8 hex characters of SHA-256 of `secret`.
 * Connection IDs and node bind tokens never appear in a log line, an error
 * or a metric; this does. The Python sync client computes the same value
 * (`hashlib.sha256(secret).hexdigest()[:8]`).
 *
 * Thread safety: stateless and thread-safe.
 */
std::string secretFingerprint(absl::string_view secret);

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::common
