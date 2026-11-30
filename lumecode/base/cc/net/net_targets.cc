#include "lumecode/base/cc/net/net_targets.h"

#include <cctype>
#include <charconv>
#include <cstdlib>
#include <fstream>
#include <optional>
#include <stdexcept>
#include <string>
#include <unordered_set>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <glog/logging.h>
#include "rules_cc/cc/runfiles/runfiles.h"

namespace lumesof::base::net {
namespace internal {

/**
 * Parses and normalizes a single network target.
 */
class NetTarget final {
 public:
  static NetTarget parse(const std::string& rawTarget) {
    const std::string trimmedTarget = trim(rawTarget);
    if (trimmedTarget.empty()) {
      throw std::invalid_argument("target must be provided");
    }

    if (trimmedTarget[0] == '/') {
      return fromUnixPath(trimmedTarget);
    }

    if (startsWith(trimmedTarget, "unix:///")) {
      std::string pathSuffix = trimmedTarget.substr(8);
      const size_t firstNonSlash = pathSuffix.find_first_not_of('/');
      if (firstNonSlash == std::string::npos) {
        throw std::invalid_argument(
            "unix target must include a socket path");
      }
      pathSuffix = pathSuffix.substr(firstNonSlash);
      return fromUnixPath("/" + pathSuffix);
    }

    if (startsWith(trimmedTarget, "unix:")) {
      throw std::invalid_argument("unix target must start with unix:///");
    }

    bool isTls = false;
    std::string rest;
    if (startsWith(trimmedTarget, "tcp://")) {
      rest = trimmedTarget.substr(6);
    } else if (startsWith(trimmedTarget, "tls://")) {
      rest = trimmedTarget.substr(6);
      isTls = true;
    } else {
      throw std::invalid_argument(
          "target must start with tcp://, tls://, or unix:///");
    }
    const size_t lastColon = rest.rfind(':');
    if (lastColon == std::string::npos || lastColon == 0 ||
        lastColon == rest.size() - 1) {
      throw std::invalid_argument(
          "target must be host:port or unix:///path");
    }

    const std::string host = rest.substr(0, lastColon);
    const std::string portText = rest.substr(lastColon + 1);
    int port = 0;
    const char* begin = portText.data();
    const char* end = begin + portText.size();
    const std::from_chars_result parseResult = std::from_chars(begin, end, port);
    if (parseResult.ec != std::errc() || parseResult.ptr != end) {
      throw std::invalid_argument("target must include a valid port");
    }
    if (port < 0 || port > 65535) {
      throw std::invalid_argument("target port must be in range 0..65535");
    }

    return NetTarget(
        host + ":" + std::to_string(port),
        std::nullopt,
        isTls);
  }

  const std::string& grpcListenAddress() const {
    return grpcListenAddress_;
  }

  const std::optional<std::string>& udsPath() const {
    return udsPath_;
  }

  bool isTls() const {
    return isTls_;
  }

 private:
  static NetTarget fromUnixPath(const std::string& unixPath) {
    return NetTarget("unix://" + unixPath, unixPath);
  }

  static std::string trim(const std::string& value) {
    size_t begin = 0;
    while (begin < value.size() &&
           std::isspace(static_cast<unsigned char>(value[begin]))) {
      ++begin;
    }

    size_t end = value.size();
    while (end > begin &&
           std::isspace(static_cast<unsigned char>(value[end - 1]))) {
      --end;
    }

    return value.substr(begin, end - begin);
  }

  static bool startsWith(
      const std::string& value, const std::string& prefix) {
    return value.rfind(prefix, 0) == 0;
  }

  NetTarget(
      std::string grpcListenAddress,
      std::optional<std::string> udsPath,
      const bool isTls = false)
      : grpcListenAddress_(std::move(grpcListenAddress)),
        udsPath_(std::move(udsPath)),
        isTls_(isTls) {}

  std::string grpcListenAddress_;
  std::optional<std::string> udsPath_;
  bool isTls_ = false;
};

}  // namespace internal

namespace {

using ::rules_cc::cc::runfiles::Runfiles;

constexpr absl::string_view kDefaultClientCaBundleRunfilePath =
    "lumecode/tls/roots/lumesof_roots.pem";

absl::Status statusFromException(const std::invalid_argument& exception) {
  return absl::InvalidArgumentError(exception.what());
}

std::string normalizeRawSingleTarget(const absl::string_view rawTarget) {
  const std::string cleanedTarget(rawTarget);
  if (
      cleanedTarget.rfind("tcp://", 0) == 0 ||
      cleanedTarget.rfind("tls://", 0) == 0 ||
      cleanedTarget.rfind("unix:///", 0) == 0 ||
      (!cleanedTarget.empty() && cleanedTarget[0] == '/')) {
    return cleanedTarget;
  }
  return "tcp://" + cleanedTarget;
}

absl::StatusOr<std::string> readPemFile(
    const absl::string_view filePath,
    const absl::string_view label) {
  const std::string cleanedPath(filePath);
  if (cleanedPath.empty()) {
    return absl::InvalidArgumentError(
        std::string(label) + " must be provided for tls:// targets");
  }
  std::ifstream input(cleanedPath);
  if (!input.is_open()) {
    return absl::InvalidArgumentError(
        std::string(label) + " could not be opened: " + cleanedPath);
  }
  return std::string(
      std::istreambuf_iterator<char>(input),
      std::istreambuf_iterator<char>());
}

absl::StatusOr<std::string> resolveDefaultClientCaBundlePath() {
  std::vector<std::string> candidates;
  std::string runfilesError;
  std::unique_ptr<Runfiles> runfiles(Runfiles::Create("", &runfilesError));
  for (const std::string& runfilePath :
       {std::string("_main/") + std::string(kDefaultClientCaBundleRunfilePath),
        std::string(kDefaultClientCaBundleRunfilePath)}) {
    if (runfiles != nullptr) {
      const std::string resolved = runfiles->Rlocation(runfilePath);
      if (!resolved.empty()) {
        candidates.push_back(resolved);
      }
    }
    const char* runfilesDir = std::getenv("RUNFILES_DIR");
    if (runfilesDir != nullptr && runfilesDir[0] != '\0') {
      candidates.push_back(std::string(runfilesDir) + "/" + runfilePath);
    }
    const char* testSrcDir = std::getenv("TEST_SRCDIR");
    if (testSrcDir != nullptr && testSrcDir[0] != '\0') {
      candidates.push_back(std::string(testSrcDir) + "/" + runfilePath);
    }
  }
  candidates.push_back(std::string(kDefaultClientCaBundleRunfilePath));
  for (const std::string& candidate : candidates) {
    std::ifstream input(candidate);
    if (input.is_open()) {
      return candidate;
    }
  }
  std::string joined;
  for (size_t i = 0; i < candidates.size(); ++i) {
    if (i > 0) {
      joined += ", ";
    }
    joined += candidates[i];
  }
  if (!runfilesError.empty()) {
    return absl::InvalidArgumentError(
        "default client CA bundle not found; runfiles error: " + runfilesError +
        "; checked: " + joined);
  }
  return absl::InvalidArgumentError(
      "default client CA bundle not found; checked: " + joined);
}

}  // namespace

NetTargets NetTargets::parse(const std::string& rawTargets) {
  const std::string targetsText = rawTargets;
  if (targetsText.empty()) {
    throw std::invalid_argument("targets must be provided");
  }

  std::vector<std::string> grpcListenAddresses;
  std::vector<std::string> udsPaths;
  std::optional<std::string> primaryUdsPath;
  std::unordered_set<std::string> seenAddresses;
  bool sawPlaintextTcp = false;
  bool sawTlsTcp = false;
  bool sawUds = false;

  size_t start = 0;
  while (start <= targetsText.size()) {
    const size_t comma = targetsText.find(',', start);
    const size_t end =
        (comma == std::string::npos) ? targetsText.size() : comma;
    const std::string segment = targetsText.substr(start, end - start);

    const internal::NetTarget target = internal::NetTarget::parse(segment);
    const std::string& listenAddress = target.grpcListenAddress();
    if (!seenAddresses.insert(listenAddress).second) {
      throw std::invalid_argument(
          "duplicate target is not allowed: " + listenAddress);
    }

    grpcListenAddresses.push_back(listenAddress);
    if (target.udsPath().has_value()) {
      sawUds = true;
      udsPaths.push_back(*target.udsPath());
      if (!primaryUdsPath.has_value()) {
        primaryUdsPath = *target.udsPath();
      }
    } else if (target.isTls()) {
      sawTlsTcp = true;
    } else {
      sawPlaintextTcp = true;
    }

    if (comma == std::string::npos) {
      break;
    }
    start = comma + 1;
  }

  if (grpcListenAddresses.empty()) {
    throw std::invalid_argument("targets must include at least one target");
  }
  if (sawTlsTcp && (sawPlaintextTcp || sawUds)) {
    throw std::invalid_argument(
        "tls:// targets cannot be mixed with plaintext TCP or Unix targets");
  }

  return NetTargets(
      std::move(grpcListenAddresses),
      std::move(udsPaths),
      primaryUdsPath,
      sawTlsTcp);
}

size_t NetTargets::count() const {
  return grpcListenAddresses_.size();
}

const std::vector<std::string>& NetTargets::grpcListenAddresses() const {
  return grpcListenAddresses_;
}

const std::vector<std::string>& NetTargets::udsPaths() const {
  return udsPaths_;
}

const std::string& NetTargets::primaryGrpcListenAddress() const {
  return grpcListenAddresses_.at(0);
}

std::optional<std::string> NetTargets::primaryUdsPath() const {
  return primaryUdsPath_;
}

bool NetTargets::hasUdsTargets() const {
  return !udsPaths_.empty();
}

bool NetTargets::usesTls() const {
  return usesTls_;
}

std::string NetTargets::primaryCanonicalTarget() const {
  if (primaryUdsPath_.has_value()) {
    return "unix://" + *primaryUdsPath_;
  }
  return std::string(usesTls_ ? "tls://" : "tcp://") +
      primaryGrpcListenAddress();
}

void NetTargets::addListeningPorts(
    grpc::ServerBuilder* builder,
    const std::shared_ptr<grpc::ServerCredentials>& credentials,
    const std::string& serverName,
    std::vector<int>* boundPorts) const {
  if (builder == nullptr) {
    throw std::invalid_argument("builder must not be null");
  }
  if (credentials == nullptr) {
    throw std::invalid_argument("credentials must not be null");
  }
  if (serverName.empty()) {
    throw std::invalid_argument("serverName must not be empty");
  }

  for (const std::string& listenAddress : grpcListenAddresses_) {
    LOG(INFO) << "[net-targets] server_name=" << serverName
              << " bind_begin address=" << listenAddress;
    // Per gRPC C++ API, selected_port is populated by BuildAndStart(), not
    // during AddListeningPort().
    int selectedPort = 0;
    builder->AddListeningPort(listenAddress, credentials, &selectedPort);
    LOG(INFO) << "[net-targets] server_name=" << serverName
              << " bind_registered address=" << listenAddress
              << " selected_port_pre_start=" << selectedPort;
    if (boundPorts != nullptr) {
      boundPorts->push_back(selectedPort);
    }
  }
}

NetTargets::NetTargets(
    std::vector<std::string> grpcListenAddresses,
    std::vector<std::string> udsPaths,
    std::optional<std::string> primaryUdsPath,
    const bool usesTls)
    : grpcListenAddresses_(std::move(grpcListenAddresses)),
      udsPaths_(std::move(udsPaths)),
      primaryUdsPath_(std::move(primaryUdsPath)),
      usesTls_(usesTls) {}

absl::StatusOr<std::string> canonicalizeSingleTarget(
    const absl::string_view rawTarget) {
  try {
    const NetTargets parsedTargets = NetTargets::parse(
        normalizeRawSingleTarget(rawTarget));
    if (parsedTargets.count() != 1) {
      return absl::InvalidArgumentError(
          "target must contain exactly one address");
    }
    return parsedTargets.primaryCanonicalTarget();
  } catch (const std::invalid_argument& exception) {
    return statusFromException(exception);
  }
}

absl::StatusOr<std::string> normalizeSingleGrpcTarget(
    const absl::string_view rawTarget) {
  try {
    const NetTargets parsedTargets = NetTargets::parse(
        normalizeRawSingleTarget(rawTarget));
    if (parsedTargets.count() != 1) {
      return absl::InvalidArgumentError(
          "target must contain exactly one address");
    }
    return parsedTargets.primaryGrpcListenAddress();
  } catch (const std::invalid_argument& exception) {
    return statusFromException(exception);
  }
}

absl::StatusOr<std::shared_ptr<grpc::Channel>> buildGrpcChannel(
    const absl::string_view rawTarget,
    const absl::string_view caCertPath) {
  const absl::StatusOr<std::string> canonicalTarget =
      canonicalizeSingleTarget(rawTarget);
  if (!canonicalTarget.ok()) {
    return canonicalTarget.status();
  }
  try {
    const NetTargets parsedTargets = NetTargets::parse(*canonicalTarget);
    if (parsedTargets.usesTls()) {
      std::string resolvedCaCertPath;
      if (caCertPath.empty()) {
        const absl::StatusOr<std::string> defaultCaBundlePath =
            resolveDefaultClientCaBundlePath();
        if (!defaultCaBundlePath.ok()) {
          return defaultCaBundlePath.status();
        }
        resolvedCaCertPath = *defaultCaBundlePath;
      } else {
        resolvedCaCertPath = std::string(caCertPath);
      }
      const absl::StatusOr<std::string> pemRootCerts =
          readPemFile(resolvedCaCertPath, "caCertPath");
      if (!pemRootCerts.ok()) {
        return pemRootCerts.status();
      }
      grpc::SslCredentialsOptions options;
      options.pem_root_certs = *pemRootCerts;
      return ::grpc::CreateChannel(
          parsedTargets.primaryGrpcListenAddress(),
          ::grpc::SslCredentials(options));
    }
    return ::grpc::CreateChannel(
        parsedTargets.primaryGrpcListenAddress(),
        ::grpc::InsecureChannelCredentials());
  } catch (const std::invalid_argument& exception) {
    return statusFromException(exception);
  }
}

absl::StatusOr<std::shared_ptr<grpc::Channel>> buildInsecureGrpcChannel(
    const absl::string_view rawTarget) {
  return buildGrpcChannel(rawTarget, "");
}

absl::StatusOr<std::shared_ptr<grpc::ServerCredentials>> buildServerCredentials(
    const NetTargets& targets,
    const absl::string_view tlsCertPath,
    const absl::string_view tlsKeyPath) {
  if (!targets.usesTls()) {
    return grpc::InsecureServerCredentials();
  }
  const absl::StatusOr<std::string> certPem =
      readPemFile(tlsCertPath, "tlsCertPath");
  if (!certPem.ok()) {
    return certPem.status();
  }
  const absl::StatusOr<std::string> keyPem =
      readPemFile(tlsKeyPath, "tlsKeyPath");
  if (!keyPem.ok()) {
    return keyPem.status();
  }
  grpc::SslServerCredentialsOptions::PemKeyCertPair keyCertPair;
  keyCertPair.private_key = *keyPem;
  keyCertPair.cert_chain = *certPem;
  grpc::SslServerCredentialsOptions options;
  options.pem_key_cert_pairs.push_back(keyCertPair);
  return grpc::SslServerCredentials(options);
}

}  // namespace lumesof::base::net
