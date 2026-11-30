#pragma once

#include <memory>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

namespace lumesof::base::net {

/**
 * Parses and stores one or more network targets for gRPC listeners.
 *
 * This class accepts comma-separated target strings and normalizes them into
 * gRPC listen addresses. Supported target formats are:
 * - tcp://<host>:<port>
 * - unix:///<socket_path>
 * - /<socket_path> (bare Unix socket path)
 *
 * Thread safety: NetTargets is immutable after construction and is thread-safe.
 */
class NetTargets final {
 public:
  /**
   * Parses one or more comma-separated targets.
   *
   * @throws std::invalid_argument on empty input or malformed targets.
   */
  static NetTargets parse(const std::string& rawTargets);

  /**
   * Returns the number of parsed targets.
   */
  size_t count() const;

  /**
   * Returns canonical gRPC listen addresses in input order.
   *
   * TCP addresses are normalized to host:port.
   * Unix addresses are normalized to unix:///<absolute_path>.
   */
  const std::vector<std::string>& grpcListenAddresses() const;

  /**
   * Returns parsed Unix socket paths in input order.
   */
  const std::vector<std::string>& udsPaths() const;

  /**
   * Returns the primary listen address (the first parsed target).
   */
  const std::string& primaryGrpcListenAddress() const;

  /**
   * Returns the primary Unix socket path if any Unix target was configured.
   */
  std::optional<std::string> primaryUdsPath() const;

  /**
   * Returns true when at least one Unix target is configured.
   */
  bool hasUdsTargets() const;

  /**
   * Returns true when the parsed TCP targets require TLS.
   */
  bool usesTls() const;

  /**
   * Returns the first parsed target in canonical parser format.
   */
  std::string primaryCanonicalTarget() const;

  /**
   * Adds one listening port to the provided gRPC builder for each target.
   *
   * @param builder non-null gRPC server builder.
   * @param credentials non-null credentials shared across all listen targets.
   * @param serverName stable logical server identifier used in bind logs.
   * @param boundPorts optional destination for selected_port values reported by
   *     AddListeningPort() in target order.
   *
   * @throws std::invalid_argument when builder or credentials is null.
   * Binding success is finalized by BuildAndStart(); this method only enlists
   * listener addresses on the builder.
   */
  void addListeningPorts(
      grpc::ServerBuilder* builder,
      const std::shared_ptr<grpc::ServerCredentials>& credentials,
      const std::string& serverName,
      std::vector<int>* boundPorts = nullptr) const;

 private:
  NetTargets(
      std::vector<std::string> grpcListenAddresses,
      std::vector<std::string> udsPaths,
      std::optional<std::string> primaryUdsPath,
      bool usesTls);

  std::vector<std::string> grpcListenAddresses_;
  std::vector<std::string> udsPaths_;
  std::optional<std::string> primaryUdsPath_;
  bool usesTls_ = false;
};

/**
 * Normalizes a single target or already-canonical gRPC address for dial use.
 *
 * Accepts parser-format targets such as tcp://host:port and unix:///path, and
 * also accepts already-normalized TCP gRPC addresses in host:port form.
 */
absl::StatusOr<std::string> normalizeSingleGrpcTarget(
    absl::string_view rawTarget);

/**
 * Canonicalizes a single target while preserving tcp:// vs tls:// scheme.
 */
absl::StatusOr<std::string> canonicalizeSingleTarget(
    absl::string_view rawTarget);

/**
 * Builds a gRPC channel for a single target, selecting TLS when required by
 * the target scheme.
 */
absl::StatusOr<std::shared_ptr<grpc::Channel>> buildGrpcChannel(
    absl::string_view rawTarget,
    absl::string_view caCertPath = "");

/**
 * Builds an insecure gRPC channel for a single target.
 */
absl::StatusOr<std::shared_ptr<grpc::Channel>> buildInsecureGrpcChannel(
    absl::string_view rawTarget);

/**
 * Builds server credentials for the parsed target set.
 */
absl::StatusOr<std::shared_ptr<grpc::ServerCredentials>> buildServerCredentials(
    const NetTargets& targets,
    absl::string_view tlsCertPath = "",
    absl::string_view tlsKeyPath = "");

}  // namespace lumesof::base::net
