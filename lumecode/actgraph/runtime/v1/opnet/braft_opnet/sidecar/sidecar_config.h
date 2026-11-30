#pragma once

#include <cstdint>
#include <string>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Default bounded grace window for the ordered SIGTERM shutdown sequence.
 *
 * Must stay shorter than the Pod termination grace period so the sidecar
 * finishes on its own terms instead of being SIGKILLed mid-drain.
 *
 * Independent of the substrate's long-poll window: shutdown cancels the
 * dequeue and gather long polls its delivery pumps are parked in, so the pumps
 * return at once however long the substrate would have held them. See section
 * 12.7 of BRAFT_OPNET_CPP_SIDECAR_DESIGN.md.
 */
constexpr int64_t kDefaultSidecarShutdownGraceMillis = 15000;

/**
 * How long one substrate data-plane operation keeps retrying a retryable
 * failure (substrate design §7): an election (3-4 s seen) plus the new
 * leader's log replay (15 s and more seen).
 */
constexpr int64_t kDefaultDataPlaneRetryBudgetMillis = 60000;
// First and largest wait between the reconnects of one operation.
constexpr int64_t kDefaultDataPlaneRetryInitialBackoffMillis = 10;
constexpr int64_t kDefaultDataPlaneRetryMaxBackoffMillis = 1000;

/**
 * The substrate's redelivery lease (the OpNet server's
 * `--pending-ack-max-duration-millis`); Flow Server renders the cluster's
 * value. The sidecar holds no lease of its own: renewal belongs to the
 * operator SDK. It checks only that its data-plane retry budget outlasts one
 * lease, so an operation rides out a failover the lease itself survives.
 * Renewals are not bounded by the lease on this hop: the SDK bounds only its
 * stream write, and the sidecar forwards the extend under this budget, so a
 * renewal may be retried past its lease (the substrate then answers NotFound,
 * which is harmless).
 */
constexpr int64_t kDefaultDeliveryLeaseMillis = 10000;

/**
 * Total time the nackAll of every consumer gets after an operator Ack stream
 * reset or at shutdown (sidecar design §8.4). Well inside the shutdown grace:
 * a consumer not nacked in time is released by its ack window instead.
 */
constexpr int64_t kDefaultStreamResetNackAllBudgetMillis = 2000;

/**
 * Immutable runtime configuration for the braft OpNet C++ sidecar.
 *
 * Lifecycle:
 * - Constructed once from CLI flags at process startup.
 * - Passed by value to runtime components that should not mutate it.
 *
 * Thread safety:
 * - This type is value-only data and is safe for concurrent reads.
 */
struct SidecarConfig {
  // Operator-facing sidecar gRPC bind target. Required, and required to be
  // a unix:/// path: see validateOperatorBindTarget.
  std::string bindTarget;
  std::string tlsCertPath;
  std::string tlsKeyPath;
  std::string nodeId;
  std::string jobId;
  std::string nodeControlTarget;
  std::string dataPlaneTarget;
  std::string opnetControllerTarget;
  // Port specs in "name,port_type,type_url[,serialization_format]" format.
  std::vector<std::string> opnetPortSpecs;
  std::string logsFile;
  std::string logLevel;
  std::string otelLogsEndpoint;

  double heartbeatIntervalSeconds = 30.0;
  int32_t defaultConsumerMaxConcurrency = 1;
  absl::flat_hash_map<std::string, int32_t> consumerMaxConcurrencyByPort;
  double consumerWorkerBackoffSeconds = 0.1;
  int32_t dataPlaneMaxRedirectAttempts = 8;
  int64_t dataPlaneRetryBudgetMillis = kDefaultDataPlaneRetryBudgetMillis;
  int64_t dataPlaneRetryInitialBackoffMillis =
      kDefaultDataPlaneRetryInitialBackoffMillis;
  int64_t dataPlaneRetryMaxBackoffMillis = kDefaultDataPlaneRetryMaxBackoffMillis;
  int64_t streamResetNackAllBudgetMillis = kDefaultStreamResetNackAllBudgetMillis;
  int64_t deliveryLeaseMillis = kDefaultDeliveryLeaseMillis;
  bool enablePortParallelism = true;
  bool enableScatterGatherTransport = true;
  // Bounded grace window for the ordered SIGTERM shutdown sequence. See
  // kDefaultSidecarShutdownGraceMillis for the substrate coupling.
  int64_t shutdownGraceMillis = kDefaultSidecarShutdownGraceMillis;

  // File holding this node's OpNet bind token (substrate design §16,
  // Kubernetes execution design §10.6): a Secret mounted into this container
  // in a Pod, a host file outside every operator mount locally. Required
  // (sidecar design §9.1): the sidecar presents the token on Connect, every
  // bind and every heartbeat.
  std::string nodeBindTokenPath;
  // The token read from nodeBindTokenPath once at startup and held for the
  // process lifetime. A secret: never logged, never put in a status message.
  std::string nodeBindToken;
};

/**
 * Reads the node bind token from a file.
 *
 * Surrounding whitespace (a trailing newline from a hand-written file) is
 * trimmed. The returned error names the path and never the content.
 *
 * @param path the token file; `--braft_opnet_sidecar_node_bind_token_path`.
 * @return the token; FailedPrecondition when the path is empty, or the file is
 *     missing, unreadable, or holds nothing but whitespace.
 */
absl::StatusOr<std::string> readNodeBindToken(const std::string& path);

/**
 * Validates the operator-facing bind target of a parsed config.
 *
 * The operator container is started by the orchestrator alongside the sidecar
 * and reaches it over a socket on a volume both containers mount, so the
 * socket path is part of the deployment contract: it must be configured
 * explicitly rather than auto-selected into a private temporary directory, and
 * it must be a `unix:///` path so the socket can be created with mode 0660 on
 * that shared volume.
 *
 * @param config parsed sidecar configuration.
 * @return OkStatus when the bind target is usable; InvalidArgument naming the
 *     offending value otherwise.
 */
absl::Status validateOperatorBindTarget(const SidecarConfig& config);

/**
 * Checks the data-plane retry settings: every duration positive, the
 * initial backoff at most the largest, and the retry budget at least the
 * delivery lease (a budget under it gives up on a failover the lease rides
 * out, and the operation's delivery is redelivered for nothing).
 *
 * @param config parsed sidecar configuration.
 * @return OkStatus, or InvalidArgument naming the offending setting.
 */
absl::Status validateDataPlaneRetryConfig(const SidecarConfig& config);

/**
 * Parses and validates sidecar CLI flags into SidecarConfig.
 *
 * Thread safety:
 * - Not thread-safe. Call from single-threaded startup before worker threads.
 */
class SidecarConfigParser final {
 public:
  /**
   * Parse process-global gflags into a validated SidecarConfig.
   */
  static absl::StatusOr<SidecarConfig> parseFromFlags();

 private:
  static absl::StatusOr<absl::flat_hash_map<std::string, int32_t>>
  _parseConsumerConcurrencyOverrides(const std::string& rawOverrides);
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
