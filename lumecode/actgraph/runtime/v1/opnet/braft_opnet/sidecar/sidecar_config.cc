#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_config.h"

#include <fcntl.h>
#include <unistd.h>

#include <cerrno>
#include <cstdint>
#include <cstring>
#include <exception>
#include <fstream>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include <gflags/gflags.h>

#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

DEFINE_string(
    braft_opnet_sidecar_bind,
    "",
    "Required operator-facing sidecar gRPC bind target in parseTarget form. "
    "Must be unix:///path: the operator container reaches the sidecar over a "
    "socket on a volume both containers mount, so the path is part of the "
    "deployment contract and the socket is created with mode 0660.");
DEFINE_string(
    braft_opnet_sidecar_tls_cert_path,
    "",
    "Optional PEM certificate path required for tls:// sidecar bind targets.");
DEFINE_string(
    braft_opnet_sidecar_tls_key_path,
    "",
    "Optional PEM private key path required for tls:// sidecar bind targets.");
DEFINE_string(
    braft_opnet_sidecar_node_id,
    "",
    "UUID node_id assigned to this sidecar instance.");
DEFINE_string(
    braft_opnet_sidecar_job_id,
    "",
    "UUID job_id assigned to this sidecar instance.");
DEFINE_string(
    braft_opnet_sidecar_node_control_target,
    "",
    "OpNet substrate node-control target in parseTarget form.");
DEFINE_string(
    braft_opnet_sidecar_data_plane_target,
    "",
    "OpNet substrate data-plane target in parseTarget form.");
DEFINE_string(
    braft_opnet_sidecar_opnet_controller_target,
    "",
    "OpNet controller heartbeat/control target in parseTarget form.");
DEFINE_string(
    braft_opnet_sidecar_node_bind_token_path,
    "",
    "Required. Path of the file holding this node's OpNet bind token, read "
    "once at startup and presented on Connect, every bind, and every "
    "heartbeat; never logged. Rendered by the executor backend: the Secret "
    "mount in a Pod, a host file locally.");
DEFINE_string(
    braft_opnet_sidecar_opnet_ports,
    "",
    "Semicolon-separated OpNet port specs in format "
    "name,port_type,type_url[,serialization_format].");

DEFINE_int64(
    braft_opnet_sidecar_shutdown_grace_ms,
    kDefaultSidecarShutdownGraceMillis,
    "Bounded grace window in milliseconds for the ordered SIGTERM shutdown "
    "sequence. Must be shorter than the Pod termination grace period. "
    "Independent of the substrate's long-poll window: shutdown cancels the "
    "long polls its delivery pumps are parked in.");

DEFINE_double(
    braft_opnet_sidecar_heartbeat_interval_s,
    30.0,
    "Seconds between sidecar heartbeat sends.");
DEFINE_int32(
    braft_opnet_sidecar_default_consumer_max_concurrency,
    1,
    "Default max_concurrency for consumer bindings without an override.");
DEFINE_string(
    braft_opnet_sidecar_consumer_max_concurrency,
    "",
    "Comma-separated per-port max concurrency entries in the form "
    "port_name=max_concurrency.");
DEFINE_int64(
    braft_opnet_sidecar_data_plane_retry_budget_ms,
    kDefaultDataPlaneRetryBudgetMillis,
    "How long one substrate data-plane operation keeps retrying a retryable "
    "failure, in milliseconds. Covers a leader election plus the new "
    "leader's log replay; an operation with its own earlier deadline stops "
    "there.");
DEFINE_int64(
    braft_opnet_sidecar_delivery_lease_ms,
    kDefaultDeliveryLeaseMillis,
    "The substrate's redelivery lease in milliseconds, which Flow Server renders "
    "from the cluster's value. Startup refuses a data-plane retry budget below it.");
DEFINE_int64(
    braft_opnet_sidecar_data_plane_retry_initial_backoff_ms,
    kDefaultDataPlaneRetryInitialBackoffMillis,
    "First wait in milliseconds before a data-plane operation reconnects; "
    "doubles per reconnect up to --braft_opnet_sidecar_data_plane_retry_max_backoff_ms.");
DEFINE_int64(
    braft_opnet_sidecar_data_plane_retry_max_backoff_ms,
    kDefaultDataPlaneRetryMaxBackoffMillis,
    "Largest wait in milliseconds between the reconnects of one data-plane "
    "operation.");
DEFINE_int64(
    braft_opnet_sidecar_stream_reset_nack_all_budget_ms,
    kDefaultStreamResetNackAllBudgetMillis,
    "Total time in milliseconds the nackAll of every consumer gets after an "
    "operator Ack stream reset or at shutdown. A consumer not nacked in time "
    "is released by its ack window instead.");

DEFINE_double(
    braft_opnet_sidecar_consumer_worker_backoff_s,
    0.1,
    "Backoff in seconds between consumer dequeue retries.");
DEFINE_int32(
    braft_opnet_sidecar_data_plane_max_redirect_attempts,
    8,
    "Maximum number of redirect hops one substrate stream reconnect follows. "
    "An operation retries by time, not by attempt count.");
DEFINE_bool(
    braft_opnet_sidecar_enable_port_parallelism,
    true,
    "When true, create per-port dispatcher queues and per-port dequeue workers. "
    "When false, use a single shared dispatcher queue.");
DEFINE_bool(
    braft_opnet_sidecar_enable_scatter_gather_transport,
    true,
    "When false, reject sidecar startup for scatter/gather bindings so scatter/gather "
    "transport can be disabled quickly without affecting legacy ingress/egress "
    "flows.");

DEFINE_string(
    braft_opnet_sidecar_logs_file,
    "",
    "Optional local JSON logs file path. Applied through LUMESOF_LOGS_FILE.");
DEFINE_string(
    braft_opnet_sidecar_log_level,
    "",
    "Optional log level override (INFO/WARNING/ERROR/DEBUG/FATAL). Applied "
    "through LUMESOF_LOG_LEVEL.");
DEFINE_string(
    braft_opnet_sidecar_otel_logs_endpoint,
    "",
    "Optional OTLP endpoint override. Applied through "
    "LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT.");

absl::StatusOr<std::string> normalizeSingleTarget(
    const absl::string_view target,
    const absl::string_view fieldName) {
  std::string normalizedTarget(target);
  absl::StripAsciiWhitespace(&normalizedTarget);
  if (normalizedTarget.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(fieldName, " must not be empty"));
  }

  const absl::StatusOr<std::string> canonicalTarget =
      lumesof::base::net::canonicalizeSingleTarget(normalizedTarget);
  if (!canonicalTarget.ok()) {
    ABSL_LOG(ERROR) << "sidecar config parse target failed field=" << fieldName
                    << " target=" << normalizedTarget
                    << " error=" << canonicalTarget.status();
    return absl::InvalidArgumentError(
        absl::StrCat(fieldName, " is invalid: ", canonicalTarget.status().message()));
  }
  return *canonicalTarget;
}

absl::StatusOr<std::string> normalizeTargetList(
    const absl::string_view targets,
    const absl::string_view fieldName) {
  const absl::StatusOr<std::vector<std::string>> canonicalTargets =
      substrate::canonicalizeTargetList(targets);
  if (!canonicalTargets.ok()) {
    ABSL_LOG(ERROR) << "sidecar config parse target list failed field=" << fieldName
                    << " targets=" << targets
                    << " error=" << canonicalTargets.status();
    return absl::InvalidArgumentError(
        absl::StrCat(fieldName, " is invalid: ", canonicalTargets.status().message()));
  }
  return absl::StrJoin(*canonicalTargets, ",");
}

std::vector<std::string> parseOpNetPortSpecs(const std::string& rawSpecs) {
  std::vector<std::string> parsed;
  for (const absl::string_view token :
       absl::StrSplit(rawSpecs, ';', absl::SkipWhitespace())) {
    std::string value(token);
    absl::StripAsciiWhitespace(&value);
    if (!value.empty()) {
      parsed.push_back(value);
    }
  }
  return parsed;
}

}  // namespace

absl::StatusOr<SidecarConfig> SidecarConfigParser::parseFromFlags() {
  SidecarConfig config;

  std::string bindTargetFlag = FLAGS_braft_opnet_sidecar_bind;
  absl::StripAsciiWhitespace(&bindTargetFlag);
  if (bindTargetFlag.empty()) {
    config.bindTarget.clear();
  } else {
    const absl::StatusOr<std::string> bindTarget =
        normalizeSingleTarget(bindTargetFlag, "bind");
    if (!bindTarget.ok()) {
      return bindTarget.status();
    }
    config.bindTarget = *bindTarget;
  }
  config.tlsCertPath = FLAGS_braft_opnet_sidecar_tls_cert_path;
  config.tlsKeyPath = FLAGS_braft_opnet_sidecar_tls_key_path;

  std::string nodeId = FLAGS_braft_opnet_sidecar_node_id;
  absl::StripAsciiWhitespace(&nodeId);
  if (nodeId.empty()) {
    return absl::InvalidArgumentError("node_id must not be empty");
  }
  const absl::Status nodeIdStatus =
      state_machine::validateUuidField("node_id", nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  config.nodeId = nodeId;

  std::string jobId = FLAGS_braft_opnet_sidecar_job_id;
  absl::StripAsciiWhitespace(&jobId);
  if (jobId.empty()) {
    return absl::InvalidArgumentError("job_id must not be empty");
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  config.jobId = jobId;

  const absl::StatusOr<std::string> nodeControlTarget =
      normalizeTargetList(
          FLAGS_braft_opnet_sidecar_node_control_target,
          "node_control_target");
  if (!nodeControlTarget.ok()) {
    return nodeControlTarget.status();
  }
  config.nodeControlTarget = *nodeControlTarget;

  const absl::StatusOr<std::string> dataPlaneTarget =
      normalizeTargetList(
          FLAGS_braft_opnet_sidecar_data_plane_target,
          "data_plane_target");
  if (!dataPlaneTarget.ok()) {
    return dataPlaneTarget.status();
  }
  config.dataPlaneTarget = *dataPlaneTarget;

  const absl::StatusOr<std::string> controllerTarget =
      normalizeSingleTarget(
          FLAGS_braft_opnet_sidecar_opnet_controller_target,
          "opnet_controller_target");
  if (!controllerTarget.ok()) {
    return controllerTarget.status();
  }
  config.opnetControllerTarget = *controllerTarget;
  config.opnetPortSpecs = parseOpNetPortSpecs(FLAGS_braft_opnet_sidecar_opnet_ports);

  if (FLAGS_braft_opnet_sidecar_shutdown_grace_ms <= 0) {
    return absl::InvalidArgumentError("shutdown_grace_ms must be > 0");
  }
  config.shutdownGraceMillis = FLAGS_braft_opnet_sidecar_shutdown_grace_ms;

  if (FLAGS_braft_opnet_sidecar_heartbeat_interval_s <= 0) {
    return absl::InvalidArgumentError("heartbeat_interval_s must be > 0");
  }
  config.heartbeatIntervalSeconds = FLAGS_braft_opnet_sidecar_heartbeat_interval_s;

  if (FLAGS_braft_opnet_sidecar_default_consumer_max_concurrency <= 0) {
    return absl::InvalidArgumentError(
        "default_consumer_max_concurrency must be > 0");
  }
  config.defaultConsumerMaxConcurrency =
      FLAGS_braft_opnet_sidecar_default_consumer_max_concurrency;

  const absl::StatusOr<absl::flat_hash_map<std::string, int32_t>> overrides =
      _parseConsumerConcurrencyOverrides(
          FLAGS_braft_opnet_sidecar_consumer_max_concurrency);
  if (!overrides.ok()) {
    return overrides.status();
  }
  config.consumerMaxConcurrencyByPort = *overrides;

  if (FLAGS_braft_opnet_sidecar_consumer_worker_backoff_s < 0.0) {
    return absl::InvalidArgumentError(
        "consumer_worker_backoff_s must be >= 0");
  }
  config.consumerWorkerBackoffSeconds =
      FLAGS_braft_opnet_sidecar_consumer_worker_backoff_s;
  if (FLAGS_braft_opnet_sidecar_data_plane_max_redirect_attempts <= 0) {
    return absl::InvalidArgumentError(
        "data_plane_max_redirect_attempts must be > 0");
  }
  config.dataPlaneMaxRedirectAttempts =
      FLAGS_braft_opnet_sidecar_data_plane_max_redirect_attempts;
  config.dataPlaneRetryBudgetMillis =
      FLAGS_braft_opnet_sidecar_data_plane_retry_budget_ms;
  config.dataPlaneRetryInitialBackoffMillis =
      FLAGS_braft_opnet_sidecar_data_plane_retry_initial_backoff_ms;
  config.dataPlaneRetryMaxBackoffMillis =
      FLAGS_braft_opnet_sidecar_data_plane_retry_max_backoff_ms;
  config.streamResetNackAllBudgetMillis =
      FLAGS_braft_opnet_sidecar_stream_reset_nack_all_budget_ms;
  config.deliveryLeaseMillis = FLAGS_braft_opnet_sidecar_delivery_lease_ms;
  const absl::Status retryStatus = validateDataPlaneRetryConfig(config);
  if (!retryStatus.ok()) {
    return retryStatus;
  }
  config.enablePortParallelism = FLAGS_braft_opnet_sidecar_enable_port_parallelism;
  config.enableScatterGatherTransport =
      FLAGS_braft_opnet_sidecar_enable_scatter_gather_transport;

  config.logsFile = FLAGS_braft_opnet_sidecar_logs_file;
  config.logLevel = FLAGS_braft_opnet_sidecar_log_level;
  config.otelLogsEndpoint = FLAGS_braft_opnet_sidecar_otel_logs_endpoint;

  const absl::Status bindTargetStatus = validateOperatorBindTarget(config);
  if (!bindTargetStatus.ok()) {
    return bindTargetStatus;
  }

  // Required (sidecar design §9.1): the token is read now, once, and a
  // missing flag or a bad file stops startup.
  std::string nodeBindTokenPath = FLAGS_braft_opnet_sidecar_node_bind_token_path;
  absl::StripAsciiWhitespace(&nodeBindTokenPath);
  if (nodeBindTokenPath.empty()) {
    return absl::InvalidArgumentError(
        "node_bind_token_path must not be empty: the sidecar presents its "
        "node's bind token on Connect, every bind and every heartbeat");
  }
  absl::StatusOr<std::string> nodeBindToken = readNodeBindToken(nodeBindTokenPath);
  if (!nodeBindToken.ok()) {
    return nodeBindToken.status();
  }
  config.nodeBindTokenPath = nodeBindTokenPath;
  config.nodeBindToken = *std::move(nodeBindToken);
  ABSL_LOG(INFO) << "sidecar node bind token read path=" << nodeBindTokenPath;

  return config;
}

absl::StatusOr<std::string> readNodeBindToken(const std::string& path) {
  if (path.empty()) {
    return absl::FailedPreconditionError(
        "node bind token path must not be empty");
  }
  std::ifstream tokenFile(path, std::ios::in | std::ios::binary);
  if (!tokenFile.is_open()) {
    ABSL_LOG(ERROR) << "sidecar cannot open the node bind token file path="
                    << path;
    return absl::FailedPreconditionError(absl::StrCat(
        "node bind token file is missing or unreadable: path=", path));
  }
  std::ostringstream contents;
  contents << tokenFile.rdbuf();
  if (tokenFile.bad()) {
    ABSL_LOG(ERROR) << "sidecar failed reading the node bind token file path="
                    << path;
    return absl::FailedPreconditionError(absl::StrCat(
        "node bind token file could not be read: path=", path));
  }
  std::string token = contents.str();
  absl::StripAsciiWhitespace(&token);
  if (token.empty()) {
    ABSL_LOG(ERROR) << "sidecar node bind token file is empty path=" << path;
    return absl::FailedPreconditionError(
        absl::StrCat("node bind token file is empty: path=", path));
  }
  return token;
}

absl::Status validateDataPlaneRetryConfig(const SidecarConfig& config) {
  if (config.dataPlaneRetryBudgetMillis <= 0) {
    return absl::InvalidArgumentError("data_plane_retry_budget_ms must be > 0");
  }
  if (config.dataPlaneRetryInitialBackoffMillis <= 0) {
    return absl::InvalidArgumentError(
        "data_plane_retry_initial_backoff_ms must be > 0");
  }
  if (config.dataPlaneRetryMaxBackoffMillis <
      config.dataPlaneRetryInitialBackoffMillis) {
    return absl::InvalidArgumentError(
        "data_plane_retry_max_backoff_ms must be >= "
        "data_plane_retry_initial_backoff_ms");
  }
  if (config.streamResetNackAllBudgetMillis <= 0) {
    return absl::InvalidArgumentError(
        "stream_reset_nack_all_budget_ms must be > 0");
  }
  if (config.deliveryLeaseMillis <= 0) {
    return absl::InvalidArgumentError("delivery_lease_ms must be > 0");
  }
  if (config.dataPlaneRetryBudgetMillis < config.deliveryLeaseMillis) {
    return absl::InvalidArgumentError(absl::StrCat(
        "data_plane_retry_budget_ms (", config.dataPlaneRetryBudgetMillis,
        ") must be at least delivery_lease_ms (", config.deliveryLeaseMillis,
        "): a shorter budget gives up on a failover the lease rides out"));
  }
  return absl::OkStatus();
}

absl::Status validateOperatorBindTarget(const SidecarConfig& config) {
  if (config.bindTarget.empty()) {
    ABSL_LOG(ERROR) << "sidecar requires an explicit operator bind target";
    return absl::InvalidArgumentError(
        "bind is required: the operator socket path is part of the "
        "deployment contract and must not be auto-selected");
  }
  if (!absl::StartsWith(config.bindTarget, "unix:///")) {
    ABSL_LOG(ERROR) << "sidecar requires a unix:/// operator bind target "
                       "bind_target="
                    << config.bindTarget;
    return absl::InvalidArgumentError(
        absl::StrCat(
            "bind must be a unix:/// target so the operator reaches the "
            "sidecar over the shared volume and the socket can be created "
            "with mode 0660: bind_target=",
            config.bindTarget));
  }
  ABSL_LOG(INFO) << "sidecar operator bind target accepted bind_target="
                 << config.bindTarget
                 << "; operator process launch is owned by the orchestrator";
  return absl::OkStatus();
}

absl::StatusOr<absl::flat_hash_map<std::string, int32_t>>
SidecarConfigParser::_parseConsumerConcurrencyOverrides(
    const std::string& rawOverrides) {
  absl::flat_hash_map<std::string, int32_t> overrides;
  if (rawOverrides.empty()) {
    return overrides;
  }

  for (const absl::string_view token :
       absl::StrSplit(rawOverrides, ',', absl::SkipWhitespace())) {
    std::string entry(token);
    absl::StripAsciiWhitespace(&entry);
    if (entry.empty()) {
      continue;
    }

    const size_t equals = entry.find('=');
    if (equals == std::string::npos || equals == 0 ||
        equals == entry.size() - 1) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "consumer_max_concurrency entry must be 'port=value': ",
              entry));
    }

    std::string port = entry.substr(0, equals);
    std::string valueText = entry.substr(equals + 1);
    absl::StripAsciiWhitespace(&port);
    absl::StripAsciiWhitespace(&valueText);
    if (port.empty()) {
      return absl::InvalidArgumentError(
          absl::StrCat("consumer_max_concurrency has empty port: ", entry));
    }

    int32_t value = 0;
    try {
      value = std::stoi(valueText);
    } catch (...) {
      ABSL_LOG(ERROR)
          << "sidecar config parse consumer_max_concurrency failed entry="
          << entry;
      return absl::InvalidArgumentError(
          absl::StrCat(
              "consumer_max_concurrency value must be integer: ",
              entry));
    }
    if (value <= 0) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "consumer_max_concurrency value must be > 0: ",
              entry));
    }
    overrides[port] = value;
  }

  return overrides;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
