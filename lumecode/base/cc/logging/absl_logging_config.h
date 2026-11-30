#pragma once

#include <string>

#include "absl/base/log_severity.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"

namespace lumesof::logging {

struct AbslLoggingConfig {
  std::string serviceName;
  std::string serviceInstanceId;
  std::string logsFile;
  std::string otelEndpoint;
  std::string otelProtocol;
  absl::LogSeverityAtLeast minLogLevel = absl::LogSeverityAtLeast::kInfo;
  int vlogLevel = 0;
};

AbslLoggingConfig abslLoggingConfigFromEnv(
    absl::string_view defaultServiceName,
    absl::string_view defaultServiceInstanceId);

absl::Status configureAbslLogging(const AbslLoggingConfig& config);

absl::Status configureAbslLoggingFromEnv(
    absl::string_view defaultServiceName,
    absl::string_view defaultServiceInstanceId);

namespace internal {

struct OtlpGrpcTarget {
  std::string endpoint;
  bool useTls = false;
};

absl::StatusOr<OtlpGrpcTarget> parseOtlpGrpcTarget(
    const std::string& endpoint,
    const std::string& protocol);

}  // namespace internal

}  // namespace lumesof::logging
