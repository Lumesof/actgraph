#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_healthcheck_main.h"

#include <chrono>
#include <cstdint>
#include <exception>
#include <memory>
#include <optional>
#include <string>

#include "absl/log/absl_log.h"
#include "absl/status/statusor.h"
#include "absl/strings/ascii.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/logging/log_macros.h"
#include "lumecode/base/cc/lumesof/lumesof.h"
#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_error.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

// Exit status returned when the requested probe does not report SERVING or the
// probe RPC fails. Kubernetes exec probes only distinguish zero from non-zero.
constexpr int kProbeFailureExitStatus = 1;

DEFINE_string(
    braft_opnet_sidecar_healthcheck_target,
    "",
    "Required sidecar operator API target in parseTarget form, normally the "
    "shared Pod UDS as unix:///path/to/sidecar.sock.");
DEFINE_string(
    braft_opnet_sidecar_healthcheck_probe,
    "",
    "Required probe intent to check: startup, readiness, or liveness. There is "
    "deliberately no default: liveness answers SERVING from server start "
    "onward, so defaulting would make an omitted or misspelled flag on a "
    "startup probe pass immediately and let the kubelet start the operator "
    "container before the sidecar cold path finished.");
DEFINE_int64(
    braft_opnet_sidecar_healthcheck_timeout_ms,
    2000,
    "Deadline in milliseconds for the health Check RPC.");

std::optional<SidecarHealthProbe> parseProbeName(
    const absl::string_view probeName) {
  if (probeName == "startup") {
    return SidecarHealthProbe::kStartup;
  }
  if (probeName == "readiness") {
    return SidecarHealthProbe::kReadiness;
  }
  if (probeName == "liveness") {
    return SidecarHealthProbe::kLiveness;
  }
  return std::nullopt;
}

}  // namespace

int SidecarHealthcheckMain::run() {
  std::string target = FLAGS_braft_opnet_sidecar_healthcheck_target;
  absl::StripAsciiWhitespace(&target);
  if (target.empty()) {
    throw SidecarError(
        "--braft_opnet_sidecar_healthcheck_target is required; the operator "
        "socket path is part of the Pod contract and has no safe default");
  }

  std::string probeName = FLAGS_braft_opnet_sidecar_healthcheck_probe;
  absl::StripAsciiWhitespace(&probeName);
  if (probeName.empty()) {
    throw SidecarError(
        "--braft_opnet_sidecar_healthcheck_probe is required and must be one "
        "of startup|readiness|liveness; it has no default because liveness "
        "would pass a startup probe before the cold path finished");
  }
  const std::optional<SidecarHealthProbe> probe = parseProbeName(probeName);
  if (!probe.has_value()) {
    throw SidecarError(
        absl::StrCat(
            "--braft_opnet_sidecar_healthcheck_probe must be one of "
            "startup|readiness|liveness, got=",
            probeName));
  }

  const int64_t timeoutMillis =
      FLAGS_braft_opnet_sidecar_healthcheck_timeout_ms;
  if (timeoutMillis <= 0) {
    throw SidecarError(
        absl::StrCat(
            "--braft_opnet_sidecar_healthcheck_timeout_ms must be > 0, got=",
            timeoutMillis));
  }

  const absl::StatusOr<std::shared_ptr<::grpc::Channel>> channel =
      lumesof::base::net::buildInsecureGrpcChannel(target);
  if (!channel.ok()) {
    throw SidecarError(
        absl::StrCat(
            "failed building healthcheck channel target=",
            target,
            " status=",
            channel.status().ToString()));
  }

  const std::unique_ptr<::grpc::health::v1::Health::Stub> stub =
      ::grpc::health::v1::Health::NewStub(*channel);

  ::grpc::health::v1::HealthCheckRequest request;
  request.set_service(std::string(sidecarHealthServiceName(*probe)));

  ::grpc::ClientContext context;
  context.set_deadline(
      std::chrono::system_clock::now() +
      std::chrono::milliseconds(timeoutMillis));

  ::grpc::health::v1::HealthCheckResponse response;
  const ::grpc::Status status = stub->Check(&context, request, &response);
  if (!status.ok()) {
    ABSL_LOG(WARNING) << "sidecar healthcheck RPC failed target=" << target
                      << " probe=" << probeName
                      << " grpc_code=" << static_cast<int>(status.error_code())
                      << " message=" << status.error_message();
    return kProbeFailureExitStatus;
  }

  const bool serving =
      response.status() == ::grpc::health::v1::HealthCheckResponse::SERVING;
  if (!serving) {
    ABSL_LOG(WARNING) << "sidecar healthcheck not serving target=" << target
                      << " probe=" << probeName
                      << " serving_status=" << static_cast<int>(response.status());
    return kProbeFailureExitStatus;
  }

  LOG_DEBUG(2) << "sidecar healthcheck serving target=" << target
               << " probe=" << probeName;
  return 0;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar

int main(int argc, char** argv) {
  lumesof::initLumesof(argc, argv);
  try {
    return lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar::
        SidecarHealthcheckMain::run();
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "sidecar healthcheck failed: " << ex.what();
  } catch (...) {
    ABSL_LOG(ERROR) << "sidecar healthcheck failed with non-std exception";
  }
  return 1;
}
