#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"

#include <algorithm>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

#include "absl/log/absl_log.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/logging/log_macros.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

absl::string_view sidecarHealthServiceName(const SidecarHealthProbe probe) {
  switch (probe) {
    case SidecarHealthProbe::kStartup:
      return kSidecarStartupHealthServiceName;
    case SidecarHealthProbe::kReadiness:
      return kSidecarReadinessHealthServiceName;
    case SidecarHealthProbe::kLiveness:
      return kSidecarLivenessHealthServiceName;
  }
  return kSidecarLivenessHealthServiceName;
}

std::optional<SidecarHealthProbe> sidecarHealthProbeFromServiceName(
    const absl::string_view serviceName) {
  if (serviceName.empty() ||
      serviceName == kSidecarLivenessHealthServiceName) {
    return SidecarHealthProbe::kLiveness;
  }
  if (serviceName == kSidecarStartupHealthServiceName) {
    return SidecarHealthProbe::kStartup;
  }
  if (serviceName == kSidecarReadinessHealthServiceName) {
    return SidecarHealthProbe::kReadiness;
  }
  LOG_DEBUG(1) << "sidecar health check for unknown service name service="
               << serviceName;
  return std::nullopt;
}

bool sidecarReadinessFromUpstreamFailures(
    const int32_t consecutiveFailureCount,
    const int32_t maxConsecutiveFailures) {
  const int32_t failureBudget = std::max(maxConsecutiveFailures, 1);
  return consecutiveFailureCount < failureBudget;
}

SidecarHealthService::SidecarHealthService() = default;

::grpc::Status SidecarHealthService::Check(
    ::grpc::ServerContext* const context,
    const ::grpc::health::v1::HealthCheckRequest* const request,
    ::grpc::health::v1::HealthCheckResponse* const response) {
  static_cast<void>(context);
  if (request == nullptr || response == nullptr) {
    ABSL_LOG(ERROR) << "sidecar health check received null request/response";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "health check request and response must not be null");
  }

  const std::optional<SidecarHealthProbe> probe =
      sidecarHealthProbeFromServiceName(request->service());
  if (!probe.has_value()) {
    ABSL_LOG(WARNING) << "sidecar health check rejected unknown service="
                      << request->service();
    return ::grpc::Status(
        ::grpc::StatusCode::NOT_FOUND,
        absl::StrCat(
            "sidecar does not serve health checks for service=",
            request->service()));
  }

  const bool serving = probeServing(*probe);
  response->set_status(
      serving ? ::grpc::health::v1::HealthCheckResponse::SERVING
              : ::grpc::health::v1::HealthCheckResponse::NOT_SERVING);
  LOG_DEBUG(2) << "sidecar health check service=" << request->service()
               << " serving=" << serving;
  return ::grpc::Status::OK;
}

::grpc::Status SidecarHealthService::Watch(
    ::grpc::ServerContext* const context,
    const ::grpc::health::v1::HealthCheckRequest* const request,
    ::grpc::ServerWriter<::grpc::health::v1::HealthCheckResponse>* const writer) {
  static_cast<void>(context);
  static_cast<void>(writer);
  const std::string requestedService =
      request == nullptr ? std::string() : request->service();
  ABSL_LOG(WARNING) << "sidecar health Watch is unimplemented service="
                    << requestedService;
  return ::grpc::Status(
      ::grpc::StatusCode::UNIMPLEMENTED,
      "sidecar health service supports Check only; Kubernetes exec probes "
      "use unary Check");
}

void SidecarHealthService::setProbeServing(
    const SidecarHealthProbe probe,
    const bool serving) {
  bool changed = false;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    const size_t index = _probeIndex(probe);
    changed = probeServing_[index] != serving;
    probeServing_[index] = serving;
  }
  if (changed) {
    ABSL_LOG(INFO) << "sidecar health probe transition service="
                   << sidecarHealthServiceName(probe)
                   << " serving=" << serving;
  }
}

bool SidecarHealthService::probeServing(const SidecarHealthProbe probe) const {
  std::lock_guard<std::mutex> lock(mutex_);
  return probeServing_[_probeIndex(probe)];
}

void SidecarHealthService::markAllNotServing() {
  setProbeServing(SidecarHealthProbe::kStartup, false);
  setProbeServing(SidecarHealthProbe::kReadiness, false);
  setProbeServing(SidecarHealthProbe::kLiveness, false);
}

void SidecarHealthService::markColdPathComplete() {
  {
    std::lock_guard<std::mutex> lock(mutex_);
    coldPathComplete_ = true;
  }
  setProbeServing(SidecarHealthProbe::kStartup, true);
  setProbeServing(SidecarHealthProbe::kReadiness, true);
  ABSL_LOG(INFO) << "sidecar cold path complete; startup and readiness serving";
}

bool SidecarHealthService::coldPathComplete() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return coldPathComplete_;
}

void SidecarHealthService::applyUpstreamFailureCount(
    const int32_t consecutiveFailureCount,
    const int32_t maxConsecutiveFailures) {
  const bool ready = sidecarReadinessFromUpstreamFailures(
      consecutiveFailureCount, maxConsecutiveFailures);
  if (!ready) {
    LOG_DEBUG(1) << "sidecar upstream loss demotes readiness failure_count="
                 << consecutiveFailureCount
                 << " failure_budget=" << maxConsecutiveFailures;
    setProbeServing(SidecarHealthProbe::kReadiness, false);
    return;
  }
  if (!coldPathComplete()) {
    // The heartbeat loop runs before the cold path finishes. Promoting here
    // would report the sidecar ready while handles are still being resolved,
    // or while the VM path is still pulling the operator image.
    LOG_DEBUG(2) << "sidecar upstream healthy but cold path incomplete; "
                    "readiness stays not-serving";
    return;
  }
  setProbeServing(SidecarHealthProbe::kReadiness, true);
}

size_t SidecarHealthService::_probeIndex(const SidecarHealthProbe probe) {
  switch (probe) {
    case SidecarHealthProbe::kStartup:
      return 0;
    case SidecarHealthProbe::kReadiness:
      return 1;
    case SidecarHealthProbe::kLiveness:
      return 2;
  }
  // Aliasing an unrecognized probe onto a real slot would silently perturb
  // liveness, the one state that must never move for upstream reasons.
  ABSL_LOG(FATAL) << "unhandled SidecarHealthProbe value="
                  << static_cast<int>(probe);
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
