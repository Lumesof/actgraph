#pragma once

#include <array>
#include <cstddef>
#include <cstdint>
#include <mutex>
#include <optional>
#include <string>

#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

#include "src/proto/grpc/health/v1/health.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Probe intent served by the sidecar health service.
 *
 * The three intents share one gRPC health service and are distinguished by
 * the health-check service name, so a Kubernetes startup, readiness, and
 * liveness probe can each ask a different question over the same UDS.
 */
enum class SidecarHealthProbe {
  /**
   * Has the sidecar finished its cold path and begun serving the operator
   * API? A passing startup probe is the gate that lets the operator container
   * start.
   */
  kStartup,
  /**
   * Can the sidecar currently serve the operator? Loss of the upstream
   * substrate or control plane makes the sidecar not ready, which is
   * diagnostic and reversible.
   */
  kReadiness,
  /**
   * Is the process still functioning at all? Deliberately narrow: it fails on
   * a wedged or unresponsive server, never on upstream loss, so a transient
   * substrate outage cannot restart every sidecar at once.
   */
  kLiveness,
};

/**
 * Health-check service name used by the startup probe.
 */
constexpr absl::string_view kSidecarStartupHealthServiceName =
    "lumeflow.opnet.sidecar.Startup";

/**
 * Health-check service name used by the readiness probe.
 */
constexpr absl::string_view kSidecarReadinessHealthServiceName =
    "lumeflow.opnet.sidecar.Readiness";

/**
 * Health-check service name used by the liveness probe. The empty
 * health-check service name, which the gRPC health protocol defines as "the
 * whole server", maps to this probe as well.
 */
constexpr absl::string_view kSidecarLivenessHealthServiceName =
    "lumeflow.opnet.sidecar.Liveness";

/**
 * Returns the health-check service name a probe intent is served under.
 *
 * @param probe probe intent.
 * @return stable health-check service name for that intent.
 */
absl::string_view sidecarHealthServiceName(SidecarHealthProbe probe);

/**
 * Resolves a health-check service name to a probe intent.
 *
 * @param serviceName health-check service name from a Check request. The
 *     empty name resolves to SidecarHealthProbe::kLiveness because the gRPC
 *     health protocol defines it as the health of the whole server.
 * @return the probe intent, or std::nullopt when the name is not served.
 */
std::optional<SidecarHealthProbe> sidecarHealthProbeFromServiceName(
    absl::string_view serviceName);

/**
 * Number of probe intents served, used to size the probe state array.
 */
constexpr size_t kSidecarHealthProbeCount = 3;

/**
 * Readiness policy for upstream substrate/control-plane loss.
 *
 * Readiness is the correct place for upstream loss because it is diagnostic
 * and reversible; liveness deliberately ignores it so that a brief substrate
 * blip cannot turn a recoverable outage into a cluster-wide crash loop.
 *
 * @param consecutiveFailureCount consecutive upstream failures currently
 *     observed by the heartbeat reporter.
 * @param maxConsecutiveFailures configured failure budget before the sidecar
 *     declares upstream loss; values below one are treated as one.
 * @return true when the sidecar should still report ready.
 */
bool sidecarReadinessFromUpstreamFailures(
    int32_t consecutiveFailureCount,
    int32_t maxConsecutiveFailures);

/**
 * Standard gRPC health checking service for the braft OpNet sidecar.
 *
 * Why not grpc::EnableDefaultHealthCheckService:
 * - That toggle applies to every grpc::Server created after it, and this
 *   process really does build more than one: the sidecar integration tests
 *   stand up substrate manager/node servers alongside the sidecar's own, so
 *   enabling the built-in would have silently attached a health service to
 *   those fixtures too.
 * - The built-in's own "NOT thread safe" annotation is on the global enable
 *   toggle rather than on the per-server service, so that is a reason to avoid
 *   calling it from a running runtime, not a defect in the service itself.
 * - Cost accepted: the built-in implements Watch, and this implementation
 *   returns UNIMPLEMENTED for it. Kubernetes exec probes only need unary
 *   Check, so nothing in this stack loses a capability.
 *
 * Lifecycle role:
 * - Registered on the same gRPC server, and therefore the same UDS, as the
 *   operator dataplane API, so a Kubernetes exec probe reaching the socket
 *   reaches the health service too.
 * - Owned by SidecarRuntime, created before the server is built and kept
 *   alive until after the server has shut down.
 * - All probes start not-serving; the runtime promotes them as the cold path
 *   completes and demotes them on shutdown or upstream loss.
 *
 * Thread safety:
 * - Thread-safe. gRPC may invoke Check concurrently with runtime threads
 *   changing probe state; all state is guarded by an internal mutex.
 */
class SidecarHealthService final : public ::grpc::health::v1::Health::Service {
 public:
  SidecarHealthService();

  /**
   * From grpc::health::v1::Health::Service.
   */
  ::grpc::Status Check(
      ::grpc::ServerContext* context,
      const ::grpc::health::v1::HealthCheckRequest* request,
      ::grpc::health::v1::HealthCheckResponse* response) override;

  /**
   * From grpc::health::v1::Health::Service.
   */
  ::grpc::Status Watch(
      ::grpc::ServerContext* context,
      const ::grpc::health::v1::HealthCheckRequest* request,
      ::grpc::ServerWriter<::grpc::health::v1::HealthCheckResponse>* writer)
      override;

  /**
   * Sets the serving status of one probe intent.
   *
   * @param probe probe intent to change.
   * @param serving true to report SERVING, false to report NOT_SERVING.
   */
  void setProbeServing(SidecarHealthProbe probe, bool serving);

  /**
   * Reports whether one probe intent currently answers SERVING.
   *
   * @param probe probe intent to read.
   * @return true when the probe answers SERVING.
   */
  bool probeServing(SidecarHealthProbe probe) const;

  /**
   * Marks every probe intent not-serving.
   *
   * Called first during shutdown so probes and any coordinating component see
   * the intent to terminate before any transport is torn down.
   */
  void markAllNotServing();

  /**
   * Latches "the cold path finished" and promotes startup and readiness.
   *
   * This is the only path that may first promote readiness. The heartbeat
   * loop starts before the cold path completes, so without the latch an
   * upstream-driven readiness update could report SERVING while the cold path
   * is still resolving handles.
   */
  void markColdPathComplete();

  /**
   * Reports whether markColdPathComplete() has been called.
   */
  bool coldPathComplete() const;

  /**
   * Applies the upstream-loss readiness policy without touching liveness.
   *
   * Readiness is cleared whenever the failure budget is exhausted, whatever
   * the cold-path state. Readiness is restored when upstream recovers, but
   * only once the cold path has completed, so this can never be the first
   * thing to report the sidecar ready.
   *
   * @param consecutiveFailureCount consecutive upstream failures currently
   *     observed by the heartbeat reporter.
   * @param maxConsecutiveFailures configured upstream failure budget.
   */
  void applyUpstreamFailureCount(
      int32_t consecutiveFailureCount,
      int32_t maxConsecutiveFailures);

 private:
  static size_t _probeIndex(SidecarHealthProbe probe);

  mutable std::mutex mutex_;
  std::array<bool, kSidecarHealthProbeCount> probeServing_{};
  bool coldPathComplete_ = false;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
