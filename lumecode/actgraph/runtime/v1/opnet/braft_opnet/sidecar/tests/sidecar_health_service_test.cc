#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"

#include <cstdint>
#include <optional>
#include <string>

#include <grpcpp/grpcpp.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/heartbeat_reporter.h"
#include "src/proto/grpc/health/v1/health.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

::grpc::health::v1::HealthCheckResponse::ServingStatus checkServingStatus(
    SidecarHealthService* const healthService,
    const std::string& serviceName,
    ::grpc::Status* const outStatus) {
  ::grpc::ServerContext context;
  ::grpc::health::v1::HealthCheckRequest request;
  request.set_service(serviceName);
  ::grpc::health::v1::HealthCheckResponse response;
  *outStatus = healthService->Check(&context, &request, &response);
  return response.status();
}

TEST(SidecarHealthServiceTest, test_allProbesStartNotServing) {
  SidecarHealthService healthService;
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kStartup));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kLiveness));
  EXPECT_FALSE(healthService.coldPathComplete());
}

TEST(
    SidecarHealthServiceTest,
    test_markColdPathCompletePromotesStartupAndReadiness) {
  SidecarHealthService healthService;
  healthService.markColdPathComplete();
  EXPECT_TRUE(healthService.coldPathComplete());
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kStartup));
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kReadiness));
}

TEST(
    SidecarHealthServiceTest,
    test_healthyUpstreamCannotPromoteReadinessBeforeTheColdPathCompletes) {
  SidecarHealthService healthService;
  // The heartbeat loop starts before the cold path finishes, so a healthy
  // upstream report must not be what first reports the sidecar ready.
  healthService.applyUpstreamFailureCount(0, kSidecarUpstreamFailureBudget);
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kStartup));
}

TEST(SidecarHealthServiceTest, test_setProbeServingTransitionsOnlyThatProbe) {
  SidecarHealthService healthService;
  healthService.setProbeServing(SidecarHealthProbe::kStartup, true);
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kStartup));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kLiveness));
}

TEST(SidecarHealthServiceTest, test_serviceNamesAreDistinctPerProbe) {
  EXPECT_NE(
      sidecarHealthServiceName(SidecarHealthProbe::kStartup),
      sidecarHealthServiceName(SidecarHealthProbe::kReadiness));
  EXPECT_NE(
      sidecarHealthServiceName(SidecarHealthProbe::kReadiness),
      sidecarHealthServiceName(SidecarHealthProbe::kLiveness));
  EXPECT_EQ(
      sidecarHealthProbeFromServiceName(
          sidecarHealthServiceName(SidecarHealthProbe::kStartup)),
      SidecarHealthProbe::kStartup);
  EXPECT_EQ(
      sidecarHealthProbeFromServiceName(
          sidecarHealthServiceName(SidecarHealthProbe::kReadiness)),
      SidecarHealthProbe::kReadiness);
}

TEST(SidecarHealthServiceTest, test_emptyServiceNameResolvesToLiveness) {
  EXPECT_EQ(
      sidecarHealthProbeFromServiceName(""), SidecarHealthProbe::kLiveness);
}

TEST(SidecarHealthServiceTest, test_unknownServiceNameResolvesToNullopt) {
  EXPECT_EQ(
      sidecarHealthProbeFromServiceName("some.other.Service"), std::nullopt);
}

TEST(SidecarHealthServiceTest, test_checkReportsServingForPromotedProbe) {
  SidecarHealthService healthService;
  ::grpc::Status status;
  EXPECT_EQ(
      checkServingStatus(
          &healthService,
          std::string(kSidecarStartupHealthServiceName),
          &status),
      ::grpc::health::v1::HealthCheckResponse::NOT_SERVING);
  EXPECT_TRUE(status.ok());

  healthService.setProbeServing(SidecarHealthProbe::kStartup, true);
  EXPECT_EQ(
      checkServingStatus(
          &healthService,
          std::string(kSidecarStartupHealthServiceName),
          &status),
      ::grpc::health::v1::HealthCheckResponse::SERVING);
  EXPECT_TRUE(status.ok());
}

TEST(SidecarHealthServiceTest, test_checkOnEmptyServiceNameReportsLiveness) {
  SidecarHealthService healthService;
  healthService.setProbeServing(SidecarHealthProbe::kLiveness, true);
  ::grpc::Status status;
  EXPECT_EQ(
      checkServingStatus(&healthService, "", &status),
      ::grpc::health::v1::HealthCheckResponse::SERVING);
  EXPECT_TRUE(status.ok());
}

TEST(SidecarHealthServiceTest, test_checkRejectsUnknownServiceName) {
  SidecarHealthService healthService;
  ::grpc::Status status;
  static_cast<void>(
      checkServingStatus(&healthService, "some.other.Service", &status));
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::NOT_FOUND);
}

TEST(SidecarHealthServiceTest, test_watchIsUnimplemented) {
  SidecarHealthService healthService;
  ::grpc::ServerContext context;
  ::grpc::health::v1::HealthCheckRequest request;
  request.set_service(std::string(kSidecarLivenessHealthServiceName));
  const ::grpc::Status status =
      healthService.Watch(&context, &request, nullptr);
  EXPECT_EQ(status.error_code(), ::grpc::StatusCode::UNIMPLEMENTED);
}

TEST(SidecarHealthServiceTest, test_markAllNotServingDemotesEveryProbe) {
  SidecarHealthService healthService;
  healthService.setProbeServing(SidecarHealthProbe::kStartup, true);
  healthService.setProbeServing(SidecarHealthProbe::kReadiness, true);
  healthService.setProbeServing(SidecarHealthProbe::kLiveness, true);

  healthService.markAllNotServing();
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kStartup));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kLiveness));
}

TEST(
    SidecarHealthServiceTest,
    test_upstreamLossDemotesReadinessAndLeavesLivenessServing) {
  SidecarHealthService healthService;
  healthService.setProbeServing(SidecarHealthProbe::kStartup, true);
  healthService.setProbeServing(SidecarHealthProbe::kReadiness, true);
  healthService.setProbeServing(SidecarHealthProbe::kLiveness, true);

  healthService.applyUpstreamFailureCount(
      kSidecarUpstreamFailureBudget, kSidecarUpstreamFailureBudget);
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kLiveness))
      << "upstream loss must never fail liveness";
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kStartup));
}

TEST(
    SidecarHealthServiceTest,
    test_readinessRecoversWhenUpstreamRecoversAfterTheColdPath) {
  SidecarHealthService healthService;
  healthService.markColdPathComplete();
  healthService.applyUpstreamFailureCount(5, kSidecarUpstreamFailureBudget);
  EXPECT_FALSE(healthService.probeServing(SidecarHealthProbe::kReadiness));
  healthService.applyUpstreamFailureCount(0, kSidecarUpstreamFailureBudget);
  EXPECT_TRUE(healthService.probeServing(SidecarHealthProbe::kReadiness))
      << "upstream loss must be reversible once the cold path has completed";
}

TEST(
    SidecarHealthServiceTest,
    test_readinessPolicyToleratesFailuresBelowTheBudget) {
  const int32_t budget = kSidecarUpstreamFailureBudget;
  EXPECT_TRUE(sidecarReadinessFromUpstreamFailures(0, budget));
  EXPECT_TRUE(sidecarReadinessFromUpstreamFailures(budget - 1, budget));
  EXPECT_FALSE(sidecarReadinessFromUpstreamFailures(budget, budget));
  EXPECT_FALSE(sidecarReadinessFromUpstreamFailures(budget + 1, budget));
}

TEST(
    SidecarHealthServiceTest,
    test_readinessPolicyTreatsNonPositiveBudgetAsOne) {
  EXPECT_TRUE(sidecarReadinessFromUpstreamFailures(0, 0));
  EXPECT_FALSE(sidecarReadinessFromUpstreamFailures(1, 0));
  EXPECT_FALSE(sidecarReadinessFromUpstreamFailures(1, -5));
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
