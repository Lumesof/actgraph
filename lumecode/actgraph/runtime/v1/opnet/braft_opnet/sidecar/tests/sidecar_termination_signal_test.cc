#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_termination_signal.h"

#include <signal.h>

#include <chrono>
#include <future>
#include <vector>

#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_error.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

// Bounded so a lost signal fails the test instead of hanging the suite.
constexpr int kSignalDeliveryTimeoutSeconds = 10;

TEST(SidecarTerminationSignalTest, test_sigtermInvokesCallbackWithSignalNumber) {
  SidecarTerminationSignal terminationSignal;
  std::promise<int> deliveredSignal;
  std::future<int> deliveredSignalFuture = deliveredSignal.get_future();

  terminationSignal.install(
      {SIGTERM},
      [&deliveredSignal](const int signalNumber) {
        deliveredSignal.set_value(signalNumber);
      });

  ASSERT_EQ(raise(SIGTERM), 0);
  ASSERT_EQ(
      deliveredSignalFuture.wait_for(
          std::chrono::seconds(kSignalDeliveryTimeoutSeconds)),
      std::future_status::ready)
      << "SIGTERM was not routed to the shutdown callback";
  EXPECT_EQ(deliveredSignalFuture.get(), SIGTERM);
  EXPECT_EQ(terminationSignal.lastSignalNumber(), SIGTERM);

  terminationSignal.shutdown();
}

TEST(
    SidecarTerminationSignalTest,
    test_shutdownRestoresPreviousHandlerAndIsIdempotent) {
  struct sigaction originalAction {};
  ASSERT_EQ(sigaction(SIGTERM, nullptr, &originalAction), 0);

  SidecarTerminationSignal terminationSignal;
  terminationSignal.install({SIGTERM}, [](int) {});

  struct sigaction installedAction {};
  ASSERT_EQ(sigaction(SIGTERM, nullptr, &installedAction), 0);
  EXPECT_NE(installedAction.sa_handler, originalAction.sa_handler);

  terminationSignal.shutdown();
  terminationSignal.shutdown();

  struct sigaction restoredAction {};
  ASSERT_EQ(sigaction(SIGTERM, nullptr, &restoredAction), 0);
  EXPECT_EQ(restoredAction.sa_handler, originalAction.sa_handler);
  EXPECT_EQ(terminationSignal.lastSignalNumber(), 0);
}

TEST(SidecarTerminationSignalTest, test_installRejectsEmptySignalList) {
  SidecarTerminationSignal terminationSignal;
  EXPECT_THROW(
      terminationSignal.install(std::vector<int>{}, [](int) {}),
      SidecarError);
}

TEST(SidecarTerminationSignalTest, test_installRejectsMissingCallback) {
  SidecarTerminationSignal terminationSignal;
  EXPECT_THROW(
      terminationSignal.install(
          {SIGTERM}, SidecarTerminationSignal::TerminationCallback{}),
      SidecarError);
}

TEST(
    SidecarTerminationSignalTest,
    test_installRejectsASecondConcurrentInstallation) {
  SidecarTerminationSignal firstSignal;
  firstSignal.install({SIGTERM}, [](int) {});

  SidecarTerminationSignal secondSignal;
  EXPECT_THROW(secondSignal.install({SIGTERM}, [](int) {}), SidecarError);

  firstSignal.shutdown();
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
