#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_main.h"

#include <signal.h>

#include <cstdlib>
#include <exception>
#include <iostream>
#include <string>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <folly/Singleton.h>

#include "lumecode/base/cc/logging/absl_logging_config.h"
#include "lumecode/base/cc/lumesof/lumesof.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_config.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_crash_context.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_runtime.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_termination_signal.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

[[noreturn]] void terminateHandler() {
  const std::exception_ptr currentException = std::current_exception();
  if (currentException != nullptr) {
    try {
      std::rethrow_exception(currentException);
    } catch (const std::exception& ex) {
      ABSL_LOG(FATAL) << "uncaught std::exception triggered std::terminate: "
                      << ex.what() << " crash_context="
                      << crashContextSummary();
    } catch (...) {
      ABSL_LOG(FATAL)
          << "uncaught non-std exception triggered std::terminate"
          << " crash_context=" << crashContextSummary();
    }
  }
  ABSL_LOG(FATAL) << "std::terminate called without an active exception"
                  << " crash_context=" << crashContextSummary();
}

void installTerminateHandler() {
  std::set_terminate(terminateHandler);
}

absl::Status applyLoggingEnvOverrides(const SidecarConfig& config) {
  if (!config.logsFile.empty()) {
    if (setenv("LUMESOF_LOGS_FILE", config.logsFile.c_str(), 1) != 0) {
      return absl::InternalError("failed to set LUMESOF_LOGS_FILE");
    }
  }
  if (!config.logLevel.empty()) {
    if (setenv("LUMESOF_LOG_LEVEL", config.logLevel.c_str(), 1) != 0) {
      return absl::InternalError("failed to set LUMESOF_LOG_LEVEL");
    }
  }
  if (!config.otelLogsEndpoint.empty()) {
    if (setenv(
            "LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT",
            config.otelLogsEndpoint.c_str(),
            1) != 0) {
      return absl::InternalError("failed to set LUMESOF_OTEL_EXPORTER_OTLP_ENDPOINT");
    }
  }
  return absl::OkStatus();
}

absl::Status runRuntime(const SidecarConfig& config) {
  SidecarRuntime runtime(config);
  // Declared after the runtime so it is destroyed first: the watcher thread is
  // always joined before the runtime it points at goes away.
  SidecarTerminationSignal terminationSignal;

  try {
    terminationSignal.install(
        {SIGTERM},
        // Pointer capture is safe because terminationSignal outlives neither
        // this scope nor the runtime, and shutdown() joins the watcher.
        [runtimePtr = &runtime](const int signalNumber) {
          ABSL_LOG(INFO) << "sidecar shutting down on signal signal="
                         << signalNumber;
          runtimePtr->requestStop();
        });
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "failed installing sidecar SIGTERM handler: "
                    << ex.what();
    return absl::InternalError(
        std::string("failed installing sidecar SIGTERM handler: ") + ex.what());
  }

  const absl::Status runStatus = runtime.runUntilStopped();
  terminationSignal.shutdown();
  return runStatus;
}

}  // namespace

int SidecarMain::run(int argc, char** argv) {
  lumesof::initLumesof(argc, argv);
  setCrashPhase("startup_flags_initialized");

  const absl::StatusOr<SidecarConfig> parsedConfig =
      SidecarConfigParser::parseFromFlags();
  if (!parsedConfig.ok()) {
    ABSL_LOG(ERROR) << "invalid sidecar config status=" << parsedConfig.status();
    return 2;
  }

  const SidecarConfig config = *parsedConfig;
  setCrashNodeId(config.nodeId);
  setCrashBindTarget(config.bindTarget);
  setCrashNodeControlTarget(config.nodeControlTarget);
  setCrashDataPlaneTarget(config.dataPlaneTarget);
  setCrashControllerTarget(config.opnetControllerTarget);
  setCrashPhase("config_parsed");
  const absl::Status envStatus = applyLoggingEnvOverrides(config);
  if (!envStatus.ok()) {
    ABSL_LOG(ERROR) << "failed applying sidecar logging env overrides status="
                    << envStatus;
    return 2;
  }

  const absl::Status loggingStatus = lumesof::logging::configureAbslLoggingFromEnv(
      "braft-opnet-sidecar",
      std::string("braft-opnet-sidecar:") + config.nodeId);
  if (!loggingStatus.ok()) {
    ABSL_LOG(ERROR) << "failed configuring sidecar logging status="
                    << loggingStatus;
    return 2;
  }
  setCrashPhase("logging_configured");

  setCrashPhase("runtime_starting");
  const absl::Status runStatus = runRuntime(config);
  if (!runStatus.ok()) {
    ABSL_LOG(ERROR)
        << "[braft-opnet-sidecar] Runtime failed status=" << runStatus;
    return 1;
  }
  return 0;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar

int main(int argc, char** argv) {
  lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar::
      installTerminateHandler();
  folly::SingletonVault::singleton()->registrationComplete();
  lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar::setCrashPhase(
      "main_entry");
  try {
    return lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar::
        SidecarMain::run(argc, argv);
  } catch (const std::exception& ex) {
    ABSL_LOG(FATAL) << "uncaught std::exception in sidecar main: "
                    << ex.what() << " crash_context="
                    << lumecode::lumeflow::runtime::v1::opnet::braft_opnet::
                           sidecar::crashContextSummary();
  } catch (...) {
    ABSL_LOG(FATAL) << "uncaught non-std exception in sidecar main"
                    << " crash_context="
                    << lumecode::lumeflow::runtime::v1::opnet::braft_opnet::
                           sidecar::crashContextSummary();
  }
  return 1;
}
