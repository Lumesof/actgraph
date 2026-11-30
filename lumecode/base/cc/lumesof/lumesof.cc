#include "lumecode/base/cc/lumesof/lumesof.h"

#include <algorithm>
#include <memory>
#include <string>

#include "absl/log/globals.h"
#include "absl/strings/numbers.h"
#include <gflags/gflags.h>
#include <glog/logging.h>

#include "lumecode/base/cc/crypto/provider_bootstrap.h"
#include "lumecode/base/cc/logging/absl_logging_config.h"

namespace lumesof {
namespace {

void initializeCoreRuntime(int& argc, char**& argv) {
  const char* programName =
      argv != nullptr && argv[0] != nullptr ? argv[0] : "lumesof";
  google::InitGoogleLogging(programName);

  logging::AbslLoggingConfig loggingConfig = logging::abslLoggingConfigFromEnv(
      programName, "lumesof:bootstrap");
  static_cast<void>(logging::configureAbslLogging(loggingConfig));

  gflags::ParseCommandLineFlags(&argc, &argv, true);
  gflags::CommandLineFlagInfo vFlagInfo;
  if (gflags::GetCommandLineFlagInfo("v", &vFlagInfo) && !vFlagInfo.is_default) {
    int parsedVLogLevel = 0;
    if (absl::SimpleAtoi(vFlagInfo.current_value, &parsedVLogLevel)) {
      loggingConfig.vlogLevel = std::max(parsedVLogLevel, 0);
    }
  }
  static_cast<void>(logging::configureAbslLogging(loggingConfig));
}

}  // namespace

void initLumesof(int& argc, char**& argv) {
  initializeCoreRuntime(argc, argv);
}

void initLumesof(
    int& argc,
    char**& argv,
    std::unique_ptr<crypto::ICryptoProvider>&& cryptoProvider) {
  initializeCoreRuntime(argc, argv);
  if (cryptoProvider != nullptr) {
    crypto::setBootstrapCryptoProvider(std::move(cryptoProvider));
  }
}

}  // namespace lumesof
