#include <fcntl.h>
#include <pthread.h>
#include <signal.h>
#include <sys/timex.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <algorithm>
#include <cerrno>
#include <charconv>
#include <csignal>
#include <cstdint>
#include <cstdlib>
#include <fstream>
#include <iostream>
#include <iterator>
#include <memory>
#include <optional>
#include <stdexcept>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/absl_log.h"
#include "absl/log/globals.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_split.h"
#include "absl/strings/string_view.h"
#include "absl/strings/strip.h"
#include "absl/time/time.h"
#include <gflags/gflags.h>
#include <grpcpp/grpcpp.h>

#include "butil/at_exit.h"
#include "lumecode/base/cc/braft_utils/braft_node.h"
#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/net/net_targets.h"
#include "lumecode/base/cc/logging/absl_logging_config.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpointer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_target_utils.h"

DEFINE_int32(
    opnet_substrate_replica_count,
    3,
    "Number of substrate replicas in the cluster (1, 3, or 5).");
DEFINE_string(
    opnet_substrate_node_id,
    "",
    "Unique node id for this replica.");
DEFINE_string(
    opnet_substrate_raft_peers,
    "",
    "Comma-separated raft peer list for the substrate cluster.");
DEFINE_string(
    opnet_substrate_manager_target,
    "",
    "Listen target for OpNetSubstrateManager service.");
DEFINE_string(
    opnet_substrate_node_target,
    "",
    "Listen target for OpNetSubstrateNode service.");
DEFINE_string(
    opnet_substrate_tls_cert_path,
    "",
    "Optional PEM certificate path required for tls:// substrate listen targets.");
DEFINE_string(
    opnet_substrate_tls_key_path,
    "",
    "Optional PEM private key path required for tls:// substrate listen targets.");
DEFINE_string(
    opnet_substrate_redirect_group_1_peers,
    "",
    "Comma-separated redirect targets for redirect group 1 aligned with "
    "opnet_substrate_raft_peers.");
DEFINE_string(
    opnet_substrate_redirect_group_2_peers,
    "",
    "Comma-separated redirect targets for redirect group 2 aligned with "
    "opnet_substrate_raft_peers.");
DEFINE_string(
    opnet_substrate_redirect_group_3_peers,
    "",
    "Comma-separated redirect targets for redirect group 3 aligned with "
    "opnet_substrate_raft_peers.");
DEFINE_string(
    opnet_substrate_redirect_group_1_hints,
    "",
    "Comma-separated reachable_address hints that select redirect group 1.");
DEFINE_string(
    opnet_substrate_redirect_group_2_hints,
    "",
    "Comma-separated reachable_address hints that select redirect group 2.");
DEFINE_string(
    opnet_substrate_redirect_group_3_hints,
    "",
    "Comma-separated reachable_address hints that select redirect group 3.");
DEFINE_bool(
    opnet_substrate_enable_periodic_diagnostics,
    false,
    "When true, periodically log substrate memory and state diagnostics.");
DEFINE_int32(
    opnet_substrate_periodic_diagnostics_interval_millis,
    10000,
    "Interval for periodic substrate diagnostics logs.");

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet {
namespace {
constexpr int kAdapterStartMaxAttempts = 30;
constexpr auto kAdapterStartRetryDelay = std::chrono::seconds(1);

struct ProcessMemorySnapshot {
  std::optional<uint64_t> vmRssBytes;
  std::optional<uint64_t> vmSizeBytes;
  std::optional<uint64_t> cgroupMemoryCurrentBytes;
  std::optional<uint64_t> cgroupMemoryMaxBytes;
  std::optional<uint64_t> cgroupAnonBytes;
  std::optional<uint64_t> cgroupFileBytes;
};

absl::Status validateReplicaCount(const int32_t replicaCount) {
  if (replicaCount == 1 || replicaCount == 3 || replicaCount == 5) {
    return absl::OkStatus();
  }
  return absl::InvalidArgumentError(
      absl::StrCat("Unsupported replica count: ", replicaCount));
}

absl::StatusOr<std::vector<std::string>> splitCommaList(
    const absl::string_view input,
    const absl::string_view label) {
  if (input.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(label, " must be provided"));
  }
  std::vector<std::string> values;
  for (absl::string_view token :
       absl::StrSplit(input, ',', absl::SkipEmpty())) {
    std::string trimmed = std::string(absl::StripAsciiWhitespace(token));
    if (!trimmed.empty()) {
      values.push_back(std::move(trimmed));
    }
  }
  if (values.empty()) {
    return absl::InvalidArgumentError(
        absl::StrCat(label, " must not be empty"));
  }
  return values;
}

std::string resolveListenTarget(
    const absl::string_view primary,
    const absl::string_view fallback) {
  if (!primary.empty()) {
    return std::string(primary);
  }
  return std::string(fallback);
}

std::string resolveInitialConf() {
  if (!FLAGS_braft_opnet_substrate_raft_initial_conf.empty()) {
    return FLAGS_braft_opnet_substrate_raft_initial_conf;
  }
  return FLAGS_opnet_substrate_raft_peers;
}

absl::Status validateRequired(absl::string_view value, absl::string_view label) {
  if (!value.empty()) {
    return absl::OkStatus();
  }
  return absl::InvalidArgumentError(absl::StrCat(label, " must be provided"));
}

absl::Status validatePositiveInt32(
    const int32_t value,
    const absl::string_view label) {
  if (value > 0) {
    return absl::OkStatus();
  }
  return absl::InvalidArgumentError(absl::StrCat(label, " must be > 0"));
}

absl::Status validateMaxDeliveryAttempts(const int32_t maxDeliveryAttempts) {
  if (maxDeliveryAttempts >= 0) {
    return absl::OkStatus();
  }
  return absl::InvalidArgumentError(
      "braft_opnet_state_machine_max_delivery_attempts must be >= 0");
}

// Substrate design §7.1: replicated time runs on steady_clock, whose rate only
// NTP disciplines. Warns when the kernel reports the clock unsynchronized (no
// NTP or chrony); an offset, however large, is not a warning.
void warnIfClockUnsynchronized() {
  struct timex clockState {};
  clockState.modes = 0;  // Read only.
  if (::ntp_adjtime(&clockState) == -1) {
    ABSL_LOG(INFO) << "[braft-opnet-substrate] could not read the kernel clock "
                      "synchronization state errno="
                   << errno;
    return;
  }
  if ((clockState.status & STA_UNSYNC) != 0) {
    ABSL_LOG(WARNING)
        << "[braft-opnet-substrate] the kernel reports the system clock "
           "unsynchronized (STA_UNSYNC): run NTP or chrony on this node, or "
           "replicated time drifts at this clock's uncorrected rate";
  }
}

bool isRetryableAdapterStartFailure(const absl::Status& status) {
  if (!absl::IsInvalidArgument(status) &&
      !absl::IsUnavailable(status) &&
      !absl::IsInternal(status)) {
    return false;
  }
  const std::string message = std::string(status.message());
  return absl::StrContains(message, "failed resolving host") ||
         absl::StrContains(message, "Name or service not known") ||
         absl::StrContains(message, "invalid peerId") ||
         absl::StrContains(message, "Server::Start failed") ||
         absl::StrContains(message, "Fail to listen");
}

std::string normalizeRaftAddressForLookup(const absl::string_view address) {
  std::string cleaned = std::string(absl::StripAsciiWhitespace(address));
  if (cleaned.empty()) {
    return cleaned;
  }
  size_t firstColon = cleaned.find(':');
  if (firstColon == std::string::npos) {
    return cleaned;
  }
  size_t secondColon = cleaned.find(':', firstColon + 1);
  if (secondColon == std::string::npos) {
    return cleaned;
  }
  size_t thirdColon = cleaned.find(':', secondColon + 1);
  if (thirdColon == std::string::npos) {
    return cleaned;
  }
  return cleaned.substr(0, secondColon);
}

absl::StatusOr<std::shared_ptr<const std::unordered_map<std::string, std::string>>>
buildLeaderTargetMap(
    const std::vector<std::string>& raftPeers,
    const std::string& targetsCsv,
    const absl::string_view label) {
  const absl::StatusOr<std::vector<std::string>> targets =
      splitCommaList(targetsCsv, label);
  if (!targets.ok()) {
    return targets.status();
  }
  if (targets->size() != raftPeers.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            label,
            " count must match opnet_substrate_raft_peers count."));
  }
  auto map = std::make_shared<std::unordered_map<std::string, std::string>>();
  for (size_t i = 0; i < raftPeers.size(); ++i) {
    const std::string raftPeer = raftPeers[i];
    const std::string target = (*targets)[i];
    if (raftPeer.empty() || target.empty()) {
      return absl::InvalidArgumentError(
          absl::StrCat(label, " entries must be non-empty."));
    }
    const absl::StatusOr<std::string> canonicalTarget =
        substrate::canonicalizeTarget(target);
    if (!canonicalTarget.ok()) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              label,
              " contains invalid target '",
              target,
              "': ",
              canonicalTarget.status()));
    }
    (*map)[raftPeer] = *canonicalTarget;
    const std::string normalizedRaftPeer = normalizeRaftAddressForLookup(raftPeer);
    if (!normalizedRaftPeer.empty()) {
      (*map)[normalizedRaftPeer] = *canonicalTarget;
    }
  }
  return std::shared_ptr<const std::unordered_map<std::string, std::string>>(map);
}

absl::StatusOr<std::shared_ptr<const std::unordered_set<std::string>>>
buildReachableAddressHintSet(
    const std::string& hintsCsv,
    const absl::string_view label) {
  const absl::StatusOr<std::vector<std::string>> hints =
      splitCommaList(hintsCsv, label);
  if (!hints.ok()) {
    return hints.status();
  }
  auto canonicalHints =
      std::make_shared<std::unordered_set<std::string>>();
  for (const std::string& hint : *hints) {
    const absl::StatusOr<std::string> canonicalHint =
        substrate::canonicalizeTarget(hint);
    if (!canonicalHint.ok()) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              label,
              " contains invalid reachable address hint '",
              hint,
              "': ",
              canonicalHint.status()));
    }
    canonicalHints->insert(*canonicalHint);
  }
  return std::shared_ptr<const std::unordered_set<std::string>>(canonicalHints);
}

std::optional<uint64_t> parseUint64(absl::string_view text) {
  const std::string trimmed = std::string(absl::StripAsciiWhitespace(text));
  if (trimmed.empty() || trimmed == "max") {
    return std::nullopt;
  }
  uint64_t value = 0;
  const char* begin = trimmed.data();
  const char* end = begin + trimmed.size();
  const auto [ptr, ec] = std::from_chars(begin, end, value);
  if (ec != std::errc() || ptr != end) {
    return std::nullopt;
  }
  return value;
}

std::optional<std::string> readTextFile(const std::string& path) {
  std::ifstream input(path);
  if (!input) {
    return std::nullopt;
  }
  return std::string(
      std::istreambuf_iterator<char>(input), std::istreambuf_iterator<char>());
}

std::optional<uint64_t> readProcStatusBytes(
    const std::string& label,
    const std::optional<std::string>& procStatus) {
  if (!procStatus.has_value()) {
    return std::nullopt;
  }
  for (absl::string_view line :
       absl::StrSplit(*procStatus, '\n', absl::SkipEmpty())) {
    if (!absl::StartsWith(line, label)) {
      continue;
    }
    std::vector<absl::string_view> parts =
        absl::StrSplit(line, absl::ByAnyChar(" \t"), absl::SkipEmpty());
    if (parts.size() < 2) {
      return std::nullopt;
    }
    const std::optional<uint64_t> valueKb = parseUint64(parts[1]);
    if (!valueKb.has_value()) {
      return std::nullopt;
    }
    return *valueKb * 1024ULL;
  }
  return std::nullopt;
}

std::optional<uint64_t> readMemoryStatValue(
    const std::string& key,
    const std::optional<std::string>& memoryStat) {
  if (!memoryStat.has_value()) {
    return std::nullopt;
  }
  for (absl::string_view line :
       absl::StrSplit(*memoryStat, '\n', absl::SkipEmpty())) {
    std::vector<absl::string_view> parts =
        absl::StrSplit(line, absl::ByAnyChar(" \t"), absl::SkipEmpty());
    if (parts.size() != 2 || parts[0] != key) {
      continue;
    }
    return parseUint64(parts[1]);
  }
  return std::nullopt;
}

ProcessMemorySnapshot collectProcessMemorySnapshot() {
  const std::optional<std::string> procStatus = readTextFile("/proc/self/status");
  const std::optional<std::string> memoryStat =
      readTextFile("/sys/fs/cgroup/memory.stat");
  ProcessMemorySnapshot snapshot;
  snapshot.vmRssBytes = readProcStatusBytes("VmRSS:", procStatus);
  snapshot.vmSizeBytes = readProcStatusBytes("VmSize:", procStatus);
  snapshot.cgroupMemoryCurrentBytes =
      parseUint64(readTextFile("/sys/fs/cgroup/memory.current").value_or(""));
  snapshot.cgroupMemoryMaxBytes =
      parseUint64(readTextFile("/sys/fs/cgroup/memory.max").value_or(""));
  snapshot.cgroupAnonBytes = readMemoryStatValue("anon", memoryStat);
  snapshot.cgroupFileBytes = readMemoryStatValue("file", memoryStat);
  return snapshot;
}

std::string formatOptionalBytes(const std::optional<uint64_t> value) {
  if (!value.has_value()) {
    return "n/a";
  }
  return std::to_string(*value);
}

// The shutdown signals the replica handles (substrate design §14.2, fenced
// shutdown).
constexpr int kShutdownSignals[] = {SIGTERM, SIGINT};

// Write end of the pipe onShutdownSignal writes the signal number to; read by
// the shutdown thread. Set once, before the handler is installed.
int gShutdownPipeWriteFd = -1;

// Async-signal-safe: writes one byte, the signal number, and nothing else.
// The shutdown thread does the work.
void onShutdownSignal(const int signalNumber) {
  const int savedErrno = errno;
  const unsigned char signalByte = static_cast<unsigned char>(signalNumber);
  static_cast<void>(::write(gShutdownPipeWriteFd, &signalByte, 1));
  errno = savedErrno;
}

// The shutdown signal handler could not be installed.
class ShutdownSignalError final : public std::runtime_error {
 public:
  explicit ShutdownSignalError(const std::string& message)
      : std::runtime_error(message) {}
};

// Installs onShutdownSignal for every kShutdownSignals entry and returns the
// pipe's read end. Before this runs, a shutdown signal ends the process by its
// default action, as it always did. Throws ShutdownSignalError.
int installShutdownSignalHandler() {
  int pipeFds[2] = {-1, -1};
  if (::pipe2(pipeFds, O_CLOEXEC) != 0) {
    throw ShutdownSignalError(
        absl::StrCat("creating the shutdown pipe failed: errno=", errno));
  }
  gShutdownPipeWriteFd = pipeFds[1];
  struct sigaction action {};
  action.sa_handler = onShutdownSignal;
  sigemptyset(&action.sa_mask);
  action.sa_flags = SA_RESTART;
  for (const int signalNumber : kShutdownSignals) {
    if (::sigaction(signalNumber, &action, nullptr) != 0) {
      throw ShutdownSignalError(absl::StrCat(
          "installing the handler for signal ",
          signalNumber,
          " failed: errno=",
          errno));
    }
  }
  return pipeFds[0];
}

// Runs on the shutdown thread once a shutdown signal arrived. Fenced, the
// replica fsyncs its log tail once (syncReplicaLogTail: retried up to three
// times if a file vanished mid-listing, then SNAPSHOT_BUSY), so an entry
// appended after the final checkpoint (a configuration change) is durable
// too. A failure is logged and the process exits as below. Fenced or not, it then restores the
// signal's default action and re-raises it, which ends the process by the
// signal as before this handler existed. Run as PID 1 (a container without an
// init), the kernel ignores a SIG_DFL SIGTERM or SIGINT, so the re-raise does
// nothing and the process ends at the _Exit(128 + signal) below instead.
[[noreturn]] void shutDownOnSignal(
    const int signalNumber,
    const substrate::OpNetSubstrateStateMachineAdapter& adapter,
    lumesof::braft_utils::BraftNode* raftNode) {
  const std::optional<
      state_machine::DeterministicMultiQueueStateMachine::FencePair>
      mutationFence = adapter.appliedFence();
  if (mutationFence.has_value()) {
    ABSL_LOG(INFO) << "[braft-opnet-substrate] shutdown signal="
                   << signalNumber << " while fenced hibernation_id="
                   << mutationFence->hibernationId
                   << " generation=" << mutationFence->generation
                   << "; syncing the log tail";
    try {
      substrate::syncReplicaLogTail(raftNode, FLAGS_opnet_substrate_node_id);
      ABSL_LOG(INFO) << "[braft-opnet-substrate] fenced shutdown: log tail "
                        "synced";
    } catch (const substrate::OpNetSubstrateCheckpointError& error) {
      ABSL_LOG(ERROR) << "[braft-opnet-substrate] fenced shutdown: log tail "
                         "sync failed: "
                      << error.what();
    }
  } else {
    ABSL_LOG(INFO) << "[braft-opnet-substrate] shutdown signal="
                   << signalNumber << "; not fenced, no log tail sync";
  }
  struct sigaction defaultAction {};
  defaultAction.sa_handler = SIG_DFL;
  sigemptyset(&defaultAction.sa_mask);
  static_cast<void>(::sigaction(signalNumber, &defaultAction, nullptr));
  sigset_t unblocked;
  sigemptyset(&unblocked);
  sigaddset(&unblocked, signalNumber);
  static_cast<void>(::pthread_sigmask(SIG_UNBLOCK, &unblocked, nullptr));
  static_cast<void>(::raise(signalNumber));
  // Reached only as PID 1, where the kernel ignores the default action. Exit
  // with the shell's convention for death by that signal.
  std::_Exit(128 + signalNumber);
}

}  // namespace

int runSubstrateMain(int argc, char** argv) {
  butil::AtExitManager atExitManager;
  ::gflags::ParseCommandLineFlags(&argc, &argv, true);
  static_cast<void>(absl::SetGlobalVLogLevel(std::max(0, FLAGS_v)));

  const std::string instanceId = FLAGS_opnet_substrate_node_id.empty()
                                     ? "unknown"
                                     : FLAGS_opnet_substrate_node_id;
  lumesof::logging::AbslLoggingConfig loggingConfig =
      lumesof::logging::abslLoggingConfigFromEnv(
          "braft-opnet-substrate",
          absl::StrCat("braft-opnet-substrate:", instanceId));
  // An explicit --v wins over the level LUMESOF_LOG_LEVEL implies (DEBUG is
  // 1, anything else 0), as lumesof::initLumesof does: without this the env
  // level reset the verbosity --v had set above, and VLOG(2) was unreachable.
  ::gflags::CommandLineFlagInfo vFlagInfo;
  if (::gflags::GetCommandLineFlagInfo("v", &vFlagInfo) &&
      !vFlagInfo.is_default) {
    loggingConfig.vlogLevel =
        std::max(loggingConfig.vlogLevel, std::max(0, FLAGS_v));
  }
  const absl::Status loggingStatus =
      lumesof::logging::configureAbslLogging(loggingConfig);
  if (!loggingStatus.ok()) {
    std::cerr << "Failed configuring substrate logging: " << loggingStatus
              << "\n";
    return 2;
  }
  warnIfClockUnsynchronized();

  const absl::Status replicaStatus =
      validateReplicaCount(FLAGS_opnet_substrate_replica_count);
  if (!replicaStatus.ok()) {
    std::cerr << "Invalid replica count: " << replicaStatus << "\n";
    return 2;
  }

  const absl::Status maxDeliveryAttemptsStatus = validateMaxDeliveryAttempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);
  if (!maxDeliveryAttemptsStatus.ok()) {
    std::cerr << "Invalid max delivery attempts: " << maxDeliveryAttemptsStatus
              << "\n";
    return 2;
  }

  const std::string managerTarget = resolveListenTarget(
      FLAGS_opnet_substrate_manager_target,
      FLAGS_braft_opnet_substrate_manager_listen_address);
  const std::string nodeTarget = resolveListenTarget(
      FLAGS_opnet_substrate_node_target,
      FLAGS_braft_opnet_substrate_node_listen_address);
  const std::string initialConf = resolveInitialConf();

  for (const auto& check : {
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_group_id,
               "braft_opnet_substrate_raft_group_id"),
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_peer_id,
               "braft_opnet_substrate_raft_peer_id"),
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_listen_address,
               "braft_opnet_substrate_raft_listen_address"),
           std::pair<absl::string_view, absl::string_view>(
               initialConf,
               "opnet_substrate_raft_peers"),
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_log_uri,
               "braft_opnet_substrate_raft_log_uri"),
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_meta_uri,
               "braft_opnet_substrate_raft_meta_uri"),
           std::pair<absl::string_view, absl::string_view>(
               FLAGS_braft_opnet_substrate_raft_snapshot_uri,
               "braft_opnet_substrate_raft_snapshot_uri"),
           std::pair<absl::string_view, absl::string_view>(
               managerTarget,
               "opnet_substrate_manager_target"),
           std::pair<absl::string_view, absl::string_view>(
               nodeTarget,
               "opnet_substrate_node_target"),
       }) {
    const absl::Status requiredStatus =
        validateRequired(check.first, check.second);
    if (!requiredStatus.ok()) {
      std::cerr << "Invalid substrate configuration: " << requiredStatus
                << "\n";
      return 2;
    }
  }

  const absl::StatusOr<std::vector<std::string>> raftPeers =
      splitCommaList(FLAGS_opnet_substrate_raft_peers, "opnet_substrate_raft_peers");
  if (!raftPeers.ok()) {
    std::cerr << "Invalid substrate configuration: " << raftPeers.status()
              << "\n";
    return 2;
  }
  const absl::StatusOr<
      std::shared_ptr<const std::unordered_map<std::string, std::string>>>
      redirectGroup1LeaderTargets = buildLeaderTargetMap(
          *raftPeers,
          FLAGS_opnet_substrate_redirect_group_1_peers,
          "opnet_substrate_redirect_group_1_peers");
  if (!redirectGroup1LeaderTargets.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup1LeaderTargets.status() << "\n";
    return 2;
  }
  const absl::StatusOr<
      std::shared_ptr<const std::unordered_map<std::string, std::string>>>
      redirectGroup2LeaderTargets = buildLeaderTargetMap(
          *raftPeers,
          FLAGS_opnet_substrate_redirect_group_2_peers,
          "opnet_substrate_redirect_group_2_peers");
  if (!redirectGroup2LeaderTargets.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup2LeaderTargets.status() << "\n";
    return 2;
  }
  const absl::StatusOr<
      std::shared_ptr<const std::unordered_map<std::string, std::string>>>
      redirectGroup3LeaderTargets = buildLeaderTargetMap(
          *raftPeers,
          FLAGS_opnet_substrate_redirect_group_3_peers,
          "opnet_substrate_redirect_group_3_peers");
  if (!redirectGroup3LeaderTargets.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup3LeaderTargets.status() << "\n";
    return 2;
  }
  const absl::StatusOr<std::shared_ptr<const std::unordered_set<std::string>>>
      redirectGroup1Hints = buildReachableAddressHintSet(
          FLAGS_opnet_substrate_redirect_group_1_hints,
          "opnet_substrate_redirect_group_1_hints");
  if (!redirectGroup1Hints.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup1Hints.status() << "\n";
    return 2;
  }
  const absl::StatusOr<std::shared_ptr<const std::unordered_set<std::string>>>
      redirectGroup2Hints = buildReachableAddressHintSet(
          FLAGS_opnet_substrate_redirect_group_2_hints,
          "opnet_substrate_redirect_group_2_hints");
  if (!redirectGroup2Hints.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup2Hints.status() << "\n";
    return 2;
  }
  const absl::StatusOr<std::shared_ptr<const std::unordered_set<std::string>>>
      redirectGroup3Hints = buildReachableAddressHintSet(
          FLAGS_opnet_substrate_redirect_group_3_hints,
          "opnet_substrate_redirect_group_3_hints");
  if (!redirectGroup3Hints.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << redirectGroup3Hints.status() << "\n";
    return 2;
  }
  const absl::Status snapshotTriggerFlagStatus =
      substrate::validateSnapshotTriggerFlags();
  if (!snapshotTriggerFlagStatus.ok()) {
    std::cerr << "Invalid substrate configuration: "
              << snapshotTriggerFlagStatus << "\n";
    return 2;
  }
  // Before anything starts: a refused hold configuration (with braft's
  // leader lease on, substrate design §7.2) exits here with the reason.
  for (const absl::Status& flagStatus :
       {substrate::validateCampaignHoldFlags(),
        substrate::validateTestonlyApplyDelayFlag()}) {
    if (!flagStatus.ok()) {
      std::cerr << "Invalid substrate configuration: " << flagStatus << "\n";
      return 2;
    }
  }
  lumesof::braft_utils::BraftNodeConfig raftConfig;
  raftConfig.groupId = FLAGS_braft_opnet_substrate_raft_group_id;
  raftConfig.peerId = FLAGS_braft_opnet_substrate_raft_peer_id;
  raftConfig.listenAddress =
      FLAGS_braft_opnet_substrate_raft_listen_address;
  raftConfig.initialConf = initialConf;
  raftConfig.logUri = FLAGS_braft_opnet_substrate_raft_log_uri;
  raftConfig.raftMetaUri = FLAGS_braft_opnet_substrate_raft_meta_uri;
  raftConfig.snapshotUri = FLAGS_braft_opnet_substrate_raft_snapshot_uri;
  raftConfig.electionTimeoutMs =
      FLAGS_braft_opnet_substrate_raft_election_timeout_ms;
  raftConfig.snapshotIntervalS =
      FLAGS_braft_opnet_substrate_raft_snapshot_interval_s;
  raftConfig.snapshotEntryInterval =
      FLAGS_braft_opnet_substrate_snapshot_entry_interval;
  raftConfig.snapshotMinSpacingS =
      FLAGS_braft_opnet_substrate_snapshot_min_spacing_s;
  raftConfig.campaignHoldApplyLagEntries =
      FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries;
  raftConfig.campaignHoldElectionTimeoutMs =
      FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms;
  raftConfig.disableCli = FLAGS_braft_opnet_substrate_raft_disable_cli;
  raftConfig.maxReadinessApplyLagEntries =
      FLAGS_braft_opnet_substrate_raft_max_readiness_apply_lag_entries;
  raftConfig.maxWriteApplyLagEntries =
      FLAGS_braft_opnet_substrate_raft_max_write_apply_lag_entries;
  raftConfig.maxLocalReadApplyLagEntries =
      FLAGS_braft_opnet_substrate_raft_max_local_read_apply_lag_entries;
  raftConfig.maxLinearizableReadApplyLagEntries =
      FLAGS_braft_opnet_substrate_raft_max_linearizable_read_apply_lag_entries;

  auto stateMachine = std::make_unique<
      state_machine::DeterministicMultiQueueStateMachine>();
  auto commandCodec = std::make_unique<
      substrate::OpNetSubstrateCommandCodecAdapter>();
  auto snapshotCodec = std::make_unique<
      substrate::OpNetSubstrateSnapshotCodecAdapter>();

  lumesof::braft_utils::DeterministicStateMachineAdapterOptions adapterOptions;
  if (FLAGS_braft_opnet_substrate_testonly_apply_delay_micros > 0) {
    adapterOptions.testonlyApplyDelay = absl::Microseconds(
        FLAGS_braft_opnet_substrate_testonly_apply_delay_micros);
    ABSL_LOG(WARNING)
        << "[braft-opnet-substrate] TEST ONLY: every raft entry's apply is "
           "delayed by "
        << FLAGS_braft_opnet_substrate_testonly_apply_delay_micros
        << " us (--braft_opnet_substrate_testonly_apply_delay_micros); never "
           "set this in a deployment";
  }
  auto deterministicAdapter = std::make_unique<
      lumesof::braft_utils::DeterministicStateMachineAdapter>(
      stateMachine.get(),
      commandCodec.get(),
      snapshotCodec.get(),
      adapterOptions);
  auto raftNode = std::make_unique<lumesof::braft_utils::BraftNode>(
      raftConfig, deterministicAdapter.get());

  substrate::OpNetSubstrateStateMachineAdapter adapter(
      raftNode.get(),
      std::move(stateMachine),
      std::move(commandCodec),
      std::move(snapshotCodec));
  absl::Status adapterStartStatus = absl::UnknownError("adapter start not attempted");
  for (int attempt = 1; attempt <= kAdapterStartMaxAttempts; ++attempt) {
    adapterStartStatus = adapter.start();
    if (adapterStartStatus.ok()) {
      break;
    }
    if (!isRetryableAdapterStartFailure(adapterStartStatus) ||
        attempt == kAdapterStartMaxAttempts) {
      ABSL_LOG(ERROR) << "[braft-opnet-substrate] adapter start failed: "
                      << adapterStartStatus << " attempt=" << attempt
                      << "/" << kAdapterStartMaxAttempts;
      return 2;
    }
    ABSL_LOG(WARNING)
        << "[braft-opnet-substrate] adapter start transient failure; retrying: "
        << adapterStartStatus << " attempt=" << attempt << "/"
        << kAdapterStartMaxAttempts;
    std::this_thread::sleep_for(kAdapterStartRetryDelay);
  }
  ABSL_LOG(INFO) << "[braft-opnet-substrate][raft] started group="
                 << raftConfig.groupId << " peer=" << raftConfig.peerId;

  const absl::Cleanup adapterCleanup([&adapter]() {
    const absl::Status stopStatus = adapter.stop();
    if (!stopStatus.ok()) {
      ABSL_LOG(ERROR) << "[braft-opnet-substrate] adapter stop failed: "
                      << stopStatus;
    }
  });

  substrate::OpNetSubstrateManagerGrpcService managerService(
      &adapter,
      *redirectGroup1LeaderTargets,
      *redirectGroup1Hints,
      *redirectGroup2LeaderTargets,
      *redirectGroup2Hints,
      *redirectGroup3LeaderTargets,
      *redirectGroup3Hints);
  const lumesof::base::net::NetTargets managerListenTargets =
      lumesof::base::net::NetTargets::parse(managerTarget);
  const absl::StatusOr<std::shared_ptr<::grpc::ServerCredentials>>
      managerCredentials = lumesof::base::net::buildServerCredentials(
          managerListenTargets,
          FLAGS_opnet_substrate_tls_cert_path,
          FLAGS_opnet_substrate_tls_key_path);
  if (!managerCredentials.ok()) {
    ABSL_LOG(ERROR) << "[braft-opnet-substrate] invalid manager TLS config: "
                    << managerCredentials.status();
    return 2;
  }
  ::grpc::ServerBuilder managerBuilder;
  managerListenTargets.addListeningPorts(
      &managerBuilder,
      *managerCredentials,
      "braft-opnet-substrate-manager");
  managerBuilder.RegisterService(&managerService);
  std::unique_ptr<::grpc::Server> managerServer =
      managerBuilder.BuildAndStart();
  if (managerServer == nullptr) {
    ABSL_LOG(ERROR) << "[braft-opnet-substrate] failed to start manager server";
    return 2;
  }

  substrate::OpNetSubstrateReplicaCheckpointer replicaCheckpointer(
      raftNode.get(),
      FLAGS_opnet_substrate_node_id,
      FLAGS_braft_opnet_substrate_claim_name);
  substrate::OpNetSubstrateNodeGrpcService nodeService(
      &adapter,
      *redirectGroup1LeaderTargets,
      *redirectGroup1Hints,
      *redirectGroup2LeaderTargets,
      *redirectGroup2Hints,
      *redirectGroup3LeaderTargets,
      *redirectGroup3Hints);
  nodeService.setReplicaCheckpointer(&replicaCheckpointer);
  const lumesof::base::net::NetTargets nodeListenTargets =
      lumesof::base::net::NetTargets::parse(nodeTarget);
  const absl::StatusOr<std::shared_ptr<::grpc::ServerCredentials>>
      nodeCredentials = lumesof::base::net::buildServerCredentials(
          nodeListenTargets,
          FLAGS_opnet_substrate_tls_cert_path,
          FLAGS_opnet_substrate_tls_key_path);
  if (!nodeCredentials.ok()) {
    ABSL_LOG(ERROR) << "[braft-opnet-substrate] invalid node TLS config: "
                    << nodeCredentials.status();
    return 2;
  }
  ::grpc::ServerBuilder nodeBuilder;
  nodeListenTargets.addListeningPorts(
      &nodeBuilder,
      *nodeCredentials,
      "braft-opnet-substrate-node");
  nodeBuilder.RegisterService(&nodeService);
  std::unique_ptr<::grpc::Server> nodeServer =
      nodeBuilder.BuildAndStart();
  if (nodeServer == nullptr) {
    ABSL_LOG(ERROR) << "[braft-opnet-substrate] failed to start node server";
    return 2;
  }

  if (FLAGS_braft_opnet_substrate_enable_garbage_collect &&
      FLAGS_braft_opnet_substrate_garbage_collect_interval_millis <= 0) {
    ABSL_LOG(ERROR)
        << "[braft-opnet-substrate] invalid garbage collect interval: "
        << FLAGS_braft_opnet_substrate_garbage_collect_interval_millis;
    return 2;
  }
  // Substrate design §15.2: the call deadlock detector always runs.
  for (const auto& check : {
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_call_deadlock_grace_period_millis,
               "braft_opnet_substrate_call_deadlock_grace_period_millis"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_call_deadlock_check_interval_millis,
               "braft_opnet_substrate_call_deadlock_check_interval_millis"),
       }) {
    const absl::Status deadlockFlagStatus =
        validatePositiveInt32(check.first, check.second);
    if (!deadlockFlagStatus.ok()) {
      ABSL_LOG(ERROR) << "[braft-opnet-substrate] invalid call deadlock flag: "
                      << deadlockFlagStatus;
      return 2;
    }
  }
  if (FLAGS_opnet_substrate_enable_periodic_diagnostics &&
      FLAGS_opnet_substrate_periodic_diagnostics_interval_millis <= 0) {
    ABSL_LOG(ERROR)
        << "[braft-opnet-substrate] invalid diagnostics interval: "
        << FLAGS_opnet_substrate_periodic_diagnostics_interval_millis;
    return 2;
  }
  for (const auto& check : {
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_dequeue_long_poll_timeout_millis,
               "braft_opnet_substrate_dequeue_long_poll_timeout_millis"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_max_waiters_global,
               "braft_opnet_substrate_max_waiters_global"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_max_waiters_per_queue,
               "braft_opnet_substrate_max_waiters_per_queue"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_max_waiters_per_stream,
               "braft_opnet_substrate_max_waiters_per_stream"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_waiter_timeout_scan_batch_size,
               "braft_opnet_substrate_waiter_timeout_scan_batch_size"),
           std::pair<int32_t, absl::string_view>(
               FLAGS_braft_opnet_substrate_connection_queue_cache_capacity,
               "braft_opnet_substrate_connection_queue_cache_capacity"),
       }) {
    const absl::Status limitStatus = validatePositiveInt32(check.first, check.second);
    if (!limitStatus.ok()) {
      ABSL_LOG(ERROR) << "[braft-opnet-substrate] invalid long-poll flag: "
                      << limitStatus;
      return 2;
    }
  }

  // Before any loop thread starts, so the failure's return leaves none to
  // join.
  int shutdownPipeReadFd = -1;
  try {
    shutdownPipeReadFd = installShutdownSignalHandler();
  } catch (const ShutdownSignalError& error) {
    ABSL_LOG(ERROR) << "[braft-opnet-substrate] " << error.what();
    return 2;
  }
  std::thread shutdownThread(
      [readFd = shutdownPipeReadFd, &adapter, raftNodePtr = raftNode.get()]() {
        unsigned char signalByte = 0;
        ssize_t readCount = 0;
        do {
          readCount = ::read(readFd, &signalByte, 1);
        } while (readCount < 0 && errno == EINTR);
        if (readCount != 1 || signalByte == 0) {
          // Woken for a normal exit, not by a signal.
          return;
        }
        shutDownOnSignal(signalByte, adapter, raftNodePtr);
      });

  std::atomic<bool> stopGcLoop{false};
  std::thread gcThread;
  std::atomic<bool> stopDiagnosticsLoop{false};
  std::thread diagnosticsThread;
  if (FLAGS_braft_opnet_substrate_enable_garbage_collect) {
    const std::chrono::milliseconds gcInterval(
        FLAGS_braft_opnet_substrate_garbage_collect_interval_millis);
    gcThread = std::thread([&adapter, &stopGcLoop, gcInterval]() {
      uint64_t totalExpiredNackCount = 0;
      uint64_t nonZeroExpirySweepCount = 0;
      // Whether the current fenced period has been logged, so it is logged
      // once rather than every run.
      bool fencedPeriodLogged = false;
      ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic garbage collection "
                        "enabled interval_ms="
                     << gcInterval.count();
      while (!stopGcLoop.load(std::memory_order_acquire)) {
        std::this_thread::sleep_for(gcInterval);
        if (stopGcLoop.load(std::memory_order_acquire)) {
          break;
        }
        if (!adapter.isLeader()) {
          continue;
        }
        // Substrate design §14.1: while the applied state is fenced the
        // leader appends no periodic command. Every leader reads the fence
        // from applied state. A leader elected before it has applied F can
        // still append up to three periodic entries after F (one run); the
        // state machine rejects them at apply, so state does not change. This
        // skip keeps them out of the log; the state machine is the guarantee.
        const std::optional<
            state_machine::DeterministicMultiQueueStateMachine::FencePair>
            mutationFence = adapter.appliedFence();
        if (mutationFence.has_value()) {
          if (!fencedPeriodLogged) {
            ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic commands "
                              "suspended while fenced hibernation_id="
                           << mutationFence->hibernationId
                           << " generation=" << mutationFence->generation;
            fencedPeriodLogged = true;
          }
          continue;
        }
        if (fencedPeriodLogged) {
          ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic commands "
                            "resumed; the mutation fence is clear";
          fencedPeriodLogged = false;
        }
        const absl::Status fenceStatus = adapter.publishTimeFenceTick();
        if (!fenceStatus.ok() &&
            fenceStatus.code() != absl::StatusCode::kUnavailable &&
            fenceStatus.code() != absl::StatusCode::kFailedPrecondition) {
          ABSL_LOG(WARNING) << "[braft-opnet-substrate] periodic time fence "
                               "tick failed: "
                            << fenceStatus;
        }
        const absl::StatusOr<uint64_t> reclaimedRootCount =
            adapter.publishPromiseMaintenanceTick();
        if (reclaimedRootCount.ok()) {
          if (*reclaimedRootCount > 0) {
            ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic Promise "
                              "maintenance reclaimed roots count="
                           << *reclaimedRootCount;
          }
        } else if (
            reclaimedRootCount.status().code() != absl::StatusCode::kUnavailable &&
            reclaimedRootCount.status().code() !=
                absl::StatusCode::kFailedPrecondition) {
          ABSL_LOG(WARNING) << "[braft-opnet-substrate] periodic Promise "
                               "maintenance tick failed: "
                            << reclaimedRootCount.status();
        }
        const absl::StatusOr<uint64_t> expiredNackCount = adapter.garbageCollect();
        if (expiredNackCount.ok()) {
          if (*expiredNackCount > 0) {
            totalExpiredNackCount += *expiredNackCount;
            ++nonZeroExpirySweepCount;
            ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic garbage collect "
                              "requeued expired pending messages count="
                           << *expiredNackCount;
          }
          continue;
        }
        const absl::StatusCode code = expiredNackCount.status().code();
        if (code == absl::StatusCode::kUnavailable ||
            code == absl::StatusCode::kFailedPrecondition) {
          ABSL_VLOG(1) << "[braft-opnet-substrate] periodic garbage collect "
                          "transient failure: "
                       << expiredNackCount.status();
          continue;
        }
        ABSL_LOG(WARNING) << "[braft-opnet-substrate] periodic garbage collect "
                             "failed: "
                          << expiredNackCount.status();
      }
      ABSL_LOG(INFO) << "[braft-opnet-substrate] periodic garbage collection "
                        "stopped"
                     << " non_zero_expiry_sweeps=" << nonZeroExpirySweepCount
                     << " total_expired_requeued=" << totalExpiredNackCount;
    });
  }
  if (FLAGS_opnet_substrate_enable_periodic_diagnostics) {
    const std::chrono::milliseconds diagnosticsInterval(
        FLAGS_opnet_substrate_periodic_diagnostics_interval_millis);
    diagnosticsThread = std::thread(
        [&adapter, &stopDiagnosticsLoop, diagnosticsInterval]() {
          std::optional<bool> lastLeaderState;
          ABSL_LOG(INFO)
              << "[braft-opnet-substrate] periodic diagnostics enabled "
              << "interval_ms=" << diagnosticsInterval.count();
          while (!stopDiagnosticsLoop.load(std::memory_order_acquire)) {
            std::this_thread::sleep_for(diagnosticsInterval);
            if (stopDiagnosticsLoop.load(std::memory_order_acquire)) {
              break;
            }

            const bool isLeader = adapter.isLeader();
            if (!lastLeaderState.has_value() || *lastLeaderState != isLeader) {
              const absl::StatusOr<std::string> leaderAddress =
                  adapter.currentLeaderAddress();
              ABSL_LOG(INFO)
                  << "[braft-opnet-substrate][diagnostics] leadership_transition "
                  << "is_leader=" << isLeader
                  << " leader_address="
                  << (leaderAddress.ok() ? *leaderAddress
                                         : std::string(leaderAddress.status().message()));
              lastLeaderState = isLeader;
            }

            const ProcessMemorySnapshot memorySnapshot =
                collectProcessMemorySnapshot();
            const absl::StatusOr<
                substrate::OpNetSubstrateStateMachineAdapter::DiagnosticsSnapshot>
                diagnostics = adapter.buildDiagnosticsSnapshot();
            if (!diagnostics.ok()) {
              ABSL_LOG(WARNING)
                  << "[braft-opnet-substrate][diagnostics] snapshot failed: "
                  << diagnostics.status()
                  << " vm_rss_bytes="
                  << formatOptionalBytes(memorySnapshot.vmRssBytes)
                  << " cgroup_current_bytes="
                  << formatOptionalBytes(
                         memorySnapshot.cgroupMemoryCurrentBytes);
              continue;
            }

            const absl::StatusOr<std::string> leaderAddress =
                adapter.currentLeaderAddress();
            ABSL_LOG(INFO)
                << "[braft-opnet-substrate][diagnostics]"
                << " is_leader=" << diagnostics->isLeader
                << " leader_address="
                << (leaderAddress.ok() ? *leaderAddress
                                       : std::string(leaderAddress.status().message()))
                << " last_applied_index="
                << diagnostics->readMetadata.lastAppliedIndex
                << " last_applied_term="
                << diagnostics->readMetadata.lastAppliedTerm
                << " has_applied_term="
                << diagnostics->readMetadata.hasAppliedTerm
                << " jobs=" << diagnostics->jobCount
                << " nodes=" << diagnostics->nodeCount
                << " queues=" << diagnostics->queueCount
                << " connections=" << diagnostics->connectionCount
                << " scatterers=" << diagnostics->scattererCount
                << " gatherers=" << diagnostics->gathererCount
                << " ready_messages=" << diagnostics->readyMessageCount
                << " tracked_messages=" << diagnostics->trackedMessageCount
                << " pending_acks=" << diagnostics->pendingAckCount
                << " tombstones_current="
                << diagnostics->currentEpochTombstoneCount
                << " tombstones_previous="
                << diagnostics->previousEpochTombstoneCount
                << " gatherer_parent_tickets="
                << diagnostics->gathererParentTicketCount
                << " gatherer_child_tickets="
                << diagnostics->gathererChildTicketCount
                << " gatherer_delivery_ready_messages="
                << diagnostics->gathererDeliveryReadyMessageCount
                << " gatherer_delivery_tracked_messages="
                << diagnostics->gathererDeliveryTrackedMessageCount
                << " gatherer_delivery_pending_acks="
                << diagnostics->gathererDeliveryPendingAckCount
                << " vm_rss_bytes="
                << formatOptionalBytes(memorySnapshot.vmRssBytes)
                << " vm_size_bytes="
                << formatOptionalBytes(memorySnapshot.vmSizeBytes)
                << " cgroup_current_bytes="
                << formatOptionalBytes(memorySnapshot.cgroupMemoryCurrentBytes)
                << " cgroup_max_bytes="
                << formatOptionalBytes(memorySnapshot.cgroupMemoryMaxBytes)
                << " cgroup_anon_bytes="
                << formatOptionalBytes(memorySnapshot.cgroupAnonBytes)
                << " cgroup_file_bytes="
                << formatOptionalBytes(memorySnapshot.cgroupFileBytes);
          }
          ABSL_LOG(INFO)
              << "[braft-opnet-substrate] periodic diagnostics stopped";
        });
  }

  // Its own leader timer, independent of the garbage-collect loop (substrate
  // design §15.2).
  nodeService.startCallDeadlockDetector();

  ABSL_LOG(INFO) << "[braft-opnet-substrate] manager listening on "
                 << managerTarget;
  ABSL_LOG(INFO) << "[braft-opnet-substrate] node listening on " << nodeTarget;

  std::thread managerThread([&managerServer]() { managerServer->Wait(); });
  std::thread nodeThread([&nodeServer]() { nodeServer->Wait(); });
  managerThread.join();
  nodeThread.join();
  const unsigned char wakeByte = 0;
  static_cast<void>(::write(gShutdownPipeWriteFd, &wakeByte, 1));
  shutdownThread.join();
  nodeService.stopCallDeadlockDetector();
  stopGcLoop.store(true, std::memory_order_release);
  stopDiagnosticsLoop.store(true, std::memory_order_release);
  if (gcThread.joinable()) {
    gcThread.join();
  }
  if (diagnosticsThread.joinable()) {
    diagnosticsThread.join();
  }

  return 0;
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet

int main(int argc, char** argv) {
  return lumecode::lumeflow::runtime::v1::opnet::braft_opnet::runSubstrateMain(
      argc, argv);
}
