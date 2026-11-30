#include "lumecode/base/cc/braft_utils/braft_node.h"

#include <arpa/inet.h>
#include <algorithm>
#include <cerrno>
#include <chrono>
#include <condition_variable>
#include <cstdint>
#include <filesystem>
#include <mutex>
#include <netdb.h>
#include <string>
#include <system_error>
#include <thread>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/absl_log.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_join.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include <braft/errno.pb.h>
#include <braft/raft.h>
#include <butil/iobuf.h>

#include "lumecode/base/cc/braft_utils/campaign_hold_bounds.h"
#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"
#include "lumecode/base/cc/braft_utils/observability.h"
#include "lumecode/base/cc/braft_utils/posix_file_syncer.h"

namespace lumesof::braft_utils {
namespace {

class ApplyWaitClosure final : public braft::Closure, public IApplyResultSink {
 public:
  void setApplyResult(const ApplyResultPayload& payload) override {
    std::lock_guard<std::mutex> lock(mutex_);
    applyResult_ = payload;
    hasApplyResult_ = true;
  }

  void Run() override {
    // The waiter destroys this closure right after wait() returns, so the
    // notify must finish before the lock is released.
    std::lock_guard<std::mutex> lock(mutex_);
    done_ = true;
    conditionVariable_.notify_one();
  }

  void wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    conditionVariable_.wait(lock, [this]() { return done_; });
  }

  bool hasApplyResult() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return hasApplyResult_;
  }

  ApplyResultPayload applyResult() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return applyResult_;
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool done_ = false;
  bool hasApplyResult_ = false;
  ApplyResultPayload applyResult_;
};

class SnapshotWaitClosure final : public braft::Closure {
 public:
  void Run() override {
    // The waiter destroys this closure right after wait() returns, so the
    // notify must finish before the lock is released.
    std::lock_guard<std::mutex> lock(mutex_);
    done_ = true;
    conditionVariable_.notify_one();
  }

  void wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    conditionVariable_.wait(lock, [this]() { return done_; });
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool done_ = false;
};

absl::Status _toAbslStatus(const butil::Status& status) {
  if (status.ok()) {
    return absl::OkStatus();
  }
  switch (status.error_code()) {
    case EINVAL:
      return absl::InvalidArgumentError(status.error_cstr());
    case EAGAIN:
    case EBUSY:
    case EPERM:
      return absl::UnavailableError(status.error_cstr());
    case braft::ERAFTTIMEDOUT:
      return absl::DeadlineExceededError(status.error_cstr());
    case braft::ENODESHUTDOWN:
    case braft::ELEADERREMOVED:
    case braft::ESETPEER:
    case braft::EHIGHERTERMREQUEST:
    case braft::EHIGHERTERMRESPONSE:
    case braft::ENEWLEADER:
    case braft::ETRANSFERLEADERSHIP:
      return absl::UnavailableError(status.error_cstr());
    default:
      break;
  }
  return absl::InternalError(status.error_cstr());
}

bool _isIpv4Address(const std::string& host) {
  in_addr addr{};
  return inet_pton(AF_INET, host.c_str(), &addr) == 1;
}

absl::StatusOr<std::string> _resolveHostToIpv4(const std::string& host) {
  if (_isIpv4Address(host)) {
    return host;
  }

  addrinfo hints{};
  hints.ai_family = AF_INET;
  hints.ai_socktype = SOCK_STREAM;

  addrinfo* results = nullptr;
  const int rc = getaddrinfo(host.c_str(), nullptr, &hints, &results);
  if (rc != 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat("failed resolving host '%s': %s", host, gai_strerror(rc)));
  }

  const auto cleanup = absl::Cleanup([&results]() {
    if (results != nullptr) {
      freeaddrinfo(results);
    }
  });

  for (const addrinfo* it = results; it != nullptr; it = it->ai_next) {
    if (it->ai_family != AF_INET || it->ai_addr == nullptr) {
      continue;
    }
    const sockaddr_in* addr = reinterpret_cast<const sockaddr_in*>(it->ai_addr);
    char ipBuffer[INET_ADDRSTRLEN];
    if (inet_ntop(AF_INET, &addr->sin_addr, ipBuffer, sizeof(ipBuffer)) !=
        nullptr) {
      return std::string(ipBuffer);
    }
  }

  return absl::InvalidArgumentError(
      absl::StrFormat("no IPv4 address found for host '%s'", host));
}

absl::StatusOr<std::string> _canonicalizePeerId(const std::string& peerId) {
  const size_t colonIndex = peerId.find(':');
  if (colonIndex == std::string::npos || colonIndex == 0 ||
      colonIndex == peerId.size() - 1) {
    return absl::InvalidArgumentError(
        absl::StrFormat("invalid peer id format: '%s'", peerId));
  }

  const std::string host = peerId.substr(0, colonIndex);
  const std::string remainder = peerId.substr(colonIndex);
  const absl::StatusOr<std::string> ipv4Host = _resolveHostToIpv4(host);
  if (!ipv4Host.ok()) {
    return ipv4Host.status();
  }
  return absl::StrCat(*ipv4Host, remainder);
}

absl::StatusOr<std::string> _canonicalizeInitialConf(
    const std::string& initialConf) {
  std::vector<std::string> canonicalPeers;
  for (const absl::string_view peer :
       absl::StrSplit(initialConf, ',', absl::SkipEmpty())) {
    const std::string trimmed = std::string(absl::StripAsciiWhitespace(peer));
    if (trimmed.empty()) {
      continue;
    }
    const absl::StatusOr<std::string> canonicalPeer = _canonicalizePeerId(trimmed);
    if (!canonicalPeer.ok()) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "invalid raft peer '%s' in initialConf: %s",
          trimmed,
          canonicalPeer.status().ToString()));
    }
    canonicalPeers.push_back(*canonicalPeer);
  }

  if (canonicalPeers.empty()) {
    return absl::InvalidArgumentError("initialConf must include at least one peer");
  }
  return absl::StrJoin(canonicalPeers, ",");
}

constexpr absl::string_view kLocalUriScheme = "local://";
// braft's LocalSnapshotStorage names each published snapshot
// "snapshot_%020" PRId64 (BRAFT_SNAPSHOT_PATTERN in braft/snapshot.cpp).
constexpr absl::string_view kBraftSnapshotDirectoryPrefix = "snapshot_";

bool _isAsciiDigits(const absl::string_view text) {
  if (text.empty()) {
    return false;
  }
  for (const char character : text) {
    if (character < '0' || character > '9') {
      return false;
    }
  }
  return true;
}

absl::StatusOr<std::string> _localDirectoryFromUri(
    const absl::string_view fieldName,
    const absl::string_view uri) {
  absl::string_view path = uri;
  if (!absl::ConsumePrefix(&path, kLocalUriScheme)) {
    return absl::UnimplementedError(absl::StrFormat(
        "%s '%s' is not a %s URI; only local storage can be synced",
        fieldName,
        uri,
        kLocalUriScheme));
  }
  if (path.empty()) {
    return absl::InvalidArgumentError(
        absl::StrFormat("%s '%s' names no directory", fieldName, uri));
  }
  return std::string(path);
}

// The newest `snapshot_<index>` directory under a snapshot root. `directory`
// is empty and `index` is 0 when braft has published none.
struct PublishedSnapshot {
  int64_t index = 0;
  std::string directory;
};

absl::StatusOr<PublishedSnapshot> _newestPublishedSnapshot(
    const std::string& snapshotRoot) {
  std::error_code errorCode;
  std::filesystem::directory_iterator iterator(snapshotRoot, errorCode);
  const std::filesystem::directory_iterator end;
  PublishedSnapshot newest;
  while (!errorCode && iterator != end) {
    const std::string name = iterator->path().filename().string();
    absl::string_view indexText = name;
    int64_t index = 0;
    std::error_code typeError;
    if (absl::ConsumePrefix(&indexText, kBraftSnapshotDirectoryPrefix) &&
        _isAsciiDigits(indexText) && absl::SimpleAtoi(indexText, &index) &&
        iterator->is_directory(typeError) && !typeError &&
        (newest.directory.empty() || index > newest.index)) {
      newest.index = index;
      newest.directory = iterator->path().string();
    }
    iterator.increment(errorCode);
  }
  if (errorCode) {
    return absl::InternalError(absl::StrFormat(
        "listing snapshot directory '%s' failed: %s",
        snapshotRoot,
        errorCode.message()));
  }
  return newest;
}

absl::Status _appendRegularFiles(
    const absl::string_view purpose,
    const std::string& directory,
    std::vector<std::string>* files) {
  std::vector<std::string> directoryFiles;
  std::error_code errorCode;
  std::filesystem::directory_iterator iterator(directory, errorCode);
  const std::filesystem::directory_iterator end;
  while (!errorCode && iterator != end) {
    std::error_code typeError;
    if (iterator->is_regular_file(typeError) && !typeError) {
      directoryFiles.push_back(iterator->path().string());
    }
    iterator.increment(errorCode);
  }
  if (errorCode) {
    return absl::InternalError(absl::StrFormat(
        "listing directory '%s' for %s failed: %s",
        directory,
        purpose,
        errorCode.message()));
  }
  std::sort(directoryFiles.begin(), directoryFiles.end());
  files->insert(files->end(), directoryFiles.begin(), directoryFiles.end());
  return absl::OkStatus();
}

const char* _snapshotOutcomeName(const SnapshotOutcome outcome) {
  switch (outcome) {
    case SnapshotOutcome::kSucceeded:
      return "succeeded";
    case SnapshotOutcome::kFailed:
      return "failed";
    case SnapshotOutcome::kSkippedNoAppliedState:
      return "skipped_no_applied_state";
    case SnapshotOutcome::kSkippedUpToDate:
      return "skipped_up_to_date";
    case SnapshotOutcome::kRejectedPrecondition:
      return "rejected_precondition";
  }
  return "unknown";
}

}  // namespace

BraftNode::BraftNode(
    BraftNodeConfig config,
    braft::StateMachine* stateMachine,
    FileSyncer* fileSyncer)
    : config_(std::move(config)),
      stateMachine_(stateMachine),
      fileSyncer_(
          fileSyncer != nullptr ? fileSyncer : PosixFileSyncer::instance()) {
  if (stateMachine_ != nullptr) {
    determinismBreachSignal_ =
        dynamic_cast<IDeterminismBreachSignal*>(stateMachine_);
    deterministicAdapter_ =
        dynamic_cast<DeterministicStateMachineAdapter*>(stateMachine_);
    if (deterministicAdapter_ != nullptr) {
      deterministicAdapter_->addLeadershipEventObserver(this);
    }
  }
}

BraftNode::~BraftNode() {
  if (deterministicAdapter_ != nullptr) {
    deterministicAdapter_->removeLeadershipEventObserver(this);
  }
  const absl::Status status = stop();
  if (!status.ok()) {
    LOG(WARNING) << "[braft_utils] stop failed in destructor: " << status;
  }
}

absl::Status BraftNode::start() {
  if (started_) {
    return absl::OkStatus();
  }

  if (stateMachine_ == nullptr) {
    return absl::InvalidArgumentError("stateMachine must be provided");
  }

  absl::Status validationStatus = _validateConfig();
  if (!validationStatus.ok()) {
    return validationStatus;
  }

  const absl::StatusOr<std::string> canonicalPeerId =
      _canonicalizePeerId(config_.peerId);
  if (!canonicalPeerId.ok()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "invalid peerId '%s': %s",
        config_.peerId,
        canonicalPeerId.status().ToString()));
  }
  const absl::StatusOr<std::string> canonicalInitialConf =
      _canonicalizeInitialConf(config_.initialConf);
  if (!canonicalInitialConf.ok()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "invalid initialConf '%s': %s",
        config_.initialConf,
        canonicalInitialConf.status().ToString()));
  }
  const absl::StatusOr<std::string> canonicalListenAddress =
      _canonicalizePeerId(
          config_.listenAddress.empty() ? config_.peerId
                                        : config_.listenAddress);
  if (!canonicalListenAddress.ok()) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "invalid listenAddress '%s': %s",
        config_.listenAddress,
        canonicalListenAddress.status().ToString()));
  }

  peerId_.reset();
  if (peerId_.parse(*canonicalPeerId) != 0) {
    return absl::InvalidArgumentError(
        absl::StrFormat("invalid peerId: %s", config_.peerId));
  }
  braft::PeerId listenPeerId;
  if (listenPeerId.parse(*canonicalListenAddress) != 0) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "invalid listenAddress: %s", config_.listenAddress));
  }
  if (listenPeerId.idx != 0) {
    return absl::InvalidArgumentError(
        "listenAddress must not include a peer index");
  }
  if (listenPeerId.addr.port != peerId_.addr.port) {
    return absl::InvalidArgumentError(absl::StrFormat(
        "listenAddress port %d must match peerId port %d",
        listenPeerId.addr.port,
        peerId_.addr.port));
  }

  server_ = std::make_unique<brpc::Server>();
  if (braft::add_service(server_.get(), listenPeerId.addr) != 0) {
    server_.reset();
    return absl::InternalError("braft::add_service failed");
  }

  if (server_->Start(listenPeerId.addr, nullptr) != 0) {
    server_.reset();
    return absl::InternalError("brpc::Server::Start failed");
  }

  braft::NodeOptions nodeOptions;
  if (nodeOptions.initial_conf.parse_from(*canonicalInitialConf) != 0) {
    server_->Stop(0);
    server_->Join();
    server_.reset();
    return absl::InvalidArgumentError(
        absl::StrFormat("invalid initialConf: %s", config_.initialConf));
  }

  nodeOptions.election_timeout_ms = config_.electionTimeoutMs;
  nodeOptions.snapshot_interval_s = config_.snapshotIntervalS;
  nodeOptions.disable_cli = config_.disableCli;
  nodeOptions.fsm = stateMachine_;
  nodeOptions.node_owns_fsm = false;
  nodeOptions.log_uri = config_.logUri;
  nodeOptions.raft_meta_uri = config_.raftMetaUri;
  nodeOptions.snapshot_uri = config_.snapshotUri;
  // braft's own default; the campaign hold restores exactly this on release.
  configuredMaxClockDriftMs_ = nodeOptions.max_clock_drift_ms;

  node_ = std::make_unique<braft::Node>(config_.groupId, peerId_);
  if (node_->init(nodeOptions) != 0) {
    node_.reset();
    server_->Stop(0);
    server_->Join();
    server_.reset();
    return absl::InternalError("braft::Node::init failed");
  }

  started_ = true;
  _startSnapshotTriggerWatcher();
  _startCampaignHoldWatcher();
  return absl::OkStatus();
}

absl::Status BraftNode::stop() {
  if (!started_) {
    return absl::OkStatus();
  }

  // Before the node shuts down: the watcher calls into it, and a snapshot it
  // has in flight finishes first.
  _stopSnapshotTriggerWatcher();
  _stopCampaignHoldWatcher();

  if (node_ != nullptr) {
    node_->shutdown(nullptr);
    node_->join();
    node_.reset();
  }

  if (server_ != nullptr) {
    server_->Stop(0);
    server_->Join();
    server_.reset();
  }

  started_ = false;
  return absl::OkStatus();
}

bool BraftNode::isLeader() const {
  if (!started_ || node_ == nullptr) {
    BraftUtilsObservability::instance().setRoleGauge(false);
    BraftUtilsObservability::instance().setRoleState(
        BraftUtilsObservabilitySnapshot::RoleState::kUnknown);
    return false;
  }
  const bool leader = node_->is_leader();
  BraftUtilsObservability::instance().setRoleGauge(leader);
  BraftUtilsObservability::instance().setRoleState(
      leader
          ? BraftUtilsObservabilitySnapshot::RoleState::kLeader
          : BraftUtilsObservabilitySnapshot::RoleState::kFollower);
  return leader;
}

absl::StatusOr<std::string> BraftNode::currentLeaderAddress() const {
  if (!started_ || node_ == nullptr) {
    return absl::FailedPreconditionError("node is not started");
  }

  const braft::PeerId leaderId = node_->leader_id();
  if (leaderId.is_empty()) {
    return absl::UnavailableError("leader is not known");
  }
  return leaderId.to_string();
}

absl::Status BraftNode::replicate(const absl::string_view commandBytes) {
  absl::StatusOr<ReplicationResult> result = replicateWithResult(commandBytes);
  if (!result.ok()) {
    return result.status();
  }
  return absl::OkStatus();
}

absl::StatusOr<ReplicationResult> BraftNode::replicateWithResult(
    const absl::string_view commandBytes) {
  const absl::Time startTime = absl::Now();
  auto& observability = BraftUtilsObservability::instance();
  auto fail = [&](const absl::Status& status)
      -> absl::StatusOr<ReplicationResult> {
    observability.recordReplicateLatency(absl::Now() - startTime, false);
    LOG(WARNING) << "[braft_utils][event=replicate_failure] status=" << status;
    return status;
  };

  if (!started_ || node_ == nullptr) {
    return fail(absl::FailedPreconditionError("node is not started"));
  }
  if (determinismBreachSignal_ != nullptr &&
      determinismBreachSignal_->hasDeterminismBreach()) {
    return fail(determinismBreachSignal_->determinismBreachStatus());
  }
  if (commandBytes.empty()) {
    return fail(absl::InvalidArgumentError("commandBytes must not be empty"));
  }
  if (!node_->is_leader()) {
    observability.setRoleGauge(false);
    observability.setRoleState(
        BraftUtilsObservabilitySnapshot::RoleState::kFollower);
    return fail(absl::UnavailableError("replicate requires leader role"));
  }
  observability.setRoleGauge(true);
  observability.setRoleState(BraftUtilsObservabilitySnapshot::RoleState::kLeader);

  butil::IOBuf log;
  log.append(commandBytes.data(), commandBytes.size());

  braft::Task task;
  task.data = &log;

  ApplyWaitClosure done;
  task.done = &done;
  const auto submittedAt = std::chrono::steady_clock::now();
  node_->apply(task);

  done.wait();
  absl::Status status = _toAbslStatus(done.status());
  if (!status.ok()) {
    return fail(absl::AbortedError(absl::StrCat(
        "replication outcome is ambiguous after local submission: ",
        status.ToString())));
  }

  if (done.hasApplyResult()) {
    const ApplyResultPayload payload = done.applyResult();
    // Commit: braft's queue, replication and commit, up to the apply.
    LeaderStartLatencyStats& latencyStats = LeaderStartLatencyStats::instance();
    latencyStats.recordCommit(payload.applyStart - submittedAt);
    latencyStats.recordApply(payload.applyDuration);
    observability.recordReplicateLatency(absl::Now() - startTime, true);
    return ReplicationResult{
        .applyResultBytes = payload.resultBytes,
        .logIndex = payload.logIndex,
        .logTerm = payload.logTerm,
    };
  }
  observability.recordReplicateLatency(absl::Now() - startTime, true);
  return ReplicationResult{};
}

absl::Status BraftNode::readFence() {
  if (!started_ || node_ == nullptr) {
    return absl::FailedPreconditionError("node is not started");
  }
  const int64_t timeoutMs = std::max<int64_t>(
      static_cast<int64_t>(config_.electionTimeoutMs) * 2, 1000);
  const auto deadline = std::chrono::steady_clock::now() +
      std::chrono::milliseconds(timeoutMs);

  // The read point is the commit index when the fence began; it returns once
  // this replica has applied through it. braft's read_committed_user_log is
  // no such wait: it answers ENOMOREUSERLOG exactly while the index is past
  // the applied index. Leadership is checked locally only (no quorum
  // contact): a partitioned old leader passes, so a read that must prove it
  // still leads commits an entry instead (the substrate's read barrier).
  int64_t readPoint = -1;
  while (std::chrono::steady_clock::now() < deadline) {
    if (!node_->is_leader()) {
      BraftUtilsObservability::instance().setRoleGauge(false);
      BraftUtilsObservability::instance().setRoleState(
          BraftUtilsObservabilitySnapshot::RoleState::kFollower);
      return absl::UnavailableError("readFence requires leader role");
    }
    BraftUtilsObservability::instance().setRoleGauge(true);
    BraftUtilsObservability::instance().setRoleState(
        BraftUtilsObservabilitySnapshot::RoleState::kLeader);
    braft::NodeStatus nodeStatus;
    node_->get_status(&nodeStatus);
    if (readPoint < 0) {
      readPoint = nodeStatus.committed_index;
    }
    if (nodeStatus.known_applied_index >= readPoint) {
      return absl::OkStatus();
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(10));
  }
  if (!node_->is_leader()) {
    return absl::UnavailableError("readFence requires leader role");
  }
  return absl::DeadlineExceededError(
      "readFence timed out waiting for the apply to reach the read point");
}

bool BraftNode::isReady() const {
  return readinessStatus().ok();
}

absl::Status BraftNode::readinessStatus() const {
  return _readinessStatusWithMaxLagEntries(config_.maxReadinessApplyLagEntries);
}

absl::Status BraftNode::readinessStatusForWrite() const {
  return _readinessStatusWithMaxLagEntries(config_.maxWriteApplyLagEntries);
}

absl::Status BraftNode::readinessStatusForLocalRead() const {
  return _readinessStatusWithMaxLagEntries(config_.maxLocalReadApplyLagEntries);
}

absl::Status BraftNode::readinessStatusForLinearizableRead() const {
  return _readinessStatusWithMaxLagEntries(
      config_.maxLinearizableReadApplyLagEntries);
}

absl::Status BraftNode::_readinessStatusWithMaxLagEntries(
    const int64_t maxLagEntries) const {
  if (!started_ || node_ == nullptr) {
    return absl::FailedPreconditionError("node is not started");
  }
  if (determinismBreachSignal_ != nullptr &&
      determinismBreachSignal_->hasDeterminismBreach()) {
    return determinismBreachSignal_->determinismBreachStatus();
  }

  braft::NodeStatus status;
  node_->get_status(&status);
  switch (status.state) {
    case braft::STATE_LEADER:
      BraftUtilsObservability::instance().setRoleState(
          BraftUtilsObservabilitySnapshot::RoleState::kLeader);
      break;
    case braft::STATE_FOLLOWER:
      BraftUtilsObservability::instance().setRoleState(
          BraftUtilsObservabilitySnapshot::RoleState::kFollower);
      break;
    case braft::STATE_CANDIDATE:
      BraftUtilsObservability::instance().setRoleState(
          BraftUtilsObservabilitySnapshot::RoleState::kCandidate);
      break;
    default:
      BraftUtilsObservability::instance().setRoleState(
          BraftUtilsObservabilitySnapshot::RoleState::kUnknown);
      break;
  }
  if (status.state != braft::STATE_LEADER &&
      status.state != braft::STATE_FOLLOWER) {
    return absl::UnavailableError("node is not ready for traffic");
  }
  if (status.known_applied_index < status.committed_index) {
    const int64_t lagEntries =
        status.committed_index - status.known_applied_index;
    if (lagEntries <= maxLagEntries) {
      return absl::OkStatus();
    }
    return absl::UnavailableError(
        absl::StrFormat(
            "node is replaying log (applied=%d committed=%d lag=%d "
            "allowed_lag=%d)",
            status.known_applied_index,
            status.committed_index,
            lagEntries,
            maxLagEntries));
  }
  return absl::OkStatus();
}

absl::StatusOr<ApplyProgress> BraftNode::applyProgress() const {
  if (!started_ || node_ == nullptr) {
    return absl::FailedPreconditionError("node is not started");
  }
  braft::NodeStatus status;
  node_->get_status(&status);
  return ApplyProgress{
      .appliedIndex = status.known_applied_index,
      .committedIndex = status.committed_index,
  };
}

AppliedIndexInfo BraftNode::appliedIndexInfo() const {
  AppliedIndexInfo info;
  if (!started_ || node_ == nullptr) {
    info.status = absl::FailedPreconditionError("node is not started");
    return info;
  }

  if (auto* adapter =
          dynamic_cast<DeterministicStateMachineAdapter*>(stateMachine_);
      adapter != nullptr) {
    info.lastAppliedIndex = adapter->lastAppliedIndex();
    info.lastAppliedTerm = adapter->lastAppliedTerm();
    info.hasAppliedTerm = true;
    return info;
  }

  braft::NodeStatus status;
  node_->get_status(&status);
  info.lastAppliedIndex = status.known_applied_index;
  info.hasAppliedTerm = false;
  return info;
}

AppliedIndexInfo BraftNode::readAtAppliedIndex(
    const absl::FunctionRef<void()> read) const {
  if (auto* adapter =
          dynamic_cast<DeterministicStateMachineAdapter*>(stateMachine_);
      started_ && node_ != nullptr && adapter != nullptr) {
    return adapter->readAtLastApplied(read);
  }
  read();
  return appliedIndexInfo();
}

LeadershipStateSnapshot BraftNode::leadershipStateSnapshot() const {
  std::lock_guard<std::mutex> lock(leadershipMutex_);
  return leadershipState_;
}

int64_t BraftNode::currentRaftTerm() const {
  if (!started_ || node_ == nullptr) {
    return 0;
  }
  braft::NodeStatus status;
  node_->get_status(&status);
  return status.term;
}

void BraftNode::addLeadershipObserver(
    IReplicatedCommandExecutorLeadershipObserver* observer) {
  if (observer == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(leadershipMutex_);
  leadershipObservers_.insert(observer);
}

void BraftNode::removeLeadershipObserver(
    IReplicatedCommandExecutorLeadershipObserver* observer) {
  if (observer == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(leadershipMutex_);
  leadershipObservers_.erase(observer);
}

void BraftNode::onLeaderStart(const int64_t term) {
  LeaderStartLatencyStats::instance().onLeaderStart(term);
  std::lock_guard<std::mutex> lock(leadershipMutex_);
  leadershipState_.isLeader = true;
  leadershipState_.term = term;
  ++leadershipState_.leaderEpoch;
  for (IReplicatedCommandExecutorLeadershipObserver* observer :
       leadershipObservers_) {
    if (observer != nullptr) {
      observer->onLeaderStart(leadershipState_);
    }
  }
}

void BraftNode::onLeaderStop(const absl::Status& status) {
  LeaderStartLatencyStats::instance().onLeaderStop();
  std::lock_guard<std::mutex> lock(leadershipMutex_);
  leadershipState_.isLeader = false;
  for (IReplicatedCommandExecutorLeadershipObserver* observer :
       leadershipObservers_) {
    if (observer != nullptr) {
      observer->onLeaderStop(leadershipState_, status);
    }
  }
}

SnapshotTriggerResult BraftNode::triggerSnapshot() {
  if (!started_ || node_ == nullptr) {
    return SnapshotTriggerResult{
        .outcome = SnapshotOutcome::kRejectedPrecondition,
        .status = absl::FailedPreconditionError("node is not started"),
        .requestAccepted = false,
    };
  }
  std::unique_lock<std::mutex> serialized(
      snapshotTriggerMutex_, std::try_to_lock);
  if (!serialized.owns_lock()) {
    return SnapshotTriggerResult{
        .outcome = SnapshotOutcome::kFailed,
        .status = absl::UnavailableError(
            "another triggerSnapshot call is in flight on this node"),
        .requestAccepted = false,
    };
  }
  const AppliedIndexInfo appliedBefore = appliedIndexInfo();
  // braft names each published snapshot by its last_included_index; reading
  // it around the request tells whether braft saved one, since braft reports
  // success for a request it skips.
  const absl::StatusOr<int64_t> snapshotBefore = latestSnapshotIndex();
  SnapshotWaitClosure done;
  node_->snapshot(&done);
  done.wait();
  const AppliedIndexInfo appliedAfter = appliedIndexInfo();
  const absl::StatusOr<int64_t> snapshotAfter = latestSnapshotIndex();
  const absl::Status snapshotStatus = _toAbslStatus(done.status());
  SnapshotTriggerResult result{
      .outcome = SnapshotOutcome::kSucceeded,
      .status = snapshotStatus,
      .requestAccepted = true,
      .appliedIndexAtTrigger = appliedBefore.lastAppliedIndex,
      .appliedIndexAfterCompletion = appliedAfter.lastAppliedIndex,
      .snapshotIndexAfterCompletion = snapshotAfter.ok()
          ? *snapshotAfter
          : AppliedIndexInfo::kUnknownIndex,
  };
  if (!snapshotStatus.ok()) {
    result.outcome = SnapshotOutcome::kFailed;
    return result;
  }
  if (appliedBefore.lastAppliedIndex <= 0) {
    result.outcome = SnapshotOutcome::kSkippedNoAppliedState;
    return result;
  }
  if (snapshotBefore.ok() && snapshotAfter.ok() &&
      *snapshotAfter == *snapshotBefore) {
    LOG(INFO) << "[braft_utils][event=snapshot_skipped_up_to_date] group="
              << config_.groupId << " snapshot_index=" << *snapshotAfter
              << " applied_index=" << appliedAfter.lastAppliedIndex;
    result.outcome = SnapshotOutcome::kSkippedUpToDate;
    return result;
  }
  return result;
}

absl::Status BraftNode::syncLogTail() {
  const absl::StatusOr<std::string> logDirectory =
      _localDirectoryFromUri("logUri", config_.logUri);
  if (!logDirectory.ok()) {
    LOG(WARNING) << "[braft_utils][event=log_tail_sync_failure] group="
                 << config_.groupId << " status=" << logDirectory.status();
    return logDirectory.status();
  }
  const absl::StatusOr<std::string> metaDirectory =
      _localDirectoryFromUri("raftMetaUri", config_.raftMetaUri);
  if (!metaDirectory.ok()) {
    LOG(WARNING) << "[braft_utils][event=log_tail_sync_failure] group="
                 << config_.groupId << " status=" << metaDirectory.status();
    return metaDirectory.status();
  }

  std::vector<std::string> directories = {*logDirectory};
  if (*metaDirectory != *logDirectory) {
    directories.push_back(*metaDirectory);
  }

  std::vector<std::string> files;
  for (const std::string& directory : directories) {
    const absl::Status listStatus =
        _appendRegularFiles("log tail sync", directory, &files);
    if (!listStatus.ok()) {
      LOG(ERROR) << "[braft_utils][event=log_tail_sync_failure] group="
                 << config_.groupId << " step=list status=" << listStatus;
      return listStatus;
    }
  }
  for (const std::string& file : files) {
    const absl::Status fileStatus = fileSyncer_->syncFile(file);
    if (!fileStatus.ok()) {
      LOG(ERROR) << "[braft_utils][event=log_tail_sync_failure] group="
                 << config_.groupId << " step=fsync_file status=" << fileStatus;
      return fileStatus;
    }
  }
  for (const std::string& directory : directories) {
    const absl::Status directoryStatus = fileSyncer_->syncDirectory(directory);
    if (!directoryStatus.ok()) {
      LOG(ERROR) << "[braft_utils][event=log_tail_sync_failure] group="
                 << config_.groupId
                 << " step=fsync_dir status=" << directoryStatus;
      return directoryStatus;
    }
  }
  LOG(INFO) << "[braft_utils][event=log_tail_sync_success] group="
            << config_.groupId << " files=" << files.size()
            << " directories=" << directories.size();
  return absl::OkStatus();
}

absl::Status BraftNode::syncSnapshotStorage() {
  const absl::StatusOr<std::string> snapshotRoot =
      _localDirectoryFromUri("snapshotUri", config_.snapshotUri);
  if (!snapshotRoot.ok()) {
    LOG(WARNING) << "[braft_utils][event=snapshot_storage_sync_failure] group="
                 << config_.groupId << " status=" << snapshotRoot.status();
    return snapshotRoot.status();
  }

  const absl::StatusOr<PublishedSnapshot> newest =
      _newestPublishedSnapshot(*snapshotRoot);
  if (!newest.ok()) {
    LOG(ERROR) << "[braft_utils][event=snapshot_storage_sync_failure] group="
               << config_.groupId << " step=list status=" << newest.status();
    return newest.status();
  }
  const int64_t newestIndex = newest->index;
  const std::string& newestDirectory = newest->directory;
  if (newestDirectory.empty()) {
    const absl::Status noSnapshot = absl::FailedPreconditionError(
        absl::StrFormat("no published snapshot under '%s'", *snapshotRoot));
    LOG(WARNING) << "[braft_utils][event=snapshot_storage_sync_failure] group="
                 << config_.groupId << " status=" << noSnapshot;
    return noSnapshot;
  }

  std::vector<std::string> files;
  const absl::Status filesStatus =
      _appendRegularFiles("snapshot storage sync", newestDirectory, &files);
  if (!filesStatus.ok()) {
    LOG(ERROR) << "[braft_utils][event=snapshot_storage_sync_failure] group="
               << config_.groupId << " step=list status=" << filesStatus;
    return filesStatus;
  }
  for (const std::string& file : files) {
    const absl::Status fileStatus = fileSyncer_->syncFile(file);
    if (!fileStatus.ok()) {
      LOG(ERROR) << "[braft_utils][event=snapshot_storage_sync_failure] group="
                 << config_.groupId << " step=fsync_file status=" << fileStatus;
      return fileStatus;
    }
  }
  for (const std::string& directory : {newestDirectory, *snapshotRoot}) {
    const absl::Status directoryStatus = fileSyncer_->syncDirectory(directory);
    if (!directoryStatus.ok()) {
      LOG(ERROR) << "[braft_utils][event=snapshot_storage_sync_failure] group="
                 << config_.groupId
                 << " step=fsync_dir status=" << directoryStatus;
      return directoryStatus;
    }
  }
  LOG(INFO) << "[braft_utils][event=snapshot_storage_sync_success] group="
            << config_.groupId << " index=" << newestIndex
            << " files=" << files.size();
  return absl::OkStatus();
}

absl::StatusOr<int64_t> BraftNode::latestSnapshotIndex() const {
  const absl::StatusOr<int64_t> index = _readLatestSnapshotIndex();
  if (!index.ok()) {
    LOG(WARNING) << "[braft_utils][event=snapshot_index_read_failure] group="
                 << config_.groupId << " status=" << index.status();
  }
  return index;
}

absl::StatusOr<int64_t> BraftNode::_readLatestSnapshotIndex() const {
  const absl::StatusOr<std::string> snapshotRoot =
      _localDirectoryFromUri("snapshotUri", config_.snapshotUri);
  if (!snapshotRoot.ok()) {
    return snapshotRoot.status();
  }
  const absl::StatusOr<PublishedSnapshot> newest =
      _newestPublishedSnapshot(*snapshotRoot);
  if (!newest.ok()) {
    return newest.status();
  }
  return newest->index;
}

const BraftNodeConfig& BraftNode::config() const {
  return config_;
}

int64_t BraftNode::snapshotTriggerPollCount() const {
  return snapshotTriggerPollCount_.load(std::memory_order_acquire);
}

int64_t BraftNode::snapshotTriggerCount() const {
  return snapshotTriggerCount_.load(std::memory_order_acquire);
}

bool BraftNode::campaignHoldActive() const {
  return campaignHoldActive_.load(std::memory_order_acquire);
}

int64_t BraftNode::campaignHoldCount() const {
  return campaignHoldCount_.load(std::memory_order_acquire);
}

int64_t BraftNode::campaignHoldReleaseCount() const {
  return campaignHoldReleaseCount_.load(std::memory_order_acquire);
}

int64_t BraftNode::campaignHoldPollCount() const {
  return campaignHoldPollCount_.load(std::memory_order_acquire);
}

void BraftNode::_startSnapshotTriggerWatcher() {
  if (config_.snapshotEntryInterval <= 0) {
    return;
  }
  if (!absl::StartsWith(config_.snapshotUri, kLocalUriScheme)) {
    ABSL_LOG(WARNING)
        << "[braft_utils][event=snapshot_trigger_disabled] group="
        << config_.groupId << " snapshot_uri=" << config_.snapshotUri
        << ": the entry-count snapshot trigger reads the snapshot index only "
           "from "
        << kLocalUriScheme << " storage; running without it";
    return;
  }
  {
    std::lock_guard<std::mutex> lock(watcherMutex_);
    watcherStopping_ = false;
  }
  lastWatcherTriggerAt_.reset();
  ABSL_LOG(INFO) << "[braft_utils][event=snapshot_trigger_started] group="
                 << config_.groupId
                 << " entry_interval=" << config_.snapshotEntryInterval
                 << " min_spacing_s=" << config_.snapshotMinSpacingS
                 << " poll_ms=" << config_.snapshotTriggerPollMs;
  snapshotTriggerWatcher_ =
      std::thread([this]() { _runSnapshotTriggerWatcher(); });
}

void BraftNode::_stopSnapshotTriggerWatcher() {
  if (!snapshotTriggerWatcher_.joinable()) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(watcherMutex_);
    watcherStopping_ = true;
  }
  watcherWakeup_.notify_all();
  snapshotTriggerWatcher_.join();
}

void BraftNode::_runSnapshotTriggerWatcher() {
  const auto pollPeriod =
      std::chrono::milliseconds(config_.snapshotTriggerPollMs);
  std::unique_lock<std::mutex> lock(watcherMutex_);
  while (!watcherStopping_) {
    if (watcherWakeup_.wait_for(
            lock, pollPeriod, [this]() { return watcherStopping_; })) {
      return;
    }
    lock.unlock();
    _pollSnapshotTrigger();
    snapshotTriggerPollCount_.fetch_add(1, std::memory_order_acq_rel);
    lock.lock();
  }
}

bool BraftNode::shouldTriggerSnapshot(
    const SnapshotTriggerInputs& inputs,
    const BraftNodeConfig& config) {
  if (config.snapshotEntryInterval <= 0) {
    return false;
  }
  if (inputs.appliedIndex - inputs.lastSnapshotIndex <
      config.snapshotEntryInterval) {
    return false;
  }
  // A replica still replaying waits until it is within the readiness lag: a
  // snapshot would hold braft's apply thread for a whole state build.
  if (inputs.committedIndex - inputs.appliedIndex >
      config.maxReadinessApplyLagEntries) {
    return false;
  }
  return !inputs.lastTriggerAt.has_value() ||
      inputs.now - *inputs.lastTriggerAt >=
          std::chrono::seconds(config.snapshotMinSpacingS);
}

void BraftNode::_pollSnapshotTrigger() {
  const AppliedIndexInfo applied = appliedIndexInfo();
  const absl::StatusOr<ApplyProgress> progress = applyProgress();
  if (!applied.status.ok() || !progress.ok()) {
    ABSL_LOG_EVERY_N_SEC(WARNING, 60)
        << "[braft_utils][event=snapshot_trigger_poll_failure] group="
        << config_.groupId << " applied_status=" << applied.status
        << " progress_status=" << progress.status();
    return;
  }
  const absl::StatusOr<int64_t> lastSnapshot = _readLatestSnapshotIndex();
  if (!lastSnapshot.ok()) {
    ABSL_LOG_EVERY_N_SEC(WARNING, 60)
        << "[braft_utils][event=snapshot_trigger_poll_failure] group="
        << config_.groupId << " snapshot_index_status="
        << lastSnapshot.status() << "; skipping this poll";
    return;
  }
  const SnapshotTriggerInputs inputs{
      .appliedIndex = applied.lastAppliedIndex,
      .committedIndex = progress->committedIndex,
      .lastSnapshotIndex = *lastSnapshot,
      .lastTriggerAt = lastWatcherTriggerAt_,
      .now = std::chrono::steady_clock::now(),
  };
  if (!shouldTriggerSnapshot(inputs, config_)) {
    return;
  }
  lastWatcherTriggerAt_ = inputs.now;
  snapshotTriggerCount_.fetch_add(1, std::memory_order_acq_rel);
  const SnapshotTriggerResult result = triggerSnapshot();
  if (result.outcome == SnapshotOutcome::kFailed) {
    ABSL_LOG(WARNING) << "[braft_utils][event=entry_count_snapshot] group="
                      << config_.groupId
                      << " outcome=" << _snapshotOutcomeName(result.outcome)
                      << " applied_index=" << inputs.appliedIndex
                      << " previous_snapshot_index=" << inputs.lastSnapshotIndex
                      << " snapshot_index="
                      << result.snapshotIndexAfterCompletion
                      << " entry_interval=" << config_.snapshotEntryInterval
                      << " status=" << result.status;
    return;
  }
  ABSL_LOG(INFO) << "[braft_utils][event=entry_count_snapshot] group="
                 << config_.groupId
                 << " outcome=" << _snapshotOutcomeName(result.outcome)
                 << " applied_index=" << inputs.appliedIndex
                 << " previous_snapshot_index=" << inputs.lastSnapshotIndex
                 << " snapshot_index=" << result.snapshotIndexAfterCompletion
                 << " entry_interval=" << config_.snapshotEntryInterval;
}

void BraftNode::_startCampaignHoldWatcher() {
  if (config_.campaignHoldApplyLagEntries <= 0) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(campaignHoldMutex_);
    campaignHoldStopping_ = false;
  }
  // A new braft node starts with the configured timeout.
  campaignHoldActive_.store(false, std::memory_order_release);
  LOG(INFO) << "[braft_utils][event=campaign_hold_started] group="
            << config_.groupId
            << " threshold=" << config_.campaignHoldApplyLagEntries
            << " hold_election_timeout_ms="
            << config_.campaignHoldElectionTimeoutMs
            << " election_timeout_ms=" << config_.electionTimeoutMs
            << " max_clock_drift_ms=" << configuredMaxClockDriftMs_
            << " poll_ms=" << config_.campaignHoldPollMs;
  campaignHoldWatcher_ = std::thread([this]() { _runCampaignHoldWatcher(); });
}

void BraftNode::_stopCampaignHoldWatcher() {
  if (!campaignHoldWatcher_.joinable()) {
    return;
  }
  {
    std::lock_guard<std::mutex> lock(campaignHoldMutex_);
    campaignHoldStopping_ = true;
  }
  campaignHoldWakeup_.notify_all();
  campaignHoldWatcher_.join();
}

void BraftNode::_runCampaignHoldWatcher() {
  const auto pollPeriod = std::chrono::milliseconds(config_.campaignHoldPollMs);
  std::unique_lock<std::mutex> lock(campaignHoldMutex_);
  while (!campaignHoldStopping_) {
    if (campaignHoldWakeup_.wait_for(
            lock, pollPeriod, [this]() { return campaignHoldStopping_; })) {
      return;
    }
    lock.unlock();
    _pollCampaignHold();
    campaignHoldPollCount_.fetch_add(1, std::memory_order_acq_rel);
    lock.lock();
  }
}

void BraftNode::_pollCampaignHold() {
  // One get_status: the role, the commit index and braft's applied index
  // from the same read. The role is braft's own state, true from election,
  // not onLeaderStart, which braft delivers only after the backlog applies.
  braft::NodeStatus status;
  node_->get_status(&status);
  const bool leader = status.state == braft::STATE_LEADER;
  const int64_t applyLag = status.committed_index - status.known_applied_index;
  const int64_t threshold = config_.campaignHoldApplyLagEntries;
  // start() refuses the hold with braft's leader lease on; brpc's /flags can
  // still turn the lease on at run time, and with it a held node withholds
  // its vote. Then no hold applies and any held one is released.
  const bool leaderLease = braft::FLAGS_raft_enable_leader_lease;
  if (leaderLease && !campaignHoldLeaseErrorLogged_) {
    campaignHoldLeaseErrorLogged_ = true;
    LOG(ERROR) << "[braft_utils][event=campaign_hold_disabled] group="
               << config_.groupId
               << " --raft_enable_leader_lease was turned on while the "
                  "campaign hold runs; no node is held while it stays on";
  }
  if (!campaignHoldActive_.load(std::memory_order_acquire)) {
    if (leaderLease || leader || applyLag <= threshold) {
      return;
    }
    // Drift 0: the held timeout alone bounds both the election timer and the
    // follower lease, so the node campaigns after it and no later.
    node_->reset_election_timeout_ms(config_.campaignHoldElectionTimeoutMs, 0);
    campaignHoldActive_.store(true, std::memory_order_release);
    campaignHoldCount_.fetch_add(1, std::memory_order_acq_rel);
    LOG(INFO) << "[braft_utils][event=campaign_hold] group=" << config_.groupId
              << " action=hold reason=apply_lag_above_threshold"
              << " apply_lag=" << applyLag << " threshold=" << threshold
              << " committed_index=" << status.committed_index
              << " applied_index=" << status.known_applied_index
              << " election_timeout_ms="
              << config_.campaignHoldElectionTimeoutMs
              << " max_clock_drift_ms=0";
    return;
  }
  if (!leaderLease && !leader && applyLag > threshold) {
    return;
  }
  // Both values as start() configured them: the one-argument reset would keep
  // the held sum and leave the drift at hold − election timeout.
  node_->reset_election_timeout_ms(
      config_.electionTimeoutMs, configuredMaxClockDriftMs_);
  campaignHoldActive_.store(false, std::memory_order_release);
  campaignHoldReleaseCount_.fetch_add(1, std::memory_order_acq_rel);
  LOG(INFO) << "[braft_utils][event=campaign_hold] group=" << config_.groupId
            << " action=release reason="
            << (leaderLease ? "leader_lease_enabled"
                : leader    ? "became_leader"
                            : "apply_lag_at_threshold")
            << " apply_lag=" << applyLag << " threshold=" << threshold
            << " committed_index=" << status.committed_index
            << " applied_index=" << status.known_applied_index
            << " election_timeout_ms=" << config_.electionTimeoutMs
            << " max_clock_drift_ms=" << configuredMaxClockDriftMs_;
}

absl::Status BraftNode::_validateConfig() const {
  if (config_.groupId.empty()) {
    return absl::InvalidArgumentError("groupId must be provided");
  }
  if (config_.peerId.empty()) {
    return absl::InvalidArgumentError("peerId must be provided");
  }
  if (config_.initialConf.empty()) {
    return absl::InvalidArgumentError("initialConf must be provided");
  }
  if (config_.logUri.empty()) {
    return absl::InvalidArgumentError("logUri must be provided");
  }
  if (config_.raftMetaUri.empty()) {
    return absl::InvalidArgumentError("raftMetaUri must be provided");
  }
  if (config_.snapshotUri.empty()) {
    return absl::InvalidArgumentError("snapshotUri must be provided");
  }
  if (config_.electionTimeoutMs <= 0) {
    return absl::InvalidArgumentError("electionTimeoutMs must be > 0");
  }
  if (config_.snapshotIntervalS <= 0) {
    return absl::InvalidArgumentError("snapshotIntervalS must be > 0");
  }
  if (config_.maxReadinessApplyLagEntries < 0) {
    return absl::InvalidArgumentError(
        "maxReadinessApplyLagEntries must be >= 0");
  }
  if (config_.maxWriteApplyLagEntries < 0) {
    return absl::InvalidArgumentError("maxWriteApplyLagEntries must be >= 0");
  }
  if (config_.maxLocalReadApplyLagEntries < 0) {
    return absl::InvalidArgumentError(
        "maxLocalReadApplyLagEntries must be >= 0");
  }
  if (config_.maxLinearizableReadApplyLagEntries < 0) {
    return absl::InvalidArgumentError(
        "maxLinearizableReadApplyLagEntries must be >= 0");
  }
  if (config_.snapshotEntryInterval < 0) {
    return absl::InvalidArgumentError("snapshotEntryInterval must be >= 0");
  }
  if (config_.snapshotMinSpacingS < 0) {
    return absl::InvalidArgumentError("snapshotMinSpacingS must be >= 0");
  }
  if (config_.snapshotTriggerPollMs <= 0) {
    return absl::InvalidArgumentError("snapshotTriggerPollMs must be > 0");
  }
  if (config_.campaignHoldApplyLagEntries < 0) {
    return absl::InvalidArgumentError(
        "campaignHoldApplyLagEntries must be >= 0");
  }
  if (config_.campaignHoldElectionTimeoutMs < 0) {
    return absl::InvalidArgumentError(
        "campaignHoldElectionTimeoutMs must be >= 0");
  }
  if (config_.campaignHoldPollMs <= 0) {
    return absl::InvalidArgumentError("campaignHoldPollMs must be > 0");
  }
  if (config_.campaignHoldApplyLagEntries > 0) {
    const int minimumHoldMs = minimumCampaignHoldTimeoutMs(
        config_.electionTimeoutMs, braftDefaultMaxClockDriftMs());
    if (config_.campaignHoldElectionTimeoutMs < minimumHoldMs) {
      return absl::InvalidArgumentError(absl::StrFormat(
          "campaignHoldElectionTimeoutMs (%d) must be at least %d ms with "
          "electionTimeoutMs %d, so a held follower campaigns after a "
          "caught-up one (BRAFT_UTILS_DESIGN.md §6.2)",
          config_.campaignHoldElectionTimeoutMs,
          minimumHoldMs,
          config_.electionTimeoutMs));
    }
    if (braft::FLAGS_raft_enable_leader_lease) {
      return absl::InvalidArgumentError(
          "the campaign hold (campaignHoldApplyLagEntries > 0) requires "
          "--raft_enable_leader_lease=false: with braft's leader lease on, a "
          "held follower withholds its vote");
    }
  }
  return absl::OkStatus();
}

}  // namespace lumesof::braft_utils
