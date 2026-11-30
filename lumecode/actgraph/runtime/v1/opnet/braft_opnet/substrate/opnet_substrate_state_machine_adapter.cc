#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"

#include <algorithm>
#include <chrono>
#include <cstdint>
#include <memory>
#include <mutex>
#include <set>
#include <shared_mutex>
#include <string>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/leader_start_latency_stats.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/mutation_fence_message.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/kv_store_table.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_connection_capability.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

// Bounds the warning for mutations refused at submission while fenced. It
// is the only log line for those refusals (maybeSetRedirectOutcome does not
// warn for MUTATION_FENCED), and the fence may stay set for hours, so one
// line per period shows the traffic without one line per request.
constexpr int kMutationFencedLogPeriodSeconds = 10;

// The commands submission never refuses for the fence: the fence command,
// which is how the fence is set and cleared, and the leader's periodic
// commands, which its loop keeps out while fenced (substrate design §14.1).
bool isExemptFromSubmissionFence(
    const state_machine::MultiQueueCommand& command) {
  switch (command.operation_case()) {
    case state_machine::MultiQueueCommand::kMutationFence:
    case state_machine::MultiQueueCommand::kTimeFenceTick:
    case state_machine::MultiQueueCommand::kPromiseMaintenanceTick:
    case state_machine::MultiQueueCommand::kNackExpired:
    case state_machine::MultiQueueCommand::kLeaseGrace:
    // Changes nothing; a KV read stays available while fenced.
    case state_machine::MultiQueueCommand::kReadBarrier:
      return true;
    default:
      return false;
  }
}

absl::StatusOr<state_machine::MultiQueueQueueKey>
gathererDeliveryQueueKeyFromGathererSubportRef(
    const absl::string_view gathererSubportRef) {
  const absl::StatusOr<state_machine::DeterministicMultiQueue::GathererSubportRef>
      parsed = state_machine::DeterministicMultiQueue::parseGathererSubportRef(
          gathererSubportRef);
  if (!parsed.ok()) {
    return parsed.status();
  }
  const absl::string_view gathererLinkRef(parsed->gathererLinkRef);
  const size_t slashPos = gathererLinkRef.find('/');
  if (
      slashPos == absl::string_view::npos || slashPos == 0 ||
      slashPos + 1 >= gathererLinkRef.size() ||
      gathererLinkRef.find('/', slashPos + 1) != absl::string_view::npos) {
    return absl::InvalidArgumentError(
        absl::StrCat(
            "gatherer link ref must have format <job_id>/<gatherer_id>: ",
            parsed->gathererLinkRef));
  }
  const absl::string_view jobId = gathererLinkRef.substr(0, slashPos);
  const absl::string_view gathererId = gathererLinkRef.substr(slashPos + 1);
  const absl::Status jobStatus = state_machine::validateUuidField("job_id", jobId);
  if (!jobStatus.ok()) {
    return jobStatus;
  }
  const absl::Status gathererStatus =
      state_machine::validateUuidField("gatherer_id", gathererId);
  if (!gathererStatus.ok()) {
    return gathererStatus;
  }
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(std::string(jobId));
  queueKey.set_queue_id(
      state_machine::DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
          state_machine::DeterministicMultiQueue::GathererKey{
              .jobId = std::string(jobId),
              .gathererId = std::string(gathererId),
          }));
  return queueKey;
}

absl::Status statusFromValidationCode(
    const state_machine::MultiQueueScatterGatherValidationCode validationCode,
    const std::string& message) {
  switch (validationCode) {
    case state_machine::MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH:
      return absl::InvalidArgumentError(message);
    case state_machine::MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SCATTERER_OR_GATHERER_BINDING_MISSING:
      return absl::FailedPreconditionError(message);
    case state_machine::MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_INVALID_GATHERER_CHILD_TICKET:
      return absl::NotFoundError(message);
    case state_machine::MultiQueueScatterGatherValidationCode::
        MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED:
      return absl::InternalError(
          absl::StrFormat(
              "unexpected scatter/gather validation code=%d message=%s",
              static_cast<int>(validationCode),
              message));
    default:
      return absl::InternalError(
          absl::StrFormat(
              "unknown scatter/gather validation code=%d message=%s",
              static_cast<int>(validationCode),
              message));
  }
}

OpNetSubstrateStateMachineAdapter::OperationImpact operationImpactFromResult(
    const state_machine::MultiQueueResult& result) {
  OpNetSubstrateStateMachineAdapter::OperationImpact impact;
  impact.impactedQueueKeys.reserve(
      static_cast<size_t>(result.impacted_queues_size()));
  impact.impactedQueueStats.reserve(
      static_cast<size_t>(result.impacted_queues_size()));
  for (const auto& impactedQueue : result.impacted_queues()) {
    if (impactedQueue.has_queue_key()) {
      impact.impactedQueueKeys.push_back(impactedQueue.queue_key());
      if (impactedQueue.has_queue_stats() || impactedQueue.queue_deleted()) {
        impact.impactedQueueStats.push_back(
            OpNetSubstrateStateMachineAdapter::OperationImpact::ImpactedQueueStats{
                .queueKey = impactedQueue.queue_key(),
                .queueStats = impactedQueue.queue_stats(),
                .queueDeleted = impactedQueue.queue_deleted(),
            });
      }
    }
  }
  return impact;
}

// Promise state design §5, §9: the leader copies its flags into each Promise
// command that carries limits.
state_machine::MultiQueuePromiseLimits promiseLimitsFromFlags() {
  state_machine::MultiQueuePromiseLimits limits;
  limits.set_max_live_roots_per_namespace(
      FLAGS_braft_opnet_state_machine_promise_max_live_roots_per_namespace);
  limits.set_max_inline_outcome_bytes(
      FLAGS_braft_opnet_state_machine_promise_max_inline_outcome_bytes);
  limits.set_max_outstanding_tasks_per_namespace(
      FLAGS_braft_opnet_state_machine_promise_max_outstanding_tasks_per_namespace);
  limits.set_maintenance_budget_per_tick(
      FLAGS_braft_opnet_state_machine_promise_maintenance_budget_per_tick);
  limits.set_max_outstanding_calls_per_namespace(
      FLAGS_braft_opnet_state_machine_promise_max_outstanding_calls_per_namespace);
  return limits;
}

// Substrate design §10 item 7, §17: the leader copies its KV flags into each
// KV write, so every replica applies the values in the entry.
state_machine::MultiQueueKvLimits kvLimitsFromFlags() {
  state_machine::MultiQueueKvLimits limits;
  limits.set_max_value_bytes(FLAGS_braft_opnet_state_machine_kv_max_value_bytes);
  limits.set_max_keys_per_store(
      FLAGS_braft_opnet_state_machine_kv_max_keys_per_store);
  limits.set_max_key_bytes(FLAGS_braft_opnet_state_machine_kv_max_key_bytes);
  return limits;
}

}  // namespace

OpNetSubstrateStateMachineAdapter::OpNetSubstrateStateMachineAdapter(
    lumesof::braft_utils::IReplicatedCommandExecutor* executor)
    : OpNetSubstrateStateMachineAdapter(
          executor,
          std::make_unique<state_machine::DeterministicMultiQueueStateMachine>(),
          std::make_unique<OpNetSubstrateCommandCodecAdapter>(),
          std::make_unique<OpNetSubstrateSnapshotCodecAdapter>()) {}

OpNetSubstrateStateMachineAdapter::OpNetSubstrateStateMachineAdapter(
    lumesof::braft_utils::IReplicatedCommandExecutor* executor,
    std::unique_ptr<state_machine::DeterministicMultiQueueStateMachine>
        stateMachine,
    std::unique_ptr<OpNetSubstrateCommandCodecAdapter> commandCodec,
    std::unique_ptr<OpNetSubstrateSnapshotCodecAdapter> snapshotCodec)
    : OpNetSubstrateStateMachineAdapter(
          executor,
          std::move(stateMachine),
          std::move(commandCodec),
          std::move(snapshotCodec),
          TimeSourceOptions{}) {}

OpNetSubstrateStateMachineAdapter::OpNetSubstrateStateMachineAdapter(
    lumesof::braft_utils::IReplicatedCommandExecutor* executor,
    std::unique_ptr<state_machine::DeterministicMultiQueueStateMachine>
        stateMachine,
    std::unique_ptr<OpNetSubstrateCommandCodecAdapter> commandCodec,
    std::unique_ptr<OpNetSubstrateSnapshotCodecAdapter> snapshotCodec,
    TimeSourceOptions timeSourceOptions)
    : stateMachine_(std::move(stateMachine)),
      commandCodec_(std::move(commandCodec)),
      snapshotCodec_(std::move(snapshotCodec)),
      service_(
          executor,
          commandCodec_.get(),
          snapshotCodec_.get(),
          stateMachine_.get()),
      executor_(executor),
      // C and its restore count, read lock-free on every sample.
      timeSource_(
          [stateMachine = stateMachine_.get()]()
              -> LogSynchronizedTimeSource::FencedTime {
            if (stateMachine == nullptr) {
              return {};
            }
            const state_machine::DeterministicMultiQueueStateMachine::
                AppliedFencedTime applied = stateMachine->appliedFencedTime();
            return LogSynchronizedTimeSource::FencedTime{
                .unixMicros = applied.unixMicros,
                .restoreCount = applied.restoreCount,
            };
          },
          timeSourceOptions.fenceIntervalMicros > 0
              ? timeSourceOptions.fenceIntervalMicros
              : int64_t{FLAGS_braft_opnet_substrate_garbage_collect_interval_millis} *
                  1000,
          std::move(timeSourceOptions.clocks),
          // Fences replayed behind the commit index after a restart are not
          // samples. An executor without apply progress counts as caught up.
          [applyProgress = dynamic_cast<
               const lumesof::braft_utils::IReplicatedCommandExecutorApplyProgress*>(
               executor)]() {
            if (applyProgress == nullptr) {
              return true;
            }
            const absl::StatusOr<lumesof::braft_utils::ApplyProgress> progress =
                applyProgress->applyProgress();
            return progress.ok() && progress->caughtUp();
          }),
      runTimeSampler_(timeSourceOptions.runSampler) {}

OpNetSubstrateStateMachineAdapter::~OpNetSubstrateStateMachineAdapter() {
  timeSource_.stopSampler();
  if (leadershipObserverRegistered_.exchange(false)) {
    removeLeadershipObserver(this);
  }
}

absl::Status OpNetSubstrateStateMachineAdapter::start() {
  // C as found on disk is a baseline, not an advance (substrate design
  // §7.1). Registered before the executor starts so no leader start is
  // missed.
  timeSource_.clearSamples();
  addLeadershipObserver(this);
  leadershipObserverRegistered_.store(true);
  const absl::Status startStatus = service_.start();
  if (!startStatus.ok()) {
    return startStatus;
  }
  // An executor that already led before registration (a test fake) reports
  // it here. A repeated leader start is a no-op, and one whose epoch has
  // stopped meanwhile is ignored.
  const lumesof::braft_utils::LeadershipStateSnapshot leadership =
      leadershipStateSnapshot();
  if (leadership.isLeader &&
      timeSource_.onLeaderStart(leadership.leaderEpoch).has_value()) {
    _recordLeaseGrace(leadership.leaderEpoch);
  }
  if (runTimeSampler_) {
    timeSource_.startSampler();
  }
  return absl::OkStatus();
}

absl::Status OpNetSubstrateStateMachineAdapter::stop() {
  // Before the executor stops: the sampler reads its apply progress.
  timeSource_.stopSampler();
  const absl::Status status = service_.stop();
  if (leadershipObserverRegistered_.exchange(false)) {
    removeLeadershipObserver(this);
  }
  timeSource_.onLeaderStop(leadershipStateSnapshot().leaderEpoch);
  return status;
}

void OpNetSubstrateStateMachineAdapter::onLeaderStart(
    const lumesof::braft_utils::LeadershipStateSnapshot& snapshot) {
  const std::optional<LogSynchronizedTimeSource::Freeze> freeze =
      timeSource_.onLeaderStart(snapshot.leaderEpoch);
  if (!freeze.has_value()) {
    return;
  }
  const std::string velocity = freeze->velocity.has_value()
      ? absl::StrFormat("%.4f", *freeze->velocity)
      : std::string("none");
  // Substrate design §7.1: a start that falls back to the wall seed after a
  // fence has committed is the operator's signal that election or heartbeat
  // settings are too tight; a fresh cluster's bootstrap (no fence yet) is not.
  if (!freeze->confident && freeze->fencedUnixMicros > 0) {
    ABSL_LOG(WARNING) << kLeaderStartWithoutSamplesMessage
                      << " term=" << snapshot.term
                      << " leader_epoch=" << snapshot.leaderEpoch
                      << " reason="
                      << LogSynchronizedTimeSource::notConfidentReasonName(
                             *freeze->notConfidentReason)
                      << " samples=" << freeze->sampleCount << " v=" << velocity
                      << " wall_seed_minus_last_fence_micros="
                      << freeze->wallUnixMicros - freeze->fencedUnixMicros;
  }
  ABSL_LOG(INFO) << "replicated time frozen for leadership term="
                 << snapshot.term << " leader_epoch=" << snapshot.leaderEpoch
                 << " samples=" << freeze->sampleCount
                 << " seed=" << (freeze->confident ? "window" : "wall")
                 << " confident=" << (freeze->confident ? "true" : "false")
                 << " v=" << velocity << " server_time_unix_micros="
                 << timeSource_.sampleServerUnixMicros();
  _recordLeaseGrace(snapshot.leaderEpoch);
}

void OpNetSubstrateStateMachineAdapter::_recordLeaseGrace(
    const uint64_t leaderEpoch) {
  // Substrate design §7.1, "Leases across a leader change": sampled after
  // the freeze, so it is this term's cluster time, which counts the
  // leaderless gap.
  const int64_t leaderStartUnixMicros = timeSource_.sampleServerUnixMicros();
  std::lock_guard<std::mutex> lock(leaseGraceMutex_);
  pendingLeaseGrace_ = PendingLeaseGrace{
      .leaderEpoch = leaderEpoch,
      .leaderStartUnixMicros = leaderStartUnixMicros,
  };
}

void OpNetSubstrateStateMachineAdapter::onLeaderStop(
    const lumesof::braft_utils::LeadershipStateSnapshot& snapshot,
    const absl::Status& status) {
  timeSource_.onLeaderStop(snapshot.leaderEpoch);
  {
    std::lock_guard<std::mutex> lock(leaseGraceMutex_);
    if (pendingLeaseGrace_.has_value() &&
        pendingLeaseGrace_->leaderEpoch == snapshot.leaderEpoch) {
      pendingLeaseGrace_.reset();
    }
  }
  ABSL_LOG(INFO) << "replicated time sampling resumed term=" << snapshot.term
                 << " status=" << status;
}

bool OpNetSubstrateStateMachineAdapter::isLeader() const {
  if (executor_ == nullptr) {
    return false;
  }
  return executor_->isLeader();
}

absl::StatusOr<std::string>
OpNetSubstrateStateMachineAdapter::currentLeaderAddress() const {
  if (executor_ == nullptr) {
    return absl::FailedPreconditionError("executor must be provided");
  }
  return executor_->currentLeaderAddress();
}

lumesof::braft_utils::LeadershipStateSnapshot
OpNetSubstrateStateMachineAdapter::leadershipStateSnapshot() const {
  if (executor_ == nullptr) {
    return lumesof::braft_utils::LeadershipStateSnapshot{};
  }
  if (auto* leadershipExecutor = dynamic_cast<
          lumesof::braft_utils::IReplicatedCommandExecutorLeadership*>(
          executor_);
      leadershipExecutor != nullptr) {
    return leadershipExecutor->leadershipStateSnapshot();
  }
  return lumesof::braft_utils::LeadershipStateSnapshot{
      .isLeader = executor_->isLeader(),
      .term = 0,
      .leaderEpoch = 0,
  };
}

void OpNetSubstrateStateMachineAdapter::addLeadershipObserver(
    lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
        observer) {
  if (executor_ == nullptr) {
    return;
  }
  if (auto* leadershipExecutor = dynamic_cast<
          lumesof::braft_utils::IReplicatedCommandExecutorLeadership*>(
          executor_);
      leadershipExecutor != nullptr) {
    leadershipExecutor->addLeadershipObserver(observer);
  }
}

void OpNetSubstrateStateMachineAdapter::removeLeadershipObserver(
    lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
        observer) {
  if (executor_ == nullptr) {
    return;
  }
  if (auto* leadershipExecutor = dynamic_cast<
          lumesof::braft_utils::IReplicatedCommandExecutorLeadership*>(
          executor_);
      leadershipExecutor != nullptr) {
    leadershipExecutor->removeLeadershipObserver(observer);
  }
}

absl::Status OpNetSubstrateStateMachineAdapter::createJobId(
    const std::string& jobId) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  // The leader generates the job's key into the command, as it samples
  // server time; replicas apply the key in the entry, and a repeat keeps the
  // first key (multi-queue design §6.1).
  absl::StatusOr<std::string> connectionIdKey = generateConnectionIdKey();
  if (!connectionIdKey.ok()) {
    return connectionIdKey.status();
  }
  const ScopedSecretWipe keyWipe(&*connectionIdKey);
  state_machine::MultiQueueCommand command;
  command.mutable_create_job_id()->set_job_id(jobId);
  // The command's copy of the key is wiped too once the entry is submitted.
  const ScopedSecretWipe commandKeyWipe(
      command.mutable_create_job_id()->mutable_connection_id_key());
  *command.mutable_create_job_id()->mutable_connection_id_key() =
      *connectionIdKey;
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::deleteJobId(
    const std::string& jobId,
    const bool cascade) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_delete_job_id()->set_job_id(jobId);
  command.mutable_delete_job_id()->set_cascade(cascade);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::createNodeId(
    const std::string& nodeId,
    const std::string& jobId) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_create_node_id()->set_node_id(nodeId);
  command.mutable_create_node_id()->set_job_id(jobId);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::deleteNodeId(
    const std::string& nodeId,
    const bool cascade) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_delete_node_id()->set_node_id(nodeId);
  command.mutable_delete_node_id()->set_cascade(cascade);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::createQueue(
    const state_machine::MultiQueueQueueKey& queueKey,
    const int64_t pendingAckMaxDurationMillis,
    const state_machine::MultiQueueQueueKind queueKind) {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  state_machine::MultiQueueCommand command;
  *command.mutable_create_queue()->mutable_queue_key() = queueKey;
  command.mutable_create_queue()->set_pending_ack_max_duration_millis(
      pendingAckMaxDurationMillis);
  command.mutable_create_queue()->set_queue_kind(queueKind);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::deleteQueue(
    const state_machine::MultiQueueQueueKey& queueKey) {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  state_machine::MultiQueueCommand command;
  *command.mutable_delete_queue()->mutable_queue_key() = queueKey;
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::createScatterer(
    const state_machine::MultiQueueScattererKey& scattererKey,
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>& subportBindings,
    const int64_t defaultTimeoutMillis) {
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  if (scattererKey.job_id() != gathererKey.job_id()) {
    return absl::InvalidArgumentError(
        "scatterer_key.job_id must match gatherer_key.job_id");
  }
  const absl::Status subportBindingStatus =
      _validateScatterSubportBindings(subportBindings);
  if (!subportBindingStatus.ok()) {
    return subportBindingStatus;
  }
  if (defaultTimeoutMillis <= 0) {
    return absl::InvalidArgumentError("default_timeout_millis must be > 0");
  }

  state_machine::MultiQueueCommand command;
  *command.mutable_create_scatterer()->mutable_scatterer_key() = scattererKey;
  *command.mutable_create_scatterer()->mutable_gatherer_key() = gathererKey;
  for (const auto& binding : subportBindings) {
    *command.mutable_create_scatterer()->add_subport_bindings() = binding;
  }
  command.mutable_create_scatterer()->set_default_timeout_millis(defaultTimeoutMillis);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  if (!status.ok()) {
    return status;
  }
  createScattererCount_.fetch_add(1, std::memory_order_relaxed);
  return absl::OkStatus();
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::createGatherer(
    const state_machine::MultiQueueGathererKey& gathererKey,
    const google::protobuf::RepeatedPtrField<std::string>& subportNames,
    const int64_t defaultTimeoutMillis,
    const int64_t pendingAckMaxDurationMillis) {
  const absl::Status gathererKeyStatus = _validateGathererKey(gathererKey);
  if (!gathererKeyStatus.ok()) {
    return gathererKeyStatus;
  }
  if (subportNames.empty()) {
    return absl::InvalidArgumentError("subport_names must not be empty");
  }
  if (defaultTimeoutMillis <= 0) {
    return absl::InvalidArgumentError("default_timeout_millis must be > 0");
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }

  state_machine::MultiQueueCommand command;
  *command.mutable_create_gatherer()->mutable_gatherer_key() = gathererKey;
  for (const std::string& subportName : subportNames) {
    command.mutable_create_gatherer()->add_subport_names(subportName);
  }
  command.mutable_create_gatherer()->set_default_timeout_millis(defaultTimeoutMillis);
  command.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      pendingAckMaxDurationMillis);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  if (!status.ok()) {
    return status;
  }
  createGathererCount_.fetch_add(1, std::memory_order_relaxed);
  return gathererKey.gatherer_id();
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueEmptyReadResult>
OpNetSubstrateStateMachineAdapter::isQueueEmpty(
    const state_machine::MultiQueueQueueKey& queueKey) const {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus =
          _readSnapshotWithMetadata(ReadConsistency::kLinearizable);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }

  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "isQueueEmpty expected MultiQueueSnapshotState payload");
  }

  const absl::StatusOr<const state_machine::MultiQueueQueueEntry*> queueEntry =
      _findQueueEntry(*snapshot, queueKey);
  if (!queueEntry.ok()) {
    return queueEntry.status();
  }

  const bool empty =
      (*queueEntry)->queue_snapshot_state().ready_order_message_ids_size() == 0 &&
      (*queueEntry)->queue_snapshot_state().pending_sorted_by_message_id_size() ==
          0;
  state_machine::MultiQueueQueueStats queueStats;
  queueStats.set_ready_count(
      (*queueEntry)->queue_snapshot_state().ready_order_message_ids_size());
  queueStats.set_pending_count(
      (*queueEntry)->queue_snapshot_state().pending_sorted_by_message_id_size());
  queueStats.set_total_tracked_count(
      (*queueEntry)->queue_snapshot_state().messages_sorted_by_id_size());
  queueStats.set_expired_drop_count(
      (*queueEntry)->queue_snapshot_state().expired_drop_count());
  queueStats.set_attempt_cap_drop_count(
      (*queueEntry)->queue_snapshot_state().attempt_cap_drop_count());
  return QueueEmptyReadResult{
      .queueEmpty = empty,
      .readMetadata =
          ReadMetadata{
              .lastAppliedIndex = snapshotStatus->lastAppliedIndex,
              .lastAppliedTerm = snapshotStatus->lastAppliedTerm,
              .hasAppliedTerm = snapshotStatus->hasAppliedTerm,
          },
  };
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::QueueStatsReadResult>
OpNetSubstrateStateMachineAdapter::getQueueStats(
    const state_machine::MultiQueueQueueKey& queueKey) const {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus =
          _readSnapshotWithMetadata(ReadConsistency::kLinearizable);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }

  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "getQueueStats expected MultiQueueSnapshotState payload");
  }

  const absl::StatusOr<const state_machine::MultiQueueQueueEntry*> queueEntry =
      _findQueueEntry(*snapshot, queueKey);
  if (!queueEntry.ok()) {
    return queueEntry.status();
  }

  state_machine::MultiQueueQueueStats queueStats;
  queueStats.set_ready_count(
      (*queueEntry)->queue_snapshot_state().ready_order_message_ids_size());
  queueStats.set_pending_count(
      (*queueEntry)->queue_snapshot_state().pending_sorted_by_message_id_size());
  queueStats.set_total_tracked_count(
      (*queueEntry)->queue_snapshot_state().messages_sorted_by_id_size());
  queueStats.set_expired_drop_count(
      (*queueEntry)->queue_snapshot_state().expired_drop_count());
  queueStats.set_attempt_cap_drop_count(
      (*queueEntry)->queue_snapshot_state().attempt_cap_drop_count());

  return QueueStatsReadResult{
      .queueStats = queueStats,
      .readMetadata =
          ReadMetadata{
              .lastAppliedIndex = snapshotStatus->lastAppliedIndex,
              .lastAppliedTerm = snapshotStatus->lastAppliedTerm,
              .hasAppliedTerm = snapshotStatus->hasAppliedTerm,
          },
  };
}

absl::StatusOr<state_machine::MultiQueueConnectionBinding>
OpNetSubstrateStateMachineAdapter::getConnectionBinding(
    const std::string& connectionId,
    const ReadConsistency readConsistency) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  if (readConsistency == ReadConsistency::kLocal) {
    // A point read under the state machine's mutex: the node service's first
    // touch of each connection after an election lands here, hundreds at
    // once, and a full read snapshot per call stalled the new leader. It
    // passes the local-read readiness gate a snapshot read passes: a replica
    // replaying its log or not leader or follower answers UNAVAILABLE, which
    // the client retries, not NOT_FOUND for a connection it has not applied.
    const absl::Status readinessStatus = _readinessStatusForLocalRead();
    if (!readinessStatus.ok()) {
      return readinessStatus;
    }
    const auto readStartedAt = std::chrono::steady_clock::now();
    absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
        stateMachine_->getConnectionBinding(connectionId);
    lumesof::braft_utils::LeaderStartLatencyStats::instance().recordRead(
        lumesof::braft_utils::LeaderStartLatencyStats::ReadKind::
            kConnectionBinding,
        std::chrono::nanoseconds(0),
        std::chrono::steady_clock::now() - readStartedAt);
    if (binding.status().code() != absl::StatusCode::kNotFound) {
      return binding;
    }
    // Not here yet, or not at all. Callers take NOT_FOUND as final, so it
    // is answered only after the read barrier: a follower answers with the
    // leader hint (a redirect), a new leader still applying earlier-term
    // entries or a leader that cannot commit answers UNAVAILABLE.
    const absl::Status barrierStatus = _readBarrier();
    if (!barrierStatus.ok()) {
      return barrierStatus;
    }
    binding = stateMachine_->getConnectionBinding(connectionId);
    if (binding.status().code() == absl::StatusCode::kNotFound) {
      return absl::NotFoundError(absl::StrCat(
          "connection_id not found: ", secretFingerprint(connectionId)));
    }
    return binding;
  }

  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }

  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "getConnectionBinding expected MultiQueueSnapshotState payload");
  }

  for (const auto& binding : snapshot->connections_sorted_by_connection_id()) {
    if (binding.connection_id() == connectionId) {
      return binding;
    }
  }
  return absl::NotFoundError(
      absl::StrCat(
          "connection_id not found: ", secretFingerprint(connectionId)));
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::DiagnosticsSnapshot>
OpNetSubstrateStateMachineAdapter::buildDiagnosticsSnapshot(
    const ReadConsistency readConsistency) const {
  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }

  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "buildDiagnosticsSnapshot expected MultiQueueSnapshotState payload");
  }

  DiagnosticsSnapshot diagnostics;
  diagnostics.readMetadata = ReadMetadata{
      .lastAppliedIndex = snapshotStatus->lastAppliedIndex,
      .lastAppliedTerm = snapshotStatus->lastAppliedTerm,
      .hasAppliedTerm = snapshotStatus->hasAppliedTerm,
  };
  diagnostics.isLeader = isLeader();
  diagnostics.jobCount =
      static_cast<uint64_t>(snapshot->job_ids_sorted_size());
  diagnostics.queueCount = static_cast<uint64_t>(
      snapshot->queues_sorted_by_job_id_and_queue_id_size());
  diagnostics.connectionCount = static_cast<uint64_t>(
      snapshot->connections_sorted_by_connection_id_size());
  diagnostics.nodeCount =
      static_cast<uint64_t>(snapshot->nodes_sorted_by_node_id_size());
  diagnostics.scattererCount = static_cast<uint64_t>(
      snapshot->scatterers_sorted_by_job_id_and_scatterer_id_size());
  diagnostics.gathererCount = static_cast<uint64_t>(
      snapshot->gatherers_sorted_by_job_id_and_gatherer_id_size());

  for (const state_machine::MultiQueueQueueEntry& queueEntry :
       snapshot->queues_sorted_by_job_id_and_queue_id()) {
    const state_machine::QueueSnapshotState& queueSnapshot =
        queueEntry.queue_snapshot_state();
    diagnostics.readyMessageCount +=
        static_cast<uint64_t>(queueSnapshot.ready_order_message_ids_size());
    diagnostics.trackedMessageCount +=
        static_cast<uint64_t>(queueSnapshot.messages_sorted_by_id_size());
    diagnostics.pendingAckCount +=
        static_cast<uint64_t>(queueSnapshot.pending_sorted_by_message_id_size());
    diagnostics.currentEpochTombstoneCount += static_cast<uint64_t>(
        queueSnapshot.current_epoch_tombstones_sorted_message_id_size());
    diagnostics.previousEpochTombstoneCount += static_cast<uint64_t>(
        queueSnapshot.previous_epoch_tombstones_sorted_message_id_size());
  }

  for (const state_machine::MultiQueueGathererEntry& gathererEntry :
       snapshot->gatherers_sorted_by_job_id_and_gatherer_id()) {
    diagnostics.gathererParentTicketCount +=
        static_cast<uint64_t>(gathererEntry.parent_tickets_sorted_size());
    diagnostics.gathererChildTicketCount +=
        static_cast<uint64_t>(gathererEntry.child_tickets_sorted_size());
    const state_machine::QueueSnapshotState& deliverySnapshot =
        gathererEntry.gatherer_delivery_queue_snapshot_state();
    diagnostics.gathererDeliveryReadyMessageCount +=
        static_cast<uint64_t>(deliverySnapshot.ready_order_message_ids_size());
    diagnostics.gathererDeliveryTrackedMessageCount +=
        static_cast<uint64_t>(deliverySnapshot.messages_sorted_by_id_size());
    diagnostics.gathererDeliveryPendingAckCount += static_cast<uint64_t>(
        deliverySnapshot.pending_sorted_by_message_id_size());
  }

  return diagnostics;
}

absl::Status OpNetSubstrateStateMachineAdapter::createConnection(
    const std::string& connectionId,
    const std::string& nodeId,
    const state_machine::MultiQueueQueueKey& queueKey,
    const state_machine::MultiQueueConnectionType connectionType,
    const int32_t maxConcurrency) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  state_machine::MultiQueueCommand command;
  command.mutable_create_connection()->set_connection_id(connectionId);
  command.mutable_create_connection()->set_node_id(nodeId);
  *command.mutable_create_connection()->mutable_queue_key() = queueKey;
  command.mutable_create_connection()->set_connection_type(connectionType);
  command.mutable_create_connection()->set_max_concurrency(maxConcurrency);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::createGathererSubportConnection(
    const std::string& connectionId,
    const std::string& nodeId,
    const std::string& gathererSubportRef,
    const state_machine::MultiQueueConnectionType connectionType) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  if (gathererSubportRef.empty()) {
    return absl::InvalidArgumentError("gatherer_subport_ref must not be empty");
  }

  state_machine::MultiQueueCommand command;
  command.mutable_create_connection()->set_connection_id(connectionId);
  command.mutable_create_connection()->set_node_id(nodeId);
  command.mutable_create_connection()->set_gatherer_subport_ref(gathererSubportRef);
  command.mutable_create_connection()->set_connection_type(connectionType);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::ScattererAttachResult>
OpNetSubstrateStateMachineAdapter::createScattererConnection(
    const std::string& connectionId,
    const std::string& nodeId,
    const state_machine::MultiQueueScattererKey& scattererKey) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }

  state_machine::MultiQueueCommand command;
  command.mutable_create_connection()->set_connection_id(connectionId);
  command.mutable_create_connection()->set_node_id(nodeId);
  *command.mutable_create_connection()->mutable_scatterer_key() = scattererKey;
  command.mutable_create_connection()->set_connection_type(
      state_machine::MultiQueueConnectionType::SCATTERER);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  if (!status.ok()) {
    return status;
  }

  ScattererAttachResult attachResult;
  attachResult.connectionId = connectionId;
  attachResult.queueBackedSubportBindings.reserve(
      static_cast<size_t>(result->scatterer_queue_bindings_size()));
  for (const auto& binding : result->scatterer_queue_bindings()) {
    attachResult.queueBackedSubportBindings.push_back(
        ScattererSubportQueueBinding{
            .subportName = binding.subport_name(),
            .queueKey = binding.queue_key(),
        });
  }
  return attachResult;
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::addProducer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }

  const absl::Status queueLinkRefStatus =
      state_machine::validateUuidField("link_ref", linkRef);
  if (!queueLinkRefStatus.ok()) {
    const size_t slashPos = linkRef.find('/');
    const size_t secondSlash =
        slashPos == std::string::npos
            ? std::string::npos
            : linkRef.find('/', slashPos + 1);
    const size_t trailingSlash =
        secondSlash == std::string::npos
            ? std::string::npos
            : linkRef.find('/', secondSlash + 1);
    if (slashPos == std::string::npos || secondSlash == std::string::npos ||
        secondSlash + 1 >= linkRef.size() ||
        trailingSlash != std::string::npos) {
      return queueLinkRefStatus;
    }
    const std::string gathererJobId = linkRef.substr(0, slashPos);
    const std::string gathererId = linkRef.substr(slashPos + 1, secondSlash - slashPos - 1);
    const std::string subportName = linkRef.substr(secondSlash + 1);
    if (subportName.empty()) {
      return absl::InvalidArgumentError(
          absl::StrCat("invalid gatherer_subport_ref: ", linkRef));
    }
    const absl::Status gathererJobIdStatus =
        state_machine::validateUuidField("gatherer_subport_ref.job_id", gathererJobId);
    if (!gathererJobIdStatus.ok()) {
      return gathererJobIdStatus;
    }
    const absl::Status gathererIdStatus =
        state_machine::validateUuidField("gatherer_subport_ref.gatherer_id", gathererId);
    if (!gathererIdStatus.ok()) {
      return gathererIdStatus;
    }
    if (gathererJobId != jobId) {
      return absl::FailedPreconditionError(
          absl::StrFormat(
              "gatherer_subport_ref job_id mismatch for node_id=%s: %s",
              nodeId,
              linkRef));
    }

    const absl::StatusOr<std::string> producerHandle = _deriveConnectionId(
        jobId,
        nodeId,
        linkRef,
        portName,
        state_machine::MultiQueueConnectionType::PRODUCER,
        0);
    if (!producerHandle.ok()) {
      return producerHandle.status();
    }
    const absl::Status createStatus = createGathererSubportConnection(
        *producerHandle,
        nodeId,
        linkRef,
        state_machine::MultiQueueConnectionType::PRODUCER);
    if (!createStatus.ok()) {
      return createStatus;
    }
    return *producerHandle;
  }

  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(jobId);
  queueKey.set_queue_id(linkRef);
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<std::string> producerHandle = _deriveConnectionId(
      jobId,
      nodeId,
      linkRef,
      portName,
      state_machine::MultiQueueConnectionType::PRODUCER,
      0);
  if (!producerHandle.ok()) {
    return producerHandle.status();
  }
  const absl::Status createStatus = createConnection(
      *producerHandle,
      nodeId,
      queueKey,
      state_machine::MultiQueueConnectionType::PRODUCER);
  if (!createStatus.ok()) {
    return createStatus;
  }
  return *producerHandle;
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::addConsumer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& linkRef,
    const std::string& portName,
    const int32_t maxConcurrency) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status linkRefStatus =
      state_machine::validateUuidField("link_ref", linkRef);
  if (!linkRefStatus.ok()) {
    return linkRefStatus;
  }
  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }
  if (maxConcurrency <= 0) {
    return absl::InvalidArgumentError("max_concurrency must be > 0");
  }

  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(jobId);
  queueKey.set_queue_id(linkRef);
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<std::string> consumerHandle = _deriveConnectionId(
      jobId,
      nodeId,
      linkRef,
      portName,
      state_machine::MultiQueueConnectionType::CONSUMER,
      maxConcurrency);
  if (!consumerHandle.ok()) {
    return consumerHandle.status();
  }
  const absl::Status createStatus = createConnection(
      *consumerHandle,
      nodeId,
      queueKey,
      state_machine::MultiQueueConnectionType::CONSUMER,
      maxConcurrency);
  if (!createStatus.ok()) {
    return createStatus;
  }
  return *consumerHandle;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::ScattererAttachResult>
OpNetSubstrateStateMachineAdapter::addScatterer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& scattererLinkRef,
    const std::string& portName) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status scattererLinkRefStatus =
      state_machine::validateUuidField("scatterer_link_ref", scattererLinkRef);
  if (!scattererLinkRefStatus.ok()) {
    return scattererLinkRefStatus;
  }
  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }
  state_machine::MultiQueueScattererKey scattererKey;
  scattererKey.set_job_id(jobId);
  scattererKey.set_scatterer_id(scattererLinkRef);
  const absl::Status scattererKeyStatus = _validateScattererKey(scattererKey);
  if (!scattererKeyStatus.ok()) {
    return scattererKeyStatus;
  }
  const absl::StatusOr<std::string> scattererConnectionId = _deriveConnectionId(
      jobId,
      nodeId,
      scattererLinkRef,
      portName,
      state_machine::MultiQueueConnectionType::SCATTERER,
      0);
  if (!scattererConnectionId.ok()) {
    return scattererConnectionId.status();
  }
  return createScattererConnection(
      *scattererConnectionId,
      nodeId,
      scattererKey);
}

absl::StatusOr<std::string>
OpNetSubstrateStateMachineAdapter::addGatherer(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& gathererLinkRef,
    const std::string& portName,
    const int32_t maxConcurrency) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status gathererLinkRefStatus =
      state_machine::validateUuidField("gatherer_link_ref", gathererLinkRef);
  if (!gathererLinkRefStatus.ok()) {
    return gathererLinkRefStatus;
  }
  if (portName.empty()) {
    return absl::InvalidArgumentError("port_name must not be empty");
  }
  if (maxConcurrency <= 0) {
    return absl::InvalidArgumentError("max_concurrency must be > 0");
  }
  state_machine::MultiQueueQueueKey gathererDeliveryQueueKey;
  gathererDeliveryQueueKey.set_job_id(jobId);
  gathererDeliveryQueueKey.set_queue_id(
      state_machine::DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
          state_machine::DeterministicMultiQueue::GathererKey{
              .jobId = jobId,
              .gathererId = gathererLinkRef,
          }));
  const absl::Status queueKeyStatus = _validateQueueKey(gathererDeliveryQueueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }

  const absl::StatusOr<std::string> gathererConsumerHandle = _deriveConnectionId(
      jobId,
      nodeId,
      gathererLinkRef,
      portName,
      state_machine::MultiQueueConnectionType::CONSUMER,
      maxConcurrency);
  if (!gathererConsumerHandle.ok()) {
    return gathererConsumerHandle.status();
  }
  const absl::Status createStatus = createConnection(
      *gathererConsumerHandle,
      nodeId,
      gathererDeliveryQueueKey,
      state_machine::MultiQueueConnectionType::CONSUMER,
      maxConcurrency);
  if (!createStatus.ok()) {
    return createStatus;
  }
  return *gathererConsumerHandle;
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::attachKv(
    const std::string& nodeId,
    const std::string& jobId,
    const std::string& kvName) {
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status kvNameStatus =
      state_machine::KvStoreTable::validateKvName(kvName);
  if (!kvNameStatus.ok()) {
    return kvNameStatus;
  }
  // Multi-queue design §6.6: the connection-ID derivation with link_ref = the
  // KV name, port_name = "", type KV and max_concurrency 0, so a repeat
  // derives the same handle and no other binding can.
  absl::StatusOr<std::string> kvHandle = _deriveConnectionId(
      jobId,
      nodeId,
      kvName,
      "",
      state_machine::MultiQueueConnectionType::KV,
      0);
  if (!kvHandle.ok()) {
    return kvHandle.status();
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueCreateConnectionCommand* create =
      command.mutable_create_connection();
  create->set_connection_id(*kvHandle);
  create->set_node_id(nodeId);
  create->set_connection_type(state_machine::MultiQueueConnectionType::KV);
  create->set_kv_name(kvName);
  // Apply refuses a node of another job (multi-queue design §6.6).
  create->set_kv_job_id(jobId);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  if (!status.ok()) {
    return status;
  }
  return std::move(*kvHandle);
}

absl::StatusOr<state_machine::MultiQueueConnectionType>
OpNetSubstrateStateMachineAdapter::getConnectionType(
    const std::string& connectionId) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  absl::StatusOr<state_machine::MultiQueueConnectionType> connectionType =
      stateMachine_->getConnectionType(connectionId);
  if (connectionType.ok() ||
      connectionType.status().code() != absl::StatusCode::kNotFound) {
    return connectionType;
  }
  // Not here yet, or not at all: after the read barrier this replica has
  // applied every binding a client can hold.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  return stateMachine_->getConnectionType(connectionId);
}

absl::Status OpNetSubstrateStateMachineAdapter::_checkKvHandle(
    const std::string& kvHandle) const {
  const absl::StatusOr<state_machine::MultiQueueConnectionType> connectionType =
      getConnectionType(kvHandle);
  if (!connectionType.ok()) {
    return connectionType.status();
  }
  if (*connectionType != state_machine::MultiQueueConnectionType::KV) {
    return absl::FailedPreconditionError(
        absl::StrCat(
            "kv_handle is not a KV handle: ", secretFingerprint(kvHandle)));
  }
  return absl::OkStatus();
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::KvWriteOutcome>
OpNetSubstrateStateMachineAdapter::_submitKvWrite(
    const absl::string_view operation,
    const state_machine::MultiQueueCommand& command,
    const std::string& kvHandle) {
  // Checked first, so that a FAILED_PRECONDITION from apply below can only be
  // the key's version. The state machine also refuses a binding that is not
  // a KV binding with FAILED_PRECONDITION, and with the same empty result as
  // a version refusal on an absent key, so it could not be told apart and
  // would be answered in-band. The handle derivation fixes a binding's type.
  const absl::Status handleStatus = _checkKvHandle(kvHandle);
  if (!handleStatus.ok()) {
    return handleStatus;
  }
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_LOG(INFO) << "substrate adapter " << operation
                   << " submit failed kv_handle=" << secretFingerprint(kvHandle)
                   << " status=" << result.status();
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  ABSL_VLOG(1) << "substrate adapter " << operation
               << " completed kv_handle=" << secretFingerprint(kvHandle)
               << " version=" << result->kv().version()
               << " status_code=" << status.code();
  if (status.ok() || status.code() == absl::StatusCode::kAlreadyExists ||
      status.code() == absl::StatusCode::kFailedPrecondition) {
    return KvWriteOutcome{.status = status, .kv = result->kv()};
  }
  return status;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::KvWriteOutcome>
OpNetSubstrateStateMachineAdapter::kvCreateIfAbsent(
    const OpNetSubstrateKvCreateIfAbsentRequest& request) {
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueKvCommand* write =
      command.mutable_kv_create_if_absent();
  write->set_connection_id(request.kv_handle());
  write->set_key(request.key());
  write->set_value(request.value());
  *write->mutable_limits() = kvLimitsFromFlags();
  return _submitKvWrite("kv_create_if_absent", command, request.kv_handle());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::KvWriteOutcome>
OpNetSubstrateStateMachineAdapter::kvCompareAndSet(
    const OpNetSubstrateKvCompareAndSetRequest& request) {
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueKvCommand* write =
      command.mutable_kv_compare_and_set();
  write->set_connection_id(request.kv_handle());
  write->set_key(request.key());
  write->set_value(request.value());
  write->set_expected_version(request.expected_version());
  *write->mutable_limits() = kvLimitsFromFlags();
  return _submitKvWrite("kv_compare_and_set", command, request.kv_handle());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::KvWriteOutcome>
OpNetSubstrateStateMachineAdapter::kvDelete(
    const OpNetSubstrateKvDeleteRequest& request) {
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueKvCommand* write = command.mutable_kv_delete();
  write->set_connection_id(request.kv_handle());
  write->set_key(request.key());
  write->set_expected_version(request.expected_version());
  *write->mutable_limits() = kvLimitsFromFlags();
  return _submitKvWrite("kv_delete", command, request.kv_handle());
}

absl::StatusOr<state_machine::MultiQueueKvResult>
OpNetSubstrateStateMachineAdapter::kvGet(
    const OpNetSubstrateKvGetRequest& request) {
  // Substrate design §7: LINEARIZABLE, so a get after a leader change sees
  // every write committed before it.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  // The state machine refuses a handle that is not a KV binding; a refused
  // read is never answered in-band.
  state_machine::MultiQueueKvGetRequest read;
  read.set_connection_id(request.kv_handle());
  read.set_key(request.key());
  const state_machine::MultiQueueResult result = stateMachine_->kvGet(read);
  const absl::Status status = _statusFromMultiQueueResult(result);
  if (!status.ok()) {
    return status;
  }
  return result.kv();
}

absl::StatusOr<state_machine::MultiQueueKvResult>
OpNetSubstrateStateMachineAdapter::kvList(
    const OpNetSubstrateKvListRequest& request) {
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  // The state machine refuses a handle that is not a KV binding; a refused
  // read is never answered in-band.
  state_machine::MultiQueueKvListRequest read;
  read.set_connection_id(request.kv_handle());
  read.set_prefix(request.prefix());
  read.set_limit(request.limit());
  read.set_page_token(request.page_token());
  // The state machine ends the page at the page byte bound
  // (braft_opnet_state_machine_kv_max_list_page_bytes) as well as `limit`.
  const state_machine::MultiQueueResult result = stateMachine_->kvList(read);
  const absl::Status status = _statusFromMultiQueueResult(result);
  if (!status.ok()) {
    return status;
  }
  return result.kv();
}

absl::Status OpNetSubstrateStateMachineAdapter::deleteConnection(
    const std::string& connectionId) {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_delete_connection()->set_connection_id(connectionId);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  return _statusFromMultiQueueResult(*result);
}

absl::Status OpNetSubstrateStateMachineAdapter::enqueue(
    const std::string& connectionId,
    const state_machine::QueueMessage& message) {
  const absl::StatusOr<OperationOutcome> outcome =
      enqueueWithOutcome(connectionId, message);
  if (!outcome.ok()) {
    return outcome.status();
  }
  return outcome->status;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::enqueueWithOutcome(
    const std::string& connectionId,
    const state_machine::QueueMessage& message) {
  ABSL_VLOG(1) << "substrate adapter enqueue start connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << message.message_id();
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  const absl::Status messageIdStatus = _validateMessageId(message.message_id());
  if (!messageIdStatus.ok()) {
    return OperationOutcome{.status = messageIdStatus};
  }

  state_machine::MultiQueueCommand command;
  command.mutable_enqueue()->set_connection_id(connectionId);
  *command.mutable_enqueue()->mutable_message() = message;
  absl::StatusOr<state_machine::MultiQueueResult> result = _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter enqueue submit failed connection_id="
                 << secretFingerprint(connectionId) << " message_id=" << message.message_id()
                 << " status=" << result.status();
    return result.status();
  }
  absl::Status opStatus = _statusFromMultiQueueResult(*result);
  const OperationImpact impact = operationImpactFromResult(*result);

  ABSL_VLOG(1) << "substrate adapter enqueue completed connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << message.message_id()
               << " status=" << opStatus;
  return OperationOutcome{
      .status = opStatus,
      .impact = impact,
      .validationCode = result->validation_code(),
  };
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::EnqueueThenDequeueOutcome>
OpNetSubstrateStateMachineAdapter::enqueueThenDequeueToConsumer(
    const std::string& enqueueConnectionId,
    const std::string& dequeueConnectionId,
    const state_machine::QueueMessage& message) {
  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  ABSL_VLOG(1) << "substrate adapter enqueue_then_dequeue_to_consumer start"
               << " enqueue_connection_id=" << secretFingerprint(enqueueConnectionId)
               << " dequeue_connection_id=" << secretFingerprint(dequeueConnectionId)
               << " message_id=" << message.message_id()
               << " server_time_unix_micros=" << serverTimeUnixMicros;
  const absl::Status enqueueConnectionIdStatus =
      _validateConnectionId(enqueueConnectionId);
  if (!enqueueConnectionIdStatus.ok()) {
    return enqueueConnectionIdStatus;
  }
  const absl::Status dequeueConnectionIdStatus =
      _validateConnectionId(dequeueConnectionId);
  if (!dequeueConnectionIdStatus.ok()) {
    return dequeueConnectionIdStatus;
  }
  const absl::Status messageIdStatus = _validateMessageId(message.message_id());
  if (!messageIdStatus.ok()) {
    return messageIdStatus;
  }

  state_machine::MultiQueueCommand command;
  command.mutable_enqueue_then_dequeue_to_consumer()->set_enqueue_connection_id(
      enqueueConnectionId);
  command.mutable_enqueue_then_dequeue_to_consumer()->set_dequeue_connection_id(
      dequeueConnectionId);
  *command.mutable_enqueue_then_dequeue_to_consumer()->mutable_message() = message;
  command.mutable_enqueue_then_dequeue_to_consumer()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  command.mutable_enqueue_then_dequeue_to_consumer()->set_max_delivery_attempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1)
        << "substrate adapter enqueue_then_dequeue_to_consumer submit failed"
        << " enqueue_connection_id=" << secretFingerprint(enqueueConnectionId)
        << " dequeue_connection_id=" << secretFingerprint(dequeueConnectionId)
        << " message_id=" << message.message_id()
        << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  const OperationImpact impact = operationImpactFromResult(*result);
  if (!opStatus.ok()) {
    ABSL_VLOG(1)
        << "substrate adapter enqueue_then_dequeue_to_consumer failed"
        << " enqueue_connection_id=" << secretFingerprint(enqueueConnectionId)
        << " dequeue_connection_id=" << secretFingerprint(dequeueConnectionId)
        << " message_id=" << message.message_id()
        << " status=" << opStatus;
    return opStatus;
  }
  ABSL_VLOG(1) << "substrate adapter enqueue_then_dequeue_to_consumer completed"
               << " enqueue_connection_id=" << secretFingerprint(enqueueConnectionId)
               << " dequeue_connection_id=" << secretFingerprint(dequeueConnectionId)
               << " message_id=" << result->dequeued_message().message_id();
  return EnqueueThenDequeueOutcome{
      .status = opStatus,
      .dequeuedMessage = result->dequeued_message(),
      .impact = impact,
      .validationCode = result->validation_code(),
  };
}

absl::StatusOr<state_machine::QueueMessage>
OpNetSubstrateStateMachineAdapter::dequeue(
    const std::string& connectionId) {
  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  ABSL_VLOG(1) << "substrate adapter dequeue start connection_id="
               << secretFingerprint(connectionId)
               << " server_time_unix_micros=" << serverTimeUnixMicros;
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_dequeue()->set_connection_id(connectionId);
  command.mutable_dequeue()->set_server_time_unix_micros(serverTimeUnixMicros);
  command.mutable_dequeue()->set_max_delivery_attempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter dequeue submit failed connection_id="
                 << secretFingerprint(connectionId)
                 << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  if (!opStatus.ok()) {
    ABSL_VLOG(1) << "substrate adapter dequeue failed connection_id="
                 << secretFingerprint(connectionId)
                 << " status=" << opStatus;
    return opStatus;
  }
  ABSL_VLOG(1) << "substrate adapter dequeue completed connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << result->dequeued_message().message_id();
  return result->dequeued_message();
}

absl::StatusOr<state_machine::MultiQueueQueueKey>
OpNetSubstrateStateMachineAdapter::resolveGathererDeliveryQueueKeyForIngressConnection(
    const std::string& connectionId,
    const ReadConsistency readConsistency) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::StatusOr<state_machine::MultiQueueConnectionBinding> binding =
      getConnectionBinding(connectionId, readConsistency);
  if (!binding.ok()) {
    return binding.status();
  }
  if (!binding->gatherer_subport_ref().empty()) {
    return gathererDeliveryQueueKeyFromGathererSubportRef(
        binding->gatherer_subport_ref());
  }
  const std::string queueId = binding->queue_key().queue_id();
  if (!queueId.empty()) {
    const absl::StatusOr<state_machine::MultiQueueQueueKey> queueKey =
        gathererDeliveryQueueKeyFromGathererSubportRef(queueId);
    if (queueKey.ok()) {
      return *queueKey;
    }
  }
  return absl::NotFoundError(
      absl::StrFormat(
          "connection_id=%s does not resolve to gatherer ingress",
          secretFingerprint(connectionId)));
}

absl::Status OpNetSubstrateStateMachineAdapter::ack(
    const std::string& connectionId,
    const std::string& messageId) {
  ABSL_VLOG(1) << "substrate adapter ack start connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId;
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status messageIdStatus = _validateMessageId(messageId);
  if (!messageIdStatus.ok()) {
    return messageIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_ack()->set_connection_id(connectionId);
  command.mutable_ack()->set_message_id(messageId);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter ack submit failed connection_id="
                 << secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  ABSL_VLOG(1) << "substrate adapter ack completed connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId
               << " status=" << opStatus;
  return opStatus;
}

absl::Status OpNetSubstrateStateMachineAdapter::extendAck(
    const std::string& connectionId,
    const std::string& messageId) {
  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  ABSL_VLOG(1) << "substrate adapter extend_ack start connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId
               << " server_time_unix_micros=" << serverTimeUnixMicros;
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  const absl::Status messageIdStatus = _validateMessageId(messageId);
  if (!messageIdStatus.ok()) {
    return messageIdStatus;
  }
  state_machine::MultiQueueCommand command;
  command.mutable_extend_ack()->set_connection_id(connectionId);
  command.mutable_extend_ack()->set_message_id(messageId);
  command.mutable_extend_ack()->set_server_time_unix_micros(
      serverTimeUnixMicros);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter extend_ack submit failed connection_id="
                 << secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  ABSL_VLOG(1) << "substrate adapter extend_ack completed connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId
               << " status=" << opStatus;
  return opStatus;
}

absl::Status OpNetSubstrateStateMachineAdapter::nack(
    const std::string& connectionId,
    const std::string& messageId) {
  const absl::StatusOr<OperationOutcome> outcome =
      nackWithOutcome(connectionId, messageId);
  if (!outcome.ok()) {
    return outcome.status();
  }
  return outcome->status;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::nackWithOutcome(
    const std::string& connectionId,
    const std::string& messageId) {
  ABSL_VLOG(1) << "substrate adapter nack start connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId;
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  const absl::Status messageIdStatus = _validateMessageId(messageId);
  if (!messageIdStatus.ok()) {
    return OperationOutcome{.status = messageIdStatus};
  }
  state_machine::MultiQueueCommand command;
  command.mutable_nack()->set_connection_id(connectionId);
  command.mutable_nack()->set_message_id(messageId);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter nack submit failed connection_id="
                 << secretFingerprint(connectionId)
                 << " message_id=" << messageId
                 << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  const OperationImpact impact = operationImpactFromResult(*result);
  ABSL_VLOG(1) << "substrate adapter nack completed connection_id="
               << secretFingerprint(connectionId)
               << " message_id=" << messageId
               << " status=" << opStatus;
  return OperationOutcome{
      .status = opStatus,
      .impact = impact,
      .validationCode = result->validation_code(),
  };
}

absl::Status OpNetSubstrateStateMachineAdapter::nackAll(
    const std::string& connectionId) {
  const absl::StatusOr<OperationOutcome> outcome = nackAllWithOutcome(connectionId);
  if (!outcome.ok()) {
    return outcome.status();
  }
  return outcome->status;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::nackAllWithOutcome(
    const std::string& connectionId) {
  ABSL_VLOG(1) << "substrate adapter nack_all start connection_id="
               << secretFingerprint(connectionId);
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  state_machine::MultiQueueCommand command;
  command.mutable_nack_all()->set_connection_id(connectionId);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_VLOG(1) << "substrate adapter nack_all submit failed connection_id="
                 << secretFingerprint(connectionId)
                 << " status=" << result.status();
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  const OperationImpact impact = operationImpactFromResult(*result);
  ABSL_VLOG(1) << "substrate adapter nack_all completed connection_id="
               << secretFingerprint(connectionId)
               << " status=" << opStatus;
  return OperationOutcome{
      .status = opStatus,
      .impact = impact,
      .validationCode = result->validation_code(),
  };
}

absl::Status OpNetSubstrateStateMachineAdapter::scatter(
    const std::string& connectionId,
    const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
        subportMessages,
    const state_machine::QueueMessage& masterMessageContext,
    const int64_t timeoutMillisOverride) {
  const absl::StatusOr<OperationOutcome> outcome = scatterWithOutcome(
      connectionId,
      subportMessages,
      masterMessageContext,
      timeoutMillisOverride);
  if (!outcome.ok()) {
    return outcome.status();
  }
  return outcome->status;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::scatterWithOutcome(
    const std::string& connectionId,
    const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
        subportMessages,
    const state_machine::QueueMessage& masterMessageContext,
    const int64_t timeoutMillisOverride) {
  scatterRequestCount_.fetch_add(1, std::memory_order_relaxed);

  const int32_t maxSubportMessages = std::max(
      FLAGS_braft_opnet_substrate_scatter_max_subport_messages, 1);
  if (subportMessages.size() > maxSubportMessages) {
    return OperationOutcome{
        .status = absl::ResourceExhaustedError(
            absl::StrFormat(
                "scatter subport_messages_size=%d exceeds limit=%d",
                subportMessages.size(),
                maxSubportMessages)),
    };
  }

  const int64_t maxPayloadBytesPerMessage = std::max<int64_t>(
      FLAGS_braft_opnet_substrate_scatter_max_payload_bytes, 1);
  const int64_t maxPayloadBytesTotal = std::max<int64_t>(
      FLAGS_braft_opnet_substrate_scatter_max_total_payload_bytes, 1);

  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  const absl::Status messageIdStatus = _validateMessageId(masterMessageContext.message_id());
  if (!messageIdStatus.ok()) {
    return OperationOutcome{.status = messageIdStatus};
  }
  const int64_t masterPayloadBytes =
      static_cast<int64_t>(masterMessageContext.payload().size());
  if (masterPayloadBytes > maxPayloadBytesPerMessage) {
    return OperationOutcome{
        .status = absl::ResourceExhaustedError(
            absl::StrFormat(
                "master_message_context payload bytes=%d exceeds limit=%d",
                masterPayloadBytes,
                maxPayloadBytesPerMessage)),
    };
  }
  int64_t totalPayloadBytes = masterPayloadBytes;
  if (subportMessages.empty()) {
    return OperationOutcome{
        .status = absl::InvalidArgumentError("subport_messages must not be empty"),
    };
  }
  for (const OpNetSubstrateScatterSubportMessage& subportMessage : subportMessages) {
    if (subportMessage.subport_name().empty()) {
      return OperationOutcome{
          .status = absl::InvalidArgumentError("scatter subport_name must not be empty"),
      };
    }
    const absl::Status childMessageIdStatus =
        _validateMessageId(subportMessage.message().message_id());
    if (!childMessageIdStatus.ok()) {
      return OperationOutcome{.status = childMessageIdStatus};
    }
    const int64_t childPayloadBytes =
        static_cast<int64_t>(subportMessage.message().payload().size());
    if (childPayloadBytes > maxPayloadBytesPerMessage) {
      return OperationOutcome{
          .status = absl::ResourceExhaustedError(
              absl::StrFormat(
                  "scatter subport_name=%s payload bytes=%d exceeds limit=%d",
                  subportMessage.subport_name(),
                  childPayloadBytes,
                  maxPayloadBytesPerMessage)),
      };
    }
    if (totalPayloadBytes > maxPayloadBytesTotal - childPayloadBytes) {
      return OperationOutcome{
          .status = absl::ResourceExhaustedError(
              absl::StrFormat(
                  "scatter payload bytes exceed total limit=%d",
                  maxPayloadBytesTotal)),
      };
    }
    totalPayloadBytes += childPayloadBytes;
  }

  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_scatter()->set_connection_id(connectionId);
  for (const OpNetSubstrateScatterSubportMessage& subportMessage : subportMessages) {
    state_machine::MultiQueueScatterSubportMessage* scatterSubportMessage =
        command.mutable_scatter()->add_subport_messages();
    scatterSubportMessage->set_subport_name(subportMessage.subport_name());
    *scatterSubportMessage->mutable_message() = subportMessage.message();
  }
  *command.mutable_scatter()->mutable_master_message_context() = masterMessageContext;
  command.mutable_scatter()->set_timeout_millis_override(timeoutMillisOverride);
  command.mutable_scatter()->set_server_time_unix_micros(serverTimeUnixMicros);

  state_machine::MultiQueueResult result;
  const absl::Status submitStatus = _submitTimeBearingCommand(command, &result);
  if (!submitStatus.ok()) {
    return submitStatus;
  }
  const absl::Status scatterStatus = _statusFromMultiQueueResult(result);
  if (scatterStatus.ok()) {
    gathererParentTicketCreatedCount_.fetch_add(1, std::memory_order_relaxed);
    gathererChildTicketCreatedCount_.fetch_add(
        static_cast<uint64_t>(subportMessages.size()),
        std::memory_order_relaxed);
  } else if (scatterStatus.code() == absl::StatusCode::kAlreadyExists) {
    scatterReplayHitCount_.fetch_add(1, std::memory_order_relaxed);
  } else {
    scatterReplayConflictCount_.fetch_add(1, std::memory_order_relaxed);
  }
  const OperationImpact impact = operationImpactFromResult(result);
  return OperationOutcome{
      .status = scatterStatus,
      .impact = impact,
      .validationCode = result.validation_code(),
  };
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::scatterThenDequeueToConsumers(
    const std::string& connectionId,
    const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>&
        subportMessages,
    const state_machine::QueueMessage& masterMessageContext,
    const int64_t timeoutMillisOverride,
    const std::vector<std::string>& dequeueConnectionIds,
    std::vector<std::pair<std::string, state_machine::QueueMessage>>*
        mergedDequeuedMessages) {
  if (mergedDequeuedMessages == nullptr) {
    return absl::InvalidArgumentError(
        "mergedDequeuedMessages must be provided");
  }
  mergedDequeuedMessages->clear();

  scatterRequestCount_.fetch_add(1, std::memory_order_relaxed);
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  const absl::Status messageIdStatus =
      _validateMessageId(masterMessageContext.message_id());
  if (!messageIdStatus.ok()) {
    return OperationOutcome{.status = messageIdStatus};
  }
  if (subportMessages.empty()) {
    return OperationOutcome{
        .status = absl::InvalidArgumentError("subport_messages must not be empty"),
    };
  }
  for (const OpNetSubstrateScatterSubportMessage& subportMessage : subportMessages) {
    if (subportMessage.subport_name().empty()) {
      return OperationOutcome{
          .status = absl::InvalidArgumentError("scatter subport_name must not be empty"),
      };
    }
    const absl::Status childMessageIdStatus =
        _validateMessageId(subportMessage.message().message_id());
    if (!childMessageIdStatus.ok()) {
      return OperationOutcome{.status = childMessageIdStatus};
    }
  }
  for (const std::string& dequeueConnectionId : dequeueConnectionIds) {
    const absl::Status dequeueConnectionIdStatus =
        _validateConnectionId(dequeueConnectionId);
    if (!dequeueConnectionIdStatus.ok()) {
      return OperationOutcome{.status = dequeueConnectionIdStatus};
    }
  }

  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_scatter_then_dequeue_to_consumers()->set_connection_id(
      connectionId);
  for (const OpNetSubstrateScatterSubportMessage& subportMessage : subportMessages) {
    state_machine::MultiQueueScatterSubportMessage* scatterSubportMessage =
        command.mutable_scatter_then_dequeue_to_consumers()->add_subport_messages();
    scatterSubportMessage->set_subport_name(subportMessage.subport_name());
    *scatterSubportMessage->mutable_message() = subportMessage.message();
  }
  *command.mutable_scatter_then_dequeue_to_consumers()
       ->mutable_master_message_context() = masterMessageContext;
  command.mutable_scatter_then_dequeue_to_consumers()->set_timeout_millis_override(
      timeoutMillisOverride);
  command.mutable_scatter_then_dequeue_to_consumers()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  command.mutable_scatter_then_dequeue_to_consumers()->set_max_delivery_attempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);
  for (const std::string& dequeueConnectionId : dequeueConnectionIds) {
    command.mutable_scatter_then_dequeue_to_consumers()->add_dequeue_connection_ids(
        dequeueConnectionId);
  }

  state_machine::MultiQueueResult result;
  const absl::Status submitStatus = _submitTimeBearingCommand(command, &result);
  if (!submitStatus.ok()) {
    return submitStatus;
  }
  const absl::Status scatterStatus = _statusFromMultiQueueResult(result);
  if (scatterStatus.ok()) {
    gathererParentTicketCreatedCount_.fetch_add(1, std::memory_order_relaxed);
    gathererChildTicketCreatedCount_.fetch_add(
        static_cast<uint64_t>(subportMessages.size()),
        std::memory_order_relaxed);
  } else if (scatterStatus.code() == absl::StatusCode::kAlreadyExists) {
    scatterReplayHitCount_.fetch_add(1, std::memory_order_relaxed);
  } else {
    scatterReplayConflictCount_.fetch_add(1, std::memory_order_relaxed);
  }
  if (scatterStatus.ok()) {
    mergedDequeuedMessages->reserve(
        static_cast<size_t>(result.merged_dequeued_messages_size()));
    for (const state_machine::MultiQueueMergedDequeuedMessage& mergedMessage :
         result.merged_dequeued_messages()) {
      mergedDequeuedMessages->push_back(
          {mergedMessage.connection_id(), mergedMessage.message()});
    }
  }
  const OperationImpact impact = operationImpactFromResult(result);
  return OperationOutcome{
      .status = scatterStatus,
      .impact = impact,
      .validationCode = result.validation_code(),
  };
}

absl::StatusOr<std::vector<state_machine::MultiQueueQueueKey>>
OpNetSubstrateStateMachineAdapter::resolveGathererDeliveryQueueKeysForScattererDirectBindings(
    const std::string& connectionId,
    const ReadConsistency readConsistency) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                           ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }
  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "resolveGathererDeliveryQueueKeysForScattererDirectBindings expected "
        "MultiQueueSnapshotState payload");
  }

  const state_machine::MultiQueueConnectionBinding* scattererConnection = nullptr;
  for (const auto& candidate : snapshot->connections_sorted_by_connection_id()) {
    if (candidate.connection_id() == connectionId) {
      scattererConnection = &candidate;
      break;
    }
  }
  if (scattererConnection == nullptr || !scattererConnection->has_scatterer_key()) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id not found: %s", secretFingerprint(connectionId)));
  }
  const state_machine::MultiQueueScattererEntry* scattererEntry = nullptr;
  for (const auto& candidate : snapshot->scatterers_sorted_by_job_id_and_scatterer_id()) {
    if (!candidate.has_scatterer_key()) {
      continue;
    }
    if (candidate.scatterer_key().job_id() == scattererConnection->scatterer_key().job_id() &&
        candidate.scatterer_key().scatterer_id() == scattererConnection->scatterer_key().scatterer_id()) {
      scattererEntry = &candidate;
      break;
    }
  }
  if (scattererEntry == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id target not found: %s", secretFingerprint(connectionId)));
  }

  std::set<std::string> seenQueueIds;
  std::vector<state_machine::MultiQueueQueueKey> queueKeys;
  for (const auto& binding : scattererEntry->subport_bindings()) {
    const absl::StatusOr<state_machine::MultiQueueQueueKey> queueKey =
        gathererDeliveryQueueKeyFromGathererSubportRef(binding.child_link_ref());
    if (queueKey.ok()) {
      if (seenQueueIds.insert(queueKey->queue_id()).second) {
        queueKeys.push_back(*queueKey);
      }
      continue;
    }
    if (
        queueKey.status().code() == absl::StatusCode::kInvalidArgument ||
        queueKey.status().code() == absl::StatusCode::kNotFound) {
      continue;
    }
    return queueKey.status();
  }

  return queueKeys;
}

absl::StatusOr<std::vector<OpNetSubstrateStateMachineAdapter::ScattererSubportQueueBinding>>
OpNetSubstrateStateMachineAdapter::resolveScattererSubportQueueBindings(
    const std::string& connectionId,
    const ReadConsistency readConsistency) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                           ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }
  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "resolveScattererSubportQueueBindings expected "
        "MultiQueueSnapshotState payload");
  }

  const state_machine::MultiQueueConnectionBinding* scattererConnection = nullptr;
  for (const auto& candidate : snapshot->connections_sorted_by_connection_id()) {
    if (candidate.connection_id() == connectionId) {
      scattererConnection = &candidate;
      break;
    }
  }
  if (scattererConnection == nullptr || !scattererConnection->has_scatterer_key()) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id not found: %s", secretFingerprint(connectionId)));
  }
  const state_machine::MultiQueueScattererEntry* scattererEntry = nullptr;
  for (const auto& candidate : snapshot->scatterers_sorted_by_job_id_and_scatterer_id()) {
    if (!candidate.has_scatterer_key()) {
      continue;
    }
    if (candidate.scatterer_key().job_id() == scattererConnection->scatterer_key().job_id() &&
        candidate.scatterer_key().scatterer_id() == scattererConnection->scatterer_key().scatterer_id()) {
      scattererEntry = &candidate;
      break;
    }
  }
  if (scattererEntry == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id target not found: %s", secretFingerprint(connectionId)));
  }

  std::vector<ScattererSubportQueueBinding> bindings;
  bindings.reserve(static_cast<size_t>(scattererEntry->subport_bindings_size()));
  for (const auto& binding : scattererEntry->subport_bindings()) {
    const std::string childLinkRef = binding.child_link_ref();
    const absl::StatusOr<state_machine::DeterministicMultiQueue::GathererSubportRef>
        gathererSubportRef =
            state_machine::DeterministicMultiQueue::parseGathererSubportRef(
                childLinkRef);
    if (gathererSubportRef.ok()) {
      continue;
    }

    state_machine::MultiQueueQueueKey queueKey;
    bool resolved = false;
    for (const auto& connectionBinding :
         snapshot->connections_sorted_by_connection_id()) {
      if (connectionBinding.connection_id() != childLinkRef) {
        continue;
      }
      if (connectionBinding.connection_type() !=
          state_machine::MultiQueueConnectionType::PRODUCER) {
        return absl::FailedPreconditionError(
            absl::StrFormat(
                "scatterer child_link_ref=%s is not a producer connection",
                childLinkRef));
      }
      queueKey = connectionBinding.queue_key();
      resolved = true;
      break;
    }
    if (!resolved) {
      if (!state_machine::validateUuidField("child_link_ref", childLinkRef).ok()) {
        continue;
      }
      queueKey.set_job_id(scattererEntry->scatterer_key().job_id());
      queueKey.set_queue_id(childLinkRef);
    }

    const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
    if (!queueKeyStatus.ok()) {
      return queueKeyStatus;
    }
    const absl::StatusOr<const state_machine::MultiQueueQueueEntry*> queueEntry =
        _findQueueEntry(*snapshot, queueKey);
    if (!queueEntry.ok()) {
      return queueEntry.status();
    }
    (void)queueEntry;
    bindings.push_back(
        ScattererSubportQueueBinding{
            .subportName = binding.subport_name(),
            .queueKey = queueKey,
        });
  }
  return bindings;
}

absl::StatusOr<std::vector<state_machine::MultiQueueQueueKey>>
OpNetSubstrateStateMachineAdapter::resolveScattererChildQueueKeys(
    const std::string& connectionId,
    const ReadConsistency readConsistency) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                           ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }
  const auto* snapshot = dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
      snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "resolveScattererChildQueueKeys expected "
        "MultiQueueSnapshotState payload");
  }

  const state_machine::MultiQueueConnectionBinding* scattererConnection = nullptr;
  for (const auto& candidate : snapshot->connections_sorted_by_connection_id()) {
    if (candidate.connection_id() == connectionId) {
      scattererConnection = &candidate;
      break;
    }
  }
  if (scattererConnection == nullptr || !scattererConnection->has_scatterer_key()) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id not found: %s", secretFingerprint(connectionId)));
  }
  const state_machine::MultiQueueScattererEntry* scattererEntry = nullptr;
  for (const auto& candidate : snapshot->scatterers_sorted_by_job_id_and_scatterer_id()) {
    if (!candidate.has_scatterer_key()) {
      continue;
    }
    if (candidate.scatterer_key().job_id() == scattererConnection->scatterer_key().job_id() &&
        candidate.scatterer_key().scatterer_id() == scattererConnection->scatterer_key().scatterer_id()) {
      scattererEntry = &candidate;
      break;
    }
  }
  if (scattererEntry == nullptr) {
    return absl::NotFoundError(
        absl::StrFormat("scatterer connection_id target not found: %s", secretFingerprint(connectionId)));
  }

  std::set<std::string> seenQueueIds;
  std::vector<state_machine::MultiQueueQueueKey> queueKeys;
  for (const auto& binding : scattererEntry->subport_bindings()) {
    const std::string childLinkRef = binding.child_link_ref();
    if (!state_machine::validateUuidField("child_link_ref", childLinkRef).ok()) {
      continue;
    }
    if (!seenQueueIds.insert(childLinkRef).second) {
      continue;
    }

    state_machine::MultiQueueQueueKey queueKey;
    queueKey.set_job_id(scattererEntry->scatterer_key().job_id());
    queueKey.set_queue_id(childLinkRef);
    const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
    if (!queueKeyStatus.ok()) {
      return queueKeyStatus;
    }

    const absl::StatusOr<const state_machine::MultiQueueQueueEntry*> queueEntry =
        _findQueueEntry(*snapshot, queueKey);
    if (!queueEntry.ok()) {
      return queueEntry.status();
    }
    (void)queueEntry;
    queueKeys.push_back(queueKey);
  }

  return queueKeys;
}

absl::StatusOr<OpNetSubstrateGatherDelivery> OpNetSubstrateStateMachineAdapter::gather(
    const std::string& connectionId) {
  gatherRequestCount_.fetch_add(1, std::memory_order_relaxed);

  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }

  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_gather()->set_connection_id(connectionId);
  command.mutable_gather()->set_server_time_unix_micros(serverTimeUnixMicros);
  command.mutable_gather()->set_max_delivery_attempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);

  state_machine::MultiQueueResult result;
  const absl::Status submitStatus = _submitTimeBearingCommand(command, &result);
  if (!submitStatus.ok()) {
    return submitStatus;
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(result);
  if (!opStatus.ok()) {
    return opStatus;
  }
  if (!result.has_gather_delivery()) {
    return absl::InternalError(
        "gather returned OK without gather_delivery payload");
  }

  OpNetSubstrateGatherDelivery delivery;
  delivery.set_gather_message_id(result.gather_delivery().gather_message_id());
  *delivery.mutable_master_message_context() =
      result.gather_delivery().master_message_context();
  for (const auto& subportMessage : result.gather_delivery().subport_messages()) {
    OpNetSubstrateGatheredSubportMessage* deliverySubport =
        delivery.add_subport_messages();
    deliverySubport->set_subport_name(subportMessage.subport_name());
    *deliverySubport->mutable_message() = subportMessage.message();
  }

  const int64_t maxDeliveryPayloadBytes = std::max<int64_t>(
      FLAGS_braft_opnet_substrate_gather_max_delivery_payload_bytes, 1);
  int64_t totalPayloadBytes =
      static_cast<int64_t>(delivery.master_message_context().payload().size());
  for (const OpNetSubstrateGatheredSubportMessage& subportMessage :
       delivery.subport_messages()) {
    const int64_t subportPayloadBytes =
        static_cast<int64_t>(subportMessage.message().payload().size());
    if (totalPayloadBytes > maxDeliveryPayloadBytes - subportPayloadBytes) {
      return absl::ResourceExhaustedError(
          absl::StrFormat(
              "gather delivery payload bytes exceed limit=%d",
              maxDeliveryPayloadBytes));
    }
    totalPayloadBytes += subportPayloadBytes;
  }

  gatherDeliveryCount_.fetch_add(1, std::memory_order_relaxed);
  gathererParentTicketFulfilledCount_.fetch_add(1, std::memory_order_relaxed);
  gathererChildTicketFulfilledCount_.fetch_add(
      static_cast<uint64_t>(delivery.subport_messages_size()),
      std::memory_order_relaxed);
  return delivery;
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::OperationOutcome>
OpNetSubstrateStateMachineAdapter::enqueueTryGather(
    const std::string& connectionId,
    const state_machine::QueueMessage& message,
    const std::string& gatherConnectionId,
    std::optional<OpNetSubstrateGatherDelivery>* mergedGatherDelivery) {
  if (mergedGatherDelivery == nullptr) {
    return absl::InvalidArgumentError(
        "mergedGatherDelivery must be provided");
  }
  *mergedGatherDelivery = std::nullopt;

  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return OperationOutcome{.status = connectionIdStatus};
  }
  const absl::Status messageIdStatus = _validateMessageId(message.message_id());
  if (!messageIdStatus.ok()) {
    return OperationOutcome{.status = messageIdStatus};
  }
  const absl::Status gatherConnectionIdStatus =
      _validateConnectionId(gatherConnectionId);
  if (!gatherConnectionIdStatus.ok()) {
    return OperationOutcome{.status = gatherConnectionIdStatus};
  }

  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_enqueue_try_gather()->set_connection_id(connectionId);
  *command.mutable_enqueue_try_gather()->mutable_message() = message;
  command.mutable_enqueue_try_gather()->set_gather_connection_id(
      gatherConnectionId);
  command.mutable_enqueue_try_gather()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  command.mutable_enqueue_try_gather()->set_max_delivery_attempts(
      FLAGS_braft_opnet_state_machine_max_delivery_attempts);

  state_machine::MultiQueueResult result;
  const absl::Status submitStatus = _submitTimeBearingCommand(command, &result);
  if (!submitStatus.ok()) {
    return submitStatus;
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(result);
  const OperationImpact impact = operationImpactFromResult(result);
  if (opStatus.ok() && result.has_gather_delivery()) {
    OpNetSubstrateGatherDelivery delivery;
    delivery.set_gather_message_id(result.gather_delivery().gather_message_id());
    *delivery.mutable_master_message_context() =
        result.gather_delivery().master_message_context();
    for (const auto& subportMessage : result.gather_delivery().subport_messages()) {
      OpNetSubstrateGatheredSubportMessage* deliverySubport =
          delivery.add_subport_messages();
      deliverySubport->set_subport_name(subportMessage.subport_name());
      *deliverySubport->mutable_message() = subportMessage.message();
    }
    *mergedGatherDelivery = delivery;
  }

  return OperationOutcome{
      .status = opStatus,
      .impact = impact,
      .validationCode = result.validation_code(),
  };
}

absl::Status OpNetSubstrateStateMachineAdapter::_ensureLeaseGraceCommitted() {
  auto* leadershipExecutor =
      dynamic_cast<lumesof::braft_utils::IReplicatedCommandExecutorLeadership*>(
          executor_);
  if (leadershipExecutor == nullptr) {
    // No leader starts are reported, so there is no term to grace.
    return absl::OkStatus();
  }
  // The sweep waits for this term's leader start, whatever the caller
  // appended before it: braft reports `is_leader()` before it calls
  // `on_leader_start`, and after a re-election the leadership state can
  // still carry the previous term (see _ensureLeaderAppliedThroughTerm).
  const lumesof::braft_utils::LeadershipStateSnapshot leadership =
      leadershipStateSnapshot();
  if (!leadership.isLeader ||
      leadership.term != leadershipExecutor->currentRaftTerm()) {
    return absl::UnavailableError(
        "leader start has not run for this term yet; no expiry sweep before "
        "its lease grace");
  }
  std::optional<PendingLeaseGrace> pending;
  {
    std::lock_guard<std::mutex> lock(leaseGraceMutex_);
    if (gracedLeaderEpoch_ == leadership.leaderEpoch) {
      return absl::OkStatus();
    }
    pending = pendingLeaseGrace_;
  }
  if (!pending.has_value() || pending->leaderEpoch != leadership.leaderEpoch) {
    return absl::UnavailableError(
        absl::StrFormat(
            "no lease grace recorded for leader_epoch=%d yet; no expiry sweep "
            "before it",
            leadership.leaderEpoch));
  }
  state_machine::MultiQueueCommand command;
  command.mutable_lease_grace()->set_leader_start_unix_micros(
      pending->leaderStartUnixMicros);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status applyStatus = _statusFromMultiQueueResult(*result);
  if (!applyStatus.ok()) {
    return applyStatus;
  }
  {
    std::lock_guard<std::mutex> lock(leaseGraceMutex_);
    gracedLeaderEpoch_ = pending->leaderEpoch;
    if (pendingLeaseGrace_.has_value() &&
        pendingLeaseGrace_->leaderEpoch == pending->leaderEpoch) {
      pendingLeaseGrace_.reset();
    }
  }
  ABSL_LOG(INFO) << "lease grace applied for leadership leader_epoch="
                 << pending->leaderEpoch << " leader_start_unix_micros="
                 << pending->leaderStartUnixMicros
                 << " graced=" << result->lease_grace_count();
  return absl::OkStatus();
}

absl::StatusOr<uint64_t> OpNetSubstrateStateMachineAdapter::garbageCollect() {
  // Substrate design §7.1: no sweep of this term runs before its lease grace
  // has committed.
  const absl::Status graceStatus = _ensureLeaseGraceCommitted();
  if (!graceStatus.ok()) {
    return graceStatus;
  }
  // A point count under the state machine's mutex, not a read snapshot: this
  // runs every garbage-collection tick, before and after the sweep.
  const auto countStartedAt = std::chrono::steady_clock::now();
  const uint64_t ticketCountBefore = stateMachine_->gathererTicketCount();
  lumesof::braft_utils::LeaderStartLatencyStats::instance().recordRead(
      lumesof::braft_utils::LeaderStartLatencyStats::ReadKind::kTicketCount,
      std::chrono::nanoseconds(0),
      std::chrono::steady_clock::now() - countStartedAt);

  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_nack_expired()->set_server_time_unix_micros(
      serverTimeUnixMicros);

  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status opStatus = _statusFromMultiQueueResult(*result);
  if (!opStatus.ok()) {
    return opStatus;
  }

  const uint64_t ticketCountAfter = stateMachine_->gathererTicketCount();
  if (ticketCountAfter < ticketCountBefore) {
    gathererTicketExpiredCount_.fetch_add(
        ticketCountBefore - ticketCountAfter, std::memory_order_relaxed);
  }

  return result->expired_nack_count();
}

absl::StatusOr<std::string>
OpNetSubstrateStateMachineAdapter::createPromiseNamespace(
    const std::string& jobId,
    const std::string& namespaceId,
    const std::vector<std::string>& nodeIds,
    const int64_t pendingAckMaxDurationMillis) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status namespaceIdStatus =
      state_machine::validateUuidField("namespace_id", namespaceId);
  if (!namespaceIdStatus.ok()) {
    return namespaceIdStatus;
  }
  if (nodeIds.empty()) {
    return absl::InvalidArgumentError("node_ids must not be empty");
  }
  for (const std::string& nodeId : nodeIds) {
    const absl::Status nodeIdStatus = _validateNodeId(nodeId);
    if (!nodeIdStatus.ok()) {
      return nodeIdStatus;
    }
  }
  if (pendingAckMaxDurationMillis <= 0) {
    return absl::InvalidArgumentError(
        "pending_ack_max_duration_millis must be > 0");
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueCreatePromiseNamespaceCommand* createNamespace =
      command.mutable_create_promise_namespace();
  createNamespace->set_job_id(jobId);
  createNamespace->set_namespace_id(namespaceId);
  for (const std::string& nodeId : nodeIds) {
    createNamespace->add_node_ids(nodeId);
  }
  createNamespace->set_pending_ack_max_duration_millis(
      pendingAckMaxDurationMillis);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  ABSL_LOG(INFO) << "substrate adapter create_promise_namespace job_id="
                 << jobId << " namespace_id=" << namespaceId
                 << " node_count=" << nodeIds.size()
                 << " status=" << status;
  if (!status.ok()) {
    return status;
  }
  return state_machine::PromiseArena::taskQueueIdFromKey(
      state_machine::PromiseNamespaceKey{
          .jobId = jobId,
          .namespaceId = namespaceId,
      });
}

absl::Status OpNetSubstrateStateMachineAdapter::registerCallLink(
    const std::string& jobId,
    const std::string& callLink,
    const std::string& calleeNamespaceId,
    const std::string& servicePort,
    const std::vector<std::string>& producerNamespaceIds,
    const int64_t pendingAckMaxDurationMillis) {
  // The state machine validates every field; a malformed one is refused at
  // apply and changes nothing.
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueRegisterCallLinkCommand* registerLink =
      command.mutable_register_call_link();
  registerLink->set_job_id(jobId);
  registerLink->set_call_link(callLink);
  registerLink->set_callee_namespace_id(calleeNamespaceId);
  registerLink->set_service_port(servicePort);
  for (const std::string& producerNamespaceId : producerNamespaceIds) {
    registerLink->add_producer_namespace_ids(producerNamespaceId);
  }
  registerLink->set_pending_ack_max_duration_millis(
      pendingAckMaxDurationMillis);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  ABSL_LOG(INFO) << "substrate adapter register_call_link job_id=" << jobId
                 << " call_link=" << callLink
                 << " callee_namespace_id=" << calleeNamespaceId
                 << " service_port=" << servicePort
                 << " producer_namespace_count=" << producerNamespaceIds.size()
                 << " status=" << status;
  if (!status.ok()) {
    return status;
  }
  return absl::OkStatus();
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::createPromise(
    const OpNetSubstrateCreatePromiseRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueCreatePromiseCommand* create =
      command.mutable_create_promise();
  create->set_connection_id(request.connection_id());
  create->set_activation_id(request.activation_id());
  create->set_ordinal(request.ordinal());
  create->set_task_spec(request.task_spec());
  if (request.has_deadline_unix_micros()) {
    create->set_deadline_unix_micros(request.deadline_unix_micros());
  }
  if (request.has_explicit_key()) {
    create->set_explicit_key(request.explicit_key());
  }
  create->set_server_time_unix_micros(_sampleServerUnixMicros());
  *create->mutable_limits() = promiseLimitsFromFlags();
  return _submitPromiseCommand("create_promise", command, "");
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::createCall(
    const OpNetSubstrateCreateCallRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueCreateCallCommand* create =
      command.mutable_create_call();
  create->set_connection_id(request.connection_id());
  create->set_activation_id(request.activation_id());
  create->set_ordinal(request.ordinal());
  create->set_request(request.request());
  if (request.has_deadline_unix_micros()) {
    create->set_deadline_unix_micros(request.deadline_unix_micros());
  }
  create->set_server_time_unix_micros(_sampleServerUnixMicros());
  *create->mutable_limits() = promiseLimitsFromFlags();
  return _submitPromiseCommand("create_call", command, "");
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::fulfillPromise(
    const OpNetSubstrateFulfillPromiseRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueFulfillPromiseCommand* fulfill =
      command.mutable_fulfill_promise();
  fulfill->set_connection_id(request.connection_id());
  fulfill->set_root_id(request.root_id());
  fulfill->set_index(request.index());
  fulfill->set_epoch(request.epoch());
  *fulfill->mutable_value() = request.value();
  *fulfill->mutable_limits() = promiseLimitsFromFlags();
  return _submitPromiseCommand("fulfill_promise", command, request.root_id());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::failPromise(
    const OpNetSubstrateFailPromiseRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueFailPromiseCommand* fail =
      command.mutable_fail_promise();
  fail->set_connection_id(request.connection_id());
  fail->set_root_id(request.root_id());
  fail->set_index(request.index());
  fail->set_epoch(request.epoch());
  *fail->mutable_error() = request.error();
  *fail->mutable_limits() = promiseLimitsFromFlags();
  return _submitPromiseCommand("fail_promise", command, request.root_id());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::cancelFuture(
    const OpNetSubstrateCancelFutureRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueCancelFutureCommand* cancel =
      command.mutable_cancel_future();
  cancel->set_connection_id(request.connection_id());
  cancel->set_root_id(request.root_id());
  cancel->set_reason(request.reason());
  return _submitPromiseCommand("cancel_future", command, request.root_id());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::retireFuture(
    const OpNetSubstrateRetireFutureRequest& request) {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueRetireFutureCommand* retire =
      command.mutable_retire_future();
  retire->set_connection_id(request.connection_id());
  retire->set_root_id(request.root_id());
  return _submitPromiseCommand("retire_future", command, request.root_id());
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::abortCall(
    const std::string& jobId,
    const std::string& calleeNamespaceId,
    const std::string& calleeRootId,
    const state_machine::MultiQueuePromiseErrorKind kind) {
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueAbortCallCommand* abort =
      command.mutable_abort_call();
  abort->set_job_id(jobId);
  abort->set_namespace_id(calleeNamespaceId);
  abort->set_root_id(calleeRootId);
  abort->set_kind(kind);
  return _submitPromiseCommand("abort_call", command, calleeRootId);
}

state_machine::DeterministicMultiQueue::CallWaitView
OpNetSubstrateStateMachineAdapter::readCallWaitView() const {
  return stateMachine_->buildCallWaitView();
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateStateMachineAdapter::resolvePromiseNode(
    const OpNetSubstrateResolvePromiseNodeRequest& request) const {
  const absl::Status connectionIdStatus =
      _validateConnectionId(request.connection_id());
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  // A caller takes NOT_FOUND, a terminal state, a cancellation or a newer
  // delivery epoch as final (the sidecar's call preflight hands the call over
  // as obsolete), so the answer comes only after the read barrier: a
  // follower answers with the leader hint, a new leader still applying
  // earlier-term entries or a leader that cannot commit UNAVAILABLE.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  state_machine::MultiQueueResolvePromiseNodeRequest read;
  read.set_connection_id(request.connection_id());
  read.set_root_id(request.root_id());
  read.set_index(request.index());
  read.set_epoch(request.epoch());
  const state_machine::MultiQueueResult result =
      stateMachine_->resolvePromiseNode(read);
  const absl::Status status = _statusFromMultiQueueResult(result);
  if (!status.ok()) {
    return status;
  }
  return result.promise();
}

absl::StatusOr<state_machine::MultiQueuePromiseResult>
OpNetSubstrateStateMachineAdapter::readFuture(
    const std::string& connectionId,
    const std::string& rootId) const {
  const absl::Status connectionIdStatus = _validateConnectionId(connectionId);
  if (!connectionIdStatus.ok()) {
    return connectionIdStatus;
  }
  // As resolvePromiseNode: a ready, obsolete or NOT_FOUND answer is final.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  state_machine::MultiQueueAwaitFutureRequest read;
  read.set_connection_id(connectionId);
  read.set_root_id(rootId);
  const state_machine::MultiQueueResult result = stateMachine_->readFuture(read);
  const absl::Status status = _statusFromMultiQueueResult(result);
  if (!status.ok()) {
    return status;
  }
  return result.promise();
}

absl::StatusOr<state_machine::DeterministicMultiQueue::PromiseNamespaceForNode>
OpNetSubstrateStateMachineAdapter::getPromiseNamespaceForNode(
    const std::string& jobId,
    const std::string& nodeId) const {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  // NOT_FOUND (the node is in no namespace) is final for the caller.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  return stateMachine_->getPromiseNamespaceForNode(jobId, nodeId);
}

void OpNetSubstrateStateMachineAdapter::setPromiseRootChangedCallback(
    PromiseRootChangedCallback callback) {
  std::lock_guard<std::mutex> lock(promiseRootChangedCallbackMutex_);
  promiseRootChangedCallback_ = std::move(callback);
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::PromiseOperationOutcome>
OpNetSubstrateStateMachineAdapter::_submitPromiseCommand(
    const absl::string_view operation,
    const state_machine::MultiQueueCommand& command,
    const std::string& rootId) {
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    ABSL_LOG(INFO) << "substrate adapter " << operation
                   << " submit failed root_id=" << rootId
                   << " status=" << result.status();
    return result.status();
  }
  const OperationImpact impact = operationImpactFromResult(*result);
  const absl::Status status = _statusFromMultiQueueResult(*result);
  ABSL_VLOG(1) << "substrate adapter " << operation
               << " completed root_id=" << result->promise().root_id()
               << " status=" << status;
  if (!status.ok()) {
    return status;
  }
  return PromiseOperationOutcome{
      .promise = result->promise(),
      .impact = impact,
  };
}

void OpNetSubstrateStateMachineAdapter::_notifyPromiseRootsChanged(
    const state_machine::MultiQueueResult& result) {
  if (result.changed_promise_root_ids().empty()) {
    return;
  }
  PromiseRootChangedCallback callback;
  {
    std::lock_guard<std::mutex> lock(promiseRootChangedCallbackMutex_);
    callback = promiseRootChangedCallback_;
  }
  if (!callback) {
    return;
  }
  for (const std::string& rootId : result.changed_promise_root_ids()) {
    callback(rootId);
  }
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceSetOutcome>
OpNetSubstrateStateMachineAdapter::setMutationFence(
    const std::string& hibernationId,
    const uint64_t generation) {
  const absl::StatusOr<ReplicatedEntry> entry = _replicateMutationFence(
      hibernationId,
      generation,
      state_machine::MultiQueueMutationFenceCommand::SET);
  if (!entry.ok()) {
    return entry.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(entry->result);
  ABSL_LOG(INFO) << "substrate adapter set_mutation_fence hibernation_id="
                 << hibernationId << " generation=" << generation
                 << " log_index=" << entry->logIndex
                 << " log_term=" << entry->logTerm
                 << " replayed=" << entry->result.mutation_fence().replayed()
                 << " status=" << status;
  if (!status.ok()) {
    return status;
  }
  return MutationFenceSetOutcome{
      .fenceIndex = entry->logIndex,
      .fenceTerm = entry->logTerm,
      .replayed = entry->result.mutation_fence().replayed(),
  };
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::MutationFenceClearOutcome>
OpNetSubstrateStateMachineAdapter::clearMutationFence(
    const std::string& hibernationId,
    const uint64_t generation) {
  const absl::StatusOr<ReplicatedEntry> entry = _replicateMutationFence(
      hibernationId,
      generation,
      state_machine::MultiQueueMutationFenceCommand::CLEAR);
  if (!entry.ok()) {
    return entry.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(entry->result);
  ABSL_LOG(INFO) << "substrate adapter clear_mutation_fence hibernation_id="
                 << hibernationId << " generation=" << generation
                 << " log_index=" << entry->logIndex
                 << " replayed=" << entry->result.mutation_fence().replayed()
                 << " status=" << status;
  if (!status.ok()) {
    return status;
  }
  return MutationFenceClearOutcome{
      .clearIndex = entry->logIndex,
      .replayed = entry->result.mutation_fence().replayed(),
  };
}

std::optional<state_machine::DeterministicMultiQueueStateMachine::FencePair>
OpNetSubstrateStateMachineAdapter::appliedFence() const {
  return stateMachine_->appliedFence();
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::ReplicatedEntry>
OpNetSubstrateStateMachineAdapter::_replicateMutationFence(
    const std::string& hibernationId,
    const uint64_t generation,
    const state_machine::MultiQueueMutationFenceCommand::Mode mode) {
  // The state machine refuses these too; refusing here keeps a malformed
  // request out of the log.
  if (hibernationId.empty()) {
    return absl::InvalidArgumentError("hibernation_id must not be empty");
  }
  if (generation == 0) {
    return absl::InvalidArgumentError("generation must be > 0");
  }
  state_machine::MultiQueueCommand command;
  state_machine::MultiQueueMutationFenceCommand* fence =
      command.mutable_mutation_fence();
  fence->set_hibernation_id(hibernationId);
  fence->set_generation(generation);
  fence->set_mode(mode);
  // The fence command is never refused at submission: it is how the fence is
  // set and cleared. Its applied index is F (multi-queue design §11.1).
  return _replicateCommand(command);
}

absl::Status OpNetSubstrateStateMachineAdapter::publishTimeFenceTick() {
  if (!isLeader()) {
    return absl::FailedPreconditionError("leader required");
  }

  const int64_t fencedUnixMicros = _sampleServerUnixMicros();
  const int64_t leaderWallUnixMicros = LogSynchronizedTimeSource::currentUnixMicros();
  state_machine::MultiQueueCommand command;
  command.mutable_time_fence_tick()->set_fenced_unix_micros(fencedUnixMicros);
  command.mutable_time_fence_tick()->set_leader_wall_unix_micros(
      leaderWallUnixMicros);

  state_machine::MultiQueueResult result;
  const absl::Status submitStatus = _submitTimeBearingCommand(command, &result);
  if (!submitStatus.ok()) {
    return submitStatus;
  }
  return _statusFromMultiQueueResult(result);
}

absl::StatusOr<uint64_t>
OpNetSubstrateStateMachineAdapter::publishPromiseMaintenanceTick() {
  if (!isLeader()) {
    return absl::FailedPreconditionError("leader required");
  }
  // Replicas compare root deadlines with this sampled time, never their own
  // clocks (Promise state design §8).
  const int64_t serverTimeUnixMicros = _sampleServerUnixMicros();
  state_machine::MultiQueueCommand command;
  *command.mutable_promise_maintenance_tick()->mutable_limits() =
      promiseLimitsFromFlags();
  command.mutable_promise_maintenance_tick()->set_server_time_unix_micros(
      serverTimeUnixMicros);
  const absl::StatusOr<state_machine::MultiQueueResult> result =
      _submitCommand(command);
  if (!result.ok()) {
    return result.status();
  }
  const absl::Status status = _statusFromMultiQueueResult(*result);
  if (!status.ok()) {
    return status;
  }
  return result->promise().reclaimed_root_count();
}

state_machine::DeterministicMultiQueueStateMachine*
OpNetSubstrateStateMachineAdapter::stateMachineForTest() {
  return stateMachine_.get();
}

const OpNetSubstrateCommandCodecAdapter*
OpNetSubstrateStateMachineAdapter::commandCodecForTest() const {
  return commandCodec_.get();
}

LogSynchronizedTimeSource* OpNetSubstrateStateMachineAdapter::timeSourceForTest() {
  return &timeSource_;
}

OpNetSubstrateStateMachineAdapter::ScatterGatherTelemetrySnapshot
OpNetSubstrateStateMachineAdapter::scatterGatherTelemetrySnapshotForTest() const {
  return ScatterGatherTelemetrySnapshot{
      .createScattererCount = createScattererCount_.load(std::memory_order_relaxed),
      .createGathererCount = createGathererCount_.load(std::memory_order_relaxed),
      .scatterRequestCount = scatterRequestCount_.load(std::memory_order_relaxed),
      .gatherRequestCount = gatherRequestCount_.load(std::memory_order_relaxed),
      .gatherDeliveryCount = gatherDeliveryCount_.load(std::memory_order_relaxed),
      .gathererParentTicketCreatedCount = gathererParentTicketCreatedCount_.load(
          std::memory_order_relaxed),
      .gathererChildTicketCreatedCount = gathererChildTicketCreatedCount_.load(
          std::memory_order_relaxed),
      .gathererParentTicketFulfilledCount = gathererParentTicketFulfilledCount_.load(
          std::memory_order_relaxed),
      .gathererChildTicketFulfilledCount = gathererChildTicketFulfilledCount_.load(
          std::memory_order_relaxed),
      .gathererTicketExpiredCount = gathererTicketExpiredCount_.load(
          std::memory_order_relaxed),
      .scatterReplayHitCount = scatterReplayHitCount_.load(std::memory_order_relaxed),
      .scatterReplayConflictCount = scatterReplayConflictCount_.load(
          std::memory_order_relaxed),
  };
}

absl::Status OpNetSubstrateStateMachineAdapter::_statusFromMultiQueueResult(
    const state_machine::MultiQueueResult& result) {
  if (
      result.validation_code() !=
      state_machine::MultiQueueScatterGatherValidationCode::
          MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_UNSPECIFIED) {
    return statusFromValidationCode(result.validation_code(), result.message());
  }
  switch (result.code()) {
    case state_machine::MultiQueueResult::OK:
      return absl::OkStatus();
    case state_machine::MultiQueueResult::INVALID_ARGUMENT:
      return absl::InvalidArgumentError(result.message());
    case state_machine::MultiQueueResult::NOT_FOUND:
      return absl::NotFoundError(result.message());
    case state_machine::MultiQueueResult::ALREADY_EXISTS:
      return absl::AlreadyExistsError(result.message());
    case state_machine::MultiQueueResult::FAILED_PRECONDITION:
      return absl::FailedPreconditionError(result.message());
    case state_machine::MultiQueueResult::INTERNAL:
      return absl::InternalError(result.message());
    case state_machine::MultiQueueResult::DEADLINE_EXCEEDED:
      return absl::DeadlineExceededError(result.message());
    case state_machine::MultiQueueResult::RESOURCE_EXHAUSTED:
      return absl::ResourceExhaustedError(result.message());
    case state_machine::MultiQueueResult::UNAVAILABLE:
      // The mutation fence rejected the entry at apply (multi-queue design
      // §12 item 6): "MUTATION_FENCED: fenced, retry after resume".
      return absl::UnavailableError(result.message());
    case state_machine::MultiQueueResult::CODE_UNSPECIFIED:
      return absl::InternalError(
          absl::StrFormat(
              "unexpected MultiQueueResult code=%d message=%s",
              static_cast<int>(result.code()),
              result.message()));
    default:
      return absl::InternalError(
          absl::StrFormat(
              "unknown MultiQueueResult code=%d message=%s",
              static_cast<int>(result.code()),
              result.message()));
  }
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateQueueKey(
    const state_machine::MultiQueueQueueKey& queueKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("queue_key.job_id", queueKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status queueIdStatus =
      state_machine::validateUuidField("queue_key.queue_id", queueKey.queue_id());
  if (!queueIdStatus.ok()) {
    return queueIdStatus;
  }
  return absl::OkStatus();
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateNodeId(
    const absl::string_view nodeId) {
  return state_machine::validateUuidField("node_id", nodeId);
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateConnectionId(
    const absl::string_view connectionId) {
  return validateConnectionId(connectionId);
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateMessageId(
    const absl::string_view messageId) {
  return state_machine::validateUuidField("message_id", messageId);
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateScattererKey(
    const state_machine::MultiQueueScattererKey& scattererKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("scatterer_key.job_id", scattererKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField(
      "scatterer_key.scatterer_id", scattererKey.scatterer_id());
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateGathererKey(
    const state_machine::MultiQueueGathererKey& gathererKey) {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("gatherer_key.job_id", gathererKey.job_id());
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  return state_machine::validateUuidField(
      "gatherer_key.gatherer_id", gathererKey.gatherer_id());
}

absl::Status OpNetSubstrateStateMachineAdapter::_validateScatterSubportBindings(
    const google::protobuf::RepeatedPtrField<
        state_machine::MultiQueueScatterSubportBinding>& subportBindings) {
  if (subportBindings.empty()) {
    return absl::InvalidArgumentError("subport_bindings must not be empty");
  }
  std::set<std::string> seenSubportNames;
  for (const auto& binding : subportBindings) {
    if (binding.subport_name().empty()) {
      return absl::InvalidArgumentError("subport_name must not be empty");
    }
    if (binding.child_link_ref().empty()) {
      return absl::InvalidArgumentError("child_link_ref must not be empty");
    }
    const bool inserted = seenSubportNames.insert(binding.subport_name()).second;
    if (!inserted) {
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "duplicate subport_name in scatterer bindings: %s",
              binding.subport_name()));
    }
  }
  return absl::OkStatus();
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::_findNodeJobId(
    const state_machine::MultiQueueSnapshotState& snapshot,
    const absl::string_view nodeId) {
  for (const state_machine::MultiQueueNodeBinding& node :
       snapshot.nodes_sorted_by_node_id()) {
    if (node.node_id() == nodeId) {
      return node.job_id();
    }
  }
  return absl::NotFoundError(
      absl::StrFormat("node not found for node_id=%s", nodeId));
}

absl::Status OpNetSubstrateStateMachineAdapter::_ensureLeaderAppliedThroughTerm()
    const {
  // A follower answers as a write would, with the leader hint, rather than
  // NOT_FOUND for a job it has not applied yet.
  if (!isLeader()) {
    const absl::StatusOr<std::string> leaderAddress = currentLeaderAddress();
    if (leaderAddress.ok()) {
      return absl::UnavailableError(
          absl::StrFormat(
              "write requires leader; current leader=%s", *leaderAddress));
    }
    return absl::UnavailableError("write requires leader");
  }
  // braft reports a node as leader (`is_leader()`) as soon as it wins the
  // election, before it has committed or applied anything in its term, so
  // entries the previous leader committed may not be applied here yet. braft
  // calls `on_leader_start` from the FSM caller only once the term's first
  // entry is applied, and the FSM caller applies in log order, so by then
  // every entry committed before the term is applied. The executor's
  // leadership state turns leader at that callback (BraftNode::onLeaderStart).
  const lumesof::braft_utils::LeadershipStateSnapshot leadership =
      leadershipStateSnapshot();
  if (!leadership.isLeader) {
    return absl::UnavailableError(
        "leader has not applied its term's first entry yet; retry");
  }
  // The leadership state may still be set from an earlier term: after a
  // re-election, braft's term moves before the FSM caller delivers the old
  // term's leader stop and the new term's leader start. Only a start for the
  // current term proves the apply.
  if (auto* leadershipExecutor = dynamic_cast<
          lumesof::braft_utils::IReplicatedCommandExecutorLeadership*>(
          executor_);
      leadershipExecutor != nullptr &&
      leadership.term != leadershipExecutor->currentRaftTerm()) {
    return absl::UnavailableError(
        "leader has not applied its term's first entry yet; retry");
  }
  return absl::OkStatus();
}

absl::Status OpNetSubstrateStateMachineAdapter::ensureLeaderForRequest() const {
  return _ensureLeaderAppliedThroughTerm();
}

absl::Status OpNetSubstrateStateMachineAdapter::_readBarrier() const {
  const absl::Status leaderStatus = _ensureLeaderAppliedThroughTerm();
  if (!leaderStatus.ok()) {
    return leaderStatus;
  }
  std::unique_lock<std::mutex> lock(readBarrierMutex_);
  // The first round to start after this read arrived: a round already in
  // flight may have been proposed before a write this read must see.
  const uint64_t neededRound = readBarrierRoundsStarted_ + 1;
  ++readBarrierWaiting_;
  readBarrierChanged_.notify_all();
  while (true) {
    if (readBarrierRoundsCompleted_ >= neededRound) {
      // That round or a later one, which started later still.
      --readBarrierWaiting_;
      return readBarrierLastStatus_;
    }
    if (!readBarrierRoundInFlight_) {
      // The previous round is done, so round `neededRound` starts now.
      readBarrierRoundInFlight_ = true;
      readBarrierRoundsStarted_ = neededRound;
      --readBarrierWaiting_;
      lock.unlock();
      state_machine::MultiQueueCommand command;
      command.mutable_read_barrier();
      // The no-op changes no replicated state: this read stays logically
      // const. _submitCommand never refuses it while fenced (KV reads stay
      // available), and it carries no server time, so it moves neither the
      // time fence nor the lease grace.
      const absl::StatusOr<state_machine::MultiQueueResult> result =
          const_cast<OpNetSubstrateStateMachineAdapter*>(this)->_submitCommand(
              command);
      absl::Status status = absl::OkStatus();
      if (!result.ok()) {
        status = result.status();
      } else {
        status = _statusFromMultiQueueResult(*result);
      }
      if (!status.ok()) {
        ABSL_LOG(INFO) << "substrate adapter read barrier failed status="
                       << status;
        status = absl::UnavailableError(
            absl::StrCat("read barrier failed: ", status.message()));
      }
      lock.lock();
      readBarrierRoundInFlight_ = false;
      readBarrierRoundsCompleted_ = neededRound;
      readBarrierLastStatus_ = status;
      readBarrierChanged_.notify_all();
      return status;
    }
    readBarrierChanged_.wait(lock);
  }
}

OpNetSubstrateStateMachineAdapter::ReadBarrierStatsForTest
OpNetSubstrateStateMachineAdapter::readBarrierStatsForTest() const {
  std::lock_guard<std::mutex> lock(readBarrierMutex_);
  return ReadBarrierStatsForTest{
      .roundsStarted = readBarrierRoundsStarted_,
      .readsWaiting = readBarrierWaiting_,
  };
}

absl::Status OpNetSubstrateStateMachineAdapter::_readinessStatusForLocalRead()
    const {
  const auto* readiness = dynamic_cast<
      const lumesof::braft_utils::IReplicatedCommandExecutorReadiness*>(
      executor_);
  if (readiness == nullptr) {
    return absl::OkStatus();
  }
  return readiness->readinessStatusForLocalRead();
}

absl::StatusOr<std::string>
OpNetSubstrateStateMachineAdapter::_connectionIdKeyForJob(
    const absl::string_view jobId) const {
  const absl::Status leaderStatus = _ensureLeaderAppliedThroughTerm();
  if (!leaderStatus.ok()) {
    return leaderStatus;
  }
  // A job's key never changes once created, so a key found here is the
  // committed one; an unknown job is answered only after the read barrier.
  absl::StatusOr<std::string> key = stateMachine_->getConnectionIdKey(jobId);
  if (key.ok() || key.status().code() != absl::StatusCode::kNotFound) {
    return key;
  }
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  return stateMachine_->getConnectionIdKey(jobId);
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::_deriveConnectionId(
    const absl::string_view jobId,
    const absl::string_view nodeId,
    const absl::string_view linkRef,
    const absl::string_view portName,
    const state_machine::MultiQueueConnectionType connectionType,
    const int32_t maxConcurrency) const {
  absl::StatusOr<std::string> connectionIdKey = _connectionIdKeyForJob(jobId);
  if (!connectionIdKey.ok()) {
    return connectionIdKey.status();
  }
  const ScopedSecretWipe keyWipe(&*connectionIdKey);
  return substrate::deriveConnectionId(
      *connectionIdKey,
      jobId,
      nodeId,
      linkRef,
      portName,
      connectionType,
      maxConcurrency);
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::deriveNodeBindToken(
    const std::string& jobId,
    const std::string& nodeId) const {
  const absl::Status jobIdStatus =
      state_machine::validateUuidField("job_id", jobId);
  if (!jobIdStatus.ok()) {
    return jobIdStatus;
  }
  const absl::Status nodeIdStatus = _validateNodeId(nodeId);
  if (!nodeIdStatus.ok()) {
    return nodeIdStatus;
  }
  absl::StatusOr<std::string> connectionIdKey = _connectionIdKeyForJob(jobId);
  if (!connectionIdKey.ok()) {
    return connectionIdKey.status();
  }
  const ScopedSecretWipe keyWipe(&*connectionIdKey);
  return substrate::deriveNodeBindToken(*connectionIdKey, jobId, nodeId);
}

absl::StatusOr<std::string>
OpNetSubstrateStateMachineAdapter::deriveCommittedNodeBindToken(
    const std::string& jobId,
    const std::string& nodeId) const {
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  return deriveNodeBindToken(jobId, nodeId);
}

absl::StatusOr<std::string> OpNetSubstrateStateMachineAdapter::getNodeBindToken(
    const std::string& jobId,
    const std::string& nodeId) const {
  // A read that answers with data: the read barrier first. Then the job key
  // and derivation: an unknown job is NOT_FOUND before the node is looked up.
  const absl::Status barrierStatus = _readBarrier();
  if (!barrierStatus.ok()) {
    return barrierStatus;
  }
  absl::StatusOr<std::string> token = deriveNodeBindToken(jobId, nodeId);
  if (!token.ok()) {
    return token.status();
  }
  const ScopedSecretWipe tokenWipe(&*token);
  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(ReadConsistency::kLocal);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }
  const auto* snapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "getNodeBindToken expected MultiQueueSnapshotState payload");
  }
  const absl::StatusOr<std::string> nodeJobId = _findNodeJobId(*snapshot, nodeId);
  if (!nodeJobId.ok() || *nodeJobId != jobId) {
    return absl::NotFoundError(
        absl::StrFormat("node_id=%s is not a node of job_id=%s", nodeId, jobId));
  }
  return std::string(*token);
}

absl::StatusOr<const state_machine::MultiQueueQueueEntry*>
OpNetSubstrateStateMachineAdapter::_findQueueEntry(
    const state_machine::MultiQueueSnapshotState& snapshot,
    const state_machine::MultiQueueQueueKey& queueKey) {
  const absl::Status queueKeyStatus = _validateQueueKey(queueKey);
  if (!queueKeyStatus.ok()) {
    return queueKeyStatus;
  }
  for (const state_machine::MultiQueueQueueEntry& queueEntry :
       snapshot.queues_sorted_by_job_id_and_queue_id()) {
    if (!queueEntry.has_queue_key()) {
      continue;
    }
    if (queueEntry.queue_key().job_id() == queueKey.job_id() &&
        queueEntry.queue_key().queue_id() == queueKey.queue_id()) {
      return &queueEntry;
    }
  }
  return absl::NotFoundError(
      absl::StrFormat(
          "queue not found for job_id=%s queue_id=%s",
          queueKey.job_id(),
          queueKey.queue_id()));
}

absl::StatusOr<state_machine::MultiQueueSnapshotState>
OpNetSubstrateStateMachineAdapter::readSnapshotForTest(
    const ReadConsistency readConsistency) const {
  absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::
                     ReadSnapshotResult>
      snapshotStatus = _readSnapshotWithMetadata(readConsistency);
  if (!snapshotStatus.ok()) {
    return snapshotStatus.status();
  }
  if (!snapshotStatus->status.ok()) {
    return snapshotStatus->status;
  }
  const auto* snapshot =
      dynamic_cast<const state_machine::MultiQueueSnapshotState*>(
          snapshotStatus->snapshot.get());
  if (snapshot == nullptr) {
    return absl::InternalError(
        "readSnapshotForTest expected MultiQueueSnapshotState payload");
  }
  return *snapshot;
}

absl::StatusOr<state_machine::MultiQueueResult>
OpNetSubstrateStateMachineAdapter::_submitCommand(
    const state_machine::MultiQueueCommand& command) {
  // Substrate design §14.1: once the leader has applied the fence it refuses
  // mutations before they reach the log. The state machine still rejects
  // any that pass this check before the fence applies.
  if (!isExemptFromSubmissionFence(command) && isLeader()) {
    const std::optional<
        state_machine::DeterministicMultiQueueStateMachine::FencePair>
        fence = appliedFence();
    if (fence.has_value()) {
      ABSL_LOG_EVERY_N_SEC(WARNING, kMutationFencedLogPeriodSeconds)
          << "substrate adapter refused a mutation at submission while "
             "fenced hibernation_id="
          << fence->hibernationId << " generation=" << fence->generation
          << " operation_case=" << static_cast<int>(command.operation_case());
      // Substrate design §8: the state machine's own rejection text, so a
      // client reads the same thing whichever of the two refused it.
      return absl::UnavailableError(state_machine::kMutationFencedMessage);
    }
  }
  absl::StatusOr<ReplicatedEntry> entry = _replicateCommand(command);
  if (!entry.ok()) {
    return entry.status();
  }
  return std::move(entry->result);
}

absl::StatusOr<OpNetSubstrateStateMachineAdapter::ReplicatedEntry>
OpNetSubstrateStateMachineAdapter::_replicateCommand(
    const state_machine::MultiQueueCommand& command) {
  const absl::StatusOr<lumesof::braft_utils::ReplicationResult> replicated =
      service_.submitCommandWithReplicationResult(command);
  if (!replicated.ok()) {
    return replicated.status();
  }

  ReplicatedEntry entry;
  if (!entry.result.ParseFromString(replicated->applyResultBytes)) {
    return absl::InternalError("failed to parse MultiQueueResult bytes");
  }
  entry.logIndex = replicated->logIndex;
  entry.logTerm = replicated->logTerm;
  // Every entry reports the Promise roots it changed, whatever the command:
  // a dequeue or the expired-ack sweep can drop a task delivery and fail
  // its node.
  _notifyPromiseRootsChanged(entry.result);
  return entry;
}

absl::Status OpNetSubstrateStateMachineAdapter::_submitTimeBearingCommand(
    const state_machine::MultiQueueCommand& command,
    state_machine::MultiQueueResult* result) {
  if (result == nullptr) {
    return absl::InvalidArgumentError("result must be provided");
  }
  const absl::StatusOr<state_machine::MultiQueueResult> submitResult =
      _submitCommand(command);
  if (!submitResult.ok()) {
    return submitResult.status();
  }
  *result = *submitResult;
  return absl::OkStatus();
}

absl::StatusOr<lumesof::braft_utils::ReplicatedStateMachineService::ReadSnapshotResult>
OpNetSubstrateStateMachineAdapter::_readSnapshotWithMetadata(
    const ReadConsistency readConsistency) const {
  // The service reads `buildReadSnapshot()`, which leaves the KV stores out:
  // every caller asks a non-KV question.
  switch (readConsistency) {
    case ReadConsistency::kLocal:
      return service_.localReadWithMetadata();
    case ReadConsistency::kLinearizable: {
      // The read barrier gives the invariant (still leader, applied through
      // the read point, its term's first entry applied); the snapshot after
      // it is then this replica's applied state.
      const absl::Status barrierStatus = _readBarrier();
      if (!barrierStatus.ok()) {
        return barrierStatus;
      }
      return service_.localReadWithMetadata();
    }
    default:
      return absl::InvalidArgumentError(
          absl::StrFormat(
              "unknown read consistency value=%d",
              static_cast<int>(readConsistency)));
  }
}

int64_t OpNetSubstrateStateMachineAdapter::_sampleServerUnixMicros() {
  return timeSource_.sampleServerUnixMicros();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
