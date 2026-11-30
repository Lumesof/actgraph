#pragma once

#include <grpcpp/grpcpp.h>

#include <atomic>
#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include "absl/status/statusor.h"

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_call_deadlock_detector.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_replica_checkpoint.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * gRPC node-facing service for connection lifecycle and data-plane operations.
 *
 * Lifecycle:
 * - Construct with a non-owning adapter pointer.
 * - Register with one gRPC server.
 * - Service lifetime must not outlive the adapter.
 *
 * Thread safety:
 * - gRPC may call handlers concurrently.
 * - This class is thread-safe as long as adapter_ is thread-safe.
 */
class OpNetSubstrateNodeGrpcService final
    : public OpNetSubstrateNodeService::Service,
      private lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver {
 public:
  struct RuntimeState;
  struct MergedOpTelemetrySnapshot {
    uint64_t attemptCount = 0;
    uint64_t hitCount = 0;
    uint64_t fallbackCount = 0;
  };
  struct ScatterGatherTelemetrySnapshot {
    uint64_t addScattererCount = 0;
    uint64_t addGathererCount = 0;
    uint64_t scatterRequestCount = 0;
    uint64_t scatterSuccessCount = 0;
    uint64_t gatherRequestCount = 0;
    uint64_t gatherDeliveryCount = 0;
    uint64_t gathererTicketCreatedCount = 0;
    uint64_t gathererTicketFulfilledCount = 0;
    uint64_t gatherWaitMicrosTotal = 0;
    uint64_t gatherWaitSampleCount = 0;
    uint64_t gatherNotReadyTimeoutCount = 0;
    uint64_t scattererSubportCacheLookupCount = 0;
    uint64_t scattererSubportCacheHitCount = 0;
    uint64_t scattererSubportCacheMissCount = 0;
    uint64_t scattererSubportCacheInsertCount = 0;
    uint64_t connectionCacheLookupCount = 0;
    uint64_t connectionCacheHitCount = 0;
    uint64_t connectionCacheMissCount = 0;
    uint64_t connectionCacheMissRecoveredCount = 0;
    uint64_t connectionCacheMissFatalCount = 0;
    uint64_t connectionCacheInsertCount = 0;
    uint64_t connectionCacheEvictCountCapacity = 0;
    uint64_t connectionCacheEraseExplicitCount = 0;
    uint64_t leaderObservationCount = 0;
    uint64_t leaderObservationErrorCount = 0;
    uint64_t leaderChangeCount = 0;
    uint64_t totalProducerHandles = 0;
    uint64_t totalConsumerHandles = 0;
    uint64_t totalScattererHandles = 0;
    uint64_t totalHandlesAllTypes = 0;
  };

  explicit OpNetSubstrateNodeGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter);
  ~OpNetSubstrateNodeGrpcService() override;
  OpNetSubstrateNodeGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          leaderTargets);
  OpNetSubstrateNodeGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          primaryLeaderTargets,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          secondaryLeaderTargets);
  OpNetSubstrateNodeGrpcService(
      OpNetSubstrateStateMachineAdapter* adapter,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup1LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup1ReachableAddressHints,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup2LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup2ReachableAddressHints,
      std::shared_ptr<const std::unordered_map<std::string, std::string>>
          redirectGroup3LeaderTargets,
      std::shared_ptr<const std::unordered_set<std::string>>
          redirectGroup3ReachableAddressHints);

  // The bind RPCs (substrate design §5.2, §16) are the only way to create a
  // binding. Each checks the request's `node_bind_token` against the token
  // re-derived for its `job_id` and `node_id`, in constant time, before it
  // proposes anything: missing or wrong is PERMISSION_DENIED.
  ::grpc::Status AddProducer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateAddProducerRequest* request,
      OpNetSubstrateAddProducerResponse* response) override;

  ::grpc::Status AddConsumer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateAddConsumerRequest* request,
      OpNetSubstrateAddConsumerResponse* response) override;

  ::grpc::Status AddScatterer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateAddScattererRequest* request,
      OpNetSubstrateAddScattererResponse* response) override;

  ::grpc::Status AddGatherer(
      ::grpc::ServerContext* context,
      const OpNetSubstrateAddGathererRequest* request,
      OpNetSubstrateAddGathererResponse* response) override;

  // Substrate design §5.2, §17: attaches the node to a declared KV store of
  // its Promise namespace and returns the KV handle. The node bind token is
  // checked as for the bind RPCs, before anything is proposed. The handle is
  // a bearer capability: only its fingerprint is logged.
  ::grpc::Status AttachKv(
      ::grpc::ServerContext* context,
      const OpNetSubstrateAttachKvRequest* request,
      OpNetSubstrateAttachKvResponse* response) override;

  ::grpc::Status DeleteConnection(
      ::grpc::ServerContext* context,
      const OpNetSubstrateDeleteConnectionRequest* request,
      OpNetSubstrateDeleteConnectionResponse* response) override;

  ::grpc::Status DataPlaneStream(
      ::grpc::ServerContext* context,
      ::grpc::ServerReaderWriter<
          OpNetSubstrateDataPlaneResponse,
          OpNetSubstrateDataPlaneRequest>* stream) override;

  /**
   * Checkpoints this replica (substrate design §5.3, §14.2). Every replica
   * serves it; there is no redirect. Answers UNIMPLEMENTED when no
   * checkpointer is set, and otherwise the checkpointer's failure code as the
   * gRPC status (DEADLINE_EXCEEDED when the fence index is not applied by the
   * RPC deadline).
   */
  ::grpc::Status CheckpointReplica(
      ::grpc::ServerContext* context,
      const OpNetSubstrateCheckpointReplicaRequest* request,
      OpNetSubstrateCheckpointReplicaResponse* response) override;

  /**
   * Reports this replica's checkpoint state (substrate design §5.3). Read
   * only. Answers UNIMPLEMENTED when no checkpointer is set.
   */
  ::grpc::Status GetReplicaStatus(
      ::grpc::ServerContext* context,
      const OpNetSubstrateGetReplicaStatusRequest* request,
      OpNetSubstrateGetReplicaStatusResponse* response) override;

  /**
   * Sets the checkpointer CheckpointReplica and GetReplicaStatus delegate to.
   * Not owned; it must outlive the service. Call before the service serves;
   * the replica binary sets one, tests without a braft node need not.
   */
  void setReplicaCheckpointer(IOpNetSubstrateReplicaCheckpointer* checkpointer);

  /**
   * One open await_future long poll (substrate design §15.2): the root it
   * waits on and the pending delivery whose handler awaits, empty when the
   * await names none.
   */
  using AwaitRegistration = OpNetCallDeadlockDetector::AwaitRegistration;

  /** A starved call the deadlock detector aborts: its callee root. */
  using CallDeadlockVictim = OpNetCallDeadlockDetector::Victim;

  /**
   * Starts the call deadlock detector's timer (substrate design §15.2): every
   * `--braft_opnet_substrate_call_deadlock_check_interval_millis` it runs
   * runCallDeadlockCheck, independently of the garbage-collect loop. Every
   * replica runs the timer; a tick does nothing unless this replica leads.
   * Idempotent. The destructor stops it.
   */
  void startCallDeadlockDetector();

  /** Stops the timer and waits for a running tick. Idempotent. */
  void stopCallDeadlockDetector();

  /**
   * The detection half of one tick at `now`. On a leader whose applied state
   * is not fenced, it reads the call wait view and the await registrations
   * and returns the ready calls that have met the deadlock condition for
   * `--braft_opnet_substrate_call_deadlock_grace_period_millis`. Elsewhere it
   * forgets every timed call and returns none. Public, with
   * abortDeadlockedCalls, so a test can act between the two halves.
   */
  std::vector<CallDeadlockVictim> detectCallDeadlocks(
      OpNetCallDeadlockDetector::Clock::time_point now);

  /**
   * The proposal half of one tick: `AbortCall{callee root, DEADLOCK}` for
   * each victim. Apply re-checks each call, so a stale victim changes
   * nothing. Returns the number of aborts apply accepted.
   */
  size_t abortDeadlockedCalls(const std::vector<CallDeadlockVictim>& victims);

  /** One detector tick: detectCallDeadlocks, then abortDeadlockedCalls. */
  size_t runCallDeadlockCheck(OpNetCallDeadlockDetector::Clock::time_point now);

  /**
   * Test-only snapshot of the open await registrations in the waiter
   * registry.
   */
  std::vector<AwaitRegistration> awaitRegistrationsForTest() const;

  /**
   * Test-only telemetry snapshot for merged enqueue+dequeue runtime behavior.
   */
  MergedOpTelemetrySnapshot mergedOpTelemetrySnapshotForTest() const;
  ScatterGatherTelemetrySnapshot scatterGatherTelemetrySnapshotForTest() const;

 private:
  void onLeaderStart(
      const lumesof::braft_utils::LeadershipStateSnapshot& snapshot) override;
  void onLeaderStop(
      const lumesof::braft_utils::LeadershipStateSnapshot& snapshot,
      const absl::Status& status) override;
  void _initializeLeadershipTracking();
  // The open await registrations of the waiter registry.
  std::vector<AwaitRegistration> _awaitRegistrations() const;
  void _resetCallDeadlockDetector();
  // OK when `presentedToken` is the node bind token of `nodeId` in `jobId`
  // (substrate design §16). PermissionDenied when it is missing, malformed,
  // wrong, or the job does not exist; Unavailable on a follower (redirect);
  // InvalidArgument for a malformed id. Logs only a fingerprint.
  absl::Status _checkNodeBindToken(
      const std::string& jobId,
      const std::string& nodeId,
      const std::string& presentedToken) const;
  void _setResultFromStatus(
      OpNetSubstrateResult* result,
      const absl::Status& status) const;
  absl::StatusOr<std::string> _resolveLeaderTarget(
      const std::string& reachableAddress) const;
  absl::StatusOr<std::shared_ptr<const std::unordered_map<std::string, std::string>>>
  _selectLeaderTargetsForReachableAddress(
      const std::string& reachableAddress) const;

  OpNetSubstrateStateMachineAdapter* adapter_ = nullptr;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup1LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup1ReachableAddressHints_;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup2LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup2ReachableAddressHints_;
  std::shared_ptr<const std::unordered_map<std::string, std::string>>
      redirectGroup3LeaderTargets_;
  std::shared_ptr<const std::unordered_set<std::string>>
      redirectGroup3ReachableAddressHints_;
  std::unique_ptr<RuntimeState> runtimeState_;
  std::atomic<IOpNetSubstrateReplicaCheckpointer*> replicaCheckpointer_{
      nullptr};
  // Leader local, never replicated (substrate design §15.2); guarded by
  // callDeadlockMutex_. Nothing that takes an executor lock is called while
  // holding it, since leadership callbacks take it under theirs.
  std::mutex callDeadlockMutex_;
  OpNetCallDeadlockDetector callDeadlockDetector_;
  std::mutex callDeadlockTimerMutex_;
  std::condition_variable callDeadlockTimerCv_;
  bool callDeadlockTimerStopRequested_ = false;
  std::thread callDeadlockTimer_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
