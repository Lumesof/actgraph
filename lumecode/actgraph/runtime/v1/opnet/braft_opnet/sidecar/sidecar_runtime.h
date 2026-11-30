#pragma once

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstddef>
#include <cstdint>
#include <deque>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <string>
#include <thread>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/container/flat_hash_set.h"
#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include <grpcpp/grpcpp.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/ack_router.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/bridge_producer_handle_cache.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_pump.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/heartbeat_reporter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_node_control_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/operator_sidecar_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/port_binding_registry.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/pump_backoff.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/responsiveness_tracker.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_config.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/sidecar_health_service.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Folds one publish-fanout attempt's status into the failure reported for the
 * whole fanout, keeping the most serious.
 *
 * A bridge egress publish sends one message ID to every bridge link ref, so a
 * partially completed earlier attempt legitimately produces `ALREADY_EXISTS` on
 * the links it reached and a fresh enqueue on the links it did not. Only a
 * non-`ALREADY_EXISTS` failure means the fanout is genuinely incomplete, so such
 * a failure outranks an `ALREADY_EXISTS`. Reporting the duplicate instead would
 * let the operator treat the publish as idempotent success and ack an input
 * whose message never reached the still-failing link.
 *
 * @param accumulated Failure recorded so far, or OK if none yet.
 * @param candidate Status from the attempt just completed.
 * @return The status that should now represent the fanout.
 */
absl::Status combinePublishFanoutFailure(
    const absl::Status& accumulated,
    const absl::Status& candidate);

/**
 * Phase names recorded by SidecarRuntime::stop(), in the order the ordered
 * shutdown sequence executes them.
 *
 * The order is load-bearing rather than cosmetic: nackAll must run after the
 * delivery pumps stop, or newly dequeued messages race the nack, and before
 * session teardown, or the nacks have no transport left to travel on.
 */
constexpr absl::string_view kSidecarShutdownPhaseMarkNotServing =
    "mark_not_serving";
constexpr absl::string_view kSidecarShutdownPhaseStopDeliveryPumps =
    "stop_delivery_pumps";
constexpr absl::string_view kSidecarShutdownPhaseNackAllConsumers =
    "nack_all_consumers";
constexpr absl::string_view kSidecarShutdownPhaseDrainInFlight =
    "drain_in_flight";
constexpr absl::string_view kSidecarShutdownPhaseTeardownSessions =
    "teardown_sessions";
constexpr absl::string_view kSidecarShutdownPhaseRemoveOperatorSocket =
    "remove_operator_socket";
constexpr absl::string_view kSidecarShutdownPhaseFlushLogging = "flush_logging";

/**
 * Runtime binding configuration for one operator port.
 */
struct SidecarRuntimePortConfig {
  PortBinding binding;
  int32_t maxConcurrency = 1;
};

/**
 * Additional runtime-only sidecar options used during orchestration.
 */
/**
 * Retry of OpNetController.Connect on UNAVAILABLE (an unregistered call link
 * answers UNAVAILABLE). The wait doubles from initialBackoffMillis up to
 * maxBackoffMillis; after maxAttempts the last failure is returned. Any other
 * failure is not retried.
 */
struct SidecarConnectRetryPolicy {
  int32_t maxAttempts = 8;
  int64_t initialBackoffMillis = 250;
  int64_t maxBackoffMillis = 4000;
};

struct SidecarRuntimeOptions {
  std::vector<SidecarRuntimePortConfig> portConfigs;
  std::string bridgeProducerPortName = "bridge-producer";
  size_t bridgeProducerCacheMaxEntries = 2048;
  int32_t dequeueMaxAttempts = 3;
  // Cap on the wait between polls in the delivery and gather loops; see
  // PumpBackoff for when a loop waits at all. Zero disables every wait.
  int64_t dequeueBackoffMillis = 100;
  int64_t nonResponsiveTimeoutMillis = 30000;
  // Test seam. When set, both data-plane sessions build their substrate stream
  // client through this factory instead of dialing the real substrate, which is
  // what lets a test observe the ordering of nackAll against session shutdown.
  // Production leaves this null.
  OpNetSubstrateDataPlaneSession::StreamClientFactory
      dataPlaneStreamClientFactory;
  // Test seams for the delivery and gather loops' re-poll timing. When set,
  // the loops time each poll with pumpClock and wait through pumpWait, which
  // receives every poll's decision, a zero delay included. Production leaves
  // both null: the loops read std::chrono::steady_clock and sleep only for a
  // non-zero delay.
  std::function<std::chrono::steady_clock::time_point()> pumpClock;
  std::function<void(const PumpBackoffDecision&)> pumpWait;
  SidecarConnectRetryPolicy connectRetryPolicy;
};

struct SidecarScatterGatherTelemetrySnapshot {
  uint64_t scatterPublishAttemptCount = 0;
  uint64_t scatterPublishSuccessCount = 0;
  uint64_t scatterPublishFailureCount = 0;
  uint64_t gatherDeliveryReceiveCount = 0;
  uint64_t gatherAckCount = 0;
  uint64_t gatherNackCount = 0;
  uint64_t groupedPayloadBytesTotal = 0;
  uint64_t groupedPayloadBytesMax = 0;
  uint64_t groupedSubportCardinalityTotal = 0;
  uint64_t groupedSubportCardinalityMax = 0;
};

/**
 * Sidecar lifecycle owner that wires control-plane, dataplane, and operator
 * process orchestration into a single runtime.
 *
 * Thread safety:
 * - Thread-safe for concurrent gRPC callbacks and background worker threads.
 * - Startup/shutdown methods are externally synchronized through an internal
 *   mutex and are safe to call from one control thread.
 */
class SidecarRuntime final : public IOperatorDataplaneHandler {
 public:
  explicit SidecarRuntime(
      SidecarConfig config,
      SidecarRuntimeOptions options = {});
  ~SidecarRuntime() override;

  /**
   * Start sidecar components and return once background loops are running.
   */
  absl::Status start();

  /**
   * Request background loops to stop and release all runtime resources.
   */
  absl::Status stop();

  /**
   * Request runtime shutdown. Safe to call from signal handlers/controllers.
   */
  void requestStop();

  /**
   * Start runtime and block until requestStop() is called.
   */
  absl::Status runUntilStopped();

  /**
   * Return current effective sidecar bind target.
   */
  std::string bindTarget() const;

  /**
   * Number of registered consumer handles tracked by runtime.
   */
  size_t registeredConsumerCount() const;

  /**
   * Test-only scatter/gather transport telemetry snapshot.
   */
  SidecarScatterGatherTelemetrySnapshot scatterGatherTelemetrySnapshotForTest() const;

  /**
   * Ordered names of the shutdown phases executed by the most recent stop().
   *
   * Each entry is appended by the phase that performs the work, so the vector
   * is the observed execution order of the documented SIGTERM sequence rather
   * than a restatement of it.
   */
  std::vector<std::string> shutdownPhaseLogForTest() const;

  /**
   * Health service serving startup, readiness, and liveness on the operator
   * UDS, or nullptr before the gRPC server has been built.
   */
  const SidecarHealthService* healthService() const;

  /**
   * Whether the most recent stop() observed every delivery pump leave its
   * dequeue loop inside the shutdown grace window.
   */
  bool pumpLoopsStoppedOnShutdownForTest() const;

  /**
   * From IOperatorDataplaneHandler.
   */
  void handleOperatorStreamEstablished() override;

  /**
   * From IOperatorDataplaneHandler.
   */
  absl::Status handlePublish(const DeliverRequest& request) override;

  /**
   * From IOperatorDataplaneHandler.
   */
  absl::Status completeAckLocally(const AckRequest& request) override;

  /**
   * From IOperatorDataplaneHandler. A request with `extend` set extends the
   * delivery's ack window instead of acking or nacking it.
   */
  absl::Status forwardAckToSubstrate(const AckRequest& request) override;

  void abandonAckForward(const AckRequest& request) override;

  /**
   * From IOperatorDataplaneHandler.
   */
  std::vector<DeliverRequest> drainDeliveries() override;

  /**
   * From IOperatorDataplaneHandler.
   */
  absl::Status discardDelivery(const DeliverRequest& request) override;

  /**
   * From IOperatorDataplaneHandler. The operator is back: pumps and gather
   * loops parked since its last Ack stream closed run again. Waits first for
   * a stream reset still running, so nothing that reset releases is handed
   * to the new stream.
   */
  void handleAckStreamEstablished() override;

  /**
   * From IOperatorDataplaneHandler. When the last open Ack stream closes the
   * operator is away (sidecar design §8.4): from then until an Ack stream
   * opens again no pump dequeues and no gather loop gathers, and what one
   * receives in the meantime is nacked, so the sidecar holds nothing the
   * operator could not take. Returns true then: the caller runs
   * handleAckStreamReset() to nack what the operator had. While another Ack
   * stream is open it returns false and nothing is released: that stream may
   * hold any of the consumers' deliveries.
   */
  bool handleAckStreamClosed() override;

  /**
   * From IOperatorDataplaneHandler. Nacks one delivery a closed Ack stream
   * held while another stream stays open, and frees its slot. When the
   * same message is in flight more than once (redelivered at a new epoch),
   * the substrate already took this copy back and the nack would release the
   * newer one, so only the slot is freed.
   */
  void releaseAbandonedDelivery(const DeliverRequest& delivery) override;

  /**
   * Sidecar design §8.4 state, for tests.
   */
  struct OperatorPresenceForTest {
    int32_t openAckStreams = 0;
    bool away = false;
    // Consumer and gather loops parked until the operator returns.
    int32_t loopsParkedWhileAway = 0;
    // Ack streams opening that wait for a reset to finish.
    int32_t streamsWaitingForReset = 0;
  };
  OperatorPresenceForTest operatorPresenceForTest() const;

  /**
   * The gather loops' releases after a gather stream reconnect, and the
   * times one was deferred because the sidecar held a gather, for tests.
   */
  struct GatherReleaseCountsForTest {
    uint64_t released = 0;
    uint64_t deferred = 0;
  };
  GatherReleaseCountsForTest gatherReleaseCountsForTest() const;

  /**
   * The consumer handle bound to `portName`, or empty, for tests.
   */
  std::string consumerHandleForPortForTest(const std::string& portName) const;

  /**
   * From IOperatorDataplaneHandler.
   */
  absl::Status handleAckStreamReset() override;

  /**
   * From IOperatorDataplaneHandler. Sends the operation with the node's
   * consumer on the Promise task port as its connection. An await is sent
   * in slices of at most one second and answers ready=false early when the
   * sidecar is stopping or `callerCancelled` returns true.
   */
  absl::StatusOr<state_machine::MultiQueuePromiseResult> handlePromise(
      const PromiseRequest& request,
      const std::function<bool()>& callerCancelled) override;

  /**
   * From IOperatorDataplaneHandler (sidecar design §13.5). Replaces the KV
   * name with the handle the cold path attached and sends the matching
   * data-plane operation. NOT_FOUND for a name Connect did not return.
   */
  absl::StatusOr<KvResponse> handleKv(const KvRequest& request) override;

 private:
  absl::Status _initializeComponents();
  absl::Status _startGrpcServer();
  absl::Status _bindRegularPortHandles();
  // Sidecar design §13.5: attaches the node to every KV store Connect
  // returned and keeps each handle by name. Any failure fails the cold path.
  absl::Status _attachKvStores();
  void _startConsumerThreads();
  void _startGatherThreads();
  void _startHeartbeatThread();
  void _runConsumerLoop(std::string consumerHandle);
  // Waits for the consumer's buffer to go idle. If the delivery it held was
  // discarded, also sleeps the error backoff so a poison message is not
  // dequeued again in a hot loop. Ingress consumers only; gather ports have no
  // delivery buffer.
  void _waitAfterDiscard(
      const std::string& consumerHandle,
      DeliveryBuffer* deliveryBuffer,
      int64_t errorBackoffMillis);
  void _runGatherLoop(std::string consumerHandle, std::string portName);
  // Sidecar design §8.4: while the operator is away, nacks what the pump put
  // in the consumer's buffer since its last Ack stream closed, then waits
  // until an Ack stream opens or the sidecar stops. Returns false when
  // stopping.
  bool _releaseAndWaitWhileOperatorAway(
      const std::string& consumerHandle,
      DeliveryBuffer* deliveryBuffer);
  // Waits until the operator is not away or the sidecar stops. Returns false
  // when stopping.
  bool _waitWhileOperatorAway();
  bool _isOperatorAway() const;
  // The gatherer consumer's gathers received and not yet acked or nacked by
  // the operator: queued for it or handed to it (GatherPump's release rule).
  size_t _heldGatherCount(const std::string& consumerHandle) const;
  // Records that the operator acked or nacked (or the sidecar discarded) a
  // gather handed to it. No-op for other consumers' deliveries.
  void _completeHandedOutGather(
      const std::string& consumerHandle,
      const std::string& messageId);
  // Reads the pump loops' clock: options_.pumpClock, else steady_clock.
  std::chrono::steady_clock::time_point _pumpNow() const;
  // Waits out one poll decision: options_.pumpWait, else a sleep for a
  // non-zero delay.
  void _pumpWait(const PumpBackoffDecision& decision) const;
  PumpBackoffPolicy _pumpBackoffPolicy() const;
  // Releases every dequeue and gather long poll in flight and refuses new
  // ones: cancels the delivery session's polls, keeping its stream for
  // nackAll, and closes the gather session's stream so the substrate drops its
  // waiters. Shutdown repeats it while pumps run.
  void _releaseParkedLongPolls();
  absl::StatusOr<DeliverRequest> _toGatherDeliverRequest(
      const std::string& portName,
      const substrate::OpNetSubstrateGatherDelivery& gatherDelivery);
  void _runHeartbeatLoop();
  HeartbeatOperatorStatus _buildHeartbeatOperatorStatus(
      const ResponsivenessSnapshot& responsiveness) const;
  void _refreshHasWork();
  DeliveryBuffer* _deliveryBufferForConsumer(
      absl::string_view consumerHandle) const;
  DeliveryPump* _deliveryPumpForConsumer(
      absl::string_view consumerHandle) const;
  AckRouter* _ackRouterForConsumer(absl::string_view consumerHandle) const;
  // Nacks a popped delivery the operator never received, then marks it
  // completed so the consumer's buffer goes idle and the pump dequeues again.
  void _discardPoppedDelivery(
      const std::string& consumerHandle,
      const std::string& messageId,
      absl::string_view reason);
  // Sidecar design §13.2: turns a popped call delivery into a service
  // delivery after the callee root preflight, and records its callee root and
  // epoch for the service result. A delivery whose root is terminal,
  // cancelled or gone, or whose epoch is stale, is returned marked obsolete,
  // for the operator to ack: the sidecar never acks on its own. nullopt when
  // it was nacked (undecodable, or the preflight read failed) without
  // reaching the operator.
  std::optional<DeliverRequest> _toServiceDelivery(
      const std::string& portName,
      const BufferedDelivery& buffered);
  // Sidecar design §13.2: records the operator's service result on the callee
  // root (FulfillPromise or FailPromise with the delivery's epoch, on the
  // SERVICE port's consumer), then acks; nacks when there is no result or it
  // was not recorded.
  absl::Status _forwardServiceAck(
      const AckRequest& request,
      const std::string& consumerHandle,
      AckRouter* ackRouter);
  // Runs one Promise operation on the delivery session; an exception becomes
  // INTERNAL.
  absl::StatusOr<state_machine::MultiQueuePromiseResult> _runPromiseOperation(
      const substrate::OpNetSubstrateDataPlaneRequest& operation,
      absl::string_view what);
  // A failure a redelivery may get past (transport, leader change).
  static bool _isRetryablePromiseFailure(const absl::Status& status);
  // A refusal the substrate repeats for the same answer (sidecar design §13.2).
  static bool _isDeterministicPromiseRefusal(const absl::Status& status);
  static std::string _serviceDeliveryKey(
      absl::string_view consumerHandle,
      absl::string_view messageId);
  std::vector<std::string> _dispatchOrderSnapshot() const;
  void _recordScatterPublishAttempt(bool success);
  void _recordGatherDeliveryTelemetry(
      uint64_t groupedPayloadBytes,
      uint64_t groupedSubportCardinality);
  void _recordGatherAckTelemetry(bool isAck);
  static void _updateMaxAtomic(
      std::atomic<uint64_t>& maxCounter,
      uint64_t candidate);

  static absl::Status _validateOptions(const SidecarRuntimeOptions& options);

  void _recordShutdownPhase(absl::string_view phaseName);
  void _joinWorkerThreads();
  absl::Status _shutdownStopServingOperatorRpcs();
  void _shutdownStopDeliveryPumps();
  void _shutdownNackAllConsumers();
  void _shutdownDrainInFlightRequests();
  absl::Status _shutdownTeardownSessionsAndClients();
  void _shutdownRemoveOperatorSocket();
  void _shutdownFlushLogging();
  void _refreshReadinessFromUpstream();

  SidecarConfig config_;
  SidecarRuntimeOptions options_;

  mutable std::mutex mutex_;
  bool started_ = false;
  std::atomic<bool> stopRequested_{false};
  std::condition_variable stopCondition_;
  // Sidecar design §8.4: the operator's open Ack streams, and whether it is
  // away (one was open and none is now). Guarded by operatorPresenceMutex_;
  // operatorPresenceCondition_ wakes the loops parked while it is away.
  mutable std::mutex operatorPresenceMutex_;
  std::condition_variable operatorPresenceCondition_;
  int32_t openOperatorAckStreams_ = 0;
  bool operatorAway_ = false;
  int32_t loopsParkedWhileAway_ = 0;
  // Resets running, counting one handleAckStreamClosed() announced and the
  // caller has not started yet; a new Ack stream waits for them.
  int32_t ackStreamResetsRunning_ = 0;
  int32_t announcedAckStreamResets_ = 0;
  std::atomic<uint64_t> gatherReconnectReleaseCount_{0};
  std::atomic<uint64_t> gatherReconnectReleaseDeferredCount_{0};
  int32_t streamsWaitingForReset_ = 0;
  std::string resolvedBindTarget_;

  std::unique_ptr<OpNetNodeControlClient> nodeControlClient_;
  std::unique_ptr<OpNetSubstrateDataPlaneSession> dataPlaneSession_;
  // Dedicated gather polling session to avoid scatter/egress head-of-line blocking.
  std::unique_ptr<OpNetSubstrateDataPlaneSession> gatherDataPlaneSession_;
  // Shared dataplane queue path used when enablePortParallelism=false.
  std::unique_ptr<DeliveryBuffer> deliveryBuffer_;
  std::unique_ptr<DeliveryPump> deliveryPump_;
  std::unique_ptr<AckRouter> ackRouter_;
  // Per-consumer dataplane queue paths used when enablePortParallelism=true.
  absl::flat_hash_map<std::string, std::unique_ptr<DeliveryBuffer>>
      perConsumerDeliveryBuffers_;
  absl::flat_hash_map<std::string, std::unique_ptr<DeliveryPump>>
      perConsumerDeliveryPumps_;
  absl::flat_hash_map<std::string, std::unique_ptr<AckRouter>>
      perConsumerAckRouters_;
  // Fast lookup maps that point to shared or per-consumer objects.
  absl::flat_hash_map<std::string, DeliveryBuffer*> deliveryBufferByConsumer_;
  absl::flat_hash_map<std::string, DeliveryPump*> deliveryPumpByConsumer_;
  absl::flat_hash_map<std::string, AckRouter*> ackRouterByConsumer_;
  absl::flat_hash_map<std::string, std::string> gathererConsumerHandleToPort_;
  std::vector<std::string> gathererConsumerHandles_;
  mutable std::mutex gatherDeliveryMutex_;
  // A gather received for the operator and not yet handed to it.
  struct PendingGather {
    std::string consumerHandle;
    DeliverRequest delivery;
  };
  std::deque<PendingGather> pendingGatherDeliveries_;
  // Gathers handed to the operator and not yet acked or nacked, by consumer
  // and message id (with a count per id). Guarded by gatherDeliveryMutex_.
  absl::flat_hash_map<std::string, absl::flat_hash_map<std::string, size_t>>
      handedOutGathersByConsumer_;
  std::unique_ptr<PortBindingRegistry> portBindingRegistry_;
  std::unique_ptr<BridgeProducerHandleCache> bridgeProducerHandleCache_;
  std::unique_ptr<ResponsivenessTracker> responsivenessTracker_;
  std::unique_ptr<IHeartbeatTransport> heartbeatTransport_;
  std::unique_ptr<HeartbeatReporter> heartbeatReporter_;
  std::unique_ptr<OperatorSidecarGrpcService> operatorGrpcService_;
  std::unique_ptr<SidecarHealthService> healthService_;
  std::unique_ptr<::grpc::Server> grpcServer_;
  // Operator-facing unix socket path this runtime created and therefore owns.
  std::string ownedOperatorSocketPath_;
  mutable std::mutex shutdownPhaseMutex_;
  std::vector<std::string> shutdownPhaseLog_;
  // Number of pump/gather loop threads currently inside their dequeue loop.
  std::atomic<int32_t> activePumpLoopCount_{0};
  // True once shutdown observed every pump loop leave its dequeue loop, which
  // is the precondition for a race-free teardown nackAll.
  bool pumpLoopsStoppedOnShutdown_ = false;

  std::thread heartbeatThread_;
  std::vector<std::thread> consumerThreads_;
  std::vector<std::thread> gatherThreads_;

  absl::flat_hash_map<std::string, std::string> consumerHandleToPort_;
  // Consumers whose last popped delivery was discarded. Their consumer loop
  // waits its error backoff before the next dequeue. Ingress consumers only;
  // gather ports have no delivery buffer. Guarded by mutex_.
  absl::flat_hash_set<std::string> consumersWithDiscard_;
  std::vector<std::string> consumerHandles_;
  size_t nextDispatchConsumerIndex_ = 0;

  // Sidecar design §13.5: the KV stores the node declares, as Connect
  // returned them, and the handle of each once attached. Handles are bearer
  // capabilities: never logged, never given to the operator. Guarded by
  // kvMutex_.
  std::vector<std::string> kvStoreNames_;
  mutable std::mutex kvMutex_;
  absl::flat_hash_map<std::string, std::string> kvHandlesByName_;

  // A service delivery handed to the operator: its callee root and epoch,
  // for the service result (sidecar design §13.2).
  struct PendingServiceDelivery {
    std::string calleeRootId;
    uint32_t epoch = 0;
  };
  mutable std::mutex serviceDeliveryMutex_;
  // The live copy of each call delivery handed to the operator, keyed by
  // _serviceDeliveryKey(consumer handle, message id). Guarded by
  // serviceDeliveryMutex_.
  absl::flat_hash_map<std::string, PendingServiceDelivery>
      pendingServiceDeliveries_;
  // How many copies of each call delivery were handed to the operator as
  // obsolete (sidecar design §13.2) and not yet acked, by the same key. Kept
  // apart from the live record: a stale copy and the live copy of one message
  // id can both be in flight on one consumer (§13.1), and the stale copy's ack
  // must not complete the live one. Guarded by serviceDeliveryMutex_.
  absl::flat_hash_map<std::string, uint32_t> obsoleteServiceDeliveryCounts_;

  std::atomic<uint64_t> scatterPublishAttemptCount_{0};
  std::atomic<uint64_t> scatterPublishSuccessCount_{0};
  std::atomic<uint64_t> scatterPublishFailureCount_{0};
  std::atomic<uint64_t> gatherDeliveryReceiveCount_{0};
  std::atomic<uint64_t> gatherAckCount_{0};
  std::atomic<uint64_t> gatherNackCount_{0};
  std::atomic<uint64_t> groupedPayloadBytesTotal_{0};
  std::atomic<uint64_t> groupedPayloadBytesMax_{0};
  std::atomic<uint64_t> groupedSubportCardinalityTotal_{0};
  std::atomic<uint64_t> groupedSubportCardinalityMax_{0};
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
