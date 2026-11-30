// The Promise tick's replay-speed indexes (Promise state design §4, §8, §10,
// §13): reclaim candidates and the root-deadline and ready-deadline owner
// sets, against the old full scan kept as a test oracle
// (`promiseMaintenanceTickByFullScanForTest`). Every replica here is a real
// DeterministicMultiQueue with real arenas and queues; nothing is stubbed.

#include <algorithm>
#include <cstdint>
#include <iterator>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

using ConnectionType = DeterministicMultiQueue::ConnectionType;

constexpr absl::string_view kConnectionIdKey =
    "0123456789abcdef0123456789abcdef";
constexpr int64_t kStartUnixMicros = 1'000'000;
constexpr int64_t kMicrosPerMilli = 1000;
constexpr int kJobCount = 2;
constexpr int kSeedCount = 24;
constexpr int kStepsPerSeed = 400;
// Where the restore test snapshots the indexed replica.
constexpr int kRestoreStep = 150;
// Steps the populated restore target runs its own history first.
constexpr int kPopulatingSteps = 80;
// Small, so the reclaimed-root tombstones rotate within a history.
constexpr int32_t kReclaimedRootCapacity = 4;
constexpr int64_t kAckWindowMillis = 2;
// Budgets of the ticks; 0 is no limit. Mostly small, so the budget stops a
// walk mid-arena and the next tick wraps.
constexpr uint32_t kTickBudgets[] = {0, 1, 1, 2, 2, 3, 3, 5};

/** A UUID whose first group is `group` and whose last is `index`. */
std::string uuid(const uint32_t group, const uint64_t index) {
  return absl::StrFormat("%08x-0000-4000-8000-%012x", group, index);
}

std::string jobId(const int job) {
  return uuid(0x10000000, static_cast<uint64_t>(job));
}

/**
 * The two namespaces of a job. Namespace 0 sorts before namespace 1, so the
 * forward call link (0 calls 1) has its caller first in key order and the
 * back link (1 calls 0) has its callee first.
 */
PromiseNamespaceKey namespaceKey(const int job, const int ns) {
  return PromiseNamespaceKey{
      .jobId = jobId(job),
      .namespaceId = uuid(0x62000000, static_cast<uint64_t>((job * 2) + ns)),
  };
}

std::string nodeId(const int job, const int ns) {
  return uuid(0x33000000, static_cast<uint64_t>((job * 2) + ns));
}

/** The namespace's task consumer; also the connection of its commands. */
std::string taskConnectionId(const int job, const int ns) {
  return uuid(0x56000000, static_cast<uint64_t>((job * 10) + ns));
}

/** The caller's producer binding on the callee's call queue. */
std::string callProducerConnectionId(const int job, const int callerNs) {
  return uuid(0x57000000, static_cast<uint64_t>((job * 10) + callerNs));
}

/** The callee's consumer binding on its call queue. */
std::string serviceConnectionId(const int job, const int calleeNs) {
  return uuid(0x58000000, static_cast<uint64_t>((job * 10) + calleeNs));
}

std::string servicePort(const int calleeNs) {
  return calleeNs == 1 ? "svc" : "back";
}

std::string callQueueId(const int job, const int calleeNs) {
  return PromiseArena::callQueueIdFor(
      namespaceKey(job, calleeNs), servicePort(calleeNs));
}

// The self call link of namespace 0 (callee and caller the same namespace),
// its call queue, and namespace 0's producer and consumer bindings on it.
constexpr char kSelfServicePort[] = "self";

std::string selfCallQueueId(const int job) {
  return PromiseArena::callQueueIdFor(namespaceKey(job, 0), kSelfServicePort);
}

std::string selfCallProducerConnectionId(const int job) {
  return uuid(0x59000000, static_cast<uint64_t>(job));
}

std::string selfServiceConnectionId(const int job) {
  return uuid(0x5a000000, static_cast<uint64_t>(job));
}

void expectOk(const absl::Status& status, const absl::string_view what) {
  ASSERT_TRUE(status.ok()) << what << ": " << status;
}

/**
 * Builds a job with two namespaces, a call link each way and their
 * bindings, with the real multi-queue commands; with `selfLink`, also a call
 * link from namespace 0 to itself.
 */
void buildJob(
    DeterministicMultiQueue* multiQueue,
    const int job,
    const bool selfLink = false) {
  expectOk(multiQueue->createJobId(jobId(job), kConnectionIdKey), "job");
  for (int ns = 0; ns < 2; ++ns) {
    expectOk(multiQueue->createNodeId(nodeId(job, ns), jobId(job)), "node");
    expectOk(
        multiQueue->createPromiseNamespace(
            namespaceKey(job, ns), {nodeId(job, ns)}, kAckWindowMillis),
        "namespace");
  }
  for (int calleeNs = 0; calleeNs < 2; ++calleeNs) {
    const int callerNs = 1 - calleeNs;
    expectOk(
        multiQueue->registerCallLink(
            jobId(job),
            absl::StrCat("link-", calleeNs),
            namespaceKey(job, calleeNs).namespaceId,
            servicePort(calleeNs),
            {namespaceKey(job, callerNs).namespaceId},
            kAckWindowMillis),
        "call link");
  }
  for (int ns = 0; ns < 2; ++ns) {
    expectOk(
        multiQueue->createConnection(
            taskConnectionId(job, ns),
            nodeId(job, ns),
            jobId(job),
            PromiseArena::taskQueueIdFromKey(namespaceKey(job, ns)),
            ConnectionType::kConsumer),
        "task consumer");
    expectOk(
        multiQueue->createConnection(
            callProducerConnectionId(job, ns),
            nodeId(job, ns),
            jobId(job),
            callQueueId(job, 1 - ns),
            ConnectionType::kProducer),
        "call producer");
    expectOk(
        multiQueue->createConnection(
            serviceConnectionId(job, ns),
            nodeId(job, ns),
            jobId(job),
            callQueueId(job, ns),
            ConnectionType::kConsumer),
        "service consumer");
  }
  if (!selfLink) {
    return;
  }
  expectOk(
      multiQueue->registerCallLink(
          jobId(job),
          "link-self",
          namespaceKey(job, 0).namespaceId,
          kSelfServicePort,
          {namespaceKey(job, 0).namespaceId},
          kAckWindowMillis),
      "self call link");
  expectOk(
      multiQueue->createConnection(
          selfCallProducerConnectionId(job),
          nodeId(job, 0),
          jobId(job),
          selfCallQueueId(job),
          ConnectionType::kProducer),
      "self call producer");
  expectOk(
      multiQueue->createConnection(
          selfServiceConnectionId(job),
          nodeId(job, 0),
          jobId(job),
          selfCallQueueId(job),
          ConnectionType::kConsumer),
      "self service consumer");
}

std::string serializeDeterministic(const MultiQueueSnapshotState& snapshot) {
  std::string bytes;
  google::protobuf::io::StringOutputStream outputStream(&bytes);
  google::protobuf::io::CodedOutputStream codedStream(&outputStream);
  codedStream.SetSerializationDeterministic(true);
  EXPECT_TRUE(snapshot.SerializeToCodedStream(&codedStream));
  codedStream.Trim();
  return bytes;
}

MultiQueueSnapshotState snapshotOf(const DeterministicMultiQueue& multiQueue) {
  const absl::StatusOr<MultiQueueSnapshotState> snapshot =
      folly::coro::blockingWait(multiQueue.co_buildSnapshotState());
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  return snapshot.ok() ? *snapshot : MultiQueueSnapshotState{};
}

std::string describe(const absl::Status& status) {
  return absl::StrCat(
      absl::StatusCodeToString(status.code()), ":", status.message());
}

std::string describe(const absl::StatusOr<PromiseResultData>& result) {
  if (!result.ok()) {
    return describe(result.status());
  }
  return absl::StrFormat(
      "OK:root=%s replayed=%d obsolete=%d accepted=%d epoch=%d cancelled=%d "
      "ready=%d reclaimed=%d",
      result->rootId,
      result->replayed,
      result->obsolete,
      result->accepted,
      result->deliveryEpoch,
      result->cancelled,
      result->ready,
      result->reclaimedRootCount);
}

std::string describe(const absl::StatusOr<DeterministicQueue::Message>& result) {
  if (!result.ok()) {
    return describe(result.status());
  }
  return absl::StrFormat(
      "OK:message=%s attempt=%d", result->messageId, result->attemptCount);
}

std::string describe(const absl::StatusOr<uint64_t>& result) {
  if (!result.ok()) {
    return describe(result.status());
  }
  return absl::StrCat("OK:", *result);
}

/** Sets the reclaimed-root tombstone capacity for one test. */
class ScopedReclaimedRootCapacity final {
 public:
  explicit ScopedReclaimedRootCapacity(const int32_t capacity)
      : previous_(FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity) {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = capacity;
  }
  ~ScopedReclaimedRootCapacity() {
    FLAGS_braft_opnet_state_machine_promise_reclaimed_root_capacity = previous_;
  }
  ScopedReclaimedRootCapacity(const ScopedReclaimedRootCapacity&) = delete;
  ScopedReclaimedRootCapacity& operator=(const ScopedReclaimedRootCapacity&) =
      delete;

 private:
  int32_t previous_;
};

/** Which cursor and index cases the histories reached. */
struct Coverage {
  uint64_t ticks = 0;
  uint64_t unlimitedTicks = 0;
  uint64_t budgetStoppedWalks = 0;
  uint64_t wrappedWalks = 0;
  uint64_t pairOvershootWalks = 0;
  uint64_t firstRangeEndedOnBudgetWalks = 0;
  uint64_t deadlineReclaims = 0;
  uint64_t sweptTaskMessages = 0;
  uint64_t sweptCallMessages = 0;
  // A CALL root that was no candidate before a tick, whose SERVICE root
  // was, and that the tick reclaimed: only the SERVICE→CALL step reaches it.
  uint64_t propagatedCallReclaims = 0;
  uint64_t reclaimedRoots = 0;
  uint64_t restoresIntoFresh = 0;
  uint64_t restoresIntoPopulated = 0;
  // Roots the restored fresh replica's rebuilt candidates held at restore
  // (reclaimable then), roots that replica reclaimed after the restore, and
  // CALL roots among them (each with its SERVICE root).
  uint64_t restoreReclaimableRoots = 0;
  uint64_t restoredReplicaReclaims = 0;
  uint64_t restoredReplicaCallReclaims = 0;
  // Cascade job deletes while the job had a deadline-indexed root and a
  // ready call delivery, and re-creates of a deleted job with the same ids.
  uint64_t jobDeletesWithOwners = 0;
  uint64_t jobRecreates = 0;
  // CALL roots of a self call (caller and callee namespace the same)
  // reclaimed with their SERVICE root.
  uint64_t selfCallPairReclaims = 0;

  void add(const Coverage& other) {
    ticks += other.ticks;
    unlimitedTicks += other.unlimitedTicks;
    budgetStoppedWalks += other.budgetStoppedWalks;
    wrappedWalks += other.wrappedWalks;
    pairOvershootWalks += other.pairOvershootWalks;
    firstRangeEndedOnBudgetWalks += other.firstRangeEndedOnBudgetWalks;
    deadlineReclaims += other.deadlineReclaims;
    sweptTaskMessages += other.sweptTaskMessages;
    sweptCallMessages += other.sweptCallMessages;
    propagatedCallReclaims += other.propagatedCallReclaims;
    reclaimedRoots += other.reclaimedRoots;
    restoresIntoFresh += other.restoresIntoFresh;
    restoresIntoPopulated += other.restoresIntoPopulated;
    restoreReclaimableRoots += other.restoreReclaimableRoots;
    restoredReplicaReclaims += other.restoredReplicaReclaims;
    restoredReplicaCallReclaims += other.restoredReplicaCallReclaims;
    jobDeletesWithOwners += other.jobDeletesWithOwners;
    jobRecreates += other.jobRecreates;
    selfCallPairReclaims += other.selfCallPairReclaims;
  }

  std::string toString() const {
    return absl::StrFormat(
        "ticks=%d unlimited_ticks=%d budget_stopped_walks=%d wrapped_walks=%d "
        "pair_overshoot_walks=%d first_range_ended_on_budget_walks=%d "
        "deadline_reclaims=%d swept_task_messages=%d swept_call_messages=%d "
        "propagated_call_reclaims=%d reclaimed_roots=%d "
        "restores_into_fresh=%d restores_into_populated=%d "
        "restore_reclaimable_roots=%d restored_replica_reclaims=%d "
        "restored_replica_call_reclaims=%d job_deletes_with_owners=%d "
        "job_recreates=%d self_call_pair_reclaims=%d",
        ticks,
        unlimitedTicks,
        budgetStoppedWalks,
        wrappedWalks,
        pairOvershootWalks,
        firstRangeEndedOnBudgetWalks,
        deadlineReclaims,
        sweptTaskMessages,
        sweptCallMessages,
        propagatedCallReclaims,
        reclaimedRoots,
        restoresIntoFresh,
        restoresIntoPopulated,
        restoreReclaimableRoots,
        restoredReplicaReclaims,
        restoredReplicaCallReclaims,
        jobDeletesWithOwners,
        jobRecreates,
        selfCallPairReclaims);
  }
};

/**
 * One seeded history applied to every replica: replica 0 ticks with the
 * indexed `promiseMaintenanceTick`, replica 1 with the oracle; replicas
 * added by a restore tick with the indexed tick too. After every step all
 * replicas' results and snapshot bytes are compared with the oracle's and
 * every replica's index checks run.
 */
class History final {
 public:
  explicit History(const uint32_t seed)
      : seed_(seed), random_(seed), selfLink_(seed % 2 == 0) {
    for (int replica = 0; replica < 2; ++replica) {
      replicas_.push_back(Replica{
          .multiQueue = std::make_unique<DeterministicMultiQueue>(),
          .oracle = replica == 1,
          .name = replica == 1 ? "oracle" : "indexed",
      });
      for (int job = 0; job < kJobCount; ++job) {
        buildJob(replicas_.back().multiQueue.get(), job, selfLink_);
      }
    }
  }

  /** Runs `steps` steps; with `restoreAt`, restores two replicas there. */
  void run(const int steps, const std::optional<int> restoreAt) {
    for (step_ = 0; step_ < steps; ++step_) {
      if (restoreAt.has_value() && step_ == *restoreAt) {
        _restoreReplicas();
      } else {
        _applyRandomStep();
      }
      _checkReplicas();
      if (::testing::Test::HasFatalFailure() || failed_) {
        return;
      }
    }
  }

  const Coverage& coverage() const { return coverage_; }
  bool failed() const { return failed_; }

 private:
  struct Replica {
    std::unique_ptr<DeterministicMultiQueue> multiQueue;
    bool oracle = false;
    std::string name;
  };

  /** A delivery handed out by a dequeue, waiting for its ack or nack. */
  struct HandedOut {
    std::string connectionId;
    std::string messageId;
  };

  DeterministicMultiQueue& _indexed() { return *replicas_[0].multiQueue; }

  int _pick(const int count) {
    return std::uniform_int_distribution<int>(0, count - 1)(random_);
  }

  std::optional<int64_t> _maybeDeadline() {
    if (_pick(3) == 0) {
      return std::nullopt;
    }
    return now_ + (static_cast<int64_t>(_pick(5)) * kMicrosPerMilli);
  }

  /** A random root of a namespace, read from the indexed replica. */
  std::optional<std::pair<PackedUuid, PromiseRoot>> _randomRoot(
      const int job,
      const int ns) {
    const PromiseArena* const arena =
        _indexed().findPromiseArena(namespaceKey(job, ns));
    if (arena == nullptr || arena->rootsById().empty()) {
      return std::nullopt;
    }
    auto rootIt = arena->rootsById().begin();
    std::advance(rootIt, _pick(static_cast<int>(arena->rootsById().size())));
    return std::make_pair(rootIt->first, rootIt->second);
  }

  /** Applies `apply` to every replica and checks their results agree. */
  template <typename Apply>
  void _applyEverywhere(const std::string& what, const Apply& apply) {
    std::vector<std::string> results;
    for (Replica& replica : replicas_) {
      results.push_back(apply(replica));
    }
    for (size_t replica = 0; replica < results.size(); ++replica) {
      if (results[replica] != results[1]) {
        ADD_FAILURE() << "seed=" << seed_ << " step=" << step_ << " op="
                      << what << ": replica " << replicas_[replica].name
                      << " answered " << results[replica] << ", oracle "
                      << results[1];
        failed_ = true;
      }
    }
  }

  void _applyRandomStep() {
    const int job = _pick(kJobCount);
    if (deleted_[job] && _pick(8) == 0) {
      _recreateJob(job);
      return;
    }
    const int ns = _pick(2);
    const int op = _pick(100);
    if (op < 14) {
      _createPromise(job, ns);
    } else if (op < 24) {
      _createCall(job, ns);
    } else if (op < 32) {
      _dequeue(job, ns, false);
    } else if (op < 38) {
      _dequeue(job, ns, true);
    } else if (op < 48) {
      _ackOrNack(true);
    } else if (op < 51) {
      _ackOrNack(false);
    } else if (op < 59) {
      _complete(job, ns);
    } else if (op < 62) {
      _cancel(job, ns);
    } else if (op < 72) {
      _retire(job, ns);
    } else if (op < 75) {
      _abortCall(job, ns);
    } else if (op < 79) {
      _nackExpired();
    } else if (op < 86) {
      now_ += static_cast<int64_t>(_pick(4)) * kMicrosPerMilli;
    } else if (op < 99) {
      _tick();
    } else {
      _deleteJob(job);
    }
  }

  /**
   * DeleteJobId with cascade: the job's arenas and queues leave the owner
   * sets before their map entries go.
   */
  void _deleteJob(const int job) {
    if (deleted_[job]) {
      return;
    }
    bool deadlineIndexed = false;
    for (int ns = 0; ns < 2; ++ns) {
      const PromiseArena* const arena =
          _indexed().findPromiseArena(namespaceKey(job, ns));
      deadlineIndexed = deadlineIndexed ||
          (arena != nullptr && !arena->promiseRootIdsByDeadline().empty());
    }
    bool readyCallDelivery = false;
    for (const auto& delivery : _indexed().buildCallWaitView().callDeliveries) {
      readyCallDelivery = readyCallDelivery ||
          (delivery.jobId == jobId(job) && !delivery.pendingConnectionId.has_value());
    }
    _applyEverywhere("deleteJob", [&](Replica& replica) {
      return describe(folly::coro::blockingWait(
          replica.multiQueue->co_deleteJobId(jobId(job), true)));
    });
    deleted_[job] = true;
    coverage_.jobDeletesWithOwners += deadlineIndexed && readyCallDelivery ? 1 : 0;
  }

  /** Builds a deleted job again under the same ids on every replica. */
  void _recreateJob(const int job) {
    for (Replica& replica : replicas_) {
      buildJob(replica.multiQueue.get(), job, selfLink_);
    }
    deleted_[job] = false;
    ++coverage_.jobRecreates;
  }

  void _createPromise(const int job, const int ns) {
    // Mostly a fresh activation; sometimes the callee activation of a
    // SERVICE root, so the cancel cascade reaches what a call created.
    std::string activationId = uuid(0x70000000, nextActivation_++);
    const std::optional<std::pair<PackedUuid, PromiseRoot>> root =
        _randomRoot(job, ns);
    if (root.has_value() && root->second.kind == PromiseRootKind::kService &&
        _pick(2) == 0) {
      activationId =
          PromiseArena::callDeliveryMessageId(root->first.toString());
    }
    const uint32_t ordinal = static_cast<uint32_t>(_pick(3));
    const std::string taskSpec = _pick(2) == 0 ? "" : "task";
    const std::optional<int64_t> deadline = _maybeDeadline();
    _applyEverywhere("createPromise", [&](Replica& replica) {
      return describe(replica.multiQueue->createPromise(
          taskConnectionId(job, ns),
          activationId,
          ordinal,
          taskSpec,
          deadline,
          now_,
          PromiseLimits{}));
    });
  }

  void _createCall(const int job, const int callerNs) {
    const std::string activationId = uuid(0x71000000, nextActivation_++);
    const std::optional<int64_t> deadline = _maybeDeadline();
    const std::string connectionId = selfLink_ && callerNs == 0 && _pick(2) == 0
        ? selfCallProducerConnectionId(job)
        : callProducerConnectionId(job, callerNs);
    _applyEverywhere("createCall", [&](Replica& replica) {
      return describe(replica.multiQueue->createCall(
          connectionId,
          activationId,
          0,
          "request",
          deadline,
          now_,
          PromiseLimits{}));
    });
  }

  void _dequeue(const int job, const int ns, const bool callQueue) {
    std::string connectionId =
        callQueue ? serviceConnectionId(job, ns) : taskConnectionId(job, ns);
    if (callQueue && selfLink_ && ns == 0 && _pick(2) == 0) {
      connectionId = selfServiceConnectionId(job);
    }
    const int32_t maxAttempts = _pick(3) == 0 ? 2 : 0;
    std::optional<std::string> messageId;
    _applyEverywhere("dequeue", [&](Replica& replica) {
      const absl::StatusOr<DeterministicQueue::Message> message =
          replica.multiQueue->dequeue(connectionId, now_, maxAttempts);
      if (message.ok()) {
        messageId = message->messageId;
      }
      return describe(message);
    });
    if (messageId.has_value()) {
      handedOut_.push_back(
          HandedOut{.connectionId = connectionId, .messageId = *messageId});
    }
  }

  void _ackOrNack(const bool ack) {
    if (handedOut_.empty()) {
      return;
    }
    const int index = _pick(static_cast<int>(handedOut_.size()));
    const HandedOut delivery = handedOut_[index];
    handedOut_.erase(handedOut_.begin() + index);
    _applyEverywhere(ack ? "ack" : "nack", [&](Replica& replica) {
      return describe(
          ack ? replica.multiQueue->ack(delivery.connectionId, delivery.messageId)
              : replica.multiQueue->nack(
                    delivery.connectionId, delivery.messageId));
    });
  }

  void _complete(const int job, const int ns) {
    const std::optional<std::pair<PackedUuid, PromiseRoot>> root =
        _randomRoot(job, ns);
    if (!root.has_value()) {
      return;
    }
    const bool service = root->second.kind == PromiseRootKind::kService;
    // A SERVICE root completes through the consumer of its own call queue:
    // the self link's for a self call.
    const bool selfCall = service && root->second.linkedRoot.has_value() &&
        root->second.linkedRoot->namespaceId == namespaceKey(job, ns).namespaceId;
    const std::string connectionId = selfCall
        ? selfServiceConnectionId(job)
        : (service ? serviceConnectionId(job, ns) : taskConnectionId(job, ns));
    const uint32_t epoch = root->second.node.deliveryEpoch;
    const bool failure = _pick(3) == 0;
    MultiQueuePromiseOutcome outcome;
    if (failure) {
      outcome.set_error_kind(MultiQueuePromiseErrorKind::APPLICATION);
    } else {
      outcome.set_inline_bytes("value");
    }
    _applyEverywhere("complete", [&](Replica& replica) {
      return describe(
          failure ? replica.multiQueue->failPromise(
                        connectionId,
                        root->first.toString(),
                        0,
                        epoch,
                        outcome,
                        PromiseLimits{})
                  : replica.multiQueue->fulfillPromise(
                        connectionId,
                        root->first.toString(),
                        0,
                        epoch,
                        outcome,
                        PromiseLimits{}));
    });
  }

  void _cancel(const int job, const int ns) {
    const std::optional<std::pair<PackedUuid, PromiseRoot>> root =
        _randomRoot(job, ns);
    if (!root.has_value()) {
      return;
    }
    _applyEverywhere("cancel", [&](Replica& replica) {
      return describe(replica.multiQueue->cancelFuture(
          taskConnectionId(job, ns), root->first.toString(), "test"));
    });
  }

  void _retire(const int job, const int ns) {
    const std::optional<std::pair<PackedUuid, PromiseRoot>> root =
        _randomRoot(job, ns);
    if (!root.has_value()) {
      return;
    }
    _applyEverywhere("retire", [&](Replica& replica) {
      return describe(replica.multiQueue->retireFuture(
          taskConnectionId(job, ns), root->first.toString()));
    });
  }

  void _abortCall(const int job, const int ns) {
    const std::optional<std::pair<PackedUuid, PromiseRoot>> root =
        _randomRoot(job, ns);
    if (!root.has_value() || root->second.kind != PromiseRootKind::kService) {
      return;
    }
    _applyEverywhere("abortCall", [&](Replica& replica) {
      return describe(replica.multiQueue->abortCall(
          jobId(job),
          namespaceKey(job, ns).namespaceId,
          root->first.toString(),
          MultiQueuePromiseErrorKind::DEADLOCK));
    });
  }

  void _nackExpired() {
    _applyEverywhere("nackExpired", [&](Replica& replica) {
      return describe(
          folly::coro::blockingWait(replica.multiQueue->co_nackExpired(now_)));
    });
  }

  /** CALL roots the SERVICE→CALL step alone makes candidates this tick. */
  std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> _callRootsAwaitingPropagation() {
    std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> callRoots;
    for (int job = 0; job < kJobCount; ++job) {
      for (int ns = 0; ns < 2; ++ns) {
        const PromiseArena* const arena =
            _indexed().findPromiseArena(namespaceKey(job, ns));
        if (arena == nullptr) {
          continue;
        }
        for (const auto& [rootId, root] : arena->rootsById()) {
          if (root.kind != PromiseRootKind::kCall ||
              arena->reclaimCandidates().contains(rootId) ||
              !root.linkedRoot.has_value()) {
            continue;
          }
          const PromiseArena* const calleeArena =
              _indexed().findPromiseArena(PromiseNamespaceKey{
                  .jobId = jobId(job),
                  .namespaceId = root.linkedRoot->namespaceId,
              });
          if (calleeArena != nullptr &&
              calleeArena->serviceReclaimCandidates().contains(
                  root.linkedRoot->rootId)) {
            callRoots.emplace_back(namespaceKey(job, ns), rootId);
          }
        }
      }
    }
    return callRoots;
  }

  void _tick() {
    const uint32_t budget = kTickBudgets[_pick(std::size(kTickBudgets))];
    const PromiseLimits limits{.maintenanceBudgetPerTick = budget};
    const std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> awaiting =
        _callRootsAwaitingPropagation();
    const std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> selfCalls =
        _callRoots(_indexed(), true);
    DeterministicMultiQueue* const restored = _restoredFresh();
    const std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> restoredCalls =
        restored != nullptr
        ? _callRoots(*restored, false)
        : std::vector<std::pair<PromiseNamespaceKey, PackedUuid>>{};
    uint64_t reclaimed = 0;
    _applyEverywhere("tick", [&](Replica& replica) {
      const absl::StatusOr<PromiseResultData> result =
          replica.oracle
              ? replica.multiQueue->promiseMaintenanceTickByFullScanForTest(
                    limits, now_)
              : replica.multiQueue->promiseMaintenanceTick(limits, now_);
      if (result.ok() && replica.oracle) {
        reclaimed = result->reclaimedRootCount;
      }
      if (result.ok() && replica.multiQueue.get() == restored) {
        coverage_.restoredReplicaReclaims += result->reclaimedRootCount;
      }
      return describe(result);
    });
    coverage_.selfCallPairReclaims += _countGone(_indexed(), selfCalls);
    if (restored != nullptr) {
      coverage_.restoredReplicaCallReclaims +=
          _countGone(*restored, restoredCalls);
    }
    coverage_.reclaimedRoots += reclaimed;
    const DeterministicMultiQueue::PromiseTickStats& stats =
        _indexed().lastPromiseTickStatsForTest();
    ++coverage_.ticks;
    coverage_.unlimitedTicks += budget == 0 ? 1 : 0;
    coverage_.budgetStoppedWalks += stats.budgetStoppedWalkCount;
    coverage_.wrappedWalks += stats.wrappedWalkCount;
    coverage_.pairOvershootWalks += stats.pairOvershootWalkCount;
    coverage_.firstRangeEndedOnBudgetWalks +=
        stats.firstRangeEndedOnBudgetWalkCount;
    coverage_.deadlineReclaims += stats.expiredRootCount;
    coverage_.sweptTaskMessages += stats.sweptTaskMessageCount;
    coverage_.sweptCallMessages += stats.sweptCallMessageCount;
    coverage_.propagatedCallReclaims += _countGone(_indexed(), awaiting);
  }

  /** The CALL roots of `multiQueue`; with `selfOnly`, of self calls only. */
  std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> _callRoots(
      const DeterministicMultiQueue& multiQueue,
      const bool selfOnly) const {
    std::vector<std::pair<PromiseNamespaceKey, PackedUuid>> callRoots;
    for (int job = 0; job < kJobCount; ++job) {
      for (int ns = 0; ns < 2; ++ns) {
        const PromiseNamespaceKey key = namespaceKey(job, ns);
        const PromiseArena* const arena = multiQueue.findPromiseArena(key);
        if (arena == nullptr) {
          continue;
        }
        for (const auto& [rootId, root] : arena->rootsById()) {
          if (root.kind == PromiseRootKind::kCall &&
              (!selfOnly ||
               (root.linkedRoot.has_value() &&
                root.linkedRoot->namespaceId == key.namespaceId))) {
            callRoots.emplace_back(key, rootId);
          }
        }
      }
    }
    return callRoots;
  }

  /**
   * How many of `roots` are gone from `multiQueue`. Only a tick removes a
   * CALL root (a call is never reclaimed by deadline), so after a tick each
   * gone CALL root was reclaimed with its SERVICE root.
   */
  static uint64_t _countGone(
      const DeterministicMultiQueue& multiQueue,
      const std::vector<std::pair<PromiseNamespaceKey, PackedUuid>>& roots) {
    uint64_t gone = 0;
    for (const auto& [key, rootId] : roots) {
      const PromiseArena* const arena = multiQueue.findPromiseArena(key);
      gone += arena != nullptr && !arena->rootsById().contains(rootId) ? 1 : 0;
    }
    return gone;
  }

  /** The replica restored into a fresh multi-queue, or null before. */
  DeterministicMultiQueue* _restoredFresh() {
    for (Replica& replica : replicas_) {
      if (replica.name == "restored-fresh") {
        return replica.multiQueue.get();
      }
    }
    return nullptr;
  }

  /**
   * Restores the indexed replica's snapshot into a fresh multi-queue and
   * into one populated by another history; both then tick indexed.
   */
  void _restoreReplicas() {
    const MultiQueueSnapshotState snapshot = snapshotOf(_indexed());

    auto fresh = std::make_unique<DeterministicMultiQueue>();
    expectOk(
        folly::coro::blockingWait(fresh->co_restoreSnapshotState(snapshot)),
        "restore into fresh");
    // The rebuilt candidates are the roots reclaimable now (design §10).
    for (int job = 0; job < kJobCount; ++job) {
      for (int ns = 0; ns < 2; ++ns) {
        const PromiseArena* const arena =
            fresh->findPromiseArena(namespaceKey(job, ns));
        coverage_.restoreReclaimableRoots +=
            arena != nullptr ? arena->reclaimCandidates().size() : 0;
      }
    }

    History populating(seed_ + 7919);
    populating.run(kPopulatingSteps, std::nullopt);
    std::unique_ptr<DeterministicMultiQueue> populated =
        std::move(populating.replicas_[0].multiQueue);
    expectOk(
        folly::coro::blockingWait(populated->co_restoreSnapshotState(snapshot)),
        "restore into populated");

    replicas_.push_back(Replica{
        .multiQueue = std::move(fresh),
        .oracle = false,
        .name = "restored-fresh",
    });
    replicas_.push_back(Replica{
        .multiQueue = std::move(populated),
        .oracle = false,
        .name = "restored-populated",
    });
    ++coverage_.restoresIntoFresh;
    ++coverage_.restoresIntoPopulated;
  }

  void _checkReplicas() {
    const std::string oracleBytes =
        serializeDeterministic(snapshotOf(*replicas_[1].multiQueue));
    for (const Replica& replica : replicas_) {
      const std::string bytes =
          serializeDeterministic(snapshotOf(*replica.multiQueue));
      if (bytes != oracleBytes) {
        ADD_FAILURE() << "seed=" << seed_ << " step=" << step_ << ": replica "
                      << replica.name << " snapshot differs from the oracle's";
        failed_ = true;
      }
      const absl::Status promiseStatus =
          replica.multiQueue->checkPromiseIndexesForTest();
      if (!promiseStatus.ok()) {
        ADD_FAILURE() << "seed=" << seed_ << " step=" << step_ << ": replica "
                      << replica.name << " promise indexes: " << promiseStatus;
        failed_ = true;
      }
      const absl::Status expiryStatus =
          replica.multiQueue->checkExpiryIndexesForTest();
      if (!expiryStatus.ok()) {
        ADD_FAILURE() << "seed=" << seed_ << " step=" << step_ << ": replica "
                      << replica.name << " expiry indexes: " << expiryStatus;
        failed_ = true;
      }
    }
  }

  uint32_t seed_;
  std::mt19937 random_;
  std::vector<Replica> replicas_;
  std::vector<HandedOut> handedOut_;
  int64_t now_ = kStartUnixMicros;
  uint64_t nextActivation_ = 1;
  int step_ = 0;
  bool failed_ = false;
  // Seeds with an even number add the self call link to every job.
  bool selfLink_ = false;
  bool deleted_[kJobCount] = {};
  Coverage coverage_;
};

// (a) Promise state design §8 invariants 1-3 and §13: the indexed tick
// against the full scan over seeded histories.
TEST(PromiseReclaimDifferentialTest, test_indexedTickMatchesTheFullScan) {
  const ScopedReclaimedRootCapacity capacity(kReclaimedRootCapacity);
  Coverage total;
  for (int seed = 1; seed <= kSeedCount; ++seed) {
    History history(static_cast<uint32_t>(seed));
    history.run(kStepsPerSeed, std::nullopt);
    ASSERT_FALSE(history.failed()) << "seed=" << seed;
    total.add(history.coverage());
  }
  ABSL_LOG(INFO) << "promise reclaim differential coverage: "
                 << total.toString();
  EXPECT_GT(total.unlimitedTicks, 0) << total.toString();
  EXPECT_GT(total.budgetStoppedWalks, 0) << total.toString();
  EXPECT_GT(total.wrappedWalks, 0) << total.toString();
  EXPECT_GT(total.pairOvershootWalks, 0) << total.toString();
  EXPECT_GT(total.firstRangeEndedOnBudgetWalks, 0) << total.toString();
  EXPECT_GT(total.deadlineReclaims, 0) << total.toString();
  EXPECT_GT(total.sweptTaskMessages, 0) << total.toString();
  EXPECT_GT(total.sweptCallMessages, 0) << total.toString();
  EXPECT_GT(total.propagatedCallReclaims, 0) << total.toString();
  EXPECT_GT(total.jobDeletesWithOwners, 0) << total.toString();
  EXPECT_GT(total.jobRecreates, 0) << total.toString();
  EXPECT_GT(total.selfCallPairReclaims, 0) << total.toString();
}

// (c) Promise state design §10: a replica restored mid-history, into a fresh
// multi-queue and over a populated one, rebuilds the owner sets and
// candidates and then ticks exactly as the live replica and the oracle.
TEST(PromiseReclaimDifferentialTest, test_restoredReplicasTickLikeTheLiveOne) {
  const ScopedReclaimedRootCapacity capacity(kReclaimedRootCapacity);
  Coverage total;
  for (int seed = 101; seed < 101 + (kSeedCount / 2); ++seed) {
    History history(static_cast<uint32_t>(seed));
    history.run(kStepsPerSeed, kRestoreStep);
    ASSERT_FALSE(history.failed()) << "seed=" << seed;
    total.add(history.coverage());
  }
  ABSL_LOG(INFO) << "promise reclaim restore coverage: " << total.toString();
  EXPECT_GT(total.restoresIntoFresh, 0);
  EXPECT_GT(total.restoresIntoPopulated, 0);
  // Roots were reclaimable at restore, and the restored replica reclaimed
  // roots after it, call pairs among them. These counters only show that the
  // reclaim paths ran after a restore; the per-step snapshot comparison with
  // the oracle and the invariant-1 check are what prove the rebuild correct.
  EXPECT_GT(total.restoreReclaimableRoots, 0) << total.toString();
  EXPECT_GT(total.restoredReplicaReclaims, 0) << total.toString();
  EXPECT_GT(total.restoredReplicaCallReclaims, 0) << total.toString();
}

/**
 * A multi-queue whose state grows with `scale`: `scale` jobs of two
 * namespaces and two call queues each, every namespace holding 5 * `scale`
 * roots with deadlines and tasks that are not due. One tick then checks every
 * candidate the creates left, so the state has none.
 */
std::unique_ptr<DeterministicMultiQueue> buildIdleState(const int scale) {
  auto multiQueue = std::make_unique<DeterministicMultiQueue>();
  const int64_t farDeadline = kStartUnixMicros + (1000 * kMicrosPerMilli);
  for (int job = 0; job < scale; ++job) {
    buildJob(multiQueue.get(), job);
    for (int ns = 0; ns < 2; ++ns) {
      for (int root = 0; root < 5 * scale; ++root) {
        const absl::StatusOr<PromiseResultData> created =
            multiQueue->createPromise(
                taskConnectionId(job, ns),
                uuid(0x72000000, static_cast<uint64_t>(root)),
                0,
                root % 2 == 0 ? "" : "task",
                farDeadline + root,
                kStartUnixMicros,
                PromiseLimits{});
        EXPECT_TRUE(created.ok()) << created.status();
      }
      const absl::StatusOr<PromiseResultData> call = multiQueue->createCall(
          callProducerConnectionId(job, ns),
          uuid(0x73000000, static_cast<uint64_t>(ns)),
          0,
          "request",
          farDeadline,
          kStartUnixMicros,
          PromiseLimits{});
      EXPECT_TRUE(call.ok()) << call.status();
    }
  }
  EXPECT_TRUE(multiQueue->promiseMaintenanceTick(PromiseLimits{}, kStartUnixMicros)
                  .ok());
  EXPECT_TRUE(multiQueue->checkPromiseIndexesForTest().ok());
  return multiQueue;
}

// (b) Promise state design §8, §13: with nothing due and no candidate, the
// index entries a tick visits (owner entries, candidates, reclaimed roots) do
// not grow with roots, arenas or queues. The tick still passes over the
// namespace map, skipping arenas with no candidate, as §8 says; that pass is
// not counted.
TEST(PromiseReclaimDifferentialTest, test_idleTickWorkIsFlatAsStateGrows) {
  const std::unique_ptr<DeterministicMultiQueue> small = buildIdleState(1);
  const std::unique_ptr<DeterministicMultiQueue> large = buildIdleState(10);
  ASSERT_TRUE(small->promiseMaintenanceTick(PromiseLimits{}, kStartUnixMicros + 1)
                  .ok());
  ASSERT_TRUE(large->promiseMaintenanceTick(PromiseLimits{}, kStartUnixMicros + 1)
                  .ok());
  ABSL_LOG(INFO) << "idle promise tick visits: scale_1="
                 << small->lastPromiseTickVisitCount()
                 << " scale_10=" << large->lastPromiseTickVisitCount();
  EXPECT_EQ(small->lastPromiseTickVisitCount(), large->lastPromiseTickVisitCount());
  EXPECT_LE(large->lastPromiseTickVisitCount(), 2);
}

// (d) Plan PR 6 completion: a tick that checks every candidate leaves every
// arena's candidate set empty, reclaimable roots and SERVICE candidates
// included.
TEST(PromiseReclaimDifferentialTest, test_aTickThatChecksEveryCandidateEmptiesTheSet) {
  DeterministicMultiQueue multiQueue;
  buildJob(&multiQueue, 0);
  std::vector<std::string> rootIds;
  for (int root = 0; root < 6; ++root) {
    const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
        taskConnectionId(0, 0),
        uuid(0x74000000, static_cast<uint64_t>(root)),
        0,
        "",
        std::nullopt,
        kStartUnixMicros,
        PromiseLimits{});
    ASSERT_TRUE(created.ok()) << created.status();
    rootIds.push_back(created->rootId);
  }
  MultiQueuePromiseOutcome value;
  value.set_inline_bytes("value");
  // Half retired and settled (reclaimable), half left pending.
  for (int root = 0; root < 3; ++root) {
    ASSERT_TRUE(multiQueue
                    .fulfillPromise(
                        taskConnectionId(0, 0), rootIds[root], 0, 0, value,
                        PromiseLimits{})
                    .ok());
    ASSERT_TRUE(multiQueue.retireFuture(taskConnectionId(0, 0), rootIds[root]).ok());
  }
  // A call whose SERVICE root is settled and whose delivery is acked.
  const absl::StatusOr<PromiseResultData> call = multiQueue.createCall(
      callProducerConnectionId(0, 0),
      uuid(0x75000000, 1),
      0,
      "request",
      std::nullopt,
      kStartUnixMicros,
      PromiseLimits{});
  ASSERT_TRUE(call.ok()) << call.status();
  const absl::StatusOr<DeterministicQueue::Message> delivery =
      multiQueue.dequeue(serviceConnectionId(0, 1), kStartUnixMicros, 0);
  ASSERT_TRUE(delivery.ok()) << delivery.status();
  const std::string serviceRootId =
      PromiseArena::serviceRootIdFor(namespaceKey(0, 1), call->rootId);
  ASSERT_TRUE(multiQueue
                  .fulfillPromise(
                      serviceConnectionId(0, 1), serviceRootId, 0,
                      delivery->attemptCount, value, PromiseLimits{})
                  .ok());
  ASSERT_TRUE(
      multiQueue.ack(serviceConnectionId(0, 1), delivery->messageId).ok());
  ASSERT_TRUE(multiQueue.retireFuture(taskConnectionId(0, 0), call->rootId).ok());
  EXPECT_FALSE(multiQueue.findPromiseArena(namespaceKey(0, 0))
                   ->reclaimCandidates()
                   .empty());
  EXPECT_FALSE(multiQueue.findPromiseArena(namespaceKey(0, 1))
                   ->serviceReclaimCandidates()
                   .empty());

  const absl::StatusOr<PromiseResultData> ticked =
      multiQueue.promiseMaintenanceTick(PromiseLimits{}, kStartUnixMicros);
  ASSERT_TRUE(ticked.ok()) << ticked.status();
  // Three CREATE roots and the call pair.
  EXPECT_EQ(ticked->reclaimedRootCount, 5);
  for (int ns = 0; ns < 2; ++ns) {
    EXPECT_TRUE(multiQueue.findPromiseArena(namespaceKey(0, ns))
                    ->reclaimCandidates()
                    .empty());
    EXPECT_TRUE(multiQueue.findPromiseArena(namespaceKey(0, ns))
                    ->serviceReclaimCandidates()
                    .empty());
  }
  EXPECT_EQ(
      multiQueue.findPromiseArena(namespaceKey(0, 0))->rootsById().size(), 3);
  EXPECT_TRUE(multiQueue.checkPromiseIndexesForTest().ok());
}

// Promise state design §8: the SERVICE→CALL step visits only SERVICE
// candidates. Namespace 0 holds a reclaim backlog that a budget of 1 never
// gets through, so the walk never reaches namespace 1, whose other
// candidates pile up tick after tick; the step's visits stay at the SERVICE
// candidates added before each tick.
TEST(PromiseReclaimDifferentialTest, test_serviceStepVisitsOnlyServiceCandidates) {
  DeterministicMultiQueue multiQueue;
  buildJob(&multiQueue, 0);
  MultiQueuePromiseOutcome value;
  value.set_inline_bytes("value");
  constexpr int kBacklog = 40;
  constexpr int kTicks = 6;
  constexpr int kCallsPerTick = 3;
  constexpr int kPendingRootsPerTick = 25;
  for (int root = 0; root < kBacklog; ++root) {
    const absl::StatusOr<PromiseResultData> created = multiQueue.createPromise(
        taskConnectionId(0, 0),
        uuid(0x76000000, static_cast<uint64_t>(root)),
        0,
        "",
        std::nullopt,
        kStartUnixMicros,
        PromiseLimits{});
    ASSERT_TRUE(created.ok()) << created.status();
    ASSERT_TRUE(multiQueue
                    .fulfillPromise(
                        taskConnectionId(0, 0), created->rootId, 0, 0, value,
                        PromiseLimits{})
                    .ok());
    ASSERT_TRUE(
        multiQueue.retireFuture(taskConnectionId(0, 0), created->rootId).ok());
  }
  uint64_t activation = 0;
  for (int tick = 0; tick < kTicks; ++tick) {
    // New SERVICE roots in namespace 1 (each a SERVICE candidate when
    // created), and pending roots there that the walk would visit.
    for (int call = 0; call < kCallsPerTick; ++call) {
      ASSERT_TRUE(multiQueue
                      .createCall(
                          callProducerConnectionId(0, 0),
                          uuid(0x77000000, ++activation),
                          0,
                          "request",
                          std::nullopt,
                          kStartUnixMicros,
                          PromiseLimits{})
                      .ok());
    }
    for (int root = 0; root < kPendingRootsPerTick; ++root) {
      ASSERT_TRUE(multiQueue
                      .createPromise(
                          taskConnectionId(0, 1),
                          uuid(0x78000000, ++activation),
                          0,
                          "",
                          std::nullopt,
                          kStartUnixMicros,
                          PromiseLimits{})
                      .ok());
    }
    const absl::StatusOr<PromiseResultData> ticked = multiQueue.promiseMaintenanceTick(
        PromiseLimits{.maintenanceBudgetPerTick = 1}, kStartUnixMicros);
    ASSERT_TRUE(ticked.ok()) << ticked.status();
    ASSERT_EQ(ticked->reclaimedRootCount, 1);
    const uint64_t otherCandidates =
        multiQueue.findPromiseArena(namespaceKey(0, 1))->reclaimCandidates().size();
    ABSL_LOG(INFO) << "service step tick=" << tick << " service_step_visits="
                   << multiQueue.lastPromiseTickStatsForTest().serviceStepVisitCount
                   << " namespace_1_candidates=" << otherCandidates;
    EXPECT_EQ(
        multiQueue.lastPromiseTickStatsForTest().serviceStepVisitCount,
        kCallsPerTick);
    EXPECT_EQ(otherCandidates, static_cast<uint64_t>((tick + 1) * kPendingRootsPerTick));
    ASSERT_TRUE(multiQueue.checkPromiseIndexesForTest().ok());
  }
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
