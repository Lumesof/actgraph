// The expiry indexes and the indexed nack_expired sweep (multi-queue design
// §5, §6.5 item 4, §8, §13 item 14), against the old full scan kept as a test
// oracle (`co_nackExpiredByFullScanForTest`). Every replica here is a real
// DeterministicMultiQueue; nothing is stubbed.

#include <algorithm>
#include <cstdint>
#include <cstdio>
#include <map>
#include <memory>
#include <optional>
#include <random>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/numbers.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include <folly/coro/BlockingWait.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

using ConnectionType = DeterministicMultiQueue::ConnectionType;

constexpr absl::string_view kConnectionIdKey =
    "0123456789abcdef0123456789abcdef";
constexpr int64_t kStartUnixMicros = 1'000'000;
constexpr int64_t kMicrosPerMilli = 1000;
constexpr int kJobCount = 2;
constexpr int kQueuesPerJob = 3;
constexpr int kConsumersPerQueue = 2;
// Small, so outcome epochs rotate within a few hundred steps.
constexpr int32_t kChildOutcomeEpochCapacity = 3;
constexpr int kSeedCount = 24;
constexpr int kStepsPerSeed = 300;

/** A UUID whose first group is `group` and whose last is `index`. */
std::string uuid(const uint32_t group, const uint64_t index) {
  return absl::StrFormat("%08x-0000-4000-8000-%012x", group, index);
}

std::string jobId(const int job) {
  // Descending, so creation order and key order differ.
  return uuid(0x10000000, static_cast<uint64_t>(kJobCount - job));
}

std::string queueId(const int job, const int queue) {
  // Descending within a job, so a queue's index and its key order differ.
  return uuid(0x20000000, static_cast<uint64_t>((job * 10) + (9 - queue)));
}

std::string producerNodeId(const int job) {
  return uuid(0x31000000, static_cast<uint64_t>(job));
}

std::string consumerNodeId(const int job, const int queue, const int consumer) {
  return uuid(
      0x32000000,
      static_cast<uint64_t>((((job * 10) + queue) * 10) + consumer));
}

std::string producerConnectionId(const int job, const int queue) {
  return uuid(0x51000000, static_cast<uint64_t>((job * 10) + queue));
}

std::string consumerConnectionId(
    const int job,
    const int queue,
    const int consumer) {
  return uuid(
      0x52000000,
      static_cast<uint64_t>((((job * 10) + queue) * 10) + consumer));
}

std::string scattererConnectionId(const int job) {
  return uuid(0x53000000, static_cast<uint64_t>(job));
}

std::string deliveryConnectionId(const int job) {
  return uuid(0x54000000, static_cast<uint64_t>(job));
}

std::string replyConnectionId(const int job, const int subport) {
  return uuid(0x55000000, static_cast<uint64_t>((job * 10) + subport));
}

DeterministicMultiQueue::GathererKey gathererKey(const int job) {
  return DeterministicMultiQueue::GathererKey{
      .jobId = jobId(job),
      .gathererId = uuid(0x60000000, static_cast<uint64_t>(job)),
  };
}

DeterministicMultiQueue::ScattererKey scattererKey(const int job) {
  return DeterministicMultiQueue::ScattererKey{
      .jobId = jobId(job),
      .scattererId = uuid(0x61000000, static_cast<uint64_t>(job)),
  };
}

const char* subportName(const int subport) {
  return subport == 0 ? "left" : "right";
}

int64_t ackWindowMillis(const int queue) { return queue + 1; }

// Per job, a caller ("agent") and a callee ("tool") Promise namespace, and a
// call link from the agent to the tool's SERVICE port, built with the real
// multi-queue commands as `:call_state_test` builds them.
constexpr char kServicePort[] = "svc";
constexpr char kCallLink[] = "agent.ask->tool.svc";
constexpr int64_t kNamespaceAckWindowMillis = 1;
constexpr int64_t kCallLinkAckWindowMillis = 2;

PromiseNamespaceKey agentNamespace(const int job) {
  return PromiseNamespaceKey{
      .jobId = jobId(job),
      .namespaceId = uuid(0x62000000, static_cast<uint64_t>(job * 2)),
  };
}

PromiseNamespaceKey toolNamespace(const int job) {
  return PromiseNamespaceKey{
      .jobId = jobId(job),
      .namespaceId = uuid(0x62000000, static_cast<uint64_t>((job * 2) + 1)),
  };
}

std::string agentNodeId(const int job) {
  return uuid(0x33000000, static_cast<uint64_t>(job * 2));
}

std::string toolNodeId(const int job) {
  return uuid(0x33000000, static_cast<uint64_t>((job * 2) + 1));
}

// The agent's call producer, the agent's and tool's task consumers, and the
// tool's call queue (SERVICE) consumer.
std::string agentCallConnectionId(const int job) {
  return uuid(0x56000000, static_cast<uint64_t>(job * 10));
}

std::string agentTaskConnectionId(const int job) {
  return uuid(0x56000000, static_cast<uint64_t>((job * 10) + 1));
}

std::string toolServiceConnectionId(const int job) {
  return uuid(0x56000000, static_cast<uint64_t>((job * 10) + 2));
}

std::string toolTaskConnectionId(const int job) {
  return uuid(0x56000000, static_cast<uint64_t>((job * 10) + 3));
}

std::string toolCallQueueId(const int job) {
  return PromiseArena::callQueueIdFor(toolNamespace(job), kServicePort);
}

/** The kinds of queue whose sweep the coverage counts separately. */
enum class QueueKind {
  /** A plain queue (or a gatherer delivery queue). */
  kPlain = 0,
  /** A Promise namespace task queue. */
  kPromiseTask = 1,
  /** A call link's call queue. */
  kCall = 2,
};

QueueKind queueKindOf(const std::string& queueId) {
  for (int job = 0; job < kJobCount; ++job) {
    if (queueId == PromiseArena::taskQueueIdFromKey(agentNamespace(job)) ||
        queueId == PromiseArena::taskQueueIdFromKey(toolNamespace(job))) {
      return QueueKind::kPromiseTask;
    }
    if (queueId == toolCallQueueId(job)) {
      return QueueKind::kCall;
    }
  }
  return QueueKind::kPlain;
}

bool isGathererDeliveryQueue(const std::string& queueId) {
  for (int job = 0; job < kJobCount; ++job) {
    if (queueId ==
        DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
            DeterministicMultiQueue::GathererKey{
                .jobId = jobId(job),
                .gathererId = uuid(0x60000000, static_cast<uint64_t>(job)),
            })) {
      return true;
    }
  }
  return false;
}

/** Fails the test unless `status` is OK. */
void expectOk(const absl::Status& status, const absl::string_view what) {
  ASSERT_TRUE(status.ok()) << what << ": " << status;
}

/** Creates one plain queue with its producer and consumers. */
void buildPlainQueue(
    DeterministicMultiQueue* multiQueue,
    const int job,
    const int queue);

/** Creates the job's gatherer, scatterer and their connections. */
void buildGatherer(DeterministicMultiQueue* multiQueue, int job);

/** Builds the job's two Promise namespaces, call link and bindings. */
void buildPromiseNamespaces(DeterministicMultiQueue* multiQueue, const int job) {
  expectOk(multiQueue->createNodeId(agentNodeId(job), jobId(job)), "agent node");
  expectOk(multiQueue->createNodeId(toolNodeId(job), jobId(job)), "tool node");
  expectOk(
      multiQueue->createPromiseNamespace(
          agentNamespace(job), {agentNodeId(job)}, kNamespaceAckWindowMillis),
      "agent namespace");
  expectOk(
      multiQueue->createPromiseNamespace(
          toolNamespace(job), {toolNodeId(job)}, kNamespaceAckWindowMillis),
      "tool namespace");
  expectOk(
      multiQueue->registerCallLink(
          jobId(job),
          kCallLink,
          toolNamespace(job).namespaceId,
          kServicePort,
          {agentNamespace(job).namespaceId},
          kCallLinkAckWindowMillis),
      "call link");
  expectOk(
      multiQueue->createConnection(
          agentCallConnectionId(job),
          agentNodeId(job),
          jobId(job),
          toolCallQueueId(job),
          ConnectionType::kProducer),
      "agent call producer");
  expectOk(
      multiQueue->createConnection(
          agentTaskConnectionId(job),
          agentNodeId(job),
          jobId(job),
          PromiseArena::taskQueueIdFromKey(agentNamespace(job)),
          ConnectionType::kConsumer),
      "agent task consumer");
  expectOk(
      multiQueue->createConnection(
          toolServiceConnectionId(job),
          toolNodeId(job),
          jobId(job),
          toolCallQueueId(job),
          ConnectionType::kConsumer),
      "tool service consumer");
  expectOk(
      multiQueue->createConnection(
          toolTaskConnectionId(job),
          toolNodeId(job),
          jobId(job),
          PromiseArena::taskQueueIdFromKey(toolNamespace(job)),
          ConnectionType::kConsumer),
      "tool task consumer");
}

/** Builds one job: its queues, consumers, gatherer, scatterer and Promise
 * namespaces. */
void buildJob(DeterministicMultiQueue* multiQueue, const int job) {
  expectOk(multiQueue->createJobId(jobId(job), kConnectionIdKey), "job");
  expectOk(multiQueue->createNodeId(producerNodeId(job), jobId(job)), "node");
  for (int queue = 0; queue < kQueuesPerJob; ++queue) {
    for (int consumer = 0; consumer < kConsumersPerQueue; ++consumer) {
      expectOk(
          multiQueue->createNodeId(
              consumerNodeId(job, queue, consumer), jobId(job)),
          "consumer node");
    }
    buildPlainQueue(multiQueue, job, queue);
  }
  buildPromiseNamespaces(multiQueue, job);
  buildGatherer(multiQueue, job);
}

void buildPlainQueue(
    DeterministicMultiQueue* multiQueue,
    const int job,
    const int queue) {
  expectOk(
      multiQueue->createQueue(
          jobId(job), queueId(job, queue), ackWindowMillis(queue)),
      "queue");
  expectOk(
      multiQueue->createConnection(
          producerConnectionId(job, queue),
          producerNodeId(job),
          jobId(job),
          queueId(job, queue),
          ConnectionType::kProducer),
      "producer");
  for (int consumer = 0; consumer < kConsumersPerQueue; ++consumer) {
    expectOk(
        multiQueue->createConnection(
            consumerConnectionId(job, queue, consumer),
            consumerNodeId(job, queue, consumer),
            jobId(job),
            queueId(job, queue),
            ConnectionType::kConsumer),
        "consumer");
  }
}

void buildGatherer(DeterministicMultiQueue* multiQueue, const int job) {
  expectOk(
      multiQueue->createGatherer(
          gathererKey(job), {"left", "right"}, 3, 2),
      "gatherer");
  expectOk(
      multiQueue->createScatterer(
          scattererKey(job),
          gathererKey(job),
          {
              DeterministicMultiQueue::ScatterSubportBinding{
                  .subportName = "left",
                  .childLinkRef = queueId(job, 0),
              },
              DeterministicMultiQueue::ScatterSubportBinding{
                  .subportName = "right",
                  .childLinkRef = queueId(job, 1),
              },
          },
          3),
      "scatterer");
  expectOk(
      multiQueue->createScattererConnection(
          scattererConnectionId(job), producerNodeId(job), scattererKey(job)),
      "scatterer connection");
  expectOk(
      multiQueue->createConnection(
          deliveryConnectionId(job),
          producerNodeId(job),
          jobId(job),
          DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
              gathererKey(job)),
          ConnectionType::kConsumer),
      "delivery consumer");
  for (int subport = 0; subport < 2; ++subport) {
    expectOk(
        multiQueue->createGathererSubportConnection(
            replyConnectionId(job, subport),
            producerNodeId(job),
            absl::StrCat(
                gathererKey(job).jobId,
                "/",
                gathererKey(job).gathererId,
                "/",
                subportName(subport)),
            ConnectionType::kProducer),
        "reply connection");
  }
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

template <typename T, typename Describe>
std::string describe(const absl::StatusOr<T>& result, const Describe& value) {
  if (!result.ok()) {
    return describe(result.status());
  }
  return absl::StrCat("OK:", value(*result));
}

/** How the coverage the differential test asserts was reached. */
struct Coverage {
  // A parent ticket expired while one of its children was not due itself:
  // only the scan of all children on a parent expiry expires that child.
  uint64_t parentExpiryScanTicks = 0;
  // A child ticket was due in a gatherer with no due parent.
  uint64_t childOnlyExpiryTicks = 0;
  // A tick rotated a gatherer's child outcome epochs.
  uint64_t outcomeRotationTicks = 0;
  // Two or more queues were due and their earliest-time order differed from
  // their (job, queue) key order.
  uint64_t queueOrderDisagreementTicks = 0;
  uint64_t nackedMessages = 0;
  // Messages a sweep dropped because their deadline passed while pending,
  // by queue kind (`QueueKind`): the drop hooks run for the Promise kinds.
  uint64_t sweepDropsByKind[3] = {0, 0, 0};
  // Sweeps that requeued a message of a gatherer delivery queue.
  uint64_t deliveryQueueRequeueTicks = 0;
  uint64_t extendAckSuccesses = 0;
  // graceLeases calls that moved at least one lease.
  uint64_t nonZeroGraces = 0;
  // Plain queue deletes, those that held a handed-out message, and
  // re-creates of a deleted queue under the same id.
  uint64_t plainQueueDeletes = 0;
  uint64_t plainQueueDeletesWithPending = 0;
  uint64_t plainQueueRecreates = 0;
  // Deletes of a gatherer's delivery queue, refused.
  uint64_t deliveryQueueDeleteRefusals = 0;
  // Restores of every replica over its own populated state.
  uint64_t restoresOverPopulated = 0;
  uint64_t promiseCreates = 0;
  uint64_t callCreates = 0;

  void add(const Coverage& other) {
    parentExpiryScanTicks += other.parentExpiryScanTicks;
    childOnlyExpiryTicks += other.childOnlyExpiryTicks;
    outcomeRotationTicks += other.outcomeRotationTicks;
    queueOrderDisagreementTicks += other.queueOrderDisagreementTicks;
    nackedMessages += other.nackedMessages;
    for (int kind = 0; kind < 3; ++kind) {
      sweepDropsByKind[kind] += other.sweepDropsByKind[kind];
    }
    deliveryQueueRequeueTicks += other.deliveryQueueRequeueTicks;
    extendAckSuccesses += other.extendAckSuccesses;
    nonZeroGraces += other.nonZeroGraces;
    plainQueueDeletes += other.plainQueueDeletes;
    plainQueueDeletesWithPending += other.plainQueueDeletesWithPending;
    plainQueueRecreates += other.plainQueueRecreates;
    deliveryQueueDeleteRefusals += other.deliveryQueueDeleteRefusals;
    restoresOverPopulated += other.restoresOverPopulated;
    promiseCreates += other.promiseCreates;
    callCreates += other.callCreates;
  }

  std::string toString() const {
    return absl::StrFormat(
        "parent_expiry_scan_ticks=%d child_only_expiry_ticks=%d "
        "outcome_rotation_ticks=%d queue_order_disagreement_ticks=%d "
        "nacked_messages=%d sweep_drops_plain=%d sweep_drops_promise_task=%d "
        "sweep_drops_call=%d delivery_queue_requeue_ticks=%d "
        "extend_ack_successes=%d non_zero_graces=%d plain_queue_deletes=%d "
        "plain_queue_deletes_with_pending=%d plain_queue_recreates=%d "
        "delivery_queue_delete_refusals=%d "
        "restores_over_populated=%d promise_creates=%d call_creates=%d",
        parentExpiryScanTicks,
        childOnlyExpiryTicks,
        outcomeRotationTicks,
        queueOrderDisagreementTicks,
        nackedMessages,
        sweepDropsByKind[0],
        sweepDropsByKind[1],
        sweepDropsByKind[2],
        deliveryQueueRequeueTicks,
        extendAckSuccesses,
        nonZeroGraces,
        plainQueueDeletes,
        plainQueueDeletesWithPending,
        plainQueueRecreates,
        deliveryQueueDeleteRefusals,
        restoresOverPopulated,
        promiseCreates,
        callCreates);
  }
};

/** The pending messages of a queue entry due at `now`. */
uint64_t duePendingCount(const MultiQueueQueueEntry& queue, const int64_t now) {
  uint64_t count = 0;
  for (const QueueSnapshotPendingEntry& pending :
       queue.queue_snapshot_state().pending_sorted_by_message_id()) {
    count += pending.auto_nack_after_unix_micros() <= now ? 1 : 0;
  }
  return count;
}

/** Records what a sweep at `now` dropped and requeued, by queue kind. */
void countSweep(
    const MultiQueueSnapshotState& before,
    const MultiQueueSnapshotState& after,
    const int64_t now,
    Coverage* coverage) {
  std::map<std::pair<std::string, std::string>, uint64_t> dropsAfter;
  for (const MultiQueueQueueEntry& queue :
       after.queues_sorted_by_job_id_and_queue_id()) {
    dropsAfter[{queue.queue_key().job_id(), queue.queue_key().queue_id()}] =
        queue.queue_snapshot_state().expired_drop_count();
  }
  for (const MultiQueueQueueEntry& queue :
       before.queues_sorted_by_job_id_and_queue_id()) {
    const uint64_t dropped =
        dropsAfter[{queue.queue_key().job_id(), queue.queue_key().queue_id()}] -
        queue.queue_snapshot_state().expired_drop_count();
    coverage->sweepDropsByKind[static_cast<int>(
        queueKindOf(queue.queue_key().queue_id()))] += dropped;
    if (isGathererDeliveryQueue(queue.queue_key().queue_id()) &&
        duePendingCount(queue, now) > dropped) {
      ++coverage->deliveryQueueRequeueTicks;
    }
  }
}

uint64_t rotationCount(const MultiQueueSnapshotState& snapshot) {
  uint64_t count = 0;
  for (const MultiQueueGathererEntry& gatherer :
       snapshot.gatherers_sorted_by_job_id_and_gatherer_id()) {
    count += gatherer.child_outcome_rotation_count();
  }
  return count;
}

/** Records which tick shapes the snapshot before a tick at `now` shows. */
void classifyTick(
    const MultiQueueSnapshotState& before,
    const int64_t now,
    Coverage* coverage) {
  for (const MultiQueueGathererEntry& gatherer :
       before.gatherers_sorted_by_job_id_and_gatherer_id()) {
    std::vector<std::string> dueParents;
    for (const MultiQueueGathererParentTicketEntry& parent :
         gatherer.parent_tickets_sorted()) {
      if (parent.expires_at_unix_micros() <= now) {
        dueParents.push_back(parent.master_message_id());
      }
    }
    bool parentScan = false;
    bool childOnly = false;
    for (const MultiQueueGathererChildTicketEntry& child :
         gatherer.child_tickets_sorted()) {
      const bool parentDue =
          std::find(
              dueParents.begin(), dueParents.end(),
              child.parent_message_id()) != dueParents.end();
      if (parentDue && child.expires_at_unix_micros() > now) {
        parentScan = true;
      }
      if (dueParents.empty() && child.expires_at_unix_micros() <= now) {
        childOnly = true;
      }
    }
    coverage->parentExpiryScanTicks += parentScan ? 1 : 0;
    coverage->childOnlyExpiryTicks += childOnly ? 1 : 0;
  }

  // (earliest auto-nack time, key order index) of every due queue.
  std::vector<std::pair<int64_t, size_t>> dueQueues;
  const auto& queues = before.queues_sorted_by_job_id_and_queue_id();
  for (size_t i = 0; i < static_cast<size_t>(queues.size()); ++i) {
    std::optional<int64_t> earliest;
    for (const QueueSnapshotPendingEntry& pending :
         queues[static_cast<int>(i)]
             .queue_snapshot_state()
             .pending_sorted_by_message_id()) {
      const int64_t time = pending.auto_nack_after_unix_micros();
      if (!earliest.has_value() || time < *earliest) {
        earliest = time;
      }
    }
    if (earliest.has_value() && *earliest <= now) {
      dueQueues.emplace_back(*earliest, i);
    }
  }
  std::vector<std::pair<int64_t, size_t>> byTime = dueQueues;
  std::sort(byTime.begin(), byTime.end());
  for (size_t i = 0; i < byTime.size(); ++i) {
    if (byTime[i].second != dueQueues[i].second) {
      ++coverage->queueOrderDisagreementTicks;
      break;
    }
  }
}

/**
 * Drives the same seeded randomized history into several replicas, and
 * after every step checks that they agree on results and snapshot bytes and
 * that each one's expiry indexes match its maps.
 *
 * Lifecycle: one per history; owns its replicas.
 * Thread safety: not thread-safe; single test thread.
 */
class HistoryDriver final {
 public:
  /** How a replica sweeps on a tick. */
  enum class Sweep {
    /** `co_nackExpired`, the indexed sweep under test. */
    kIndexed,
    /** `co_nackExpiredByFullScanForTest`, the oracle. */
    kFullScan,
  };

  HistoryDriver(const uint64_t seed, std::vector<Sweep> sweeps)
      : rng_(seed), seed_(seed), sweeps_(std::move(sweeps)) {
    for (size_t i = 0; i < sweeps_.size(); ++i) {
      replicas_.push_back(std::make_unique<DeterministicMultiQueue>());
      for (int job = 0; job < kJobCount; ++job) {
        buildJob(replicas_.back().get(), job);
      }
    }
  }

  /**
   * Adds a replica restored from replica 0's snapshot, over `target` when
   * given (an already-populated multi-queue), else over a fresh one.
   */
  void addRestoredReplica(
      const Sweep sweep,
      std::unique_ptr<DeterministicMultiQueue> target = nullptr) {
    std::unique_ptr<DeterministicMultiQueue> restored =
        target != nullptr ? std::move(target)
                          : std::make_unique<DeterministicMultiQueue>();
    const absl::Status status = folly::coro::blockingWait(
        restored->co_restoreSnapshotState(snapshotOf(*replicas_.front())));
    ASSERT_TRUE(status.ok()) << status;
    replicas_.push_back(std::move(restored));
    sweeps_.push_back(sweep);
    checkAgreement("restore");
  }

  /** Hands over replica 0, for a restore over populated state. */
  std::unique_ptr<DeterministicMultiQueue> takeReplica() {
    std::unique_ptr<DeterministicMultiQueue> replica = std::move(replicas_[0]);
    replicas_.clear();
    sweeps_.clear();
    return replica;
  }

  /** Applies one random step to every replica and checks agreement. */
  void step() {
    ++stepCount_;
    const int op = static_cast<int>(rng_() % 25);
    std::string label;
    if (op < 3) {
      label = _enqueue();
    } else if (op < 6) {
      label = _dequeue();
    } else if (op < 7) {
      label = _ack();
    } else if (op < 8) {
      label = _extendAck();
    } else if (op < 9) {
      label = _nack();
    } else if (op < 10) {
      label = _nackAll();
    } else if (op < 11) {
      label = _scatter();
    } else if (op < 12) {
      label = _directTickets();
    } else if (op < 13) {
      label = _reply();
    } else if (op < 14) {
      label = _pick(2) == 0 ? _gather() : _completeScatter();
    } else if (op < 18) {
      label = _tick();
    } else if (op < 19) {
      label = _churn();
    } else if (op < 20) {
      label = _graceOrDeleteJob();
    } else if (op < 22) {
      label = _pick(2) == 0 ? _createPromise() : _completeScatter();
    } else if (op < 23) {
      label = _createCall();
    } else if (op < 24) {
      label = _deleteOrRecreateQueue();
    } else {
      label = _pick(4) == 0 ? _restoreOverSelf() : _tick();
    }
    checkAgreement(label);
  }

  /** Fails the test unless every replica agrees and its indexes check. */
  void checkAgreement(const std::string& label) {
    const std::string first = serializeDeterministic(snapshotOf(*replicas_[0]));
    for (size_t i = 0; i < replicas_.size(); ++i) {
      const absl::Status indexStatus = replicas_[i]->checkExpiryIndexesForTest();
      ASSERT_TRUE(indexStatus.ok())
          << "replica " << i << " after " << label << ": " << indexStatus;
      if (i > 0) {
        ASSERT_EQ(serializeDeterministic(snapshotOf(*replicas_[i])), first)
            << "replica " << i << " state differs after " << label;
      }
    }
  }

  const Coverage& coverage() const { return coverage_; }
  int64_t now() const { return now_; }
  DeterministicMultiQueue* replica(const size_t i) { return replicas_[i].get(); }

 private:
  struct HandedOut {
    std::string connectionId;
    std::string messageId;
  };

  struct ChildRef {
    int job = 0;
    int subport = 0;
    std::string token;
  };

  int _pick(const int bound) { return static_cast<int>(rng_() % bound); }

  /** Runs `apply` on every replica and fails unless the results agree. */
  template <typename Apply>
  std::string _onAll(const std::string& label, const Apply& apply) {
    std::string first;
    for (size_t i = 0; i < replicas_.size(); ++i) {
      const std::string result = apply(replicas_[i].get(), sweeps_[i]);
      if (i == 0) {
        first = result;
      } else {
        EXPECT_EQ(result, first) << "replica " << i << " result of " << label;
      }
    }
    return first;
  }

  std::string _nextId(const uint32_t group) {
    return uuid(group, ++idCounter_);
  }

  std::string _enqueue() {
    const int job = _pick(kJobCount);
    const int queue = _pick(kQueuesPerJob);
    DeterministicQueue::Message message{
        .messageId = _nextId(0x40000000),
        .payload = "payload",
        .deadlineUnixMicros = std::nullopt,
        .traceId = std::nullopt,
    };
    if (_pick(3) == 0) {
      // Some deadlines pass while the message is pending, so the sweep drops
      // instead of requeueing.
      message.deadlineUnixMicros = now_ + (_pick(6) * kMicrosPerMilli);
    }
    const std::string label = "enqueue";
    _onAll(label, [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(
          multiQueue->enqueue(producerConnectionId(job, queue), message));
    });
    return label;
  }

  std::string _dequeue() {
    const int job = _pick(kJobCount);
    const int choice = _pick(kQueuesPerJob * kConsumersPerQueue + 3);
    std::string connectionId;
    if (choice < kQueuesPerJob * kConsumersPerQueue) {
      connectionId = consumerConnectionId(
          job, choice / kConsumersPerQueue, choice % kConsumersPerQueue);
    } else if (choice == kQueuesPerJob * kConsumersPerQueue) {
      connectionId = agentTaskConnectionId(job);
    } else if (choice == (kQueuesPerJob * kConsumersPerQueue) + 1) {
      connectionId = toolTaskConnectionId(job);
    } else {
      connectionId = toolServiceConnectionId(job);
    }
    const std::string result =
        _onAll("dequeue", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(
              multiQueue->dequeue(connectionId, now_, 3),
              [](const DeterministicQueue::Message& message) {
                return message.messageId;
              });
        });
    if (result.starts_with("OK:")) {
      handedOut_.push_back(HandedOut{
          .connectionId = connectionId,
          .messageId = result.substr(3),
      });
    }
    return "dequeue";
  }

  std::optional<HandedOut> _pickHandedOut() {
    if (handedOut_.empty()) {
      return std::nullopt;
    }
    return handedOut_[static_cast<size_t>(_pick(
        static_cast<int>(handedOut_.size())))];
  }

  std::string _ack() {
    const std::optional<HandedOut> target = _pickHandedOut();
    if (!target.has_value()) {
      return "ack skipped";
    }
    _onAll("ack", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(multiQueue->ack(target->connectionId, target->messageId));
    });
    return "ack";
  }

  std::string _extendAck() {
    const std::optional<HandedOut> target = _pickHandedOut();
    if (!target.has_value()) {
      return "extendAck skipped";
    }
    const std::string result =
        _onAll("extendAck", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(multiQueue->extendAck(
              target->connectionId, target->messageId, now_));
        });
    coverage_.extendAckSuccesses += result.starts_with("OK") ? 1 : 0;
    return "extendAck";
  }

  std::string _nack() {
    const std::optional<HandedOut> target = _pickHandedOut();
    if (!target.has_value()) {
      return "nack skipped";
    }
    _onAll("nack", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(multiQueue->nack(target->connectionId, target->messageId));
    });
    return "nack";
  }

  std::string _nackAll() {
    const std::string connectionId = consumerConnectionId(
        _pick(kJobCount), _pick(kQueuesPerJob), _pick(kConsumersPerQueue));
    _onAll("nackAll", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(multiQueue->nackAll(connectionId));
    });
    return "nackAll";
  }

  std::string _scatter() {
    const int job = _pick(kJobCount);
    const std::string masterId = _nextId(0x41000000);
    std::vector<DeterministicMultiQueue::ScatterSubportMessage> children;
    std::vector<ChildRef> refs;
    for (int subport = 0; subport < 2; ++subport) {
      const std::string token = _nextId(0x71000000);
      children.push_back(DeterministicMultiQueue::ScatterSubportMessage{
          .subportName = subportName(subport),
          .message =
              DeterministicQueue::Message{
                  .messageId = _nextId(0x42000000),
                  .payload = "child",
                  .deadlineUnixMicros = std::nullopt,
                  .traceId = token,
              },
      });
      refs.push_back(ChildRef{.job = job, .subport = subport, .token = token});
    }
    const DeterministicQueue::Message master{
        .messageId = masterId,
        .payload = "master",
        .deadlineUnixMicros = std::nullopt,
        .traceId = std::nullopt,
    };
    const int64_t timeoutMillis = 1 + _pick(6);
    const std::string result =
        _onAll("scatter", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(multiQueue->scatter(
              scattererConnectionId(job), children, master, timeoutMillis, now_));
        });
    if (result.starts_with("OK")) {
      children_.insert(children_.end(), refs.begin(), refs.end());
      scatteredPairs_.push_back(refs);
    }
    return "scatter";
  }

  /**
   * A parent ticket and its two children created directly, with expiries
   * that differ from the parent's: earlier children expire alone, later ones
   * only through their parent's expiry.
   */
  std::string _directTickets() {
    const int job = _pick(kJobCount);
    const std::string masterId = _nextId(0x43000000);
    const int64_t parentExpiry = now_ + ((1 + _pick(6)) * kMicrosPerMilli);
    const DeterministicQueue::Message master{
        .messageId = masterId,
        .payload = "master",
        .deadlineUnixMicros = std::nullopt,
        .traceId = std::nullopt,
    };
    _onAll("parent ticket", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(multiQueue->createGathererParentTicket(
          gathererKey(job), masterId, {"left", "right"}, master, parentExpiry));
    });
    for (int subport = 0; subport < 2; ++subport) {
      const std::string token = _nextId(0x72000000);
      const int64_t childExpiry =
          parentExpiry + ((_pick(9) - 4) * kMicrosPerMilli / 2);
      const std::string result =
          _onAll("child ticket", [&](DeterministicMultiQueue* multiQueue, Sweep) {
            return describe(multiQueue->createGathererChildTicket(
                gathererKey(job),
                token,
                masterId,
                subportName(subport),
                std::max<int64_t>(childExpiry, 0)));
          });
      if (result.starts_with("OK")) {
        children_.push_back(
            ChildRef{.job = job, .subport = subport, .token = token});
      }
    }
    return "direct tickets";
  }

  std::string _reply() {
    if (children_.empty()) {
      return "reply skipped";
    }
    const ChildRef child = children_[static_cast<size_t>(
        _pick(static_cast<int>(children_.size())))];
    const DeterministicQueue::Message reply{
        .messageId = _nextId(0x44000000),
        .payload = "reply",
        .deadlineUnixMicros = std::nullopt,
        .traceId = child.token,
    };
    _onAll("reply", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      return describe(multiQueue->enqueue(
          replyConnectionId(child.job, child.subport), reply));
    });
    return "reply";
  }

  /**
   * Replies to both children of one scatter, then gathers on its gatherer,
   * so grouped deliveries reach the delivery queue and get handed out.
   */
  std::string _completeScatter() {
    if (scatteredPairs_.empty()) {
      return "complete scatter skipped";
    }
    const std::vector<ChildRef> pair = scatteredPairs_[static_cast<size_t>(
        _pick(static_cast<int>(scatteredPairs_.size())))];
    for (const ChildRef& child : pair) {
      const DeterministicQueue::Message reply{
          .messageId = _nextId(0x44000000),
          .payload = "reply",
          .deadlineUnixMicros = std::nullopt,
          .traceId = child.token,
      };
      _onAll("reply", [&](DeterministicMultiQueue* multiQueue, Sweep) {
        return describe(multiQueue->enqueue(
            replyConnectionId(child.job, child.subport), reply));
      });
    }
    _gatherOn(pair.front().job);
    return "complete scatter";
  }

  std::string _gather() { return _gatherOn(_pick(kJobCount)); }

  std::string _gatherOn(const int job) {
    const std::string result =
        _onAll("gather", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(
              multiQueue->gather(deliveryConnectionId(job), now_, 3),
              [](const DeterministicMultiQueue::GatherDelivery& delivery) {
                return delivery.masterMessageContext.messageId;
              });
        });
    static_cast<void>(result);
    return "gather";
  }

  std::string _tick() {
    now_ += _pick(4) * kMicrosPerMilli / 2 + _pick(3);
    const MultiQueueSnapshotState before = snapshotOf(*replicas_[0]);
    classifyTick(before, now_, &coverage_);
    const std::string result =
        _onAll("tick", [&](DeterministicMultiQueue* multiQueue, Sweep sweep) {
          const absl::StatusOr<uint64_t> nacked = folly::coro::blockingWait(
              sweep == Sweep::kIndexed
                  ? multiQueue->co_nackExpired(now_)
                  : multiQueue->co_nackExpiredByFullScanForTest(now_));
          return describe(
              nacked, [](const uint64_t count) { return absl::StrCat(count); });
        });
    const MultiQueueSnapshotState after = snapshotOf(*replicas_[0]);
    if (rotationCount(after) > rotationCount(before)) {
      ++coverage_.outcomeRotationTicks;
    }
    countSweep(before, after, now_, &coverage_);
    if (result.starts_with("OK:")) {
      uint64_t count = 0;
      EXPECT_TRUE(absl::SimpleAtoi(result.substr(3), &count));
      coverage_.nackedMessages += count;
    }
    return absl::StrCat("tick to ", now_);
  }

  /**
   * Deletes and recreates a consumer, one at a time through its connection
   * or through a cascading node delete; both nack what it holds.
   */
  std::string _churn() {
    const int job = _pick(kJobCount);
    const int queue = _pick(kQueuesPerJob);
    const int consumer = _pick(kConsumersPerQueue);
    const bool throughNode = _pick(2) == 0;
    _onAll("churn", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      const absl::Status deleted =
          throughNode
              ? folly::coro::blockingWait(multiQueue->co_deleteNodeId(
                    consumerNodeId(job, queue, consumer), true))
              : multiQueue->deleteConnection(
                    consumerConnectionId(job, queue, consumer));
      const absl::Status node = multiQueue->createNodeId(
          consumerNodeId(job, queue, consumer), jobId(job));
      const absl::Status connection = multiQueue->createConnection(
          consumerConnectionId(job, queue, consumer),
          consumerNodeId(job, queue, consumer),
          jobId(job),
          queueId(job, queue),
          ConnectionType::kConsumer);
      return absl::StrCat(
          describe(deleted), describe(node), describe(connection));
    });
    return throughNode ? "node churn" : "connection churn";
  }

  /** Graces every lease, or rarely deletes a job and rebuilds it. */
  std::string _graceOrDeleteJob() {
    if (_pick(4) != 0) {
      const std::string result =
          _onAll("grace", [&](DeterministicMultiQueue* multiQueue, Sweep) {
            return describe(
                multiQueue->graceLeases(now_),
                [](const uint64_t count) { return absl::StrCat(count); });
          });
      coverage_.nonZeroGraces +=
          result.starts_with("OK:") && result != "OK:0" ? 1 : 0;
      return "grace";
    }
    const int job = _pick(kJobCount);
    _onAll("delete job", [&](DeterministicMultiQueue* multiQueue, Sweep) {
      const absl::Status deleted = folly::coro::blockingWait(
          multiQueue->co_deleteJobId(jobId(job), true));
      buildJob(multiQueue, job);
      return describe(deleted);
    });
    std::erase_if(children_, [job](const ChildRef& child) {
      return child.job == job;
    });
    std::erase_if(scatteredPairs_, [job](const std::vector<ChildRef>& pair) {
      return pair.front().job == job;
    });
    for (int queue = 0; queue < kQueuesPerJob; ++queue) {
      deletedQueues_[job][queue] = false;
    }
    return "delete job";
  }

  /**
   * A Promise root of the agent or the tool namespace, with a deadline that
   * often passes while its task delivery is handed out.
   */
  std::string _createPromise() {
    const int job = _pick(kJobCount);
    const bool agent = _pick(2) == 0;
    const std::string activationId = _nextId(0x45000000);
    const int64_t deadline = now_ + ((1 + _pick(6)) * kMicrosPerMilli / 2);
    const std::string result =
        _onAll("create promise", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(
              multiQueue->createPromise(
                  agent ? agentTaskConnectionId(job) : toolTaskConnectionId(job),
                  activationId,
                  0,
                  "task",
                  deadline,
                  now_,
                  PromiseLimits{}),
              [](const PromiseResultData& data) { return data.rootId; });
        });
    coverage_.promiseCreates += result.starts_with("OK") ? 1 : 0;
    return "create promise";
  }

  /** A call from the agent to the tool, with a deadline as above. */
  std::string _createCall() {
    const int job = _pick(kJobCount);
    const std::string activationId = _nextId(0x46000000);
    const int64_t deadline = now_ + ((1 + _pick(6)) * kMicrosPerMilli / 2);
    const std::string result =
        _onAll("create call", [&](DeterministicMultiQueue* multiQueue, Sweep) {
          return describe(
              multiQueue->createCall(
                  agentCallConnectionId(job),
                  activationId,
                  0,
                  "request",
                  deadline,
                  now_,
                  PromiseLimits{}),
              [](const PromiseResultData& data) { return data.rootId; });
        });
    coverage_.callCreates += result.starts_with("OK") ? 1 : 0;
    return "create call";
  }

  /**
   * Deletes a plain queue, handed-out messages and all, or re-creates a
   * deleted one under the same id; or tries to delete a gatherer's delivery
   * queue, which every replica refuses.
   */
  std::string _deleteOrRecreateQueue() {
    const int job = _pick(kJobCount);
    if (_pick(4) == 0) {
      const bool refused = _expectOnEach(
          "delete delivery queue",
          "FAILED_PRECONDITION:",
          [&](DeterministicMultiQueue* multiQueue) {
            return describe(multiQueue->deleteQueue(
                jobId(job),
                DeterministicMultiQueue::gathererDeliveryQueueIdFromKey(
                    gathererKey(job))));
          });
      coverage_.deliveryQueueDeleteRefusals += refused ? 1 : 0;
      return "delete delivery queue";
    }
    const int queue = _pick(kQueuesPerJob);
    if (deletedQueues_[job][queue]) {
      _onAll("recreate queue", [&](DeterministicMultiQueue* multiQueue, Sweep) {
        buildPlainQueue(multiQueue, job, queue);
        return std::string("built");
      });
      deletedQueues_[job][queue] = false;
      ++coverage_.plainQueueRecreates;
      return "recreate queue";
    }
    if (_pick(3) != 0) {
      // Deletes stay rarer than re-creates, so queues are mostly live.
      return _enqueue();
    }
    const MultiQueueSnapshotState before = snapshotOf(*replicas_[0]);
    for (const MultiQueueQueueEntry& entry :
         before.queues_sorted_by_job_id_and_queue_id()) {
      if (entry.queue_key().job_id() == jobId(job) &&
          entry.queue_key().queue_id() == queueId(job, queue) &&
          entry.queue_snapshot_state().pending_sorted_by_message_id_size() > 0) {
        ++coverage_.plainQueueDeletesWithPending;
      }
    }
    const bool deleted = _expectOnEach(
        "delete queue", "OK:", [&](DeterministicMultiQueue* multiQueue) {
          return describe(
              multiQueue->deleteQueue(jobId(job), queueId(job, queue)));
        });
    if (deleted) {
      deletedQueues_[job][queue] = true;
      ++coverage_.plainQueueDeletes;
    }
    return "delete queue";
  }

  /** Restores every replica from its own snapshot, over its own state. */
  std::string _restoreOverSelf() {
    const bool restored = _expectOnEach(
        "restore over self", "OK:", [&](DeterministicMultiQueue* multiQueue) {
          const MultiQueueSnapshotState snapshot = snapshotOf(*multiQueue);
          return describe(folly::coro::blockingWait(
              multiQueue->co_restoreSnapshotState(snapshot)));
        });
    coverage_.restoresOverPopulated += restored ? 1 : 0;
    return "restore over self";
  }

  /**
   * Runs `apply` on every replica and expects each result to start with
   * `expected` (a status code and colon). Returns whether all did.
   */
  template <typename Apply>
  bool _expectOnEach(
      const std::string& label,
      const std::string& expected,
      const Apply& apply) {
    bool all = true;
    for (size_t i = 0; i < replicas_.size(); ++i) {
      const std::string result = apply(replicas_[i].get());
      const bool matched = result.starts_with(expected);
      EXPECT_TRUE(matched) << label << " on replica " << i << " at seed "
                           << seed_ << " step " << stepCount_ << ": expected "
                           << expected << " got " << result;
      all = all && matched;
    }
    return all;
  }

  std::mt19937_64 rng_;
  uint64_t seed_ = 0;
  uint64_t stepCount_ = 0;
  std::vector<Sweep> sweeps_;
  std::vector<std::unique_ptr<DeterministicMultiQueue>> replicas_;
  int64_t now_ = kStartUnixMicros;
  uint64_t idCounter_ = 0;
  std::vector<HandedOut> handedOut_;
  std::vector<ChildRef> children_;
  std::vector<std::vector<ChildRef>> scatteredPairs_;
  bool deletedQueues_[kJobCount][kQueuesPerJob] = {};
  Coverage coverage_;
};

/** Sets the gatherer child outcome epoch capacity for one test. */
class ScopedOutcomeCapacity final {
 public:
  explicit ScopedOutcomeCapacity(const int32_t capacity)
      : previous_(FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity) {
    FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity = capacity;
  }
  ~ScopedOutcomeCapacity() {
    FLAGS_braft_opnet_state_machine_gatherer_child_outcome_capacity = previous_;
  }
  ScopedOutcomeCapacity(const ScopedOutcomeCapacity&) = delete;
  ScopedOutcomeCapacity& operator=(const ScopedOutcomeCapacity&) = delete;

 private:
  int32_t previous_;
};

// (a) Invariant (iii): over randomized histories the indexed sweep and the
// full scan leave identical state and return identical results.
TEST(ExpiryIndexDifferentialTest, test_indexedSweepMatchesFullScan) {
  const ScopedOutcomeCapacity capacity(kChildOutcomeEpochCapacity);
  Coverage total;
  for (int seed = 1; seed <= kSeedCount; ++seed) {
    SCOPED_TRACE(absl::StrCat("seed ", seed));
    HistoryDriver driver(
        static_cast<uint64_t>(seed),
        {HistoryDriver::Sweep::kIndexed, HistoryDriver::Sweep::kFullScan});
    driver.checkAgreement("setup");
    for (int step = 0; step < kStepsPerSeed; ++step) {
      driver.step();
      if (testing::Test::HasFailure()) {
        FAIL() << "seed " << seed << " step " << step;
      }
    }
    total.add(driver.coverage());
  }
  std::printf("coverage: %s\n", total.toString().c_str());
  EXPECT_GT(total.parentExpiryScanTicks, 0);
  EXPECT_GT(total.childOnlyExpiryTicks, 0);
  EXPECT_GT(total.outcomeRotationTicks, 0);
  EXPECT_GT(total.queueOrderDisagreementTicks, 0);
  EXPECT_GT(total.nackedMessages, 0);
  EXPECT_GT(total.sweepDropsByKind[static_cast<int>(QueueKind::kPlain)], 0);
  EXPECT_GT(
      total.sweepDropsByKind[static_cast<int>(QueueKind::kPromiseTask)], 0);
  EXPECT_GT(total.sweepDropsByKind[static_cast<int>(QueueKind::kCall)], 0);
  EXPECT_GT(total.deliveryQueueRequeueTicks, 0);
  EXPECT_GT(total.extendAckSuccesses, 0);
  EXPECT_GT(total.nonZeroGraces, 0);
  EXPECT_GT(total.plainQueueDeletes, 0);
  EXPECT_GT(total.plainQueueDeletesWithPending, 0);
  EXPECT_GT(total.plainQueueRecreates, 0);
  EXPECT_GT(total.deliveryQueueDeleteRefusals, 0);
  EXPECT_GT(total.restoresOverPopulated, 0);
  EXPECT_GT(total.promiseCreates, 0);
  EXPECT_GT(total.callCreates, 0);
}

// (c) A replica restored from a snapshot mid-history rebuilds its indexes
// and then sweeps exactly as the live one does.
TEST(ExpiryIndexDifferentialTest, test_restoredReplicaMatchesLiveReplica) {
  const ScopedOutcomeCapacity capacity(kChildOutcomeEpochCapacity);
  for (int seed = 101; seed <= 108; ++seed) {
    SCOPED_TRACE(absl::StrCat("seed ", seed));
    HistoryDriver driver(
        static_cast<uint64_t>(seed), {HistoryDriver::Sweep::kIndexed});
    for (int step = 0; step < kStepsPerSeed / 2; ++step) {
      driver.step();
    }
    ASSERT_FALSE(testing::Test::HasFailure());
    driver.addRestoredReplica(HistoryDriver::Sweep::kIndexed);
    ASSERT_FALSE(testing::Test::HasFailure());
    // And over a multi-queue already populated by a different history: its
    // indexes point into the state the restore replaces.
    HistoryDriver other(
        static_cast<uint64_t>(seed) + 1000, {HistoryDriver::Sweep::kIndexed});
    for (int step = 0; step < kStepsPerSeed / 2; ++step) {
      other.step();
    }
    ASSERT_FALSE(testing::Test::HasFailure());
    driver.addRestoredReplica(HistoryDriver::Sweep::kIndexed, other.takeReplica());
    ASSERT_FALSE(testing::Test::HasFailure());
    for (int step = 0; step < kStepsPerSeed / 2; ++step) {
      driver.step();
      if (testing::Test::HasFailure()) {
        FAIL() << "seed " << seed << " step after restore " << step;
      }
    }
    EXPECT_GT(driver.coverage().nackedMessages, 0);
  }
}

/**
 * Builds one job with `queueCount` queues, each holding one handed-out
 * message, and a gatherer with `ticketCount` parent tickets of two children
 * each, every expiry far in the future.
 */
void buildIdleState(
    DeterministicMultiQueue* multiQueue,
    const int queueCount,
    const int ticketCount) {
  const std::string job = uuid(0x10000000, 1);
  expectOk(multiQueue->createJobId(job, kConnectionIdKey), "job");
  expectOk(multiQueue->createNodeId(uuid(0x31000000, 1), job), "node");
  constexpr int64_t kFarAckWindowMillis = 1'000'000;
  for (int queue = 0; queue < queueCount; ++queue) {
    const std::string queueKey = uuid(0x20000000, queue);
    expectOk(
        multiQueue->createQueue(job, queueKey, kFarAckWindowMillis), "queue");
    expectOk(
        multiQueue->createConnection(
            uuid(0x51000000, queue),
            uuid(0x31000000, 1),
            job,
            queueKey,
            ConnectionType::kProducer),
        "producer");
    expectOk(
        multiQueue->createConnection(
            uuid(0x52000000, queue),
            uuid(0x31000000, 1),
            job,
            queueKey,
            ConnectionType::kConsumer),
        "consumer");
    expectOk(
        multiQueue->enqueue(
            uuid(0x51000000, queue),
            DeterministicQueue::Message{
                .messageId = uuid(0x40000000, queue),
                .payload = "payload",
                .deadlineUnixMicros = std::nullopt,
                .traceId = std::nullopt,
            }),
        "enqueue");
    ASSERT_TRUE(
        multiQueue->dequeue(uuid(0x52000000, queue), kStartUnixMicros, 0).ok());
  }
  const DeterministicMultiQueue::GathererKey gatherer{
      .jobId = job,
      .gathererId = uuid(0x60000000, 1),
  };
  expectOk(
      multiQueue->createGatherer(gatherer, {"left", "right"}, 1000, 1000),
      "gatherer");
  const int64_t farExpiry = kStartUnixMicros + (1'000'000 * kMicrosPerMilli);
  for (int ticket = 0; ticket < ticketCount; ++ticket) {
    const std::string masterId = uuid(0x41000000, ticket);
    expectOk(
        multiQueue->createGathererParentTicket(
            gatherer,
            masterId,
            {"left", "right"},
            DeterministicQueue::Message{
                .messageId = masterId,
                .payload = "master",
                .deadlineUnixMicros = std::nullopt,
                .traceId = std::nullopt,
            },
            farExpiry + ticket),
        "parent ticket");
    for (int subport = 0; subport < 2; ++subport) {
      expectOk(
          multiQueue->createGathererChildTicket(
              gatherer,
              uuid(0x71000000, (ticket * 2) + subport),
              masterId,
              subportName(subport),
              farExpiry + ticket),
          "child ticket");
    }
  }
}

/** The visit count of one idle tick over state of the given size. */
uint64_t idleTickVisits(const int queueCount, const int ticketCount) {
  DeterministicMultiQueue multiQueue;
  buildIdleState(&multiQueue, queueCount, ticketCount);
  const absl::StatusOr<uint64_t> nacked = folly::coro::blockingWait(
      multiQueue.co_nackExpired(kStartUnixMicros + kMicrosPerMilli));
  EXPECT_TRUE(nacked.ok()) << nacked.status();
  EXPECT_EQ(nacked.value_or(1), 0);
  EXPECT_TRUE(multiQueue.checkExpiryIndexesForTest().ok());
  return multiQueue.lastNackExpiredVisitCount();
}

// (b) An idle tick costs one peek per owner index, however much state there
// is: the visit count is the same at 1x and 10x queues and tickets.
TEST(ExpiryIndexDifferentialTest, test_idleTickWorkIsFlatAsStateGrows) {
  const uint64_t small = idleTickVisits(20, 20);
  const uint64_t large = idleTickVisits(200, 200);
  std::printf(
      "idle tick visits: 20 queues and tickets=%llu, 200=%llu\n",
      static_cast<unsigned long long>(small),
      static_cast<unsigned long long>(large));
  EXPECT_LE(small, 2);
  EXPECT_EQ(large, small);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
