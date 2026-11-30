// Declared KV stores on the real state machine. Every test drives the real
// DeterministicMultiQueueStateMachine with MultiQueueCommand entries at
// explicit Raft log indexes, the way the braft adapter applies them, over a
// real job, real nodes, real Promise namespaces and real KV bindings. Snapshots
// are the machine's own, restored into a fresh machine; a corrupt snapshot is
// a real one with one field edited.

#include <cstdint>
#include <functional>
#include <memory>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/message.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/state_machine_interface.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/kv_store_table.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/promise_arena.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

// Multi-queue design §6.1: every job carries a 32-byte connection-ID key.
constexpr absl::string_view kConnectionIdKey =
    "0123456789abcdef0123456789abcdef";
constexpr int64_t kAckWindowMillis = 1000;
constexpr char kJob[] = "10000000-0000-4000-8000-0000000000a1";
constexpr char kNamespace[] = "60000000-0000-4000-8000-0000000000a1";
constexpr char kOtherNamespace[] = "60000000-0000-4000-8000-0000000000b1";
// Two replicas of one operator share kNamespace; kNodeC is another operator.
constexpr char kNodeA[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kNodeB[] = "30000000-0000-4000-8000-0000000000a2";
constexpr char kNodeC[] = "30000000-0000-4000-8000-0000000000b1";
// A node in no Promise namespace.
constexpr char kNodeD[] = "30000000-0000-4000-8000-0000000000d1";
// KV handles: "threads" on A and B, "other" on A, "threads" on C.
constexpr char kKvA[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kKvB[] = "50000000-0000-4000-8000-0000000000a2";
constexpr char kKvAOther[] = "50000000-0000-4000-8000-0000000000a3";
constexpr char kKvC[] = "50000000-0000-4000-8000-0000000000b1";
// A task queue consumer of node A: a binding that is not a KV handle.
constexpr char kTaskConsumerA[] = "50000000-0000-4000-8000-0000000000c1";
constexpr char kThreads[] = "threads";

MultiQueueCommand createJob(const std::string& jobId) {
  MultiQueueCommand command;
  command.mutable_create_job_id()->set_job_id(jobId);
  command.mutable_create_job_id()->set_connection_id_key(
      std::string(kConnectionIdKey));
  return command;
}

MultiQueueCommand createNode(const std::string& nodeId) {
  MultiQueueCommand command;
  command.mutable_create_node_id()->set_node_id(nodeId);
  command.mutable_create_node_id()->set_job_id(kJob);
  return command;
}

MultiQueueCommand createNamespace(
    const std::string& namespaceId,
    const std::vector<std::string>& nodeIds) {
  MultiQueueCommand command;
  MultiQueueCreatePromiseNamespaceCommand* create =
      command.mutable_create_promise_namespace();
  create->set_job_id(kJob);
  create->set_namespace_id(namespaceId);
  for (const std::string& nodeId : nodeIds) {
    create->add_node_ids(nodeId);
  }
  create->set_pending_ack_max_duration_millis(kAckWindowMillis);
  return command;
}

MultiQueueCommand kvBind(
    const std::string& connectionId,
    const std::string& nodeId,
    const std::string& kvName) {
  MultiQueueCommand command;
  MultiQueueCreateConnectionCommand* create = command.mutable_create_connection();
  create->set_connection_id(connectionId);
  create->set_node_id(nodeId);
  create->set_connection_type(MultiQueueConnectionType::KV);
  create->set_kv_name(kvName);
  create->set_kv_job_id(kJob);
  return command;
}

MultiQueueCommand taskConsumerBind() {
  MultiQueueCommand command;
  MultiQueueCreateConnectionCommand* create = command.mutable_create_connection();
  create->set_connection_id(kTaskConsumerA);
  create->set_node_id(kNodeA);
  create->set_connection_type(MultiQueueConnectionType::CONSUMER);
  create->mutable_queue_key()->set_job_id(kJob);
  create->mutable_queue_key()->set_queue_id(PromiseArena::taskQueueIdFromKey(
      PromiseNamespaceKey{.jobId = kJob, .namespaceId = kNamespace}));
  return command;
}

// The limits a leader copies from the default flags.
MultiQueueKvLimits defaultLimits() {
  MultiQueueKvLimits limits;
  limits.set_max_value_bytes(1048576);
  limits.set_max_keys_per_store(100000);
  limits.set_max_key_bytes(512);
  return limits;
}

MultiQueueKvCommand kvCommand(
    const std::string& connectionId,
    const std::string& key,
    const std::string& value,
    const uint64_t expectedVersion,
    const MultiQueueKvLimits& limits) {
  MultiQueueKvCommand command;
  command.set_connection_id(connectionId);
  command.set_key(key);
  command.set_value(value);
  command.set_expected_version(expectedVersion);
  *command.mutable_limits() = limits;
  return command;
}

MultiQueueCommand kvCreate(
    const std::string& connectionId,
    const std::string& key,
    const std::string& value,
    const MultiQueueKvLimits& limits = defaultLimits()) {
  MultiQueueCommand command;
  *command.mutable_kv_create_if_absent() =
      kvCommand(connectionId, key, value, 0, limits);
  return command;
}

MultiQueueCommand kvCas(
    const std::string& connectionId,
    const std::string& key,
    const uint64_t expectedVersion,
    const std::string& value,
    const MultiQueueKvLimits& limits = defaultLimits()) {
  MultiQueueCommand command;
  *command.mutable_kv_compare_and_set() =
      kvCommand(connectionId, key, value, expectedVersion, limits);
  return command;
}

MultiQueueCommand kvDelete(
    const std::string& connectionId,
    const std::string& key,
    const uint64_t expectedVersion) {
  MultiQueueCommand command;
  *command.mutable_kv_delete() =
      kvCommand(connectionId, key, "", expectedVersion, defaultLimits());
  return command;
}

MultiQueueKvGetRequest getRequest(
    const std::string& connectionId,
    const std::string& key) {
  MultiQueueKvGetRequest request;
  request.set_connection_id(connectionId);
  request.set_key(key);
  return request;
}

MultiQueueKvListRequest listRequest(
    const std::string& connectionId,
    const std::string& prefix,
    const uint32_t limit,
    const std::string& pageToken = "") {
  MultiQueueKvListRequest request;
  request.set_connection_id(connectionId);
  request.set_prefix(prefix);
  request.set_limit(limit);
  request.set_page_token(pageToken);
  return request;
}

/**
 * One replica: the real state machine, applying each entry at the next Raft
 * log index as braft would.
 */
class Replica {
 public:
  /** Applies `command` at the next log index and returns its result. */
  MultiQueueResult apply(const MultiQueueCommand& command) {
    return applyAt(command, ++lastLogIndex_);
  }

  /** Applies `command` at `logIndex`; the apply itself must succeed. */
  MultiQueueResult applyAt(const MultiQueueCommand& command, const int64_t logIndex) {
    lastLogIndex_ = logIndex;
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> result =
        machine_.apply(command, logIndex);
    EXPECT_TRUE(result.ok()) << result.status();
    if (!result.ok()) {
      return MultiQueueResult();
    }
    return *static_cast<const MultiQueueResult*>(result->get());
  }

  int64_t lastLogIndex() const {
    return lastLogIndex_;
  }

  MultiQueueSnapshotState snapshot() const {
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
        machine_.buildSnapshot();
    EXPECT_TRUE(snapshot.ok()) << snapshot.status();
    if (!snapshot.ok()) {
      return MultiQueueSnapshotState();
    }
    return *static_cast<const MultiQueueSnapshotState*>(snapshot->get());
  }

  /**
   * Restores `snapshot`, taken at `snapshotLogIndex`; later entries continue
   * from that index, as braft continues the log after a snapshot.
   */
  absl::Status restore(
      const MultiQueueSnapshotState& snapshot,
      const int64_t snapshotLogIndex) {
    const absl::Status status = machine_.restoreSnapshot(snapshot);
    if (status.ok()) {
      lastLogIndex_ = snapshotLogIndex;
    }
    return status;
  }

  DeterministicMultiQueueStateMachine& machine() {
    return machine_;
  }

 private:
  DeterministicMultiQueueStateMachine machine_;
  int64_t lastLogIndex_ = 0;
};

void expectOk(const MultiQueueResult& result) {
  EXPECT_EQ(result.code(), MultiQueueResult::OK) << result.DebugString();
}

// The job, both namespaces, the four KV handles and the task consumer.
void buildCluster(Replica* replica) {
  expectOk(replica->apply(createJob(kJob)));
  for (const char* node : {kNodeA, kNodeB, kNodeC, kNodeD}) {
    expectOk(replica->apply(createNode(node)));
  }
  expectOk(replica->apply(createNamespace(kNamespace, {kNodeA, kNodeB})));
  expectOk(replica->apply(createNamespace(kOtherNamespace, {kNodeC})));
  expectOk(replica->apply(kvBind(kKvA, kNodeA, kThreads)));
  expectOk(replica->apply(kvBind(kKvB, kNodeB, kThreads)));
  expectOk(replica->apply(kvBind(kKvAOther, kNodeA, "other")));
  expectOk(replica->apply(kvBind(kKvC, kNodeC, kThreads)));
  expectOk(replica->apply(taskConsumerBind()));
}

std::string serialized(const MultiQueueSnapshotState& snapshot) {
  std::string bytes;
  EXPECT_TRUE(snapshot.SerializeToString(&bytes));
  return bytes;
}

// createIfAbsent writes at the entry's log index; a second create of the
// key is ALREADY_EXISTS with the current version and changes nothing.
TEST(KvStoreTest, test_createIfAbsentVersionIsTheLogIndexAndRefusesAPresentKey) {
  Replica replica;
  buildCluster(&replica);

  const MultiQueueResult created =
      replica.apply(kvCreate(kKvA, "t1/default", "checkpoint-1"));
  expectOk(created);
  const uint64_t createIndex = static_cast<uint64_t>(replica.lastLogIndex());
  EXPECT_EQ(created.kv().version(), createIndex);

  const MultiQueueResult again =
      replica.apply(kvCreate(kKvA, "t1/default", "checkpoint-2"));
  EXPECT_EQ(again.code(), MultiQueueResult::ALREADY_EXISTS) << again.DebugString();
  EXPECT_TRUE(again.kv().found());
  EXPECT_EQ(again.kv().current_version(), createIndex);

  const MultiQueueResult read =
      replica.machine().kvGet(getRequest(kKvA, "t1/default"));
  expectOk(read);
  EXPECT_TRUE(read.kv().found());
  EXPECT_EQ(read.kv().value(), "checkpoint-1");
  EXPECT_EQ(read.kv().version(), createIndex);

  const MultiQueueResult absent =
      replica.machine().kvGet(getRequest(kKvA, "t2/default"));
  expectOk(absent);
  EXPECT_FALSE(absent.kv().found());
  EXPECT_EQ(absent.kv().version(), 0u);
}

// compareAndSet succeeds only against the current version; an absent key
// matches no version; a success moves the version to the entry's index.
TEST(KvStoreTest, test_compareAndSetSucceedsOnlyOnTheCurrentVersion) {
  Replica replica;
  buildCluster(&replica);

  const MultiQueueResult missing = replica.apply(kvCas(kKvA, "t1", 1, "v"));
  EXPECT_EQ(missing.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_FALSE(missing.kv().found());
  EXPECT_EQ(missing.kv().current_version(), 0u);
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvA, "t1")).kv().found());

  expectOk(replica.apply(kvCreate(kKvA, "t1", "v1")));
  const uint64_t v1 = static_cast<uint64_t>(replica.lastLogIndex());

  const MultiQueueResult stale = replica.apply(kvCas(kKvA, "t1", v1 + 100, "x"));
  EXPECT_EQ(stale.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_TRUE(stale.kv().found());
  EXPECT_EQ(stale.kv().current_version(), v1);

  const MultiQueueResult swapped = replica.apply(kvCas(kKvA, "t1", v1, "v2"));
  expectOk(swapped);
  const uint64_t v2 = static_cast<uint64_t>(replica.lastLogIndex());
  EXPECT_EQ(swapped.kv().version(), v2);
  EXPECT_GT(v2, v1);

  // The superseded writer's CAS with the old version now fails.
  const MultiQueueResult superseded = replica.apply(kvCas(kKvA, "t1", v1, "v3"));
  EXPECT_EQ(superseded.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(superseded.kv().current_version(), v2);

  const MultiQueueResult read = replica.machine().kvGet(getRequest(kKvA, "t1"));
  EXPECT_EQ(read.kv().value(), "v2");
  EXPECT_EQ(read.kv().version(), v2);

  // expected_version 0 is no version.
  EXPECT_EQ(
      replica.apply(kvCas(kKvA, "t1", 0, "v4")).code(),
      MultiQueueResult::INVALID_ARGUMENT);
}

// delete is conditional on the version and removes the key.
TEST(KvStoreTest, test_deleteIsConditionalOnTheVersion) {
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(kvCreate(kKvA, "t1", "v1")));
  const uint64_t v1 = static_cast<uint64_t>(replica.lastLogIndex());

  const MultiQueueResult wrong = replica.apply(kvDelete(kKvA, "t1", v1 + 1));
  EXPECT_EQ(wrong.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(wrong.kv().current_version(), v1);
  EXPECT_TRUE(replica.machine().kvGet(getRequest(kKvA, "t1")).kv().found());

  expectOk(replica.apply(kvDelete(kKvA, "t1", v1)));
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvA, "t1")).kv().found());
  // The emptied store stays: it lives until its job is deleted.
  const MultiQueueSnapshotState emptied = replica.snapshot();
  ASSERT_EQ(
      emptied.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(), 3);
  for (const MultiQueueKvStoreSnapshotEntry& store :
       emptied.kv_stores_sorted_by_job_id_namespace_id_and_kv_name()) {
    EXPECT_EQ(store.entries_sorted_by_key_size(), 0) << store.DebugString();
  }

  const MultiQueueResult gone = replica.apply(kvDelete(kKvA, "t1", v1));
  EXPECT_EQ(gone.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_FALSE(gone.kv().found());

  MultiQueueCommand withValue = kvDelete(kKvA, "t1", v1);
  withValue.mutable_kv_delete()->set_value("x");
  EXPECT_EQ(replica.apply(withValue).code(), MultiQueueResult::INVALID_ARGUMENT);
}

// A key deleted and created again gets a new, higher version, so a writer
// holding the first version cannot overwrite the second value (no ABA).
TEST(KvStoreTest, test_versionsAreUniqueAcrossDeleteAndRecreate) {
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(kvCreate(kKvA, "t1", "same")));
  const uint64_t first = static_cast<uint64_t>(replica.lastLogIndex());
  expectOk(replica.apply(kvDelete(kKvA, "t1", first)));
  const MultiQueueResult recreated = replica.apply(kvCreate(kKvA, "t1", "same"));
  expectOk(recreated);
  EXPECT_GT(recreated.kv().version(), first);

  const MultiQueueResult aba = replica.apply(kvCas(kKvA, "t1", first, "stale"));
  EXPECT_EQ(aba.code(), MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(aba.kv().current_version(), recreated.kv().version());
  EXPECT_EQ(
      replica.apply(kvDelete(kKvA, "t1", first)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvA, "t1")).kv().value(), "same");
}

// Replicas of one operator share its namespace's KV; another KV name and
// another namespace are separate stores.
TEST(KvStoreTest, test_kvIsSharedByTheNamespaceAndScopedToItsName) {
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(kvCreate(kKvA, "t1", "from-a")));
  const uint64_t version = static_cast<uint64_t>(replica.lastLogIndex());

  const MultiQueueResult fromB = replica.machine().kvGet(getRequest(kKvB, "t1"));
  EXPECT_TRUE(fromB.kv().found());
  EXPECT_EQ(fromB.kv().value(), "from-a");
  EXPECT_EQ(fromB.kv().version(), version);
  expectOk(replica.apply(kvCas(kKvB, "t1", version, "from-b")));
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvA, "t1")).kv().value(), "from-b");

  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvAOther, "t1")).kv().found());
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvC, "t1")).kv().found());
  expectOk(replica.apply(kvCreate(kKvC, "t1", "from-c")));
  expectOk(replica.apply(kvCreate(kKvAOther, "t1", "other")));
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvA, "t1")).kv().value(), "from-b");
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvC, "t1")).kv().value(), "from-c");
}

// KV operations are admitted only on a KV binding: a queue binding of the
// same node is FAILED_PRECONDITION, an unknown handle NOT_FOUND, and neither
// changes state.
TEST(KvStoreTest, test_kvOperationsOnABindingThatIsNotKvAreRefused) {
  Replica replica;
  buildCluster(&replica);
  const std::string before = serialized(replica.snapshot());

  for (const MultiQueueCommand& command :
       {kvCreate(kTaskConsumerA, "t1", "v"), kvCas(kTaskConsumerA, "t1", 1, "v"),
        kvDelete(kTaskConsumerA, "t1", 1)}) {
    const MultiQueueResult refused = replica.apply(command);
    EXPECT_EQ(refused.code(), MultiQueueResult::FAILED_PRECONDITION)
        << refused.DebugString();
  }
  const std::string unknown = "50000000-0000-4000-8000-0000000000ff";
  EXPECT_EQ(
      replica.apply(kvCreate(unknown, "t1", "v")).code(),
      MultiQueueResult::NOT_FOUND);
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kTaskConsumerA, "t1")).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(
      replica.machine().kvList(listRequest(kTaskConsumerA, "", 0)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(unknown, "t1")).code(),
      MultiQueueResult::NOT_FOUND);

  EXPECT_EQ(serialized(replica.snapshot()), before);
}

constexpr char kGathererId[] = "80000000-0000-4000-8000-0000000000a1";
constexpr char kScattererId[] = "80000000-0000-4000-8000-0000000000b1";

MultiQueueCommand createGatherer() {
  MultiQueueCommand command;
  MultiQueueCreateGathererCommand* create = command.mutable_create_gatherer();
  create->mutable_gatherer_key()->set_job_id(kJob);
  create->mutable_gatherer_key()->set_gatherer_id(kGathererId);
  create->add_subport_names("alpha");
  create->set_default_timeout_millis(5000);
  create->set_pending_ack_max_duration_millis(kAckWindowMillis);
  return command;
}

// A scatterer whose one subport, "alpha", links to `childLinkRef`.
MultiQueueCommand createScatterer(const std::string& childLinkRef) {
  MultiQueueCommand command;
  MultiQueueCreateScattererCommand* create = command.mutable_create_scatterer();
  create->mutable_scatterer_key()->set_job_id(kJob);
  create->mutable_scatterer_key()->set_scatterer_id(kScattererId);
  create->mutable_gatherer_key()->set_job_id(kJob);
  create->mutable_gatherer_key()->set_gatherer_id(kGathererId);
  create->set_default_timeout_millis(5000);
  MultiQueueScatterSubportBinding* binding = create->add_subport_bindings();
  binding->set_subport_name("alpha");
  binding->set_child_link_ref(childLinkRef);
  return command;
}

// A KV handle used as the connection of a command that is not a KV write.
struct NonKvCommandCase {
  std::string name;
  std::function<MultiQueueCommand()> build;
  // Entries applied after buildCluster and before the refused command.
  std::function<std::vector<MultiQueueCommand>()> setup =
      []() { return std::vector<MultiQueueCommand>(); };
};

class KvHandleRefusedTest : public testing::TestWithParam<NonKvCommandCase> {};

// Every command but the KV ones refuses a KV handle, and changes nothing.
TEST_P(KvHandleRefusedTest, test_nonKvCommandRefusesAKvHandle) {
  Replica replica;
  buildCluster(&replica);
  for (const MultiQueueCommand& command : GetParam().setup()) {
    expectOk(replica.apply(command));
  }
  const std::string before = serialized(replica.snapshot());
  const MultiQueueResult result = replica.apply(GetParam().build());
  EXPECT_EQ(result.code(), MultiQueueResult::FAILED_PRECONDITION)
      << result.DebugString();
  EXPECT_NE(
      result.message().find("is a KV binding; only KV operations use it"),
      std::string::npos)
      << result.message();
  EXPECT_EQ(serialized(replica.snapshot()), before);
}

INSTANTIATE_TEST_SUITE_P(
    KvStoreTest,
    KvHandleRefusedTest,
    testing::Values(
        NonKvCommandCase{
            "enqueue",
            []() {
              MultiQueueCommand command;
              command.mutable_enqueue()->set_connection_id(kKvA);
              command.mutable_enqueue()->mutable_message()->set_message_id(
                  "70000000-0000-4000-8000-0000000000a1");
              command.mutable_enqueue()->mutable_message()->set_payload("p");
              return command;
            }},
        NonKvCommandCase{
            "dequeue",
            []() {
              MultiQueueCommand command;
              command.mutable_dequeue()->set_connection_id(kKvA);
              command.mutable_dequeue()->set_server_time_unix_micros(1000000);
              return command;
            }},
        NonKvCommandCase{
            "createPromise",
            []() {
              MultiQueueCommand command;
              MultiQueueCreatePromiseCommand* create =
                  command.mutable_create_promise();
              create->set_connection_id(kKvA);
              create->set_activation_id("70000000-0000-4000-8000-0000000000b1");
              create->set_ordinal(1);
              create->set_task_spec("task");
              create->set_server_time_unix_micros(1000000);
              return command;
            }},
        NonKvCommandCase{
            "createCall",
            []() {
              MultiQueueCommand command;
              MultiQueueCreateCallCommand* create = command.mutable_create_call();
              create->set_connection_id(kKvA);
              create->set_activation_id("70000000-0000-4000-8000-0000000000c1");
              create->set_ordinal(1);
              create->set_request("request");
              create->set_server_time_unix_micros(1000000);
              return command;
            }},
        // A KV handle as a scatterer's child link is refused at
        // create_scatterer, an admission check.
        NonKvCommandCase{
            "createScatterer",
            []() { return createScatterer(kKvA); },
            []() { return std::vector<MultiQueueCommand>{createGatherer()}; }}),
    [](const testing::TestParamInfo<NonKvCommandCase>& info) {
      return info.param.name;
    });

// A child link bound as a KV handle only after its scatterer was created is
// skipped by the scatterer's lookups, as a child that is not a producer is:
// binding the scatterer succeeds and lists no queue for it.
TEST(KvStoreTest, test_scattererLookupsSkipAChildLaterBoundAsKv) {
  Replica replica;
  buildCluster(&replica);
  const std::string child = "50000000-0000-4000-8000-0000000000e2";
  expectOk(replica.apply(createGatherer()));
  expectOk(replica.apply(createScatterer(child)));
  expectOk(replica.apply(kvBind(child, kNodeA, kThreads)));

  MultiQueueCommand bindScatterer;
  MultiQueueCreateConnectionCommand* create =
      bindScatterer.mutable_create_connection();
  create->set_connection_id("50000000-0000-4000-8000-0000000000e3");
  create->set_node_id(kNodeB);
  create->set_connection_type(MultiQueueConnectionType::SCATTERER);
  create->mutable_scatterer_key()->set_job_id(kJob);
  create->mutable_scatterer_key()->set_scatterer_id(kScattererId);
  const MultiQueueResult bound = replica.apply(bindScatterer);
  expectOk(bound);
  EXPECT_EQ(bound.scatterer_queue_bindings_size(), 0) << bound.DebugString();
  // The KV handle still works as a KV handle.
  expectOk(replica.apply(kvCreate(child, "t1", "v")));
}

// A KV binding needs a node of a Promise namespace and a valid KV name, sets
// kv_name exactly with type KV, and a repeat is idempotent only when equal.
TEST(KvStoreTest, test_kvBindingRules) {
  Replica replica;
  buildCluster(&replica);
  const std::string handle = "50000000-0000-4000-8000-0000000000e1";

  EXPECT_EQ(
      replica.apply(kvBind(handle, kNodeD, kThreads)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(
      replica.apply(kvBind(handle, kNodeA, "bad/name")).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(
      replica.apply(kvBind(handle, kNodeA, std::string(129, 'k'))).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  MultiQueueCommand noName = kvBind(handle, kNodeA, "");
  EXPECT_EQ(replica.apply(noName).code(), MultiQueueResult::INVALID_ARGUMENT);
  MultiQueueCommand producerWithName = kvBind(handle, kNodeA, kThreads);
  producerWithName.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::PRODUCER);
  EXPECT_EQ(
      replica.apply(producerWithName).code(), MultiQueueResult::INVALID_ARGUMENT);
  MultiQueueCommand kvWithQueue = kvBind(handle, kNodeA, kThreads);
  *kvWithQueue.mutable_create_connection()->mutable_queue_key() =
      taskConsumerBind().create_connection().queue_key();
  EXPECT_EQ(replica.apply(kvWithQueue).code(), MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(
      replica.apply(kvCreate(handle, "t1", "v")).code(),
      MultiQueueResult::NOT_FOUND);

  expectOk(replica.apply(kvBind(kKvA, kNodeA, kThreads)));
  EXPECT_EQ(
      replica.apply(kvBind(kKvA, kNodeA, "other")).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_EQ(
      replica.apply(kvBind(kTaskConsumerA, kNodeA, kThreads)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
}

// The read snapshot (buildReadSnapshot, what the service's reads inspect)
// leaves the KV stores and their high-water mark out; the Raft snapshot
// (buildSnapshot) keeps them.
TEST(KvStoreTest, test_readSnapshotLeavesTheKvStoresOut) {
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(kvCreate(kKvA, "t1", std::string(1 << 20, 'v'))));
  const DeterministicMultiQueueStateMachine& machine = replica.machine();
  const auto kvStoreCount = [](const google::protobuf::Message& message) {
    const auto& snapshot = static_cast<const MultiQueueSnapshotState&>(message);
    return snapshot.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size();
  };

  const auto full = machine.buildSnapshot();
  ASSERT_TRUE(full.ok()) << full.status();
  EXPECT_EQ(kvStoreCount(**full), 3);
  const auto withoutKv = machine.buildSnapshot(
      DeterministicMultiQueue::SnapshotScope::kWithoutKvStores);
  ASSERT_TRUE(withoutKv.ok()) << withoutKv.status();
  EXPECT_EQ(kvStoreCount(**withoutKv), 0);
  EXPECT_EQ(
      static_cast<const MultiQueueSnapshotState&>(**withoutKv)
          .kv_version_high_water(),
      0u);
  EXPECT_LT((*withoutKv)->ByteSizeLong(), 1u << 20);
  const auto read = machine.buildReadSnapshot();
  ASSERT_TRUE(read.ok()) << read.status();
  EXPECT_EQ(serialized(static_cast<const MultiQueueSnapshotState&>(**read)),
            serialized(static_cast<const MultiQueueSnapshotState&>(**withoutKv)));
  // Through the interface too, as the read service calls it.
  const lumesof::braft_utils::IDeterministicStateMachine& asInterface = machine;
  const auto readViaInterface = asInterface.buildReadSnapshot();
  ASSERT_TRUE(readViaInterface.ok()) << readViaInterface.status();
  EXPECT_EQ(kvStoreCount(**readViaInterface), 0);
  const auto after = asInterface.buildSnapshot();
  ASSERT_TRUE(after.ok()) << after.status();
  EXPECT_EQ(kvStoreCount(**after), 3);
  EXPECT_EQ(serialized(replica.snapshot()), serialized(
      static_cast<const MultiQueueSnapshotState&>(**full)));
}

// The KV read barrier (substrate design §7, §17) is a no-op entry: it
// answers OK, fenced or not, and leaves every snapshot byte as it was, the
// KV version high-water mark included.
TEST(KvStoreTest, test_readBarrierChangesNothing) {
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(kvCreate(kKvA, "t1", "v1")));
  MultiQueueCommand barrier;
  barrier.mutable_read_barrier();

  const std::string before = serialized(replica.snapshot());
  expectOk(replica.apply(barrier));
  expectOk(replica.apply(barrier));
  EXPECT_EQ(serialized(replica.snapshot()), before);

  MultiQueueCommand fence;
  fence.mutable_mutation_fence()->set_hibernation_id(
      "90000000-0000-4000-8000-0000000000a1");
  fence.mutable_mutation_fence()->set_generation(1);
  fence.mutable_mutation_fence()->set_mode(MultiQueueMutationFenceCommand::SET);
  expectOk(replica.apply(fence));
  const std::string fenced = serialized(replica.snapshot());
  expectOk(replica.apply(barrier));
  EXPECT_EQ(serialized(replica.snapshot()), fenced);
  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, "t2", "v")).code(),
      MultiQueueResult::UNAVAILABLE);
}

// A KV binding names its job, and only that job's nodes bind in it: a bind
// naming another job's node is refused before anything changes, as for the
// other binds; a bind naming no job is malformed.
TEST(KvStoreTest, test_kvBindingRefusesANodeOfAnotherJob) {
  constexpr char kOtherJob[] = "10000000-0000-4000-8000-0000000000b2";
  constexpr char kOtherJobNode[] = "30000000-0000-4000-8000-0000000000e2";
  Replica replica;
  buildCluster(&replica);
  expectOk(replica.apply(createJob(kOtherJob)));
  MultiQueueCommand otherNode = createNode(kOtherJobNode);
  otherNode.mutable_create_node_id()->set_job_id(kOtherJob);
  expectOk(replica.apply(otherNode));
  const std::string handle = "50000000-0000-4000-8000-0000000000e3";
  const std::string before = serialized(replica.snapshot());

  // kOtherJob with node A of kJob, then kJob with kOtherJob's node.
  MultiQueueCommand namesOtherJob = kvBind(handle, kNodeA, kThreads);
  namesOtherJob.mutable_create_connection()->set_kv_job_id(kOtherJob);
  const MultiQueueResult refused = replica.apply(namesOtherJob);
  EXPECT_EQ(refused.code(), MultiQueueResult::FAILED_PRECONDITION)
      << refused.DebugString();
  EXPECT_TRUE(absl::StrContains(
      refused.message(),
      absl::StrCat("node_id=", kNodeA, " is not a node of job_id=", kOtherJob)))
      << refused.message();
  EXPECT_EQ(
      replica.apply(kvBind(handle, kOtherJobNode, kThreads)).code(),
      MultiQueueResult::FAILED_PRECONDITION);
  MultiQueueCommand noJob = kvBind(handle, kNodeA, kThreads);
  noJob.mutable_create_connection()->clear_kv_job_id();
  EXPECT_EQ(replica.apply(noJob).code(), MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(serialized(replica.snapshot()), before);
  EXPECT_EQ(
      replica.apply(kvCreate(handle, "t1", "v")).code(),
      MultiQueueResult::NOT_FOUND);
}

// Every limit refuses with no state change; a full KV still accepts writes to
// its existing keys; limits above the hard ceilings are refused.
TEST(KvStoreTest, test_limitsRefuseWithoutChangingState) {
  Replica replica;
  buildCluster(&replica);
  MultiQueueKvLimits limits;
  limits.set_max_value_bytes(8);
  limits.set_max_keys_per_store(2);
  limits.set_max_key_bytes(4);

  expectOk(replica.apply(kvCreate(kKvA, "k1", "12345678", limits)));
  const uint64_t k1 = static_cast<uint64_t>(replica.lastLogIndex());
  expectOk(replica.apply(kvCreate(kKvA, "k2", "", limits)));
  MultiQueueSnapshotState before = replica.snapshot();

  const std::vector<std::pair<MultiQueueCommand, MultiQueueResult::Code>> refused = {
      {kvCreate(kKvA, "k3", "x", limits), MultiQueueResult::RESOURCE_EXHAUSTED},
      {kvCreate(kKvA, "k3", "123456789", limits), MultiQueueResult::INVALID_ARGUMENT},
      {kvCas(kKvA, "k1", k1, "123456789", limits), MultiQueueResult::INVALID_ARGUMENT},
      {kvCreate(kKvA, "kkkkk", "x", limits), MultiQueueResult::INVALID_ARGUMENT},
      {kvCreate(kKvA, "", "x", limits), MultiQueueResult::INVALID_ARGUMENT},
  };
  for (const auto& [command, code] : refused) {
    const MultiQueueResult result = replica.apply(command);
    EXPECT_EQ(result.code(), code) << command.DebugString() << result.DebugString();
  }
  MultiQueueKvLimits aboveCeiling = defaultLimits();
  aboveCeiling.set_max_value_bytes(KvStoreTable::kMaxValueBytesCeiling + 1);
  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, "k9", "x", aboveCeiling)).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  aboveCeiling = defaultLimits();
  aboveCeiling.set_max_keys_per_store(KvStoreTable::kMaxKeysPerStoreCeiling + 1);
  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, "k9", "x", aboveCeiling)).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  aboveCeiling = defaultLimits();
  aboveCeiling.set_max_key_bytes(KvStoreTable::kMaxKeyBytesCeiling + 1);
  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, "k9", "x", aboveCeiling)).code(),
      MultiQueueResult::INVALID_ARGUMENT);

  EXPECT_EQ(serialized(replica.snapshot()), serialized(before));

  // Full, but an existing key still changes; another KV is not full.
  expectOk(replica.apply(kvCas(kKvA, "k1", k1, "abc", limits)));
  expectOk(replica.apply(kvCreate(kKvAOther, "k3", "x", limits)));
  // Limits of 0 mean the ceilings.
  expectOk(replica.apply(kvCreate(kKvC, std::string(2000, 'k'),
                                  std::string(2 * 1048576, 'v'),
                                  MultiQueueKvLimits())));
}

// A lowered key limit binds new keys only: compare-and-set and delete of a key
// created under a larger limit check the hard ceiling.
TEST(KvStoreTest, test_loweredKeyLimitStillAllowsCasAndDeleteOfExistingKeys) {
  Replica replica;
  buildCluster(&replica);
  const std::string longKey(500, 'k');
  expectOk(replica.apply(kvCreate(kKvA, longKey, "v1")));
  const uint64_t created = static_cast<uint64_t>(replica.lastLogIndex());

  MultiQueueKvLimits lowered = defaultLimits();
  lowered.set_max_key_bytes(256);
  const MultiQueueResult swapped =
      replica.apply(kvCas(kKvA, longKey, created, "v2", lowered));
  expectOk(swapped);
  MultiQueueCommand remove;
  *remove.mutable_kv_delete() =
      kvCommand(kKvA, longKey, "", swapped.kv().version(), lowered);
  expectOk(replica.apply(remove));
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvA, longKey)).kv().found());

  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, std::string(300, 'n'), "v", lowered)).code(),
      MultiQueueResult::INVALID_ARGUMENT);
}

// The value ceiling is 3 MiB: a value one byte above it is refused even with
// the value limit at 0 (the ceiling), and a value at it is accepted.
TEST(KvStoreTest, test_valueCeilingIsThreeMiB) {
  Replica replica;
  buildCluster(&replica);
  EXPECT_EQ(KvStoreTable::kMaxValueBytesCeiling, 3145728u);
  MultiQueueKvLimits ceiling = defaultLimits();
  ceiling.set_max_value_bytes(0);
  const std::string before = serialized(replica.snapshot());
  EXPECT_EQ(
      replica.apply(kvCreate(kKvA, "big", std::string(3145728 + 1, 'v'), ceiling))
          .code(),
      MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(serialized(replica.snapshot()), before);
  expectOk(replica.apply(kvCreate(kKvA, "big", std::string(3145728, 'v'), ceiling)));
}

// A KV write needs the log index of its entry: one applied with no Raft
// position is refused, and one at an index that is not above every version
// written is INTERNAL and changes nothing.
TEST(KvStoreTest, test_kvWritesNeedAGrowingLogIndex) {
  Replica replica;
  buildCluster(&replica);
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> noIndex =
      replica.machine().apply(kvCreate(kKvA, "t1", "v"), 0);
  ASSERT_TRUE(noIndex.ok()) << noIndex.status();
  EXPECT_EQ(
      static_cast<const MultiQueueResult*>(noIndex->get())->code(),
      MultiQueueResult::FAILED_PRECONDITION);
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvA, "t1")).kv().found());

  expectOk(replica.apply(kvCreate(kKvA, "t0", "v")));
  const int64_t last = replica.lastLogIndex();
  const std::string before = serialized(replica.snapshot());
  for (const int64_t stale : {last, last - 1}) {
    const MultiQueueResult repeated =
        replica.applyAt(kvCreate(kKvA, "t1", "v"), stale);
    EXPECT_EQ(repeated.code(), MultiQueueResult::INTERNAL)
        << repeated.DebugString();
  }
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvA, "t1")).kv().found());
  EXPECT_EQ(serialized(replica.snapshot()), before);
  // Entries that are not KV writes do not move the mark; the next KV write
  // takes its own index.
  expectOk(replica.applyAt(
      createNode("30000000-0000-4000-8000-0000000000f9"), last + 1));
  EXPECT_EQ(
      replica.snapshot().kv_version_high_water(), static_cast<uint64_t>(last));
  const MultiQueueResult next = replica.applyAt(kvCreate(kKvA, "t1", "v"), last + 2);
  expectOk(next);
  EXPECT_EQ(next.kv().version(), static_cast<uint64_t>(last + 2));
}

// list: key order, prefix, limit, continuation token, byte-bounded pages.
TEST(KvStoreTest, test_listIsOrderedFilteredAndPaginated) {
  Replica replica;
  buildCluster(&replica);
  for (const char* key : {"t1/c", "t2/a", "t1", "t1/a", "t1/b", "t0/z"}) {
    expectOk(replica.apply(kvCreate(kKvA, key, std::string("v-") + key)));
  }

  const MultiQueueResult first =
      replica.machine().kvList(listRequest(kKvA, "t1/", 2));
  expectOk(first);
  ASSERT_EQ(first.kv().entries_size(), 2);
  EXPECT_EQ(first.kv().entries(0).key(), "t1/a");
  EXPECT_EQ(first.kv().entries(0).value(), "v-t1/a");
  EXPECT_EQ(first.kv().entries(1).key(), "t1/b");
  EXPECT_FALSE(first.kv().next_page_token().empty());

  const MultiQueueResult second = replica.machine().kvList(
      listRequest(kKvA, "t1/", 2, first.kv().next_page_token()));
  expectOk(second);
  ASSERT_EQ(second.kv().entries_size(), 1);
  EXPECT_EQ(second.kv().entries(0).key(), "t1/c");
  EXPECT_TRUE(second.kv().next_page_token().empty());

  const MultiQueueResult all = replica.machine().kvList(listRequest(kKvA, "", 0));
  ASSERT_EQ(all.kv().entries_size(), 6);
  std::vector<std::string> keys;
  uint64_t previousVersion = 0;
  for (const MultiQueueKvEntry& entry : all.kv().entries()) {
    keys.push_back(entry.key());
    EXPECT_GT(entry.version(), 0u);
    EXPECT_NE(entry.version(), previousVersion);
    previousVersion = entry.version();
  }
  EXPECT_EQ(
      keys,
      (std::vector<std::string>{"t0/z", "t1", "t1/a", "t1/b", "t1/c", "t2/a"}));
  EXPECT_TRUE(all.kv().next_page_token().empty());

  EXPECT_EQ(
      replica.machine()
          .kvList(listRequest(kKvA, "", KvStoreTable::kMaxListLimit + 1))
          .code(),
      MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(
      replica.machine().kvList(listRequest(kKvA, "t1/", 2, "t2/a")).code(),
      MultiQueueResult::INVALID_ARGUMENT);
  EXPECT_EQ(
      replica.machine().kvList(listRequest(kKvC, "", 0)).kv().entries_size(), 0);

  // A page always holds at least one entry, however large: here a value at
  // the 3 MiB ceiling (limits 0), above the 2 MiB page bound.
  expectOk(replica.apply(kvCreate(
      kKvAOther, "huge/1",
      std::string(KvStoreTable::kMaxValueBytesCeiling, 'a'),
      MultiQueueKvLimits())));
  const MultiQueueResult huge =
      replica.machine().kvList(listRequest(kKvAOther, "huge/", 10));
  ASSERT_EQ(huge.kv().entries_size(), 1);
  EXPECT_TRUE(huge.kv().next_page_token().empty());
}

// With the default page bound (2 MiB of key and value bytes), three 900 KiB
// values make a page of two and a continuation token.
TEST(KvStoreTest, test_listPageEndsAtTheDefaultByteBound) {
  Replica replica;
  buildCluster(&replica);
  for (const char* key : {"big/1", "big/2", "big/3"}) {
    expectOk(replica.apply(kvCreate(kKvA, key, std::string(900 * 1024, 'v'))));
  }
  const MultiQueueResult first =
      replica.machine().kvList(listRequest(kKvA, "big/", 10));
  expectOk(first);
  ASSERT_EQ(first.kv().entries_size(), 2);
  EXPECT_EQ(first.kv().next_page_token(), "big/2");
  const MultiQueueResult second = replica.machine().kvList(
      listRequest(kKvA, "big/", 10, first.kv().next_page_token()));
  ASSERT_EQ(second.kv().entries_size(), 1);
  EXPECT_EQ(second.kv().entries(0).key(), "big/3");
  EXPECT_TRUE(second.kv().next_page_token().empty());
}

// Keys count toward the page bound: with a 1000-byte bound, entries with
// empty values and 300-byte keys end the page after three.
TEST(KvStoreTest, test_listPageBoundCountsKeyBytes) {
  gflags::FlagSaver flagSaver;
  FLAGS_braft_opnet_state_machine_kv_max_list_page_bytes = 1000;
  Replica replica;
  buildCluster(&replica);
  for (const char suffix : {'a', 'b', 'c', 'd', 'e'}) {
    expectOk(replica.apply(
        kvCreate(kKvA, "k/" + std::string(298, suffix), "")));
  }
  const MultiQueueResult page =
      replica.machine().kvList(listRequest(kKvA, "k/", 10));
  expectOk(page);
  ASSERT_EQ(page.kv().entries_size(), 3);
  EXPECT_EQ(page.kv().next_page_token(), "k/" + std::string(298, 'c'));
}

constexpr char kWritesKey[] = "t1/default/writes/c1/task-1";

// The KV entries a test sequence applies after buildCluster, the first at
// `firstLogIndex`, in order: (1) create "t1/default" in the shared "threads"
// KV of kNamespace; (2) create kWritesKey there (version firstLogIndex + 1);
// (3) create "t9" in kOtherNamespace's "threads"; (4) a refused create of
// "t1/default" (ALREADY_EXISTS); (5) create "x" in kNamespace's "other" KV;
// (6) a refused compare-and-set of "t1/default" with a wrong version, through
// the second replica's handle; (7) a refused delete of kWritesKey with a
// wrong version; (8) a successful delete of kWritesKey at its version
// firstLogIndex + 1; (9) a re-create of kWritesKey, at version
// firstLogIndex + 8.
std::vector<MultiQueueCommand> kvWorkload(const int64_t firstLogIndex) {
  const uint64_t writesVersion = static_cast<uint64_t>(firstLogIndex) + 1;
  return {
      kvCreate(kKvA, "t1/default", "c1"),
      kvCreate(kKvA, kWritesKey, "w1"),
      kvCreate(kKvC, "t9", "other-ns"),
      kvCreate(kKvA, "t1/default", "dup"),
      kvCreate(kKvAOther, "x", "other-kv"),
      kvCas(kKvB, "t1/default", 6, "wrong-version"),
      kvDelete(kKvA, kWritesKey, 999),
      kvDelete(kKvA, kWritesKey, writesVersion),
      kvCreate(kKvA, kWritesKey, "w2"),
  };
}

// The workload's delete and re-create happened: kWritesKey holds the
// re-created value at a version above the one it was deleted at.
void expectWorkloadRecreatedTheWritesKey(Replica* replica, const int64_t firstLogIndex) {
  const MultiQueueResult read =
      replica->machine().kvGet(getRequest(kKvA, kWritesKey));
  EXPECT_TRUE(read.kv().found());
  EXPECT_EQ(read.kv().value(), "w2");
  EXPECT_EQ(read.kv().version(), static_cast<uint64_t>(firstLogIndex) + 8);
  EXPECT_GT(read.kv().version(), static_cast<uint64_t>(firstLogIndex) + 1);
}

// Two replicas applying the same entries at the same indexes return the same
// results and build byte-identical snapshots.
TEST(KvStoreTest, test_twoReplicasApplyingTheSameLogAgree) {
  Replica first;
  Replica second;
  buildCluster(&first);
  buildCluster(&second);
  const int64_t firstLogIndex = first.lastLogIndex() + 1;
  for (const MultiQueueCommand& command : kvWorkload(firstLogIndex)) {
    const MultiQueueResult a = first.apply(command);
    const MultiQueueResult b = second.apply(command);
    EXPECT_EQ(a.SerializeAsString(), b.SerializeAsString());
  }
  expectWorkloadRecreatedTheWritesKey(&first, firstLogIndex);
  expectWorkloadRecreatedTheWritesKey(&second, firstLogIndex);
  // A version-dependent write: CAS with the version each replica returned.
  const MultiQueueResult readA = first.machine().kvGet(getRequest(kKvA, "t1/default"));
  const MultiQueueResult readB = second.machine().kvGet(getRequest(kKvA, "t1/default"));
  EXPECT_EQ(readA.kv().version(), readB.kv().version());
  expectOk(first.apply(kvCas(kKvA, "t1/default", readA.kv().version(), "c2")));
  expectOk(second.apply(kvCas(kKvA, "t1/default", readB.kv().version(), "c2")));

  const MultiQueueSnapshotState snapshotA = first.snapshot();
  EXPECT_EQ(serialized(snapshotA), serialized(second.snapshot()));
  // The last entry was a KV write.
  EXPECT_EQ(
      snapshotA.kv_version_high_water(),
      static_cast<uint64_t>(first.lastLogIndex()));
  EXPECT_EQ(
      snapshotA.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(), 3);
}

// A snapshot restores into a fresh replica with the same KV state, and the
// two replicas then apply the rest of the log identically.
TEST(KvStoreTest, test_snapshotRestoreRoundTripsAndContinuesIdentically) {
  Replica source;
  buildCluster(&source);
  const int64_t firstLogIndex = source.lastLogIndex() + 1;
  for (const MultiQueueCommand& command : kvWorkload(firstLogIndex)) {
    source.apply(command);
  }
  expectWorkloadRecreatedTheWritesKey(&source, firstLogIndex);
  const MultiQueueSnapshotState snapshot = source.snapshot();
  ASSERT_GT(snapshot.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(), 0);

  Replica restored;
  ASSERT_TRUE(restored.restore(snapshot, source.lastLogIndex()).ok());
  EXPECT_EQ(serialized(restored.snapshot()), serialized(snapshot));
  expectWorkloadRecreatedTheWritesKey(&restored, firstLogIndex);
  const MultiQueueResult sourceRead =
      source.machine().kvGet(getRequest(kKvB, "t1/default"));
  const MultiQueueResult restoredRead =
      restored.machine().kvGet(getRequest(kKvB, "t1/default"));
  EXPECT_EQ(sourceRead.SerializeAsString(), restoredRead.SerializeAsString());
  EXPECT_TRUE(restoredRead.kv().found());

  const std::vector<MultiQueueCommand> suffix = {
      kvCas(kKvA, "t1/default", sourceRead.kv().version(), "c2"),
      kvDelete(kKvA, "t1/default/writes/c1/task-1", 0),
      kvCreate(kKvC, "t9", "again"),
      kvDelete(kKvAOther, "x", 0),
  };
  for (const MultiQueueCommand& command : suffix) {
    const MultiQueueResult a = source.apply(command);
    const MultiQueueResult b = restored.apply(command);
    EXPECT_EQ(a.SerializeAsString(), b.SerializeAsString());
  }
  EXPECT_EQ(serialized(source.snapshot()), serialized(restored.snapshot()));

  // The restored replica keeps the snapshot's version mark: a KV write at an
  // index the snapshot already covers is refused.
  Replica behind;
  ASSERT_TRUE(behind.restore(snapshot, 0).ok());
  EXPECT_EQ(
      behind
          .applyAt(
              kvCreate(kKvA, "late", "v"),
              static_cast<int64_t>(snapshot.kv_version_high_water()))
          .code(),
      MultiQueueResult::INTERNAL);
}

MultiQueueKvStoreSnapshotEntry* storeNamed(
    MultiQueueSnapshotState* snapshot,
    const std::string& namespaceId,
    const std::string& kvName) {
  for (MultiQueueKvStoreSnapshotEntry& store :
       *snapshot->mutable_kv_stores_sorted_by_job_id_namespace_id_and_kv_name()) {
    if (store.namespace_key().namespace_id() == namespaceId &&
        store.kv_name() == kvName) {
      return &store;
    }
  }
  ADD_FAILURE() << "no store " << namespaceId << "/" << kvName;
  return nullptr;
}

MultiQueueConnectionBinding* bindingNamed(
    MultiQueueSnapshotState* snapshot,
    const std::string& connectionId) {
  for (MultiQueueConnectionBinding& binding :
       *snapshot->mutable_connections_sorted_by_connection_id()) {
    if (binding.connection_id() == connectionId) {
      return &binding;
    }
  }
  ADD_FAILURE() << "no binding";
  return nullptr;
}

// Restore rejects every corrupt KV state and leaves the replica unchanged.
TEST(KvStoreTest, test_restoreRejectsCorruptKvState) {
  Replica source;
  buildCluster(&source);
  expectOk(source.apply(kvCreate(kKvA, "a", "1")));
  expectOk(source.apply(kvCreate(kKvA, "b", "2")));
  expectOk(source.apply(kvCreate(kKvC, "c", "3")));
  const MultiQueueSnapshotState good = source.snapshot();

  using Edit = std::function<void(MultiQueueSnapshotState*)>;
  const std::vector<std::pair<std::string, Edit>> edits = {
      {"version above the high-water mark",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(0)
             ->set_version(s->kv_version_high_water() + 1);
       }},
      {"version 0",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(0)
             ->set_version(0);
       }},
      {"version used twice",
       [](MultiQueueSnapshotState* s) {
         const uint64_t version =
             storeNamed(s, kOtherNamespace, kThreads)->entries_sorted_by_key(0).version();
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(0)
             ->set_version(version);
       }},
      {"keys out of order",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key()
             ->SwapElements(0, 1);
       }},
      {"duplicate key",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(1)
             ->set_key("a");
       }},
      {"empty key",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(0)
             ->set_key("");
       }},
      {"key above the ceiling",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(1)
             ->set_key(std::string(KvStoreTable::kMaxKeyBytesCeiling + 1, 'z'));
       }},
      {"value above the ceiling",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kNamespace, kThreads)
             ->mutable_entries_sorted_by_key(0)
             ->set_value(std::string(KvStoreTable::kMaxValueBytesCeiling + 1, 'v'));
       }},
      {"KV binding whose store is missing",
       [](MultiQueueSnapshotState* s) {
         auto* stores =
             s->mutable_kv_stores_sorted_by_job_id_namespace_id_and_kv_name();
         ASSERT_EQ(stores->Get(0).kv_name(), "other");
         stores->erase(stores->begin());
       }},
      {"stores out of order",
       [](MultiQueueSnapshotState* s) {
         s->mutable_kv_stores_sorted_by_job_id_namespace_id_and_kv_name()
             ->SwapElements(0, 1);
       }},
      {"duplicate store",
       [](MultiQueueSnapshotState* s) {
         *s->add_kv_stores_sorted_by_job_id_namespace_id_and_kv_name() =
             s->kv_stores_sorted_by_job_id_namespace_id_and_kv_name(1);
       }},
      {"store of an unknown namespace",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kOtherNamespace, kThreads)
             ->mutable_namespace_key()
             ->set_namespace_id("60000000-0000-4000-8000-0000000000ff");
       }},
      {"invalid KV name",
       [](MultiQueueSnapshotState* s) {
         storeNamed(s, kOtherNamespace, kThreads)->set_kv_name("bad/name");
       }},
      {"KV binding whose node has no namespace",
       [](MultiQueueSnapshotState* s) {
         bindingNamed(s, kKvC)->set_node_id(kNodeD);
       }},
      {"KV binding without a KV name",
       [](MultiQueueSnapshotState* s) {
         bindingNamed(s, kKvC)->clear_kv_name();
       }},
      {"KV name on a queue binding",
       [](MultiQueueSnapshotState* s) {
         bindingNamed(s, kTaskConsumerA)->set_kv_name(kThreads);
       }},
      {"KV binding with an invalid KV name",
       [](MultiQueueSnapshotState* s) {
         bindingNamed(s, kKvC)->set_kv_name("bad name");
       }},
  };

  Replica target;
  buildCluster(&target);
  expectOk(target.apply(kvCreate(kKvA, "kept", "value")));
  const std::string targetBefore = serialized(target.snapshot());
  for (const auto& [name, edit] : edits) {
    MultiQueueSnapshotState corrupt = good;
    edit(&corrupt);
    const absl::Status status = target.restore(corrupt, 0);
    EXPECT_EQ(status.code(), absl::StatusCode::kInvalidArgument)
        << name << ": " << status;
    EXPECT_EQ(serialized(target.snapshot()), targetBefore) << name;
  }
  ASSERT_TRUE(target.restore(good, 0).ok());
  EXPECT_EQ(serialized(target.snapshot()), serialized(good));
}

// The first binding of a KV creates its store; deleting a binding or its node
// keeps the store for the other replicas; deleting the job deletes it.
TEST(KvStoreTest, test_kvStoresLiveFromFirstBindingUntilTheirJobIsDeleted) {
  Replica replica;
  buildCluster(&replica);
  // Three KVs bound, each an empty store, in key order.
  const MultiQueueSnapshotState bound = replica.snapshot();
  ASSERT_EQ(bound.kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(), 3);
  EXPECT_EQ(
      bound.kv_stores_sorted_by_job_id_namespace_id_and_kv_name(0).kv_name(),
      "other");
  EXPECT_EQ(
      bound.kv_stores_sorted_by_job_id_namespace_id_and_kv_name(1).kv_name(),
      kThreads);
  expectOk(replica.apply(kvCreate(kKvA, "t1", "v")));
  expectOk(replica.apply(kvCreate(kKvAOther, "o1", "v")));
  expectOk(replica.apply(kvCreate(kKvC, "t1", "v")));

  MultiQueueCommand dropHandle;
  dropHandle.mutable_delete_connection()->set_connection_id(kKvA);
  expectOk(replica.apply(dropHandle));
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvA, "t1")).code(),
      MultiQueueResult::NOT_FOUND);
  EXPECT_TRUE(replica.machine().kvGet(getRequest(kKvB, "t1")).kv().found());

  // Node A goes with its remaining KV binding ("other"); its store stays.
  MultiQueueCommand deleteNode;
  deleteNode.mutable_delete_node_id()->set_node_id(kNodeA);
  deleteNode.mutable_delete_node_id()->set_cascade(true);
  expectOk(replica.apply(deleteNode));
  EXPECT_EQ(
      replica.machine().kvGet(getRequest(kKvAOther, "o1")).code(),
      MultiQueueResult::NOT_FOUND);
  MultiQueueSnapshotState afterNode = replica.snapshot();
  EXPECT_EQ(
      storeNamed(&afterNode, kNamespace, "other")->entries_sorted_by_key(0).key(),
      "o1");
  // A later binding of the same KV sees the kept value.
  const std::string rebound = "50000000-0000-4000-8000-0000000000a9";
  expectOk(replica.apply(kvBind(rebound, kNodeB, "other")));
  EXPECT_TRUE(replica.machine().kvGet(getRequest(rebound, "o1")).kv().found());
  // The snapshot of a store without bindings restores.
  Replica restored;
  ASSERT_TRUE(restored.restore(replica.snapshot(), 0).ok());

  MultiQueueCommand deleteJob;
  deleteJob.mutable_delete_job_id()->set_job_id(kJob);
  deleteJob.mutable_delete_job_id()->set_cascade(true);
  expectOk(replica.apply(deleteJob));
  EXPECT_EQ(
      replica.snapshot().kv_stores_sorted_by_job_id_namespace_id_and_kv_name_size(),
      0);

  // The same ids again start from an empty KV.
  buildCluster(&replica);
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvB, "t1")).kv().found());
  EXPECT_FALSE(replica.machine().kvGet(getRequest(kKvC, "t1")).kv().found());
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
