// Declared KV stores through real braft: a single-voter braft node over the
// real DeterministicStateMachineAdapter, the production OpNet codecs and the
// real DeterministicMultiQueueStateMachine, on real files. It checks that a KV
// version is the Raft log index braft assigned to the write, and that a
// restart from braft's own snapshot plus the log after it rebuilds the same KV
// state and keeps versions growing.

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <cstdint>
#include <filesystem>
#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>

#include "absl/status/statusor.h"
#include <braft/raft.h>
#include <brpc/server.h>
#include <butil/at_exit.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue_state_machine.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_codec_adapters.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

using lumesof::braft_utils::ApplyResultPayload;
using lumesof::braft_utils::DeterministicStateMachineAdapter;
using lumesof::braft_utils::DeterministicStateMachineAdapterOptions;
using lumesof::braft_utils::IApplyResultSink;

constexpr char kJob[] = "10000000-0000-4000-8000-0000000000a1";
constexpr char kNamespace[] = "60000000-0000-4000-8000-0000000000a1";
constexpr char kNode[] = "30000000-0000-4000-8000-0000000000a1";
constexpr char kKvHandle[] = "50000000-0000-4000-8000-0000000000a1";
constexpr char kGroup[] = "kv_store_braft_test_group";
constexpr int kLeaderWaitMillis = 10000;

class ApplyClosure final : public braft::Closure, public IApplyResultSink {
 public:
  void setApplyResult(const ApplyResultPayload& payload) override {
    std::lock_guard<std::mutex> lock(mutex_);
    payload_ = payload;
  }

  void Run() override {
    std::lock_guard<std::mutex> lock(mutex_);
    done_ = true;
    conditionVariable_.notify_one();
  }

  void wait() {
    std::unique_lock<std::mutex> lock(mutex_);
    conditionVariable_.wait(lock, [this]() { return done_; });
  }

  ApplyResultPayload payload() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return payload_;
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool done_ = false;
  ApplyResultPayload payload_;
};

int findFreePort() {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_GE(fd, 0);
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  EXPECT_EQ(bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)), 0);
  sockaddr_in bound{};
  socklen_t boundLen = sizeof(bound);
  EXPECT_EQ(getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &boundLen), 0);
  close(fd);
  return ntohs(bound.sin_port);
}

bool waitUntil(const std::function<bool()>& predicate) {
  const auto deadline = std::chrono::steady_clock::now() +
                        std::chrono::milliseconds(kLeaderWaitMillis);
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return predicate();
}

/** One replica process: the state machine, its adapter and its braft node. */
class Replica {
 public:
  Replica(std::string directory, const int port)
      : adapter_(&machine_, &commandCodec_, &snapshotCodec_, noCrashOptions()) {
    EXPECT_EQ(peerId_.parse("127.0.0.1:" + std::to_string(port)), 0);
    EXPECT_EQ(braft::add_service(&server_, peerId_.addr), 0);
    EXPECT_EQ(server_.Start(peerId_.addr, nullptr), 0);
    braft::NodeOptions options;
    EXPECT_EQ(
        options.initial_conf.parse_from("127.0.0.1:" + std::to_string(port)), 0);
    options.election_timeout_ms = 300;
    // Snapshots only when the test asks for one.
    options.snapshot_interval_s = 0;
    options.disable_cli = true;
    options.fsm = &adapter_;
    options.node_owns_fsm = false;
    for (const char* sub : {"/log", "/raft_meta", "/snapshot"}) {
      std::filesystem::create_directories(directory + sub);
    }
    options.log_uri = "local://" + directory + "/log";
    options.raft_meta_uri = "local://" + directory + "/raft_meta";
    options.snapshot_uri = "local://" + directory + "/snapshot";
    node_ = std::make_unique<braft::Node>(kGroup, peerId_);
    EXPECT_EQ(node_->init(options), 0);
  }

  ~Replica() {
    node_->shutdown(nullptr);
    node_->join();
    server_.Stop(0);
    server_.Join();
  }

  bool waitForLeader() {
    return waitUntil([this]() { return node_->is_leader(); });
  }

  /** Proposes `command` and returns its result with braft's log index. */
  std::pair<MultiQueueResult, int64_t> propose(const MultiQueueCommand& command) {
    const absl::StatusOr<std::string> bytes = commandCodec_.encodeCommand(command);
    EXPECT_TRUE(bytes.ok()) << bytes.status();
    butil::IOBuf data;
    data.append(bytes->data(), bytes->size());
    ApplyClosure done;
    braft::Task task;
    task.data = &data;
    task.done = &done;
    node_->apply(task);
    done.wait();
    EXPECT_TRUE(done.status().ok()) << done.status().error_cstr();
    MultiQueueResult result;
    EXPECT_TRUE(result.ParseFromString(done.payload().resultBytes));
    return {result, done.payload().logIndex};
  }

  void snapshot() {
    ApplyClosure done;
    node_->snapshot(&done);
    done.wait();
    ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();
  }

  DeterministicMultiQueueStateMachine& machine() {
    return machine_;
  }

  DeterministicStateMachineAdapter& adapter() {
    return adapter_;
  }

 private:
  static DeterministicStateMachineAdapterOptions noCrashOptions() {
    DeterministicStateMachineAdapterOptions options;
    options.crashOnDeterminismBreach = false;
    return options;
  }

  DeterministicMultiQueueStateMachine machine_;
  substrate::OpNetSubstrateCommandCodecAdapter commandCodec_;
  substrate::OpNetSubstrateSnapshotCodecAdapter snapshotCodec_;
  DeterministicStateMachineAdapter adapter_;
  braft::PeerId peerId_;
  brpc::Server server_;
  std::unique_ptr<braft::Node> node_;
};

std::vector<MultiQueueCommand> setupCommands() {
  std::vector<MultiQueueCommand> commands(4);
  commands[0].mutable_create_job_id()->set_job_id(kJob);
  commands[0].mutable_create_job_id()->set_connection_id_key(
      "0123456789abcdef0123456789abcdef");
  commands[1].mutable_create_node_id()->set_node_id(kNode);
  commands[1].mutable_create_node_id()->set_job_id(kJob);
  MultiQueueCreatePromiseNamespaceCommand* ns =
      commands[2].mutable_create_promise_namespace();
  ns->set_job_id(kJob);
  ns->set_namespace_id(kNamespace);
  ns->add_node_ids(kNode);
  ns->set_pending_ack_max_duration_millis(1000);
  MultiQueueCreateConnectionCommand* bind = commands[3].mutable_create_connection();
  bind->set_connection_id(kKvHandle);
  bind->set_node_id(kNode);
  bind->set_connection_type(MultiQueueConnectionType::KV);
  bind->set_kv_name("threads");
  bind->set_kv_job_id(kJob);
  return commands;
}

MultiQueueCommand kvWrite(
    const std::string& key,
    const std::string& value,
    const uint64_t expectedVersion) {
  MultiQueueCommand command;
  MultiQueueKvCommand* kv = expectedVersion == 0
                                ? command.mutable_kv_create_if_absent()
                                : command.mutable_kv_compare_and_set();
  kv->set_connection_id(kKvHandle);
  kv->set_key(key);
  kv->set_value(value);
  kv->set_expected_version(expectedVersion);
  kv->mutable_limits()->set_max_value_bytes(1048576);
  kv->mutable_limits()->set_max_keys_per_store(100000);
  kv->mutable_limits()->set_max_key_bytes(512);
  return command;
}

MultiQueueResult get(Replica* replica, const std::string& key) {
  MultiQueueKvGetRequest request;
  request.set_connection_id(kKvHandle);
  request.set_key(key);
  return replica->machine().kvGet(request);
}

std::string snapshotBytes(Replica* replica) {
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      replica->machine().buildSnapshot();
  EXPECT_TRUE(snapshot.ok()) << snapshot.status();
  return snapshot.ok() ? (*snapshot)->SerializeAsString() : std::string();
}

TEST(KvStoreBraftTest, test_versionIsTheRaftLogIndexAndSurvivesSnapshotRestart) {
  // Bazel's per-test temporary directory, else gtest's.
  const char* testTmpDir = std::getenv("TEST_TMPDIR");
  std::string pathTemplate =
      (testTmpDir != nullptr && testTmpDir[0] != '\0'
           ? std::string(testTmpDir) + "/"
           : ::testing::TempDir()) +
      "kv_store_braft_test_XXXXXX";
  const char* temporaryDirectory = mkdtemp(pathTemplate.data());
  ASSERT_NE(temporaryDirectory, nullptr);
  const std::string directory(temporaryDirectory);
  const int port = findFreePort();

  uint64_t checkpointVersion = 0;
  uint64_t afterSnapshotVersion = 0;
  std::string snapshotBeforeRestart;
  {
    Replica replica(directory, port);
    ASSERT_TRUE(replica.waitForLeader());
    for (const MultiQueueCommand& command : setupCommands()) {
      const MultiQueueResult result = replica.propose(command).first;
      ASSERT_EQ(result.code(), MultiQueueResult::OK) << result.DebugString();
    }

    const auto [created, createIndex] =
        replica.propose(kvWrite("t1/default", "c1", 0));
    ASSERT_EQ(created.code(), MultiQueueResult::OK) << created.DebugString();
    EXPECT_GT(createIndex, 0);
    EXPECT_EQ(created.kv().version(), static_cast<uint64_t>(createIndex));

    const auto [swapped, swapIndex] =
        replica.propose(kvWrite("t1/default", "c2", created.kv().version()));
    ASSERT_EQ(swapped.code(), MultiQueueResult::OK) << swapped.DebugString();
    EXPECT_EQ(swapped.kv().version(), static_cast<uint64_t>(swapIndex));
    checkpointVersion = swapped.kv().version();

    replica.snapshot();

    // An entry after the snapshot, so the restart replays the log too.
    const auto [after, afterIndex] = replica.propose(kvWrite("t2/default", "d1", 0));
    ASSERT_EQ(after.code(), MultiQueueResult::OK) << after.DebugString();
    EXPECT_EQ(after.kv().version(), static_cast<uint64_t>(afterIndex));
    afterSnapshotVersion = after.kv().version();
    snapshotBeforeRestart = snapshotBytes(&replica);
  }

  bool hasSnapshot = false;
  for (const auto& entry :
       std::filesystem::directory_iterator(directory + "/snapshot")) {
    hasSnapshot = hasSnapshot ||
                  entry.path().filename().string().rfind("snapshot_", 0) == 0;
  }
  ASSERT_TRUE(hasSnapshot);

  {
    Replica restarted(directory, port);
    ASSERT_TRUE(restarted.waitForLeader());
    ASSERT_TRUE(waitUntil([&restarted, afterSnapshotVersion]() {
      return restarted.adapter().lastAppliedIndex() >=
             static_cast<int64_t>(afterSnapshotVersion);
    }));
    const MultiQueueResult checkpoint = get(&restarted, "t1/default");
    EXPECT_TRUE(checkpoint.kv().found());
    EXPECT_EQ(checkpoint.kv().value(), "c2");
    EXPECT_EQ(checkpoint.kv().version(), checkpointVersion);
    const MultiQueueResult after = get(&restarted, "t2/default");
    EXPECT_EQ(after.kv().value(), "d1");
    EXPECT_EQ(after.kv().version(), afterSnapshotVersion);
    EXPECT_EQ(snapshotBytes(&restarted), snapshotBeforeRestart);

    // The stale version is refused, and a new write's version is again its
    // log index, above every earlier one.
    const auto [stale, staleIndex] =
        restarted.propose(kvWrite("t1/default", "x", checkpointVersion - 1));
    EXPECT_EQ(stale.code(), MultiQueueResult::FAILED_PRECONDITION);
    EXPECT_EQ(stale.kv().current_version(), checkpointVersion);
    const auto [next, nextIndex] =
        restarted.propose(kvWrite("t1/default", "c3", checkpointVersion));
    ASSERT_EQ(next.code(), MultiQueueResult::OK) << next.DebugString();
    EXPECT_EQ(next.kv().version(), static_cast<uint64_t>(nextIndex));
    EXPECT_GT(nextIndex, staleIndex);
    EXPECT_GT(next.kv().version(), afterSnapshotVersion);
  }
  std::filesystem::remove_all(directory);
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine

int main(int argc, char** argv) {
  butil::AtExitManager atExitManager;
  testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
