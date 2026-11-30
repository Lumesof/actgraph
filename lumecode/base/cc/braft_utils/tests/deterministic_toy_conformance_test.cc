#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/raft_cluster_harness.h"
#include "lumecode/base/cc/braft_utils/toy_deterministic_state_machines.h"

#include <arpa/inet.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <chrono>
#include <filesystem>
#include <functional>
#include <memory>
#include <string>
#include <thread>
#include <vector>

#include <braft/raft.h>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

namespace lumesof::braft_utils {
namespace {

int findFreePort() {
  const int fd = socket(AF_INET, SOCK_STREAM, 0);
  EXPECT_GE(fd, 0);

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;

  const int bindResult = bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr));
  EXPECT_EQ(bindResult, 0);

  sockaddr_in bound{};
  socklen_t boundLen = sizeof(bound);
  const int nameResult =
      getsockname(fd, reinterpret_cast<sockaddr*>(&bound), &boundLen);
  EXPECT_EQ(nameResult, 0);

  const int port = ntohs(bound.sin_port);
  close(fd);
  return port;
}

std::string createTempDir() {
  char pathTemplate[] = "/tmp/deterministic_toy_conformance_test_XXXXXX";
  char* dir = mkdtemp(pathTemplate);
  EXPECT_NE(dir, nullptr);
  return std::string(dir);
}

bool waitUntil(const std::function<bool()>& predicate, const int timeoutMs) {
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  while (std::chrono::steady_clock::now() < deadline) {
    if (predicate()) {
      return true;
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(50));
  }
  return predicate();
}

class XorDeterministicAdapter final : public braft::StateMachine {
 public:
  explicit XorDeterministicAdapter(const bool initialState)
      : stateMachine_(initialState),
        adapter_(&stateMachine_, &codec_, &codec_) {}

  void on_apply(braft::Iterator& iter) override {
    adapter_.on_apply(iter);
  }

  void on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done)
      override {
    adapter_.on_snapshot_save(writer, done);
  }

  int on_snapshot_load(braft::SnapshotReader* reader) override {
    return adapter_.on_snapshot_load(reader);
  }

  void on_leader_start(int64_t term) override {
    adapter_.on_leader_start(term);
  }

  void on_leader_stop(const butil::Status& status) override {
    adapter_.on_leader_stop(status);
  }

  bool stateValue() const {
    return stateMachine_.stateValue();
  }

  static std::string encodeAction(const bool action) {
    return XorDeterministicCodec::encodeAction(action);
  }

 private:
  XorDeterministicStateMachine stateMachine_;
  XorDeterministicCodec codec_;
  DeterministicStateMachineAdapter adapter_;
};

class Mod7DeterministicAdapter final : public braft::StateMachine {
 public:
  explicit Mod7DeterministicAdapter(const int initialState)
      : stateMachine_(initialState),
        adapter_(&stateMachine_, &codec_, &codec_) {}

  void on_apply(braft::Iterator& iter) override {
    adapter_.on_apply(iter);
  }

  void on_snapshot_save(braft::SnapshotWriter* writer, braft::Closure* done)
      override {
    adapter_.on_snapshot_save(writer, done);
  }

  int on_snapshot_load(braft::SnapshotReader* reader) override {
    return adapter_.on_snapshot_load(reader);
  }

  void on_leader_start(int64_t term) override {
    adapter_.on_leader_start(term);
  }

  void on_leader_stop(const butil::Status& status) override {
    adapter_.on_leader_stop(status);
  }

  int stateValue() const {
    return stateMachine_.stateValue();
  }

  static std::string encodeAction(const int action) {
    return Mod7DeterministicCodec::encodeAction(action);
  }

 private:
  Mod7DeterministicStateMachine stateMachine_;
  Mod7DeterministicCodec codec_;
  DeterministicStateMachineAdapter adapter_;
};

TEST(DeterministicToyConformanceTest, test_xorAdapterConvergesAcrossReplicas) {
  const std::string tempDir = createTempDir();
  const std::vector<bool> actions = {true, false, true, true, false, true};
  bool expected = false;
  for (const bool action : actions) {
    expected = expected ^ action;
  }

  RaftClusterHarnessConfig config{
      .groupId = "deterministic_xor_adapter_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<XorDeterministicAdapter>(false);
      });

  ASSERT_TRUE(harness.start().ok());
  for (const bool action : actions) {
    ASSERT_TRUE(
        harness.replicateOnLeader(XorDeterministicAdapter::encodeAction(action))
            .ok());
  }

  ASSERT_TRUE(waitUntil(
      [&harness, expected]() {
        for (int i = 0; i < 3; ++i) {
          const auto* adapter =
              dynamic_cast<const XorDeterministicAdapter*>(
                  harness.stateMachineAt(i));
          if (adapter == nullptr || adapter->stateValue() != expected) {
            return false;
          }
        }
        return true;
      },
      10000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(DeterministicToyConformanceTest, test_mod7AdapterConvergesAcrossReplicas) {
  const std::string tempDir = createTempDir();
  const std::vector<int> actions = {1, 3, 2, 6, 4, 5};
  int expected = 0;
  for (const int action : actions) {
    expected = (expected + action) % 7;
  }

  RaftClusterHarnessConfig config{
      .groupId = "deterministic_mod7_adapter_group",
      .ports = {findFreePort(), findFreePort(), findFreePort()},
      .dataRoot = tempDir,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
  };

  RaftClusterHarness harness(
      config,
      []() {
        return std::make_unique<Mod7DeterministicAdapter>(0);
      });

  ASSERT_TRUE(harness.start().ok());
  for (const int action : actions) {
    ASSERT_TRUE(
        harness.replicateOnLeader(Mod7DeterministicAdapter::encodeAction(action))
            .ok());
  }

  ASSERT_TRUE(waitUntil(
      [&harness, expected]() {
        for (int i = 0; i < 3; ++i) {
          const auto* adapter =
              dynamic_cast<const Mod7DeterministicAdapter*>(
                  harness.stateMachineAt(i));
          if (adapter == nullptr || adapter->stateValue() != expected) {
            return false;
          }
        }
        return true;
      },
      10000));

  EXPECT_TRUE(harness.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

}  // namespace
}  // namespace lumesof::braft_utils
