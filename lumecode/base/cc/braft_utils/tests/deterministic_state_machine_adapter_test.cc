#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"
#include "lumecode/base/cc/braft_utils/braft_node.h"

#include <arpa/inet.h>
#include <errno.h>
#include <netinet/in.h>
#include <sys/socket.h>
#include <unistd.h>

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <functional>
#include <future>
#include <fstream>
#include <iterator>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/match.h"
#include "absl/strings/str_format.h"
#include <braft/errno.pb.h>
#include <braft/raft.h>
#include <braft/raft.pb.h>
#include <braft/storage.h>
#include <brpc/server.h>
#include <bvar/variable.h>
#include <google/protobuf/wrappers.pb.h>
#include <gtest/gtest.h>

#include "lumecode/base/cc/braft_utils/apply_latency_by_type.h"
#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/file_syncer.h"
#include "lumecode/base/cc/braft_utils/observability.h"
#include "lumecode/base/cc/braft_utils/snapshot_envelope.h"
#include "lumecode/base/cc/braft_utils/snapshot_interfaces.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"
#include "lumecode/base/cc/braft_utils/tests/recording_file_syncer.h"

namespace lumesof::braft_utils {
namespace {

DeterministicStateMachineAdapterOptions noCrashOptions() {
  DeterministicStateMachineAdapterOptions options;
  options.crashOnDeterminismBreach = false;
  return options;
}

class BoolCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "bool-test-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    return boolCommand->value() ? "1" : "0";
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      const absl::string_view bytes) const override {
    if (bytes != "0" && bytes != "1") {
      return absl::InvalidArgumentError("invalid bool command bytes");
    }
    auto message = std::make_unique<google::protobuf::BoolValue>();
    message->set_value(bytes == "1");
    return message;
  }

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    return boolSnapshot->value() ? "1" : "0";
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      const absl::string_view bytes) const override {
    if (bytes != "0" && bytes != "1") {
      return absl::InvalidArgumentError("invalid bool snapshot bytes");
    }
    auto message = std::make_unique<google::protobuf::BoolValue>();
    message->set_value(bytes == "1");
    return message;
  }
};

class ToggleStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t /*logIndex*/) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    value_ = value_ ^ boolCommand->value();
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(value_);
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    auto snapshot = std::make_unique<google::protobuf::BoolValue>();
    snapshot->set_value(value_);
    return snapshot;
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    const auto* boolSnapshot =
        dynamic_cast<const google::protobuf::BoolValue*>(&snapshot);
    if (boolSnapshot == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue snapshot");
    }
    value_ = boolSnapshot->value();
    return absl::OkStatus();
  }

  bool value() const {
    return value_;
  }

 private:
  bool value_ = false;
};

// Records the log index braft passed with each entry.
class LogIndexRecordingStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t logIndex) override {
    const auto* boolCommand =
        dynamic_cast<const google::protobuf::BoolValue*>(&command);
    if (boolCommand == nullptr) {
      return absl::InvalidArgumentError("expected BoolValue command");
    }
    logIndexes_.push_back(logIndex);
    auto result = std::make_unique<google::protobuf::BoolValue>();
    result->set_value(boolCommand->value());
    return result;
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    return std::make_unique<google::protobuf::BoolValue>();
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    static_cast<void>(snapshot);
    return absl::OkStatus();
  }

  const std::vector<int64_t>& logIndexes() const {
    return logIndexes_;
  }

 private:
  std::vector<int64_t> logIndexes_;
};

class ApplyResultClosure final : public braft::Closure, public IApplyResultSink {
 public:
  void setApplyResult(const ApplyResultPayload& payload) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      payload_ = payload;
      hasPayload_ = true;
    }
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

  bool hasPayload() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return hasPayload_;
  }

  ApplyResultPayload payload() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return payload_;
  }

 private:
  mutable std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool done_ = false;
  bool hasPayload_ = false;
  ApplyResultPayload payload_;
};

// Signals its run, which a snapshot save makes on its background write
// thread: tests wait for it before reading what the save produced.
class SaveRunSignal {
 public:
  void signal() {
    std::lock_guard<std::mutex> lock(mutex_);
    ran_ = true;
    conditionVariable_.notify_all();
  }

  // Waits up to 60 s for the run. Returns whether it happened.
  bool waitForRun() {
    std::unique_lock<std::mutex> lock(mutex_);
    return conditionVariable_.wait_for(
        lock, std::chrono::seconds(60), [this]() { return ran_; });
  }


 private:
  std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool ran_ = false;
};

class SaveDoneClosure final : public braft::Closure {
 public:
  void Run() override {
    signal_.signal();
  }

  bool waitForRun() {
    return signal_.waitForRun();
  }

 private:
  SaveRunSignal signal_;
};

// Records its own run in the same ordered log the RecordingFileSyncer writes,
// so a test can see whether braft would have been told of success before or
// after each fsync.
class OrderedSaveDoneClosure final : public braft::Closure {
 public:
  explicit OrderedSaveDoneClosure(SyncEventLog* log) : log_(log) {}

  void Run() override {
    log_->append("done");
    signal_.signal();
  }

  bool waitForRun() {
    return signal_.waitForRun();
  }

 private:
  SyncEventLog* log_ = nullptr;
  SaveRunSignal signal_;
};

class FakeSnapshotWriter final : public braft::SnapshotWriter {
 public:
  explicit FakeSnapshotWriter(std::string path) : path_(std::move(path)) {
    std::filesystem::create_directories(path_);
  }

  std::string get_path() override {
    return path_;
  }

  void list_files(std::vector<std::string>* files) override {
    *files = files_;
  }

  int save_meta(const braft::SnapshotMeta& meta) override {
    if (failSaveMeta_) {
      return -1;
    }
    meta_ = meta;
    return 0;
  }

  int add_file(
      const std::string& filename,
      const ::google::protobuf::Message* /*file_meta*/) override {
    if (failAddFile_) {
      return -1;
    }
    files_.push_back(filename);
    return 0;
  }

  int remove_file(const std::string& filename) override {
    files_.erase(
        std::remove(files_.begin(), files_.end(), filename), files_.end());
    return 0;
  }

  const braft::SnapshotMeta& meta() const {
    return meta_;
  }

  void setFailSaveMeta(const bool failSaveMeta) {
    failSaveMeta_ = failSaveMeta;
  }

  void setFailAddFile(const bool failAddFile) {
    failAddFile_ = failAddFile;
  }

 private:
  std::string path_;
  std::vector<std::string> files_;
  braft::SnapshotMeta meta_;
  bool failSaveMeta_ = false;
  bool failAddFile_ = false;
};

class FakeSnapshotReader final : public braft::SnapshotReader {
 public:
  FakeSnapshotReader(std::string path, std::vector<std::string> files)
      : path_(std::move(path)), files_(std::move(files)) {}

  std::string get_path() override {
    return path_;
  }

  void list_files(std::vector<std::string>* files) override {
    *files = files_;
  }

  int load_meta(braft::SnapshotMeta* meta) override {
    if (meta == nullptr) {
      return -1;
    }
    *meta = meta_;
    return 0;
  }

  std::string generate_uri_for_copy() override {
    return "";
  }

  void setMeta(const braft::SnapshotMeta& meta) {
    meta_ = meta;
  }

 private:
  std::string path_;
  std::vector<std::string> files_;
  braft::SnapshotMeta meta_;
};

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
  char pathTemplate[] = "/tmp/deterministic_state_machine_adapter_test_XXXXXX";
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

std::string readFileBytes(const std::string& path) {
  std::ifstream file(path, std::ios::binary);
  EXPECT_TRUE(file.is_open());
  return std::string(
      (std::istreambuf_iterator<char>(file)),
      std::istreambuf_iterator<char>());
}

void writeFileBytes(const std::string& path, const std::string& bytes) {
  std::ofstream file(path, std::ios::binary | std::ios::trunc);
  ASSERT_TRUE(file.is_open());
  file.write(bytes.data(), static_cast<std::streamsize>(bytes.size()));
  ASSERT_TRUE(file.good());
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_onApplyProducesDeterministicResultPayload) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(&stateMachine, &codec, &codec, noCrashOptions());

  braft::PeerId peerId;
  ASSERT_EQ(peerId.parse("127.0.0.1:" + std::to_string(port)), 0);

  auto server = std::make_unique<brpc::Server>();
  ASSERT_EQ(braft::add_service(server.get(), peerId.addr), 0);
  ASSERT_EQ(server->Start(peerId.addr, nullptr), 0);

  braft::NodeOptions nodeOptions;
  ASSERT_EQ(
      nodeOptions.initial_conf.parse_from("127.0.0.1:" + std::to_string(port)),
      0);
  nodeOptions.election_timeout_ms = 300;
  nodeOptions.snapshot_interval_s = 600;
  nodeOptions.disable_cli = true;
  nodeOptions.fsm = &adapter;
  nodeOptions.node_owns_fsm = false;

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");
  nodeOptions.log_uri = "local://" + tempDir + "/log";
  nodeOptions.raft_meta_uri = "local://" + tempDir + "/raft_meta";
  nodeOptions.snapshot_uri = "local://" + tempDir + "/snapshot";

  braft::Node node("deterministic_state_machine_adapter_test_group", peerId);
  ASSERT_EQ(node.init(nodeOptions), 0);
  ASSERT_TRUE(waitUntil([&node]() { return node.is_leader(); }, 5000));

  google::protobuf::BoolValue command;
  command.set_value(true);
  const absl::StatusOr<std::string> commandBytes = codec.encodeCommand(command);
  ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();

  butil::IOBuf log;
  log.append(commandBytes->data(), commandBytes->size());

  braft::Task task;
  task.data = &log;
  ApplyResultClosure done;
  task.done = &done;
  node.apply(task);

  done.wait();
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();
  ASSERT_TRUE(done.hasPayload());
  EXPECT_GT(done.payload().logIndex, 0);
  EXPECT_GT(done.payload().logTerm, 0);
  EXPECT_TRUE(stateMachine.value());
  EXPECT_EQ(adapter.lastAppliedIndex(), done.payload().logIndex);
  EXPECT_EQ(adapter.lastAppliedTerm(), done.payload().logTerm);

  node.shutdown(nullptr);
  node.join();
  server->Stop(0);
  server->Join();
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// on_apply hands the state machine the log index of each entry, the same
// index it reports in the apply result payload.
TEST(
    DeterministicStateMachineAdapterTest,
    test_onApplyPassesTheEntryLogIndexToTheStateMachine) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  LogIndexRecordingStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions());

  braft::PeerId peerId;
  ASSERT_EQ(peerId.parse("127.0.0.1:" + std::to_string(port)), 0);

  auto server = std::make_unique<brpc::Server>();
  ASSERT_EQ(braft::add_service(server.get(), peerId.addr), 0);
  ASSERT_EQ(server->Start(peerId.addr, nullptr), 0);

  braft::NodeOptions nodeOptions;
  ASSERT_EQ(
      nodeOptions.initial_conf.parse_from("127.0.0.1:" + std::to_string(port)),
      0);
  nodeOptions.election_timeout_ms = 300;
  nodeOptions.snapshot_interval_s = 600;
  nodeOptions.disable_cli = true;
  nodeOptions.fsm = &adapter;
  nodeOptions.node_owns_fsm = false;

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");
  nodeOptions.log_uri = "local://" + tempDir + "/log";
  nodeOptions.raft_meta_uri = "local://" + tempDir + "/raft_meta";
  nodeOptions.snapshot_uri = "local://" + tempDir + "/snapshot";

  braft::Node node("deterministic_state_machine_adapter_context_group", peerId);
  ASSERT_EQ(node.init(nodeOptions), 0);
  ASSERT_TRUE(waitUntil([&node]() { return node.is_leader(); }, 5000));

  std::vector<ApplyResultPayload> payloads;
  for (const bool value : {true, false}) {
    google::protobuf::BoolValue command;
    command.set_value(value);
    const absl::StatusOr<std::string> commandBytes =
        codec.encodeCommand(command);
    ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();
    butil::IOBuf log;
    log.append(commandBytes->data(), commandBytes->size());
    braft::Task task;
    task.data = &log;
    ApplyResultClosure done;
    task.done = &done;
    node.apply(task);
    done.wait();
    ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();
    ASSERT_TRUE(done.hasPayload());
    payloads.push_back(done.payload());
  }

  ASSERT_EQ(stateMachine.logIndexes().size(), 2u);
  for (size_t i = 0; i < payloads.size(); ++i) {
    EXPECT_GT(stateMachine.logIndexes()[i], 0);
    EXPECT_EQ(stateMachine.logIndexes()[i], payloads[i].logIndex);
  }
  EXPECT_LT(stateMachine.logIndexes()[0], stateMachine.logIndexes()[1]);

  node.shutdown(nullptr);
  node.join();
  server->Stop(0);
  server->Join();
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotSaveAndLoadRoundTrip) {
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(sourceStateMachine.apply(command, 1).ok());
  EXPECT_TRUE(sourceStateMachine.value());

  FakeSnapshotWriter writer(tempDir);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  const std::string snapshotPath =
      tempDir + "/deterministic_snapshot.bin";
  const std::string snapshotBytes = readFileBytes(snapshotPath);
  const absl::StatusOr<SnapshotEnvelope> envelope =
      decodeSnapshotEnvelope(snapshotBytes);
  ASSERT_TRUE(envelope.ok()) << envelope.status();
  EXPECT_EQ(envelope->snapshotVersion, kSnapshotEnvelopeVersion);
  EXPECT_EQ(envelope->lastAppliedIndex, writer.meta().last_included_index());
  EXPECT_EQ(envelope->lastAppliedTerm, writer.meta().last_included_term());
  const absl::StatusOr<std::string> expectedChecksum =
      computeSha256DigestHex(envelope->payloadBytes);
  ASSERT_TRUE(expectedChecksum.ok()) << expectedChecksum.status();
  EXPECT_EQ(envelope->checksum, *expectedChecksum);

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  reader.setMeta(writer.meta());
  ASSERT_EQ(restoreAdapter.on_snapshot_load(&reader), 0);
  EXPECT_TRUE(restoredStateMachine.value());

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_braftNodeReplicateWithResultReturnsApplyPayload) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(&stateMachine, &codec, &codec, noCrashOptions());

  BraftNodeConfig config{
      .groupId = "deterministic_state_machine_adapter_result_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  BraftNode node(config, &adapter);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  google::protobuf::BoolValue command;
  command.set_value(true);
  const absl::StatusOr<std::string> commandBytes = codec.encodeCommand(command);
  ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();

  const absl::StatusOr<ReplicationResult> result =
      node.replicateWithResult(*commandBytes);
  ASSERT_TRUE(result.ok()) << result.status();
  EXPECT_GT(result->logIndex, 0);
  EXPECT_GT(result->logTerm, 0);
  EXPECT_FALSE(result->applyResultBytes.empty());

  google::protobuf::BoolValue decodedApplyResult;
  ASSERT_TRUE(decodedApplyResult.ParseFromArray(
      result->applyResultBytes.data(),
      static_cast<int>(result->applyResultBytes.size())));
  EXPECT_TRUE(decodedApplyResult.value());
  EXPECT_TRUE(stateMachine.value());

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotLoadRejectsChecksumMismatch) {
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(sourceStateMachine.apply(command, 1).ok());

  FakeSnapshotWriter writer(tempDir);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  const std::string snapshotPath =
      tempDir + "/deterministic_snapshot.bin";
  const std::string snapshotBytes = readFileBytes(snapshotPath);
  absl::StatusOr<SnapshotEnvelope> envelope =
      decodeSnapshotEnvelope(snapshotBytes);
  ASSERT_TRUE(envelope.ok()) << envelope.status();
  ASSERT_FALSE(envelope->checksum.empty());
  envelope->checksum[0] = (envelope->checksum[0] == '0') ? '1' : '0';
  const absl::StatusOr<std::string> tamperedBytes =
      encodeSnapshotEnvelope(*envelope);
  ASSERT_TRUE(tamperedBytes.ok()) << tamperedBytes.status();
  writeFileBytes(snapshotPath, *tamperedBytes);

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  reader.setMeta(writer.meta());
  EXPECT_EQ(restoreAdapter.on_snapshot_load(&reader), -1);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotLoadRejectsSnapshotVersionMismatch) {
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(sourceStateMachine.apply(command, 1).ok());

  FakeSnapshotWriter writer(tempDir);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  const std::string snapshotPath =
      tempDir + "/deterministic_snapshot.bin";
  const std::string snapshotBytes = readFileBytes(snapshotPath);
  absl::StatusOr<SnapshotEnvelope> envelope =
      decodeSnapshotEnvelope(snapshotBytes);
  ASSERT_TRUE(envelope.ok()) << envelope.status();
  envelope->snapshotVersion = envelope->snapshotVersion + 1;
  const absl::StatusOr<std::string> tamperedBytes =
      encodeSnapshotEnvelope(*envelope);
  ASSERT_TRUE(tamperedBytes.ok()) << tamperedBytes.status();
  writeFileBytes(snapshotPath, *tamperedBytes);

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  reader.setMeta(writer.meta());
  EXPECT_EQ(restoreAdapter.on_snapshot_load(&reader), -1);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotLoadRejectsMetadataMismatch) {
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  FakeSnapshotWriter writer(tempDir);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  braft::SnapshotMeta mismatchedMeta;
  mismatchedMeta.set_last_included_index(writer.meta().last_included_index() + 1);
  mismatchedMeta.set_last_included_term(writer.meta().last_included_term());
  reader.setMeta(mismatchedMeta);
  EXPECT_EQ(restoreAdapter.on_snapshot_load(&reader), -1);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_observabilityCountersForReplicateAndApplySuccess) {
  BraftUtilsObservability::instance().resetForTests();

  const int port = findFreePort();
  const std::string tempDir = createTempDir();

  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(&stateMachine, &codec, &codec, noCrashOptions());

  BraftNodeConfig config{
      .groupId = "deterministic_state_machine_adapter_observability_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  BraftNode node(config, &adapter);

  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  google::protobuf::BoolValue command;
  command.set_value(true);
  const absl::StatusOr<std::string> commandBytes = codec.encodeCommand(command);
  ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();
  ASSERT_TRUE(node.replicate(*commandBytes).ok());

  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_GE(metrics.replicateLatencySampleCount, 1);
  EXPECT_EQ(metrics.replicateFailureCount, 0);
  EXPECT_GE(metrics.applyLatencySampleCount, 1);
  EXPECT_EQ(metrics.applyFailureCount, 0);
  EXPECT_EQ(metrics.decodeFailureCount, 0);
  EXPECT_GT(metrics.lastAppliedIndexGauge, 0);
  EXPECT_GT(metrics.lastAppliedTermGauge, 0);
  EXPECT_EQ(metrics.roleIsLeaderGauge, 1);
  EXPECT_EQ(
      metrics.roleState,
      BraftUtilsObservabilitySnapshot::RoleState::kLeader);
  EXPECT_GE(metrics.leadershipEventLogCount, 1);
  EXPECT_EQ(metrics.decodeFailureLogCount, 0);
  EXPECT_EQ(metrics.applyFailureLogCount, 0);

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_observabilityCountersForSnapshotSaveAndLoad) {
  BraftUtilsObservability::instance().resetForTests();
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  FakeSnapshotWriter writer(tempDir);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  reader.setMeta(writer.meta());
  ASSERT_EQ(restoreAdapter.on_snapshot_load(&reader), 0);

  FakeSnapshotReader mismatchedReader(tempDir, {"deterministic_snapshot.bin"});
  braft::SnapshotMeta mismatchedMeta;
  mismatchedMeta.set_last_included_index(writer.meta().last_included_index() + 1);
  mismatchedMeta.set_last_included_term(writer.meta().last_included_term());
  mismatchedReader.setMeta(mismatchedMeta);
  EXPECT_EQ(restoreAdapter.on_snapshot_load(&mismatchedReader), -1);

  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_GE(metrics.snapshotSaveLatencySampleCount, 1);
  EXPECT_GE(metrics.snapshotLoadLatencySampleCount, 2);
  EXPECT_GE(metrics.snapshotFailureCount, 1);
  EXPECT_GE(metrics.snapshotEventLogCount, 3);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_observabilityCountersForSnapshotSaveFailureInjection) {
  BraftUtilsObservability::instance().resetForTests();
  const std::string tempDir = createTempDir();

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions());

  FakeSnapshotWriter writer(tempDir);
  writer.setFailAddFile(true);
  SaveDoneClosure done;
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";
  ASSERT_FALSE(done.status().ok());

  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_GE(metrics.snapshotSaveLatencySampleCount, 1);
  EXPECT_GE(metrics.snapshotFailureCount, 1);
  EXPECT_GE(metrics.snapshotEventLogCount, 1);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotSaveSyncsFileThenDirectoryBeforeDone) {
  const std::string tempDir = createTempDir();
  const std::string snapshotPath = tempDir + "/deterministic_snapshot.bin";

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  std::string bytesAtFileSync;
  syncer.setOnSyncFile([&bytesAtFileSync](const absl::string_view path) {
    bytesAtFileSync = readFileBytes(std::string(path));
  });

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions(), &syncer);
  google::protobuf::BoolValue command;
  command.set_value(true);
  ASSERT_TRUE(sourceStateMachine.apply(command, 1).ok());

  FakeSnapshotWriter writer(tempDir);
  OrderedSaveDoneClosure done(&log);
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";

  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{
          "syncFile:" + snapshotPath,
          "syncDirectory:" + tempDir,
          "done",
      }));
  ASSERT_TRUE(done.status().ok()) << done.status().error_cstr();

  // The file was flushed and closed before its fsync: what the syncer saw is
  // the complete snapshot that a restore reads.
  const std::string finalBytes = readFileBytes(snapshotPath);
  EXPECT_FALSE(bytesAtFileSync.empty());
  EXPECT_EQ(bytesAtFileSync, finalBytes);
  ASSERT_TRUE(decodeSnapshotEnvelope(bytesAtFileSync).ok());

  ToggleStateMachine restoredStateMachine;
  DeterministicStateMachineAdapter restoreAdapter(
      &restoredStateMachine, &codec, &codec, noCrashOptions());
  FakeSnapshotReader reader(tempDir, {"deterministic_snapshot.bin"});
  reader.setMeta(writer.meta());
  ASSERT_EQ(restoreAdapter.on_snapshot_load(&reader), 0);
  EXPECT_TRUE(restoredStateMachine.value());

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// A state machine that cannot build its snapshot, with a chosen status.
class FailingSnapshotStateMachine final : public IDeterministicStateMachine {
 public:
  explicit FailingSnapshotStateMachine(absl::Status buildStatus)
      : buildStatus_(std::move(buildStatus)) {}

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message&,
      const int64_t /*logIndex*/) override {
    return std::make_unique<google::protobuf::BoolValue>();
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    return buildStatus_;
  }

  absl::Status restoreSnapshot(const google::protobuf::Message&) override {
    return absl::OkStatus();
  }

 private:
  absl::Status buildStatus_;
};

// braft refuses a snapshot with EPERM (stopped) or EBUSY/EAGAIN (busy), which
// BraftNode maps to kUnavailable and the substrate checkpoint answers as a
// retryable SNAPSHOT_BUSY. A state machine that fails to build its snapshot is
// not a refusal: whatever code it returns, the save fails with EIO.
TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotBuildFailureFailsTheSaveWithEioWhateverItsCode) {
  for (const absl::Status& buildStatus :
       {absl::FailedPreconditionError("state not ready"),
        absl::UnavailableError("state busy")}) {
    SCOPED_TRACE(buildStatus.ToString());
    const std::string tempDir = createTempDir();
    SyncEventLog log;
    RecordingFileSyncer syncer(&log);
    FailingSnapshotStateMachine stateMachine(buildStatus);
    BoolCodec codec;
    DeterministicStateMachineAdapter adapter(
        &stateMachine, &codec, &codec, noCrashOptions(), &syncer);

    FakeSnapshotWriter writer(tempDir);
    OrderedSaveDoneClosure done(&log);
    adapter.on_snapshot_save(&writer, &done);
    ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";

    ASSERT_FALSE(done.status().ok());
    EXPECT_EQ(done.status().error_code(), EIO);
    EXPECT_NE(
        std::string(done.status().error_cstr())
            .find(std::string(buildStatus.message())),
        std::string::npos)
        << done.status().error_cstr();
    EXPECT_EQ(log.events(), (std::vector<std::string>{"done"}));
    static_cast<void>(std::filesystem::remove_all(tempDir));
  }
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotSaveFailsWithEioWhenFileSyncFails) {
  BraftUtilsObservability::instance().resetForTests();
  const std::string tempDir = createTempDir();
  const std::string snapshotPath = tempDir + "/deterministic_snapshot.bin";

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  syncer.setFailSyncFile(true);

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions(), &syncer);

  FakeSnapshotWriter writer(tempDir);
  OrderedSaveDoneClosure done(&log);
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";

  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{"syncFile:" + snapshotPath, "done"}));
  ASSERT_FALSE(done.status().ok());
  EXPECT_EQ(done.status().error_code(), EIO);
  EXPECT_NE(
      std::string(done.status().error_cstr()).find("fsync snapshot file"),
      std::string::npos)
      << done.status().error_cstr();
  std::vector<std::string> addedFiles;
  writer.list_files(&addedFiles);
  EXPECT_TRUE(addedFiles.empty());

  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_EQ(metrics.snapshotSaveLatencySampleCount, 1);
  EXPECT_EQ(metrics.snapshotFailureCount, 1);

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_snapshotSaveFailsWithEioWhenDirectorySyncFails) {
  const std::string tempDir = createTempDir();
  const std::string snapshotPath = tempDir + "/deterministic_snapshot.bin";

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  syncer.setFailSyncDirectory(true);

  ToggleStateMachine sourceStateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter sourceAdapter(
      &sourceStateMachine, &codec, &codec, noCrashOptions(), &syncer);

  FakeSnapshotWriter writer(tempDir);
  OrderedSaveDoneClosure done(&log);
  sourceAdapter.on_snapshot_save(&writer, &done);
  ASSERT_TRUE(done.waitForRun()) << "the save did not finish within 60 s";

  EXPECT_EQ(
      log.events(),
      (std::vector<std::string>{
          "syncFile:" + snapshotPath,
          "syncDirectory:" + tempDir,
          "done",
      }));
  ASSERT_FALSE(done.status().ok());
  EXPECT_EQ(done.status().error_code(), EIO);
  EXPECT_NE(
      std::string(done.status().error_cstr()).find("fsync snapshot directory"),
      std::string::npos)
      << done.status().error_cstr();
  std::vector<std::string> addedFiles;
  writer.list_files(&addedFiles);
  EXPECT_TRUE(addedFiles.empty());

  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// Replicates `commandBytes` and waits up to 30 s until the adapter has applied
// it. Returns false on timeout.
bool replicateAndWaitForApply(BraftNode& node, const std::string& commandBytes) {
  const int64_t appliedBefore = node.appliedIndexInfo().lastAppliedIndex;
  if (!node.replicate(commandBytes).ok()) {
    return false;
  }
  return waitUntil(
      [&node, appliedBefore]() {
        return node.appliedIndexInfo().lastAppliedIndex > appliedBefore;
      },
      30000);
}

// Triggers snapshots until one runs a save, which the syncer records, within
// 30 s. braft advances its own applied index only after the adapter's
// on_apply returns, so right after an apply braft can still see no new entry
// since its last snapshot; it then skips the save ("the gap between fsm
// applied index and last_snapshot_index is less than 1"), which
// BraftNode::triggerSnapshot reports as kSucceeded. Returns the result of the
// trigger whose save ran, or of the last one tried.
SnapshotTriggerResult triggerSnapshotUntilASaveRuns(
    BraftNode& node, const SyncEventLog& log) {
  SnapshotTriggerResult result;
  static_cast<void>(waitUntil(
      [&node, &log, &result]() {
        result = node.triggerSnapshot();
        return !log.events().empty();
      },
      30000));
  return result;
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_braftNodeSnapshotFsyncsAndFailsThroughRealBraft) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), &syncer);

  BraftNodeConfig config{
      .groupId = "deterministic_state_machine_adapter_fsync_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + tempDir + "/snapshot",
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  BraftNode node(config, &adapter);
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  google::protobuf::BoolValue command;
  command.set_value(true);
  const absl::StatusOr<std::string> commandBytes = codec.encodeCommand(command);
  ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();
  ASSERT_TRUE(replicateAndWaitForApply(node, *commandBytes))
      << "the first command was not applied within 30 s";

  // braft hands the adapter its temporary snapshot directory; the adapter
  // fsyncs the file in it and then the directory, and braft reports success
  // only after on_snapshot_save has run both.
  const SnapshotTriggerResult succeeded =
      triggerSnapshotUntilASaveRuns(node, log);
  ASSERT_FALSE(log.events().empty()) << "no snapshot save ran within 30 s";
  ASSERT_EQ(succeeded.outcome, SnapshotOutcome::kSucceeded)
      << succeeded.status;
  const std::vector<std::string> events = log.events();
  ASSERT_EQ(events.size(), 2U);
  const std::string filePrefix = "syncFile:";
  const std::string directoryPrefix = "syncDirectory:";
  ASSERT_EQ(events[0].rfind(filePrefix, 0), 0U) << events[0];
  ASSERT_EQ(events[1].rfind(directoryPrefix, 0), 0U) << events[1];
  const std::string syncedDirectory =
      events[1].substr(directoryPrefix.size());
  EXPECT_EQ(
      events[0].substr(filePrefix.size()),
      syncedDirectory + "/deterministic_snapshot.bin");
  EXPECT_EQ(syncedDirectory.rfind(tempDir + "/snapshot/", 0), 0U)
      << syncedDirectory;

  // A failed fsync fails braft's snapshot, and the node reports it.
  log.clear();
  syncer.setFailSyncFile(true);
  ASSERT_TRUE(replicateAndWaitForApply(node, *commandBytes))
      << "the second command was not applied within 30 s";
  const SnapshotTriggerResult failed = triggerSnapshotUntilASaveRuns(node, log);
  ASSERT_FALSE(log.events().empty()) << "no snapshot save ran within 30 s";
  EXPECT_EQ(failed.outcome, SnapshotOutcome::kFailed) << failed.status;
  EXPECT_FALSE(failed.status.ok());
  ASSERT_EQ(log.events().size(), 1U);
  EXPECT_EQ(log.events()[0].rfind(filePrefix, 0), 0U);

  ASSERT_TRUE(node.stop().ok());
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

TEST(
    DeterministicStateMachineAdapterTest,
    test_syncSnapshotStorageMakesThePublishedSnapshotDurable) {
  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  const std::string snapshotRoot = tempDir + "/snapshot";
  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(snapshotRoot);

  SyncEventLog log;
  RecordingFileSyncer syncer(&log);
  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), &syncer);
  BraftNodeConfig config{
      .groupId = "deterministic_state_machine_adapter_publish_group",
      .peerId = "127.0.0.1:" + std::to_string(port),
      .initialConf = "127.0.0.1:" + std::to_string(port),
      .logUri = "local://" + tempDir + "/log",
      .raftMetaUri = "local://" + tempDir + "/raft_meta",
      .snapshotUri = "local://" + snapshotRoot,
      .electionTimeoutMs = 300,
      .snapshotIntervalS = 600,
      .disableCli = true,
  };
  BraftNode node(config, &adapter, &syncer);
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  // Nothing published yet.
  const absl::Status beforeSnapshot = node.syncSnapshotStorage();
  EXPECT_EQ(beforeSnapshot.code(), absl::StatusCode::kFailedPrecondition)
      << beforeSnapshot;
  EXPECT_TRUE(log.events().empty());

  google::protobuf::BoolValue command;
  command.set_value(true);
  const absl::StatusOr<std::string> commandBytes = codec.encodeCommand(command);
  ASSERT_TRUE(commandBytes.ok()) << commandBytes.status();

  for (int round = 0; round < 2; ++round) {
    ASSERT_TRUE(replicateAndWaitForApply(node, *commandBytes))
        << "round " << round << ": the command was not applied within 30 s";
    // The log still holds the previous round's storage syncs; a save run by
    // this round's snapshot is what the trigger below waits for.
    log.clear();
    const SnapshotTriggerResult snapshot =
        triggerSnapshotUntilASaveRuns(node, log);
    ASSERT_FALSE(log.events().empty())
        << "round " << round << ": no snapshot save ran within 30 s";
    ASSERT_EQ(snapshot.outcome, SnapshotOutcome::kSucceeded)
        << snapshot.status;
    const std::string published = absl::StrFormat(
        "%s/snapshot_%020d", snapshotRoot, snapshot.appliedIndexAtTrigger);
    ASSERT_TRUE(std::filesystem::is_directory(published)) << published;

    log.clear();
    const absl::Status synced = node.syncSnapshotStorage();
    ASSERT_TRUE(synced.ok()) << synced;
    EXPECT_EQ(
        log.events(),
        (std::vector<std::string>{
            "syncFile:" + published + "/__raft_snapshot_meta",
            "syncFile:" + published + "/deterministic_snapshot.bin",
            "syncDirectory:" + published,
            "syncDirectory:" + snapshotRoot,
        }))
        << "round " << round;
  }

  ASSERT_TRUE(node.stop().ok());
  log.clear();
  EXPECT_TRUE(node.syncSnapshotStorage().ok());
  EXPECT_EQ(log.events().size(), 4U);
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// One single-voter braft node over a ToggleStateMachine adapter whose
// snapshot saves are recorded in `log`, for the trigger outcome tests.
struct TriggerSnapshotNode {
  explicit TriggerSnapshotNode(const std::string& groupId)
      : tempDir(createTempDir()),
        syncer(&log),
        adapter(&stateMachine, &codec, &codec, noCrashOptions(), &syncer) {
    std::filesystem::create_directories(tempDir + "/log");
    std::filesystem::create_directories(tempDir + "/raft_meta");
    std::filesystem::create_directories(tempDir + "/snapshot");
    const int port = findFreePort();
    node = std::make_unique<BraftNode>(
        BraftNodeConfig{
            .groupId = groupId,
            .peerId = "127.0.0.1:" + std::to_string(port),
            .initialConf = "127.0.0.1:" + std::to_string(port),
            .logUri = "local://" + tempDir + "/log",
            .raftMetaUri = "local://" + tempDir + "/raft_meta",
            .snapshotUri = "local://" + tempDir + "/snapshot",
            .electionTimeoutMs = 300,
            .snapshotIntervalS = 600,
            .disableCli = true,
        },
        &adapter);
    google::protobuf::BoolValue command;
    command.set_value(true);
    commandBytes = *codec.encodeCommand(command);
  }

  ~TriggerSnapshotNode() {
    static_cast<void>(node->stop());
    static_cast<void>(std::filesystem::remove_all(tempDir));
  }

  std::string tempDir;
  SyncEventLog log;
  RecordingFileSyncer syncer;
  ToggleStateMachine stateMachine;
  BoolCodec codec;
  DeterministicStateMachineAdapter adapter;
  std::unique_ptr<BraftNode> node;
  std::string commandBytes;
};

// A save reports the snapshot braft published: its index is braft's
// snapshot_<index> and equals the applied index it covers.
TEST(
    DeterministicStateMachineAdapterTest,
    test_triggerSnapshotReportsTheIndexOfTheSnapshotBraftSaved) {
  TriggerSnapshotNode fixture("deterministic_state_machine_adapter_saved_group");
  BraftNode& node = *fixture.node;
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));

  for (int round = 0; round < 2; ++round) {
    ASSERT_TRUE(replicateAndWaitForApply(node, fixture.commandBytes))
        << "round " << round << ": the command was not applied within 30 s";
    const int64_t applied = node.appliedIndexInfo().lastAppliedIndex;
    fixture.log.clear();
    const SnapshotTriggerResult saved =
        triggerSnapshotUntilASaveRuns(node, fixture.log);
    ASSERT_FALSE(fixture.log.events().empty())
        << "round " << round << ": no snapshot save ran within 30 s";
    ASSERT_EQ(saved.outcome, SnapshotOutcome::kSucceeded) << saved.status;
    const absl::StatusOr<int64_t> published = node.latestSnapshotIndex();
    ASSERT_TRUE(published.ok()) << published.status();
    EXPECT_EQ(saved.snapshotIndexAfterCompletion, *published)
        << "round " << round;
    EXPECT_EQ(saved.snapshotIndexAfterCompletion, applied) << "round " << round;
  }
}

// A trigger with nothing applied since the last snapshot: braft's gap check
// skips the save and reports success. triggerSnapshot reports the skip, and
// the existing snapshot's index, rather than kSucceeded.
TEST(
    DeterministicStateMachineAdapterTest,
    test_triggerSnapshotWithNothingNewReportsSkippedUpToDate) {
  TriggerSnapshotNode fixture("deterministic_state_machine_adapter_skip_group");
  BraftNode& node = *fixture.node;
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  ASSERT_TRUE(replicateAndWaitForApply(node, fixture.commandBytes))
      << "the command was not applied within 30 s";
  const SnapshotTriggerResult saved =
      triggerSnapshotUntilASaveRuns(node, fixture.log);
  ASSERT_FALSE(fixture.log.events().empty()) << "no snapshot save ran within 30 s";
  ASSERT_EQ(saved.outcome, SnapshotOutcome::kSucceeded) << saved.status;

  fixture.log.clear();
  const SnapshotTriggerResult skipped = node.triggerSnapshot();
  EXPECT_TRUE(skipped.status.ok()) << skipped.status;
  EXPECT_EQ(skipped.outcome, SnapshotOutcome::kSkippedUpToDate);
  EXPECT_EQ(
      skipped.snapshotIndexAfterCompletion, saved.snapshotIndexAfterCompletion);
  EXPECT_TRUE(fixture.log.events().empty()) << "braft ran a save";
}

// Holds a snapshot save's file fsync until the test opens it.
class SnapshotWriteGate {
 public:
  // Called from inside syncFile: records the entry and blocks until open().
  void enterAndWait() {
    std::unique_lock<std::mutex> lock(mutex_);
    entered_ = true;
    conditionVariable_.notify_all();
    conditionVariable_.wait(lock, [this]() { return open_; });
  }

  // Waits up to 60 s for a save to reach the fsync. Returns whether it did.
  bool waitEntered() {
    std::unique_lock<std::mutex> lock(mutex_);
    return conditionVariable_.wait_for(
        lock, std::chrono::seconds(60), [this]() { return entered_; });
  }

  bool entered() {
    std::lock_guard<std::mutex> lock(mutex_);
    return entered_;
  }

  void open() {
    std::lock_guard<std::mutex> lock(mutex_);
    open_ = true;
    conditionVariable_.notify_all();
  }

 private:
  std::mutex mutex_;
  std::condition_variable conditionVariable_;
  bool entered_ = false;
  bool open_ = false;
};

// The snapshot write and its fsyncs run off braft's FSM thread: while a save
// is held inside its file fsync, the node still applies new entries, and the
// save then completes and reports success.
TEST(
    DeterministicStateMachineAdapterTest,
    test_applyProceedsWhileASnapshotWriteIsInProgress) {
  TriggerSnapshotNode fixture(
      "deterministic_state_machine_adapter_async_write_group");
  BraftNode& node = *fixture.node;
  SnapshotWriteGate gate;
  fixture.syncer.setOnSyncFile(
      [&gate](const absl::string_view /*path*/) { gate.enterAndWait(); });
  ASSERT_TRUE(node.start().ok());
  ASSERT_TRUE(waitUntil([&node]() { return node.isLeader(); }, 5000));
  ASSERT_TRUE(replicateAndWaitForApply(node, fixture.commandBytes))
      << "the first command was not applied within 30 s";
  const int64_t appliedBefore = node.appliedIndexInfo().lastAppliedIndex;

  // triggerSnapshot blocks until the save's `done` runs, so it runs on its
  // own thread; it retries while braft skips the save as up to date.
  std::future<SnapshotTriggerResult> saved =
      std::async(std::launch::async, [&node, &gate]() {
        SnapshotTriggerResult result;
        static_cast<void>(waitUntil(
            [&node, &gate, &result]() {
              result = node.triggerSnapshot();
              return gate.entered();
            },
            60000));
        return result;
      });
  const bool saveReachedFsync = gate.waitEntered();

  // While the save is held: replicate a new entry and read the applied index.
  // Both block for as long as the FSM thread (or the adapter's state lock) is
  // held, so they run on their own thread and the gate is opened whatever
  // happened.
  std::future<int64_t> appliedDuringWrite =
      std::async(std::launch::async, [&node, &fixture]() -> int64_t {
        if (!node.replicate(fixture.commandBytes).ok()) {
          return -1;
        }
        return node.appliedIndexInfo().lastAppliedIndex;
      });
  const bool appliedDuringSave =
      appliedDuringWrite.wait_for(std::chrono::seconds(60)) ==
      std::future_status::ready;
  const bool saveStillHeld = saved.wait_for(std::chrono::seconds(0)) !=
      std::future_status::ready;
  gate.open();

  EXPECT_TRUE(saveReachedFsync) << "no snapshot save reached its fsync in 60 s";
  EXPECT_TRUE(appliedDuringSave)
      << "the entry was not applied within 60 s while the snapshot write was "
         "held";
  EXPECT_TRUE(saveStillHeld);
  EXPECT_GT(appliedDuringWrite.get(), appliedBefore);
  const SnapshotTriggerResult result = saved.get();
  EXPECT_EQ(result.outcome, SnapshotOutcome::kSucceeded) << result.status;
  // The save covers the state as of the trigger, not the entry applied while
  // it was being written.
  const absl::StatusOr<int64_t> published = node.latestSnapshotIndex();
  ASSERT_TRUE(published.ok()) << published.status();
  EXPECT_EQ(*published, appliedBefore);
}


// Commands of two types: "0"/"1" decode to a BoolValue, "s:<text>" to a
// StringValue, so the default ICommandCodec::commandTypeName names them
// "BoolValue" and "StringValue". Snapshots are a BoolValue.
class TwoTypeCodec final : public ICommandCodec, public ISnapshotCodec {
 public:
  std::string schemaRevision() const override {
    return "two-type-test-0000000";
  }

  absl::StatusOr<std::string> encodeCommand(
      const google::protobuf::Message& command) const override {
    if (const auto* boolCommand =
            dynamic_cast<const google::protobuf::BoolValue*>(&command);
        boolCommand != nullptr) {
      return boolCommand->value() ? "1" : "0";
    }
    if (const auto* stringCommand =
            dynamic_cast<const google::protobuf::StringValue*>(&command);
        stringCommand != nullptr) {
      return "s:" + stringCommand->value();
    }
    return absl::InvalidArgumentError("expected BoolValue or StringValue");
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeCommand(
      const absl::string_view bytes) const override {
    if (bytes == "0" || bytes == "1") {
      auto message = std::make_unique<google::protobuf::BoolValue>();
      message->set_value(bytes == "1");
      return message;
    }
    if (bytes.substr(0, 2) == "s:") {
      auto message = std::make_unique<google::protobuf::StringValue>();
      message->set_value(std::string(bytes.substr(2)));
      return message;
    }
    return absl::InvalidArgumentError("invalid two-type command bytes");
  }

  absl::StatusOr<std::string> encodeSnapshot(
      const google::protobuf::Message& snapshot) const override {
    return boolCodec_.encodeSnapshot(snapshot);
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodeSnapshot(
      const absl::string_view bytes) const override {
    return boolCodec_.decodeSnapshot(bytes);
  }

 private:
  BoolCodec boolCodec_;
};

// Toggles on a BoolValue command and counts StringValue commands; the state
// snapshot is the toggle.
class TwoTypeStateMachine final : public IDeterministicStateMachine {
 public:
  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> apply(
      const google::protobuf::Message& command,
      const int64_t logIndex) override {
    if (dynamic_cast<const google::protobuf::StringValue*>(&command) !=
        nullptr) {
      ++stringCommands_;
      auto result = std::make_unique<google::protobuf::BoolValue>();
      result->set_value(toggle_.value());
      return result;
    }
    return toggle_.apply(command, logIndex);
  }

  absl::StatusOr<std::unique_ptr<google::protobuf::Message>> buildSnapshot()
      const override {
    return toggle_.buildSnapshot();
  }

  absl::Status restoreSnapshot(
      const google::protobuf::Message& snapshot) override {
    return toggle_.restoreSnapshot(snapshot);
  }

  int64_t stringCommands() const {
    return stringCommands_;
  }

 private:
  ToggleStateMachine toggle_;
  int64_t stringCommands_ = 0;
};

// A started single-replica BraftNode over `adapter`, leader within 5 s;
// stopped and its directory removed on destruction.
class SingleReplica final {
 public:
  SingleReplica(DeterministicStateMachineAdapter* adapter,
                const std::string& groupId)
      : port_(findFreePort()), tempDir_(createTempDir()) {
    std::filesystem::create_directories(tempDir_ + "/log");
    std::filesystem::create_directories(tempDir_ + "/raft_meta");
    std::filesystem::create_directories(tempDir_ + "/snapshot");
    BraftNodeConfig config{
        .groupId = groupId,
        .peerId = "127.0.0.1:" + std::to_string(port_),
        .initialConf = "127.0.0.1:" + std::to_string(port_),
        .logUri = "local://" + tempDir_ + "/log",
        .raftMetaUri = "local://" + tempDir_ + "/raft_meta",
        .snapshotUri = "local://" + tempDir_ + "/snapshot",
        .electionTimeoutMs = 300,
        .snapshotIntervalS = 600,
        .disableCli = true,
    };
    node_ = std::make_unique<BraftNode>(config, adapter);
  }

  ~SingleReplica() {
    static_cast<void>(node_->stop());
    static_cast<void>(std::filesystem::remove_all(tempDir_));
  }

  // Starts the node and waits until it leads.
  bool start() {
    return node_->start().ok() &&
           waitUntil([this]() { return node_->isLeader(); }, 5000);
  }

  BraftNode& node() {
    return *node_;
  }

 private:
  int port_;
  std::string tempDir_;
  std::unique_ptr<BraftNode> node_;
};

// The adapter records each applied entry's latency under its command type,
// in the type's bvar recorder (served under the registry's prefix) and in the
// window the summary line reports; recordApplyLatency still counts every
// entry.
TEST(
    DeterministicStateMachineAdapterTest,
    test_onApplyRecordsApplyLatencyPerCommandType) {
  BraftUtilsObservability::instance().resetForTests();
  const std::string prefix = "braft_utils_apply_latency_adapter_test_two_types";
  ApplyLatencyByType applyLatencyByType(prefix);
  TwoTypeStateMachine stateMachine;
  TwoTypeCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), nullptr,
      &applyLatencyByType);
  SingleReplica replica(&adapter, "apply_latency_by_type_two_types_group");
  ASSERT_TRUE(replica.start());

  const auto beforeApply = ApplyLatencyByType::Clock::now();
  ASSERT_TRUE(replica.node().replicate("1").ok());
  ASSERT_TRUE(replica.node().replicate("0").ok());
  ASSERT_TRUE(replica.node().replicate("s:hello").ok());
  const auto afterApply = ApplyLatencyByType::Clock::now();
  EXPECT_EQ(stateMachine.stringCommands(), 1);

  EXPECT_EQ(applyLatencyByType.windowCount("BoolValue"), 2);
  EXPECT_EQ(applyLatencyByType.windowCount("StringValue"), 1);
  const bvar::LatencyRecorder* boolRecorder =
      applyLatencyByType.recorder("BoolValue");
  const bvar::LatencyRecorder* stringRecorder =
      applyLatencyByType.recorder("StringValue");
  ASSERT_NE(boolRecorder, nullptr);
  ASSERT_NE(stringRecorder, nullptr);
  EXPECT_EQ(boolRecorder->count(), 2);
  EXPECT_EQ(stringRecorder->count(), 1);
  // bvar serves the name lowercased and underscored.
  EXPECT_EQ(boolRecorder->latency_name(), prefix + "_bool_value_latency");
  EXPECT_FALSE(
      bvar::Variable::describe_exposed(prefix + "_bool_value_latency").empty());
  EXPECT_FALSE(
      bvar::Variable::describe_exposed(prefix + "_string_value_count").empty());

  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_EQ(metrics.applyLatencySampleCount, 3);
  EXPECT_EQ(metrics.applyFailureCount, 0);

  // The window opened at the first entry, no earlier than beforeApply: it is
  // not due 59 s after that, and is due 60 s after the last entry.
  EXPECT_EQ(
      applyLatencyByType.flushIfDueAt(beforeApply + std::chrono::seconds(59)),
      "");
  const std::string summary =
      applyLatencyByType.flushIfDueAt(afterApply + std::chrono::seconds(60));
  EXPECT_TRUE(absl::StartsWith(
      summary, "[braft_utils][event=apply_latency_summary] window_s="))
      << summary;
  const size_t boolAt = summary.find(" BoolValue:n=2,mean_us=");
  const size_t stringAt = summary.find(" StringValue:n=1,mean_us=");
  EXPECT_NE(boolAt, std::string::npos) << summary;
  EXPECT_NE(stringAt, std::string::npos) << summary;
  EXPECT_LT(boolAt, stringAt) << "types are listed in sorted order: " << summary;
  // The summary closed the window.
  EXPECT_EQ(
      applyLatencyByType.flushIfDueAt(afterApply + std::chrono::seconds(61)),
      "");
  EXPECT_EQ(applyLatencyByType.windowCount("BoolValue"), 0);
  // bvar's counts are not reset by a summary.
  EXPECT_EQ(boolRecorder->count(), 2);
}

// An entry that fails to decode has no command type; it is recorded as
// `undecodable`. The entries go to braft::Node::apply without a closure, and
// the test waits on the registry instead.
TEST(
    DeterministicStateMachineAdapterTest,
    test_onApplyRecordsUndecodableEntries) {
  BraftUtilsObservability::instance().resetForTests();
  ApplyLatencyByType applyLatencyByType(
      "braft_utils_apply_latency_adapter_test_undecodable");
  TwoTypeStateMachine stateMachine;
  TwoTypeCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), nullptr,
      &applyLatencyByType);

  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  braft::PeerId peerId;
  ASSERT_EQ(peerId.parse("127.0.0.1:" + std::to_string(port)), 0);
  auto server = std::make_unique<brpc::Server>();
  ASSERT_EQ(braft::add_service(server.get(), peerId.addr), 0);
  ASSERT_EQ(server->Start(peerId.addr, nullptr), 0);

  braft::NodeOptions nodeOptions;
  ASSERT_EQ(
      nodeOptions.initial_conf.parse_from("127.0.0.1:" + std::to_string(port)),
      0);
  nodeOptions.election_timeout_ms = 300;
  nodeOptions.snapshot_interval_s = 600;
  nodeOptions.disable_cli = true;
  nodeOptions.fsm = &adapter;
  nodeOptions.node_owns_fsm = false;
  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");
  nodeOptions.log_uri = "local://" + tempDir + "/log";
  nodeOptions.raft_meta_uri = "local://" + tempDir + "/raft_meta";
  nodeOptions.snapshot_uri = "local://" + tempDir + "/snapshot";

  braft::Node node("apply_latency_by_type_undecodable_group", peerId);
  ASSERT_EQ(node.init(nodeOptions), 0);
  ASSERT_TRUE(waitUntil([&node]() { return node.is_leader(); }, 5000));

  for (const std::string bytes : {"1", "not-a-command"}) {
    butil::IOBuf log;
    log.append(bytes.data(), bytes.size());
    braft::Task task;
    task.data = &log;
    task.done = nullptr;
    node.apply(task);
  }
  EXPECT_TRUE(waitUntil(
      [&applyLatencyByType]() {
        return applyLatencyByType.windowCount("undecodable") > 0;
      },
      30000))
      << "the undecodable entry was not recorded within 30 s";

  EXPECT_EQ(applyLatencyByType.windowCount("BoolValue"), 1);
  EXPECT_EQ(applyLatencyByType.windowCount("undecodable"), 1);
  const bvar::LatencyRecorder* undecodable =
      applyLatencyByType.recorder("undecodable");
  ASSERT_NE(undecodable, nullptr);
  EXPECT_EQ(undecodable->count(), 1);
  const BraftUtilsObservabilitySnapshot metrics =
      BraftUtilsObservability::instance().snapshot();
  EXPECT_EQ(metrics.applyLatencySampleCount, 2);
  EXPECT_EQ(metrics.decodeFailureCount, 1);

  node.shutdown(nullptr);
  node.join();
  server->Stop(0);
  server->Join();
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// The summary is due once its window is the summary interval old, reports
// each type's count, mean and max, and a window with no entries logs nothing.
TEST(ApplyLatencyByTypeTest, test_summaryIsDueOnceTheWindowIsAnIntervalOld) {
  ApplyLatencyByType applyLatencyByType(
      "braft_utils_apply_latency_registry_test_summary");
  const auto start = ApplyLatencyByType::Clock::now();
  EXPECT_EQ(applyLatencyByType.flushIfDueAt(start + std::chrono::hours(1)), "");

  applyLatencyByType.recordAt("enqueue", absl::Microseconds(10), start);
  applyLatencyByType.recordAt(
      "nack_expired", absl::Microseconds(400), start + std::chrono::seconds(1));
  applyLatencyByType.recordAt(
      "enqueue", absl::Microseconds(30), start + std::chrono::seconds(2));

  EXPECT_EQ(applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(59)), "");
  const std::string summary =
      applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(60));
  EXPECT_TRUE(absl::StartsWith(
      summary,
      "[braft_utils][event=apply_latency_summary] window_s=60 "
      "enqueue:n=2,mean_us=20,p99_us="))
      << summary;
  EXPECT_TRUE(absl::StrContains(summary, ",max_us=30 nack_expired:n=1,"))
      << summary;
  EXPECT_TRUE(absl::EndsWith(summary, ",max_us=400")) << summary;
  EXPECT_EQ(applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(60)), "");
  EXPECT_EQ(
      applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(600)), "");

  // The next window opens at its first entry and lists only its types.
  applyLatencyByType.recordAt(
      "nack_expired", absl::Microseconds(5), start + std::chrono::seconds(700));
  EXPECT_EQ(
      applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(759)), "");
  const std::string next =
      applyLatencyByType.flushIfDueAt(start + std::chrono::seconds(760));
  EXPECT_TRUE(absl::StartsWith(
      next,
      "[braft_utils][event=apply_latency_summary] window_s=60 "
      "nack_expired:n=1,mean_us=5,p99_us="))
      << next;
  EXPECT_FALSE(absl::StrContains(next, "enqueue")) << next;
  EXPECT_FALSE(
      bvar::Variable::describe_exposed(
          "braft_utils_apply_latency_registry_test_summary_enqueue_latency")
          .empty());
}

// The periodic flush writes a due window's summary to its sink, once, and
// not one that is not yet due. Its ticks and clock are scripted: 59 s after
// the entries, then 60 s, then the thread is told to stop.
TEST(ApplyLatencyByTypeTest, test_periodicFlushWritesADueSummary) {
  const auto t0 = ApplyLatencyByType::Clock::now();
  const std::vector<ApplyLatencyByType::Clock::time_point> tickTimes = {
      t0 + std::chrono::seconds(59), t0 + std::chrono::seconds(60)};
  std::mutex mutex;
  size_t nextTick = 0;
  bool ticksDone = false;
  std::vector<std::string> summaries;
  {
    ApplyLatencyByType applyLatencyByType(
        "braft_utils_apply_latency_registry_test_periodic",
        std::chrono::seconds(60));
    applyLatencyByType.recordAt("enqueue", absl::Microseconds(10), t0);
    applyLatencyByType.recordAt("enqueue", absl::Microseconds(30), t0);
    applyLatencyByType.startPeriodicFlush(
        [&mutex, &nextTick, &ticksDone, &tickTimes]() {
          std::lock_guard<std::mutex> lock(mutex);
          if (nextTick < tickTimes.size()) {
            return true;
          }
          ticksDone = true;
          return false;
        },
        [&mutex, &nextTick, &tickTimes]() {
          std::lock_guard<std::mutex> lock(mutex);
          return tickTimes[nextTick++];
        },
        [&mutex, &summaries](const std::string& summary) {
          std::lock_guard<std::mutex> lock(mutex);
          summaries.push_back(summary);
        });
    // The destructor stops the thread at its next tick; let it run out its
    // scripted ticks first.
    ASSERT_TRUE(waitUntil(
        [&mutex, &ticksDone]() {
          std::lock_guard<std::mutex> lock(mutex);
          return ticksDone;
        },
        30000))
        << "the periodic flush did not run its ticks within 30 s";
  }
  ASSERT_EQ(summaries.size(), 1u);
  EXPECT_TRUE(absl::StartsWith(
      summaries.front(),
      "[braft_utils][event=apply_latency_summary] window_s=60 "
      "enqueue:n=2,mean_us=20,"))
      << summaries.front();
}

// A second registry with a taken prefix cannot expose its recorders, and
// still records.
TEST(ApplyLatencyByTypeTest, test_recordsWhenTheExposedNameIsTaken) {
  const std::string prefix = "braft_utils_apply_latency_registry_test_taken";
  ApplyLatencyByType first(prefix);
  ApplyLatencyByType second(prefix);
  first.record("enqueue", absl::Microseconds(1));
  second.record("enqueue", absl::Microseconds(2));
  second.record("enqueue", absl::Microseconds(3));
  ASSERT_NE(second.recorder("enqueue"), nullptr);
  EXPECT_EQ(second.recorder("enqueue")->count(), 2);
  EXPECT_EQ(second.windowCount("enqueue"), 2);
  EXPECT_EQ(first.recorder("enqueue")->count(), 1);
}

// Records the error code of every Run(); never deletes itself, so a second
// run would be recorded rather than freed memory.
class RunRecordingClosure final : public braft::Closure {
 public:
  void Run() override {
    std::lock_guard<std::mutex> lock(mutex_);
    runCodes_.push_back(status().error_code());
  }

  std::vector<int> runCodes() const {
    std::lock_guard<std::mutex> lock(mutex_);
    return runCodes_;
  }

 private:
  mutable std::mutex mutex_;
  std::vector<int> runCodes_;
};

// A failed entry's closure is run by braft, with braft's state-machine error,
// and not first by the adapter: the adapter releases it before
// set_error_and_rollback, after which braft runs it once.
TEST(
    DeterministicStateMachineAdapterTest,
    test_onApplyRunsAFailedEntrysClosureOnce) {
  TwoTypeStateMachine stateMachine;
  TwoTypeCodec codec;
  ApplyLatencyByType applyLatencyByType(
      "braft_utils_apply_latency_adapter_test_closure_once");
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), nullptr,
      &applyLatencyByType);

  const int port = findFreePort();
  const std::string tempDir = createTempDir();
  braft::PeerId peerId;
  ASSERT_EQ(peerId.parse("127.0.0.1:" + std::to_string(port)), 0);
  auto server = std::make_unique<brpc::Server>();
  ASSERT_EQ(braft::add_service(server.get(), peerId.addr), 0);
  ASSERT_EQ(server->Start(peerId.addr, nullptr), 0);

  braft::NodeOptions nodeOptions;
  ASSERT_EQ(
      nodeOptions.initial_conf.parse_from("127.0.0.1:" + std::to_string(port)),
      0);
  nodeOptions.election_timeout_ms = 300;
  nodeOptions.snapshot_interval_s = 600;
  nodeOptions.disable_cli = true;
  nodeOptions.fsm = &adapter;
  nodeOptions.node_owns_fsm = false;
  std::filesystem::create_directories(tempDir + "/log");
  std::filesystem::create_directories(tempDir + "/raft_meta");
  std::filesystem::create_directories(tempDir + "/snapshot");
  nodeOptions.log_uri = "local://" + tempDir + "/log";
  nodeOptions.raft_meta_uri = "local://" + tempDir + "/raft_meta";
  nodeOptions.snapshot_uri = "local://" + tempDir + "/snapshot";

  braft::Node node("apply_closure_once_group", peerId);
  ASSERT_EQ(node.init(nodeOptions), 0);
  ASSERT_TRUE(waitUntil([&node]() { return node.is_leader(); }, 5000));

  // Outlives the node, so a run after the test's checks is still safe.
  auto done = std::make_unique<RunRecordingClosure>();
  const std::string bytes = "not-a-command";
  butil::IOBuf log;
  log.append(bytes.data(), bytes.size());
  braft::Task task;
  task.data = &log;
  task.done = done.get();
  node.apply(task);

  ASSERT_TRUE(waitUntil(
      [&done]() { return !done->runCodes().empty(); }, 30000))
      << "the failed entry's closure did not run within 30 s";
  EXPECT_EQ(done->runCodes().front(), braft::ESTATEMACHINE);

  node.shutdown(nullptr);
  node.join();
  EXPECT_EQ(done->runCodes().size(), 1u);
  server->Stop(0);
  server->Join();
  static_cast<void>(std::filesystem::remove_all(tempDir));
}

// BraftNode::replicate waits on a closure on its stack; a failed entry
// returns the adapter's error through braft's status, and runs that closure
// only once.
TEST(
    DeterministicStateMachineAdapterTest,
    test_replicateOfAFailedEntryReturnsTheAdaptersError) {
  ApplyLatencyByType applyLatencyByType(
      "braft_utils_apply_latency_adapter_test_replicate_failure");
  TwoTypeStateMachine stateMachine;
  TwoTypeCodec codec;
  DeterministicStateMachineAdapter adapter(
      &stateMachine, &codec, &codec, noCrashOptions(), nullptr,
      &applyLatencyByType);
  SingleReplica replica(&adapter, "apply_replicate_failure_group");
  ASSERT_TRUE(replica.start());

  ASSERT_TRUE(replica.node().replicate("1").ok());
  const absl::Status status = replica.node().replicate("not-a-command");
  ASSERT_FALSE(status.ok());
  EXPECT_TRUE(absl::StrContains(status.message(), "decodeCommand failed"))
      << status;
}

}  // namespace
}  // namespace lumesof::braft_utils
