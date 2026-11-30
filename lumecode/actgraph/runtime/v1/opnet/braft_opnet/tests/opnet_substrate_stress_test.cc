#include <arpa/inet.h>
#include <netinet/in.h>
#include <poll.h>
#include <signal.h>
#include <sys/socket.h>
#include <sys/types.h>
#include <sys/un.h>
#include <sys/wait.h>
#include <unistd.h>

#include <array>
#include <algorithm>
#include <atomic>
#include <chrono>
#include <cstddef>
#include <cstdint>
#include <cstdlib>
#include <cstdio>
#include <cerrno>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <random>
#include <string>
#include <thread>
#include <unordered_map>
#include <utility>
#include <vector>

#include "absl/cleanup/cleanup.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/str_cat.h"
#include "absl/strings/str_format.h"
#include "absl/strings/str_join.h"
#include "absl/strings/match.h"
#include "absl/strings/str_split.h"
#include "absl/strings/strip.h"
#include <folly/coro/BlockingWait.h>
#include <folly/coro/Collect.h>
#include <folly/coro/Task.h>
#include <folly/executors/CPUThreadPoolExecutor.h>
#include <folly/Singleton.h>
#include <gflags/gflags.h>
#include <gtest/gtest.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/queue_common.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_manager_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_client.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_substrate_node_stream_client.h"

DEFINE_string(
    substrate_binary,
    "",
    "Path to the substrate binary under test.");
DEFINE_int32(
    num_replicas,
    1,
    "Replica count for stress test cluster (1, 3, or 5).");
DEFINE_int32(
    num_queues,
    16,
    "Number of queues to create.");
DEFINE_int32(
    num_producers_per_queue,
    4,
    "Number of producers per queue.");
DEFINE_int32(
    num_consumers_per_queue,
    4,
    "Number of consumers per queue.");
DEFINE_int32(
    messages_per_producer,
    100,
    "Messages each producer publishes.");
DEFINE_int32(
    worker_thread_pool_size,
    8,
    "Coroutine worker threadpool size.");
DEFINE_double(
    replica_network_fault_rate,
    0.0,
    "Per-replica fault event rate in Hz (events/second) for replica links.");
DEFINE_double(
    client_network_fault_rate,
    0.0,
    "Per-proxy fault event rate in Hz (events/second) for client links.");
DEFINE_int32(
    network_fault_duration_millis,
    100,
    "Fault outage duration in milliseconds.");
DEFINE_double(
    network_fault_jitter_fraction,
    0.1,
    "Fractional jitter applied to fault interval (for example 0.1 means +/-10%).");
DEFINE_bool(
    verbose,
    false,
    "Enable debug/conditional substrate logging for this test.");
DEFINE_bool(
    enable_enqueue_then_dequeue_merge,
    false,
    "Enable substrate enqueue-then-dequeue merged op in spawned replicas.");
DEFINE_bool(
    enable_scatter_then_dequeue_merge,
    false,
    "Enable substrate scatter-then-dequeue merged op in spawned replicas.");
DEFINE_bool(
    enable_enqueue_try_gather_merge,
    false,
    "Enable substrate enqueue-try-gather merged op in spawned replicas.");
DEFINE_int32(
    bootstrap_scatter_gather_pair_count,
    64,
    "Number of scatterer/gatherer pairs to create in bootstrap diagnostics.");
DEFINE_int32(
    bootstrap_phase_settle_delay_millis,
    100,
    "Delay before sampling replica memory after each bootstrap phase.");
DEFINE_int32(
    scatter_gather_cycles_per_pair,
    16,
    "Number of scatter/gather request cycles to drive per scatterer/gatherer pair.");

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet {
namespace {

// The node bind token every bind presents (substrate design §16), from the
// substrate manager as the OpNet manager fetches it; empty when the manager
// refuses, so the bind then fails with the reason in its status.
std::string nodeBindTokenOrEmpty(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const std::string& jobId,
    const std::string& nodeId) {
  const absl::StatusOr<std::string> token =
      managerClient.getNodeBindToken(jobId, nodeId);
  return token.ok() ? *token : "";
}


namespace substrate =
    lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate;
using namespace substrate;

constexpr int64_t kPendingAckMaxDurationMillis = 30000;
constexpr int kStartupRetryAttempts = 200;
constexpr int kStartupRetryDelayMillis = 100;
constexpr int kQueueEmptyRetryAttempts = 300;
constexpr int kQueueEmptyRetryDelayMillis = 100;
constexpr int kOperationRetryDelayMillis = 2;
constexpr int kMaxOperationAttempts = 20000;
constexpr int kDefaultTcpListenBacklog = 128;

absl::StatusOr<int> findFreePort() {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("failed to create socket");
  }

  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = 0;
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return absl::InternalError("failed to bind socket");
  }

  socklen_t addrLen = sizeof(addr);
  if (::getsockname(fd, reinterpret_cast<sockaddr*>(&addr), &addrLen) != 0) {
    ::close(fd);
    return absl::InternalError("failed to resolve socket address");
  }
  const int port = ntohs(addr.sin_port);
  ::close(fd);
  if (port <= 0) {
    return absl::InternalError("invalid port allocated");
  }
  return port;
}

absl::StatusOr<int> createTcpListenSocket(const int port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("failed to create tcp listen socket");
  }
  int enable = 1;
  static_cast<void>(
      ::setsockopt(fd, SOL_SOCKET, SO_REUSEADDR, &enable, sizeof(enable)));
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_addr.s_addr = htonl(INADDR_LOOPBACK);
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::bind(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return absl::InternalError("failed to bind tcp listen socket");
  }
  if (::listen(fd, kDefaultTcpListenBacklog) != 0) {
    ::close(fd);
    return absl::InternalError("failed to listen on tcp socket");
  }
  return fd;
}

absl::StatusOr<std::pair<std::string, int>> parseTcpTarget(
    const std::string& target) {
  constexpr absl::string_view kTcpPrefix = "tcp://";
  if (!absl::StartsWith(target, kTcpPrefix)) {
    return absl::InvalidArgumentError(
        absl::StrCat("expected tcp:// target, got: ", target));
  }
  const std::string hostPort =
      target.substr(static_cast<size_t>(kTcpPrefix.size()));
  const size_t colonIndex = hostPort.rfind(':');
  if (
      colonIndex == std::string::npos || colonIndex == 0 ||
      colonIndex + 1 >= hostPort.size()) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid tcp target: ", target));
  }
  int port = 0;
  try {
    port = std::stoi(hostPort.substr(colonIndex + 1));
  } catch (...) {
    return absl::InvalidArgumentError(
        absl::StrCat("invalid tcp port in target: ", target));
  }
  if (port <= 0 || port > 65535) {
    return absl::InvalidArgumentError(
        absl::StrCat("tcp port out of range in target: ", target));
  }
  return std::make_pair(hostPort.substr(0, colonIndex), port);
}

absl::StatusOr<int> connectTcpSocket(
    const std::string& host,
    const int port) {
  const int fd = ::socket(AF_INET, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("failed to create tcp connect socket");
  }
  sockaddr_in addr{};
  addr.sin_family = AF_INET;
  addr.sin_port = htons(static_cast<uint16_t>(port));
  if (::inet_pton(AF_INET, host.c_str(), &addr.sin_addr) != 1) {
    ::close(fd);
    return absl::InvalidArgumentError(
        absl::StrCat("invalid IPv4 host: ", host));
  }
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return absl::UnavailableError(
        absl::StrCat("tcp connect failed host=", host, " port=", port));
  }
  return fd;
}

absl::StatusOr<int> connectUnixSocket(const std::string& path) {
  const int fd = ::socket(AF_UNIX, SOCK_STREAM, 0);
  if (fd < 0) {
    return absl::InternalError("failed to create unix socket");
  }
  sockaddr_un addr{};
  addr.sun_family = AF_UNIX;
  if (path.size() >= sizeof(addr.sun_path)) {
    ::close(fd);
    return absl::InvalidArgumentError(
        absl::StrCat("unix socket path too long: ", path));
  }
  std::snprintf(addr.sun_path, sizeof(addr.sun_path), "%s", path.c_str());
  if (::connect(fd, reinterpret_cast<sockaddr*>(&addr), sizeof(addr)) != 0) {
    ::close(fd);
    return absl::UnavailableError(
        absl::StrCat("unix connect failed path=", path));
  }
  return fd;
}

double jitteredMillis(
    const double baseMillis,
    const double jitterFraction,
    std::mt19937_64* random) {
  if (baseMillis <= 0.0 || random == nullptr || jitterFraction <= 0.0) {
    return std::max(baseMillis, 1.0);
  }
  const double boundedJitter = std::clamp(jitterFraction, 0.0, 1.0);
  std::uniform_real_distribution<double> distribution(
      1.0 - boundedJitter,
      1.0 + boundedJitter);
  return std::max(baseMillis * distribution(*random), 1.0);
}

class FaultInjectingTcpProxy final {
 public:
  struct Options {
    std::string backendTarget;
    double faultRateHz = 0.0;
    int faultDurationMillis = 100;
    double faultJitterFraction = 0.1;
    bool verbose = false;
    uint64_t randomSeed = 0;
    std::string name;
  };

  explicit FaultInjectingTcpProxy(Options options)
      : options_(std::move(options)) {}

  absl::StatusOr<std::string> start() {
    const absl::StatusOr<int> listenPort = findFreePort();
    if (!listenPort.ok()) {
      return listenPort.status();
    }
    const absl::StatusOr<int> listenFd = createTcpListenSocket(*listenPort);
    if (!listenFd.ok()) {
      return listenFd.status();
    }
    listenFd_.store(*listenFd, std::memory_order_release);
    listenTarget_ = absl::StrCat("tcp://127.0.0.1:", *listenPort);

    stopRequested_.store(false, std::memory_order_release);
    acceptThread_ = std::thread([this]() { _acceptLoop(); });
    if (options_.faultRateHz > 0.0) {
      faultThread_ = std::thread([this]() { _faultLoop(); });
    }
    return listenTarget_;
  }

  void stop() {
    stopRequested_.store(true, std::memory_order_release);
    _setFaultActive(false);
    const int listenFd = listenFd_.exchange(-1, std::memory_order_acq_rel);
    if (listenFd >= 0) {
      static_cast<void>(::shutdown(listenFd, SHUT_RDWR));
      static_cast<void>(::close(listenFd));
    }
    if (acceptThread_.joinable()) {
      acceptThread_.join();
    }
    if (faultThread_.joinable()) {
      faultThread_.join();
    }
    _closeAllSessions();
    {
      std::lock_guard<std::mutex> lock(sessionThreadsMutex_);
      for (std::thread& sessionThread : sessionThreads_) {
        if (sessionThread.joinable()) {
          sessionThread.join();
        }
      }
      sessionThreads_.clear();
    }
  }

  const std::string& listenTarget() const {
    return listenTarget_;
  }

 private:
  struct Session {
    int id = 0;
    int clientFd = -1;
    int backendFd = -1;
  };

  static void _closeFd(int* fd) {
    if (fd != nullptr && *fd >= 0) {
      static_cast<void>(::shutdown(*fd, SHUT_RDWR));
      static_cast<void>(::close(*fd));
      *fd = -1;
    }
  }

  static bool _sendAll(const int fd, const void* data, size_t size) {
    const char* buffer = static_cast<const char*>(data);
    size_t offset = 0;
    while (offset < size) {
      const ssize_t sent = ::send(fd, buffer + offset, size - offset, 0);
      if (sent < 0) {
        if (errno == EINTR) {
          continue;
        }
        return false;
      }
      if (sent == 0) {
        return false;
      }
      offset += static_cast<size_t>(sent);
    }
    return true;
  }

  absl::StatusOr<int> _connectBackend() const {
    constexpr absl::string_view kUnixPrefix = "unix://";
    constexpr absl::string_view kTcpPrefix = "tcp://";
    if (absl::StartsWith(options_.backendTarget, kUnixPrefix)) {
      const std::string path = options_.backendTarget.substr(
          static_cast<size_t>(kUnixPrefix.size()));
      return connectUnixSocket(path);
    }
    if (absl::StartsWith(options_.backendTarget, kTcpPrefix)) {
      const absl::StatusOr<std::pair<std::string, int>> hostPort =
          parseTcpTarget(options_.backendTarget);
      if (!hostPort.ok()) {
        return hostPort.status();
      }
      return connectTcpSocket(hostPort->first, hostPort->second);
    }
    return absl::InvalidArgumentError(
        absl::StrCat("unsupported backend target: ", options_.backendTarget));
  }

  void _acceptLoop() {
    while (!stopRequested_.load(std::memory_order_acquire)) {
      const int listenFd = listenFd_.load(std::memory_order_acquire);
      if (listenFd < 0) {
        break;
      }
      sockaddr_storage peerAddr{};
      socklen_t peerAddrLen = sizeof(peerAddr);
      const int clientFd = ::accept(
          listenFd,
          reinterpret_cast<sockaddr*>(&peerAddr),
          &peerAddrLen);
      if (clientFd < 0) {
        if (errno == EINTR) {
          continue;
        }
        if (stopRequested_.load(std::memory_order_acquire)) {
          break;
        }
        continue;
      }

      if (faultActive_.load(std::memory_order_acquire)) {
        static_cast<void>(::close(clientFd));
        continue;
      }

      const absl::StatusOr<int> backendFd = _connectBackend();
      if (!backendFd.ok()) {
        if (options_.verbose) {
          ABSL_LOG(INFO) << "proxy backend connect failed name=" << options_.name
                         << " status=" << backendFd.status();
        }
        static_cast<void>(::close(clientFd));
        continue;
      }

      auto session = std::make_shared<Session>();
      session->clientFd = clientFd;
      session->backendFd = *backendFd;
      {
        std::lock_guard<std::mutex> lock(sessionsMutex_);
        session->id = nextSessionId_++;
        sessions_.emplace(session->id, session);
      }

      std::lock_guard<std::mutex> lock(sessionThreadsMutex_);
      sessionThreads_.emplace_back([this, session]() { _runSession(session); });
    }
  }

  void _runSession(const std::shared_ptr<Session>& session) {
    std::array<char, 65536> buffer{};
    while (!stopRequested_.load(std::memory_order_acquire)) {
      pollfd fds[2]{};
      fds[0].fd = session->clientFd;
      fds[0].events = POLLIN | POLLERR | POLLHUP;
      fds[1].fd = session->backendFd;
      fds[1].events = POLLIN | POLLERR | POLLHUP;
      const int pollResult = ::poll(fds, 2, 1000);
      if (pollResult < 0) {
        if (errno == EINTR) {
          continue;
        }
        break;
      }
      if (pollResult == 0) {
        continue;
      }
      if ((fds[0].revents & (POLLERR | POLLHUP)) != 0) {
        break;
      }
      if ((fds[1].revents & (POLLERR | POLLHUP)) != 0) {
        break;
      }
      if ((fds[0].revents & POLLIN) != 0) {
        const ssize_t readBytes =
            ::recv(session->clientFd, buffer.data(), buffer.size(), 0);
        if (readBytes <= 0 ||
            !_sendAll(
                session->backendFd,
                buffer.data(),
                static_cast<size_t>(readBytes))) {
          break;
        }
      }
      if ((fds[1].revents & POLLIN) != 0) {
        const ssize_t readBytes =
            ::recv(session->backendFd, buffer.data(), buffer.size(), 0);
        if (readBytes <= 0 ||
            !_sendAll(
                session->clientFd,
                buffer.data(),
                static_cast<size_t>(readBytes))) {
          break;
        }
      }
      if (faultActive_.load(std::memory_order_acquire)) {
        break;
      }
    }
    _closeFd(&session->clientFd);
    _closeFd(&session->backendFd);
    std::lock_guard<std::mutex> lock(sessionsMutex_);
    sessions_.erase(session->id);
  }

  void _closeAllSessions() {
    std::vector<std::shared_ptr<Session>> sessions;
    {
      std::lock_guard<std::mutex> lock(sessionsMutex_);
      sessions.reserve(sessions_.size());
      for (const auto& entry : sessions_) {
        sessions.push_back(entry.second);
      }
      sessions_.clear();
    }
    for (const auto& session : sessions) {
      _closeFd(&session->clientFd);
      _closeFd(&session->backendFd);
    }
  }

  void _setFaultActive(const bool active) {
    faultActive_.store(active, std::memory_order_release);
    if (active) {
      if (options_.verbose) {
        ABSL_LOG(INFO) << "proxy fault active name=" << options_.name;
      }
      _closeAllSessions();
    } else if (options_.verbose) {
      ABSL_LOG(INFO) << "proxy fault inactive name=" << options_.name;
    }
  }

  void _faultLoop() {
    std::mt19937_64 random(options_.randomSeed);
    const double intervalMsBase = 1000.0 / options_.faultRateHz;
    while (!stopRequested_.load(std::memory_order_acquire)) {
      const int64_t sleepBeforeFaultMs = static_cast<int64_t>(jitteredMillis(
          intervalMsBase, options_.faultJitterFraction, &random));
      std::this_thread::sleep_for(
          std::chrono::milliseconds(sleepBeforeFaultMs));
      if (stopRequested_.load(std::memory_order_acquire)) {
        break;
      }
      _setFaultActive(true);
      std::this_thread::sleep_for(
          std::chrono::milliseconds(std::max(options_.faultDurationMillis, 1)));
      _setFaultActive(false);
    }
  }

  Options options_;
  std::string listenTarget_;
  std::atomic<bool> stopRequested_{false};
  std::atomic<bool> faultActive_{false};
  std::atomic<int> listenFd_{-1};
  std::thread acceptThread_;
  std::thread faultThread_;
  std::mutex sessionThreadsMutex_;
  std::vector<std::thread> sessionThreads_;
  std::mutex sessionsMutex_;
  std::unordered_map<int, std::shared_ptr<Session>> sessions_;
  int nextSessionId_ = 1;
};

bool isTransientStatusCode(const absl::StatusCode code) {
  return code == absl::StatusCode::kUnavailable ||
      code == absl::StatusCode::kCancelled ||
      code == absl::StatusCode::kDeadlineExceeded ||
      code == absl::StatusCode::kNotFound ||
      code == absl::StatusCode::kResourceExhausted;
}

bool isTransientStatus(const absl::Status& status) {
  return isTransientStatusCode(status.code());
}

absl::Status withContext(
    const absl::Status& status,
    const absl::string_view context) {
  if (status.ok()) {
    return status;
  }
  return absl::Status(
      status.code(),
      absl::StrCat(context, ": ", status.message()));
}

std::string makeUuid(const uint32_t prefix, const uint64_t suffix) {
  const uint64_t truncatedSuffix = suffix & 0xFFFFFFFFFFFFULL;
  return absl::StrFormat(
      "%08x-0000-4000-8000-%012x",
      prefix,
      truncatedSuffix);
}

state_machine::MultiQueueQueueKey makeQueueKey(const std::string& jobId, const int queueIndex) {
  state_machine::MultiQueueQueueKey queueKey;
  queueKey.set_job_id(jobId);
  queueKey.set_queue_id(makeUuid(0x20000000, static_cast<uint64_t>(queueIndex) + 1));
  return queueKey;
}

state_machine::QueueMessage makeMessage(
    const int queueIndex,
    const int producerIndex,
    const int sequence) {
  const uint64_t suffix =
      (static_cast<uint64_t>(queueIndex) << 24) |
      (static_cast<uint64_t>(producerIndex) << 16) |
      static_cast<uint64_t>(sequence);
  state_machine::QueueMessage message;
  message.set_message_id(makeUuid(0x40000000, suffix + 1));
  message.set_payload(
      absl::StrCat(
          "queue=",
          queueIndex,
          ",producer=",
          producerIndex,
          ",sequence=",
          sequence));
  return message;
}

struct ReplicaConfig {
  std::string nodeId;
  std::string raftPeer;
  std::string managerListenTarget;
  std::string nodeListenTarget;
  std::string managerProxyTarget;
  std::string nodeProxyTarget;
  std::string managerClientTarget;
  std::string nodeClientTarget;
  std::filesystem::path rootDir;
  pid_t pid = -1;
};

struct ReplicaMemorySample {
  std::string nodeId;
  pid_t pid = -1;
  int64_t vmRssKb = 0;
  int64_t rssAnonKb = 0;
  int64_t rssFileKb = 0;
};

struct PhaseMemorySnapshot {
  std::string phase;
  std::vector<ReplicaMemorySample> replicaSamples;
};

struct SubstrateClusterOptions {
  int replicaCount = 1;
  std::string binaryPath;
  double replicaNetworkFaultRateHz = 0.0;
  double clientNetworkFaultRateHz = 0.0;
  bool verbose = false;
  int networkFaultDurationMillis = 100;
  double networkFaultJitterFraction = 0.1;
};

class SubstrateCluster final {
 public:
  explicit SubstrateCluster(SubstrateClusterOptions options)
      : options_(std::move(options)) {}

  absl::Status start() {
    if (options_.binaryPath.empty()) {
      return absl::InvalidArgumentError("substrate binary must be provided");
    }
    if (
        options_.replicaCount != 1 &&
        options_.replicaCount != 3 &&
        options_.replicaCount != 5) {
      return absl::InvalidArgumentError(
          absl::StrCat(
              "num_replicas must be one of {1,3,5}; got ",
              options_.replicaCount));
    }
    if (options_.replicaNetworkFaultRateHz < 0.0) {
      return absl::InvalidArgumentError(
          "replica_network_fault_rate must be >= 0");
    }
    if (options_.clientNetworkFaultRateHz < 0.0) {
      return absl::InvalidArgumentError(
          "client_network_fault_rate must be >= 0");
    }
    if (
        options_.replicaNetworkFaultRateHz > 0.0 &&
        options_.replicaCount < 2) {
      return absl::InvalidArgumentError(
          "replica_network_fault_rate requires num_replicas >= 2");
    }
    bool started = false;
    const absl::Cleanup cleanupOnFailure = absl::MakeCleanup([this, &started]() {
      if (!started) {
        this->stop();
      }
    });

    std::vector<std::string> raftPeers;
    raftPeers.reserve(static_cast<size_t>(options_.replicaCount));
    for (int index = 0; index < options_.replicaCount; ++index) {
      const absl::StatusOr<int> raftPort = findFreePort();
      if (!raftPort.ok()) {
        return raftPort.status();
      }
      raftPeers.push_back(absl::StrCat("127.0.0.1:", *raftPort));
    }

    rootDir_ =
        std::filesystem::temp_directory_path() /
        absl::StrCat("opnet_substrate_stress_", ::getpid(), "_", options_.replicaCount);
    std::filesystem::create_directories(rootDir_);

    replicas_.clear();
    replicas_.reserve(static_cast<size_t>(options_.replicaCount));
    clientProxies_.clear();
    clientProxies_.reserve(static_cast<size_t>(options_.replicaCount) * 2);

    for (int index = 0; index < options_.replicaCount; ++index) {
      ReplicaConfig replica;
      replica.nodeId = makeUuid(0x30000000, static_cast<uint64_t>(index) + 1);
      replica.raftPeer = raftPeers[index];
      replica.rootDir = rootDir_ / absl::StrCat("replica_", index);
      std::filesystem::create_directories(replica.rootDir);

      const std::filesystem::path managerSock = replica.rootDir / "manager.sock";
      const std::filesystem::path nodeSock = replica.rootDir / "node.sock";
      std::filesystem::remove(managerSock);
      std::filesystem::remove(nodeSock);
      replica.managerListenTarget =
          absl::StrCat("unix://", managerSock.string());
      replica.nodeListenTarget =
          absl::StrCat("unix://", nodeSock.string());

      auto managerProxy = std::make_unique<FaultInjectingTcpProxy>(
          FaultInjectingTcpProxy::Options{
              .backendTarget = replica.managerListenTarget,
              .faultRateHz = options_.clientNetworkFaultRateHz,
              .faultDurationMillis = options_.networkFaultDurationMillis,
              .faultJitterFraction = options_.networkFaultJitterFraction,
              .verbose = options_.verbose,
              .randomSeed = static_cast<uint64_t>(index * 2 + 101),
              .name = absl::StrCat("manager_proxy_r", index),
          });
      const absl::StatusOr<std::string> managerProxyTarget = managerProxy->start();
      if (!managerProxyTarget.ok()) {
        return managerProxyTarget.status();
      }
      replica.managerProxyTarget = *managerProxyTarget;
      replica.managerClientTarget = replica.managerProxyTarget;
      clientProxies_.push_back(std::move(managerProxy));

      auto nodeProxy = std::make_unique<FaultInjectingTcpProxy>(
          FaultInjectingTcpProxy::Options{
              .backendTarget = replica.nodeListenTarget,
              .faultRateHz = options_.clientNetworkFaultRateHz,
              .faultDurationMillis = options_.networkFaultDurationMillis,
              .faultJitterFraction = options_.networkFaultJitterFraction,
              .verbose = options_.verbose,
              .randomSeed = static_cast<uint64_t>(index * 2 + 102),
              .name = absl::StrCat("node_proxy_r", index),
          });
      const absl::StatusOr<std::string> nodeProxyTarget = nodeProxy->start();
      if (!nodeProxyTarget.ok()) {
        return nodeProxyTarget.status();
      }
      replica.nodeProxyTarget = *nodeProxyTarget;
      replica.nodeClientTarget = replica.nodeProxyTarget;
      clientProxies_.push_back(std::move(nodeProxy));

      replicas_.push_back(std::move(replica));
    }

    std::vector<std::string> managerClientTargets;
    std::vector<std::string> nodeClientTargets;
    managerClientTargets.reserve(replicas_.size());
    nodeClientTargets.reserve(replicas_.size());
    for (const ReplicaConfig& replica : replicas_) {
      managerClientTargets.push_back(replica.managerClientTarget);
      nodeClientTargets.push_back(replica.nodeClientTarget);
    }

    const std::string raftPeersArg = absl::StrJoin(raftPeers, ",");
    const std::string redirectGroup1PeersArg = absl::StrJoin(managerClientTargets, ",");
    const std::string redirectGroup2PeersArg = absl::StrJoin(nodeClientTargets, ",");
    const std::string redirectGroup3PeersArg = absl::StrJoin(nodeClientTargets, ",");

    for (ReplicaConfig& replica : replicas_) {
      const std::filesystem::path logDir = replica.rootDir / "log";
      const std::filesystem::path metaDir = replica.rootDir / "raft_meta";
      const std::filesystem::path snapshotDir = replica.rootDir / "snapshot";
      std::filesystem::create_directories(logDir);
      std::filesystem::create_directories(metaDir);
      std::filesystem::create_directories(snapshotDir);

      std::vector<std::string> args = {
          options_.binaryPath,
          absl::StrCat("--opnet_substrate_replica_count=", options_.replicaCount),
          absl::StrCat("--opnet_substrate_node_id=", replica.nodeId),
          absl::StrCat("--opnet_substrate_raft_peers=", raftPeersArg),
          absl::StrCat("--opnet_substrate_manager_target=", replica.managerListenTarget),
          absl::StrCat("--opnet_substrate_node_target=", replica.nodeListenTarget),
          absl::StrCat("--opnet_substrate_redirect_group_1_peers=", redirectGroup1PeersArg),
          absl::StrCat("--opnet_substrate_redirect_group_2_peers=", redirectGroup2PeersArg),
          absl::StrCat("--opnet_substrate_redirect_group_3_peers=", redirectGroup3PeersArg),
          absl::StrCat("--opnet_substrate_redirect_group_1_hints=", redirectGroup1PeersArg),
          absl::StrCat("--opnet_substrate_redirect_group_2_hints=", redirectGroup2PeersArg),
          absl::StrCat("--opnet_substrate_redirect_group_3_hints=", redirectGroup3PeersArg),
          "--braft_opnet_substrate_raft_group_id=opnet-substrate-stress",
          absl::StrCat("--braft_opnet_substrate_raft_peer_id=", replica.raftPeer),
          absl::StrCat(
              "--braft_opnet_substrate_raft_listen_address=",
              replica.raftPeer),
          absl::StrCat("--braft_opnet_substrate_raft_log_uri=local://", logDir.string()),
          absl::StrCat("--braft_opnet_substrate_raft_meta_uri=local://", metaDir.string()),
          absl::StrCat(
              "--braft_opnet_substrate_raft_snapshot_uri=local://",
              snapshotDir.string()),
          "--braft_opnet_substrate_dequeue_long_poll_timeout_millis=5000",
          absl::StrCat(
              "--braft_opnet_substrate_enable_wake_diagnostics=",
              options_.verbose ? "true" : "false"),
          absl::StrCat(
              "--braft_opnet_substrate_enable_wake_diag_snapshot_reads=",
              options_.verbose ? "true" : "false"),
          absl::StrCat(
              "--braft_opnet_substrate_enable_enqueue_then_dequeue_merge=",
              FLAGS_enable_enqueue_then_dequeue_merge ? "true" : "false"),
          absl::StrCat(
              "--braft_opnet_substrate_enable_scatter_then_dequeue_merge=",
              FLAGS_enable_scatter_then_dequeue_merge ? "true" : "false"),
          absl::StrCat(
              "--braft_opnet_substrate_enable_enqueue_try_gather_merge=",
              FLAGS_enable_enqueue_try_gather_merge ? "true" : "false"),
      };

      const pid_t pid = ::fork();
      if (pid < 0) {
        return absl::InternalError("fork failed");
      }
      if (pid == 0) {
        ::setenv(
            "LUMESOF_LOG_LEVEL",
            options_.verbose ? "debug" : "info",
            1);
        ::setenv(
            "LUMESOF_OPNET_SUBSTRATE_CONDITIONAL_LOG_ENABLED",
            options_.verbose ? "true" : "false",
            1);

        std::vector<char*> argv;
        argv.reserve(args.size() + 1);
        for (std::string& arg : args) {
          argv.push_back(arg.data());
        }
        argv.push_back(nullptr);
        ::execv(argv[0], argv.data());
        _exit(1);
      }
      replica.pid = pid;
    }

    if (options_.replicaNetworkFaultRateHz > 0.0 && replicas_.size() > 1) {
      replicaFaultStopRequested_.store(false, std::memory_order_release);
      for (size_t replicaIndex = 1; replicaIndex < replicas_.size(); ++replicaIndex) {
        replicaFaultThreads_.emplace_back([this, replicaIndex]() {
          _replicaFaultLoop(replicaIndex);
        });
      }
    }

    started = true;
    return absl::OkStatus();
  }

  void stop() {
    replicaFaultStopRequested_.store(true, std::memory_order_release);
    for (std::thread& faultThread : replicaFaultThreads_) {
      if (faultThread.joinable()) {
        faultThread.join();
      }
    }
    replicaFaultThreads_.clear();

    for (ReplicaConfig& replica : replicas_) {
      if (replica.pid > 0) {
        ::kill(replica.pid, SIGCONT);
      }
    }

    for (ReplicaConfig& replica : replicas_) {
      if (replica.pid > 0) {
        ::kill(replica.pid, SIGTERM);
      }
    }
    for (ReplicaConfig& replica : replicas_) {
      if (replica.pid > 0) {
        int status = 0;
        static_cast<void>(::waitpid(replica.pid, &status, 0));
        replica.pid = -1;
      }
    }

    for (auto& proxy : clientProxies_) {
      if (proxy != nullptr) {
        proxy->stop();
      }
    }
    clientProxies_.clear();

    replicas_.clear();
    if (!rootDir_.empty()) {
      std::error_code ec;
      std::filesystem::remove_all(rootDir_, ec);
      rootDir_.clear();
    }
  }

  const std::string& primaryManagerTarget() const {
    return replicas_.front().managerClientTarget;
  }

  const std::string& primaryNodeTarget() const {
    return replicas_.front().nodeClientTarget;
  }

  absl::StatusOr<std::vector<ReplicaMemorySample>> sampleReplicaMemory() const {
    std::vector<ReplicaMemorySample> samples;
    samples.reserve(replicas_.size());
    for (const ReplicaConfig& replica : replicas_) {
      if (replica.pid <= 0) {
        return absl::FailedPreconditionError(
            absl::StrCat("replica pid is not running node_id=", replica.nodeId));
      }
      const absl::StatusOr<ReplicaMemorySample> sample =
          _sampleReplicaMemory(replica);
      if (!sample.ok()) {
        return sample.status();
      }
      samples.push_back(*sample);
    }
    return samples;
  }

 private:
  static absl::StatusOr<std::string> _readFile(
      const std::filesystem::path& path) {
    std::ifstream input(path);
    if (!input.is_open()) {
      return absl::NotFoundError(
          absl::StrCat("failed to open file: ", path.string()));
    }
    return std::string(
        std::istreambuf_iterator<char>(input),
        std::istreambuf_iterator<char>());
  }

  static absl::StatusOr<int64_t> _parseStatusKilobytes(
      const std::string& statusText,
      const absl::string_view fieldPrefix) {
    for (absl::string_view line : absl::StrSplit(statusText, '\n')) {
      if (!absl::StartsWith(line, fieldPrefix)) {
        continue;
      }
      std::vector<absl::string_view> parts =
          absl::StrSplit(line, absl::ByAnyChar(" \t"), absl::SkipEmpty());
      if (parts.size() < 2) {
        return absl::InternalError(
            absl::StrCat("malformed status line for ", fieldPrefix));
      }
      int64_t value = 0;
      if (!absl::SimpleAtoi(parts[1], &value)) {
        return absl::InternalError(
            absl::StrCat("failed to parse numeric field for ", fieldPrefix));
      }
      return value;
    }
    return absl::NotFoundError(
        absl::StrCat("missing status field: ", fieldPrefix));
  }

  static absl::StatusOr<ReplicaMemorySample> _sampleReplicaMemory(
      const ReplicaConfig& replica) {
    const std::filesystem::path statusPath =
        std::filesystem::path("/proc") / std::to_string(replica.pid) / "status";
    const absl::StatusOr<std::string> statusText = _readFile(statusPath);
    if (!statusText.ok()) {
      return statusText.status();
    }

    ReplicaMemorySample sample;
    sample.nodeId = replica.nodeId;
    sample.pid = replica.pid;
    const absl::StatusOr<int64_t> vmRssKb =
        _parseStatusKilobytes(*statusText, "VmRSS:");
    if (!vmRssKb.ok()) {
      return vmRssKb.status();
    }
    sample.vmRssKb = *vmRssKb;

    const absl::StatusOr<int64_t> rssAnonKb =
        _parseStatusKilobytes(*statusText, "RssAnon:");
    if (!rssAnonKb.ok()) {
      return rssAnonKb.status();
    }
    sample.rssAnonKb = *rssAnonKb;

    const absl::StatusOr<int64_t> rssFileKb =
        _parseStatusKilobytes(*statusText, "RssFile:");
    if (!rssFileKb.ok()) {
      return rssFileKb.status();
    }
    sample.rssFileKb = *rssFileKb;
    return sample;
  }

  void _replicaFaultLoop(const size_t replicaIndex) {
    std::mt19937_64 random(static_cast<uint64_t>(replicaIndex + 777));
    const double intervalMsBase = 1000.0 / options_.replicaNetworkFaultRateHz;
    while (!replicaFaultStopRequested_.load(std::memory_order_acquire)) {
      const int64_t sleepBeforeFaultMs = static_cast<int64_t>(jitteredMillis(
          intervalMsBase, options_.networkFaultJitterFraction, &random));
      std::this_thread::sleep_for(
          std::chrono::milliseconds(sleepBeforeFaultMs));
      if (replicaFaultStopRequested_.load(std::memory_order_acquire)) {
        break;
      }

      const pid_t targetPid = replicas_[replicaIndex].pid;
      if (targetPid <= 0) {
        continue;
      }
      if (options_.verbose) {
        ABSL_LOG(INFO) << "injecting replica stop fault pid=" << targetPid
                       << " replica_index=" << replicaIndex;
      }
      static_cast<void>(::kill(targetPid, SIGSTOP));
      std::this_thread::sleep_for(
          std::chrono::milliseconds(options_.networkFaultDurationMillis));
      static_cast<void>(::kill(targetPid, SIGCONT));
      if (options_.verbose) {
        ABSL_LOG(INFO) << "restored replica pid=" << targetPid
                       << " replica_index=" << replicaIndex;
      }
    }
  }

  SubstrateClusterOptions options_;
  std::filesystem::path rootDir_;
  std::vector<ReplicaConfig> replicas_;
  std::vector<std::unique_ptr<FaultInjectingTcpProxy>> clientProxies_;
  std::atomic<bool> replicaFaultStopRequested_{false};
  std::vector<std::thread> replicaFaultThreads_;
};

state_machine::MultiQueueScattererKey makeScattererKey(
    const std::string& jobId,
    const int scattererIndex) {
  state_machine::MultiQueueScattererKey scattererKey;
  scattererKey.set_job_id(jobId);
  scattererKey.set_scatterer_id(
      makeUuid(0x33000000, static_cast<uint64_t>(scattererIndex) + 1));
  return scattererKey;
}

state_machine::MultiQueueGathererKey makeGathererKey(
    const std::string& jobId,
    const int gathererIndex) {
  state_machine::MultiQueueGathererKey gathererKey;
  gathererKey.set_job_id(jobId);
  gathererKey.set_gatherer_id(
      makeUuid(0x34000000, static_cast<uint64_t>(gathererIndex) + 1));
  return gathererKey;
}

template <typename FnT>
absl::Status retryStatus(
    const absl::string_view operation,
    FnT&& fn) {
  for (int attempt = 1; attempt <= kMaxOperationAttempts; ++attempt) {
    const absl::Status status = fn();
    if (status.ok()) {
      return status;
    }
    if (!isTransientStatus(status) || attempt == kMaxOperationAttempts) {
      return withContext(
          status,
          absl::StrCat(operation, " failed attempt=", attempt));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kOperationRetryDelayMillis));
  }
  return absl::DeadlineExceededError(
      absl::StrCat(operation, " exhausted retry loop"));
}

template <typename T, typename FnT>
absl::StatusOr<T> retryStatusOr(
    const absl::string_view operation,
    FnT&& fn) {
  for (int attempt = 1; attempt <= kMaxOperationAttempts; ++attempt) {
    absl::StatusOr<T> result = fn();
    if (result.ok()) {
      return result;
    }
    if (!isTransientStatus(result.status()) || attempt == kMaxOperationAttempts) {
      return withContext(
          result.status(),
          absl::StrCat(operation, " failed attempt=", attempt));
    }
    std::this_thread::sleep_for(std::chrono::milliseconds(kOperationRetryDelayMillis));
  }
  return absl::DeadlineExceededError(
      absl::StrCat(operation, " exhausted retry loop"));
}

absl::Status waitForManagerReady(
    const substrate::OpNetSubstrateManagerClient& managerClient) {
  for (int attempt = 1; attempt <= kStartupRetryAttempts; ++attempt) {
    const std::string probeJobId = makeUuid(0x1F000000, static_cast<uint64_t>(attempt));
    const absl::Status createStatus = managerClient.createJobId(probeJobId);
    if (createStatus.ok()) {
      const absl::Status deleteStatus = managerClient.deleteJobId(probeJobId, true);
      if (!deleteStatus.ok()) {
        return withContext(deleteStatus, "DeleteJobId probe failed");
      }
      return absl::OkStatus();
    }
    if (!isTransientStatus(createStatus) || attempt == kStartupRetryAttempts) {
      return withContext(createStatus, "CreateJobId probe failed");
    }
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kStartupRetryDelayMillis));
  }
  return absl::DeadlineExceededError("manager did not become ready in time");
}

absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
waitForQueueEmpty(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const state_machine::MultiQueueQueueKey& queueKey,
    const OpNetSubstrateReadConsistency readConsistency) {
  for (int attempt = 1; attempt <= kQueueEmptyRetryAttempts; ++attempt) {
    const absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
        response = managerClient.isQueueEmpty(queueKey, readConsistency);
    if (!response.ok()) {
      if (!isTransientStatus(response.status()) || attempt == kQueueEmptyRetryAttempts) {
        return response.status();
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kQueueEmptyRetryDelayMillis));
      continue;
    }
    if (response->queueEmpty) {
      return *response;
    }
    std::this_thread::sleep_for(
        std::chrono::milliseconds(kQueueEmptyRetryDelayMillis));
  }
  return absl::DeadlineExceededError(
      "IsQueueEmpty still reported non-empty after retries");
}

struct QueueRuntime {
  state_machine::MultiQueueQueueKey queueKey;
  std::vector<std::string> producerConnections;
  std::vector<std::string> consumerConnections;
};

struct WorkloadRuntime {
  std::string jobId;
  std::vector<QueueRuntime> queues;
};

struct ScatterGatherBootstrapRuntime {
  std::string jobId;
  std::vector<std::string> scattererNodeIds;
  std::vector<std::string> gathererNodeIds;
  std::vector<state_machine::MultiQueueScattererKey> scattererKeys;
  std::vector<state_machine::MultiQueueGathererKey> gathererKeys;
  std::vector<std::string> scattererConnectionIds;
  std::vector<std::string> gathererConnectionIds;
};

google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
buildScatterSubportMessages(
    const int pairIndex,
    const int cycleIndex) {
  google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
      subportMessages;
  OpNetSubstrateScatterSubportMessage* leftMessage = subportMessages.Add();
  leftMessage->set_subport_name("left");
  leftMessage->mutable_message()->set_message_id(makeUuid(
      0x35000000,
      (static_cast<uint64_t>(pairIndex) << 32) |
          static_cast<uint64_t>(cycleIndex * 2 + 1)));
  leftMessage->mutable_message()->set_payload(
      absl::StrCat("left-", pairIndex, "-", cycleIndex));

  OpNetSubstrateScatterSubportMessage* rightMessage = subportMessages.Add();
  rightMessage->set_subport_name("right");
  rightMessage->mutable_message()->set_message_id(makeUuid(
      0x36000000,
      (static_cast<uint64_t>(pairIndex) << 32) |
          static_cast<uint64_t>(cycleIndex * 2 + 2)));
  rightMessage->mutable_message()->set_payload(
      absl::StrCat("right-", pairIndex, "-", cycleIndex));
  return subportMessages;
}

state_machine::QueueMessage buildScatterMasterMessage(
    const int pairIndex,
    const int cycleIndex) {
  state_machine::QueueMessage masterMessage;
  masterMessage.set_message_id(makeUuid(
      0x37000000,
      (static_cast<uint64_t>(pairIndex) << 32) |
          static_cast<uint64_t>(cycleIndex) + 1));
  masterMessage.set_payload(
      absl::StrCat("master-", pairIndex, "-", cycleIndex));
  return masterMessage;
}

absl::StatusOr<WorkloadRuntime> initializeWorkload(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const substrate::OpNetSubstrateNodeClient& nodeClient,
    const int numQueues,
    const int producersPerQueue,
    const int consumersPerQueue) {
  WorkloadRuntime runtime;
  runtime.jobId = makeUuid(0x10000000, 1);

  const absl::Status createJobStatus = retryStatus(
      "CreateJobId",
      [&managerClient, &runtime]() {
        return managerClient.createJobId(runtime.jobId);
      });
  if (!createJobStatus.ok()) {
    return createJobStatus;
  }

  runtime.queues.reserve(static_cast<size_t>(numQueues));
  for (int queueIndex = 0; queueIndex < numQueues; ++queueIndex) {
    QueueRuntime queueRuntime;
    queueRuntime.queueKey = makeQueueKey(runtime.jobId, queueIndex);

    const absl::Status createQueueStatus = retryStatus(
        "CreateQueue",
        [&managerClient, &queueRuntime]() {
          return managerClient.createQueue(
              queueRuntime.queueKey,
              kPendingAckMaxDurationMillis,
              state_machine::MultiQueueQueueKind::DETERMINISTIC);
        });
    if (!createQueueStatus.ok()) {
      return withContext(
          createQueueStatus,
          absl::StrCat(
              "CreateQueue failed queue_index=",
              queueIndex));
    }

    queueRuntime.producerConnections.reserve(static_cast<size_t>(producersPerQueue));
    for (int producerIndex = 0; producerIndex < producersPerQueue; ++producerIndex) {
      const std::string nodeId = makeUuid(
          0x30000000,
          (static_cast<uint64_t>(queueIndex) << 16) |
              static_cast<uint64_t>(producerIndex + 1));
      const absl::Status createNodeStatus = retryStatus(
          "CreateNodeId producer",
          [&managerClient, &nodeId, &runtime]() {
            return managerClient.createNodeId(nodeId, runtime.jobId);
          });
      if (!createNodeStatus.ok()) {
        return createNodeStatus;
      }

      const std::string queueId = queueRuntime.queueKey.queue_id();
      const absl::StatusOr<std::string> producerConnection = retryStatusOr<std::string>(
          "AddProducer",
          [&managerClient, &nodeClient, &nodeId, &queueId, &runtime, producerIndex]() {
            return nodeClient.addProducer(
                nodeId,
                runtime.jobId,
                queueId,
                absl::StrCat("producer-", producerIndex),
                nodeBindTokenOrEmpty(managerClient, runtime.jobId, nodeId));
          });
      if (!producerConnection.ok()) {
        return producerConnection.status();
      }
      queueRuntime.producerConnections.push_back(*producerConnection);
    }

    queueRuntime.consumerConnections.reserve(static_cast<size_t>(consumersPerQueue));
    for (int consumerIndex = 0; consumerIndex < consumersPerQueue; ++consumerIndex) {
      const std::string nodeId = makeUuid(
          0x31000000,
          (static_cast<uint64_t>(queueIndex) << 16) |
              static_cast<uint64_t>(consumerIndex + 1));
      const absl::Status createNodeStatus = retryStatus(
          "CreateNodeId consumer",
          [&managerClient, &nodeId, &runtime]() {
            return managerClient.createNodeId(nodeId, runtime.jobId);
          });
      if (!createNodeStatus.ok()) {
        return createNodeStatus;
      }

      const std::string queueId = queueRuntime.queueKey.queue_id();
      const absl::StatusOr<std::string> consumerConnection = retryStatusOr<std::string>(
          "AddConsumer",
          [&managerClient, &nodeClient, &nodeId, &queueId, &runtime, consumerIndex]() {
            return nodeClient.addConsumer(
                nodeId,
                runtime.jobId,
                queueId,
                absl::StrCat("consumer-", consumerIndex),
                1,
                nodeBindTokenOrEmpty(managerClient, runtime.jobId, nodeId));
          });
      if (!consumerConnection.ok()) {
        return consumerConnection.status();
      }
      queueRuntime.consumerConnections.push_back(*consumerConnection);
    }

    runtime.queues.push_back(std::move(queueRuntime));
  }

  return runtime;
}

absl::Status sampleAndLogPhaseMemory(
    const SubstrateCluster& cluster,
    const absl::string_view phase,
    std::vector<PhaseMemorySnapshot>* phaseSnapshots) {
  if (phaseSnapshots == nullptr) {
    return absl::InvalidArgumentError("phaseSnapshots must be provided");
  }
  std::this_thread::sleep_for(
      std::chrono::milliseconds(std::max(FLAGS_bootstrap_phase_settle_delay_millis, 0)));
  const absl::StatusOr<std::vector<ReplicaMemorySample>> samples =
      cluster.sampleReplicaMemory();
  if (!samples.ok()) {
    return samples.status();
  }

  PhaseMemorySnapshot snapshot;
  snapshot.phase = std::string(phase);
  snapshot.replicaSamples = *samples;
  phaseSnapshots->push_back(snapshot);

  for (const ReplicaMemorySample& sample : *samples) {
    ABSL_LOG(INFO)
        << "bootstrap_memory"
        << " phase=" << phase
        << " node_id=" << sample.nodeId
        << " pid=" << sample.pid
        << " vm_rss_kb=" << sample.vmRssKb
        << " rss_anon_kb=" << sample.rssAnonKb
        << " rss_file_kb=" << sample.rssFileKb;
  }
  return absl::OkStatus();
}

void logLargestPhaseMemoryGrowth(
    const std::vector<PhaseMemorySnapshot>& phaseSnapshots) {
  if (phaseSnapshots.size() < 2) {
    return;
  }

  int64_t largestAnonDeltaKb = std::numeric_limits<int64_t>::min();
  std::string largestPhase;
  std::string largestNodeId;
  for (size_t phaseIndex = 1; phaseIndex < phaseSnapshots.size(); ++phaseIndex) {
    const PhaseMemorySnapshot& previous = phaseSnapshots[phaseIndex - 1];
    const PhaseMemorySnapshot& current = phaseSnapshots[phaseIndex];
    const size_t replicaCount = std::min(
        previous.replicaSamples.size(), current.replicaSamples.size());
    for (size_t replicaIndex = 0; replicaIndex < replicaCount; ++replicaIndex) {
      const int64_t anonDeltaKb =
          current.replicaSamples[replicaIndex].rssAnonKb -
          previous.replicaSamples[replicaIndex].rssAnonKb;
      if (anonDeltaKb > largestAnonDeltaKb) {
        largestAnonDeltaKb = anonDeltaKb;
        largestPhase = current.phase;
        largestNodeId = current.replicaSamples[replicaIndex].nodeId;
      }
    }
  }

  if (largestAnonDeltaKb == std::numeric_limits<int64_t>::min()) {
    return;
  }

  ABSL_LOG(INFO)
      << "bootstrap_memory_largest_anon_delta"
      << " phase=" << largestPhase
      << " node_id=" << largestNodeId
      << " delta_kb=" << largestAnonDeltaKb;
}

absl::StatusOr<ScatterGatherBootstrapRuntime> initializeScatterGatherBootstrap(
    const substrate::OpNetSubstrateManagerClient& managerClient,
    const substrate::OpNetSubstrateNodeClient& nodeClient,
    const int pairCount,
    std::vector<PhaseMemorySnapshot>* phaseSnapshots,
    const SubstrateCluster& cluster) {
  if (pairCount <= 0) {
    return absl::InvalidArgumentError("pairCount must be > 0");
  }

  ScatterGatherBootstrapRuntime runtime;
  runtime.jobId = makeUuid(0x70000000, 1);

  const absl::Status createJobStatus = retryStatus(
      "CreateJobId scatter-gather bootstrap",
      [&managerClient, &runtime]() {
        return managerClient.createJobId(runtime.jobId);
      });
  if (!createJobStatus.ok()) {
    return createJobStatus;
  }
  const absl::Status createJobSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_create_job", phaseSnapshots);
  if (!createJobSampleStatus.ok()) {
    return createJobSampleStatus;
  }

  runtime.scattererNodeIds.reserve(static_cast<size_t>(pairCount));
  runtime.gathererNodeIds.reserve(static_cast<size_t>(pairCount));
  runtime.scattererKeys.reserve(static_cast<size_t>(pairCount));
  runtime.gathererKeys.reserve(static_cast<size_t>(pairCount));

  for (int pairIndex = 0; pairIndex < pairCount; ++pairIndex) {
    const std::string scattererNodeId = makeUuid(
        0x71000000, static_cast<uint64_t>(pairIndex) + 1);
    const std::string gathererNodeId = makeUuid(
        0x72000000, static_cast<uint64_t>(pairIndex) + 1);
    const absl::Status createScattererNodeStatus = retryStatus(
        "CreateNodeId scatterer node",
        [&managerClient, &scattererNodeId, &runtime]() {
          return managerClient.createNodeId(scattererNodeId, runtime.jobId);
        });
    if (!createScattererNodeStatus.ok()) {
      return createScattererNodeStatus;
    }
    const absl::Status createGathererNodeStatus = retryStatus(
        "CreateNodeId gatherer node",
        [&managerClient, &gathererNodeId, &runtime]() {
          return managerClient.createNodeId(gathererNodeId, runtime.jobId);
        });
    if (!createGathererNodeStatus.ok()) {
      return createGathererNodeStatus;
    }
    runtime.scattererNodeIds.push_back(scattererNodeId);
    runtime.gathererNodeIds.push_back(gathererNodeId);
    runtime.scattererKeys.push_back(makeScattererKey(runtime.jobId, pairIndex));
    runtime.gathererKeys.push_back(makeGathererKey(runtime.jobId, pairIndex));
  }
  const absl::Status createNodesSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_create_nodes", phaseSnapshots);
  if (!createNodesSampleStatus.ok()) {
    return createNodesSampleStatus;
  }

  for (int pairIndex = 0; pairIndex < pairCount; ++pairIndex) {
    google::protobuf::RepeatedPtrField<std::string> gathererSubports;
    gathererSubports.Add("left");
    gathererSubports.Add("right");
    const absl::Status createGathererStatus = retryStatus(
        "CreateGatherer",
        [&managerClient, &runtime, &gathererSubports, pairIndex]() {
          return managerClient.createGatherer(
              runtime.gathererKeys[static_cast<size_t>(pairIndex)],
              gathererSubports,
              /*defaultTimeoutMillis=*/5000,
              kPendingAckMaxDurationMillis);
        });
    if (!createGathererStatus.ok()) {
      return createGathererStatus;
    }
  }
  const absl::Status createGatherersSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_create_gatherers", phaseSnapshots);
  if (!createGatherersSampleStatus.ok()) {
    return createGatherersSampleStatus;
  }

  for (int pairIndex = 0; pairIndex < pairCount; ++pairIndex) {
    google::protobuf::RepeatedPtrField<state_machine::MultiQueueScatterSubportBinding>
        subportBindings;
    state_machine::MultiQueueScatterSubportBinding* leftBinding =
        subportBindings.Add();
    leftBinding->set_subport_name("left");
    leftBinding->set_child_link_ref(absl::StrCat(
        runtime.jobId,
        "/",
        runtime.gathererKeys[static_cast<size_t>(pairIndex)].gatherer_id(),
        "/left"));
    state_machine::MultiQueueScatterSubportBinding* rightBinding =
        subportBindings.Add();
    rightBinding->set_subport_name("right");
    rightBinding->set_child_link_ref(absl::StrCat(
        runtime.jobId,
        "/",
        runtime.gathererKeys[static_cast<size_t>(pairIndex)].gatherer_id(),
        "/right"));
    const absl::Status createScattererStatus = retryStatus(
        "CreateScatterer",
        [&managerClient, &runtime, &subportBindings, pairIndex]() {
          return managerClient.createScatterer(
              runtime.scattererKeys[static_cast<size_t>(pairIndex)],
              runtime.gathererKeys[static_cast<size_t>(pairIndex)],
              subportBindings,
              /*defaultTimeoutMillis=*/5000);
        });
    if (!createScattererStatus.ok()) {
      return createScattererStatus;
    }
  }
  const absl::Status createScatterersSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_create_scatterers", phaseSnapshots);
  if (!createScatterersSampleStatus.ok()) {
    return createScatterersSampleStatus;
  }

  runtime.scattererConnectionIds.reserve(static_cast<size_t>(pairCount));
  for (int pairIndex = 0; pairIndex < pairCount; ++pairIndex) {
    const absl::StatusOr<std::string> scattererConnectionId =
        retryStatusOr<std::string>(
            "AddScatterer",
            [&managerClient, &nodeClient, &runtime, pairIndex]() {
              return nodeClient.addScatterer(
                  runtime.scattererNodeIds[static_cast<size_t>(pairIndex)],
                  runtime.jobId,
                  runtime.scattererKeys[static_cast<size_t>(pairIndex)].scatterer_id(),
                  absl::StrCat("scatter-port-", pairIndex),
                  nodeBindTokenOrEmpty(managerClient, runtime.jobId, runtime.scattererNodeIds[static_cast<size_t>(pairIndex)]));
            });
    if (!scattererConnectionId.ok()) {
      return scattererConnectionId.status();
    }
    runtime.scattererConnectionIds.push_back(*scattererConnectionId);
  }
  const absl::Status addScatterersSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_add_scatterers", phaseSnapshots);
  if (!addScatterersSampleStatus.ok()) {
    return addScatterersSampleStatus;
  }

  runtime.gathererConnectionIds.reserve(static_cast<size_t>(pairCount));
  for (int pairIndex = 0; pairIndex < pairCount; ++pairIndex) {
    const absl::StatusOr<std::string> gathererConnectionId =
        retryStatusOr<std::string>(
            "AddGatherer",
            [&managerClient, &nodeClient, &runtime, pairIndex]() {
              return nodeClient.addGatherer(
                  runtime.gathererNodeIds[static_cast<size_t>(pairIndex)],
                  runtime.jobId,
                  runtime.gathererKeys[static_cast<size_t>(pairIndex)].gatherer_id(),
                  absl::StrCat("gather-port-", pairIndex),
                  1,
                  nodeBindTokenOrEmpty(managerClient, runtime.jobId, runtime.gathererNodeIds[static_cast<size_t>(pairIndex)]));
            });
    if (!gathererConnectionId.ok()) {
      return gathererConnectionId.status();
    }
    runtime.gathererConnectionIds.push_back(*gathererConnectionId);
  }
  const absl::Status addGatherersSampleStatus = sampleAndLogPhaseMemory(
      cluster, "after_add_gatherers", phaseSnapshots);
  if (!addGatherersSampleStatus.ok()) {
    return addGatherersSampleStatus;
  }

  return runtime;
}

absl::Status runScatterGatherTraffic(
    const ScatterGatherBootstrapRuntime& runtime,
    substrate::OpNetSubstrateNodeClient* nodeClient,
    const int cyclesPerPair,
    std::vector<PhaseMemorySnapshot>* phaseSnapshots,
    const SubstrateCluster& cluster) {
  if (nodeClient == nullptr) {
    return absl::InvalidArgumentError("nodeClient must be provided");
  }
  if (cyclesPerPair <= 0) {
    return absl::InvalidArgumentError("cyclesPerPair must be > 0");
  }

  const std::weak_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
      weakStreamClient = nodeClient->getAsyncStreamClient();
  const std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
      streamClient = weakStreamClient.lock();
  if (streamClient == nullptr) {
    return absl::FailedPreconditionError("node stream client is unavailable");
  }

  const absl::Status startStatus = folly::coro::blockingWait(streamClient->co_start());
  if (!startStatus.ok()) {
    return withContext(startStatus, "co_start failed");
  }
  const absl::Cleanup shutdownStream([&]() {
    static_cast<void>(folly::coro::blockingWait(streamClient->co_shutdown()));
  });

  const absl::Status beforeTrafficStatus = sampleAndLogPhaseMemory(
      cluster, "before_scatter_gather_traffic", phaseSnapshots);
  if (!beforeTrafficStatus.ok()) {
    return beforeTrafficStatus;
  }

  for (int pairIndex = 0;
       pairIndex < static_cast<int>(runtime.scattererConnectionIds.size());
       ++pairIndex) {
    for (int cycleIndex = 0; cycleIndex < cyclesPerPair; ++cycleIndex) {
      const google::protobuf::RepeatedPtrField<OpNetSubstrateScatterSubportMessage>
          subportMessages = buildScatterSubportMessages(pairIndex, cycleIndex);
      const state_machine::QueueMessage masterMessage =
          buildScatterMasterMessage(pairIndex, cycleIndex);

      const absl::Status scatterStatus = folly::coro::blockingWait(
          streamClient->co_scatter(
              runtime.scattererConnectionIds[static_cast<size_t>(pairIndex)],
              subportMessages,
              masterMessage,
              /*timeoutMillisOverride=*/5000,
              absl::StrCat("scatter-", pairIndex, "-", cycleIndex)));
      if (!scatterStatus.ok()) {
        return withContext(
            scatterStatus,
            absl::StrCat(
                "scatter failed pair_index=",
                pairIndex,
                " cycle_index=",
                cycleIndex));
      }

      const absl::StatusOr<OpNetSubstrateGatherDelivery> gatherDelivery =
          folly::coro::blockingWait(
              streamClient->co_gather(
                  runtime.gathererConnectionIds[static_cast<size_t>(pairIndex)],
                  absl::StrCat("gather-", pairIndex, "-", cycleIndex)));
      if (!gatherDelivery.ok()) {
        return withContext(
            gatherDelivery.status(),
            absl::StrCat(
                "gather failed pair_index=",
                pairIndex,
                " cycle_index=",
                cycleIndex));
      }
      if (gatherDelivery->gather_message_id() != masterMessage.message_id()) {
        return absl::InternalError(
            absl::StrCat(
                "gather message id mismatch pair_index=",
                pairIndex,
                " cycle_index=",
                cycleIndex));
      }
      if (gatherDelivery->subport_messages_size() != 2) {
        return absl::InternalError(
            absl::StrCat(
                "unexpected gather subport count pair_index=",
                pairIndex,
                " cycle_index=",
                cycleIndex,
                " count=",
                gatherDelivery->subport_messages_size()));
      }
    }
  }

  const absl::Status afterTrafficStatus = sampleAndLogPhaseMemory(
      cluster, "after_scatter_gather_traffic", phaseSnapshots);
  if (!afterTrafficStatus.ok()) {
    return afterTrafficStatus;
  }
  return absl::OkStatus();
}

struct ProducerTaskConfig {
  std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient> streamClient;
  std::string connectionId;
  int queueIndex = 0;
  int producerIndex = 0;
  int messagesPerProducer = 0;
  std::atomic<int64_t>* publishedCount = nullptr;
};

struct ConsumerTaskConfig {
  std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient> streamClient;
  std::string connectionId;
  int queueIndex = 0;
  int consumerIndex = 0;
  int messagesPerConsumer = 0;
  std::atomic<int64_t>* consumedCount = nullptr;
};

struct DedicatedProducerTaskConfig {
  std::string nodeTarget;
  std::string connectionId;
  int queueIndex = 0;
  int producerIndex = 0;
  int messagesPerProducer = 0;
  std::atomic<int64_t>* publishedCount = nullptr;
};

struct DedicatedConsumerTaskConfig {
  std::string nodeTarget;
  std::string connectionId;
  int queueIndex = 0;
  int consumerIndex = 0;
  int messagesPerConsumer = 0;
  std::atomic<int64_t>* consumedCount = nullptr;
};

folly::coro::Task<absl::Status> co_runProducerTask(ProducerTaskConfig config) {
  if (config.streamClient == nullptr) {
    co_return absl::FailedPreconditionError("streamClient must be provided");
  }
  for (int sequence = 0; sequence < config.messagesPerProducer; ++sequence) {
    const state_machine::QueueMessage message =
        makeMessage(config.queueIndex, config.producerIndex, sequence);
    const std::string requestId = absl::StrCat(
        "stress-producer-q",
        config.queueIndex,
        "-p",
        config.producerIndex,
        "-s",
        sequence);

    absl::Status status;
    int attempts = 0;
    while (true) {
      ++attempts;
      status = co_await config.streamClient->co_enqueue(
          config.connectionId,
          message,
          requestId);
      if (status.ok()) {
        if (config.publishedCount != nullptr) {
          config.publishedCount->fetch_add(1, std::memory_order_relaxed);
        }
        break;
      }
      if (!isTransientStatus(status) || attempts >= kMaxOperationAttempts) {
        co_return withContext(
            status,
            absl::StrCat(
                "producer enqueue failed queue_index=",
                config.queueIndex,
                " producer_index=",
                config.producerIndex,
                " sequence=",
                sequence,
                " attempts=",
                attempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }
  }
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> co_runConsumerTask(ConsumerTaskConfig config) {
  if (config.streamClient == nullptr) {
    co_return absl::FailedPreconditionError("streamClient must be provided");
  }
  for (int consumed = 0; consumed < config.messagesPerConsumer; ++consumed) {
    absl::StatusOr<state_machine::QueueMessage> dequeueResult;
    int dequeueAttempts = 0;
    while (true) {
      ++dequeueAttempts;
      dequeueResult = co_await config.streamClient->co_dequeue(
          config.connectionId,
          absl::StrCat(
              "stress-consumer-q",
              config.queueIndex,
              "-c",
              config.consumerIndex,
              "-n",
              consumed,
              "-dequeue"));
      if (dequeueResult.ok()) {
        break;
      }
      if (
          !isTransientStatus(dequeueResult.status()) ||
          dequeueAttempts >= kMaxOperationAttempts) {
        co_return withContext(
            dequeueResult.status(),
            absl::StrCat(
                "consumer dequeue failed queue_index=",
                config.queueIndex,
                " consumer_index=",
                config.consumerIndex,
                " consumed=",
                consumed,
                " attempts=",
                dequeueAttempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }

    const std::string messageId = dequeueResult->message_id();
    int ackAttempts = 0;
    while (true) {
      ++ackAttempts;
      const absl::Status ackStatus = co_await config.streamClient->co_ack(
          config.connectionId,
          messageId,
          absl::StrCat(
              "stress-consumer-q",
              config.queueIndex,
              "-c",
              config.consumerIndex,
              "-n",
              consumed,
              "-ack"));
      if (ackStatus.ok()) {
        if (config.consumedCount != nullptr) {
          config.consumedCount->fetch_add(1, std::memory_order_relaxed);
        }
        break;
      }
      if (!isTransientStatus(ackStatus) || ackAttempts >= kMaxOperationAttempts) {
        co_return withContext(
            ackStatus,
            absl::StrCat(
                "consumer ack failed queue_index=",
                config.queueIndex,
                " consumer_index=",
                config.consumerIndex,
                " consumed=",
                consumed,
                " message_id=",
                messageId,
                " attempts=",
                ackAttempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }
  }
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> co_runProducerTaskWithDedicatedClient(
    DedicatedProducerTaskConfig config) {
  substrate::OpNetSubstrateNodeClient nodeClient(config.nodeTarget);
  for (int sequence = 0; sequence < config.messagesPerProducer; ++sequence) {
    const state_machine::QueueMessage message =
        makeMessage(config.queueIndex, config.producerIndex, sequence);
    const std::string requestId = absl::StrCat(
        "stress-producer-q",
        config.queueIndex,
        "-p",
        config.producerIndex,
        "-s",
        sequence);

    int attempts = 0;
    while (true) {
      ++attempts;
      const absl::Status status = nodeClient.enqueue(
          config.connectionId,
          message,
          requestId);
      if (status.ok()) {
        if (config.publishedCount != nullptr) {
          config.publishedCount->fetch_add(1, std::memory_order_relaxed);
        }
        break;
      }
      if (!isTransientStatus(status) || attempts >= kMaxOperationAttempts) {
        co_return withContext(
            status,
            absl::StrCat(
                "producer enqueue failed queue_index=",
                config.queueIndex,
                " producer_index=",
                config.producerIndex,
                " sequence=",
                sequence,
                " attempts=",
                attempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }
  }
  co_return absl::OkStatus();
}

folly::coro::Task<absl::Status> co_runConsumerTaskWithDedicatedClient(
    DedicatedConsumerTaskConfig config) {
  substrate::OpNetSubstrateNodeClient nodeClient(config.nodeTarget);
  for (int consumed = 0; consumed < config.messagesPerConsumer; ++consumed) {
    int dequeueAttempts = 0;
    absl::StatusOr<state_machine::QueueMessage> dequeueResult;
    while (true) {
      ++dequeueAttempts;
      dequeueResult = nodeClient.dequeue(
          config.connectionId,
          absl::StrCat(
              "stress-consumer-q",
              config.queueIndex,
              "-c",
              config.consumerIndex,
              "-n",
              consumed,
              "-dequeue"));
      if (dequeueResult.ok()) {
        break;
      }
      if (
          !isTransientStatus(dequeueResult.status()) ||
          dequeueAttempts >= kMaxOperationAttempts) {
        co_return withContext(
            dequeueResult.status(),
            absl::StrCat(
                "consumer dequeue failed queue_index=",
                config.queueIndex,
                " consumer_index=",
                config.consumerIndex,
                " consumed=",
                consumed,
                " attempts=",
                dequeueAttempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }

    const std::string messageId = dequeueResult->message_id();
    int ackAttempts = 0;
    while (true) {
      ++ackAttempts;
      const absl::Status ackStatus = nodeClient.ack(
          config.connectionId,
          messageId,
          absl::StrCat(
              "stress-consumer-q",
              config.queueIndex,
              "-c",
              config.consumerIndex,
              "-n",
              consumed,
              "-ack"));
      if (ackStatus.ok()) {
        if (config.consumedCount != nullptr) {
          config.consumedCount->fetch_add(1, std::memory_order_relaxed);
        }
        break;
      }
      if (!isTransientStatus(ackStatus) || ackAttempts >= kMaxOperationAttempts) {
        co_return withContext(
            ackStatus,
            absl::StrCat(
                "consumer ack failed queue_index=",
                config.queueIndex,
                " consumer_index=",
                config.consumerIndex,
                " consumed=",
                consumed,
                " message_id=",
                messageId,
                " attempts=",
                ackAttempts));
      }
      std::this_thread::sleep_for(
          std::chrono::milliseconds(kOperationRetryDelayMillis));
    }
  }
  co_return absl::OkStatus();
}

absl::Status runWorkload(
    const WorkloadRuntime& runtime,
    substrate::OpNetSubstrateNodeClient* nodeClient,
    const std::string& nodeTarget,
    const bool useDedicatedClients,
    const int messagesPerProducer,
    const int workerThreadPoolSize,
    std::atomic<int64_t>* publishedCount,
    std::atomic<int64_t>* consumedCount) {
  if (nodeClient == nullptr) {
    return absl::FailedPreconditionError("nodeClient must be provided");
  }

  std::vector<folly::coro::Task<absl::Status>> tasks;
  std::shared_ptr<substrate::internal::OpNetSubstrateNodeStreamClient> streamClient;
  bool streamStarted = false;
  const absl::Cleanup shutdownCleanup = absl::MakeCleanup([&streamStarted, &streamClient]() {
    if (!streamStarted || streamClient == nullptr) {
      return;
    }
    static_cast<void>(folly::coro::blockingWait(streamClient->co_shutdown()));
  });
  if (!useDedicatedClients) {
    const std::weak_ptr<substrate::internal::OpNetSubstrateNodeStreamClient>
        weakStreamClient = nodeClient->getAsyncStreamClient();
    streamClient = weakStreamClient.lock();
    if (streamClient == nullptr) {
      return absl::FailedPreconditionError("node stream client is unavailable");
    }
    const absl::Status startStatus = folly::coro::blockingWait(streamClient->co_start());
    if (!startStatus.ok()) {
      return withContext(startStatus, "co_start failed");
    }
    streamStarted = true;
  }

  for (int queueIndex = 0; queueIndex < static_cast<int>(runtime.queues.size()); ++queueIndex) {
    const QueueRuntime& queueRuntime = runtime.queues[queueIndex];
    for (int producerIndex = 0;
         producerIndex < static_cast<int>(queueRuntime.producerConnections.size());
         ++producerIndex) {
      if (useDedicatedClients) {
        DedicatedProducerTaskConfig producerConfig{
            .nodeTarget = nodeTarget,
            .connectionId = queueRuntime.producerConnections[producerIndex],
            .queueIndex = queueIndex,
            .producerIndex = producerIndex,
            .messagesPerProducer = messagesPerProducer,
            .publishedCount = publishedCount,
        };
        tasks.push_back(
            co_runProducerTaskWithDedicatedClient(std::move(producerConfig)));
      } else {
        ProducerTaskConfig producerConfig{
            .streamClient = streamClient,
            .connectionId = queueRuntime.producerConnections[producerIndex],
            .queueIndex = queueIndex,
            .producerIndex = producerIndex,
            .messagesPerProducer = messagesPerProducer,
            .publishedCount = publishedCount,
        };
        tasks.push_back(co_runProducerTask(std::move(producerConfig)));
      }
    }

    for (int consumerIndex = 0;
         consumerIndex < static_cast<int>(queueRuntime.consumerConnections.size());
         ++consumerIndex) {
      if (useDedicatedClients) {
        DedicatedConsumerTaskConfig consumerConfig{
            .nodeTarget = nodeTarget,
            .connectionId = queueRuntime.consumerConnections[consumerIndex],
            .queueIndex = queueIndex,
            .consumerIndex = consumerIndex,
            .messagesPerConsumer = messagesPerProducer,
            .consumedCount = consumedCount,
        };
        tasks.push_back(
            co_runConsumerTaskWithDedicatedClient(std::move(consumerConfig)));
      } else {
        ConsumerTaskConfig consumerConfig{
            .streamClient = streamClient,
            .connectionId = queueRuntime.consumerConnections[consumerIndex],
            .queueIndex = queueIndex,
            .consumerIndex = consumerIndex,
            .messagesPerConsumer = messagesPerProducer,
            .consumedCount = consumedCount,
        };
        tasks.push_back(co_runConsumerTask(std::move(consumerConfig)));
      }
    }
  }

  folly::CPUThreadPoolExecutor workerExecutor(
      static_cast<size_t>(std::max(workerThreadPoolSize, 1)));
  const auto keepAlive = folly::getKeepAliveToken(workerExecutor);

  std::vector<folly::coro::TaskWithExecutor<absl::Status>> scheduledTasks;
  scheduledTasks.reserve(tasks.size());
  for (folly::coro::Task<absl::Status>& task : tasks) {
    scheduledTasks.push_back(std::move(task).scheduleOn(keepAlive));
  }

  const std::vector<absl::Status> statuses =
      folly::coro::blockingWait(
          folly::coro::collectAllRange(std::move(scheduledTasks)));
  for (const absl::Status& status : statuses) {
    if (!status.ok()) {
      return status;
    }
  }
  return absl::OkStatus();
}

void runProducerConsumerStressScenario() {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  ASSERT_GT(FLAGS_num_replicas, 0);
  ASSERT_GT(FLAGS_num_queues, 0);
  ASSERT_GT(FLAGS_num_producers_per_queue, 0);
  ASSERT_GT(FLAGS_num_consumers_per_queue, 0);
  ASSERT_EQ(FLAGS_num_producers_per_queue, FLAGS_num_consumers_per_queue)
      << "test requires equal producers/consumers per queue";
  ASSERT_GT(FLAGS_messages_per_producer, 0);
  ASSERT_GT(FLAGS_worker_thread_pool_size, 0);

  SubstrateClusterOptions clusterOptions;
  clusterOptions.replicaCount = FLAGS_num_replicas;
  clusterOptions.binaryPath = FLAGS_substrate_binary;
  clusterOptions.replicaNetworkFaultRateHz = FLAGS_replica_network_fault_rate;
  clusterOptions.clientNetworkFaultRateHz = FLAGS_client_network_fault_rate;
  clusterOptions.verbose = FLAGS_verbose;
  clusterOptions.networkFaultDurationMillis = FLAGS_network_fault_duration_millis;
  clusterOptions.networkFaultJitterFraction = FLAGS_network_fault_jitter_fraction;

  SubstrateCluster cluster(std::move(clusterOptions));
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  ABSL_LOG(INFO) << "stress cluster started replicas=" << FLAGS_num_replicas
                 << " manager_target=" << cluster.primaryManagerTarget()
                 << " node_target=" << cluster.primaryNodeTarget()
                 << " enable_enqueue_then_dequeue_merge="
                 << (FLAGS_enable_enqueue_then_dequeue_merge ? "true" : "false")
                 << " enable_scatter_then_dequeue_merge="
                 << (FLAGS_enable_scatter_then_dequeue_merge ? "true" : "false")
                 << " enable_enqueue_try_gather_merge="
                 << (FLAGS_enable_enqueue_try_gather_merge ? "true" : "false")
                 << " replica_network_fault_rate="
                 << FLAGS_replica_network_fault_rate
                 << " client_network_fault_rate="
                 << FLAGS_client_network_fault_rate
                 << " network_fault_duration_millis="
                 << FLAGS_network_fault_duration_millis
                 << " network_fault_jitter_fraction="
                 << FLAGS_network_fault_jitter_fraction
                 << " verbose=" << (FLAGS_verbose ? "true" : "false");

  const substrate::OpNetSubstrateManagerClient managerClient(
      cluster.primaryManagerTarget());
  substrate::OpNetSubstrateNodeClient nodeClient(cluster.primaryNodeTarget());

  const absl::Status readyStatus = waitForManagerReady(managerClient);
  ASSERT_TRUE(readyStatus.ok()) << readyStatus;

  const auto setupStart = std::chrono::steady_clock::now();
  const absl::StatusOr<WorkloadRuntime> runtime = initializeWorkload(
      managerClient,
      nodeClient,
      FLAGS_num_queues,
      FLAGS_num_producers_per_queue,
      FLAGS_num_consumers_per_queue);
  ASSERT_TRUE(runtime.ok()) << runtime.status();
  const auto setupEnd = std::chrono::steady_clock::now();

  const int64_t expectedMessages =
      static_cast<int64_t>(FLAGS_num_queues) *
      static_cast<int64_t>(FLAGS_num_producers_per_queue) *
      static_cast<int64_t>(FLAGS_messages_per_producer);

  std::atomic<int64_t> publishedCount{0};
  std::atomic<int64_t> consumedCount{0};

  const auto runStart = std::chrono::steady_clock::now();
  const bool useDedicatedClients =
      FLAGS_client_network_fault_rate > 0.0 ||
      FLAGS_replica_network_fault_rate > 0.0;
  const absl::Status runStatus = runWorkload(
      *runtime,
      &nodeClient,
      cluster.primaryNodeTarget(),
      useDedicatedClients,
      FLAGS_messages_per_producer,
      FLAGS_worker_thread_pool_size,
      &publishedCount,
      &consumedCount);
  ASSERT_TRUE(runStatus.ok()) << runStatus;
  const auto runEnd = std::chrono::steady_clock::now();

  EXPECT_EQ(publishedCount.load(std::memory_order_relaxed), expectedMessages);
  EXPECT_EQ(consumedCount.load(std::memory_order_relaxed), expectedMessages);

  for (const QueueRuntime& queueRuntime : runtime->queues) {
    const absl::StatusOr<substrate::OpNetSubstrateManagerClient::QueueEmptyResponse>
        queueEmpty = waitForQueueEmpty(
            managerClient,
            queueRuntime.queueKey,
            OPNET_SUBSTRATE_READ_CONSISTENCY_LINEARIZABLE);
    ASSERT_TRUE(queueEmpty.ok()) << queueEmpty.status();
    EXPECT_TRUE(queueEmpty->queueEmpty);
  }

  const auto verifyEnd = std::chrono::steady_clock::now();

  ABSL_LOG(INFO)
      << "stress workload complete"
      << " queues=" << FLAGS_num_queues
      << " producers_per_queue=" << FLAGS_num_producers_per_queue
      << " consumers_per_queue=" << FLAGS_num_consumers_per_queue
      << " messages_per_producer=" << FLAGS_messages_per_producer
      << " expected_messages=" << expectedMessages
      << " published=" << publishedCount.load(std::memory_order_relaxed)
      << " consumed=" << consumedCount.load(std::memory_order_relaxed)
      << " setup_ms="
      << std::chrono::duration_cast<std::chrono::milliseconds>(
             setupEnd - setupStart)
             .count()
      << " run_ms="
      << std::chrono::duration_cast<std::chrono::milliseconds>(
             runEnd - runStart)
             .count()
      << " verify_ms="
      << std::chrono::duration_cast<std::chrono::milliseconds>(
             verifyEnd - runEnd)
             .count();
}

TEST(OpNetSubstrateStressTest, test_producerConsumerStress) {
  runProducerConsumerStressScenario();
}

TEST(OpNetSubstrateStressTest, test_scatterGatherBootstrapMemoryPhases) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  ASSERT_GT(FLAGS_bootstrap_scatter_gather_pair_count, 0);

  const int previousReplicaCount = FLAGS_num_replicas;
  const absl::Cleanup restoreReplicaCount([&]() {
    FLAGS_num_replicas = previousReplicaCount;
  });
  FLAGS_num_replicas = 3;

  SubstrateClusterOptions clusterOptions;
  clusterOptions.replicaCount = FLAGS_num_replicas;
  clusterOptions.binaryPath = FLAGS_substrate_binary;
  clusterOptions.replicaNetworkFaultRateHz = 0.0;
  clusterOptions.clientNetworkFaultRateHz = 0.0;
  clusterOptions.verbose = FLAGS_verbose;
  clusterOptions.networkFaultDurationMillis = FLAGS_network_fault_duration_millis;
  clusterOptions.networkFaultJitterFraction = FLAGS_network_fault_jitter_fraction;

  SubstrateCluster cluster(std::move(clusterOptions));
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  const substrate::OpNetSubstrateManagerClient managerClient(
      cluster.primaryManagerTarget());
  const substrate::OpNetSubstrateNodeClient nodeClient(
      cluster.primaryNodeTarget());

  const absl::Status readyStatus = waitForManagerReady(managerClient);
  ASSERT_TRUE(readyStatus.ok()) << readyStatus;

  std::vector<PhaseMemorySnapshot> phaseSnapshots;
  const absl::Status baselineStatus = sampleAndLogPhaseMemory(
      cluster, "after_manager_ready", &phaseSnapshots);
  ASSERT_TRUE(baselineStatus.ok()) << baselineStatus;

  const absl::StatusOr<ScatterGatherBootstrapRuntime> runtime =
      initializeScatterGatherBootstrap(
          managerClient,
          nodeClient,
          FLAGS_bootstrap_scatter_gather_pair_count,
          &phaseSnapshots,
          cluster);
  ASSERT_TRUE(runtime.ok()) << runtime.status();
  EXPECT_EQ(
      runtime->scattererConnectionIds.size(),
      static_cast<size_t>(FLAGS_bootstrap_scatter_gather_pair_count));
  EXPECT_EQ(
      runtime->gathererConnectionIds.size(),
      static_cast<size_t>(FLAGS_bootstrap_scatter_gather_pair_count));

  logLargestPhaseMemoryGrowth(phaseSnapshots);
}

TEST(OpNetSubstrateStressTest, test_scatterGatherTrafficMemoryPhases) {
  ASSERT_FALSE(FLAGS_substrate_binary.empty())
      << "--substrate_binary must be provided";
  ASSERT_GT(FLAGS_bootstrap_scatter_gather_pair_count, 0);
  ASSERT_GT(FLAGS_scatter_gather_cycles_per_pair, 0);

  const int previousReplicaCount = FLAGS_num_replicas;
  const int previousPairCount = FLAGS_bootstrap_scatter_gather_pair_count;
  const int previousCyclesPerPair = FLAGS_scatter_gather_cycles_per_pair;
  const absl::Cleanup restoreFlags([&]() {
    FLAGS_num_replicas = previousReplicaCount;
    FLAGS_bootstrap_scatter_gather_pair_count = previousPairCount;
    FLAGS_scatter_gather_cycles_per_pair = previousCyclesPerPair;
  });
  FLAGS_num_replicas = 3;

  SubstrateClusterOptions clusterOptions;
  clusterOptions.replicaCount = FLAGS_num_replicas;
  clusterOptions.binaryPath = FLAGS_substrate_binary;
  clusterOptions.replicaNetworkFaultRateHz = 0.0;
  clusterOptions.clientNetworkFaultRateHz = 0.0;
  clusterOptions.verbose = FLAGS_verbose;
  clusterOptions.networkFaultDurationMillis = FLAGS_network_fault_duration_millis;
  clusterOptions.networkFaultJitterFraction = FLAGS_network_fault_jitter_fraction;

  SubstrateCluster cluster(std::move(clusterOptions));
  const absl::Status startStatus = cluster.start();
  ASSERT_TRUE(startStatus.ok()) << startStatus;
  const absl::Cleanup clusterCleanup([&cluster]() { cluster.stop(); });

  const substrate::OpNetSubstrateManagerClient managerClient(
      cluster.primaryManagerTarget());
  substrate::OpNetSubstrateNodeClient nodeClient(cluster.primaryNodeTarget());

  const absl::Status readyStatus = waitForManagerReady(managerClient);
  ASSERT_TRUE(readyStatus.ok()) << readyStatus;

  std::vector<PhaseMemorySnapshot> phaseSnapshots;
  const absl::StatusOr<ScatterGatherBootstrapRuntime> runtime =
      initializeScatterGatherBootstrap(
          managerClient,
          nodeClient,
          FLAGS_bootstrap_scatter_gather_pair_count,
          &phaseSnapshots,
          cluster);
  ASSERT_TRUE(runtime.ok()) << runtime.status();

  const absl::Status trafficStatus = runScatterGatherTraffic(
      *runtime,
      &nodeClient,
      FLAGS_scatter_gather_cycles_per_pair,
      &phaseSnapshots,
      cluster);
  ASSERT_TRUE(trafficStatus.ok()) << trafficStatus;

  logLargestPhaseMemoryGrowth(phaseSnapshots);
}

TEST(OpNetSubstrateStressTest, test_producerConsumerStress_mergeEnabled) {
  const bool previousEnableEnqueueThenDequeueMerge =
      FLAGS_enable_enqueue_then_dequeue_merge;
  const bool previousEnableScatterThenDequeueMerge =
      FLAGS_enable_scatter_then_dequeue_merge;
  const bool previousEnableEnqueueTryGatherMerge =
      FLAGS_enable_enqueue_try_gather_merge;
  const absl::Cleanup restoreMergeFlags([&]() {
    FLAGS_enable_enqueue_then_dequeue_merge =
        previousEnableEnqueueThenDequeueMerge;
    FLAGS_enable_scatter_then_dequeue_merge = previousEnableScatterThenDequeueMerge;
    FLAGS_enable_enqueue_try_gather_merge = previousEnableEnqueueTryGatherMerge;
  });

  FLAGS_enable_enqueue_then_dequeue_merge = true;
  FLAGS_enable_scatter_then_dequeue_merge = true;
  FLAGS_enable_enqueue_try_gather_merge = true;

  runProducerConsumerStressScenario();
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet

int main(int argc, char** argv) {
  folly::SingletonVault::singleton()->registrationComplete();
  ::gflags::ParseCommandLineFlags(&argc, &argv, true);
  ::testing::InitGoogleTest(&argc, argv);
  return RUN_ALL_TESTS();
}
