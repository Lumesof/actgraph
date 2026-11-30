#pragma once

#include <google/protobuf/descriptor.h>
#include <grpcpp/grpcpp.h>
#include <sys/socket.h>
#include <sys/un.h>
#include <unistd.h>

#include <atomic>
#include <chrono>
#include <cstring>
#include <condition_variable>
#include <filesystem>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <utility>
#include <vector>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/proto/opnet_substrate.grpc.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::test_support {

// Longest a test waits on a ScriptedSubstrateNode before it fails instead of
// hanging.
constexpr auto kScriptedNodeHangGuard = std::chrono::seconds(60);

/**
 * A substrate replica reduced to its data-plane stream, answering every
 * operation as the test scripts it: as a leader (OK), not at all (a leader
 * holding the request when it dies), with "leader required" and no redirect
 * (a replica during an election), or with a redirect. It accepts every hello,
 * as the real service does, and counts the streams and operations it sees.
 * In kRefuseStream it ends every stream at once with UNAVAILABLE, as a
 * replica that is up but cannot serve: a reconnect to it fails its hello.
 * In kSilent it accepts the stream and answers nothing, not even the hello,
 * as a replica too loaded or wedged to serve: only a deadline ends the wait.
 * In kHoldLongPolls it is a leader with nothing to deliver: it answers every
 * operation OK but holds every dequeue and gather, as a long poll that has
 * not expired yet.
 */
class ScriptedSubstrateNode final : public OpNetSubstrateNodeService::Service {
 public:
  enum class Mode {
    kAnswer,
    kHold,
    kLeaderRequired,
    kRedirect,
    kRefuseStream,
    kSilent,
    kHoldLongPolls,
  };

  explicit ScriptedSubstrateNode(const Mode mode) : mode_(mode) {}

  ::grpc::Status DataPlaneStream(
      ::grpc::ServerContext* /*context*/,
      ::grpc::ServerReaderWriter<
          OpNetSubstrateDataPlaneResponse,
          OpNetSubstrateDataPlaneRequest>* stream) override {
    {
      std::lock_guard<std::mutex> lock(mutex_);
      ++streamsOpened_;
      changed_.notify_all();
      if (mode_ == Mode::kRefuseStream) {
        return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "replica refuses");
      }
    }
    OpNetSubstrateDataPlaneRequest request;
    while (stream->Read(&request)) {
      OpNetSubstrateDataPlaneResponse response;
      response.set_request_id(request.request_id());
      {
        std::lock_guard<std::mutex> lock(mutex_);
        if (mode_ == Mode::kSilent ||
            (request.has_hello() && hellosToIgnore_ > 0)) {
          if (request.has_hello()) {
            ++hellosIgnored_;
            if (hellosToIgnore_ > 0) {
              --hellosToIgnore_;
            }
            changed_.notify_all();
          }
          continue;
        }
      }
      if (request.has_hello()) {
        response.mutable_hello();
        stream->Write(response);
        continue;
      }
      Mode mode;
      std::string redirectTarget;
      const bool longPoll = request.has_dequeue() || request.has_gather();
      {
        std::lock_guard<std::mutex> lock(mutex_);
        ++operationsReceived_;
        operationKinds_.push_back(operationKind(request));
        mode = mode_;
        redirectTarget = redirectTarget_;
        if (mode == Mode::kAnswer ||
            (mode == Mode::kHoldLongPolls && !longPoll)) {
          ++operationsAnswered_;
        }
        changed_.notify_all();
      }
      switch (mode) {
        case Mode::kHoldLongPolls:
          if (longPoll) {
            continue;
          }
          response.mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
          response.mutable_result()->set_message("ok");
          break;
        case Mode::kAnswer:
          response.mutable_result()->set_code(OPNET_SUBSTRATE_RESULT_CODE_OK);
          response.mutable_result()->set_message("ok");
          break;
        case Mode::kHold:
          continue;
        case Mode::kLeaderRequired:
          response.mutable_result()->set_code(
              OPNET_SUBSTRATE_RESULT_CODE_UNAVAILABLE);
          response.mutable_result()->set_message("leader required");
          break;
        case Mode::kRedirect:
          response.mutable_redirect()->set_target(redirectTarget);
          break;
        case Mode::kRefuseStream:
          return ::grpc::Status(::grpc::StatusCode::UNAVAILABLE, "replica refuses");
        case Mode::kSilent:
          continue;
      }
      stream->Write(response);
    }
    return ::grpc::Status::OK;
  }

  void setMode(const Mode mode, std::string redirectTarget = "") {
    std::lock_guard<std::mutex> lock(mutex_);
    mode_ = mode;
    redirectTarget_ = std::move(redirectTarget);
  }

  // Leaves the next `count` hellos unanswered, as kSilent does, whatever the
  // mode; later hellos are answered as the mode says. A replica too slow to
  // answer for a while that then recovers.
  void ignoreNextHellos(const int count) {
    std::lock_guard<std::mutex> lock(mutex_);
    hellosToIgnore_ = count;
  }

  int streamsOpened() {
    std::lock_guard<std::mutex> lock(mutex_);
    return streamsOpened_;
  }

  bool waitForStreamsOpened(const int expected) {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(lock, kScriptedNodeHangGuard, [this, expected] {
      return streamsOpened_ >= expected;
    });
  }

  // Hellos a kSilent node received and left unanswered.
  int hellosIgnored() {
    std::lock_guard<std::mutex> lock(mutex_);
    return hellosIgnored_;
  }

  int operationsAnswered() {
    std::lock_guard<std::mutex> lock(mutex_);
    return operationsAnswered_;
  }

  // The kind of every operation received, in order: the request's
  // `operation` oneof field name ("dequeue", "nack_all", ...).
  std::vector<std::string> operationKinds() {
    std::lock_guard<std::mutex> lock(mutex_);
    return operationKinds_;
  }

  bool waitForOperationsReceived(const int expected) {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(lock, kScriptedNodeHangGuard, [this, expected] {
      return operationsReceived_ >= expected;
    });
  }

 private:
  static std::string operationKind(const OpNetSubstrateDataPlaneRequest& request) {
    const google::protobuf::FieldDescriptor* field =
        request.GetReflection()->GetOneofFieldDescriptor(
            request, request.GetDescriptor()->FindOneofByName("operation"));
    return field == nullptr ? std::string("none") : std::string(field->name());
  }

  std::mutex mutex_;
  std::condition_variable changed_;
  Mode mode_;
  std::vector<std::string> operationKinds_;
  std::string redirectTarget_;
  int streamsOpened_ = 0;
  int operationsReceived_ = 0;
  int operationsAnswered_ = 0;
  int hellosIgnored_ = 0;
  int hellosToIgnore_ = 0;
};

/**
 * One ScriptedSubstrateNode served over a UDS socket. A replica that is not
 * started, or was killed, is a dead address: dialling it fails in transport.
 */
struct ScriptedReplica {
  ScriptedReplica(std::filesystem::path path, const ScriptedSubstrateNode::Mode mode)
      : socketPath(std::move(path)),
        node(std::make_unique<ScriptedSubstrateNode>(mode)) {
    std::filesystem::remove(socketPath);
  }

  ~ScriptedReplica() { kill(); }

  std::string target() const { return "unix://" + socketPath.string(); }

  bool start() {
    ::grpc::ServerBuilder builder;
    builder.AddListeningPort(target(), ::grpc::InsecureServerCredentials());
    builder.RegisterService(node.get());
    server = builder.BuildAndStart();
    return server != nullptr;
  }

  // Shutting the server down ends every stream it holds, as a replica dying.
  void kill() {
    if (server != nullptr) {
      server->Shutdown(std::chrono::system_clock::now());
      server.reset();
    }
    std::filesystem::remove(socketPath);
  }

  std::filesystem::path socketPath;
  std::unique_ptr<ScriptedSubstrateNode> node;
  std::unique_ptr<::grpc::Server> server;
};

/**
 * A blackholed replica address: a UDS socket that accepts every connection
 * and never says a word, so a gRPC client's connect never completes its
 * HTTP/2 handshake and the channel stays CONNECTING. It stands in for a dead
 * replica's Service address on a network that drops packets instead of
 * refusing them (GKE Dataplane V2). It counts the connections it accepted,
 * one per attempt to dial it, and holds them open until it is destroyed.
 */
class BlackholeListener final {
 public:
  explicit BlackholeListener(std::filesystem::path path)
      : socketPath_(std::move(path)) {
    std::filesystem::remove(socketPath_);
  }

  BlackholeListener(const BlackholeListener&) = delete;
  BlackholeListener& operator=(const BlackholeListener&) = delete;

  ~BlackholeListener() {
    stopping_.store(true);
    if (listenFd_ >= 0) {
      ::shutdown(listenFd_, SHUT_RDWR);
    }
    if (acceptThread_.joinable()) {
      acceptThread_.join();
    }
    if (listenFd_ >= 0) {
      ::close(listenFd_);
    }
    std::lock_guard<std::mutex> lock(mutex_);
    for (const int fd : acceptedFds_) {
      ::close(fd);
    }
    std::filesystem::remove(socketPath_);
  }

  std::string target() const { return "unix://" + socketPath_.string(); }

  bool start() {
    listenFd_ = ::socket(AF_UNIX, SOCK_STREAM, 0);
    if (listenFd_ < 0) {
      return false;
    }
    sockaddr_un address{};
    address.sun_family = AF_UNIX;
    const std::string path = socketPath_.string();
    if (path.size() >= sizeof(address.sun_path)) {
      return false;
    }
    std::memcpy(address.sun_path, path.c_str(), path.size() + 1);
    if (::bind(listenFd_, reinterpret_cast<const sockaddr*>(&address),
               sizeof(address)) != 0 ||
        ::listen(listenFd_, kListenBacklog) != 0) {
      return false;
    }
    acceptThread_ = std::thread([this]() { _acceptLoop(); });
    return true;
  }

  int connectionsAccepted() {
    std::lock_guard<std::mutex> lock(mutex_);
    return static_cast<int>(acceptedFds_.size());
  }

  bool waitForConnections(const int expected) {
    std::unique_lock<std::mutex> lock(mutex_);
    return changed_.wait_for(lock, kScriptedNodeHangGuard, [this, expected] {
      return static_cast<int>(acceptedFds_.size()) >= expected;
    });
  }

 private:
  static constexpr int kListenBacklog = 64;

  void _acceptLoop() {
    while (!stopping_.load()) {
      const int fd = ::accept(listenFd_, nullptr, nullptr);
      if (fd < 0) {
        if (stopping_.load()) {
          return;
        }
        continue;
      }
      std::lock_guard<std::mutex> lock(mutex_);
      acceptedFds_.push_back(fd);
      changed_.notify_all();
    }
  }

  std::filesystem::path socketPath_;
  int listenFd_ = -1;
  std::atomic<bool> stopping_{false};
  std::thread acceptThread_;
  std::mutex mutex_;
  std::condition_variable changed_;
  std::vector<int> acceptedFds_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate::test_support
