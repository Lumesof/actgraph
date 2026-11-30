#pragma once

#include <condition_variable>
#include <cstdint>
#include <memory>
#include <mutex>
#include <string>
#include <vector>

#include "absl/status/status.h"

namespace grpc {
class Server;
}  // namespace grpc

namespace lumesof::logging {

class OtlpLogCollector final {
 public:
  struct CapturedLog {
    std::string serviceName;
    std::string serviceInstanceId;
    std::string stream;
    std::string body;
    uint64_t timeUnixNano = 0;
    std::string debugLine;
  };

  OtlpLogCollector();
  ~OtlpLogCollector();

  absl::Status start();
  absl::Status stop();

  std::string endpoint() const;

  std::vector<CapturedLog> drainCapturedLogs();
  bool waitForLogBodyContains(const std::string& token, int64_t timeoutMs);
  void dumpCapturedLogsToStdout() const;
  void dumpAndClearCapturedLogsToStdout();

 private:
  class ServiceImpl;

  mutable std::mutex mutex_;
  std::condition_variable condition_;
  std::vector<CapturedLog> capturedLogs_;
  std::string endpoint_;
  std::unique_ptr<ServiceImpl> service_;
  std::unique_ptr<grpc::Server> server_;
};

}  // namespace lumesof::logging
