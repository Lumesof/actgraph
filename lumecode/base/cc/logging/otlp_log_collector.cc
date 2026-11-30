#include "lumecode/base/cc/logging/otlp_log_collector.h"

#include <algorithm>
#include <chrono>
#include <iostream>
#include <memory>
#include <sstream>
#include <string>
#include <utility>
#include <vector>

#include "absl/status/status.h"
#include <grpcpp/grpcpp.h>

#include "opentelemetry/proto/collector/logs/v1/logs_service.grpc.pb.h"

namespace lumesof::logging {
namespace {

std::string getStringAttribute(const ::google::protobuf::RepeatedPtrField<
                               ::opentelemetry::proto::common::v1::KeyValue>&
                                   attributes,
                               const std::string& key) {
  for (const auto& attribute : attributes) {
    if (attribute.key() == key && attribute.has_value() &&
        attribute.value().has_string_value()) {
      return attribute.value().string_value();
    }
  }
  return "";
}

}  // namespace

class OtlpLogCollector::ServiceImpl final
    : public ::opentelemetry::proto::collector::logs::v1::LogsService::Service {
 public:
  explicit ServiceImpl(OtlpLogCollector* parent) : parent_(parent) {}

  grpc::Status Export(
      grpc::ServerContext* /*context*/,
      const ::opentelemetry::proto::collector::logs::v1::ExportLogsServiceRequest*
          request,
      ::opentelemetry::proto::collector::logs::v1::ExportLogsServiceResponse*
      /*response*/) override {
    if (parent_ == nullptr) {
      return grpc::Status::OK;
    }

    std::vector<CapturedLog> parsedLogs;
    for (const auto& resourceLogs : request->resource_logs()) {
      std::string serviceName;
      std::string serviceInstanceId;
      if (resourceLogs.has_resource()) {
        serviceName = getStringAttribute(resourceLogs.resource().attributes(),
                                         "service.name");
        serviceInstanceId = getStringAttribute(
            resourceLogs.resource().attributes(), "service.instance.id");
      }
      for (const auto& scopeLogs : resourceLogs.scope_logs()) {
        for (const auto& record : scopeLogs.log_records()) {
          const std::string stream =
              getStringAttribute(record.attributes(), "stream");
          const std::string body =
              record.has_body() && record.body().has_string_value()
                  ? record.body().string_value()
                  : std::string();

          std::ostringstream debug;
          debug << "stream=" << stream << " service_name=" << serviceName
                << " service_instance_id=" << serviceInstanceId
                << " body=" << body
                << " time_unix_nano=" << record.time_unix_nano();

          parsedLogs.push_back(CapturedLog{
              .serviceName = serviceName,
              .serviceInstanceId = serviceInstanceId,
              .stream = stream,
              .body = body,
              .timeUnixNano = record.time_unix_nano(),
              .debugLine = debug.str(),
          });
        }
      }
    }

    {
      std::lock_guard<std::mutex> lock(parent_->mutex_);
      parent_->capturedLogs_.insert(parent_->capturedLogs_.end(),
                                    parsedLogs.begin(), parsedLogs.end());
    }
    parent_->condition_.notify_all();
    return grpc::Status::OK;
  }

 private:
  OtlpLogCollector* parent_;
};

OtlpLogCollector::OtlpLogCollector() = default;

OtlpLogCollector::~OtlpLogCollector() { static_cast<void>(stop()); }

absl::Status OtlpLogCollector::start() {
  std::lock_guard<std::mutex> lock(mutex_);
  if (server_ != nullptr) {
    return absl::FailedPreconditionError("collector already started");
  }

  service_ = std::make_unique<ServiceImpl>(this);
  grpc::ServerBuilder builder;
  int selectedPort = 0;
  builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(),
                           &selectedPort);
  builder.RegisterService(service_.get());
  server_ = builder.BuildAndStart();
  if (server_ == nullptr || selectedPort <= 0) {
    service_.reset();
    return absl::InternalError("failed starting OTLP collector");
  }

  endpoint_ = "grpc://127.0.0.1:" + std::to_string(selectedPort);
  return absl::OkStatus();
}

absl::Status OtlpLogCollector::stop() {
  std::unique_ptr<grpc::Server> server;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    if (server_ == nullptr) {
      return absl::OkStatus();
    }
    server = std::move(server_);
    endpoint_.clear();
  }

  server->Shutdown();
  server->Wait();

  std::lock_guard<std::mutex> lock(mutex_);
  service_.reset();
  return absl::OkStatus();
}

std::string OtlpLogCollector::endpoint() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return endpoint_;
}

std::vector<OtlpLogCollector::CapturedLog>
OtlpLogCollector::drainCapturedLogs() {
  std::lock_guard<std::mutex> lock(mutex_);
  std::vector<CapturedLog> drained;
  drained.swap(capturedLogs_);
  return drained;
}

bool OtlpLogCollector::waitForLogBodyContains(const std::string& token,
                                              const int64_t timeoutMs) {
  std::unique_lock<std::mutex> lock(mutex_);
  const auto deadline =
      std::chrono::steady_clock::now() + std::chrono::milliseconds(timeoutMs);
  return condition_.wait_until(lock, deadline, [&]() {
    return std::any_of(capturedLogs_.begin(), capturedLogs_.end(),
                       [&](const CapturedLog& log) {
                         return log.body.find(token) != std::string::npos;
                       });
  });
}

void OtlpLogCollector::dumpCapturedLogsToStdout() const {
  std::lock_guard<std::mutex> lock(mutex_);
  std::cout << "[otlp-collector] captured logs=" << capturedLogs_.size()
            << std::endl;
  for (const CapturedLog& log : capturedLogs_) {
    std::cout << "[otlp-collector] " << log.debugLine << std::endl;
  }
}

void OtlpLogCollector::dumpAndClearCapturedLogsToStdout() {
  std::vector<CapturedLog> drained;
  {
    std::lock_guard<std::mutex> lock(mutex_);
    drained.swap(capturedLogs_);
  }

  std::cout << "[otlp-collector] captured logs=" << drained.size()
            << std::endl;
  for (const CapturedLog& log : drained) {
    std::cout << "[otlp-collector] " << log.debugLine << std::endl;
  }
}

}  // namespace lumesof::logging
