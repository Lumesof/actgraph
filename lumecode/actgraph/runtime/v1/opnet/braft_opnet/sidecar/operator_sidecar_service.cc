#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/operator_sidecar_service.h"

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <exception>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/container/flat_hash_map.h"
#include "absl/log/absl_log.h"
#include "absl/status/status.h"
#include "absl/strings/str_cat.h"
#include <google/rpc/code.pb.h>
#include <google/rpc/status.pb.h>
#include <grpcpp/grpcpp.h>

#include "lumecode/base/cc/logging/log_macros.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/uuid_validation.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {
namespace {

::grpc::StatusCode toGrpcCode(const absl::StatusCode code) {
  switch (code) {
    case absl::StatusCode::kOk:
      return ::grpc::StatusCode::OK;
    case absl::StatusCode::kCancelled:
      return ::grpc::StatusCode::CANCELLED;
    case absl::StatusCode::kUnknown:
      return ::grpc::StatusCode::UNKNOWN;
    case absl::StatusCode::kInvalidArgument:
      return ::grpc::StatusCode::INVALID_ARGUMENT;
    case absl::StatusCode::kDeadlineExceeded:
      return ::grpc::StatusCode::DEADLINE_EXCEEDED;
    case absl::StatusCode::kNotFound:
      return ::grpc::StatusCode::NOT_FOUND;
    case absl::StatusCode::kAlreadyExists:
      return ::grpc::StatusCode::ALREADY_EXISTS;
    case absl::StatusCode::kPermissionDenied:
      return ::grpc::StatusCode::PERMISSION_DENIED;
    case absl::StatusCode::kResourceExhausted:
      return ::grpc::StatusCode::RESOURCE_EXHAUSTED;
    case absl::StatusCode::kFailedPrecondition:
      return ::grpc::StatusCode::FAILED_PRECONDITION;
    case absl::StatusCode::kAborted:
      return ::grpc::StatusCode::ABORTED;
    case absl::StatusCode::kOutOfRange:
      return ::grpc::StatusCode::OUT_OF_RANGE;
    case absl::StatusCode::kUnimplemented:
      return ::grpc::StatusCode::UNIMPLEMENTED;
    case absl::StatusCode::kInternal:
      return ::grpc::StatusCode::INTERNAL;
    case absl::StatusCode::kUnavailable:
      return ::grpc::StatusCode::UNAVAILABLE;
    case absl::StatusCode::kDataLoss:
      return ::grpc::StatusCode::DATA_LOSS;
    case absl::StatusCode::kUnauthenticated:
      return ::grpc::StatusCode::UNAUTHENTICATED;
    default:
      return ::grpc::StatusCode::UNKNOWN;
  }
}

int32_t toGoogleRpcCode(const absl::StatusCode code) {
  return static_cast<int32_t>(toGrpcCode(code));
}

constexpr size_t kAckForwardWorkerCount = 4;
constexpr size_t kAckForwardQueueCapacity = 1024;

PublishDisposition publishDispositionForStatus(const absl::Status& status) {
  if (status.ok()) {
    return PUBLISH_DISPOSITION_ACCEPTED;
  }
  if (status.code() == absl::StatusCode::kAlreadyExists) {
    return PUBLISH_DISPOSITION_DUPLICATE;
  }
  if (status.code() == absl::StatusCode::kDeadlineExceeded) {
    return PUBLISH_DISPOSITION_OBSOLETE;
  }
  return PUBLISH_DISPOSITION_UNSPECIFIED;
}

}  // namespace

OperatorSidecarGrpcService::OperatorSidecarGrpcService(
    IOperatorDataplaneHandler* handler)
    : handler_(handler) {}

::grpc::Status OperatorSidecarGrpcService::Publish(
    ::grpc::ServerContext* context,
    ::grpc::ServerReaderWriter<PublishResponse, DeliverRequest>* stream) {
  (void)context;
  if (stream == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "stream must be provided");
  }
  if (handler_ == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::FAILED_PRECONDITION,
        "handler must be provided");
  }

  try {
    int64_t publishFrameCount = 0;
    ABSL_LOG(INFO) << "operator publish stream established";
    handler_->handleOperatorStreamEstablished();
    ABSL_VLOG(1) << "operator publish stream opened";
    LOG_DEBUG(2) << "operator publish stream opened";
    DeliverRequest request;
    while (stream->Read(&request)) {
      ++publishFrameCount;
      ABSL_VLOG(1) << "operator publish stream received port="
                   << request.port()
                   << " message_id=" << request.message_id();
      PublishResponse response;
      *response.mutable_message_context() = request.message_context();
      response.set_port(request.port());
      response.set_message_id(request.message_id());

      const absl::Status validationStatus = _validatePublishRequest(request);
      if (!validationStatus.ok()) {
        ABSL_LOG(ERROR) << "publish validation failed: " << validationStatus;
        *response.mutable_error() = _toGoogleRpcStatus(validationStatus);
        stream->Write(response);
        continue;
      }

      absl::Status publishStatus = absl::OkStatus();
      try {
        publishStatus = handler_->handlePublish(request);
      } catch (const std::exception& ex) {
        publishStatus = absl::InternalError(
            absl::StrCat("publish handler exception: ", ex.what()));
      } catch (...) {
        publishStatus =
            absl::InternalError("publish handler threw non-std exception");
      }
      if (publishStatus.code() == absl::StatusCode::kAlreadyExists ||
          publishStatus.code() == absl::StatusCode::kDeadlineExceeded) {
        ABSL_VLOG(1) << "publish reached terminal non-accepted outcome"
                     << " port=" << request.port()
                     << " message_id=" << request.message_id()
                     << " disposition="
                     << PublishDisposition_Name(
                            publishDispositionForStatus(publishStatus))
                     << " status=" << publishStatus;
      } else if (!publishStatus.ok()) {
        ABSL_LOG(ERROR) << "publish forwarding failed: " << publishStatus;
      } else {
        LOG_DEBUG(2) << "publish forwarded message_id=" << request.message_id();
      }
      *response.mutable_error() = _toGoogleRpcStatus(publishStatus);
      response.set_disposition(publishDispositionForStatus(publishStatus));
      if (!stream->Write(response)) {
        ABSL_LOG(ERROR) << "publish response write failed";
        return ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "publish response write failed");
      }
    }
    ABSL_LOG(INFO) << "operator publish stream closed by peer"
                   << " received_frame_count=" << publishFrameCount;
    ABSL_VLOG(1) << "operator publish stream closed";
    LOG_DEBUG(2) << "operator publish stream closed";
    return ::grpc::Status::OK;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "operator publish stream exception: " << ex.what();
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        absl::StrCat("operator publish stream exception: ", ex.what()));
  } catch (...) {
    ABSL_LOG(ERROR) << "operator publish stream threw non-std exception";
    return ::grpc::Status(
        ::grpc::StatusCode::INTERNAL,
        "operator publish stream threw non-std exception");
  }
}

::grpc::Status OperatorSidecarGrpcService::Ack(
    ::grpc::ServerContext* context,
    ::grpc::ServerReaderWriter<DeliverRequest, AckRequest>* stream) {
  (void)context;
  if (stream == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "stream must be provided");
  }
  if (handler_ == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::FAILED_PRECONDITION,
        "handler must be provided");
  }

  ABSL_VLOG(1) << "operator dataplane stream opened rpc=Ack";
  LOG_DEBUG(2) << "operator dataplane stream opened rpc=Ack";
  ABSL_LOG(INFO) << "operator dataplane stream established rpc=Ack";
  handler_->handleOperatorStreamEstablished();
  handler_->handleAckStreamEstablished();
  // Told once, on every way out: after the forward workers are joined, so an
  // ack the operator sent is on its way before the sidecar treats the rest
  // as abandoned.
  // Returns true when this was the last open Ack stream, so the reset that
  // nacks what the operator held must run.
  bool ackStreamCloseReported = false;
  auto reportAckStreamClosed = [&]() -> bool {
    if (ackStreamCloseReported) {
      return false;
    }
    ackStreamCloseReported = true;
    try {
      return handler_->handleAckStreamClosed();
    } catch (const std::exception& ex) {
      ABSL_LOG(ERROR) << "dataplane stream close handler exception: "
                      << ex.what();
    } catch (...) {
      ABSL_LOG(ERROR)
          << "dataplane stream close handler threw non-std exception";
    }
    return false;
  };
  // What this stream was handed and the operator has not acked or nacked on
  // it, by port and message id (one entry per hand-out).
  std::mutex handedOutMutex;
  absl::flat_hash_map<std::string, std::deque<DeliverRequest>> handedOut;
  auto handedOutKey = [](const std::string& port, const std::string& messageId) {
    return absl::StrCat(port, "\n", messageId);
  };
  // Sidecar design §8.4: nacks what the operator held. Once its last Ack
  // stream closed, the reset nacks every consumer. While another stream is
  // open that stream may hold any of the consumers' deliveries, so only what
  // this stream was handed and never answered is released, one by one.
  auto runAckStreamReset = [&](const bool lastAckStream) -> absl::Status {
    if (!lastAckStream) {
      std::vector<DeliverRequest> abandoned;
      {
        std::lock_guard<std::mutex> lock(handedOutMutex);
        for (auto& [key, deliveries] : handedOut) {
          (void)key;
          for (DeliverRequest& delivery : deliveries) {
            abandoned.push_back(std::move(delivery));
          }
        }
        handedOut.clear();
      }
      ABSL_LOG(INFO) << "dataplane stream closed with another Ack stream open;"
                     << " releasing only its own deliveries count="
                     << abandoned.size();
      for (const DeliverRequest& delivery : abandoned) {
        try {
          handler_->releaseAbandonedDelivery(delivery);
        } catch (const std::exception& ex) {
          ABSL_LOG(ERROR) << "dataplane abandoned delivery release exception: "
                          << ex.what() << " port=" << delivery.port()
                          << " message_id=" << delivery.message_id();
        } catch (...) {
          ABSL_LOG(ERROR)
              << "dataplane abandoned delivery release threw non-std exception"
              << " port=" << delivery.port()
              << " message_id=" << delivery.message_id();
        }
      }
      return absl::OkStatus();
    }
    try {
      return handler_->handleAckStreamReset();
    } catch (const std::exception& ex) {
      return absl::InternalError(
          absl::StrCat("dataplane reset handler exception: ", ex.what()));
    } catch (...) {
      return absl::InternalError(
          "dataplane reset handler threw non-std exception");
    }
  };

  std::mutex stopMutex;
  bool stopRequested = false;
  std::atomic<int64_t> inboundFrameCount = 0;
  std::atomic<int64_t> outboundFrameCount = 0;
  std::atomic<bool> handshakeObserved = false;

  std::mutex statusMutex;
  ::grpc::Status terminalStatus = ::grpc::Status::OK;
  auto setTerminalStatus = [&](const ::grpc::Status& status) {
    if (status.ok()) {
      return;
    }
    std::lock_guard<std::mutex> lock(statusMutex);
    if (terminalStatus.ok()) {
      terminalStatus = status;
    }
  };
  auto requestStop = [&](const bool cancelContext) {
    {
      std::lock_guard<std::mutex> lock(stopMutex);
      stopRequested = true;
    }
    if (cancelContext && context != nullptr) {
      context->TryCancel();
    }
  };
  auto isStopRequested = [&]() {
    std::lock_guard<std::mutex> lock(stopMutex);
    return stopRequested;
  };

  std::thread outboundWriter;
  std::vector<std::thread> ackForwardWorkers;
  std::mutex ackForwardQueueMutex;
  std::condition_variable ackForwardQueueCv;
  std::deque<AckRequest> ackForwardQueue;
  bool ackForwardQueueClosed = false;

  auto closeAckForwardQueue = [&]() {
    {
      std::lock_guard<std::mutex> lock(ackForwardQueueMutex);
      ackForwardQueueClosed = true;
    }
    ackForwardQueueCv.notify_all();
  };
  auto enqueueAckForward = [&](const AckRequest& request) -> bool {
    std::lock_guard<std::mutex> lock(ackForwardQueueMutex);
    if (ackForwardQueueClosed) {
      return false;
    }
    if (ackForwardQueue.size() >= kAckForwardQueueCapacity) {
      return false;
    }
    ackForwardQueue.push_back(request);
    ackForwardQueueCv.notify_one();
    return true;
  };
  auto joinWorkers = [&]() {
    if (outboundWriter.joinable()) {
      outboundWriter.join();
    }
    for (std::thread& worker : ackForwardWorkers) {
      if (worker.joinable()) {
        worker.join();
      }
    }
  };

  try {
    ackForwardWorkers.reserve(kAckForwardWorkerCount);
    for (size_t workerIndex = 0; workerIndex < kAckForwardWorkerCount;
         ++workerIndex) {
      ackForwardWorkers.emplace_back([&, workerIndex]() {
        try {
          while (true) {
            AckRequest request;
            {
              std::unique_lock<std::mutex> lock(ackForwardQueueMutex);
              ackForwardQueueCv.wait(lock, [&]() {
                return ackForwardQueueClosed || !ackForwardQueue.empty();
              });
              if (ackForwardQueue.empty()) {
                break;
              }
              request = std::move(ackForwardQueue.front());
              ackForwardQueue.pop_front();
            }

            absl::Status ackStatus = absl::OkStatus();
            try {
              ackStatus = handler_->forwardAckToSubstrate(request);
            } catch (const std::exception& ex) {
              ackStatus = absl::InternalError(
                  absl::StrCat("dataplane ack forward exception: ", ex.what()));
            } catch (...) {
              ackStatus = absl::InternalError(
                  "dataplane ack forward threw non-std exception");
            }
            if (!ackStatus.ok()) {
              const bool isAck =
                  request.error().code() == google::rpc::Code::OK;
              // A failed extend leaves the delivery pending; it is acked or
              // redelivered later, so the failure is only logged.
              ABSL_LOG(WARNING)
                  << "dataplane inbound forward failed asynchronously"
                  << " worker_index=" << workerIndex
                  << " port=" << request.port()
                  << " message_id=" << request.message_id()
                  << " action="
                  << (request.extend() ? "extend_ack"
                                       : (isAck ? "ack" : "nack"))
                  << " status=" << ackStatus;
            }
          }
        } catch (const std::exception& ex) {
          setTerminalStatus(
              ::grpc::Status(
                  ::grpc::StatusCode::INTERNAL,
                  absl::StrCat(
                      "dataplane ack worker exception: ",
                      ex.what())));
          requestStop(true);
        } catch (...) {
          setTerminalStatus(
              ::grpc::Status(
                  ::grpc::StatusCode::INTERNAL,
                  "dataplane ack worker threw non-std exception"));
          requestStop(true);
        }
      });
    }

    outboundWriter = std::thread([&]() {
      try {
        while (true) {
          if (isStopRequested()) {
            break;
          }

          std::vector<DeliverRequest> pendingDeliveries;
          try {
            pendingDeliveries = handler_->drainDeliveries();
          } catch (const std::exception& ex) {
            ABSL_LOG(ERROR) << "dataplane outbound drain threw: " << ex.what();
            setTerminalStatus(
                ::grpc::Status(
                    ::grpc::StatusCode::INTERNAL,
                    absl::StrCat(
                        "dataplane outbound drain exception: ",
                        ex.what())));
            requestStop(true);
            break;
          } catch (...) {
            ABSL_LOG(ERROR) << "dataplane outbound drain threw non-std exception";
            setTerminalStatus(
                ::grpc::Status(
                    ::grpc::StatusCode::INTERNAL,
                    "dataplane outbound drain exception"));
            requestStop(true);
            break;
          }

          if (pendingDeliveries.empty()) {
            std::this_thread::sleep_for(std::chrono::milliseconds(5));
            continue;
          }

          ABSL_VLOG(1) << "operator dataplane stream drain count="
                       << pendingDeliveries.size();
          // The whole drained batch is this stream's from here: a Write
          // that fails ends the writer with the rest unwritten, and a close
          // while another stream is open must release those too.
          std::vector<DeliverRequest> toWrite;
          toWrite.reserve(pendingDeliveries.size());
          for (const DeliverRequest& delivery : pendingDeliveries) {
            // Sidecar design §13.2: an obsolete call delivery carries no
            // payload; the operator acks it without running a handler.
            const absl::Status validationStatus = delivery.obsolete()
                ? absl::OkStatus()
                : _validatePublishRequest(delivery);
            if (!validationStatus.ok()) {
              ABSL_LOG(ERROR)
                  << "delivery validation failed before dataplane write: "
                  << validationStatus << " port=" << delivery.port()
                  << " message_id=" << delivery.message_id();
              absl::Status discardStatus = absl::OkStatus();
              try {
                discardStatus = handler_->discardDelivery(delivery);
              } catch (const std::exception& ex) {
                discardStatus = absl::InternalError(
                    absl::StrCat("discard delivery exception: ", ex.what()));
              } catch (...) {
                discardStatus = absl::InternalError(
                    "discard delivery threw non-std exception");
              }
              if (!discardStatus.ok()) {
                ABSL_LOG(WARNING)
                    << "discarding invalid delivery failed port="
                    << delivery.port()
                    << " message_id=" << delivery.message_id()
                    << " status=" << discardStatus;
              }
              continue;
            }
            toWrite.push_back(delivery);
          }
          {
            // Held by this stream until the operator answers it here.
            std::lock_guard<std::mutex> lock(handedOutMutex);
            for (const DeliverRequest& delivery : toWrite) {
              handedOut[handedOutKey(delivery.port(), delivery.message_id())]
                  .push_back(delivery);
            }
          }
          for (const DeliverRequest& delivery : toWrite) {
            if (!stream->Write(delivery)) {
              ABSL_LOG(ERROR) << "operator dataplane stream write failed";
              setTerminalStatus(
                  ::grpc::Status(
                      ::grpc::StatusCode::CANCELLED,
                      "dataplane stream write failed"));
              requestStop(true);
              return;
            }
            ++outboundFrameCount;
            ABSL_VLOG(1) << "operator dataplane stream delivered port="
                         << delivery.port()
                         << " message_id=" << delivery.message_id();
            LOG_DEBUG(2) << "dataplane stream delivered message_id="
                         << delivery.message_id();
          }
        }
      } catch (const std::exception& ex) {
        ABSL_LOG(ERROR) << "dataplane outbound writer exception: "
                        << ex.what();
        setTerminalStatus(
            ::grpc::Status(
                ::grpc::StatusCode::INTERNAL,
                absl::StrCat(
                    "dataplane outbound writer exception: ",
                    ex.what())));
        requestStop(true);
      } catch (...) {
        ABSL_LOG(ERROR) << "dataplane outbound writer threw non-std exception";
        setTerminalStatus(
            ::grpc::Status(
                ::grpc::StatusCode::INTERNAL,
                "dataplane outbound writer threw non-std exception"));
        requestStop(true);
      }
    });

    AckRequest request;
    while (true) {
      if (isStopRequested()) {
        break;
      }
      ABSL_VLOG(1) << "operator dataplane stream waiting for inbound frame";
      if (!stream->Read(&request)) {
        ABSL_LOG(WARNING)
            << "operator dataplane stream closed by peer before next inbound frame"
            << " inbound_frame_count=" << inboundFrameCount.load()
            << " outbound_frame_count=" << outboundFrameCount.load()
            << " handshake_observed=" << handshakeObserved.load();
        ABSL_VLOG(1) << "operator dataplane stream closed by client";
        LOG_DEBUG(2) << "dataplane stream closed by client";
        break;
      }
      ++inboundFrameCount;
      ABSL_VLOG(1) << "operator dataplane stream received inbound frame port="
                   << request.port()
                   << " message_id=" << request.message_id()
                   << " code=" << request.error().code();

      const absl::Status validationStatus = _validateAckRequest(request);
      if (!validationStatus.ok()) {
        ABSL_LOG(ERROR) << "dataplane inbound validation failed: "
                        << validationStatus;
        setTerminalStatus(_toGrpcStatus(validationStatus));
        requestStop(false);
        break;
      }

      if (request.port().empty() && request.message_id().empty()) {
        if (!handshakeObserved.load()) {
          ABSL_LOG(INFO)
              << "operator dataplane stream received initial handshake frame";
        }
        handshakeObserved = true;
        ABSL_VLOG(1)
            << "operator dataplane stream received initial handshake frame";
        LOG_DEBUG(2) << "dataplane stream received initial handshake frame";
        continue;
      }

      // An extend frame keeps the delivery pending, so it skips local
      // completion and is only forwarded to the substrate.
      absl::Status ackStatus = absl::OkStatus();
      try {
        if (!request.extend()) {
          ackStatus = handler_->completeAckLocally(request);
        }
      } catch (const std::exception& ex) {
        ackStatus = absl::InternalError(
            absl::StrCat("dataplane inbound exception: ", ex.what()));
      } catch (...) {
        ackStatus =
            absl::InternalError("dataplane inbound threw non-std exception");
      }
      if (!ackStatus.ok()) {
        ABSL_LOG(ERROR) << "dataplane inbound forward failed: " << ackStatus;
        continue;
      }
      if (!request.extend()) {
        // Answered on this stream: no longer this stream's to release.
        std::lock_guard<std::mutex> lock(handedOutMutex);
        const auto it =
            handedOut.find(handedOutKey(request.port(), request.message_id()));
        if (it != handedOut.end()) {
          it->second.pop_front();
          if (it->second.empty()) {
            handedOut.erase(it);
          }
        }
      }
      if (!enqueueAckForward(request)) {
        handler_->abandonAckForward(request);
        const bool isAck =
            request.error().code() == google::rpc::Code::OK;
        ABSL_LOG(WARNING)
            << "dataplane inbound forward queue full"
            << " port=" << request.port()
            << " message_id=" << request.message_id()
            << " action="
            << (request.extend() ? "extend_ack" : (isAck ? "ack" : "nack"))
            << " consequence="
            << (request.extend() ? "ack window not extended"
                                 : "relying on substrate auto-retry")
            << " queue_capacity=" << kAckForwardQueueCapacity;
      }

      ABSL_VLOG(1) << "operator dataplane stream accepted inbound frame port="
                   << request.port()
                   << " message_id=" << request.message_id()
                   << " code=" << request.error().code();
      LOG_DEBUG(2)
          << "dataplane stream forwarded inbound message_id="
          << request.message_id() << " code=" << request.error().code();
    }

    requestStop(false);
    closeAckForwardQueue();
    joinWorkers();
    const absl::Status resetStatus = runAckStreamReset(reportAckStreamClosed());
    if (!resetStatus.ok()) {
      ABSL_LOG(ERROR) << "dataplane stream reset handling failed: "
                      << resetStatus;
      std::lock_guard<std::mutex> lock(statusMutex);
      if (terminalStatus.ok()) {
        return _toGrpcStatus(resetStatus);
      }
      return terminalStatus;
    }

    std::lock_guard<std::mutex> lock(statusMutex);
    if (terminalStatus.ok()) {
      ABSL_LOG(INFO) << "operator dataplane stream closed cleanly"
                     << " inbound_frame_count=" << inboundFrameCount.load()
                     << " outbound_frame_count=" << outboundFrameCount.load()
                     << " handshake_observed=" << handshakeObserved.load();
    } else {
      ABSL_LOG(WARNING) << "operator dataplane stream closed with error"
                        << " inbound_frame_count=" << inboundFrameCount.load()
                        << " outbound_frame_count=" << outboundFrameCount.load()
                        << " handshake_observed=" << handshakeObserved.load()
                        << " status_code=" << terminalStatus.error_code()
                        << " status_message=" << terminalStatus.error_message();
    }
    return terminalStatus;
  } catch (const std::exception& ex) {
    ABSL_LOG(ERROR) << "operator dataplane stream exception: " << ex.what();
    setTerminalStatus(
        ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            absl::StrCat("operator dataplane stream exception: ", ex.what())));
    requestStop(true);
    closeAckForwardQueue();
    joinWorkers();
    const absl::Status resetStatus = runAckStreamReset(reportAckStreamClosed());
    if (!resetStatus.ok()) {
      ABSL_LOG(ERROR) << "dataplane stream reset handling failed: "
                      << resetStatus;
    }
    std::lock_guard<std::mutex> lock(statusMutex);
    return terminalStatus;
  } catch (...) {
    ABSL_LOG(ERROR) << "operator dataplane stream threw non-std exception";
    setTerminalStatus(
        ::grpc::Status(
            ::grpc::StatusCode::INTERNAL,
            "operator dataplane stream threw non-std exception"));
    requestStop(true);
    closeAckForwardQueue();
    joinWorkers();
    const absl::Status resetStatus = runAckStreamReset(reportAckStreamClosed());
    if (!resetStatus.ok()) {
      ABSL_LOG(ERROR) << "dataplane stream reset handling failed: "
                      << resetStatus;
    }
    std::lock_guard<std::mutex> lock(statusMutex);
    return terminalStatus;
  }
}

::grpc::Status OperatorSidecarGrpcService::Promise(
    ::grpc::ServerContext* context,
    const PromiseRequest* request,
    PromiseResponse* response) {
  if (request == nullptr || response == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "request and response must be provided");
  }
  if (handler_ == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::FAILED_PRECONDITION,
        "handler must be provided");
  }
  if (request->op_case() == PromiseRequest::OP_NOT_SET) {
    *response->mutable_error() = _toGoogleRpcStatus(
        absl::InvalidArgumentError("promise request has no operation"));
    return ::grpc::Status::OK;
  }
  absl::StatusOr<state_machine::MultiQueuePromiseResult> result =
      absl::InternalError("promise handler did not run");
  try {
    result = handler_->handlePromise(
        *request, [context]() { return context->IsCancelled(); });
  } catch (const std::exception& ex) {
    result = absl::InternalError(
        absl::StrCat("promise handler exception: ", ex.what()));
  } catch (...) {
    result = absl::InternalError("promise handler threw non-std exception");
  }
  if (!result.ok()) {
    ABSL_VLOG(1) << "promise operation failed op_case=" << request->op_case()
                 << " status=" << result.status();
    *response->mutable_error() = _toGoogleRpcStatus(result.status());
    return ::grpc::Status::OK;
  }
  *response->mutable_error() = _toGoogleRpcStatus(absl::OkStatus());
  *response->mutable_result() = *std::move(result);
  return ::grpc::Status::OK;
}

::grpc::Status OperatorSidecarGrpcService::Kv(
    ::grpc::ServerContext* context,
    const KvRequest* request,
    KvResponse* response) {
  static_cast<void>(context);
  if (request == nullptr || response == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::INVALID_ARGUMENT,
        "request and response must be provided");
  }
  if (handler_ == nullptr) {
    return ::grpc::Status(
        ::grpc::StatusCode::FAILED_PRECONDITION,
        "handler must be provided");
  }
  absl::StatusOr<KvResponse> result = absl::InternalError("kv handler did not run");
  if (request->op_case() == KvRequest::OP_NOT_SET) {
    result = absl::InvalidArgumentError("kv request has no operation");
  } else {
    try {
      result = handler_->handleKv(*request);
    } catch (const std::exception& ex) {
      result = absl::InternalError(absl::StrCat("kv handler exception: ", ex.what()));
    } catch (...) {
      result = absl::InternalError("kv handler threw non-std exception");
    }
  }
  if (!result.ok()) {
    ABSL_VLOG(1) << "kv operation failed kv_name=" << request->kv_name()
                 << " op_case=" << request->op_case()
                 << " status=" << result.status();
    response->Clear();
    *response->mutable_error() = _toGoogleRpcStatus(result.status());
    return ::grpc::Status::OK;
  }
  *response = *std::move(result);
  *response->mutable_error() = _toGoogleRpcStatus(absl::OkStatus());
  return ::grpc::Status::OK;
}

::google::rpc::Status OperatorSidecarGrpcService::_toGoogleRpcStatus(
    const absl::Status& status) {
  ::google::rpc::Status rpcStatus;
  rpcStatus.set_code(toGoogleRpcCode(status.code()));
  if (!status.ok()) {
    rpcStatus.set_message(std::string(status.message()));
  }
  return rpcStatus;
}

absl::Status OperatorSidecarGrpcService::_validatePublishRequest(
    const DeliverRequest& request) {
  if (request.port().empty()) {
    return absl::InvalidArgumentError("port must not be empty");
  }
  // Only the sidecar marks a delivery obsolete (sidecar design §13.2).
  if (request.obsolete()) {
    return absl::InvalidArgumentError("a publish must not be marked obsolete");
  }
  if (!request.has_payload() && !request.has_scatter_payload() &&
      !request.has_gather_payload() && !request.has_service_payload()) {
    return absl::InvalidArgumentError(
        "one of payload, scatter_payload, gather_payload, or service_payload "
        "must be provided");
  }
  if (request.has_service_payload() &&
      request.service_payload().request().type_url().empty()) {
    return absl::InvalidArgumentError(
        "service_payload.request.type_url must not be empty");
  }
  if (request.has_payload()) {
    if (request.payload().type_url().empty()) {
      return absl::InvalidArgumentError("payload.type_url must not be empty");
    }
  }
  if (request.has_scatter_payload()) {
    if (request.scatter_payload().subport_payloads().empty()) {
      return absl::InvalidArgumentError(
          "scatter_payload.subport_payloads must not be empty");
    }
    for (const ScatterSubportPayload& subportPayload :
         request.scatter_payload().subport_payloads()) {
      if (subportPayload.subport_name().empty()) {
        return absl::InvalidArgumentError(
            "scatter_payload.subport_name must not be empty");
      }
      if (subportPayload.payload().type_url().empty()) {
        return absl::InvalidArgumentError(
            "scatter_payload payload.type_url must not be empty");
      }
    }
  }
  if (request.has_gather_payload()) {
    if (request.gather_payload().subport_payloads().empty()) {
      return absl::InvalidArgumentError(
          "gather_payload.subport_payloads must not be empty");
    }
    for (const auto& [subportName, payload] :
         request.gather_payload().subport_payloads()) {
      if (subportName.empty()) {
        return absl::InvalidArgumentError(
            "gather_payload subport name must not be empty");
      }
      if (payload.type_url().empty()) {
        return absl::InvalidArgumentError(
            "gather_payload payload.type_url must not be empty");
      }
    }
  }
  return state_machine::validateUuidField("message_id", request.message_id());
}

absl::Status OperatorSidecarGrpcService::_validateAckRequest(
    const AckRequest& request) {
  if (request.port().empty() && request.message_id().empty()) {
    return absl::OkStatus();
  }
  if (request.port().empty()) {
    return absl::InvalidArgumentError("port must not be empty");
  }
  return state_machine::validateUuidField("message_id", request.message_id());
}

::grpc::Status OperatorSidecarGrpcService::_toGrpcStatus(
    const absl::Status& status) {
  if (status.ok()) {
    return ::grpc::Status::OK;
  }
  return ::grpc::Status(
      toGrpcCode(status.code()),
      std::string(status.message()));
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
