#pragma once

#include <functional>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <grpcpp/grpcpp.h>

#include "lumecode/actgraph/runtime/v1/operator/operator.grpc.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Adapter surface used by OperatorSidecarGrpcService to forward dataplane
 * events to the sidecar runtime session.
 *
 * Thread safety:
 * - Implementations must be thread-safe. gRPC can invoke Publish and Ack
 *   handlers concurrently.
 */
class IOperatorDataplaneHandler {
 public:
  virtual ~IOperatorDataplaneHandler() = default;

  /**
   * Called when operator establishes either Publish or Ack stream.
   */
  virtual void handleOperatorStreamEstablished() = 0;

  /**
   * Handle one Publish request from operator to sidecar.
   */
  virtual absl::Status handlePublish(const DeliverRequest& request) = 0;

  /**
   * Complete one Ack request locally so downstream delivery can continue.
   */
  virtual absl::Status completeAckLocally(const AckRequest& request) = 0;

  /**
   * Forward one Ack request to substrate for durable retirement.
   */
  virtual absl::Status forwardAckToSubstrate(const AckRequest& request) = 0;

  /**
   * Called instead of forwardAckToSubstrate() for a request that
   * completeAckLocally() accepted but that will not be forwarded (the forward
   * queue is full or closed).
   */
  virtual void abandonAckForward(const AckRequest& request) = 0;

  /**
   * Drain zero or more pending deliveries to send downstream on Ack stream.
   */
  virtual std::vector<DeliverRequest> drainDeliveries() = 0;

  /**
   * Nack one drained delivery that will not be written to the operator and
   * mark it completed, so its port keeps dequeuing.
   */
  virtual absl::Status discardDelivery(const DeliverRequest& request) = 0;

  /**
   * Called when an Ack stream opens, before it hands out any delivery.
   */
  virtual void handleAckStreamEstablished() = 0;

  /**
   * Called when an Ack stream ends, however it ends, after the acks it
   * received were forwarded. Returns true when it was the last open Ack
   * stream: the operator that held the deliveries is gone (sidecar design
   * §8.4) and the service then calls handleAckStreamReset(). While another
   * Ack stream is open it returns false: no reset runs, and the service
   * releases only what the closed stream was handed and never acked or
   * nacked, with releaseAbandonedDelivery().
   */
  virtual bool handleAckStreamClosed() = 0;

  /**
   * Called after the last open Ack stream closed (handleAckStreamClosed()
   * returned true), on every way that stream ends, to nack what the operator
   * held.
   */
  virtual absl::Status handleAckStreamReset() = 0;

  /**
   * Called for each delivery a closed Ack stream was handed and never acked
   * or nacked, when another Ack stream is still open: nacks that one
   * delivery and frees its slot, leaving what the open stream holds alone.
   */
  virtual void releaseAbandonedDelivery(const DeliverRequest& delivery) = 0;

  /**
   * Forward one Promise command or read to the substrate and return its
   * result or the substrate's error. `callerCancelled` returns true once the
   * operator's call is cancelled; a pending await then answers ready=false.
   */
  virtual absl::StatusOr<state_machine::MultiQueuePromiseResult> handlePromise(
      const PromiseRequest& request,
      const std::function<bool()>& callerCancelled) = 0;

  /**
   * Run one operation on a KV store the node declared, named by
   * `request.kv_name()` (sidecar design §13.5), and return the KV's answer:
   * `outcome` and `kv` set, `error` left unset. Any failure that is not the
   * KV's answer (an undeclared name, a refusal, the substrate unreachable) is
   * the error status.
   */
  virtual absl::StatusOr<KvResponse> handleKv(const KvRequest& request) = 0;
};

/**
 * Synchronous gRPC implementation of OperatorSidecar (Publish, Ack, Promise).
 *
 * Thread safety:
 * - Thread-safe for concurrent gRPC calls when the injected handler is
 *   thread-safe.
 */
class OperatorSidecarGrpcService final : public OperatorSidecar::Service {
 public:
  explicit OperatorSidecarGrpcService(IOperatorDataplaneHandler* handler);

  /**
   * From OperatorSidecar::Service.
   */
  ::grpc::Status Publish(
      ::grpc::ServerContext* context,
      ::grpc::ServerReaderWriter<PublishResponse, DeliverRequest>* stream)
      override;

  /**
   * From OperatorSidecar::Service.
   */
  ::grpc::Status Ack(
      ::grpc::ServerContext* context,
      ::grpc::ServerReaderWriter<DeliverRequest, AckRequest>* stream) override;

  /**
   * From OperatorSidecar::Service. The call status is OK whenever the request
   * reached the handler; the operation's status is in `response.error`.
   */
  ::grpc::Status Promise(
      ::grpc::ServerContext* context,
      const PromiseRequest* request,
      PromiseResponse* response) override;

  /**
   * From OperatorSidecar::Service (sidecar design §13.5). The call status is
   * OK whenever the request reached the handler; the operation's status is in
   * `response.error`.
   */
  ::grpc::Status Kv(
      ::grpc::ServerContext* context,
      const KvRequest* request,
      KvResponse* response) override;

 private:
  static ::google::rpc::Status _toGoogleRpcStatus(const absl::Status& status);

  static absl::Status _validatePublishRequest(const DeliverRequest& request);
  static absl::Status _validateAckRequest(const AckRequest& request);

  static ::grpc::Status _toGrpcStatus(const absl::Status& status);

  IOperatorDataplaneHandler* handler_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
