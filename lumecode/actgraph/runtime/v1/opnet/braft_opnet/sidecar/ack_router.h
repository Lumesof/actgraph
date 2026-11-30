#pragma once

#include <chrono>
#include <optional>
#include <string>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/string_view.h"
#include <folly/coro/Task.h>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/delivery_buffer.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar/opnet_substrate_dataplane_session.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar {

/**
 * Routes ack/nack/nackAll operations to substrate and updates delivery state.
 *
 * Responsibilities:
 * - Forward ack/nack/nackAll calls to OpNetSubstrateDataPlaneSession.
 * - Trigger nackAll for impacted consumers when streams reset.
 *
 * Thread safety:
 * - Thread-safe when used concurrently with a thread-safe session and buffer.
 */
class AckRouter final {
 public:
  /**
   * Construct with required session and buffer dependencies.
   */
  AckRouter(
      OpNetSubstrateDataPlaneSession* session,
      DeliveryBuffer* deliveryBuffer);

  /**
   * Forward one ack to substrate.
   */
  folly::coro::Task<absl::Status> co_routeAck(
      const std::string& consumerHandle,
      const std::string& messageId);

  /**
   * Forward one extend-ack to substrate. The message stays pending and the
   * delivery buffer is not changed.
   */
  folly::coro::Task<absl::Status> co_routeExtendAck(
      const std::string& consumerHandle,
      const std::string& messageId);

  /**
   * Forward one nack to substrate.
   */
  folly::coro::Task<absl::Status> co_routeNack(
      const std::string& consumerHandle,
      const std::string& messageId);

  /**
   * Forward nackAll for one consumer and drop the deliveries it released:
   * those in flight and those queued before it was sent. A delivery queued
   * after that (a parked dequeue answered with what the nackAll released) is
   * nacked rather than dropped. With `deadline`, the substrate stream client
   * stops retrying there.
   */
  folly::coro::Task<absl::Status> co_routeNackAll(
      const std::string& consumerHandle,
      std::optional<std::chrono::steady_clock::time_point> deadline =
          std::nullopt);

  /**
   * Handle stream reset by nackAll'ing each impacted consumer. With
   * `deadline`, every nackAll shares it, and a consumer reached after it has
   * passed is not nacked (DEADLINE_EXCEEDED) (sidecar design §8.4). A
   * consumer whose nackAll failed or was not sent still has its queued and
   * in-flight deliveries dropped from the buffer, since the operator that
   * held them is gone, and is added to `unreleasedConsumers` (when given) so
   * the caller can retry the release; until then the substrate returns them
   * when their ack window ends.
   */
  folly::coro::Task<absl::Status> co_handleStreamReset(
      const std::vector<std::string>& impactedConsumerHandles,
      std::optional<std::chrono::steady_clock::time_point> deadline =
          std::nullopt,
      std::vector<std::string>* unreleasedConsumers = nullptr);

 private:
  static absl::Status _validateHandles(
      absl::string_view consumerHandle,
      absl::string_view messageId);

  OpNetSubstrateDataPlaneSession* session_;
  DeliveryBuffer* deliveryBuffer_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::sidecar
