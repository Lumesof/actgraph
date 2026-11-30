#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/opnet_call_deadlock_detector.h"

#include <set>
#include <utility>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {
namespace {

using CallWaitView = state_machine::DeterministicMultiQueue::CallWaitView;
using CallDelivery = CallWaitView::CallDelivery;
using QueueKey = state_machine::DeterministicMultiQueue::QueueKey;
// A pending delivery: its consumer connection and its message id.
using DeliveryRef = std::pair<std::string, std::string>;

// The view and the registrations indexed for the chain walk.
struct CallWaitGraph {
  // Outstanding calls by caller root id: the caller root -> callee root edge.
  std::map<std::string, const CallDelivery*> outstandingByCallerRootId;
  // Every call delivery handed out to a consumer, by that consumer.
  std::map<std::string, std::vector<const CallDelivery*>> pendingByConnectionId;
  // The roots each pending delivery's handler awaits.
  std::map<DeliveryRef, std::set<std::string>> awaitedRootIdsByDelivery;
  std::map<QueueKey, const CallWaitView::CallQueue*> callQueuesByKey;
};

CallWaitGraph buildGraph(
    const CallWaitView& view,
    const std::vector<OpNetCallDeadlockDetector::AwaitRegistration>&
        registrations) {
  CallWaitGraph graph;
  for (const CallWaitView::CallQueue& callQueue : view.callQueues) {
    graph.callQueuesByKey[callQueue.queueKey] = &callQueue;
  }
  for (const CallDelivery& delivery : view.callDeliveries) {
    if (delivery.outstanding) {
      graph.outstandingByCallerRootId[delivery.callerRootId] = &delivery;
    }
    if (delivery.pendingConnectionId.has_value()) {
      graph.pendingByConnectionId[*delivery.pendingConnectionId].push_back(
          &delivery);
    }
  }
  for (const OpNetCallDeadlockDetector::AwaitRegistration& registration :
       registrations) {
    if (registration.awaitingConnectionId.empty() ||
        registration.awaitingMessageId.empty()) {
      continue;
    }
    graph.awaitedRootIdsByDelivery[DeliveryRef{
                                       registration.awaitingConnectionId,
                                       registration.awaitingMessageId}]
        .insert(registration.rootId);
  }
  return graph;
}

// Whether a chain from `delivery` reaches the call whose callee root is
// `targetCalleeRootId`. `visited` stops a cycle that does not pass through
// the target.
bool chainLeadsTo(
    const CallWaitGraph& graph,
    const DeliveryRef& delivery,
    const std::string& targetCalleeRootId,
    std::set<DeliveryRef>* visited) {
  if (!visited->insert(delivery).second) {
    return false;
  }
  const auto awaitedIt = graph.awaitedRootIdsByDelivery.find(delivery);
  if (awaitedIt == graph.awaitedRootIdsByDelivery.end()) {
    // The handler is not registered as awaiting: the chain ends here.
    return false;
  }
  for (const std::string& awaitedRootId : awaitedIt->second) {
    const auto callIt = graph.outstandingByCallerRootId.find(awaitedRootId);
    if (callIt == graph.outstandingByCallerRootId.end()) {
      // Not the caller root of an outstanding call.
      continue;
    }
    const CallDelivery& call = *callIt->second;
    if (call.calleeRootId == targetCalleeRootId) {
      return true;
    }
    if (call.pendingConnectionId.has_value() &&
        chainLeadsTo(
            graph,
            DeliveryRef{*call.pendingConnectionId, call.messageId},
            targetCalleeRootId,
            visited)) {
      return true;
    }
  }
  return false;
}

bool isDeadlocked(const CallWaitGraph& graph, const CallDelivery& readyCall) {
  const auto queueIt = graph.callQueuesByKey.find(readyCall.callQueueKey);
  if (queueIt == graph.callQueuesByKey.end() ||
      queueIt->second->consumers.empty()) {
    // No consumer: the call deadline, not the detector, ends it.
    return false;
  }
  for (const CallWaitView::ServiceConsumer& consumer :
       queueIt->second->consumers) {
    if (consumer.maxConcurrency <= 0) {
      return false;
    }
    const auto pendingIt = graph.pendingByConnectionId.find(consumer.connectionId);
    if (pendingIt == graph.pendingByConnectionId.end() ||
        pendingIt->second.size() <
            static_cast<size_t>(consumer.maxConcurrency)) {
      // A free slot.
      return false;
    }
    for (const CallDelivery* pending : pendingIt->second) {
      std::set<DeliveryRef> visited;
      if (!chainLeadsTo(
              graph,
              DeliveryRef{consumer.connectionId, pending->messageId},
              readyCall.calleeRootId,
              &visited)) {
        return false;
      }
    }
  }
  return true;
}

}  // namespace

std::vector<OpNetCallDeadlockDetector::Victim>
OpNetCallDeadlockDetector::findDeadlockedCalls(
    const CallWaitView& view,
    const std::vector<AwaitRegistration>& registrations) {
  std::vector<Victim> deadlocked;
  if (registrations.empty()) {
    return deadlocked;
  }
  const CallWaitGraph graph = buildGraph(view, registrations);
  for (const CallDelivery& delivery : view.callDeliveries) {
    if (!delivery.outstanding || delivery.pendingConnectionId.has_value()) {
      continue;
    }
    if (isDeadlocked(graph, delivery)) {
      deadlocked.push_back(Victim{
          .jobId = delivery.jobId,
          .calleeNamespaceId = delivery.calleeNamespaceId,
          .calleeRootId = delivery.calleeRootId,
      });
    }
  }
  return deadlocked;
}

std::vector<OpNetCallDeadlockDetector::Victim> OpNetCallDeadlockDetector::observe(
    const CallWaitView& view,
    const std::vector<AwaitRegistration>& registrations,
    const Clock::time_point now,
    const std::chrono::milliseconds gracePeriod) {
  std::map<std::string, Tracked> stillDeadlocked;
  for (Victim& victim : findDeadlockedCalls(view, registrations)) {
    const auto trackedIt = trackedByCalleeRootId_.find(victim.calleeRootId);
    const Clock::time_point firstMet =
        trackedIt == trackedByCalleeRootId_.end() ? now
                                                  : trackedIt->second.firstMet;
    std::string calleeRootId = victim.calleeRootId;
    stillDeadlocked.emplace(
        std::move(calleeRootId),
        Tracked{.victim = std::move(victim), .firstMet = firstMet});
  }
  trackedByCalleeRootId_ = std::move(stillDeadlocked);
  std::vector<Victim> due;
  for (auto it = trackedByCalleeRootId_.begin();
       it != trackedByCalleeRootId_.end();) {
    if (now - it->second.firstMet >= gracePeriod) {
      due.push_back(std::move(it->second.victim));
      it = trackedByCalleeRootId_.erase(it);
    } else {
      ++it;
    }
  }
  return due;
}

void OpNetCallDeadlockDetector::reset() {
  trackedByCalleeRootId_.clear();
}

size_t OpNetCallDeadlockDetector::trackedCallCount() const {
  return trackedByCalleeRootId_.size();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
