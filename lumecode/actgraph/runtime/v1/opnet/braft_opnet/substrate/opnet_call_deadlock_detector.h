#pragma once

#include <chrono>
#include <map>
#include <string>
#include <vector>

#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/deterministic_multi_queue.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

/**
 * The deadlock condition of substrate design §15.2 and dataflow model §7.5,
 * with its grace period. Holds no replicated state: only the time each ready
 * call was first seen deadlocked, which a new leader starts without.
 *
 * A ready call delivery d on SERVICE port P is deadlocked when P has at least
 * one consumer and every slot (`maxConcurrency`) of every consumer of P is
 * held by a pending delivery whose chain of outstanding calls leads back to
 * d. A chain follows a pending delivery to each root its handler is
 * registered as awaiting, a caller root to its callee root, and a callee
 * root whose call delivery is pending to the roots that delivery's handler
 * awaits; it reaches d at d's callee root. A delivery whose handler is not
 * registered as awaiting ends its chain, so every handler on a chain that
 * reaches d is awaiting.
 *
 * Thread safety: not thread-safe; the node service serializes calls.
 */
class OpNetCallDeadlockDetector final {
 public:
  using Clock = std::chrono::steady_clock;

  /**
   * One open await_future long poll: the root it waits on and the pending
   * delivery whose handler awaits, empty when the await names none.
   */
  struct AwaitRegistration {
    std::string rootId;
    std::string awaitingConnectionId;
    std::string awaitingMessageId;
  };

  /** A starved call to abort: its callee (SERVICE) root. */
  struct Victim {
    std::string jobId;
    std::string calleeNamespaceId;
    std::string calleeRootId;

    bool operator==(const Victim& other) const = default;
  };

  /**
   * One detector tick at `now`. Returns the ready calls that have met the
   * condition at every tick since one at least `gracePeriod` ago, and
   * forgets them, so a call still deadlocked after a stale abort waits a
   * full grace period again. A call that does not meet the condition at
   * this tick is forgotten.
   */
  std::vector<Victim> observe(
      const state_machine::DeterministicMultiQueue::CallWaitView& view,
      const std::vector<AwaitRegistration>& registrations,
      Clock::time_point now,
      std::chrono::milliseconds gracePeriod);

  /** Forgets every call: leadership changed or the detector stopped. */
  void reset();

  /** The number of ready calls currently timed as deadlocked. */
  size_t trackedCallCount() const;

  /**
   * The ready calls that meet the condition in `view` now, without the
   * grace period, by callee root id.
   */
  static std::vector<Victim> findDeadlockedCalls(
      const state_machine::DeterministicMultiQueue::CallWaitView& view,
      const std::vector<AwaitRegistration>& registrations);

 private:
  struct Tracked {
    Victim victim;
    Clock::time_point firstMet;
  };
  // By callee root id.
  std::map<std::string, Tracked> trackedByCalleeRootId_;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
