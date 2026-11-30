#pragma once

#include <cstdint>
#include <chrono>
#include <condition_variable>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_set>
#include <vector>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include "absl/strings/string_view.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/message.h>

#include "lumecode/base/cc/braft_utils/codec_interfaces.h"
#include "lumecode/base/cc/braft_utils/replicated_command_executor.h"
#include "lumecode/base/cc/braft_utils/state_machine_interface.h"

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

class FakeReplicatedExecutor final
    : public lumesof::braft_utils::IReplicatedCommandExecutor,
      public lumesof::braft_utils::IReplicatedCommandExecutorReadiness,
      public lumesof::braft_utils::IReplicatedCommandExecutorAppliedIndex,
      public lumesof::braft_utils::IReplicatedCommandExecutorLeadership {
 public:
  absl::Status start() override {
    started_ = true;
    return absl::OkStatus();
  }

  absl::Status stop() override {
    started_ = false;
    return absl::OkStatus();
  }

  bool isLeader() const override {
    return started_ && leader_;
  }

  absl::StatusOr<std::string> currentLeaderAddress() const override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (leaderAddress_.empty()) {
      return absl::NotFoundError("leader not known");
    }
    return leaderAddress_;
  }

  absl::Status replicate(const absl::string_view commandBytes) override {
    absl::StatusOr<lumesof::braft_utils::ReplicationResult> result =
        replicateWithResult(commandBytes);
    if (!result.ok()) {
      return result.status();
    }
    return absl::OkStatus();
  }

  absl::StatusOr<lumesof::braft_utils::ReplicationResult> replicateWithResult(
      const absl::string_view commandBytes) override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    if (!leader_) {
      return absl::UnavailableError("not leader");
    }
    // A leader that cannot commit (a partitioned one) appends nothing.
    if (!replicateStatus_.ok()) {
      return replicateStatus_;
    }
    {
      std::unique_lock<std::mutex> lock(replicateHoldMutex_);
      if (replicateHoldArmed_) {
        replicateHoldArmed_ = false;
        replicateHeld_ = true;
        replicateHoldChanged_.notify_all();
        replicateHoldChanged_.wait(lock, [this] { return !replicateHeld_; });
      }
    }
    if (failingReplicateCount_ > 0) {
      --failingReplicateCount_;
      return failingReplicateStatus_;
    }
    replicatedCommands_.push_back(std::string(commandBytes));

    if (commitCommandCodec_ == nullptr || commitStateMachine_ == nullptr) {
      return lumesof::braft_utils::ReplicationResult{};
    }

    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> decodedCommand =
        commitCommandCodec_->decodeCommand(commandBytes);
    if (!decodedCommand.ok()) {
      return decodedCommand.status();
    }

    // The entry's log index, as braft would pass it.
    ++nextLogIndex_;
    absl::StatusOr<std::unique_ptr<google::protobuf::Message>> applyResult =
        commitStateMachine_->apply(*decodedCommand->get(), nextLogIndex_);
    if (!applyResult.ok()) {
      return applyResult.status();
    }

    absl::StatusOr<std::string> serializedApplyResult =
        _serializeDeterministic(*applyResult->get());
    if (!serializedApplyResult.ok()) {
      return serializedApplyResult.status();
    }

    return lumesof::braft_utils::ReplicationResult{
        .applyResultBytes = *serializedApplyResult,
        .logIndex = nextLogIndex_,
        .logTerm = logTerm_,
    };
  }

  absl::Status readFence() override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return readFenceStatus_;
  }

  bool isReady() const override {
    return readinessStatus().ok();
  }

  absl::Status readinessStatus() const override {
    if (!started_) {
      return absl::FailedPreconditionError("executor not started");
    }
    return readinessStatus_;
  }

  lumesof::braft_utils::AppliedIndexInfo appliedIndexInfo() const override {
    lumesof::braft_utils::AppliedIndexInfo info;
    info.status = absl::OkStatus();
    info.lastAppliedIndex = nextLogIndex_;
    info.lastAppliedTerm = 1;
    info.hasAppliedTerm = true;
    return info;
  }

  lumesof::braft_utils::LeadershipStateSnapshot leadershipStateSnapshot()
      const override {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    return leadershipState_;
  }

  int64_t currentRaftTerm() const override {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    return raftTerm_;
  }

  void addLeadershipObserver(
      lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
          observer) override {
    if (observer == nullptr) {
      return;
    }
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leadershipObservers_.insert(observer);
  }

  void removeLeadershipObserver(
      lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*
          observer) override {
    if (observer == nullptr) {
      return;
    }
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leadershipObservers_.erase(observer);
  }

  void setLeader(const bool leader) {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    if (leader_ == leader) {
      return;
    }
    leader_ = leader;
    if (leader_) {
      leadershipState_.isLeader = true;
      ++leadershipState_.leaderEpoch;
      ++raftTerm_;
      leadershipState_.term = raftTerm_;
      for (auto* observer : leadershipObservers_) {
        if (observer != nullptr) {
          observer->onLeaderStart(leadershipState_);
        }
      }
      return;
    }
    leadershipState_.isLeader = false;
    for (auto* observer : leadershipObservers_) {
      if (observer != nullptr) {
        observer->onLeaderStop(
            leadershipState_, absl::UnavailableError("leader stepped down"));
      }
    }
  }

  // Elected in a new term but not yet started, as braft is between
  // `is_leader()` turning true and `on_leader_start`: isLeader() is true while
  // the leadership state still says follower. completeLeaderStart() then
  // delivers the start for the new term.
  void becomeLeaderBeforeLeaderStart() {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leader_ = true;
    ++raftTerm_;
    leadershipState_.isLeader = false;
  }

  // Re-elected in a new term before the FSM caller has delivered the old
  // term's leader stop: the leadership state still says leader, at the old
  // term, while braft's term has moved on.
  void reelectBeforeLeaderStart() {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leader_ = true;
    ++raftTerm_;
  }

  // Stepped down before the FSM caller has delivered the leader stop:
  // isLeader() is false while the leadership state still says leader and no
  // observer has heard of it. setLeader then behaves as from a follower.
  void loseLeadershipBeforeLeaderStop() {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leader_ = false;
  }
  void completeLeaderStart() {
    std::lock_guard<std::mutex> lock(leadershipMutex_);
    leadershipState_.isLeader = true;
    ++leadershipState_.leaderEpoch;
    leadershipState_.term = raftTerm_;
    for (auto* observer : leadershipObservers_) {
      if (observer != nullptr) {
        observer->onLeaderStart(leadershipState_);
      }
    }
  }

  // The term later replicated entries report (default 1).
  void setLogTerm(const int64_t logTerm) {
    logTerm_ = logTerm;
  }

  void setLeaderAddress(const std::string& leaderAddress) {
    leaderAddress_ = leaderAddress;
  }

  void setReadFenceStatus(const absl::Status& readFenceStatus) {
    readFenceStatus_ = readFenceStatus;
  }

  // Non-OK: every replicate fails with it and commits nothing, while the node
  // still reports the leader role and passes readFence, as a leader cut off
  // from its quorum does.
  void setReplicateStatus(const absl::Status& replicateStatus) {
    replicateStatus_ = replicateStatus;
  }

  // The next `count` replicates fail with `status` and commit nothing; the
  // ones after them succeed again.
  void failNextReplicates(const int count, const absl::Status& status) {
    failingReplicateCount_ = count;
    failingReplicateStatus_ = status;
  }

  // Parks the next replicate, before it appends, until
  // releaseHeldReplicate(): an entry in flight that has not committed yet.
  void holdNextReplicate() {
    std::lock_guard<std::mutex> lock(replicateHoldMutex_);
    replicateHoldArmed_ = true;
  }

  // True once a replicate is parked; false if none is within `timeout`.
  bool waitForHeldReplicate(const std::chrono::milliseconds timeout) {
    std::unique_lock<std::mutex> lock(replicateHoldMutex_);
    return replicateHoldChanged_.wait_for(
        lock, timeout, [this] { return replicateHeld_; });
  }

  void releaseHeldReplicate() {
    std::lock_guard<std::mutex> lock(replicateHoldMutex_);
    replicateHeld_ = false;
    replicateHoldChanged_.notify_all();
  }

  void setReadinessStatus(const absl::Status& readinessStatus) {
    readinessStatus_ = readinessStatus;
  }

  void bindCommitApplyPath(
      const lumesof::braft_utils::ICommandCodec* commandCodec,
      lumesof::braft_utils::IDeterministicStateMachine* stateMachine) {
    commitCommandCodec_ = commandCodec;
    commitStateMachine_ = stateMachine;
  }

  const std::vector<std::string>& replicatedCommands() const {
    return replicatedCommands_;
  }

 private:
  static absl::StatusOr<std::string> _serializeDeterministic(
      const google::protobuf::Message& message) {
    const size_t size = message.ByteSizeLong();
    std::string bytes(size, '\0');
    google::protobuf::io::ArrayOutputStream outputStream(bytes.data(), size);
    google::protobuf::io::CodedOutputStream codedStream(&outputStream);
    codedStream.SetSerializationDeterministic(true);
    if (!message.SerializeToCodedStream(&codedStream)) {
      return absl::InternalError("failed to serialize deterministic apply result");
    }
    if (codedStream.HadError()) {
      return absl::InternalError("coded stream reported apply-result error");
    }
    return bytes;
  }

  bool started_ = false;
  bool leader_ = true;
  std::string leaderAddress_ = "127.0.0.1:7000";
  absl::Status readFenceStatus_ = absl::OkStatus();
  absl::Status replicateStatus_ = absl::OkStatus();
  absl::Status readinessStatus_ = absl::OkStatus();
  int failingReplicateCount_ = 0;
  absl::Status failingReplicateStatus_ = absl::OkStatus();
  mutable std::mutex leadershipMutex_;
  // braft's current term; the leadership state's term is the term of the
  // last leader start.
  int64_t raftTerm_ = 1;
  lumesof::braft_utils::LeadershipStateSnapshot leadershipState_{
      .isLeader = true,
      .term = 1,
      .leaderEpoch = 1,
  };
  std::unordered_set<
      lumesof::braft_utils::IReplicatedCommandExecutorLeadershipObserver*>
      leadershipObservers_;

  std::vector<std::string> replicatedCommands_;

  const lumesof::braft_utils::ICommandCodec* commitCommandCodec_ = nullptr;
  lumesof::braft_utils::IDeterministicStateMachine* commitStateMachine_ = nullptr;

  int64_t nextLogIndex_ = 0;
  int64_t logTerm_ = 1;
  std::mutex replicateHoldMutex_;
  std::condition_variable replicateHoldChanged_;
  bool replicateHoldArmed_ = false;
  bool replicateHeld_ = false;
};

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
