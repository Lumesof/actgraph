#include "lumecode/base/cc/braft_utils/deterministic_state_machine_adapter.h"

#include <algorithm>
#include <cerrno>
#include <cstdint>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <thread>
#include <vector>

#include "absl/status/status.h"
#include "absl/strings/str_format.h"
#include "absl/strings/string_view.h"
#include "absl/time/clock.h"
#include "absl/time/time.h"
#include <brpc/closure_guard.h>
#include <braft/raft.pb.h>
#include <braft/storage.h>
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>

#include "lumecode/base/cc/braft_utils/observability.h"
#include "lumecode/base/cc/braft_utils/posix_file_syncer.h"
#include "lumecode/base/cc/braft_utils/snapshot_envelope.h"

namespace lumesof::braft_utils {
namespace {

// The type an entry's apply latency is recorded under when it fails to
// decode, so it has no command type name.
constexpr absl::string_view kUndecodableCommandType = "undecodable";

}  // namespace

DeterministicStateMachineAdapter::DeterministicStateMachineAdapter(
    IDeterministicStateMachine* stateMachine,
    const ICommandCodec* commandCodec,
    const ISnapshotCodec* snapshotCodec,
    DeterministicStateMachineAdapterOptions options,
    FileSyncer* fileSyncer,
    ApplyLatencyByType* applyLatencyByType)
    : stateMachine_(stateMachine),
      commandCodec_(commandCodec),
      snapshotCodec_(snapshotCodec),
      options_(options),
      fileSyncer_(
          fileSyncer != nullptr ? fileSyncer : PosixFileSyncer::instance()),
      applyLatencyByType_(
          applyLatencyByType != nullptr ? applyLatencyByType
                                        : &ApplyLatencyByType::instance()),
      determinismStatus_(absl::OkStatus()) {}

DeterministicStateMachineAdapter::~DeterministicStateMachineAdapter() {
  std::lock_guard<std::mutex> writeLock(snapshotWriteMutex_);
  if (snapshotWriteThread_.joinable()) {
    snapshotWriteThread_.join();
  }
}

void DeterministicStateMachineAdapter::on_apply(braft::Iterator& iter) {
  auto& observability = BraftUtilsObservability::instance();
  for (; iter.valid(); iter.next()) {
    if (options_.testonlyApplyDelay > absl::ZeroDuration()) {
      absl::SleepFor(options_.testonlyApplyDelay);
    }
    const absl::Time startTime = absl::Now();
    const auto applyStart = std::chrono::steady_clock::now();
    brpc::ClosureGuard doneGuard(iter.done());
    // Read before any set_error_and_rollback, which releases the entry that
    // iter.term() reads.
    const int64_t logIndex = iter.index();
    const int64_t logTerm = iter.term();

    if (stateMachine_ == nullptr || commandCodec_ == nullptr ||
        snapshotCodec_ == nullptr) {
      const absl::Status status = absl::FailedPreconditionError(
          "state machine adapter dependencies are not configured");
      observability.recordApplyFailureLog();
      LOG(ERROR) << "[braft_utils][event=apply_failure] index=" << iter.index()
                 << " term=" << iter.term() << " status=" << status;
      observability.recordApplyLatency(absl::Now() - startTime, false);
      const butil::Status fatal = _toButilStatus(status);
      // braft runs this entry's closure, once, with its own error status
      // (which carries `fatal`'s message) after on_apply returns.
      doneGuard.release();
      iter.set_error_and_rollback(1, &fatal);
      _triggerDeterminismBreach(status, logIndex, logTerm);
      return;
    }

    const std::string commandBytes = iter.data().to_string();
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
        decodedCommand = commandCodec_->decodeCommand(commandBytes);
    if (!decodedCommand.ok()) {
      const absl::Status status = absl::Status(
          decodedCommand.status().code(),
          absl::StrFormat(
              "decodeCommand failed at index=%d term=%d: %s",
              iter.index(),
              iter.term(),
              decodedCommand.status().message()));
      observability.recordDecodeFailure();
      observability.recordDecodeFailureLog();
      LOG(ERROR) << "[braft_utils][event=decode_failure] index=" << iter.index()
                 << " term=" << iter.term() << " status=" << status;
      const absl::Duration latency = absl::Now() - startTime;
      applyLatencyByType_->record(kUndecodableCommandType, latency);
      observability.recordApplyLatency(latency, false);
      const butil::Status fatal = _toButilStatus(status);
      // braft runs this entry's closure, once, with its own error status
      // (which carries `fatal`'s message) after on_apply returns.
      doneGuard.release();
      iter.set_error_and_rollback(1, &fatal);
      _triggerDeterminismBreach(status, logIndex, logTerm);
      return;
    }
    const std::string commandType =
        commandCodec_->commandTypeName(*decodedCommand->get());

    // Released after _setLastApplied, before the closure runs: a read in
    // readAtLastApplied sees this entry's state and its index together.
    std::unique_lock<std::mutex> applyStepLock(applyStepMutex_);
    const absl::StatusOr<std::unique_ptr<google::protobuf::Message>>
        applyResult =
            stateMachine_->apply(*decodedCommand->get(), iter.index());
    if (!applyResult.ok()) {
      const absl::Status status = absl::Status(
          applyResult.status().code(),
          absl::StrFormat(
              "apply failed at index=%d term=%d: %s",
              iter.index(),
              iter.term(),
              applyResult.status().message()));
      observability.recordApplyFailureLog();
      LOG(ERROR) << "[braft_utils][event=apply_failure] index=" << iter.index()
                 << " term=" << iter.term() << " status=" << status;
      const absl::Duration latency = absl::Now() - startTime;
      applyLatencyByType_->record(commandType, latency);
      observability.recordApplyLatency(latency, false);
      const butil::Status fatal = _toButilStatus(status);
      // braft runs this entry's closure, once, with its own error status
      // (which carries `fatal`'s message) after on_apply returns.
      doneGuard.release();
      iter.set_error_and_rollback(1, &fatal);
      _triggerDeterminismBreach(status, logIndex, logTerm);
      return;
    }

    std::string applyResultBytes;
    const absl::Status serializeStatus =
        _serializeDeterministic(*applyResult->get(), &applyResultBytes);
    if (!serializeStatus.ok()) {
      const absl::Status status = absl::Status(
          serializeStatus.code(),
          absl::StrFormat(
              "apply result serialization failed at index=%d term=%d: %s",
              iter.index(),
              iter.term(),
              serializeStatus.message()));
      observability.recordApplyFailureLog();
      LOG(ERROR) << "[braft_utils][event=apply_failure] index=" << iter.index()
                 << " term=" << iter.term() << " status=" << status;
      const absl::Duration latency = absl::Now() - startTime;
      applyLatencyByType_->record(commandType, latency);
      observability.recordApplyLatency(latency, false);
      const butil::Status fatal = _toButilStatus(status);
      // braft runs this entry's closure, once, with its own error status
      // (which carries `fatal`'s message) after on_apply returns.
      doneGuard.release();
      iter.set_error_and_rollback(1, &fatal);
      _triggerDeterminismBreach(status, logIndex, logTerm);
      return;
    }

    if (iter.done() != nullptr) {
      if (auto* resultSink = dynamic_cast<IApplyResultSink*>(iter.done());
          resultSink != nullptr) {
        resultSink->setApplyResult(ApplyResultPayload{
            .resultBytes = std::move(applyResultBytes),
            .logIndex = iter.index(),
            .logTerm = iter.term(),
            .applyStart = applyStart,
            .applyDuration = std::chrono::steady_clock::now() - applyStart,
        });
      }
    }

    _setLastApplied(iter.index(), iter.term());
    applyStepLock.unlock();
    const absl::Duration latency = absl::Now() - startTime;
    applyLatencyByType_->record(commandType, latency);
    observability.recordApplyLatency(latency, true);
  }
}

void DeterministicStateMachineAdapter::on_snapshot_save(
    braft::SnapshotWriter* writer,
    braft::Closure* done) {
  auto& observability = BraftUtilsObservability::instance();
  const absl::Time startTime = absl::Now();
  if (done == nullptr) {
    return;
  }
  brpc::ClosureGuard doneGuard(done);

  if (writer == nullptr) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_save_failure] reason=null_writer";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EINVAL, "snapshot writer must not be null");
    return;
  }
  if (stateMachine_ == nullptr || snapshotCodec_ == nullptr) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] reason=missing_dependencies";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(
        EINVAL, "state machine adapter snapshot dependencies are not configured");
    return;
  }

  std::lock_guard<std::mutex> lock(mutex_);
  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      stateMachine_->buildSnapshot();
  if (!snapshot.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_save_failure] step=build_snapshot"
               << " status=" << snapshot.status();
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    _setSnapshotBuildFailure(done, snapshot.status());
    return;
  }

  const absl::StatusOr<std::string> encodedSnapshot =
      snapshotCodec_->encodeSnapshot(*snapshot->get());
  if (!encodedSnapshot.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_save_failure] step=encode_snapshot"
               << " status=" << encodedSnapshot.status();
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    _setSnapshotBuildFailure(done, encodedSnapshot.status());
    return;
  }

  const absl::StatusOr<SnapshotEnvelope> envelope = buildSnapshotEnvelope(
      *encodedSnapshot, lastAppliedIndex_, lastAppliedTerm_);
  if (!envelope.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=build_envelope"
        << " status=" << envelope.status();
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    _setSnapshotBuildFailure(done, envelope.status());
    return;
  }
  absl::StatusOr<std::string> envelopeBytes =
      encodeSnapshotEnvelope(*envelope);
  if (!envelopeBytes.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=encode_envelope"
        << " status=" << envelopeBytes.status();
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    _setSnapshotBuildFailure(done, envelopeBytes.status());
    return;
  }

  // Everything the file needs is captured: entries applied from here on do
  // not change it. Writing and fsyncing take long enough to stall every apply
  // if done here, so they run on a background thread, which also runs `done`.
  // braft keeps `writer` valid until `done` has run.
  const int64_t logIndex = lastAppliedIndex_;
  const int64_t logTerm = lastAppliedTerm_;
  doneGuard.release();
  std::lock_guard<std::mutex> writeLock(snapshotWriteMutex_);
  if (snapshotWriteThread_.joinable()) {
    snapshotWriteThread_.join();
  }
  snapshotWriteThread_ = std::thread(
      [this,
       writer,
       done,
       bytes = std::move(*envelopeBytes),
       logIndex,
       logTerm,
       startTime]() mutable {
        _writeSnapshot(
            writer, done, std::move(bytes), logIndex, logTerm, startTime);
      });
}

void DeterministicStateMachineAdapter::_writeSnapshot(
    braft::SnapshotWriter* writer,
    braft::Closure* done,
    std::string envelopeBytes,
    const int64_t logIndex,
    const int64_t logTerm,
    const absl::Time startTime) {
  auto& observability = BraftUtilsObservability::instance();
  brpc::ClosureGuard doneGuard(done);
  const std::string snapshotPath =
      absl::StrFormat("%s/%s", writer->get_path(), kSnapshotFileName);
  std::ofstream file(snapshotPath, std::ios::binary | std::ios::trunc);
  if (!file.is_open()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=open_snapshot_file";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EIO, "failed to open snapshot file for writing");
    return;
  }
  file.write(
      envelopeBytes.data(),
      static_cast<std::streamsize>(envelopeBytes.size()));
  file.flush();
  if (!file.good()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=write_snapshot_file";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EIO, "failed to write snapshot bytes");
    return;
  }
  file.close();
  if (file.fail()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=close_snapshot_file";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EIO, "failed to close snapshot file");
    return;
  }

  // The data file and the writer's directory entry must be on stable storage
  // before braft is told the snapshot succeeded: `done` runs only after both
  // fsyncs. braft's renames after `done` (the metadata file, temp to
  // snapshot_<index>) are made durable by BraftNode::syncSnapshotStorage().
  const absl::Status fileSyncStatus = fileSyncer_->syncFile(snapshotPath);
  if (!fileSyncStatus.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=fsync_snapshot_file"
        << " status=" << fileSyncStatus;
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    const std::string message(fileSyncStatus.message());
    done->status().set_error(
        EIO, "failed to fsync snapshot file: %s", message.c_str());
    return;
  }
  const std::string snapshotDirectory = writer->get_path();
  const absl::Status directorySyncStatus =
      fileSyncer_->syncDirectory(snapshotDirectory);
  if (!directorySyncStatus.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_save_failure] step=fsync_snapshot_dir"
        << " status=" << directorySyncStatus;
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    const std::string message(directorySyncStatus.message());
    done->status().set_error(
        EIO, "failed to fsync snapshot directory: %s", message.c_str());
    return;
  }

  braft::SnapshotMeta snapshotMeta;
  snapshotMeta.set_last_included_index(logIndex);
  snapshotMeta.set_last_included_term(logTerm);
  if (writer->save_meta(snapshotMeta) != 0) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_save_failure] step=save_meta";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EIO, "failed to write snapshot metadata");
    return;
  }
  if (writer->add_file(kSnapshotFileName) != 0) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_save_failure] step=add_file";
    observability.recordSnapshotSaveLatency(absl::Now() - startTime, false);
    done->status().set_error(EIO, "failed to add snapshot file");
    return;
  }
  observability.recordSnapshotEventLog();
  LOG(INFO) << "[braft_utils][event=snapshot_save_success] index="
            << logIndex << " term=" << logTerm;
  observability.recordSnapshotSaveLatency(absl::Now() - startTime, true);
}

int DeterministicStateMachineAdapter::on_snapshot_load(
    braft::SnapshotReader* reader) {
  auto& observability = BraftUtilsObservability::instance();
  const absl::Time startTime = absl::Now();
  if (reader == nullptr) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] reason=null_reader";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot reader must not be null"),
        -1,
        -1);
    return -1;
  }
  if (stateMachine_ == nullptr || snapshotCodec_ == nullptr) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_load_failure] reason=missing_dependencies";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError(
            "state machine adapter snapshot dependencies are not configured"),
        -1,
        -1);
    return -1;
  }

  std::vector<std::string> files;
  reader->list_files(&files);
  bool hasSnapshotFile = false;
  for (const std::string& fileName : files) {
    if (fileName == kSnapshotFileName) {
      hasSnapshotFile = true;
      break;
    }
  }
  if (!hasSnapshotFile) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_load_failure] reason=missing_snapshot_file";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot file missing"),
        -1,
        -1);
    return -1;
  }

  const std::string snapshotPath =
      absl::StrFormat("%s/%s", reader->get_path(), kSnapshotFileName);
  std::ifstream file(snapshotPath, std::ios::binary);
  if (!file.is_open()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_load_failure] step=open_snapshot_file";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("failed to open snapshot file"),
        -1,
        -1);
    return -1;
  }
  const std::string bytes(
      (std::istreambuf_iterator<char>(file)),
      std::istreambuf_iterator<char>());
  if (!file.good() && !file.eof()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR)
        << "[braft_utils][event=snapshot_load_failure] step=read_snapshot_file";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("failed to read snapshot file"),
        -1,
        -1);
    return -1;
  }

  const absl::StatusOr<SnapshotEnvelope> envelope =
      decodeSnapshotEnvelope(bytes);
  if (!envelope.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=decode_envelope status="
               << envelope.status();
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(envelope.status(), -1, -1);
    return -1;
  }
  if (envelope->snapshotVersion != kSnapshotEnvelopeVersion) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=version_check version="
               << envelope->snapshotVersion << " expected "
               << kSnapshotEnvelopeVersion;
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot version mismatch"),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }
  const absl::StatusOr<std::string> expectedChecksum =
      computeSha256DigestHex(envelope->payloadBytes);
  if (!expectedChecksum.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=checksum_compute status="
               << expectedChecksum.status();
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(expectedChecksum.status(), -1, -1);
    return -1;
  }
  if (*expectedChecksum != envelope->checksum) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=checksum_mismatch";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot checksum mismatch"),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }

  braft::SnapshotMeta snapshotMeta;
  if (reader->load_meta(&snapshotMeta) != 0) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=load_meta";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot metadata load failed"),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }
  if (snapshotMeta.last_included_index() != envelope->lastAppliedIndex ||
      snapshotMeta.last_included_term() != envelope->lastAppliedTerm) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=meta_mismatch meta(index="
               << snapshotMeta.last_included_index() << ", term="
               << snapshotMeta.last_included_term() << ") envelope(index="
               << envelope->lastAppliedIndex << ", term="
               << envelope->lastAppliedTerm << ")";
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::FailedPreconditionError("snapshot metadata mismatch"),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }

  const absl::StatusOr<std::unique_ptr<google::protobuf::Message>> snapshot =
      snapshotCodec_->decodeSnapshot(envelope->payloadBytes);
  if (!snapshot.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=decode_payload status="
               << snapshot.status();
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::Status(
            snapshot.status().code(),
            absl::StrFormat(
                "decodeSnapshot failed: %s",
                snapshot.status().message())),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }

  std::lock_guard<std::mutex> applyStepLock(applyStepMutex_);
  std::lock_guard<std::mutex> lock(mutex_);
  const absl::Status restoreStatus =
      stateMachine_->restoreSnapshot(*snapshot->get());
  if (!restoreStatus.ok()) {
    observability.recordSnapshotEventLog();
    LOG(ERROR) << "[braft_utils][event=snapshot_load_failure] step=restore status="
               << restoreStatus;
    observability.recordSnapshotLoadLatency(absl::Now() - startTime, false);
    _triggerDeterminismBreach(
        absl::Status(
            restoreStatus.code(),
            absl::StrFormat(
                "restoreSnapshot failed: %s",
                restoreStatus.message())),
        envelope->lastAppliedIndex,
        envelope->lastAppliedTerm);
    return -1;
  }
  lastAppliedIndex_ = envelope->lastAppliedIndex;
  lastAppliedTerm_ = envelope->lastAppliedTerm;
  observability.setLastApplied(lastAppliedIndex_, lastAppliedTerm_);
  observability.recordSnapshotEventLog();
  LOG(INFO) << "[braft_utils][event=snapshot_load_success] index="
            << lastAppliedIndex_ << " term=" << lastAppliedTerm_;
  observability.recordSnapshotLoadLatency(absl::Now() - startTime, true);
  return 0;
}

int64_t DeterministicStateMachineAdapter::lastAppliedIndex() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return lastAppliedIndex_;
}

AppliedIndexInfo DeterministicStateMachineAdapter::readAtLastApplied(
    const absl::FunctionRef<void()> read) const {
  std::lock_guard<std::mutex> applyStepLock(applyStepMutex_);
  read();
  std::lock_guard<std::mutex> lock(mutex_);
  AppliedIndexInfo info;
  info.lastAppliedIndex = lastAppliedIndex_;
  info.lastAppliedTerm = lastAppliedTerm_;
  info.hasAppliedTerm = true;
  return info;
}

int64_t DeterministicStateMachineAdapter::lastAppliedTerm() const {
  std::lock_guard<std::mutex> lock(mutex_);
  return lastAppliedTerm_;
}

void DeterministicStateMachineAdapter::addLeadershipEventObserver(
    ILeadershipEventObserver* observer) {
  if (observer == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(leadershipObserversMutex_);
  if (std::find(
          leadershipObservers_.begin(),
          leadershipObservers_.end(),
          observer) != leadershipObservers_.end()) {
    return;
  }
  leadershipObservers_.push_back(observer);
}

void DeterministicStateMachineAdapter::removeLeadershipEventObserver(
    ILeadershipEventObserver* observer) {
  if (observer == nullptr) {
    return;
  }
  std::lock_guard<std::mutex> lock(leadershipObserversMutex_);
  leadershipObservers_.erase(
      std::remove(
          leadershipObservers_.begin(),
          leadershipObservers_.end(),
          observer),
      leadershipObservers_.end());
}

bool DeterministicStateMachineAdapter::hasDeterminismBreach() const {
  return determinismBreach_.load();
}

absl::Status DeterministicStateMachineAdapter::determinismBreachStatus() const {
  std::lock_guard<std::mutex> lock(determinismMutex_);
  return determinismStatus_;
}

void DeterministicStateMachineAdapter::on_leader_start(const int64_t term) {
  BraftUtilsObservability::instance().setRoleGauge(true);
  BraftUtilsObservability::instance().setRoleState(
      BraftUtilsObservabilitySnapshot::RoleState::kLeader);
  BraftUtilsObservability::instance().recordLeadershipEventLog();
  LOG(INFO) << "[braft_utils][event=leader_start] term=" << term;
  std::lock_guard<std::mutex> lock(leadershipObserversMutex_);
  for (ILeadershipEventObserver* observer : leadershipObservers_) {
    if (observer != nullptr) {
      observer->onLeaderStart(term);
    }
  }
}

void DeterministicStateMachineAdapter::on_leader_stop(
    const butil::Status& status) {
  BraftUtilsObservability::instance().setRoleGauge(false);
  BraftUtilsObservability::instance().setRoleState(
      BraftUtilsObservabilitySnapshot::RoleState::kFollower);
  BraftUtilsObservability::instance().recordLeadershipEventLog();
  LOG(INFO) << "[braft_utils][event=leader_stop] status=" << status;
  const absl::Status leadershipStatus = status.ok()
      ? absl::OkStatus()
      : absl::UnknownError(status.error_cstr());
  std::lock_guard<std::mutex> lock(leadershipObserversMutex_);
  for (ILeadershipEventObserver* observer : leadershipObservers_) {
    if (observer != nullptr) {
      observer->onLeaderStop(leadershipStatus);
    }
  }
}

butil::Status DeterministicStateMachineAdapter::_toButilStatus(
    const absl::Status& status) {
  butil::Status butilStatus;
  if (status.ok()) {
    return butilStatus;
  }
  const std::string message(status.message());
  butilStatus.set_error(
      _statusCodeToErrno(status.code()), "%s", message.c_str());
  return butilStatus;
}

void DeterministicStateMachineAdapter::_setSnapshotBuildFailure(
    braft::Closure* done,
    const absl::Status& status) {
  // Always EIO, never _statusCodeToErrno: its EPERM and EAGAIN are the codes
  // braft itself uses to refuse a snapshot (stopped, busy), and BraftNode maps
  // those to kUnavailable, which a checkpoint answers as a retryable
  // SNAPSHOT_BUSY. A state machine that cannot build or encode its snapshot
  // has failed, whatever code it returned.
  done->status().set_error(EIO, "%s", status.ToString().c_str());
}

absl::Status DeterministicStateMachineAdapter::_serializeDeterministic(
    const google::protobuf::Message& message,
    std::string* outBytes) {
  if (outBytes == nullptr) {
    return absl::InvalidArgumentError("outBytes must not be null");
  }

  const size_t size = message.ByteSizeLong();
  outBytes->assign(size, '\0');
  google::protobuf::io::ArrayOutputStream outputStream(outBytes->data(), size);
  google::protobuf::io::CodedOutputStream codedOutput(&outputStream);
  codedOutput.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&codedOutput)) {
    return absl::InternalError("failed to serialize message deterministically");
  }
  if (codedOutput.HadError()) {
    return absl::InternalError("coded output stream reported an error");
  }
  return absl::OkStatus();
}

int DeterministicStateMachineAdapter::_statusCodeToErrno(
    const absl::StatusCode code) {
  switch (code) {
    case absl::StatusCode::kInvalidArgument:
      return EINVAL;
    case absl::StatusCode::kFailedPrecondition:
      return EPERM;
    case absl::StatusCode::kUnavailable:
      return EAGAIN;
    case absl::StatusCode::kDeadlineExceeded:
      return ETIMEDOUT;
    default:
      return EIO;
  }
}

void DeterministicStateMachineAdapter::_setLastApplied(
    const int64_t logIndex,
    const int64_t logTerm) {
  std::lock_guard<std::mutex> lock(mutex_);
  lastAppliedIndex_ = logIndex;
  lastAppliedTerm_ = logTerm;
  BraftUtilsObservability::instance().setLastApplied(logIndex, logTerm);
}

void DeterministicStateMachineAdapter::_triggerDeterminismBreach(
    const absl::Status& status,
    const int64_t logIndex,
    const int64_t logTerm) {
  bool expected = false;
  if (!determinismBreach_.compare_exchange_strong(expected, true)) {
    return;
  }

  const std::string message = absl::StrFormat(
      "determinism breach at index=%d term=%d: %s",
      logIndex,
      logTerm,
      status.ToString());
  const absl::Status fatalStatus = absl::FailedPreconditionError(message);

  {
    std::lock_guard<std::mutex> lock(determinismMutex_);
    determinismStatus_ = fatalStatus;
  }

  const absl::Duration delay = options_.fatalCrashDelay;
  const int64_t delayMs =
      (delay == absl::InfiniteDuration())
          ? -1
          : absl::ToInt64Milliseconds(delay);
  LOG(ERROR) << "[braft_utils][event=determinism_fatal] index=" << logIndex
             << " term=" << logTerm << " status=" << status
             << " crash_delay_ms=" << delayMs;

  if (!options_.crashOnDeterminismBreach ||
      delay == absl::InfiniteDuration()) {
    return;
  }

  std::thread([delay, message]() {
    if (delay > absl::ZeroDuration()) {
      absl::SleepFor(delay);
    }
    LOG(FATAL) << "[braft_utils][event=determinism_fatal] " << message;
  }).detach();
}

}  // namespace lumesof::braft_utils
