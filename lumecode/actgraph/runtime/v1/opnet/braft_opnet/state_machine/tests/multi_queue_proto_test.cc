#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_command.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_result.pb.h"
#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/proto/multi_queue_snapshot.pb.h"

#include <cstdint>
#include <initializer_list>
#include <string>

#include "absl/status/status.h"
#include "absl/status/statusor.h"
#include <google/protobuf/io/coded_stream.h>
#include <google/protobuf/io/zero_copy_stream_impl.h>
#include <google/protobuf/descriptor.h>
#include <google/protobuf/message.h>
#include <gtest/gtest.h>

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine {
namespace {

constexpr int64_t kPendingAckMaxDurationMillis = 1000;
constexpr int64_t kNowUnixMicros = 1000000;

absl::StatusOr<std::string> serializeDeterministic(
    const google::protobuf::Message& message) {
  const size_t size = message.ByteSizeLong();
  std::string bytes(size, '\0');
  google::protobuf::io::ArrayOutputStream outputStream(bytes.data(), size);
  google::protobuf::io::CodedOutputStream codedStream(&outputStream);
  codedStream.SetSerializationDeterministic(true);
  if (!message.SerializeToCodedStream(&codedStream)) {
    return absl::InternalError("failed to serialize proto");
  }
  if (codedStream.HadError()) {
    return absl::InternalError("coded stream reported error");
  }
  return bytes;
}

std::string buildBinaryPayload() {
  return std::string("\x00\x10\x20payload\x00\xff", 12);
}

TEST(MultiQueueProtoTest, test_commandRoundTripCreateConnection) {
  MultiQueueCommand command;
  command.mutable_create_connection()->set_connection_id("50000000-0000-4000-8000-0000000000c1");
  command.mutable_create_connection()->set_node_id("30000000-0000-4000-8000-000000000001");
  command.mutable_create_connection()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  command.mutable_create_connection()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000011");
  command.mutable_create_connection()->set_connection_type(
      MultiQueueConnectionType::CONSUMER);

  std::string bytes;
  ASSERT_TRUE(command.SerializeToString(&bytes));

  MultiQueueCommand restored;
  ASSERT_TRUE(restored.ParseFromString(bytes));
  ASSERT_EQ(
      restored.operation_case(),
      MultiQueueCommand::OperationCase::kCreateConnection);
  EXPECT_EQ(restored.create_connection().connection_id(), "50000000-0000-4000-8000-0000000000c1");
  EXPECT_EQ(restored.create_connection().node_id(), "30000000-0000-4000-8000-000000000001");
  EXPECT_EQ(restored.create_connection().queue_key().job_id(), "10000000-0000-4000-8000-000000000001");
  EXPECT_EQ(restored.create_connection().queue_key().queue_id(), "20000000-0000-4000-8000-000000000011");
  EXPECT_EQ(
      restored.create_connection().connection_type(),
      MultiQueueConnectionType::CONSUMER);
}

TEST(MultiQueueProtoTest, test_commandRoundTripCreateNodeId) {
  MultiQueueCommand command;
  command.mutable_create_node_id()->set_node_id("30000000-0000-4000-8000-000000000001");
  command.mutable_create_node_id()->set_job_id("10000000-0000-4000-8000-000000000001");

  std::string bytes;
  ASSERT_TRUE(command.SerializeToString(&bytes));

  MultiQueueCommand restored;
  ASSERT_TRUE(restored.ParseFromString(bytes));
  ASSERT_EQ(restored.operation_case(), MultiQueueCommand::OperationCase::kCreateNodeId);
  EXPECT_EQ(restored.create_node_id().node_id(), "30000000-0000-4000-8000-000000000001");
  EXPECT_EQ(restored.create_node_id().job_id(), "10000000-0000-4000-8000-000000000001");
}

TEST(MultiQueueProtoTest, test_commandRoundTripCreateQueueAndDequeueWithTime) {
  MultiQueueCommand createQueue;
  createQueue.mutable_create_queue()->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-000000000001");
  createQueue.mutable_create_queue()->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-000000000011");
  createQueue.mutable_create_queue()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  createQueue.mutable_create_queue()->set_queue_kind(
      MultiQueueQueueKind::DETERMINISTIC);

  std::string createQueueBytes;
  ASSERT_TRUE(createQueue.SerializeToString(&createQueueBytes));

  MultiQueueCommand restoredCreateQueue;
  ASSERT_TRUE(restoredCreateQueue.ParseFromString(createQueueBytes));
  ASSERT_EQ(
      restoredCreateQueue.operation_case(),
      MultiQueueCommand::OperationCase::kCreateQueue);
  EXPECT_EQ(
      restoredCreateQueue.create_queue().pending_ack_max_duration_millis(),
      kPendingAckMaxDurationMillis);
  EXPECT_EQ(
      restoredCreateQueue.create_queue().queue_kind(),
      MultiQueueQueueKind::DETERMINISTIC);

  MultiQueueCommand dequeue;
  dequeue.mutable_dequeue()->set_connection_id("50000000-0000-4000-8000-000000000021");
  dequeue.mutable_dequeue()->set_server_time_unix_micros(kNowUnixMicros);

  std::string dequeueBytes;
  ASSERT_TRUE(dequeue.SerializeToString(&dequeueBytes));

  MultiQueueCommand restoredDequeue;
  ASSERT_TRUE(restoredDequeue.ParseFromString(dequeueBytes));
  ASSERT_EQ(
      restoredDequeue.operation_case(),
      MultiQueueCommand::OperationCase::kDequeue);
  EXPECT_EQ(restoredDequeue.dequeue().connection_id(), "50000000-0000-4000-8000-000000000021");
  EXPECT_EQ(
      restoredDequeue.dequeue().server_time_unix_micros(), kNowUnixMicros);
}

TEST(MultiQueueProtoTest, test_commandRoundTripNackExpired) {
  MultiQueueCommand command;
  command.mutable_nack_expired()->set_server_time_unix_micros(kNowUnixMicros);

  std::string bytes;
  ASSERT_TRUE(command.SerializeToString(&bytes));

  MultiQueueCommand restored;
  ASSERT_TRUE(restored.ParseFromString(bytes));
  ASSERT_EQ(restored.operation_case(), MultiQueueCommand::OperationCase::kNackExpired);
  EXPECT_EQ(restored.nack_expired().server_time_unix_micros(), kNowUnixMicros);
}

TEST(MultiQueueProtoTest, test_commandRoundTripNackAll) {
  MultiQueueCommand command;
  command.mutable_nack_all()->set_connection_id("50000000-0000-4000-8000-000000000021");

  std::string bytes;
  ASSERT_TRUE(command.SerializeToString(&bytes));

  MultiQueueCommand restored;
  ASSERT_TRUE(restored.ParseFromString(bytes));
  ASSERT_EQ(restored.operation_case(), MultiQueueCommand::OperationCase::kNackAll);
  EXPECT_EQ(restored.nack_all().connection_id(), "50000000-0000-4000-8000-000000000021");
}

TEST(MultiQueueProtoTest, test_commandRoundTripScatterGatherScaffolding) {
  MultiQueueCommand createScatterer;
  createScatterer.mutable_create_scatterer()
      ->mutable_scatterer_key()
      ->set_job_id("10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()
      ->mutable_scatterer_key()
      ->set_scatterer_id("21000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()
      ->mutable_gatherer_key()
      ->set_job_id("10000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()
      ->mutable_gatherer_key()
      ->set_gatherer_id("22000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()
      ->add_subport_bindings()
      ->set_subport_name("left");
  createScatterer.mutable_create_scatterer()
      ->mutable_subport_bindings(0)
      ->set_child_link_ref("23000000-0000-4000-8000-000000000001");
  createScatterer.mutable_create_scatterer()->set_default_timeout_millis(5000);

  std::string createScattererBytes;
  ASSERT_TRUE(createScatterer.SerializeToString(&createScattererBytes));
  MultiQueueCommand restoredCreateScatterer;
  ASSERT_TRUE(restoredCreateScatterer.ParseFromString(createScattererBytes));
  ASSERT_EQ(
      restoredCreateScatterer.operation_case(),
      MultiQueueCommand::OperationCase::kCreateScatterer);
  EXPECT_EQ(
      restoredCreateScatterer.create_scatterer().scatterer_key().scatterer_id(),
      "21000000-0000-4000-8000-000000000001");
  EXPECT_EQ(
      restoredCreateScatterer.create_scatterer().gatherer_key().gatherer_id(),
      "22000000-0000-4000-8000-000000000001");
  EXPECT_EQ(restoredCreateScatterer.create_scatterer().subport_bindings_size(), 1);

  MultiQueueCommand createGatherer;
  createGatherer.mutable_create_gatherer()
      ->mutable_gatherer_key()
      ->set_job_id("10000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()
      ->mutable_gatherer_key()
      ->set_gatherer_id("22000000-0000-4000-8000-000000000001");
  createGatherer.mutable_create_gatherer()->add_subport_names("left");
  createGatherer.mutable_create_gatherer()->add_subport_names("right");
  createGatherer.mutable_create_gatherer()->set_default_timeout_millis(5000);
  createGatherer.mutable_create_gatherer()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);

  std::string createGathererBytes;
  ASSERT_TRUE(createGatherer.SerializeToString(&createGathererBytes));
  MultiQueueCommand restoredCreateGatherer;
  ASSERT_TRUE(restoredCreateGatherer.ParseFromString(createGathererBytes));
  ASSERT_EQ(
      restoredCreateGatherer.operation_case(),
      MultiQueueCommand::OperationCase::kCreateGatherer);
  EXPECT_EQ(restoredCreateGatherer.create_gatherer().subport_names_size(), 2);

  MultiQueueCommand scatterCommand;
  scatterCommand.mutable_scatter()->set_connection_id(
      "50000000-0000-4000-8000-0000000000a1");
  scatterCommand.mutable_scatter()->set_timeout_millis_override(4500);
  scatterCommand.mutable_scatter()->set_server_time_unix_micros(kNowUnixMicros);
  scatterCommand.mutable_scatter()
      ->add_subport_messages()
      ->set_subport_name("left");
  scatterCommand.mutable_scatter()
      ->mutable_subport_messages(0)
      ->mutable_message()
      ->set_message_id("40000000-0000-4000-8000-0000000000a1");
  scatterCommand.mutable_scatter()
      ->mutable_subport_messages(0)
      ->mutable_message()
      ->set_payload("left-payload");

  std::string scatterBytes;
  ASSERT_TRUE(scatterCommand.SerializeToString(&scatterBytes));
  MultiQueueCommand restoredScatter;
  ASSERT_TRUE(restoredScatter.ParseFromString(scatterBytes));
  ASSERT_EQ(restoredScatter.operation_case(), MultiQueueCommand::OperationCase::kScatter);
  EXPECT_EQ(restoredScatter.scatter().subport_messages_size(), 1);
  EXPECT_EQ(restoredScatter.scatter().timeout_millis_override(), 4500);

  MultiQueueCommand gatherCommand;
  gatherCommand.mutable_gather()->set_connection_id(
      "50000000-0000-4000-8000-0000000000b1");
  gatherCommand.mutable_gather()->set_server_time_unix_micros(kNowUnixMicros);
  std::string gatherBytes;
  ASSERT_TRUE(gatherCommand.SerializeToString(&gatherBytes));
  MultiQueueCommand restoredGather;
  ASSERT_TRUE(restoredGather.ParseFromString(gatherBytes));
  ASSERT_EQ(
      restoredGather.operation_case(), MultiQueueCommand::OperationCase::kGather);
  EXPECT_EQ(
      restoredGather.gather().connection_id(),
      "50000000-0000-4000-8000-0000000000b1");
}

TEST(MultiQueueProtoTest, test_resultCarriesStatsAndMessage) {
  MultiQueueResult result;
  const std::string binaryPayload = buildBinaryPayload();
  result.set_code(MultiQueueResult::OK);
  result.set_message("ok");
  result.mutable_dequeued_message()->set_message_id("40000000-0000-4000-8000-0000000000f1");
  result.mutable_dequeued_message()->set_payload(binaryPayload);
  result.set_queue_empty(false);
  result.mutable_queue_stats()->set_ready_count(7);
  result.mutable_queue_stats()->set_pending_count(2);
  result.mutable_queue_stats()->set_total_tracked_count(9);
  result.set_expired_nack_count(3);
  result.mutable_gather_delivery()->set_gather_message_id(
      "44000000-0000-4000-8000-0000000000f1");
  result.mutable_gather_delivery()
      ->add_subport_messages()
      ->set_subport_name("left");
  result.mutable_gather_delivery()
      ->mutable_subport_messages(0)
      ->mutable_message()
      ->set_message_id("45000000-0000-4000-8000-0000000000f1");
  result.mutable_gather_delivery()
      ->mutable_subport_messages(0)
      ->mutable_message()
      ->set_payload("left-payload");
  result.set_validation_code(
      MultiQueueScatterGatherValidationCode::
          MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH);

  std::string bytes;
  ASSERT_TRUE(result.SerializeToString(&bytes));

  MultiQueueResult restored;
  ASSERT_TRUE(restored.ParseFromString(bytes));
  EXPECT_EQ(restored.code(), MultiQueueResult::OK);
  EXPECT_EQ(restored.message(), "ok");
  EXPECT_EQ(restored.dequeued_message().message_id(), "40000000-0000-4000-8000-0000000000f1");
  EXPECT_EQ(restored.dequeued_message().payload(), binaryPayload);
  EXPECT_FALSE(restored.queue_empty());
  EXPECT_EQ(restored.queue_stats().ready_count(), 7);
  EXPECT_EQ(restored.queue_stats().pending_count(), 2);
  EXPECT_EQ(restored.queue_stats().total_tracked_count(), 9);
  EXPECT_EQ(restored.expired_nack_count(), 3);
  EXPECT_EQ(
      restored.gather_delivery().gather_message_id(),
      "44000000-0000-4000-8000-0000000000f1");
  EXPECT_EQ(restored.gather_delivery().subport_messages_size(), 1);
  EXPECT_EQ(
      restored.validation_code(),
      MultiQueueScatterGatherValidationCode::
          MULTI_QUEUE_SCATTER_GATHER_VALIDATION_CODE_SUBPORT_MISMATCH);
}

TEST(MultiQueueProtoTest, test_deadlineAndExpiredDropCountRoundTrip) {
  MultiQueueCommand command;
  command.mutable_enqueue()->set_connection_id(
      "50000000-0000-4000-8000-000000000001");
  QueueMessage* message = command.mutable_enqueue()->mutable_message();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_deadline_unix_micros(kNowUnixMicros);

  std::string commandBytes;
  ASSERT_TRUE(command.SerializeToString(&commandBytes));
  MultiQueueCommand restoredCommand;
  ASSERT_TRUE(restoredCommand.ParseFromString(commandBytes));
  ASSERT_TRUE(restoredCommand.enqueue().message().has_deadline_unix_micros());
  EXPECT_EQ(
      restoredCommand.enqueue().message().deadline_unix_micros(),
      kNowUnixMicros);

  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.set_expired_drop_count(7);
  *snapshot.add_messages_sorted_by_id() = *message;

  std::string snapshotBytes;
  ASSERT_TRUE(snapshot.SerializeToString(&snapshotBytes));
  QueueSnapshotState restoredSnapshot;
  ASSERT_TRUE(restoredSnapshot.ParseFromString(snapshotBytes));
  EXPECT_EQ(restoredSnapshot.expired_drop_count(), 7);
  EXPECT_EQ(
      restoredSnapshot.messages_sorted_by_id(0).deadline_unix_micros(),
      kNowUnixMicros);

  MultiQueueResult result;
  result.mutable_queue_stats()->set_expired_drop_count(3);
  std::string resultBytes;
  ASSERT_TRUE(result.SerializeToString(&resultBytes));
  MultiQueueResult restoredResult;
  ASSERT_TRUE(restoredResult.ParseFromString(resultBytes));
  EXPECT_EQ(restoredResult.queue_stats().expired_drop_count(), 3);
}

TEST(MultiQueueProtoTest, test_attemptCountAndAttemptCapDropCountRoundTrip) {
  QueueSnapshotState snapshot;
  snapshot.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);
  snapshot.set_attempt_cap_drop_count(5);
  QueueMessage* message = snapshot.add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_attempt_count(4);

  std::string snapshotBytes;
  ASSERT_TRUE(snapshot.SerializeToString(&snapshotBytes));
  QueueSnapshotState restoredSnapshot;
  ASSERT_TRUE(restoredSnapshot.ParseFromString(snapshotBytes));
  EXPECT_EQ(restoredSnapshot.attempt_cap_drop_count(), 5);
  EXPECT_EQ(restoredSnapshot.messages_sorted_by_id(0).attempt_count(), 4);

  MultiQueueResult result;
  result.mutable_queue_stats()->set_attempt_cap_drop_count(3);
  std::string resultBytes;
  ASSERT_TRUE(result.SerializeToString(&resultBytes));
  MultiQueueResult restoredResult;
  ASSERT_TRUE(restoredResult.ParseFromString(resultBytes));
  EXPECT_EQ(restoredResult.queue_stats().attempt_cap_drop_count(), 3);
}

TEST(MultiQueueProtoTest, test_snapshotDeterministicSerializationStable) {
  MultiQueueSnapshotState snapshot;
  snapshot.add_job_ids_sorted("10000000-0000-4000-8000-00000000000a");
  MultiQueueNodeBinding* nodeEntry = snapshot.add_nodes_sorted_by_node_id();
  nodeEntry->set_node_id("30000000-0000-4000-8000-00000000000a");
  nodeEntry->set_job_id("10000000-0000-4000-8000-00000000000a");
  MultiQueueQueueEntry* queueEntry =
      snapshot.add_queues_sorted_by_job_id_and_queue_id();
  queueEntry->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-00000000000a");
  queueEntry->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-00000000000a");
  queueEntry->mutable_queue_snapshot_state()->add_ready_order_message_ids("40000000-0000-4000-8000-000000000001");
  queueEntry->mutable_queue_snapshot_state()->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  queueEntry->set_queue_kind(MultiQueueQueueKind::DETERMINISTIC);

  QueueMessage* message = queueEntry->mutable_queue_snapshot_state()
                              ->add_messages_sorted_by_id();
  message->set_message_id("40000000-0000-4000-8000-000000000001");
  message->set_payload("50000000-0000-4000-8000-000000000001");

  MultiQueueConnectionBinding* binding =
      snapshot.add_connections_sorted_by_connection_id();
  binding->set_connection_id("50000000-0000-4000-8000-0000000000c1");
  binding->mutable_queue_key()->set_job_id("10000000-0000-4000-8000-00000000000a");
  binding->mutable_queue_key()->set_queue_id("20000000-0000-4000-8000-00000000000a");
  binding->set_connection_type(MultiQueueConnectionType::PRODUCER);
  binding->set_node_id("30000000-0000-4000-8000-00000000000a");

  MultiQueueScattererEntry* scattererEntry =
      snapshot.add_scatterers_sorted_by_job_id_and_scatterer_id();
  scattererEntry->mutable_scatterer_key()->set_job_id(
      "10000000-0000-4000-8000-00000000000a");
  scattererEntry->mutable_scatterer_key()->set_scatterer_id(
      "21000000-0000-4000-8000-00000000000a");
  scattererEntry->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-00000000000a");
  scattererEntry->mutable_gatherer_key()->set_gatherer_id(
      "22000000-0000-4000-8000-00000000000a");
  scattererEntry->add_subport_bindings()->set_subport_name("left");
  scattererEntry->mutable_subport_bindings(0)->set_child_link_ref(
      "20000000-0000-4000-8000-00000000000a");
  scattererEntry->set_default_timeout_millis(5000);

  MultiQueueGathererEntry* gathererEntry =
      snapshot.add_gatherers_sorted_by_job_id_and_gatherer_id();
  gathererEntry->mutable_gatherer_key()->set_job_id(
      "10000000-0000-4000-8000-00000000000a");
  gathererEntry->mutable_gatherer_key()->set_gatherer_id(
      "22000000-0000-4000-8000-00000000000a");
  gathererEntry->add_subport_names_sorted("left");
  gathererEntry->set_default_timeout_millis(5000);
  gathererEntry->set_pending_ack_max_duration_millis(
      kPendingAckMaxDurationMillis);
  MultiQueueGathererParentTicketEntry* parentTicket =
      gathererEntry->add_parent_tickets_sorted();
  parentTicket->set_master_message_id("70000000-0000-4000-8000-00000000000a");
  parentTicket->add_expected_subport_names_sorted("left");
  parentTicket->set_expires_at_unix_micros(123456789);
  parentTicket->mutable_master_message_context()->set_message_id(
      "46000000-0000-4000-8000-00000000000a");
  parentTicket->mutable_master_message_context()->set_payload("master");
  MultiQueueGathererParentSubportSlot* parentSlot =
      parentTicket->add_subport_slots_sorted();
  parentSlot->set_subport_name("left");
  parentSlot->set_filled(true);
  parentSlot->mutable_message()->set_message_id(
      "47000000-0000-4000-8000-00000000000a");
  parentSlot->mutable_message()->set_payload("child");
  MultiQueueGathererChildTicketEntry* childTicket =
      gathererEntry->add_child_tickets_sorted();
  childTicket->set_child_token("71000000-0000-4000-8000-00000000000a");
  childTicket->set_parent_message_id("70000000-0000-4000-8000-00000000000a");
  childTicket->set_subport_name("left");
  childTicket->set_expires_at_unix_micros(123456789);

  const absl::StatusOr<std::string> firstBytes = serializeDeterministic(snapshot);
  ASSERT_TRUE(firstBytes.ok()) << firstBytes.status();
  const absl::StatusOr<std::string> secondBytes =
      serializeDeterministic(snapshot);
  ASSERT_TRUE(secondBytes.ok()) << secondBytes.status();
  EXPECT_EQ(*firstBytes, *secondBytes);
}

constexpr char kPromiseJobId[] = "10000000-0000-4000-8000-000000000001";
constexpr char kPromiseNamespaceId[] = "60000000-0000-4000-8000-000000000001";
constexpr char kPromiseNodeId[] = "30000000-0000-4000-8000-000000000001";
constexpr char kPromiseConnectionId[] = "50000000-0000-4000-8000-0000000000c1";
constexpr char kPromiseRootId[] = "70000000-0000-4000-8000-000000000001";

template <typename T>
T roundTrip(const T& message) {
  std::string bytes;
  EXPECT_TRUE(message.SerializeToString(&bytes));
  T restored;
  EXPECT_TRUE(restored.ParseFromString(bytes));
  return restored;
}

MultiQueuePromiseLimits buildPromiseLimits() {
  MultiQueuePromiseLimits limits;
  limits.set_max_live_roots_per_namespace(65536);
  limits.set_max_inline_outcome_bytes(65538);
  limits.set_max_outstanding_tasks_per_namespace(65539);
  limits.set_maintenance_budget_per_tick(256);
  return limits;
}

void expectPromiseLimits(const MultiQueuePromiseLimits& limits) {
  EXPECT_EQ(limits.max_live_roots_per_namespace(), 65536u);
  EXPECT_EQ(limits.max_inline_outcome_bytes(), 65538u);
  EXPECT_EQ(limits.max_outstanding_tasks_per_namespace(), 65539u);
  EXPECT_EQ(limits.maintenance_budget_per_tick(), 256u);
}

TEST(MultiQueueProtoTest, test_promiseNamespaceKeyRoundTrip) {
  MultiQueuePromiseNamespaceKey key;
  key.set_job_id(kPromiseJobId);
  key.set_namespace_id(kPromiseNamespaceId);

  const MultiQueuePromiseNamespaceKey restored = roundTrip(key);
  EXPECT_EQ(restored.job_id(), kPromiseJobId);
  EXPECT_EQ(restored.namespace_id(), kPromiseNamespaceId);
}

TEST(MultiQueueProtoTest, test_promiseLimitsRoundTrip) {
  expectPromiseLimits(roundTrip(buildPromiseLimits()));
}

TEST(MultiQueueProtoTest, test_promiseBlobRefRoundTrip) {
  MultiQueuePromiseBlobRef blobRef;
  blobRef.set_key("blobs/outcome-1");
  blobRef.set_size(1048576);
  blobRef.set_checksum(buildBinaryPayload());

  const MultiQueuePromiseBlobRef restored = roundTrip(blobRef);
  EXPECT_EQ(restored.key(), "blobs/outcome-1");
  EXPECT_EQ(restored.size(), 1048576u);
  EXPECT_EQ(restored.checksum(), buildBinaryPayload());
}

TEST(MultiQueueProtoTest, test_promiseOutcomeRoundTripEachBody) {
  MultiQueuePromiseOutcome inlineOutcome;
  inlineOutcome.set_inline_bytes(buildBinaryPayload());
  const MultiQueuePromiseOutcome restoredInline = roundTrip(inlineOutcome);
  EXPECT_EQ(restoredInline.body_case(), MultiQueuePromiseOutcome::kInlineBytes);
  EXPECT_EQ(restoredInline.inline_bytes(), buildBinaryPayload());
  EXPECT_EQ(restoredInline.error_kind(), PROMISE_ERROR_KIND_UNSPECIFIED);

  MultiQueuePromiseOutcome blobOutcome;
  blobOutcome.mutable_blob_ref()->set_key("blobs/outcome-2");
  blobOutcome.mutable_blob_ref()->set_size(7);
  blobOutcome.mutable_blob_ref()->set_checksum("sum");
  const MultiQueuePromiseOutcome restoredBlob = roundTrip(blobOutcome);
  EXPECT_EQ(restoredBlob.body_case(), MultiQueuePromiseOutcome::kBlobRef);
  EXPECT_EQ(restoredBlob.blob_ref().key(), "blobs/outcome-2");
  EXPECT_EQ(restoredBlob.blob_ref().size(), 7u);
  EXPECT_EQ(restoredBlob.blob_ref().checksum(), "sum");

  MultiQueuePromiseOutcome droppedOutcome;
  droppedOutcome.set_error_kind(MultiQueuePromiseErrorKind::DROPPED);
  const MultiQueuePromiseOutcome restoredDropped = roundTrip(droppedOutcome);
  EXPECT_EQ(restoredDropped.body_case(), MultiQueuePromiseOutcome::BODY_NOT_SET);
  EXPECT_EQ(restoredDropped.error_kind(), MultiQueuePromiseErrorKind::DROPPED);
}

TEST(MultiQueueProtoTest, test_promiseTaskDeliveryRoundTrip) {
  MultiQueuePromiseTaskDelivery delivery;
  delivery.set_root_id(kPromiseRootId);
  delivery.set_index(3);
  delivery.set_task_spec(buildBinaryPayload());

  const MultiQueuePromiseTaskDelivery restored = roundTrip(delivery);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.index(), 3u);
  EXPECT_EQ(restored.task_spec(), buildBinaryPayload());
}

TEST(MultiQueueProtoTest, test_createPromiseNamespaceCommandRoundTrip) {
  MultiQueueCreatePromiseNamespaceCommand command;
  command.set_job_id(kPromiseJobId);
  command.set_namespace_id(kPromiseNamespaceId);
  command.add_node_ids(kPromiseNodeId);
  command.add_node_ids("30000000-0000-4000-8000-000000000002");
  command.set_pending_ack_max_duration_millis(kPendingAckMaxDurationMillis);

  const MultiQueueCreatePromiseNamespaceCommand restored = roundTrip(command);
  EXPECT_EQ(restored.job_id(), kPromiseJobId);
  EXPECT_EQ(restored.namespace_id(), kPromiseNamespaceId);
  ASSERT_EQ(restored.node_ids_size(), 2);
  EXPECT_EQ(restored.node_ids(0), kPromiseNodeId);
  EXPECT_EQ(restored.node_ids(1), "30000000-0000-4000-8000-000000000002");
  EXPECT_EQ(
      restored.pending_ack_max_duration_millis(), kPendingAckMaxDurationMillis);
}

TEST(MultiQueueProtoTest, test_createPromiseCommandRoundTrip) {
  MultiQueueCreatePromiseCommand command;
  command.set_connection_id(kPromiseConnectionId);
  command.set_activation_id("activation-1");
  command.set_ordinal(2);
  command.set_task_spec(buildBinaryPayload());
  command.set_deadline_unix_micros(kNowUnixMicros + 5000);
  command.set_server_time_unix_micros(kNowUnixMicros);
  *command.mutable_limits() = buildPromiseLimits();

  const MultiQueueCreatePromiseCommand restored = roundTrip(command);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.activation_id(), "activation-1");
  EXPECT_EQ(restored.ordinal(), 2u);
  EXPECT_EQ(restored.task_spec(), buildBinaryPayload());
  ASSERT_TRUE(restored.has_deadline_unix_micros());
  EXPECT_EQ(restored.deadline_unix_micros(), kNowUnixMicros + 5000);
  EXPECT_EQ(restored.server_time_unix_micros(), kNowUnixMicros);
  expectPromiseLimits(restored.limits());
}

TEST(MultiQueueProtoTest, test_fulfillPromiseCommandRoundTrip) {
  MultiQueueFulfillPromiseCommand command;
  command.set_connection_id(kPromiseConnectionId);
  command.set_root_id(kPromiseRootId);
  command.set_index(4);
  command.set_epoch(1);
  command.mutable_value()->set_inline_bytes(buildBinaryPayload());
  *command.mutable_limits() = buildPromiseLimits();

  const MultiQueueFulfillPromiseCommand restored = roundTrip(command);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.index(), 4u);
  EXPECT_EQ(restored.epoch(), 1u);
  EXPECT_EQ(restored.value().inline_bytes(), buildBinaryPayload());
  expectPromiseLimits(restored.limits());
}

TEST(MultiQueueProtoTest, test_failPromiseCommandRoundTrip) {
  MultiQueueFailPromiseCommand command;
  command.set_connection_id(kPromiseConnectionId);
  command.set_root_id(kPromiseRootId);
  command.set_index(5);
  command.set_epoch(3);
  command.mutable_error()->mutable_blob_ref()->set_key("blobs/error-1");
  *command.mutable_limits() = buildPromiseLimits();

  const MultiQueueFailPromiseCommand restored = roundTrip(command);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.index(), 5u);
  EXPECT_EQ(restored.epoch(), 3u);
  EXPECT_EQ(restored.error().blob_ref().key(), "blobs/error-1");
  expectPromiseLimits(restored.limits());
}

TEST(MultiQueueProtoTest, test_cancelFutureCommandRoundTrip) {
  MultiQueueCancelFutureCommand command;
  command.set_connection_id(kPromiseConnectionId);
  command.set_root_id(kPromiseRootId);
  command.set_reason("caller gave up");

  const MultiQueueCancelFutureCommand restored = roundTrip(command);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.reason(), "caller gave up");
}

TEST(MultiQueueProtoTest, test_retireFutureCommandRoundTrip) {
  MultiQueueRetireFutureCommand command;
  command.set_connection_id(kPromiseConnectionId);
  command.set_root_id(kPromiseRootId);

  const MultiQueueRetireFutureCommand restored = roundTrip(command);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
}

TEST(MultiQueueProtoTest, test_promiseMaintenanceTickCommandRoundTrip) {
  MultiQueuePromiseMaintenanceTickCommand command;
  *command.mutable_limits() = buildPromiseLimits();

  expectPromiseLimits(roundTrip(command).limits());
}

TEST(MultiQueueProtoTest, test_resolvePromiseNodeRequestRoundTrip) {
  MultiQueueResolvePromiseNodeRequest request;
  request.set_connection_id(kPromiseConnectionId);
  request.set_root_id(kPromiseRootId);
  request.set_index(6);
  request.set_epoch(2);

  const MultiQueueResolvePromiseNodeRequest restored = roundTrip(request);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.index(), 6u);
  EXPECT_EQ(restored.epoch(), 2u);
}

TEST(MultiQueueProtoTest, test_awaitFutureRequestRoundTrip) {
  MultiQueueAwaitFutureRequest request;
  request.set_connection_id(kPromiseConnectionId);
  request.set_root_id(kPromiseRootId);
  request.set_timeout_millis(30000);

  const MultiQueueAwaitFutureRequest restored = roundTrip(request);
  EXPECT_EQ(restored.connection_id(), kPromiseConnectionId);
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_EQ(restored.timeout_millis(), 30000);
}

TEST(MultiQueueProtoTest, test_promiseResultRoundTripOnMultiQueueResult) {
  MultiQueueResult result;
  result.set_code(MultiQueueResult::OK);
  MultiQueuePromiseResult* promise = result.mutable_promise();
  promise->set_root_id(kPromiseRootId);
  promise->set_replayed(true);
  promise->set_obsolete(true);
  promise->set_accepted(true);
  promise->set_node_state(MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  promise->set_delivery_epoch(4);
  promise->set_cancelled(true);
  promise->set_ready(true);
  promise->mutable_outcome()->set_inline_bytes("value");
  promise->set_reclaimed_root_count(9);
  promise->set_deadline_unix_micros(1700000000000000);

  const MultiQueueResult restoredResult = roundTrip(result);
  EXPECT_EQ(restoredResult.code(), MultiQueueResult::OK);
  ASSERT_TRUE(restoredResult.has_promise());
  const MultiQueuePromiseResult& restored = restoredResult.promise();
  EXPECT_EQ(restored.root_id(), kPromiseRootId);
  EXPECT_TRUE(restored.replayed());
  EXPECT_TRUE(restored.obsolete());
  EXPECT_TRUE(restored.accepted());
  EXPECT_EQ(restored.node_state(), MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE);
  EXPECT_EQ(restored.delivery_epoch(), 4u);
  EXPECT_TRUE(restored.cancelled());
  EXPECT_TRUE(restored.ready());
  EXPECT_EQ(restored.outcome().inline_bytes(), "value");
  EXPECT_EQ(restored.reclaimed_root_count(), 9u);
  ASSERT_TRUE(restored.has_deadline_unix_micros());
  EXPECT_EQ(restored.deadline_unix_micros(), 1700000000000000);

  // Unset stays unset: a create without a deadline reports none.
  promise->clear_deadline_unix_micros();
  EXPECT_FALSE(roundTrip(result).promise().has_deadline_unix_micros());
}

TEST(MultiQueueProtoTest, test_resultCodeResourceExhaustedIsEight) {
  EXPECT_TRUE(MultiQueueResult::Code_IsValid(8));
  EXPECT_EQ(MultiQueueResult::Code_Name(8), "RESOURCE_EXHAUSTED");
  EXPECT_EQ(static_cast<int>(MultiQueueResult::RESOURCE_EXHAUSTED), 8);
}

TEST(MultiQueueProtoTest, test_promiseCommandsReachableThroughOperationOneof) {
  MultiQueueCommand command;

  command.mutable_create_promise_namespace();
  EXPECT_EQ(
      roundTrip(command).operation_case(),
      MultiQueueCommand::kCreatePromiseNamespace);
  command.mutable_create_promise();
  EXPECT_EQ(
      roundTrip(command).operation_case(), MultiQueueCommand::kCreatePromise);
  command.mutable_fulfill_promise();
  EXPECT_EQ(
      roundTrip(command).operation_case(), MultiQueueCommand::kFulfillPromise);
  command.mutable_fail_promise();
  EXPECT_EQ(
      roundTrip(command).operation_case(), MultiQueueCommand::kFailPromise);
  command.mutable_cancel_future();
  EXPECT_EQ(
      roundTrip(command).operation_case(), MultiQueueCommand::kCancelFuture);
  command.mutable_retire_future();
  EXPECT_EQ(
      roundTrip(command).operation_case(), MultiQueueCommand::kRetireFuture);
  command.mutable_promise_maintenance_tick();
  EXPECT_EQ(
      roundTrip(command).operation_case(),
      MultiQueueCommand::kPromiseMaintenanceTick);
}

TEST(MultiQueueProtoTest, test_promiseProtoNumbersMatchTheDesign) {
  const google::protobuf::Descriptor* command = MultiQueueCommand::descriptor();
  const struct {
    const char* name;
    int number;
  } commandFields[] = {
      {"create_promise_namespace", 27},
      {"create_promise", 28},
      {"fulfill_promise", 30},
      {"fail_promise", 31},
      {"cancel_future", 32},
      {"retire_future", 33},
      {"promise_maintenance_tick", 34},
  };
  for (const auto& expected : commandFields) {
    const google::protobuf::FieldDescriptor* field =
        command->FindFieldByName(expected.name);
    ASSERT_NE(field, nullptr) << expected.name;
    EXPECT_EQ(field->number(), expected.number) << expected.name;
    ASSERT_NE(field->containing_oneof(), nullptr) << expected.name;
    EXPECT_EQ(field->containing_oneof()->name(), "operation") << expected.name;
  }

  const google::protobuf::FieldDescriptor* promiseResult =
      MultiQueueResult::descriptor()->FindFieldByName("promise");
  ASSERT_NE(promiseResult, nullptr);
  EXPECT_EQ(promiseResult->number(), 12);

  const google::protobuf::FieldDescriptor* reportedDeadline =
      MultiQueuePromiseResult::descriptor()->FindFieldByName(
          "deadline_unix_micros");
  ASSERT_NE(reportedDeadline, nullptr);
  EXPECT_EQ(reportedDeadline->number(), 14);
  EXPECT_TRUE(reportedDeadline->has_presence());

  const google::protobuf::FieldDescriptor* promiseNamespaces =
      MultiQueueSnapshotState::descriptor()->FindFieldByName(
          "promise_namespaces_sorted_by_job_id_and_namespace_id");
  ASSERT_NE(promiseNamespaces, nullptr);
  EXPECT_EQ(promiseNamespaces->number(), 8);

  const google::protobuf::EnumValueDescriptor* resourceExhausted =
      MultiQueueResult::Code_descriptor()->FindValueByName("RESOURCE_EXHAUSTED");
  ASSERT_NE(resourceExhausted, nullptr);
  EXPECT_EQ(resourceExhausted->number(), 8);

  const google::protobuf::EnumDescriptor* nodeState =
      MultiQueuePromiseNodeState_descriptor();
  const struct {
    const char* name;
    int number;
  } nodeStateValues[] = {
      {"MULTI_QUEUE_PROMISE_NODE_STATE_UNSPECIFIED", 0},
      {"MULTI_QUEUE_PROMISE_NODE_STATE_PENDING", 1},
      {"MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_VALUE", 3},
      {"MULTI_QUEUE_PROMISE_NODE_STATE_FULFILLED_ERROR", 4},
      {"MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED", 5},
  };
  EXPECT_EQ(nodeState->value_count(), 5);
  for (const auto& expected : nodeStateValues) {
    const google::protobuf::EnumValueDescriptor* value =
        nodeState->FindValueByName(expected.name);
    ASSERT_NE(value, nullptr) << expected.name;
    EXPECT_EQ(value->number(), expected.number) << expected.name;
  }
}

TEST(MultiQueueProtoTest, test_snapshotCarriesPromiseNamespaceRootAndNodes) {
  MultiQueueSnapshotState snapshot;
  MultiQueuePromiseNamespaceEntry* ns =
      snapshot.add_promise_namespaces_sorted_by_job_id_and_namespace_id();
  ns->mutable_namespace_key()->set_job_id(kPromiseJobId);
  ns->mutable_namespace_key()->set_namespace_id(kPromiseNamespaceId);
  ns->add_node_ids_sorted(kPromiseNodeId);
  ns->add_current_epoch_reclaimed_root_ids_sorted(
      "70000000-0000-4000-8000-000000000002");
  ns->add_previous_epoch_reclaimed_root_ids_sorted(
      "70000000-0000-4000-8000-000000000003");
  ns->set_current_epoch_reclaimed_root_count(1);
  ns->set_maintenance_cursor_root_id(kPromiseRootId);

  MultiQueuePromiseRootEntry* root = ns->add_roots_sorted_by_root_id();
  root->set_root_id(kPromiseRootId);
  root->set_record_version(1);
  root->set_lifetime_ref(true);
  root->set_cancelled(true);
  root->set_created_unix_micros(kNowUnixMicros);
  root->set_deadline_unix_micros(kNowUnixMicros + 5000);

  MultiQueuePromiseNodeRecord* rootNode = root->add_nodes();
  rootNode->set_state(MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  rootNode->set_task_spec("root-task");
  rootNode->set_delivery_epoch(2);

  const absl::StatusOr<std::string> bytes = serializeDeterministic(snapshot);
  ASSERT_TRUE(bytes.ok()) << bytes.status();
  MultiQueueSnapshotState restoredSnapshot;
  ASSERT_TRUE(restoredSnapshot.ParseFromString(*bytes));

  ASSERT_EQ(
      restoredSnapshot.promise_namespaces_sorted_by_job_id_and_namespace_id_size(),
      1);
  const MultiQueuePromiseNamespaceEntry& restoredNs =
      restoredSnapshot.promise_namespaces_sorted_by_job_id_and_namespace_id(0);
  EXPECT_EQ(restoredNs.namespace_key().job_id(), kPromiseJobId);
  EXPECT_EQ(restoredNs.namespace_key().namespace_id(), kPromiseNamespaceId);
  ASSERT_EQ(restoredNs.node_ids_sorted_size(), 1);
  EXPECT_EQ(restoredNs.node_ids_sorted(0), kPromiseNodeId);
  ASSERT_EQ(restoredNs.current_epoch_reclaimed_root_ids_sorted_size(), 1);
  EXPECT_EQ(
      restoredNs.current_epoch_reclaimed_root_ids_sorted(0),
      "70000000-0000-4000-8000-000000000002");
  ASSERT_EQ(restoredNs.previous_epoch_reclaimed_root_ids_sorted_size(), 1);
  EXPECT_EQ(
      restoredNs.previous_epoch_reclaimed_root_ids_sorted(0),
      "70000000-0000-4000-8000-000000000003");
  EXPECT_EQ(restoredNs.current_epoch_reclaimed_root_count(), 1u);
  EXPECT_EQ(restoredNs.maintenance_cursor_root_id(), kPromiseRootId);

  ASSERT_EQ(restoredNs.roots_sorted_by_root_id_size(), 1);
  const MultiQueuePromiseRootEntry& restoredRoot =
      restoredNs.roots_sorted_by_root_id(0);
  EXPECT_EQ(restoredRoot.root_id(), kPromiseRootId);
  EXPECT_EQ(restoredRoot.record_version(), 1u);
  EXPECT_TRUE(restoredRoot.lifetime_ref());
  EXPECT_TRUE(restoredRoot.cancelled());
  EXPECT_EQ(restoredRoot.created_unix_micros(), kNowUnixMicros);
  ASSERT_TRUE(restoredRoot.has_deadline_unix_micros());
  EXPECT_EQ(restoredRoot.deadline_unix_micros(), kNowUnixMicros + 5000);

  ASSERT_EQ(restoredRoot.nodes_size(), 1);
  const MultiQueuePromiseNodeRecord& restoredRootNode = restoredRoot.nodes(0);
  EXPECT_EQ(restoredRootNode.state(), MULTI_QUEUE_PROMISE_NODE_STATE_PENDING);
  EXPECT_FALSE(restoredRootNode.has_outcome());
  EXPECT_EQ(restoredRootNode.task_spec(), "root-task");
  EXPECT_EQ(restoredRootNode.delivery_epoch(), 2u);
}

// Promise state design §5, §10; multi-queue design §8 item 7: the field and
// enum value numbers removed with expansion and thread heads are reserved, so
// no later field reuses them and an old entry or snapshot never parses as
// something else. Only the numbers are reserved; the old names are free.
TEST(MultiQueueProtoTest, test_removedExpansionAndThreadNumbersAreReserved) {
  const auto expectReserved =
      [](const google::protobuf::Descriptor* descriptor,
         const std::vector<int>& numbers) {
        for (const int number : numbers) {
          EXPECT_EQ(descriptor->FindFieldByNumber(number), nullptr)
              << descriptor->name() << " " << number;
          EXPECT_TRUE(descriptor->IsReservedNumber(number))
              << descriptor->name() << " " << number;
        }
      };
  expectReserved(MultiQueueCommand::descriptor(), {29, 35, 36, 37, 38, 39});
  expectReserved(MultiQueueCreatePromiseNamespaceCommand::descriptor(), {5});
  expectReserved(MultiQueuePromiseLimits::descriptor(), {2, 3, 4, 8});
  expectReserved(MultiQueuePromiseTaskDelivery::descriptor(), {4});
  expectReserved(MultiQueuePromiseResult::descriptor(), {5, 6, 12});
  expectReserved(MultiQueueResult::descriptor(), {14, 15});
  expectReserved(MultiQueuePromiseNodeRecord::descriptor(), {2, 3, 4, 5, 6, 7});
  expectReserved(MultiQueueSnapshotState::descriptor(), {9});
  EXPECT_FALSE(MultiQueueSnapshotState::descriptor()->IsReservedName(
      "thread_tables_sorted_by_job_id_and_namespace_id"));
  const google::protobuf::EnumDescriptor* nodeState =
      MultiQueuePromiseNodeState_descriptor();
  EXPECT_EQ(nodeState->FindValueByNumber(2), nullptr);
  EXPECT_TRUE(nodeState->IsReservedNumber(2));
}

TEST(MultiQueueProtoTest, test_promiseNodeRecordOutcomeRoundTrip) {
  MultiQueuePromiseNodeRecord node;
  node.set_state(MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED);
  node.mutable_outcome()->set_inline_bytes("cancelled");

  const MultiQueuePromiseNodeRecord restored = roundTrip(node);
  EXPECT_EQ(restored.state(), MULTI_QUEUE_PROMISE_NODE_STATE_CANCELLED);
  EXPECT_EQ(restored.outcome().inline_bytes(), "cancelled");
}

// Multi-queue design §11.1 and §12 item 6: the wire numbers of the mutation
// fence, its result and its snapshot state.
TEST(MultiQueueProtoTest, test_mutationFenceProtoNumbersMatchTheDesign) {
  const google::protobuf::FieldDescriptor* fenceCommand =
      MultiQueueCommand::descriptor()->FindFieldByName("mutation_fence");
  ASSERT_NE(fenceCommand, nullptr);
  EXPECT_EQ(fenceCommand->number(), 40);
  ASSERT_NE(fenceCommand->containing_oneof(), nullptr);
  EXPECT_EQ(fenceCommand->containing_oneof()->name(), "operation");

  const google::protobuf::Descriptor* command =
      MultiQueueMutationFenceCommand::descriptor();
  EXPECT_EQ(command->FindFieldByName("hibernation_id")->number(), 1);
  EXPECT_EQ(command->FindFieldByName("generation")->number(), 2);
  EXPECT_EQ(command->FindFieldByName("mode")->number(), 3);
  EXPECT_EQ(static_cast<int>(MultiQueueMutationFenceCommand::MODE_UNSPECIFIED), 0);
  EXPECT_EQ(static_cast<int>(MultiQueueMutationFenceCommand::SET), 1);
  EXPECT_EQ(static_cast<int>(MultiQueueMutationFenceCommand::CLEAR), 2);

  const google::protobuf::FieldDescriptor* fenceResult =
      MultiQueueResult::descriptor()->FindFieldByName("mutation_fence");
  ASSERT_NE(fenceResult, nullptr);
  EXPECT_EQ(fenceResult->number(), 16);
  EXPECT_EQ(
      MultiQueueMutationFenceResult::descriptor()
          ->FindFieldByName("replayed")
          ->number(),
      1);
  EXPECT_EQ(MultiQueueResult::Code_Name(9), "UNAVAILABLE");
  EXPECT_EQ(static_cast<int>(MultiQueueResult::UNAVAILABLE), 9);

  const google::protobuf::Descriptor* snapshot =
      MultiQueueSnapshotState::descriptor();
  EXPECT_EQ(snapshot->FindFieldByName("fence")->number(), 10);
  EXPECT_EQ(snapshot->FindFieldByName("last_cleared_fence")->number(), 11);
  EXPECT_EQ(
      MultiQueueFencePair::descriptor()->FindFieldByName("hibernation_id")->number(),
      1);
  EXPECT_EQ(
      MultiQueueFencePair::descriptor()->FindFieldByName("generation")->number(),
      2);
}

TEST(MultiQueueProtoTest, test_mutationFenceRoundTrip) {
  MultiQueueCommand command;
  command.mutable_mutation_fence()->set_hibernation_id(
      "a0000000-0000-4000-8000-000000000001");
  command.mutable_mutation_fence()->set_generation(7);
  command.mutable_mutation_fence()->set_mode(MultiQueueMutationFenceCommand::CLEAR);
  const MultiQueueCommand restoredCommand = roundTrip(command);
  ASSERT_EQ(restoredCommand.operation_case(), MultiQueueCommand::kMutationFence);
  EXPECT_EQ(
      restoredCommand.mutation_fence().hibernation_id(),
      "a0000000-0000-4000-8000-000000000001");
  EXPECT_EQ(restoredCommand.mutation_fence().generation(), 7u);
  EXPECT_EQ(
      restoredCommand.mutation_fence().mode(), MultiQueueMutationFenceCommand::CLEAR);

  MultiQueueSnapshotState snapshot;
  snapshot.mutable_fence()->set_hibernation_id("a0000000-0000-4000-8000-000000000002");
  snapshot.mutable_fence()->set_generation(2);
  snapshot.mutable_last_cleared_fence()->set_hibernation_id(
      "a0000000-0000-4000-8000-000000000001");
  snapshot.mutable_last_cleared_fence()->set_generation(1);
  const MultiQueueSnapshotState restoredSnapshot = roundTrip(snapshot);
  ASSERT_TRUE(restoredSnapshot.has_fence());
  EXPECT_EQ(
      restoredSnapshot.fence().hibernation_id(),
      "a0000000-0000-4000-8000-000000000002");
  EXPECT_EQ(restoredSnapshot.fence().generation(), 2u);
  ASSERT_TRUE(restoredSnapshot.has_last_cleared_fence());
  EXPECT_EQ(restoredSnapshot.last_cleared_fence().generation(), 1u);
  EXPECT_FALSE(roundTrip(MultiQueueSnapshotState()).has_fence());
}

struct ExpectedField {
  const char* name;
  int number;
};

// Expects each field of `message` at its fixed number, and in `oneofName`
// when that is not empty.
void expectFieldNumbers(
    const google::protobuf::Descriptor* message,
    std::initializer_list<ExpectedField> fields,
    const std::string& oneofName = "") {
  ASSERT_NE(message, nullptr);
  for (const ExpectedField& expected : fields) {
    const google::protobuf::FieldDescriptor* field =
        message->FindFieldByName(expected.name);
    ASSERT_NE(field, nullptr) << message->name() << "." << expected.name;
    EXPECT_EQ(field->number(), expected.number)
        << message->name() << "." << expected.name;
    if (!oneofName.empty()) {
      ASSERT_NE(field->containing_oneof(), nullptr)
          << message->name() << "." << expected.name;
      EXPECT_EQ(field->containing_oneof()->name(), oneofName)
          << message->name() << "." << expected.name;
    }
  }
}

void expectEnumValues(
    const google::protobuf::EnumDescriptor* enumType,
    std::initializer_list<ExpectedField> values) {
  ASSERT_NE(enumType, nullptr);
  EXPECT_EQ(enumType->value_count(), static_cast<int>(values.size()))
      << enumType->name();
  for (const ExpectedField& expected : values) {
    const google::protobuf::EnumValueDescriptor* value =
        enumType->FindValueByName(expected.name);
    ASSERT_NE(value, nullptr) << enumType->name() << "." << expected.name;
    EXPECT_EQ(value->number(), expected.number)
        << enumType->name() << "." << expected.name;
  }
}

// Cross-operator calls plan, wire-number table; Promise state design §5, §10;
// multi-queue design §6.4, §8.
TEST(MultiQueueProtoTest, test_callContractProtoNumbersMatchTheDesign) {
  expectFieldNumbers(
      MultiQueueCommand::descriptor(),
      {{"create_call", 41}, {"abort_call", 42}, {"register_call_link", 43}},
      "operation");
  EXPECT_EQ(
      MultiQueueCommand::descriptor()
          ->FindFieldByName("create_call")
          ->message_type(),
      MultiQueueCreateCallCommand::descriptor());
  EXPECT_EQ(
      MultiQueueCommand::descriptor()
          ->FindFieldByName("abort_call")
          ->message_type(),
      MultiQueueAbortCallCommand::descriptor());
  EXPECT_EQ(
      MultiQueueCommand::descriptor()
          ->FindFieldByName("register_call_link")
          ->message_type(),
      MultiQueueRegisterCallLinkCommand::descriptor());

  expectFieldNumbers(
      MultiQueueCreateJobIdCommand::descriptor(),
      {{"job_id", 1}, {"connection_id_key", 2}});
  expectFieldNumbers(
      MultiQueueCreateConnectionCommand::descriptor(), {{"max_concurrency", 7}});
  expectFieldNumbers(
      MultiQueueConnectionBinding::descriptor(), {{"max_concurrency", 7}});
  expectFieldNumbers(
      MultiQueueRegisterCallLinkCommand::descriptor(),
      {{"job_id", 1},
       {"call_link", 2},
       {"callee_namespace_id", 3},
       {"service_port", 4},
       {"producer_namespace_ids", 5},
       {"pending_ack_max_duration_millis", 6}});
  expectFieldNumbers(
      MultiQueueCreateCallCommand::descriptor(),
      {{"connection_id", 1},
       {"activation_id", 2},
       {"ordinal", 3},
       {"request", 4},
       {"deadline_unix_micros", 5},
       {"server_time_unix_micros", 6},
       {"limits", 7}});
  EXPECT_TRUE(MultiQueueCreateCallCommand::descriptor()
                  ->FindFieldByName("deadline_unix_micros")
                  ->has_presence());
  expectFieldNumbers(
      MultiQueueAbortCallCommand::descriptor(),
      {{"job_id", 1}, {"namespace_id", 2}, {"root_id", 3}, {"kind", 4}});
  EXPECT_EQ(
      MultiQueueAbortCallCommand::descriptor()->FindFieldByName("kind")->enum_type(),
      MultiQueuePromiseErrorKind_descriptor());
  expectFieldNumbers(
      MultiQueueAwaitFutureRequest::descriptor(),
      {{"awaiting_connection_id", 4}, {"awaiting_message_id", 5}});

  expectEnumValues(
      MultiQueuePromiseErrorKind_descriptor(),
      {{"PROMISE_ERROR_KIND_UNSPECIFIED", 0},
       {"APPLICATION", 1},
       {"DROPPED", 2},
       {"CANCELLED", 3},
       {"DEADLOCK", 4}});
  expectEnumValues(
      MultiQueuePromiseRootKind_descriptor(),
      {{"PROMISE_ROOT_KIND_UNSPECIFIED", 0},
       {"CREATE", 1},
       {"CALL", 2},
       {"SERVICE", 3}});

  const google::protobuf::Descriptor* outcome =
      MultiQueuePromiseOutcome::descriptor();
  expectFieldNumbers(
      outcome, {{"inline_bytes", 1}, {"blob_ref", 2}}, "body");
  expectFieldNumbers(
      outcome, {{"error_kind", 4}, {"error_type", 5}, {"error_message", 6}});
  EXPECT_EQ(outcome->FindFieldByName("dropped"), nullptr);
  EXPECT_EQ(outcome->FindFieldByNumber(3), nullptr);
  EXPECT_TRUE(outcome->IsReservedNumber(3));
  EXPECT_TRUE(outcome->IsReservedName("dropped"));
  EXPECT_EQ(
      outcome->FindFieldByName("error_kind")->enum_type(),
      MultiQueuePromiseErrorKind_descriptor());
  expectFieldNumbers(
      MultiQueuePromiseCallDelivery::descriptor(),
      {{"callee_root_id", 1}, {"request", 2}});

  expectFieldNumbers(
      MultiQueueSnapshotState::descriptor(), {{"job_keys_sorted_by_job_id", 12}});
  EXPECT_EQ(
      MultiQueueSnapshotState::descriptor()
          ->FindFieldByName("job_keys_sorted_by_job_id")
          ->message_type(),
      MultiQueueJobKeyEntry::descriptor());
  expectFieldNumbers(
      MultiQueueJobKeyEntry::descriptor(),
      {{"job_id", 1}, {"connection_id_key", 2}});
  expectFieldNumbers(
      MultiQueuePromiseNamespaceEntry::descriptor(),
      {{"call_links_sorted_by_name", 8}});
  expectFieldNumbers(
      MultiQueuePromiseCallLinkEntry::descriptor(),
      {{"call_link", 1}, {"service_port", 2}, {"producer_namespace_ids_sorted", 3}});
  expectFieldNumbers(
      MultiQueuePromiseRootEntry::descriptor(),
      {{"kind", 8},
       {"linked_namespace_id", 9},
       {"linked_root_id", 10},
       {"activation_id", 11},
       {"call_link", 12}});
}

// Declared KV stores: the wire numbers of the KV commands, reads, results,
// binding and snapshot fields.
TEST(MultiQueueProtoTest, test_kvProtoNumbersAreFixed) {
  expectFieldNumbers(
      MultiQueueCommand::descriptor(),
      {{"kv_create_if_absent", 44}, {"kv_compare_and_set", 45}, {"kv_delete", 46}},
      "operation");
  for (const char* name :
       {"kv_create_if_absent", "kv_compare_and_set", "kv_delete"}) {
    EXPECT_EQ(
        MultiQueueCommand::descriptor()->FindFieldByName(name)->message_type(),
        MultiQueueKvCommand::descriptor())
        << name;
  }
  expectFieldNumbers(
      MultiQueueKvCommand::descriptor(),
      {{"connection_id", 1},
       {"key", 2},
       {"value", 3},
       {"expected_version", 4},
       {"limits", 5}});
  expectFieldNumbers(
      MultiQueueKvLimits::descriptor(),
      {{"max_value_bytes", 1}, {"max_keys_per_store", 2}, {"max_key_bytes", 3}});
  expectFieldNumbers(
      MultiQueueKvGetRequest::descriptor(), {{"connection_id", 1}, {"key", 2}});
  expectFieldNumbers(
      MultiQueueKvListRequest::descriptor(),
      {{"connection_id", 1}, {"prefix", 2}, {"limit", 3}, {"page_token", 4}});
  expectFieldNumbers(MultiQueueResult::descriptor(), {{"kv", 17}});
  expectFieldNumbers(
      MultiQueueKvResult::descriptor(),
      {{"version", 1},
       {"value", 2},
       {"found", 3},
       {"current_version", 4},
       {"entries", 5},
       {"next_page_token", 6}});
  expectFieldNumbers(
      MultiQueueKvEntry::descriptor(), {{"key", 1}, {"value", 2}, {"version", 3}});
  expectFieldNumbers(
      MultiQueueCreateConnectionCommand::descriptor(), {{"kv_name", 8}});
  expectFieldNumbers(MultiQueueConnectionBinding::descriptor(), {{"kv_name", 8}});
  expectEnumValues(
      MultiQueueConnectionType_descriptor(),
      {{"MULTI_QUEUE_CONNECTION_TYPE_UNSPECIFIED", 0},
       {"PRODUCER", 1},
       {"CONSUMER", 2},
       {"SCATTERER", 3},
       {"KV", 4}});
  expectFieldNumbers(
      MultiQueueSnapshotState::descriptor(),
      {{"kv_version_high_water", 13},
       {"kv_stores_sorted_by_job_id_namespace_id_and_kv_name", 14}});
  expectFieldNumbers(
      MultiQueueKvStoreSnapshotEntry::descriptor(),
      {{"namespace_key", 1}, {"kv_name", 2}, {"entries_sorted_by_key", 3}});
  expectFieldNumbers(
      MultiQueueKvEntryRecord::descriptor(),
      {{"key", 1}, {"value", 2}, {"version", 3}});
}

// A snapshot written before the job key existed still parses, with no key
// entries; restore rules for it belong to the state machine (multi-queue
// design §8), not to the format.
TEST(MultiQueueProtoTest, test_snapshotWithoutJobKeysParses) {
  MultiQueueSnapshotState snapshot;
  snapshot.add_job_ids_sorted("10000000-0000-4000-8000-000000000001");
  const MultiQueueSnapshotState restored = roundTrip(snapshot);
  EXPECT_EQ(restored.job_ids_sorted_size(), 1);
  EXPECT_EQ(restored.job_keys_sorted_by_job_id_size(), 0);

  MultiQueueJobKeyEntry* key = snapshot.add_job_keys_sorted_by_job_id();
  key->set_job_id("10000000-0000-4000-8000-000000000001");
  key->set_connection_id_key(std::string(32, '\x07'));
  const MultiQueueSnapshotState keyed = roundTrip(snapshot);
  ASSERT_EQ(keyed.job_keys_sorted_by_job_id_size(), 1);
  EXPECT_EQ(keyed.job_keys_sorted_by_job_id(0).connection_id_key(), std::string(32, '\x07'));
}

}  // namespace
}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::state_machine
