#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/substrate/braft_opnet_substrate_flags.h"

#include "absl/strings/str_cat.h"

DEFINE_bool(
    braft_opnet_substrate_enable_garbage_collect,
    true,
    "Enable periodic expired-pending-message garbage collection.");
DEFINE_int32(
    braft_opnet_substrate_garbage_collect_interval_millis,
    100,
    "Interval in milliseconds for periodic garbage collection sweeps.");
// Substrate design §15.2. Both defaults are provisional: Open question 1 of
// the substrate design chooses them from measurement with the call
// concurrency defaults.
DEFINE_int32(
    braft_opnet_substrate_call_deadlock_grace_period_millis,
    2000,
    "How long, in milliseconds, a ready call must stay deadlocked (every slot "
    "of its SERVICE port held by a waiting chain that leads back to it) before "
    "the leader aborts it DEADLOCK. Long enough that a slot freed in normal "
    "operation clears the condition first. Provisional default; tuning is open "
    "(substrate design Open question 1).");
DEFINE_int32(
    braft_opnet_substrate_call_deadlock_check_interval_millis,
    500,
    "Period in milliseconds of the leader's call deadlock detector, which runs "
    "independently of braft_opnet_substrate_enable_garbage_collect. "
    "Provisional default; tuning is open (substrate design Open question 1).");
// Coupled to the Python sync client's in-flight stall watchdog
// (opnet_substrate_sync_client.py _DEFAULT_IN_FLIGHT_STALL_RECYCLE_SECONDS =
// 10.0): an idle sync session keeps one gather long poll in flight with no
// other traffic, so a window near or above 10 s makes that watchdog recycle the
// stream on every idle poll. Raising this past ~10 s requires exempting long
// polls from that watchdog first. The sidecar does not bound this value from
// above: its shutdown releases parked long polls. It does from below: a window
// under 50 ms (OpNetSubstrateNodeStreamClient::kLongPollExpiryMinMillis) makes
// every expiry look like a fast NOT_FOUND, which the sidecar backs off on and
// the stream client logs at WARNING.
DEFINE_int32(
    braft_opnet_substrate_dequeue_long_poll_timeout_millis,
    5000,
    "Maximum dequeue and gather long-poll wait duration in milliseconds. Keep "
    "at or above 50 ms, or the sidecar treats each expiry as a fast NOT_FOUND "
    "(backoff, WARNING log), and below the Python sync client's 10 s in-flight "
    "stall watchdog.");
DEFINE_int32(
    braft_opnet_substrate_max_waiters_global,
    10000,
    "Maximum number of concurrently parked dequeue waiters across all streams.");
DEFINE_int32(
    braft_opnet_substrate_max_waiters_per_queue,
    100,
    "Maximum number of concurrently parked dequeue waiters for one queue.");
DEFINE_int32(
    braft_opnet_substrate_max_waiters_per_stream,
    1000,
    "Maximum number of concurrently parked dequeue waiters for one stream.");
DEFINE_int32(
    braft_opnet_substrate_waiter_shard_count,
    32,
    "Number of in-memory waiter shards used by the node service.");
DEFINE_int32(
    braft_opnet_substrate_waiter_timeout_scan_batch_size,
    256,
    "Maximum number of expired waiter entries processed per timeout scan batch.");
DEFINE_int32(
    braft_opnet_substrate_connection_queue_cache_capacity,
    10000,
    "Maximum number of connection_id to queue metadata cache entries.");
DEFINE_int32(
    braft_opnet_substrate_request_worker_threads,
    64,
    "Number of shared node-service worker threads used for data-plane requests.");
DEFINE_bool(
    braft_opnet_substrate_enable_enqueue_then_dequeue_merge,
    true,
    "Enable opportunistic merged enqueue_then_dequeue_to_consumer path when "
    "a dequeue waiter is already parked on the same queue.");
DEFINE_bool(
    braft_opnet_substrate_enable_scatter_then_dequeue_merge,
    true,
    "Enable opportunistic merged scatter_then_dequeue_to_consumers path when "
    "downstream dequeue waiters are already parked on scatterer child queues.");
DEFINE_bool(
    braft_opnet_substrate_enable_enqueue_try_gather_merge,
    true,
    "Enable opportunistic merged enqueue_try_gather path when a gatherer waiter "
    "is already parked for the gatherer handle.");
DEFINE_bool(
    braft_opnet_substrate_fail_on_merge_miss,
    false,
    "When true, fail requests if a merged dequeue path claims a waiter but does "
    "not return merged payload for that waiter.");
DEFINE_bool(
    braft_opnet_substrate_enable_wake_diagnostics,
    false,
    "Enable verbose wake-target diagnostics in node service.");
DEFINE_bool(
    braft_opnet_substrate_enable_wake_diag_snapshot_reads,
    false,
    "When wake diagnostics are enabled, issue snapshot reads to compute "
    "authoritative wake targets and compare against runtime targets.");
DEFINE_int32(
    braft_opnet_substrate_wake_diag_sample_rate,
    1,
    "Sample rate for wake diagnostics; 1 logs every request, N logs every Nth request.");
DEFINE_int32(
    braft_opnet_substrate_scatter_max_subport_messages,
    256,
    "Maximum number of subport payloads accepted by one scatter request.");
DEFINE_int32(
    braft_opnet_substrate_scatter_max_payload_bytes,
    1048576,
    "Maximum payload bytes accepted per message in one scatter request.");
DEFINE_int32(
    braft_opnet_substrate_scatter_max_total_payload_bytes,
    8388608,
    "Maximum aggregate payload bytes accepted across one scatter request.");
DEFINE_int32(
    braft_opnet_substrate_gather_max_delivery_payload_bytes,
    8388608,
    "Maximum aggregate payload bytes returned by one gather delivery.");

DEFINE_string(
    braft_opnet_substrate_raft_group_id,
    "",
    "Raft group id for the OpNet substrate shard.");
DEFINE_string(
    braft_opnet_substrate_raft_peer_id,
    "",
    "Local raft peer id (host:port:idx) for this replica.");
DEFINE_string(
    braft_opnet_substrate_raft_listen_address,
    "0.0.0.0:50063",
    "Local IPv4 host:port on which the raft server accepts connections.");
DEFINE_string(
    braft_opnet_substrate_raft_initial_conf,
    "",
    "Initial raft peer configuration string.");
DEFINE_string(
    braft_opnet_substrate_raft_log_uri,
    "",
    "braft log uri for raft log storage.");
DEFINE_string(
    braft_opnet_substrate_raft_meta_uri,
    "",
    "braft raft_meta uri for raft metadata storage.");
DEFINE_string(
    braft_opnet_substrate_raft_snapshot_uri,
    "",
    "braft snapshot uri for raft snapshots.");
DEFINE_string(
    braft_opnet_substrate_claim_name,
    "",
    "Name of the PersistentVolumeClaim that holds this replica's raft "
    "directories. GetReplicaStatus reports it verbatim (substrate design "
    "§5.3); empty when the replica has no claim.");
DEFINE_int32(
    braft_opnet_substrate_raft_election_timeout_ms,
    1000,
    "Raft election timeout in milliseconds.");
DEFINE_int32(
    braft_opnet_substrate_raft_snapshot_interval_s,
    300,
    "Raft snapshot interval in seconds. Five minutes bounds the log a "
    "restarted replica replays, and the log a replica that installs the "
    "leader's snapshot fetches after it (substrate design §14.2).");
// Substrate design §10 item 8; braft_utils design §6.2. Compiled in, not
// rendered; the spacing default is provisional (Open question 3).
DEFINE_int32(
    braft_opnet_substrate_snapshot_entry_interval,
    50000,
    "Take a snapshot once this many entries have applied since the newest "
    "one, beside the braft_opnet_substrate_raft_snapshot_interval_s timer. "
    "Bounds the log a restarting replica replays by entries. 0 disables it.");
DEFINE_int32(
    braft_opnet_substrate_snapshot_min_spacing_s,
    60,
    "Least time in seconds between two entry-count snapshots; during a burst "
    "it bounds how often they run. Provisional default.");
// Substrate design §7.2 and §10 item 9; braft_utils design §6.2. Compiled
// in, not rendered; the lag default is provisional (Open question 3).
DEFINE_int32(
    braft_opnet_substrate_campaign_hold_apply_lag_entries,
    10000,
    "While a follower's committed-minus-applied lag exceeds this many entries, "
    "its election timeout is "
    "braft_opnet_substrate_campaign_hold_election_timeout_ms, so a caught-up "
    "replica campaigns first. braft's applied index advances per apply batch, "
    "so a replica replaying one large batch stays held until it ends. 0 "
    "disables the hold. The replica refuses to "
    "start with the hold enabled and --raft_enable_leader_lease set.");
DEFINE_int32(
    braft_opnet_substrate_campaign_hold_election_timeout_ms,
    5000,
    "A held follower's election timeout in milliseconds (clock drift 0). With "
    "the hold enabled it must be at least 2 x "
    "braft_opnet_substrate_raft_election_timeout_ms + braft's clock drift + "
    "min(that timeout, --raft_max_election_delay_ms) + 1000 (5000 with the "
    "defaults), so a held replica campaigns after a caught-up one.");
DEFINE_int32(
    braft_opnet_substrate_testonly_apply_delay_micros,
    0,
    "TEST ONLY: sleep this many microseconds before applying each raft entry, "
    "so a test can hold a replica's replay open. 0 (the default) disables it. "
    "Never set it in a deployment.");
DEFINE_bool(
    braft_opnet_substrate_raft_disable_cli,
    true,
    "Disable braft cli endpoint on the node.");
DEFINE_int32(
    braft_opnet_substrate_raft_max_readiness_apply_lag_entries,
    1000,
    "Maximum committed-minus-applied lag (entries) allowed before readiness "
    "returns unavailable.");
DEFINE_int32(
    braft_opnet_substrate_raft_max_write_apply_lag_entries,
    5000,
    "Maximum committed-minus-applied lag (entries) allowed for write RPCs.");
DEFINE_int32(
    braft_opnet_substrate_raft_max_local_read_apply_lag_entries,
    2000,
    "Maximum committed-minus-applied lag (entries) allowed for local-read RPCs.");
DEFINE_int32(
    braft_opnet_substrate_raft_max_linearizable_read_apply_lag_entries,
    0,
    "Maximum committed-minus-applied lag (entries) allowed for "
    "linearizable-read RPCs.");

DEFINE_string(
    braft_opnet_substrate_manager_listen_address,
    "",
    "gRPC listen address for OpNet substrate manager service.");
DEFINE_string(
    braft_opnet_substrate_node_listen_address,
    "",
    "gRPC listen address for OpNet substrate node service.");

namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate {

absl::Status validateSnapshotTriggerFlags() {
  if (FLAGS_braft_opnet_substrate_snapshot_entry_interval < 0) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_snapshot_entry_interval must be >= 0, got ",
        FLAGS_braft_opnet_substrate_snapshot_entry_interval));
  }
  if (FLAGS_braft_opnet_substrate_snapshot_min_spacing_s < 0) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_snapshot_min_spacing_s must be >= 0, got ",
        FLAGS_braft_opnet_substrate_snapshot_min_spacing_s));
  }
  return absl::OkStatus();
}

absl::Status validateCampaignHoldFlags() {
  if (FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries < 0) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_campaign_hold_apply_lag_entries must be >= 0, "
        "got ",
        FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries));
  }
  if (FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms < 0) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_campaign_hold_election_timeout_ms must be >= 0, "
        "got ",
        FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms));
  }
  if (FLAGS_braft_opnet_substrate_campaign_hold_apply_lag_entries == 0) {
    return absl::OkStatus();
  }
  // BraftNode leaves braft's clock drift at its default.
  const int minimumHoldMs = lumesof::braft_utils::minimumCampaignHoldTimeoutMs(
      FLAGS_braft_opnet_substrate_raft_election_timeout_ms,
      lumesof::braft_utils::braftDefaultMaxClockDriftMs());
  if (FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms <
      minimumHoldMs) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_campaign_hold_election_timeout_ms (",
        FLAGS_braft_opnet_substrate_campaign_hold_election_timeout_ms,
        ") must be at least ", minimumHoldMs,
        " ms with braft_opnet_substrate_raft_election_timeout_ms ",
        FLAGS_braft_opnet_substrate_raft_election_timeout_ms,
        ", so a held replica campaigns after a caught-up one (substrate "
        "design §7.2)"));
  }
  if (braft::FLAGS_raft_enable_leader_lease) {
    return absl::InvalidArgumentError(
        "the campaign hold (braft_opnet_substrate_campaign_hold_apply_lag_"
        "entries > 0) requires --raft_enable_leader_lease=false: with braft's "
        "leader lease on, a held replica withholds its vote (substrate design "
        "§7.2). Set braft_opnet_substrate_campaign_hold_apply_lag_entries=0 "
        "to run with the lease");
  }
  return absl::OkStatus();
}

absl::Status validateTestonlyApplyDelayFlag() {
  if (FLAGS_braft_opnet_substrate_testonly_apply_delay_micros < 0) {
    return absl::InvalidArgumentError(absl::StrCat(
        "braft_opnet_substrate_testonly_apply_delay_micros must be >= 0, got ",
        FLAGS_braft_opnet_substrate_testonly_apply_delay_micros));
  }
  return absl::OkStatus();
}

}  // namespace lumecode::lumeflow::runtime::v1::opnet::braft_opnet::substrate
