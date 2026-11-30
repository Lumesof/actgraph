#include "lumecode/actgraph/runtime/v1/opnet/braft_opnet/state_machine/braft_opnet_state_machine_flags.h"

DEFINE_int32(
    braft_opnet_state_machine_message_id_tombstore_capacity,
    8192,
    "Per-queue message_id tombstone capacity for epoched enqueue dedup.");

DEFINE_int32(
    braft_opnet_state_machine_scatter_receipt_capacity,
    8192,
    "Per-scatterer scatter receipt capacity for epoched scatter replay recognition. "
    "Bounds recognition by scatter count rather than by elapsed time; a replay "
    "arriving after the horizon creates a second fanout.");

DEFINE_int32(
    braft_opnet_state_machine_gatherer_child_outcome_capacity,
    8192,
    "Per-gatherer terminal child outcome capacity for epoched reply "
    "classification. Bounds recognition by completed or expired child count "
    "rather than by elapsed time.");

DEFINE_int32(
    braft_opnet_state_machine_max_delivery_attempts,
    0,
    "Maximum deliveries of one message before the queue drops it. 0 means no "
    "cap. The leader copies this value into every dequeue it replicates, so "
    "the value in effect is the one held by the current leader; run the same "
    "value on every replica.");

DEFINE_uint64(
    braft_opnet_state_machine_promise_max_live_roots_per_namespace,
    65536,
    "Maximum Promise roots in one namespace, retired roots not yet reclaimed "
    "included. The leader copies it into each Promise command. 0 disables "
    "the limit.");

DEFINE_uint64(
    braft_opnet_state_machine_promise_max_inline_outcome_bytes,
    4096,
    "Maximum inline Promise outcome size; a larger outcome needs a blob "
    "reference. The leader copies it into each Promise command. 0 disables "
    "the limit.");

DEFINE_uint64(
    braft_opnet_state_machine_promise_max_outstanding_tasks_per_namespace,
    65536,
    "Maximum task deliveries in a namespace task queue. The leader copies it "
    "into each Promise command. 0 disables the limit.");

DEFINE_uint32(
    braft_opnet_state_machine_promise_maintenance_budget_per_tick,
    256,
    "Maximum Promise roots reclaimed by one maintenance tick. The leader "
    "copies it into each maintenance tick. 0 disables the limit.");

DEFINE_uint64(
    braft_opnet_state_machine_promise_max_outstanding_calls_per_namespace,
    65536,
    "Maximum CALL roots in one namespace that are not terminal. The leader "
    "copies it into each Promise command. 0 disables the limit.");

DEFINE_int32(
    braft_opnet_state_machine_promise_reclaimed_root_capacity,
    8192,
    "Per-namespace reclaimed Promise root id capacity for each of the two "
    "tombstone epochs. Each replica reads its own value.");

DEFINE_uint64(
    braft_opnet_state_machine_kv_max_value_bytes,
    1048576,
    "Maximum value size of one key of a declared KV store, sized to hold the "
    "largest value an operator stores in one KV key. The leader copies it "
    "into each KV write. 0 means the hard ceiling (3 MiB).");

DEFINE_uint64(
    braft_opnet_state_machine_kv_max_keys_per_store,
    100000,
    "Maximum keys in one declared KV store of one Promise namespace. The "
    "leader copies it into each KV write. 0 means the state machine's hard "
    "ceiling (1048576).");

DEFINE_uint64(
    braft_opnet_state_machine_kv_max_key_bytes,
    512,
    "Maximum key size in a declared KV store. The leader copies it into each "
    "KV write. 0 means the state machine's hard ceiling (4096).");

DEFINE_uint64(
    braft_opnet_state_machine_kv_max_list_page_bytes,
    2097152,
    "Total key and value bytes after which a declared KV list page ends early "
    "and returns a continuation token; a page always holds at least one entry "
    "(default 2 MiB, below gRPC's 4 MiB message default with headroom for "
    "framing). A leader read, so each replica reads its own value. 0 disables "
    "the bound.");
