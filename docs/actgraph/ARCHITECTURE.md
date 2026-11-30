# ActGraph Architecture

Version: runtime/v1 snapshot (generated from repository state on 2026-03-28)
Audience: ActGraph users integrating with ActGraph
Scope: cluster architecture, runtime lifecycle semantics, and operational behavior

## 1. Purpose And Scope

ActGraph is a distributed runtime, and ActGraph users usually see only a narrow part of it: the control surface.
That is practical for day-to-day usage, but it can be limiting when you need to debug startup latency, reason about cancellation behavior, or understand why a job is accepted but does not start immediately.
This document is written to close that gap.
It explains the internal runtime model that drives cluster behavior.

The guide is intentionally layered.
You should be able to start from an application-level use case, then drill into the exact service interactions, data model constraints, and lifecycle transitions that make the behavior predictable.
The goal is for ActGraph users and platform engineers to be able to design around ActGraph semantics without reverse-engineering implementation details from source code.

This document explains the system architecture that turns a submitted directed graph into running operators and message flow.

This is intentionally not just an endpoint reference.
It is an end-to-end runtime model with explicit state transitions, dependency boundaries, and operational responsibilities.
You can use it as both an onboarding document and a production operations reference.

ActGraph deployments are organized as ActGraph clusters.
A cluster is typically deployed as a Kubernetes environment that hosts the core control-plane services required to accept, schedule, launch, and supervise jobs.
Local development is commonly done with Minikube-based local clusters, while production clusters are expected to be cloud-hosted and production-grade.

A key architectural point is that operator workloads are not executed inside the control-plane pods.
Executor Controller allocates and manages execution resources separately from the control-plane processes: in a production cluster it launches each operator and its sidecar as its own Kubernetes workload in a dedicated operator namespace.
ActGraph users reach a cluster through its cluster API -- one HTTP base URL served by the `cluster-api` gateway, which the SDK's `Client` talks to -- and the gateway calls Flow Server, which orchestrates these dependencies on your behalf.

## 2. Reader Guide

If you want a quick path:

1. Read Section 3 (core concepts).
2. Read Section 4 (topology and major components).
3. Read Section 6 (job lifecycle).
4. Read Section 8 (sidecar architecture).
5. Read Section 10 (synchronous bridge architecture).

If you are implementing operators, also read Section 8 (sidecar architecture) and Section 9 (message model).

## 3. Core Concepts

### 3.1 Cluster

An ActGraph cluster is a deployment of cooperating runtime services:

- Flow Server (`flow-server`): Flow Server is the control-plane entrypoint and orchestration brain. It accepts jobs, coordinates job creation and launch, tracks lifecycle status, and drives cancellation/teardown workflows through peer services.
- OpNet Server (`opnet-server`): OpNet Server manages ActGraph's durable connectivity substrate. It provisions controllers, links, and node connectivity so directed-graph edges become concrete runtime channels.
- Executor Controller (`executor-controller`): Executor Controller manages executor lifecycle and workload launch. It is responsible for creating execution slots, launching operator workloads, reporting status, and tearing workloads down.
- Config Query Server (`config-query-server`): Config Query is a read-only configuration authority for cluster services. It provides validated configuration keys used during bootstrap, bridge discovery, endpoint wiring, and operational policy lookup.
- [Optional] RPC OpNet Bridge replicas (`rpc-opnet-bridge`): RPC bridge replicas provide high-availability request/response adaptation for synchronous jobs. They inject requests into directed-graph ingress and collect egress responses with replica coordination and failover behavior.
- Database: all in-cluster services rely on persistent state. Local clusters usually use in-memory databases for fast development loops, while cloud clusters typically use durable CockroachDB deployments.

In practical terms, this cluster is the full runtime control plane for a set of directed-graph jobs.
Flow Server implements the job lifecycle the cluster API exposes, but job execution semantics depend on all of these peers being reachable and healthy.
The services are intentionally split so that scheduling, network substrate management, config publication, artifact lookup, and bridge orchestration can evolve independently.

All services running inside the cluster need a database.
Local ActGraph clusters use in-memory database configurations for fast bring-up and iteration, while cloud-based clusters rely on durable CockroachDB instances for persistence and restart continuity.
An important consequence is that local clusters lose historical job state when torn down, while cloud clusters can retain historical run data across restarts and rollouts.

Although these services run in-cluster, the actual operator code path is externalized through executor lifecycle management.
That separation is important: control-plane service availability and operator compute placement are coupled by APIs, not by in-process runtime embedding.

### 3.2 Job

A job is one submitted directed-graph instance.
It is identified by `job_id`.
Its lifecycle is managed by Flow Server state in CRDB.
You can think of a job as the durable contract between your control client and the cluster: once accepted, it can be queried, started, cancelled, and audited through status transitions.

### 3.3 Directed Graph (DG)

A directed graph (DG) describes:

- operators (name, image, ports, instance policy)
- links (source operator/port, destination operator/port, payload type, link type)

The DG is both a topology and a policy document.
It tells ActGraph what to run, how nodes are connected, and what payload semantics should be enforced at boundaries.
`instance policy` sets how many operator instances are launched for that job.
The current runtime requires equal positive minimum and maximum and launches that fixed count.
The [operator scaling design](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#3-submitted-policy) makes the policy a range (`0 ≤ min ≤ max`, `max ≥ 1`, explicit zero allowed) that Flow Server scales within while the job is `STARTED`; it is designed, not built.

### 3.4 Operator

An operator is user logic packaged in an OCI (Docker-compatible) image and hosted through a sidecar.
ActGraph users implement operators by subclassing the Python `Operator` base class.
Operators are where business semantics live, while ActGraph runtime services provide orchestration, connectivity, and lifecycle guarantees around those operator processes.

An operator may declare named KV stores (`@operator_ports` `kv` section): durable key-value state in OpNet that all its replicas share, read linearizably and written by create-if-absent, compare-and-set and versioned delete, snapshotted and deleted with the job. Only the operator's sidecar holds a store's handle; operator code names the store. See [Declared KV Stores](WRITING_AN_ACTGRAPH_APPLICATION.md#31-declared-kv-stores).

### 3.5 Port

A port is an operator endpoint.
Port direction semantics are:

- `INGRESS`: receives data from upstream operators or external injection paths.
- `EGRESS`: publishes data to downstream operators or external collection paths.

Port direction is not only documentation; it drives validation and link-shape legality.
For example, each topology-declared link between operators must connect its producer egress ports to one consumer ingress port with compatible payload type metadata, while an operator need not declare any `INGRESS` or `EGRESS` port at all: a tool operator may declare only `SERVICE` (and `CALL`) ports.
Mislabeling port direction is one of the most common causes of directed-graph validation errors.

Two more directions carry durable calls between operators: a `CALL` port on the caller and a `SERVICE` port on the callee, each with a request and a response payload type. A `CALL` link (a call edge) joins one or more `CALL` ports to exactly one `SERVICE` port; every `CALL` and `SERVICE` port must be on exactly one call edge, and never on a topology-declared link. A call is a pair of linked Promise roots in the job's OpNet state machine, delivered on the `SERVICE` port's call queue and answered by the callee's sidecar, so it survives redelivery and crashes. A tool operator is isolated by its workload identity only in the MVP: untrusted or model-generated code must not run as a tool. See [Tool Operators And Durable Calls](WRITING_AN_ACTGRAPH_APPLICATION.md#30-tool-operators-and-durable-calls).

The DAG's external entry and exit points are declared via `dag_ingress` and `dag_egress` fields on the `Dag` message (each is an `OperatorPortIdentifier` naming an operator and port). The flow server uses these to classify ports internally for bridge and injection routing — callers do not need to set bridge-specific port directions.

### 3.6 Link Types

- `REGULAR`: one producer and one consumer
- `SYNC_INJECTOR`: external ingress into a sync graph entry point (use with `graph_type=SYNC`)
- `ASYNC_INJECTOR`: external ingress into an async graph entry point (use with `graph_type=ASYNC`)
- `SYNC_RETRIEVER`: external egress from a sync graph output
- `CALL`: a call edge from one or more `CALL` ports to one `SERVICE` port (see Section 3.5)

Choosing the right link type is what determines whether traffic enters from external producers, flows internally between operators, or exits through bridge-compatible egress paths.

### 3.7 Graph Type and Synchronous vs Asynchronous Job Type

Each DAG carries an explicit `graph_type` field (`SYNC` or `ASYNC`). The flow server enforces that link types are consistent with the declared graph type:

- Synchronous graph (`graph_type=SYNC`):
  - `app_id` is present
  - exactly one `SYNC_INJECTOR` link
  - exactly one `SYNC_RETRIEVER` link
- Asynchronous graph (`graph_type=ASYNC`):
  - uses `ASYNC_INJECTOR` for external injection
  - `SYNC_RETRIEVER` links are not allowed
  - external injection also possible via `InjectMessage` once STARTED

This distinction is foundational for ActGraph user API design.
Synchronous jobs are built around request/response expectations, while asynchronous jobs are built around eventual downstream processing.

### 3.8 OpNet Substrate

OpNet is the connectivity and health-monitoring mesh that acts as the nervous system of ActGraph jobs.
OpNet is an API layer and can have multiple concrete implementations.
OpNet substrate defines that concrete implementation for a cluster, and control-plane components must agree on it.
This is one reason ActGraph can keep a stable high-level architecture and API while adapting to different environments by swapping substrate-specific components.
Current examples include gRPC-based and GCP Pub/Sub-based OpNet substrates.

## 4. Architecture Overview

This section gives the systems view before diving into API-level detail.
The diagrams are intended to answer two questions quickly:
first, which services participate in each ActGraph user operation;
second, where state is persisted versus where work is executed.
When you read later lifecycle sections, map each step back to these topologies.

### 4.1 High-Level Topology

<br>

<p align="center">
  <img src="./diagrams/4_1_high_level_topology.svg" alt="4.1 High-Level Topology UML diagram" />
</p>

<br>

Source: [`4_1_high_level_topology.puml`](./diagrams/4_1_high_level_topology.puml)

### 4.2 Typical Cluster Bootstrap Topology

<br>

<p align="center">
  <img src="./diagrams/4_2_cluster_bootstrap_topology_in_demo.svg" alt="4.2 Typical Cluster Bootstrap Topology UML diagram" />
</p>

<br>

Source: [`4_2_cluster_bootstrap_topology_in_demo.puml`](./diagrams/4_2_cluster_bootstrap_topology_in_demo.puml)

### 4.3 Why Multiple Services Exist

Flow Server is intentionally thin in direct execution duties.
It coordinates.
The other services specialize:

- OpNet Server manages controller/link/node abstractions and substrate-specific operations.
- Executor Controller owns operator workload lifecycle.
- Config Query Server provides strongly validated, read-only exported config contract.
- RPC Bridge replicas provide request/response semantics for bridge-enabled synchronous jobs.

This separation lets each subsystem evolve independently while Flow Server keeps ActGraph user API stable.
It also lets ActGraph keep a consistent API while replacing substrate-specific components in cloud/platform-specific environments.

## 5. Service Roles In Detail

### 5.1 Flow Server

Flow Server is the orchestration brain of the cluster.
It is the only control-plane API most ActGraph users need to call directly, and it translates those requests into staged operations across storage, OpNet, and executor services.
Flow Server is also the authority for lifecycle state transitions, so it is the source of truth for what a job currently means operationally (`SUBMITTED`, `CREATED`, `STARTED`, `CANCEL_PENDING`, and terminal statuses).
At a high level, it validates jobs, persists their state, coordinates creation/start/cancel orchestration, and exposes job-facing operations such as submit, status, start, cancel, and async injection.
Scaling operator instances within their policy range and healing failed instances are specified by the [operator scaling design](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#10-reconciliation-and-recovery) (designed, not built).

### 5.2 OpNet Server

OpNet is the durable connectivity and control substrate for operators.
OpNet Server manages that substrate for the cluster: it allocates controller state, materializes links, provisions node connectivity, and tracks health signals used by higher-level orchestration logic.
If Flow Server is the scheduler/orchestrator, OpNet Server is the message-fabric and connectivity manager that makes directed-graph edges real.

### 5.3 Executor Controller

Executors are the runtime engines that actually host operator workloads and sidecars.
Executor Controller manages executor lifecycle end-to-end: reservation, launch, status normalization, and teardown.
This service is the boundary between control-plane intent and real compute execution.

It persists executor metadata, launches workloads through its configured backend, and maps backend runtime signals to standard status enums.

There is one deployable backend: Kubernetes.
Executor Controller renders each operator instance and its sidecar as a Kubernetes workload in the cluster's operator namespace and reads workload status back from the Kubernetes API.
A second, non-deployable backend exists for development only: it runs the same operator images as local subprocesses and Docker containers on the developer's own machine, so a graph can be exercised without a cluster.
That local backend is a development harness, not a cluster deployment mode, and it is never rendered into cluster manifests.

### 5.4 Config Query Server

Config Query Server is a read-only gRPC API backed by a validated manifest bundle.
It is a control-plane dependency that lets services consume shared configuration without embedding environment-specific constants.
In practice, this service is critical for bridge bootstrap, endpoint resolution, and operational target discovery.

### 5.5 RPC OpNet Bridge Replicas

RPC OpNet Bridge is the high-availability request/response edge for synchronous ActGraph jobs.
It maps external RPC-style semantics onto OpNet ingress/egress links and handles replica coordination for delivery and commit behavior.
When ActGraph users build request/response APIs on top of ActGraph, these replicas are the primary path between caller traffic and graph execution.

## 6. End-To-End Lifecycle

This lifecycle model is the most important behavior contract for platform integrations.
Most ActGraph user incidents are not caused by a missing API, but by a mismatch between expected lifecycle timing and actual distributed sequencing.
The sections below make explicit which operations are synchronous, which are asynchronous, and where polling is required.

### 6.1 Lifecycle State Machine

Job status enum includes:

- `JOB_STATUS_UNKNOWN`
- `JOB_STATUS_SUBMITTED`
- `JOB_STATUS_CREATED`
- `JOB_STATUS_READY`
- `JOB_STATUS_STARTED`
- `JOB_STATUS_FINISHED`
- `JOB_STATUS_FAILED`
- `JOB_STATUS_CANCELLED`
- `JOB_STATUS_CANCEL_PENDING`

Observed current runtime behavior:

- primary active path is `SUBMITTED -> CREATED -> STARTED`
- cancellation path is `... -> CANCEL_PENDING -> CANCELLED`
- `READY` is defined in API but not a dominant transition in current code path

Treat these states as orchestration states, not a full per-operator health model.
For example, `STARTED` means launch orchestration completed successfully, not that every business-level condition inside each operator has converged.
If you need deeper readiness semantics, use service-specific health and operator-level signals in addition to Flow status.

State meanings and transition preconditions:

- `JOB_STATUS_UNKNOWN`: placeholder/default value before a durable lifecycle state is set. External callers should not target this as an expected steady state.
- `JOB_STATUS_SUBMITTED`: job row exists and directed-graph payload has been accepted by `SubmitJob`. Preconditions to enter: valid request shape, valid `cluster_id` UUID, directed graph passes validation.
- `JOB_STATUS_CREATED`: create loop has materialized required runtime resources (controller/link/instance metadata). Preconditions to enter: job is claimable by create loop and staged create operations succeed.
- `JOB_STATUS_READY`: enum-defined state reserved for readiness-style flows; currently not a dominant long-lived runtime transition in this implementation.
- `JOB_STATUS_STARTED`: start loop has claimed starter lease and completed launch waves. Preconditions to enter: job is `CREATED`, lease claim succeeds, and operator launches complete without terminal launch error.
- `JOB_STATUS_CANCEL_PENDING`: cancellation requested and accepted for asynchronous teardown. Preconditions to enter: job is in a cancellable non-terminal state and cancel mutation succeeds.
- `JOB_STATUS_CANCELLED`: cancellation finalization has converged. Preconditions to enter: cleanup loop executes teardown/finalization path and marks terminal status.
- `JOB_STATUS_FINISHED`: terminal success state for jobs that complete naturally under their runtime semantics.
- `JOB_STATUS_FAILED`: terminal failure state for non-cancel failure outcomes.

### 6.2 Submit Phase

`SubmitJob` is the contract boundary where an ActGraph user-provided directed graph becomes durable cluster state.
At this phase, no operator execution is launched yet.
The system is validating model correctness and persisting enough metadata to make later create/start work deterministic and retry-safe.

<br>

<p align="center">
  <img src="./diagrams/6_2_submit_phase.svg" alt="6.2 Submit Phase UML diagram" />
</p>

<br>

Source: [`6_2_submit_phase.puml`](./diagrams/6_2_submit_phase.puml)

Important submit-time checks:

- `owner` must be provided.
- `cluster_id` must be valid UUID string.
- Directed graph must parse and validate via `LumeFlow(...).validate(...)`.
- Job type constraints must match `app_id` and link types.

If submit succeeds, the returned `job_id` is durable identity and should be treated as your canonical handle for all follow-up operations.
Do not infer launch success from submit success; creation and starting are separate lifecycle stages.

### 6.3 Create Loop Phase

Flow Server runs an internal create loop task.
It periodically claims stale `SUBMITTED` rows and `CANCEL_PENDING` rows.

This loop is intentionally asynchronous so API throughput is not coupled to full resource materialization latency.
As a result, the correct ActGraph user behavior after submit is to poll for progression rather than immediately calling start in a tight loop.
The SDK does this for you: `async_startJobWhenReady` (and `async_submitJob(..., startJob=True)`) polls the job's status every 0.5 s, starts it once it is `CREATED`, and returns once it is `STARTED`, within the caller's budget (60 s by default).
The cluster API runs no such loop itself: its submit, start, status, cancel and delete routes are one Flow Server call each, and each is bounded only by the deadline its caller sends (`X-Lumesof-Timeout-Ms`, the SDK `Client`'s `timeout_seconds`).

For `SUBMITTED` it runs staged setup:

1. create/reuse OpNet controller
2. persist operators
3. create links and persist link metadata
4. create operator instances/executors
5. mark job `CREATED`

For `CANCEL_PENDING` it runs finalization/teardown and marks `CANCELLED`.

Under the [operator scaling design](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#4-capacity-readiness-and-startup) (not built), create materializes a slot for every index up to each operator's maximum, and a zero-minimum operator gets durable ingress but no node or executor.

The same periodic loop serving both creation and cancel finalization is why cancellation can appear delayed under heavy submit load.
That is expected behavior unless deployment configuration explicitly allocates independent workers.

### 6.4 Start Phase

Start is explicit RPC (`StartJob`) and requires job in `CREATED`.
Flow Server claims a start lease, loads launch plan, and launches operators level-by-level.

The start lease is a correctness guard against duplicate starters and split-brain launch attempts.
If you see failed-precondition responses around start, it usually indicates lease contention, stale caller assumptions about status, or missing persisted create outputs.

<br>

<p align="center">
  <img src="./diagrams/6_4_start_phase.svg" alt="6.4 Start Phase UML diagram" />
</p>

<br>

Source: [`6_4_start_phase.puml`](./diagrams/6_4_start_phase.puml)

Launch ordering detail:

- Operators are launched BFS by graph depth from entrypoint.
- Operators in same BFS level launch concurrently (bounded by config).
- Lease is refreshed after each level.
- Any launch failure yields gRPC error and prevents marking `STARTED`.

Under the [operator scaling design](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#4-capacity-readiness-and-startup) (not built), a job becomes `STARTED` once every positive minimum is running and every zero-minimum operator has routable durable ingress, so an all-zero graph starts with no operator Pods.

This ordering means graph depth affects startup latency.
Wide levels can launch in parallel, while deep chains enforce serial waves.
ActGraph users with strict startup timing goals should design directed-graph topology with launch depth in mind.

### 6.5 Run Phase (Message Flow)

Two dominant paths:

- synchronous bridge calls (via rpc bridge)
- asynchronous direct injection (`InjectMessage`)

From an ActGraph user perspective, these are two different product modes.
Synchronous bridge mode is request/response and usually tied to `app_id`, while asynchronous mode is fire-and-observe and usually tied to external producers.
The graph may look similar in both modes, but ingress/egress contracts and error handling expectations are different.

### 6.6 Cancel Phase

`CancelJob` is request-to-mark operation.
It usually sets `status=CANCEL_PENDING` and stores optional reason.

Cancellation is intentionally split into a fast acknowledgement phase and a slower teardown phase.
That split keeps `CancelJob` responsive under load, but it also means callers must keep polling until terminal status is reached.

Later, create loop finalization does resource teardown:

- clear controller references
- delete operator/link rows
- destroy executors
- destroy OpNet controller resources
- mark job `CANCELLED`

Because external destroy operations are best-effort distributed calls, finalization logic must be idempotent.
Repeated cancel requests are therefore expected to converge, not to produce duplicate destructive behavior.

### 6.7 Teardown Semantics

Cancel finalization is best effort for external destroys.
The runtime still converges job state to `CANCELLED` when finalization path runs.

For ActGraph user automation, this means the stable contract is status convergence, not guaranteed immediate destruction of every external resource in a single pass.
If your compliance model needs stronger teardown attestations, layer explicit executor/controller inventory checks after cancellation reaches terminal state.

## 7. Dependency Contracts

Although ActGraph users mainly call Flow Server, understanding these contracts helps explain startup behavior and error surfaces.
A Flow API failure can reflect an upstream dependency contract violation even when the Flow API payload itself is valid.

### 7.1 Config Query Contract

Flow runtime depends on exported keys.
In demo, the contract includes:

- `cluster.id`
- `cluster.config_service.url`
- `cluster.control_namespace`
- `opnet.operator_target`
- `opnet.substrate.node_control_target`
- `opnet.substrate.data_plane_target`
- `executor.type`
- `executor.kubernetes.*`
- `otel.operator_log_level`

Only `cluster.id` and `cluster.config_service.url` are *required* exports.
The rest are read where present, and a missing one fails the path that needs it rather than the whole
snapshot.

The two log-target keys that used to be in this list -- `otel.lumeflow_logs_target` and
`otel.operator_logs_target` -- are **deleted**, along with the two in-cluster OTEL collectors they
addressed. Nothing resolves them any more. `otel.operator_log_level` survives because it is a level and
not an address: Flow Server reads it as the fallback for the launched sidecar's log level.

`rpc_bridge.grpc_replicas` is validated by the snapshot builder but is not emitted by any cluster
component today, so it is forward-looking rather than part of the live contract.

If these keys are missing or malformed, startup paths fail before operator launch.
For production rollouts, validating config manifests should be part of cluster preflight checks.

### 7.2 OpNet Contract

Flow Server requires OpNet manager to support:

- `CreateController`
- `CreateLinks`
- `CreateNodes`
- `DestroyControllerResources`
- `InjectMessageIntoLink`

Operator sidecars require OpNet node plugin integration for producer/consumer binding and ack.

From an API consumer perspective, OpNet is an internal dependency.
From an operations perspective, it is the execution fabric for all message movement, so OpNet health is directly tied to data-plane behavior after jobs start.


## 8. Operator Sidecar Architecture (Not ActGraph user API)

This section is included to help ActGraph users reason about behavior, not to encourage direct sidecar coupling.
Understanding sidecar responsibilities clarifies why certain operator APIs exist and why stream-level failures appear in specific ways.

### 8.1 Why Sidecar Exists

The sidecar decouples operator application runtime from transport/runtime integration concerns:

- OpNet transport binding
- stream relay and ack behavior
- heartbeat and node registration
- optional container launch wrapper

Without this split, every operator implementation would need to re-implement transport and lifecycle integration concerns.
The sidecar centralizes those concerns so operator code stays focused on business logic.
In practice, sidecars provide data-plane connectivity and operational resilience while exposing an easy-to-consume dispatch/publish interface for operator code.

### 8.2 Sidecar Topology

<br>

<p align="center">
  <img src="./diagrams/11_2_sidecar_topology.svg" alt="11.2 Sidecar Topology UML diagram" />
</p>

<br>

Source: [`11_2_sidecar_topology.puml`](./diagrams/11_2_sidecar_topology.puml)

### 8.3 Stream Model

Two gRPC streams are opened between operator and sidecar:

- publish stream
- ack/delivery stream

Sidecar and operator runtime use relay loops for:

- fetching inbound deliveries
- invoking handler dispatch
- forwarding outbound publishes
- propagating ack/nack errors

These relay loops are where backpressure and delivery semantics are enforced.
If you troubleshoot message delays, inspect this stream path in addition to application handler latency.

### 8.4 Heartbeat Model

Sidecar periodically emits OpNet controller heartbeats.
Heartbeat responses may carry result states used for operator/node lifecycle signals.

Heartbeat behavior is a control signal, not application payload flow.
Do not use heartbeat timing as a substitute for business-level success/failure semantics.

The heartbeat stays unary and health-only; scaling demand comes from OpNet, not from heartbeats.
The [operator scaling design](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#13-heartbeat-and-history-retention) (not built) adds a latest-heartbeat row per node for health reads and shortens raw history retention.

## 9. Message Model

The message model is the compatibility contract between producers, operators, sidecars, and bridge paths.
If payload metadata is inconsistent, failures can surface late (at dispatch/unpack time), so strongly typed construction is recommended.

### 9.1 `OpNetMessage`

Fields:

- `message_context`
- `payload_type`
- `payload`

### 9.2 `MessageContext`

Fields:

- `trace_id`
- `bridge_link_refs[]`
- `deadline_ts` (unix microseconds)

### 9.3 Trace Semantics

`trace_id` is used for end-to-end request correlation.
Bridge runtime uses internal `bridge_trace_id` values mapped onto `trace_id`.

ActGraph users should preserve trace identifiers through their own observability stack when possible.
That makes it much easier to connect API calls, bridge sessions, and operator logs into a single incident timeline.

Trace identity is not message identity. `trace_id` is observability metadata:
it is preserved end to end, but no transport layer correlates on it. Queues,
gatherer tickets, and duplicate detection all key on message IDs. One trace ID
can legitimately cover many messages, which is exactly why it cannot serve as a
correlation key.

### 9.3.1 Message Identity And Replay

The sidecar hands the operator one delivery per ingress port at a time and
does not dequeue that port's next delivery until the current one is acked or
nacked, so a waiting delivery's ack window never runs down while a handler
runs. Gather deliveries do not pass through this buffer.

To make that safe, outputs an operator publishes during ingress or gather
dispatch are assigned **deterministic output slots** rather than fresh
identities per attempt. The slot is derived from the invocation's input message
ID, the output port name, and a per-port emission sequence. Replaying the same
invocation with the same call ordering reproduces the same output IDs, so OpNet
recognizes the second attempt's outputs as duplicates rather than delivering
them twice.

Consequences worth knowing:

- Two outputs assigned to one slot are substitutable. Payload bytes are never
  compared, so an operator that produces different bytes on replay is still
  correct.
- Scatter fanout is one atomic logical operation. A repeated scatter identity creates no
  new tickets, enqueues no children, and does not extend the gatherer deadline.
- Gatherer child replies have their own bounded terminal outcomes. An exact
  replay of a completed reply is duplicate success; a late reply for an expired
  ticket is obsolete and is discarded so it cannot poison the branch operator;
  an unknown child token remains an error.
- Duplicate detection is bounded, not permanent. OpNet recognizes duplicates for
  a bounded number of recent messages per queue, so this is at-least-once
  delivery with bounded deduplication, not exactly-once execution.
- Deterministic output identities say nothing about external systems. An
  operator that calls an outside API must pass its own idempotency key, for
  which the current delivery's message ID is the natural choice.

### 9.4 Deadline Semantics

`deadline_ts` is carried through message flow. OpNet drops a message whose
`deadline_ts` has passed when it would next hand the message to a consumer,
or when the message's ack window expires while it is pending. A dropped
message is counted in the queue's `expired_drop_count` stat. A message with
no `deadline_ts` has no time limit.
When the substrate's maximum delivery attempts is set, a message that has
been delivered that many times is dropped at the next dequeue instead of
delivered, and counted in `attempt_cap_drop_count`. The substrate's own default is no maximum.
Every cluster deployed through the cluster code gets a maximum of 10 unless
the deploy request or the lumectl flag `--substrate-max-delivery-attempts`
says otherwise.
A gather delivery inherits the deadline of the scatter request that created it.
A sync call puts its resolved deadline, the explicit one when given and
otherwise now plus its timeout (60 s by default), on the request as
`deadline_ts` and on the queue message as `deadline_unix_micros`, so a request
whose caller already timed out is dropped instead of run.

A handed-out message is held for a lease (10 s, the cluster's
`OPNET_DELIVERY_LEASE_MS`). The process doing the work renews it: the operator
SDK every lease/3 from receipt to its final ack or nack, the gateway's sync
client while it stores a reply. The sidecar never renews or acks on its own.
A holder that dies stops renewing, so its messages are redelivered within one
lease; at a message's deadline the SDK stops renewing and cancels its handler,
and the message is nacked and dropped. A new substrate leader gives every held
message a full lease from its start. See the application guide, section 30.8.

For scatter/gather, the execution deadline and replay-classification horizon are
different. The execution deadline determines when the gatherer abandons the
request. OpNet retains a bounded completed-or-expired child outcome after
removing the active ticket so retries can terminate correctly across failover.
An expired outcome does not claim that the branch output committed. Increasing
the execution timeout can reduce failures during a long leader election, but
does not replace terminal outcome retention.

### 9.5 Payload Type Semantics

`payload_type` is explicit.
This supports typed routing and handler unpack logic.
When bridge request lacks explicit type, bridge runtime may emit custom fallback type metadata.

For production robustness, prefer always setting explicit payload type metadata.
Fallback behavior is useful for compatibility, but explicit typing provides clearer failure diagnostics.

## 10. Synchronous Bridge Architecture

Synchronous bridge mode turns a running directed graph into an RPC-like request/response surface.
This section explains why the bridge exists, how replicas coordinate, and what failover semantics clients should expect.

### 10.1 What Bridge Solves

Flow jobs that act like request/response APIs need:

- ingress mapping by app identity
- response routing to caller
- retries/failover across bridge replicas
- response commit and ack ordering

Bridge provides this over OpNet links plus replica coordination.

Conceptually, the bridge is a protocol adapter: it preserves request/response expectations while the underlying runtime remains message-driven.

### 10.2 Bridge Components

- endpoint client (`RpcOpnetBridgeClient`)
- endpoint service on each replica (`RpcOpnetBridgeEndpointService`)
- peer coordination service (`RpcOpnetBridgePeerService`)
- runtime context resolving replica map and link refs

### 10.3 Bridge Shard Model

- one or more shards
- each shard has one or more replicas
- client chooses shard for request (currently random from shard set)
- client keeps session per shard

Shard-level sessions help spread load and isolate failure domains.
Replica failover within a shard is designed to preserve response retrieval semantics where possible.

### 10.4 Bridge Topology Diagram

<br>

<p align="center">
  <img src="./diagrams/13_4_bridge_topology_diagram.svg" alt="13.4 Bridge Topology Diagram UML diagram" />
</p>

<br>

Source: [`13_4_bridge_topology_diagram.puml`](./diagrams/13_4_bridge_topology_diagram.puml)

### 10.5 Bridge Request Sequence

<br>

<p align="center">
  <img src="./diagrams/13_5_bridge_request_sequence.svg" alt="13.5 Bridge Request Sequence UML diagram" />
</p>

<br>

Source: [`13_5_bridge_request_sequence.puml`](./diagrams/13_5_bridge_request_sequence.puml)

### 10.6 Bridge Commit Semantics

High-level semantics:

- response delivery to endpoint and endpoint ack define commit progression
- replicas exchange `response_committed` signals
- local message ack is performed when local delivery exists and commit criteria are satisfied

This is why bridge reliability depends on both endpoint delivery and peer coordination.
A response can be produced but still not considered fully committed until replica-level criteria are met.

### 10.7 Bridge Failover Semantics

If active replica connection breaks while waiting:

- client rotates to next replica in shard
- client may fetch response by existing `bridge_trace_id`
- if available, response is returned without replaying external request semantics

Clients should implement failover-aware timeout budgets.
Overly short timeouts can force unnecessary retries and reduce effective availability.

### 10.8 Bridge Config Contract

Bridge replica map is read from config query key:

- `rpc_bridge.grpc_replicas`

Each entry defines:

- `replica_id`
- `shard_index`
- `endpoint_address`

## 11. Asynchronous Injection Architecture

Asynchronous mode is the simplest way to feed long-running flows with external events.
Unlike synchronous bridge mode, there is no request/response completion contract at the ingress call boundary.
`InjectMessage` acknowledges ingestion intent, while downstream outcomes are observed through logs, sinks, or operator outputs.

### 11.1 When To Use InjectMessage

Use `InjectMessage` for asynchronous jobs: those whose DAG has no `SYNC_INJECTOR` or `SYNC_RETRIEVER` link. Every job carries an `app_id`; it does not decide the job type.

### 11.2 Preconditions

`InjectMessage` checks:

- job exists
- status is `STARTED`
- job type is `ASYNCHRONOUS`
- persisted injector link ref exists

If these checks fail, the caller should usually treat the error as a lifecycle sequencing issue, not a transient transport glitch.

### 11.3 Injection Sequence Diagram

<br>

<p align="center">
  <img src="./diagrams/14_3_injection_sequence_diagram.svg" alt="14.3 Injection Sequence Diagram UML diagram" />
</p>

<br>

Source: [`14_3_injection_sequence_diagram.puml`](./diagrams/14_3_injection_sequence_diagram.puml)

## 12. Job Creation And Launch Internals

This section is architecture detail to help ActGraph users reason about runtime behavior under load or failure.
It is especially useful when diagnosing why submit succeeded but start is delayed, or why launches fail in bursts under scale.

### 12.1 Create-Flow Stages

For each claimed submitted job:

1. parse + validate directed graph
2. create or reuse OpNet controller
3. persist operator rows
4. create OpNet links and persist link rows
5. persist injector link ref on job row (if injector exists)
6. create executor rows / operator instance rows
7. mark `CREATED`

### 12.2 Link Materialization

Flow Server converts each directed-graph link into an OpNet link via OpNet manager `CreateLinks`.
For injector links, Flow Server persists a resolved `link_ref` for future ingress operations.

Persisting injector references early decouples later ingress API calls from repeated graph traversal and link discovery.

### 12.3 Launch Materialization

Start path obtains:

- substrate
- operator instance rows with executor ids
- BFS operator order

It then sends `LaunchRequest` per operator instance via Executor Controller.

### 12.4 Parallelism Control

Configurable knobs:

- `start-job-launch-max-parallelism`
- `create-executors-max-parallelism`
- `cancel-job-destroy-max-parallelism`

These controls trade throughput against dependency pressure.
Aggressive parallelism can reduce latency but may increase failure probability when downstream services are near capacity.

### 12.5 Lease And Race Handling

Start path uses `job_starter_id` and `job_starter_ts` lease checks.
Only one starter can claim a `CREATED` job at a time.
Lease is refreshed after each BFS level.

Lease refresh is a practical split-brain prevention mechanism.
If refresh fails unexpectedly, start should abort rather than risk duplicate launch work.

### 12.6 Failure Modes In Start Path

- missing substrate -> failed precondition
- missing operator instance rows -> failed precondition
- executor launch unavailable -> unavailable
- lease refresh mismatch -> failed precondition

## 13. Cancellation And Teardown Semantics

Cancellation in distributed systems is a convergence process, not an immediate global stop.
This section documents the contract so callers know which part is synchronous acknowledgement and which part is asynchronous cleanup.

### 13.1 Cancel Request Semantics

`CancelJob` is intentionally fast:

- sets status to `CANCEL_PENDING` for cancellable states
- returns promptly
- deeper teardown is asynchronous

Because the request is fast by design, clients must not assume resources are already gone when the call returns.

### 13.2 Finalization Path

Create loop finalization for `CANCEL_PENDING`:

1. clear controller/substrate references
2. gather executor ids
3. delete operator/link/resource rows
4. destroy executors (best effort, bounded concurrency)
5. destroy OpNet controller resources (if safe)
6. mark `CANCELLED`

Every step should be safe to retry.
Transient dependency errors should delay convergence, not permanently wedge cancellation.

### 13.3 Cancellation Sequence Diagram

<br>

<p align="center">
  <img src="./diagrams/16_3_cancellation_sequence_diagram.svg" alt="16.3 Cancellation Sequence Diagram UML diagram" />
</p>

<br>

Source: [`16_3_cancellation_sequence_diagram.puml`](./diagrams/16_3_cancellation_sequence_diagram.puml)

### 13.4 ActGraph User Guidance

Because cancel finalization is asynchronous, polling should continue until a terminal status is observed.
For automation pipelines, use bounded polling windows and explicit escalation paths if a job remains `CANCEL_PENDING` longer than your expected operational timeout window.

## 14. Observability And Operations

Observability in ActGraph spans control-plane services, bridge replicas, and operator workloads.
The runtime emits useful telemetry, but extracting actionable signals requires connecting status progression, launch events, and message-path latency.

### 14.1 Health Probes

Core services expose gRPC health (`liveness`, `readiness`).
Kubernetes manifests use readiness/liveness probes for rollout control.

Readiness should be treated as dependency-aware service availability, not just process up/down.
A green pod with broken downstream dependencies can still produce user-visible failures.

### 14.2 Structured Logging

Every process writes **one line of JSON per record to its own stdout or stderr**.
There is no in-cluster log collector and no OTLP export on the cluster path.
On GKE the node log agent ingests container stdout into Cloud Logging; cluster create enables the
`SYSTEM_COMPONENTS` and `WORKLOADS` logging components explicitly rather than inheriting a default.
On a local Minikube cluster there is no log agent, so `kubectl logs` against the Pod is the only surface.

Two record shapes:

- **Python** (Flow Server, Executor Controller, OpNet Server, Config Query Server, and any operator that
  goes through `Operator.runMain`) -- stdout, with top-level `timestamp`, `severity`, `logger`, `message`,
  `service.name`, `service.instance.id`, and every bound structured attribute promoted to its own
  top-level key (`lumesof.job_id`, `lumesof.cluster_id`, `event`, `rpc.method`, and so on).
- **C++** (the OpNet sidecar and the braft substrate) -- stderr, with `timestamp`, `severity`, `message`,
  `file`, `line`, `service.name`, `service.instance.id`. Severities use Cloud Logging's vocabulary, so a
  fatal record reads `CRITICAL`.

This replaced a two-collector model in which the platform services exported to a `lumeflow-otel-collector`
Deployment and operator workloads to an `operator-otel-collector` Deployment. Both are deleted. The
operational consequence is that log retention is now the Pod's: a collector held records exported by Pods
that were already gone, and kubelet does not. Operator Pods are deleted at job teardown, so their records
survive only in Cloud Logging.

`DEBUGGING_AN_ACTGRAPH_APPLICATION_ON_AN_ACTGRAPH_CLUSTER.md` is the operational guide to reading them.

### 14.3 Useful Signals For ActGraph users

- job status progression latency (`SUBMITTED -> CREATED -> STARTED`)
- cancellation convergence (`CANCEL_PENDING -> CANCELLED`)
- launch fanout failures by operator
- bridge response latency and failover counts

These signals are effective because they align with ActGraph user-observable outcomes.
For example, a large increase in `SUBMITTED -> CREATED` latency usually precedes start-time incidents.

### 14.4 Operational Diagram

The diagram below is the log path: which process writes which record shape, on which stream, and which of
the two read surfaces can still reach it.

<br>

<p align="center">
  <img src="./diagrams/20_4_operational_diagram.svg" alt="20.4 Operational Diagram UML diagram" />
</p>

<br>

Source: [`20_4_operational_diagram.puml`](./diagrams/20_4_operational_diagram.puml)

## 15. Security And Boundary Notes

Security and boundary discipline is what keeps ActGraph user APIs stable while internals evolve.
This section clarifies what is intended to be consumed directly versus what should be treated as internal plumbing.

### 15.1 API Boundary

ActGraph user-visible API in this model is the cluster API (the `cluster-api` gateway's `/v1` HTTP routes, which the SDK's `Client` calls) plus operator base-class API.
Flow Server, Config Query and the substrate are runtime architecture dependencies behind the gateway; the SDK dials none of them.

### 15.2 Target Parsing And URI Hygiene

Runtime uses parseTarget conventions for endpoint strings.
Supported forms are constrained to:

- `tcp://host:port`
- `unix:///path`

### 15.3 Registry Credentials

Operator images are pulled by Kubernetes, not by Flow Server, so no ActGraph
service holds registry credentials on the launch path.
The cluster config key `oci_registry.type` selects how that pull is authenticated: in `gcr` mode the operator namespace is given a `gar-pull` image-pull Secret and operator Pods are rendered referencing it, and in `none` mode no pull secret is rendered.

### 15.4 Failure Safety

Many create/start/cancel operations are designed idempotently with DB checks and upsert-like behavior.
Still, ActGraph users should treat API operations as distributed operations with retry/poll loops.

Idempotency reduces risk, but it does not remove the need for disciplined client behavior.
Use correlation IDs and stable retry policies to avoid creating operational ambiguity during incidents.

## 16. Textbook Sequence Walkthroughs

The sequence walkthroughs below are intended for debugging and implementation reviews.
They provide an end-to-end narrative view that complements the contract tables and API field references.

### 16.1 Full Sync Request Path

<br>

<p align="center">
  <img src="./diagrams/23_1_full_sync_request_path.svg" alt="23.1 Full Sync Request Path UML diagram" />
</p>

<br>

Source: [`23_1_full_sync_request_path.puml`](./diagrams/23_1_full_sync_request_path.puml)

### 16.2 Full Async Injection Path

<br>

<p align="center">
  <img src="./diagrams/23_2_full_async_injection_path.svg" alt="23.2 Full Async Injection Path UML diagram" />
</p>

<br>

Source: [`23_2_full_async_injection_path.puml`](./diagrams/23_2_full_async_injection_path.puml)

### 16.3 Full Cancellation Path

<br>

<p align="center">
  <img src="./diagrams/23_3_full_cancellation_path.svg" alt="23.3 Full Cancellation Path UML diagram" />
</p>

<br>

Source: [`23_3_full_cancellation_path.puml`](./diagrams/23_3_full_cancellation_path.puml)

## 17. Known Limits And Behavior Notes

This section captures current behavior and boundaries so ActGraph user teams can design realistic expectations.
If a limitation is material to your use case, treat it as part of the integration contract until a documented runtime change lands.

### 17.1 `Maintain` Has No Production Caller

`Maintain` with `reconcile=true` reconciles every `STARTED` job, tearing a job down to `FAILED` when the job has no `controller_id`, has no materialized operator instances, or has an operator node in terminal failure or reporting an invalid status; with `reconcile=false` it responds `accepted=false`.
No production service calls it.

`Maintain` is removed when Flow Server's internal reconciliation loop takes ownership of `STARTED` jobs ([operator scaling design §10](../architecture/ACTGRAPH_OPERATOR_SCALING_DESIGN.md#10-reconciliation-and-recovery), not built).

### 17.2 `READY` Status Presence

`READY` is present in proto enum and conversions, but current dominant operational path is submit/create/start without a stable long-lived `READY` transition.

### 17.3 Terminal Status Coverage

`List` filters out terminal statuses (`FINISHED`, `FAILED`, `CANCELLED`).
Use `GetJobStatus` for explicit terminal inspection of known job ids.

### 17.4 Bridge Dependency Strictness

Sync bridge behavior requires consistent config/service readiness.
If bridge lookup data is absent or mismatched by substrate, bridge helper APIs fail with precondition/unavailable semantics.

### 17.5 Distributed Retry Reality

Client implementations should include retry with jitter for transient unavailability around:

- initial submit/start windows
- dependency startup windows
- bridge session failover paths

Retries should be bounded and observable.
Unlimited blind retries can mask service health regressions and complicate root-cause analysis.

## 18. ActGraph User Checklist

Use this checklist as a release gate for new flows and major topology changes.
Most avoidable production incidents in distributed orchestration systems come from skipping one of these readiness checks.

### 18.1 Before Submit

- ensure `dag_ingress` is set to the operator/port that receives external input
- ensure `dag_egress` is set for SYNC graphs (identifies bridge output); omit for ASYNC graphs
- ensure link types and direction fields are coherent
- ensure payload type URLs are explicit
- decide sync (`app_id` + `SYNC_INJECTOR`/`SYNC_RETRIEVER` links) vs async (`ASYNC_INJECTOR` link, no `app_id`)

### 18.2 Before Start

- poll until `CREATED`
- ensure dependencies are healthy and reachable (`Flow Server`, `OpNet Server`, `Executor Controller`, `Config Query Server`, and `RPC OpNet Bridge` for synchronous jobs)

### 18.3 During Run

- for async jobs, use `InjectMessage`
- for sync jobs, use bridge client path
- monitor status and logs

Include dependency health in your run-time monitoring, not just application logs.

### 18.4 During Teardown

- issue `CancelJob`
- poll until terminal
- validate cleanup in `List`

## 19. Identity, Delegation, and Federation

Identity, attestation, and authorization are critical for most business logic,
and especially for agentic workflows where agents act on behalf of users,
systems, or organizations. ActGraph hosts different agents across different
operators, so operator-level identity and policy enforcement are core design
goals.

The authoritative design is
[`//lumecode/iam/IDENTITY_FEDERATION_DESIGN.md`](../../lumecode/iam/IDENTITY_FEDERATION_DESIGN.md),
which governs identity, delegation, and federation across services. The
cluster-side component is designed in
[`//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md`](../../lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md).
This section summarizes both; those documents govern, and any change to the
design belongs in one of them.

**Status: partially implemented.** The cluster side is built: the Security Controller, the delegated-token libraries, workload admission and bootstrap, the fake identity authority, and the SDK surface (the governing status table is the identity design's §16). The managed backend pieces — Service Identity Manager and the Capability Token Service — are not started. The OIDC federation services of §19.5 are built but not deployed.

### 19.1 Role boundaries

- The **Security Controller** is the cluster-side identity authority. It holds
  delegated signing authority and mints short-lived tokens locally, without
  calling the backend per token.
- **Service Identity Manager**, in the backend, is the authority that decides
  which key may mint as which identity and for how long. It owns cluster
  registration, bootstrap-token issuance, and delegation-certificate issuance.
- **Cluster Manager** provisions clusters and injects the Security Controller's
  bootstrap credential. It is deliberately not a continuing identity-recovery
  authority: once a cluster's Security Controller is certified, no further
  bootstrap credential is ever issued for that cluster.
- **Flow Server** remains the semantic authority for workload meaning.
- **Executor Control** launches operator workloads but issues no credentials and
  holds no Lumesof identity of its own.

### 19.2 Delegation rather than central issuance

Workload identities belong to continuously running workloads whose tokens are
intentionally short-lived, so routing every mint through a central service would
put it in the data path of every workload. Instead a delegated minter generates
a signing key locally and the backend certifies its public half for one
principal and one bounded interval. The minter then issues tokens locally until
that certificate expires.

User tokens are the exception and stay centrally minted: they are issued
infrequently, and no runtime component should hold a delegated user-token
signing key.

### 19.3 Two authorization edges

Deployment and runtime are governed separately, and the separation is the point:

- `workload.actAs` asks whether a **user** may attach a workload identity to a job.
  Losing it does not stop already-running jobs.
- `workload.mintTokens` asks whether a **Security Controller** may keep obtaining
  signing authority for that identity at runtime. Losing it fails the next
  issuance or refresh.

This gives a customer a way to stop future impersonation without modifying or
deleting the original job.

### 19.4 Bounded expiry instead of revocation

There is no revocation mechanism. Infrastructure delegation certificates last 72
hours and are renewed at their midpoint; workload certificates last six hours.
A compromised key therefore stays usable until it expires — bounded, but real,
and incident response should assume it.

### 19.5 External federation (enterprise)

Identity federation is classified as an enterprise feature. The services that
implement it — `oidc-grpc` and its HTTP frontend `oidc-api`, with OIDC Grants,
inbound token exchange, and both outbound mints — are built and reviewed but
not deployed (status: the OIDC services component design, §14). A Lumesof
service identity exchanges its access token for an OIDC assertion minted
centrally by the backend, which the external provider then exchanges for a
provider-native credential. This yields two independent gates: Lumesof decides
whether the identity may assert to that audience, and the provider decides
whether the assertion may assume the requested role. Central minting is what
makes the feature meterable and is the reason it is gated to a paid tier; the
normative design is `lumecode/iam/LUMESOF_OIDC_DESIGN.md` with the component
design under `lumecode/iam/oidc/`.

## 20. Glossary

The glossary is intentionally concise.
It defines terms exactly as used in this document so architecture discussions remain unambiguous across teams.

- `Cluster API`: the ActGraph user runtime API endpoint, one HTTP base URL served by the `cluster-api` gateway.
- `Flow Server`: the job lifecycle authority behind the cluster API.
- `OpNet`: runtime substrate abstraction for links/ports/messages.
- `Executor`: runtime unit that launches operator-sidecar workload.
- `Sidecar`: transport/runtime adapter hosting streams around operator process.
- `Bridge`: request/response layer for sync jobs over OpNet links.
- `Ingress link ref`: opaque link reference used for external injection.
- `Substrate`: transport mode identifier used by opnet plugin/runtime.
- `BFS launch level`: parallel launch wave ordered by graph depth.
