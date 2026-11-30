# ActGraph Python SDK API Reference
Last Updated: November 27, 2026

This document describes the public Python SDK surface exported by:

- `lumesof.actgraph`
- `lumesof.pylib`

It is written from SDK consumer perspective and is aligned with current exports in `lumesof/actgraph.py` and `lumesof/pylib.py`.

## Quick Imports

```python
from lumesof.actgraph import (
    AsyncJobClient,
    CallDeadlockError,
    CancelResult,
    Client,
    ClusterApiError,
    ConfigQueryClientError,
    DeleteResult,
    Future,
    Graph,
    InjectResult,
    Job,
    JobClientTypeError,
    JobInfo,
    JobResolutionError,
    JobStatus,
    JobTypeMismatchError,
    KvConflictError,
    KvEntry,
    KvKeyAbsentError,
    KvKeyExistsError,
    KvPage,
    KvRequestError,
    KvStore,
    KvVersionMismatchError,
    Operator,
    OperatorImageDescriptor,
    OperatorPortDescriptor,
    OperatorPorts,
    Promise,
    PromiseBlobRef,
    PromiseCallResult,
    PromiseError,
    PromiseErrorKind,
    PromiseFailedError,
    PromiseQuotaError,
    Proto,
    StalePromiseError,
    SyncCallOutcomeUnknownError,
    SyncJobClient,
    Test,
    async_getRequiredStringConfigValue,
    graph_type,
    materialize,
    operator_ports,
    test,
)

from lumesof.pylib import Net

# optional convenience aliases used in many operators
on_ingress = Operator.on_ingress
on_gather = Operator.on_gather
```

## SDK Mental Model

`lumesof.actgraph` has four practical layers:

1. Job lifecycle layer (`Client`, `Job`, `SyncJobClient`, `AsyncJobClient`)
2. DAG construction layer (`Graph`, `@graph_type`, `@materialize`)
3. Operator runtime layer (`Operator`, `@operator_ports`, `@Operator.on_ingress`, `@Operator.on_gather`, `@Operator.on_service`, `async_scatter`, Promises, durable calls, `KvStore`)
4. Proto contracts (`Proto.flow_server`, `Proto.dag`, `Proto.opnet_types`, `Proto.operator`)

If you are building end-user applications, you mostly touch layers 1-3 and use layer 4 for typed payload/message objects.

## Graph API (Annotations First)

### Why Graph Annotations Matter

The Graph API is annotation-driven. The runtime validates the class contract before DAG creation. If annotations are missing or inconsistent, class instantiation or materialization fails early with explicit errors.

### `@graph_type("sync" | "async")`

Applies to a `Graph` subclass and defines top-level semantics:

- `"sync"`: graph supports request/response behavior and may define an egress retriever link through `setEgress(...)`.
- `"async"`: graph accepts asynchronous ingress messages and does not support `setEgress(...)`.

Validation behavior:

- Value is normalized to lowercase.
- Only `"sync"` and `"async"` are accepted.
- Invalid values raise `ValueError` during class validation.

### `@materialize`

Marks the single method that constructs and returns the final `Proto.dag.Dag`.

Rules:

- A graph class must have exactly one `@materialize` method.
- The annotated method must return `Proto.dag.Dag`.
- Returning any other type raises `TypeError`.

At runtime, `Graph.materializeDag()` resets graph state, calls the annotated method, validates result type, then returns the `Dag`.

### Minimal Graph Example

```python
from lumesof.actgraph import Graph, Proto, graph_type, materialize

@graph_type("async")
class MyGraph(Graph):
    @materialize
    def buildDag(self) -> Proto.dag.Dag:
        # create operators and links
        return self.createDag()
```

### `Graph` Methods

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `__init__` | `__init__()` | `None` | Validates annotation contract and initializes internal builder state. |
| `graphType` | `graphType()` | `str` | Class-level resolved graph type (`"sync"` or `"async"`). |
| `materializeMethodName` | `materializeMethodName()` | `str` | Class-level name of the `@materialize` method. |
| `materializeDag` | `materializeDag()` | `Proto.dag.Dag` | Runs the annotated builder method and returns validated DAG. |
| `createOperatorFromImageDescriptor` | `createOperatorFromImageDescriptor(name: str, descriptor: OperatorImageDescriptor, init_args: dict[str, str] \| None = None)` | `OperatorDescriptor` | Registers operator and its declared port contract for later wiring checks. `init_args` are forwarded to the operator container as CLI flags; see [Operator Init Args](#operator-init-args). |
| `defineScatterGather` | `defineScatterGather(scatterPort: dict[str, str], gatherPort: dict[str, str], scattererGroupName: str \| None = None, gathererGroupName: str \| None = None, gathererRootLinkName: str \| None = None)` | `None` | Declares one scatter/gather pair and group metadata used by DAG validation/materialization. |
| `scatterSubportRef` | `scatterSubportRef(operatorName: str, scatterPortName: str, subportName: str)` | `dict[str, str]` | Returns endpoint dict for a scatter subport (`port_name="<scatter_port>/<subport>"`). |
| `gatherSubportRef` | `gatherSubportRef(operatorName: str, gatherPortName: str, subportName: str)` | `dict[str, str]` | Returns endpoint dict for a gather subport (`port_name="<gather_port>/<subport>"`). |
| `connect` | `connect(from_: dict[str, str], to: dict[str, str], linkName: str \| None = None)` | `None` | Wires producer to consumer and supports subport endpoints via `port_name="<port>/<subport>"`. |
| `setIngress` | `setIngress(to: dict[str, str], linkName: str \| None = None)` | `None` | Sets graph ingress by creating an injector link to an ingress port. |
| `setEgress` | `setEgress(from_: dict[str, str], linkName: str \| None = None)` | `None` | Sets graph egress by creating a sync retriever link from an egress port (`@graph_type("sync")` only). |
| `setAllowLoops` | `setAllowLoops(value: bool)` | `None` | Enables/disables loop allowance in validator. |
| `getAllowLoops` | `getAllowLoops()` | `bool` | Returns loop allowance flag. |
| `setDagName` | `setDagName(name: str)` | `None` | Sets DAG name. |
| `createDag` | `createDag()` | `Proto.dag.Dag` | Returns serialized DAG from current graph state. |
| `validate` | `validate(allowLoop: bool = False)` | `bool` | Validates graph and loop state. |
| `protoPayload` | `protoPayload(schema: str)` | `Proto.opnet_types.OpNetPayloadType` | Convenience payload type constructor (PROTO format). |
| `jsonPayload` | `jsonPayload(schema: str)` | `Proto.opnet_types.OpNetPayloadType` | Convenience payload type constructor (JSON format). |

Endpoint shape for `connect`, `setIngress`, `setEgress`:

```python
{"operator_name": "my-operator", "port_name": "my-port"}
```

Subport endpoints use `port_name="<port>/<subport>"`.

Connection semantics:

- `from_` may be a regular egress port or a scatterer subport endpoint.
- `to` may be a regular ingress port or a gatherer subport endpoint.
- If `to` is a gatherer subport endpoint, `linkName` must be omitted and the gatherer sublink name is derived as `<gatherer_root_link>/<subport>`.
- Direct scatterer-subport to gatherer-subport wiring is rejected; route through at least one intervening regular operator port.
- `"/"` is reserved as the subport delimiter and must not appear in base port names or subport names.

## Operator API (Annotations First)

### Why Operator Annotations Matter

Operator dispatch is also annotation-driven. The class-level port contract and handler registrations are cross-validated. This prevents drift between declared ports and actual code handlers.

### `@operator_ports({...})`

Declares the operator ingress/egress contract.

Required top-level keys:

- `ingress`
- `egress`

Optional top-level keys:

- `scatter`
- `gather`
- `call`: CALL ports, for durable calls to a tool's SERVICE port
- `service`: SERVICE ports, the entrypoints other operators call
- `kv`: names of the KV stores the operator declares

`ingress`/`egress` entries must use:

- `name`: non-empty string
- `serialization_format`: currently only PROTO is supported
- `type_url`: non-empty protobuf type URL (canonicalized as needed)

`scatter` entries must use:

- `name`: non-empty string
- `egress`: list of subport specs (`name`, `serialization_format`, `type_url`)

`gather` entries must use:

- `name`: non-empty string
- `ingress`: list of subport specs (`name`, `serialization_format`, `type_url`)

`call` and `service` entries must use:

- `name`: non-empty string, not used by any other port of the operator
- `request`: `{serialization_format, type_url}` of the request message
- `response`: `{serialization_format, type_url}` of the response message
- `description` (`call` entries only, optional): a string carried into the image labels

`kv` is a list of KV store names, each 1 to 128 characters from `[A-Za-z0-9_.-]`, without repeats.

Example:

```python
from lumesof.actgraph import Proto, Operator, operator_ports

@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": "type.googleapis.com/example.Request",
            }
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": "type.googleapis.com/example.Response",
            }
        ],
    }
)
class MyOperator(Operator):
    ...
```

Scatter/gather-aware contract example:

```python
@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "scatter": [
            {
                "name": "fanout",
                "egress": [
                    {
                        "name": "left",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": "type.googleapis.com/example.LeftPayload",
                    },
                    {
                        "name": "right",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": "type.googleapis.com/example.RightPayload",
                    },
                ],
            },
        ],
        "gather": [
            {
                "name": "aggregate",
                "ingress": [
                    {
                        "name": "left",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": "type.googleapis.com/example.LeftPayload",
                    },
                    {
                        "name": "right",
                        "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                        "type_url": "type.googleapis.com/example.RightPayload",
                    },
                ],
            },
        ],
    }
)
class ScatterGatherOperator(Operator):
    ...
```

Tool contract example (a SERVICE port, a CALL port and a KV store):

```python
PROTO = Proto.opnet_types.OpNetPayloadType.PROTO

@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "call": [
            {
                "name": "lookup",
                "request": {"serialization_format": PROTO, "type_url": "type.googleapis.com/example.LookupRequest"},
                "response": {"serialization_format": PROTO, "type_url": "type.googleapis.com/example.LookupResponse"},
                "description": "Looks up one record.",
            }
        ],
        "service": [
            {
                "name": "answer",
                "request": {"serialization_format": PROTO, "type_url": "type.googleapis.com/example.Question"},
                "response": {"serialization_format": PROTO, "type_url": "type.googleapis.com/example.Answer"},
            }
        ],
        "kv": ["threads"],
    }
)
class ToolOperator(Operator):
    @Operator.on_service("answer")
    async def async_answer(self, request):
        ...
```

A CALL port is connected to a SERVICE port with `Graph.connect`, which declares a
call edge. See
[Tool Operators And Durable Calls](WRITING_AN_ACTGRAPH_APPLICATION.md#30-tool-operators-and-durable-calls)
for the full model.

### `@Operator.on_ingress("port-name")`

Registers a handler for one ingress port.

`on_delivery` is not a separate exported decorator in the current SDK surface.
Use `Operator.on_ingress(...)` directly (or alias it locally as `on_ingress`).

Required handler signature:

```python
def handle(self, *, input_port, message):
    ...
```

or

```python
async def handle(self, *, input_port, message):
    ...
```

Important constraints:

- `input_port` and `message` must be keyword-only.
- No extra trailing parameters are allowed.
- Every `@Operator.on_ingress(...)` port must exist in `@operator_ports(...)["ingress"]`.
- Every declared ingress port must have exactly one handler.

### `@Operator.on_gather("port-name")`

Registers a grouped gather handler for one gather port.

Required handler signature:

```python
def handle(self, *, input_port, message):
    # message is a dict: subport_name -> unpacked protobuf message
    ...
```

or

```python
async def handle(self, *, input_port, message):
    ...
```

Notes:

- `input_port` and `message` are keyword-only.
- Handler registration must reference a declared `@operator_ports(...)"gather"` port.
- During gather dispatch, `Operator.currentMessageContext()` is set to the gather master context.

### `@Operator.on_service("port-name")`

Registers the handler of one SERVICE port: each call on a CALL port connected
to it runs the handler as an activation whose id is the call delivery's message
id (`currentMessageId()`).

Required handler signature:

```python
async def handle(self, request):
    # request is the port's declared request message
    return response  # the port's declared response message
```

Notes:

- The handler must be `async` and take exactly `(self, request)`.
- The port must be declared in `@operator_ports(...)["service"]`: a handler on an undeclared port raises `ValueError` when the class is defined. Every declared SERVICE port needs a handler: a missing one raises `TypeError` at `async_connect`.
- The handler may make Promises, await Futures, make further calls, and emit on egress ports; its outputs are keyed by the service delivery's message id.
- Returning the declared response fulfills the call. Raising `PromiseFailedError` fails it with that error's `kind`, type name and message; any other exception fails it as `APPLICATION`. An infrastructure failure nacks the delivery so it is redelivered: a Promise or KV RPC with no answer, a Promise command answered `UNAVAILABLE`, a Promise quota error, a `KvRequestError` with code `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `CANCELLED`, a publish whose stream was down or closed, or a publish the sidecar refused with any code other than `INVALID_ARGUMENT`.

### `Operator.async_scatter(...)`

`async_scatter` emits one scatter request for a declared scatter output port and waits for durable publish ack.

Key behavior:

- Requires exactly one payload per declared scatter subport.
- Validates each message type against the declared subport `type_url`.
- Honors caller-provided `master_context.trace_id`, otherwise generates a master trace id.
- Generates child trace ids per scatter subport message when child trace ids are missing.
- Supports per-call `timeout_ms` override.
- Consumes one deterministic output slot on the scatter port. That slot identifies
  the complete fanout, not any individual child; child message IDs are derived
  from it.
- Returns normally when OpNet reports `ALREADY_EXISTS` for that slot, because a
  duplicate means the fanout was already accepted by an earlier attempt.

### Output identity and replay

ActGraph delivers at least once, so a handler can run more than once for the
same input. Framework-generated output identities are therefore deterministic
output slots rather than fresh IDs per attempt:

- Each output port has an invocation-local sequence starting at zero.
- `async_emit()`, `async_emitBestEffort()`, and `async_scatter()` each consume one
  slot on their port.
- Replaying the same handler invocation with the same output call ordering
  produces the same output IDs, so the replayed outputs are recognized as
  duplicates instead of being delivered twice.
- Payload equality is neither checked nor required. Two outputs assigned to one
  slot are substitutable, so an operator that calls a nondeterministic model and
  produces different bytes on replay is still correct.
- Outputs on different ports have independent counters. If your handler issues
  concurrent outputs to the *same* port, you are responsible for making the call
  ordering deterministic.
- A publish made outside ingress or gather dispatch has no implicit invocation
  identity and fails unless you supply an explicit idempotency root. The
  framework will not silently invent a random identity for it. Use
  `Operator.outputIdempotencyScope(root=...)` to supply one, for example when
  publishing from `async_onStart()` or a background task:

  ```python
  with self.outputIdempotencyScope(root=job_run_id):
      await self.async_emit(output_port="out", message=first)
      await self.async_emit(output_port="out", message=second)
  ```

  Inside the scope, per-port sequences behave exactly as they do inside a
  handler, so the two emits above receive distinct stable slots. Reusing a root
  reuses its slots, so a root must be stable across retries of the same work and
  distinct across different work.

Deterministic output IDs do not make external API calls idempotent. Use
`currentMessageId()` as the idempotency key you pass to those APIs.

This deduplication is bounded, not permanent: OpNet recognizes a duplicate for a
bounded number of recent messages, not for all history. A replay arriving long
after the original is delivered as a new message.

### `Operator` Methods

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `__init__` | `__init__()` | `None` | Verifies class has a valid `@operator_ports` contract. |
| `on_ingress` | `@Operator.on_ingress(input_port: str)` | decorator | Declares ingress handler binding metadata. |
| `on_gather` | `@Operator.on_gather(input_port: str)` | decorator | Declares gather handler binding metadata. |
| `on_service` | `@Operator.on_service(port: str)` | decorator | Declares the handler of a SERVICE port, `async def method(self, request)`. See [`@Operator.on_service`](#operatoron_serviceport-name). |
| `task` | `@Operator.task(name: str, *, input: type[Message], output: type[Message])` | decorator giving a `RegisteredTask` | Registers `async def method(self, *, promise, message)` as a Promise task. Calling the registered task with an input message gives the `TaskCall` that `async_makePromise` takes. A task may not create a Promise, settle another Promise, await a Future or make a call (`PromiseError`). |
| `handlers` | `handlers()` | `Mapping[str, Callable[..., Any]]` | Bound handlers by input port name. |
| `gatherHandlers` | `gatherHandlers()` | `Mapping[str, Callable[..., Any]]` | Bound gather handlers by gather input port name. |
| `operatorPorts` | `@classmethod operatorPorts()` | `OperatorPorts` | Declared ports as a read-only `OperatorPorts` with `ingress`, `egress`, `scatter`, `gather`, `call` and `service`, each mapping port name to its spec, and `kv`, the sorted tuple of declared KV store names. A subclass without its own `@operator_ports` returns its base's ports and the base `Operator` returns empty sections; raises `TypeError` when no class in the chain declares `@operator_ports`. |
| `dispatch` | `dispatch(input_port: str, message: Message)` | `Any` | Invokes bound handler; may return value or awaitable. |
| `dispatchGather` | `dispatchGather(input_port: str, message: Mapping[str, Message])` | `Any` | Invokes bound gather handler with grouped subport payloads. |
| `async_connect` | `async_connect(uri: str)` | `None` | Connects operator to sidecar (`tcp://...` or `unix:///...`). |
| `async_runUntilStopped` | `async_runUntilStopped(uri: str)` | `None` | Connects and runs receive/publish loops until stopped. |
| `async_onStart` | `async_onStart()` | `None` | Optional subclass hook after stream readiness. |
| `async_scatter` | `async_scatter(output_port: str, messages: Mapping[str, tuple[MessageContext \| None, Message]], master_context: MessageContext \| None = None, timeout_ms: int \| None = None)` | `None` | Emits scatter fanout payload for a declared scatter port and waits for publish response. |
| `async_emit` | `async_emit(output_port: str, message_context: MessageContext \| None = None, message: Message)` | `None` | Emits protobuf message to specified egress port and waits for publish response; raises on publish failure. |
| `async_emitBestEffort` | `async_emitBestEffort(output_port: str, message_context: MessageContext \| None = None, message: Message)` | `None` | Best-effort emit: queues publish and returns without waiting for publish response. |
| `currentMessageContext` | `currentMessageContext()` | `MessageContext \| None` | Access current request-scoped message context. |
| `currentMessageId` | `currentMessageId()` | `str \| None` | Message ID of the delivery being handled. Stable across redelivery, so it is the correct idempotency key for external side effects. `None` outside delivery dispatch. |
| `outputIdempotencyScope` | `outputIdempotencyScope(root: str)` | context manager | Supplies an explicit idempotency root so publishes outside ingress or gather dispatch can derive output slots. |
| `async_makePromise` | `async_makePromise(task: Optional[TaskCall] = None, *, key: Optional[str] = None)` | `tuple[Promise, Future]` | Creates a Promise root and its Future inside a delivery. With `task`, the task settles it; without, the caller does. The root id derives from the activation and its ordinal counter, or from `key` (1 to 512 bytes of UTF-8) when given, so a redelivery gets the same root back (`replayed=True`). In a delivery with a deadline every root takes it: a task delivery past it is dropped and the node fails `DROPPED`; a task-less root is reclaimed past it, so awaiting it raises `PromiseError` and a late fulfil is answered `obsolete`. See [Keyed Promises](WRITING_AN_ACTGRAPH_APPLICATION.md#315-keyed-promises). |
| `async_fulfillPromise` | `async_fulfillPromise(promise: Promise, value: PromiseValue)` | `PromiseCallResult` | Records `value` (a protobuf message, a `PromiseBlobRef`, or `None`) as the Promise's outcome. On a root already reclaimed, the result is `obsolete=True` and nothing changes. |
| `async_failPromise` | `async_failPromise(promise: Promise, error: BaseException \| str)` | `PromiseCallResult` | Records `error` as the Promise's outcome (kind `APPLICATION`). |
| `async_awaitFuture` | `async_awaitFuture(future: Future, *, timeout: Optional[float] = None)` | `PromiseValue` | Waits until the root is terminal and returns its value; holds the current delivery meanwhile. Raises `PromiseFailedError` (or `CallDeadlockError`) when it failed, `PromiseError` ("already reclaimed") when the root was reclaimed, as a task-less root is past its deadline, and `TimeoutError` when `timeout` seconds pass first. Not allowed in a task. |
| `async_cancelFuture` | `async_cancelFuture(future: Future, reason: Optional[str] = None)` | `PromiseCallResult` | Cancels the Future's root. On a call's Future, cancels the callee too, cascading to everything the callee activation created. |
| `async_retireFuture` | `async_retireFuture(future: Future)` | `PromiseCallResult` | Releases the Future so its root can be reclaimed once terminal. |
| `async_call` | `async_call(callPort: str, request: Message, *, timeout: Optional[float] = None)` | `Message` | Calls the SERVICE port `callPort` is connected to and returns its response: `async_startCall` then `async_awaitFuture`. Raises `PromiseFailedError` with the failure's kind, `CallDeadlockError` for `DEADLOCK`. |
| `async_startCall` | `async_startCall(callPort: str, request: Message, *, timeout: Optional[float] = None)` | `Future` | Starts a durable call on a declared CALL port inside an ingress, gather or service activation. `request` must be the port's request type. The caller root shares the `async_makePromise` ordinal counter, so a redelivery re-issues the same calls. The deadline is the earlier of `timeout` seconds (finite, positive) and the activation's deadline. Obsolete in a service handler whose own call was cancelled or settled: `PromiseFailedError` kind `CANCELLED`; elsewhere `PromiseError`. |
| `kv` | `kv(name: str)` | `KvStore` | The KV store the class declares as `name` in its `kv` section; `ValueError` for an undeclared name. See [`KvStore`](#kvstore). |
| `async_waitUntilTerminated` | `async_waitUntilTerminated()` | `None` | Waits for stream termination. |
| `async_shutdown` | `async_shutdown()` | `None` | Shuts down channel/relay/task resources. |
| `onPublishError` | `onPublishError(port: str, error: google.rpc.status_pb2.Status)` | `None` | Override hook for best-effort/unmatched publish failures observed on the publish stream. |
| `defineInitArgs` | `@classmethod defineInitArgs(parser: argparse.ArgumentParser)` | `None` | Override to declare operator-specific CLI arguments. Called by `runMain` before parsing. Must not declare `--sidecar-uri`. See [Operator Init Args](#operator-init-args). |
| `runMain` | `@classmethod runMain(argv: list[str] \| None = None, *, jsonLogs: bool = True)` | `None` | Entrypoint helper: configures root logging, resolves `--sidecar-uri`, calls `defineInitArgs`, parses argv, and runs the operator until stopped. Parsed init args are passed to `__init__` as keyword arguments. See [Operator Logging](#operator-logging). |

Delivery outcome behavior:

- If a handler returns `Result(ok=False, ...)`, the runtime nacks the original input message.
- If a handler raises an unhandled exception, the runtime logs the exception and nacks the original input message.
- Gather deliveries (`@Operator.on_gather`) follow the same nack semantics as ingress handlers.
- If `async_emit(...)` fails to publish durably, it raises an exception; if uncaught by handler code, that exception causes the original input message to be nacked.
- `async_emit(...)` and `async_emitBestEffort(...)` semantics are identical across all egress ports, including bridge-linked egress ports.
- An `ALREADY_EXISTS` publish result for a framework-assigned output slot is
  idempotent success: `async_emit(...)` and `async_scatter(...)` return normally, and
  `async_emitBestEffort(...)` does not call `onPublishError(...)`. Both paths
  still record a structured replay event and metric so duplicate acceptance is
  distinguishable from first-time acceptance.
- A matched `OBSOLETE` disposition means a gatherer execution ticket expired
  before it could use this branch output. Strict and best-effort publication
  terminate without retrying so the stale branch input can be acked, but the
  runtime records a late-result-discarded event rather than claiming the output
  was committed.
- Every other non-OK publish result keeps its existing behavior: strict emit
  raises, and best-effort emit calls `onPublishError(...)`.
- The effect for handler authors is that a replayed handler can finish and ack
  its input even though an earlier attempt already published its outputs.

Gatherer execution deadlines and OpNet replay retention are separate. The
deadline determines when a result is no longer useful; bounded terminal outcome
retention lets OpNet classify completed or expired retries after active tickets
are removed. After that bounded retention horizon is evicted, an old child token
is unknown and fails rather than being assumed successful.

### `KvStore`

Returned by `Operator.kv(name)`. Every replica of the operator shares the store;
each operation goes through the sidecar. Values are `bytes`; a version is the Raft
log index of the write that produced it. See
[Declared KV Stores](WRITING_AN_ACTGRAPH_APPLICATION.md#31-declared-kv-stores) for
the limits.

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `name` | property | `str` | The declared store name. |
| `async_get` | `async_get(key: str)` | `Optional[KvEntry]` | The key's value and version, or `None` when absent. Linearizable. |
| `async_createIfAbsent` | `async_createIfAbsent(key: str, value: bytes)` | `int` | Writes an absent key and returns its version; `KvKeyExistsError` when present, retries included. |
| `async_compareAndSet` | `async_compareAndSet(key: str, version: int, value: bytes)` | `int` | Writes the key if its version is `version` and returns the new version; `KvVersionMismatchError` or `KvKeyAbsentError` otherwise. |
| `async_delete` | `async_delete(key: str, version: int)` | `None` | Removes the key if its version is `version`; `KvVersionMismatchError` or `KvKeyAbsentError` otherwise. |
| `async_list` | `async_list(prefix: str = "", *, limit: int = 0, after: str = "")` | `KvPage` | Keys starting with `prefix`, in key order, one page at a time. `limit` 0 is the default page size (100), at most 1000; `after` is the previous page's `nextPageToken`. Linearizable. |

### Promise, Call And KV Types

| Type | Fields | Notes |
| --- | --- | --- |
| `Promise` | `rootId`, `index`, `epoch`, `replayed`, `obsolete` | The write side of a Promise, from `async_makePromise` or a task's `promise` argument. |
| `Future` | `rootId`, `replayed`, `obsolete` | The read side of a Promise root or a call, from `async_makePromise` or `async_startCall`. |
| `PromiseCallResult` | `accepted`, `replayed`, `obsolete` | What a fulfill, fail, cancel or retire command did. |
| `PromiseBlobRef` | protobuf message | An outcome the caller already stored; passed and returned as is. |
| `PromiseErrorKind` | `APPLICATION`, `DROPPED`, `CANCELLED`, `DEADLOCK` | Why a Promise or call failed: user code failed it or a service handler raised; its delivery passed its deadline or attempt cap; it or its caller was cancelled; the deadlock detector aborted it. |
| `KvEntry` | `key`, `value`, `version` | One key of a KV store. |
| `KvPage` | `entries` (tuple of `KvEntry`), `nextPageToken` | One page of `async_list`; `nextPageToken` is empty on the last page. |

### Promise, Call And KV Exceptions

| Exception | Fields | Raised When |
| --- | --- | --- |
| `PromiseFailedError` | `kind`, `errorType`, `errorMessage`, `dropped`, `cancelled` | An awaited Promise or call failed. Raised uncaught from a service handler, it fails that handler's call with the same kind, type name and message. |
| `CallDeadlockError` | as `PromiseFailedError`, `kind` always `DEADLOCK` | The deadlock detector aborted a call; surfaces at every frame of a chain that lets it escape. |
| `PromiseError` | `code` | The substrate refused a Promise command or read, a task called a Promise or call API it may not, a call was refused as obsolete outside a service handler, or an awaited Future's root was already reclaimed (a task-less root past its deadline, or one retired and reclaimed). |
| `PromiseQuotaError` | `code` | A Promise limit was reached (`RESOURCE_EXHAUSTED`); retrying later may succeed. Subclass of `PromiseError`. |
| `StalePromiseError` | `code` | A command carried a delivery epoch the node no longer accepts. Subclass of `PromiseError`. |
| `KvConflictError` | `kvName`, `key` | Base of the three below: a KV write refused for its key's state; it changed nothing. |
| `KvKeyExistsError` | `kvName`, `key`, `currentVersion` | `async_createIfAbsent` found the key present. |
| `KvKeyAbsentError` | `kvName`, `key` | `async_compareAndSet` or `async_delete` found no such key. |
| `KvVersionMismatchError` | `kvName`, `key`, `expectedVersion`, `currentVersion` | `async_compareAndSet` or `async_delete` found another version. |
| `KvRequestError` | `kvName`, `code` | The KV did not answer: `NOT_FOUND` (undeclared store), `INVALID_ARGUMENT` (key or value over its bound), `RESOURCE_EXHAUSTED` (key count), `UNAVAILABLE` (substrate unreachable; a write may or may not have applied). `CANCELLED`, `UNKNOWN`, `DEADLINE_EXCEEDED`, `ABORTED`, `INTERNAL` and `UNAVAILABLE` escaping a service handler or task nack its delivery. |

## Operator Logging

`runMain` configures the root logger before it parses argv, so an operator gets
the framework's own lifecycle records -- sidecar connect, stream open, publish
outcomes -- without calling `logging.basicConfig` itself.

Records are written as one line of JSON on **stdout**, carrying:

- `severity`, `message`, `logger`, `timestamp`
- `service.name`, derived as `lumeflow-operator.<OperatorClassName>`, or the
  value of `LUMESOF_OTEL_SERVICE_NAME` when that variable is set
- `service.instance.id`, as `<service.name>:<hostname>:<pid>`; inside a Pod the
  hostname is the Pod name, which is what distinguishes one replica from another
- every attribute bound through `StructuredLogger` or `loggingContext`, as its
  own top-level field

A log agent collecting the container's stdout therefore gets queryable fields
rather than an opaque text payload.

`LUMESOF_LOG_LEVEL` sets the level (default `INFO`; an unrecognized value
degrades to `INFO`, not to silence).

Pass `runMain(argv, jsonLogs=False)` to keep the previous human-readable format
on stderr instead.

An operator that calls `logging.basicConfig` in its own `main()` keeps the
handler it installed: `runMain` adds the JSON destination beside it and logs a
warning naming the pre-existing handler, because every record is then emitted
twice in two different shapes. Drop the `basicConfig` call, or pass
`jsonLogs=False`, to get a single destination.

An operator that constructs itself and drives `async_runUntilStopped` directly,
without `runMain`, keeps whatever logging its host configured.

## Operator Init Args

`init_args` pass per-operator configuration from the DAG author to the operator
container. The graph records them, the flow server serializes them into the
sidecar launch argv, and the sidecar expands them into CLI flags appended to the
operator's command.

### Operator side

Declare the arguments and accept them as constructor keyword arguments, then use
`runMain` as the entrypoint:

```python
from lumesof.actgraph import Operator, operator_ports
import argparse


@operator_ports({...})
class SorterOperator(Operator):
    def __init__(self, threshold: int = 0) -> None:
        super().__init__()
        self.threshold = threshold

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--threshold", type=int, default=0)


def main(argv: list[str] | None = None) -> None:
    SorterOperator.runMain(argv)
```

The argparse destination must match a constructor keyword argument
(`--threshold` becomes `threshold`). `runMain` parses strictly, so an operator
receives only flags it declares -- an undeclared flag exits the container.
Operators that do not call `runMain` cannot accept `init_args` at all.

### Graph side

```python
self.createOperatorFromImageDescriptor(
    name="sorter",
    descriptor=OperatorImageDescriptor(imageUrl=sorterImage, ports=(...)),
    init_args={"threshold": "5"},
)
```

Values are strings even for numbers: the DAG field is `map<string, string>` and
the operator's own `argparse` performs type conversion. Passing a non-string
raises `ValueError` naming the operator and key.

### Per-job overrides

`init_args` are part of the DAG, so changing one normally means re-materializing
the graph. To vary them per run, pass overrides on submit; they are merged
into the DAG during submission:

```python
await client.async_submitJob(
    owner=owner,
    # The DAG travels as bytes, serialized exactly once by the caller. A job
    # capability token is bound to the hash of these bytes together with the
    # overrides below, so re-serializing the message would
    # produce a different encoding of the same graph and a different hash.
    serializedDag=dag.SerializeToString(),
    capabilityToken=token,
    appId="sorter-run",
    operatorInitArgsOverrides={"sorter": {"threshold": "50"}},
)
```

Overrides merge **per key**: a named key replaces the authored value, and
authored keys the override does not name are preserved. An override naming an
operator absent from the DAG is rejected with `INVALID_ARGUMENT`.

### Restrictions

- Keys must not contain whitespace or `=`, and must not normalize to a flag
  owned by `runMain` (`--sidecar-uri`, `--help`, `-h`).
- Values are the same for every instance of an operator; there is no
  per-instance variation.
- Values are stored in the DAG and appear in sidecar launch arguments, so they
  are visible in logs. Do not use them for secrets -- use the environment
  variable injection path instead.

## LORe Operator Metadata (Ports + Labels)

The LORe toolchain (`bazel/lore/extract_ports.py` and `bazel/lore/build_labels.py`) exports operator port contracts into OCI labels.

Ports manifest schema versions:

- `schema_version = 1`: ingress/egress only manifests.
- `schema_version = 2`: ingress/egress plus optional scatter/gather structures.

Current LORe labels include:

- `lore.ports.ingress`: compact ingress port list (`name:serialization:type_url` entries).
- `lore.ports.egress`: compact egress port list (`name:serialization:type_url` entries).
- `lore.ports.scatter`: canonical compact JSON list of scatter ports and subports.
- `lore.ports.gather`: canonical compact JSON list of gather ports and subports.
- `lore.ports.scatter_gather_bindings`: canonical compact JSON list of scatter/gather binding pairs.

Compatibility behavior:

- Existing images with only ingress/egress labels remain valid.
- New scatter/gather labels are optional for parser consumers and default to empty structures when absent.

## Lifecycle API (`Client`, `Job`, Clients)

The lifecycle layer talks to one cluster through its **cluster API**: one HTTP
base URL served by the cluster's gateway. The SDK dials no Flow Server, Config
Query or substrate target and holds no substrate session; every call below is
an HTTP request to `<base_url>/v1/...`, and every request carries the
`ActGraph-SDK-Version` header (the installed `lumesof-actgraph` version, or
`0.0.1.dev0` when the SDK runs from source) so a cluster can refuse an SDK
older than it supports with `UNSUPPORTED_SDK_VERSION`.

Results are frozen dataclasses parsed from the gateway's JSON, not protobufs.
Payloads stay bytes: you encode requests and decode replies with your own
protobuf classes, and the SDK base64-encodes them on the wire.

### `Client`

Top-level entry point for job lifecycle operations.

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `__init__` | `Client(base_url: str, *, http_client: httpx.AsyncClient \| None = None, timeout_seconds: float \| None = None, capability_token_provider: Callable[[str], Awaitable[str \| None]] \| None = None)` | `None` | `base_url` is the cluster API's `https://` (or `http://`) URL; for a local cluster, a port-forward to the gateway. `http_client` lets you supply TLS, proxy or transport settings; you keep ownership of it. `timeout_seconds` is the deadline of each lifecycle request (submit, start, list, get, cancel, delete): sent as `X-Lumesof-Timeout-Ms`, so the cluster bounds its own work by it, and waited for plus a margin. The cluster holds one request at most 90 s, so no request carries more: a `timeout_seconds` above 90 is accepted and each request is held to 90 s, while the waits that poll (`async_startJobWhenReady`, `Job.async_waitForStatus`) keep their whole budget across requests. `None` (the default) sends the 90 s ceiling, or the shorter budget of the call that sends the request. A sync call or an inject takes its own `timeoutMs`. The old `flowServerTarget`, `configServiceTarget`, `tlsCaCertPath` and `endpointRemapper` arguments raise `TypeError`, and a `tcp://`/`unix://` target raises `ValueError`. `capability_token_provider` supplies the reusable cluster capability (see [Cluster capability](#cluster-capability)). |
| `async_submitJob` | `async_submitJob(*, owner: str, serializedDag: bytes \| None = None, jobArtifact: JobArtifactRef \| None = None, capabilityToken: str, appId: str, operatorInitArgsOverrides: dict[str, dict[str, str]] \| None = None, startupPolicy: dict \| None = None, startJob: bool = False, enableDebug: bool = False, debugHoldSeconds: int \| None = None, startTimeoutSeconds: float = 60.0)` | `JobInfo` | Submit. With `startJob=True` it then waits for the job to be startable and starts it, as `async_startJobWhenReady` does, within `startTimeoutSeconds`, with `enableDebug`/`debugHoldSeconds` (see [Debug hold](#debug-hold)); without, the job is left `SUBMITTED`/`CREATED` for you to start. `capabilityToken` is sent in the `X-Lumesof-Capability-Token` header; the SDK never sends `Authorization`. An identical retry with the same token returns the same job. `appId` is required: 1 to 128 characters from `A-Za-z0-9._-`, unique among the cluster's active jobs. The DAG's links decide whether the job is synchronous. `startupPolicy` is a `StartupPolicy` in protobuf JSON form. Raises `SyncCallOutcomeUnknownError` when the job may or may not have been made; the same submission again returns it. `jobArtifact` in place of `serializedDag`: see [Submit by reference](#submit-by-reference). |
| `async_listJobs` | `async_listJobs(*, includeTerminal: bool = False)` | `list[JobInfo]` | The cluster's jobs; finished, failed and cancelled ones only with `includeTerminal=True`. |
| `async_getJobInfo` | `async_getJobInfo(*, jobId: str)` | `JobInfo` | One job, terminal or not; `JobResolutionError` if the cluster lists none. |
| `async_getJob` | `async_getJob(*, jobId: str)` | `Job` | A handle for a job by id; `JobResolutionError` if the cluster lists none. |
| `async_rehydrateJob` | `async_rehydrateJob(*, jobId: str)` | `Job` | Alias of `async_getJob`. |
| `async_getJobStatus` | `async_getJobStatus(*, jobId: str)` | `JobStatus` | Read status. |
| `async_startJob` | `async_startJob(*, jobId: str, enableDebug: bool = False, debugHoldSeconds: int \| None = None)` | `None` | One start of a `CREATED` job. A job that is not `CREATED` is refused `FAILED_PRECONDITION` ("not startable"). Raises `SyncCallOutcomeUnknownError` when the job may or may not have been started. |
| `async_startJobWhenReady` | `async_startJobWhenReady(*, jobId: str, timeoutSeconds: float = 60.0, enableDebug: bool = False, debugHoldSeconds: int \| None = None)` | `JobStatus` | Polls every 0.5 s; starts the job once it is `CREATED` and returns its status once `STARTED`. A start whose answer was lost, or that is refused as not startable yet, and a read or start that could not reach the cluster API, are read back and polled again within the budget; every read and start carries the time left as its deadline, and no start is sent with under 50 ms left. Raises `RuntimeError` if the job reaches `FINISHED`, `FAILED`, `CANCEL_PENDING` or `CANCELLED` first, and `TimeoutError` when the budget runs out; both name the job and carry `jobId` and `lastStatus`. From `async_submitJob(startJob=True)` they mean the job was submitted and is left in place. |
| `async_cancelJob` | `async_cancelJob(*, jobId: str, reason: str = "")` | `CancelResult` | Request cancellation; asynchronous, and the job's record is kept. Raises `SyncCallOutcomeUnknownError` when the cancellation may or may not have been recorded. |
| `async_deleteJob` | `async_deleteJob(*, jobId: str)` | `DeleteResult` | Delete a terminal job: its resources, debug-held or not, and its record. A job that is not terminal is refused `FAILED_PRECONDITION`. Raises `SyncCallOutcomeUnknownError` when the job may or may not have been deleted. |
| `async_getPodHealth` | `async_getPodHealth()` | `dict` | `GET /v1/podhealth`: the cluster's own services, the pods of its control namespace grouped by their `app` label, each with its phase, readiness and restart count. Returns the route's JSON body (see [Pod health](#pod-health)). Needs `cluster.read` on a `lumesof` cluster; a cluster that could not read its pods answers `ClusterApiError` `UNAVAILABLE` (503, retryable). |
| `async_injectMessage` | `async_injectMessage(*, appId: str, payload: bytes, payloadTypeUrl: str, payloadSerializationFormat: int = OpNetPayloadType.PROTO, deadlineTsUnixMs: int = 0, timeoutMs: int = 60000, readyWaitSeconds: float = 0.0, idempotencyKey: str \| None = None)` | `InjectResult` | Inject one message into the app's running async job; the arguments are `SyncJobClient.async_call`'s: with a key, the deadline (and replay window) is fixed at the first attempt as ready-wait plus timeout. A repeat of an `idempotencyKey` to the same job, within the substrate's deduplication horizon, is stored once and returns `accepted` with the stored message's `traceId`; the first payload wins. Raises `SyncCallOutcomeUnknownError` when the message may or may not have been delivered: resend with the same `idempotencyKey` to deliver it at most once within the substrate's deduplication horizon (managed cluster API boundary design §12). See [Idempotency keys](#idempotency-keys). |
| `async_close` | `async_close()` | `None` | Closes the HTTP client the `Client` made; a caller's `http_client` stays open. |

Every lifecycle request may also raise `ClusterApiError` with code
`DEADLINE_EXCEEDED` when its deadline ran out at the cluster: `timeout_seconds`,
or the cluster's 90 s request ceiling. The cluster refuses an `X-Lumesof-Timeout-Ms`
above 90 000 with `INVALID_ARGUMENT` (400); the SDK never sends one
([boundary design §9](../../lumecode/actgraph/MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)).

#### Submit by reference

`async_submitJob` takes
`jobArtifact` in place of `serializedDag`: a job stored in LORe, which the
cluster fetches itself (managed cluster API boundary design §9, the body's
`job_artifact`). `jobArtifact` is a frozen dataclass
`JobArtifactRef(loreInstance: str, jobName: str, manifestDigest: str)`,
exported from `lumesof.actgraph`; `manifestDigest` is a digest, never a tag.
Constructing one with an empty field, or a `manifestDigest` other than
`sha256:` and 64 lower-case hex digits, raises `ValueError`.
`async_submitJob` raises `TypeError` when both `serializedDag` and
`jobArtifact` are given, and when neither is, before any request. The cluster's
refusals of a reference are `ClusterApiError`s with the codes of managed
cluster API boundary design §9 ("Submit by reference"). If the read-back after
a submit by reference fails, the returned `JobInfo` has `jobType` `None`: the
SDK never held the job's bytes. `capabilityToken` is minted over the job's bytes as for
`serializedDag` (identity design §8); `lumectl jobs submit --job-ref` (built in
#9031) fetches
the job, mints over what it fetched, and calls this.

#### Cluster capability

A cluster whose service identity authority is `lumesof` refuses list, get,
start, cancel, delete and pod health without a reusable cluster capability
whose `actions` include the route's action (managed cluster API boundary
design §10.2). The SDK mints none: pass `capability_token_provider`, an async
callable that takes the action and returns the token to send, or `None` to
send none. The SDK awaits it before each such request and sends the result in
`X-Lumesof-Capability-Token`, never `Authorization`; cache what you mint, since
a token is valid for its whole lifetime. Whatever the provider raises
propagates unchanged, except once a submit has answered: the job exists, so
`async_submitJob`'s read-back returns the submit's answer (as on a failed
read, with a warning), and its start (`startJob=True`) polls again within
`startTimeoutSeconds`, then raises `TimeoutError` naming the job. A
`fake`-mode cluster does not read the header. Submit is not affected: its
one-use launch token is `capabilityToken`.

| Action | Requests |
| --- | --- |
| `jobs.read` | `async_listJobs`, `async_getJobInfo`, `async_getJob`, `async_getJobStatus`, and the status reads of `async_startJobWhenReady`, `async_submitJob` and `Job.async_waitForStatus` |
| `jobs.cancel` | `async_startJob`, the starts of `async_startJobWhenReady` and `async_submitJob(startJob=True)`, `async_cancelJob`, `async_deleteJob`, `Job.async_cancel`, `Job.async_delete` |
| `cluster.read` | `async_getPodHealth` |

A refusal is `ClusterApiError`: `UNAUTHENTICATED` (401) for no token, or one
the cluster cannot verify (another cluster's, expired); `PERMISSION_DENIED`
(403) for a token without the route's action; `UNAVAILABLE` (503, retryable)
while the cluster cannot load the verification keys.

```python
async def capabilityFor(action: str) -> str | None:
    return myTokenCache.tokenFor(clusterId, action)

client = Client(clusterApiUrl, capability_token_provider=capabilityFor)
```

`clusterApiUrl` is the cluster API URL Cluster Manager returns for the cluster
(`cluster_api_url`, designed, not built yet; managed cluster API boundary
design §14).

#### Pod health

`async_getPodHealth()` returns the body of `GET /v1/podhealth` as a `dict`
(managed cluster API boundary design §9):

| Field | Value |
| --- | --- |
| `cluster_id` | The cluster's UUID, a string. |
| `services` | One entry per `app` label of the control namespace's pods, sorted by `app`. |
| `services[].app` | The pods' `app` label; `""` for pods without one. |
| `services[].pods` | That service's pods, sorted by name. |
| `services[].pods[].name` | The pod's name. |
| `services[].pods[].phase` | Its Kubernetes phase, e.g. `Running`, `Pending`. |
| `services[].pods[].ready` | Whether its `Ready` condition is true (a boolean). |
| `services[].pods[].restart_count` | Its containers' restart counts, summed (an integer). |

#### Debug hold

A debug start keeps a failed job's operator and OpNet resources for
inspection:

| Start arguments | Meaning |
| --- | --- |
| neither | No debug; a failed job is torn down. |
| `enableDebug=True` | Held for one hour after the job stops. |
| `debugHoldSeconds=N` | Held N seconds after the job stops. |
| `debugHoldSeconds=0` | Held until `async_deleteJob`. |

`async_deleteJob` releases a held job at any time.

### `Job`

Handle for one submitted job.

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `id` | `id()` | `str` | Job id (a UUID string). |
| `appId` | `appId()` | `str` | Application id. |
| `type` | `type()` | `Literal["sync", "async"]` | Normalized job type. |
| `client` | `client(type: Literal["auto", "sync", "async"] = "auto")` | `SyncJobClient \| AsyncJobClient` | Type-safe client selection. |
| `syncClient` | `syncClient()` | `SyncJobClient` | Equivalent to `client(type="sync")`. |
| `asyncClient` | `asyncClient()` | `AsyncJobClient` | Equivalent to `client(type="async")`. |
| `async_cancel` | `async_cancel(reason: str = "")` | `CancelResult` | Cancel this job. |
| `async_startWhenReady` | `async_startWhenReady(*, timeoutSeconds: float = 60.0, enableDebug: bool = False, debugHoldSeconds: int \| None = None)` | `JobStatus` | Start this job once it is `CREATED`; see `Client.async_startJobWhenReady`. |
| `async_delete` | `async_delete()` | `DeleteResult` | Delete this job once it is terminal; see `Client.async_deleteJob`. |
| `async_getStatus` | `async_getStatus()` | `JobStatus` | Current status. |
| `async_getStatusName` | `async_getStatusName()` | `str` | Status name, e.g. `STARTED`. |
| `async_waitForStatus` | `async_waitForStatus(*, targetStatus: str, timeoutSeconds: float = 120.0, pollIntervalSeconds: float = 0.5)` | `JobStatus` | Poll until `targetStatus` (e.g. `"CANCELLED"`); each read is bounded by the time left (at least 1 s). Raises `TimeoutError`, or `RuntimeError` when the job reaches `FINISHED`, `FAILED`, `CANCELLED`, or `CANCEL_PENDING` unless waiting for `CANCELLED`. |

### `SyncJobClient`

Request/response client for sync jobs. Each call is one HTTP request; the
cluster owns the session behind it, so there is nothing to close.

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `__init__` | — | — | Obtain it from `Job.syncClient()`. The old `appId`/`flowServerTarget`/`configServiceTarget` constructor raises `TypeError`. |
| `async_call` | `async_call(*, payload: bytes, payloadTypeUrl: str, payloadSerializationFormat: int = OpNetPayloadType.PROTO, deadlineTsUnixMs: int = 0, timeoutMs: int = 60000, readyWaitSeconds: float = 0.0, idempotencyKey: str \| None = None)` | `bytes` | `payload` is your serialized request of type `payloadTypeUrl`; `payloadSerializationFormat` is an `opnet_types_pb2.OpNetPayloadType` value (`PROTO`, `JSON` or `CUSTOM`). `deadlineTsUnixMs` is an absolute deadline in unix ms; `timeoutMs` is the relative timeout used when no absolute deadline is given (0). The cluster holds one request at most 90 s: without `idempotencyKey`, a `timeout_ms` above 90 000 raises `ValueError` before anything is sent (the cluster would refuse it `INVALID_ARGUMENT`, 400); a longer call uses `idempotencyKey`, and when the cluster answers 202 `CALL_IN_PROGRESS` the SDK resends the key with the time left until the reply or the deadline (see [boundary design §9](../../lumecode/actgraph/MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)). While the app's job is submitted but not started the cluster answers `JOB_NOT_STARTED`, which is retried every 0.5 s for up to `readyWaitSeconds` (0: raised at once). Returns the reply's payload bytes, which you decode as the reply message. `idempotencyKey` (1 to 256 bytes of UTF-8, else `ValueError` before sending; `None` sends none) names the call, sent as `idempotency_key` on every ready-wait retry with the time left to one absolute deadline as `timeout_ms`: with a key, the deadline (and replay window) is fixed at the first attempt as ready-wait plus timeout (now + `readyWaitSeconds` + `timeoutMs`, so the call still gets at least `timeoutMs` once the job has started) unless `deadlineTsUnixMs` gives one, which also ends the ready-wait (the last `JOB_NOT_STARTED` is raised rather than an attempt sent past it). The key is scoped to the cluster and the job the app resolves to: until that deadline every call with the key returns the first call's reply, which the job runs at most once within the substrate's deduplication horizon (managed cluster API boundary design §11, "Horizons"). Raises `SyncCallOutcomeUnknownError` when the call may or may not have run: resend with the same `idempotencyKey` and the same `deadlineTsUnixMs` to run it at most once. See [Idempotency keys](#idempotency-keys) for every answer. |

### `AsyncJobClient`

Message injection helper for async jobs.

| Method | Signature | Returns | Notes |
| --- | --- | --- | --- |
| `__init__` | `AsyncJobClient(*, rootClient: Client, appId: str)` | `None` | Typically obtained via `Job.asyncClient()`. |
| `async_injectMessage` | `async_injectMessage(*, payload: bytes, payloadTypeUrl: str, payloadSerializationFormat: int = OpNetPayloadType.PROTO, deadlineTsUnixMs: int = 0, timeoutMs: int = 60000, readyWaitSeconds: float = 0.0, idempotencyKey: str \| None = None)` | `InjectResult` | Inject one message into the bound app's job; the arguments are `SyncJobClient.async_call`'s, and a repeated `idempotencyKey` is as `Client.async_injectMessage`'s. |

### Results

| Dataclass | Fields | Returned By |
| --- | --- | --- |
| `JobInfo` | `jobId`, `status`, `owner`, `appId`, `jobType` (`"sync"`/`"async"`; `None` only as described in [Submit by reference](#submit-by-reference)), `createdAt`, `updatedAt` (RFC 3339 strings or `None`) | `async_submitJob`, `async_listJobs`, `async_getJobInfo` |
| `JobStatus` | `jobId`, `status`, `message`, `updatedAt` | `async_getJobStatus`, `Job.async_getStatus`, `async_waitForStatus` |
| `CancelResult` | `jobId` | `async_cancelJob`, `Job.async_cancel` |
| `DeleteResult` | `jobId` | `async_deleteJob`, `Job.async_delete` |
| `InjectResult` | `accepted` (the link accepted it, not that operators processed it), `traceId` (generated by the cluster) | `async_injectMessage` |

A sync call returns the reply's payload bytes, not a dataclass.

### Idempotency keys

A sync call or an inject that raised `SyncCallOutcomeUnknownError` may have
run. To make resending it safe, pass `idempotencyKey` -- a string of 1 to 256
bytes of UTF-8 you choose per logical call, e.g. an order id -- and resend
with the same key and the same `deadlineTsUnixMs`. With the default
(`deadlineTsUnixMs=0`) the SDK fixes the deadline internally and does not
return it, so a caller who will resend by hand passes `deadlineTsUnixMs`
itself. A resend carrying a later deadline is still answered: the cluster
clamps its wait, and its scatter of the call, to the first request's deadline.

A keyed call has one absolute deadline: the SDK fixes it before the first
attempt (`deadlineTsUnixMs`, else now + `readyWaitSeconds` + `timeoutMs`) and
every attempt sends the time left to it as `timeout_ms`. The wire carries only
`timeout_ms`, never an absolute deadline, which would depend on the caller's
clock; the cluster takes the deadline on arrival, on its own clock. That
deadline is also the key's replay window: the cluster keeps a sync call's reply
until then, and answers every call with the key from it.

| A sync call with a key, first or repeat, to the same job | Result |
| --- | --- |
| The call finished | Its reply; the job ran it at most once within the substrate's deduplication horizon (managed cluster API boundary design §11, "Horizons": a pending call whose scatter receipt has rotated out could be scattered twice). |
| The call is still running | Waits for it and returns its reply. A repeat sending a later deadline still ends at the first call's. |
| No reply by the deadline (the earlier of this request's and the first's) | `SyncCallOutcomeUnknownError` (504 `OUTCOME_UNKNOWN`, not retryable). |
| The deadline passed before the request was sent | `ClusterApiError` `DEADLINE_EXCEEDED` (504, not retryable): resending the same deadline can never succeed. |
| The key was already used and its window has closed (a repeat sending a later deadline after the first's passed) | `ClusterApiError` `ALREADY_EXISTS` (409, not retryable): "this idempotency key was already used and its window has closed; its outcome is not retained". |
| The job retains too many keyed calls | `ClusterApiError` `RESOURCE_EXHAUSTED` (429, retryable); nothing was sent. |
| The cluster's substrate did not answer | `ClusterApiError` `UNAVAILABLE` (503, retryable): resend with the same key and deadline. That is safe while the app's job is the same; if the app's job has been replaced, the resend is a new call on the new job. |
| The call ran, and its reply is over the cluster's limit (4096 bytes by default) | `ClusterApiError` `FAILED_PRECONDITION` (400, not retryable) with `reason` `IDEMPOTENT_REPLY_TOO_LARGE`, to every call with the key, the first included: "performed; its reply is too large to retain for an idempotent call". |

Read the reason from the exception:

```python
try:
    reply = await client.async_call(payload=..., payloadTypeUrl=..., idempotencyKey="order-42")
except ClusterApiError as error:
    if error.reason == "IDEMPOTENT_REPLY_TOO_LARGE":
        ...  # the call ran; read its outcome through your own request
    raise
```

An inject repeated with its key to the same job, within the substrate's
deduplication horizon (managed cluster API boundary design §12), is stored once
and answered `accepted` with the stored message's `traceId`; the first payload wins. A keyed
inject needs the same deadline, and one past on arrival is `DEADLINE_EXCEEDED`
(504, not retryable).

The cluster holds one request at most 90 s (managed cluster API boundary
design §9, §11). A keyed sync call still running then, before its deadline,
answers 202 `CALL_IN_PROGRESS`, retryable, carrying the envelope's `job_pin`:
an opaque pin of the job the call runs on, derived per job, never the job id.
The SDK re-sends the same key with the time left until the deadline, and that
pin as the body's `expected_job_pin`, so the call ends as in the table above,
and once a 202 was seen a deadline that passes is
`SyncCallOutcomeUnknownError`. If between re-sends the app's job is replaced,
the app has no job, or its job is not started, the cluster sends the re-send
nowhere and answers 504 `OUTCOME_UNKNOWN` (`SyncCallOutcomeUnknownError`): the
call is never run again on another job. A 202 without a valid `job_pin`, or
with another pin than the first 202's, raises `ClusterApiError`
`INVALID_RESPONSE`. `expected_job_pin` without `idempotency_key`, or not 32
lowercase hex characters, is refused `INVALID_ARGUMENT` (400).
`CALL_IN_PROGRESS` is the sync call's only: a keyed inject unanswered after 90 s
is `UNAVAILABLE` (503, retryable; resend with the same key), an unkeyed one
`SyncCallOutcomeUnknownError`. Without a key, a `timeoutMs` above 90 000 raises
`ValueError` before sending (the cluster refuses it `INVALID_ARGUMENT`, 400):
use a key. An SDK older than this reads the 202 as a reply and fails: upgrade
the SDK with the cluster.

The key is scoped to the cluster and the job the app resolves to when the call
is sent: the same key on a new job of the app is a new call. The SDK sends the
same key on every `JOB_NOT_STARTED` retry within `readyWaitSeconds`. Past its
deadline a key is not safe to reuse: the cluster remembers spent keys by count,
not by time (managed cluster API boundary design §11, §12), and a repeat older
than that runs again. A different payload under the same key is not detected.
Without a key every call and every inject is new.

### Exceptions

| Exception | Fields | Raised When |
| --- | --- | --- |
| `ClusterApiError` | `code`, `message`, `request_id`, `retryable`, `status`, `reason` | The cluster API refused or failed a request; the fields are its error envelope (`code` such as `FAILED_PRECONDITION`, `NOT_FOUND`, `UNSUPPORTED_SDK_VERSION`; `reason`, empty unless the envelope refines the code, e.g. `IDEMPOTENT_REPLY_TOO_LARGE`) and the HTTP status. Quote `request_id` when asking about a failure. |
| `SyncCallOutcomeUnknownError` | as `ClusterApiError`, `code` `OUTCOME_UNKNOWN` | A request that changes something may or may not have been applied. A sync call may not have run (it reached the job and no reply came in time). The outcome is unknown after send for a submit, a start, a cancel, a delete, a sync call and an inject: the connection broke after sending, or something in front of the cluster API answered a server error such as 502, 504 or 524. Retry only with your own idempotency key: a submit's capability token is one, and a sync call or an inject takes `idempotencyKey`; resend with the same key (see [Idempotency keys](#idempotency-keys)). |
| `JobResolutionError` | `jobId`, `reason` | The cluster lists no job with that id. |
| `JobClientTypeError` | `requestedType` | Unsupported `Job.client(type=...)` selector. |
| `JobTypeMismatchError` | `jobId`, `requestedType`, `actualType` | Requested sync/async client mismatches actual job type. |
| `ConfigQueryClientError` | error-specific | Config query lookup failed (operator-side `async_getRequiredStringConfigValue`). |

Transport failures are `ClusterApiError`s with `status` 0 and no
`request_id` (managed cluster API boundary design §14). Nothing sent (a name
that does not resolve, a refused connection, a failed TLS handshake or
certificate check, a connect timeout) is `CLUSTER_NOT_REACHABLE`, not
retryable; ask Cluster Manager why the cluster cannot be reached. A read whose
connection broke after sending, or that was not answered in time, is
`DEADLINE_EXCEEDED`, retryable. A submit, a start, a cancel, a delete, a sync
call or an inject whose connection broke after sending -- not answered in time
included -- raises `SyncCallOutcomeUnknownError` instead, since it may have
been applied.

## Workload Connection Credentials (`googleCredentials`)

A workload reaches a customer's Google Cloud project through a `WORKLOAD`
connection. `googleCredentials(connectionId)` returns a
`google.auth.credentials.Credentials` for the connection's customer service
account; pass it to any Google client library.

```python
from google.cloud import storage
from lumesof.actgraph import googleCredentials

credentials = googleCredentials(connection_id)
client = storage.Client(project="customer-project", credentials=credentials)
```

- **Where the token comes from.** The credential asks
  `https://creds.api.<ordinary audience>` for the connection's short-lived
  assertion (`workload.oidc-token`), as the calling workload's own identity
  (`Credentials`), and exchanges it with Google STS and IAM in this process.
  The domain is the one the cluster's Security Controller reports; no flag or
  environment variable names it. The call fetches the connection's
  configuration and first assertion once, at construction.
- **Refresh.** The credential reports itself expired 15 minutes before the
  Google token's expiry, so a client library refreshes it early.
- **Retries.** A refresh never sleeps: it makes one attempt, and the Lumesof
  token request inside it is a single call bounded at 10 seconds. While the current
  Google token is unexpired (the last 15 minutes), a transient failure (no
  connection, a timeout, HTTP 429 or any 5xx from `creds.api`, STS or IAM, or
  the cluster's Security Controller unavailable) keeps that token and schedules
  the next attempt with full-jitter backoff -- 1 s, doubling, capped at 2
  minutes; a refresh before then returns at once, so requests keep going out
  with the valid token. Once the token has expired, or before the first one,
  a failure is raised. A refusal (`creds.api` 401, 403, 404, 409 or 422, or a
  non-transient STS or IAM error) is raised at once.
- **Errors.** Every failure is a `google.auth.exceptions.GoogleAuthError`: an
  STS refusal is an `OAuthError`, a connection failure to STS or IAM a
  `TransportError`, and a failure to get the assertion a `RefreshError`
  that carries the `creds.api` HTTP `status` when there was one.
- **Synchronous.** Like google-auth, construction and `refresh` block. On a
  thread with a running event loop both raise `RuntimeError`; an async caller
  runs them off the loop:

```python
import asyncio
import google.auth.transport.requests

credentials = await asyncio.to_thread(googleCredentials, connection_id)
await asyncio.to_thread(credentials.refresh, google.auth.transport.requests.Request())
```

## Proto Contracts (`Proto` Namespace)

Import:

```python
from lumesof.actgraph import Proto
```

### `Proto.flow_server`

Flow Server's protobuf contract. The lifecycle API above does not take or
return these messages; it is exported for code that works with the job
model's types directly, e.g. `JobStatus` and `StartupPolicy`.

### `Proto.dag`

Used for DAG graph materialization.

Common types:

- `Dag`
- `Operator`
- `Port`
- `Link`
- `OperatorInstancePolicy`
- `Port.Direction`
- `Link.LinkType`

### `Proto.opnet_types`

Used for runtime payload/message typing and operator publish/dispatch.

Common types:

- `OpNetMessage`
- `MessageContext`
- `OpNetPayloadType`
- `OpNetPayloadType.SerializationFormat`
- `Result`

### `Proto.operator`

Operator sidecar proto contract module. This is mainly needed when interacting directly with low-level operator-sidecar messages/RPCs.

## Public Helper Namespaces

### `lumesof.pylib.Net`

`Net` exposes `NetTarget` parser/holder utilities.

```python
from lumesof.pylib import Net

parsed = Net.NetTarget.parseTarget("tcp://127.0.0.1:50070")
```

Use this surface when you need strict target parsing/normalization for `tcp://` and `unix:///` endpoints.

### `lumesof.actgraph.Test` and `lumesof.actgraph.test`

`Test` is a lazy namespace exposing test utilities for standalone operator and graph testing.

Standalone operator-sidecar helpers:

> **Removed:** `standalone_operator_sidecar` was exported here and is not any
> more. It named the packaged sidecar binary's entry point, which has been
> deleted along with its app image. There is no replacement to import:
> `StandaloneOperatorTestDriver` hosts the sidecar in the caller's own process
> and is handed no sidecar module. Code that referenced this name was reaching
> for a process that is not started any more; delete the reference.

- `FileBackedOpNetProxy`:
  - Role: `OpNetProxy` implementation backed by ingress files (read-once queue) and egress files (append-only).
  - Constructor:
    - `FileBackedOpNetProxy(ingressFilesByPort, egressFilesByPort, ingressPortOrder, ackReportUdsPath=..., ackReportSink=...)`
    - Ack/nack reports go to exactly one transport, and supplying both or
      neither raises `ValueError`:
      - `ackReportUdsPath`: Unix socket path. Each report is written as one
        JSON line, for a listener in a separate process.
      - `ackReportSink`: async callable awaited once per report, for a
        listener in the same process (no socket hop).
    - Either transport reports the same `port`, message id and `ack`/`nack`
      status; a report that fails to be delivered returns a failed `Result`
      rather than raising.
  - Common runtime methods:
    - `async_setup(...)`
    - `async_getOpNetMessage()`
    - `async_putOpNetMessage(...)`
    - `async_ack(...)`
- `encodeDelimitedMessage`:
  - Role: helper that length-prefixes raw protobuf bytes for file-backed framing.
- `decodeDelimitedDeliverRequests`:
  - Role: helper that decodes length-prefixed `DeliverRequest` records from file payload bytes.

Standalone operator test contracts:

- `IngressGenerator`:
  - Role: user extension point to generate ingress test data.
  - Method users implement:
    - `generate(writableFilePath) -> Sequence[(message_id, "ack"|"nack")]`
- `EgressVerifier`:
  - Role: user extension point to validate egress test data.
  - Method users implement:
    - `verify(readableFilePath) -> None` (raise while output is invalid/incomplete)
- `StandaloneOperatorTestDriver`:
  - Role: runs one operator as a **Docker container** against a sidecar hosted in
    the driver's own process. Nothing is packaged or uploaded.
  - Substrate: the driver binds one Unix socket and bind-mounts its directory
    into the container at the Pod-contract path
    `/var/run/lumeflow/opnet/sidecar.sock`. That socket is the only thing that
    crosses into the container; the ingress and egress files stay in the driver's
    process and were never a transport.
  - What runs where: `InProcessOperatorSidecar` wires `FileBackedOpNetProxy`
    (the same one documented above), `OperatorStatusTracker` and
    `SimpleOperatorSidecar` together in the caller's own interpreter and serves
    them on that socket; `buildStandaloneOperatorLaunchSpec` renders the
    container and `DockerClientAdapter` runs it. `FileBackedOpNetProxy` aside,
    these are internals -- named so the shape is legible, not exported through
    `Test`, and not intended to be constructed by callers. Two processes, not
    two: there is no packaged sidecar binary, app image, or upload step.
  - **Scope of evidence: a green run is evidence about the operator, and about
    nothing else.** The sidecar it talked to is the Python `SimpleOperatorSidecar`
    in the caller's process, not the C++ `sidecar_main` a cluster runs. There is
    no OpNet substrate, no braft, no control plane, and no second node; ingress is
    read from local files and egress is appended to local files. What passing
    proves is that the image starts, resolves the Pod-contract socket, parses its
    argv, handles the messages it was handed, and emits what the verifier
    expects. **It says nothing about OpNet, nothing about the substrate, and
    nothing about the C++ sidecar.** `StandaloneGraphTestDriver` is the driver
    that exercises those, because it runs the real `sidecar_main`.
  - Prerequisites: a reachable Docker daemon and the operator image on it. The
    Docker client is built lazily, on the first operation that needs it, so
    importing the SDK and constructing the driver require neither.
  - Main API:
    - constructor with `operatorDockerImage`, `operatorName`, `opnetNodeId`
    - optional `instanceRoot=` (where the socket directory is created, `/tmp` by
      default), `operatorInitArgs=` (the operator's own `defineInitArgs` flags),
      and `config=` (`LocalExecutorConfig`; `worldWritableSocketDir=True` widens
      the instance directory to `0777` and the socket to `0666` and drops
      `--group-add`, for daemons that do not share the host's group namespace)
    - `addIngressGenerator(port=..., generator=...)`
    - `addEgressVerifier(port=..., verifier=...)`
    - `async_run()`

Standalone graph test contracts:

- `SyncGeneratorAndVerifier`:
  - Role: request/response test contract for sync graphs.
  - Methods users implement:
    - `generate() -> Any | None`
    - `verify(message: Any) -> bool`
- `AsyncGeneratorAndVerifier`:
  - Role: injection + deferred verification contract for async graphs.
  - Methods users implement:
    - `startVerifier() -> None`
    - `generate() -> Any | None`
    - `getVerificationResult() -> bool`
- `BasePublisher`:
  - Role: abstraction for publishing graph dependencies before standalone graph runs.
  - Method users implement:
    - `publish() -> None`
- `FlowServerFactoryContext`:
  - Role: configuration/context object passed into custom flow-server factories used by standalone graph tests.
  - Contains cluster/session and dependency clients/targets needed to build `FlowServerService`.
- `StandaloneGraphRunContext`:
  - Role: runtime context optionally provided to generator/verifier implementations.
  - Core fields:
    - `clusterId`, `jobId`, `sessionMaker`, `flowServerStub`
- `StandaloneGraphTestDriver`:
  - Role: end-to-end standalone graph runner (publish -> submit -> start -> sync call or async inject -> verify -> cleanup).
  - Substrate: each operator runs as a **Docker container** beside a native
    `sidecar_main` subprocess, against the same socket path a Pod provides.
  - Prerequisites: a reachable Docker daemon, and
    `//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:sidecar_main` in
    the test target's `data`.
  - Bazel only: this driver and the five names listed with it run only under
    Bazel; from the pip wheel they raise an `ImportError` that says so.
  - Main API:
    - constructor with `graphObject`, `publisher`, and sync/async generator-verifier contract
    - optional `sidecarBinaryPath=` (defaults to the runfiles copy) and
      `localInstanceRoot=` (defaults to `/tmp`)
    - `async_run()`

`test` is an alias of `Test`.

## Verbose Annotation Walkthrough

`lumecode/test_apps/promise_smoketest` shows the canonical style.

### Operator annotations in practice

The operators in this app define `@operator_ports(...)` with explicit protobuf type URLs for each ingress/egress port, then implement exactly matching handlers via `@Operator.on_ingress(...)`.

This pairing is critical because:

- Graph wiring validates directional and payload compatibility by reading descriptor port contracts.
- Runtime dispatch validates that each declared ingress can be executed by a concrete handler.
- Contract drift is caught at startup/materialization time instead of silently failing during traffic.

## End-to-End Snippets

### Submit async ingest and inject a message

```python
from lumesof.actgraph import Client

sdk = Client("https://<cluster-api-host>")
info = await sdk.async_submitJob(
    owner=owner,
    serializedDag=dag.SerializeToString(),
    capabilityToken=token,
    appId="ingest",
    startJob=True,
)
job = await sdk.async_getJob(jobId=info.jobId)
result = await job.asyncClient().async_injectMessage(
    payload=request.SerializeToString(),
    payloadTypeUrl="type.googleapis.com/example.Ingest",
)
await sdk.async_close()
```

### Submit sync graph and call it

```python
from lumesof.actgraph import Client

sdk = Client("https://<cluster-api-host>")
info = await sdk.async_submitJob(
    owner=owner,
    serializedDag=dag.SerializeToString(),
    capabilityToken=token,
    appId="orders",
    startJob=True,
)
job = await sdk.async_getJob(jobId=info.jobId)
reply = await job.syncClient().async_call(
    payload=request.SerializeToString(),
    payloadTypeUrl="type.googleapis.com/example.Request",
    timeoutMs=5000,
)
response = example_pb2.Response.FromString(reply)
await sdk.async_close()
```

## App Walkthrough (`lumecode/test_apps/doc_search`)

`doc_search` is a complete app on this SDK: a terminal chat with an agent that
indexes a documentation site on request, answers questions from the index with
citations, and reports how far the crawl has got. Its living design is
`lumecode/test_apps/doc_search/APP_DESIGN.md`; this section shows how the SDK
surfaces above fit together in it. The app code imports only `lumesof.actgraph`,
`lumesof.pylib`, its own protos (`doc_search.proto`) and the generated ORM of
`lumecode/crdb/schemas/doc_search_db`.

### Graph and call edges

`DocSearchGraph` in `lumecode/test_apps/doc_search/doc_search_flow.py` is one
`@graph_type("sync")` graph (`//lumecode/test_apps/doc_search:doc_search_flow`):

```text
front end --invoke--> chat --reply--> egress
call edges (CALL -> SERVICE): chat.index -> index-tool, chat.search -> search-tool, chat.status -> status-tool
regular links (a loop, so the graph calls setAllowLoops(True)):
    index-tool --seed--> frontier --task--> fetch --page--> extract --chunks--> embed
    fetch --result--> frontier(fetch_result)
    extract --links--> frontier(page_links)
```

- Each operator's descriptor comes from its class's `@operator_ports`
  (`operatorDescriptor`), so the graph and the operators cannot disagree. The
  `call` entries become `callPorts`, the `service` entries `servicePorts`.
- `buildDag(images=..., initArgs=...)` materializes the DAG and sets each
  operator's `instance_policy` to a fixed replica count (`OPERATORS`): `chat`
  2, `index-tool` 1, `status-tool` 2, `search-tool` 2, `frontier` 1, `fetch`
  4, `extract` 2, `embed` 2. Minimum and maximum are equal: Flow Server refuses
  a policy where they differ.
- Each operator is one `doc_search_operator` macro
  (`lumecode/test_apps/doc_search/operators.bzl`), which declares `<name>_lib`, its
  own lock `<name>_requirements` (with `lockfile =`), `<name>` (the binary),
  `<name>_image` and `<name>_test_load`, for example
  `//lumecode/test_apps/doc_search:chat_operator` and
  `//lumecode/test_apps/doc_search:chat_operator_image`.

### Tools are CALL ports

`ChatOperator` (`lumecode/test_apps/doc_search/chat_operator.py`) declares one
`"call"` entry per tool in its `@operator_ports`, each with a request and
response type and an optional `description`:

```python
"call": [
    {
        "name": "search",
        "description": "Search for the passages most relevant to a query. An empty index_id searches the 16 most recently published indexes; ...",
        "request": {"serialization_format": PROTO, "type_url": doc_search_pb2.SearchRequest.DESCRIPTOR.full_name},
        "response": {"serialization_format": PROTO, "type_url": doc_search_pb2.SearchResponse.DESCRIPTOR.full_name},
    },
    ...
]
```

Each tool operator handles its SERVICE port with `@Operator.on_service`: the
handler takes the request message and returns the response message.

```python
@Operator.on_service("search")
async def async_search(self, request):
    ...
    return response  # a doc_search_pb2.SearchResponse
```

The tool list is declared once. `chat_gemini.functionDeclarations`
(`lumecode/test_apps/doc_search/chat_gemini.py`) turns
`ChatOperator.operatorPorts().call` into one Gemini function declaration per
CALL port: named after the port, described by its `description`, with
parameters built from the request proto's fields. It refuses maps, recursive
messages, `bytes` fields and well-known types. A model function call that
names no port, or whose arguments do not parse as the port's request, becomes
an `invalid` call: no call is made and the model gets an error function
response instead. This helper is app code, not an SDK surface.

| Tool | Handler | Does |
|---|---|---|
| `index` | `IndexToolOperator` (`index_tool_operator.py`) | Validates the start URL and limits, inserts the index row keyed on `currentMessageId()` (a redelivered call returns the same `index_id`), emits the crawl seed, returns at once |
| `search` | `SearchToolOperator` (`search_tool_operator.py`, `search_index.py`) | Embeds the query; exact cosine top-k (at most 5) over the index's published version, read from its manifest, or with an empty `index_id` over the 16 most recently published indexes, hits merged by score and an unreadable index skipped; shards cached in memory per version, a manifest read trusted for `manifest_ttl_seconds` (default 10) |
| `status` | `StatusToolOperator` (`status_tool_operator.py`) | Reads progress ("pages embedded of pages discovered") from the progress database |

### `chat`'s Gemini loop

`chat`'s `on_ingress("request")` handler runs `async_answer`, a plain-Python
agent loop over `google-genai` function calling on Vertex AI:

0. **Retrieval.** Before the first model turn, one `search` call of the 16
   most recently published indexes (`index_id` empty, `top_k` 5) with the new
   message, started with `async_startCall(..., timeout=retrieval_timeout_seconds)`
   like any call, so a redelivery gets it back. Its hits scoring at least
   `retrieval_min_score` go into every turn's input (`ModelTurnInput.retrieved`)
   and reach the model as labelled retrieved context beside the message. It is
   best effort: no index published, no hit above the floor, or any failure of
   the call (any `PromiseErrorKind`, a timeout) means no context. The
   `scripted` model makes no retrieval.
1. **A model turn is a Promise task.** `async_modelTurn` is an
   `@Operator.task("model_turn", input=ModelTurnInput, output=ModelTurnOutput)`
   method. The handler starts it with `async_makePromise(self.async_modelTurn(turnInput))`
   and waits with `async_awaitFuture(future, timeout=120)`. The input carries
   the transcript, the new message and every earlier step (the model's
   content, its calls and their results); the output is either the calls to
   make or the reply.
2. **Calls.** The turn's calls are started with `async_startCall(port, request)`
   in the order the model returned them, then awaited together with
   `async_awaitFuture`. At most `max_calls_per_turn` (init arg, default 4) are
   made per turn; a call past the cap becomes an error function response.
3. **Results.** A call failing `PromiseErrorKind.APPLICATION` becomes an error
   function response for the next turn; `DEADLOCK`, `CANCELLED` and `DROPPED`
   fail the request (`toolResult`). The loop runs at most 8 model turns; at the
   cap `chat` replies that it stopped, with what it gathered.
4. **Reply.** The model gives only the answer text. `chat` adds the citations
   (each retrieved hit whose URL the answer names, then every hit of the
   model's searches, once per URL and heading path) and the progress (the
   latest status of each index, plus `REQUESTED` for an index it started that no
   status reported) from the calls, and emits one `ChatReply` on `reply`.

**Latency settings** (`chat` init args). A turn with results to answer from
(retrieved hits at or above `retrieval_min_score`, default 0.5, or an earlier
step) uses `model` with `thinking_budget_answer` (default 512) and
`max_output_tokens` (default 2048); any other turn only routes to the tools
and uses `route_model` (default empty: `model`) with `thinking_budget_route`
(default 0) and 1024 output tokens. A model that refuses a thinking budget
gets its requests with that budget without a thinking configuration from then
on. A step's recorded content goes back only to the model that produced it.
The retrieval is bounded by `retrieval_timeout_seconds` (default 5), and any
failure of it means no context. The model
gets the transcript's last `max_history_exchanges` exchanges (default 6). The
system instruction and the function declarations never change, so Vertex AI's
implicit prefix caching applies. `chat` and `search_tool` obtain their
credential and build their Google clients in `async_onStart`, logging a failure
and trying again on the first request.

Within a turn, `async_decideWithRetries` retries transient model and
credential failures (HTTP 408, 429, 5xx, a transport error other than a
timeout, a credential refresh failure google-auth marks retryable) with backoff from
1 s doubling to 16 s, within a 100 s budget; each model request gets the lesser
of 90 s and what remains. A timeout is not retried. A turn whose model still
fails records a reply saying so, and the request completes with it.

**Replay.** Promise tasks and calls draw on the activation's one Promise
ordinal counter, and a root is keyed by activation and ordinal. A redelivered
`chat` activation therefore gets each recorded model turn back with its
recorded output (`future.replayed`) instead of asking the model again, issues
the following calls in the recorded order, and gets their stored outcomes: the
sequence turn, calls, turn replays exactly. Without the task, a re-asked model
could answer differently and ordinal *n* would name another call.

`model_client=scripted` swaps Gemini for `chat_policy.ScriptedModel`
(`lumecode/test_apps/doc_search/chat_policy.py`), a deterministic model the shape
tests use to drive the loop, its tasks and its calls without Vertex AI.

### The 4096-byte inline outcome limit

A Promise task's output and a call's response are both Promise outcomes stored
inline, and the substrate refuses one whose serialized `Any` exceeds
`braft_opnet_state_machine_promise_max_inline_outcome_bytes` (4096 bytes by
default). A refused call response fails the call `APPLICATION`. `doc_search`
has no blob store, so each producer keeps its outcome under the limit itself:

| Producer | Bound |
|---|---|
| `chat`'s model turn (`boundTurnOutput`) | Each call's port and error text cut to 200 bytes. Over 4096 bytes: an answer is cut (marked `[answer cut to fit]`); for calls, the model's recorded content is dropped first (the next turn rebuilds it from the calls), then calls past the per-turn cap, then the largest calls become error responses, then trailing calls go; if one call still does not fit, the turn records a reply asking the user to rephrase. |
| `search_tool` (`boundedResponse`) | Each hit's text cut to `max_hit_text_bytes` (2 KiB); the whole response within `max_response_bytes` (3800, leaving room for the outcome's envelope). Hits go in rank order; the last that fits is cut on a character boundary; a hit that would keep under 200 bytes of text is dropped with every hit after it. |
| `status_tool` | One index is reported whole, its start URL shortened if needed. An empty `index_id` reads the 50 most recently updated indexes and reports, newest first, those that fit in 3800 bytes. |
| `index_tool` | `IndexResponse` is one id. |

### The crawl loop

The crawl is ordinary `on_ingress` handlers on regular links. Messages carry
references (ids, `gs://` object names), never page or chunk content.

- **`frontier`** (`frontier_operator.py`, one replica) owns URL state in the
  progress database (`tab_urls`, through `progress_db.py` and the generated
  ORM). A URL is enqueued at most once per index (primary key: index and URL
  hash), only within the index's scope, depth and page limits, and only when
  robots.txt allows it (`robots_txt.py`). It dispatches at most
  `max_fetches_per_host` (default 4) fetches per host and records fetch
  outcomes and page links. It reclaims an overdue row: one still `FETCHING`
  `fetch_timeout_seconds` (600 s) after its last change, or still `EXTRACTED`
  `embed_timeout_seconds` (1800 s) after it, returns to `QUEUED` and is
  dispatched again with the next attempt, or is `FAILED` after its third
  dispatch. The attempt travels on `FetchTask`, `FetchResult`, `PageLinks` and
  `ChunkBatch`; `frontier` ignores an outcome or links from a reclaimed
  attempt, and `embed` drops such a chunk batch. Each fetch task's output slot
  is keyed on its dispatch (index, URL hash, attempt) with
  `Operator.outputIdempotencyScope`, so a redelivered message re-emits the
  tasks in flight and each reaches `fetch` once.
- **`fetch`** (`fetch_operator.py`) GETs the page, stores it as
  `indexes/<index_id>/raw/<url_hash>` in the bucket, reports the outcome to
  `frontier` and hands the page to `extract`.
- **`extract`** (`extract_operator.py`, `html_extraction.py`) turns an HTML
  page into links (back to `frontier`) and heading-aware chunks, written as
  `indexes/<index_id>/chunks/<url_hash>.json` and handed to `embed`. A page
  that is not HTML is reported `SKIPPED` (unsupported type).
- **`embed`** (`embed_operator.py`, `embed_index.py`) embeds a page's chunks
  with Vertex AI, writes them into shards
  (`indexes/<index_id>/shards/<shard_id>.json`, written once and sealed),
  moves the page to `EMBEDDED`, and publishes: in one database transaction the
  sealed shards move into version `published_version + 1`; after it commits,
  the version manifest `indexes/<index_id>/published.json` is written with a
  generation precondition, so a stale writer cannot replace a newer manifest.
  The database always leads the manifest. `shard_format.py` holds the shard and
  manifest format that `embed` writes and `search_tool` reads.

A redelivered handler rewrites the same keys, so a page is never counted
twice. Emits and `embed`'s shard writer keys come from `currentMessageId()`
(`frontier`'s fetch tasks from their dispatch, above); the raw page and chunks
objects and the `tab_urls` rows are keyed by index and URL hash; the index row
is deduplicated by its unique `request_key`. GCS is reached through
`gcs_objects.py`, the GCS JSON API over `httpx`.

**The address guard.** A start URL comes from a chat user and links from
crawled pages, so `fetch`'s pages and `frontier`'s robots.txt reads both go
through one guard, `safe_http.GuardedHttp` (`lumecode/test_apps/doc_search/safe_http.py`,
`//lumecode/test_apps/doc_search:safe_http`). Before every request, the first and
each redirect hop, it resolves the host and refuses it unless every address is
globally routable (no private, loopback, link-local (the metadata server
included), shared, multicast, reserved, unspecified or IPv6 site-local address), then connects to the vetted
address with the host name in `Host` and SNI, so a second DNS answer cannot
redirect the connection. Only ports 80 and 443 are allowed unless the
operator's `allowed_ports` adds more; the client ignores proxy settings and
keeps no idle connection. A refused page is a `FAILED` fetch.

### Workload connections

Each operator that holds access runs under its own workload identity and
reaches the customer's Google Cloud through its own workload connection, named
by its `connection_id` init arg. Every Google client takes the credential
from `lumesof.actgraph.googleCredentials(connectionId)` (see
[Workload Connection Credentials](#workload-connection-credentials-googlecredentials))
explicitly; none uses ambient credentials:

| Operator | Credential reaches |
|---|---|
| `chat` | Vertex AI (Gemini) |
| `index_tool`, `status_tool`, `frontier` | The progress database (Cloud SQL, IAM database authentication) |
| `search_tool` | Vertex AI (embeddings); the bucket (read) |
| `fetch`, `extract` | The bucket |
| `embed` | Vertex AI (embeddings); the bucket; the progress database |

`googleCredentials` and its `refresh` block and refuse a thread with a running
event loop, so the operators build and refresh it off the loop:

```python
credentials = await asyncio.to_thread(googleCredentials, connection_id)
await asyncio.to_thread(credentials.refresh, google.auth.transport.requests.Request())
```

The Cloud SQL Python Connector refreshes on its own loop, so `progress_db.py`
wraps the credential in `LoopSafeCredentials`, which refreshes it on a worker
thread before each connection. `--db_target` replaces the connector with a
direct connection, which the tests use against the in-memory PostgreSQL.

### The terminal front end

`//lumecode/test_apps/doc_search/frontend:doc_search_frontend` is a `textual`
terminal chat: a transcript, a progress line and an input box.

```bash
bazel run //lumecode/test_apps/doc_search/frontend:doc_search_frontend -- --config doc_search.json
```

- **Config** (`frontend/frontend_config.py`): the cluster (`cluster`, optional
  `provider`), the job's `appId`, the DAG as protobuf JSON (`dagFile`, the file
  `lumectl jobs submit --dag-file` reads), per-operator `initArgsOverrides`,
  and the progress database (`progressDatabase`).
- **Start** (`frontend/startup.py`, `frontend/lumectl_access.py`): `lumectl
  clusters list --output json` gives the cluster API URL; `lumectl jobs list`
  finds the job by `appId`. With no job, the front end applies the progress
  database's migrations and grants as the user
  (`frontend/progress_db_migrations.py`), then runs `lumectl jobs submit
  --allow-loop` with each override as `--init-args-override
  <operator>.<key>=<value>`. A created but unstarted job is started with
  `lumectl jobs start`.
- **Each message** (`frontend/chat_session.py`) is one
  `SyncJobClient.async_call` on `Client(base_url=<cluster API URL>)` with a
  120 s timeout, carrying a `ChatRequest` with the last 20 transcript turns,
  each cut to 2 KiB. No `lumectl` process runs per message. The reply's answer
  and citations join the transcript; its progress updates the progress line.

### Tests

| Target | Covers |
|---|---|
| `//lumecode/test_apps/doc_search:doc_search_shape_test` | The whole graph on the standalone driver, with the scripted model and the synthetic site: an index returns before its crawl ends, depth and page counts, mid-crawl answers, crawl and `chat` redelivery without double counting or a second model request |
| `//lumecode/test_apps/doc_search:chat_agent_test` | `chat`'s loop and Gemini model against a real `google-genai` client over `httpx.MockTransport` |
| `//lumecode/test_apps/doc_search:crawl_progress_test` | `index_tool`, `frontier` and `status_tool` on the in-memory PostgreSQL |
| `//lumecode/test_apps/doc_search:fetch_extract_test` | `fetch` and `extract` against a local site over a Unix socket and a GCS fake |
| `//lumecode/test_apps/doc_search:embed_test` | `embed`'s shards, sealing, publishing and redelivery |
| `//lumecode/test_apps/doc_search:search_tool_test` | Ranking, the per-version shard cache, a missing manifest |
| `//lumecode/test_apps/doc_search/frontend:frontend_test` | The front end on `textual`'s pilot against the real SDK client |
| `//lumecode/test_apps/doc_search/frontend:frontend_deploy_test` | The deploy path: migrations applied once, an absent job deployed |

## Examples (`lumesof.examples.even_odd`)

A ready-made sync graph you can submit and call from an app built on the wheel.
It builds the same DAG as the even/odd smoke test. The sorter and verifier
images are published to the SDK registry with every release.

- `EvenOddGraph(sorterImage=..., verifierImage=...)`: a `@graph_type("sync")`
  `Graph`. Ingress is the sorter's `input` port; egress is the verifier's
  `output` port.
- `NumberMessage`, `VerdictMessage`: the request and response protos. Send a
  `NumberMessage`; parse the answer as a `VerdictMessage`.
- `readLocalCapabilityToken(*, clusterId)`: the fixed capability token a
  `fake`-mode deploy stored in `lumectl`'s local state database
  (`~/.config/lumesof/lumectl.db`) on this machine. Raises `ValueError` when
  `clusterId` is not a UUID or the stored token is empty, `FileNotFoundError`
  when there is no token for the cluster, and `LocalStateError` when the
  database cannot be read. Every error names the input or the database.
- `resolveLocalCluster(selector)`: the cluster record `selector` (a name or a
  UUID, as `lumectl clusters list` shows it) names among the direct clusters
  `lumectl` recorded on this machine, matched as `lumectl --cluster` matches:
  UUID text against UUIDs only, any other text against names only. Its
  `clusterApiUrl` and `clusterUuid` are what an app dials and reads the token
  by. Raises `ValueError` for an empty selector or a name recorded on more
  than one provider (naming each match and its UUID), and `LookupError` when
  nothing matches (naming `lumectl clusters list`).
- `CLUSTER_ENV_VAR`: `LUMECTL_CLUSTER`, the environment variable the examples
  read the cluster from when no `--cluster` is given. There is no default
  cluster.

The first app (`lumesof.examples.first_app`) puts these together:

```bash
lumectl clusters create dev --provider=local ...
kubectl -n actgraph port-forward svc/cluster-api 8080:80 &
python -m lumesof.examples.first_app --cluster dev
```

## Notes and Compatibility

- Preferred graph API symbol is `Graph` (not `FlowGraph`).
- Preferred proto module for OpNet messages is `Proto.opnet_types`.
- Public operator proto namespace is available as `Proto.operator`.
- In the MVP a tool operator is isolated by its workload identity only: untrusted or model-generated code must not run as an MVP tool (see [Tool Operators And Durable Calls](WRITING_AN_ACTGRAPH_APPLICATION.md#30-tool-operators-and-durable-calls)).
- A Promise task's value is limited to 4 KiB inline by default; store a larger value yourself and fulfill with a `PromiseBlobRef`.
- If you need config lookups from SDK surface, use `async_getRequiredStringConfigValue(...)` and handle `ConfigQueryClientError`.
