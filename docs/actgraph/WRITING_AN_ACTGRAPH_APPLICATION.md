# Writing An ActGraph Application

Last Updated: November 25, 2026

This guide explains how to design, build, package, test, and invoke an ActGraph application.
It is written as a concept-first walkthrough, with code snippets only where they help clarify the model.

## 1) What An ActGraph Application Is

An ActGraph application is a directed dataflow graph.

- Operators are the nodes (processing steps).
- Links are the edges (data movement contracts between operators).
- A submitted graph becomes a job running in an ActGraph cluster.

The cluster is responsible for launching operator instances, wiring connectivity, and delivering typed payloads along links.
Your application code focuses on message schemas, operator logic, and graph topology.

For runtime architecture background, see [ARCHITECTURE.md](./ARCHITECTURE.md).

## 2) Running Example: Even/Odd Classifier

This guide uses a simple app with two operators:

1. `even-odd-sorter`: receives a number and routes it to either `even_out` or `odd_out`.
2. `even-odd-verifier`: receives the routed number and emits a verdict (`pass`/`fail`).

### Sync Version (Request/Response)

```text
caller request
   |
   v
[SYNC_INJECTOR link: link-input]
   |
   v
even-odd-sorter (input)
   |                 \
   | even numbers      \ odd numbers
   v                    v
link-even             link-odd
   |                    |
   v                    v
even-odd-verifier (even_in / odd_in)
   |
   v
[SYNC_RETRIEVER link: link-output]
   |
   v
caller response
```

### Async Version (Fire-and-Process)

```text
producer/injector
   |
   v
[ASYNC_INJECTOR link: link-input]
   |
   v
even-odd-async-sorter
   |                 \
   v                  v
link-even           link-odd
   |                  |
   v                  v
even-odd-async-evaluator
   |
   v
(out-of-band effect, e.g. collector write/report)
```

### Message Types In This Example

- `NumberMessage`: input number for sync flow.
- `VerdictMessage`: sync response payload.
- `NumberWithPortMessage`: async payload that includes destination collector port.

Mapping to links in sync flow:

1. `link-input` (`SYNC_INJECTOR`) carries `NumberMessage` from caller into graph ingress.
2. `link-even` and `link-odd` carry `NumberMessage` between operators.
3. `link-output` (`SYNC_RETRIEVER`) carries `VerdictMessage` back to caller.

This mapping is the key to understanding ActGraph: links are not only connections, they define external boundary semantics and payload contracts.

## 3) Sync vs Async Graphs (When To Use Which)

### Sync graphs

Use sync graphs when the caller needs a direct response to continue work.
Typical use cases include online agentic APIs, interactive workflows, and request/response services.

Important sync properties:

1. External ingress is represented by a `SYNC_INJECTOR` link.
2. External egress is represented by a `SYNC_RETRIEVER` link.
3. Jobs must carry a non-empty `app_id`.
4. `app_id` must be unique among active applications in the cluster.
5. The cluster uses `app_id` for bridge RPC routing to the correct active job.

In plain terms: sync graphs are for "send request, wait for answer" behavior.

### Async graphs

Use async graphs when eventual completion is sufficient and the caller should not block.
Typical use cases include ingestion pipelines, analysis jobs, enrichment tasks, and background fanout.

Important async properties:

1. External ingress is represented by an `ASYNC_INJECTOR` link.
2. There is no sync retriever path.
3. Work is injected as OpNet messages and processed asynchronously.
4. The graph itself does not provide per-item synchronous completion checks.
5. Completion is usually observed through out-of-band mechanisms (storage side effects, callbacks, logs, metrics, collector services).

In plain terms: async graphs are for "submit work, process eventually" behavior.

### Decision rule

- Choose sync when you need the response to complete the caller's next step.
- Choose async when eventual completion is enough and blocking would reduce throughput or user experience.

## 4) Recommended Authoring Workflow

Design first, then implement.

1. Define the processing steps as a graph: what operators exist and how data should flow.
2. Define message contracts for each edge (payload schemas).
3. Implement operators with explicit ingress/egress ports.
4. Build/package operators.
5. Instantiate operators and connect them in a graph class.
6. Build/package the graph.
7. Test operators and graph in standalone drivers.
8. Submit to cluster and invoke via sync bridge or async injection.

This is the same pattern `lumecode/test_apps/promise_smoketest` follows.

## 5) Define Message Contracts

Define payload schemas first because they become the contracts for both ports and links.

Minimal proto set for this guide:

```proto
syntax = "proto3";

package example.even_odd.v1;

message NumberMessage {
  int64 number = 1;
}

message VerdictMessage {
  int64 number = 1;
  string verdict = 2;
}

message NumberWithPortMessage {
  int64 number = 1;
  int32 port = 2;
}
```

Guideline: one port should carry one payload schema contract.

## 6) Implement Operators

### Operator and Port Concepts

An operator is a processing unit implemented by subclassing `Operator`.
Ports are declared with `@operator_ports(...)` and handlers are bound with `@Operator.on_ingress(...)`.

Each port declaration includes:

1. `name`
2. direction (`ingress` or `egress`)
3. serialization format (`PROTO` today)
4. payload `type_url`

The runtime validates that:

1. every declared ingress port has a handler,
2. every handler corresponds to a declared ingress port,
3. payload typing is compatible when links are wired.

An operator may also declare CALL and SERVICE ports, for durable calls to tool
operators, and KV stores, for state its replicas share: see
[30) Tool Operators And Durable Calls](#30-tool-operators-and-durable-calls) and
[31) Declared KV Stores](#31-declared-kv-stores).

### Writing Handlers That Survive Replay

ActGraph delivers at least once, so assume your handler will sometimes run twice
for the same input. An input is acked only after its handler returns, so a crash
after publishing an output but before the ack causes the whole handler to run
again.

The runtime absorbs most of that for you. Outputs published during ingress or
gather dispatch get **deterministic output slots**: the identity of an output is
derived from the input message ID, the output port, and how many times you have
already emitted on that port during this invocation. A second run reuses the
same slots, so OpNet recognizes the outputs as duplicates and your handler
finishes and acks normally instead of double-delivering downstream.

What that asks of you as an operator author:

1. **Keep your output call ordering deterministic.** The slot depends on *how
   many* emits you have already made on that port, so the Nth emit on a port
   must be the same logical output on every run. Emitting in a loop over a
   sorted collection is fine; emitting from `asyncio.gather(...)` onto the same
   port is not, because the ordering is then up to the scheduler. Outputs on
   different ports have independent counters and do not interact.
2. **Do not worry about producing identical bytes.** Two outputs assigned to one
   slot are treated as substitutable. Calling a nondeterministic model and
   producing a different answer on the second run is explicitly allowed.
3. **Make your own side effects idempotent.** Deterministic output identities
   only cover messages ActGraph carries. If your handler charges a card, writes
   to a bucket, or calls a third-party API, pass an idempotency key of your own.
   `Operator.currentMessageId()` gives you the current delivery's ID, which is
   stable across redelivery and is the right key to use.
4. **Publishing from outside a handler needs an explicit root.** A publish made
   outside ingress or gather dispatch has no invocation to derive a slot from and
   will fail rather than silently mint a random identity. Publish from handlers,
   or wrap the publish in `self.outputIdempotencyScope(root=...)` and supply the
   root yourself:

   ```python
   async def async_onStart(self) -> None:
       with self.outputIdempotencyScope(root=_OPENING_MESSAGE_ROOT):
           await self.async_emit(output_port="out", message=opening)
   ```

   Pick the root so that repeating the same work reuses it. A fixed constant for
   a once-per-deployment startup message means a crash loop cannot flood the
   graph with duplicates; a per-run identifier means each run publishes once.

Two limits worth being honest about. Duplicate detection is bounded: OpNet
remembers a bounded number of recent message IDs, so a replay arriving long
after the original is delivered as a new message. And this is at-least-once
delivery with deduplication, not exactly-once execution: your handler body can
still run twice, which is why point 3 matters.

Scatter/gather adds one more terminal case. If a gatherer's execution deadline
expires while a branch is still working, the gatherer no longer needs that
branch output. OpNet remembers the expired child ticket for a bounded horizon,
and a late publish is marked obsolete so the branch input can be acked instead
of retried forever. Obsolete means discarded, not committed. Increasing the
scatter timeout can make a request more likely to survive leader election, but the
timeout remains an execution policy separate from OpNet's bounded replay
retention.

### Sync Sorter Example (Annotated)

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "even_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncSorterOperator(Operator):
    @on_ingress("input")
    async def handleInput(self, *, input_port: str, message: Message) -> None:
        if not isinstance(message, even_odd_pb2.NumberMessage):
            raise TypeError("Expected NumberMessage")
        outputPort = "even_out" if message.number % 2 == 0 else "odd_out"
        await self.async_emit(output_port=outputPort, message=message)
```

What to notice:

1. one ingress handler,
2. deterministic routing to one of two egress ports,
3. port contracts and handler behavior align exactly.

### Sync Verifier Example (Annotated)

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "even_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.VerdictMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncVerifierOperator(Operator):
    @on_ingress("even_in")
    async def handleEvenInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=True)

    @on_ingress("odd_in")
    async def handleOddInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=False)

    async def _async_emitVerdict(self, *, message: Message, expectedEven: bool) -> None:
        if not isinstance(message, even_odd_pb2.NumberMessage):
            raise TypeError("Expected NumberMessage")
        verdict = "pass" if (message.number % 2 == 0) == expectedEven else "fail"
        await self.async_emit(
            output_port="output",
            message=even_odd_pb2.VerdictMessage(number=message.number, verdict=verdict),
        )
```

What to notice:

1. two ingress ports model two expected data paths,
2. each path is verified independently,
3. all results converge to one response port.

For complete concrete examples in this repo, see:

- `lumecode/actgraph/runtime/v1/operator/tests/even_odd_sync_sorter_operator.py`
- `lumecode/actgraph/runtime/v1/operator/tests/even_odd_sync_verifier_operator.py`

## 7) Package Operators With `lore_operator`

Use `lore_operator` (from `//bazel/lore:rules.bzl`) after you have:

1. a `lumesof_py_library` target for source,
2. a `lumesof_py_binary` target for runtime entrypoint.

Minimal pattern:

```bzl
load("//bazel/lore:rules.bzl", "lore_operator", "lore_operator_publish")

lore_operator(
    name = "even_odd_sync_sorter_operator",
    binary = ":even_odd_sync_sorter_operator_bin",
    operator_src = ":even_odd_sync_sorter_operator_lib",
    operator_class = "EvenOddSyncSorterOperator",
    publisher = "lumesof",
    slug = "even-odd-sync-sorter",
    description = "Routes numbers to even/odd ports",
    category = "demo",
    version = "0.1.0",
    visibility = "private",
    python_import_path = "example_apps.even_odd.image_descriptors.even_odd_sync_sorter_operator",
    target_visibility = ["//visibility:public"],
)

lore_operator_publish(
    name = "even_odd_sync_sorter_operator_publish",
    operator = ":even_odd_sync_sorter_operator",
)
```

### Artifacts produced by `lore_operator`

Per [bazel/lore/rules.bzl](../../bazel/lore/rules.bzl), this flow produces:

1. an OCI image artifact for the operator binary,
2. OCI labels carrying LORe metadata,
3. a generated Python descriptor module exposing `_IMAGE_DESCRIPTOR` (`OperatorImageDescriptor`),
4. provider metadata consumed by graph rules.

That generated descriptor module is what graph code imports to instantiate operator nodes with accurate port metadata.

## 8) Define The Graph With Graph API

A `Graph` class defines topology, ingress/egress boundaries, and wiring.

### Sync graph example

```python
from lumesof.actgraph import Graph, Proto, graph_type, materialize


@graph_type("sync")
class SyncEvenOddGraph(Graph):
    @materialize
    def buildDag(self) -> Proto.dag.Dag:
        self.setDagName("sync-even-odd-v1")

        # create operators from generated descriptor modules
        self.createOperatorFromImageDescriptor(name="even-odd-sorter", descriptor=sorterDescriptor)
        self.createOperatorFromImageDescriptor(name="even-odd-verifier", descriptor=verifierDescriptor)

        # external ingress -> sorter
        self.setIngress(
            to={"operator_name": "even-odd-sorter", "port_name": "input"},
            linkName="link-input",
        )

        # internal links
        self.connect(
            from_={"operator_name": "even-odd-sorter", "port_name": "even_out"},
            to={"operator_name": "even-odd-verifier", "port_name": "even_in"},
            linkName="link-even",
        )
        self.connect(
            from_={"operator_name": "even-odd-sorter", "port_name": "odd_out"},
            to={"operator_name": "even-odd-verifier", "port_name": "odd_in"},
            linkName="link-odd",
        )

        # verifier -> external egress
        self.setEgress(
            from_={"operator_name": "even-odd-verifier", "port_name": "output"},
            linkName="link-output",
        )

        return self.createDag()
```

Graph responsibilities to remember:

1. `@graph_type("sync"|"async")` defines boundary semantics.
2. `@materialize` marks the DAG builder method.
3. `setIngress` defines external entry path.
4. `setEgress` is sync-only and defines external response path.
5. `connect` wires internal operator-to-operator dataflow.

## 9) Package Graph With `lore_graph`

Use `lore_graph` to package graph library + publish pipeline metadata.

```bzl
load("//bazel/lore:rules.bzl", "lore_graph", "lore_graph_publish")

lore_graph(
    name = "sync_even_odd_graph",
    graph = "sync_even_odd_graph.py",
    graph_class = "SyncEvenOddGraph",
    operators = [
        ":even_odd_sync_sorter_operator",
        ":even_odd_sync_verifier_operator",
    ],
    target_visibility = ["//visibility:public"],
)

lore_graph_publish(
    name = "sync_even_odd_graph_publish",
    graph = ":sync_even_odd_graph",
)
```

### Artifacts produced by `lore_graph`

From [bazel/lore/rules.bzl](../../bazel/lore/rules.bzl):

1. a Python graph library target,
2. extracted graph manifest metadata,
3. generated operator publish targets for listed operators,
4. generated publisher module `<target>_publisher` with async `Publisher.publish()`,
5. graph-info metadata target used by `lore_graph_publish`.

In practice, `lore_graph_publish` runs the graph dependency publish pipeline (operator dependency publishing + graph metadata context).

## 10) Invoke A Sync Graph Through The Cluster API

For sync graphs, the caller sends request payload bytes and waits for response
payload bytes. The SDK talks to the cluster's cluster API -- one HTTP base URL --
and each call is one HTTP request; the cluster owns the substrate session
behind it. `startJob=True` makes submit wait for the job to be startable and
start it (within 60 s by default, `startTimeoutSeconds`); without it, start
the job later with `async_startJobWhenReady`.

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
syncClient = (await sdk.async_getJob(jobId=info.jobId)).syncClient()

replyBytes = await syncClient.async_call(
    payload=requestBytes, payloadTypeUrl=requestTypeUrl, timeoutMs=5000
)
# The reply's payload bytes: decode them as the graph's response message.
```

Operational notes:

1. `app_id` is required for every job.
2. `app_id` is the routing key used by bridge infrastructure.
3. `app_id` must be unique among currently active jobs in the cluster.
4. `SYNC_INJECTOR` and `SYNC_RETRIEVER` links form the external request/response boundary.
5. A call to an app whose job is submitted but not started is refused
   `JOB_NOT_STARTED`; `readyWaitSeconds` retries it for that long.

## 11) Submit Work To An Async Graph

For async graphs, you submit/inject work and do not wait for direct per-item response.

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
    payload=messageBytes, payloadTypeUrl=messageTypeUrl
)
```

Operational notes:

1. Async jobs carry an `app_id` too; the `ASYNC_INJECTOR` link, not the app id, makes the job asynchronous.
2. `ASYNC_INJECTOR` defines the external non-blocking ingress boundary.
3. The API provides eventual processing semantics, not sync request completion semantics.
4. Per-item completion is typically checked out-of-band (storage effects, report collectors, metrics, logs).

## 12) Standalone Testing Without Deploying Full App Stacks

ActGraph SDK exposes test drivers through `lumesof.actgraph.Test`.

### `StandaloneOperatorTestDriver`

Use this to validate one operator in isolation. The driver hosts the operator
sidecar **in its own process** and runs your operator as a **Docker container**
bind-mounted onto the socket path a Pod would give it, so an image that works
here has satisfied the same contract it will be held to in production.

Two processes, not three. `InProcessOperatorSidecar` wires the file-backed OpNet
proxy, the status tracker and `SimpleOperatorSidecar` together in your own
interpreter and serves them on one Unix socket; the launch spec renders the
container and the Docker client adapter runs it. There is no packaged sidecar
binary, app image, or upload step on this path.

**A green run here is evidence about your operator, and about nothing else.**
The sidecar it spoke to is the Python `SimpleOperatorSidecar` running in your
test process, not the C++ `sidecar_main` a cluster runs. There is no OpNet
substrate, no braft, no control plane and no second node; ingress is read from
local files and egress is appended to local files. Passing proves your image
starts, resolves `unix:///var/run/lumeflow/opnet/sidecar.sock`, parses its argv,
handles the messages it was handed, and emits what your verifier expects. **It
says nothing about OpNet, nothing about the substrate, and nothing about the C++
sidecar.** Those are `StandaloneGraphTestDriver`'s subject (§19.2), because that
driver runs the real `sidecar_main`.

You provide:

1. ingress generators (`IngressGenerator.generate(...)`),
2. egress verifiers (`EgressVerifier.verify(...)`),
3. operator image/name/node metadata.

Then call `await driver.async_run()`.

Nothing is packaged or uploaded on this path. Three optional parameters
customize the driver, and all three default correctly:

1. `instanceRoot=` -- where the per-run directory holding the socket and
   `operator.log` is created, `/tmp` by default. Do not point this into a Bazel
   sandbox: the directory is bind-mounted into a container, so the Docker daemon
   has to be able to resolve it.
2. `operatorInitArgs=` -- your operator's own `defineInitArgs` flags, appended
   after the driver's `--sidecar-uri` and passed through byte for byte.
3. `config=` -- a `LocalExecutorConfig`. Its `worldWritableSocketDir=True`
   fallback is for daemons that do not share the host's group namespace, where
   `docker run --group-add` cannot work at all. It widens **both** the instance
   directory (to `0777`) and the socket (to `0666`), and drops `--group-add`
   entirely; widening only the directory would leave a `0660` socket that every
   operator image with its own `USER` still cannot open. It grants every process
   on the machine access to the operator's transport, so it is logged loudly and
   is never a default.

You need a reachable **Docker daemon**, and your user in the `docker` group.
This is *not* checked up front: the Docker client is built lazily, on the first
operation that needs it, so importing the SDK and constructing the driver do not
require a daemon or even the `docker` wheel. A missing daemon therefore surfaces
at the first image check.

Reference tests:

- `lumecode/actgraph/runtime/v1/test_utils/tests/standalone_operator_driver_test.py`
  (hermetic; only Docker is faked)
- `lumecode/actgraph/runtime/v1/test_utils/tests/standalone_operator_driver_docker_test.py`
  (real daemon; the socket permission model)

```bash
# Hermetic. Runs anywhere, no daemon.
bazel test //lumecode/actgraph/runtime/v1/test_utils:standalone_operator_driver_test

# Real daemon. Tagged `manual`, so `bazel test //...` never picks it up on a
# machine without Docker; ask for it by name.
bazel test //lumecode/actgraph/runtime/v1/test_utils:standalone_operator_driver_docker_test
```

### `StandaloneGraphTestDriver`

Use this for end-to-end graph tests on local-hosted runtime components.

The graph driver and the five names listed with it (`SyncGeneratorAndVerifier`,
`AsyncGeneratorAndVerifier`, `BasePublisher`, `FlowServerFactoryContext`,
`StandaloneGraphRunContext`) run only under Bazel; from the pip wheel they raise
an `ImportError` that says so.

Sync mode contract (`SyncGeneratorAndVerifier`):

1. `generate() -> Any | None`
2. `verify(message: Any) -> bool`

Async mode contract (`AsyncGeneratorAndVerifier`):

1. `startVerifier()`
2. `generate() -> Any | None`
3. `getVerificationResult() -> bool`

Behavior highlights:

1. Async verifier runs on a dedicated event loop thread.
2. Driver auto-cancels test jobs in cleanup paths.
3. Driver enforces graph/generator mode compatibility.
4. Driver can consume a generated graph publisher (`<graph>_publisher.Publisher`) via `BasePublisher`.

Reference test:

- `lumecode/actgraph/runtime/v1/flow_server/tests/flow_job_lifecycle_test.py`

## 13) Bazel Command Cookbook

Build graph/operator targets (real repo targets):

```bash
bazel build //lumecode/test_apps/promise_smoketest:smoke_flow
bazel build //lumecode/test_apps/promise_smoketest:chunk_worker_operator
bazel build //lumecode/actgraph/runtime/v1/operator:even_odd_sync_sorter_operator
```

Run focused tests (operators, graphs, standalone drivers):

```bash
bazel test //lumecode/test_apps/promise_smoketest:smoke_flow_test
bazel test //lumecode/test_apps/promise_smoketest:promise_standalone_driver_test
bazel test //lumecode/actgraph/runtime/v1/operator:even_odd_operator_test
bazel test //lumecode/actgraph/runtime/v1/test_utils:standalone_operator_driver_test
bazel test //lumecode/actgraph/runtime/v1/flow_server:flow_job_lifecycle_test
```

## 14) Source References

Key files to study:

- LORe rule definitions:
  - [bazel/lore/rules.bzl](../../bazel/lore/rules.bzl)
- Descriptor/publisher generators:
  - [bazel/lore/generate_image_descriptor_lib.py](../../bazel/lore/generate_image_descriptor_lib.py)
  - [bazel/lore/generate_graph_publisher_lib.py](../../bazel/lore/generate_graph_publisher_lib.py)
- Runtime architecture:
  - [ARCHITECTURE.md](ARCHITECTURE.md)

If you follow the sequence in this guide, you move from concept -> contracts -> operators -> packaged artifacts -> graph -> invocation -> verification with a clear mental model at each stage.

## 15) Annotation Deep Dive

This section expands on the annotations and class contracts that make ActGraph code declarative.

### 15.1 `@operator_ports(...)`

`@operator_ports(...)` declares the public IO contract of an operator.

Why this matters:

1. It gives the runtime a machine-readable contract for wiring links.
2. It allows the graph author to discover valid ingress/egress ports.
3. It allows contract checks before runtime message processing.
4. It documents exactly what a component consumes and emits.

Contract fields and meaning:

1. `name`: symbolic identifier for a port, used in link wiring.
2. `serialization_format`: payload encoding type (for now typically `PROTO`).
3. `type_url`: schema identity of the payload type.
4. ingress vs egress: direction of the port and allowed operations.

Practical guidance:

1. Keep one schema per logical port.
2. Avoid overloading a single port with unrelated message unions.
3. Prefer explicit extra ports over one "multiplexed" mega-port.
4. Keep names aligned with business meaning (`raw_chunks`, `ranked_chunks`, `response`).

### 15.2 `@Operator.on_ingress("<port>")`

`@Operator.on_ingress("<port>")` binds a handler method to a declared ingress port.

Why this matters:

1. It is the runtime dispatch table for inbound messages.
2. It makes message handling per-port explicit and testable.
3. It avoids hidden runtime routing logic.

Common shape:

```python
@Operator.on_ingress("input")
async def handleInput(self, *, input_port: str, message: Message) -> None:
    ...
```

Behavioral expectations:

1. Validate message type quickly.
2. Perform deterministic processing.
3. Emit zero, one, or many outputs.
4. Fail fast on malformed payloads.

### 15.3 `@graph_type("sync" | "async")`

`@graph_type(...)` declares graph boundary semantics.

`sync` implies:

1. A request/response topology with retriever semantics.
2. Bridge-routed calls mapped by `app_id`.
3. Caller waits for a response payload.

`async` implies:

1. Fire-and-process topology.
2. Work submitted by injection semantics.
3. Completion observed through side effects/collectors.

### 15.4 `@materialize`

`@materialize` marks the method that constructs and returns a `Dag`.

Why this matters:

1. It gives rules and runtime a canonical graph-build entrypoint.
2. It ensures graph definition is explicit and reproducible.
3. It avoids side-channel DAG construction in constructors.

### 15.5 `on_delivery` Clarification

Operators can use delivery-related annotations/APIs where applicable in runtime behavior.
When you see operators using `on_delivery`, they are binding to runtime delivery events rather than regular ingress handlers.
In this authoring guide, we focus on `on_ingress` because it is the primary dataflow authoring path.
If your operator relies on delivery callbacks, document that explicitly in the operator contract and tests.

### 15.6 Annotation Design Checklist

Use this quick checklist before you package any operator:

1. Did you declare every ingress and egress port with `@operator_ports`?
2. Does every ingress port have exactly one `@on_ingress` handler?
3. Does every handler validate payload type before processing?
4. Are emitted payload schemas aligned with egress `type_url` definitions?
5. Are port names business-meaningful and consistent across graph links?
6. Are sync/async semantics reflected correctly at the graph boundary?

## 16) Full Sync App Walkthrough (Bottom-Up)

This section shows an end-to-end sync example with fuller code and narrative.
The `example_apps.even_odd_sync` (§16) and `example_apps.even_odd_async` (§17)
packages are illustrative layouts for your own repository, not content the
exported bundle ships. The runnable examples the bundle ships live under
`example_apps/actgraph/scatter_gather/` (in this repository, `examples/actgraph/scatter_gather/`).

### 16.1 Proposed package layout

```text
example_apps/even_odd_sync/
  even_odd_pb2.py                 # generated from proto (checked in or generated in build)
  even_odd_sync_sorter_operator.py
  even_odd_sync_verifier_operator.py
  sync_even_odd_graph.py
  tests/
    even_odd_sync_sorter_operator_test.py
    even_odd_sync_verifier_operator_test.py
    sync_even_odd_graph_test.py
  BUILD.bazel
```

### 16.2 Proto schema (expanded)

```proto
syntax = "proto3";

package example.even_odd.v1;

message NumberMessage {
  int64 number = 1;
}

message VerdictMessage {
  int64 number = 1;
  string verdict = 2;
  string reason = 3;
}

message BatchRequest {
  repeated NumberMessage items = 1;
}

message BatchVerdict {
  repeated VerdictMessage items = 1;
}
```

Why include batch types in a simple app:

1. It demonstrates how schemas evolve over time.
2. It shows future extension points without changing core topology.
3. It encourages up-front contract design.

### 16.3 Sorter operator (fuller example)

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "even_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncSorterOperator(Operator):
    @on_ingress("input")
    async def handleInput(self, *, input_port: str, message: Message) -> None:
        if not isinstance(message, even_odd_pb2.NumberMessage):
            raise TypeError(f"Expected NumberMessage, got {type(message)}")

        outputPort = "even_out" if message.number % 2 == 0 else "odd_out"
        await self.async_emit(output_port=outputPort, message=message)
```

Implementation notes:

1. No hidden mutable state for deterministic routing.
2. Immediate type checking gives clearer operator failures.
3. Emits exactly one output per input in this model.

### 16.4 Verifier operator (fuller example)

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "even_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "output",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.VerdictMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddSyncVerifierOperator(Operator):
    @on_ingress("even_in")
    async def handleEvenInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=True)

    @on_ingress("odd_in")
    async def handleOddInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=False)

    async def _async_emitVerdict(self, *, message: Message, expectedEven: bool) -> None:
        if not isinstance(message, even_odd_pb2.NumberMessage):
            raise TypeError(f"Expected NumberMessage, got {type(message)}")

        isEven = message.number % 2 == 0
        passes = isEven == expectedEven
        verdict = "pass" if passes else "fail"
        reason = f"number={message.number}, expectedEven={expectedEven}, isEven={isEven}"

        await self.async_emit(
            output_port="output",
            message=even_odd_pb2.VerdictMessage(
                number=message.number,
                verdict=verdict,
                reason=reason,
            ),
        )
```

Implementation notes:

1. Shared helper avoids duplicated verdict logic.
2. `reason` string improves debuggability in integration runs.
3. Explicit `expectedEven` expresses link semantics.

### 16.5 Sync graph definition (fuller example)

```python
from lumesof.actgraph import Graph, Proto, graph_type, materialize
from example_apps.even_odd_sync.image_descriptors import (
    even_odd_sync_sorter_operator as sorter_module,
)
from example_apps.even_odd_sync.image_descriptors import (
    even_odd_sync_verifier_operator as verifier_module,
)


@graph_type("sync")
class SyncEvenOddGraph(Graph):
    @materialize
    def buildDag(self) -> Proto.dag.Dag:
        self.setDagName("sync-even-odd-v1")

        sorter = self.createOperatorFromImageDescriptor(
            name="even-odd-sorter",
            descriptor=sorter_module._IMAGE_DESCRIPTOR,
        )
        verifier = self.createOperatorFromImageDescriptor(
            name="even-odd-verifier",
            descriptor=verifier_module._IMAGE_DESCRIPTOR,
        )

        self.setIngress(
            to={"operator_name": sorter.name, "port_name": "input"},
            linkName="link-input",
        )
        self.connect(
            from_={"operator_name": sorter.name, "port_name": "even_out"},
            to={"operator_name": verifier.name, "port_name": "even_in"},
            linkName="link-even",
        )
        self.connect(
            from_={"operator_name": sorter.name, "port_name": "odd_out"},
            to={"operator_name": verifier.name, "port_name": "odd_in"},
            linkName="link-odd",
        )
        self.setEgress(
            from_={"operator_name": verifier.name, "port_name": "output"},
            linkName="link-output",
        )

        return self.createDag()
```

Why this is a good starter graph:

1. One ingress, one egress, and two internal links.
2. Branching and reconverging topology is easy to visualize.
3. It exercises both operator dispatch and link correctness.

### 16.6 Sync BUILD.bazel example (fuller)

```bzl
load("//bazel/lore:rules.bzl", "lore_graph", "lore_graph_publish", "lore_operator", "lore_operator_publish")
load("//bazel/python:rules.bzl", "lumesof_py_library", "lumesof_py_test")

lumesof_py_library(
    name = "even_odd_sync_sorter_operator_lib",
    srcs = ["even_odd_sync_sorter_operator.py"],
    lumesof_deps = [
        "//lumesof:lumeflow",
    ],
    visibility = ["//visibility:public"],
)

lumesof_py_library(
    name = "even_odd_sync_verifier_operator_lib",
    srcs = ["even_odd_sync_verifier_operator.py"],
    lumesof_deps = [
        "//lumesof:lumeflow",
    ],
    visibility = ["//visibility:public"],
)

lore_operator(
    name = "even_odd_sync_sorter_operator",
    binary = ":even_odd_sync_sorter_operator_bin",
    operator_src = ":even_odd_sync_sorter_operator_lib",
    operator_class = "EvenOddSyncSorterOperator",
    publisher = "lumesof",
    slug = "even-odd-sync-sorter",
    description = "Routes numbers to even/odd ports",
    category = "demo",
    version = "0.1.0",
    visibility = "private",
    python_import_path = "example_apps.even_odd_sync.image_descriptors.even_odd_sync_sorter_operator",
    target_visibility = ["//visibility:public"],
)

lore_operator_publish(
    name = "even_odd_sync_sorter_operator_publish",
    operator = ":even_odd_sync_sorter_operator",
)

lore_operator(
    name = "even_odd_sync_verifier_operator",
    binary = ":even_odd_sync_verifier_operator_bin",
    operator_src = ":even_odd_sync_verifier_operator_lib",
    operator_class = "EvenOddSyncVerifierOperator",
    publisher = "lumesof",
    slug = "even-odd-sync-verifier",
    description = "Verifies parity path correctness",
    category = "demo",
    version = "0.1.0",
    visibility = "private",
    python_import_path = "example_apps.even_odd_sync.image_descriptors.even_odd_sync_verifier_operator",
    target_visibility = ["//visibility:public"],
)

lore_operator_publish(
    name = "even_odd_sync_verifier_operator_publish",
    operator = ":even_odd_sync_verifier_operator",
)

lumesof_py_library(
    name = "sync_even_odd_graph_lib",
    srcs = ["sync_even_odd_graph.py"],
    lumesof_deps = [
        "//lumesof:lumeflow",
    ],
    deps = [
        ":even_odd_sync_sorter_operator",
        ":even_odd_sync_verifier_operator",
    ],
    visibility = ["//visibility:public"],
)

lore_graph(
    name = "sync_even_odd_graph",
    graph = "sync_even_odd_graph.py",
    graph_class = "SyncEvenOddGraph",
    operators = [
        ":even_odd_sync_sorter_operator",
        ":even_odd_sync_verifier_operator",
    ],
    target_visibility = ["//visibility:public"],
)

lore_graph_publish(
    name = "sync_even_odd_graph_publish",
    graph = ":sync_even_odd_graph",
)

lumesof_py_test(
    name = "sync_even_odd_graph_test",
    srcs = ["tests/sync_even_odd_graph_test.py"],
    lumesof_deps = [
        "//lumesof:lumeflow",
    ],
    deps = [
        ":sync_even_odd_graph",
    ],
)
```

### 16.7 Sync invocation call flow

End-to-end request sequence:

1. Caller serializes `NumberMessage(number=7)`.
2. Bridge calls sync injector on `link-input`.
3. Sorter routes to `odd_out`.
4. Link `link-odd` delivers to verifier `odd_in`.
5. Verifier emits `VerdictMessage(number=7, verdict="pass", ...)`.
6. `link-output` retriever returns bytes to bridge.
7. Caller deserializes verdict and handles result.

### 16.8 Sync standalone graph test pattern

```python
from lumesof.actgraph import Test
from example.even_odd.v1 import even_odd_pb2


class SyncInputOutputGenerator(Test.SyncGeneratorAndVerifier):
    def __init__(self) -> None:
        self._next = 0
        self._limit = 10

    async def generate(self):
        if self._next >= self._limit:
            return None
        value = self._next
        self._next += 1
        return even_odd_pb2.NumberMessage(number=value)

    async def verify(self, message) -> bool:
        if not isinstance(message, even_odd_pb2.VerdictMessage):
            return False
        expected = "pass"
        return message.verdict == expected
```

Why this contract is useful:

1. It models iterative request/response workloads.
2. It gives a clear boolean correctness signal per response.
3. It keeps test authoring lightweight for sync graphs.

## 17) Full Async App Walkthrough (Bottom-Up)

This section mirrors the sync walkthrough with async graph semantics.

### 17.1 Async graph mental model

Async graph processing is submit-and-process:

1. Inject message.
2. Runtime routes through graph.
3. Operators perform work.
4. Completion is observed externally.

Typical external observers:

1. DB write count.
2. Collector endpoint receipts.
3. Queue sink size.
4. Report file artifacts.
5. Metrics/log assertions.

### 17.2 Async operators (example)

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "input",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "even_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddAsyncSorterOperator(Operator):
    @on_ingress("input")
    async def handleInput(self, *, input_port: str, message: Message) -> None:
        if not isinstance(message, even_odd_pb2.NumberWithPortMessage):
            raise TypeError(f"Expected NumberWithPortMessage, got {type(message)}")

        outputPort = "even_out" if message.number % 2 == 0 else "odd_out"
        await self.async_emit(output_port=outputPort, message=message)
```

```python
from google.protobuf.message import Message
from lumesof.actgraph import Operator, Proto, operator_ports
from example.even_odd.v1 import even_odd_pb2

on_ingress = Operator.on_ingress


@operator_ports(
    {
        "ingress": [
            {
                "name": "even_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
            {
                "name": "odd_in",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.NumberWithPortMessage.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "collector_out",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": even_odd_pb2.VerdictMessage.DESCRIPTOR.full_name,
            },
        ],
    }
)
class EvenOddAsyncEvaluatorOperator(Operator):
    @on_ingress("even_in")
    async def handleEvenInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=True)

    @on_ingress("odd_in")
    async def handleOddInput(self, *, input_port: str, message: Message) -> None:
        await self._async_emitVerdict(message=message, expectedEven=False)

    async def _async_emitVerdict(self, *, message: Message, expectedEven: bool) -> None:
        if not isinstance(message, even_odd_pb2.NumberWithPortMessage):
            raise TypeError(f"Expected NumberWithPortMessage, got {type(message)}")

        isEven = message.number % 2 == 0
        verdict = "pass" if isEven == expectedEven else "fail"
        await self.async_emit(
            output_port="collector_out",
            message=even_odd_pb2.VerdictMessage(
                number=message.number,
                verdict=verdict,
                reason=f"async path check, expectedEven={expectedEven}, isEven={isEven}",
            ),
        )
```

### 17.3 Async graph definition (example)

```python
from lumesof.actgraph import Graph, Proto, graph_type, materialize
from example_apps.even_odd_async.image_descriptors import (
    even_odd_async_evaluator_operator as evaluator_module,
)
from example_apps.even_odd_async.image_descriptors import (
    even_odd_async_sorter_operator as sorter_module,
)


@graph_type("async")
class AsyncEvenOddGraph(Graph):
    @materialize
    def buildDag(self) -> Proto.dag.Dag:
        self.setDagName("async-even-odd-v1")

        sorter = self.createOperatorFromImageDescriptor(
            name="even-odd-async-sorter",
            descriptor=sorter_module._IMAGE_DESCRIPTOR,
        )
        evaluator = self.createOperatorFromImageDescriptor(
            name="even-odd-async-evaluator",
            descriptor=evaluator_module._IMAGE_DESCRIPTOR,
        )

        self.setAsyncIngress(
            to={"operator_name": sorter.name, "port_name": "input"},
            linkName="link-input",
        )
        self.connect(
            from_={"operator_name": sorter.name, "port_name": "even_out"},
            to={"operator_name": evaluator.name, "port_name": "even_in"},
            linkName="link-even",
        )
        self.connect(
            from_={"operator_name": sorter.name, "port_name": "odd_out"},
            to={"operator_name": evaluator.name, "port_name": "odd_in"},
            linkName="link-odd",
        )

        return self.createDag()
```

### 17.4 Async standalone verification pattern

The async driver separates generation from verification lifecycle:

1. Start verifier service/collector once.
2. Generate messages until exhaustion.
3. Query verifier result at end.

```python
from lumesof.actgraph import Test
from example.even_odd.v1 import even_odd_pb2


class AsyncStreamGenerator(Test.AsyncGeneratorAndVerifier):
    def __init__(self) -> None:
        self._next = 0
        self._limit = 50
        self._seen = 0

    async def startVerifier(self) -> None:
        # Start collector server / side channel checker here.
        self._seen = 0

    async def generate(self):
        if self._next >= self._limit:
            return None
        value = self._next
        self._next += 1
        return even_odd_pb2.NumberWithPortMessage(number=value, port=1)

    async def getVerificationResult(self) -> bool:
        # Replace with real collector result check.
        return True
```

### 17.5 Async failure modes to test

Include these scenarios in async tests:

1. malformed payload types,
2. missing required fields,
3. very large payload size,
4. duplicate injections,
5. evaluator restarts mid-stream,
6. collector temporarily unavailable,
7. backpressure on downstream sink.

## 18) `lore_operator` And `lore_graph` Artifact Deep Dive

This section explains what the build rules generate and why those artifacts matter.

### 18.1 Why generated descriptor modules exist

Graph code should not hardcode low-level image metadata.
Generated descriptor modules provide stable import surfaces with packaged metadata.

Benefits:

1. less manual metadata drift,
2. better reproducibility,
3. graph code reads at "domain level" not image-manifest level.

### 18.2 `lore_operator` lifecycle at build/publish time

High-level flow:

1. Build Python operator binary.
2. Build OCI image from operator runtime closure.
3. Attach operator metadata labels.
4. Generate descriptor module for graph consumption.
5. Publish image/metadata using publish target.

Practical implication:

You do not manually write the descriptor class for each operator; rule generation does that.

### 18.3 `lore_graph` lifecycle at build/publish time

High-level flow:

1. Package graph class and metadata.
2. Collect referenced operator descriptors.
3. Generate graph publisher module.
4. Publish graph metadata and dependencies through publish flow.

Generated publisher:

1. module path: `<target_path>.<target_name>_publisher`,
2. class: `Publisher`,
3. behavior: async publish method(s) for graph and dependency publishing.

### 18.4 How this relates to externalization

When authoring externalizable apps:

1. Use public SDK imports (`lumesof.actgraph`, `lumesof.pylib`).
2. Avoid monorepo-internal imports in app code.
3. Keep BUILD dependencies compatible with wheel-backed flows.
4. Ensure generated artifacts can be consumed from external repos.

## 19) Standalone Drivers: Detailed Usage

This section expands day-to-day usage of test drivers.

### 19.1 `StandaloneOperatorTestDriver`

Use this when validating one operator contract at a time.

Test shape:

1. Define input generator(s) per ingress behavior.
2. Define egress verifier(s) per output contract.
3. Provide operator identity and image metadata.
4. Run driver until generators exhaust.

What this catches well:

1. schema mismatch,
2. port misbinding,
3. unexpected fanout,
4. handler logic regressions,
5. serialization edge cases,
6. an entrypoint that cannot parse the argv a launcher hands it, including its
   own `operatorInitArgs=`,
7. an image whose `USER` cannot open the `0660` socket at the Pod-contract path.
   How the container joins the socket's owning group differs locally
   (`--group-add`) from a Pod, so treat this as a strong smell test rather than
   proof the Pod will be happy.

**What a green run is not evidence of.** The driver hosts a Python
`SimpleOperatorSidecar` in the test process and runs only your operator in
Docker. Nothing else in the platform is present: no OpNet substrate, no braft,
no OpNet control plane, no second node, no flow server, no executor, and not the
C++ `sidecar_main` that a cluster actually pairs your operator with. Ingress
comes off a local file and egress goes to a local file. **A green run is evidence
about the operator and says nothing about OpNet, the substrate, or the C++
sidecar.** When the question is any of those, the driver to reach for is
`StandaloneGraphTestDriver` (§19.2), which starts the real `sidecar_main` beside
each operator container.

Everything one run leaves behind lives in one directory under `instanceRoot`,
named after the container: the socket and `operator.log`. It is deleted when the
run passes and nothing was logged, and **retained** whenever the run raised or
the operator wrote anything -- the run that failed is exactly the one whose
evidence you want.

If the run times out, read the end of the error before anything else. It says
whether the operator ever reached the sidecar, and the two answers need
different investigations:

1. *"The operator NEVER reached the sidecar"* -- nothing opened a stream on the
   socket. The message names the socket's mode and owning gid, the directory's
   mode, and the `--group-add` the container was given. A `0660` socket is
   reachable only by a member of its owning group, so a connect that failed with
   EACCES means those two gids disagree. On a rootless or remote daemon that does
   not share the host's group namespace no gid can work, and
   `config=LocalExecutorConfig(worldWritableSocketDir=True)` is the fallback --
   it widens the directory to `0777` and the socket to `0666` and adds no group
   at all. The message tells you which of those the socket actually settled at,
   read off the bound socket rather than off the request.
   Otherwise the operator never started at all: read `operator.log`.
2. *"The operator DID reach the sidecar"* -- this is not a permission problem.
   The operator connected and then did the wrong thing, and `operator.log` plus
   your verifier's last error are the account of it.

### 19.2 `StandaloneGraphTestDriver` sync mode

**What the driver actually runs.** For each operator in the graph it starts the
same `sidecar_main` binary a cluster runs, in the same unsupervised-operator
mode, as a native subprocess -- and it runs your operator as a **Docker
container** bind-mounted onto the same socket path a Pod would give it. Your
operator's argv and environment are passed through byte for byte, and it resolves
`unix:///var/run/lumeflow/opnet/sidecar.sock` here exactly as it does on a
cluster. That is the point: an image that works under this driver has satisfied
the same contract it will be held to in production.

Two prerequisites, checked at different moments:

1. `sidecar_main` in the test target's `data`:
   `//lumecode/actgraph/runtime/v1/opnet/braft_opnet/sidecar:sidecar_main`. The
   driver resolves and validates this **while the harness is starting**, and the
   failure names the label to add.
2. a reachable **Docker daemon**, and your user in the `docker` group. This is
   *not* checked up front: the Docker client is built lazily, on the first
   operation that needs it, so that constructing the harness does not require a
   daemon for a run that may never launch a container. A missing or unreachable
   daemon therefore surfaces at the first Launch, as a classified pull or create
   failure -- run `docker info` first if you want to know sooner.

Nothing is packaged or uploaded on this path. Two optional parameters customize
the driver, and both default correctly:

1. `sidecarBinaryPath=` -- an explicit path to `sidecar_main`, when you are
   running against a hand-built one rather than the runfiles copy;
2. `localInstanceRoot=` -- where per-instance directories are created, `/tmp` by
   default. Do not point this into a Bazel sandbox: the directory is bind-mounted
   into a container, so the Docker daemon has to be able to resolve it.

Everything each instance leaves behind lives in one directory --
`sidecar.log`, `operator.log`, the socket, and an `instance.json` describing the
launch. `docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md` is the guide to reading
them.

Sync mode loop:

1. `generate()` request,
2. inject through bridge semantics,
3. collect response,
4. `verify(response)`,
5. repeat until `None`.

Expected when used correctly:

1. deterministic request/response assertions,
2. strong per-message correctness checks,
3. clear failure localization to graph path.

### 19.3 `StandaloneGraphTestDriver` async mode

Async mode loop:

1. call `startVerifier()` once,
2. generate messages until exhausted,
3. inject each into graph,
4. call `getVerificationResult()` once.

Runtime behavior details:

1. verifier lifecycle is decoupled from per-message generation,
2. verifier can run in its own event loop thread,
3. cleanup path cancels job in `finally`,
4. mode mismatches produce early driver errors.

Async mode runs on the same substrate as sync mode -- native sidecar
subprocesses plus Docker operator containers -- so §19.2's prerequisites and
constructor notes apply unchanged. Teardown is ordered: each operator container
is stopped and removed before its sidecar is signalled, so in-flight acks are not
cut off mid-flight.

### 19.4 Driver troubleshooting

If sync tests hang:

1. check `app_id` uniqueness,
2. verify sync ingress/retriever link names,
3. confirm graph is typed `sync`,
4. validate payload serialization format and type_url.

If async tests "pass but no output":

1. ensure verifier was started,
2. ensure collector route is reachable,
3. verify generator did not return `None` early,
4. inspect operator output port names vs graph links.

If a job never leaves `PENDING`, the question is which of the two processes is
unhappy, and the answer is in the instance directory:

1. `sidecar.log` ending immediately means a bad sidecar flag;
2. `sidecar.log` showing a bound socket with no cold-path completion means the
   sidecar cannot reach the OpNet control plane or the substrate;
3. `operator.log` empty is **not** on its own a statement about your image. A
   ActGraph operator exports its logs over OTLP, so this file holds only what
   escapes that path -- early startup output, a crash, a stack trace -- and an
   operator that failed after OTLP came up leaves it empty. Read the exit code
   with `docker inspect` and read the collector; the file is corroboration, not
   the diagnosis. (If the harness could not attach the log follower at all it
   logs a warning naming the container, and then the empty file says nothing
   whatsoever.)
4. **connect retries against the socket are a permission problem**, not an
   ordering one: the operator container is started only after the sidecar
   reports startup health, so it cannot be too early. Look for them in the OTLP
   collector rather than in `operator.log` -- an operator using the ActGraph
   logger exports them, and only an image that writes to stdout or stderr
   directly leaves them in the file.

`ErrImagePull` in the job's status detail means exactly what it means on a
cluster: the operator image could not be pulled. Reproduce it directly with
`docker pull <image>`.

## 20) Bridge And Injection API Mapping

This section gives a concept map from graph type to caller API.

### 20.1 Sync map

Graph boundary:

1. `SYNC_INJECTOR` input link,
2. `SYNC_RETRIEVER` output link.

Caller behavior:

1. submit/start job,
2. send sync call payload,
3. wait for returned payload,
4. decode and verify response.

### 20.2 Async map

Graph boundary:

1. `ASYNC_INJECTOR` input link,
2. no sync retriever output requirement.

Caller behavior:

1. submit/start job,
2. inject messages,
3. optionally poll independent verifier/collector.

### 20.3 Type recommendation for generators

For reusable test drivers, `Any` payload typing is often practical at interface boundaries.
Concrete tests should still validate and downcast into expected proto/message classes.

## 21) Graph Design Heuristics

Before writing code, use these architecture checks.

### 21.1 Boundary checks

1. Is the graph clearly sync or async?
2. Is ingress/egress strategy explicit?
3. Is `app_id` strategy documented for sync workloads?

### 21.2 Operator checks

1. Does each operator have a single clear responsibility?
2. Are ports named by semantics, not generic names?
3. Is data contract stable and versioned?

### 21.3 Link checks

1. Are link names stable and meaningful?
2. Are there accidental cycles?
3. Are fanout/fanin patterns intentional?

### 21.4 Reliability checks

1. How are duplicates handled?
2. Is idempotency required?
3. What is the retry behavior?
4. Where is dead-letter/error routing handled?

### 21.5 Observability checks

1. Are operator-level counters/logs defined?
2. Are output counts and unique IDs observable?
3. Are sync latency and async throughput visible?

## 22) Build And Test Command Reference (Expanded)

### 22.1 Build operators

```bash
bazel build //lumecode/test_apps/promise_smoketest:entrypoint_operator
bazel build //lumecode/test_apps/promise_smoketest:chunk_worker_operator
bazel build //lumecode/test_apps/promise_smoketest:collector_operator
```

### 22.2 Build graphs

```bash
bazel build //lumecode/test_apps/promise_smoketest:smoke_flow
```

### 22.3 Run operator and graph unit tests

```bash
bazel test //lumecode/test_apps/promise_smoketest:chunk_worker_operator_test
bazel test //lumecode/test_apps/promise_smoketest:smoke_flow_test
```

### 22.4 Run standalone graph tests

```bash
bazel test //lumecode/test_apps/promise_smoketest:promise_standalone_driver_test
```

### 22.5 Run full test suites when needed

```bash
bazel test //lumecode/actgraph/runtime/v1/test_utils:all
bazel test //lumecode/actgraph/runtime/v1/flow_server:all
```

### 22.6 Debugging flags and useful patterns

Examples:

```bash
bazel test //target --test_output=all
bazel test //target --test_arg=--log_level=INFO
bazel build //target --subcommands
```

Use targeted runs first, then expand scope.

## 23) Practical Troubleshooting Playbook

### 23.1 Symptom: sync call times out

Check:

1. sync graph has `setIngress` and `setEgress`,
2. link names match expected bridge wiring,
3. operator is emitting on expected egress,
4. payload type_url matches retriever expectations.

### 23.2 Symptom: async ingestion count too low/high

Check:

1. per-batch input sizes at chunker/indexer,
2. unique document hash counts,
3. upstream extractor output multiplicity,
4. duplicate retries or replay behavior.

### 23.3 Symptom: index item count unexpectedly large

Check:

1. chunk size/overlap settings,
2. extraction granularity (element explosion),
3. document duplication before chunking,
4. indexer flush/retry duplication.

### 23.4 Symptom: publish target fails with missing executable

Check:

1. generated publish script path exists and is executable,
2. runfiles layout includes publish scripts,
3. target naming matches generated publish module expectations.

### 23.5 Symptom: model install fails in read-only site-packages

Mitigations:

1. configure model cache/install to writable path,
2. pre-bake model assets into OCI image,
3. verify runtime user permissions and mount strategy.

## 24) Migration Notes For Existing Apps

If you are migrating a legacy app to the current rules/test model:

1. move operator and graph code into clear app subdirectories,
2. ensure generated descriptor/publisher imports are updated,
3. adopt standalone operator and graph tests,
4. switch externalizable targets to public SDK imports,
5. verify publish and invocation paths with focused smoke tests.

## 25) Author Checklist (Pre-PR)

Operator checklist:

1. `@operator_ports` complete and accurate.
2. all ingress handlers bound with `@on_ingress`.
3. type checks present and clear.
4. output schemas align with egress contracts.
5. standalone operator tests pass.

Graph checklist:

1. graph type correct (`sync` or `async`).
2. ingress/egress boundaries explicit.
3. links and port names consistent.
4. standalone graph tests pass.
5. publish target runs successfully.

SDK/externalization checklist:

1. imports use public surfaces where needed.
2. BUILD deps are compatible with externalizable expectations.
3. docs/examples avoid internal-only APIs for public consumption.

## 26) FAQ

### 26.1 Should I start with operator code or graph code?

Start with graph design and message contracts, then operator code.
This avoids rework and keeps contracts explicit from day one.

### 26.2 Can one operator emit different payload types on one egress?

Technically possible with envelope patterns, but discouraged for readability and compatibility.
Prefer separate egress ports per schema when possible.

### 26.3 How do I decide sync vs async quickly?

If the caller must block waiting for a direct result, choose sync.
If eventual processing is acceptable, choose async.

### 26.4 How should I name links?

Use semantic names that survive refactors:

1. `link-document-input`
2. `link-chunked-output`
3. `link-ranking-output`
4. `link-response-output`

Avoid generic names like `link1`, `link2`.

### 26.5 What should I log inside operators?

At minimum:

1. batch size in,
2. batch size out,
3. per-document size summaries where relevant,
4. unique document counters/hashes for dedupe checks,
5. major state transitions.

### 26.6 How do I avoid duplicate indexing?

Approach:

1. include deterministic document IDs/hashes,
2. log unique count versus total count,
3. enforce idempotent writes in downstream indexers,
4. validate retry behavior does not duplicate side effects.

## 27) Extended Reading

Architecture and APIs:

1. [ARCHITECTURE.md](ARCHITECTURE.md)
2. [API_REFERENCE.md](API_REFERENCE.md)

Rules and generators:

1. [bazel/lore/rules.bzl](../../bazel/lore/rules.bzl)
2. [generate_image_descriptor_lib.py](../../bazel/lore/generate_image_descriptor_lib.py)
3. [generate_graph_publisher_lib.py](../../bazel/lore/generate_graph_publisher_lib.py)

## 28) One-Page Quickstart (Reference)

Use this when you already understand concepts and need execution order.

1. Define proto payload contracts.
2. Implement operators with ports and ingress handlers.
3. Add `lore_operator` targets for each operator.
4. Implement graph class with `@graph_type` and `@materialize`.
5. Add `lore_graph` target with operator deps.
6. Add standalone operator tests.
7. Add standalone graph tests.
8. Build operators and graph.
9. Run tests.
10. Publish graph artifacts.
11. Submit job and invoke (sync) or inject (async).
12. Validate outcomes via bridge response or verifier side channel.

## 29) Common Anti-Patterns

Avoid these patterns in new applications:

1. ambiguous port names (`in`, `out`, `misc`),
2. missing schema type validation in handlers,
3. overloading one operator with unrelated responsibilities,
4. using sync flow for batch/offline workloads,
5. relying on logs only without assertions in tests,
6. skipping standalone tests and debugging only in full cluster.

## 30) Tool Operators And Durable Calls

A tool is packaged as its own operator, and another operator -- an agent loop,
for example -- calls it with a **durable call**. The tool runs under its own
workload identity (the `workload_identity` argument of
`Graph.createOperatorFromImageDescriptor` and the other `createOperator*`
methods), so it holds only the privileges that tool needs, and it may be
written in another language: the call contract lives on the operator wire, not
in the Python SDK. Operators reach each other only through declared ports and
edges; an operator never discovers another at runtime.

The design is the
[dataflow model §7](../architecture/ACTGRAPH_DATAFLOW_MODEL.md#7-cross-operator-calls).
The worked example is the tool-call smoke app,
[`lumecode/test_apps/tool_call_smoketest`](../../lumecode/test_apps/tool_call_smoketest/):
an [agent](../../lumecode/test_apps/tool_call_smoketest/agent_operator.py) calls an
[echo tool](../../lumecode/test_apps/tool_call_smoketest/echo_operator.py), a
[sum tool](../../lumecode/test_apps/tool_call_smoketest/sum_operator.py) that calls
echo once per addend, a
[hold tool](../../lumecode/test_apps/tool_call_smoketest/hold_operator.py) it cancels,
and a [cycle](../../lumecode/test_apps/tool_call_smoketest/cycle_frame.py) that
deadlocks.

> **Isolation in the MVP.** A tool is isolated by its per-operator workload
> identity only; a tool may run as an identity with no grants. MVP tool
> operators share the node kernel and the namespace's egress allowances, so
> **untrusted or model-generated code must not run as an MVP tool.** Sandboxing
> is planned future work
> ([dataflow model §7.6](../architecture/ACTGRAPH_DATAFLOW_MODEL.md#76-isolation-in-the-mvp)).

### 30.1 Declaring CALL And SERVICE Ports

A caller declares a **CALL** port and a tool declares a **SERVICE** port, in the
`call` and `service` sections of `@operator_ports`. Each entry is
`{name, request, response}`, where `request` and `response` are each
`{serialization_format, type_url}`. A `call` entry may also carry a
`description` string, which is carried into the image labels; a `service` entry
may not. A port is either a call port or a topology-declared port (ingress,
egress, scatter, gather), never both, so a name may appear in only one section.

The echo tool, verbatim (`callPortSpec` is the app's helper that builds
`{"name": ..., "request": {...}, "response": {...}}`):

```python
@operator_ports(
    {
        "ingress": [],
        "egress": [],
        "service": [callPortSpec(ECHO_SERVICE_PORT, pb.EchoMessage, pb.EchoMessage)],
    }
)
class EchoOperator(Operator):
    @Operator.on_service(ECHO_SERVICE_PORT)
    async def async_echo(self, request):
        LOG.info(f"echo request={request.request_id} text={request.text} message_id={Operator.currentMessageId()}")
        return pb.EchoMessage(request_id=request.request_id, text=request.text)
```

### 30.2 The Call Edge In The DAG

A **call edge** is a link of type `CALL` from one or more CALL ports to exactly
one SERVICE port. Declare it with `Graph.connect` from the CALL port to the
SERVICE port:

```python
self.connect(
    from_={"operator_name": "agent", "port_name": "echo"},
    to={"operator_name": "echo", "port_name": "echo"},
)
```

`connect` checks that the request and response types of the two ports match.
Without `linkName`, every caller of one SERVICE port joins one call edge named
after it, so several callers share the SERVICE port's one call queue (in the
smoke app, the agent and the sum tool both call echo). Graph validation
rejects a CALL port with no call edge, a CALL port on two call edges, a SERVICE
port with no call edge, and a SERVICE port that consumes two call edges. CALL
and SERVICE ports never appear on topology-declared links. Call edges count
for reachability, so a tool reached only by calls is launched, and they impose
no launch order. The DAG is the only target registry: no call carries a
runtime address.

### 30.3 Writing A Service Handler

Bind each SERVICE port to a handler with `@Operator.on_service(port)`. The
handler is `async def method(self, request)`: `request` is the port's declared
request message, and the method returns the declared response message. Every
declared SERVICE port needs a handler before the operator connects.

Each call runs the handler as its own **activation**, whose id is the call
delivery's message id (`Operator.currentMessageId()`). Inside it the handler may
make Promises, await Futures, make further calls, and emit on the operator's
egress ports; its outputs are keyed by the service delivery's message id, as an
ingress handler's are by its input message id. A redelivered call replays: its
Promises and calls get their stored results back.

How the handler ends decides the call's outcome:

| Handler | Call outcome |
| --- | --- |
| Returns the declared response message | Fulfilled with it. Returning another type fails the call as `APPLICATION` (`TypeError`). |
| Raises `PromiseFailedError` (or `CallDeadlockError`) | Failed with that error's `kind`, type name and message. |
| Raises any other exception | Failed as `APPLICATION` with the exception's type name and message. Not redelivered. |
| Hits an infrastructure failure: a Promise or KV RPC with no answer, a Promise command answered `UNAVAILABLE`, a Promise quota error, a `KvRequestError` with code `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `CANCELLED` ([31.4](#314-exceptions)), a publish whose stream was down or closed, or a publish the sidecar refused with any code other than `INVALID_ARGUMENT` | The delivery is nacked and redelivered; the call stays pending. |

A request whose payload does not decode as the declared request type fails the
call as `APPLICATION` (`TypeError`) without running the handler.

### 30.4 `async_call` vs `async_startCall`

```python
async def async_call(self, callPort: str, request: Message, *, timeout: Optional[float] = None) -> Message
async def async_startCall(self, callPort: str, request: Message, *, timeout: Optional[float] = None) -> Future
```

`async_call` is `async_startCall` followed by `async_awaitFuture`. Use
`async_startCall` to have several calls outstanding at once, or to cancel one
with `async_cancelFuture`. The sum tool, verbatim:

```python
futures = [
    await self.async_startCall(
        SUM_ECHO_CALL_PORT, pb.EchoMessage(request_id=request.request_id, text=str(addend))
    )
    for addend in request.addends
]
total = 0
for future in futures:
    echoed = await self.async_awaitFuture(future)
    total += int(echoed.text)
```

Rules the SDK enforces:

1. `callPort` must be declared in the `call` section, and `request` must be its
   declared request message (`ValueError`, `TypeError` otherwise).
2. A call is made inside an activation: an ingress, gather or service handler.
   Outside a delivery it raises `RuntimeError`; inside a Promise task it raises
   `PromiseError`.
3. The call's caller root id derives from the current activation and the same
   ordinal counter `async_makePromise` uses, so a redelivered handler re-issues
   the same calls in the same order and gets their stored outcomes; it never
   calls twice. Make your calls and Promises in a deterministic order.
4. The wait is attached: the calling handler keeps its delivery, and its slot,
   while it awaits.

**Deadlines.** A call's deadline is the earlier of `timeout` seconds from now
and the current activation's deadline; with neither, the call has none.
`timeout` must be finite and positive. The callee's activation inherits that
deadline. A call delivery that passes its deadline, or its attempt cap, fails
the call `DROPPED`, even when no consumer dequeues it.

Every Promise root takes its activation's deadline too, so inside a service
handler the inherited call deadline also bounds the handler's own Promises:
past it, a Promise task's delivery is dropped and its Promise fails `DROPPED`,
and a Promise with no task is reclaimed, so `async_awaitFuture` on it raises
`PromiseError` ("already reclaimed") -- not `PromiseFailedError` -- and a late
`async_fulfillPromise` is answered `obsolete`. Calls the handler makes take the
earlier of their own `timeout` and that deadline. `async_awaitFuture`'s own
`timeout` only bounds the wait: it raises `TimeoutError` and leaves the call
running.

**Cancellation.** `async_cancelFuture(future)` on a call's Future cancels the
caller root and the linked callee root together, and the cancellation cascades
to every call and Promise the callee activation created. Awaiting the Future
then raises `PromiseFailedError` with kind `CANCELLED`. Inside the cancelled
callee, a later `async_makePromise` or `async_startCall` raises
`PromiseFailedError` with kind `CANCELLED`.

### 30.5 Per-Port Concurrency

A SERVICE port is a consumer port with its own `maxConcurrency`: how many call
deliveries one replica's sidecar hands the operator at once. The operator runs
them side by side. The sidecar's default is 1
(`--braft_opnet_sidecar_default_consumer_max_concurrency`), and its
`--braft_opnet_sidecar_consumer_max_concurrency=<port>=<n>,...` flag overrides
it per port; a value must be greater than 0, and the code sets no upper bound.
Neither `@operator_ports` nor the DAG carries this setting, and the cluster does
not pass either flag when it launches an operator, so today **every SERVICE
port has one slot per replica**.

Call graphs may have cycles and recursion. **Capacity rule:** a chain that
re-enters a SERVICE port holds one of its slots for every waiting frame. Work
that should not hold the caller's slot while it runs belongs in a
single-branch scatter/gather whose gather lands back on the calling operator.

### 30.6 Typed Errors

A failed call or Promise carries a `PromiseErrorKind`:

| Kind | When |
| --- | --- |
| `APPLICATION` | User code failed the Promise, or a service handler raised an uncaught exception. Carries the exception type name and message. Not redelivered. |
| `DROPPED` | A task or call delivery passed its deadline or attempt cap. |
| `CANCELLED` | The root or its caller was cancelled. |
| `DEADLOCK` | The deadlock detector aborted a starved call. |

Awaiting a failed Future, or `async_call` on a failed call, raises
`PromiseFailedError` with `kind`, `errorType` (the type name an `APPLICATION`
failure carries) and `errorMessage`. `CallDeadlockError` is its subclass for
`DEADLOCK`. Infrastructure failures -- a lost delivery, a sidecar or process
death -- are not errors: the delivery is redelivered. A call, Promise command,
KV operation or Future read that fails in transport between the SDK, the
sidecar and the substrate (`CANCELLED`, `UNKNOWN`, `DEADLINE_EXCEEDED`,
`ABORTED`, `INTERNAL`, `UNAVAILABLE`) is retried -- a Future read in place, the
rest by that redelivery -- and never surfaces as a call error.

One failure is not a `PromiseFailedError`: a task-less Promise root whose
activation's deadline passed is reclaimed, and awaiting its Future raises
`PromiseError` ("already reclaimed"). Catch it separately if you settle such a
Promise from a slow path; uncaught in a service handler, it fails the call as
`APPLICATION` with type `PromiseError`. A call's own roots never expire this
way: a call past its deadline fails `DROPPED`.

A service handler that lets a `PromiseFailedError` escape fails its own call with
the same kind, type name and message, so a failure deep in a chain unwinds to
the top with its kind. The agent in the smoke app, verbatim:

```python
try:
    echoed = await self.async_call(
        AGENT_ECHO_CALL_PORT, pb.EchoMessage(request_id=request.request_id, text=request.text)
    )
except PromiseFailedError as exc:
    reply.failures.append(f"echo call failed kind={exc.kind.name}: {exc}")
    return
```

### 30.7 Deadlocks

A **deadlock** is a call ready on SERVICE port P while every slot of every
consumer of P is held by a pending delivery whose chain of outstanding calls
leads back to that ready call, the condition has held past a grace period, and
every handler involved is registered as awaiting. A handler is registered while
it waits in `async_awaitFuture` or `async_call` inside its delivery. The
substrate leader's detector then aborts the starved, innermost call with kind
`DEADLOCK`. The grace period is the substrate's
`--braft_opnet_substrate_call_deadlock_grace_period_millis` (default 2000 ms,
provisional).

What every frame sees, in the smoke app's cycle (agent calls cycle-a, which
calls cycle-b, which calls cycle-a again; each SERVICE port has one slot):

1. The second call into cycle-a is ready with no free slot: it is the victim
   and fails `DEADLOCK`.
2. cycle-b's handler, awaiting that call, raises `CallDeadlockError`.
3. If cycle-b lets it escape, cycle-b's own call fails `DEADLOCK`, so cycle-a's
   handler raises `CallDeadlockError`; and so on up the chain to the agent.
4. A frame may catch it. If the frame returns a response, its caller sees
   success; if it raises another exception, its caller sees `APPLICATION`. To
   keep the kind, re-raise a `CallDeadlockError` (the smoke app's
   [`cycle_frame.py`](../../lumecode/test_apps/tool_call_smoketest/cycle_frame.py)
   re-raises one with its frame name appended to the message).

Not detected: a cycle closed through two ready calls, and a chain in which a
handler waits on anything other than a Future (a sleep, a lock, an external
service). The call deadline is the backstop for both: the call fails `DROPPED`
when its deadline passes. Give calls that might deadlock a `timeout`.

### 30.8 Deadlines, Leases And Redelivery

**The deadline is set once, at the call boundary.** A caller gives a call its
deadline when it enters the cluster: `timeoutMs` or `deadlineTsUnixMs` on
`SyncJobClient.async_call` and `async_injectMessage` (the SDK sends the time
left to a `deadlineTsUnixMs`), `timeout_ms` on the cluster API, which takes no
absolute deadline, `--timeout` on `lumectl requests submit-sync`. The default is 60 s. Every activation the call causes runs under
that deadline: its scatter (whose gather timeout defaults to, and is clipped
to, the time left), its calls (`async_startCall`'s `timeout` can only shorten
it), and its Promise and KV operations.

**Renewal is automatic, and belongs to the process doing the work.** The
substrate hands a delivery to one holder for a lease (10 s). The operator SDK
renews every delivery it holds every lease/3, from the moment it reads the
delivery off its sidecar stream, including deliveries waiting behind a running
serial handler, until its final ack or nack. You never write a renewal loop,
and no handler is too slow for its lease. The sidecar never renews or acks on
its own: a delivery the callee no longer needs reaches your operator marked
obsolete, and the SDK acks it without running a handler.

**At the deadline the SDK lets go.** When a held delivery's deadline passes
(plus a second of grace), the SDK stops renewing it and cancels its handler.
The cancellation is not an application outcome: the delivery is nacked, and
the substrate drops it as past its deadline. A service handler cancelled this
way records no result; its caller's Future fails `DROPPED`.

**A crash or a lost hand-out is redelivered within one lease.** If your
operator process dies, its renewals stop with it, and every delivery it held
is redelivered, to it once restarted or to another replica, when its lease
runs out: within 10 s. A delivery handed out but never received (a lost
stream) is redelivered the same way. A substrate leader change does not count
against a lease: the new leader gives every held delivery a full lease from
its start, so a holder that keeps renewing keeps its delivery.

**A short deadline cannot be saved by a redelivery.** A deadline under three
leases (30 s) is allowed, but a delivery lost with a crash would be redelivered
with little or none of it left. The SDK logs a WARNING in the operator's own
log when it holds such a delivery, or when `async_startCall` or `async_scatter`
is given such a timeout, at most once a minute per port and kind:

```text
delivery on port 'process' has 20.0 s to its deadline, under 3 x the 10 s delivery lease (30 s): ...
```

Give the call a longer deadline at its boundary rather than raising the lease;
the lease is cluster configuration, not an operator setting.

## 31) Declared KV Stores

A **KV store** is durable state an operator declares by name, for state that
outlives one activation and that the operator's replicas share. It is a generic
key-value primitive in OpNet, snapshotted and restored with the job and deleted
with it. The design is the
[dataflow model §6.1](../architecture/ACTGRAPH_DATAFLOW_MODEL.md#61-declared-kv-stores).

### 31.1 Declaring A Store

Name the stores in the `kv` section of `@operator_ports`, and reach one with
`self.kv(name)`:

```python
@operator_ports({"ingress": [...], "egress": [...], "kv": ["threads"]})
class Agent(Operator):
    @Operator.on_ingress("request")
    async def async_handle(self, *, input_port, message):
        threads = self.kv("threads")
        entry = await threads.async_get(message.thread_id)
        ...
```

A name is 1 to 128 characters from `[A-Za-z0-9_.-]`; repeats are refused.
`self.kv` raises `ValueError` for a name the class does not declare. The build
records the names in the image (`lore.ports.kv`), the graph carries them into
the DAG, and at startup the sidecar attaches the operator to each store. Only
the sidecar holds the store's handle; operator code names a store by its
declared name. A store is scoped to the operator and shared by all its replicas.

### 31.2 The Five Operations

Values are `bytes`. Every key holds one value and a **version**: the Raft log
index of the write that produced it, so it is unique and rises across a delete
and re-create of the same key, and a compare-and-set never mistakes a re-created
key for the one it read. There is no history.

| Operation | Effect |
| --- | --- |
| `await kv.async_get(key)` | `KvEntry(key, value, version)`, or `None` when the key is absent. Linearizable. |
| `await kv.async_createIfAbsent(key, value)` | Writes the key if it is absent and returns its version; otherwise raises `KvKeyExistsError` with `currentVersion`. |
| `await kv.async_compareAndSet(key, version, value)` | Writes the key if its version is `version` and returns the new version; otherwise raises `KvVersionMismatchError` (with `currentVersion`) or `KvKeyAbsentError`. |
| `await kv.async_delete(key, version)` | Removes the key if its version is `version`; otherwise raises `KvVersionMismatchError` or `KvKeyAbsentError`. |
| `await kv.async_list(prefix="", *, limit=0, after="")` | `KvPage(entries, nextPageToken)`: the keys starting with `prefix`, in key order. Pass `nextPageToken` as `after` for the next page; it is empty on the last page. Linearizable. |

Reads go to the leader after a log barrier, so a read sees every write that
completed before it. There is no unconditional put, no multi-key transaction,
no watch and no TTL.

**Rule:** never detect your own earlier write by comparing values. A
`createIfAbsent` retried after a lost answer finds the key present, exactly as
if another writer had won. Tell your own writes apart by ids, versions or owner
fields in the value.

### 31.3 Limits

The substrate enforces these per cluster (state machine flags, defaults shown):

| Limit | Default | Flag | Hard ceiling |
| --- | --- | --- | --- |
| Value size | 1 MiB | `--braft_opnet_state_machine_kv_max_value_bytes` | 3 MiB |
| Keys per store | 100000 | `--braft_opnet_state_machine_kv_max_keys_per_store` | 1048576 |
| Key size | 512 bytes | `--braft_opnet_state_machine_kv_max_key_bytes` | 4096 bytes |
| List page bytes | 2 MiB of keys and values (a page always holds at least one entry) | `--braft_opnet_state_machine_kv_max_list_page_bytes` | none |
| List page entries | 100 when `limit` is 0 | -- | `limit` at most 1000 |

A key or value over its bound, or a `limit` over 1000, is refused with
`INVALID_ARGUMENT`; a create past the key count is refused with
`RESOURCE_EXHAUSTED`, which may succeed later. A value is held whole: store a
larger payload elsewhere and keep its reference in the store.

### 31.4 Exceptions

| Exception | Raised when |
| --- | --- |
| `KvKeyExistsError` | `async_createIfAbsent` found the key present (`currentVersion`). |
| `KvKeyAbsentError` | `async_compareAndSet` or `async_delete` found no such key. |
| `KvVersionMismatchError` | `async_compareAndSet` or `async_delete` found the key at `currentVersion`, not `expectedVersion`. |
| `KvConflictError` | Base of the three above (`kvName`, `key`): the write changed nothing. |
| `KvRequestError` | The KV did not answer the operation (`kvName`, `code`, a `google.rpc.Code`): `NOT_FOUND` for an undeclared store, `INVALID_ARGUMENT` for a key or value over its bound, `RESOURCE_EXHAUSTED` for a create past the key count, `UNAVAILABLE` when the substrate could not be reached. |

A `KvRequestError` with code `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `CANCELLED`,
or a KV RPC lost in transport, is an infrastructure failure: if your service
handler or Promise task lets it escape, its delivery is nacked and redelivered
rather than failed. An `UNAVAILABLE` write may or may not have applied, which is
why the rule above matters.

A conflict can describe your own write. After a transport failure, such as a
substrate leader change, the SDK may resend a write that had already committed;
the resend then fails its own check, and `KvKeyExistsError` or
`KvVersionMismatchError` reports the version your first attempt produced. Never
treat the conflict alone as proof that another writer won: re-read the key and
tell your own write apart by the ids, versions or owner fields in the value
(the rule in [31.2](#312-the-five-operations)), or let the delivery fail as
not-accepted, so that it is nacked and its redelivery reads the key afresh. In
an ingress handler, an exception that escapes does that; in a service handler it
fails the call ([30.3](#303-writing-a-service-handler)).

### 31.5 Keyed Promises

`async_makePromise(task, *, key=...)` derives the Promise root's id from the
current activation and `key` (1 to 512 bytes of UTF-8) instead of the
activation's ordinal counter. A redelivered activation that creates a Promise
with the same key gets the same root back, whatever other Promises or calls it
made before it. That makes fan-out crash-safe even when the activation resumes
partway through, as long as each key comes from durable state (an input id, a
chunk index, a checkpoint id stored in a KV store).

From the Promise smoke app's
[`chunk_worker_operator.py`](../../lumecode/test_apps/promise_smoketest/chunk_worker_operator.py),
the keyed fan-out, verbatim:

```python
made = [
    await self.async_makePromise(
        self.async_embedChunk(
            promise_smoketest_pb2.ChunkTask(
                document_id=message.document_id,
                chunk_index=index,
                text=text,
                sleep_ms=message.slow_task_ms if index == 0 else 0,
            )
        ),
        key=f"chunk/{index}",
    )
    for index, text in enumerate(message.chunks)
]
```

A keyed create takes no ordinal, so it leaves the ids of the activation's
unkeyed Promises and calls unchanged. Parallel work is N independent Promises
created and awaited together; a Promise has no children.

## 32) Final Notes

The intended mental model is simple and repeatable:

1. Design the graph first.
2. Lock down contracts.
3. Implement operators cleanly.
4. Package with rule-generated artifacts.
5. Verify with standalone drivers.
6. Publish and run with clear sync/async expectations.

When this sequence is followed, ActGraph applications stay understandable as they scale.
