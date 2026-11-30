# Debugging an ActGraph Application on an ActGraph Cluster

Last Updated: August 31, 2026

This document is an expanded debugging guide for ActGraph applications running on an ActGraph cluster.
It is intentionally practical.
It is written for both humans and coding agents.
It focuses on repeatable workflows.
It includes direct commands.
It includes interpretation rules.
It includes the control-plane and operator Pod topology.
It includes failure-mode playbooks.

If you are debugging a DAG on **one machine** through `StandaloneGraphTestDriver`, this is the wrong document.
See `docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md`.

## 0) What Changed, And Why Every Recipe Moved

**There are no OTEL collectors in an ActGraph cluster any more.**
There used to be two Deployments, `lumeflow-otel-collector` and `operator-otel-collector`, and the previous
revision of this document was organised around choosing between them.
Both are deleted -- Deployments, ConfigMaps, Services, HPAs and internal load balancers -- along with the
`otel.lumeflow_logs_target` and `otel.operator_logs_target` config keys that addressed them.
Every `kubectl logs deploy/*-otel-collector` recipe that used to be here would now fail with `NotFound`,
and a label selector matching no collector Pod would have returned empty output without failing at all.

What replaced them:

1. every process writes **one-line JSON to its own stdout or stderr**;
2. on GKE, container stdout is ingested into **Cloud Logging** by the node log agent, enabled explicitly at
   cluster create with `SYSTEM_COMPONENTS` + `WORKLOADS`;
3. on Minikube there is no Cloud Logging, so **`kubectl logs` against the Pod is the only surface**.

So the organising question is no longer "which collector do I read".
It is **"which Pod do I read, and is that Pod still alive?"**
If the Pod is gone and you are on GKE, the question becomes "what is the Cloud Logging query".

One consequence deserves to be stated before any recipe, because it is the failure mode that replaced
"the collector was down": **a collector retained records exported by Pods that were already gone; kubelet
does not.**
Operator Pods are deleted at job teardown.
On Minikube, a completed job's operator logs are simply not recoverable.
On GKE they are recoverable only from Cloud Logging.

There is one lever against that deadline and it is worth knowing before you need
it: `StartJob`'s `enable_debug` **preserves** the operator and OpNet resources after
an *automatic* startup failure, so the Pod -- and its logs -- survive for you to read.
See §5.5. It does not protect against an explicit `CancelJob` or `DeleteJob`.

### Provenance of this revision

This pass revalidated the log topology, the workload names, the label selectors, the container names and
the JSON field names against the tree.
It did **not** revalidate every application-level example, and three things it found are worth flagging
rather than hiding:

1. The former `lumeflow_rag` app package no longer exists in this repository. The extractor/chunker/indexer
   examples below are kept as *reasoning patterns*, and their `bazel` labels have been made generic
   because the concrete ones would not resolve.
2. There is no ChromaDB component in the cluster manifests and no `--include-chromadb` deploy flag.
   §13 is now storage-agnostic.
3. There is no `rpc-opnet-bridge` Deployment in the cluster manifests, and `kubernetes` is the only
   supported executor type. Recipes for retired execution paths have been removed rather than
   re-pointed, because on this path there is nothing to point at.

Where this document is unsure, it says so in the text.
Prefer that to a command that reads plausibly and does the wrong thing.

## Contents

Sixty-one sections is a lot to page through under incident pressure, so this index is grouped by
what you are actually trying to do rather than by number.

**Start here** -- §0 what changed, §3 topology, §5 the quick-start sequence, §6 the record shape.

**Reading records** -- §7 intent-to-command, §8 command library, §15 Cloud Logging, §20 the `jq`
cookbook, §25 multiple Pods, §44 the six-command matrix, §52 copy-paste recipes.

**When something is wrong** -- §12 failure playbooks, §41 the decision tree, §45 the incident
bundle, §49 missing logs, §50 FAQ.

**Full list**

- [0) What Changed, And Why Every Recipe Moved](#0-what-changed-and-why-every-recipe-moved)
- [1) Why This Guide Exists](#1-why-this-guide-exists)
- [2) Scope](#2-scope)
- [3) Core Topology](#3-core-topology)
- [4) Runtime Context Setup](#4-runtime-context-setup)
- [5) Quick Start Debug Workflow](#5-quick-start-debug-workflow)
- [6) The Record Shape](#6-the-record-shape)
- [7) Intent To Command Mapping (Agent-Centric)](#7-intent-to-command-mapping-agent-centric)
- [8) Baseline Command Library](#8-baseline-command-library)
- [9) Understanding Message Statistics](#9-understanding-message-statistics)
- [10) Operator Logging Strategy](#10-operator-logging-strategy)
- [11) Bazel Workflow And Log Propagation](#11-bazel-workflow-and-log-propagation)
- [12) Flow Failure Playbooks](#12-flow-failure-playbooks)
- [13) Sink And Storage Verification](#13-sink-and-storage-verification)
- [14) Control Plane Health Deep Checks](#14-control-plane-health-deep-checks)
- [15) Cloud Logging Queries (GKE Only)](#15-cloud-logging-queries-gke-only)
- [16) Infrastructure Checks (Minikube + Disk)](#16-infrastructure-checks-minikube--disk)
- [17) Registry And Image Pull Issues](#17-registry-and-image-pull-issues)
- [18) Structured Debug Session Template](#18-structured-debug-session-template)
- [19) Agent Procedure: From Request To Evidence](#19-agent-procedure-from-request-to-evidence)
- [20) Practical jq Cookbook](#20-practical-jq-cookbook)
- [21) Counting And Summarization Shortcuts](#21-counting-and-summarization-shortcuts)
- [22) Common Questions And What To Check](#22-common-questions-and-what-to-check)
- [23) Sidecar Logs: Detailed Procedure](#23-sidecar-logs-detailed-procedure)
- [24) Control-Plane Stats: Detailed Procedure](#24-control-plane-stats-detailed-procedure)
- [25) Reading Multiple Pods At Once](#25-reading-multiple-pods-at-once)
- [26) Time Window Discipline](#26-time-window-discipline)
- [27) Sync Vs Async Debug Patterns](#27-sync-vs-async-debug-patterns)
- [28) Pipeline-Specific Debug Checklist](#28-pipeline-specific-debug-checklist)
- [29) Chunking Configuration Interpretation](#29-chunking-configuration-interpretation)
- [30) Quality Implications Of Chunk Size Changes](#30-quality-implications-of-chunk-size-changes)
- [31) Deployment Wiring Checks For New Logs](#31-deployment-wiring-checks-for-new-logs)
- [32) Verifying The Graph Is Using Updated Artifacts](#32-verifying-the-graph-is-using-updated-artifacts)
- [33) What To Ignore During Signal Extraction](#33-what-to-ignore-during-signal-extraction)
- [34) Two Shapes, One Query -- And Where That Breaks](#34-two-shapes-one-query----and-where-that-breaks)
- [35) Command Bundles By Role](#35-command-bundles-by-role)
- [36) Pre-Submission Checklist For Debug Findings](#36-pre-submission-checklist-for-debug-findings)
- [37) Example Investigations](#37-example-investigations)
- [38) Agent Output Templates](#38-agent-output-templates)
- [39) Safety And Hygiene For Repeated Debugging](#39-safety-and-hygiene-for-repeated-debugging)
- [40) Scriptable Snippets For Agents](#40-scriptable-snippets-for-agents)
- [41) Troubleshooting Decision Tree](#41-troubleshooting-decision-tree)
- [42) Known High-Value Signals](#42-known-high-value-signals)
- [43) Human + Agent Collaboration Pattern](#43-human--agent-collaboration-pattern)
- [44) Minimal Command Matrix](#44-minimal-command-matrix)
- [45) Expanded Incident Bundle](#45-expanded-incident-bundle)
- [46) Practical Notes About Log Volume](#46-practical-notes-about-log-volume)
- [47) Example Agent Responses (Reference)](#47-example-agent-responses-reference)
- [48) Debugging Checklist For PR Validation](#48-debugging-checklist-for-pr-validation)
- [49) Troubleshooting Missing Logs](#49-troubleshooting-missing-logs)
- [50) FAQ](#50-faq)
- [51) Glossary](#51-glossary)
- [52) Copy-Paste Recipes By Ask](#52-copy-paste-recipes-by-ask)
- [53) Final Operational Guidance](#53-final-operational-guidance)
- [54) Source References](#54-source-references)
- [55) Appendix A: One-Liner Packs](#55-appendix-a-one-liner-packs)
- [56) Appendix B: Structured Notes Template](#56-appendix-b-structured-notes-template)
- [57) Appendix C: What Good Evidence Looks Like](#57-appendix-c-what-good-evidence-looks-like)
- [58) Appendix D: Common Mistakes](#58-appendix-d-common-mistakes)
- [59) Appendix E: Minimum Agent Capabilities](#59-appendix-e-minimum-agent-capabilities)
- [60) Closing](#60-closing)

## 1) Why This Guide Exists

You can debug ActGraph at different layers.
Those layers run in different Pods, in two different namespaces.
If you mix them up, debugging is slow.
If you separate them clearly, debugging becomes mechanical.

This guide gives you that separation.

It also codifies intent-to-command mapping.
That means if someone says:

1. get me sidecar logs
2. check if operator X is receiving data
3. compare input and output message counts
4. why did StartJob fail
5. did we publish the updated operator image

A coding agent can translate that into exact commands and interpretations.

## 2) Scope

This guide covers:

1. cluster debugging patterns for the Kubernetes operator executor
2. control plane health checks
3. operator and sidecar log collection from Pod stdout
4. Cloud Logging queries for records whose Pod is gone
5. common launch and runtime failure modes
6. message-flow statistics from structured platform records
7. user-defined operator logs and how they appear after rebuild/publish
8. incident-bundle collection
9. agent-friendly command recipes

This guide does not cover:

1. deep CRDB schema debugging
2. production SRE runbooks outside the ActGraph cluster model
3. cloud IAM policy design in depth
4. single-machine DAG debugging -- that is `docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md`

## 3) Core Topology

There are exactly **two namespaces**, and the split is derived rather than configured.

1. the **control namespace** -- `actgraph` by default on every cluster, exported as `cluster.control_namespace`
2. the **operator namespace** -- always `<control-namespace>-operators`, so `actgraph-operators`

A blank control namespace is an error rather than a default, so the operator namespace always follows
from the control one.
This matters for reading logs because `kubectl -n "$NS"` against the control namespace will never see an
operator Pod.

Keep the default control namespace. The SDK's workload-connection credentials (`googleCredentials`,
`Credentials`) dial `security-controller.actgraph:50076` with no override, so on a cluster created with any
other `--namespace` every credential call fails with "Name or service not known".

### 3.1 The Control Namespace

Rendered by cluster materialization, one Deployment or StatefulSet per role.

| Role | Workload | Container | Selector | Port |
| --- | --- | --- | --- | --- |
| Flow server | `deploy/flow-server` | `flow-server` | `app=flow-server` | 50070 |
| Executor control | `deploy/executor-control` | `executor-control` | `app=executor-control` | 50071 |
| OpNet server | `deploy/opnet-server` | `opnet-server` | `app=opnet-server` | 50052 |
| Config query server | `deploy/config-query-server` | `config-query-server` | `app=config-query-server` | 50074 |
| OpNet substrate | `deploy/opnet-substrate-replica0`, `-replica1`, `-replica2` | `opnet-substrate` | `opnet-substrate-cluster=opnet-substrate` (all), `app=opnet-substrate-replica0` (one) | 50061 / 50062 / 50063 |
| Flow DB | `statefulset/flow-db-rw` | `flow-db-rw` | `app=flow-db-rw` | 5432 |

Two notes on that table, both of which the previous revision got wrong:

1. **Flow DB is not a Deployment.** On the default `single` HA profile it is a StatefulSet named
   `flow-db-rw`. On the `ha` profile the StatefulSet is replaced by a CloudNativePG `Cluster` named
   `flow-db`, which has no `rollout status` at all. `kubectl rollout status deploy/flow-db` was never
   going to work.
2. **The substrate is three separate single-replica Deployments**, not one with three replicas, and each
   has its own PVC. `kubectl logs deploy/opnet-substrate-replica0` reads one of the three; the
   `opnet-substrate-cluster` label spans all three.

The three HorizontalPodAutoscalers are `flow-server`, `opnet-server` and `executor-control`.

### 3.2 The Operator Namespace

Operator workloads are created **at runtime, per job, by the executor** -- not by materialization.
You will not find them in a manifest bundle.

1. **Deployment** name: `lf-op-<jobId[:8]>-<executorId[:8]>`, deterministic so a retried Launch
   addresses the same object. The **Pod** name is *not* this: it is the Deployment name plus a
   ReplicaSet hash and a pod suffix, e.g. `lf-op-1a2b3c4d-5e6f7a8b-7d9c4f8b6d-xk2p9`. Anything that
   needs a Pod name must read it back from the API; only the Deployment name is computable
2. Containers: `operator` (the user's image) and `opnet-sidecar` (a native sidecar, `restartPolicy: Always`)
3. Labels: `app=lumeflow-operator`, `lumeflow-job-id=<jobId>`, `lumeflow-executor-id=<executorId>`,
   `lumeflow-operator-name=<dag-operator-name>`
4. ServiceAccount: `lumeflow-operator`, with `automountServiceAccountToken: false`
5. The namespace is default-deny for ingress and egress

**"Sidecar logs" now means the `opnet-sidecar` container of an operator Pod.**
It is not a collector and it is not a separate Pod.
It writes JSON to **stderr**, which `kubectl logs` returns interleaved with stdout like any other container.

### 3.3 Where The Records Go

| Source | Stream | Shape |
| --- | --- | --- |
| flow-server, executor-control, opnet-server, config-query-server | stdout | Python `JsonLogFormatter` |
| operator container, when the image calls `Operator.runMain` | stdout | Python `JsonLogFormatter` |
| `opnet-sidecar` container | stderr | C++ `JsonStderrLogSink` |
| `opnet-substrate` container | stderr | C++ `JsonStderrLogSink` |

On GKE all of it lands in Cloud Logging as `k8s_container` entries.
On Minikube none of it does.

### 3.4 Why The Split Still Matters

When debugging:

1. use the **control-plane Pods** for routing, lifecycle, launch outcomes and message-transfer records
2. use the **operator Pod** for business-level behavior inside the operator, and for the sidecar's view
   of the transport

The old warning was "if you only look at one collector, you can miss half of the story".
The replacement warning is sharper, because the two halves now live in different namespaces and one of
them is deleted when the job ends:

**Read the operator Pod first if the job is still running, because that is the evidence with a deadline.**
The control-plane Pods outlive the job and can be read afterwards.

## 4) Runtime Context Setup

Run from repo root.

```bash
NS=actgraph
OPNS="${NS}-operators"
```

Optional helper variables:

```bash
export NS=actgraph
export OPNS="${NS}-operators"
export PUBLIC_HOST="$(minikube ip)"
export K="kubectl -n ${NS}"
```

With aliases:

```bash
alias k="kubectl -n ${NS}"
alias kop="kubectl -n ${OPNS}"
alias kpods='kubectl -n "${NS}" get pods'
alias kevents='kubectl -n "${NS}" get events --sort-by=.lastTimestamp'
```

Every recipe below assumes `NS` and `OPNS` are set.
`OPNS` is derived, never configured, so if the two disagree the derivation is the one to trust.

## 5) Quick Start Debug Workflow

When an issue is reported, run this sequence first.

1. verify the workloads exist in both namespaces
2. verify core services rolled out
3. verify the log path itself is intact
4. pull baseline control-plane records
5. pull operator Pod records **while the Pod still exists**
6. isolate app/job/operator identifiers
7. compute flow stats from records
8. decide next focused probe

### 5.1 Verify The Workloads Exist

```bash
kubectl -n "$NS" get pods -o wide
kubectl -n "$OPNS" get pods -o wide
kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -n 80
```

An empty operator namespace is a fact, not an error: it means no job is running.
If a job is supposed to be running and this is empty, that is a launch problem (§12.1), not a logging one.

### 5.2 Verify Core Services

```bash
kubectl -n "$NS" rollout status statefulset/flow-db-rw --timeout=5m
kubectl -n "$NS" rollout status deploy/config-query-server --timeout=5m
kubectl -n "$NS" rollout status deploy/opnet-server --timeout=5m
kubectl -n "$NS" rollout status deploy/executor-control --timeout=5m
kubectl -n "$NS" rollout status deploy/flow-server --timeout=5m
kubectl -n "$NS" rollout status deploy/opnet-substrate-replica0 --timeout=5m
kubectl -n "$NS" rollout status deploy/opnet-substrate-replica1 --timeout=5m
kubectl -n "$NS" rollout status deploy/opnet-substrate-replica2 --timeout=5m
```

On the `ha` Flow DB profile the first line does not apply: there is no `flow-db-rw` StatefulSet, there is a
CloudNativePG `Cluster` named `flow-db`.
Check that with `kubectl -n "$NS" get cluster.postgresql.cnpg.io flow-db` instead.

The replica count follows the substrate quorum: `2/3` gives three replicas, `3/5` gives five, `1/1` gives one.
Adjust the last lines to the quorum the cluster was created with rather than assuming three.

### 5.3 Verify The Log Path Itself

There is no collector to check.
What can break instead:

```bash
# 1) Is anything writing at all? One line is enough to answer it.
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=1

# 2) Is what it writes JSON? If this prints nothing, the stream is plain text
#    and every jq recipe below will be silent rather than wrong.
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=50 \
  | jq -R -c 'fromjson? | select(type == "object")' | head -n 3
```

On GKE, additionally confirm the cluster is actually shipping logs:

```bash
gcloud container clusters describe "$CLUSTER" --region "$REGION" \
  --format='value(loggingConfig.componentConfig.enableComponents)'
```

Expect `SYSTEM_COMPONENTS;WORKLOADS`.
Cluster create sets these explicitly, but **it binds creation only** -- nothing in this repository re-applies
cluster config, so an out-of-band `gcloud container clusters update` still wins until the cluster is
re-created. That is exactly why this check is worth running rather than assumed.

### 5.4 Pull Baseline Logs

Control-plane records:

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=20m --tail=2000
kubectl -n "$NS" logs deploy/executor-control -c executor-control --since=20m --tail=2000
kubectl -n "$NS" logs deploy/opnet-server -c opnet-server --since=20m --tail=2000
```

Operator and sidecar records, for every operator Pod of the current job:

```bash
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  echo "=== ${pod} operator ==="
  kubectl -n "$OPNS" logs "$pod" -c operator --since=20m --tail=2000
  echo "=== ${pod} opnet-sidecar ==="
  kubectl -n "$OPNS" logs "$pod" -c opnet-sidecar --since=20m --tail=2000
done
```

The loop is not decoration.
`kubectl logs deploy/<name>` picks **one** Pod of a Deployment, and an operator app normally has several
Pods across several Deployments.
`kubectl logs -l app=lumeflow-operator` would span them, but see §25 for why `--prefix` and `jq` do not mix.

### 5.5 Keeping The Evidence: `enable_debug`

`StartJobRequest.enable_debug` is the one thing that changes the deadline, and it has to be set
**before** the run rather than after it goes wrong.

What it does, and precisely what it does not:

1. it **preserves** the operator and OpNet resources after an **automatic** startup failure -- the
   failure is still recorded and the job is still marked failed, only teardown is skipped. So the
   operator Pod, and its logs, are still there when you go looking;
2. it does **not** protect anything from an explicit `CancelJob` or `DeleteJob`, or from executor
   cleanup. Debug mode is not a shield against a deliberate request;
3. a preserved Deployment still occupies an operator node and counts against the cluster's operator
   capacity. That is logged and counted
   rather than silent, but it means a preserved job can make the next job `Pending` (§14.4). Clean it
   up when you are done reading.

**It also does not redirect any log file, and an earlier draft of this section said it did.**
On the Kubernetes launch path `buildSidecarEnv` deliberately carries no logs-file path, nothing passes
`--braft_opnet_sidecar_logs_file`, and `LUMESOF_LOGS_FILE` has no consumer. The log-file redirect
belonged to the deleted local/Docker executor. Preservation is the whole of what this flag buys you
here; the records are still read with `kubectl logs`.

Through the SDK it is set on the start, as a debug hold that bounds how long the resources are kept
after the job stops:

```python
# Held for one hour.
await client.async_submitJob(..., startJob=True, enableDebug=True)
# Held until released: debugHoldSeconds=N holds N seconds instead.
await client.async_startJobWhenReady(jobId=jobId, debugHoldSeconds=0)
# Release a held job (once it is terminal) whenever you are done reading.
await client.async_deleteJob(jobId=jobId)
```

The cluster releases a hold that runs out by itself, exactly as `async_deleteJob` would.

If you are reproducing an intermittent launch failure, set it on the reproduction run where you can.
It converts "the evidence expired" into "the evidence is sitting in the operator namespace".

## 6) The Record Shape

Every record is one line of JSON.
Substring greps still work, but they are now the fallback rather than the tool: the field names below are
exact, and reading them with `jq` is both shorter and safer than a regex over prose.

### 6.1 The Python Record

Emitted by the four platform services and by any operator that goes through `Operator.runMain`.
Written to **stdout**.

| Key | Notes |
| --- | --- |
| `timestamp` | ISO-8601 UTC, `Z` suffix |
| `severity` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` |
| `logger` | the Python logger name. **Not** `name`, **not** `logger.name` |
| `message` | the formatted message |
| `exception` | present only on exception records; a nested object with `type`, `message`, `stacktrace` |
| `event` | a dotted event name, e.g. `lumeflow.flow.submit_job.completed` |
| `event.outcome` | outcome of the named event |
| `rpc.method` | the gRPC method, e.g. `SubmitJob` |
| `trace_id` | underscore, not `trace.id` |
| `lumesof.*` | correlation attributes, §6.3 |
| `service.name` | `flow-server`, `opnet-server`, `executor-control`, `config-query-server`, or `lumeflow-operator.<ClassName>` |
| `service.instance.id` | `<service>:<pid>` for platform services; `<service.name>:<hostname>:<pid>` for operators |

Three things about this shape that change how you query it:

1. **The dotted keys are literal keys, not nesting.** There is no `attributes` sub-object and no
   `lumesof: {job_id: ...}`. In `jq` you must write `.["lumesof.job_id"]`, because `.lumesof.job_id`
   parses as two levels of nesting and yields `null`.
2. **There is no `level` field.** It is `severity`.
3. **A blank service identity is omitted rather than emitted empty.** Python drops `service.name` and
   `service.instance.id` if they are blank; the C++ sink always emits them. So an absent `service.name`
   on a Python record means unconfigured, while an empty one on a C++ record means the same thing.

### 6.2 The C++ Record

Emitted by the `opnet-sidecar` and `opnet-substrate` containers.
Written to **stderr**.
Exactly seven keys, always all seven:

| Key | Notes |
| --- | --- |
| `timestamp` | ISO-8601 UTC with numeric offset |
| `severity` | `DEBUG`, `INFO`, `WARNING`, `ERROR`, `CRITICAL` -- Cloud Logging's vocabulary, so a fatal record reads `CRITICAL` and never `FATAL` |
| `message` | for fatal records this is the stacktrace when one is available |
| `file` | source file |
| `line` | source line, an **unquoted number** |
| `service.name` | see the caveat below |
| `service.instance.id` | see the caveat below |

There is no `logger` field on a C++ record, and no `lumesof.*` attributes.
Correlating a sidecar record to a job goes through the Pod's `lumeflow-job-id` label, not through the
record body.

**Before this sink existed, these two streams emitted only `ERROR` and `FATAL`.**
Abseil's stderr threshold defaulted to `kError` and nothing raised it, so the OTLP export was the sole
destination for their `INFO` and `WARNING` records.
If you are comparing against an old incident bundle, that is why the sidecar suddenly looks chatty.

**Two caveats on C++ service identity, both verified in the tree:**

1. The **sidecar** gets a real name. The launch path sets `LUMESOF_OTEL_SERVICE_NAME` to
   `braft-opnet-sidecar.<operator-name>`, so its `service.name` carries the DAG operator name.
2. The **substrate** does not. Nothing sets that variable on the substrate Deployment, so its
   `service.name` falls back to the binary's `argv[0]` and its `service.instance.id` to the literal
   `lumesof:bootstrap` -- the same value on all three replicas. Do not try to tell substrate replicas
   apart by `service.instance.id`; use the Pod name.

C++ verbosity is governed by `LUMESOF_LOG_LEVEL`, and the sidecar additionally by the cluster's optional
`executor.kubernetes.sidecar_vlog_level`.

### 6.3 Which Component Sets Which Attribute

This table is the one to check before writing a filter, because **filtering an operator's stream for
`lumesof.operator_name` finds nothing**: that attribute is bound by flow-server, not by the operator.
The previous revision of this document recommended exactly that filter.

| Attribute | Set by |
| --- | --- |
| `lumesof.cluster_id` | flow-server, opnet-server |
| `lumesof.job_id` | flow-server, executor-control |
| `lumesof.app_id` | flow-server |
| `lumesof.operator_name` | flow-server |
| `lumesof.job_status` | flow-server |
| `lumesof.stage` | flow-server |
| `lumesof.controller_id` | flow-server, opnet-server |
| `lumesof.link_ref` | flow-server, opnet-server |
| `lumesof.node_id` | flow-server, opnet-server |
| `lumesof.payload_type` | flow-server |
| `lumesof.owner` | flow-server |
| `lumesof.executor_id` | flow-server, executor-control |
| `lumesof.executor_name` | executor-control |
| `lumesof.executor_type` | executor-control |
| `lumesof.substrate` | opnet-server |
| `lumesof.usecase` | opnet-server (the substrate controller, on every controller/link/node operation) |

So:

1. **the operator container's own records carry no `lumesof.*` attributes at all** unless the operator
   binds them itself;
2. the way into an operator's records is the **Pod**, selected by the `lumeflow-job-id` or
   `lumeflow-operator-name` label;
3. `lumesof.app_id` and `lumesof.operator_name` live on the **flow-server** stream, which is where to
   look them up.

`lumesof.port_name` and `lumesof.instance_id` were in the previous revision's recipes.
Neither exists as a constant at all.

Three more constants *do* exist and are worth knowing about so you do not hunt for them:

1. `lumesof.operator_id` and `lumesof.backend` are declared and **never set by anything**. A filter on
   either cannot match.
2. `lumesof.port`, `lumesof.message_id` and `lumesof.stream_kind` are set **only** by
   `//lumecode/actgraph/runtime/v1/test_utils:standalone_operator_sidecar_runtime`. That module ships in
   the wheel, so the names are visible to anyone reading the constants, but no in-cluster component emits
   them. If you see them, you are reading a single-machine harness's output and not a cluster's.

The complete list of constants is in `//lumecode/base/python/logging:lumesof_logging`; the point of the
table above is that the list and the emitted set are not the same thing.

### 6.4 Two Shapes You Will Meet That Are Not This

Both are live, both are in the tree, and both will make a `jq` recipe look like it found nothing.

1. **`even_odd_sync_verifier_operator.py` bypasses `runMain`.** It constructs itself, drives
   `async_runUntilStopped` directly, and calls `logging.basicConfig(level=logging.INFO)` in its own
   `main`. Its records are plain
   `INFO:lumecode.actgraph.runtime.v1.operator.operator:...` lines, not JSON. The even-odd sorter in the
   same directory *does* call `runMain` and *does* emit JSON, so the smoke DAG produces both shapes at
   once, one per operator.
2. **An operator that calls `logging.basicConfig` itself gets records in both shapes.**
   `runMain` installs the JSON stdout handler; a `basicConfig` call in the operator's own code adds a
   second, plain-text handler, and each record is then written twice in two different formats. The
   `jq -R 'fromjson?'` pattern of §8.2 keeps the JSON half and silently drops the other, which is
   usually what you want -- but the line counts will not agree, and that disagreement is not corruption.

The general rule: `jq -R 'fromjson?'` never aborts on a plain-text line, so a mixed stream degrades to
"you see the JSON records" rather than to an error.
If a `jq` recipe returns nothing, run §5.3's second command before concluding the Pod is silent.

## 7) Intent To Command Mapping (Agent-Centric)

This section is explicitly designed for coding-agent execution.
Every recipe assumes the `jsonlines` helper of §8.2 is defined.

### 7.1 Intent: "get me sidecar logs"

Sidecar logs are the `opnet-sidecar` container of the operator Pods, in the operator namespace.

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  echo "=== ${pod} ==="
  kubectl -n "$OPNS" logs "$pod" -c opnet-sidecar --since=30m --tail=5000
done
```

Scoped to one job:

```bash
JOB_ID="<job-id>"
for pod in $(kubectl -n "$OPNS" get pods -l "app=lumeflow-operator,lumeflow-job-id=${JOB_ID}" \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c opnet-sidecar --since=30m \
    | jsonlines \
    | jq -r 'select(.severity != "INFO" and .severity != "DEBUG")
             | [.timestamp, .severity, ((.file // "") + ":" + ((.line // 0) | tostring)), .message]
             | @tsv'
done
```

Agent interpretation:

1. if the Pod list is empty, no job is running -- say so rather than reporting "no logs"
2. if the Pod list is empty and a job *is* supposed to be running, that is §12.1, a launch problem
3. if output exists, extract the DAG operator name from `service.name`
   (`braft-opnet-sidecar.<operator-name>`) and summarize by that

### 7.2 Intent: "get me platform logs"

```bash
for d in flow-server executor-control opnet-server config-query-server; do
  echo "=== ${d} ==="
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=30m --tail=5000
done
```

Focused on failures:

```bash
for d in flow-server executor-control opnet-server config-query-server; do
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=30m --tail=5000 \
    | jsonlines \
    | jq -c --arg svc "$d" \
        'select(.severity == "ERROR" or .severity == "CRITICAL" or .severity == "WARNING")
         | {svc: $svc, timestamp, severity, logger, event, message}'
done
```

### 7.3 Intent: "look into operator X logs"

`X` is the **DAG operator name**, which is a Pod label -- not a field in the operator's own records.

```bash
OPERATOR="<dag-operator-name>"
for pod in $(kubectl -n "$OPNS" get pods \
               -l "app=lumeflow-operator,lumeflow-operator-name=${OPERATOR}" \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  echo "=== ${pod} ==="
  kubectl -n "$OPNS" logs "$pod" -c operator --since=60m --tail=20000
done
```

If that selector matches nothing, the label value may be normalized differently from the DAG name.
Fall back to listing and reading the labels rather than guessing:

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[]
           | [.metadata.name,
              (.metadata.labels["lumeflow-operator-name"] // "-"),
              (.metadata.labels["lumeflow-job-id"] // "-")] | @tsv'
```

Stats-focused, on the JSON half of the stream:

```bash
kubectl -n "$OPNS" logs "$pod" -c operator --since=60m \
  | jsonlines \
  | jq -r 'select(.message | test("batch|count|size|unique|hash|chunk|document"; "i"))
           | [.timestamp, .severity, .message] | @tsv'
```

`test(...; "i")` rather than `contains`, because `contains` on a string is case-sensitive and these keys
appear in both cases in practice.

### 7.4 Intent: "how many messages transferred between operators"

Use the control-plane streams.
`event` is the field to aggregate on, because it is a stable dotted name rather than prose.

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=60m --tail=50000 \
  | jsonlines \
  | jq -r '.event // empty' \
  | sort | uniq -c | sort -nr | head -n 40
```

Then scope to the job and the operator:

```bash
JOB_ID="<job-id>"
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=60m --tail=50000 \
  | jsonlines \
  | jq -r --arg job "$JOB_ID" \
      'select(.["lumesof.job_id"] == $job)
       | [(.["lumesof.operator_name"] // "-"), (.event // "-"), (.["event.outcome"] // "-")]
       | @tsv' \
  | sort | uniq -c | sort -nr
```

Injection and dispatch specifically:

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=60m --tail=50000 \
  | jsonlines \
  | jq -c 'select((.event // "") | startswith("lumeflow.flow.inject_message"))
           | {timestamp, event, outcome: .["event.outcome"],
              link: .["lumesof.link_ref"], node: .["lumesof.node_id"]}'
```

Agent interpretation:

1. identify ingress count at each operator
2. compare published count from upstream with received count downstream
3. highlight divergences and possible retries/fanout

Be honest about a limit here: the control plane records **lifecycle and injection**, and per-message
transfer counters are not uniformly emitted by every stage.
Where a count you need is not in the platform stream, the answer is operator instrumentation (§10), not a
cleverer filter.

### 7.5 Intent: "is the same document being sent multiple times"

This needs operator instrumentation; the platform stream does not carry payload identity.

```bash
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=60m \
    | jsonlines \
    | jq -r 'select(.message | test("unique|hash|document|batch|seen"; "i")) | .message'
done | sort | uniq -c | sort -nr | head -n 50
```

Interpretation:

1. if total docs grows faster than unique docs, duplicates exist
2. if unique docs track total docs closely, duplication is low

### 7.6 Intent: "why did StartJob fail"

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=60m --tail=20000 \
  | jsonlines \
  | jq -c 'select((.event // "") | test("start_job|create_flow_job|submit_job"))
           | {timestamp, severity, event, outcome: .["event.outcome"],
              job: .["lumesof.job_id"], status: .["lumesof.job_status"],
              stage: .["lumesof.stage"], message}'
```

Then the executor's side of the same launch:

```bash
kubectl -n "$NS" logs deploy/executor-control -c executor-control --since=60m --tail=20000 \
  | jsonlines \
  | jq -c 'select((.event // "") | startswith("lumeflow.executor."))
           | {timestamp, severity, event, exec: .["lumesof.executor_id"],
              job: .["lumesof.job_id"], message}'
```

Then Kubernetes' own account, which is where an image pull failure actually appears:

```bash
kubectl -n "$OPNS" get events --sort-by=.lastTimestamp | tail -n 100
kubectl -n "$OPNS" describe pod <lf-op-pod> | sed -n '/Events:/,$p'
```

If GAR auth is suspected:

```bash
gcloud auth application-default login
gcloud auth configure-docker us-central1-docker.pkg.dev
```

### 7.7 Intent: "check the sink's item count"

There is no ChromaDB component in this repository any more, so there is no endpoint to hand you.
Verify whatever sink your own DAG writes to, and see §13 for the reasoning that used to sit on top of the
Chroma recipes.

### 7.8 Intent: "are logs missing because the log path is broken"

The old version of this intent checked collector NodePorts.
There are none.
What to check instead, in order:

```bash
# 1) Does the Pod exist? This is the most common answer by a wide margin.
kubectl -n "$OPNS" get pods -l app=lumeflow-operator

# 2) Did it exist and restart? The previous container's log is a separate read.
kubectl -n "$OPNS" logs <pod> -c operator --previous --tail=200

# 3) Is the container writing anything at all?
kubectl -n "$OPNS" logs <pod> -c operator --tail=5

# 4) Is what it writes JSON? See 6.4 -- plain text here is expected for some
#    operators and is not a fault.
kubectl -n "$OPNS" logs <pod> -c operator --tail=50 \
  | jq -R -c 'fromjson? | select(type == "object")' | head -n 3
```

On GKE, and only then, check the cluster's logging components (§5.3).

The four internal load balancers that do exist -- `opnet-server-internal` and
`opnet-substrate-replica0/1/2-internal` -- are OpNet data-path services and are unrelated to logging.
Do not read them as evidence about telemetry either way.

### 7.9 Intent: "I need a ready-to-paste incident bundle"

See §45.

## 8) Baseline Command Library

This section duplicates key commands by function so agents can copy and run quickly.

### 8.1 Core Service Log Tails

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server -f --tail=200
kubectl -n "$NS" logs deploy/executor-control -c executor-control -f --tail=200
kubectl -n "$NS" logs deploy/config-query-server -c config-query-server -f --tail=200
kubectl -n "$NS" logs deploy/opnet-server -c opnet-server -f --tail=200
kubectl -n "$NS" logs deploy/opnet-substrate-replica0 -c opnet-substrate -f --tail=200
```

`-c <container>` is redundant on a single-container Pod and harmless.
It is written out everywhere here so the same recipe shape works on the two-container operator Pod, where
it is required.

### 8.2 The `jsonlines` Helper

Define this once per shell.
Every `jq` recipe in this document reads through it.

```bash
jsonlines() { jq -R -c 'fromjson? | select(type == "object")'; }
```

Why `-R` and `fromjson?` rather than plain `jq`:

1. plain `jq` **aborts on the first non-JSON line**, and a real stream has them -- a library that logs
   before logging is configured, a glog line from a C++ binary's own bootstrap, or the plain-text half of
   the two shapes in §6.4;
2. `-R` reads each line as a raw string, `fromjson?` converts it and produces nothing on failure, and
   `select(type == "object")` drops a line that parses as a bare number or string;
3. the result is that a mixed stream degrades to "you see the JSON records" instead of to an error.

This is the same pattern `verify_structured_logs_e2e.sh` uses, deliberately, so a recipe here and the
automated check agree about what counts as a record.

### 8.3 Operator Pod Log Reads

```bash
# Every operator Pod, both containers, labelled by pod and container.
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  for c in operator opnet-sidecar; do
    echo "=== ${pod} / ${c} ==="
    kubectl -n "$OPNS" logs "$pod" -c "$c" --since=30m --tail=5000
  done
done
```

```bash
# One job only.
JOB_ID="<job-id>"
kubectl -n "$OPNS" get pods -l "app=lumeflow-operator,lumeflow-job-id=${JOB_ID}"
```

### 8.4 Structured Scans

```bash
# Errors and above, any control-plane service.
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=30m --tail=5000 \
  | jsonlines \
  | jq -c 'select(.severity == "ERROR" or .severity == "CRITICAL")'
```

```bash
# Everything for one job, across the control plane, newest last.
JOB_ID="<job-id>"
for d in flow-server executor-control; do
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=60m --tail=50000 \
    | jsonlines \
    | jq -r --arg job "$JOB_ID" --arg svc "$d" \
        'select(.["lumesof.job_id"] == $job)
         | [.timestamp, $svc, .severity, (.event // "-"), .message] | @tsv'
done | sort
```

`sort` on a leading ISO-8601 UTC timestamp is a correct chronological sort, which is the reason the
timestamp is first in that tuple.
It is only correct because every Python record's timestamp is UTC with a `Z` suffix; do not merge C++
records into the same `sort`, because their offset is rendered numerically.

```bash
# Exception records, with the exception object intact.
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=30m --tail=5000 \
  | jsonlines \
  | jq -c 'select(.exception != null)
           | {timestamp, logger, message, type: .exception.type, exc: .exception.message}'
```

`.exception` is a nested object -- the one nested field in the Python record -- so `.exception.type`
is correct here where `.lumesof.job_id` would not be.

### 8.5 Cloud Logging Reads

See §15. Cloud Logging is the only surface for a Pod that no longer exists.

### 8.6 Host Checks

```bash
minikube status
kubectl config current-context
df -h
docker system df
```

**Nothing on the cluster path involves a host-side launcher or package floor.** Inspecting unrelated
host services or packages tells you nothing about a cluster job, because the Kubernetes executor
does not call into them. Running those checks here is a detour, not a diagnostic.

## 9) Understanding Message Statistics

The control-plane services emit structured lifecycle records.
These are your first source for "what happened to this job".

What to extract:

1. `event` and `event.outcome`
2. `lumesof.job_id`, `lumesof.app_id`
3. `lumesof.operator_name`
4. `lumesof.node_id`, `lumesof.link_ref`
5. `lumesof.job_status`, `lumesof.stage`

### 9.1 Generic Extraction Strategy

Step 1: pull to a file in a bounded window.

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=45m --tail=100000 \
  | jsonlines > /tmp/lumeflow_flow_server.jsonl
```

Step 2: find out what is actually in there before filtering.

```bash
jq -r '.event // empty' /tmp/lumeflow_flow_server.jsonl | sort | uniq -c | sort -nr | head -n 40
jq -s 'map(keys) | add | unique' /tmp/lumeflow_flow_server.jsonl
```

That second command is the one worth remembering: it lists **every key present anywhere in the file**,
which settles what you can filter on without guessing.
It reads the whole file into memory (`-s`), so keep the window bounded.

Step 3: filter on real keys.

```bash
jq -c 'select(.["lumesof.job_id"] != null)' /tmp/lumeflow_flow_server.jsonl | head -n 40
```

### 9.2 Count Consistency Heuristics

Use these heuristics before blaming operators.

1. If downstream receives more than upstream publishes, check retries/replays.
2. If upstream publishes more than downstream receives, check link/consumer connectivity.
3. If counts differ by exact fanout factor, that may be expected topology behavior.
4. If ingress count is low but sink count is high, inspect chunking/splitting stage.
5. If unique document count is low but item count is high, duplication is likely.

## 10) Operator Logging Strategy

Operator logs are user-defined.
You can log anything useful.
Two things changed about *how* to log it, and both are worth adopting.

1. **Go through `Operator.runMain`.** It configures JSON stdout logging with
   `service.name = lumeflow-operator.<ClassName>` and
   `service.instance.id = <service.name>:<hostname>:<pid>`, so your records land in the same shape as the
   platform's and one query reaches every Python process. `jsonLogs` defaults to `True`; pass
   `runMain(argv, jsonLogs=False)` only if you deliberately want plain text.
2. **Bind values as structured attributes rather than formatting them into the message.** A value in the
   message body has to be re-extracted with a regex by whoever debugs it; a bound attribute is a JSON key
   and a one-word `jq` filter. The `lumesof.*` names of §6.3 are the platform's; use your own keys for
   your own dimensions.

Do **not** call `logging.basicConfig` in an operator that calls `runMain`.
It adds a second handler and you get every record twice in two formats (§6.4).

Recommended operator log categories:

1. batch size in
2. batch size out
3. per-document size list
4. number of chunks produced
5. unique document count
6. hash or document ID summary
7. external-call latency summary
8. retry attempts and outcomes

### 10.1 Example Stat Fields To Bind In Operators

The exact implementation can vary.
The key is consistency.

Bound as attributes, these become directly queryable:

1. `batch_in_count`
2. `batch_out_count`
3. `unique_docs_seen`
4. `chunks_emitted`
5. `external_call_ms`

```bash
# What that buys you, once the attribute exists.
kubectl -n "$OPNS" logs "$pod" -c operator --since=30m \
  | jsonlines \
  | jq -r 'select(.batch_in_count != null) | [.timestamp, .batch_in_count, .batch_out_count] | @tsv'
```

### 10.2 Why These Logs Matter

These logs answer common debugging questions quickly:

1. Are duplicates entering the indexer?
2. Is the chunker expanding unexpectedly?
3. Are document sizes causing skew?
4. Is the same source reprocessed repeatedly?

And they answer them **after the Pod is gone**, provided the cluster is on GKE and the records reached
Cloud Logging.
That is the strongest argument for binding them as attributes rather than printing them: a Cloud Logging
filter on a field is cheap, and a regex over a message body across a month of retention is not.

## 11) Bazel Workflow And Log Propagation

This is critical.

If operator logs are added in code, they only appear at runtime when the new operator image is actually used.

### 11.1 Expected Flow

1. edit operator code
2. build the operator/graph targets
3. run the publish target
4. deploy/run the graph
5. inspect the operator Pod's `operator` container

### 11.2 Why This Works

The operator packaging/publish flow binds the latest code into published artifacts.
When the next run launches using those artifacts, your new log statements execute.

### 11.3 Sanity Checks When Logs Do Not Appear

1. confirm the code change exists in the branch/worktree used for build
2. confirm the build succeeded
3. confirm the publish step succeeded
4. confirm the new run used the updated artifacts -- compare the image reference in the Pod spec
5. confirm you are reading the `operator` container of an operator Pod, not a control-plane Pod

```bash
# What image is the running operator actually on?
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[] | .metadata.name + "\t"
           + ([.spec.containers[] | .name + "=" + .image] | join(" "))'
```

That command is the honest answer to "did my change ship", and it is cheaper than any log read.

### 11.4 Sample Build And Publish Commands

The concrete labels the previous revision used pointed at the former `lumeflow_rag` app package, which is not
in this repository.
Use your own app's targets:

```bash
bazel build //path/to/your/app:<graph_target>
bazel run //path/to/your/app:<graph_target>_publish
```

The smoke DAG in this repository is `//lumecode/test_apps/smoke_test/even_odd`, driven by
`lumecode/test_apps/smoke_test/even_odd/launch_test.sh`.

## 12) Flow Failure Playbooks

Each playbook follows the same format:

1. symptom
2. commands
3. interpretation
4. next action

### 12.1 Playbook: Launch Fails With A Registry 403

Symptom:

1. job reaches created state
2. start fails at launch, or the operator Pod stays `ImagePullBackOff`
3. logs show an unauthenticated pull

Commands:

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator
kubectl -n "$OPNS" describe pod <lf-op-pod> | sed -n '/Events:/,$p'
kubectl -n "$OPNS" get events --sort-by=.lastTimestamp | tail -n 60

kubectl -n "$NS" logs deploy/executor-control -c executor-control --since=30m \
  | jsonlines \
  | jq -c 'select((.event // "") | test("launch|image_pull")) | {timestamp, severity, event, message}'
```

The image pull failure itself is a **Kubernetes event on the operator Pod**, not an ActGraph record.
Read the events first; the ActGraph records tell you how Flow Server classified it, not what the kubelet saw.

Fix:

```bash
gcloud auth application-default login
gcloud auth configure-docker us-central1-docker.pkg.dev
```

Then confirm the pull secret exists in the operator namespace, because that is the one people forget:

```bash
kubectl -n "$OPNS" get secret gar-pull
```

`gar-pull` is created at deploy time in **both** namespaces.
A cluster where it exists in the control namespace and not the operator namespace pulls control-plane
images fine and fails every operator launch.

### 12.2 Playbook: Missing Operator Logs

Symptom:

1. control-plane records visible
2. operator records absent

Commands:

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o wide
kubectl -n "$OPNS" logs <pod> -c operator --tail=20
kubectl -n "$OPNS" logs <pod> -c operator --previous --tail=200
kubectl -n "$OPNS" logs <pod> -c opnet-sidecar --tail=50
```

Interpretation, in the order the causes actually occur:

1. **the Pod is gone** -- the job finished or was torn down, and kubelet keeps nothing. On GKE go to §15;
   on Minikube the records are not recoverable, and saying so is the correct answer;
2. the container restarted -- `--previous` is a different read and often the one with the failure in it;
3. the operator died before configuring logging -- an entrypoint fault, a missing import, an argparse
   exit. The `opnet-sidecar` container will still have records; read those to establish the Pod ran;
4. the operator is writing plain text (§6.4) and your `jq` filter dropped it;
5. the image was not rebuilt -- §11.3.

Note what is *not* on that list: there is no collector to be down, no OTLP endpoint to be misconfigured,
and no NodePort to be unreachable. If you find yourself checking any of those, you are reading an older
document.

### 12.3 Playbook: Too Many Items In The Sink Vs Ingress Count

Symptom:

1. an operator's ingress seems small
2. the sink's item count is much larger

Commands:

```bash
JOB_ID="<job-id>"
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=60m --tail=50000 \
  | jsonlines \
  | jq -r --arg job "$JOB_ID" \
      'select(.["lumesof.job_id"] == $job)
       | [(.["lumesof.operator_name"] // "-"), (.event // "-")] | @tsv' \
  | sort | uniq -c | sort -nr
```

```bash
for pod in $(kubectl -n "$OPNS" get pods -l "app=lumeflow-operator,lumeflow-job-id=${JOB_ID}" \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=60m \
    | jsonlines \
    | jq -r 'select(.message | test("batch|chunk|document|unique|hash|index"; "i")) | .message'
done
```

Then read the sink's own count, by whatever means your sink offers.

Interpretation:

1. high expansion can be expected with fine chunking
2. huge expansion with a stable unique-document count suggests splitting logic or duplication
3. compare unique-document stats to item count

### 12.4 Playbook: Unknown Consumer / Ghost Node Noise

Symptom:

1. `opnet-server` records mention an unknown consumer
2. sidecar records mention a node not found in the collection

Commands:

```bash
# Node ids the current run's sidecars are using, from the OpNet server's own
# structured attribute rather than from a regex over prose.
kubectl -n "$NS" logs deploy/opnet-server -c opnet-server --since=30m --tail=50000 \
  | jsonlines \
  | jq -r '.["lumesof.node_id"] // empty' \
  | sort -u
```

```bash
# The nodes the *live* Pods represent, for comparison.
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[]
           | [.metadata.name,
              (.metadata.labels["lumeflow-job-id"] // "-"),
              (.metadata.labels["lumeflow-operator-name"] // "-")] | @tsv'
```

Interpretation:

1. node ids appearing in errors but belonging to no live Pod are usually leftovers from a previous run
2. focus debugging on the nodes that actually connected in the current session

Because operator Pods are deleted at teardown, a *cluster* accumulates far fewer of these than a
single-machine harness does.
A persistent ghost node on a cluster is more interesting than one locally, not less.

## 13) Sink And Storage Verification

The previous revision of this section was a ChromaDB workflow.
There is no ChromaDB component in the cluster manifests and no deploy flag that adds one, so those
endpoints are not runnable and have been removed rather than adjusted.

The reasoning survives, because it applies to any sink:

1. read the sink's item count **before** the run and after, not just after
2. separate "too many collections" (a lifecycle problem) from "too many items in one collection"
   (an ingestion, chunking or duplication problem)
3. compare the sink's delta against the operator's own emitted-count attribute, not against the ingress
   count -- the gap between ingress and sink is exactly where fanout lives, so comparing the two ends
   tells you a multiplication happened without telling you where
4. watch the count *during* ingestion if the sink allows it; a count that climbs after the DAG reports
   completion is a different bug from one that overshoots during the run

If your app's sink runs in the cluster, its Pod logs are read the same way as anything else in §8.1.

## 14) Control Plane Health Deep Checks

### 14.1 Pod View

```bash
kubectl -n "$NS" get pods -o wide
kubectl -n "$OPNS" get pods -o wide
```

### 14.2 Event Timeline

```bash
kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -n 200
kubectl -n "$OPNS" get events --sort-by=.lastTimestamp | tail -n 200
```

The operator namespace's events are the half people forget, and they are where scheduling and image-pull
failures appear.

### 14.3 Deployment Rollouts

See §5.2.

### 14.4 Fast Failure Scan

```bash
kubectl -n "$NS" get pods | rg -i 'error|crash|backoff|pending|imagepull'
kubectl -n "$OPNS" get pods | rg -i 'error|crash|backoff|pending|imagepull'
```

A `Pending` operator Pod with an unschedulable reason is a **correct, reportable state** rather than a bug:
operator capacity is bounded, so a Pod waits while a node is added and stays Pending once the cluster's
operator capacity is used, until a running job frees some.
Flow Server keeps waiting on it rather than failing it.

### 14.5 Readiness Is Dependency-Aware

Core services expose gRPC health and the manifests use readiness/liveness probes for rollout control.
Treat readiness as dependency-aware availability, not process-up.
A green Pod with a broken downstream still produces user-visible failures.

For operator Pods specifically, **the OpNet heartbeat is the readiness authority**.
That has a debugging consequence worth internalising: if a sidecar cannot reach the OpNet control plane,
the Pod runs, the Deployment reports ready, and the job hangs waiting for a heartbeat that cannot
arrive -- with nothing in Pod status naming the cause.
So a job that hangs at readiness with healthy-looking Pods sends you to the sidecar's own records
(§7.1) and to the NetworkPolicy, not to Pod status.

## 15) Cloud Logging Queries (GKE Only)

Cloud Logging is the only surface for records whose Pod is gone, which on GKE is every finished job's
operator output.
There is no equivalent on Minikube.

Set up:

```bash
PROJECT="<project-id>"
CLUSTER="<gke-cluster-name>"
```

### 15.1 The Base Filter

Container stdout arrives as `k8s_container` entries, with the JSON parsed into `jsonPayload`.

```bash
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${NS}"'"
   resource.labels.container_name="flow-server"' \
  --project="${PROJECT}" --freshness=1h --limit=50 --format=json
```

Newline-separated terms in a Cloud Logging filter are ANDed.

### 15.2 Filtering On A Dotted Key

Our keys contain literal dots, so they must be **quoted** as a single path segment:

```bash
JOB_ID="<job-id>"
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${NS}"'"
   jsonPayload."lumesof.job_id"="'"${JOB_ID}"'"' \
  --project="${PROJECT}" --freshness=6h --limit=500 --format=json
```

`jsonPayload."lumesof.job_id"` -- not `jsonPayload.lumesof.job_id`, which would address a nested object
that does not exist.

**If a dotted-key filter returns nothing, do not conclude the records are absent.**
Fall back to the base filter plus client-side `jq`, which cannot be wrong about the field name:

```bash
gcloud logging read '<base filter>' --project="${PROJECT}" --freshness=6h \
  --limit=1000 --format=json \
  | jq -r --arg job "$JOB_ID" \
      '.[] | select(.jsonPayload["lumesof.job_id"] == $job)
       | [.timestamp, .severity, .jsonPayload.logger, .jsonPayload.message] | @tsv'
```

### 15.3 Severity

Filter severity on the **LogEntry** field, not on `jsonPayload.severity`:

```bash
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${OPNS}"'"
   severity>=ERROR' \
  --project="${PROJECT}" --freshness=6h --limit=200 --format=json
```

Cloud Logging promotes a structured payload's top-level `severity` to `LogEntry.severity` at ingestion,
which is why `severity>=ERROR` works and why `jsonPayload.severity` may be absent on the entry you get
back.
This is the one behavior in this section that comes from Cloud Logging rather than from this repository:
run the query once and look at a returned entry to see which of the two your project actually shows.
The `severity>=ERROR` form is the safe one either way.

Our C++ sink deliberately emits `CRITICAL` rather than `FATAL` for the same reason -- `CRITICAL` is in
Cloud Logging's vocabulary and `FATAL` is not.

### 15.4 Reaching An Operator Pod's Records By Job

Operator records carry no `lumesof.job_id` (§6.3), so the job identity comes from the **Pod label**.
GKE surfaces Pod labels on `k8s_container` entries under `labels` with a `k8s-pod/` prefix:

```bash
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${OPNS}"'"
   resource.labels.container_name="operator"
   labels."k8s-pod/lumeflow-job-id"="'"${JOB_ID}"'"' \
  --project="${PROJECT}" --freshness=24h --limit=500 --format=json
```

The `k8s-pod/` prefix is GKE's mapping rather than something this repository controls, so confirm it
once against a returned entry -- but **this is the form to reach for**, because the alternative below has
a trap in it.

**Do not try to compute the Pod name.** `lf-op-<jobId[:8]>-<executorId[:8]>` is the **Deployment** name
(§3.2), and the workload is a Deployment, so the Pod name is that plus a ReplicaSet hash and a pod
suffix. An exact-match filter on the computed name matches **zero** entries:

```bash
# WRONG. `=` is exact match and this is a Deployment name, so this always
# returns []. It reads as a working query, which is why it is called out here
# rather than simply omitted.
#   resource.labels.pod_name="lf-op-${JOB8}-${EXEC8}"
```

Two forms that do work. Prefer the first; it is the same move
`KUBERNETES_OPERATOR_GKE_CANARY_RUNBOOK.md` §5.1 makes.

```bash
# 1) Resolve the real Pod name from the API first, while the Pod exists, and
#    keep it for later. This is exact and needs no label mapping.
POD="$(kubectl -n "$OPNS" get pods -l "app=lumeflow-operator,lumeflow-job-id=${JOB_ID}" \
        -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}' | head -n 1)"
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${OPNS}"'"
   resource.labels.pod_name="'"${POD}"'"' \
  --project="${PROJECT}" --freshness=24h --limit=500 --format=json
```

```bash
# 2) If the Pod is already gone and you only have the ids, match on the
#    Deployment-name prefix with `:` -- the substring operator -- and never `=`.
gcloud logging read \
  'resource.type="k8s_container"
   resource.labels.cluster_name="'"${CLUSTER}"'"
   resource.labels.namespace_name="'"${OPNS}"'"
   resource.labels.pod_name:"lf-op-'"${JOB8}"'-'"${EXEC8}"'"' \
  --project="${PROJECT}" --freshness=24h --limit=500 --format=json
```

Form 2 is a substring match, so it is looser than form 1 by construction: verify the `pod_name` on the
entries it returns rather than assuming they are all the job you meant.

### 15.5 What Cloud Logging Will Not Give You

1. **Monitoring metrics.** Cluster create enables the two *logging* components and deliberately leaves
   monitoring at its default. Do not expect a metrics pipeline to have been configured alongside this.
2. **The `timestamp` field's status.** Our formatter emits a `timestamp` key. Whether Cloud Logging
   promotes it to the entry timestamp or leaves it in `jsonPayload.timestamp` is a Cloud Logging
   behavior this document has not verified. When ordering matters, prefer `jsonPayload.timestamp` as the
   application's own clock and treat the entry `timestamp` as ingestion time until you have checked.
3. **Anything from Minikube.** There is no log agent.

## 16) Infrastructure Checks (Minikube + Disk)

```bash
minikube status
minikube logs --problems | tail -n 200
df -h
docker system df
```

No-space issues can break unrelated workflows.
If disk is full, builds and pulls can fail with misleading errors.

## 17) Registry And Image Pull Issues

### 17.1 Pod-Level Pull Diagnosis

```bash
kubectl -n "$OPNS" describe pod <pod-name> | rg -i 'image|pull|back-off|failed'
kubectl -n "$NS" describe pod <pod-name> | rg -i 'image|pull|back-off|failed'
```

### 17.2 Registry Split Reminder

1. repo-built OCI images live in the project's Artifact Registry
2. OSS images come from their original upstream registries

### 17.3 Practical Checks

1. verify the image reference in the Pod spec (§11.3)
2. verify the `gar-pull` secret exists in **both** namespaces (§12.1)
3. verify the image exists in the expected repo/tag

## 18) Structured Debug Session Template

Use this template for each investigation.

### 18.1 Session Metadata

Record:

1. timestamp UTC
2. control namespace and operator namespace
3. job id, app id, DAG name
4. branch and recent code changes
5. target symptom
6. **whether the operator Pods still existed when you looked**

That last line is new and belongs in every bundle.
It is the difference between "no operator records" meaning a fault and meaning the evidence expired.

### 18.2 Command Transcript Sections

Capture output for:

1. cluster health in both namespaces
2. control-plane Pod records
3. operator Pod records, both containers
4. Kubernetes events in both namespaces
5. sink/storage checks
6. Cloud Logging queries, if GKE

### 18.3 Findings Format

Summarize in three blocks:

1. observed facts
2. inferred root cause hypotheses
3. validating next steps

## 19) Agent Procedure: From Request To Evidence

This is a strict process for coding agents.

### 19.1 Parse Request Intent

Map the request to one of:

1. sidecar/operator records
2. control-plane lifecycle
3. launch failure
4. sink counts
5. log path integrity
6. build/publish wiring

### 19.2 Establish Minimal Context

```bash
kubectl -n "$NS" get pods
kubectl -n "$OPNS" get pods
kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -n 60
```

Answer one question before any log read: **do the operator Pods exist?**
If they do not, and the ask is about operator behavior, say so immediately and go to §15 or stop.
Reporting "no logs found" for a Pod that was deleted an hour ago is the single most misleading thing an
agent can do here.

### 19.3 Pull Only Relevant Logs First

If the ask is about operator or sidecar behavior:

```bash
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=30m --tail=10000
done
```

If the ask is about lifecycle or launch:

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=30m --tail=10000
kubectl -n "$NS" logs deploy/executor-control -c executor-control --since=30m --tail=10000
```

### 19.4 Extract Key Dimensions

Agent should extract:

1. time range of the issue
2. `lumesof.job_id`, `lumesof.app_id`
3. `lumesof.operator_name`
4. `event` and `event.outcome`
5. `severity` distribution
6. exception types

### 19.5 Report Format To User

Provide:

1. concise summary first
2. evidence lines or command outputs summarized
3. anomaly list
4. explicit statement of which surfaces were readable and which had expired
5. suggested next probe

## 20) Practical jq Cookbook

Every recipe assumes `jsonlines` (§8.2).

### 20.1 Errors And Above

```bash
... | jsonlines | jq -c 'select(.severity == "ERROR" or .severity == "CRITICAL")'
```

### 20.2 Lifecycle

```bash
... | jsonlines | jq -c 'select((.event // "") | test("submit_job|create_flow_job|start_job|cancel_job"))'
```

### 20.3 Compact Human-Readable View

```bash
... | jsonlines | jq -r '[.timestamp, .severity, (.logger // "-"), .message] | @tsv'
```

`@tsv` renders a `null` as an empty field, so this is safe on a C++ record with no `logger`.
The `// "-"` is there so the column is visibly empty rather than ambiguously so.

### 20.4 C++ Records, With Source Location

```bash
... | jsonlines \
  | jq -r '[.timestamp, .severity, ((.file // "") + ":" + ((.line // 0) | tostring)), .message] | @tsv'
```

`.line` is a number, so `tostring` is required before concatenation.
The `// 0` guard keeps the recipe working on a Python record that has no `line` at all.

### 20.5 Operator Dimensions

```bash
... | jsonlines | jq -r '.["lumesof.operator_name"] // empty' | sort -u
... | jsonlines | jq -r '.["lumesof.app_id"] // empty' | sort -u
... | jsonlines | jq -r '.["lumesof.job_id"] // empty' | sort -u
```

Run these against the **flow-server** stream. Against an operator's own stream they return nothing, and
that is correct rather than broken (§6.3).

### 20.6 Everything Present In A Stream

```bash
... | jsonlines | jq -s 'map(keys) | add | unique'
```

Use this first, whenever you are unsure what a stream carries.
It replaces guessing at a field name, which is how the previous revision's `lumesof.port_name` and
`lumesof.instance_id` recipes came to filter on keys that do not exist.

### 20.7 Pod Labels Have Hyphens, So They Need Brackets Too

The `lumeflow-*` Pod labels are read from `kubectl get -o json`, and in `jq` a hyphen is the subtraction
operator:

```bash
# Right.
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[] | .metadata.labels["lumeflow-job-id"] // "-"' | sort -u
```

`jq '.metadata.labels.lumeflow-job-id'` does not return `null` the way a wrong dotted *record* key does --
it fails to compile, with `jq: error: job/0 is not defined`. That is the friendlier of the two failures,
because it is loud. The record-key case (§6.1) is the quiet one.

An empty `.items[]` produces no output and exits 0, so a silent result here means "no operator Pods",
not "the filter is wrong".

### 20.8 Falling Back To Text

```bash
... | rg -i 'error|exception|traceback|failed|timeout|unauthenticated|forbidden'
```

Still useful for the plain-text streams of §6.4, and as a sanity check when a `jq` filter is silent.

## 21) Counting And Summarization Shortcuts

### 21.1 Severity Distribution

```bash
... | jsonlines | jq -r '.severity' | sort | uniq -c | sort -nr
```

### 21.2 Noisiest Loggers

```bash
... | jsonlines | jq -r '.logger // empty' | sort | uniq -c | sort -nr | head -n 20
```

### 21.3 Event Frequency

```bash
... | jsonlines | jq -r '.event // empty' | sort | uniq -c | sort -nr | head -n 40
```

### 21.4 Repeated Messages

```bash
... | jsonlines | jq -r '.message' | sort | uniq -c | sort -nr | head -n 50
```

### 21.5 Count Matching Records

```bash
... | jsonlines | jq -c 'select(<predicate>)' | wc -l
```

## 22) Common Questions And What To Check

### 22.1 "The sink has more items than the ingress count. Is that a bug?"

Check:

1. chunk size and overlap
2. extraction granularity
3. duplicate documents
4. retry duplication

### 22.2 "This operator got many messages. I expected one."

Check:

1. upstream emission semantics
2. whether the upstream emits one array or many element messages
3. the flow-server records for the link between them

### 22.3 "Why do I not see my new log statements?"

Check:

1. the code changed in the right operator source
2. the build target succeeded
3. the publish target succeeded
4. the running Pod's image reference matches (§11.3)
5. you are reading the `operator` container of an operator Pod
6. the operator's records are JSON -- a `basicConfig`-only operator emits plain text (§6.4)

### 22.4 "How do I know if duplicates are from operator logic or transport retries?"

Check:

1. a unique-hash count bound as an attribute inside the operator
2. flow-server injection records and their outcomes
3. timing and correlation of duplicates to failures

### 22.5 "The job hangs and every Pod looks healthy."

That is the readiness-authority failure mode of §14.5.
Read the `opnet-sidecar` container's records, and check the operator namespace's NetworkPolicy against
the addresses the sidecar actually dials.
Pod status will not name it.

## 23) Sidecar Logs: Detailed Procedure

This section is intentionally explicit for the phrase "get me sidecar logs".

**The one-line answer: the `opnet-sidecar` container of the operator Pods, in `${NS}-operators`.**

### 23.1 Step-By-Step

1. set `NS` and derive `OPNS`
2. list the operator Pods -- if none, stop and report that no job is running
3. read the `opnet-sidecar` container of each
4. filter by job or operator label if known
5. report findings and unknowns, including whether the Pods were still alive

### 23.2 Commands

```bash
NS=actgraph
OPNS="${NS}-operators"
jsonlines() { jq -R -c 'fromjson? | select(type == "object")'; }

kubectl -n "$OPNS" get pods -l app=lumeflow-operator

: >/tmp/operator_sidecar.jsonl
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c opnet-sidecar --since=30m --tail=10000 \
    | jsonlines >>/tmp/operator_sidecar.jsonl
done
wc -l /tmp/operator_sidecar.jsonl
```

Optional filters:

```bash
jq -c 'select(.severity != "INFO" and .severity != "DEBUG")' /tmp/operator_sidecar.jsonl
jq -r '.["service.name"]' /tmp/operator_sidecar.jsonl | sort | uniq -c
```

The second one is the useful scoping handle: the sidecar's `service.name` is
`braft-opnet-sidecar.<operator-name>`, so it partitions the merged file by DAG operator without needing a
per-Pod loop again.

### 23.3 What To Tell The User

1. sidecar records come from the `opnet-sidecar` container of operator Pods, not from a collector
2. how many Pods were found, and whether any had already been deleted
3. the count of relevant records found
4. the strongest error signatures, with `file:line`
5. whether additional scoping is needed (job id, operator name, time range)

## 24) Control-Plane Stats: Detailed Procedure

If the user asks "what happened to this job", do this.

### 24.1 Pull The Control-Plane Streams

```bash
JOB_ID="<job-id>"
for d in flow-server executor-control opnet-server; do
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=45m --tail=100000 \
    | jsonlines \
    | jq -c --arg svc "$d" '. + {_svc: $svc}'
done > /tmp/control_plane.jsonl
```

`. + {_svc: ...}` stamps the source service onto each record so the merged file stays attributable.
The leading underscore keeps it visibly not-a-real-field.

### 24.2 Scope To The Job

```bash
jq -c --arg job "$JOB_ID" 'select(.["lumesof.job_id"] == $job)' /tmp/control_plane.jsonl \
  > /tmp/control_plane_job.jsonl
wc -l /tmp/control_plane_job.jsonl
```

### 24.3 Build The Timeline

```bash
jq -r '[.timestamp, ._svc, .severity, (.event // "-"), (.["event.outcome"] // "-"), .message] | @tsv' \
  /tmp/control_plane_job.jsonl | sort
```

### 24.4 Summarize By Stage And Operator

```bash
jq -r '[(.["lumesof.stage"] // "-"), (.["lumesof.operator_name"] // "-"), (.event // "-")] | @tsv' \
  /tmp/control_plane_job.jsonl | sort | uniq -c | sort -nr
```

### 24.5 Report Expected Vs Actual

Always compare:

1. the lifecycle transitions the control plane recorded
2. what the operator's own records say it did
3. the sink's observed state

This triangulation catches hidden multiplication, and it catches the case where the control plane thinks
a stage succeeded and the operator disagrees.

## 25) Reading Multiple Pods At Once

`kubectl logs -l <selector>` spans Pods, which is tempting and has one trap worth writing down.

1. **`--prefix` breaks `jq`.** It prepends `[pod/<pod>/<container>]` to every line, so no line is valid
   JSON any more, and `jq -R 'fromjson?'` silently drops all of them. You get an empty result rather
   than an error.
2. **Without `--prefix` you lose Pod identity.** Lines from different Pods interleave with nothing to
   tell them apart, which for the operator namespace is usually the dimension you needed.
3. **`--max-log-requests` defaults to 5.** `kubectl logs --help` describes it as the maximum number of
   concurrent logs "to follow when using by a selector", so the cap is documented against `--follow`;
   whether a non-following selector read is also capped is not something this document has verified.
   Pass it explicitly when a selector could match more than five Pods, which costs nothing and removes
   the question.

So: use the per-Pod loop when you want structure, and use `-l` without `--prefix` only when a merged
undifferentiated stream is genuinely what you want:

```bash
# Merged, parseable, Pod identity lost.
kubectl -n "$OPNS" logs -l app=lumeflow-operator -c operator --since=30m --tail=5000 \
  --max-log-requests=20 | jsonlines
```

```bash
# Per-Pod, parseable, Pod identity kept. Prefer this.
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=30m --tail=5000 \
    | jsonlines | jq -c --arg pod "$pod" '. + {_pod: $pod}'
done
```

## 26) Time Window Discipline

Always use a bounded time window.
Large unbounded logs are noisy and slow.

Recommended windows:

1. `--since=10m` for immediate failures
2. `--since=30m` for active debug sessions
3. `--since=60m` for intermittent issues

Also record the window in reports.

Two limits that are new now that there is no collector buffering anything:

1. **`--since` cannot outrun log rotation.** kubelet rotates container logs, so a large `--since` on a
   chatty container returns only what survives rotation, without saying so. `--previous` reaches the
   previous *container instance*, not the previous rotated file.
2. **`--since` cannot outrun Pod deletion at all.** For a deleted Pod the answer is Cloud Logging
   (§15) or nothing.

## 27) Sync Vs Async Debug Patterns

### 27.1 Sync Graph Debugging Focus

1. the request path into the DAG ingress
2. app id routing correctness
3. end-to-end latency
4. the egress operator's records, which is where a sync result actually materializes

### 27.2 Async Graph Debugging Focus

1. injection acceptance and dispatch records on flow-server
2. queue/backpressure behavior in the substrate replicas
3. operator batch dynamics
4. side-effect verification in the sink

## 28) Pipeline-Specific Debug Checklist

For a linear pipeline (source -> transform -> sink):

1. source ingress count
2. source emitted count
3. transform received count
4. transform emitted count
5. sink received count
6. unique-item count at the sink stage
7. sink state and its growth

If a mismatch appears:

1. determine where multiplication starts
2. verify whether the multiplication is expected by settings
3. verify whether duplicates are identical or legitimate splits

## 29) Chunking Configuration Interpretation

When analyzing high item counts, capture:

1. chunk size
2. overlap size
3. split heuristic (token/char/semantic)
4. max output chunks per document behavior

Interpretation guideline:

1. smaller chunk size generally increases item count
2. higher overlap increases item count and can improve retrieval continuity
3. very aggressive splitting can produce noisy retrieval quality

## 30) Quality Implications Of Chunk Size Changes

General rule of thumb:

1. reducing chunk size can improve recall granularity
2. reducing chunk size too far can harm coherence and precision
3. increasing chunk size can improve context coherence but may reduce fine-grained recall

Always evaluate with representative queries.
Track both quality and cost/latency.

## 31) Deployment Wiring Checks For New Logs

If a user says "I added logs in operator code but I do not see them", run this workflow:

1. verify the source file contains the new logs
2. build the operator/graph target
3. run the publish target
4. relaunch the graph
5. confirm the running Pod's image reference changed (§11.3)
6. read the `operator` container in the current time window

```bash
rg -n 'unique_docs_seen|batch_in_count' path/to/your/app -S
bazel build //path/to/your/app:<graph_target>
bazel run //path/to/your/app:<graph_target>_publish

kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[] | .metadata.name + "\t"
           + ([.spec.containers[] | .name + "=" + .image] | join(" "))'

for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=10m \
    | jsonlines | jq -c 'select(.unique_docs_seen != null or .batch_in_count != null)'
done
```

Step 5 is the one that resolves this question fastest, and it does not involve reading a log at all.

## 32) Verifying The Graph Is Using Updated Artifacts

Potential failure mode:

1. build and publish succeeded
2. the run still uses an older image

Checks:

1. inspect publish output for the pushed reference
2. inspect the running Pod's `spec.containers[*].image` (§11.3)
3. compare expected tags/digests

A tag-based reference makes this ambiguous by construction.
If the tag is the same on both sides, compare digests rather than tags.

## 33) What To Ignore During Signal Extraction

Not every error record is relevant.

Common low-priority noise:

1. ghost node references from prior runs
2. expected transient retries that later succeed
3. unrelated background warnings outside the time window
4. the plain-text half of a double-configured operator's output (§6.4)

Prioritize:

1. errors tied to the current job id
2. repeated failures with the same `logger` and `message`
3. count anomalies tied to the current operator chain

## 34) Two Shapes, One Query -- And Where That Breaks

The point of configuring logging in `runMain` is that one query shape reaches every Python process in the
cluster: the four platform services and every `runMain` operator all emit the §6.1 record.
The C++ streams are a second shape, and §6.2 is the whole of it.

Where the "one query" promise breaks, and it is worth knowing all three:

1. an operator that bypasses `runMain` (§6.4 item 1);
2. an operator that adds its own `basicConfig` (§6.4 item 2);
3. a record written before logging was configured -- a third-party library at import time, or a C++
   binary's own bootstrap. These are always plain text and always dropped by `jsonlines`.

None of the three is a fault.
All three are reasons a record count can be lower than a line count.

## 35) Command Bundles By Role

### 35.1 Developer Bundle

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o wide
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=20m --tail=5000
done
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=20m --tail=5000
```

### 35.2 Platform Bundle

```bash
kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -n 200
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=20m --tail=2000
kubectl -n "$NS" logs deploy/opnet-server -c opnet-server --since=20m --tail=2000
kubectl -n "$NS" logs deploy/executor-control -c executor-control --since=20m --tail=2000
kubectl -n "$NS" logs deploy/config-query-server -c config-query-server --since=20m --tail=2000
```

### 35.3 Substrate Bundle

```bash
for i in 0 1 2; do
  echo "=== opnet-substrate-replica${i} ==="
  kubectl -n "$NS" logs "deploy/opnet-substrate-replica${i}" -c opnet-substrate \
    --since=20m --tail=2000
done
kubectl -n "$NS" get pvc | rg opnet-substrate
```

## 36) Pre-Submission Checklist For Debug Findings

Before sharing a root cause, verify:

1. you read both namespaces
2. you stated whether the operator Pods still existed
3. you isolated the current run by time window
4. you tied evidence to a job id where possible
5. you compared control-plane records against the operator's own
6. you validated sink state if a sink was involved
7. you listed assumptions clearly

## 37) Example Investigations

### 37.1 Example A: "The sink has far more items than the ingress count"

Likely avenues:

1. chunk/fanout expansion
2. duplicate submissions
3. retry duplication

Procedure:

1. build the control-plane timeline for the job (§24)
2. read the operator's own emitted-count and unique-count attributes
3. read the sink's count over time

Decision:

1. if unique docs are stable and chunk counts are high, expansion is likely expected
2. if unique docs are low but items are high, duplication is likely

### 37.2 Example B: "Sidecar logs missing"

Procedure:

1. list operator Pods -- if none exist, that is the answer
2. if they exist, read the `opnet-sidecar` container, and `--previous` if it restarted
3. if the cluster is GKE and the Pods are gone, query Cloud Logging by Pod name (§15.4)

Decision:

1. no Pods -> no job running, or the job is over and the evidence expired
2. Pods present, container silent -> the sidecar died before logging, read Pod status and events
3. records present without the expected content -> code/build/publish mismatch (§11.3)

### 37.3 Example C: "The job hangs at readiness"

Procedure:

1. confirm the operator Pods are Running and the Deployments report ready
2. read the `opnet-sidecar` records for OpNet controller and substrate connection failures
3. check the operator namespace's NetworkPolicy against the addresses in the sidecar's argv

Decision:

1. a `Domain name not found` in the sidecar is a DNS/namespace-qualification defect
2. a timeout rather than NXDOMAIN points at the NetworkPolicy
3. neither, with a healthy connect, points upstream at the OpNet control plane

## 38) Agent Output Templates

### 38.1 Template: Sidecar Logs Request

Report:

1. source: `opnet-sidecar` container, operator namespace
2. number of operator Pods found, and whether any were already deleted
3. time window
4. total records matched
5. top error signatures with `file:line`
6. `service.name` breakdown, which gives the DAG operator names
7. recommended next command

### 38.2 Template: Job Timeline Request

Report:

1. source: control-plane Pods, named
2. lifecycle events in order with outcomes
3. the first event whose outcome was not success
4. the corresponding executor-control record
5. likely cause candidates
6. next validation step

### 38.3 Template: Sink Inflation Request

Report:

1. ingress count at the entry operator
2. observed sink item count
3. unique-item metric from the operator's own attributes
4. configuration snapshot for the expanding stage
5. conclusion: expected expansion vs duplication

## 39) Safety And Hygiene For Repeated Debugging

1. keep commands read-only unless explicitly changing a deployment
2. prefer `--since` bounded log reads
3. **never delete a Pod to "get fresh logs"** -- deleting an operator Pod destroys the only copy of its
   records on a non-GKE cluster, and on GKE it ends the job
4. label temporary files in `/tmp` clearly
5. note the exact command variants used in the report

Point 3 replaces a habit that was harmless when a collector held a copy.
It is not harmless now.

## 40) Scriptable Snippets For Agents

```bash
jsonlines() { jq -R -c 'fromjson? | select(type == "object")'; }
```

### 40.1 Function: Pull One Control-Plane Service

```bash
pull_service_logs() {
  local svc="$1"
  local since="${2:-30m}"
  kubectl -n "${NS}" logs "deploy/${svc}" -c "${svc}" --since="${since}" --tail=100000 \
    | jsonlines
}
```

### 40.2 Function: Pull Every Operator Pod

```bash
pull_operator_logs() {
  local container="${1:-operator}"
  local since="${2:-30m}"
  local pod
  for pod in $(kubectl -n "${OPNS}" get pods -l app=lumeflow-operator \
                 -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
    kubectl -n "${OPNS}" logs "${pod}" -c "${container}" --since="${since}" --tail=100000 \
      | jsonlines | jq -c --arg pod "${pod}" '. + {_pod: $pod}'
  done
}
```

### 40.3 Function: Job Timeline

```bash
job_timeline() {
  local job="$1"
  local since="${2:-60m}"
  local svc
  for svc in flow-server executor-control opnet-server; do
    pull_service_logs "${svc}" "${since}" \
      | jq -r --arg job "${job}" --arg svc "${svc}" \
          'select(.["lumesof.job_id"] == $job)
           | [.timestamp, $svc, .severity, (.event // "-"), .message] | @tsv'
  done | sort
}
```

### 40.4 Function: Failure Scan Across Everything

```bash
scan_failures() {
  local since="${1:-30m}"
  local svc
  for svc in flow-server executor-control opnet-server config-query-server; do
    pull_service_logs "${svc}" "${since}" \
      | jq -c --arg svc "${svc}" \
          'select(.severity == "ERROR" or .severity == "CRITICAL") | . + {_svc: $svc}'
  done
  pull_operator_logs operator "${since}" \
    | jq -c 'select(.severity == "ERROR" or .severity == "CRITICAL")'
  pull_operator_logs opnet-sidecar "${since}" \
    | jq -c 'select(.severity == "ERROR" or .severity == "CRITICAL")'
}
```

## 41) Troubleshooting Decision Tree

Use this strict order.

1. Do the operator Pods exist? If the ask is about operator behavior and they do not, stop and say so.
2. Are the control-plane Pods and rollouts healthy?
3. Is each relevant container writing anything, and is it JSON?
4. Is the failure lifecycle-level or dataflow-level?
5. If lifecycle-level, does flow-server or executor-control record the first failure?
6. If dataflow-level, where does the mismatch begin?
7. If the job hangs with healthy Pods, go to the sidecar and the NetworkPolicy (§14.5).
8. Are code changes reflected in the running Pod's image?

## 42) Known High-Value Signals

Prioritize these when scanning.

Structured:

1. `severity` of `ERROR` or `CRITICAL`
2. `event.outcome` that is not a success value
3. `lumesof.job_status` transitions
4. an `exception` object with a recognizable `type`
5. `event` names under `lumeflow.executor.` during a launch

From Kubernetes rather than from a record:

1. `ImagePullBackOff` / `ErrImagePull` on an operator Pod
2. an unschedulable `Pending` operator Pod -- correct behavior, not a fault (§14.4)
3. a container restart count above zero, which makes `--previous` the interesting read

From the sidecar:

1. `Domain name not found` on an OpNet connect -- a namespace-qualification defect
2. heartbeat failures naming a node not in the collection -- see §12.4

## 43) Human + Agent Collaboration Pattern

1. human states intent in plain language
2. agent maps intent to a command bundle
3. agent returns concise findings with evidence, naming which surfaces were readable
4. human chooses the next hypothesis
5. agent runs focused follow-up commands

## 44) Minimal Command Matrix

If you only remember six commands, use these.

```bash
kubectl -n "$NS" get pods
kubectl -n "$OPNS" get pods -l app=lumeflow-operator
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=30m --tail=5000
kubectl -n "$OPNS" logs <lf-op-pod> -c operator --since=30m --tail=5000
kubectl -n "$OPNS" logs <lf-op-pod> -c opnet-sidecar --since=30m --tail=5000
kubectl -n "$OPNS" get events --sort-by=.lastTimestamp | tail -n 100
```

## 45) Expanded Incident Bundle

When escalating, include this bundle.
Run it **while the operator Pods still exist**; the operator half is unrecoverable afterwards on a
non-GKE cluster.

```bash
NS=actgraph
OPNS="${NS}-operators"
jsonlines() { jq -R -c 'fromjson? | select(type == "object")'; }

echo "=== context ==="
kubectl config current-context
minikube status 2>/dev/null || echo "(not minikube)"
date -u +%Y-%m-%dT%H:%M:%SZ

echo "=== control namespace ==="
kubectl -n "$NS" get pods -o wide
kubectl -n "$NS" get events --sort-by=.lastTimestamp | tail -n 300

echo "=== operator namespace ==="
kubectl -n "$OPNS" get pods -o wide
kubectl -n "$OPNS" get events --sort-by=.lastTimestamp | tail -n 300
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[]
           | [.metadata.name,
              (.metadata.labels["lumeflow-job-id"] // "-"),
              (.metadata.labels["lumeflow-executor-id"] // "-"),
              (.metadata.labels["lumeflow-operator-name"] // "-")] | @tsv'

echo "=== control-plane records ==="
for d in flow-server executor-control opnet-server config-query-server; do
  echo "--- ${d}"
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=45m --tail=5000
done

echo "=== substrate records ==="
for i in 0 1 2; do
  echo "--- opnet-substrate-replica${i}"
  kubectl -n "$NS" logs "deploy/opnet-substrate-replica${i}" -c opnet-substrate \
    --since=45m --tail=2000 2>/dev/null || echo "(replica ${i} not present)"
done

echo "=== operator records ==="
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  for c in operator opnet-sidecar; do
    echo "--- ${pod} / ${c}"
    kubectl -n "$OPNS" logs "$pod" -c "$c" --since=45m --tail=5000
    kubectl -n "$OPNS" logs "$pod" -c "$c" --previous --tail=200 2>/dev/null \
      || echo "(no previous instance)"
  done
done

echo "=== images ==="
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[] | .metadata.name + "\t"
           + ([.spec.containers[] | .name + "=" + .image] | join(" "))'

echo "=== host ==="
df -h
docker system df 2>/dev/null || true
```

The `2>/dev/null || echo` guards on the substrate loop and on `--previous` are deliberate: neither absence
is an error, and a bundle that aborts halfway is worth less than one that says which parts were not there.

## 46) Practical Notes About Log Volume

Pod logs can be large, and the JSON shape is more verbose per record than the plain-text one it replaced.

Good practice:

1. start with `--since=10m` for an immediate issue
2. widen to `30m` or `60m` only if needed
3. pipe through `jsonlines` and a `jq` filter before writing large files
4. write to `/tmp` if repeated parsing is needed
5. remember that a large `--since` cannot reach past log rotation (§26)

## 47) Example Agent Responses (Reference)

### 47.1 Response Style For "Get Me Sidecar Logs"

1. state that sidecar records come from the `opnet-sidecar` container of operator Pods in `${NS}-operators`
2. state how many operator Pods were found
3. give the record count and the major error signatures with `file:line`
4. give the next command for per-operator filtering

### 47.2 Response Style For "What Happened To This Job"

1. present the control-plane timeline in order
2. identify the first event whose outcome was not success
3. name which surfaces were readable and which had expired

### 47.3 Response Style For "Why Are There More Items Than Ingress"

1. combine the control-plane timeline and the operator's own attributes
2. include unique-item evidence
3. include the configuration snapshot for the expanding stage
4. conclude expected expansion or likely duplication

## 48) Debugging Checklist For PR Validation

When code changes are intended to improve observability:

1. bind the new values as structured attributes in operator code
2. build the operator/graph target
3. publish it
4. run a known input workload
5. verify the new keys appear in the operator Pod's JSON records
6. verify the control-plane records are still parseable
7. document the command used to retrieve the new records

For the platform side there is an automated version of steps 4 through 6:

```bash
./lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh --help

./lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh \
  --context=minikube \
  --namespace="${NS}" \
  --skip-create --skip-deploy --skip-smoke
```

That check reads each Pod's own JSON stdout and asserts the envelope and the expected attributes.
It reads **live** Pods, so run it with the three `--skip-*` flags directly after a smoke run, before
tearing anything down.

Its *assertions* are covered by a Bazel test that needs no cluster, and that test is what stops them
rotting against workloads that have been deleted:

```bash
bazel test //lumecode/actgraph/runtime/v1/demo:verify_structured_logs_e2e_test
```

## 49) Troubleshooting Missing Logs

The previous revision of this section was "Troubleshooting Missing Collector Deployments", and it told you
to redeploy the cluster profile with collectors enabled.
Do not do that.
There is no collector to enable, no profile flag that adds one, and the config keys that addressed them
are deleted.

Work through the causes in this order, most common first.

1. **The Pod is gone.** Operator Pods are deleted at teardown. On GKE go to §15; on Minikube the records
   are not recoverable, and that is the answer.
2. **The container restarted.** `kubectl logs --previous` is a separate read against the previous
   container instance.
3. **The stream is plain text, not JSON.** Expected for some operators (§6.4). Check with §5.3's second
   command before blaming a filter.
4. **The filter names a field that does not exist.** Run §20.6 against the stream and compare. Filtering
   an operator's stream for `lumesof.operator_name` is the classic instance of this.
5. **You are in the wrong namespace.** Operator Pods are never in the control namespace.
6. **Log rotation ate the window.** §26.
7. **On GKE only: the cluster's logging components were changed out of band.** §5.3. Cluster create sets
   `SYSTEM_COMPONENTS` + `WORKLOADS` explicitly, but nothing re-applies it, so a later
   `gcloud container clusters update` wins until the cluster is re-created.

For cause 1 specifically, the fix is not a read at all -- it is to set `enable_debug` on the
reproduction run so the Pod survives an automatic startup failure (§5.5).

Fast checks:

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator
kubectl -n "$NS" get deploy
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=1
```

`kubectl -n "$NS" get deploy | rg 'otel-collector'` returning nothing is **correct**, not a symptom.

## 50) FAQ

### 50.1 Where do sidecar logs come from?

The `opnet-sidecar` container of an operator Pod, in `${NS}-operators`.
It writes JSON to stderr.
There is no collector.

### 50.2 Where do control-plane records come from?

The stdout of the `flow-server`, `executor-control`, `opnet-server` and `config-query-server` Pods, in the
control namespace.

### 50.3 Can users customize operator logs?

Yes. Operator logging is fully user-defined.
Go through `Operator.runMain` and bind values as structured attributes, and they arrive in the same shape
as everything else.

### 50.4 Do new operator logs require any infrastructure change?

No. Rebuild and publish the operator artifact, and the new records appear on the operator container's
stdout on the next run.
Nothing needs to be configured, restarted, or pointed anywhere.

### 50.5 Why does the operator's own record have no job id?

Because `lumesof.job_id` is bound by flow-server, not by the operator (§6.3).
The operator's job identity is on the **Pod**, as the `lumeflow-job-id` label.

### 50.6 The job finished. Can I still read the operator logs?

On GKE, yes, from Cloud Logging (§15).
On Minikube, no.
This is the single largest behavioral difference from the collector era and it is worth planning around:
if you need a run's operator evidence and you are on Minikube, either capture it while the run is live or
set `enable_debug` on the run so an automatic failure preserves the Pod (§5.5).

### 50.7 What if I only have one symptom and no identifiers?

Start with the control-plane streams and a short window, extract a job id from there, then scope the
operator namespace by the `lumeflow-job-id` label.

## 51) Glossary

1. **control namespace**: the namespace holding the ActGraph control-plane workloads, exported as
   `cluster.control_namespace`
2. **operator namespace**: `<control-namespace>-operators`, derived and not configurable, holding the
   per-job operator Pods
3. **operator Deployment**: `lf-op-<jobId[:8]>-<executorId[:8]>`, created at runtime by the executor.
   Its **Pod** carries a ReplicaSet hash and a pod suffix on top of that name, so the Pod name is read
   from the API and never computed (§3.2)
4. **sidecar**: the `opnet-sidecar` container in an operator Pod -- a native Kubernetes sidecar, not a
   separate Pod and not a host process
5. **record**: one line of JSON on a container's stdout or stderr
6. **ingress**: input port of an operator or graph boundary
7. **egress**: output port of an operator or graph boundary
8. **fanout**: one input leads to many outputs
9. **dedupe**: duplicate elimination logic

Terms that used to be in this glossary and are no longer part of the cluster model: *collector*,
*platform collector*, *operator collector*.

## 52) Copy-Paste Recipes By Ask

All assume `NS`, `OPNS` and `jsonlines` from §4 and §8.2.

### 52.1 Ask: "Get me sidecar logs for the last 20 minutes"

```bash
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  echo "=== ${pod} ==="
  kubectl -n "$OPNS" logs "$pod" -c opnet-sidecar --since=20m --tail=20000
done
```

### 52.2 Ask: "Get me errors from operator logs"

```bash
for pod in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator \
               -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do
  kubectl -n "$OPNS" logs "$pod" -c operator --since=30m --tail=50000 \
    | jsonlines \
    | jq -c --arg pod "$pod" \
        'select(.severity == "ERROR" or .severity == "CRITICAL") | . + {_pod: $pod}'
done
```

### 52.3 Ask: "What happened to job X"

```bash
JOB_ID="<job-id>"
for d in flow-server executor-control opnet-server; do
  kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=60m --tail=50000 \
    | jsonlines \
    | jq -r --arg job "$JOB_ID" --arg svc "$d" \
        'select(.["lumesof.job_id"] == $job)
         | [.timestamp, $svc, .severity, (.event // "-"), .message] | @tsv'
done | sort
```

### 52.4 Ask: "Which operators are running right now"

```bash
kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o json \
  | jq -r '.items[]
           | [.metadata.name, .status.phase,
              (.metadata.labels["lumeflow-job-id"] // "-"),
              (.metadata.labels["lumeflow-operator-name"] // "-")] | @tsv'
```

### 52.5 Ask: "Is the log path healthy?"

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=1
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=50 \
  | jq -R -c 'fromjson? | select(type == "object")' | head -n 3
kubectl -n "$OPNS" get pods -l app=lumeflow-operator
```

On GKE add the cluster logging-components check from §5.3.

### 52.6 Ask: "Bundle everything for escalation"

Use §45.

## 53) Final Operational Guidance

When in doubt, follow this order:

1. do the operator Pods exist
2. control-plane health
3. control-plane records for the job
4. operator and sidecar records
5. sink state
6. build/publish wiring
7. Cloud Logging, if the evidence has already expired

This sequence prevents thrashing.
It narrows scope quickly.
It produces evidence suitable for both immediate fixes and escalation.

Above all: **the operator half of the evidence has a deadline and the control-plane half does not.**
Order your reads accordingly, and when you are about to reproduce something, set `enable_debug` first
(§5.5) so the deadline does not apply.

## 54) Source References

Related docs:

1. `docs/guides/LOCAL_DAG_DEBUGGING_CHEATSHEET.md` -- single-machine DAG debugging
2. `docs/actgraph/ARCHITECTURE.md`
3. `docs/actgraph/API_REFERENCE.md`
4. `docs/actgraph/WRITING_AN_ACTGRAPH_APPLICATION.md`
5. `lumecode/actgraph/runtime/v1/executor/KUBERNETES_OPERATOR_EXECUTION_DESIGN.md` -- the Pod topology,
   the namespace split, and the observability section this document reads from
6. `lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh` -- the executable version of the
   record-shape claims in §6

## 55) Appendix A: One-Liner Packs

### 55.1 Control-Plane Error One-Liner

```bash
for d in flow-server executor-control opnet-server config-query-server; do kubectl -n "$NS" logs "deploy/${d}" -c "${d}" --since=30m --tail=50000 | jsonlines | jq -c --arg s "$d" 'select(.severity=="ERROR" or .severity=="CRITICAL") | .+{_svc:$s}'; done
```

### 55.2 Operator Error One-Liner

```bash
for p in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do kubectl -n "$OPNS" logs "$p" -c operator --since=30m --tail=50000 | jsonlines | jq -c --arg p "$p" 'select(.severity=="ERROR" or .severity=="CRITICAL") | .+{_pod:$p}'; done
```

### 55.3 Sidecar Error One-Liner

```bash
for p in $(kubectl -n "$OPNS" get pods -l app=lumeflow-operator -o 'jsonpath={range .items[*]}{.metadata.name}{"\n"}{end}'); do kubectl -n "$OPNS" logs "$p" -c opnet-sidecar --since=30m --tail=50000 | jsonlines | jq -r 'select(.severity=="ERROR" or .severity=="CRITICAL") | [.timestamp,.severity,((.file//"")+":"+((.line//0)|tostring)),.message] | @tsv'; done
```

### 55.4 Event Frequency One-Liner

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --since=30m --tail=50000 | jsonlines | jq -r '.event // empty' | sort | uniq -c | sort -nr | head -n 40
```

### 55.5 Log-Path One-Liner

```bash
kubectl -n "$NS" logs deploy/flow-server -c flow-server --tail=50 | jq -R -c 'fromjson? | select(type=="object")' | head -n 3 && kubectl -n "$OPNS" get pods -l app=lumeflow-operator
```

## 56) Appendix B: Structured Notes Template

```markdown
# Debug Session

## Context
- Time window:
- Control namespace / operator namespace:
- Job id / app id / DAG name:
- Operator Pods still present at read time: yes / no
- Symptom:

## Commands Run
- command 1
- command 2
- command 3

## Observations
1.
2.
3.

## Statistics
- control-plane event summary:
- operator attribute summary:
- sink state summary:

## Hypotheses
1.
2.

## Next Step
1.
```

## 57) Appendix C: What Good Evidence Looks Like

Good evidence has:

1. the exact command used
2. a bounded time window
3. concrete record counts or field values, quoted as JSON rather than paraphrased
4. correlation across at least two sources
5. an explicit statement of which surfaces were readable
6. explicit uncertainty where needed

Examples:

1. "flow-server recorded 112 `lumeflow.flow.inject_message.completed` for `lumesof.job_id=...`; the
   indexer operator's `chunks_emitted` attribute summed to 3,571; its `unique_docs_seen` stayed at 112."
2. "Both operator Pods were still Running when read. The sidecar's last record is
   `sidecar_runtime.cc:1653 WARNING ...`; nothing after it."

## 58) Appendix D: Common Mistakes

1. reading a collector Deployment that no longer exists
2. looking for operator Pods in the control namespace
3. filtering an operator's stream for `lumesof.operator_name`, `lumesof.app_id` or `lumesof.job_id`
4. using `.lumesof.job_id` instead of `.["lumesof.job_id"]` in `jq` -- this returns `null` silently
5. using `.metadata.labels.lumeflow-job-id` in `jq` -- this fails to compile, because the hyphen is
   subtraction (§20.7)
6. piping `kubectl logs --prefix` into `jq` and getting a silent empty result
7. running plain `jq` on a stream with a non-JSON line in it, and getting an abort
8. deleting a Pod to get fresh logs, destroying the only copy
9. reading logs without a `--since` window
10. concluding "no logs" when the correct finding is "the Pod was gone"
11. forgetting to rebuild/publish after adding logs

## 59) Appendix E: Minimum Agent Capabilities

A coding agent assisting with ActGraph cluster debugging should be able to:

1. derive the operator namespace from the control namespace
2. enumerate operator Pods and read both of their containers
3. distinguish the Python and C++ record shapes and query each correctly
4. use `jq -R 'fromjson?'` rather than plain `jq` on a real stream
5. tell "the Pod is gone" apart from "the Pod is silent", and report the difference
6. build a job timeline from control-plane records
7. construct a Cloud Logging query for a Pod that no longer exists, and say when it cannot
8. package an incident bundle
9. propose the next command based on observed anomalies

## 60) Closing

Debugging ActGraph on a cluster is fastest when you keep two questions separate:

1. **which Pod** holds the record -- control-plane Pod, operator container, or sidecar container
2. **is that record still readable** -- live Pod, previous container instance, or Cloud Logging

Use the recipes in this document.
Use bounded time windows.
Read the operator half first, because it expires.
Use `jq` against the real field names rather than regexes against prose.
Say which surfaces you could read and which you could not.

With those habits, most cluster issues become diagnosable in minutes rather than hours.
