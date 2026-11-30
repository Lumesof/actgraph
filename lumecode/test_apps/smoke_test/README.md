# Smoke Test App

`lumecode/test_apps/smoke_test` owns the canonical even-odd smoke-test workflow for
Lumeflow clusters.

The main launcher is:

```bash
kubectl -n actgraph port-forward svc/cluster-api 8080:80 &
./lumecode/test_apps/smoke_test/even_odd/launch_test.sh --cluster-api-url=http://127.0.0.1:8080 --build
```

The smoke apps, the demo and the reliability test reach a cluster only through
its cluster API (`cluster_api_access.py`): one `--cluster-api-url`, the ActGraph
SDK, and nothing that dials Flow Server, Config Query or a substrate. For a
local or self-hosted cluster that URL is a port-forward to the gateway's
`cluster-api` Service, as above.

That wrapper:

1. publishes the smoke operator images when `--build` is set
2. resolves canonical image digests
3. runs `//lumecode/test_apps/smoke_test/even_odd:launch_test_bin`

The Python binary itself stays intentionally small. It submits the even-odd DAG
and starts it (the SDK's `async_submitJob(startJob=True)`), waits for `STARTED`,
runs the request assertions, prints smoke stats, and cleans the job up by
cancelling it. `--enable-debug` starts the job with debug on: a failed job's
resources are held for an hour.

A submit that does not complete -- the gateway's retryable `DEADLINE_EXCEEDED`
when the caller's deadline ran out first, a dropped connection, a timeout, a
proxy's 502/504, or no connection at all -- is sent again until the start
timeout (`async_submitAndAwaitStarted`). Under a minted capability token the
resend returns the same job. Under a `fake` cluster's fixed token the resend is
a new submission, refused because the first job holds the app id, and the first
job is adopted by its app id. Adoption happens only when an earlier attempt may
have reached the gateway (an outcome-unknown send or a gateway error, not a
failure to connect) and the found job was created no earlier than the call's
first attempt less 5 s; otherwise the run fails with a refusal naming the job
that holds the app id ("cancel that job, or pass --unique-app-id"). A submit
that was answered is never sent again, even when starting its job failed. The
job, and an adopted one, is started (`async_startJobWhenReady`) within what is
left of the start timeout; one still not started when it runs out (`CREATED`,
for a start that never went through) fails the run, saying the job was not
started. Cancel it and run again. A job whose start the SDK already ran out of
time on is reported at once, with no further start. A start the gateway refuses
outright names no job; the error says a job may now hold the app id in
`CREATED` (`lumectl jobs list` shows it; cancel or start it).

The start timeout is checked between attempts and bounds the SDK's start step;
it does not bound a single request. A request that is never answered (a
port-forward that accepts the connection and goes silent) waits until the
client's per-request deadline, and the launchers set none, as they sent Flow
Server none before the cluster API.

Scatter/gather API usage examples live in
[`examples/actgraph/scatter_gather/`](../../../examples/actgraph/scatter_gather/).
