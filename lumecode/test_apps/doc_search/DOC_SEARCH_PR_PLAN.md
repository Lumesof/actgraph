# doc_search — PR plan

Implements `lumecode/test_apps/doc_search/APP_DESIGN.md`, designed in #8835 and approved 2026-11-25; revised the same day
when the user withdrew the LangGraph integration ("Use direct ActGraph. Do not rely on LangGraph integration. That
integration is not production ready."): `chat` is a plain ActGraph operator. Uses the cross-operator calls designed in
#8782 and planned in #8800 (`lumecode/actgraph/runtime/v1/ACTGRAPH_CALLS_PR_PLAN.md`), and
`lumesof.actgraph.googleCredentials` from the workload-connections plan (#8839, its PR 11).

## Two phases

| Phase | Units | Base |
| --- | --- | --- |
| 1. Independent of calls | 1, 2 | this plan, on #8835 (on `main`) |
| 2. On calls | 3–10 | the calls stack's top once its sidecar unit (P1) and `async_call` unit (Y1, #8828) exist; phase 1 is moved onto it then |

Phase 2 does not start before the calls stack has P1 and Y1 on a branch, and does not merge before that stack has
merged. Its shape test (PR 3) is the first consumer of calls end to end; a failure in its tests 1, 4 or 6 is ActGraph
work, reported to the calls stack's owner through the user, before any later unit.

## Plan-level decisions (architect, from the approved design)
1. **No LangGraph.** Nothing in this plan imports or extends `lumecode/lumesof/langgraph`; no new public SDK names.
   The tool-calling helper (declared CALL ports → Gemini function declarations; function calls → `async_startCall`)
   is app code under `lumecode/test_apps/doc_search/`.
2. **Progress DB migrations.** The schema has no Lumesof instance (the customer's Cloud SQL). The front end's deploy
   step applies the generated migrations with the user's own credential before `jobs submit`; operators never run DDL.
3. **Test 6 (a `chat` activation fails mid-turn)** uses raise-on-first-attempt after the calls are issued (the
   `chunk_worker_operator.py` `FAIL_ACTIVATION_SUFFIX` pattern); the standalone driver does not restart containers.

## Units

### PR 1: [doc_search Schema] Add the doc_search progress database schema
Built as #8841.

### PR 2: [lumectl] Add jobs submit --init-args-override
Built as #8844.

### PR 3: [doc_search] Add the app's graph with placeholder operators and its shape tests
- `lumecode/test_apps/doc_search/`: protos (the chat request carries the bounded transcript), the eight operators as
  placeholders (durations from `init_args`; `chat` follows a scripted tool plan instead of a model), the synthetic site
  (page n links to 2n and 2n+1), in-memory state, `instance_policy` replicas, registration in
  `cluster_api/BUILD.bazel:657` and `customer_paths_cluster_api_only_test.py`.
- Tests: the design's six shape tests on the standalone driver (decision 3 for test 6).

### PR 4: [doc_search] Back index_tool, status_tool and frontier with the progress database
- Cloud SQL Python Connector with IAM DB auth on the injected connection credential; generated ORM; `request_key` =
  service delivery id; crawl scope (host and path prefix, robots.txt, 4 per host, depth 2 / 500 pages, lower only).
  Amends `APP_DESIGN.md` §4 to the built schema (upper-case states; `tab_indexes` state, scope and
  `discovered_count`; `request_key`; `writer_key`).
- Tests: against the PR 1 in-memory PostgreSQL; the shape tests stay green.

### PR 5: [doc_search] Fetch and extract real pages
- `fetch` (httpx, redirects, size cap, timeout, raw page to GCS, outcome to `frontier`); `extract` (`selectolax`,
  heading-aware chunks, tables and code unsplit, links to `frontier`, non-HTML skipped). Own locks.
- Tests: a local HTTP fixture site; extraction golden cases.

### PR 6: [doc_search] Embed chunks and publish index versions
- `embed`: `google-genai` (Vertex, async, injected credential) batches, shards written and sealed with `writer_key`,
  DB update then `indexes/<index_id>/published.json` with a generation precondition.
- Tests: a fake embedding client; publish ordering and the precondition conflict.

### PR 7: [doc_search] Search the published index
- `search_tool`: manifest + shards from GCS, `numpy` exact cosine top-k, per-version shard cache, chunk text in the
  response (bounded).
- Tests: ranking on fixed vectors; cache invalidation on a new version.

### PR 8: [doc_search] Answer with a Gemini agent over the tool operators
- `chat`: the decision-1 helper; `google-genai` function calling with the Vertex connection's credential; each model
  turn runs as a Promise task (`async_makePromise`) so a redelivery replays it; calls issued in model order with
  `async_startCall`, awaited together; step cap 8 (at the cap it replies with what it has); `APPLICATION` → error function response;
  `DEADLOCK`/`CANCELLED`/`DROPPED` fail the request; clarifying questions as ordinary replies; citations; stateless,
  2–4 replicas.
- Tests: a fake model client scripting tool calls end to end on the standalone driver; the step cap; an `APPLICATION`
  error reaching the model; replay after a raised activation with no second model request for a recorded turn and no
  second call to a finished tool.

### PR 9: [doc_search] Add the terminal chat front end
- `textual` app: `clusters list` and `jobs list` via lumectl `--output json`, deploy if absent (decision 2's
  migrations, then `jobs submit --allow-loop` with overrides), then SDK `SyncJobClient.async_call` per message (120 s)
  carrying the session's last 20 turns. Imports only `lumesof.actgraph`.
- Tests: textual pilot tests against a fake job client; the lumectl JSON parsing; transcript bounding.

### PR 10: [ActGraph Docs] Add the doc_search walkthrough
- `docs/actgraph/API_REFERENCE.md` walkthrough section and the cheatsheet entries for
  `lumecode/test_apps/doc_search`.

### PR 11: [doc_search Plan] Delete the PR plan
- This file removed; confirms #8835 landed.

## Outside this plan
Deliberately open in the design: Document AI for PDFs, autoscaling fetchers, a sidecar DB.
