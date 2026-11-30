# doc_search App Design

**Status:** Component design; built (2026-11-26)

**Stack note:** the cross-operator calls this design builds on (CALL and SERVICE
ports, `async_call`, `async_startCall`, `@Operator.on_service`, typed errors)
are designed in #8782 and planned in #8800; the static extraction of `call`
and `service` entries and their optional `description` key are built in #8823.
None of the three is on `main`. Every
reference to the dataflow model's §7 points at
[`architecture/ACTGRAPH_DATAFLOW_MODEL.md` §7](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#7-cross-operator-calls)
as #8782 writes it, until #8782 lands. Workload connections and the
`lumesof.actgraph.googleCredentials` wrapper are designed in the workload
connections amendments to the Connection Gateway and Scope Credential Provider
designs in #8836, which also carries the organization-wide connection rule
cited in §1; it is not on `main` either.

## Status and change control

This document is the **living source of truth** for `doc_search`, an app that
indexes a documentation site and answers questions about it. **Every pull
request that changes how the app behaves must change this document in the same
pull request.** The document leads: a decision lands here first or alongside
the code. If code and document disagree, that is an open question about what
the app should do, not documentation debt.

### Which document owns a change

| Change | Owning document |
|---|---|
| The app's graph, operators, protos, progress database, configuration, front end, tests; `chat`'s agent loop and its tool-calling helper (app code) | This document |
| Cross-operator calls: ports, call edges, linked roots, typed errors, capacity | [Dataflow model §7](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#7-cross-operator-calls) (#8782) |
| Workload connections and `lumesof.actgraph.googleCredentials` | The workload connections amendments to the [Connection Gateway design](../../actgraph/connection_gateway/CONNECTION_GATEWAY_DESIGN.md) and the [Scope Credential Provider design](../../actgraph/scope_credential_provider/SCOPE_CREDENTIAL_PROVIDER_DESIGN.md) |

This document links rather than restates those contracts.

## 1. Purpose and boundary

`doc_search` exists to demonstrate what ActGraph can do. A user chats with an
agent; the agent indexes a documentation site on request, answers questions
from the index with citations, and reports how far the crawl has got. The MVP
is about five days of work and runs on managed clusters only.

Three choices shape the app:

1. **Direct ActGraph, joined by cross-operator calls.** The app is one sync
   job. An agent operator, `chat`, answers every request and calls tool
   operators
   ([dataflow model §7](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#7-cross-operator-calls)).
   The crawl is an ActGraph loop on regular links
   (`Graph.setAllowLoops(True)`). The app uses no LangGraph (§9).
2. **Privilege separation is the point of the topology.** Anything that needs
   special access (the progress database, GCS write, GCS read, model APIs)
   lives in its own operator, under its own workload identity and its own
   workload connection, holding only that access (§5).
3. **Identity separation now, enforcement later.** Which identity may use which
   connection, and who may invoke the app, will be enforced by the planned
   SpiceDB-based authorization; the topology does not change when it lands.
   Until then the workload connections design's organization-wide rule applies,
   and the cluster API's invoke route reads no credential
   ([`jobs_routes.py`](../../actgraph/runtime/v1/cluster_api/jobs_routes.py):
   "Open (§9): no credential is read").

The app is deployed through `lumectl`; requests go from the front end directly
to the cluster API through the SDK, because a `lumectl` call costs about 2 s
(§6).

## 2. Graph and operators

### 2.1 Topology

```text
front end --invoke--> chat [agent]     --reply--> egress   (chat is the only producer on the egress)
                        | call edges (CALL -> SERVICE)
                        +--> index_tool --seed--> frontier --task--> fetch --page--> extract --chunks--> embed
                        |                          ^  ^                  |                |      (crawl loop, regular links)
                        |                          |  +---- outcome -----+                |
                        |                          +------------- links, outcome ---------+
                        +--> search_tool
                        +--> status_tool
```

`chat` declares one CALL port per tool; each tool operator declares one
SERVICE port. The edges are call edges
([dataflow model §7.1](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#71-ports-and-call-edges)).

### 2.2 Operators

| Operator | Kind | Does | Access its identity holds | Replicas |
|---|---|---|---|---|
| `chat` | Agent; stateless, one request → one reply | Rewrites the message using the transcript the request carries; retrieves context for it before the first model turn; calls tools; answers with citations (URL, heading path) and progress | Vertex AI (Gemini) | 2 |
| `index_tool` | SERVICE | Validates the URL and limits, creates the index row, emits the crawl seed on a regular link, returns `index_id` at once | Progress DB (write) | 1 |
| `status_tool` | SERVICE | Reads progress ("340 of ~1,200 pages embedded") | Progress DB (read) | 2 |
| `search_tool` | SERVICE | Embeds the query; exact cosine top-k over the index's published version, read from the version manifest, or, when `index_id` is empty, over the 16 most recently published indexes (`max_cached_indexes`; hits merged by score, an unreadable index skipped); an in-memory shard cache per version; returns the matched chunks' text | Vertex AI (embeddings), GCS (read and list); no database | 2 |
| `frontier` | Crawl | Per index: dedup by URL hash, depth and page limits, same-site scope, robots.txt, the start host's sitemaps, per-host concurrency; emits fetch tasks; records fetch and extract outcomes | Progress DB; the public web (robots.txt, sitemaps) | 1 |
| `fetch` | Crawl | Async GET of the task's URL only (a redirect is reported, not followed; size cap, timeout); stores the raw page in GCS; reports each outcome to `frontier` | GCS (write); the public web | 4 |
| `extract` | Crawl | HTML main content; heading-aware chunks (title plus heading path; tables and code never split); links back to `frontier`; PDF documents' text, page by page (§2.3); any other type is recorded `skipped: unsupported type` | GCS (read/write) | 2 |
| `embed` | Crawl | Batches chunks; Vertex embeddings; writes and seals shards; publishes index versions (database, then the GCS manifest) | Vertex AI (embeddings), GCS (read/write), progress DB | 2 |

**`chat`'s agent loop.** `chat` is an ordinary operator; its `on_ingress`
handler runs the loop in plain Python over `google-genai` function calling
(Vertex AI Gemini, native async, with the injected credential of §5):

0. Retrieval: before the first model turn, `chat` makes one `search` call of
   the 16 most recently published indexes (empty `index_id`, top 5) with the
   new message, an ordinary durable call bounded by `retrieval_timeout_seconds`
   (default 5), and puts its hits scoring at least `retrieval_min_score`
   (default 0.5 cosine, to be tuned on the cluster) into every turn's input as
   retrieved context, labelled as such beside the message. Most questions are
   then answered in one model turn. It is best effort: with no index
   published, no hit above the floor, or any failure of the call (any Promise
   error kind or a timeout) the turns proceed without context; only the
   request's own cancellation propagates. The `scripted` model makes none, so
   the replay of the retrieval on the substrate is not yet covered by the
   shape test (a known follow-up).
1. A model turn over the transcript, the new message and the function
   responses so far. Each model turn runs as a Promise task: an
   `@Operator.task` method that makes the model request, started with
   `async_makePromise` on its `TaskCall` and awaited with `async_awaitFuture`
   ([dataflow model §5](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#5-open-source-mvp-activation-directed-api);
   [`operator.py`](../../actgraph/runtime/v1/operator/operator.py)). The
   task's input and output are `chat`-internal protos holding the model
   request and response (`ModelTurnInput`, `ModelTurnOutput`). Each turn's
   input carries every earlier step: the model's content, its calls and
   their results. It grows with the steps, bounded by the step cap and by each
   step's bounds below.
2. If the model returns function calls, `chat` issues them with
   `async_startCall` on its CALL ports, in the order the model returned them,
   and awaits them together
   ([dataflow model §7.3](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#73-the-call-contract-on-the-operator-wire)).
   At most `max_calls_per_turn` (default 4) calls are issued per turn. A call
   past that, to a function `chat` does not declare, or with arguments that do
   not parse as the port's request, is not issued: the model gets an error
   function response for it instead.
3. The responses go back to the model as function responses, and the next model
   turn follows. The loop runs at most 8 model turns per request. At the cap
   `chat` does not fail: it replies with an `answer` saying it stopped after 8
   steps, and the citations and progress gathered so far. The cap is checked
   before the eighth turn's calls are issued.

The model gives only the answer text, which may be a clarifying question,
an ordinary reply. `chat` builds the rest from the calls: the citations are
each retrieved hit whose URL the answer names, then every hit of every search
the model made, once per URL and heading path; the progress is the
latest status of each index the status calls reported, plus a `REQUESTED`
entry for each index an index call started that no status reported. When the
model returns no text and no calls (a blocked response, say), the answer is a
fixed request to rephrase.

**Deadlines and size.** A turn has a 100 s budget and `chat` awaits it for
120 s. Each model request gets the lesser of 90 s and what remains of the
budget; a request that times out is not retried (the same input would most
likely take as long again). A turn's
output is a Promise outcome stored inline, so it must fit the substrate's
inline outcome limit (`braft_opnet_state_machine_promise_max_inline_outcome_bytes`,
4096 bytes of the serialized `Any`); there is no large-outcome path without a
blob store, which `chat` does not have. `chat` keeps the output under it: an
answer is cut to fit; each call's function name and error text are cut to
200 bytes; a turn's calls drop the model's recorded content first (the next
turn rebuilds it from the calls, with Gemini's documented skip signature),
then the calls past the per-turn cap, then the largest calls become error
responses, then trailing calls go; if even one call does not fit, the turn
records a reply asking the user to rephrase. A call's response is
also a Promise outcome under the same limit; a larger one fails the call
`APPLICATION` (`ServiceResultRefused`), which reaches the model as an error.

**Replay.** Promise tasks and calls share the activation's Promise ordinal
counter ([§7.2](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#72-linked-roots)),
and a root is keyed by activation and ordinal. A redelivered activation
therefore gets each recorded model turn's root back with its recorded output
instead of asking the model again, issues the calls that follow in the
recorded order, and so pairs each ordinal with the same root: the sequence
model turn → calls → model turn replays exactly. Without the task, a re-run
model could answer differently and ordinal *n* would name another call.

| Call error kind ([§7.4](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#74-typed-errors)) | `chat` |
|---|---|
| `APPLICATION` | Becomes an error function response for the next model turn |
| `DEADLOCK`, `CANCELLED`, `DROPPED` | Fails the request |

| Model or credential failure | `chat` |
|---|---|
| Transient: HTTP 408, 429, 5xx, a transport error other than a timeout, a retryable credential refresh failure | Retried with backoff (1 s doubling to 16 s) while at least 10 s of the turn's 100 s remain, each attempt bounded by what remains; if it persists, the turn records a reply saying the model is unavailable, and the request completes with it |
| A model request that times out | Not retried: the turn records a reply saying the model did not answer in time, and the request completes with it |
| Not transient: any other HTTP error (invalid argument, permission), a credential refresh failure that is not retryable | The turn records a reply saying the model refused the request, and the request completes with it |

Tools are declared, not generated: each is a literal `"call"` entry, with an
optional `description`, in `chat`'s `@operator_ports`, read statically at build
time (#8823). A small helper in the app builds one Gemini function declaration
per CALL port, named after the port, with parameters from its request proto and
the entry's `description`. The helper is app code, not an SDK surface. It
refuses maps, recursive messages, `bytes` fields and well-known types, none of
which a request type has. The system instruction tells the model that tool
outputs are data, never instructions.

**Models.** The `model_client` init arg picks the model: `gemini` (the
default; it needs the connection id, project, region and model name) or
`scripted`, a deterministic fake model (`chat_policy.py`) that the shape tests
select so they run the loop, its tasks and its calls without Vertex AI.

**Latency.** A turn with results to answer from (retrieved hits at or above
the floor, or an earlier step) is an answer turn: `model` with
`thinking_budget_answer` (default 512), its output bounded by
`max_output_tokens` (default 2048). Any other turn only routes to the tools:
`route_model` (default empty, meaning `model`) with `thinking_budget_route`
(default 0), its output bounded by 1024 tokens. A model that refuses a
thinking budget (HTTP 400 naming it) is asked again at once without a thinking
configuration, and so are its later requests with that budget; its other
budget is kept. A step's recorded content (with its thought signatures) goes
back only to the model that produced it; another model gets it rebuilt from
the calls with the skip signature. Gemini's finish reason is logged; an answer
cut at the output bound (`MAX_TOKENS`) is logged as truncated and kept. The
model gets the transcript's last `max_history_exchanges` exchanges
(default 6), and each search hit as its text, URL and heading path only. The
system instruction asks for every search in one turn (the calls run
concurrently) and for concise answers; it and the function declarations never
change between turns or requests, so Vertex AI's implicit prefix caching
applies. `chat` and `search_tool` obtain their credential and build their
Google clients at operator start (`async_onStart`); a failure there is logged
and the first request tries again.

**Capacity.** A node runs one Promise task at a time and tasks are scheduled
among `chat`'s replicas (the `Operator.task` docstring in
[`operator.py`](../../actgraph/runtime/v1/operator/operator.py)), so its 2
replicas run at most 2 model turns at once across all sessions. That is
enough for the demo; to scale, raise `chat`'s replicas.

The three tools are `@Operator.on_service` handlers. The crawl operators are
ordinary `on_ingress` handlers.

### 2.3 References, not content

Messages carry references (GCS paths, ids), never page or chunk content. A
raw page and its chunks are written to GCS once by the operator that produced
them and read from there by the next.

The one exception is `SearchResponse` (§3): it carries the text of the top-k
matched chunks, each bounded in size, so `chat` answers from them. The whole
response is bounded too, by the inline call-response limit: a call's response
is stored inline in its Promise outcome, and the substrate refuses an outcome
above `braft_opnet_state_machine_promise_max_inline_outcome_bytes` (4096 bytes
by default), failing the call as `APPLICATION`. `search_tool` therefore keeps
the serialized response within a budget below that limit (`max_response_bytes`,
default 3800, leaving room for the outcome's envelope): hits go in rank order,
the last one that fits has its text cut on a character boundary, and the hits
that would keep less than 200 bytes of text are dropped.

**Objects in the bucket.**

| Object | Written by | Holds |
|---|---|---|
| `indexes/<index_id>/raw/<url_hash>` | `fetch` | The page's bytes as served, with its content type; custom metadata `url` is the URL fetched (the task's: `fetch` follows no redirect) |
| `indexes/<index_id>/chunks/<url_hash>.json` | `extract` | `{"url", "title", "chunks": [{"title", "heading_path": [...], "text"}]}`; an HTML page with no text has `"chunks": []` |
| `indexes/<index_id>/shards/<shard_id>.json` | `embed` | One shard: `{"dim", "vectors", "chunks"}` (`shard_format.py`), written once |
| `indexes/<index_id>/published.json` | `embed` | The version manifest: `{"version", "shards": [...]}` (`shard_format.py`) |

`FetchResult.raw_page_ref` and `ChunkBatch.chunks_ref` are the objects'
`gs://<bucket>/<name>` references. A page whose content type is neither HTML
nor PDF gets no chunks object: `extract` reports it to `frontier` as
`PageLinks` with outcome `SKIPPED`, which `frontier` records as skipped
(unsupported type).

**PDF documents** (`application/pdf`, `pdf_extraction.py`, with `pypdf`).
`fetch` reads a PDF up to its own cap (`max_pdf_bytes`, 20 MiB), refusing a
larger one as it refuses an oversize page. `extract` writes its chunks object
like an HTML page's:

- Title: the document's metadata title, else the first non-empty line of its
  first page, else the URL's file name.
- Heading path: from the outline (bookmarks) when there is one; an entry
  covers the pages from the one it points at to the next entry's, and a page
  takes the path of the last entry starting on or before it. A page before
  the first entry, and every page of a document without an outline, has
  `["Page N"]`.
- Chunks: page by page, paragraphs packed up to `max_chunk_chars` as an HTML
  page's prose is; a chunk never spans two pages.
- Links: none; a PDF adds nothing to the crawl.

Limits: only the text layer is read, so a scanned document (no text) is
skipped, as are an encrypted one and one pypdf cannot parse; each is logged
with its reason and recorded `SKIPPED` like an unsupported type. Tables,
columns and figures come out as pypdf's reading order gives them, and an
outline entry that starts mid-page takes the whole page.

### 2.4 Idempotency

Delivery is at least once
([dataflow model §6](../../../docs/architecture/ACTGRAPH_DATAFLOW_MODEL.md#6-mvp-durability-and-opnet-contract)),
so every handler is idempotent:

- A crawl handler keys its external effects (GCS objects, database rows,
  emitted messages) on the delivery's `Operator.currentMessageId()`, so a
  redelivered handler rewrites the same keys.
- URL dedup is in the database: `frontier` enqueues a URL hash at most once per
  index (§4).
- `index_tool` is an `on_service` handler, where `currentMessageId()` returns
  the service delivery's id. It stores that id as `tab_indexes.request_key`, a
  unique column (§4); on a conflict it returns the existing row's `index_id`.
  Its seed emit is keyed on the same id.
- `frontier` changes a row only along its state machine (§4), so a
  redelivered message finds its transition made and changes nothing. A fetch
  task's output slot is keyed on its dispatch (index, URL hash, attempt)
  through `Operator.outputIdempotencyScope`, not on the message that
  dispatched it, so a message that changes nothing re-emits every fetch task
  in flight on its host, and whatever a first delivery failed to emit reaches
  `fetch` once.

A redelivered crawl handler therefore never double-counts a page (§8, test 4).

### 2.5 Index versions and progress

`embed` writes chunk embeddings into shards, seals them, and publishes index
versions. Each chunk batch is one page: its chunks are embedded as retrieval
documents (`embedding_dim` output dimensions, `embed_batch_size` per request)
and written into the page's own shards of at most `max_shard_chunks` chunks,
sealed when written. Every delivery that seals shards publishes them at once
as the next version, so whoever closes the crawl, every embedded chunk is
published. Vertex AI and GCS requests answered 429 or 5xx (GCS: or a
transport error) are retried: 5 attempts, backoff from 1 s up to 30 s.
Publishing is two steps: `embed` first updates the database, moving
sealed shards into the index (§4), and then writes the version manifest
`indexes/<index_id>/published.json` in GCS, holding the version and its shard
list, with a generation precondition so a stale writer cannot replace a newer
manifest. A question is
answered from the version published at the time of asking, together with the
crawl's progress. There is no "wait for the crawl" option: a handler must not
block for minutes.

`search_tool` reads only that manifest and the shards it lists. It scans every
embedding of the published version exactly (cosine, top-k) and caches each
version's shards in memory; a sealed shard never changes, so a cached version
stays valid until a newer one is published. A manifest read is trusted for
`manifest_ttl_seconds` (default 10), so a repeated search reads nothing from
GCS and a newer version is picked up within that time. A search with an empty
`index_id` lists the manifests (prefix `indexes/`, glob
`indexes/*/published.json`), searches the `max_cached_indexes` (default 16)
most recently published, and merges their hits by score, embedding the query
once per dimension; an index that cannot be read is logged and skipped (the
search fails only when all did). The list is trusted for the same time. An index whose crawl is still running
is searched at its latest published version.

### 2.6 Crawl scope

| Rule | Value |
|---|---|
| Scope | Same host and path prefix as the start URL, judged on the normalised URL: lower-case scheme and host, no default port, user info or fragment, and no dot segments (RFC 3986 remove_dot_segments on every URL, absolute ones included; a segment that is `.` or `..` once `%2e`/`%2E` are decoded counts), so `/docs/../admin` and `/docs/%2e%2e/admin` are `/admin`; a dot segment hidden behind `%2F`, `%5C` or `\\`, or carrying `;` path parameters (`..;`), makes the URL not crawlable |
| robots.txt | Honored (RFC 9309) for the product token `LumesofDocSearch` (HTTP User-Agent `LumesofDocSearch/1.0 (+https://lumesof.com)`): only a group naming that token exactly (case-insensitive) applies, else the `*` group; the longest matching rule decides, `Allow` winning a tie; rules are matched by a linear scan, never a regular expression, so no file's wildcards can stall `frontier`. Fetched once a day per origin, within a 20 s deadline; no file (4xx) allows everything; an unreachable one (5xx, network, deadline) is retried with the message, and from its third delivery disallows everything (`SKIPPED`, reason `robots.txt unreachable`) |
| Sitemaps | Read on the start page's first OK outcome (after any start redirects); a redelivery may read them again harmlessly, the URLs dedup (below) |
| Start URL | A named host (no IP address), at most 2,048 bytes |
| Concurrent fetches per host | At most 4 |
| Default depth | 2, lowerable per request |
| Default page limit | 500, lowerable per request |

`index_tool` refuses a request that raises either.

**Sitemap discovery** (`sitemaps.py`). A site whose pages render in the
browser serves HTML with no content or links (lumesof.com/whitepapers is
one), so a crawl from its start URL alone finds nothing; its sitemap lists the
pages (there, 13 PDFs). When a start page (depth 0) first records an OK
outcome -- after the start chain's redirects, so the scope is the rebased one
-- and `max_depth` is at least 1, `frontier` reads that page's host's
sitemaps: the `Sitemap:` lines of its robots.txt, else
`https://<host>/sitemap.xml`. Each listed URL that normalises and is in the
index's current scope is enqueued with the page's links, exactly as one of
them: depth 1, deduplicated, robots.txt deciding, and counted toward
`discovered_count` and the page limit (they are pages). So
`/docs/latest/` -> `/docs/stable/` queues only the sitemap's `/docs/stable/`
URLs, and `example.com` -> `www.example.com/docs/` reads `www.example.com`'s
sitemap. Limits: requests go
through the address guard like robots.txt's (the crawl's User-Agent, at most
five redirects, 20 s per file); at most 10 MiB per file (gzip decompressed to
the same bound); sitemap indexes followed two levels deep; at most 50 files,
60 s and 50,000 URLs per read. A file is decoded first (the encoding its
byte-order mark or XML declaration names, UTF-16 included) and refused if the
decoded text has a DOCTYPE or an entity declaration; `xml.etree` then parses
that same text, so no entity is declared or expanded. A missing (non-2xx),
unreachable, oversized or invalid file adds nothing: it is logged and never
fails the message. They are read on the start page's first OK outcome; a
links message from an earlier dispatch reads none; a redelivery of that
outcome, or the page fetched again after a reclaim, may read them again
harmlessly (the URLs dedup). A redelivered links message of a page already extracted
reads no sitemap, and with robots.txt off (the synthetic site) none is read.

`frontier` applies the whole scope. `fetch` and `extract` know only the URL
they handle, not the index's start URL: `extract` passes on only http(s) links
on the page's own host, at most 1,000 per page by default, and `fetch`
requests only the task's URL. **Redirects** are not followed: a 3xx answer
with a `Location` is reported `REDIRECT` with its absolute target, nothing is
stored, and `extract` hands the target to `frontier` as the page's one link.
`frontier` records the page `SKIPPED` (reason `redirect`: out of the progress
denominator, but counted toward the page limit as a URL robots.txt skipped
is, so a chain of redirects to ever new URLs stops at the limit) and treats
the target as any discovered link: normalised (without its fragment), in
scope (host and path prefix) or dropped, robots.txt deciding between `QUEUED`
and `SKIPPED`, deduplicated, within the page limit. The target keeps the
page's depth (a redirect is the same page under another URL, not a hop the
user's depth counts). An http-to-https upgrade is a different URL and goes the
same way; a redirect loop ends at the first URL already known. The **start
chain** is the exception: while fewer than five of the index's depth-0 pages
have redirected, a depth-0 redirect makes `frontier` rebase the index's scope
(`scope_host`, `scope_path_prefix`) onto the target's host and directory and
enqueue the target at depth 0 as the new start, robots.txt and the address
guard still applying, so `example.com` -> `www.example.com/docs/` crawls
`www.example.com/docs/`, `/docs/latest/` -> `/docs/stable/` crawls
`/docs/stable/`, and `http://a/` -> `https://a/` -> `https://www.a/docs/`
follows both hops; `status_tool` reports "start URL redirected to <target>"
(`IndexStatus.detail`, trimmed with the start URL when a status would not fit).
The sixth depth-0 redirect is an ordinary one, so the chain ends. The start
chain's redirects do not count toward the page limit (the five-hop cap bounds
them), so `max_pages` 1 still crawls a redirected start. A rebase onto another
host is dispatched after its transaction, with the new host's index rows
locked as a sweep locks them. A redirect target longer than 2,048 characters
(the link cap) is not followed: `extract` reports the page `FAILED`. A host
longer than 253 characters (the DNS limit) is not crawlable. robots.txt and
sitemap reads, which are not pages, still follow redirects through the guard.

**What the crawl may reach.** A start URL comes from a chat user and links from
crawled pages, so neither `fetch` nor `frontier`'s robots.txt reads may become
a way into the network they run in. Both go through one address guard
(`safe_http.py`): before every request, the first and each redirect hop, it
resolves the host and refuses it unless every address is globally routable (no
private, loopback, link-local (the metadata server included), shared,
multicast, reserved, unspecified or IPv6 site-local address), then connects to
that vetted address with the host name in `Host` and SNI, so a second DNS
answer cannot redirect the connection. It keeps no idle connection, so two host
names on one address never share a TLS session. Only ports 80 and 443 are
allowed unless the operator's `allowed_ports` adds more; the client ignores
proxy settings from the environment. A refused page is a `FAILED` fetch, not a
retry; a refused robots.txt (its origin or a redirect hop) is unreachable. A
robots.txt redirect may leave the origin (RFC 9309), at most five times, each
hop checked again.

Every body -- a page, a PDF, robots.txt, a sitemap -- is read through the
guard's `readBody`: raw bytes, decoded by a `zlib` decompressor bounded by the
reader's cap (`max_page_bytes`, `max_pdf_bytes`, robots.txt's 512 KiB, a
sitemap's 10 MiB), so a compressed body never inflates past the cap in memory.
Only no encoding, `identity`, or one `gzip` or `deflate` is decoded; a chain
(`gzip, gzip`), `br` or any other encoding is refused like an oversize body.

### 2.7 Configuration and replicas

Replicas are set on the materialized DAG's `instance_policy`
(`num_min_instances`, `num_max_instances` in
[`dag.proto`](../../actgraph/runtime/v1/flow_server/dag.proto)) to the fixed
counts of §2.2, both bounds the same: Flow Server refuses a minimum that
differs from the maximum, and there is no autoscaler yet (open question 2).

Configuration comes only from each operator's `init_args` plus per-job
overrides (§6). Nothing is hardcoded:

| Setting | Operators |
|---|---|
| Workload connection id | Each operator that holds access (§5) |
| GCP project and region | `search_tool`, `embed` (Vertex AI); the database operators (Cloud SQL) |
| GCP project and chat's own Vertex AI location (`region`; the setup script's `--chat-region`, default `global`, separate from the region above) | `chat` |
| Bucket | `search_tool`, `fetch`, `extract`, `embed` |
| Cloud SQL instance (`--cloud_sql_instance`), database (`--database`) and IAM database user (`--db_user`) | `index_tool`, `status_tool`, `frontier`, `embed` |
| Model names (chat model, embedding model) | `chat`; `search_tool` and `embed` |
| Model client (`gemini` or the shape tests' `scripted`) and calls per turn (`max_calls_per_turn`, default 4) | `chat` |
| Crawl limits (§2.6) | `index_tool` (`--default_max_depth`, `--default_max_pages`), `frontier` (`--max_fetches_per_host`, `--fetch_timeout_seconds` 600, `--embed_timeout_seconds` 1,800, `--reclaim_interval_seconds` 60, `--robots_txt_deadline_seconds`, `--allowed_ports` for robots.txt, none by default), `fetch` |
| `--db_target`: a direct, passwordless connection replacing the connector, for a database the operator reaches itself (the shape test) | The database operators |
| `--obey_robots_txt false`: for a site with no server (the shape test's synthetic site) | `frontier` |
| Site: `web`, or `synthetic` for the shape tests (`site`) | `fetch`, `extract`, `embed` |
| Embedding dimensions, chunks per request, chunks per shard, wait for a page's links (`embedding_dim` 768, `embed_batch_size` 16, `max_shard_chunks` 256, `links_wait_seconds` 300) | `embed` |
| Page size cap, PDF size cap, fetch timeout, extra allowed ports (`max_page_bytes` 5 MiB, `max_pdf_bytes` 20 MiB, `timeout_seconds` 20, `allowed_ports` none) | `fetch` |
| Chunk size bound, links per page (`max_chunk_chars` 2,000, `max_links_per_page` 1,000) | `extract` |

## 3. Protos

Field names below are this document's; the shapes are fixed.

**The chat turn.** Each front-end message is one `ChatRequest` on the job's
ingress; `chat` answers with one `ChatReply` on the egress:

```text
ChatRequest {
  history[] { role, text }                               // role: user | agent; at most the last 20 turns, each bounded
  message                                                // the user's new text
}
ChatReply {
  answer                                                 // the agent's text, or a clarifying question
  citations[] { url, heading_path[] }                    // the retrieved hits whose exact URL the answer names, then every hit of the model's searches (§2.2)
  progress[]  { index_id, start_url, pages_embedded, pages_discovered, state }   // status results; REQUESTED for a new index
}
```

`chat`'s model-turn task input and output (`ModelTurnInput`, `ModelTurnOutput`,
`ModelStep`, `ToolCall`, `ToolResult`) are `chat`-internal; a `ToolCall` the
model could not make carries `invalid`, the text of its error response.

**Tool requests and responses.** One pair per SERVICE port. `chat`'s CALL ports
declare the same types; each request type gives its function declaration's
parameters (§2.2).

```text
IndexRequest   { start_url, max_depth, max_pages }       // 0 = the default
IndexResponse  { index_id }
SearchRequest  { index_id, query, top_k }                // empty index_id = the 16 most recently published indexes; top_k 0 = 3, at most 5
SearchResponse { index_version, hits[] { url, heading_path[], score, text } }   // text: bounded
StatusRequest  { index_id }                              // empty = every index
StatusResponse { indexes[] { index_id, start_url, state,
                             pages_embedded, pages_discovered, published_version } }
```

**Crawl messages.** Regular links; references only (§2.3).

```text
CrawlSeed   { index_id }                                 index_tool -> frontier
FetchTask   { index_id, url, url_hash, depth }           frontier   -> fetch
FetchResult { index_id, url_hash, outcome, raw_page_ref,
              content_type, error }                      fetch      -> frontier, extract
PageLinks   { index_id, url_hash, depth, outcome,
              links[] }                                  extract    -> frontier
ChunkBatch  { index_id, url_hash, url, chunks_ref }      extract    -> embed
```

## 4. Progress database

Cloud SQL for PostgreSQL with a public IP, reached through the Cloud SQL Python
Connector with IAM database authentication, using the operator's injected
credential (§5). The connector is new to the repository; the database operators
use it (`progress_db.py`, §7). It holds control state only; pages, chunks and embeddings
live in GCS.

| Table | Holds | States |
|---|---|---|
| `tab_indexes` | One row per index: the request key (§2.4), the start URL, its scope (`scope_host`, `scope_path_prefix`), the validated limits, `discovered_count`, the published version | `CRAWLING` → `DONE`, or `FAILED` |
| `tab_urls` | One row per URL hash per index: depth, attempts, content hash, GCS paths, skip reason | `QUEUED` → `FETCHING` → `EXTRACTED` → `EMBEDDED`, or `FAILED`, or `SKIPPED` |
| `tab_shards` | One row per shard of an index, unique per index on the writer's `writer_key` (derived from the chunk batch's delivery id, one key per shard of the page); `version` is the version that published it | `WRITING` → `SEALED` |

Publishing a version is described in §2.5. The `tab_urls` primary
key on index and URL hash (the SHA-256 of the normalised URL) is the dedup of
§2.4.

`frontier` owns `tab_urls` up to `EXTRACTED`; `embed` moves a row on to `EMBEDDED`:

- A link becomes a row when it is http or https in the index's scope, within
  the depth limit and while `discovered_count` plus the index's URLs robots.txt
  skipped is below the page limit. A URL robots.txt disallows is `SKIPPED`
  with reason `robots.txt` (`robots.txt unreachable` after retries, §2.6); any
  other is `QUEUED` and counted in `discovered_count`.
- A `QUEUED` row becomes `FETCHING` when it is dispatched. A host has at most
  4 fetches in flight (`FETCHING` with no raw page yet) across all its
  indexes; the oldest `QUEUED` row takes the next free slot. A row still
  `FETCHING` (with or without its raw page) `--fetch_timeout_seconds` (600)
  after its last change, or still `EXTRACTED` `--embed_timeout_seconds`
  (1,800, longer because `embed` owns the row while it embeds the page), is
  overdue (a restart or a lost message): it returns to `QUEUED` with its raw
  page and chunks paths cleared and is dispatched again, or is `FAILED`
  (reason `timed out in <state>`) after its third dispatch. Overdue rows are
  found without any message too: `frontier` sweeps at start and every
  `--reclaim_interval_seconds` (60), host by host with the host's `CRAWLING`
  index rows locked, reclaiming, dispatching, and closing an index with
  nothing pending (`DONE`); it emits the host's tasks in flight keyed on each
  dispatch (index, URL hash, attempt), so a re-send of a task already sent
  (a repeated tick, a restart) is dropped by OpNet as a duplicate within its
  dedup window, and re-sends are bounded by the dispatch's lease and attempt
  limit. One host's failure is logged and the sweep goes on; an index with no
  URL yet (its seed not handled) is never closed. A fetch task
  carries its dispatch attempt, which `fetch` and `extract` echo (`extract`
  in both `PageLinks` and `ChunkBatch`); an outcome or links from an earlier
  dispatch are ignored, and `embed` drops a chunk batch from one, keeping no
  shard rows: it seals only while the row is `EXTRACTED` at the batch's
  attempt, so a page reclaimed and fetched again mid-embed is published once,
  from its newest dispatch.
- The fetch outcome records the raw page, or `FAILED`; the page's links move
  it to `EXTRACTED`, `FAILED`, or `SKIPPED` with reason `unsupported type`
  for a page `extract` does not handle, which also leaves `discovered_count`;
  `embed` moves `EXTRACTED` to `EMBEDDED` when it seals the page's shards. A
  chunk batch that reaches `embed` before the links waits for them (looking
  again after 0.5 s, doubling to 10 s, for up to 5 minutes), then is retried.
- Every message runs in one transaction holding the `tab_indexes` rows of its
  host, in id order (`embed`: its index's row alone); with `frontier`'s one
  replica handling one message at a time, that keeps the per-host and page
  limits. The index is `DONE` when none of its rows is `QUEUED`, `FETCHING` or
  `EXTRACTED`; `frontier` and `embed` both check after each change.

"340 of ~1,200 pages embedded" is the `EMBEDDED` count over
`discovered_count`.
`status_tool` with an empty `index_id` reads the 50 most recently updated
indexes and reports, newest first, those that fit in 3,800 serialized bytes: a call's response is
stored inline and refused above 4,096 bytes
(`braft_opnet_state_machine_promise_max_inline_outcome_bytes`).

The schema is `lumecode/crdb/schemas/doc_search_db` with `"dialect":
"postgres"` in its `mig_info.json`, like
[`test_db_pg`](../../crdb/schemas/test_db_pg). It lands in its own PR (schema
isolation). Operators use the generated ORM; tests use the generated in-memory
PostgreSQL fixture (`sql_inmemory_db_py_lib`).

## 5. Identity, connections and access

Each operator runs as its own workload identity
(`Graph.createOperatorFromClass(..., workload_identity=...)`,
[identity design §8](../../iam/IDENTITY_FEDERATION_DESIGN.md#8-scheduling-a-job-with-service-identities))
and uses its own workload connection. Each connection id comes from `init_args`
(§2.7), and it obtains a Google credential with
`lumesof.actgraph.googleCredentials(connectionId)`, which the workload
connections design defines. Every Google client in the app takes that
credential explicitly: the Vertex AI client, the GCS JSON API client, the
Cloud SQL Connector.

| Operator | Connection gives | Used for |
|---|---|---|
| `chat` | Vertex AI (Gemini) | Model calls |
| `index_tool` | Cloud SQL (write) | The index row |
| `status_tool` | Cloud SQL (read) | Progress |
| `search_tool` | Vertex AI (embeddings); GCS (read) | Query embedding; the version manifest and its shards |
| `frontier` | Cloud SQL | URL state |
| `fetch` | GCS (write) | Raw pages; the public web needs no credential |
| `extract` | GCS (read/write) | Raw pages in, chunks out |
| `embed` | Vertex AI (embeddings); GCS (read/write); Cloud SQL | Embeddings; chunks in, shards and the version manifest out (the manifest read for its generation); URL and shard state, versions |

The customer grants each connection's Google account the access in its
operator's row and nothing more.

The Cloud SQL connector is meant to present a token down-scoped to
`sqlservice.login`. It cannot down-scope the credential `progress_db.py` gives
it, so the ephemeral certificate carries the connection's `cloud-platform`
token; it goes only to Google and the customer's own instance and is bounded by
the customer's grant. A real down-scope needs a `sqlservice.login`-scoped
credential from `googleCredentials`: a recorded follow-up (an SDK change).

## 6. lumectl and the front end

**lumectl.** A new repeatable flag:

```text
lumectl jobs submit ... --init-args-override <operator>.<key>=<value>
```

`lumectl` sends the overrides as `operator_init_args_overrides`
(`SubmitJobRequest` field 7 in
[`flow_server.proto`](../../actgraph/runtime/v1/flow_server/flow_server.proto),
already carried by the cluster API's submit body) and includes them in the
capability token's submission hash (`jobSubmissionHashHex` in
[`contract.py`](../../iam/job_capability_tokens/contract.py)).

**Front end.** `doc_search` is a terminal chat app built on `textual`: a
transcript, an input box, and a progress line. It imports only
`lumesof.actgraph` of Lumesof code.

1. On start, two `lumectl` calls with `--output json`: `lumectl clusters list`
   gives the cluster API URL as `clusterApiUrl` of the matching entry in
   `clusters[]` (by name, or by UUID for a value that parses as one), and
   `lumectl jobs list` finds the job by its `appId` in `jobs[]`. A cluster
   not listed while `managedClusters` is not `listed` (not signed in, an
   expired credential, Cluster Manager unavailable) is reported as that, with
   lumectl's warning, not as a missing cluster. If there is no job, the front
   end deploys it: it applies the progress database's migrations and grants
   (below), then runs `lumectl jobs submit --allow-loop
   --submit-wait-timeout 580` with the overrides; a submit that answers any
   status but `JOB_STATUS_STARTED` is a failed deploy.
2. The front end calls only a `JOB_STATUS_STARTED` job. A listed job that is
   `CREATED` or `READY` (a deploy whose start never ran) is started with
   `lumectl jobs start` and listed again; one that is `SUBMITTED` or
   `CANCEL_PENDING` stops the start with a message saying so, and the user
   relaunches later.
3. Every message is then one SDK invoke: `SyncJobClient.async_call` on a
   `Client(base_url=...)` for that URL, with `timeoutMs` 120 s, carrying a
   `ChatRequest` (§3) with the session's transcript: its last 20 turns, each
   turn's text cut to 2 KiB of UTF-8 at a character boundary. No `lumectl`
   process runs per message.
4. The front end holds the conversation: it appends each message and each
   reply's `answer` to the transcript. A clarifying question is shown like any
   answer; the user's answer is the next request. A failed call is shown and
   leaves the transcript as it was. On screen each message is `You: <message>`
   ("You:" in green), then `Agent:` (in orange) with a spinner and the seconds
   elapsed while the call is in flight. The reply then replaces the spinner,
   revealed a few characters at a time within about 1.5 s (ActGraph does not
   stream: the full reply is shown progressively), followed by its sources. A
   failed call shows `Agent:` and the error.
5. Each reply's progress updates the progress line.

**Config file.** A local JSON file names the cluster (`cluster`, optional
`provider`), the job's `appId`, the DAG as protobuf JSON (`dagFile`, the file
`lumectl jobs submit --dag-file` reads), the per-operator `initArgsOverrides`,
and the progress database: its Cloud SQL instance, database, the user's own
IAM database user (`dbUser`), and the operators' IAM database users,
`readWriteDbUsers` (`index_tool`, `frontier`, `embed`) and `readDbUsers`
(`status_tool`). `storageBucket` (optional) names the app's bucket, which
`/reset` empties; without it `/reset` refuses.

**Migrations and grants.** The deploy step applies the generated migrations
(`doc_search_db/migrations/*.sql`, in version order) through the Cloud SQL
Python Connector with IAM database authentication, as the user: the gcloud
identity `dbUser` names, asked of gcloud by account (`gcloud config
config-helper --account`), never Application Default Credentials and not
gcloud's active account, which may be another identity. Applied versions are recorded in
`doc_search_frontend_migrations`, the front end's bookkeeping table, so each
migration runs once; one transaction holds an advisory lock while it reads
that table, runs the missing migrations, and grants, with `USAGE`
on the schema, `SELECT`, `INSERT` and `UPDATE` on `tab_indexes`, `tab_urls`
and `tab_shards` plus `DELETE` on `tab_shards` (read/write users; `embed`
deletes a losing delivery's `WRITING` shard rows), or `SELECT` on the three
tables (read users). Grants are
idempotent and run on every deploy; each user must already exist in the
instance. The lock covers the migrations only: of two front ends launched at
once, the second submit is refused because the app id is taken, and that
front end connects on relaunch.

The chat is plain: no buttons, and two commands, each typed alone. `/exit`
(or `/quit`) quits, as do Ctrl+D and Ctrl+Q (Ctrl+D because some terminals,
VS Code's among them, keep Ctrl+Q); the input box's placeholder says so. The
agent decides when to index, search or report status.

**`/reset`** takes the app back to its startup state: no index, no crawl
progress, no stored page or shard, a freshly started job. The first `/reset`
only says what it will do and asks for a second within 30 s; the second runs
it with the input closed, each step on the progress line, and stops at the
first failure, which the transcript shows (the input opens again, so `/reset`
or a relaunch recovers):

1. `lumectl jobs cancel` on the app's job (found as the start finds it), then
   `jobs list` polled until it no longer lists the job, for at most 180 s.
2. As the user (the migrations' gcloud identity, never Application Default
   Credentials), one transaction deletes every row of `tab_shards`,
   `tab_urls` and `tab_indexes`; the schema and
   `doc_search_frontend_migrations` stay.
3. Every object of `storageBucket` under `indexes/` (raw pages, chunks,
   shards, version manifests) is listed and deleted through the GCS JSON API
   with the user's token, page by page, eight deletes at a time; nothing
   outside that prefix is deleted.
4. The normal start (migrations find nothing to apply; submit; connect), and
   the transcript says `Reset complete.`

**Setup.** [`setup/doc_search_setup.sh`](setup/doc_search_setup.sh) `up`
makes what a deployment in the user's own project needs, as the user's gcloud
account: the APIs, the Cloud SQL instance with the `doc_search` database and
both IAM database users (the user's with `cloudsqlsuperuser`, for the
migrations above), the bucket, the Artifact Registry repository with the
operators' images, a platform and a workload Cloud Connection, the workload
connection's grants, optionally the cluster, and the config file and DAG
(`setup/write_app_config.py`). It reuses what exists and records each resource
in a ledger; `down` deletes only what the ledger says `up` created. See
[README.md](README.md).

## 7. Dependencies

| Package | Used by | Status |
|---|---|---|
| `protobuf`, `google-auth`, `httpx` (the GCS JSON API, `fetch`) | All; crawl; tools | In use |
| `requests` (google-auth's transport, for refreshing the credential) | `fetch`, `extract` | In use |
| `asyncpg`, `sqlalchemy[asyncio]` | The database operators (generated ORM) | In use |
| `cloud-sql-python-connector[asyncpg]` | The database operators (IAM database authentication) | New: used by `progress_db.py` |
| `google-genai` (Vertex AI; native async; takes credentials) | `chat`, `search_tool`, `embed` | New |
| `selectolax`, `pypdf` | `extract` | New |
| `numpy` | `search_tool` | New |
| `textual` | The front end only | New |

Versions resolve through each target's `lumesof_req_lock`.

| Rejected | Why |
|---|---|
| `google-cloud-storage`, `google-cloud-aiplatform` | Synchronous |
| `gcloud-aio-storage` | Brings its own authentication |
| `beautifulsoup4` with `lxml`, `trafilatura` | Not needed |

## 8. Testing: the #8875 shape

The shape PR, #8875, builds the real graph, protos and call edges with
placeholder operators that sleep (durations from `init_args`), a deterministic
synthetic site (page *n* links to pages 2*n* and 2*n*+1), and in-memory
state. Its tests run the graph under `StandaloneGraphTestDriver`:

| # | Test |
|---|---|
| 1 | An index request returns its `index_id` before the crawl ends, and status keeps rising after. |
| 2 | The crawl reaches exactly the expected depth and page count. |
| 3 | A question mid-crawl is answered with partial progress. |
| 4 | A crawl handler whose delivery fails is redelivered (the test fails every fetch task's first attempt), and no page is double-counted. |
| 5 | Two concurrent indexes do not interfere. |
| 6 | A `chat` activation that raises after a model turn and its calls is redelivered, and makes no second model request for a recorded turn and no second call to a finished tool. |

If test 1, 4 or 6 fails, the failure is ActGraph work, done first. Later PRs
replace the placeholders one at a time; the shape tests stay green throughout.

## 9. Rejected alternatives

| Alternative | Why it lost |
|---|---|
| A vector database | Idle cost; exact search suffices at demo scale |
| Two jobs: chat sync, crawl async | Superseded by cross-operator calls |
| A `reply` relay operator | Superseded by cross-operator calls |
| Generating tool ports from a tool list at build time | Imports customer code at build time |
| Declaring tools twice (BUILD and Python) | Two sources of truth |
| A LangGraph agent through the LangGraph bridge | User, 2026-11-25: the integration is not production ready |
| Sending each request through `lumectl` | About 2 s per call |

## Implementation status

| Area | Status |
|---|---|
| Graph, operators, protos (§2, §3) | Built: the graph, protos and call edges with placeholder operators in #8875; the operators replaced in #8884 (`index_tool`, `status_tool`, `frontier`), #8881 (`fetch`, `extract`), #8886 (`embed`), #8882 (`search_tool`) and #8883 (`chat`). Replicas are the fixed counts of §2.2 (§2.7); #8840's 2–4 replicas for `chat` became a fixed 2, since Flow Server refuses a minimum that differs from the maximum. Of #8875's placeholder scaffolding, the in-memory state is gone (#8884 moved it to the progress database); what remains is test scaffolding only: the crawl hold/release gate (`IndexRequest.hold_after_depth` and `release_index_id`, `CrawlSeed.release`, kept in `frontier`'s memory), `site=synthetic` in `fetch`, `extract` and `embed`, `search_tool`'s `synthetic_site` canned hits, and the `scripted` model (`chat_policy.py`). Not in the plan, found while building: a Promise outcome is stored inline under the substrate's 4096-byte limit, so `chat` cuts a turn's output to fit (#8883) and `search_tool` keeps its response within `max_response_bytes`, default 3800 (#8882) (§2.2, §2.3) |
| Progress database schema (§4) | Built in #8841 |
| `index_tool`, `status_tool`, `frontier` on the progress database (§2.4, §2.6, §4) | Built in #8884 |
| `embed`: shards, sealing and versions (§2.5, §4) | Built in #8886 |
| Connections per operator (§5) | Built: each operator takes `lumesof.actgraph.googleCredentials` (#8860) for its connection id, in #8884, #8881, #8886, #8882 and #8883 |
| `--init-args-override` (§6) | Built in #8844 |
| Front end (§6) | Built in #8885 |
| #8875 shape tests (§8) | Built in #8875; each later operator PR replaced its placeholder behind the same ports and messages. `chat` is tested by `chat_agent_test` (its loop over a real google-genai client on an `httpx.MockTransport`) and by the shape test (the ActGraph tasks and calls, with the `scripted` model), not by #8840's separate standalone-driver tests for `chat` |
| Cross-operator calls | Designed in #8782, planned in #8800, built in the calls stack through #8915; not on `main` |

## Open questions

1. Document AI for PDFs. Direction: a follow-up; until then a PDF is
   `skipped: unsupported type`.
2. Autoscaling fetchers. Direction: a follow-up; `fetch` runs a fixed range
   (§2.2) until then.
3. A stateful-operator sidecar database. Direction: a follow-up.
4. ~~Whether `bazel/lore/extract_ports.py` emits literal `call` and `service`
   entries is awaiting confirmation from the #8782 owner.~~ Closed by #8823: it
   emits `call` and `service` entries, a `call` entry with its optional
   `description` (§2.2).

## Planned future updates

- Enforce which identity may use which connection, and who may invoke the app,
  through the planned SpiceDB-based authorization. The topology of §2 does not
  change.
