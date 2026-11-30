"""`chat`: the agent. One ChatRequest in, one ChatReply out (APP_DESIGN.md section 2.2).

`async_answer` runs the agent loop over a model and the CALL ports:

0. Retrieval (with `retrieve`, which the Gemini model gets): before the first
   model turn, one `search` call of the most recently published indexes (an
   empty `index_id`) with the new message, top `RETRIEVE_TOP_K`, bounded by
   `retrieval_timeout_seconds`; its hits scoring at least `retrieval_min_score`
   go to every model turn as retrieved context. It is an ordinary durable call,
   so a redelivery gets it back. It is best effort: with no index published, no
   hit above the floor, or any failure of the call (APPLICATION, DROPPED,
   CANCELLED, DEADLOCK, a timeout), the turns proceed without context; only the
   request's own cancellation propagates.
1. A model turn over the transcript, the new message and the function
   responses so far. In the operator each turn is a Promise task
   (`model_turn`), started with `async_makePromise` and awaited with
   `async_awaitFuture`, so a redelivered activation gets each recorded turn
   back instead of asking the model again.
2. The turn's function calls are started with `async_startCall` in the order
   the model returned them, and awaited together.
3. Their results go back to the model as function responses; at most
   `MAX_MODEL_TURNS` turns. The cap is checked before the last turn's calls are
   issued: at the cap `chat` replies that it stopped, with what it gathered.

An APPLICATION failure of a call becomes an error function response; DEADLOCK,
CANCELLED and DROPPED fail the request. Within a turn, transient model and
credential failures are retried; a turn that still fails records a reply
saying so (`async_decideWithRetries`). A turn's output is bounded to the
substrate's inline outcome limit and its calls to `max_calls_per_turn`
(`boundTurnOutput`). The reply's citations are the search
hits and its progress the status results (and each index it started), gathered
from every call (and the retrieved hits whose URL the answer names); the model
gives the answer text, which may be a clarifying question.

The model is Gemini on Vertex AI (`chat_gemini`), on the workload connection's
credential, with the model named in `init_args`; its client is built at
operator start (`async_onStart`), off the request path. The latency init args
(`route_model`, `thinking_budget_route`, `thinking_budget_answer`,
`max_output_tokens`, `max_history_exchanges`) are `chat_gemini.GeminiModel`'s;
`retrieval_timeout_seconds` and `retrieval_min_score` are the retrieval's.
`model_client=scripted` selects `chat_policy`'s scripted fake model instead,
for the shape tests; it makes no retrieval call.
"""

from __future__ import annotations

import argparse
import asyncio
import logging
import time
from collections import Counter
from typing import Awaitable, Callable, Optional, Protocol

import google.auth.credentials
from google.protobuf import any_pb2
from google.protobuf.message import Message

from lumecode.test_apps.doc_search import chat_gemini
from lumecode.test_apps.doc_search import chat_policy
from lumecode.test_apps.doc_search import doc_search_pb2
from lumesof.actgraph import (
    Operator,
    Promise,
    PromiseErrorKind,
    PromiseFailedError,
    Proto,
    googleCredentials,
    operator_ports,
)

LOG = logging.getLogger(__name__)

MAX_MODEL_TURNS = 8
# A model turn is a short task; a turn still unanswered after this has failed.
_MODEL_TURN_TIMEOUT_SECONDS = 120.0
#: Within a turn, transient model and credential failures are retried while a
#: next attempt (backoff plus one request timeout) still ends within this budget.
MODEL_TURN_RETRY_BUDGET_SECONDS = 100.0
_FIRST_RETRY_DELAY_SECONDS = 1.0
_MAX_RETRY_DELAY_SECONDS = 16.0
#: The substrate's limit on a Promise outcome stored inline
#: (`braft_opnet_state_machine_promise_max_inline_outcome_bytes`, default 4096),
#: which applies to the serialized `Any` of a task's output and of a call's
#: response. Over it, a task's Promise fails; a model turn's output is kept under it.
MAX_INLINE_OUTCOME_BYTES = 4096
DEFAULT_MAX_CALLS_PER_TURN = 4
#: The hits the retrieval before the first model turn asks for (search_tool's maximum).
RETRIEVE_TOP_K = 5
#: `retrieval_timeout_seconds`: the retrieval call's deadline; past it the turns proceed without context.
DEFAULT_RETRIEVAL_TIMEOUT_SECONDS = 5.0
#: `retrieval_min_score`: retrieved hits below this cosine similarity are dropped as unrelated.
DEFAULT_RETRIEVAL_MIN_SCORE = 0.5
#: How much longer than the call's own deadline `async_retrieve` waits for its outcome before giving up locally.
RETRIEVAL_AWAIT_MARGIN_SECONDS = 1.0
_ANSWER_CUT_SUFFIX = " [answer cut to fit]"
#: A retry is made only when at least this much of the turn's budget remains for it.
_MIN_ATTEMPT_SECONDS = 10.0
#: Most UTF-8 bytes of a recorded call's port and of its `invalid` text: both may hold text the model chose.
MAX_RECORDED_CALL_TEXT_BYTES = 200
UNRECORDABLE_ANSWER = "The model's request could not be recorded; please rephrase."

MODEL_CLIENT_GEMINI = "gemini"
MODEL_CLIENT_SCRIPTED = "scripted"

_REQUEST_TYPE = doc_search_pb2.ChatRequest.DESCRIPTOR.full_name
_REPLY_TYPE = doc_search_pb2.ChatReply.DESCRIPTOR.full_name


class TurnModel(Protocol):
    """One model turn: the calls to make, or the answer."""

    async def async_decideTurn(
        self,
        turnInput: doc_search_pb2.ModelTurnInput,
        *,
        timeoutSeconds: Optional[float] = None,
    ) -> doc_search_pb2.ModelTurnOutput: ...


#: Runs one model turn (in the operator, as a Promise task).
RunModelTurn = Callable[[doc_search_pb2.ModelTurnInput], Awaitable[doc_search_pb2.ModelTurnOutput]]
#: Starts a call on a CALL port (`startCall(port, request, timeout=None)`, `timeout` in seconds)
#: and returns what to await for its response.
StartCall = Callable[..., Awaitable[Awaitable[Message]]]


def recordedSize(output: Message) -> int:
    """The bytes a Promise outcome holding `output` takes inline: its serialized `Any`."""

    packed = any_pb2.Any()
    packed.Pack(output)
    return len(packed.SerializeToString(deterministic=True))


def boundTurnOutput(
    output: doc_search_pb2.ModelTurnOutput,
    *,
    maxCallsPerTurn: int,
    maxBytes: int = MAX_INLINE_OUTCOME_BYTES,
) -> doc_search_pb2.ModelTurnOutput:
    """`output` as a model turn records it: at most `maxCallsPerTurn` calls, within `maxBytes` inline.

    Calls past the cap become `invalid` (an error function response, no
    call), and every call's port and `invalid` text are cut to
    `MAX_RECORDED_CALL_TEXT_BYTES`. Over `maxBytes`, an answer is cut; for
    calls, the model's content is dropped first (the next turn rebuilds it from
    the calls), then the calls past the cap (trailing first), then the largest
    valid calls become `invalid`, then trailing calls are dropped; if even one
    call does not fit, the output becomes the reply `UNRECORDABLE_ANSWER`.
    """

    bounded = doc_search_pb2.ModelTurnOutput()
    bounded.CopyFrom(output)
    pastCap = 0
    if bounded.WhichOneof("decision") == "calls":
        for position, call in enumerate(bounded.calls.calls):
            call.port = _cutText(call.port)
            if position >= maxCallsPerTurn:
                pastCap += 1
                if call.WhichOneof("request") != "invalid":
                    port = call.port
                    call.Clear()
                    call.port = port
                    call.invalid = f"more than {maxCallsPerTurn} calls in one turn; this call was not made"
            if call.WhichOneof("request") == "invalid":
                call.invalid = _cutText(call.invalid)
    if recordedSize(bounded) <= maxBytes:
        return bounded
    LOG.warning(f"chat model turn output of {recordedSize(bounded)} bytes exceeds {maxBytes}; bounding it")
    if bounded.WhichOneof("decision") == "reply":
        _cutAnswer(bounded, maxBytes)
        return bounded
    bounded.model_content_json = ""
    calls = bounded.calls.calls
    while recordedSize(bounded) > maxBytes and pastCap > 0:
        del calls[-1]
        pastCap -= 1
    while recordedSize(bounded) > maxBytes:
        valid = [call for call in calls if call.WhichOneof("request") not in (None, "invalid")]
        if not valid:
            break
        largest = max(valid, key=lambda call: call.ByteSize())
        port, size = largest.port, largest.ByteSize()
        largest.Clear()
        largest.port = port
        largest.invalid = f"the call's arguments ({size} bytes) are too large to record; this call was not made"
    while recordedSize(bounded) > maxBytes and len(calls) > 1:
        del calls[-1]
    if recordedSize(bounded) > maxBytes:
        LOG.warning("chat model turn output does not fit even as one call; replying instead")
        return doc_search_pb2.ModelTurnOutput(reply=doc_search_pb2.ChatReply(answer=UNRECORDABLE_ANSWER))
    return bounded


def _cutText(text: str) -> str:
    data = text.encode("utf-8")
    if len(data) <= MAX_RECORDED_CALL_TEXT_BYTES:
        return text
    return data[: MAX_RECORDED_CALL_TEXT_BYTES - 3].decode("utf-8", errors="ignore") + "..."


def _cutAnswer(output: doc_search_pb2.ModelTurnOutput, maxBytes: int) -> None:
    data = output.reply.answer.encode("utf-8")
    keep = len(data) - (recordedSize(output) - maxBytes) - len(_ANSWER_CUT_SUFFIX.encode("utf-8"))
    while True:
        output.reply.answer = data[: max(keep, 0)].decode("utf-8", errors="ignore") + _ANSWER_CUT_SUFFIX
        if recordedSize(output) <= maxBytes or keep <= 0:
            return
        keep -= 16


def unavailableOutput(error: BaseException, kind: str) -> doc_search_pb2.ModelTurnOutput:
    """The recorded reply of a turn whose model failed: the request completes with it."""

    summary = chat_gemini.failureSummary(error)
    if kind == chat_gemini.FAILURE_TIMEOUT:
        answer = f"The language model did not answer in time ({summary}). Please try again."
    elif kind == chat_gemini.FAILURE_TRANSIENT:
        answer = f"The language model is unavailable right now ({summary}). Please try again in a moment."
    else:
        answer = f"The language model refused the request ({summary})."
    return doc_search_pb2.ModelTurnOutput(reply=doc_search_pb2.ChatReply(answer=answer))


async def async_decideWithRetries(
    decide: Callable[..., Awaitable[doc_search_pb2.ModelTurnOutput]],
    turnInput: doc_search_pb2.ModelTurnInput,
    *,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    clock: Callable[[], float] = time.monotonic,
    budgetSeconds: float = MODEL_TURN_RETRY_BUDGET_SECONDS,
    requestSeconds: float = chat_gemini.MODEL_REQUEST_TIMEOUT_MILLIS / 1000,
) -> doc_search_pb2.ModelTurnOutput:
    """One model turn, retrying transient failures with backoff within `budgetSeconds`.

    `decide(turnInput, timeoutSeconds=...)` gets the lesser of `requestSeconds`
    and what remains of the budget. A timeout is not retried. A retry is made
    only when at least `_MIN_ATTEMPT_SECONDS` remain after its backoff. A turn
    whose failure persists, or is not transient, returns `unavailableOutput`
    instead of raising. Errors that are not model or credential failures raise.
    """

    start = clock()
    delay = _FIRST_RETRY_DELAY_SECONDS
    attempt = 0
    while True:
        attempt += 1
        remaining = budgetSeconds - (clock() - start)
        try:
            return await decide(turnInput, timeoutSeconds=min(requestSeconds, remaining))
        except Exception as error:
            kind = chat_gemini.failureKind(error)
            if kind is None:
                raise
            elapsed = clock() - start
            if kind == chat_gemini.FAILURE_TRANSIENT and budgetSeconds - elapsed - delay >= _MIN_ATTEMPT_SECONDS:
                LOG.warning(
                    f"chat model turn failed transiently request_key={turnInput.request_key} turn={turnInput.turn} "
                    f"attempt={attempt} error={chat_gemini.failureSummary(error)}; retrying in {delay} s"
                )
                await sleep(delay)
                delay = min(delay * 2, _MAX_RETRY_DELAY_SECONDS)
                continue
            LOG.warning(
                f"chat model turn gave up request_key={turnInput.request_key} turn={turnInput.turn} "
                f"attempt={attempt} kind={kind} error={error!r}"
            )
            return unavailableOutput(error, kind)


def capAnswer() -> str:
    return f"I stopped after {MAX_MODEL_TURNS} steps without a final answer. Here is what I found so far."


async def async_answer(
    request: doc_search_pb2.ChatRequest,
    *,
    requestKey: str,
    runModelTurn: RunModelTurn,
    startCall: StartCall,
    afterCalls: Optional[Callable[[int], None]] = None,
    retrieve: bool = False,
    retrievalTimeoutSeconds: float = DEFAULT_RETRIEVAL_TIMEOUT_SECONDS,
    retrievalMinScore: float = DEFAULT_RETRIEVAL_MIN_SCORE,
) -> tuple[doc_search_pb2.ChatReply, list[doc_search_pb2.ModelStep]]:
    """The agent loop: the reply, and every turn's calls with their results.

    `afterCalls(turn)` runs after each turn's calls complete. With `retrieve`,
    a search for the message runs first (`async_retrieve`).
    """

    retrieved = (
        await async_retrieve(
            request,
            startCall=startCall,
            requestKey=requestKey,
            timeoutSeconds=retrievalTimeoutSeconds,
            minScore=retrievalMinScore,
        )
        if retrieve
        else None
    )
    steps: list[doc_search_pb2.ModelStep] = []
    for turn in range(MAX_MODEL_TURNS):
        decision = await runModelTurn(
            doc_search_pb2.ModelTurnInput(
                request_key=requestKey, turn=turn, request=request, steps=steps, retrieved=retrieved
            )
        )
        which = decision.WhichOneof("decision")
        if which == "reply":
            reply = doc_search_pb2.ChatReply()
            reply.CopyFrom(decision.reply)
            return withGathered(reply, steps, retrieved=retrieved), steps
        if which != "calls" or not decision.calls.calls:
            raise ValueError(f"model turn {turn} returned neither calls nor a reply")
        if turn == MAX_MODEL_TURNS - 1:
            LOG.info(f"chat reached the step cap request_key={requestKey} turns={MAX_MODEL_TURNS}")
            break
        calls = list(decision.calls.calls)
        results = await _async_runCalls(calls, startCall)
        steps.append(
            doc_search_pb2.ModelStep(
                model_content_json=decision.model_content_json, calls=calls, results=results, model=decision.model
            )
        )
        if afterCalls is not None:
            afterCalls(turn)
    return withGathered(doc_search_pb2.ChatReply(answer=capAnswer()), steps, retrieved=retrieved), steps


async def async_retrieve(
    request: doc_search_pb2.ChatRequest,
    *,
    startCall: StartCall,
    requestKey: str,
    timeoutSeconds: float = DEFAULT_RETRIEVAL_TIMEOUT_SECONDS,
    minScore: float = DEFAULT_RETRIEVAL_MIN_SCORE,
) -> doc_search_pb2.SearchResponse:
    """A search of the most recently published indexes for the request's message: the turns' retrieved context.

    An empty message retrieves nothing and makes no call. The call's deadline
    is `timeoutSeconds`, and its outcome is awaited at most
    `RETRIEVAL_AWAIT_MARGIN_SECONDS` longer. Hits scoring below `minScore` are
    dropped. Every failure (any Promise error kind, a timeout, an unexpected
    response) is logged and retrieves nothing; only the caller's own
    cancellation propagates.

    Giving up on a slow retrieval locally (past the margin) is not recorded:
    the call may still complete in the substrate, so a redelivered request can
    get context the first delivery did not. Turns the first delivery already
    recorded replay unchanged; only turns not yet recorded see the context.
    """

    query = request.message.strip()
    if not query:
        return doc_search_pb2.SearchResponse()
    try:
        awaitable = await startCall(
            chat_policy.SEARCH_PORT,
            doc_search_pb2.SearchRequest(index_id="", query=query, top_k=RETRIEVE_TOP_K),
            timeout=timeoutSeconds,
        )
        outcome = await asyncio.wait_for(awaitable, timeoutSeconds + RETRIEVAL_AWAIT_MARGIN_SECONDS)
        result = toolResult(chat_policy.SEARCH_PORT, outcome)
    except Exception as error:
        kind = error.kind.name if isinstance(error, PromiseFailedError) else type(error).__name__
        LOG.warning(f"chat retrieval failed request_key={requestKey} kind={kind} error={error!r}; answering without it")
        return doc_search_pb2.SearchResponse()
    if result.WhichOneof("outcome") != "search":
        LOG.warning(f"chat retrieval failed request_key={requestKey} error={result.error!r}; answering without it")
        return doc_search_pb2.SearchResponse()
    retrieved = doc_search_pb2.SearchResponse(index_version=result.search.index_version)
    retrieved.hits.extend(hit for hit in result.search.hits if hit.score >= minScore)
    LOG.info(
        f"chat retrieved request_key={requestKey} hits={len(retrieved.hits)} "
        f"below_min_score={len(result.search.hits) - len(retrieved.hits)}"
    )
    return retrieved


async def _async_runCalls(calls: list[doc_search_pb2.ToolCall], startCall: StartCall) -> list[doc_search_pb2.ToolResult]:
    """Start every call in order, then await them together; results in call order.

    A call the model could not make (`invalid`) is not started; its result is its error.
    """

    pending: list[Optional[Awaitable[Message]]] = []
    for call in calls:
        which = call.WhichOneof("request")
        pending.append(None if which in (None, "invalid") else await startCall(call.port, getattr(call, which)))
    outcomes = iter(
        await asyncio.gather(*(awaitable for awaitable in pending if awaitable is not None), return_exceptions=True)
    )
    return [
        doc_search_pb2.ToolResult(port=call.port, error=call.invalid or "the call has no request")
        if awaitable is None
        else toolResult(call.port, next(outcomes))
        for call, awaitable in zip(calls, pending)
    ]


def withGathered(
    reply: doc_search_pb2.ChatReply,
    steps: list[doc_search_pb2.ModelStep],
    *,
    retrieved: Optional[doc_search_pb2.SearchResponse] = None,
) -> doc_search_pb2.ChatReply:
    """`reply` with the citations and progress gathered from the calls, replacing any it had.

    Citations: each retrieved hit whose URL the answer names, then every hit of
    the model's searches, once per URL and heading path. Progress: the
    latest status of each index the status calls reported, and each index an
    index call started that no status reported (state REQUESTED).
    """

    del reply.citations[:]
    del reply.progress[:]
    cited: set[tuple[str, tuple[str, ...]]] = set()
    progress: dict[str, doc_search_pb2.IndexProgress] = {}
    for hit in retrieved.hits if retrieved is not None else ():
        key = (hit.url, tuple(hit.heading_path))
        if namesUrl(reply.answer, hit.url) and key not in cited:
            cited.add(key)
            reply.citations.add(url=hit.url, heading_path=list(hit.heading_path))
    for step in steps:
        for call, result in zip(step.calls, step.results):
            outcome = result.WhichOneof("outcome")
            if outcome == "search":
                for hit in result.search.hits:
                    key = (hit.url, tuple(hit.heading_path))
                    if key not in cited:
                        cited.add(key)
                        reply.citations.add(url=hit.url, heading_path=list(hit.heading_path))
            elif outcome == "status":
                for status in result.status.indexes:
                    progress[status.index_id] = doc_search_pb2.IndexProgress(
                        index_id=status.index_id,
                        start_url=status.start_url,
                        pages_embedded=status.pages_embedded,
                        pages_discovered=status.pages_discovered,
                        state=status.state,
                    )
            elif outcome == "index" and call.WhichOneof("request") == "index" and call.index.start_url:
                indexId = result.index.index_id
                if indexId and indexId not in progress:
                    progress[indexId] = doc_search_pb2.IndexProgress(
                        index_id=indexId,
                        start_url=call.index.start_url,
                        state="REQUESTED",
                    )
    reply.progress.extend(progress.values())
    return reply


#: What may end a URL named in an answer: whitespace, a closing bracket or quote, or the text's end.
_URL_CLOSERS = frozenset(")]}>\"'`*")
#: Punctuation that may follow a URL when a closer or the text's end follows it.
_URL_TRAILING_PUNCTUATION = frozenset(".,;:!?")
#: What may come right before a URL named in an answer, other than the text's start and whitespace.
_URL_OPENERS = frozenset("([{<\"'`*")


def namesUrl(answer: str, url: str) -> bool:
    """Whether `answer` names `url` as a whole: not as the prefix of a longer URL or inside another one."""

    if not url:
        return False
    start = answer.find(url)
    while start >= 0:
        before = answer[start - 1] if start > 0 else ""
        after = answer[start + len(url) :]
        if (not before or before.isspace() or before in _URL_OPENERS) and _endsUrl(after):
            return True
        start = answer.find(url, start + 1)
    return False


def _endsUrl(after: str) -> bool:
    if not after or after[0].isspace() or after[0] in _URL_CLOSERS:
        return True
    if after[0] in _URL_TRAILING_PUNCTUATION:
        return len(after) == 1 or after[1].isspace() or after[1] in _URL_CLOSERS
    return False


@operator_ports(
    {
        "ingress": [
            {
                "name": "request",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.ChatRequest.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "reply",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.ChatReply.DESCRIPTOR.full_name,
            },
        ],
        "call": [
            {
                "name": "index",
                "description": (
                    "Start indexing a documentation site from its start URL. Returns the new index's id at "
                    "once; the crawl continues in the background. max_depth and max_pages may only lower "
                    "the defaults; 0 means the default."
                ),
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.IndexRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.IndexResponse.DESCRIPTOR.full_name,
                },
            },
            {
                "name": "search",
                "description": (
                    "Search for the passages most relevant to a query. An empty index_id searches the 16 "
                    "most recently published indexes; an index_id searches that one. Returns the matched "
                    "chunks' text with their URL and heading path. top_k is at most 5; 0 means 3."
                ),
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.SearchRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.SearchResponse.DESCRIPTOR.full_name,
                },
            },
            {
                "name": "status",
                "description": (
                    "Report crawl progress: pages embedded of pages discovered, state and published version, "
                    "for one index or, with an empty index_id, for every index."
                ),
                "request": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.StatusRequest.DESCRIPTOR.full_name,
                },
                "response": {
                    "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                    "type_url": doc_search_pb2.StatusResponse.DESCRIPTOR.full_name,
                },
            },
        ],
    }
)
class ChatOperator(Operator):
    def __init__(
        self,
        *,
        model_client: str = MODEL_CLIENT_GEMINI,
        connection_id: str = "",
        project: str = "",
        region: str = "",
        model: str = "",
        max_calls_per_turn: int = DEFAULT_MAX_CALLS_PER_TURN,
        route_model: str = "",
        thinking_budget_route: int = chat_gemini.DEFAULT_THINKING_BUDGET_ROUTE,
        thinking_budget_answer: int = chat_gemini.DEFAULT_THINKING_BUDGET_ANSWER,
        max_output_tokens: int = chat_gemini.DEFAULT_MAX_OUTPUT_TOKENS,
        max_history_exchanges: int = chat_gemini.DEFAULT_MAX_HISTORY_EXCHANGES,
        retrieval_timeout_seconds: float = DEFAULT_RETRIEVAL_TIMEOUT_SECONDS,
        retrieval_min_score: float = DEFAULT_RETRIEVAL_MIN_SCORE,
        credentialSource: Callable[[str], google.auth.credentials.Credentials] = googleCredentials,
    ) -> None:
        super().__init__()
        if max_calls_per_turn < 1:
            raise ValueError(f"chat max_calls_per_turn must be at least 1, got {max_calls_per_turn}")
        if thinking_budget_route < 0 or thinking_budget_answer < 0:
            raise ValueError(
                f"chat thinking budgets must not be negative, got {thinking_budget_route} and {thinking_budget_answer}"
            )
        if max_output_tokens < 1:
            raise ValueError(f"chat max_output_tokens must be at least 1, got {max_output_tokens}")
        if max_history_exchanges < 0:
            raise ValueError(f"chat max_history_exchanges must not be negative, got {max_history_exchanges}")
        if not retrieval_timeout_seconds > 0:
            raise ValueError(f"chat retrieval_timeout_seconds must be positive, got {retrieval_timeout_seconds}")
        if model_client == MODEL_CLIENT_GEMINI:
            missing = [
                name
                for name, value in (
                    ("connection_id", connection_id),
                    ("project", project),
                    ("region", region),
                    ("model", model),
                )
                if not value
            ]
            if missing:
                raise ValueError(f"chat with model_client={MODEL_CLIENT_GEMINI} needs the init args {missing}")
        elif model_client != MODEL_CLIENT_SCRIPTED:
            raise ValueError(
                f"chat model_client must be {MODEL_CLIENT_GEMINI!r} or {MODEL_CLIENT_SCRIPTED!r}, got {model_client!r}"
            )
        self._modelClient = model_client
        self._connectionId = connection_id
        self._project = project
        self._region = region
        self._modelName = model
        self._maxCallsPerTurn = max_calls_per_turn
        self._routeModelName = route_model
        self._thinkingBudgetRoute = thinking_budget_route
        self._thinkingBudgetAnswer = thinking_budget_answer
        self._maxOutputTokens = max_output_tokens
        self._maxHistoryExchanges = max_history_exchanges
        self._retrievalTimeoutSeconds = retrieval_timeout_seconds
        self._retrievalMinScore = retrieval_min_score
        #: The Gemini model gets retrieved context; the scripted model (shape tests) does not use it.
        self.retrievesFirst = model_client == MODEL_CLIENT_GEMINI
        self._credentialSource = credentialSource
        self._model: Optional[TurnModel] = chat_policy.ScriptedModel() if model_client == MODEL_CLIENT_SCRIPTED else None
        self._modelLock = asyncio.Lock()
        # How many times this process ran each (request key, turn): a turn runs
        # once per request unless a replay failed to return the recorded one.
        self._turnRuns: Counter[tuple[str, int]] = Counter()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--model_client", default=MODEL_CLIENT_GEMINI)
        parser.add_argument("--connection_id", default="")
        parser.add_argument("--project", default="")
        parser.add_argument("--region", default="")
        parser.add_argument("--model", default="")
        parser.add_argument("--max_calls_per_turn", type=int, default=DEFAULT_MAX_CALLS_PER_TURN)
        parser.add_argument("--route_model", default="")
        parser.add_argument("--thinking_budget_route", type=int, default=chat_gemini.DEFAULT_THINKING_BUDGET_ROUTE)
        parser.add_argument("--thinking_budget_answer", type=int, default=chat_gemini.DEFAULT_THINKING_BUDGET_ANSWER)
        parser.add_argument("--max_output_tokens", type=int, default=chat_gemini.DEFAULT_MAX_OUTPUT_TOKENS)
        parser.add_argument(
            "--max_history_exchanges", type=int, default=chat_gemini.DEFAULT_MAX_HISTORY_EXCHANGES
        )
        parser.add_argument("--retrieval_timeout_seconds", type=float, default=DEFAULT_RETRIEVAL_TIMEOUT_SECONDS)
        parser.add_argument("--retrieval_min_score", type=float, default=DEFAULT_RETRIEVAL_MIN_SCORE)

    async def async_onStart(self) -> None:
        """Build the Gemini client now, its credential obtained off the loop, so the first turn does not wait.

        A failure is logged; the first model turn tries again (and retries as any turn does).
        """

        if self._modelClient != MODEL_CLIENT_GEMINI:
            return
        try:
            await self._async_turnModel()
        except Exception:
            LOG.warning("chat could not build its model at start; the first model turn tries again", exc_info=True)

    async def _async_turnModel(self) -> TurnModel:
        """The model; the Gemini client is built at start or on the first turn, its credential obtained off the loop."""

        async with self._modelLock:
            if self._model is None:
                client = await chat_gemini.async_vertexClient(
                    connectionId=self._connectionId,
                    project=self._project,
                    region=self._region,
                    credentialSource=self._credentialSource,
                )
                self._model = chat_gemini.GeminiModel(
                    client=client,
                    model=self._modelName,
                    callPorts=type(self).operatorPorts().call,
                    routeModel=self._routeModelName,
                    thinkingBudgetRoute=self._thinkingBudgetRoute,
                    thinkingBudgetAnswer=self._thinkingBudgetAnswer,
                    maxOutputTokens=self._maxOutputTokens,
                    maxHistoryExchanges=self._maxHistoryExchanges,
                )
                LOG.info(
                    f"chat model ready model={self._modelName} route_model={self._routeModelName or self._modelName} "
                    f"project={self._project} region={self._region}"
                )
            return self._model

    @Operator.task(
        "model_turn",
        input=doc_search_pb2.ModelTurnInput,
        output=doc_search_pb2.ModelTurnOutput,
    )
    async def async_modelTurn(self, *, promise: Promise, message) -> doc_search_pb2.ModelTurnOutput:
        key = (message.request_key, message.turn)
        self._turnRuns[key] += 1
        LOG.info(
            f"chat model turn ran request_key={message.request_key} turn={message.turn} "
            f"steps={len(message.steps)} epoch={promise.epoch} runs_here={self._turnRuns[key]}"
        )
        output = await async_decideWithRetries(self._async_decideTurn, message)
        return boundTurnOutput(output, maxCallsPerTurn=self._maxCallsPerTurn)

    async def _async_decideTurn(
        self,
        turnInput: doc_search_pb2.ModelTurnInput,
        *,
        timeoutSeconds: Optional[float] = None,
    ) -> doc_search_pb2.ModelTurnOutput:
        model = await self._async_turnModel()
        return await model.async_decideTurn(turnInput, timeoutSeconds=timeoutSeconds)

    @Operator.on_ingress("request")
    async def async_handleRequest(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.ChatRequest):
            raise TypeError(f"ChatOperator expects ChatRequest, got {type(message).__name__}")
        requestKey = self.currentMessageId() or ""
        attempt = self.currentDeliveryAttempt() or 0
        LOG.info(f"chat request handled request_key={requestKey} attempt={attempt} message={message.message!r}")
        failAfterFirstTurn = chat_policy.FAIL_AFTER_FIRST_TURN_MARKER in message.message and attempt == 1
        trace = doc_search_pb2.PlaceholderTrace(request_key=requestKey, delivery_attempt=attempt)

        async def async_runModelTurn(turnInput: doc_search_pb2.ModelTurnInput) -> doc_search_pb2.ModelTurnOutput:
            return await self._async_runModelTurn(turnInput, trace=trace)

        async def async_startCall(port: str, request: Message, timeout: Optional[float] = None) -> Awaitable[Message]:
            future = await self.async_startCall(port, request, timeout=timeout)
            trace.calls += 1
            if future.replayed:
                trace.calls_replayed += 1
            return self.async_awaitFuture(future)

        def afterCalls(turn: int) -> None:
            if failAfterFirstTurn:
                raise RuntimeError(
                    f"chat fails the first delivery after model turn {turn} and its calls request_key={requestKey}"
                )

        reply, steps = await async_answer(
            message,
            requestKey=requestKey,
            runModelTurn=async_runModelTurn,
            startCall=async_startCall,
            afterCalls=afterCalls,
            retrieve=self.retrievesFirst,
            retrievalTimeoutSeconds=self._retrievalTimeoutSeconds,
            retrievalMinScore=self._retrievalMinScore,
        )
        statusCallsHandled = chat_policy.statusCallsHandled([result for step in steps for result in step.results])
        if statusCallsHandled is not None:
            trace.status_calls_handled = statusCallsHandled
        reply.placeholder_trace.CopyFrom(trace)
        LOG.info(
            f"chat replying request_key={requestKey} attempt={attempt} model_turns={trace.model_turns} "
            f"model_turns_replayed={trace.model_turns_replayed} calls={trace.calls} "
            f"calls_replayed={trace.calls_replayed} citations={len(reply.citations)} progress={len(reply.progress)}"
        )
        await self.async_emit(output_port="reply", message=reply)
        return Proto.opnet_types.Result(ok=True)

    async def _async_runModelTurn(
        self,
        turnInput: doc_search_pb2.ModelTurnInput,
        *,
        trace: doc_search_pb2.PlaceholderTrace,
    ) -> doc_search_pb2.ModelTurnOutput:
        _, future = await self.async_makePromise(self.async_modelTurn(turnInput))
        trace.model_turns += 1
        if future.replayed:
            trace.model_turns_replayed += 1
        decision = await self.async_awaitFuture(future, timeout=_MODEL_TURN_TIMEOUT_SECONDS)
        if not isinstance(decision, doc_search_pb2.ModelTurnOutput):
            raise TypeError(f"model turn {turnInput.turn} returned {type(decision).__name__}")
        return decision


def toolResult(port: str, outcome: object) -> doc_search_pb2.ToolResult:
    """The result the next model turn sees for one call's outcome.

    An APPLICATION failure is an error result; any other failure, DEADLOCK,
    CANCELLED or DROPPED, fails the request and is raised.
    """

    if isinstance(outcome, PromiseFailedError):
        if outcome.kind != PromiseErrorKind.APPLICATION:
            raise outcome
        return doc_search_pb2.ToolResult(port=port, error=str(outcome))
    if isinstance(outcome, BaseException):
        raise outcome
    expected = _RESPONSE_FIELDS.get(port)
    if expected is None or not isinstance(outcome, expected[1]):
        raise TypeError(f"call on port {port!r} returned {type(outcome).__name__}")
    result = doc_search_pb2.ToolResult(port=port)
    getattr(result, expected[0]).CopyFrom(outcome)
    return result


#: Each CALL port's ToolResult field and response type.
_RESPONSE_FIELDS = {
    chat_policy.INDEX_PORT: ("index", doc_search_pb2.IndexResponse),
    chat_policy.SEARCH_PORT: ("search", doc_search_pb2.SearchResponse),
    chat_policy.STATUS_PORT: ("status", doc_search_pb2.StatusResponse),
}


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    ChatOperator.runMain(argv)


if __name__ == "__main__":
    main()
