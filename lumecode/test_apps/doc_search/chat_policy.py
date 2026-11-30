"""`chat`'s scripted fake model: a deterministic decision per model turn.

`chat` runs Gemini (`chat_gemini`); the shape tests select this model with the
`model_client=scripted` init arg, so they run the agent loop, its Promise
tasks and its calls without Vertex AI. Each model turn derives its decision
from the request and the tool results so far:

- `index <url> [depth=<n>] [pages=<n>] [hold=<n>]` calls `index`, then answers with the index id;
- `release <index_id>` calls `index` to release that index's held crawl;
- `status [<index_id>]` calls `status`, then answers with the progress;
- anything else is a question: it calls `status` and `search` on the index the
  message names (`index=<index_id>`) or, failing that, the last index the
  transcript's agent turns name, then answers from the hits with citations and
  the progress.

An APPLICATION failure of a call reaches the next turn as an error result,
which the answer reports. Like Gemini's, its reply is the answer text only:
`chat` adds the citations and progress it gathered from the calls.

`hold=<n>` and `release` are shape-test scaffolding, kept while the shape
tests stop a crawl mid-way: they hold a crawl after depth n and release it.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from typing import Optional

from lumecode.test_apps.doc_search import doc_search_pb2

INDEX_PORT = "index"
SEARCH_PORT = "search"
STATUS_PORT = "status"

#: A request whose message contains this marker makes `chat` raise after its
#: first model turn's calls complete, on the first delivery only, so the
#: request is delivered again (shape test 6).
FAIL_AFTER_FIRST_TURN_MARKER = "#fail-after-first-turn"

SEARCH_TOP_K = 3

_INDEX_ID_IN_TRANSCRIPT = re.compile(r"index_id=([0-9a-f-]{36})")
_INDEX_ID_IN_MESSAGE = re.compile(r"(?:^|\s)index=([0-9a-f-]{36})(?=\s|$)")
_LIMIT = re.compile(r"^(depth|pages|hold)=([0-9]+)$")


@dataclass(frozen=True)
class IndexCommand:
    startUrl: str
    maxDepth: int
    maxPages: int
    holdAfterDepth: Optional[int] = None


@dataclass(frozen=True)
class ReleaseCommand:
    indexId: str


@dataclass(frozen=True)
class StatusCommand:
    indexId: str


@dataclass(frozen=True)
class QuestionCommand:
    indexId: str
    query: str


@dataclass(frozen=True)
class ClarifyCommand:
    question: str


Command = IndexCommand | ReleaseCommand | StatusCommand | QuestionCommand | ClarifyCommand


def stripMarker(message: str) -> str:
    """The message without the failure marker, trimmed."""

    return message.replace(FAIL_AFTER_FIRST_TURN_MARKER, " ").strip()


def parseCommand(request: doc_search_pb2.ChatRequest) -> Command:
    """What the request asks for; a question names its index directly or through the transcript."""

    text = stripMarker(request.message)
    words = text.split()
    if words and words[0].lower() == "index":
        return _parseIndexCommand(words[1:])
    if words and words[0].lower() == "release":
        if len(words) != 2:
            return ClarifyCommand("Release which index? Give one index id.")
        return ReleaseCommand(indexId=words[1])
    if words and words[0].lower() == "status":
        if len(words) > 2:
            return ClarifyCommand("Status of which index? Give one index id, or none for every index.")
        return StatusCommand(indexId=words[1] if len(words) == 2 else "")
    if not text:
        return ClarifyCommand("What would you like to know?")
    named = _INDEX_ID_IN_MESSAGE.search(text)
    if named is not None:
        query = (text[: named.start()] + " " + text[named.end() :]).strip()
        return QuestionCommand(indexId=named.group(1), query=query)
    return QuestionCommand(indexId=_lastIndexIdInTranscript(request), query=text)


def decideTurn(turnInput: doc_search_pb2.ModelTurnInput) -> doc_search_pb2.ModelTurnOutput:
    """One model turn: the calls to make, or the reply once the results are in."""

    command = parseCommand(turnInput.request)
    if isinstance(command, ClarifyCommand):
        return doc_search_pb2.ModelTurnOutput(reply=doc_search_pb2.ChatReply(answer=command.question))
    if not turnInput.steps:
        return doc_search_pb2.ModelTurnOutput(calls=doc_search_pb2.ToolCalls(calls=_callsFor(command)))
    results = [result for step in turnInput.steps for result in step.results]
    return doc_search_pb2.ModelTurnOutput(reply=_replyFrom(command, results))


class ScriptedModel:
    """The model behind `chat`'s model-turn task when `model_client=scripted`."""

    async def async_decideTurn(
        self,
        turnInput: doc_search_pb2.ModelTurnInput,
        *,
        timeoutSeconds: Optional[float] = None,
    ) -> doc_search_pb2.ModelTurnOutput:
        del timeoutSeconds
        return decideTurn(turnInput)


def _parseIndexCommand(arguments: list[str]) -> Command:
    if not arguments:
        return ClarifyCommand("Which documentation site should I index? Give its start URL.")
    startUrl, *limits = arguments
    maxDepth = 0
    maxPages = 0
    holdAfterDepth: Optional[int] = None
    for limit in limits:
        match = _LIMIT.match(limit)
        if match is None:
            return ClarifyCommand(f"I did not understand {limit!r}; use depth=<n> and pages=<n>.")
        if match.group(1) == "depth":
            maxDepth = int(match.group(2))
        elif match.group(1) == "pages":
            maxPages = int(match.group(2))
        else:
            holdAfterDepth = int(match.group(2))
    return IndexCommand(startUrl=startUrl, maxDepth=maxDepth, maxPages=maxPages, holdAfterDepth=holdAfterDepth)


def _lastIndexIdInTranscript(request: doc_search_pb2.ChatRequest) -> str:
    for turn in reversed(request.history):
        if turn.role != "agent":
            continue
        found = _INDEX_ID_IN_TRANSCRIPT.findall(turn.text)
        if found:
            return found[-1]
    return ""


def _callsFor(command: Command) -> list[doc_search_pb2.ToolCall]:
    if isinstance(command, IndexCommand):
        request = doc_search_pb2.IndexRequest(
            start_url=command.startUrl,
            max_depth=command.maxDepth,
            max_pages=command.maxPages,
        )
        if command.holdAfterDepth is not None:
            request.hold_after_depth = command.holdAfterDepth
        return [doc_search_pb2.ToolCall(port=INDEX_PORT, index=request)]
    if isinstance(command, ReleaseCommand):
        return [
            doc_search_pb2.ToolCall(port=INDEX_PORT, index=doc_search_pb2.IndexRequest(release_index_id=command.indexId))
        ]
    if isinstance(command, StatusCommand):
        return [doc_search_pb2.ToolCall(port=STATUS_PORT, status=doc_search_pb2.StatusRequest(index_id=command.indexId))]
    if isinstance(command, QuestionCommand):
        return [
            doc_search_pb2.ToolCall(port=STATUS_PORT, status=doc_search_pb2.StatusRequest(index_id=command.indexId)),
            doc_search_pb2.ToolCall(
                port=SEARCH_PORT,
                search=doc_search_pb2.SearchRequest(
                    index_id=command.indexId,
                    query=command.query,
                    top_k=SEARCH_TOP_K,
                ),
            ),
        ]
    raise TypeError(f"no calls for {command!r}")


def _replyFrom(command: Command, results: list[doc_search_pb2.ToolResult]) -> doc_search_pb2.ChatReply:
    lines: list[str] = []
    for result in results:
        outcome = result.WhichOneof("outcome")
        if outcome == "error":
            lines.append(f"The {result.port} tool failed: {result.error}")
        elif outcome == "index" and isinstance(command, ReleaseCommand):
            lines.append(f"Released the held crawl of index_id={result.index.index_id}.")
        elif outcome == "index":
            assert isinstance(command, IndexCommand)
            lines.append(
                f"Indexing {command.startUrl} as index_id={result.index.index_id}. "
                "Ask for status to follow its progress."
            )
        elif outcome == "status":
            if not result.status.indexes:
                lines.append("No index has reported progress yet.")
            for status in result.status.indexes:
                lines.append(
                    f"index_id={status.index_id} ({status.start_url}): {status.pages_embedded} of "
                    f"~{status.pages_discovered} pages embedded, version {status.published_version}, {status.state}."
                )
        elif outcome == "search":
            for hit in result.search.hits:
                lines.append(f"- {hit.text} [{hit.url}]")
        else:
            lines.append(f"The {result.port} tool returned nothing.")
    if isinstance(command, QuestionCommand):
        lines.insert(0, f"Answering {command.query!r}:")
    return doc_search_pb2.ChatReply(answer="\n".join(lines))


def statusCallsHandled(results: list[doc_search_pb2.ToolResult]) -> Optional[int]:
    """The largest `calls_handled` among the status results, or None when there are none."""

    counts = [result.status.calls_handled for result in results if result.WhichOneof("outcome") == "status"]
    return max(counts) if counts else None
