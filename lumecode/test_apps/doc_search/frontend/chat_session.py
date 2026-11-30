"""The front end's conversation (APP_DESIGN.md section 6, items 2 to 4).

The front end holds the conversation: each exchange appends the user's message
and the reply's `answer` to the transcript, and each request carries the
transcript's last 20 turns (`MAX_HISTORY_TURNS`), each turn's text cut to
2 KiB of UTF-8 (`MAX_TURN_BYTES`, at a character boundary). Every message is one SDK
invoke, `SyncJobClient.async_call` with a 120 s timeout and an idempotency key
of its own; no lumectl process runs per message. A call that fails leaves the
transcript as it was.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
import uuid

from lumecode.test_apps.doc_search import doc_search_pb2
from lumesof.actgraph import SyncJobClient

LOG = logging.getLogger(__name__)

MAX_HISTORY_TURNS = 20
MAX_TURN_BYTES = 2048
#: Past the cluster API's 90 s request hold, so each turn carries an
#: idempotency key (a fresh uuid4 per `async_send`): the SDK refuses an unkeyed
#: call above 90 s, and with the key an answer still running at the hold is
#: resent under the same key until it arrives, never run twice.
CALL_TIMEOUT_MS = 120_000
USER = "user"
AGENT = "agent"
CHAT_REQUEST_TYPE_URL = f"type.googleapis.com/{doc_search_pb2.ChatRequest.DESCRIPTOR.full_name}"


@dataclass(frozen=True)
class Turn:
    role: str
    text: str


def buildRequest(transcript: list[Turn], message: str) -> doc_search_pb2.ChatRequest:
    """The request for `message`: the transcript's last `MAX_HISTORY_TURNS` turns, each bounded, then the message."""

    history = [
        doc_search_pb2.ChatTurn(role=turn.role, text=boundTurnText(turn.text))
        for turn in transcript[-MAX_HISTORY_TURNS:]
    ]
    return doc_search_pb2.ChatRequest(history=history, message=message)


def boundTurnText(text: str) -> str:
    """`text` cut to `MAX_TURN_BYTES` of UTF-8, never inside a character."""

    encoded = text.encode("utf-8")
    if len(encoded) <= MAX_TURN_BYTES:
        return text
    # A cut inside a multi-byte character leaves a partial sequence at the end, which is dropped.
    return encoded[:MAX_TURN_BYTES].decode("utf-8", errors="ignore")


def formatProgress(progress: list[doc_search_pb2.IndexProgress]) -> str:
    """The progress line: one entry per index, e.g. `340 of ~1200 pages embedded`."""

    parts = []
    for index in progress:
        site = index.start_url or index.index_id
        parts.append(
            f"{site}: {index.pages_embedded} of ~{index.pages_discovered} pages embedded ({index.state or 'unknown'})"
        )
    return "; ".join(parts)


class ChatSession:
    """One conversation with the app's job."""

    def __init__(self, jobClient: SyncJobClient) -> None:
        self._jobClient = jobClient
        self.transcript: list[Turn] = []

    async def async_send(self, message: str) -> doc_search_pb2.ChatReply:
        """Send `message` with the transcript; on a reply, append both to the transcript."""

        request = buildRequest(self.transcript, message)
        payload = await self._jobClient.async_call(
            payload=request.SerializeToString(),
            payloadTypeUrl=CHAT_REQUEST_TYPE_URL,
            timeoutMs=CALL_TIMEOUT_MS,
            # One key per turn: the SDK's resends of this turn share it.
            idempotencyKey=str(uuid.uuid4()),
        )
        reply = doc_search_pb2.ChatReply()
        reply.ParseFromString(payload)
        self.transcript.append(Turn(role=USER, text=message))
        self.transcript.append(Turn(role=AGENT, text=reply.answer))
        LOG.info(
            f"chat reply: {len(reply.answer)} chars, {len(reply.citations)} citations, "
            f"{len(reply.progress)} progress entries; history sent {len(request.history)} turns"
        )
        return reply
