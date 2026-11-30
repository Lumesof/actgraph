"""The scripted fake model's decisions, fed the ModelTurnInput `chat`'s model-turn task receives."""

from __future__ import annotations

import logging
import unittest

from lumecode.test_apps.doc_search import chat_policy
from lumecode.test_apps.doc_search import doc_search_pb2

_INDEX_ID = "0f1e2d3c-4b5a-5968-8776-a5b4c3d2e1f0"
_OTHER_INDEX_ID = "11111111-2222-5333-8444-555555555555"


def _turn(message: str, *, history=(), results=(), turn: int = 0) -> doc_search_pb2.ModelTurnInput:
    return doc_search_pb2.ModelTurnInput(
        request_key="delivery-1",
        turn=turn,
        request=doc_search_pb2.ChatRequest(
            history=[doc_search_pb2.ChatTurn(role=role, text=text) for role, text in history],
            message=message,
        ),
        steps=[doc_search_pb2.ModelStep(results=list(results))] if results else [],
    )


def _status(*statuses: doc_search_pb2.IndexStatus, callsHandled: int = 1) -> doc_search_pb2.ToolResult:
    return doc_search_pb2.ToolResult(
        port=chat_policy.STATUS_PORT,
        status=doc_search_pb2.StatusResponse(indexes=list(statuses), calls_handled=callsHandled),
    )


class DecideTurnTest(unittest.TestCase):
    def test_indexCallsIndexWithTheLimitsThenAnswersWithTheIndexId(self) -> None:
        first = chat_policy.decideTurn(_turn("index https://synthetic.test/p/1 depth=2 pages=5"))
        self.assertEqual(first.WhichOneof("decision"), "calls")
        self.assertEqual(
            list(first.calls.calls),
            [
                doc_search_pb2.ToolCall(
                    port="index",
                    index=doc_search_pb2.IndexRequest(start_url="https://synthetic.test/p/1", max_depth=2, max_pages=5),
                )
            ],
        )
        second = chat_policy.decideTurn(
            _turn(
                "index https://synthetic.test/p/1 depth=2 pages=5",
                turn=1,
                results=[doc_search_pb2.ToolResult(port="index", index=doc_search_pb2.IndexResponse(index_id=_INDEX_ID))],
            )
        )
        self.assertEqual(second.WhichOneof("decision"), "reply")
        self.assertIn(f"index_id={_INDEX_ID}", second.reply.answer)

    def test_indexWithoutLimitsAsksForTheDefaults(self) -> None:
        decision = chat_policy.decideTurn(_turn("index https://synthetic.test/p/4"))
        self.assertEqual(decision.calls.calls[0].index.max_depth, 0)
        self.assertEqual(decision.calls.calls[0].index.max_pages, 0)
        self.assertFalse(decision.calls.calls[0].index.HasField("hold_after_depth"))

    def test_holdAsksIndexToHoldTheCrawlAndReleaseCallsIndexToReleaseIt(self) -> None:
        held = chat_policy.decideTurn(_turn("index https://synthetic.test/p/1 hold=0"))
        self.assertTrue(held.calls.calls[0].index.HasField("hold_after_depth"))
        self.assertEqual(held.calls.calls[0].index.hold_after_depth, 0)
        release = chat_policy.decideTurn(_turn(f"release {_INDEX_ID}"))
        self.assertEqual(
            list(release.calls.calls),
            [doc_search_pb2.ToolCall(port="index", index=doc_search_pb2.IndexRequest(release_index_id=_INDEX_ID))],
        )
        reply = chat_policy.decideTurn(
            _turn(
                f"release {_INDEX_ID}",
                turn=1,
                results=[doc_search_pb2.ToolResult(port="index", index=doc_search_pb2.IndexResponse(index_id=_INDEX_ID))],
            )
        ).reply
        self.assertEqual(reply.answer, f"Released the held crawl of index_id={_INDEX_ID}.")
        self.assertEqual(len(reply.progress), 0)
        self.assertEqual(chat_policy.decideTurn(_turn("release")).WhichOneof("decision"), "reply")

    def test_indexWithoutAUrlOrWithAnUnknownLimitAsksAClarifyingQuestion(self) -> None:
        for message in ("index", "index https://synthetic.test/p/1 breadth=3"):
            with self.subTest(message=message):
                decision = chat_policy.decideTurn(_turn(message))
                self.assertEqual(decision.WhichOneof("decision"), "reply")
                self.assertTrue(decision.reply.answer.endswith(("URL.", "pages=<n>.")), decision.reply.answer)
                self.assertEqual(len(decision.reply.progress), 0)

    def test_statusCallsStatusThenReportsEveryIndex(self) -> None:
        first = chat_policy.decideTurn(_turn("status"))
        self.assertEqual(
            list(first.calls.calls),
            [doc_search_pb2.ToolCall(port="status", status=doc_search_pb2.StatusRequest(index_id=""))],
        )
        named = chat_policy.decideTurn(_turn(f"status {_INDEX_ID}"))
        self.assertEqual(named.calls.calls[0].status.index_id, _INDEX_ID)
        status = doc_search_pb2.IndexStatus(
            index_id=_INDEX_ID,
            start_url="https://synthetic.test/p/1",
            state="CRAWLING",
            pages_embedded=3,
            pages_discovered=7,
            published_version=3,
        )
        reply = chat_policy.decideTurn(_turn("status", turn=1, results=[_status(status)])).reply
        self.assertIn(f"index_id={_INDEX_ID}", reply.answer)
        self.assertIn("3 of ~7 pages embedded", reply.answer)

    def test_aQuestionSearchesTheIndexTheTranscriptLastNamed(self) -> None:
        history = (
            ("user", "index https://synthetic.test/p/1"),
            ("agent", f"Indexing https://synthetic.test/p/1 as index_id={_OTHER_INDEX_ID}."),
            ("user", "index https://synthetic.test/p/8"),
            ("agent", f"Indexing https://synthetic.test/p/8 as index_id={_INDEX_ID}."),
            ("user", f"what about index_id={_OTHER_INDEX_ID}?"),
        )
        decision = chat_policy.decideTurn(_turn("How do I configure retries?", history=history))
        self.assertEqual(
            list(decision.calls.calls),
            [
                doc_search_pb2.ToolCall(port="status", status=doc_search_pb2.StatusRequest(index_id=_INDEX_ID)),
                doc_search_pb2.ToolCall(
                    port="search",
                    search=doc_search_pb2.SearchRequest(
                        index_id=_INDEX_ID,
                        query="How do I configure retries?",
                        top_k=chat_policy.SEARCH_TOP_K,
                    ),
                ),
            ],
        )

    def test_aQuestionNamingAnIndexSearchesThatIndex(self) -> None:
        decision = chat_policy.decideTurn(_turn(f"index={_OTHER_INDEX_ID} How do I configure retries?"))
        self.assertEqual(decision.calls.calls[1].search.index_id, _OTHER_INDEX_ID)
        self.assertEqual(decision.calls.calls[1].search.query, "How do I configure retries?")

    def test_aQuestionWithNoIndexInSightSearchesEveryIndex(self) -> None:
        decision = chat_policy.decideTurn(_turn("What is ActGraph?"))
        self.assertEqual(decision.calls.calls[0].status.index_id, "")
        self.assertEqual(decision.calls.calls[1].search.index_id, "")

    def test_aQuestionIsAnsweredFromTheHits(self) -> None:
        hit = doc_search_pb2.SearchHit(
            url="https://synthetic.test/p/2",
            heading_path=["Guide", "Retries"],
            score=0.9,
            text="Retries back off exponentially.",
        )
        status = doc_search_pb2.IndexStatus(index_id=_INDEX_ID, state="CRAWLING", pages_embedded=2, pages_discovered=5)
        reply = chat_policy.decideTurn(
            _turn(
                "How do retries work?",
                turn=1,
                results=[
                    _status(status),
                    doc_search_pb2.ToolResult(port="search", search=doc_search_pb2.SearchResponse(hits=[hit])),
                ],
            )
        ).reply
        self.assertTrue(reply.answer.startswith("Answering 'How do retries work?':"))
        self.assertIn("Retries back off exponentially. [https://synthetic.test/p/2]", reply.answer)
        self.assertIn(f"index_id={_INDEX_ID} (): 2 of ~5 pages embedded", reply.answer)

    def test_anApplicationErrorResultIsReportedInTheAnswer(self) -> None:
        reply = chat_policy.decideTurn(
            _turn(
                "index ftp://example.com",
                turn=1,
                results=[doc_search_pb2.ToolResult(port="index", error="cannot index 'ftp://example.com'")],
            )
        ).reply
        self.assertEqual(reply.answer, "The index tool failed: cannot index 'ftp://example.com'")
        self.assertEqual(len(reply.progress), 0)

    def test_theFailureMarkerDoesNotChangeTheDecision(self) -> None:
        plain = chat_policy.decideTurn(_turn("status"))
        marked = chat_policy.decideTurn(_turn(f"status {chat_policy.FAIL_AFTER_FIRST_TURN_MARKER}"))
        self.assertEqual(plain, marked)

    def test_theSameInputGivesTheSameDecision(self) -> None:
        turnInput = _turn("How do retries work?", history=(("agent", f"index_id={_INDEX_ID}"),))
        self.assertEqual(
            chat_policy.decideTurn(turnInput).SerializeToString(deterministic=True),
            chat_policy.decideTurn(turnInput).SerializeToString(deterministic=True),
        )


class StatusCallsHandledTest(unittest.TestCase):
    def test_theLargestCountAmongTheStatusResults(self) -> None:
        self.assertIsNone(chat_policy.statusCallsHandled([]))
        self.assertEqual(chat_policy.statusCallsHandled([_status(callsHandled=2), _status(callsHandled=5)]), 5)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
