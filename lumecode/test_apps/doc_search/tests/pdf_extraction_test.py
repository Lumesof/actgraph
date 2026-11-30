"""`pdf_extraction.extractPdf` on PDF documents built with pypdf: title, heading paths, chunks, unreadable ones."""

from __future__ import annotations

import logging
import unittest

from lumecode.test_apps.doc_search.html_extraction import Chunk
from lumecode.test_apps.doc_search.pdf_extraction import UnreadablePdf, extractPdf
from lumecode.test_apps.doc_search.tests.pdf_fixtures import buildPdf

_URL = "https://lumesof.com/whitepapers/actgraph.pdf"


class PdfExtractionTest(unittest.TestCase):
    def test_anOutlineGivesEachPageItsHeadingPath(self) -> None:
        data = buildPdf(
            [
                ["ActGraph whitepaper", "Lumesof"],
                ["Operators exchange messages."],
                ["Sidecars deliver them."],
                ["Every delivery is acknowledged."],
            ],
            title="ActGraph: durable graphs",
            outline=[
                ("Introduction", 1, []),
                ("Runtime", 2, [("Delivery", 3, [])]),
            ],
        )

        extraction = extractPdf(data, pageUrl=_URL)

        self.assertEqual(extraction.title, "ActGraph: durable graphs")
        self.assertEqual(extraction.links, ())
        self.assertEqual(
            extraction.chunks,
            (
                # Before the outline's first entry: the page number.
                Chunk(headingPath=("Page 1",), text="ActGraph whitepaper Lumesof"),
                Chunk(headingPath=("Introduction",), text="Operators exchange messages."),
                Chunk(headingPath=("Runtime",), text="Sidecars deliver them."),
                Chunk(headingPath=("Runtime", "Delivery"), text="Every delivery is acknowledged."),
            ),
        )

    def test_withoutAnOutlinePagesAreNumberedAndTheFirstLineIsTheTitle(self) -> None:
        data = buildPdf([["Getting started", "Install the CLI."], ["Run it."]])

        extraction = extractPdf(data, pageUrl=_URL)

        self.assertEqual(extraction.title, "Getting started")
        self.assertEqual(
            extraction.chunks,
            (
                Chunk(headingPath=("Page 1",), text="Getting started Install the CLI."),
                Chunk(headingPath=("Page 2",), text="Run it."),
            ),
        )

    def test_aLongPageIsSplitAtTheChunkLimitAndNeverJoinsTheNextPage(self) -> None:
        words = [f"word{number:03d}" for number in range(60)]
        data = buildPdf([[" ".join(words[:30]), " ".join(words[30:])], ["tail"]])

        extraction = extractPdf(data, pageUrl=_URL, maxChunkChars=100)

        firstPage = [chunk for chunk in extraction.chunks if chunk.headingPath == ("Page 1",)]
        self.assertGreater(len(firstPage), 1)
        self.assertTrue(all(len(chunk.text) <= 100 for chunk in extraction.chunks))
        self.assertEqual(" ".join(chunk.text for chunk in firstPage).split(), words)
        self.assertEqual(extraction.chunks[-1], Chunk(headingPath=("Page 2",), text="tail"))

    def test_aDocumentWithNoTextOnItsFirstPageIsTitledByItsFileName(self) -> None:
        data = buildPdf([[], ["Body text."]])

        extraction = extractPdf(data, pageUrl="https://lumesof.com/whitepapers/open%20data.pdf")

        self.assertEqual(extraction.title, "open data.pdf")
        self.assertEqual(extraction.chunks, (Chunk(headingPath=("Page 2",), text="Body text."),))

    def test_aDocumentRestrictedOnlyByAnOwnerPasswordIsRead(self) -> None:
        data = buildPdf([["Whitepaper text."]], ownerPassword="owner")

        extraction = extractPdf(data, pageUrl=_URL)

        self.assertEqual(extraction.chunks, (Chunk(headingPath=("Page 1",), text="Whitepaper text."),))

    def test_unreadableDocumentsRaiseWithTheReason(self) -> None:
        cases = {
            "encrypted": buildPdf([["Secret text."]], password="secret"),
            "no text": buildPdf([[], []]),
            "malformed": b"%PDF-1.4 not really a document",
        }
        for reason, data in cases.items():
            with self.subTest(reason=reason):
                with self.assertRaisesRegex(UnreadablePdf, reason):
                    extractPdf(data, pageUrl=_URL)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
