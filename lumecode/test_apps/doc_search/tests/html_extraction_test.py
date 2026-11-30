"""Golden cases of `html_extraction.extractPage`: headings, tables, code, navigation, links."""

from __future__ import annotations

import logging
import unittest

from lumecode.test_apps.doc_search.html_extraction import MAX_LINK_CHARS, Chunk, extractPage

_PAGE_URL = "https://docs.example.com/guide/install.html"

_GUIDE = """<!doctype html>
<html>
<head>
  <title>Install | Example Docs</title>
  <style>body { color: red; }</style>
  <script>var tracking = "secret-script-text";</script>
</head>
<body>
  <nav>
    <a href="/guide/">Guide home</a>
    <a href="configure.html#top">Configure</a>
    <span>Navigation text</span>
  </nav>
  <header><p>Site banner</p></header>
  <main>
    <h1>Installing Example</h1>
    <p>Example runs on <b>Linux</b> and macOS.</p>
    <h2>Requirements</h2>
    <p>You need Python.</p>
    <table>
      <caption>Supported versions</caption>
      <tr><th>Python</th><th>Status</th></tr>
      <tr><td>3.11</td><td>supported</td></tr>
      <tr><td>3.12</td><td>supported</td></tr>
    </table>
    <h3>From source</h3>
    <pre><code>git clone https://example.com/repo
cd repo
make install</code></pre>
    <p>See <a href="../reference/cli.html#flags">the CLI reference</a> and
       <a href="https://other.example.org/x">another site</a> and
       <a href="mailto:help@example.com">mail</a> and
       <a href="configure.html">Configure</a>.</p>
    <h2>Next steps</h2>
    <ul><li>Read the tutorial.</li><li>Join the forum.</li></ul>
  </main>
  <footer>Copyright Example <a href="/legal">Legal</a></footer>
</body>
</html>
"""


class ExtractPageTest(unittest.TestCase):
    def test_aGuidePageBecomesHeadingAwareChunksWithoutNavigation(self) -> None:
        extraction = extractPage(_GUIDE, pageUrl=_PAGE_URL, maxChunkChars=2000)

        self.assertEqual(extraction.title, "Install | Example Docs")
        self.assertEqual(
            list(extraction.chunks),
            [
                Chunk(("Installing Example",), "Example runs on Linux and macOS."),
                Chunk(
                    ("Installing Example", "Requirements"),
                    "You need Python.\n\nSupported versions\nPython | Status\n3.11 | supported\n3.12 | supported",
                ),
                Chunk(
                    ("Installing Example", "Requirements", "From source"),
                    "git clone https://example.com/repo\ncd repo\nmake install\n\n"
                    "See the CLI reference and another site and mail and Configure.",
                ),
                Chunk(("Installing Example", "Next steps"), "Read the tutorial.\n\nJoin the forum."),
            ],
        )
        allText = " ".join(chunk.text for chunk in extraction.chunks)
        for dropped in ("Navigation text", "secret-script-text", "color: red", "Copyright", "Site banner"):
            self.assertNotIn(dropped, allText)

    def test_linksAreAbsoluteDefragmentedOnTheHostAndIncludeNavigation(self) -> None:
        extraction = extractPage(_GUIDE, pageUrl=_PAGE_URL)

        self.assertEqual(
            list(extraction.links),
            [
                "https://docs.example.com/guide/",
                "https://docs.example.com/guide/configure.html",
                "https://docs.example.com/reference/cli.html",
                "https://docs.example.com/legal",
            ],
        )

    def test_aBaseHrefResolvesRelativeLinks(self) -> None:
        html = '<html><head><base href="https://docs.example.com/v2/"></head><body><a href="a.html">a</a></body></html>'
        self.assertEqual(list(extractPage(html, pageUrl=_PAGE_URL).links), ["https://docs.example.com/v2/a.html"])

    def test_aTableOrCodeBlockIsNeverSplitButAParagraphIs(self) -> None:
        rows = "".join(f"<tr><td>row {index}</td><td>value {index}</td></tr>" for index in range(20))
        code = "\n".join(f"line_{index} = {index}" for index in range(20))
        words = " ".join(f"word{index}" for index in range(40))
        html = f"<main><h1>Big</h1><table>{rows}</table><pre>{code}</pre><p>{words}</p></main>"

        chunks = extractPage(html, pageUrl=_PAGE_URL, maxChunkChars=100).chunks

        tableText = "\n".join(f"row {index} | value {index}" for index in range(20))
        self.assertEqual(chunks[0], Chunk(("Big",), tableText))
        self.assertEqual(chunks[1], Chunk(("Big",), code))
        self.assertGreater(len(tableText), 100)
        self.assertGreater(len(code), 100)
        paragraphChunks = chunks[2:]
        self.assertGreater(len(paragraphChunks), 1)
        for chunk in paragraphChunks:
            self.assertLessEqual(len(chunk.text), 100)
        self.assertEqual(" ".join(chunk.text for chunk in paragraphChunks), words)

    def test_smallBlocksOfOneSectionShareAChunkUpToTheBound(self) -> None:
        html = "<main><h2>S</h2><p>aaaa</p><p>bbbb</p><p>cccc</p></main>"
        chunks = extractPage(html, pageUrl=_PAGE_URL, maxChunkChars=10).chunks
        self.assertEqual(list(chunks), [Chunk(("S",), "aaaa\n\nbbbb"), Chunk(("S",), "cccc")])

    def test_withoutAMainElementTheBodyIsContentAndTheFirstHeadingIsTheTitle(self) -> None:
        html = "<body><nav><p>menu</p></nav><h1>Welcome</h1><div>Hello <em>there</em>.</div></body>"
        extraction = extractPage(html, pageUrl=_PAGE_URL)
        self.assertEqual(extraction.title, "Welcome")
        self.assertEqual(list(extraction.chunks), [Chunk(("Welcome",), "Hello there.")])

    def test_aSphinxPermalinkAnchorIsNotPartOfHeadingsOrChunks(self) -> None:
        # attrs' documentation, as Sphinx renders it: a `headerlink` anchor holding `¶` in every heading.
        html = (
            "<body><div role=\"main\"><section id=\"overview\">"
            "<h1>Overview<a class=\"headerlink\" href=\"#overview\" title=\"Link to this heading\">¶</a></h1>"
            "<p>attrs is the Python package.</p>"
            "<h2>Validators<a class=\"headerlink\" href=\"#validators\" title=\"Link to this heading\">¶</a></h2>"
            "<p>See <a href=\"api.html\">the API</a>.</p>"
            "</section></div></body>"
        )
        extraction = extractPage(html, pageUrl=_PAGE_URL)
        self.assertEqual(extraction.title, "Overview")
        self.assertEqual(
            list(extraction.chunks),
            [Chunk(("Overview",), "attrs is the Python package."), Chunk(("Overview", "Validators"), "See the API.")],
        )
        self.assertNotIn("¶", repr(extraction.chunks))

    def test_aLowerHeadingReplacesItsSiblingInThePath(self) -> None:
        html = "<main><h1>A</h1><h2>B</h2><p>one</p><h2>C</h2><p>two</p><h1>D</h1><p>three</p></main>"
        chunks = extractPage(html, pageUrl=_PAGE_URL).chunks
        self.assertEqual(
            [chunk.headingPath for chunk in chunks],
            [("A", "B"), ("A", "C"), ("D",)],
        )


    def test_deepNestingDoesNotExhaustTheStack(self) -> None:
        html = "<body>" + "<div>" * 2000 + "<h2>Deep</h2>x" + "</div>" * 2000 + "</body>"
        extraction = extractPage(html, pageUrl="http://h/")
        self.assertEqual(list(extraction.chunks), [Chunk(("Deep",), "x")])

    def test_linksAreCappedInNumberAndLength(self) -> None:
        anchors = "".join(f'<a href="/p{index}">p</a>' for index in range(1005))
        longLink = "/" + "a" * MAX_LINK_CHARS
        html = f'<body><a href="{longLink}">long</a><a href="http://[">bad</a>{anchors}</body>'

        links = extractPage(html, pageUrl="https://docs.example.com/", maxLinks=1000).links

        self.assertEqual(list(links), [f"https://docs.example.com/p{index}" for index in range(1000)])
        self.assertEqual(len(extractPage(html, pageUrl="https://docs.example.com/").links), 1000)
        self.assertEqual(len(extractPage(html, pageUrl="https://docs.example.com/", maxLinks=10).links), 10)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    unittest.main()
