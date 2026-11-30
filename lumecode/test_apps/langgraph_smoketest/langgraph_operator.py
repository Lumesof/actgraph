"""The smoke app's LangGraph operator: `smoke_graph` on ActGraph, with the `stream` port."""

from __future__ import annotations

from typing import Optional

from lumecode.test_apps.langgraph_smoketest.smoke_graph import buildGraph
from lumecode.lumesof.langgraph.v1.actgraph_compile import compile_on_actgraph
from lumecode.lumesof.langgraph.v1.langgraph_operator import StreamingLangGraphOperator


class SmokeLangGraphOperator(StreamingLangGraphOperator):
    """Threads live in the operator's declared `threads` KV store, which every
    replica shares (LangGraph design §6)."""

    def __init__(self) -> None:
        super().__init__(graph=compile_on_actgraph(buildGraph()))


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    SmokeLangGraphOperator.runMain(argv)


if __name__ == "__main__":
    main()
