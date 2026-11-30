"""Render the stress graph's DAG, and check a run's answers.

    stress_tool render --sorter-image <ref> --verifier-image <ref> [--out <file>]
    stress_tool check --payloads <payloads file> --results <submit-sync output file>

`render` prints the DAG (`stress_flow.buildStressDag`) as the JSON
`lumectl jobs submit --dag-file` takes; `stress_25x4.dag.json` beside this file
is its output for the smoke kit's published even-odd images.

`check` reads a `lumectl requests submit-sync` run's payloads and output records
and requires each line's answer to be its own number with `pass`. It prints a
summary, `checked=<n> ok=<n> failed=<n>`, and exits 1 when any line is missing,
failed, answered twice or answered wrongly.
"""

from __future__ import annotations

import argparse
import sys

from google.protobuf import json_format

from lumecode.test_apps.stress_graph.stress_flow import SHOWN_FAILURES, buildStressDag, checkReplies


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="stress_tool", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    render = commands.add_parser("render", help="Print the stress DAG as JSON.")
    render.add_argument("--sorter-image", required=True)
    render.add_argument("--verifier-image", required=True)
    render.add_argument("--out", default="-", help="The file to write; - (the default) is stdout.")
    check = commands.add_parser("check", help="Check submit-sync's output records against its payloads.")
    check.add_argument("--payloads", required=True, help="submit-sync's --payloads-file.")
    check.add_argument("--results", required=True, help="submit-sync's --output-file.")
    return parser


def renderDagJson(*, sorterImage: str, verifierImage: str) -> str:
    dag = buildStressDag(sorterImage=sorterImage.strip(), verifierImage=verifierImage.strip())
    return f"{json_format.MessageToJson(dag)}\n"


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    if args.command == "render":
        text = renderDagJson(sorterImage=args.sorter_image, verifierImage=args.verifier_image)
        if args.out == "-":
            sys.stdout.write(text)
        else:
            with open(args.out, "w", encoding="utf-8") as handle:
                handle.write(text)
        return 0
    checked, correct, failures = checkReplies(payloadsPath=args.payloads, resultsPath=args.results)
    for failure in failures[:SHOWN_FAILURES]:
        print(f"FAIL {failure}")
    if len(failures) > SHOWN_FAILURES:
        print(f"... and {len(failures) - SHOWN_FAILURES} more")
    print(f"checked={checked} ok={correct} failed={len(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
