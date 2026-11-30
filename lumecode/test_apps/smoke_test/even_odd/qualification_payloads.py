"""The SDK qualification run's even-odd requests, and the check of their answers.

    qualification_payloads write --count N --out <payloads file> --expected <expected file>
    qualification_payloads check --expected <expected file> --results <submit-sync output file>

`write` writes `N` requests as a `lumectl requests submit-sync --payloads-file`
and prints their type URL, for submit-sync's `--payload-type-url`
(one JSON object per line: `payload_base64`, `payload_type_url`), the numbers
from the app's own `smoke_flow.buildSmokeCases`. Beside it, the expected file
holds, per line, the number, the verdict the job must give (`pass`: the DAG's
sorter routes every number, threshold 0) and that answer's bytes
(`expected_reply_base64`).

`check` reads submit-sync's output records (`--output-file`: one JSON object per
request, `line` and `reply_base64`, or `error`) and requires every answer's
`VerdictMessage` to carry the line's own number (the verifier echoes it) and the
expected verdict, stricter than the app's smoke runner, which reads the verdict alone. It exits 1 when
any line is missing, failed, answered twice or answered wrongly, and prints a
summary either way: `checked=<n> ok=<n> failed=<n>`.
"""

from __future__ import annotations

import argparse
import base64
import binascii
import json
import sys

from lumecode.test_apps.smoke_test.even_odd.smoke_flow import NUMBER_TYPE_URL, buildSmokeCases
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2
#: How many failures `check` prints in full.
_SHOWN_FAILURES = 20


def writeFiles(*, count: int, payloadsPath: str, expectedPath: str) -> None:
    with open(payloadsPath, "w", encoding="utf-8") as payloads, open(expectedPath, "w", encoding="utf-8") as expected:
        for line, (number, verdict) in enumerate(buildSmokeCases(count), start=1):
            request = even_odd_operator_pb2.NumberMessage(number=number).SerializeToString()
            payloads.write(
                json.dumps(
                    {"payload_base64": base64.b64encode(request).decode("ascii"), "payload_type_url": NUMBER_TYPE_URL}
                )
                + "\n"
            )
            reply = even_odd_operator_pb2.VerdictMessage(number=number, verdict=verdict).SerializeToString()
            expected.write(
                json.dumps(
                    {
                        "line": line,
                        "number": number,
                        "verdict": verdict,
                        "expected_reply_base64": base64.b64encode(reply).decode("ascii"),
                    }
                )
                + "\n"
            )


def checkFiles(*, expectedPath: str, resultsPath: str) -> tuple[int, int, list[str]]:
    """How many requests were expected, how many were answered correctly, and every failure."""
    cases: dict[int, tuple[int, str]] = {}
    with open(expectedPath, encoding="utf-8") as expected:
        for raw in expected:
            if raw.strip():
                entry = json.loads(raw)
                cases[int(entry["line"])] = (int(entry["number"]), str(entry["verdict"]))
    failures: list[str] = []
    seen: set[int] = set()
    correctLines = 0
    with open(resultsPath, encoding="utf-8") as results:
        for number, raw in enumerate(results, start=1):
            if not raw.strip():
                continue
            try:
                record = json.loads(raw)
                line = int(record["line"])
            except (ValueError, KeyError, TypeError):
                failures.append(f"results line {number}: not a submit-sync record")
                continue
            if line not in cases:
                failures.append(f"line {line}: answered, but no request was written for it")
                continue
            if line in seen:
                failures.append(f"line {line}: answered twice")
                continue
            seen.add(line)
            if "error" in record:
                failures.append(f"line {line}: {json.dumps(record['error'], sort_keys=True)}")
                continue
            try:
                reply = base64.b64decode(record["reply_base64"], validate=True)
            except (KeyError, TypeError, binascii.Error, ValueError):
                failures.append(f"line {line}: the record carries no reply_base64")
                continue
            number, expectedVerdict = cases[line]
            try:
                answer = even_odd_operator_pb2.VerdictMessage.FromString(reply)
            except Exception as exc:  # noqa: BLE001 -- protobuf's DecodeError: that line fails.
                failures.append(f"line {line}: the reply is not a VerdictMessage ({type(exc).__name__})")
                continue
            # The verifier echoes the number it judged: an answer to another request is wrong
            # even when its verdict is.
            if answer.number == number and answer.verdict == expectedVerdict:
                correctLines += 1
            else:
                failures.append(
                    f"line {line}: expected number={number} verdict={expectedVerdict!r}, "
                    f"got number={answer.number} verdict={answer.verdict!r}"
                )
    for line in sorted(set(cases) - seen):
        failures.append(f"line {line}: no answer")
    return len(cases), correctLines, failures


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="qualification_payloads", description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    write = commands.add_parser("write", help="Write the requests and their expected answers.")
    write.add_argument("--count", type=int, required=True)
    write.add_argument("--out", required=True, help="The payloads file submit-sync reads.")
    write.add_argument("--expected", required=True, help="The expected answers, for check.")
    check = commands.add_parser("check", help="Check submit-sync's output records against the expected answers.")
    check.add_argument("--expected", required=True)
    check.add_argument("--results", required=True, help="submit-sync's --output-file.")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    if args.command == "write":
        if args.count <= 0:
            print("ERROR: --count must be greater than zero", file=sys.stderr)
            return 2
        writeFiles(count=args.count, payloadsPath=args.out, expectedPath=args.expected)
        # The requests' type URL, which `requests submit-sync --payload-type-url` takes.
        print(NUMBER_TYPE_URL)
        return 0
    checked, correct, failures = checkFiles(expectedPath=args.expected, resultsPath=args.results)
    for failure in failures[:_SHOWN_FAILURES]:
        print(f"FAIL {failure}")
    if len(failures) > _SHOWN_FAILURES:
        print(f"... and {len(failures) - _SHOWN_FAILURES} more")
    print(f"checked={checked} ok={correct} failed={len(failures)}")
    return 1 if failures else 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
