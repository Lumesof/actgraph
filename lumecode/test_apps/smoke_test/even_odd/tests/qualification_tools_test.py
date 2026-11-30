"""The SDK qualification run's even-odd tools: `render_dag` and `qualification_payloads`.

The rendered DAG is read back by lumectl's own `--dag-file` loader (the one
`lumectl jobs submit` uses) and compared with the app's DAG. Written requests
are checked against submit-sync output records built from real answers: every
verdict `pass`, one `fail`, two answers swapped between lines, one failed call, one
missing, one answered twice.
"""

from __future__ import annotations

import base64
import hashlib
import io
import json
import logging
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout

from lumecode.test_apps.smoke_test.even_odd import qualification_payloads, render_dag
from lumecode.test_apps.smoke_test.even_odd.smoke_flow import buildEvenOddDag
from lumecode.actgraph.lumectl.jobs.shared import _readDagFromFile, _validateDag
from lumecode.actgraph.runtime.v1.operator.tests import even_odd_operator_pb2


def _image(name: str) -> str:
    return f"registry.example.com/{name}@sha256:{hashlib.sha256(name.encode()).hexdigest()}"


def _answer(payload: bytes, verdict: str = "pass") -> bytes:
    number = even_odd_operator_pb2.NumberMessage.FromString(payload).number
    return even_odd_operator_pb2.VerdictMessage(number=number, verdict=verdict).SerializeToString()


class QualificationToolsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="eo_qual_"))

    def _run(self, module, *argv: str) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            exitCode = module.main(list(argv))
        logging.info(f"{module.__name__} {' '.join(argv)} -> {exitCode}: {output.getvalue()}")
        return exitCode, output.getvalue()

    def test_theRenderedDagIsTheAppsDagAsLumectlReadsIt(self) -> None:
        sorter, verifier = _image("sorter"), _image("verifier")
        out = self.root / "dag.json"

        exitCode, _ = self._run(render_dag, "--sorter-image", sorter, "--verifier-image", verifier, "--out", str(out))

        self.assertEqual(exitCode, 0)
        read = _readDagFromFile(str(out))
        _validateDag(read)
        self.assertEqual(read, buildEvenOddDag(sorterImage=sorter, verifierImage=verifier))

    def test_anImageNotPinnedByDigestIsRefused(self) -> None:
        exitCode, _ = self._run(render_dag, "--sorter-image", "registry.example.com/sorter:latest", "--verifier-image", _image("verifier"))
        self.assertEqual(exitCode, 2)

    def _writeAndAnswer(self, count: int) -> tuple[Path, Path, list[dict], list[dict]]:
        payloads, expected = self.root / "payloads.jsonl", self.root / "expected.jsonl"
        exitCode, _ = self._run(
            qualification_payloads, "write", "--count", str(count), "--out", str(payloads), "--expected", str(expected)
        )
        self.assertEqual(exitCode, 0)
        lines = [json.loads(raw) for raw in payloads.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(lines), count)
        records = [
            {"line": number, "latency_ms": 2, "reply_base64": base64.b64encode(_answer(base64.b64decode(line["payload_base64"]))).decode("ascii")}
            for number, line in enumerate(lines, start=1)
        ]
        return payloads, expected, lines, records

    def _check(self, expected: Path, records: list[dict]) -> tuple[int, str]:
        results = self.root / "results.jsonl"
        results.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
        return self._run(qualification_payloads, "check", "--expected", str(expected), "--results", str(results))

    def test_everyPassVerdictPasses(self) -> None:
        _, expected, _, records = self._writeAndAnswer(25)
        exitCode, output = self._check(expected, list(reversed(records)))
        self.assertEqual(exitCode, 0)
        self.assertIn("checked=25 ok=25 failed=0", output)

    def test_aFailVerdictFailedMissingOrRepeatedAnswerFails(self) -> None:
        _, expected, lines, records = self._writeAndAnswer(25)
        wrong = dict(records[3], reply_base64=base64.b64encode(_answer(base64.b64decode(lines[3]["payload_base64"]), "fail")).decode("ascii"))
        failed = {"line": 5, "latency_ms": 9, "error": {"code": "dependency.error", "message": "unavailable", "retryable": True}}
        numbers = [even_odd_operator_pb2.NumberMessage.FromString(base64.b64decode(line["payload_base64"])).number for line in lines]
        first, second = next((i, j) for i in range(len(numbers)) for j in range(i + 1, len(numbers)) if numbers[i] != numbers[j])
        swapped = list(records)
        swapped[first] = dict(records[first], reply_base64=records[second]["reply_base64"])
        swapped[second] = dict(records[second], reply_base64=records[first]["reply_base64"])
        cases = {
            # Both verdicts `pass`, each the answer to the other's number.
            "swapped": swapped,
            "fail verdict": records[:3] + [wrong] + records[4:],
            "failed": records[:4] + [failed] + records[5:],
            "missing": records[:-1],
            "repeated": records + [records[0]],
        }
        for name, answered in cases.items():
            with self.subTest(case=name):
                exitCode, output = self._check(expected, answered)
                self.assertEqual(exitCode, 1, output)
                self.assertIn("FAIL line", output)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    unittest.main()
