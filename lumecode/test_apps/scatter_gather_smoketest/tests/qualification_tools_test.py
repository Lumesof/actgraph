"""The SDK qualification run's scatter-gather tools: `render_dag` and `qualification_payloads`.

The rendered DAG is read back by lumectl's own `--dag-file` loader (the one
`lumectl jobs submit` uses) and compared with the app's DAG. Written requests
are checked against submit-sync output records built from real answers: every
answer right, one wrong, one failed, one missing, one answered twice.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import math
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
import io

from lumecode.test_apps.scatter_gather_smoketest import scatter_gather_smoketest_pb2
from lumecode.test_apps.scatter_gather_smoketest import qualification_payloads, render_dag
from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag
from lumecode.actgraph.lumectl.jobs.shared import _readDagFromFile, _validateDag


def _image(name: str) -> str:
    return f"registry.example.com/{name}@sha256:{hashlib.sha256(name.encode()).hexdigest()}"


def _answer(payload: bytes, *, wrong: bool = False) -> bytes:
    """The ProductResult the job answers for `payload`, computed here, not by the app's helpers."""
    pair = scatter_gather_smoketest_pb2.NumberPair.FromString(payload)
    gcd = math.gcd(pair.m, pair.n)
    lcm = pair.m * pair.n // gcd
    return scatter_gather_smoketest_pb2.ProductResult(
        pair=pair, lcm=lcm, gcd=gcd, product=lcm * gcd + (1 if wrong else 0), identity_holds=True
    ).SerializeToString()


class QualificationToolsTest(unittest.TestCase):
    def setUp(self) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="mr_qual_"))

    def _run(self, module, *argv: str) -> tuple[int, str]:
        output = io.StringIO()
        with redirect_stdout(output):
            exitCode = module.main(list(argv))
        logging.info(f"{module.__name__} {' '.join(argv)} -> {exitCode}: {output.getvalue()}")
        return exitCode, output.getvalue()

    def test_theRenderedDagIsTheAppsDagAsLumectlReadsIt(self) -> None:
        images = {flag: _image(flag) for flag in ("entrypoint", "lcm", "gcd", "product")}
        out = self.root / "dag.json"

        exitCode, _ = self._run(
            render_dag,
            "--entrypoint-image", images["entrypoint"],
            "--lcm-image", images["lcm"],
            "--gcd-image", images["gcd"],
            "--product-image", images["product"],
            "--out", str(out),
        )

        self.assertEqual(exitCode, 0)
        read = _readDagFromFile(str(out))
        _validateDag(read)
        expected = buildSyncDag(
            entrypointImage=images["entrypoint"],
            lcmImage=images["lcm"],
            gcdImage=images["gcd"],
            productImage=images["product"],
        )
        self.assertEqual(read, expected)

    def test_anImageNotPinnedByDigestIsRefused(self) -> None:
        exitCode, _ = self._run(
            render_dag,
            "--entrypoint-image", "registry.example.com/entrypoint:latest",
            "--lcm-image", _image("lcm"),
            "--gcd-image", _image("gcd"),
            "--product-image", _image("product"),
        )
        self.assertEqual(exitCode, 2)

    def _writeAndAnswer(self, count: int) -> tuple[Path, Path, list[dict]]:
        payloads, expected = self.root / "payloads.jsonl", self.root / "expected.jsonl"
        exitCode, _ = self._run(
            qualification_payloads, "write", "--count", str(count), "--out", str(payloads), "--expected", str(expected)
        )
        self.assertEqual(exitCode, 0)
        lines = [json.loads(raw) for raw in payloads.read_text(encoding="utf-8").splitlines()]
        self.assertEqual(len(lines), count)
        records = [
            {"line": number, "latency_ms": 3, "reply_base64": base64.b64encode(_answer(base64.b64decode(line["payload_base64"]))).decode("ascii")}
            for number, line in enumerate(lines, start=1)
        ]
        return payloads, expected, records

    def _check(self, expected: Path, records: list[dict]) -> tuple[int, str]:
        results = self.root / "results.jsonl"
        results.write_text("".join(json.dumps(record) + "\n" for record in records), encoding="utf-8")
        return self._run(qualification_payloads, "check", "--expected", str(expected), "--results", str(results))

    def test_everyRightAnswerPasses(self) -> None:
        _, expected, records = self._writeAndAnswer(25)
        # In completion order, as submit-sync writes them at any parallelism.
        exitCode, output = self._check(expected, list(reversed(records)))
        self.assertEqual(exitCode, 0)
        self.assertIn("checked=25 ok=25 failed=0", output)

    def test_aWrongFailedMissingOrRepeatedAnswerFails(self) -> None:
        payloads, expected, records = self._writeAndAnswer(25)
        lines = [json.loads(raw) for raw in payloads.read_text(encoding="utf-8").splitlines()]
        wrong = dict(records[3], reply_base64=base64.b64encode(_answer(base64.b64decode(lines[3]["payload_base64"]), wrong=True)).decode("ascii"))
        failed = {"line": 5, "latency_ms": 9, "error": {"code": "dependency.error", "message": "unavailable", "retryable": True}}
        swapped = list(records)
        swapped[0] = dict(records[0], reply_base64=records[1]["reply_base64"])
        swapped[1] = dict(records[1], reply_base64=records[0]["reply_base64"])
        cases = {
            "swapped": swapped,
            "wrong": records[:3] + [wrong] + records[4:],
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
