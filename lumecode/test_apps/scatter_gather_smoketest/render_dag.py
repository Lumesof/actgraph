"""Print the scatter-gather smoke DAG as the JSON `lumectl jobs submit --dag-file` takes.

The DAG is the app's own (`smoke_flow.buildSyncDag`), on the four operator
images given, each pinned by digest (`@sha256:<digest>`), as the SDK requires.
The SDK qualification run (`lumecode/test_apps/sdk_qualification/qualify.sh`)
renders it once per run and submits it through lumectl.

    render_dag --entrypoint-image <ref> --lcm-image <ref> --gcd-image <ref> \\
        --product-image <ref> [--out <file>]

Exits 2 for an image the SDK refuses.
"""

from __future__ import annotations

import argparse
import sys

from google.protobuf import json_format

from lumecode.test_apps.scatter_gather_smoketest.smoke_flow import buildSyncDag


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="render_dag", description="Print the scatter-gather smoke DAG as JSON.")
    parser.add_argument("--entrypoint-image", required=True)
    parser.add_argument("--lcm-image", required=True)
    parser.add_argument("--gcd-image", required=True)
    parser.add_argument("--product-image", required=True)
    parser.add_argument("--out", default="-", help="The file to write; - (the default) is stdout.")
    return parser


def renderDagJson(args: argparse.Namespace) -> str:
    """The DAG's JSON; `ValueError` for an image the SDK refuses."""
    dag = buildSyncDag(
        entrypointImage=args.entrypoint_image.strip(),
        lcmImage=args.lcm_image.strip(),
        gcdImage=args.gcd_image.strip(),
        productImage=args.product_image.strip(),
    )
    return json_format.MessageToJson(dag)


def main(argv: list[str] | None = None) -> int:
    args = buildParser().parse_args(argv)
    try:
        text = renderDagJson(args)
    except ValueError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 2
    if args.out == "-":
        sys.stdout.write(f"{text}\n")
    else:
        with open(args.out, "w", encoding="utf-8") as handle:
            handle.write(f"{text}\n")
    return 0


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
