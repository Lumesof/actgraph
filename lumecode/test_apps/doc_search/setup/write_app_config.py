"""Writes the doc_search front end's config and DAG for one deployment.

    bazel run //lumecode/test_apps/doc_search/setup:write_app_config -- --out_dir <dir> --images_file <dir>/images.txt ...

`doc_search_setup.sh up` runs it last, with what it made: the operators'
pushed images (`images.txt`, one `<operator> <image>@<digest>` per line, the
operator named as in `doc_search_flow`), the Cloud SQL instance, the bucket,
the workload connection and the two IAM database users. It writes
`doc_search_dag.json`, the DAG as protobuf JSON with each operator's image and
init args, and `doc_search.json`, the front end's config (`frontend_config.py`)
naming that DAG file and the bucket (`storageBucket`, which `/reset` empties). Every operator runs on the one workload connection, so
its database user is the progress database's only read/write user.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Optional

from google.protobuf import json_format

from lumecode.test_apps.doc_search import doc_search_flow
from lumecode.test_apps.doc_search.frontend.frontend_config import parseConfig

CONFIG_FILE = "doc_search.json"
DAG_FILE = "doc_search_dag.json"
# chat's Gemini model and its Vertex AI location. The chat model is served from
# `global`: in the 2026-11-28 run Vertex AI answered 404 ("Publisher model ...
# was not found or your project does not have access to it") for chat models in
# `us-central1`, and the same model worked from `global`. The embeddings stay in
# the deployment's region (`--region`), where `text-embedding-005` works.
DEFAULT_CHAT_MODEL = "gemini-3.8-flash"
DEFAULT_CHAT_REGION = "global"
DEFAULT_EMBEDDING_MODEL = "text-embedding-005"


def parseArgs(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Write the doc_search front end's config and DAG.")
    parser.add_argument("--out_dir", required=True, help="Where to write doc_search.json and doc_search_dag.json.")
    parser.add_argument("--images_file", required=True, help="One '<operator> <image>@<digest>' per line.")
    parser.add_argument("--project", required=True, help="The Google Cloud project.")
    parser.add_argument(
        "--region", required=True, help="The region of the resources and of the embeddings' Vertex AI location."
    )
    parser.add_argument("--app_id", required=True, help="The job's app id.")
    parser.add_argument("--cluster", required=True, help="The lumesof cluster the job runs on.")
    parser.add_argument("--cloud_sql_instance", required=True, help="The instance's connection name, P:R:I.")
    parser.add_argument("--database", required=True, help="The progress database.")
    parser.add_argument("--bucket", required=True, help="The bucket's name, without gs://.")
    parser.add_argument("--connection_id", required=True, help="The workload connection's id.")
    parser.add_argument("--connection_db_user", required=True, help="The workload connection's IAM database user.")
    parser.add_argument("--caller_db_user", required=True, help="The user's own IAM database user.")
    parser.add_argument("--chat_model", default=DEFAULT_CHAT_MODEL, help="chat's Gemini model.")
    parser.add_argument(
        "--chat_region",
        default=DEFAULT_CHAT_REGION,
        help="chat's Vertex AI location (default global), separate from --region.",
    )
    parser.add_argument("--embedding_model", default=DEFAULT_EMBEDDING_MODEL, help="The embedding model.")
    args = parser.parse_args(argv)
    # `bazel run` starts the binary in its runfiles; a relative path names the caller's directory.
    callerDir = os.environ.get("BUILD_WORKING_DIRECTORY", os.getcwd())
    args.out_dir = os.path.join(callerDir, args.out_dir)
    args.images_file = os.path.join(callerDir, args.images_file)
    return args


def readImages(path: str) -> dict[str, str]:
    """`images.txt`: each operator's image reference, by its name in the graph."""

    images: dict[str, str] = {}
    with open(path, encoding="utf-8") as handle:
        for number, line in enumerate(handle, start=1):
            fields = line.split()
            if not fields:
                continue
            if len(fields) != 2:
                raise ValueError(f"{path}:{number}: expected '<operator> <image>', got {line.strip()!r}")
            operator, image = fields
            if operator not in doc_search_flow.OPERATORS:
                raise ValueError(f"{path}:{number}: unknown operator {operator!r}")
            if "@sha256:" not in image:
                raise ValueError(f"{path}:{number}: image {image!r} is not pinned to a digest")
            images[operator] = image
    return images


def initArgs(args: argparse.Namespace) -> dict[str, dict[str, str]]:
    """Each operator's init args: its connection, and the database, bucket and models it uses."""

    database = {
        "connection_id": args.connection_id,
        "cloud_sql_instance": args.cloud_sql_instance,
        "database": args.database,
        "db_user": args.connection_db_user,
    }
    bucket = {"connection_id": args.connection_id, "bucket": args.bucket}
    vertex = {"project": args.project, "location": args.region, "embedding_model": args.embedding_model}
    return {
        doc_search_flow.CHAT: {
            "connection_id": args.connection_id,
            "project": args.project,
            "region": args.chat_region,
            "model": args.chat_model,
        },
        doc_search_flow.INDEX_TOOL: dict(database),
        doc_search_flow.STATUS_TOOL: dict(database),
        doc_search_flow.FRONTIER: dict(database),
        doc_search_flow.FETCH: dict(bucket),
        doc_search_flow.EXTRACT: dict(bucket),
        doc_search_flow.EMBED: {**database, **vertex, "bucket": args.bucket},
        doc_search_flow.SEARCH_TOOL: {**bucket, **vertex},
    }


def frontendConfig(args: argparse.Namespace) -> dict:
    return {
        "cluster": args.cluster,
        "provider": "lumesof",
        "appId": args.app_id,
        "dagFile": DAG_FILE,
        # The bucket `/reset` empties of the app's objects.
        "storageBucket": args.bucket,
        "progressDatabase": {
            "cloudSqlInstance": args.cloud_sql_instance,
            "database": args.database,
            "dbUser": args.caller_db_user,
            "readWriteDbUsers": [args.connection_db_user],
            "readDbUsers": [],
        },
    }


def writeAppConfig(args: argparse.Namespace) -> tuple[str, str]:
    """Writes the DAG and the config into `args.out_dir`; returns their paths."""

    dag = doc_search_flow.buildDag(images=readImages(args.images_file), initArgs=initArgs(args))
    config = frontendConfig(args)
    # The front end's own parser: a config it would refuse is never written.
    parseConfig(config, baseDir=args.out_dir)
    os.makedirs(args.out_dir, exist_ok=True)
    dagPath = os.path.join(args.out_dir, DAG_FILE)
    configPath = os.path.join(args.out_dir, CONFIG_FILE)
    _writeText(dagPath, json_format.MessageToJson(dag) + "\n")
    _writeText(configPath, json.dumps(config, indent=2) + "\n")
    return dagPath, configPath


def _writeText(path: str, text: str) -> None:
    partial = f"{path}.partial"
    with open(partial, "w", encoding="utf-8") as handle:
        handle.write(text)
    os.replace(partial, path)


def main(argv: Optional[list[str]] = None) -> int:
    args = parseArgs(argv)
    try:
        dagPath, configPath = writeAppConfig(args)
    except (OSError, ValueError) as exc:
        print(f"write_app_config: {exc}", file=sys.stderr)
        return 1
    print(f"wrote {configPath} and {dagPath}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
