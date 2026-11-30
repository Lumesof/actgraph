"""The doc_search terminal chat (APP_DESIGN.md section 6).

    bazel run //lumecode/test_apps/doc_search/frontend:doc_search_frontend -- --config doc_search.json

`--config` is the local config file (`frontend_config.py`). `lumectl` must be
on `PATH`, or named with `--lumectl`, and signed in; deploying needs gcloud
signed in as the user (`gcloud auth login`) for the progress database's
migrations; `/reset` uses the same gcloud identity for the database and the
app's bucket (`storageBucket`). Logs go to `--log_file`, not the terminal
the chat draws on.
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import tempfile
from typing import Optional

import httpx
from python.runfiles import Runfiles

from lumecode.test_apps.doc_search.frontend.doc_search_app import DocSearchApp
from lumecode.test_apps.doc_search.frontend.frontend_config import ConfigError, loadConfig
from lumecode.test_apps.doc_search.frontend.lumectl_access import Lumectl
from lumecode.test_apps.doc_search.frontend.progress_db_migrations import (
    async_gcloudCredentials,
    cloudSqlConnectionFactory,
    gcloudAccountForDbUser,
    loadMigrations,
)
from lumecode.test_apps.doc_search.frontend.reset import AppReset
from lumecode.test_apps.doc_search.frontend.startup import Startup

_ATLAS_SUM_RUNFILE = "_main/lumecode/crdb/schemas/doc_search_db/migrations/atlas.sum"


def parseArgs(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Chat with the doc_search app, deploying it first if needed.")
    parser.add_argument("--config", required=True, help="The front end's JSON config file.")
    parser.add_argument("--lumectl", default="lumectl", help="The lumectl executable (default: lumectl on PATH).")
    parser.add_argument(
        "--migrations_dir",
        default="",
        help="The progress database's migrations (default: the ones in this binary's runfiles).",
    )
    parser.add_argument(
        "--log_file",
        default=os.path.join(tempfile.gettempdir(), "doc_search_frontend.log"),
        help="Where the front end logs.",
    )
    args = parser.parse_args(argv)
    # `bazel run` starts the binary in its runfiles; a relative path names the caller's directory.
    callerDir = os.environ.get("BUILD_WORKING_DIRECTORY", os.getcwd())
    args.config = os.path.join(callerDir, args.config)
    if args.migrations_dir:
        args.migrations_dir = os.path.join(callerDir, args.migrations_dir)
    else:
        atlasSum = Runfiles.Create().Rlocation(_ATLAS_SUM_RUNFILE)
        if not atlasSum or not os.path.exists(atlasSum):
            parser.error("the progress database's migrations are not in the runfiles; pass --migrations_dir")
        args.migrations_dir = os.path.dirname(atlasSum)
    return args


def main(argv: Optional[list[str]] = None) -> int:
    args = parseArgs(argv)
    logging.basicConfig(
        filename=args.log_file,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    try:
        config = loadConfig(args.config)
    except ConfigError as exc:
        print(f"doc_search: {exc}", file=sys.stderr)
        return 2
    lumectl = Lumectl(args.lumectl)
    connectDatabase = cloudSqlConnectionFactory(config.progressDatabase)
    startup = Startup(
        config,
        lumectl=lumectl,
        connectDatabase=connectDatabase,
        migrations=loadMigrations(args.migrations_dir),
    )

    async def async_userToken() -> str:
        # The user's own gcloud identity, as the migrations use; never Application Default Credentials.
        credentials = await async_gcloudCredentials(gcloudAccountForDbUser(config.progressDatabase.dbUser))
        return credentials.token

    reset = AppReset(
        config,
        lumectl=lumectl,
        connectDatabase=connectDatabase,
        gcsClient=httpx.AsyncClient(trust_env=False),
        token=async_userToken,
    )
    DocSearchApp(startup.async_connect, reset=reset).run()
    return 0


if __name__ == "__main__":
    sys.exit(main())
