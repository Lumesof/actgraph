#!/usr/bin/env python3
import argparse
import json
import os
import shutil
import signal
import site
import subprocess
import sys
import tempfile
import time
from collections import deque
from urllib.parse import quote, urlencode

def _addBazelSitePackagesToSysPath() -> str | None:
    candidates: list[str] = []

    runfiles_dir = os.environ.get("RUNFILES_DIR")
    if runfiles_dir:
        candidates.append(os.path.join(runfiles_dir, "_main", "bazel", "sql", "site_packages_site"))
        candidates.append(os.path.join(runfiles_dir, "bazel", "sql", "site_packages_site"))

    if sys.argv and sys.argv[0]:
        argv0 = os.path.abspath(sys.argv[0])
        candidates.append(argv0 + ".runfiles/_main/bazel/sql/site_packages_site")
        candidates.append(os.path.join(os.path.dirname(argv0), "site_packages_site"))

    this_dir = os.path.abspath(os.path.dirname(__file__))
    candidates.append(os.path.join(this_dir, "site_packages_site"))

    for candidate in candidates:
        if os.path.isdir(candidate):
            site.addsitedir(candidate)
            return candidate
    return None


_BAZEL_SITE_PACKAGES_DIR = _addBazelSitePackagesToSysPath()

from lumecode.base.python.gcp.secret_keeper import SecretKeeper


# =========================
# Common helpers
# =========================

DEV_PG_USER = "postgres"
DEV_PG_DATABASE = "devdb"
DEV_PG_PORT = 5432

DIALECT_COCKROACHDB = "cockroachdb"
DIALECT_POSTGRES = "postgres"
SUPPORTED_DIALECTS = (DIALECT_COCKROACHDB, DIALECT_POSTGRES)


def assertDialectMatchesMigInfo(dialect: str, migration_dir: str) -> str:
    """Validate --dialect against the dialect recorded in mig_info.json.

    Bazel cannot read file contents during analysis, so rules dispatch on a
    ``dialect`` attribute while ``mig_info.json`` remains the source of truth.
    This cross-check is what keeps the two from drifting: a schema whose
    ``mig_info.json`` says one thing and whose BUILD target says another fails
    the build here rather than silently generating for the wrong engine.
    """
    if dialect not in SUPPORTED_DIALECTS:
        print(
            f"ERROR: unsupported --dialect {dialect!r}; "
            f"expected one of {', '.join(SUPPORTED_DIALECTS)}.",
            file=sys.stderr,
        )
        sys.exit(2)

    mig_info_path = os.path.join(os.path.abspath(migration_dir), "mig_info.json")
    if not os.path.exists(mig_info_path):
        print(f"ERROR: mig_info.json not found at {mig_info_path}.", file=sys.stderr)
        sys.exit(2)

    try:
        with open(mig_info_path, "r", encoding="utf-8") as f:
            mig_info = json.load(f)
    except Exception as e:
        print(f"ERROR: failed to read {mig_info_path}: {e}", file=sys.stderr)
        sys.exit(2)

    recorded = mig_info.get("dialect")
    if not recorded:
        print(
            f"ERROR: {mig_info_path} does not declare a 'dialect' field.",
            file=sys.stderr,
        )
        sys.exit(2)

    if recorded != dialect:
        print(
            f"ERROR: dialect mismatch. The build target declares "
            f"dialect={dialect!r} but {mig_info_path} records "
            f"dialect={recorded!r}. Update whichever is wrong; they must agree.",
            file=sys.stderr,
        )
        sys.exit(2)

    return recorded


def assertDialectImplemented(dialect: str) -> None:
    """Guard the remote-apply path, which is CockroachDB Cloud specific.

    ``migapply`` resolves credentials through the ``crdb-password-<cluster>-
    <user>`` Secret Manager convention and a CockroachDB Cloud CA certificate.
    Nothing analogous exists for the in-cluster PostgreSQL deployment, which
    applies its migrations from inside the cluster instead.
    """
    if dialect == DIALECT_POSTGRES:
        print(
            "ERROR: 'migapply' targets CockroachDB Cloud and has no PostgreSQL "
            "equivalent. PostgreSQL schemas apply migrations in-cluster.",
            file=sys.stderr,
        )
        sys.exit(2)


def resolveAccessToken(varname: str | None) -> str | None:
    if not varname:
        return None
    val = os.environ.get(varname)
    if not val:
        print(f"ERROR: environment variable {varname!r} is not set or empty.", file=sys.stderr)
        sys.exit(1)
    return val


def buildDbUrl(
    cfg_path: str,
    access_token: str | None,
    caCertPath: str | None = None,
) -> str:
    try:
        with open(cfg_path, "r", encoding="utf-8") as f:
            conf = json.load(f)
    except Exception as e:
        print(f"Failed to read JSON config {cfg_path!r}: {e}", file=sys.stderr)
        sys.exit(1)

    if not isinstance(conf, dict):
        print(f"Config in {cfg_path!r} is not a JSON object.", file=sys.stderr)
        sys.exit(1)

    required = ["cluster", "host", "user", "port", "project", "ca_cert", "database"]
    missing = [k for k in required if not conf.get(k)]
    if missing:
        print(f"Config missing required keys: {', '.join(missing)}", file=sys.stderr)
        sys.exit(1)

    cluster  = conf["cluster"]
    host     = conf["host"]
    user     = conf["user"]
    port     = str(conf["port"])
    project  = conf["project"]
    ca_cert  = caCertPath or conf["ca_cert"]
    database = conf["database"]

    # Secret name convention: crdb-password-<cluster>-<user>
    secret_name = f"crdb-password-{cluster}-{user}"
    sc = SecretKeeper(project=project, access_token=access_token)
    try:
        password = sc.get(secret_name)
    except Exception as e:
        print(f"Failed to fetch secret {secret_name!r}: {e}", file=sys.stderr)
        sys.exit(1)

    # Encode only where necessary.
    auth_user = quote(user, safe="")
    auth_pass = quote(password, safe="")
    db_part   = quote(database, safe="")

    query = urlencode(
        {
            "sslmode": "verify-full",
            "sslrootcert": ca_cert,
        },
        quote_via=quote,
    )

    return f"postgresql://{auth_user}:{auth_pass}@{host}:{port}/{db_part}?{query}"


def ensureFileExists(path: str, description: str) -> str:
    ap = os.path.abspath(path)
    if not os.path.exists(ap):
        print(f"{description} not found: {ap}", file=sys.stderr)
        sys.exit(1)
    return ap


def ensurePostgresRoot(path: str | None) -> str:
    """Validate a relocatable PostgreSQL install tree.

    initdb resolves its template files through share/ relative to the binary,
    so the whole tree must be present, not just bin/postgres.
    """
    if not path:
        print(
            "ERROR: --postgres-root is required for the postgres dialect. The "
            "SQL toolchain exposes it as postgres_root_path; an empty value "
            "means the pinned CAS image ships no PostgreSQL.",
            file=sys.stderr,
        )
        sys.exit(2)
    ap = os.path.abspath(path)
    for rel in ("bin/initdb", "bin/postgres", "share"):
        if not os.path.exists(os.path.join(ap, rel)):
            print(
                f"ERROR: PostgreSQL root {ap!r} is missing {rel!r}; expected a "
                "relocatable install tree containing bin/, lib/ and share/.",
                file=sys.stderr,
            )
            sys.exit(2)
    return ap


def ensureDir(path: str) -> str:
    ap = os.path.abspath(path)
    os.makedirs(ap, exist_ok=True)
    return ap


def runAtlas(atlas_path: str, args: list[str], env: dict[str, str] | None = None) -> int:
    atlas_abs = os.path.abspath(atlas_path)
    if not os.path.exists(atlas_abs):
        print(f"Atlas binary not found at: {atlas_abs}", file=sys.stderr)
        sys.exit(127)
    if not os.access(atlas_abs, os.X_OK):
        print(f"Atlas binary is not executable: {atlas_abs}", file=sys.stderr)
        sys.exit(1)

    try:
        proc = subprocess.run([atlas_abs, *args], env=env, check=False)
        return proc.returncode
    except FileNotFoundError:
        print(f"Atlas binary not found at: {atlas_abs}", file=sys.stderr)
        return 127
    except Exception as e:
        print(f"Failed to execute Atlas: {e}", file=sys.stderr)
        return 1


def runAtlasCapture(atlas_path: str, args: list[str], env: dict[str, str] | None = None) -> tuple[int, str, str]:
    atlas_abs = os.path.abspath(atlas_path)
    if not os.path.exists(atlas_abs):
        return 127, "", f"Atlas binary not found at: {atlas_abs}"
    if not os.access(atlas_abs, os.X_OK):
        return 1, "", f"Atlas binary is not executable: {atlas_abs}"
    try:
        proc = subprocess.run(
            [atlas_abs, *args],
            env=env,
            check=False,
            capture_output=True,
            text=True,
        )
        return proc.returncode, proc.stdout or "", proc.stderr or ""
    except FileNotFoundError:
        return 127, "", f"Atlas binary not found at: {atlas_abs}"
    except Exception as e:
        return 1, "", f"Failed to execute Atlas: {e}"


# =========================
# Dev Cockroach launcher (for migdiff / create-orm)
# =========================

def _buildUdsUrl(socketDir: str, port: int, database: str = "defaultdb") -> str:
    return f"postgresql://root@/{database}?host={socketDir}&port={port}&sslmode=disable"


def _discoverUdsPort(socketDir: str) -> int | None:
    try:
        names = os.listdir(socketDir)
    except FileNotFoundError:
        return None

    prefix = ".s.PGSQL."
    for name in names:
        if not name.startswith(prefix):
            continue
        socketPath = os.path.join(socketDir, name)
        if not os.path.exists(socketPath):
            continue
        try:
            return int(name[len(prefix):])
        except ValueError:
            continue
    return None


def _waitForCrdbReady(
    cockroachPath: str,
    socketDir: str,
    timeoutSecs: float = 60.0,
    proc: subprocess.Popen | None = None,
) -> int | None:
    """Poll CockroachDB over UDS until it succeeds or times out."""
    deadline = time.time() + timeoutSecs
    while time.time() < deadline:
        # If the process has already exited, stop waiting and dump logs.
        if proc is not None and proc.poll() is not None:
            return None
        port = _discoverUdsPort(socketDir)
        if port is None:
            time.sleep(0.1)
            continue
        try:
            rc = subprocess.run(
                [cockroachPath, "sql", "--url", _buildUdsUrl(socketDir, port), "-e", "select 1"],
                check=False,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            ).returncode
            if rc == 0:
                return port
        except Exception:
            pass
        time.sleep(0.5)
    return None


def _tailFile(path: str, max_lines: int = 300) -> str:
    """Return the last max_lines of the file at path (best-effort)."""
    try:
        with open(path, "rb") as f:
            q = deque(maxlen=max_lines)
            for line in f:
                q.append(line)
        return b"".join(q).decode("utf-8", errors="replace")
    except Exception:
        return ""


def _launchDevCrdb(cockroach_path: str, store_size: str = "1GiB") -> tuple[subprocess.Popen | None, str | None]:
    """Start a disposable in-memory single-node CRDB exposed to clients over UDS."""
    cockroach = ensureFileExists(cockroach_path, "Cockroach binary")
    if not os.access(cockroach, os.X_OK):
        print(f"Cockroach binary is not executable: {cockroach}", file=sys.stderr)
        return None, None

    log_tmp = tempfile.NamedTemporaryFile(prefix="crdb-dev-", suffix=".log", delete=False)
    log_path = log_tmp.name
    log_tmp.close()
    socket_dir = tempfile.mkdtemp(prefix="crdb-dev-sock-")
    longest_socket_path = os.path.join(socket_dir, ".s.PGSQL.65535")
    if len(os.fsencode(longest_socket_path)) >= 108:
        shutil.rmtree(socket_dir, ignore_errors=True)
        os.unlink(log_path)
        print(f"CockroachDB UDS path is too long: {longest_socket_path}", file=sys.stderr)
        return None, None

    try:
        logf = open(log_path, "wb")
    except Exception as e:
        print(f"Failed to open dev DB log file {log_path!r}: {e}", file=sys.stderr)
        shutil.rmtree(socket_dir, ignore_errors=True)
        os.unlink(log_path)
        return None, None

    cmd = [
        cockroach, "start-single-node",
        "--insecure",
        "--listen-addr", "127.0.0.1:0",
        "--sql-addr", "127.0.0.1:0",
        "--http-addr", "127.0.0.1:0",
        "--advertise-addr", "127.0.0.1",
        "--socket-dir", socket_dir,
        "--store",       f"type=mem,size={store_size}",
    ]

    try:
        proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT)
        proc._crdb_log_file = logf          # type: ignore[attr-defined]
        proc._crdb_log_path = log_path      # type: ignore[attr-defined]
        proc._crdb_socket_dir = socket_dir  # type: ignore[attr-defined]
    except Exception as e:
        try:
            logf.close()
        except Exception:
            pass
        shutil.rmtree(socket_dir, ignore_errors=True)
        os.unlink(log_path)
        print(f"Failed to launch Cockroach dev instance: {e}", file=sys.stderr)
        return None, None

    sql_port = _waitForCrdbReady(cockroach, socket_dir, timeoutSecs=60.0, proc=proc)
    if sql_port is None:
        # Show tail + clean up
        try:
            try:
                proc._crdb_log_file.flush()   # type: ignore[attr-defined]
            except Exception:
                pass
            try:
                proc._crdb_log_file.close()   # type: ignore[attr-defined]
            except Exception:
                pass
            tail = _tailFile(log_path, max_lines=300)
            if tail:
                sys.stderr.write("\n--- cockroach (dev) last logs ---\n")
                sys.stderr.write(tail)
                sys.stderr.write("\n--- end logs ---\n")
        finally:
            _shutdownProc(proc)
        print("ERROR: timed out waiting for Cockroach dev DB to become ready", file=sys.stderr)
        return None, None

    dev_url = _buildUdsUrl(socket_dir, sql_port)
    return proc, dev_url


def _launchDevPostgres(postgres_root: str, store_size: str = "1GiB") -> tuple[subprocess.Popen | None, str | None]:
    """Start a disposable PostgreSQL instance exposed to clients over UDS.

    PostgreSQL has no equivalent of ``cockroach --store=type=mem``; it always
    wants a real data directory. A throwaway directory plus fsync disabled is
    the standard substitute and is what every embedded-Postgres harness does.

    The data directory deliberately lives under TMPDIR (TEST_TMPDIR under Bazel)
    rather than /dev/shm: a container's /dev/shm defaults to 64MB, which is far
    too small and fails in a confusing way.

    ``store_size`` is accepted for signature symmetry with _launchDevCrdb and is
    unused; PostgreSQL is bounded by the filesystem, not a configured store.
    """
    _ = store_size

    initdb_bin = os.path.join(postgres_root, "bin", "initdb")
    postgres_bin = os.path.join(postgres_root, "bin", "postgres")
    for path, label in ((initdb_bin, "initdb"), (postgres_bin, "postgres")):
        if not os.path.exists(path):
            print(f"PostgreSQL {label} not found at: {path}", file=sys.stderr)
            return None, None
        if not os.access(path, os.X_OK):
            print(f"PostgreSQL {label} is not executable: {path}", file=sys.stderr)
            return None, None

    base_dir = tempfile.mkdtemp(prefix="pg-dev-")
    pgdata = os.path.join(base_dir, "data")
    socket_dir = os.path.join(base_dir, "sock")
    os.makedirs(socket_dir, exist_ok=True)

    longest_socket_path = os.path.join(socket_dir, ".s.PGSQL.65535")
    if len(os.fsencode(longest_socket_path)) >= 108:
        shutil.rmtree(base_dir, ignore_errors=True)
        print(f"PostgreSQL UDS path is too long: {longest_socket_path}", file=sys.stderr)
        return None, None

    log_path = os.path.join(base_dir, "postgres.log")

    initdb_proc = subprocess.run(
        [initdb_bin, "-D", pgdata, "-U", DEV_PG_USER, "--no-sync", "-E", "UTF8"],
        check=False, capture_output=True, text=True,
    )
    if initdb_proc.returncode != 0:
        sys.stderr.write(initdb_proc.stderr or "")
        shutil.rmtree(base_dir, ignore_errors=True)
        print("ERROR: initdb failed", file=sys.stderr)
        return None, None

    try:
        logf = open(log_path, "wb")
    except Exception as e:
        shutil.rmtree(base_dir, ignore_errors=True)
        print(f"Failed to open dev DB log file {log_path!r}: {e}", file=sys.stderr)
        return None, None

    cmd = [
        postgres_bin,
        "-D", pgdata,
        "-k", socket_dir,
        "-c", "listen_addresses=",
        # Durability is pointless for a database that is deleted moments later,
        # and disabling it materially speeds up migration replay.
        "-c", "fsync=off",
        "-c", "full_page_writes=off",
        "-c", "synchronous_commit=off",
    ]

    try:
        proc = subprocess.Popen(cmd, stdout=logf, stderr=subprocess.STDOUT)
        proc._pg_log_file = logf         # type: ignore[attr-defined]
        proc._pg_base_dir = base_dir     # type: ignore[attr-defined]
        proc._pg_immediate_stop = True   # type: ignore[attr-defined]
    except Exception as e:
        try:
            logf.close()
        except Exception:
            pass
        shutil.rmtree(base_dir, ignore_errors=True)
        print(f"Failed to launch PostgreSQL dev instance: {e}", file=sys.stderr)
        return None, None

    if not _waitForPostgresReady(socket_dir, proc=proc, timeoutSecs=60.0):
        tail = _tailFile(log_path, max_lines=200)
        if tail:
            sys.stderr.write("\n--- postgres (dev) last logs ---\n")
            sys.stderr.write(tail)
            sys.stderr.write("\n--- end logs ---\n")
        _shutdownProc(proc)
        print("ERROR: timed out waiting for PostgreSQL dev DB to become ready", file=sys.stderr)
        return None, None

    if not _createPostgresDatabase(socket_dir, DEV_PG_DATABASE):
        _shutdownProc(proc)
        return None, None

    dev_url = _buildPostgresUdsUrl(socket_dir, DEV_PG_DATABASE)
    return proc, dev_url


def _buildPostgresUdsUrl(socketDir: str, database: str) -> str:
    """Build a libpq URL that reaches PostgreSQL over a Unix domain socket.

    The authority must be left empty. A hostname there (even ``localhost``)
    wins over the ``host=`` query parameter and Atlas dials TCP instead, which
    fails with "connect: connection refused". This mirrors _buildUdsUrl on the
    CockroachDB side.
    """
    return (
        f"postgresql://{DEV_PG_USER}@/{database}"
        f"?host={socketDir}&port={DEV_PG_PORT}&sslmode=disable"
    )


def _waitForPostgresReady(socketDir: str, proc: subprocess.Popen, timeoutSecs: float = 60.0) -> bool:
    """Poll PostgreSQL over UDS with psycopg until it accepts connections."""
    try:
        import psycopg
    except Exception as e:  # pragma: no cover - import guard
        print(f"psycopg is required to probe the PostgreSQL dev DB: {e}", file=sys.stderr)
        return False

    deadline = time.time() + timeoutSecs
    while time.time() < deadline:
        if proc.poll() is not None:
            return False
        try:
            with psycopg.connect(
                host=socketDir, dbname="postgres", user=DEV_PG_USER, connect_timeout=3
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
            return True
        except Exception:
            time.sleep(0.2)
    return False


def _createPostgresDatabase(socketDir: str, database: str) -> bool:
    """Create the dev database. PostgreSQL has no CREATE DATABASE IF NOT EXISTS."""
    try:
        import psycopg
    except Exception as e:  # pragma: no cover - import guard
        print(f"psycopg is required to create the PostgreSQL dev DB: {e}", file=sys.stderr)
        return False

    try:
        with psycopg.connect(
            host=socketDir, dbname="postgres", user=DEV_PG_USER, autocommit=True
        ) as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1 FROM pg_database WHERE datname = %s", (database,))
                if cur.fetchone() is None:
                    cur.execute(f'CREATE DATABASE "{database}"')
        return True
    except Exception as e:
        print(f"Failed to create PostgreSQL dev database {database!r}: {e}", file=sys.stderr)
        return False


def _shutdownProc(proc: subprocess.Popen | None) -> None:
    if proc is None:
        return
    try:
        if getattr(proc, "_pg_immediate_stop", False):
            # SIGQUIT is PostgreSQL's immediate shutdown. SIGTERM asks for a
            # smart shutdown, which waits for clients to disconnect and would
            # stall for the full timeout on a throwaway instance.
            proc.send_signal(signal.SIGQUIT)
        else:
            proc.terminate()
        try:
            proc.wait(timeout=5)
        except Exception:
            proc.kill()
    except Exception:
        pass

    pg_logf = getattr(proc, "_pg_log_file", None)
    if pg_logf is not None:
        try:
            pg_logf.close()
        except Exception:
            pass

    pg_base_dir = getattr(proc, "_pg_base_dir", None)
    if isinstance(pg_base_dir, str) and pg_base_dir:
        shutil.rmtree(pg_base_dir, ignore_errors=True)

    logf = getattr(proc, "_crdb_log_file", None)
    if logf is not None:
        try:
            logf.close()
        except Exception:
            pass

    log_path = getattr(proc, "_crdb_log_path", None)
    if isinstance(log_path, str) and log_path:
        try:
            os.unlink(log_path)
        except Exception:
            pass

    socket_dir = getattr(proc, "_crdb_socket_dir", None)
    if isinstance(socket_dir, str) and socket_dir:
        shutil.rmtree(socket_dir, ignore_errors=True)


# =========================
# Atlas apply helper (shared)
# =========================

def _atlasApplyWithRetries(
    atlas_path: str,
    migration_dir: str,
    db_url: str,
    env: dict[str, str],
    dialect: str = DIALECT_COCKROACHDB,
) -> tuple[int, str, str]:
    """Apply all migrations in migration_dir to db_url using Atlas.

    CockroachDB cannot run Atlas' transactional DDL, so it applies with
    ``--tx-mode=none`` and retries the transient "unexpected transaction status
    idle" error it intermittently raises. PostgreSQL has neither problem, and
    applying transactionally is strictly better there: a failure rolls back
    instead of leaving the schema half-migrated.

    Returns (rc, stdout, stderr).
    """
    args = [
        "migrate", "apply",
        "--dir", f"file://{os.path.abspath(migration_dir)}",
        "--url", db_url,
    ]
    if dialect == DIALECT_COCKROACHDB:
        args.append("--tx-mode=none")

    def _applyOnce() -> tuple[int, str, str]:
        return runAtlasCapture(atlas_path, args, env)

    def _isIdleErr(s: str) -> bool:
        return "unexpected transaction status idle" in (s or "").lower()

    rc, out, err = _applyOnce()
    if dialect == DIALECT_COCKROACHDB and rc != 0 and _isIdleErr(err):
        time.sleep(0.3)  # small backoff to let CRDB settle
        rc, out, err = _applyOnce()
    return rc, out, err


# =========================
# Subcommands
# =========================

def cmdDbinfo(ns: argparse.Namespace) -> int:
    access_token = resolveAccessToken(ns.access_token_var)
    uri = buildDbUrl(ns.db_config, access_token)
    print(uri)
    return 0


def _copyTreeFlat(src_dir: str, dst_dir: str) -> None:
    """Copy files from src_dir into dst_dir (non-recursive). Ensures outputs are writable."""
    try:
        for name in os.listdir(src_dir):
            src = os.path.join(src_dir, name)
            if not os.path.isfile(src):
                continue
            dst = os.path.join(dst_dir, name)
            # Don’t preserve RO metadata.
            with open(src, "rb") as rf, open(dst, "wb", opener=lambda p, f: os.open(p, f, 0o644)) as wf:
                import shutil as _sh
                _sh.copyfileobj(rf, wf)
            # Belt & suspenders
            try:
                os.chmod(dst, 0o644)
            except Exception:
                pass
    except FileNotFoundError:
        pass


def _asFileUrl(p: str) -> str:
    ap = os.path.abspath(p)
    if os.name == "nt":
        return "file:///" + ap.replace("\\", "/")
    # POSIX: ensure exactly three slashes after scheme
    return "file:///" + ap.lstrip("/")


def cmdMigdiff(ns: argparse.Namespace) -> int:
    """
    Generate the next migration using Atlas *migrate diff* with a disposable dev Cockroach.
    Modes supported:
      A) Single source file (SQL or HCL): --schema <file>
      B) Multi-file HCL via config:       --atlas-config <cfg> --env <name>

    Steps:
      1) Copy existing migrations (and atlas.sum) from --migration-in -> --migration-out
      2) Launch cockroach (--cockroach-path)
      3) atlas migrate diff using either --to file://<schema> OR --config/--env
      4) Find newest *.sql in --migration-out
      5) Write it to --out-sql (if provided) and manifest to --out-json (if provided)
    """
    atlas_path      = ensureFileExists(ns.atlas_path, "Atlas binary")
    cockroach_path  = (
        ensureFileExists(ns.cockroach_path, "Cockroach binary")
        if ns.dialect != DIALECT_POSTGRES
        else ""
    )

    schema_path = None
    if ns.schema:
        schema_path = ensureFileExists(ns.schema, "Schema file")

    mig_in          = os.path.abspath(ns.migration_in)
    mig_out         = ensureDir(ns.migration_out)

    assertDialectMatchesMigInfo(ns.dialect, mig_in)

    atlas_cfg_path  = os.path.abspath(ns.atlas_config) if ns.atlas_config else None
    env_name        = ns.env

    # 1) Seed the writable migration_out from migration_in (flat copy, includes atlas.sum and *.sql)
    _copyTreeFlat(mig_in, mig_out)

    proc = None
    try:
        # 2) Launch a disposable dev database for this dialect
        if ns.dialect == DIALECT_POSTGRES:
            proc, dev_url = _launchDevPostgres(ensurePostgresRoot(ns.postgres_root))
        else:
            proc, dev_url = _launchDevCrdb(cockroach_path)
        if proc is None or not dev_url:
            return 1

        # 3) Run migrate diff targeting the writable directory
        atlas_args = ["migrate", "diff",
                      "--dev-url", dev_url,
                      "--dir", f"file://{mig_out}"]

        if atlas_cfg_path:
            if not env_name:
                print("--env is required when --atlas-config is provided.", file=sys.stderr)
                return 2
            if not os.path.exists(atlas_cfg_path):
                print(f"Atlas config not found: {atlas_cfg_path}", file=sys.stderr)
                return 2
            atlas_args += ["--config", _asFileUrl(atlas_cfg_path), "--env", env_name]
        else:
            if not schema_path:
                print("Either --schema (SQL/HCL) or --atlas-config+--env must be provided.", file=sys.stderr)
                return 2
            atlas_args += ["--to",  f"file://{schema_path}"]

        rc, out, err = runAtlasCapture(atlas_path, atlas_args, os.environ.copy())
        if rc != 0:
            if err:
                sys.stderr.write(err)
            return rc

        # 4) Find newest *.sql in migration_out
        try:
            entries = [os.path.join(mig_out, e) for e in os.listdir(mig_out)]
            sqls = [p for p in entries if p.endswith(".sql")]
            if not sqls:
                newest = None
            else:
                newest = max(sqls, key=lambda p: os.stat(p).st_mtime)
        except Exception as e:
            print(f"Failed to scan generated migrations in {mig_out!r}: {e}", file=sys.stderr)
            return 1

        # 5) Emit outputs
        if newest:
            if ns.out_sql:
                os.makedirs(os.path.dirname(os.path.abspath(ns.out_sql)), exist_ok=True)
                with open(newest, "r", encoding="utf-8") as src, open(ns.out_sql, "w", encoding="utf-8") as dst:
                    dst.write(src.read())
        else:
            # No new migration: still produce an out_sql file with a comment if requested.
            if ns.out_sql:
                os.makedirs(os.path.dirname(os.path.abspath(ns.out_sql)), exist_ok=True)
                with open(ns.out_sql, "w", encoding="utf-8") as dst:
                    dst.write("-- No changes\n")

        if ns.out_json:
            payload = {
                "migration_dir": mig_out,
                "new_migration": newest if newest else "",
                "status": "ok" if rc == 0 else "error",
            }
            os.makedirs(os.path.dirname(os.path.abspath(ns.out_json)), exist_ok=True)
            with open(ns.out_json, "w", encoding="utf-8") as f:
                json.dump(payload, f)
                f.write("\n")

        return 0

    finally:
        _shutdownProc(proc)


def cmdMigapply(ns: argparse.Namespace) -> int:
    access_token = resolveAccessToken(ns.access_token_var)
    caCertPath = (
        ensureFileExists(ns.ca_cert, "CA certificate")
        if ns.ca_cert
        else None
    )
    db_url = buildDbUrl(ns.db_info, access_token, caCertPath)
    mig_dir = ensureFileExists(ns.migration_dir, "Migration dir")

    assertDialectMatchesMigInfo(ns.dialect, mig_dir)
    assertDialectImplemented(ns.dialect)

    env = os.environ.copy()

    rc_apply, out_apply, err_apply = _atlasApplyWithRetries(ns.atlas_path, mig_dir, db_url, env)
    if rc_apply != 0:
        if err_apply:
            sys.stderr.write(err_apply)
        return rc_apply

    rc_status, status_out, status_err = runAtlasCapture(
        ns.atlas_path,
        ["migrate", "status",
         "--dir", f"file://{mig_dir}",
         "--url", db_url],
        env
    )
    if rc_status != 0:
        if status_err:
            sys.stderr.write(status_err)
        return rc_status

    if ns.out_json:
        payload = {"migration_dir": os.path.abspath(mig_dir), "status": "ok", "status_output": status_out.strip()}
        try:
            os.makedirs(os.path.dirname(os.path.abspath(ns.out_json)), exist_ok=True)
            with open(ns.out_json, "w", encoding="utf-8") as f:
                json.dump(payload, f); f.write("\n")
        except Exception as e:
            print(f"Failed to write JSON to {ns.out_json!r}: {e}", file=sys.stderr)
            return 1
    return 0


def _generateSqlalchemyModels(db_url: str, out_py: str) -> int:
    """
    Generate SQLAlchemy ORM models using sqlacodegen (invoked via module).
    Returns process return code (0 == success).
    """
    out_abs = os.path.abspath(out_py)
    os.makedirs(os.path.dirname(out_abs), exist_ok=True)

    # Prefer module invocation to avoid PATH issues with the console script.
    cmd = [sys.executable, "-m", "sqlacodegen", db_url, "--outfile", out_abs]
    env = os.environ.copy()
    if _BAZEL_SITE_PACKAGES_DIR:
        current_python_path = env.get("PYTHONPATH", "")
        if current_python_path:
            env["PYTHONPATH"] = f"{_BAZEL_SITE_PACKAGES_DIR}{os.pathsep}{current_python_path}"
        else:
            env["PYTHONPATH"] = _BAZEL_SITE_PACKAGES_DIR
    try:
        rc = subprocess.run(cmd, env=env, check=False).returncode
    except Exception as e:
        print(f"Failed to execute sqlacodegen: {e}", file=sys.stderr)
        return 1

    if rc != 0:
        print(
            "sqlacodegen failed. Ensure it is installed for this interpreter (e.g., 'python -m pip install sqlacodegen').",
            file=sys.stderr,
        )
    return rc


def _forceNonNativeEnumsInFile(py_path: str) -> None:
    """
    Post-process a generated ORM file and add 'native_enum=False' to every Enum(...) or ENUM(...)
    call that doesn't already specify it. Handles calls that span multiple lines.
    """
    try:
        with open(py_path, "r", encoding="utf-8") as f:
            src = f.read()
    except Exception as e:
        print(f"WARNING: could not read generated ORM file {py_path!r}: {e}", file=sys.stderr)
        return

    def _patch_all(text: str, token: str) -> str:
        i = 0
        out = []
        n = len(text)
        tlen = len(token)
        while i < n:
            j = text.find(token, i)
            if j == -1:
                out.append(text[i:])
                break
            out.append(text[i:j])
            # find matching closing paren for this call
            k = j + tlen
            depth = 1  # already saw the '(' in token
            while k < n and depth > 0:
                ch = text[k]
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                k += 1
            # slice is [j, k)
            call = text[j:k]
            if "native_enum" not in call:
                call = call[:-1].rstrip() + ", native_enum=False)"
            out.append(call)
            i = k
        return "".join(out)

    before = src
    # Patch common spellings emitted by sqlacodegen
    src = _patch_all(src, "Enum(")
    src = _patch_all(src, "ENUM(")  # e.g., sqlalchemy.dialects.postgresql.ENUM(
    # Also catch fully-qualified 'postgresql.ENUM(' if not already matched
    src = _patch_all(src, "postgresql.ENUM(")

    if src != before:
        try:
            with open(py_path, "w", encoding="utf-8") as f:
                f.write(src)
        except Exception as e:
            print(f"WARNING: failed to write patched ORM file {py_path!r}: {e}", file=sys.stderr)


def cmdCreateOrm(ns: argparse.Namespace) -> int:
    """
    create-orm:
      1) Launch a disposable in-memory CockroachDB single node (default 1GiB, overridable).
      2) Apply all migrations from --migration-dir to that DB via Atlas.
      3) Generate SQLAlchemy ORM models into --out-py using sqlacodegen.
      4) Post-process the file to force Enum(..., native_enum=False).
    """
    atlas_path     = ensureFileExists(ns.atlas_path, "Atlas binary")
    mig_dir        = ensureFileExists(ns.migration_dir, "Migration dir")
    out_py         = ns.out_py
    mem_size       = ns.mem_size
    dialect        = ns.dialect

    assertDialectMatchesMigInfo(dialect, mig_dir)

    proc = None
    try:
        # 1) Launch a disposable dev database for this dialect
        if dialect == DIALECT_POSTGRES:
            postgres_root = ensurePostgresRoot(ns.postgres_root)
            proc, dev_url = _launchDevPostgres(postgres_root, store_size=mem_size)
        else:
            cockroach_path = ensureFileExists(ns.cockroach_path, "Cockroach binary")
            proc, dev_url = _launchDevCrdb(cockroach_path, store_size=mem_size)
        if proc is None or not dev_url:
            return 1

        # 2) Apply migrations using the shared helper
        env = os.environ.copy()
        rc_apply, _, err_apply = _atlasApplyWithRetries(
            atlas_path, mig_dir, dev_url, env, dialect=dialect
        )
        if rc_apply != 0:
            if err_apply:
                sys.stderr.write(err_apply)
            return rc_apply

        # 3) Generate ORM models into out_py
        if dialect == DIALECT_POSTGRES:
            from bazel.sql.pg_codegen import generatePostgresModels

            codegen_url = dev_url.replace("postgresql://", "postgresql+psycopg://", 1)
            return generatePostgresModels(codegen_url, out_py)

        codegen_url = dev_url.replace("postgresql://", "cockroachdb+psycopg://", 1)
        rc_codegen = _generateSqlalchemyModels(codegen_url, out_py)
        if rc_codegen != 0:
            return rc_codegen

        # 4) Force non-native enums in the generated file
        _forceNonNativeEnumsInFile(out_py)

        # Convenience: print absolute path to the generated file
        print(os.path.abspath(out_py))
        return 0

    finally:
        _shutdownProc(proc)


# =========================
# CLI
# =========================

def main() -> None:
    parser = argparse.ArgumentParser(
        prog="sql_tool",
        description="SQL helper: build CRDB URI, diff/apply migrations via Atlas.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    # dbinfo
    p_db = sub.add_parser("dbinfo", help="Print CRDB connection URI from JSON config.")
    p_db.add_argument("--db-config", required=True, help="Path to JSON with cluster,host,user,port,project,ca_cert,database.")
    p_db.add_argument("--access-token-var", default=None, help="Name of env var that holds the OAuth2 access token (optional).")
    p_db.set_defaults(func=cmdDbinfo)

    # migdiff (supports single SQL/HCL via --schema OR multi-file HCL via --atlas-config/--env)
    p_diff = sub.add_parser("migdiff", help="Generate next migration using Atlas (migrate diff) against a disposable local dev Cockroach.")
    p_diff.add_argument("--atlas-path", required=True, help="Path to Atlas binary.")
    p_diff.add_argument("--cockroach-path", required=False, help="Path to cockroach binary (used to launch a local dev node; cockroachdb dialect only).")
    p_diff.add_argument("--postgres-root", required=False, help="Path to a relocatable PostgreSQL install tree (postgres dialect only).")
    p_diff.add_argument("--schema", required=False, help="Path to desired final schema file (single SQL or single HCL).")
    p_diff.add_argument("--atlas-config", required=False, help="Path to Atlas HCL config that defines an env with src (multi-file HCL).")
    p_diff.add_argument("--env", required=False, help="Env name in the Atlas config (required with --atlas-config).")
    # New model: read-only source dir and writable output dir
    p_diff.add_argument("--migration-in", required=True, help="Path to existing migrations dir (source tree, may contain atlas.sum and *.sql).")
    p_diff.add_argument("--migration-out", required=True, help="Path to writable migrations dir (Bazel tree artifact).")
    p_diff.add_argument("--out-sql", required=False, help="Path to write the generated migration SQL.")
    p_diff.add_argument("--out-json", required=False, help="Path to write a small manifest JSON.")
    p_diff.add_argument("--dialect", default="cockroachdb", choices=list(SUPPORTED_DIALECTS), help="Dialect declared by the build target. Cross-checked against the 'dialect' field in mig_info.json.")
    p_diff.set_defaults(func=cmdMigdiff)

    # migapply (applies to target DB)
    p_apply = sub.add_parser("migapply", help="Apply pending migrations from a dir using Atlas.")
    p_apply.add_argument("--atlas-path", required=True, help="Path to Atlas binary.")
    p_apply.add_argument("--migration-dir", required=True, help="Path to migration dir.")
    p_apply.add_argument("--db-info", required=True, help="Path to DB config JSON (same format as --db-config).")
    p_apply.add_argument(
        "--ca-cert",
        required=False,
        help=(
            "Resolved CA certificate path overriding the path stored in DB "
            "config JSON."
        ),
    )
    p_apply.add_argument("--access-token-var", default=None, help="Name of env var that holds the OAuth2 access token (optional).")
    p_apply.add_argument("--out-json", required=False, help="Path to write a small result JSON.")
    p_apply.add_argument("--dialect", default="cockroachdb", choices=list(SUPPORTED_DIALECTS), help="Dialect declared by the build target. Cross-checked against the 'dialect' field in mig_info.json.")
    p_apply.set_defaults(func=cmdMigapply)

    # create-orm (apply migrations to a disposable DB and emit SQLAlchemy models)
    p_orm = sub.add_parser("create-orm", help="Launch dev Cockroach, apply migrations via Atlas, and generate SQLAlchemy ORM models.")
    p_orm.add_argument("--atlas-path", required=True, help="Path to Atlas binary.")
    p_orm.add_argument("--cockroach-path", required=False, help="Path to cockroach binary (cockroachdb dialect only).")
    p_orm.add_argument("--postgres-root", required=False, help="Path to a relocatable PostgreSQL install tree (postgres dialect only).")
    p_orm.add_argument("--migration-dir", required=True, help="Path to migration dir (used with Atlas).")
    p_orm.add_argument("--out-py", required=True, help="Path to write generated SQLAlchemy models (e.g., models.py).")
    p_orm.add_argument("--mem-size", default="1GiB", help="In-memory store size for Cockroach (e.g., 512MiB, 1GiB, 2GiB).")
    p_orm.add_argument("--dialect", default="cockroachdb", choices=list(SUPPORTED_DIALECTS), help="Dialect declared by the build target. Cross-checked against the 'dialect' field in mig_info.json.")
    p_orm.set_defaults(func=cmdCreateOrm)

    ns = parser.parse_args()
    rc = ns.func(ns)
    sys.exit(rc)


if __name__ == "__main__":
    main()
