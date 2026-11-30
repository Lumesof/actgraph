from __future__ import annotations

import argparse
import logging
import os
import re
import signal
import socket
import threading
import shutil
import tempfile
import time
from types import ModuleType
from typing import Any, Callable

from python.runfiles import Runfiles

from lumecode.base.python.net.target_parser import NetTarget

# sql_runtime_tools is split by dialect, so the runfile prefix differs between
# a CockroachDB-backed schema and a PostgreSQL-backed one. Probe both; the
# generated database class knows which engine it actually needs.
ATLAS_RUNFILES = (
    "_main/bazel/sql/sql_runtime_tools_atlas",
    "_main/bazel/sql/sql_runtime_tools_postgres_atlas",
)
COCKROACH_RUNFILE = "_main/bazel/sql/sql_runtime_tools_cockroach"
POSTGRES_ROOT_RUNFILE = "_main/bazel/sql/sql_runtime_tools_postgres_postgres"

logger = logging.getLogger(__name__)


class InmemoryDbServerRuntime:
    def __init__(
        self,
        *,
        bindTarget: str,
        internalSocketDir: str | None,
        database: str,
        sqlPort: int,
        storeSize: str,
        generatedModule: ModuleType,
        generatedClassName: str,
        runfilesInstance: Runfiles | None = None,
        sleepFn: Callable[[float], None] = time.sleep,
        dbClass: type[object] | None = None,
    ) -> None:
        if not bindTarget:
            raise RuntimeError("bindTarget must be a non-empty string")
        self._internalSocketDir = internalSocketDir
        self._database = self._validateDatabaseName(database)
        self._sqlPort = sqlPort
        self._storeSize = storeSize
        self._generatedModule = generatedModule
        self._generatedClassName = generatedClassName
        self._runfiles = runfilesInstance or Runfiles.Create()
        self._sleepFn = sleepFn

        _parsed = NetTarget.parseTarget(bindTarget)
        if _parsed.getPath() is not None:
            self._socketDir: str | None = _parsed.getPath()
            self._tcpHost: str | None = None
            self._tcpPort: int | None = None
        else:
            self._socketDir = None
            self._tcpHost = _parsed.getHost()
            self._tcpPort = _parsed.getPort()

        self._atlasBin = self._resolveFirstRunfile(ATLAS_RUNFILES, required=True)
        # Exactly one engine is present, depending on the schema's dialect. The
        # generated class ignores the one it does not use and falls back to the
        # absolute CAS path baked into it at build time.
        self._cockroachBin = self._resolveRunfile(COCKROACH_RUNFILE, required=False)
        self._postgresRoot = self._resolveRunfile(POSTGRES_ROOT_RUNFILE, required=False)

        if dbClass is not None:
            self._dbClass = dbClass
        else:
            self._dbClass = getattr(self._generatedModule, self._generatedClassName)

        self._dbInstance: object | None = None
        self._stopRequested = False
        self._proxySocket: socket.socket | None = None
        self._proxyThread: threading.Thread | None = None
        self._tcpListenSocket: socket.socket | None = None
        self._tcpThread: threading.Thread | None = None
        self._ownedInternalSocketDir: str | None = None

    def _validateDatabaseName(self, name: str) -> str:
        if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", name):
            raise RuntimeError(f"invalid database name: {name!r}")
        return name

    def _resolveRunfile(self, relPath: str, required: bool = True) -> str | None:
        if self._runfiles is not None:
            resolved = self._runfiles.Rlocation(relPath)
            if resolved and os.path.exists(resolved):
                return resolved

        fallback = os.path.join(os.getcwd(), relPath)
        if os.path.exists(fallback):
            return fallback

        if required:
            raise RuntimeError(f"runfile not found: {relPath}")
        return None

    def _resolveFirstRunfile(self, relPaths, required: bool = True) -> str | None:
        for relPath in relPaths:
            resolved = self._resolveRunfile(relPath, required=False)
            if resolved:
                return resolved
        if required:
            raise RuntimeError(f"none of these runfiles were found: {', '.join(relPaths)}")
        return None

    def _buildUdsUrl(self, database: str) -> str:
        return (
            f"postgres://root@/{database}?"
            f"host={self._socketDir}&port={self._sqlPort}&sslmode=disable"
        )

    def _resolveInternalSocketDir(self) -> str:
        if self._internalSocketDir:
            os.makedirs(self._internalSocketDir, exist_ok=True)
            return self._internalSocketDir

        if self._ownedInternalSocketDir is None:
            self._ownedInternalSocketDir = tempfile.mkdtemp(prefix="lumesof_internal_crdb_sock_")
            logger.info("auto-selected internal socket dir: %s", self._ownedInternalSocketDir)
        return self._ownedInternalSocketDir

    def _buildDbInitArgs(self) -> dict[str, Any]:
        internalSocketDir = self._resolveInternalSocketDir()
        # In TCP mode, omit sql_port so CockroachDB uses --sql-addr=:0 (random
        # TCP port). This avoids a port conflict with the TCP proxy that binds
        # the same port (e.g. 26257) on 0.0.0.0. The proxy connects to
        # CockroachDB via UDS regardless of the TCP port CockroachDB chose.
        sql_port = self._sqlPort if self._socketDir is not None else None
        return {
            "database": self._database,
            "socket_dir": self._socketDir,
            "internal_socket_dir": internalSocketDir,
            "sql_port": sql_port,
            "store_size": self._storeSize,
            "cockroach_bin": self._cockroachBin,
            "atlas_bin": self._atlasBin,
            "postgres_root": self._postgresRoot,
        }

    def _buildPublicSocketPath(self) -> str:
        if self._socketDir is None:
            raise RuntimeError("no UDS bind target configured")
        return os.path.join(self._socketDir, f".s.PGSQL.{self._sqlPort}")

    def _proxyBytes(self, src: socket.socket, dst: socket.socket) -> None:
        try:
            while True:
                data = src.recv(65536)
                if not data:
                    break
                dst.sendall(data)
        except OSError:
            pass
        finally:
            try:
                dst.shutdown(socket.SHUT_WR)
            except OSError:
                pass

    def _proxyConnection(self, client: socket.socket, internalSocketPath: str) -> None:
        upstream: socket.socket | None = None
        pumpA: threading.Thread | None = None
        pumpB: threading.Thread | None = None
        try:
            upstream = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            upstream.connect(internalSocketPath)
            pumpA = threading.Thread(target=self._proxyBytes, args=(client, upstream), daemon=True)
            pumpB = threading.Thread(target=self._proxyBytes, args=(upstream, client), daemon=True)
            pumpA.start()
            pumpB.start()
            pumpA.join()
            pumpB.join()
        except OSError:
            logger.exception("proxy connection failed")
        finally:
            try:
                client.close()
            except OSError:
                pass
            if upstream is not None:
                try:
                    upstream.close()
                except OSError:
                    pass

    def _proxyAcceptLoop(self, internalSocketPath: str) -> None:
        if self._proxySocket is None:
            return
        while not self._stopRequested:
            try:
                client, _ = self._proxySocket.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(
                target=self._proxyConnection,
                args=(client, internalSocketPath),
                daemon=True,
            )
            thread.start()

    def _startPublicProxy(self) -> None:
        if not self._socketDir:
            return
        if self._dbInstance is None:
            raise RuntimeError("database instance missing while starting proxy")

        internalSocketPathFn = getattr(self._dbInstance, "getSocketPath", None)
        if internalSocketPathFn is None:
            raise RuntimeError("generated DB class does not expose getSocketPath()")
        internalSocketPath = str(internalSocketPathFn())
        if not internalSocketPath:
            raise RuntimeError("internal Cockroach socket path is empty")

        os.makedirs(self._socketDir, exist_ok=True)
        publicSocketPath = self._buildPublicSocketPath()
        if os.path.exists(publicSocketPath):
            os.remove(publicSocketPath)

        self._proxySocket = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self._proxySocket.bind(publicSocketPath)
        self._proxySocket.listen(64)
        self._proxySocket.settimeout(0.2)
        logger.info("public UDS proxy ready: %s -> %s", publicSocketPath, internalSocketPath)

        self._proxyThread = threading.Thread(
            target=self._proxyAcceptLoop,
            args=(internalSocketPath,),
            daemon=True,
        )
        self._proxyThread.start()

    def _stopPublicProxy(self) -> None:
        if self._proxySocket is not None:
            try:
                self._proxySocket.close()
            except OSError:
                pass
            self._proxySocket = None
        if self._proxyThread is not None:
            self._proxyThread.join(timeout=1.0)
            self._proxyThread = None
        if self._socketDir:
            publicSocketPath = self._buildPublicSocketPath()
            if os.path.exists(publicSocketPath):
                os.remove(publicSocketPath)

    def _tcpAcceptLoop(self, internalSocketPath: str) -> None:
        if self._tcpListenSocket is None:
            return
        while not self._stopRequested:
            try:
                client, _ = self._tcpListenSocket.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            thread = threading.Thread(
                target=self._proxyConnection,
                args=(client, internalSocketPath),
                daemon=True,
            )
            thread.start()

    def _startTcpProxy(self) -> None:
        if self._tcpHost is None or self._tcpPort is None:
            return
        if self._dbInstance is None:
            raise RuntimeError("database instance missing while starting TCP proxy")
        internalSocketPathFn = getattr(self._dbInstance, "getSocketPath", None)
        if internalSocketPathFn is None:
            raise RuntimeError("generated DB class does not expose getSocketPath()")
        internalSocketPath = str(internalSocketPathFn())
        if not internalSocketPath:
            raise RuntimeError("internal Cockroach socket path is empty for TCP proxy")
        try:
            socket.inet_pton(socket.AF_INET, self._tcpHost)
            family = socket.AF_INET
        except OSError:
            family = socket.AF_INET6
        self._tcpListenSocket = socket.socket(family, socket.SOCK_STREAM)
        self._tcpListenSocket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._tcpListenSocket.bind((self._tcpHost, self._tcpPort))
        self._tcpListenSocket.listen(64)
        self._tcpListenSocket.settimeout(0.2)
        logger.info("TCP proxy ready: %s:%d -> %s", self._tcpHost, self._tcpPort, internalSocketPath)
        self._tcpThread = threading.Thread(
            target=self._tcpAcceptLoop,
            args=(internalSocketPath,),
            daemon=True,
        )
        self._tcpThread.start()

    def _stopTcpProxy(self) -> None:
        if self._tcpListenSocket is not None:
            try:
                self._tcpListenSocket.close()
            except OSError:
                pass
            self._tcpListenSocket = None
        if self._tcpThread is not None:
            self._tcpThread.join(timeout=1.0)
            self._tcpThread = None

    def handleSignal(self, signum: int, _frame: object | None) -> None:
        logger.info("received signal %s", signum)
        self._stopRequested = True

    def runServer(self) -> int:
        initArgs = self._buildDbInitArgs()
        try:
            self._dbInstance = self._dbClass(**initArgs)
        except TypeError:
            # Backward compatibility for older generated classes.
            self._dbInstance = self._dbClass(database=self._database)

        self._startPublicProxy()
        self._startTcpProxy()
        if self._socketDir:
            logger.info("in-memory DB ready (UDS): %s", self._buildUdsUrl(self._database))
        if self._tcpHost and self._tcpPort:
            logger.info("in-memory DB ready (TCP): %s:%d", self._tcpHost, self._tcpPort)

        try:
            while not self._stopRequested:
                dbProc = getattr(self._dbInstance, "_proc", None)
                if dbProc is not None and dbProc.poll() is not None:
                    returnCode = dbProc.returncode
                    return returnCode if returnCode is not None else 1
                self._sleepFn(0.2)
            return 0
        finally:
            self._stopTcpProxy()
            self._stopPublicProxy()
            if self._dbInstance is not None:
                closeFn = getattr(self._dbInstance, "close", None)
                if closeFn is not None:
                    closeFn()
            if self._ownedInternalSocketDir and os.path.isdir(self._ownedInternalSocketDir):
                shutil.rmtree(self._ownedInternalSocketDir, ignore_errors=True)
                self._ownedInternalSocketDir = None


def parseArgs(
    *,
    defaultBindTarget: str,
    defaultDatabase: str,
    defaultSqlPort: int,
    defaultStoreSize: str,
    argv: list[str] | None = None,
) -> argparse.Namespace:
    if not defaultBindTarget:
        raise RuntimeError("defaultBindTarget must be a non-empty string")
    parser = argparse.ArgumentParser(description="In-memory CockroachDB server")
    parser.add_argument(
        "--bind",
        dest="bind",
        default=None,
        metavar="TARGET",
        help=f"Bind address: tcp://host:port or unix:///path (default: {defaultBindTarget})",
    )
    parser.add_argument(
        "--internal-socket-dir",
        default=None,
        help="Internal directory for Cockroach UDS. If omitted, a temp dir is auto-selected.",
    )
    parser.add_argument(
        "--database",
        default=defaultDatabase,
        help="Database name to create/migrate (default: %(default)s)",
    )
    parser.add_argument(
        "--sql-port",
        type=int,
        default=defaultSqlPort,
        help="SQL port used by Cockroach for UDS socket naming (default: %(default)s)",
    )
    parser.add_argument(
        "--store-size",
        default=defaultStoreSize,
        help="In-memory Cockroach store size (default: %(default)s)",
    )
    args = parser.parse_args(argv)
    if not args.bind:
        args.bind = defaultBindTarget
    return args


def runServerMain(
    *,
    generatedModule: ModuleType,
    generatedClassName: str,
    defaultBindTarget: str,
    defaultDatabase: str,
    defaultSqlPort: int,
    defaultStoreSize: str,
    argv: list[str] | None = None,
) -> int:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    args = parseArgs(
        defaultBindTarget=defaultBindTarget,
        defaultDatabase=defaultDatabase,
        defaultSqlPort=defaultSqlPort,
        defaultStoreSize=defaultStoreSize,
        argv=argv,
    )

    try:
        server = InmemoryDbServerRuntime(
            bindTarget=args.bind,
            internalSocketDir=args.internal_socket_dir,
            database=args.database,
            sqlPort=args.sql_port,
            storeSize=args.store_size,
            generatedModule=generatedModule,
            generatedClassName=generatedClassName,
        )
    except Exception:
        logger.exception("failed to initialize in-memory DB server")
        return 1

    signal.signal(signal.SIGINT, server.handleSignal)
    signal.signal(signal.SIGTERM, server.handleSignal)

    try:
        return server.runServer()
    except Exception:
        logger.exception("in-memory DB server failed")
        return 1
