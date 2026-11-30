"""The port-forward lumectl opens to a direct cluster's cluster API gateway.

A direct cluster (`local`, `gke`, `kubeconfig`) exposes its gateway's
`cluster-api` Service to nothing outside the cluster (managed cluster API
boundary design §14). Rather than have the user keep a `kubectl port-forward`
running in another terminal, a command that reaches such a cluster through
`--cluster` opens one itself for as long as the command runs:

    kubectl --context <ctx> -n <ns> port-forward svc/cluster-api :80 --address 127.0.0.1

kubectl picks the local port (`:80`), so two commands never race for one; the
port is read back from kubectl's `Forwarding from 127.0.0.1:<port> -> ...`
line. The forward is stopped when the command ends, on success, failure or
Ctrl-C alike.

kubectl is `$LUMECTL_KUBECTL_BIN`, else `kubectl` on the PATH, as for
`lumectl clusters local` (`clusters/local.py`).
"""

from __future__ import annotations

import os
import re
import subprocess
import threading
import time
from dataclasses import dataclass

from lumecode.actgraph.cluster.models import CLUSTER_API_SERVICE_NAME, CLUSTER_API_SERVICE_PORT
from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError
from lumecode.actgraph.lumectl.core.google_access_token import (
    PROVIDER_GKE,
    resolveGoogleAccessToken,
)

#: The variable that names the kubectl binary, as `clusters/local.py` reads it.
KUBECTL_BIN_ENV_VAR = "LUMECTL_KUBECTL_BIN"
#: The only address the forward listens on: nothing off this host reaches it.
TUNNEL_ADDRESS = "127.0.0.1"
#: How long kubectl may take to report the forward listening. It resolves the
#: Service to a ready Pod first, and a GKE context's credential plugin may run.
DEFAULT_READY_TIMEOUT_SECONDS = 30.0
#: How long a stopped forward has to exit before it is killed.
_STOP_GRACE_SECONDS = 5.0
# How long kubectl has to finish exiting once its output has closed: a
# kubectl that fails closes stdout as it exits, and may not be reaped yet.
_EXIT_AFTER_EOF_SECONDS = 5.0
#: What kubectl's stderr is cut to in an error message.
_STDERR_LIMIT = 2000

_FORWARDING_LINE = re.compile(r"^Forwarding from (?:127\.0\.0\.1|\[::1\]|localhost):(\d+) -> \d+")


@dataclass(frozen=True)
class GatewayTunnelTarget:
    """Where the gateway lives: the cluster's kube context and namespace, from its record."""

    kubeContext: str
    namespace: str
    #: `<provider>:<name>`, for messages.
    clusterLabel: str = ""
    #: The record's provider. A `gke` cluster's context holds no credential
    #: (#5108), so its forward is handed the user's Google access token
    #: (`core/google_access_token.py`), as the provisioner's kubectl calls are.
    provider: str = ""


def kubectlBinary() -> str:
    return os.environ.get(KUBECTL_BIN_ENV_VAR, "").strip() or "kubectl"


def portForwardArgv(target: GatewayTunnelTarget, *, kubectl: str, token: str = "") -> list[str]:
    argv = [kubectl]
    if target.kubeContext:
        argv.extend(["--context", target.kubeContext])
    if token:
        argv.append(f"--token={token}")
    if target.namespace:
        argv.extend(["-n", target.namespace])
    argv.extend(
        [
            "port-forward",
            f"svc/{CLUSTER_API_SERVICE_NAME}",
            f":{CLUSTER_API_SERVICE_PORT}",
            "--address",
            TUNNEL_ADDRESS,
        ]
    )
    return argv


def _describe(target: GatewayTunnelTarget) -> str:
    where = f"svc/{CLUSTER_API_SERVICE_NAME} in namespace {target.namespace or '(default)'}"
    if target.kubeContext:
        where = f"{where}, kube context {target.kubeContext}"
    if target.clusterLabel:
        return f"{target.clusterLabel} ({where})"
    return where


class _Stream:
    """A pipe drained on its own thread, so kubectl never blocks writing to it."""

    def __init__(self, pipe) -> None:
        self._pipe = pipe
        self._lines: list[str] = []
        self._lock = threading.Lock()
        self._changed = threading.Condition(self._lock)
        self._closed = False
        self._thread = threading.Thread(target=self._drain, daemon=True)
        self._thread.start()

    def _drain(self) -> None:
        try:
            for raw in iter(self._pipe.readline, ""):
                with self._changed:
                    # Only the first lines matter (the port, or why kubectl
                    # failed); the per-connection lines after are dropped.
                    if len(self._lines) < 200:
                        self._lines.append(raw.rstrip("\n"))
                    self._changed.notify_all()
        finally:
            with self._changed:
                self._closed = True
                self._changed.notify_all()

    def waitFor(self, pattern: re.Pattern[str], *, deadline: float) -> re.Match[str] | None:
        """The first line matching `pattern`; None once the pipe closes or the deadline passes."""
        seen = 0
        with self._changed:
            while True:
                for line in self._lines[seen:]:
                    match = pattern.match(line)
                    if match is not None:
                        return match
                seen = len(self._lines)
                remaining = deadline - time.monotonic()
                if self._closed or remaining <= 0:
                    return None
                self._changed.wait(timeout=remaining)

    @property
    def closed(self) -> bool:
        """Whether the pipe has reached end of file."""
        with self._lock:
            return self._closed

    def text(self) -> str:
        with self._lock:
            return "\n".join(self._lines)

    def join(self, timeout: float) -> None:
        self._thread.join(timeout=timeout)


def _stop(process: subprocess.Popen) -> None:
    if process.poll() is not None:
        return
    process.terminate()
    try:
        process.wait(timeout=_STOP_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait()


class GatewayTunnel:
    """Forward a free local port to the cluster's gateway; `with` yields its `http://127.0.0.1:<port>` URL.

    The forward lives as long as the `with` block and is stopped when it
    exits, however it exits. A class, not a `contextlib.contextmanager`
    generator: that machinery assigns `__traceback__` to an exception passing
    through it, which lumectl's frozen `LumeCliError` refuses.

    Raises (on entry):
        LumeCliError: (`dependency.error`, exit 12) when kubectl cannot be
            started, exits before forwarding (its stderr is in the message:
            an unknown context, no such namespace or Service, no ready Pod,
            expired credentials), or reports no forward within
            `readyTimeoutSeconds`.
    """

    def __init__(
        self,
        target: GatewayTunnelTarget,
        *,
        readyTimeoutSeconds: float = DEFAULT_READY_TIMEOUT_SECONDS,
    ) -> None:
        self._target = target
        self._readyTimeoutSeconds = readyTimeoutSeconds
        self._process: subprocess.Popen | None = None
        self._streams: tuple[_Stream, ...] = ()

    def __enter__(self) -> str:
        target = self._target
        kubectl = kubectlBinary()
        token = ""
        if target.provider == PROVIDER_GKE:
            token = resolveGoogleAccessToken(
                purpose=f"Reaching the cluster API of {target.clusterLabel or 'a gke cluster'}"
            )
        argv = portForwardArgv(target, kubectl=kubectl, token=token)
        details = {
            "kubeContext": target.kubeContext,
            "namespace": target.namespace,
            "service": CLUSTER_API_SERVICE_NAME,
        }
        try:
            process = subprocess.Popen(
                argv,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
                # Its own process group: the terminal's Ctrl-C reaches lumectl,
                # which stops the forward itself, rather than kubectl printing
                # its own interruption over lumectl's output.
                start_new_session=True,
            )
        except OSError as exc:
            raise makeError(
                ErrorType.dependency,
                message=(
                    f"Cannot reach the cluster API of {_describe(target)}: lumectl forwards the "
                    f"gateway with kubectl, and '{kubectl}' could not be started ({exc}). "
                    f"Install kubectl or set {KUBECTL_BIN_ENV_VAR}."
                ),
                details={**details, "kubectl": kubectl},
            ) from exc
        self._process = process
        stdout = _Stream(process.stdout)
        stderr = _Stream(process.stderr)
        self._streams = (stdout, stderr)
        try:
            match = stdout.waitFor(
                _FORWARDING_LINE, deadline=time.monotonic() + self._readyTimeoutSeconds
            )
        except BaseException:
            self._close()
            raise
        if match is not None:
            return f"http://{TUNNEL_ADDRESS}:{match.group(1)}"
        exited = process.poll() is not None
        if not exited and stdout.closed:
            # kubectl closed its output, so it is exiting; let it be reaped
            # before deciding which failure this was.
            try:
                process.wait(timeout=_EXIT_AFTER_EOF_SECONDS)
                exited = True
            except subprocess.TimeoutExpired:
                pass
        self._close()
        reason = stderr.text().strip()[:_STDERR_LIMIT]
        if exited:
            message = (
                f"Cannot reach the cluster API of {_describe(target)}: the port-forward "
                f"exited before forwarding"
            )
        else:
            message = (
                f"Cannot reach the cluster API of {_describe(target)}: the port-forward "
                f"did not start within {self._readyTimeoutSeconds:g}s"
            )
        message = f"{message}: {reason}" if reason else f"{message}."
        raise makeError(
            ErrorType.dependency,
            message=message,
            details={**details, "kubectlStderr": reason},
        )

    def __exit__(self, excType, excValue, traceback) -> bool:
        self._close()
        return False

    def _close(self) -> None:
        if self._process is not None:
            _stop(self._process)
        for stream in self._streams:
            stream.join(timeout=1.0)
