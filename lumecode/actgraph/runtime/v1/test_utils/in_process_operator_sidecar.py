"""Runs the operator sidecar in *this* process, with only the operator in Docker.

Owns and wires together, in one process: a `FileBackedOpNetProxy`, an
`OperatorStatusTracker`, and a `SimpleOperatorSidecar` served over a Unix socket.

The point of collapsing the sidecar into the driver's own process is what it
removes rather than what it adds. The ingress and egress files were never a
transport -- the operator container has always spoken gRPC over a socket and has
never read them -- so once the sidecar is here they are ordinary local files, and
the ack report is a plain Python callback (`FileBackedOpNetProxy`'s
`ackReportSink`) instead of a second Unix socket carrying JSON to a listener in
this same process. What is left crossing into the container is exactly one thing:
this socket. That is the local executor's shape, and it is why the launch spec
this host pairs with (`standalone_operator_launch_spec`) is the local executor's
renderer with the parts that assumed a child process taken out.

Nothing consumes this module yet; it lands on its own so it can be reviewed on
its own.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import stat
from typing import Optional, Sequence

from grpclib.server import Server

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.test_utils.file_backed_opnet_proxy import (
    AckReportSink,
    FileBackedOpNetProxy,
)
from lumecode.actgraph.runtime.v1.test_utils.standalone_operator_sidecar_runtime import (
    OperatorStatusTracker,
    SimpleOperatorSidecar,
)

LOG = logging.getLogger(__name__)

#: Owner and group read/write, nothing for the world.
#:
#: The C++ sidecar design §12.4 ("UDS ownership and stale-socket handling") is
#: explicit that this is the mode and that world access is not: "The socket is
#: created with mode `0660` -- owner and group read/write, no world access. The
#: operator container reaches it by being a member of the socket's owning group,
#: never by world-writable permissions." That section deleted two `0777` chmods
#: for exactly this reason. The local executor already binds operator sockets
#: this way (`tests/fake_sidecar_main.OPERATOR_SOCKET_MODE`, asserted by
#: `local_executor_sidecar_test.test_socketIsCreatedWithModeSixSixZero` and by
#: `local_executor_docker_integration_test`), and this host matches it.
#:
#: This is why the socket is bound here instead of through
#: `standalone_operator_sidecar_runtime.serve`, which hardcodes `withUdsMode(
#: 0o666)` -- the permission §12.4 repudiates. `serve` is left alone: with the
#: packaged sidecar binary deleted it now has no caller at all, and changing
#: the mode of a function nobody calls is not this host's business.
OPERATOR_SOCKET_MODE = 0o660

#: The escape hatch, and **only** for a daemon that cannot use the group.
#:
#: `LocalExecutorConfig.worldWritableSocketDir` exists for topologies where
#: `docker run --group-add` cannot work at all -- a rootless or remote daemon
#: that does not share the host's group namespace -- and it widens the instance
#: directory to `0777` (`INSTANCE_DIR_MODE_WORLD_WRITABLE`). Widening the
#: directory is *not sufficient on its own*: the operator connects to the
#: socket, not to the directory, so a `0777` directory holding a `0660` socket
#: still fails `connect()` with EACCES for any uid that is neither the owner nor
#: in the owning group. `LocalExecutor._applySocketPermissions` carries the
#: counterpart `os.chmod(hostSocketPath, 0o666)` for exactly this reason.
#:
#: A caller that selects this is granting every process on the machine access to
#: the operator's transport, which is why it is logged loudly at the one place
#: that selects it and why it is never a default.
WORLD_WRITABLE_SOCKET_MODE = 0o666


class InProcessOperatorSidecarError(RuntimeError):
    """The in-process sidecar could not start, or stopped serving unexpectedly."""


class InProcessOperatorSidecar:
    """A file-backed OperatorSidecar served from this process over a UDS.

    Lifecycle is `__init__` -> `async_start` -> `async_close`. The constructor is
    where the ingress files are read, because `FileBackedOpNetProxy` loads them
    synchronously in *its* constructor; see `async_start` for why that matters.
    """

    def __init__(
        self,
        *,
        bindTarget: str,
        ingressFilesByPort: dict[str, str],
        egressFilesByPort: dict[str, str],
        ingressPortOrder: Sequence[str],
        ackReportSink: AckReportSink,
        socketMode: int = OPERATOR_SOCKET_MODE,
        errorBackoffSeconds: float = 0.1,
    ) -> None:
        self._bindTarget = (bindTarget or "").strip()
        # A parameter rather than a post-bind `chmod` in the caller, and the
        # reason is the window this module's `async_start` already documents:
        # `withUdsMode` is itself applied after the bind, so a caller chmod-ing
        # afterwards would widen a *second* window on top of the stdlib's, and
        # during it the socket sits at the umask default rather than at either
        # intended mode. Threading the mode through to the single `withUdsMode`
        # call keeps exactly one window, the stdlib's, unchanged from before.
        normalizedSocketMode = int(socketMode)
        if not 0 <= normalizedSocketMode <= 0o777:
            raise InProcessOperatorSidecarError(
                "socketMode must be a permission mode in [0, 0o777]; got "
                f"0{normalizedSocketMode:o}"
            )
        self._socketMode = normalizedSocketMode
        try:
            self._netTarget = NetTarget.parseTarget(self._bindTarget)
        except ValueError as exc:
            # `parseTarget` raises a bare `ValueError`, which shares no ancestor
            # with this module's `RuntimeError`. A caller that catches
            # `InProcessOperatorSidecarError` around construction would
            # otherwise see an empty or malformed target escape as something it
            # is not looking for.
            raise InProcessOperatorSidecarError(
                f"bindTarget is not a valid network target: {bindTarget!r}: "
                f"{type(exc).__name__}: {exc}"
            ) from exc
        socketPath = self._netTarget.getPath()
        if socketPath is None:
            raise InProcessOperatorSidecarError(
                "bindTarget must be a unix:/// target: the socket's mode and "
                f"owning group are this host's entire permission model (0{self._socketMode:o}, "
                "C++ sidecar design 12.4), and a TCP bind has neither -- it "
                "would publish the operator's transport to every process on the "
                f"machine. Got {bindTarget!r}"
            )
        self._socketPath = socketPath

        # The sink, never `ackReportUdsPath`. The proxy accepts exactly one of
        # the two, and a socket hop to a listener inside this same process would
        # serialize a report, frame it, and parse it back for no reader that is
        # anywhere else.
        self._proxy = FileBackedOpNetProxy(
            ingressFilesByPort=ingressFilesByPort,
            egressFilesByPort=egressFilesByPort,
            ingressPortOrder=ingressPortOrder,
            ackReportSink=ackReportSink,
        )
        self._statusTracker = OperatorStatusTracker()
        self._sidecar = SimpleOperatorSidecar(
            opnet_proxy=self._proxy,
            status_tracker=self._statusTracker,
            error_backoff=errorBackoffSeconds,
        )

        self._server: Optional[Server] = None
        self._socketGroupId: Optional[int] = None
        self._observedSocketMode: Optional[int] = None
        self._serverTask: Optional[asyncio.Task[None]] = None
        self._closing = False
        self._failure: Optional[BaseException] = None
        self._failedEvent = asyncio.Event()

    # ------------------------------------------------------------- accessors

    def getBindTarget(self) -> str:
        return self._bindTarget

    def getSocketPath(self) -> str:
        return self._socketPath

    def getSocketMode(self) -> int:
        """The mode this host was *asked* to bind at. See `WORLD_WRITABLE_SOCKET_MODE`.

        A prediction, in the same sense `os.getgid()` is one for the gid. Use
        `getObservedSocketMode` for anything a human will read or a decision will
        turn on.
        """
        return self._socketMode

    def getObservedSocketMode(self) -> int:
        """The permission bits the bound socket actually carries.

        The kernel's answer rather than a prediction of it, read from the same
        `os.stat` that `getSocketGroupId` reads -- and for the same reason. A
        diagnostic that printed the *requested* mode would state the one fact
        that is guaranteed true even when the bind is what went wrong, which is
        precisely when somebody is reading it.
        """
        if self._observedSocketMode is None:
            raise InProcessOperatorSidecarError(
                "InProcessOperatorSidecar.getObservedSocketMode() requires a "
                "started server: the mode is read off the bound socket "
                f"bind={self._bindTarget}"
            )
        return self._observedSocketMode

    def getProxy(self) -> FileBackedOpNetProxy:
        return self._proxy

    def getStatusTracker(self) -> OperatorStatusTracker:
        return self._statusTracker

    def getSidecarService(self) -> SimpleOperatorSidecar:
        return self._sidecar

    def getSocketGroupId(self) -> int:
        """The gid that actually owns the bound socket.

        **This, and never `os.getgid()`, is what belongs in
        `standalone_operator_launch_spec`'s `socketOwnerGid`.** The two are
        equal in the ordinary case and are not equal in general: a new file
        takes its gid from its *directory* when that directory is setgid, so a
        `0660` socket created under a setgid instance root is owned by the
        directory's group and not by the creating process's. Rendering
        `--group-add os.getgid()` there adds a group with no access to the
        socket and the operator's `connect()` fails with EACCES from inside the
        container, which is the least inspectable place for it to fail.

        Read from `os.stat` of the socket the server created, so it is the
        kernel's answer rather than a prediction of it. That is the same fact
        `LocalExecutor._applySocketPermissions` checks after the fact; here it
        is available before anything is rendered, so it can be used instead of
        checked.
        """
        if self._socketGroupId is None:
            raise InProcessOperatorSidecarError(
                "InProcessOperatorSidecar.getSocketGroupId() requires a started "
                f"server: the gid is read off the bound socket bind={self._bindTarget}"
            )
        return self._socketGroupId

    # ------------------------------------------------------------- lifecycle

    async def async_start(self) -> None:
        """Bind the socket and start supervising the server.

        **There is no readiness gate here, and its absence is deliberate.** The
        C++ sidecar needs one -- design 12.5 has the kubelet hold the operator
        container back until `lumeflow.opnet.sidecar.Startup` reports `SERVING`,
        and `StandaloneGraphTestDriver` polls that same check before it runs
        `docker run` -- because that sidecar's socket appears *before* its OpNet
        binds and handle resolution finish, and it carries no tolerance for an
        operator that connects into that window (12.3 item 2). This host has no
        such window: `FileBackedOpNetProxy._loadIngressFiles` runs synchronously
        in the constructor, so every message the proxy will ever serve is already
        queued before this method is called, and the proxy's remaining
        operations are file writes and a callback. When `async_start` returns,
        the socket exists and is fully backed. Adding a health service to gate on
        would be gating on a condition that cannot be false. A reader who knows
        the C++ path will look for the gate, which is why this says where it went
        rather than staying silent.
        """
        if self._server is not None:
            raise InProcessOperatorSidecarError(
                f"InProcessOperatorSidecar is already started bind={self._bindTarget}"
            )
        self._removeStaleSocket()
        server = Server([self._sidecar])
        # Not `standalone_operator_sidecar_runtime.serve`: that binds
        # `withUdsMode(0o666)`, and the final mode is what the operator connects
        # against.
        #
        # `withUdsMode` is a **post-bind chmod**, not a creation mode --
        # `NetTarget.async_bindGrpclibServer` starts the server and then calls
        # `_applyUdsModeIfNeeded`. So a window does exist between creation and
        # chmod, at whatever the umask leaves (0755 / 0775 / 0777 for umask
        # 0022 / 0002 / 000). That window is the stdlib's and is identical for
        # `serve` and for the local executor's C++ sidecar; what this line
        # changes is the mode the socket settles at, from 0666 to whatever this
        # host was configured with -- `OPERATOR_SOCKET_MODE` for every caller
        # that has not deliberately selected the world-writable fallback.
        await self._netTarget.withUdsMode(self._socketMode).async_bindGrpclibServer(
            server
        )
        self._server = server
        # The kernel's answer, not a prediction of it. See `getSocketGroupId`.
        # One stat, two facts: the owning group and the mode the socket settled
        # at. Both are read rather than assumed because both are what the
        # operator's `connect()` is actually judged against.
        socketStat = os.stat(self._socketPath)
        self._socketGroupId = socketStat.st_gid
        self._observedSocketMode = stat.S_IMODE(socketStat.st_mode)
        if self._observedSocketMode != self._socketMode:
            # The local analogue of `LocalExecutor._applySocketPermissions`, and
            # free here because the stat has already happened. A `withUdsMode`
            # that silently did not take is otherwise invisible until an
            # operator's connect fails with EACCES from inside a container.
            LOG.error(
                "In-process operator sidecar socket mode is NOT what was "
                "requested socket=%s requested=0%o actual=0%o; an operator "
                "container may fail connect() with EACCES",
                self._socketPath,
                self._socketMode,
                self._observedSocketMode,
            )
        self._serverTask = asyncio.create_task(
            self._async_awaitServerStopped(server),
            name=f"in-process-operator-sidecar:{self._socketPath}",
        )
        self._serverTask.add_done_callback(self._onServerTaskDone)
        if self._socketMode != OPERATOR_SOCKET_MODE:
            LOG.warning(
                "In-process operator sidecar is binding a NON-DEFAULT socket mode "
                "socket=%s mode=0%o (default is 0%o). At 0%o every process on this "
                "machine can reach the operator's transport; that is the "
                "world-writable fallback and not the Pod's permission model.",
                self._socketPath,
                self._socketMode,
                OPERATOR_SOCKET_MODE,
                WORLD_WRITABLE_SOCKET_MODE,
            )
        LOG.info(
            "In-process operator sidecar listening socket=%s mode=0%o socket_gid=%d",
            self._socketPath,
            self._socketMode,
            self._socketGroupId,
        )

    async def async_close(self) -> None:
        """Stop serving, unlink the socket, and re-raise any recorded failure.

        Ordering follows the deleted `_asyncMain`'s teardown, which is where
        this sequence was worked out: everything that is not the socket's owner
        is settled first,
        and the owner goes last. Here that is: latch `_closing` so the
        supervisor knows this exit is expected, close the server, await the
        supervising task to completion so nothing is left pending, and only then
        unlink the socket file -- unlinking while the server still holds it would
        leave a listener bound to a path no client can reach.
        """
        self._closing = True
        server = self._server
        serverTask = self._serverTask
        self._server = None
        self._serverTask = None
        try:
            if server is not None:
                server.close()
            if serverTask is not None:
                serverTask.remove_done_callback(self._onServerTaskDone)
                if not serverTask.done():
                    # `asyncio.wait` rather than `await serverTask`: it neither
                    # raises the task's exception nor lets the task's own
                    # cancellation cancel this frame, which would turn a dead
                    # server into a cancelled `async_close`.
                    await asyncio.wait({serverTask})
                # Retrieved either way, so a task that failed during teardown
                # cannot resurface as an unretrieved-exception warning.
                self._recordTaskOutcome(serverTask)
        finally:
            # Only unlink a socket this host actually bound. A `try/finally`
            # caller that calls `async_close` after a *refused* `async_start`
            # would otherwise delete whatever was at the path -- including the
            # non-socket that `_removeStaleSocket` had just refused to touch,
            # destroying the very file that refusal exists to preserve.
            if server is not None:
                with contextlib.suppress(
                    FileNotFoundError, IsADirectoryError, PermissionError
                ):
                    os.unlink(self._socketPath)
        self.raiseIfFailed()

    # ------------------------------------------------------------ supervision

    def getFailure(self) -> Optional[BaseException]:
        """The recorded server failure, or None while the server is healthy."""
        return self._failure

    def raiseIfFailed(self) -> None:
        failure = self._failure
        if failure is not None:
            raise failure

    async def async_waitForFailure(self) -> BaseException:
        """Block until the server dies, then return why.

        Awaitable by any number of callers, so a test or a driver can race it
        against its own work with `asyncio.wait(..., FIRST_COMPLETED)` and learn
        about a dead server at the moment it dies instead of at its own deadline.

        **Scope: the server's lifetime, and nothing finer.** A `SimpleOperatorSidecar`
        handler that raises is caught by grpclib and turned into a stream error;
        the server stays up and this never fires. It is not a general health
        signal and a driver must not treat it as one.
        """
        await self._failedEvent.wait()
        failure = self._failure
        if failure is None:  # pragma: no cover - the cause is recorded first
            # Not an `assert`: `python -O` strips those, and this module ships
            # in the published wheel.
            raise InProcessOperatorSidecarError(
                "In-process operator sidecar reported a failure with no cause "
                f"recorded bind={self._bindTarget}"
            )
        return failure

    async def _async_awaitServerStopped(self, server: Server) -> None:
        """Run for as long as the server serves, and raise if it stops early.

        The task *raises* the unexpected-exit error itself rather than leaving
        the done-callback to synthesize one, so there is a single description of
        "stopped serving" and it arrives with a traceback rooted in this
        coroutine.

        `server` is a parameter rather than a read of `self._server`, which
        `async_close` clears: a close that lands before this task first runs
        would otherwise make it observe `None` and decide there was nothing to
        wait for.
        """
        await server.wait_closed()
        if not self._closing:
            raise InProcessOperatorSidecarError(
                "In-process operator sidecar stopped serving before it was "
                f"closed bind={self._bindTarget} socket={self._socketPath}"
            )

    def _onServerTaskDone(self, task: "asyncio.Task[None]") -> None:
        """Turn a dead server task into an immediate, attributable failure.

        A done-callback rather than an `asyncio.wait` supervisor loop, which is
        what the deleted `_asyncMain` used, because that loop owns its caller's
        control flow
        and this host must hand control back after `async_start`. The callback
        buys the same two properties without it:

        1. The exception is **retrieved**, at the instant the task dies. Left
           alone, an exception in a task nobody awaits surfaces as
           `Task exception was never retrieved` from the event loop's exception
           handler whenever the task is garbage collected -- which in a test is
           after the assertion has already timed out, with no test name attached
           to it. That is the most expensive possible way to find out.
        2. The failure is **named**: recorded on the host, logged with the bind
           target, and published to every waiter on `async_waitForFailure`.
        """
        self._recordTaskOutcome(task)

    def _recordTaskOutcome(self, task: "asyncio.Task[None]") -> None:
        if not task.done():  # pragma: no cover - callers check first
            return
        failure: Optional[BaseException] = None
        if task.cancelled():
            if not self._closing:
                # A cancellation this host did not ask for is a failure, not a
                # shutdown: the server is gone and nothing else will say so.
                failure = InProcessOperatorSidecarError(
                    "In-process operator sidecar server task was cancelled before "
                    f"it was closed bind={self._bindTarget} socket={self._socketPath}"
                )
        else:
            failure = task.exception()
        if failure is None:
            return
        if self._failure is None:
            self._failure = failure
            LOG.error(
                "In-process operator sidecar server failed bind=%s socket=%s "
                "error_type=%s error=%s",
                self._bindTarget,
                self._socketPath,
                type(failure).__name__,
                str(failure) or "<empty>",
            )
        self._failedEvent.set()

    # ----------------------------------------------------------------- socket

    def _removeStaleSocket(self) -> None:
        """Refuse a non-socket at the bind path, and name the refusal.

        C++ sidecar design 12.4 rule 3: the removal is discriminating and loud.

        Be precise about which half of that this method actually adds, because
        the other half is already free. CPython's
        `_UnixSelectorEventLoop.create_unix_server` performs the identical
        stat-and-unlink for a stale *socket* before it binds, so deleting this
        method entirely would not change what happens to one. What is not free
        is the **discrimination and the name**: the stdlib silently leaves a
        regular file, a FIFO or a directory in place and the bind then fails
        with `OSError: [Errno 98] Address already in use`, which says nothing
        about the path, the sidecar, or what a human should do next. This raises
        `InProcessOperatorSidecarError` naming the path and the file type
        instead -- and, unlike the stdlib, treats a failed unlink as a startup
        error rather than proceeding into that same opaque bind failure.

        What neither this nor the stdlib can do is tell a *stale* socket from a
        live one: an inode gives no answer about whether anybody is listening.
        The bind is what finds that out.
        """
        try:
            mode = os.lstat(self._socketPath).st_mode
        except FileNotFoundError:
            return
        except OSError as exc:
            raise InProcessOperatorSidecarError(
                f"Cannot stat the sidecar socket path {self._socketPath}: "
                f"{type(exc).__name__}: {exc}"
            ) from exc
        if not stat.S_ISSOCK(mode):
            raise InProcessOperatorSidecarError(
                f"Refusing to remove {self._socketPath}: it exists and is not a "
                f"socket (mode=0{stat.S_IMODE(mode):o}, type=0{stat.S_IFMT(mode):o}). "
                "The sidecar owns this path and removing anything else at it "
                "would delete a file this code does not understand."
            )
        try:
            os.unlink(self._socketPath)
        except OSError as exc:
            raise InProcessOperatorSidecarError(
                f"Failed to remove the stale sidecar socket {self._socketPath}: "
                f"{type(exc).__name__}: {exc}"
            ) from exc
        LOG.info("Removed a stale sidecar socket socket=%s", self._socketPath)


__all__ = [
    "OPERATOR_SOCKET_MODE",
    "WORLD_WRITABLE_SOCKET_MODE",
    "InProcessOperatorSidecar",
    "InProcessOperatorSidecarError",
]
