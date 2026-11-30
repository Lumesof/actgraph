"""Renders the operator container's launch parameters for the in-process sidecar.

The sibling of `executor/local/local_launch_spec.py`, for the standalone
operator test driver rather than for Executor Control. Everything here is pure:
no filesystem, no Docker, no sockets, no process state. That is what lets every
invariant below be asserted with no daemon running, and it is the same property
that makes the local executor's renderer testable.

**The permission model is the local executor's.** In both places the operator
container reaches a `0660` socket by joining the socket's owning group -- the
local analogue of a Pod's `fsGroup` (C++ sidecar design §12.4). The difference
is *when* the owning gid is knowable, and it is worth being exact about it,
because the obvious simplification here is wrong.

`LocalExecutor` must render `--group-add` **before** the socket exists: the
rendered spec feeds `computeCanonicalSpecHash`, which decides adoption on
relaunch, so it cannot wait on a side effect. It therefore predicts the gid as
`os.getgid()` and checks the prediction afterwards --
`LocalExecutor._applySocketPermissions` -- which covers two distinct cases:

* the sidecar is a separate process, whose egid may differ from the executor's;
* the instance root is **setgid**, in which case the kernel takes the new
  socket's gid from the *directory* rather than from the creating process, and
  `os.stat(socket).st_gid != os.getgid()` even with one process and one gid.

Moving the sidecar in-process removes the first case and **leaves the second
entirely intact** -- that case never involved a second party at all. So this
module neither predicts the gid nor checks a prediction: `socketOwnerGid` is an
input, and the caller reads it off the bound socket with
`InProcessOperatorSidecar.getSocketGroupId()`. That is the kernel's answer
rather than a guess at it, which makes the claim true by construction instead
of true-in-the-common-case. Rendering `os.getgid()` here under a setgid
instance root would add a group with no access to the socket, and the operator
would fail `connect()` with EACCES from inside the container -- the least
inspectable place for it to fail.

**Consequence, and the one real difference in call order from the sibling:**
this renderer runs *after* the host has bound, not before. That is affordable
here and is not affordable there -- the standalone driver has no adoption path
and no canonical spec hash that has to be deterministic ahead of any side
effect.

The boundary with `in_process_operator_sidecar` is one string: this module
renders `sidecarBindTarget`, the host binds it, and the operator container sees
the same socket at `operatorSidecarUri` through the one bind mount. Nothing else
crosses. This module creates no socket and therefore renders no socket *mode* --
that belongs to whoever calls `bind`, and lives as
`in_process_operator_sidecar.OPERATOR_SOCKET_MODE`.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Mapping, Sequence

from lumecode.base.python.net.target_parser import NetTarget
from lumecode.actgraph.runtime.v1.executor.local.docker_api import ContainerRunSpec
from lumecode.actgraph.runtime.v1.executor.local.local_launch_spec import (
    EXPECTED_OPNET_MOUNT_PATH,
    LocalExecutorConfig,
)

#: The operator's view of the sidecar socket: the Pod contract, unchanged.
#: Imported from `local_launch_spec` rather than respelled, so the standalone
#: driver and the local executor cannot drift into presenting two different
#: contracts to the same operator image.
DEFAULT_CONTAINER_SOCKET_TARGET = f"unix://{EXPECTED_OPNET_MOUNT_PATH}/sidecar.sock"

#: The flag the operator entrypoint reads its sidecar target from.
#: `operator/init_args.py` reserves this spelling precisely because the launcher
#: renders it and operator-supplied init args must not be able to redirect it.
SIDECAR_URI_FLAG = "--sidecar-uri"


class StandaloneOperatorLaunchError(ValueError):
    """A standalone operator cannot be launched as described.

    A `ValueError` for the same reason `LocalWorkloadValidationError` is one:
    it is raised by a pure renderer, before anything has been created, so
    nothing needs undoing when it fires.
    """


@dataclass(frozen=True)
class StandaloneOperatorLaunchSpec:
    """The complete, deterministic rendering of one standalone operator launch."""

    containerName: str
    #: The host directory that holds the socket and is bind-mounted into the
    #: container. Created by the caller, not by this module.
    instanceDir: str
    #: The mode the caller must give `instanceDir`. `0750` normally: a `0660`
    #: socket is unreachable if the directory holding it cannot be traversed by
    #: the added group.
    instanceDirMode: int
    #: Where the in-process host binds. Host-side path.
    hostSocketPath: str
    #: Where the operator resolves the same socket. The Pod-contract path,
    #: unchanged -- that is the whole point of the bind mount.
    containerSocketPath: str
    containerMountPath: str
    #: `unix:///<hostSocketPath>`, for `InProcessOperatorSidecar`.
    sidecarBindTarget: str
    #: `unix:///<containerSocketPath>`, rendered into the operator's argv.
    operatorSidecarUri: str
    operatorRunSpec: ContainerRunSpec
    #: The gid rendered into `--group-add`, or empty in the world-writable
    #: fallback. The gid that *owns the bound socket*, which is not always this
    #: process's gid -- see the module docstring on setgid directories.
    socketGroupId: str = ""
    identityLabels: Mapping[str, str] = field(default_factory=dict)


def renderOperatorCommand(
    *,
    operatorCommand: Sequence[str],
    operatorSidecarUri: str,
    operatorInitArgs: Sequence[str] = (),
) -> tuple[str, ...]:
    """The container's argv: the image's own tokens, then the sidecar uri, then
    init args.

    That order is not cosmetic. `operator/init_args.py` documents it: the
    launcher appends init args *after* its own `--sidecar-uri` token, and
    argparse resolves a repeated flag to the last occurrence, so reversing the
    two would let an init arg silently redirect the operator at a different
    socket. `RESERVED_INIT_ARG_FLAGS` rejects `--sidecar-uri` as an init-arg key
    for the same reason; this ordering is the second half of that defence.

    The uri is appended only when `operatorCommand` does not already carry the
    flag, so a caller that renders its own target keeps it. The check is on the
    token, not on a substring of it. The deleted packaged sidecar's `_asyncRun`
    used `any("--sidecar-uri" in token ...)`, which also matches an unrelated
    argument whose *value* happens to mention the flag, leaving the operator
    with no sidecar target at all; that bug is not reproduced here.
    """
    command = list(operatorCommand)
    alreadyTargeted = any(
        token == SIDECAR_URI_FLAG or token.startswith(f"{SIDECAR_URI_FLAG}=")
        for token in command
    )
    if not alreadyTargeted:
        command.append(f"{SIDECAR_URI_FLAG}={operatorSidecarUri}")
    command.extend(operatorInitArgs)
    return tuple(command)


def parseSocketTarget(target: str, *, fieldName: str) -> str:
    """The filesystem path inside a `unix:///...` target.

    Routed through `NetTarget.parseTarget` rather than sliced by hand, per the
    repo's network-address rule. The sibling `local_launch_spec` hand-rolls this
    deliberately, to name a specific proto field in its error; this module has
    no proto field to name, so it keeps the rule instead of the exception.
    """
    try:
        parsed = NetTarget.parseTarget(target)
    except ValueError as exc:
        # `StandaloneOperatorLaunchError` is itself a `ValueError`, so a bare
        # one escaping from `parseTarget` would be caught by a caller expecting
        # this module's error while carrying none of its context.
        raise StandaloneOperatorLaunchError(
            f"{fieldName} is not a valid network target: {target!r}: "
            f"{type(exc).__name__}: {exc}"
        ) from exc
    path = parsed.getPath()
    if path is None:
        raise StandaloneOperatorLaunchError(
            f"{fieldName} must be a unix:/// target: the operator reaches the "
            "sidecar over a Unix socket whose mode and group are the whole "
            f"permission model, and a TCP target has neither; got {target!r}"
        )
    return path


def buildStandaloneOperatorLaunchSpec(
    *,
    image: str,
    containerName: str,
    instanceDir: str,
    operatorCommand: Sequence[str] = (),
    operatorInitArgs: Sequence[str] = (),
    operatorEnv: Mapping[str, str] | None = None,
    containerSocketTarget: str = DEFAULT_CONTAINER_SOCKET_TARGET,
    socketOwnerGid: int,
    labels: Mapping[str, str] | None = None,
    config: LocalExecutorConfig | None = None,
) -> StandaloneOperatorLaunchSpec:
    """Validate and render one standalone operator launch. No side effects.

    `socketOwnerGid` is the gid that owns the **bound socket** --
    `InProcessOperatorSidecar.getSocketGroupId()`, which is
    `os.stat(hostSocketPath).st_gid`. It is deliberately *not* `os.getgid()`:
    under a setgid instance root the kernel takes the socket's gid from the
    directory and the two differ. See the module docstring.

    It is an input rather than a stat call here for the same reason
    `local_launch_spec.buildIdentityLabels` takes its token as one: a renderer
    that read process or filesystem state would answer differently in every
    interpreter, and every pure test of it would become a test of the machine
    it ran on.
    """
    config = config or LocalExecutorConfig()

    normalizedImage = (image or "").strip()
    if not normalizedImage:
        raise StandaloneOperatorLaunchError(
            "image must be provided: the standalone driver runs the operator as "
            "a Docker container and has nothing else to run."
        )
    normalizedContainerName = (containerName or "").strip()
    if not normalizedContainerName:
        raise StandaloneOperatorLaunchError(
            "containerName must be provided: teardown addresses the container by "
            "name, and an unnamed container survives a failed run."
        )
    normalizedInstanceDir = (instanceDir or "").strip()
    if not os.path.isabs(normalizedInstanceDir):
        raise StandaloneOperatorLaunchError(
            "instanceDir must be an absolute path: it is bind-mounted by the "
            "Docker daemon, which does not share this process's working "
            f"directory; got {instanceDir!r}"
        )

    containerSocketPath = parseSocketTarget(
        containerSocketTarget,
        fieldName="containerSocketTarget",
    )
    containerMountPath = os.path.dirname(containerSocketPath)
    if containerMountPath != EXPECTED_OPNET_MOUNT_PATH:
        raise StandaloneOperatorLaunchError(
            "containerSocketTarget must be inside the Pod-contract mount path "
            f"{EXPECTED_OPNET_MOUNT_PATH}: the operator resolves that path "
            "unchanged in a Pod, and a driver naming a different one would be "
            "exercising a contract no Pod provides; got "
            f"{containerSocketTarget!r}"
        )
    socketFileName = os.path.basename(containerSocketPath)
    if not socketFileName:
        raise StandaloneOperatorLaunchError(
            "containerSocketTarget must name a socket file, not a directory; got "
            f"{containerSocketTarget!r}"
        )

    hostSocketPath = os.path.join(normalizedInstanceDir, socketFileName)
    operatorSidecarUri = f"unix://{containerSocketPath}"
    socketGroupId = config.resolveSocketGroupId(socketOwnerGid)
    identityLabels = dict(labels or {})

    runSpec = ContainerRunSpec(
        name=normalizedContainerName,
        image=normalizedImage,
        # Byte for byte, in this order. Not sorted, not deduplicated, not
        # filtered: an operator image that works here has resolved the same argv
        # it will resolve in a Pod, and normalizing any of it converts the
        # harness from evidence into noise.
        command=renderOperatorCommand(
            operatorCommand=operatorCommand,
            operatorSidecarUri=operatorSidecarUri,
            operatorInitArgs=operatorInitArgs,
        ),
        env=dict(operatorEnv or {}),
        labels=identityLabels,
        # The single mount that makes the operator's socket path the Pod's.
        binds={normalizedInstanceDir: containerMountPath},
        groupAdd=(socketGroupId,) if socketGroupId else (),
        extraHosts=config.resolveExtraHosts(),
    )

    return StandaloneOperatorLaunchSpec(
        containerName=normalizedContainerName,
        instanceDir=normalizedInstanceDir,
        instanceDirMode=config.resolveInstanceDirMode(),
        hostSocketPath=hostSocketPath,
        containerSocketPath=containerSocketPath,
        containerMountPath=containerMountPath,
        sidecarBindTarget=f"unix://{hostSocketPath}",
        operatorSidecarUri=operatorSidecarUri,
        operatorRunSpec=runSpec,
        socketGroupId=socketGroupId,
        identityLabels=identityLabels,
    )


__all__ = [
    "DEFAULT_CONTAINER_SOCKET_TARGET",
    "SIDECAR_URI_FLAG",
    "StandaloneOperatorLaunchError",
    "StandaloneOperatorLaunchSpec",
    "buildStandaloneOperatorLaunchSpec",
    "parseSocketTarget",
    "renderOperatorCommand",
]
