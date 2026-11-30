"""Narrow Docker API surface the local operator executor depends on.

The argument is the same one `kubernetes/kubernetes_api.py` makes, and it is
worth restating because it is the reason this file exists rather than a direct
`docker.from_env()` call inside the executor:

1. The protocol is much smaller than the Docker SDK. It can ask whether an image
   is present locally, pull, create, start, inspect, look up by name, list by
   label, stop, remove, and stream logs. It cannot exec, it cannot build, it
   cannot touch a network or a volume, and it cannot list every container on the
   host -- nor every image on it, since the existence check names one image and
   returns a `bool`. A backend that cannot express an operation cannot perform it
   by accident. The one listing operation is what makes that last clause worth
   stating twice: `async_listContainersByLabels` raises `ValueError` on an empty
   label mapping rather than degrading into a daemon-wide enumeration, so there
   is no argument -- not `{}`, not `None` -- that turns it into the operation
   this protocol says it does not have.
2. Narrowing is what makes a *failing-capable* fake possible. A fake this small
   can return "image not found", "name already in use", a daemon timeout, or a
   container that reports `OOMKilled`. A `MagicMock` of the SDK answers every
   attribute and so proves only that the code ran.

`create` and `start` are deliberately separate operations. `containers.run`
conflates them, and a create that is not immediately started is what lets the
name-conflict and ownership checks resolve a duplicate Launch against a
container that is not yet running anything.

The log follower is attached *after* start, not in the create/start window: the
daemon has no stream to hand out for a container in the `created` state, so a
follow attached there returns at once having read nothing. Attaching later loses
nothing, because the json-file log driver retains the container's whole output
and a late follow replays it from the first byte.

`autoRemove` is not a field on `ContainerRunSpec` and there is no parameter for
it, by decision. A container that removes itself on exit destroys the exit code,
the OOM flag, and `last_termination` at the instant they become interesting, and
makes "the operator exited" indistinguishable from "someone ran `docker rm`".
The status mapper's terminal-versus-recreate decision depends on telling those
apart, so the capability is absent rather than defaulted off.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Mapping, Protocol, Sequence, runtime_checkable

from lumecode.actgraph.runtime.v1.executor.local.docker_failure import (
    DockerFailureDetails,
    formatDockerFailureDetails,
)

#: Docker's zero value for a timestamp that was never set. It arrives as a real
#: string rather than as an absent key, so every reader has to know it.
DOCKER_ZERO_TIMESTAMP = "0001-01-01T00:00:00Z"


def buildLabelFilterTerms(labels: Mapping[str, str]) -> list[str]:
    """Render `labels` as the `key=value` terms of Docker's `label` filter.

    Shared by every implementation of `async_listContainersByLabels` -- the SDK
    adapter and the test fake alike -- because the empty-mapping guard below is
    a property of the *operation*, not of one backend's rendering of it. A fake
    that listed everything on `{}` while the adapter refused would let a test
    prove the sweep is scoped using an object that does not scope it.

    Sorted so the rendered filter is a stable string a test can assert on
    without depending on dict ordering.

    Keys and values are stripped, and anything blank *after* stripping is
    refused. Both halves come from measurement against a real daemon rather
    than from folklore -- Docker 29.7.2, API v1.55, four containers whose
    `lumeflow-managed-by` label was `TOKEN-A`, `TOKEN-B`, `""`, and `"   "`:

        label=lumeflow-managed-by=TOKEN-A    -> TOKEN-A only
        label=lumeflow-managed-by=           -> the `""` container only
        label=lumeflow-managed-by=<3 spaces> -> the `"   "` container only
        label=lumeflow-managed-by            -> all four (key-presence form)
        label=lumeflow-managed-by= TOKEN-A   -> nothing at all (padded)

    `tests/docker_label_filter_semantics_docker_test.py` pins every one of those
    against a live daemon, so this docstring is enforced rather than believed.

    A blank value is therefore **not** the key-presence form, and refusing it is
    not about over-matching. Key-presence is the bare `key` with no `=`, which
    this function never emits; `key=` is an exact match against the empty string.
    Since `buildIdentityLabels` strips its token and omits the label entirely
    rather than ever writing a blank one, `key=` matches nothing this executor
    creates -- the sweep comes back confidently empty and concludes the run owns
    no containers. That is the hazard here: a silent wrong answer, not a widened
    one. The empty-*mapping* guard above is the opposite failure -- enumerating
    the whole host -- and none of this bears on it.

    Whitespace is stripped rather than passed through so that a value differing
    only by surrounding space cannot render a second, different filter. Of the
    two spellings, stripped is the one that can match: the daemon compares the
    term against the stored label byte for byte, which is why ` TOKEN-A ` above
    matched nothing, while `buildIdentityLabels` writes the token already
    stripped. The returned terms carry the stripped value because that is what
    the writer wrote. (The `docker` CLI is not a second opinion on this: its
    `--filter` parser runs `strings.TrimSpace` over the whole term before the
    daemon sees it, so `key=   ` collapses to `key=` there. Whitespace is a
    filter that finds nothing of ours down either path.)

    Stripping *before* the emptiness test is what makes `""` and `"   "` reach
    one refusal. Untested, `"   "` is truthy and would render `key=   ` -- a
    filter exactly as confidently empty as the blank one the guard exists to
    catch, and harder to see. Keys are treated identically: nothing about a
    label key makes surrounding whitespace meaningful, production writes them
    from constants that carry none, and a key that differs only by spacing has
    the same two-filters-for-one-intent problem a value does.

    Raises:
        ValueError: when `labels` is empty, or when any key or value is blank
            once stripped.
    """
    if not labels:
        raise ValueError(
            "labels must not be empty: this backend cannot list every container "
            "on the host, and an unfiltered listing is how a concurrently "
            "running stack's live operator gets found and removed."
        )
    terms: list[str] = []
    for key, value in labels.items():
        strippedKey = (key or "").strip()
        strippedValue = (value or "").strip()
        if not strippedKey or not strippedValue:
            raise ValueError(
                "every label key and value must be non-empty once stripped: "
                "Docker matches `key=` against the empty string exactly -- it "
                "is not the key-presence form, which is a bare key with no "
                "`=` -- and `buildIdentityLabels` omits a label rather than "
                "writing a blank token, so a blank or whitespace-only entry "
                "renders a filter matching nothing this executor created and "
                "leaves the sweep confidently reporting that the run owns no "
                f"containers; got {key!r}={value!r}"
            )
        # One term per entry, built from the stripped spelling. Not collapsed
        # through a dict: two keys differing only by whitespace are a caller
        # contradiction, and emitting both terms lets the conjunctive filter
        # match nothing rather than silently keeping whichever came last.
        terms.append(f"{strippedKey}={strippedValue}")
    return sorted(terms)


class DockerApiError(RuntimeError):
    """A Docker operation failed, carrying its classification structurally.

    The classification is a field rather than something a caller re-derives from
    the message, for the same reason `KubernetesApiError` carries its status: the
    retry decision turns on it, and parsing it back out of prose is how the two
    sides come to disagree.
    """

    def __init__(self, details: DockerFailureDetails) -> None:
        super().__init__(formatDockerFailureDetails(details))
        self.details = details

    def isRetryable(self) -> bool:
        return self.details.retryable


class DockerApiNotFoundError(DockerApiError):
    """The named container or image does not exist.

    Absence is a normal, load-bearing observation on this backend -- Destroy is
    idempotent and a pre-launch status read expects it -- so it is a distinct
    type rather than a message the caller greps.
    """


class DockerApiTimeoutError(RuntimeError):
    """A Docker operation did not complete inside its request timeout.

    Distinct from `DockerApiError` because a timeout carries no classification:
    the call may or may not have landed, so a create that times out has to be
    resolved by the name-conflict path on retry rather than treated as a failure.
    """

    def __init__(self, *, operation: str, timeoutSeconds: float) -> None:
        super().__init__(f"Docker {operation} timed out after {timeoutSeconds}s")
        self.operation = operation
        self.timeoutSeconds = timeoutSeconds


@dataclass(frozen=True)
class ContainerRunSpec:
    """Everything this backend is permitted to ask Docker to create.

    `command` is appended to the image's own `ENTRYPOINT`; there is no
    `entrypoint` field, because overriding the entrypoint of a customer-supplied
    operator image would replace whatever the image actually runs, which is
    unknowable. The Kubernetes backend makes the identical choice by rendering
    `args` rather than `command`.

    `binds` is one host directory published at one container path. That single
    mount is the whole point of this backend: it is what lets the operator
    resolve the Pod-contract socket path unchanged.

    `groupAdd` is the local analogue of the Pod's `fsGroup`. There is no `user`
    field on purpose -- forcing a uid would override the image's own `USER`,
    which Kubernetes never does, and would produce an image that works in exactly
    one of the two places.
    """

    name: str
    image: str
    command: Sequence[str] = ()
    env: Mapping[str, str] = field(default_factory=dict)
    labels: Mapping[str, str] = field(default_factory=dict)
    #: hostPath -> containerPath. Mounted read-write; the socket lives here.
    binds: Mapping[str, str] = field(default_factory=dict)
    #: Supplementary gids added to the container process, as strings.
    groupAdd: Sequence[str] = ()
    #: hostname -> address, rendered as `docker run --add-host`. See
    #: `local_launch_spec.LOCAL_EXTRA_HOSTS` for the single entry this backend
    #: sets and why it is not a Pod capability.
    extraHosts: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ObservedContainer:
    """The subset of `docker inspect` this backend reads.

    A flat dataclass rather than the SDK's nested `attrs` dictionary, so the
    status mapper is a pure function of named fields and a fake can populate a
    container that was OOM-killed without reproducing the daemon's JSON shape.
    """

    containerId: str
    name: str
    labels: Mapping[str, str] = field(default_factory=dict)
    #: Docker's own state string: created, running, paused, restarting, removing,
    #: exited, dead.
    status: str = ""
    running: bool = False
    exitCode: int = 0
    oomKilled: bool = False
    restartCount: int = 0
    #: RFC 3339, or `DOCKER_ZERO_TIMESTAMP` when never set.
    startedAt: str = ""
    finishedAt: str = ""
    #: The daemon's own error string for a container that failed to start.
    error: str = ""

    def getLabel(self, key: str) -> str:
        return str(self.labels.get(key, "") or "")


@runtime_checkable
class DockerApi(Protocol):
    """The only Docker operations the local operator executor may perform."""

    async def async_imageExists(self, *, image: str) -> bool:
        """Whether the local daemon can already run `image` without fetching it.

        Read-only, and that is the whole of its case for sitting on a protocol
        whose docstring above says these are the only Docker operations this
        backend may perform. It inspects one named image: it pulls nothing, so
        it cannot reach a registry; it creates and removes nothing, so it cannot
        mutate anything by accident; and it names one image rather than asking
        for a listing, so it cannot enumerate the daemon's image store any more
        than `async_listContainersByLabels` can enumerate its containers.

        **Three outcomes, not two**, and the third is why this is specified here
        rather than left to each implementation:

        * `True` -- a daemon answered, and the image is usable as it stands.
        * `False` -- a daemon answered, and it **definitely cannot serve this
          image from disk**. Absent is the ordinary reason; "present, but built
          for another platform" is the other one, and it belongs on this side of
          the line because the caller's response to both is the same and
          correct: fetch it. Nothing but a definite answer of that shape
          produces `False`.
        * a raise -- the question could not be answered at all: the daemon is
          unreachable, the socket is not permitted, the call timed out, or
          whatever replied was not answering about images.

        Collapsing the third into `False` is the exact failure this signature
        exists to prevent. A caller that reads "could not determine" as "not
        present" goes and pulls; the pull fails for the same underlying reason;
        and the original cause is now gone, replaced by a registry error about
        an image that may well have been on the disk the whole time. Absence of
        evidence is not evidence of absence, and a daemon outage reported as a
        missing image is the most expensive way to learn that.

        Raises `DockerApiError` for every condition other than a definite
        answer of the shape above, and `DockerApiTimeoutError` when the call did
        not complete inside its timeout.

        Implementations must translate *only* the backend's answer **about this
        image** into `False`, which is narrower than it sounds and narrower than
        the obvious implementation. A broad `except` that returns `False` is the
        first way to get this wrong; treating any not-found as absence is the
        second, and it is subtler. A generic 404 is not an answer about an
        image: something that is not a Docker daemon on the other end of
        `DOCKER_HOST` -- a proxy, an ingress, a stale port-forward -- answers
        404 to a request it does not route, and a check that read that as "the
        image is not here" would be inventing the one answer this method must
        never invent. See `DockerClientAdapter._isImageNotFound` for how the
        Docker SDK draws that line, and where it does not draw it for you."""
        ...

    async def async_pullImage(self, *, image: str) -> None:
        """Pull `image`, so a missing or unauthorized image is attributable to
        the pull rather than surfacing later as an opaque create failure.

        Raises `DockerApiError`; the failure's category separates "not found"
        from "not allowed" from "daemon is down"."""
        ...

    async def async_createContainer(self, *, spec: ContainerRunSpec) -> str:
        """Create, but do not start, a container. Returns its id.

        Raises `DockerApiError` whose message satisfies
        `isDockerNameConflictFailure` when the name is taken."""
        ...

    async def async_startContainer(self, *, containerId: str) -> None:
        """Start a previously created container."""
        ...

    async def async_inspectContainer(self, *, containerId: str) -> ObservedContainer:
        """Inspect by id. Raises `DockerApiNotFoundError` when absent."""
        ...

    async def async_findContainerByName(self, *, name: str) -> ObservedContainer | None:
        """Look up by exact name, returning `None` when absent.

        `None` rather than an exception because "no container at the managed
        name" is the ordinary pre-launch observation, not an error."""
        ...

    async def async_listContainersByLabels(
        self,
        *,
        labels: Mapping[str, str],
    ) -> Sequence[ObservedContainer]:
        """Containers carrying **every** one of `labels`, stopped ones included.

        Stopped ones included is the point of the operation, not a detail of it.
        `autoRemove` is absent from `ContainerRunSpec` by decision, so an
        operator that exited leaves an `Exited` container on the daemon until
        something removes it -- and those are exactly the containers a listing
        exists to find. A listing that returned only running containers would
        answer "nothing to reclaim" in the one case that matters.

        Matching is conjunctive: a container must carry every key with every
        value. `labels` is not a filter to narrow a host-wide listing, it *is*
        the listing's whole extent.

        Raises `ValueError` when `labels` is empty, or when any key or value in
        it is blank once stripped, rather than listing the daemon. The two
        guards answer opposite failures. An empty mapping would falsify this
        protocol's first claim -- that it cannot enumerate the host -- outright.
        A blank or whitespace-only value fails the other way: `label=key=` is an
        exact match against the empty string, not the key-presence form, and
        `buildIdentityLabels` never writes a blank token, so the listing comes
        back empty and the caller concludes this run owns nothing. See
        `buildLabelFilterTerms` for the measured filter semantics.
        """
        ...

    async def async_stopContainer(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> None:
        """SIGTERM the container and wait up to `timeoutSeconds` before SIGKILL.

        Already-stopped and already-absent both succeed, which is what makes
        Destroy idempotent."""
        ...

    async def async_removeContainer(self, *, containerId: str) -> None:
        """Remove the container. An absent container is success."""
        ...

    async def async_streamContainerLogs(self, *, containerId: str, logPath: str) -> None:
        """Begin streaming the container's stdout and stderr into `logPath`.

        Returns once the stream is attached, not once the container exits. Called
        after start, because a `created` container has no stream to follow; the
        retained log is replayed from its beginning.

        Raises `DockerApiError` or `DockerApiTimeoutError` when nothing could be
        attached, so that an empty log file is never silently attributed to the
        operator."""
        ...

    async def async_drainContainerLogs(
        self,
        *,
        containerId: str,
        timeoutSeconds: float,
    ) -> bool:
        """Wait for that follower to finish writing. `True` when it has.

        Attaching returns while the follower is still running -- it lives for
        the container's whole lifetime -- so between `async_removeContainer`
        and the last byte reaching the file there is a window in which the log
        is short of its final content. Anything that reads the file's *size* as
        a fact about the operator has to close that window first, and the one
        caller that does is the instance-directory reclamation: a follower still
        draining the operator's dying stack trace makes `operator.log` measure
        zero, and zero is the size that permits a delete.

        `False` means the follower did not finish inside `timeoutSeconds`, and
        it is a report rather than an error: no caller should treat a slow
        follower as a failed teardown. Callers that were going to delete
        something on the strength of the file's size must not.

        Idempotent, and `True` when there is no follower to wait for -- an
        adopted container, or a container whose attach failed. "Nothing is
        still writing" is the honest answer in both.
        """
        ...

    async def async_close(self) -> None:
        """Release transport resources, including any thread pool."""
        ...
