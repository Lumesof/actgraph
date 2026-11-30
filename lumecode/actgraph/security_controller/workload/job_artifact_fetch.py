"""Fetch a job artifact from LORe with the cluster's `image-puller` token.

Security Controller design §8.3, "Job artifact fetch", is the specification;
LORE_API_DESIGN.md "Job Artifacts" ("Consumer") is the contract the client
enforces. Flow Server holds no LORe credential, so a job submitted by LORe
reference is fetched here. `FlowServerApi.async_fetchJobArtifact` has already
authenticated Flow Server and verified the launch capability token, without
consuming it, before anything here runs; this module is the LORe request and
the mapping of its result to one outcome.

The client (`lore/v1/client/job_artifact_client.py`, `async_fetchJobArtifact`)
makes every consumer check: the manifest digest against the request, the job
shape before the layer is read, the 16 MiB cap on the declared size and on the
body, the layer digest and size. It follows LORe's `307` to storage with
`Authorization` and `Cookie` stripped. This module adds the deadline over the
whole fetch and the outcome classes of the design's table, read from the
error's `cause` and `leg`, never from its message.

**Secrecy.** The client's messages embed the storage URL -- the `307`
`Location`, whose query string is the storage capability -- on its
Content-Encoding, cap and transport paths. No message of the client's is
relayed: `FetchResult.message` and the log line are built here from the stage,
the cause, the HTTP status and the exception type. The `httpx` and `httpcore`
loggers write every request URL at INFO (`httpx==0.28.1` logs `request.url` for
every response), so constructing a fetcher holds both at WARNING; the
controller's own level is untouched. The bearer is never logged.
"""

from __future__ import annotations

import asyncio
import hashlib
import logging
import re
import time
from dataclasses import dataclass, field
from enum import Enum

import httpx

from lumecode.base.python.logging import lumesof_logging
from lumecode.actgraph.security_controller.workload.lore_token import (
    LoreTokenProvider,
)
from lumecode.lumesof.lore.v1.client.job_artifact_client import (
    CAUSE_CAP,
    CAUSE_DIGEST,
    CAUSE_NO_DIGEST_HEADER,
    CAUSE_SHAPE,
    CAUSE_SIZE,
    CAUSE_STATUS,
    LEG_LORE,
    LoreJobArtifactError,
    async_fetchJobArtifact,
)

__all__ = [
    "DEFAULT_FETCH_DEADLINE_SECONDS",
    "JOB_ARTIFACT_FETCH_EVENT",
    "SHA256_DIGEST_RE",
    "FetchOutcome",
    "FetchResult",
    "JobArtifactFetcher",
]

JOB_ARTIFACT_FETCH_EVENT = "lumesof.security_controller.job_artifact_fetch"

#: The bound over the whole fetch: manifest, redirect and layer. Sized so a
#: reference submit, fetch plus admission, completes inside lumectl's 80 s submit
#: bound under the edge's ~100 s origin limit (design §8.3, "Deadlines").
DEFAULT_FETCH_DEADLINE_SECONDS = 45.0

#: The only reference a submission may name: a digest, never a tag.
SHA256_DIGEST_RE = re.compile(r"sha256:[a-f0-9]{64}")

#: The causes that mean the fetched *content* failed verification: a digest
#: that does not match, a manifest that is not a job, a size that is not the
#: declared one or past the cap. Everything else about a failed fetch says
#: nothing about the artifact.
_CONTENT_CAUSES = frozenset({CAUSE_DIGEST, CAUSE_SHAPE, CAUSE_SIZE, CAUSE_CAP})

#: LORe answering without `Docker-Content-Digest` is LORe's protocol fault:
#: nothing of the artifact was read, so it is never `INVALID_ARTIFACT`.
_PROTOCOL_CAUSES = frozenset({CAUSE_NO_DIGEST_HEADER})

#: The `httpx` loggers that write request URLs at INFO.
_URL_LOGGERS = ("httpx", "httpcore")

structuredLogger = lumesof_logging.getLogger(__name__)


class FetchOutcome(Enum):
    """The design's outcome classes, `NOT_CONFIGURED` and `REJECTED_TOKEN` aside:
    those are decided before a fetcher is asked."""

    FETCHED = "fetched"
    NOT_FOUND = "not_found"
    FORBIDDEN = "forbidden"
    INVALID_ARTIFACT = "invalid_artifact"
    UNAVAILABLE = "unavailable"


@dataclass(frozen=True)
class FetchResult:
    outcome: FetchOutcome
    # The verified layer; empty unless `FETCHED`.
    job_bytes: bytes = field(default=b"", repr=False)
    layer_digest: str = ""
    size_bytes: int = 0
    # Built here, never from the client's message: no URL, no token.
    message: str = ""


class JobArtifactFetcher:
    """One LORe registry host, one token provider, one deadline."""

    def __init__(
        self,
        *,
        lore_registry_host: str,
        lore_token: LoreTokenProvider,
        deadline_seconds: float = DEFAULT_FETCH_DEADLINE_SECONDS,
        registry_client: httpx.AsyncClient | None = None,
        storage_client: httpx.AsyncClient | None = None,
    ) -> None:
        """`lore_registry_host` is `--lore-registry-host`, a bare host: production
        reaches it as `https://<host>` and only so. A `unix:///` target is passed
        through as is, for tests that serve LORe on a socket.

        `registry_client` and `storage_client` are the client's own seams, used
        as given and left open; without them the client builds and closes its
        own per fetch.
        """
        if not lore_registry_host:
            raise ValueError("lore_registry_host must be provided")
        if deadline_seconds <= 0:
            raise ValueError("deadline_seconds must be positive")
        self._baseUrl = (
            lore_registry_host
            if lore_registry_host.startswith("unix:")
            else f"https://{lore_registry_host}"
        )
        self._loreToken = lore_token
        self._deadlineSeconds = float(deadline_seconds)
        self._registryClient = registry_client
        self._storageClient = storage_client
        # Idempotent, and here rather than only in the binary's main, so a
        # fetcher built anywhere is URL-safe: these loggers would otherwise
        # write the signed storage URL at INFO on every download.
        for name in _URL_LOGGERS:
            urlLogger = logging.getLogger(name)
            if urlLogger.getEffectiveLevel() < logging.WARNING:
                urlLogger.setLevel(logging.WARNING)

    async def async_fetch(
        self, *, lore_instance: str, job_name: str, manifest_digest: str
    ) -> FetchResult:
        """The verified job bytes `manifest_digest` names, or why not."""
        started = time.monotonic()
        result, stage, statusCode = await self._async_fetchClassified(
            lore_instance=lore_instance,
            job_name=job_name,
            manifest_digest=manifest_digest,
        )
        structuredLogger.info(
            f"job artifact fetch {result.outcome.name} for {lore_instance}/jobs/"
            f"{job_name}@{manifest_digest}"
            + (f": {result.message}" if result.message else ""),
            event=JOB_ARTIFACT_FETCH_EVENT,
            attrs={
                "outcome": result.outcome.name,
                "stage": stage,
                "status_code": statusCode,
                "lore_instance": lore_instance,
                "job_name": job_name,
                "manifest_digest": manifest_digest,
                "size_bytes": result.size_bytes,
                "duration_seconds": round(time.monotonic() - started, 3),
            },
        )
        return result

    async def _async_fetchClassified(
        self, *, lore_instance: str, job_name: str, manifest_digest: str
    ) -> tuple[FetchResult, str, int | None]:
        token = await self._loreToken.async_token()
        if token is None:
            # `IdentityMissing` / `ImagePullerNotCertified`, or a mint failing
            # with nothing held: the cluster's fault, and retryable.
            return (
                FetchResult(
                    outcome=FetchOutcome.UNAVAILABLE,
                    message="no image-puller token is held yet",
                ),
                "token",
                None,
            )
        try:
            jobBytes = await asyncio.wait_for(
                async_fetchJobArtifact(
                    base_url_or_uds=self._baseUrl,
                    auth={"Authorization": f"Bearer {token.token}"},
                    lore_instance_slug=lore_instance,
                    job_name=job_name,
                    reference=manifest_digest,
                    registry_client=self._registryClient,
                    storage_client=self._storageClient,
                ),
                timeout=self._deadlineSeconds,
            )
        except LoreJobArtifactError as error:
            return (
                FetchResult(
                    outcome=_classify(error), message=_safeMessage(error)
                ),
                error.stage,
                error.statusCode,
            )
        except asyncio.TimeoutError:
            return (
                FetchResult(
                    outcome=FetchOutcome.UNAVAILABLE,
                    message=(
                        f"deadline: the fetch did not finish in "
                        f"{self._deadlineSeconds:g}s"
                    ),
                ),
                "deadline",
                None,
            )
        return (
            FetchResult(
                outcome=FetchOutcome.FETCHED,
                job_bytes=jobBytes,
                # The client returned these bytes only after they hashed to the
                # manifest's layer digest and matched its declared size.
                layer_digest=_sha256Digest(jobBytes),
                size_bytes=len(jobBytes),
            ),
            "done",
            200,
        )


def _classify(error: LoreJobArtifactError) -> FetchOutcome:
    """The design §8.3 table, by the error's class.

    Only LORe's own `403` and `404` say something about the request: the
    instance, repository or manifest is not this cluster's to read (an
    unknown instance slug is LORe's plain `403`, not a `404`), or does not
    exist. A storage-leg status says nothing about either, and a `401` is the
    cluster's own token refused, a cluster-side fault.
    """
    if error.cause in _PROTOCOL_CAUSES:
        return FetchOutcome.UNAVAILABLE
    if error.cause in _CONTENT_CAUSES:
        return FetchOutcome.INVALID_ARTIFACT
    if error.cause == CAUSE_STATUS and error.leg == LEG_LORE:
        if error.statusCode == 403:
            return FetchOutcome.FORBIDDEN
        if error.statusCode == 404:
            return FetchOutcome.NOT_FOUND
    return FetchOutcome.UNAVAILABLE


def _safeMessage(error: LoreJobArtifactError) -> str:
    """Stage, cause and status: never the client's message, which can carry
    the signed storage URL."""
    cause = error.cause or type(error).__name__
    status = f" http {error.statusCode}" if error.statusCode is not None else ""
    return f"{error.stage}: {cause}{status}"


def _sha256Digest(payload: bytes) -> str:
    return f"sha256:{hashlib.sha256(payload).hexdigest()}"
