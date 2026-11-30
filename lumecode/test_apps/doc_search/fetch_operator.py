"""`fetch`: fetches one page per task (APP_DESIGN.md sections 2.2, 2.3 and 2.6).

On the web (`--site web`, the default) `PageFetcher` GETs the task's URL with
httpx. It follows no redirect: a 3xx answer with a `Location` is reported
`REDIRECT` with the target made absolute against the task's URL
(`FetchResult.redirect_url`), nothing is stored, and the result also goes to
`extract`, which hands the target to `frontier` as the page's one link. So a
redirect's target passes the crawl's scope (host and path prefix),
robots.txt, depth and dedup like any discovered link, an http-to-https
upgrade included, and a redirect loop ends at the first URL already known
(the start page's first redirect rebases the index's scope onto the target:
`frontier`'s module docstring). The target loses its fragment. A redirect
without a usable `Location` (none, empty, or one that is not a URL) is
`FAILED`. It reads at most
`--max_page_bytes` (`--max_pdf_bytes`, 20 MiB by default, for an
`application/pdf` document), asking for `identity` encoding so the cap counts
what the server sends, and gives up after `--timeout_seconds`. A page it gets is
written to `gs://<bucket>/indexes/<index_id>/raw/<url_hash>` with its content
type and its final URL as the object's `url` metadata, then reported `OK` to
`frontier` and handed to `extract` by reference. Any other non-2xx answer, an
oversize page, a timeout, a malformed URL, a refused target and any other
HTTP failure are reported `FAILED` with the error text, and nothing goes to
`extract`. A GCS failure raises, so the delivery is retried.

**Which targets it reaches (section 2.6).** Every request goes through
`safe_http.GuardedHttp`: the host must resolve to globally routable addresses
only, the connection is pinned to the vetted address (original host in `Host`
and SNI), and only ports 80 and 443 are reached unless `--allowed_ports` names
more. The only URL `fetch` requests is the task's, which `frontier` checked
against the crawl's full scope (host and path prefix, robots.txt).

Idempotency (section 2.4): the raw object is named by the URL hash, and both
emits are made inside the delivery, so they are keyed on `currentMessageId()`.
A fetch is not repeatable, so a redelivered task (attempt above 1) first looks
for the raw object: when an earlier attempt stored it, the task is reported
`OK` from it again without fetching, and its `result` and `page` emits land in
the slots the earlier attempt used. Remaining limit: an earlier attempt that
reported `FAILED` and died before its delivery was acknowledged stored no
object, so a redelivery fetches again and may succeed; it then sends `page`
to `extract` while `frontier` keeps the first attempt's `FAILED` (the
`result` slot already holds it).

The bucket is written with the credential of the operator's workload
connection (`--connection_id`, section 5); the public web needs none.

`--site synthetic` keeps #8875's placeholder for the shape tests: it fetches
the synthetic site, which needs no network, waiting `fetch_ms` per page.
`first_attempt_ms`, when set, replaces `fetch_ms` on a task's first delivery
attempt only, so a shape test can hold a handler past its delivery lease and
see the task delivered again.

`fail_first_attempt`, when true, makes a task's first delivery attempt raise
before it emits anything, so the delivery is nacked and redelivered: the shape
test's redelivery scenario (the SDK renews a held delivery while its handler
runs, so a slow handler alone is not redelivered).
"""

from __future__ import annotations

import argparse
import asyncio
import logging
from typing import Iterable, Optional
from urllib.parse import urldefrag, urljoin

import httpx

from lumecode.test_apps.doc_search import doc_search_pb2
from lumecode.test_apps.doc_search import synthetic_site
from lumecode.test_apps.doc_search.crawl_constants import (
    HTTP_USER_AGENT,
    OUTCOME_FAILED,
    OUTCOME_OK,
    OUTCOME_REDIRECT,
    SITE_SYNTHETIC,
    SITE_WEB,
)
from lumecode.test_apps.doc_search.gcs_objects import GcsObjects, gsRef, rawObjectName
from lumecode.test_apps.doc_search.safe_http import (
    REDIRECT_STATUSES,
    GuardedHttp,
    OversizeBody,
    RefusedTarget,
    Resolver,
    UnreadableBody,
    newGuardedClient,
    parsePorts,
    readBody,
    resolveHost,
)
from lumesof.actgraph import Operator, Proto, googleCredentials, operator_ports

LOG = logging.getLogger(__name__)

DEFAULT_MAX_PAGE_BYTES = 5 * 1024 * 1024
DEFAULT_MAX_PDF_BYTES = 20 * 1024 * 1024
PDF_CONTENT_TYPE = "application/pdf"
DEFAULT_TIMEOUT_SECONDS = 20.0
USER_AGENT = HTTP_USER_AGENT
DEFAULT_CONTENT_TYPE = "application/octet-stream"
# GCS writes are not bounded by the page timeout: a slow write raises and the delivery is retried.
_GCS_TIMEOUT_SECONDS = 60.0


class _PageFailure(Exception):
    """The page cannot be fetched; its text is the FetchResult's error."""


class _Redirected(Exception):
    """The page answered with a redirect to `target` (absolute), which is not followed."""

    def __init__(self, status: int, target: str) -> None:
        super().__init__(f"HTTP {status} redirect to {target}")
        self.target = target


class PageFetcher:
    """Fetches one task's page from the web and stores it in the bucket."""

    def __init__(
        self,
        *,
        httpClient: httpx.AsyncClient,
        objects: GcsObjects,
        maxPageBytes: int = DEFAULT_MAX_PAGE_BYTES,
        maxPdfBytes: int = DEFAULT_MAX_PDF_BYTES,
        timeoutSeconds: float = DEFAULT_TIMEOUT_SECONDS,
        allowedPorts: Iterable[int] = (),
        resolver: Resolver = resolveHost,
    ) -> None:
        """`httpClient` must not follow redirects; the operator's also ignores the proxy environment."""

        if maxPageBytes < 1:
            raise ValueError(f"maxPageBytes must be at least 1, got {maxPageBytes}")
        if maxPdfBytes < 1:
            raise ValueError(f"maxPdfBytes must be at least 1, got {maxPdfBytes}")
        if timeoutSeconds <= 0:
            raise ValueError(f"timeoutSeconds must be positive, got {timeoutSeconds}")
        self._http = GuardedHttp(httpClient=httpClient, allowedPorts=allowedPorts, resolver=resolver)
        self._objects = objects
        self._maxPageBytes = maxPageBytes
        self._maxPdfBytes = maxPdfBytes
        self._timeoutSeconds = timeoutSeconds

    async def async_fetch(
        self, task: doc_search_pb2.FetchTask, *, redelivered: bool = False
    ) -> doc_search_pb2.FetchResult:
        """The task's outcome: `OK` with the stored page's reference, or `FAILED` with the error.

        `redelivered` (a delivery attempt above 1): a page an earlier attempt
        stored is reported again without fetching.
        """

        rawName = rawObjectName(task.index_id, task.url_hash)
        if redelivered:
            stored = await self._objects.async_stat(rawName)
            if stored is not None:
                LOG.info(f"fetch reuses the stored page index_id={task.index_id} url_hash={task.url_hash}")
                return self._ok(task, gsRef(self._objects.bucket, rawName), stored.contentType)
        try:
            finalUrl, contentType, body = await asyncio.wait_for(self._async_get(task.url), self._timeoutSeconds)
        except _Redirected as redirect:
            LOG.info(f"fetch got a redirect index_id={task.index_id} url={task.url}: {redirect}")
            return doc_search_pb2.FetchResult(
                index_id=task.index_id,
                url_hash=task.url_hash,
                outcome=OUTCOME_REDIRECT,
                redirect_url=redirect.target,
                depth=task.depth,
                attempt=task.attempt,
            )
        except (_PageFailure, RefusedTarget) as failure:
            return self._failed(task, str(failure))
        except (asyncio.TimeoutError, httpx.TimeoutException):
            return self._failed(task, f"timed out after {self._timeoutSeconds:g} s")
        except httpx.HTTPError as error:
            return self._failed(task, f"{type(error).__name__}: {error}")
        rawPageRef = await self._objects.async_write(
            rawName,
            body,
            contentType=contentType,
            metadata={"url": finalUrl},
        )
        return self._ok(task, rawPageRef, contentType)

    async def _async_get(self, url: str) -> tuple[str, str, bytes]:
        """(URL, content type, body) of `url`; raises `_Redirected` for a redirect, which is not followed."""

        async with self._http.async_get(
            url,
            headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
            timeout=self._timeoutSeconds,
        ) as (finalUrl, response):
            if response.status_code in REDIRECT_STATUSES:
                location = (response.headers.get("location") or "").strip()
                try:
                    target, _ = urldefrag(urljoin(finalUrl, location)) if location else ("", "")
                except ValueError:
                    target = ""
                if not target:
                    raise _PageFailure(f"HTTP {response.status_code} redirect without a usable Location from {finalUrl}")
                raise _Redirected(response.status_code, target)
            if not response.is_success:
                raise _PageFailure(f"HTTP {response.status_code} from {finalUrl}")
            contentType = response.headers.get("content-type") or DEFAULT_CONTENT_TYPE
            mediaType = contentType.split(";", 1)[0].strip().lower()
            limit = self._maxPdfBytes if mediaType == PDF_CONTENT_TYPE else self._maxPageBytes
            declared = response.headers.get("content-length")
            if declared is not None and declared.isdigit() and int(declared) > limit:
                raise _PageFailure(f"page is {declared} bytes, over the {limit}-byte limit: {finalUrl}")
            try:
                body = await readBody(response, limit)
            except OversizeBody:
                raise _PageFailure(f"page is over the {limit}-byte limit: {finalUrl}") from None
            except UnreadableBody as unreadable:
                raise _PageFailure(f"{unreadable}: {finalUrl}") from None
            return finalUrl, contentType, body

    @staticmethod
    def _ok(task: doc_search_pb2.FetchTask, rawPageRef: str, contentType: str) -> doc_search_pb2.FetchResult:
        return doc_search_pb2.FetchResult(
            index_id=task.index_id,
            url_hash=task.url_hash,
            outcome=OUTCOME_OK,
            raw_page_ref=rawPageRef,
            content_type=contentType,
            depth=task.depth,
            attempt=task.attempt,
        )

    @staticmethod
    def _failed(task: doc_search_pb2.FetchTask, error: str) -> doc_search_pb2.FetchResult:
        return doc_search_pb2.FetchResult(
            index_id=task.index_id,
            url_hash=task.url_hash,
            outcome=OUTCOME_FAILED,
            error=error,
            depth=task.depth,
            attempt=task.attempt,
        )


class FirstAttemptFailure(RuntimeError):
    """`fail_first_attempt`'s failure: the delivery is nacked and redelivered."""


def _parseBool(value: str) -> bool:
    if value.lower() in ("true", "1", "yes"):
        return True
    if value.lower() in ("false", "0", "no"):
        return False
    raise argparse.ArgumentTypeError(f"expected true or false, got {value!r}")


@operator_ports(
    {
        "ingress": [
            {
                "name": "task",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchTask.DESCRIPTOR.full_name,
            },
        ],
        "egress": [
            {
                "name": "result",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchResult.DESCRIPTOR.full_name,
            },
            {
                "name": "page",
                "serialization_format": Proto.opnet_types.OpNetPayloadType.PROTO,
                "type_url": doc_search_pb2.FetchResult.DESCRIPTOR.full_name,
            },
        ],
    }
)
class FetchOperator(Operator):
    def __init__(
        self,
        *,
        site: str = SITE_WEB,
        connection_id: str = "",
        bucket: str = "",
        max_page_bytes: int = DEFAULT_MAX_PAGE_BYTES,
        max_pdf_bytes: int = DEFAULT_MAX_PDF_BYTES,
        timeout_seconds: float = DEFAULT_TIMEOUT_SECONDS,
        allowed_ports: str = "",
        fetch_ms: int = 0,
        first_attempt_ms: int = 0,
        fail_first_attempt: bool = False,
        fetcher: Optional[PageFetcher] = None,
    ) -> None:
        """`fetcher`, when given, replaces the one built from the connection and bucket (tests)."""

        super().__init__()
        if site not in (SITE_WEB, SITE_SYNTHETIC):
            raise ValueError(f"--site must be {SITE_WEB} or {SITE_SYNTHETIC}, got {site!r}")
        if site == SITE_WEB and fetcher is None and (not connection_id or not bucket):
            raise ValueError("fetch on the web needs --connection_id and --bucket")
        self._site = site
        self._connectionId = connection_id
        self._bucket = bucket
        self._maxPageBytes = max_page_bytes
        self._maxPdfBytes = max_pdf_bytes
        self._timeoutSeconds = timeout_seconds
        self._allowedPorts = parsePorts(allowed_ports)
        self._fetchMs = fetch_ms
        self._firstAttemptMs = first_attempt_ms
        self._failFirstAttempt = fail_first_attempt
        self._fetcher = fetcher
        self._fetcherLock = asyncio.Lock()

    @classmethod
    def defineInitArgs(cls, parser: argparse.ArgumentParser) -> None:
        parser.add_argument("--site", choices=(SITE_WEB, SITE_SYNTHETIC), default=SITE_WEB)
        parser.add_argument("--connection_id", default="")
        parser.add_argument("--bucket", default="")
        parser.add_argument("--max_page_bytes", type=int, default=DEFAULT_MAX_PAGE_BYTES)
        parser.add_argument("--max_pdf_bytes", type=int, default=DEFAULT_MAX_PDF_BYTES)
        parser.add_argument("--timeout_seconds", type=float, default=DEFAULT_TIMEOUT_SECONDS)
        # Comma-separated ports allowed besides 80 and 443; none by default.
        parser.add_argument("--allowed_ports", default="")
        parser.add_argument("--fetch_ms", type=int, default=0)
        parser.add_argument("--first_attempt_ms", type=int, default=0)
        parser.add_argument("--fail_first_attempt", type=_parseBool, default=False)

    @Operator.on_ingress("task")
    async def async_handleTask(self, *, input_port: str, message):
        del input_port
        if not isinstance(message, doc_search_pb2.FetchTask):
            raise TypeError(f"FetchOperator expects FetchTask, got {type(message).__name__}")
        attempt = self.currentDeliveryAttempt() or 0
        LOG.info(
            f"fetch started index_id={message.index_id} url={message.url} depth={message.depth} attempt={attempt}"
        )
        if self._site == SITE_SYNTHETIC:
            result = await self._async_fetchSynthetic(message, attempt)
        else:
            result = await (await self._async_pageFetcher()).async_fetch(message, redelivered=attempt > 1)
        await self.async_emit(output_port="result", message=result)
        if result.outcome in (OUTCOME_OK, OUTCOME_REDIRECT):
            await self.async_emit(output_port="page", message=result)
        LOG.info(
            f"fetch handled index_id={message.index_id} url={message.url} depth={message.depth} "
            f"attempt={attempt} outcome={result.outcome}"
            + (f" error={result.error}" if result.error else "")
            + (f" redirect_url={result.redirect_url}" if result.redirect_url else "")
        )
        return Proto.opnet_types.Result(ok=True)

    async def _async_pageFetcher(self) -> PageFetcher:
        if self._fetcher is None:
            async with self._fetcherLock:
                if self._fetcher is None:
                    # googleCredentials refuses a thread with a running event loop.
                    credentials = await asyncio.to_thread(googleCredentials, self._connectionId)
                    self._fetcher = PageFetcher(
                        httpClient=newGuardedClient(),
                        objects=GcsObjects(
                            bucket=self._bucket,
                            credentials=credentials,
                            httpClient=httpx.AsyncClient(timeout=_GCS_TIMEOUT_SECONDS),
                        ),
                        maxPageBytes=self._maxPageBytes,
                        maxPdfBytes=self._maxPdfBytes,
                        timeoutSeconds=self._timeoutSeconds,
                        allowedPorts=self._allowedPorts,
                    )
        return self._fetcher

    async def _async_fetchSynthetic(
        self, message: doc_search_pb2.FetchTask, attempt: int
    ) -> doc_search_pb2.FetchResult:
        durationMs = self._firstAttemptMs if attempt == 1 and self._firstAttemptMs > 0 else self._fetchMs
        if durationMs > 0:
            await asyncio.sleep(durationMs / 1000)
        if attempt == 1 and self._failFirstAttempt:
            LOG.info(f"fetch fails its first attempt on purpose index_id={message.index_id} url={message.url}")
            raise FirstAttemptFailure(f"fail_first_attempt: {message.url}")
        if synthetic_site.pageNumber(message.url) is None:
            return doc_search_pb2.FetchResult(
                index_id=message.index_id,
                url_hash=message.url_hash,
                outcome=OUTCOME_FAILED,
                error=f"{message.url} is not on the synthetic site",
                depth=message.depth,
                attempt=message.attempt,
            )
        return doc_search_pb2.FetchResult(
            index_id=message.index_id,
            url_hash=message.url_hash,
            outcome=OUTCOME_OK,
            raw_page_ref=message.url,
            content_type=synthetic_site.CONTENT_TYPE,
            depth=message.depth,
            attempt=message.attempt,
        )


def main(argv: Optional[list[str]] = None) -> None:
    """Entrypoint: parse argv (including any operator init args) and run."""
    FetchOperator.runMain(argv)


if __name__ == "__main__":
    main()
