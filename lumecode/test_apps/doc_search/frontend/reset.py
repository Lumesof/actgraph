"""`/reset`: the app back to its startup state (APP_DESIGN.md section 6).

Startup state is no index, no crawl progress, no stored page or shard, and a
freshly started job, as after the first launch. `AppReset.async_reset` takes
the app there in order, each step reported through the status callback, and
stops at the first failure (raised as is, the error shown by the app):

1. **The job.** `lumectl jobs list` finds the app's job (as the start does);
   `lumectl jobs cancel` cancels it, and `jobs list` is polled every
   `pollSeconds` until it no longer lists the job (a cancelled job is terminal
   and listed only with `--all`), for at most `jobGoneTimeoutSeconds`. No job
   listed: nothing to cancel.
2. **The progress database.** As the user (the connection factory the
   migrations use: the gcloud identity `dbUser` names, never Application
   Default Credentials), one transaction deletes every row of the progress
   tables (`PROGRESS_TABLES`, children before `tab_indexes`). The schema and
   the front end's `doc_search_frontend_migrations` stay.
3. **The bucket.** Every object of `storageBucket` under the app's prefixes
   (`APP_OBJECT_PREFIXES`: `indexes/`, under which `fetch` writes raw pages,
   `extract` chunks, `embed` shards and version manifests) is listed and
   deleted through the GCS JSON API with the user's token, page by page, at
   most `deleteConcurrency` deletes at a time. A listed name outside the
   prefixes is never deleted; an object already gone (404) is not an error.

The app then runs its normal start (migrations, which find nothing to apply,
submit, connect). A config without `storageBucket` is refused before anything
is done (`refusal`).
"""

from __future__ import annotations

import asyncio
import logging
import time
from typing import Any, Awaitable, Callable, Optional
from urllib.parse import quote

import httpx

from lumecode.test_apps.doc_search.frontend.frontend_config import FrontendConfig
from lumecode.test_apps.doc_search.frontend.lumectl_access import Lumectl
from lumecode.test_apps.doc_search.frontend.progress_db_migrations import PROGRESS_TABLES, ConnectionFactory

LOG = logging.getLogger(__name__)

#: The object prefixes the app's operators write under (`gcs_objects`, `shard_format`).
APP_OBJECT_PREFIXES = ("indexes/",)
GCS_API = "https://storage.googleapis.com/storage/v1"
#: How long a cancelled job may stay listed before the reset gives up.
DEFAULT_JOB_GONE_TIMEOUT_SECONDS = 180.0
DEFAULT_POLL_SECONDS = 3.0
DEFAULT_DELETE_CONCURRENCY = 8
#: One GCS request; a hung one fails the reset rather than holding it.
GCS_TIMEOUT_SECONDS = 60.0
CANCEL_REASON = "doc_search /reset"
#: `tab_urls` and `tab_shards` reference `tab_indexes`, so they go first.
_DELETE_ORDER = ("tab_shards", "tab_urls", "tab_indexes")
assert set(_DELETE_ORDER) == set(PROGRESS_TABLES)

#: The user's OAuth access token for the GCS JSON API.
TokenProvider = Callable[[], Awaitable[str]]
StatusCallback = Callable[[str], None]


class ResetError(RuntimeError):
    """A reset step failed; the message says which and why."""


class AppReset:
    """Cancels the app's job, empties its progress tables and deletes its objects."""

    def __init__(
        self,
        config: FrontendConfig,
        *,
        lumectl: Lumectl,
        connectDatabase: ConnectionFactory,
        gcsClient: httpx.AsyncClient,
        token: TokenProvider,
        jobGoneTimeoutSeconds: float = DEFAULT_JOB_GONE_TIMEOUT_SECONDS,
        pollSeconds: float = DEFAULT_POLL_SECONDS,
        deleteConcurrency: int = DEFAULT_DELETE_CONCURRENCY,
        clock: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], Awaitable[Any]] = asyncio.sleep,
    ) -> None:
        if deleteConcurrency < 1:
            raise ValueError(f"deleteConcurrency must be at least 1, got {deleteConcurrency}")
        self._config = config
        self._lumectl = lumectl
        self._connectDatabase = connectDatabase
        self._gcsClient = gcsClient
        self._token = token
        self._jobGoneTimeoutSeconds = jobGoneTimeoutSeconds
        self._pollSeconds = pollSeconds
        self._deleteConcurrency = deleteConcurrency
        self._clock = clock
        self._sleep = sleep

    def refusal(self) -> Optional[str]:
        """Why the reset cannot run with this config, or None."""

        if not self._config.storageBucket:
            return "the config names no storageBucket (the app's bucket); add it to the config file to use /reset"
        return None

    async def async_reset(self, status: StatusCallback) -> None:
        refusal = self.refusal()
        if refusal is not None:
            raise ResetError(refusal)
        await self._async_cancelJob(status)
        await self._async_deleteRows(status)
        await self._async_deleteObjects(status)

    async def _async_cancelJob(self, status: StatusCallback) -> None:
        config = self._config
        status(f"Reset: looking for job {config.appId}...")
        job = await self._lumectl.async_findJob(config)
        if job is None:
            LOG.info(f"reset: no job of {config.appId} to cancel")
            return
        status(f"Reset: cancelling job {job.jobId}...")
        await self._lumectl.async_cancelJob(config, job.jobId, reason=CANCEL_REASON)
        deadline = self._clock() + self._jobGoneTimeoutSeconds
        while True:
            listed = await self._lumectl.async_findJob(config)
            if listed is None:
                LOG.info(f"reset: job {job.jobId} of {config.appId} is gone")
                return
            if self._clock() >= deadline:
                raise ResetError(
                    f"job {listed.jobId} is still listed ({listed.status}) {self._jobGoneTimeoutSeconds:.0f} s after "
                    "its cancel; /reset again once it is gone"
                )
            status(f"Reset: waiting for job {listed.jobId} to stop ({listed.status})...")
            await self._sleep(self._pollSeconds)

    async def _async_deleteRows(self, status: StatusCallback) -> None:
        status(f"Reset: deleting the crawl progress in {self._config.progressDatabase.database}...")
        connection = await self._connectDatabase()
        try:
            async with connection.transaction():
                for table in _DELETE_ORDER:
                    result = await connection.execute(f"DELETE FROM public.{table}")
                    LOG.info(f"reset: {table}: {result}")
        finally:
            await connection.close()

    async def _async_deleteObjects(self, status: StatusCallback) -> None:
        bucket = self._config.storageBucket
        token = await self._token()
        headers = {"Authorization": f"Bearer {token}"}
        deleted = 0
        semaphore = asyncio.Semaphore(self._deleteConcurrency)

        async def _async_delete(name: str) -> None:
            async with semaphore:
                response = await self._gcsClient.delete(
                    f"{GCS_API}/b/{quote(bucket, safe='')}/o/{quote(name, safe='')}",
                    headers=headers,
                    timeout=GCS_TIMEOUT_SECONDS,
                )
                if response.status_code not in (200, 204, 404):
                    raise ResetError(f"deleting gs://{bucket}/{name} failed: HTTP {response.status_code} {response.text[:200]}")

        for prefix in APP_OBJECT_PREFIXES:
            pageToken = ""
            while True:
                status(f"Reset: deleting gs://{bucket}/{prefix}... ({deleted} objects so far)")
                params = {"prefix": prefix, "fields": "items(name),nextPageToken"}
                if pageToken:
                    params["pageToken"] = pageToken
                response = await self._gcsClient.get(
                    f"{GCS_API}/b/{quote(bucket, safe='')}/o", params=params, headers=headers, timeout=GCS_TIMEOUT_SECONDS
                )
                if response.status_code != 200:
                    raise ResetError(f"listing gs://{bucket}/{prefix} failed: HTTP {response.status_code} {response.text[:200]}")
                page = response.json()
                names = [item.get("name", "") for item in page.get("items", [])]
                inside = [name for name in names if _isAppObject(name)]
                if len(inside) != len(names):
                    LOG.info(f"reset: {len(names) - len(inside)} listed objects outside {APP_OBJECT_PREFIXES} kept")
                await asyncio.gather(*(_async_delete(name) for name in inside))
                deleted += len(inside)
                pageToken = page.get("nextPageToken", "")
                if not pageToken:
                    break
        LOG.info(f"reset: deleted {deleted} objects of gs://{bucket}")


def _isAppObject(name: str) -> bool:
    return any(name.startswith(prefix) and len(name) > len(prefix) for prefix in APP_OBJECT_PREFIXES)
