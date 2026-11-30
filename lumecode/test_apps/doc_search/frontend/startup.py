"""The front end's start (APP_DESIGN.md section 6, item 1).

Two lumectl calls: `clusters list` for the cluster API URL, `jobs list` for the
job of the config's `appId`. If there is none, the front end deploys it: it
applies the progress database's migrations with the user's own credential
and grants the operators' database users their access (APP_DESIGN.md §6,
Migrations and grants), then runs `lumectl jobs submit --allow-loop` with the
config's init-arg overrides. The conversation then talks to the job through the SDK on
`Client(base_url=<cluster API URL>)`.

The front end connects only to a started job (`JOB_STATUS_STARTED`). A listed
job that is created but not started (`CREATED`, `READY`: a deploy whose start
never ran) is started with `lumectl jobs start` and listed again. A job still
being created (`SUBMITTED`) or being cancelled (`CANCEL_PENDING`) stops the
start with a message saying so; the user relaunches later.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from typing import Any, Callable, Optional

from lumecode.test_apps.doc_search.frontend.chat_session import ChatSession
from lumecode.test_apps.doc_search.frontend.frontend_config import FrontendConfig
from lumecode.test_apps.doc_search.frontend.lumectl_access import (
    JOB_STATUS_CANCEL_PENDING,
    JOB_STATUS_CREATED,
    JOB_STATUS_READY,
    JOB_STATUS_STARTED,
    JOB_STATUS_SUBMITTED,
    ListedJob,
    Lumectl,
)
from lumecode.test_apps.doc_search.frontend.progress_db_migrations import (
    ConnectionFactory,
    Migration,
    async_applyMigrations,
)
from lumesof.actgraph import Client, SyncJobClient

LOG = logging.getLogger(__name__)

class JobNotReadyError(RuntimeError):
    """The app's job exists but cannot take calls now; the message says why and what to do."""


#: Reports one step of the start to the user.
StatusCallback = Callable[[str], None]


@dataclass
class Connected:
    """A running job and the conversation with it."""

    clusterApiUrl: str
    deployed: bool
    client: Client
    session: ChatSession


class Startup:
    """Finds the app's job, deploying it when absent, and opens the conversation."""

    def __init__(
        self,
        config: FrontendConfig,
        *,
        lumectl: Lumectl,
        connectDatabase: ConnectionFactory,
        migrations: list[Migration],
        httpClient: Optional[Any] = None,
    ) -> None:
        """`httpClient` (an `httpx.AsyncClient`) is handed to the SDK `Client`; None lets the SDK make its own."""

        self._config = config
        self._lumectl = lumectl
        self._connectDatabase = connectDatabase
        self._migrations = migrations
        self._httpClient = httpClient

    async def async_connect(self, status: StatusCallback) -> Connected:
        config = self._config
        status(f"Looking up cluster {config.cluster}...")
        clusterApiUrl = await self._lumectl.async_clusterApiUrl(config)
        status(f"Looking for job {config.appId} on {clusterApiUrl}...")
        job = await self._lumectl.async_findJob(config)
        deployed = False
        if job is None:
            status(f"No job {config.appId}; migrating the progress database {config.progressDatabase.database}...")
            applied = await async_applyMigrations(
                self._connectDatabase,
                self._migrations,
                readWriteUsers=config.progressDatabase.readWriteDbUsers,
                readUsers=config.progressDatabase.readDbUsers,
            )
            status(f"Applied {len(applied)} migrations; submitting job {config.appId}...")
            jobId = await self._lumectl.async_submitJob(config)
            LOG.info(f"deployed {config.appId} as job {jobId}")
            deployed = True
        else:
            LOG.info(f"found job {job.jobId} for {config.appId} ({job.status})")
            await self._async_requireStarted(job, status)
        client = Client(base_url=clusterApiUrl, http_client=self._httpClient)
        session = ChatSession(SyncJobClient(rootClient=client, appId=config.appId))
        status(f"Connected to {config.appId}.")
        return Connected(clusterApiUrl=clusterApiUrl, deployed=deployed, client=client, session=session)

    async def _async_requireStarted(self, job: ListedJob, status: StatusCallback) -> None:
        config = self._config
        if job.status in (JOB_STATUS_CREATED, JOB_STATUS_READY):
            status(f"Job {job.jobId} is {job.status}; starting it...")
            await self._lumectl.async_startJob(config, job.jobId)
            restarted = await self._lumectl.async_findJob(config)
            if restarted is None:
                raise JobNotReadyError(f"job {job.jobId} is no longer listed after its start; relaunch to deploy again")
            job = restarted
        if job.status == JOB_STATUS_STARTED:
            return
        if job.status == JOB_STATUS_SUBMITTED:
            raise JobNotReadyError(
                f"job {job.jobId} ({config.appId}) is still being created ({job.status}); relaunch once "
                f"`lumectl jobs status --job-id {job.jobId}` shows it created"
            )
        if job.status == JOB_STATUS_CANCEL_PENDING:
            raise JobNotReadyError(
                f"job {job.jobId} ({config.appId}) is being cancelled ({job.status}); relaunch once it has "
                "stopped to deploy it again"
            )
        raise JobNotReadyError(
            f"job {job.jobId} ({config.appId}) is {job.status or 'of unknown status'}, not started; see "
            f"`lumectl jobs status --job-id {job.jobId}`"
        )
