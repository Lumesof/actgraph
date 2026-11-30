"""The cluster API gateway's configuration (managed cluster API boundary design §8)."""

from __future__ import annotations

from dataclasses import dataclass
import uuid

__all__ = ["ClusterApiConfig"]


@dataclass(frozen=True)
class ClusterApiConfig:
    """What `cluster_api_main.py` validated before startup.

    `cluster_id` is the cluster this gateway serves, `/v1/info` renders its
    canonical lower-case form, and every submission carries it as its
    `cluster_id`: a client cannot name another cluster. The three internal
    targets are `parseTarget` strings; the Flow adapter dials
    `flow_server_target`, trusting `flow_server_ca_cert_path` for a `tls://`
    one (empty: the system store), and the inject adapter dials
    `opnet_manager_target` the same way with `opnet_manager_ca_cert_path`.
    The sync adapter's sessions read the substrate's data-plane targets from
    `config_query_target` and dial both it and those targets trusting
    `flow_server_ca_cert_path`: under internal TLS every one of them is
    signed by the cluster's one internal CA.
    `min_sdk_version` is the lowest `ActGraph-SDK-Version` `/v1` accepts, a
    PEP 440 version string. `readiness_check_timeout_seconds` bounds each
    `/readyz` check; a check still running then counts as failed.

    A lifecycle route's deadline is the caller's `X-Lumesof-Timeout-Ms`, at
    most 90 s; without it, the request ceiling of 90 s (design §9,
    `deadlines.REQUEST_HOLD_SECONDS`, not a configuration field).

    `POST /v1/apps/{app_id}:invoke` and `:inject` resolve the app to its job
    through Flow Server and cache a started job's resolution for
    `app_resolution_ttl_seconds`, at most `app_resolution_cache_entries` apps,
    least recently used first out (`app_resolver.py`).

    `customer_jwt_audience` is the `aud` the optional customer JWT on invoke
    and inject must carry (design §10.3), the cluster ID by default.
    `cluster_api_main` fills it; no route verifies a customer JWT yet.

    `POST /v1/apps/{app_id}:invoke` keeps at most `max_sync_sessions` jobs'
    sessions, closes one idle for `sync_session_idle_seconds`, admits at most
    `max_inflight_invokes` calls in flight across the gateway and
    `max_inflight_invokes_per_job` for any one job, and at shutdown waits up
    to `sync_drain_seconds` for calls in flight before closing every session.

    Every request's body, on every route, is refused past
    `max_request_body_bytes` (64 MiB by default) before a route reads it; it
    is also the only bound on an inject or invoke payload.

    `service_identity_authority` is the cluster's (`lumesof` or `fake`,
    design §7.1, §10.2), required: on `lumesof` the job lifecycle routes and
    `GET /v1/podhealth` require the reusable cluster capability, verified
    against the keys fetched from the Capability Token Service at
    `cts_base_url` (`capability_gate.py`), and only a token whose `iss` is
    `cts_issuer` -- the Capability Token Service's `LUMESOF_CTS_ISSUER`
    (unified design §4.5) -- is accepted; on `fake` they are open, and
    `cts_base_url` and `cts_issuer` are empty.

    `allowed_origins` are the exact browser origins the gateway answers CORS
    for (design §9, "Browser access"); empty means no CORS. `control_namespace`
    is the namespace `GET /v1/podhealth` lists, empty meaning the pod's own
    (`pod_health.py`).

    `origin_bind`, a `tcp://` or `unix://` target, is the public origin
    listener (§7): the same app over TLS, requesting no client certificate,
    beside the plain-HTTP `--bind` listener. Empty means no origin listener.
    Its certificate and key are read from the mounted origin
    Secret in `origin_secret_dir` (`origin_tls.py`), polled every
    `origin_reload_seconds`. A request on it takes a token from its source
    IP's bucket, `origin_rate_per_ip` a second up to `origin_rate_burst`;
    over it, 429 `RESOURCE_EXHAUSTED` (`rate_limit.py`, design §9 "Origin
    limits"). A rate of 0 limits nothing.
    """

    cluster_id: uuid.UUID
    flow_server_target: str
    config_query_target: str
    opnet_manager_target: str
    service_identity_authority: str
    cts_base_url: str = ""
    cts_issuer: str = ""
    allowed_origins: tuple[str, ...] = ()
    control_namespace: str = ""
    min_sdk_version: str = "0"
    flow_server_ca_cert_path: str = ""
    readiness_check_timeout_seconds: float = 2.0
    opnet_manager_ca_cert_path: str = ""
    app_resolution_cache_entries: int = 10000
    app_resolution_ttl_seconds: float = 30.0
    customer_jwt_audience: str = ""
    max_request_body_bytes: int = 64 * 1024 * 1024
    max_sync_sessions: int = 256
    sync_session_idle_seconds: float = 600.0
    max_inflight_invokes: int = 512
    max_inflight_invokes_per_job: int = 64
    sync_drain_seconds: float = 10.0
    origin_bind: str = ""
    origin_secret_dir: str = ""
    origin_reload_seconds: float = 5.0
    origin_rate_per_ip: float = 500.0
    origin_rate_burst: int = 1000
