"""The Security Controller process: enroll until it serves, then serve health.

This is the binary of `//lumecode/actgraph/security_controller/SECURITY_CONTROLLER_DESIGN.md`
section 3, wired to the deployment contract of section 8.1. It does exactly
what section 9 says is possible today: it generates and persists an operational
key, enrolls the cluster with the Service Identity Manager, stores the returned
certificate, mints an operational access token with it, reports authenticated
health, and then keeps that certificate alive by renewing it at the midpoint of
its lifetime (`renewal.py`), and certifies and renews the two infrastructure
signing keys, `flow-server` and `image-puller` (`flow_server_identity.py`, one
manager per principal).

Three ordering decisions matter and are not obvious:

- **The health server starts before enrollment**, live but not ready. Kubernetes
  must see something answering during an enrollment that may retry for as long
  as the bootstrap token lives; a process that bound its health port only after
  enrolling would be killed by its own liveness probe first.
- **Readiness turns SERVING only after health is reported.** Design section 3
  is explicit that bootstrap completes when the Security Controller can mint an
  operational token and report authenticated health, not when the certificate
  lands. A process that could not mint -- an unusable certificate, a key that
  does not match it -- is enrolled and useless, and reporting SERVING for it
  would send work to a cluster that cannot authenticate. *Reported* means
  accepted by the configured reporter, and the configured reporter today is
  `LoggingHealthReporter`, so it means written to this process's structured log
  with `delivered=false`; Cluster Manager exposes no endpoint to deliver to, and
  design section 11 owns the path that will.
- **Renewal starts only after readiness is SERVING**, and its terminal outcomes
  end the loop rather than the process. Two of them do that. An expired
  operational certificate cannot be renewed and cannot be minted with, so
  readiness drops to NOT_SERVING and the pod stays up; recovery is Cluster
  Manager reprovisioning the cluster (Security Controller design section 4). A
  renewal that runs with no certificate persisted at all is a wiring bug this
  ordering makes unreachable, and it drops readiness immediately for the same
  reason. Everything else keeps the loop alive, including a Service Identity
  Manager that will not certify this cluster again: renewal is then blocked, the
  current certificate is still valid, readiness stays SERVING, and the loop
  polls on so that the expiry -- which is the real deadline -- is still observed
  when it arrives.
- **Infrastructure certification starts alongside renewal**, on the same
  precondition and with the same terminal-outcome discipline. It generates and
  certifies the `flow-server` and `image-puller` keys (`flow_server_identity.py`,
  design section 6).
  Nothing that route answers touches readiness, because the Security
  Controller's own identity is unaffected by it: a certificate over the wrong
  key stops that loop, and a Service Identity Manager that will not certify the
  key blocks it -- polling on with the calls removed -- and in both cases the
  cluster keeps serving. The only thing that ends this loop for the reason
  readiness cares about is the Security Controller's own certificate becoming
  unusable, and that is renewal's to report.
- **Every background loop runs under the same supervisor.** A loop that ends
  by returning has reached a documented dead end and stays ended -- that is the
  loop's own decision and `_async_supervise` does not second-guess it. A loop
  that raises something undocumented has hit a database blip, a socket reset or
  a bug, and killing renewal for the rest of the pod's life over one of those
  is how a Security Controller ends up SERVING with nothing renewing behind it.
  Those are logged and restarted with backoff, indefinitely. The supervisor
  never touches readiness: readiness is the renewal loop's expiry check, and
  that check runs again as soon as the loop restarts.
- **Workload identity certification starts alongside them**, on the same
  precondition. It issues and renews the per-identity certificates of design
  section 8.3 (`workload/certification.py`); a certificate returned over the
  wrong key stops that loop and touches neither readiness nor any other
  identity.
- **The Flow Server API server starts only after readiness is SERVING**, on its
  own grpclib server and its own bind. A cluster whose Security Controller is
  not enrolled admits nothing: it holds no credential to certify a workload
  identity with, so every admission it accepted would produce identities that
  never get a certificate. Refusing the connection outright is what makes Flow
  Server retry rather than submit jobs into a cluster that cannot run them. Its
  own server rather than the health one because the two have opposite exposure:
  the health port is a probe target nothing else dials (section 8.4), and this
  one is a ClusterIP Service reached from every operator namespace.
- **The identity-namespace loop starts before enrollment and independent of
  it.** It is the workload path of design section 8.3: it authenticates with
  the Kubernetes API rather than with the cluster's own certificate, and it
  gates nothing. A Security Controller whose enrollment is blocked still
  finishes the namespaces of admitted jobs and removes idle ones; a Security
  Controller that cannot reach the Kubernetes API still answers health and
  still holds every cluster credential. Neither direction may take the other
  out of service, so the loop never touches readiness and readiness never
  waits on it.
- **The process never exits on its own** once the health server is up. Every
  blocked enrollment outcome -- an expired bootstrap token, a cluster committed
  to another key, a certificate that does not match the persisted key -- leaves
  the process running and NOT_SERVING. Recovery is Cluster Manager replacing the
  Secret or tearing the cluster down (identity design section 6.1); a crash loop
  would replace that with a pod restarting forever and no readable state.
- **A blocked enrollment is retried, not parked.** The states above are almost
  all recoverable without a restart: a Secret is rewritten, a peer Security
  Controller commits the identity row it replaced under this one, Cluster
  Manager starts accepting health reports again. So enrollment runs in a
  backoff loop while readiness stays NOT_SERVING, and the loops below start on
  its first success. The single exception is an identity row wrapped under a
  scheme this binary does not implement: nothing this process does can read
  that row, so it is left as one ERROR and a NOT_SERVING pod.

Nothing here logs the bootstrap token, the cluster secret, or key material.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from pathlib import Path
from collections.abc import Mapping
from typing import Any, Awaitable, Callable, Optional
import argparse
import asyncio
import logging
import os
import re
import signal
import urllib.parse
import uuid

from grpclib.server import Server
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from lumecode.base.python.grpc_health.health_service import StandardGrpcHealthService
from lumecode.base.python.logging import lumesof_logging
from lumecode.base.python.net.target_parser import NetTarget
from lumecode.base.python.sqldb.crdb_async_utils import createAsyncEngine
from lumecode.iam.capability_token_service.api.client import HttpxCtsApiClient
from lumecode.iam.capability_token_service.api.key_cache import CapabilityKeyCache
from lumecode.iam.capability_token_service.api.verifier import (
    CachedCapabilityTokenVerifier,
)
from lumecode.iam.service_identity_manager.api.client import HttpxSimApiClient
from lumecode.iam.service_identity_manager.api.contract import SimApi
from lumecode.iam.common.token_env import TokenEnvError, readTokenEnv
from lumecode.actgraph.cluster.namespace_posture import FLOW_SERVER_SERVICE_ACCOUNT_NAME
from lumecode.actgraph.security_controller.cluster_manager_api import (
    HttpxClusterManagerApiClient,
)
from lumecode.actgraph.security_controller.custody.keys import (
    ClusterSecretKeyWrapper,
    KeyUnwrapError,
    WrapSchemeMismatchError,
    flowServerPrincipal,
    imagePullerPrincipal,
)
from lumecode.actgraph.security_controller.custody.store import (
    SecurityStore,
    SecurityStoreError,
)
from lumecode.actgraph.security_controller.enrollment import (
    EnrollmentCertificateMismatch,
    EnrollmentConfig,
    EnrollmentDifferentCsrCommitted,
    EnrollmentIntegrityError,
    EnrollmentRegenerationExhausted,
    EnrollmentWrapSchemeMismatch,
    EnrollmentOutcome,
    Enroller,
)
from lumecode.actgraph.security_controller.flow_server_identity import (
    FlowServerIdentityConfig,
    FlowServerIdentityManager,
    FlowServerIntegrityError,
)
from lumecode.actgraph.security_controller.health_report import (
    ClusterManagerHealthReporter,
    LoggingHealthReporter,
    OperationalCertificateRejected,
    ServiceIdentityTokenMinter,
    TokenMinter,
    TransientHealthReportError,
    async_reportEnrolledHealth,
)
from lumecode.actgraph.security_controller.origin_identity import (
    DEFAULT_ORIGIN_SECRET_NAME,
    OriginIdentityConfig,
    OriginIdentityManager,
)
from lumecode.actgraph.security_controller.renewal import (
    RenewalConfig,
    RenewalIntegrityError,
    Renewer,
)
from lumecode.actgraph.security_controller.workload.admission import (
    AdmissionConfig,
    JobAdmitter,
    newIdentityNamespaceName,
)
from lumecode.actgraph.security_controller.workload.certification import (
    WorkloadCertificationIntegrityError,
    WorkloadCertifier,
    WorkloadCertifierConfig,
)
from lumecode.actgraph.security_controller.workload.flow_server_api import (
    FlowServerApi,
    SecurityControllerApiService,
)
from lumecode.actgraph.security_controller.workload.incarnations import (
    IncarnationResolver,
)
from lumecode.actgraph.security_controller.workload.image_pull_connections import (
    ImagePullConnectionsReader,
)
from lumecode.actgraph.security_controller.workload.kubernetes_objects import (
    IdentityObjectManager,
)
from lumecode.actgraph.security_controller.workload.job_artifact_fetch import (
    JobArtifactFetcher,
)
from lumecode.actgraph.security_controller.workload.lore_token import (
    LoreTokenProvider,
)
from lumecode.actgraph.security_controller.workload.pull_credential import (
    PullCredentialComposer,
)
from lumecode.actgraph.security_controller.workload.registry_entries import (
    RegistryEntries,
)
from lumecode.actgraph.security_controller.workload.lazy_kubernetes_api import (
    LazyKubernetesApi,
)
from lumecode.actgraph.security_controller.workload.store import WorkloadStore
from lumecode.actgraph.security_controller.workload.token_exchange import TokenExchange
from lumecode.actgraph.security_controller.workload.trust import (
    SIM_ANCHORS_FILE_NAME as TRUST_SIM_ANCHORS_FILE_NAME,
)
from lumecode.actgraph.security_controller.workload.trust import (
    TrustMaterial,
    loadTrustMaterial,
)

SERVICE_NAME = "security-controller"

#: Where the bootstrap Secret is mounted, and the two file names inside it.
#: These are the container-side half of the Secret the cluster deployment
#: framework applies; `lumecode/actgraph/cluster/deploy_orchestration.py` owns
#: the Secret's name and keys and
#: `lumecode/actgraph/cluster/components.py` owns the mount path. The cluster
#: package has a test asserting the two agree, because a rename on either side
#: produces a pod that mounts a Secret it then cannot read.
DEFAULT_BOOTSTRAP_SECRET_DIR = "/etc/lumesof/security-controller/bootstrap"
BOOTSTRAP_TOKEN_FILE_NAME = "bootstrap-token"
CLUSTER_SECRET_FILE_NAME = "cluster-secret"

#: Where the wrapping key comes from (design section 5.1), named by
#: `--wrapping-key-source` and never inferred from which Secrets exist.
#: `bootstrap` -- the default, and every cluster rendered before the flag --
#: reads `cluster-secret` from `--bootstrap-secret-dir`; `dedicated` reads
#: `wrapping-key` from `--wrapping-key-secret-dir`, the immutable
#: `security-controller-wrapping-key` Secret, and nothing else. The cluster
#: package owns the Secret and the mount; `security_controller_interface_test`
#: compares these names with theirs.
WRAPPING_KEY_SOURCE_BOOTSTRAP = "bootstrap"
WRAPPING_KEY_SOURCE_DEDICATED = "dedicated"
WRAPPING_KEY_SOURCES = (WRAPPING_KEY_SOURCE_DEDICATED, WRAPPING_KEY_SOURCE_BOOTSTRAP)
DEFAULT_WRAPPING_KEY_SECRET_DIR = "/etc/lumesof/security-controller/wrapping-key"
WRAPPING_KEY_FILE_NAME = "wrapping-key"

DEFAULT_HEALTH_BIND = "unix:///var/run/lumesof/security-controller/health.sock"

#: The workload-facing API of design section 8.3. TCP 50076 is the port the
#: `security-controller` ClusterIP Service in the control namespace targets;
#: unlike the health port, this one is dialled by Flow Server and by operator
#: pods across namespaces. A UDS is accepted so a test can bind one.
DEFAULT_API_BIND = "tcp://0.0.0.0:50076"

#: Where Cluster Manager mounts the `security-controller-trust` ConfigMap of
#: design section 8.6, holding `sim-anchors.pem`; capability keys are discovered
#: through the CTS client, not mounted. The empty string is the one accepted way
#: to say "this deployment has no trust material": the API is then not served at
#: all, because a Security Controller that cannot verify Flow Server's bearer
#: could only refuse every call.
DEFAULT_TRUST_DIR = "/etc/lumesof/security-controller/trust"

#: Where the `fake`-mode fixed cluster capability token Secret is mounted, and
#: the file name inside it. Security Controller design section 8.7: `fake` mode
#: has no Capability Token Service, so lumectl -- which acts as Cluster Manager
#: there -- generates one 32-byte token per cluster, keeps it across redeploys,
#: and mounts it here. The cluster package owns the mount path and the Secret
#: key and `security_controller_interface_test` asserts they equal these, for
#: the same reason it does for the bootstrap Secret: a mount the binary does not
#: read is a pod that comes up and refuses every submission on the cluster.
#: Empty is the default and means `lumesof` mode: no fixed token is accepted at
#: all.
DEFAULT_FAKE_CAPABILITY_TOKEN_DIR = (
    "/etc/lumesof/security-controller/fake-capability-token"
)
FAKE_CAPABILITY_TOKEN_FILE_NAME = "token"

#: How the process reaches the Kubernetes API for the identity namespaces of
#: design section 8.3 step 4. `disabled` runs no object manager at all, which is
#: what a deployment that does not yet hold the ClusterRole of design section
#: 8.2 needs: without it every identity would stay `kubernetes_objects_ready`
#: false and the pass would log a 403 a minute forever.
KUBERNETES_MODE_IN_CLUSTER = "in-cluster"
KUBERNETES_MODE_KUBECONFIG = "kubeconfig"
KUBERNETES_MODE_DISABLED = "disabled"
KUBERNETES_MODES = (
    KUBERNETES_MODE_IN_CLUSTER,
    KUBERNETES_MODE_KUBECONFIG,
    KUBERNETES_MODE_DISABLED,
)

#: The namespace the Security Controller itself runs in, and the prefix every
#: identity namespace derives from. Normally injected from the Pod's own
#: metadata through the downward API.
DEFAULT_CONTROL_NAMESPACE = "actgraph"

ENROLLED_EVENT = "lumesof.security_controller.enrolled"
ENROLLMENT_BLOCKED_EVENT = "lumesof.security_controller.enrollment_blocked"
ENROLLMENT_RETRY_EVENT = "lumesof.security_controller.enrollment_retry"
ENROLLMENT_EXPIRY_READ_FAILED_EVENT = (
    "lumesof.security_controller.enrollment_expiry_read_failed"
)

#: How long the process waits before enrolling again after a blocked attempt,
#: and the ceiling that wait backs off to. Enrollment is not one-shot: most of
#: the ways it can be blocked are facts about a row or a Secret that another
#: process, or Cluster Manager, can change while this one waits, and a pod that
#: stopped looking would stay NOT_SERVING forever after a state that has since
#: cleared.
ENROLLMENT_RETRY_INITIAL_SECONDS = 5.0
ENROLLMENT_RETRY_MAX_SECONDS = 60.0
FAKE_CAPABILITY_TOKEN_EVENT = "lumesof.security_controller.fake_capability_token"
STARTING_EVENT = "lumesof.security_controller.starting"
LISTENING_EVENT = "lumesof.security_controller.health_listening"
API_LISTENING_EVENT = "lumesof.security_controller.api_listening"
API_DISABLED_EVENT = "lumesof.security_controller.api_disabled"
SHUTDOWN_EVENT = "lumesof.security_controller.shutdown"
BACKGROUND_LOOP_FAILED_EVENT = "lumesof.security_controller.background_loop_failed"
IDENTITY_OBJECTS_BLOCKED_EVENT = (
    "lumesof.security_controller.identity_objects_blocked"
)
ORIGIN_PULL_DISABLED_EVENT = "lumesof.security_controller.origin_pull_disabled"
#: `--scp-api-base-url` was given; it is accepted and ignored (design 8.3).
SCP_API_BASE_URL_IGNORED_EVENT = (
    "lumesof.security_controller.scp_api_base_url_ignored"
)

structuredLogger = lumesof_logging.getLogger(__name__)


class _EnrollmentAttempt(Enum):
    """How one pass of `_async_enrollAndReportHealth` finished.

    Three outcomes rather than a boolean, because "not enrolled" splits into
    two answers that must be treated differently: a state a later attempt can
    find changed, and one no attempt can change.
    """

    #: Enrolled, health reported, readiness SERVING. The loops start.
    SERVING = "serving"
    #: Blocked on something another actor can clear while this process waits:
    #: a bootstrap token Cluster Manager replaces in the mounted Secret, an
    #: identity row a peer Security Controller replaced under this process
    #: (`EnrollmentRowReplaced`), a health report Cluster Manager rejected for
    #: transport reasons. Each of those is a reason to look again.
    RETRY = "retry"
    #: Blocked on something no attempt can change. Seven states reach it, and
    #: what they share is that the next attempt reads exactly what this one
    #: read:
    #:
    #: - the uncertified identity row is wrapped under a scheme this binary
    #:   does not implement (`EnrollmentWrapSchemeMismatch`);
    #: - the *certified* identity row is, so enrollment returns
    #:   `ALREADY_ENROLLED` and health reporting cannot mint with it
    #:   (`WrapSchemeMismatchError` out of `async_reportEnrolledHealth`);
    #: - the *certified* identity row names this binary's own wrap scheme but
    #:   does not unwrap under the cluster secret it holds (`KeyUnwrapError`
    #:   out of `async_reportEnrolledHealth`). The wrapper is built once per
    #:   process from the mounted cluster-secret file, so the failure is a
    #:   constant of this process: a wrong or truncated Secret, or a corrupted
    #:   column, and every attempt unwraps the same bytes with the same key;
    #: - this process already replaced one unreadable uncertified row and found
    #:   the next one unreadable too (`EnrollmentRegenerationExhausted`);
    #: - the Service Identity Manager answered this cluster's CSR with a
    #:   certificate over another key, or one outside the delegation leaf
    #:   profile of identity design §4.1 (`EnrollmentCertificateMismatch`);
    #: - the Service Identity Manager holds a certificate for a CSR this
    #:   cluster no longer has, while the identity row is unchanged and still
    #:   uncertified, so nobody won a race and the cluster must be
    #:   reprovisioned (`EnrollmentDifferentCsrCommitted`);
    #: - the *stored* operational certificate is not a delegation leaf, so the
    #:   first mint refuses it on every attempt
    #:   (`OperationalCertificateRejected`), which is reachable only for a row
    #:   written before the persist sites checked the profile.
    #:
    #: All seven are cleared by a human -- a re-wrap migration, the peer binary
    #: that implements the row's scheme, the right cluster secret, a Service
    #: Identity Manager that reissues, or reprovisioning -- and none by this
    #: process waking up again. Retrying would replace one actionable ERROR
    #: with one a minute.
    #:
    #: A bare `EnrollmentIntegrityError` is deliberately *not* here: its one
    #: remaining case is the identity row being replaced under this process,
    #: which the next attempt reads differently. Neither is
    #: `REJECTED_DIFFERENT_CSR`, which now means only the half of
    #: `ALREADY_CERTIFIED_DIFFERENT_CSR` where a peer Security Controller won
    #: the enrollment race -- and the row that peer commits is one the next
    #: attempt reads as `ALREADY_ENROLLED`. Nor is any `SecurityStoreError`,
    #: for the same reason.
    TERMINAL = "terminal"


@dataclass(frozen=True)
class EnrollmentClassification:
    """What one exception out of the enrollment path means for this process.

    `attempt` is the answer `_async_enrollAndReportHealth` returns, `outcome`
    is the value of the `outcome` attribute on the `ENROLLMENT_BLOCKED_EVENT`
    record, and `message` is the sentence that record carries. All three are
    data rather than code so the classification is a table an operator and a
    test can both read, instead of an `except` ladder whose order is the only
    statement of precedence.
    """

    attempt: _EnrollmentAttempt
    outcome: str
    message: str


#: Every exception the enrollment path is *known* to raise, and what it means.
#:
#: This is the whole classifier. `_async_enrollAndReportHealth` runs enrollment,
#: health reporting and the readiness flip inside one `try` and looks the
#: failure up here, walking `type(error).__mro__` so the **most specific**
#: mapped class wins: `EnrollmentRegenerationExhausted` is found before its
#: `EnrollmentIntegrityError` base, and every `SecurityStore` error subclass
#: resolves through `SecurityStoreError`. `asyncio.CancelledError` never
#: reaches the lookup -- it is re-raised, because a cancelled process is
#: shutting down and not a blocked enrollment.
#:
#: Anything unmapped is `RETRY` with `unexpected_error`
#: (`_UNEXPECTED_ENROLLMENT_CLASSIFICATION`), which is the safe direction: a
#: Security Controller must never exit over enrollment state, and an exception
#: nobody enumerated is the least well understood reason to stop looking. The
#: exception type is on the record either way, so an unenumerated failure is
#: still diagnosable.
#:
#: `test_everyEnrollmentPathExceptionIsClassified` enumerates every concrete
#: exception class defined by `custody/keys.py`, `custody/store.py`,
#: `enrollment.py` and `health_report.py` and requires each one to resolve here
#: or to be named in `INTENTIONALLY_UNMAPPED`. A new exception type therefore
#: fails that test until somebody decides what it means, which is the point.
ENROLLMENT_OUTCOME_BY_EXCEPTION: dict[type[BaseException], EnrollmentClassification] = {
    # Terminal. The two schemes are the entire diagnosis, and both branches put
    # them on the record as `row_wrap_scheme` and `binary_wrap_scheme` so an
    # operator does not have to parse a sentence to find them. Retrying re-reads
    # a row this binary cannot unwrap and reaches this same line; what moves the
    # row is a re-wrap migration or the peer binary that implements its scheme.
    EnrollmentWrapSchemeMismatch: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="wrap_scheme_mismatch",
        message=(
            "Security Controller enrollment is blocked: the identity row is "
            "wrapped under a scheme this binary cannot unwrap"
        ),
    ),
    # The certified counterpart of the above, and it needs its own entry rather
    # than being swept into the generic retry: a rejected health report is
    # transport and Cluster Manager comes back, but a row wrapped under a scheme
    # this binary does not implement is read identically by every attempt
    # forever. `async_ensureEnrolled` returns `ALREADY_ENROLLED` without ever
    # touching the key, and minting is where the mismatch first surfaces.
    WrapSchemeMismatchError: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="wrap_scheme_mismatch",
        message=(
            "Security Controller health reporting is blocked: the certified "
            "identity row is wrapped under a scheme this binary cannot unwrap"
        ),
    ),
    # Terminal, and reachable only from health reporting: enrollment's own
    # unwrap catches this and regenerates instead (`_enrollableMaterial`), which
    # it can do because that row carries no certificate. A *certified* row that
    # does not unwrap is the opposite -- nothing may replace it -- and the
    # failure is constant for this process, because the wrapper is built once at
    # startup from the mounted cluster-secret file. Retrying unwraps the same
    # bytes with the same key a minute later. A wrong or truncated Secret, or a
    # corrupted column, is what produces it, and a human fixes both.
    KeyUnwrapError: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="key_unwrap_failed",
        message=(
            "Security Controller health reporting is blocked: the certified "
            "identity row does not unwrap under this binary's cluster secret"
        ),
    ),
    # Terminal. Both are the Service Identity Manager's answer to a CSR this
    # cluster sent, and both answer the next identical request the same way: a
    # certificate over a key this cluster does not hold or outside the leaf
    # profile, and a backend already committed to some other key for this
    # cluster. Neither is cleared by asking again.
    EnrollmentCertificateMismatch: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="certificate_mismatch",
        message=(
            "Security Controller enrollment is blocked: the Service Identity "
            "Manager's answer is one no further attempt can change"
        ),
    ),
    EnrollmentDifferentCsrCommitted: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="different_csr_committed",
        message=(
            "Security Controller enrollment is blocked: the Service Identity "
            "Manager's answer is one no further attempt can change"
        ),
    ),
    # Terminal, because the bound it reports is the one thing here a retry
    # actively defeats: every attempt that regenerates mints a new operational
    # key, and the state that gets here -- a corrupted column, or a peer pod
    # holding a different cluster secret -- is not one this process clears by
    # waking up.
    EnrollmentRegenerationExhausted: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="regeneration_exhausted",
        message=(
            "Security Controller enrollment is blocked: the uncertified "
            "identity row is unreadable again after this process already "
            "replaced it once"
        ),
    ),
    # Terminal. The stored certificate is not a delegation leaf, so every
    # attempt mints with the same bytes and is refused identically. Only the
    # Service Identity Manager reissuing clears it. Reachable only for a row
    # written before the persist sites checked the profile, which is why it is a
    # state rather than an assertion.
    OperationalCertificateRejected: EnrollmentClassification(
        attempt=_EnrollmentAttempt.TERMINAL,
        outcome="certificate_profile",
        message=(
            "Security Controller health reporting is blocked: the stored "
            "operational certificate is not a usable delegation leaf"
        ),
    ),
    # `RETRY`, and it must stay *below* its terminal subclasses in specificity,
    # which the MRO walk guarantees. The case that makes it right is
    # `EnrollmentRowReplaced`: another Security Controller for the same cluster
    # replaced the identity row while a certificate for the old row was in
    # flight, and the row it committed is one this process can enroll against on
    # its next pass.
    EnrollmentIntegrityError: EnrollmentClassification(
        attempt=_EnrollmentAttempt.RETRY,
        outcome="integrity_error",
        message=(
            "Security Controller enrollment is blocked and cannot make progress"
        ),
    ),
    # `RETRY`. Every one of these says the identity row changed under this
    # process: a peer created it (`IdentityAlreadyExists`), replaced it
    # (`IdentityNotReplaceable`, `EnrollmentRowReplaced`), or deleted and
    # recreated it between two reads (`IdentityMissing`). The losing pod of a
    # two-pod race reads `ALREADY_ENROLLED` off the winner's row on its next
    # attempt. The load `async_reportEnrolledHealth` starts with resolves here
    # too. The certificate-expiry read for `ENROLLED_EVENT` does not:
    # `_async_certificateExpiryForLog` is best-effort and swallows its own
    # failure.
    SecurityStoreError: EnrollmentClassification(
        attempt=_EnrollmentAttempt.RETRY,
        outcome="store_conflict",
        message=(
            "Security Controller enrollment is blocked: the identity row "
            "changed under this attempt"
        ),
    ),
}


#: Exception types the enrollment path defines that deliberately have no entry
#: above, each with the reason. The point of naming them is that
#: `test_everyEnrollmentPathExceptionIsClassified` accepts a class only if it is
#: classified *or* listed here, so "we thought about it" and "we forgot" stop
#: looking the same.
INTENTIONALLY_UNMAPPED: dict[type[BaseException], str] = {
    TransientHealthReportError: (
        "never escapes: `async_reportEnrolledHealth` retries it forever on its "
        "own capped backoff, which is design section 3's rule that a Cluster "
        "Manager that is briefly away is not an enrollment outcome at all"
    ),
}


#: What an exception with no entry in the table means. `RETRY`, deliberately: a
#: Security Controller must never exit over enrollment state, and the type is on
#: the record so an unenumerated failure is diagnosable rather than invisible.
_UNEXPECTED_ENROLLMENT_CLASSIFICATION = EnrollmentClassification(
    attempt=_EnrollmentAttempt.RETRY,
    outcome="unexpected_error",
    message=(
        "Security Controller enrollment failed unexpectedly; it will try again"
    ),
)


def enrollmentClassificationForType(
    exception_type: type[BaseException],
) -> Optional[EnrollmentClassification]:
    """The table's entry for `exception_type`, most specific first, or `None`.

    The MRO walk is what makes "most specific wins" a property of the exception
    hierarchy rather than of the order entries were written in, so adding
    `EnrollmentRegenerationExhausted` next to its `EnrollmentIntegrityError`
    base cannot accidentally make it retryable.

    `None` means "no decision was recorded for this type", which is the
    question `test_everyEnrollmentPathExceptionIsClassified` asks of every
    exception class the enrollment path defines. `classifyEnrollmentFailure` is
    what turns that into the running process's answer.
    """
    for candidate in exception_type.__mro__:
        classification = ENROLLMENT_OUTCOME_BY_EXCEPTION.get(candidate)
        if classification is not None:
            return classification
    return None


def classifyEnrollmentFailure(error: BaseException) -> EnrollmentClassification:
    """What `error` means for this attempt. Total by construction.

    An unmapped type gets `_UNEXPECTED_ENROLLMENT_CLASSIFICATION`: `RETRY`,
    with the type on the record.

    `asyncio.CancelledError` is the caller's to re-raise before calling this; it
    is not an enrollment outcome.
    """
    return (
        enrollmentClassificationForType(type(error))
        or _UNEXPECTED_ENROLLMENT_CLASSIFICATION
    )


def _enrollmentFailureAttrs(
    *, cluster_id: uuid.UUID, error: BaseException,
    classification: EnrollmentClassification,
) -> dict[str, Any]:
    """The structured attributes for one `ENROLLMENT_BLOCKED_EVENT` record.

    `exception_type` is unconditional now that the classifier is a table: the
    `outcome` names the *class* of blockage and the type names the exception
    that produced it, which is what keeps a failure that resolved through a base
    class -- or through no entry at all -- diagnosable.

    The two wrap-scheme errors carry the schemes that disagree, and those two
    names are the entire diagnosis, so they go on the record as their own
    attributes rather than only inside the reason sentence.
    """
    attrs: dict[str, Any] = {
        "cluster_id": str(cluster_id),
        "outcome": classification.outcome,
        "exception_type": type(error).__name__,
        "reason": str(error),
    }
    expected = getattr(error, "expected", None)
    found = getattr(error, "found", None)
    if isinstance(expected, str) and isinstance(found, str):
        attrs["row_wrap_scheme"] = found
        attrs["binary_wrap_scheme"] = expected
    return attrs


def _defaultSimApiFactory(base_url: str) -> SimApi:
    return HttpxSimApiClient(base_url=base_url)


def _defaultClusterManagerApiFactory(base_url: str) -> HttpxClusterManagerApiClient:
    return HttpxClusterManagerApiClient(base_url=base_url)


def _buildRegistryClusterManagerApi(
    args: argparse.Namespace,
    *,
    cluster_manager_api_factory: Optional[
        Callable[[str], HttpxClusterManagerApiClient]
    ],
) -> HttpxClusterManagerApiClient:
    """The client the registry entries acquire through (design section 8.3).

    Built by `cluster_manager_api_factory` from `--cluster-manager-api-base-url`
    when that is set. Empty, it is an unconfigured client that dials nothing:
    `RegistryEntries` reads its empty `baseUrl()` and skips every mapping.
    """
    baseUrl = str(args.cluster_manager_api_base_url)
    if not baseUrl:
        return HttpxClusterManagerApiClient(base_url="")
    return (cluster_manager_api_factory or _defaultClusterManagerApiFactory)(baseUrl)


def _defaultClock() -> datetime:
    return datetime.now(timezone.utc)


def _readClusterSecret(path: Path) -> bytes:
    """The raw cluster secret the deployment framework mounted.

    Raw bytes, not text: a Kubernetes Secret's `data` is base64 by definition
    and the kubelet writes the decoded value into the mounted file, so what
    the deploy generated -- 32 random bytes -- is exactly what is read here.
    Both deployers (`lumectl clusters create` and the Cluster Manager's
    kubectl deployer) write it that way and their tests assert it. This used
    to decode the file as base64 text, which was the one reader that
    disagreed: the first GKE deploy of this binary crash-looped on
    `UnicodeDecodeError` before enrolling. The bytes are not stripped or
    otherwise interpreted -- any transformation here is a key nobody else can
    reproduce -- and `ClusterSecretKeyWrapper` enforces the minimum length.
    """
    data = path.read_bytes()
    if not data:
        raise ValueError(f"the cluster secret file {path} is empty")
    return data


def _readWrappingKey(args: argparse.Namespace) -> bytes:
    """The bytes `ClusterSecretKeyWrapper` wraps under, from the source
    `--wrapping-key-source` names (design section 5.1).

    `bootstrap` reads `cluster-secret` from the bootstrap Secret exactly as
    before the flag. `dedicated` reads `wrapping-key` from
    `--wrapping-key-secret-dir` only and never falls back to the bootstrap
    Secret: a missing, unreadable or empty file stops startup with
    `ValueError` naming the path, as an empty cluster-secret file does. A
    fallback would wrap new keys under a secret the cluster's recovery cannot
    re-create. The bytes are never logged.
    """
    source = str(args.wrapping_key_source)
    if source == WRAPPING_KEY_SOURCE_BOOTSTRAP:
        return _readClusterSecret(Path(args.bootstrap_secret_dir) / CLUSTER_SECRET_FILE_NAME)
    if source != WRAPPING_KEY_SOURCE_DEDICATED:
        raise ValueError(f"--wrapping-key-source must be one of {WRAPPING_KEY_SOURCES}; got {source!r}")
    path = Path(args.wrapping_key_secret_dir) / WRAPPING_KEY_FILE_NAME
    try:
        data = path.read_bytes()
    except OSError as exc:
        raise ValueError(
            f"--wrapping-key-source=dedicated: the wrapping key file {path} cannot be read "
            f"({type(exc).__name__}); the Security Controller reads its wrapping key from the "
            f"mounted security-controller-wrapping-key Secret only and does not start without it"
        ) from None
    if not data:
        raise ValueError(f"--wrapping-key-source=dedicated: the wrapping key file {path} is empty")
    return data


def _readFixedCapabilityToken(args: argparse.Namespace) -> Optional[bytes]:
    """The `fake`-mode fixed cluster capability token, or `None` (design 8.7).

    Read once, at startup, beside the cluster secret and for the same reason: a
    pod whose mounted token file is missing or empty would answer
    `REJECTED_TOKEN` to every submission on the cluster, and a pod that never
    started is far easier to diagnose than one that came up healthy and refused
    everything. Whitespace is stripped because a Secret written with a trailing
    newline is the normal case and the bearer never carries one.

    The token itself is never logged, and neither is its length.
    """
    path = str(args.fake_capability_token_path).strip()
    if not path:
        return None
    text = Path(path).read_text(encoding="utf-8").strip()
    if not text:
        raise ValueError(
            f"the fake capability token file {path} is empty; --fake-capability-"
            f"token-path names the mounted fixed cluster token of design 8.7"
        )
    return text.encode("utf-8")


async def async_run(
    args: argparse.Namespace,
    *,
    sim_api_factory: Optional[Callable[[str], SimApi]] = None,
    kubernetes_api_factory: Optional[Callable[[argparse.Namespace], Any]] = None,
    clock: Callable[[], datetime] = _defaultClock,
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep,
    stop_event: Optional[asyncio.Event] = None,
    minter: Optional[TokenMinter] = None,
    reporter: Optional[ClusterManagerHealthReporter] = None,
    renewal_config: RenewalConfig = RenewalConfig(),
    flow_server_config: FlowServerIdentityConfig = FlowServerIdentityConfig(),
    workload_certifier_config: WorkloadCertifierConfig = WorkloadCertifierConfig(),
    cluster_manager_api_factory: Optional[
        Callable[[str], HttpxClusterManagerApiClient]
    ] = None,
    origin_config: OriginIdentityConfig = OriginIdentityConfig(),
) -> None:
    """Run the Security Controller until it is asked to stop.

    The injected collaborators are the genuinely external ones: the Service
    Identity Manager, time, and the sleep enrollment backs off with, plus the
    two health-report seams. `minter` defaults to the real
    `ServiceIdentityTokenMinter` over `clock` -- there is no fake minter, so a
    test that injects one is minting for real with a different clock.
    `reporter` defaults to `LoggingHealthReporter` because Cluster Manager has
    no endpoint yet. `stop_event` lets a test end the idle wait; production
    leaves it `None` and gets one driven by SIGTERM. `renewal_config` is
    injectable so a test can poll faster than the five-minute production
    interval; every other renewal parameter is a design constant, and
    `flow_server_config` is the same seam for Flow Server certification, and
    `workload_certifier_config` for workload identity issuance and renewal.
    `kubernetes_api_factory` is the same kind of seam as `sim_api_factory` and
    exists for the same reason: the API server is external, and the only fake
    this stack allows for it is `FakeKubernetesApi`, which a test injects here
    so the identity-namespace loop and the token exchange of design section 8.3
    run in-process against it. Production leaves it `None` and gets whatever
    `--kubernetes-mode` names. `cluster_manager_api_factory` builds the clients
    of the origin pull (design section 6.1) and of the registry entries
    (design section 8.3) from `--cluster-manager-api-base-url`, so a test can
    give them an
    `httpx.MockTransport`; `origin_config` is that loop's poll seam.
    """
    bootstrapDir = Path(args.bootstrap_secret_dir)
    healthTarget = NetTarget.parseTarget(str(args.health_bind))
    structuredLogger.info(
        "Security Controller starting",
        event=STARTING_EVENT,
        attrs={
            "cluster_id": str(args.cluster_id),
            "sim_api_base_url": str(args.sim_api_base_url),
            # Not secrets: the token environment it mints and verifies with
            # (unified design section 4.5).
            "sim_issuer": str(args.token_env.simIssuer),
            "cts_issuer": str(args.token_env.ctsIssuer),
            "ordinary_audience": str(args.token_env.ordinaryAudience),
            "identity_audience": str(args.token_env.identityAudience),
            "services_audience": str(args.token_env.servicesAudience),
            "bootstrap_secret_dir": str(bootstrapDir),
            # The source and where it is read, never the key (design 5.1).
            "wrapping_key_source": str(args.wrapping_key_source),
            "wrapping_key_secret_dir": str(args.wrapping_key_secret_dir),
            "health_bind": str(args.health_bind),
            # Not a secret: the public cts.api frontend, or empty in `fake`
            # mode and with no trust material (design section 8.6).
            "cts_base_url": str(args.cts_base_url),
        },
    )
    if str(args.scp_api_base_url):
        # An older Cluster Manager may still render the flag; nothing reads it
        # (design section 8.3).
        structuredLogger.info(
            "--scp-api-base-url is set and ignored: registry entries are "
            "acquired from Cluster Manager at --cluster-manager-api-base-url",
            event=SCP_API_BASE_URL_IGNORED_EVENT,
            attrs={
                "scp_api_base_url": str(args.scp_api_base_url),
                "cluster_manager_api_base_url": str(args.cluster_manager_api_base_url),
            },
        )

    wrapper = ClusterSecretKeyWrapper(cluster_secret=_readWrappingKey(args))
    # Read here, beside the cluster secret and before anything binds, for the
    # same reason: a deployment whose mounted trust material is missing or
    # malformed cannot serve admission at all, and a pod that came up healthy
    # and then refused every call is far harder to diagnose than one that never
    # started. The empty directory is the explicit opt-out, not a fallback.
    fixedCapabilityToken = _readFixedCapabilityToken(args)
    trustMaterial = _loadTrustMaterial(args)
    ctsBaseUrl = _checkCapabilityKeySource(
        args,
        trust_material=trustMaterial,
        fixed_capability_token=fixedCapabilityToken,
    )
    if fixedCapabilityToken is not None:
        structuredLogger.info(
            "fake-mode fixed capability token in use; job admission does not "
            "verify CTS signatures",
            event=FAKE_CAPABILITY_TOKEN_EVENT,
            attrs={"cluster_id": str(args.cluster_id)},
        )
    # Through the shared helper rather than `create_async_engine` directly, as
    # Flow Server does: the runtime ConfigMap publishes the URL in libpq form
    # with `?sslmode=disable`, which asyncpg rejects as an unknown `connect()`
    # argument. The helper strips it and passes `ssl=False` instead. The first
    # GKE deploy failed every enrollment attempt on exactly that. Isolation is
    # stated because the helper would otherwise default to SERIALIZABLE, and
    # this binary was written and tested against PostgreSQL's READ COMMITTED.
    engine = createAsyncEngine(
        str(args.security_database_url),
        pool_pre_ping=True,
        isolation_level="READ COMMITTED",
    )
    sessionMaker = async_sessionmaker(
        engine, expire_on_commit=False, class_=AsyncSession
    )
    store = SecurityStore(session_maker=sessionMaker)
    simApi = (sim_api_factory or _defaultSimApiFactory)(str(args.sim_api_base_url))

    # `lumesof` mode: the Capability Token Service's keys are discovered through
    # the CTS client (design section 8.6, CTS design section 9). Built here;
    # the first fetch and the refresh loop start once the health server is
    # live, below, and both stop with the process.
    ctsClient: Optional[HttpxCtsApiClient] = None
    keyCache: Optional[CapabilityKeyCache] = None
    verifier: Optional[CachedCapabilityTokenVerifier] = None
    if ctsBaseUrl is not None:
        ctsClient = HttpxCtsApiClient(base_url=ctsBaseUrl)
        keyCache = CapabilityKeyCache(fetch_keys=ctsClient.async_getVerificationKeys)
        verifier = CachedCapabilityTokenVerifier(
            cache=keyCache, clock=lambda: int(clock().timestamp())
        )

    healthService = StandardGrpcHealthService()
    server = Server([healthService])
    healthSocketPath = healthTarget.getPath()
    if healthSocketPath is not None:
        Path(healthSocketPath).parent.mkdir(parents=True, exist_ok=True)
    await healthTarget.async_bindGrpclibServer(server)
    # Live but not ready: enrollment has not run, and the readiness probe must
    # not report a Security Controller that holds no certificate as serving.
    await healthService.async_setLive()
    structuredLogger.info(
        "Security Controller health server listening",
        event=LISTENING_EVENT,
        attrs={"health_bind": str(args.health_bind)},
    )

    # Every token this process mints carries SIM's issuer: SIM certified every
    # key it mints with (unified design section 4.5).
    tokenMinter = (
        minter
        if minter is not None
        else ServiceIdentityTokenMinter(clock, issuer=str(args.token_env.simIssuer))
    )
    stopEvent = stop_event if stop_event is not None else asyncio.Event()
    renewalTask: Optional[asyncio.Task[None]] = None
    flowServerTask: Optional[asyncio.Task[None]] = None
    imagePullerTask: Optional[asyncio.Task[None]] = None
    workloadCertifierTask: Optional[asyncio.Task[None]] = None
    originTask: Optional[asyncio.Task[None]] = None
    clusterManagerApi: Optional[HttpxClusterManagerApiClient] = None
    # The infrastructure identity managers are constructed here, before the
    # identity object manager, because the pull-credential composer mints the
    # `image-puller` token through one of them. Constructing a manager does
    # no I/O -- its `__init__` only stores its collaborators -- so building
    # them before enrollment changes nothing; their certification loops are
    # still started only once enrollment has made this process serving, below.
    flowServerPrincipalName = flowServerPrincipal(args.cluster_id)
    flowServerIdentity = FlowServerIdentityManager(
        config=flow_server_config,
        store=store,
        wrapper=wrapper,
        sim_api=simApi,
        minter=tokenMinter,
        cluster_id=args.cluster_id,
        principal=flowServerPrincipalName,
        clock=clock,
        sleep=sleep,
        services_audience=str(args.token_env.servicesAudience),
        ordinary_audience=str(args.token_env.ordinaryAudience),
    )
    # One resolver for the admitter and the workload certifier (design section
    # 8.3, *Incarnation pinning*): admission pins each identity it admits, and
    # the certifier pins a row an older Security Controller admitted unpinned
    # before its first certification. Both resolve through the identity
    # authority -- SIM, or the fake authority's route in `fake` mode --
    # authenticated with the credential the certifier presents, for the same
    # `services` audience. Constructing it does no I/O.
    incarnationResolver = IncarnationResolver(
        sim_api=simApi,
        security_store=store,
        wrapper=wrapper,
        minter=tokenMinter,
        cluster_id=args.cluster_id,
        clock=clock,
        services_audience=str(args.token_env.servicesAudience),
    )
    imagePullerPrincipalName = imagePullerPrincipal(args.cluster_id)
    # Its `async_mintAccessToken` is the pull-credential composer's
    # token source (design section 8.3, "The LORe entry").
    imagePullerIdentity = FlowServerIdentityManager(
        config=flow_server_config,
        store=store,
        wrapper=wrapper,
        sim_api=simApi,
        minter=tokenMinter,
        cluster_id=args.cluster_id,
        principal=imagePullerPrincipalName,
        clock=clock,
        sleep=sleep,
        services_audience=str(args.token_env.servicesAudience),
        ordinary_audience=str(args.token_env.ordinaryAudience),
    )
    # The one `image-puller` token provider of the process, shared by the
    # pull Secret's LORe entry and the job artifact fetch (design section 8.3,
    # "Job artifact fetch", "The LORe token"): one mint per rotation. None
    # with no `--lore-registry-host`: no LORe entry, no fetch, no mint.
    loreToken: Optional[LoreTokenProvider] = None
    if str(args.lore_registry_host):
        loreToken = LoreTokenProvider(
            token_source=imagePullerIdentity.async_mintAccessToken,
            clock=clock,
        )
    # Only when a pull Secret name is configured: the composed document is
    # written under that name, and a cluster that names none calls no Secret
    # verb at all. The registry entries are acquired from Cluster Manager's
    # image-pull route with the same `image-puller` token (design section 8.3,
    # "The registry entry"); an empty `--cluster-manager-api-base-url` skips
    # every mapping, degraded. The client is its own, not the origin pull's:
    # that one is built only after enrollment, and the composer runs before.
    # It is closed with the SIM client below.
    registryClusterManagerApi: Optional[HttpxClusterManagerApiClient] = None
    pullCredential: Optional[PullCredentialComposer] = None
    if str(args.image_pull_secret_name).strip():
        registryClusterManagerApi = _buildRegistryClusterManagerApi(
            args, cluster_manager_api_factory=cluster_manager_api_factory
        )
        pullCredential = PullCredentialComposer(
            secret_name=str(args.image_pull_secret_name).strip(),
            token_source=imagePullerIdentity.async_mintAccessToken,
            registry_entries=RegistryEntries(
                client=registryClusterManagerApi,
                token_source=imagePullerIdentity.async_mintAccessToken,
                cluster_id=args.cluster_id,
            ),
            # Normalized at parse, the same value the reader below shadows
            # mappings with. Empty: no LORe entry and no mint (design §8.3,
            # "The LORe entry").
            lore_registry_host=str(args.lore_registry_host),
            clock=clock,
            lore_token=loreToken,
        )
    # Started before enrollment and independent of it, unlike the loops
    # below. Identity namespaces are the workload path of design section 8.3;
    # they neither authenticate with the cluster's own certificate nor gate
    # readiness, so a cluster whose enrollment is blocked still has its pending
    # namespaces finished and its idle ones removed. The health path never
    # depends on Kubernetes being reachable.
    # Built once and shared: the loop below runs it, and `JobAdmitter` calls
    # `async_ensureObjects` on the same instance so an admitted identity's
    # namespace is created inside the admission rather than a poll interval
    # later. Two managers over two clients would be two writers to the same
    # namespaces.
    kubernetesApi = (
        _buildLazyKubernetesApi(args)
        if kubernetes_api_factory is None
        else kubernetes_api_factory(args)
    )
    identityObjectManager = (
        None
        if kubernetesApi is None
        else IdentityObjectManager(
            api=kubernetesApi,
            store=_buildWorkloadStore(
                session_maker=sessionMaker,
                control_namespace=str(args.control_namespace),
            ),
            control_namespace=str(args.control_namespace),
            image_pull_secret_name=str(args.image_pull_secret_name),
            clock=clock,
            sleep=sleep,
            # Always, in both identity-authority modes: the Role grant renders
            # on every cluster, and before it is applied the read is a 403 the
            # reader reports once as unreadable.
            image_pull_connections=ImagePullConnectionsReader(
                api=kubernetesApi,
                control_namespace=str(args.control_namespace),
                # Normalized at parse; a mapping on this key is shadowed by
                # the LORe entry (design §8.3).
                lore_registry_host=str(args.lore_registry_host),
            ),
            pull_credential=pullCredential,
        )
    )
    apiServer: Optional[Server] = None
    refreshTask: Optional[asyncio.Task[None]] = None
    identityObjectsTask: Optional[asyncio.Task[None]] = asyncio.create_task(
        _async_supervise(
            "identity_objects",
            lambda: _async_manageIdentityObjects(manager=identityObjectManager),
            sleep=sleep,
        )
    )
    try:
        if keyCache is not None:
            # The first fetch runs inside the refresh task, not inline: nothing
            # in enrollment needs the keys, so a blackholed `cts.api` delays
            # neither readiness nor the stop event being observed. A failed
            # first fetch is not fatal: the cache logs ERROR, the loop retries,
            # and `AdmitJob` answers UNAVAILABLE until a fetch succeeds (design
            # section 8.6).
            refreshTask = asyncio.create_task(
                _async_runCapabilityKeyLoop(keyCache), name="capability-keys-refresh"
            )
        enrolled = await _async_enrollUntilServing(
            args=args,
            store=store,
            wrapper=wrapper,
            sim_api=simApi,
            health_service=healthService,
            bootstrap_dir=bootstrapDir,
            clock=clock,
            sleep=sleep,
            minter=tokenMinter,
            reporter=reporter if reporter is not None else LoggingHealthReporter(),
            stop_event=stopEvent,
        )
        if enrolled:
            # Started only after readiness is SERVING: renewal authenticates
            # with the certificate enrollment just proved usable, and starting
            # it before that would rotate an identity the process has not
            # demonstrated it can mint with.
            renewalTask = asyncio.create_task(
                _async_supervise(
                    "renewal",
                    lambda: _async_renewUntilImpossible(
                        store=store,
                        wrapper=wrapper,
                        sim_api=simApi,
                        minter=tokenMinter,
                        health_service=healthService,
                        cluster_id=args.cluster_id,
                        services_audience=str(args.token_env.servicesAudience),
                        config=renewal_config,
                        clock=clock,
                        sleep=sleep,
                    ),
                    sleep=sleep,
                )
            )
            # Infrastructure certification needs the same precondition renewal
            # does -- a certificate this process has proved it can mint with --
            # because the certify call is authenticated with exactly that
            # credential (design section 6). One manager per infrastructure
            # principal, identical collaborators, independent loops: a blocked
            # `image-puller` never stops `flow-server`, nor the reverse.
            flowServerTask = asyncio.create_task(
                _async_supervise(
                    "flow_server_certification",
                    lambda: _async_certifyInfrastructureUntilImpossible(
                        manager=flowServerIdentity,
                        cluster_id=args.cluster_id,
                        principal=flowServerPrincipalName,
                    ),
                    sleep=sleep,
                )
            )
            imagePullerTask = asyncio.create_task(
                _async_supervise(
                    "image_puller_certification",
                    lambda: _async_certifyInfrastructureUntilImpossible(
                        manager=imagePullerIdentity,
                        cluster_id=args.cluster_id,
                        principal=imagePullerPrincipalName,
                    ),
                    sleep=sleep,
                )
            )
            # Workload identity certification is the third loop on the same
            # precondition, for the third time for the same reason: identity
            # design section 10.6 authorizes `CertifyWorkloadKey` on the caller
            # being this cluster's Security Controller, so the credential it
            # presents is the certificate enrollment just proved mintable.
            workloadCertifierTask = asyncio.create_task(
                _async_supervise(
                    "workload_certification",
                    lambda: _async_certifyWorkloadsUntilImpossible(
                        session_maker=sessionMaker,
                        store=store,
                        wrapper=wrapper,
                        sim_api=simApi,
                        minter=tokenMinter,
                        cluster_id=args.cluster_id,
                        control_namespace=str(args.control_namespace),
                        services_audience=str(args.token_env.servicesAudience),
                        config=workload_certifier_config,
                        clock=clock,
                        sleep=sleep,
                        incarnation_resolver=incarnationResolver,
                    ),
                    sleep=sleep,
                )
            )
            # The origin pull of design section 6.1, on the same precondition
            # for the same reason: its bearer is minted with the certificate
            # enrollment just proved usable.
            if _originPullConfigured(args, kubernetes_api=kubernetesApi):
                clusterManagerApi = (
                    cluster_manager_api_factory or _defaultClusterManagerApiFactory
                )(str(args.cluster_manager_api_base_url))
                originTask = asyncio.create_task(
                    _async_supervise(
                        "origin_pull",
                        lambda: _async_pullOriginUntilImpossible(
                            store=store,
                            wrapper=wrapper,
                            cluster_manager_api=clusterManagerApi,
                            minter=tokenMinter,
                            kubernetes_api=kubernetesApi,
                            cluster_id=args.cluster_id,
                            environment_domain=str(args.origin_environment_domain),
                            # The deploying environment's ordinary audience,
                            # which its Cluster Manager verifies (design 6.1).
                            token_audience=str(args.token_env.ordinaryAudience),
                            control_namespace=str(args.control_namespace),
                            secret_name=str(args.origin_secret_name),
                            config=origin_config,
                            clock=clock,
                            sleep=sleep,
                        ),
                        sleep=sleep,
                    )
                )
            # Last, and only here: design section 8.3's admission is worth
            # nothing on a cluster that cannot certify the identities it admits.
            apiServer = await _async_serveFlowServerApi(
                args=args,
                session_maker=sessionMaker,
                security_store=store,
                wrapper=wrapper,
                trust_material=trustMaterial,
                fixed_capability_token=fixedCapabilityToken,
                verifier=verifier,
                object_manager=identityObjectManager,
                kubernetes_api=kubernetesApi,
                minter=tokenMinter,
                clock=clock,
                incarnation_resolver=incarnationResolver,
                lore_token=loreToken,
            )
        await stopEvent.wait()
    finally:
        for task in (
            renewalTask,
            flowServerTask,
            imagePullerTask,
            workloadCertifierTask,
            originTask,
            identityObjectsTask,
            refreshTask,
        ):
            if task is None:
                continue
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        structuredLogger.info(
            "Security Controller shutting down", event=SHUTDOWN_EVENT
        )
        await healthService.async_markShutdown()
        if apiServer is not None:
            apiServer.close()
            await apiServer.wait_closed()
        # The refresh loop was cancelled above; this waits for a fetch still in
        # flight (a forced refresh, say) before its client is closed.
        if keyCache is not None:
            await keyCache.async_close()
        if ctsClient is not None:
            await ctsClient.async_close()
        server.close()
        await server.wait_closed()
        if kubernetesApi is not None:
            await kubernetesApi.async_close()
        if clusterManagerApi is not None:
            await clusterManagerApi.async_close()
        await engine.dispose()
        # Only the real client owns a connection pool; the fake a test injects
        # has nothing to close.
        closeSimApi = getattr(simApi, "async_close", None)
        if closeSimApi is not None:
            await closeSimApi()
        if registryClusterManagerApi is not None:
            await registryClusterManagerApi.async_close()


async def _async_supervise(
    name: str,
    run: Callable[[], Awaitable[None]],
    *,
    sleep: Callable[[float], Awaitable[None]],
    initial: float = 1.0,
    maximum: float = 60.0,
) -> None:
    """Run one background loop, restarting it on failures it did not expect.

    `run` is a loop wrapper -- `_async_renewUntilImpossible` and friends --
    which already absorbs the one integrity error its loop documents, logs it,
    and returns. A return therefore means "this loop has finished for a reason
    it understands", and the supervisor honours it by returning too; that is
    what keeps the terminal semantics of every loop exactly as they were.

    Anything else reaching here is undocumented: a dropped database connection,
    a DNS failure, a bug. Before this existed such an exception escaped into
    the task and the loop was dead for the life of the pod, silently, while the
    process went on reporting SERVING -- a Security Controller with nothing
    renewing behind it. It is now logged with the exception type and restarted
    after an exponential backoff, forever, because there is no failure count at
    which giving up on renewal is better than trying again.

    Readiness is deliberately untouched here. The renewal loop's own expiry
    check is the only thing that flips it, and that check is the first thing
    the restarted loop performs.
    """
    backoffSeconds = initial
    while True:
        try:
            await run()
            return
        except asyncio.CancelledError:
            raise
        except Exception as error:
            structuredLogger.error(
                f"the Security Controller {name} loop failed unexpectedly; "
                f"restarting it",
                event=BACKGROUND_LOOP_FAILED_EVENT,
                attrs={
                    "loop": name,
                    "exception_type": type(error).__name__,
                    # Not "message": that key is reserved by the structured
                    # logger and raising here would kill the supervisor itself.
                    "error_message": str(error),
                },
            )
            await sleep(backoffSeconds)
            backoffSeconds = min(backoffSeconds * 2.0, maximum)
def _buildWorkloadStore(
    *,
    session_maker: async_sessionmaker[AsyncSession],
    control_namespace: str,
) -> WorkloadStore:
    """The workload store, wired to draw identity namespace names for this cluster.

    One helper rather than three call sites repeating the lambda: the control
    namespace is the only cluster-specific input the naming rule takes, and a
    store built without it could not create an identity at all.
    """
    return WorkloadStore(
        session_maker=session_maker,
        namespace_name_factory=lambda: newIdentityNamespaceName(control_namespace),
    )


def _buildKubernetesApi(args: argparse.Namespace):
    """The Kubernetes API seam this process drives, per `--kubernetes-mode`.

    Returns `None` when the mode is `disabled`. Kept as its own function so the
    only place the official client is reached is behind one flag, and so the
    failure to build one is a value the caller decides about rather than an
    exception on the startup path.
    """
    mode = str(args.kubernetes_mode)
    if mode == KUBERNETES_MODE_DISABLED:
        return None
    # Imported here rather than at module scope so a process running with
    # `--kubernetes-mode=disabled` -- which is every test of this binary, and
    # any deployment without the ClusterRole of design section 8.2 -- never
    # loads the official client at all.
    from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_client_adapter import (  # noqa: E501
        KubernetesClientAdapter,
    )

    if mode == KUBERNETES_MODE_KUBECONFIG:
        return KubernetesClientAdapter.buildFromKubeconfig(
            kubeconfigPath=str(args.kubeconfig_path)
        )
    return KubernetesClientAdapter.buildInCluster()


def _buildRequiredKubernetesApi(args: argparse.Namespace):
    """`_buildKubernetesApi`, for a mode that is required to produce a client.

    The lazy wrapper's factory, so `None` -- which only `disabled` produces, and
    which the caller has already excluded -- would be a wiring mistake rather
    than a value. Raising here keeps that mistake inside the wrapper's retry
    path instead of handing the object manager a `None` to call methods on.
    """
    api = _buildKubernetesApi(args)
    if api is None:
        raise RuntimeError(
            f"--kubernetes-mode={args.kubernetes_mode} builds no Kubernetes API "
            f"client, but one was required"
        )
    return api


def _buildLazyKubernetesApi(args: argparse.Namespace) -> Optional[LazyKubernetesApi]:
    """The Kubernetes seam this process drives, not yet connected to anything.

    `None` only for `--kubernetes-mode=disabled`, which is a deployment saying
    it does not manage identity namespaces at all: there is no object manager,
    the admitter creates nothing, and there is nothing to retry.

    Every other mode gets a wrapper that builds the real client on its first
    Kubernetes call and rebuilds it on the next call if that build failed.
    Building the client here instead made every *transient* startup condition
    permanent -- in-cluster credentials not projected yet, a kubeconfig on a
    volume still mounting -- because the failure produced a `None` client, so no
    object manager, an identity loop that returned at once, and a supervisor
    that honoured that return. Admissions then persisted identities with
    `kubernetes_objects_ready` false for the life of the pod, and nothing ever
    retried them; Flow Server waited on namespaces that were never created.
    """
    if str(args.kubernetes_mode) == KUBERNETES_MODE_DISABLED:
        structuredLogger.info(
            "the Security Controller is running with Kubernetes disabled; identity "
            "namespaces will not be created",
            event=IDENTITY_OBJECTS_BLOCKED_EVENT,
            attrs={"kubernetes_mode": str(args.kubernetes_mode)},
        )
        return None
    return LazyKubernetesApi(
        factory=lambda: _buildRequiredKubernetesApi(args),
        mode=str(args.kubernetes_mode),
    )


async def _async_manageIdentityObjects(
    *, manager: Optional[IdentityObjectManager]
) -> None:
    """Run the identity-namespace loop of design section 8.3, if there is one.

    Never raises upward and never touches readiness, for the reason above. The
    client this drives is closed by `async_run`, which owns it, because the
    admitter holds the same one.
    """
    if manager is None:
        return
    await manager.async_runForever()


def _loadTrustMaterial(args: argparse.Namespace) -> Optional[TrustMaterial]:
    """The Service Identity Manager anchors of design section 8.6, or `None`.

    An empty `--trust-dir` is the deployment saying it has no trust material and
    wants no workload API; anything else is read now, and a missing or malformed
    `sim-anchors.pem` raises before the process binds anything. Capability keys
    are not read here: they are discovered through the CTS client.
    """
    trustDir = str(args.trust_dir).strip()
    if not trustDir:
        return None
    return loadTrustMaterial(Path(trustDir))


def _checkCapabilityKeySource(
    args: argparse.Namespace,
    *,
    trust_material: Optional[TrustMaterial],
    fixed_capability_token: Optional[bytes],
) -> Optional[str]:
    """The two flag rules of design section 8.6; the CTS base URL, or `None`.

    With trust material present (the workload API is served), exactly one of
    `--cts-base-url` (`lumesof` mode) and `--fake-capability-token-path`
    (`fake` mode) is set. With an empty `--trust-dir` both are absent. Raised
    before anything binds, like every other startup fault: a pod that came up
    healthy and could then only refuse, or silently ignore, its capability
    configuration is far harder to diagnose than one that never started.
    """
    ctsBaseUrl = str(args.cts_base_url).strip()
    if trust_material is None:
        if ctsBaseUrl or fixed_capability_token is not None:
            raise ValueError(
                "--cts-base-url and --fake-capability-token-path require trust "
                "material; --trust-dir is empty (design 8.6)"
            )
        return None
    if ctsBaseUrl and fixed_capability_token is not None:
        raise ValueError(
            "--cts-base-url and --fake-capability-token-path are mutually "
            "exclusive (design 8.6)"
        )
    if not ctsBaseUrl and fixed_capability_token is None:
        raise ValueError(
            "one of --cts-base-url or --fake-capability-token-path is required "
            "when trust material is mounted (design 8.6)"
        )
    return ctsBaseUrl or None


async def _async_serveFlowServerApi(
    *,
    args: argparse.Namespace,
    session_maker: async_sessionmaker[AsyncSession],
    security_store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    trust_material: Optional[TrustMaterial],
    fixed_capability_token: Optional[bytes],
    verifier: Optional[CachedCapabilityTokenVerifier],
    object_manager: Optional[IdentityObjectManager],
    kubernetes_api: Any,
    minter: TokenMinter,
    clock: Callable[[], datetime],
    incarnation_resolver: IncarnationResolver,
    lore_token: Optional[LoreTokenProvider] = None,
) -> Optional[Server]:
    """Bind the admission API of design section 8.3, or explain why there is none."""
    if trust_material is None:
        structuredLogger.info(
            "the Security Controller is running without trust material, so the "
            "workload API is not served",
            event=API_DISABLED_EVENT,
            attrs={"cluster_id": str(args.cluster_id)},
        )
        return None

    store = _buildWorkloadStore(
        session_maker=session_maker,
        control_namespace=str(args.control_namespace),
    )
    # The token exchange of design section 8.3 needs a TokenReview, and a
    # TokenReview needs the API server. Without a client there is nothing to ask
    # and no honest answer to give, so the exchange stays `None` and the RPC
    # reports UNIMPLEMENTED naming the flag rather than refusing every pod as if
    # its token were bad. The four admission RPCs authenticate Flow Server by a
    # TokenReview of its projected token through the same client, so they
    # answer UNIMPLEMENTED the same way without one.
    exchange = (
        None
        if kubernetes_api is None
        else TokenExchange(
            api=kubernetes_api,
            store=store,
            security_store=security_store,
            wrapper=wrapper,
            minter=minter,
            cluster_id=args.cluster_id,
            control_namespace=str(args.control_namespace),
            flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
            clock=clock,
            identity_audience=str(args.token_env.identityAudience),
            ordinary_audience=str(args.token_env.ordinaryAudience),
        )
    )
    # The job artifact fetch of design section 8.3 needs a LORe to fetch from
    # and a capability verifier to check the launch token with first. The
    # `fake` authority has neither a verifier nor an `image-puller` LORe
    # trusts, so it, like a cluster with no `--lore-registry-host`, answers
    # `NOT_CONFIGURED`.
    jobArtifactFetcher = (
        JobArtifactFetcher(
            lore_registry_host=str(args.lore_registry_host),
            lore_token=lore_token,
        )
        if lore_token is not None
        and str(args.lore_registry_host)
        and verifier is not None
        else None
    )
    api = FlowServerApi(
        admitter=JobAdmitter(
            config=AdmissionConfig(
                cluster_id=args.cluster_id,
                control_namespace=str(args.control_namespace),
                # The Capability Token Service's issuer, the one `iss` a
                # capability token may carry (design 8.6, "Token
                # configuration").
                capability_issuer=str(args.token_env.ctsIssuer),
                fixed_capability_token=fixed_capability_token,
            ),
            store=store,
            wrapper=wrapper,
            clock=clock,
            verifier=verifier,
            # Every admission pins each identity to an incarnation (design
            # 8.3), in both modes: a principal with no pin and no certificate
            # takes the one the identity authority resolves. The resolver is
            # the instance the workload certifier holds.
            incarnation_resolver=incarnation_resolver,
            object_manager=object_manager,
        ),
        store=store,
        kubernetes_api=kubernetes_api,
        control_namespace=str(args.control_namespace),
        flow_server_service_account_name=FLOW_SERVER_SERVICE_ACCOUNT_NAME,
        exchange=exchange,
        job_artifact_fetcher=jobArtifactFetcher,
    )
    apiTarget = NetTarget.parseTarget(str(args.api_bind))
    apiServer = Server([SecurityControllerApiService(api=api)])
    apiSocketPath = apiTarget.getPath()
    if apiSocketPath is not None:
        Path(apiSocketPath).parent.mkdir(parents=True, exist_ok=True)
    await apiTarget.async_bindGrpclibServer(apiServer)
    structuredLogger.info(
        "Security Controller workload API listening",
        event=API_LISTENING_EVENT,
        attrs={"api_bind": str(args.api_bind), "cluster_id": str(args.cluster_id)},
    )
    return apiServer


async def _async_enrollUntilServing(
    *,
    args: argparse.Namespace,
    store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    sim_api: SimApi,
    health_service: StandardGrpcHealthService,
    bootstrap_dir: Path,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
    minter: TokenMinter,
    reporter: ClusterManagerHealthReporter,
    stop_event: asyncio.Event,
) -> bool:
    """Enroll, retrying while the pod is NOT_SERVING, until it serves or cannot.

    Enrollment used to run exactly once: one blocked attempt parked the pod at
    NOT_SERVING for the life of the container, with nothing left in the process
    that would ever look again. Almost none of the states that block it are
    permanent. A bootstrap token expires and Cluster Manager writes a new one
    into the mounted Secret. A second Security Controller for the same cluster
    replaces the identity row while a certificate for the old row is in flight,
    and commits a row this process can enroll against a moment later. Cluster
    Manager rejects a health report and then comes back. Each of those is a
    reason to look again, and the pod that stopped looking has to be deleted by
    hand to recover from a state that has already cleared.

    So the attempt is a loop, backing off from
    `ENROLLMENT_RETRY_INITIAL_SECONDS` to `ENROLLMENT_RETRY_MAX_SECONDS`, and
    the once-only structure of `async_run` becomes "the first success starts
    the loops". Every attempt re-reads the identity row and the bootstrap
    token, because the whole point is that they may have changed. Readiness
    stays NOT_SERVING throughout, so nothing routes to a Security Controller
    that holds no certificate it can mint with.

    The exception is `TERMINAL`, whose seven states `_EnrollmentAttempt` lists
    and `ENROLLMENT_OUTCOME_BY_EXCEPTION` decides: a row wrapped under a scheme
    this binary does not implement, certified or not; a certified row that does
    not unwrap under the cluster secret this process was started with; an
    uncertified row this process already replaced once and still cannot read;
    and the three answers the Service Identity Manager can give that no further
    attempt changes -- a certificate over another key or outside the leaf
    profile, a commitment to a CSR this cluster no longer has, and a stored
    certificate that is not a delegation leaf. None is waiting for anything
    this process does, and retrying would replace one actionable ERROR with one
    a minute.

    The wait races `stop_event` so SIGTERM during a backoff shuts the process
    down at once instead of after a minute of sleeping.
    """
    # One `Enroller` for every attempt, not one per attempt. It carries the
    # once-per-process bound on regenerating an unreadable, uncertified
    # identity row, and a fresh instance per attempt would reset that bound on
    # every backoff -- which is precisely the churn the bound exists to stop
    # (see `EnrollmentRegenerationExhausted`). Nothing in it caches the row or
    # the bootstrap token: both are re-read inside every
    # `async_ensureEnrolled`, so retrying still sees whatever changed.
    enroller = Enroller(
        config=EnrollmentConfig(
            cluster_id=args.cluster_id,
            bootstrap_token_path=bootstrap_dir / BOOTSTRAP_TOKEN_FILE_NAME,
        ),
        store=store,
        wrapper=wrapper,
        sim_api=sim_api,
        clock=clock,
        sleep=sleep,
    )
    backoffSeconds = ENROLLMENT_RETRY_INITIAL_SECONDS
    while True:
        attempt = await _async_enrollAndReportHealth(
            args=args,
            enroller=enroller,
            store=store,
            wrapper=wrapper,
            health_service=health_service,
            clock=clock,
            sleep=sleep,
            minter=minter,
            reporter=reporter,
        )
        if attempt is _EnrollmentAttempt.SERVING:
            return True
        if attempt is _EnrollmentAttempt.TERMINAL:
            return False
        structuredLogger.info(
            "Security Controller will try to enroll again",
            event=ENROLLMENT_RETRY_EVENT,
            attrs={
                "cluster_id": str(args.cluster_id),
                "retry_in_seconds": backoffSeconds,
            },
        )
        if await _async_sleepOrStop(
            backoffSeconds, sleep=sleep, stop_event=stop_event
        ):
            return False
        backoffSeconds = min(backoffSeconds * 2.0, ENROLLMENT_RETRY_MAX_SECONDS)


async def _async_sleepOrStop(
    seconds: float,
    *,
    sleep: Callable[[float], Awaitable[None]],
    stop_event: asyncio.Event,
) -> bool:
    """Wait `seconds` on the injected sleep, or until the process is stopping.

    Returns whether the stop event is what ended the wait. The injected sleep
    is used rather than `asyncio.sleep` so a test still owns the clock, and it
    is raced rather than awaited so a SIGTERM taken during a backoff is not
    held until the backoff ends.
    """
    sleepTask = asyncio.ensure_future(sleep(seconds))
    stopTask = asyncio.ensure_future(stop_event.wait())
    try:
        await asyncio.wait(
            {sleepTask, stopTask}, return_when=asyncio.FIRST_COMPLETED
        )
    finally:
        for task in (sleepTask, stopTask):
            if not task.done():
                task.cancel()
        for task in (sleepTask, stopTask):
            try:
                await task
            except asyncio.CancelledError:
                pass
    return stop_event.is_set()


async def _async_certificateExpiryForLog(
    *, store: SecurityStore, cluster_id: uuid.UUID
) -> Optional[datetime]:
    """The certificate expiry to put on `ENROLLED_EVENT`, or `None`.

    Best-effort on purpose, and the only read on the post-enrollment path that
    is. Nothing downstream consumes this value: it is one attribute on one INFO
    record, and `async_reportEnrolledHealth` re-reads the row it actually needs
    a moment later. Letting a dropped connection here cost the process an
    enrollment attempt -- and a backoff before the next one -- would be paying
    for a log line with readiness.

    A failure is still logged, so a database that has started refusing reads is
    visible here rather than only in whatever fails next.
    """
    try:
        identity = await store.async_loadIdentity(cluster_id=cluster_id)
    except asyncio.CancelledError:
        raise
    except Exception as error:
        structuredLogger.warning(
            "could not read the certificate expiry for logging; enrollment "
            "continues without it",
            event=ENROLLMENT_EXPIRY_READ_FAILED_EVENT,
            attrs={
                "cluster_id": str(cluster_id),
                "exception_type": type(error).__name__,
                "reason": str(error),
            },
        )
        return None
    return None if identity is None else identity.certificate_expires_at


async def _async_enrollAndReportHealth(
    *,
    args: argparse.Namespace,
    enroller: Enroller,
    store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    health_service: StandardGrpcHealthService,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
    minter: TokenMinter,
    reporter: ClusterManagerHealthReporter,
) -> _EnrollmentAttempt:
    """Enroll once, set readiness to match the outcome, and say what happened.

    `SERVING` is what gates renewal, and it is returned only once readiness is
    SERVING, which is the same bar design §3 sets for bootstrap being complete.
    Never raises upward, except `asyncio.CancelledError`.

    **One classified region.** Enrollment, the enrolled log line, the health
    report and the readiness flip all run inside a single `try`, and every
    exception out of it is looked up in `ENROLLMENT_OUTCOME_BY_EXCEPTION`.
    There is no unclassified tail: a store read or a readiness flip that failed
    after the certificate landed used to travel out of this function, past
    `_async_enrollUntilServing`, which has no handler, and out of `async_run`,
    which has none either -- so the one branch that could not afford to end the
    process was the one that did. Anything unmapped is `RETRY`, which is what a
    Security Controller does with enrollment state it does not recognise: it
    idles NOT_SERVING, stays up to be inspected, and looks again.

    The table replaces an `except` ladder whose ordering was the only statement
    of what was terminal and what was not, and which had to be re-derived from
    scratch every time an exception type was added. `classifyEnrollmentFailure`
    walks the MRO, so precedence is a property of the types; a test enumerates
    the exception classes the four collaborating modules define and fails until
    each one is either in the table or in `INTENTIONALLY_UNMAPPED`.

    The `Enroller` is the caller's rather than this function's because it is
    the same one across every attempt; the once-per-process regeneration bound
    it carries is only a bound if it outlives one call.
    """
    clusterId: uuid.UUID = args.cluster_id
    try:
        outcome = await enroller.async_ensureEnrolled()

        # `ENROLLED_AFTER_REGENERATION` is a success like the other two; it is
        # a separate member only so `outcome.value` below names it in the log,
        # which is how an operator learns the Security database corrupted this
        # cluster's key and enrollment recovered from it (design §3, invariant
        # 2).
        if outcome not in (
            EnrollmentOutcome.ENROLLED,
            EnrollmentOutcome.ENROLLED_AFTER_REGENERATION,
            EnrollmentOutcome.ALREADY_ENROLLED,
        ):
            structuredLogger.error(
                "Security Controller enrollment is blocked and cannot make "
                "progress",
                event=ENROLLMENT_BLOCKED_EVENT,
                attrs={
                    "cluster_id": str(clusterId),
                    "outcome": outcome.value,
                },
            )
            # Both remaining outcomes are `RETRY`, and both because another
            # actor can clear them while this process waits.
            # `BOOTSTRAP_TOKEN_EXPIRED`: Cluster Manager writes a fresh token
            # into the mounted Secret and the next attempt re-reads it.
            # `REJECTED_DIFFERENT_CSR`: a peer Security Controller for the same
            # cluster replaced the identity row and got *its* CSR certified
            # while this process was asking about the old one, and the row that
            # peer commits is one this process reads as `ALREADY_ENROLLED` on
            # its very next attempt -- see
            # `test_enrollmentRetriesUntilTheRowTheWinnerCommittedIsReadable`.
            # The enroller only returns that outcome once it has re-read the
            # row and seen it move; the case where it has not moved is
            # `EnrollmentDifferentCsrCommitted` and is terminal in the table.
            return _EnrollmentAttempt.RETRY

        structuredLogger.info(
            "Security Controller is enrolled",
            event=ENROLLED_EVENT,
            attrs={
                "cluster_id": str(clusterId),
                "outcome": outcome.value,
                "certificate_expires_at": await _async_certificateExpiryForLog(
                    store=store, cluster_id=clusterId
                ),
            },
        )
        await async_reportEnrolledHealth(
            store=store,
            wrapper=wrapper,
            minter=minter,
            reporter=reporter,
            cluster_id=clusterId,
            audience=str(args.token_env.ordinaryAudience),
            clock=clock,
            sleep=sleep,
        )
        # Inside the region too. A readiness flip that raised used to take the
        # process down from the one place where everything had already
        # succeeded.
        await health_service.async_setReady()
    except asyncio.CancelledError:
        raise
    except Exception as error:
        classification = classifyEnrollmentFailure(error)
        structuredLogger.error(
            classification.message,
            event=ENROLLMENT_BLOCKED_EVENT,
            attrs=_enrollmentFailureAttrs(
                cluster_id=clusterId, error=error, classification=classification
            ),
        )
        return classification.attempt

    return _EnrollmentAttempt.SERVING


async def _async_renewUntilImpossible(
    *,
    store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    sim_api: SimApi,
    minter: TokenMinter,
    health_service: StandardGrpcHealthService,
    cluster_id: uuid.UUID,
    services_audience: str,
    config: RenewalConfig,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
) -> None:
    """Run the renewal loop, absorbing the one error it can raise.

    `RenewalIntegrityError` means the Service Identity Manager returned a
    certificate for a key this cluster does not hold. Renewal stops, but
    readiness is left as it is: the current certificate is still valid and the
    Security Controller can still mint with it, so reporting NOT_SERVING would
    take a working cluster out of service over a backend fault.
    """
    renewer = Renewer(
        config=config,
        store=store,
        wrapper=wrapper,
        sim_api=sim_api,
        minter=minter,
        cluster_id=cluster_id,
        clock=clock,
        sleep=sleep,
        services_audience=services_audience,
        # An expired certificate cannot be renewed and cannot be used to mint;
        # the pod stays up and NOT_SERVING so the state is observable.
        on_unrecoverable=health_service.async_setNotReady,
    )
    try:
        await renewer.async_runForever()
    except asyncio.CancelledError:
        raise
    except RenewalIntegrityError as error:
        structuredLogger.error(
            "Security Controller renewal is blocked and cannot make progress",
            event=ENROLLMENT_BLOCKED_EVENT,
            attrs={
                "cluster_id": str(cluster_id),
                "outcome": "renewal_integrity",
                "reason": str(error),
            },
        )


async def _async_certifyInfrastructureUntilImpossible(
    *,
    manager: FlowServerIdentityManager,
    cluster_id: uuid.UUID,
    principal: str,
) -> None:
    """Run one infrastructure certification loop, absorbing its one error.

    `manager` certifies `principal` (`flow-server` or `image-puller`); one of
    these runs per principal, each under its own supervisor.

    `FlowServerIntegrityError` means the Service Identity Manager returned a
    certificate over a key this cluster does not hold. Certification stops and
    readiness is left as it is, for the same reason renewal leaves it: the
    Security Controller's own identity is unaffected and still usable, and
    reporting NOT_SERVING would take a working cluster out of service over a
    backend fault. The principal simply has no fresh certificate until a human
    looks.
    """
    try:
        await manager.async_runForever()
    except asyncio.CancelledError:
        raise
    except FlowServerIntegrityError as error:
        structuredLogger.error(
            f"certification of {principal} is blocked and cannot make progress",
            event=ENROLLMENT_BLOCKED_EVENT,
            attrs={
                "cluster_id": str(cluster_id),
                "principal": principal,
                "outcome": "infrastructure_integrity",
                "reason": str(error),
            },
        )


async def _async_certifyWorkloadsUntilImpossible(
    *,
    session_maker: async_sessionmaker[AsyncSession],
    store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    sim_api: SimApi,
    minter: TokenMinter,
    cluster_id: uuid.UUID,
    control_namespace: str,
    services_audience: str,
    config: WorkloadCertifierConfig,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
    incarnation_resolver: IncarnationResolver,
) -> None:
    """Run the workload issuance and renewal loops, absorbing their one error.

    `WorkloadCertificationIntegrityError` means the Service Identity Manager
    returned a certificate over a key this cluster does not hold for one
    workload identity. Certification stops and readiness is left as it is, for
    the reason renewal and Flow Server certification leave it: the Security
    Controller's own identity is unaffected and still usable, and reporting
    NOT_SERVING would take a working cluster out of service over a backend
    fault. The affected identity keeps whatever certificate it already had until
    a human looks.
    """
    certifier = WorkloadCertifier(
        config=config,
        store=_buildWorkloadStore(
            session_maker=session_maker, control_namespace=control_namespace
        ),
        security_store=store,
        wrapper=wrapper,
        sim_api=sim_api,
        minter=minter,
        cluster_id=cluster_id,
        clock=clock,
        sleep=sleep,
        services_audience=services_audience,
        incarnation_resolver=incarnation_resolver,
    )
    try:
        await certifier.async_runForever()
    except asyncio.CancelledError:
        raise
    except WorkloadCertificationIntegrityError as error:
        structuredLogger.error(
            "workload identity certification is blocked and cannot make progress",
            event=ENROLLMENT_BLOCKED_EVENT,
            attrs={
                "cluster_id": str(cluster_id),
                "outcome": "workload_certification_integrity",
                "reason": str(error),
            },
        )


def _originPullConfigured(args: argparse.Namespace, *, kubernetes_api: Any) -> bool:
    """Whether the origin pull of design section 6.1 can run, saying why not.

    Each missing input is a WARNING and no loop, never a startup failure: a
    private cluster, or a deployment whose Cluster Manager renders no base URL,
    has no origin certificate to pull, and the gateway treats the empty origin
    Secret as no certificate.
    """
    missing: Optional[str] = None
    if not str(args.cluster_manager_api_base_url).strip():
        missing = "--cluster-manager-api-base-url is empty"
    elif not str(args.origin_environment_domain).strip():
        missing = "--origin-environment-domain is empty"
    elif kubernetes_api is None:
        missing = "--kubernetes-mode is disabled"
    if missing is None:
        return True
    structuredLogger.warning(
        f"the origin certificate is not pulled: {missing}",
        event=ORIGIN_PULL_DISABLED_EVENT,
        attrs={"cluster_id": str(args.cluster_id), "reason": missing},
    )
    return False


async def _async_pullOriginUntilImpossible(
    *,
    store: SecurityStore,
    wrapper: ClusterSecretKeyWrapper,
    cluster_manager_api: HttpxClusterManagerApiClient,
    minter: TokenMinter,
    kubernetes_api: Any,
    cluster_id: uuid.UUID,
    environment_domain: str,
    token_audience: str,
    control_namespace: str,
    secret_name: str,
    config: OriginIdentityConfig,
    clock: Callable[[], datetime],
    sleep: Callable[[float], Awaitable[None]],
) -> None:
    """Run the origin pull loop of design section 6.1.

    It has no integrity error of its own to absorb: a chain failing the key
    check discards that key inside the tick, and nothing escapes a tick. It
    returns only when the Security Controller's own identity is unusable.
    """
    await OriginIdentityManager(
        config=config,
        store=store,
        wrapper=wrapper,
        cluster_manager_api=cluster_manager_api,
        minter=minter,
        kubernetes_api=kubernetes_api,
        cluster_id=cluster_id,
        environment_domain=environment_domain,
        token_audience=token_audience,
        control_namespace=control_namespace,
        secret_name=secret_name,
        clock=clock,
        sleep=sleep,
    ).async_runForever()


def buildParser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Lumesof cluster Security Controller",
        epilog=(
            "Token environment (unified design §4.5; design §8.6 \"Token "
            "configuration\"), all required, rendered by the deploying Cluster "
            "Manager: LUMESOF_SIM_ISSUER, LUMESOF_CTS_ISSUER, "
            "LUMESOF_ORDINARY_AUDIENCE, LUMESOF_IDENTITY_AUDIENCE, "
            "LUMESOF_SERVICES_AUDIENCE."
        ),
    )
    parser.add_argument(
        "--cluster-id",
        type=uuid.UUID,
        required=True,
        help="UUID of the cluster this Security Controller holds the identity of.",
    )
    parser.add_argument(
        "--security-database-url",
        default=os.environ.get("SECURITY_DATABASE_URL", ""),
        help=(
            "SQLAlchemy async URL of the Security database. Defaults to "
            "SECURITY_DATABASE_URL, which the runtime ConfigMap publishes."
        ),
    )
    parser.add_argument(
        "--sim-api-base-url",
        required=True,
        help="Base URL of the Service Identity Manager API frontend.",
    )
    parser.add_argument(
        "--bootstrap-secret-dir",
        default=DEFAULT_BOOTSTRAP_SECRET_DIR,
        help=(
            f"Directory the bootstrap Secret is mounted at; holds "
            f"{BOOTSTRAP_TOKEN_FILE_NAME} and, with "
            f"--wrapping-key-source={WRAPPING_KEY_SOURCE_BOOTSTRAP}, "
            f"{CLUSTER_SECRET_FILE_NAME}."
        ),
    )
    parser.add_argument(
        "--wrapping-key-source",
        choices=WRAPPING_KEY_SOURCES,
        default=WRAPPING_KEY_SOURCE_BOOTSTRAP,
        help=(
            "Where the key-wrapping secret is read (design section 5.1): "
            f"'{WRAPPING_KEY_SOURCE_BOOTSTRAP}' reads {CLUSTER_SECRET_FILE_NAME} "
            "from --bootstrap-secret-dir, as every cluster rendered before this "
            f"flag; '{WRAPPING_KEY_SOURCE_DEDICATED}' reads {WRAPPING_KEY_FILE_NAME} "
            "from --wrapping-key-secret-dir only, and fails startup without it."
        ),
    )
    parser.add_argument(
        "--wrapping-key-secret-dir",
        default=DEFAULT_WRAPPING_KEY_SECRET_DIR,
        help=(
            "Directory the immutable security-controller-wrapping-key Secret is "
            f"mounted at; holds {WRAPPING_KEY_FILE_NAME}. Read only with "
            f"--wrapping-key-source={WRAPPING_KEY_SOURCE_DEDICATED}."
        ),
    )
    parser.add_argument(
        "--cluster-manager-health-target",
        default="",
        help=(
            "Reserved. Cluster Manager does not expose a health endpoint yet, so "
            "the only accepted value is the empty default, which selects the "
            "logging reporter. A non-empty value is rejected rather than "
            "silently ignored."
        ),
    )
    parser.add_argument(
        "--control-namespace",
        default=os.environ.get("POD_NAMESPACE", "").strip()
        or DEFAULT_CONTROL_NAMESPACE,
        help=(
            "Namespace the Security Controller runs in; every identity namespace "
            "is named from it. Defaults to POD_NAMESPACE, which the Deployment "
            "publishes through the downward API."
        ),
    )
    parser.add_argument(
        "--image-pull-secret-name",
        default="",
        help=(
            "Name of the dockerconfigjson Secret in the control namespace to "
            "copy into every identity namespace, so operator Pods can pull from "
            "a private registry. The deploy renders it on every cluster, with "
            "the `secrets` grants; on a public-registry cluster the Secret is "
            "absent (a 404), which is absence, not a failure (design 8.2). "
            "Empty, the default, is never rendered: no Secret is read or written."
        ),
    )
    parser.add_argument(
        "--lore-registry-host",
        default="",
        help=(
            "The LORe registry host, host[:port] (a DNS name and a port in "
            "1..65535, nothing else): the key "
            "of the LORe entry in the composed pull Secret (design 8.3). Empty, "
            "the default, means no LORe entry. Rendered from "
            "oci_registry.lore_host in fake mode and by Cluster Manager in "
            "lumesof mode (design 8.7)."
        ),
    )
    parser.add_argument(
        "--scp-api-base-url",
        default="",
        help=(
            "Ignored; removed after every deployed Cluster Manager stops "
            "rendering it. Accepted with any value and never validated or "
            "used: registry entries are acquired from Cluster Manager at "
            "--cluster-manager-api-base-url (design 8.3)."
        ),
    )
    parser.add_argument(
        "--kubernetes-mode",
        default=KUBERNETES_MODE_IN_CLUSTER,
        choices=KUBERNETES_MODES,
        help=(
            "How to reach the Kubernetes API for identity namespaces. "
            "'disabled' runs no object manager, which is what a deployment "
            "without the Security Controller ClusterRole needs."
        ),
    )
    parser.add_argument(
        "--kubeconfig-path",
        default=os.environ.get("KUBECONFIG", ""),
        help=(
            "Kubeconfig file, required by --kubernetes-mode=kubeconfig. Defaults "
            "to KUBECONFIG."
        ),
    )
    parser.add_argument(
        "--health-bind",
        default=DEFAULT_HEALTH_BIND,
        help="Health server bind target (unix:///path or tcp://host:port).",
    )
    parser.add_argument(
        "--api-bind",
        default=DEFAULT_API_BIND,
        help=(
            "Workload API bind target (tcp://host:port or unix:///path). Served "
            "only once enrollment is complete."
        ),
    )
    parser.add_argument(
        "--trust-dir",
        default=DEFAULT_TRUST_DIR,
        help=(
            f"Directory the security-controller-trust ConfigMap is mounted at; "
            f"holds {TRUST_SIM_ANCHORS_FILE_NAME} only. Empty disables the "
            f"workload API."
        ),
    )
    parser.add_argument(
        "--cts-base-url",
        default="",
        help=(
            "Base URL of the Capability Token Service API frontend (cts.api); "
            "required in lumesof mode, absent in fake mode (design 8.6)"
        ),
    )
    parser.add_argument(
        "--fake-capability-token-path",
        default="",
        help=(
            "fake mode only: file holding the fixed cluster capability token; a "
            "bearer equal to it is admitted for every requested principal "
            "(design 8.7)."
        ),
    )
    parser.add_argument(
        "--cluster-manager-api-base-url",
        default=os.environ.get("CLUSTER_MANAGER_API_BASE_URL", "").strip(),
        help=(
            "Origin of cluster-manager-api, the public gateway the origin "
            "certificate is pulled from (design 6.1) and each registry entry "
            "is acquired from (design 8.3), without /api/v1. Defaults to "
            "CLUSTER_MANAGER_API_BASE_URL; empty starts no origin pull and "
            "skips every image-pull mapping."
        ),
    )
    parser.add_argument(
        "--origin-environment-domain",
        default=os.environ.get("ORIGIN_ENVIRONMENT_DOMAIN", "").strip(),
        help=(
            "The environment domain of the origin hostname "
            "cluster-<uuid>.<h>.origins.<domain> the origin CSR names, as "
            "Cluster Manager's --origin-environment-domain. Defaults to "
            "ORIGIN_ENVIRONMENT_DOMAIN; empty starts no origin pull."
        ),
    )
    parser.add_argument(
        "--origin-secret-name",
        default=DEFAULT_ORIGIN_SECRET_NAME,
        help=(
            "The origin Secret in the control namespace the pulled key and "
            "chain are written to; the cluster manifest renders it."
        ),
    )
    parser.add_argument(
        "--log-level",
        default=os.environ.get("LUMESOF_LOG_LEVEL", "").strip().upper() or "INFO",
        choices=("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"),
        help="Root log level. Defaults to LUMESOF_LOG_LEVEL, then INFO.",
    )
    return parser


# A registry host[:port]: DNS labels joined by `.`, then an optional port.
# Textually identical to the copy in
# `//lumecode/actgraph/cluster/oci_registry.py`, the deploy-side check of the
# value this binary's flag is rendered from; this binary must not import
# cluster code; change both together.
_REGISTRY_HOST_LABEL = "[a-z0-9]([a-z0-9-]*[a-z0-9])?"
_REGISTRY_HOST_PATTERN = re.compile(
    rf"{_REGISTRY_HOST_LABEL}(\.{_REGISTRY_HOST_LABEL})*(:(?P<port>[0-9]+))?",
    re.ASCII | re.IGNORECASE,
)


def _isRegistryHostPort(value: str) -> bool:
    """Whether `value` is `host[:port]`, a DNS name and a port in 1..65535.

    Nothing else passes: no scheme, path, userinfo, query, fragment,
    whitespace, empty port or extra colon.
    """
    match = _REGISTRY_HOST_PATTERN.fullmatch(value)
    if match is None:
        return False
    port = match.group("port")
    return port is None or 1 <= int(port) <= 65535


def _normalizeLoreRegistryHost(value: str) -> str:
    """`--lore-registry-host` stripped and lower-cased, or `ValueError`.

    The rule is `_isRegistryHostPort`, shared textually with
    `validateOciRegistryLoreHost` in `//lumecode/actgraph/cluster/oci_registry.py`
    and restated here so the refusal names this binary's flag. Lower-cased
    because it becomes a pull Secret `auths` key the kubelet matches against
    image references (design 8.3 "The LORe entry"). Empty passes: no LORe entry.
    """
    stripped = value.strip()
    if not stripped:
        return ""
    if not _isRegistryHostPort(stripped):
        raise ValueError(
            f"must be a bare registry host[:port], a DNS name and a port in "
            f"1..65535, with no scheme, path, userinfo or whitespace: {stripped!r}"
        )
    return stripped.lower()


# Textually identical to the copy in
# `//lumecode/actgraph/cluster/oci_registry.py`, the check Cluster Manager
# runs on the value `--cluster-manager-api-base-url` is rendered from; this
# binary must not import cluster code; change both together.
def normalizeHttpsBaseUrl(value: str) -> str:
    """An https base URL without its trailing slash, or `ValueError`.

    Empty passes: the flag carrying it is then omitted or unset. Otherwise an
    absolute `https://` URL with a host, no whitespace, no userinfo, a port
    (if any) in 1..65535 and no query or fragment, because callers append a
    path to it. `http://` is refused: the requests sent to it carry a bearer
    token and their responses may carry credentials, so neither may travel in
    plaintext.
    """
    stripped = value.strip()
    if not stripped:
        return ""
    if any(ch.isspace() for ch in stripped):
        raise ValueError(f"must not contain whitespace: {stripped!r}")
    parts = urllib.parse.urlsplit(stripped)
    if parts.scheme != "https":
        raise ValueError(f"must be an absolute https:// URL: {stripped!r}")
    if not parts.hostname:
        raise ValueError(f"must name a host: {stripped!r}")
    if "@" in parts.netloc:
        raise ValueError(f"must carry no userinfo: {stripped!r}")
    try:
        port = parts.port
    except ValueError:
        port = 0
    if parts.netloc.endswith(":") or (port is not None and not 1 <= port <= 65535):
        raise ValueError(f"must carry a port in 1..65535, if any: {stripped!r}")
    if parts.query or parts.fragment or "?" in stripped or "#" in stripped:
        raise ValueError(f"must carry no query or fragment: {stripped!r}")
    return stripped.rstrip("/")


def parseArgs(
    argv: list[str] | None = None, *, environ: Mapping[str, str] | None = None
) -> argparse.Namespace:
    """Parse and validate the flags and the token environment; a refusal is
    `parser.error` (SystemExit 2). `environ` is `os.environ` unless given."""
    environ = os.environ if environ is None else environ
    parser = buildParser()
    args = parser.parse_args(argv)
    # Validated after parsing rather than with required=True: the value normally
    # arrives through the environment, and argparse would report a missing flag
    # for what is really a missing ConfigMap key.
    if not str(args.security_database_url).strip():
        parser.error(
            "--security-database-url is required, or set SECURITY_DATABASE_URL."
        )
    # Design section 8.6, "Token configuration" (unified design section 4.5):
    # SIM's issuer on every token minted here, CTS's the one issuer a
    # capability token may carry; the ordinary audience for the health,
    # Flow Server, `image-puller` and origin tokens and an empty-audience
    # MintAccessToken; the identity audience for federation; `services` for
    # every call to the identity authority. Each required, none derived.
    try:
        args.token_env = readTokenEnv(
            environ,
            simIssuer=True,
            ctsIssuer=True,
            ordinary=True,
            identity=True,
            services=True,
        )
    except TokenEnvError as error:
        parser.error(str(error))
    if str(args.cluster_manager_health_target).strip():
        # There is no reporter to construct for a real target; accepting one
        # would promise delivery the process cannot perform.
        parser.error(
            "Cluster Manager does not expose a health endpoint yet; leave "
            "--cluster-manager-health-target empty"
        )
    try:
        NetTarget.parseTarget(str(args.health_bind))
    except ValueError as error:
        parser.error(f"--health-bind is not a valid target: {error}")
    try:
        NetTarget.parseTarget(str(args.api_bind))
    except ValueError as error:
        parser.error(f"--api-bind is not a valid target: {error}")
    if not str(args.control_namespace).strip():
        parser.error("--control-namespace is required, or set POD_NAMESPACE.")
    # One https rule for both base URLs: the origin pull and every registry
    # entry send the controller's bearer to Cluster Manager, and a registry
    # entry's response carries the registry password (design 8.3), so neither
    # may travel in plaintext, carry userinfo, or take a query or fragment the
    # appended `/api/v1/...` path would land after.
    try:
        args.cluster_manager_api_base_url = normalizeHttpsBaseUrl(
            str(args.cluster_manager_api_base_url)
        )
    except ValueError as error:
        parser.error(f"--cluster-manager-api-base-url {error}")
    args.origin_environment_domain = str(args.origin_environment_domain).strip()
    # Normalized here and held on `args`: the pull credential of design 8.3
    # reads the LORe entry's key.
    try:
        args.lore_registry_host = _normalizeLoreRegistryHost(
            str(args.lore_registry_host)
        )
    except ValueError as error:
        parser.error(f"--lore-registry-host {error}")
    if (
        str(args.kubernetes_mode) == KUBERNETES_MODE_KUBECONFIG
        and not str(args.kubeconfig_path).strip()
    ):
        # Caught here rather than at the first API call, which happens a minute
        # into the run and only in a log line nobody is watching.
        parser.error(
            "--kubeconfig-path is required, or set KUBECONFIG, when "
            "--kubernetes-mode=kubeconfig."
        )
    return args


async def _async_runCapabilityKeyLoop(keyCache: CapabilityKeyCache) -> None:
    """The first capability key fetch, then the refresh loop; cancel to stop."""
    await keyCache.async_start()
    await keyCache.async_runRefreshLoop()


async def _async_runUntilSigterm(args: argparse.Namespace) -> None:
    stopEvent = asyncio.Event()
    loop = asyncio.get_running_loop()
    for signalNumber in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(signalNumber, stopEvent.set)
    await async_run(args, stop_event=stopEvent)


def main(argv: list[str] | None = None) -> None:
    lumesof_logging.configureServiceLogging(
        jsonToStdout=True,
        serviceName=SERVICE_NAME,
        serviceInstanceId=f"{SERVICE_NAME}:{os.getpid()}",
    )
    args = parseArgs(argv)
    # configureServiceLogging resolves the level from the environment before
    # argparse has run; applying the flag afterwards is what makes --log-level
    # mean anything for everything logged from here on.
    logging.getLogger().setLevel(str(args.log_level))
    # `httpx` logs every request's URL at INFO, and the job artifact fetch
    # follows LORe's redirect to a signed storage URL whose query string is
    # the storage capability (design section 8.3, "Job artifact fetch",
    # "Secrecy"). These two loggers are held at WARNING whatever --log-level
    # says; the controller's own level is left as the flag set it.
    for urlLogger in ("httpx", "httpcore"):
        logging.getLogger(urlLogger).setLevel(logging.WARNING)
    asyncio.run(_async_runUntilSigterm(args))


if __name__ == "__main__":
    main()
