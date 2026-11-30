"""The Google access token a GKE command needs, found rather than asked for.

A `gke` cluster's commands (`clusters create`, `redeploy`, `delete`,
`print-launch-command`, and the gateway forward every cluster API command
opens) act with the user's own Google identity. The token is, in order:

1. `--gcloud-access-token`, when the command takes it and it is given;
2. `gcloud auth print-access-token`, when gcloud is installed
   (`$LUMECTL_GCLOUD_BIN`, else `gcloud` on the PATH) and signed in -- the
   token users passed by hand;
3. Application Default Credentials, through google-auth
   (`gcloud auth application-default login`, `$GOOGLE_APPLICATION_CREDENTIALS`,
   or a metadata server), so a host without gcloud needs nothing more.

gcloud stays optional: the GKE provisioner's only executable prerequisite is
kubectl, and its kube contexts carry no token and no exec plugin (#5108);
every kubectl call it makes is handed this token explicitly.
"""

from __future__ import annotations

import argparse
import os
import shutil
import subprocess

from lumecode.actgraph.lumectl.core.errors import ErrorType, makeError

PROVIDER_GKE = "gke"
GCLOUD_ACCESS_TOKEN_FLAG = "--gcloud-access-token"
#: The variable that names the gcloud binary, as `clusters/local.py` reads it.
GCLOUD_BIN_ENV_VAR = "LUMECTL_GCLOUD_BIN"
_CLOUD_PLATFORM_SCOPE = "https://www.googleapis.com/auth/cloud-platform"
_GCLOUD_TIMEOUT_SECONDS = 60
_REASON_LIMIT = 300


def _gcloudBinary() -> str | None:
    configured = os.environ.get(GCLOUD_BIN_ENV_VAR, "").strip()
    if configured:
        return configured
    return shutil.which("gcloud")


def _fromGcloud() -> tuple[str, str]:
    """`(token, "")`, or `("", why not)`."""
    gcloud = _gcloudBinary()
    if gcloud is None:
        return "", "gcloud is not installed"
    try:
        result = subprocess.run(
            [gcloud, "auth", "print-access-token"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            text=True,
            timeout=_GCLOUD_TIMEOUT_SECONDS,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        return "", f"gcloud could not be run ({exc})"
    token = result.stdout.strip()
    if result.returncode == 0 and token:
        return token, ""
    reason = (result.stderr or result.stdout).strip().splitlines()
    return "", f"gcloud auth print-access-token failed ({reason[-1][:_REASON_LIMIT] if reason else f'exit {result.returncode}'})"


def _fromApplicationDefaultCredentials() -> tuple[str, str]:
    """`(token, "")`, or `("", why not)`."""
    try:
        import google.auth
        import google.auth.exceptions
        import google.auth.transport.requests
    except ImportError as exc:
        return "", f"google-auth is not available ({exc})"
    try:
        credentials, _ = google.auth.default(scopes=[_CLOUD_PLATFORM_SCOPE])
        credentials.refresh(google.auth.transport.requests.Request())
    except google.auth.exceptions.GoogleAuthError as exc:
        return "", f"no usable Application Default Credentials ({str(exc)[:_REASON_LIMIT]})"
    token = str(getattr(credentials, "token", "") or "").strip()
    if not token:
        return "", "Application Default Credentials gave no token"
    return token, ""


def resolveGoogleAccessToken(*, given: str = "", purpose: str) -> str:
    """`given`, else gcloud's token, else Application Default Credentials'.

    `purpose` names what needs it, for the refusal (e.g. `clusters delete of
    gke:mj-gke`).

    Raises:
        LumeCliError: (`config.error`, exit 11) when none gives a token,
            naming each way to supply one and why each failed.
    """
    given = str(given or "").strip()
    if given:
        return given
    reasons: list[str] = []
    for source in (_fromGcloud, _fromApplicationDefaultCredentials):
        token, reason = source()
        if token:
            return token
        reasons.append(reason)
    raise makeError(
        ErrorType.config,
        message=(
            f"{purpose} needs a Google access token, and none was found: sign in with "
            f"`gcloud auth login`, set up Application Default Credentials "
            f"(`gcloud auth application-default login`), or pass {GCLOUD_ACCESS_TOKEN_FLAG}. "
            f"Tried: {'; '.join(reasons)}."
        ),
        details={"flag": GCLOUD_ACCESS_TOKEN_FLAG, "tried": reasons},
    )


def gcloudAccessTokenForArgs(args: argparse.Namespace, *, provider: str, purpose: str) -> str:
    """The command's Google access token: found for a `gke` cluster, as given otherwise.

    A token found is kept on `args`, so a command that builds several
    requests asks gcloud once. Another provider's token is whatever was
    given (normally nothing): only GKE uses one.
    """
    given = str(getattr(args, "gcloud_access_token", "") or "").strip()
    if given or str(provider or "").strip() != PROVIDER_GKE:
        return given
    token = resolveGoogleAccessToken(purpose=purpose)
    args.gcloud_access_token = token
    return token
