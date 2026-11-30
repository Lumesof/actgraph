"""The setup code a customer pastes into Validate (CONNECTION_GATEWAY_DESIGN.md section 8).

The setup script ends every run with one line,

    LUMESOF-SETUP-<version>-<CLASS>-<account-id>[~<detail>]

and the gateway's Validate route decides from its class whether SCP's checks
run at all (section 7). This module is the grammar, the class table and that
decision; it calls nothing.

The grammar is bounded so a code always fits the validation record's
`setup_outcome_code varchar(160)` and `setup_script_version varchar(32)`:
version `v[0-9]{1,4}`, a class from the table below (longest 18 characters,
ROLE_CREATE_FAILED), an account id of 6-30 characters and an optional detail
of 1-64, at most 134 characters in all. Anything outside it is malformed,
whitespace included: the code is machine-printed and pasted, never typed.
"""

from __future__ import annotations

import enum
import re
from dataclasses import dataclass

SETUP_CODE_PREFIX = "LUMESOF-SETUP-"


_VERSION = re.compile(r"v[0-9]{1,4}")
_ACCOUNT_ID = re.compile(r"[a-z][a-z0-9-]{4,28}[a-z0-9]")
_DETAIL = re.compile(r"[A-Za-z0-9_.]{1,64}")

# Customer-facing reasons a code is refused, as `setup_code_error` names them.
REASON_LENGTH = "length"
REASON_PREFIX = "prefix"
REASON_VERSION = "version"
REASON_CLASS = "class"
REASON_ACCOUNT_ID = "account_id"
REASON_DETAIL = "detail"

SOURCE_GENERATED = "GENERATED"
SOURCE_CUSTOMER = "CUSTOMER"


class SetupCodeError(ValueError):
    """A code outside the section 8 grammar; `reason` names the part that failed."""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason
        self.message = message


# Where a required change names the connection; `requiredChangeFor` puts the
# connection's id there when the answer is formed.
CONNECTION_ID_PLACEHOLDER = "<connection id>"


@dataclass(frozen=True)
class SetupCodeClass:
    name: str
    # Whether running the script again can succeed without the customer
    # changing anything in their project.
    retryable: bool
    # Whether a retry needs a new service account name (a collision).
    regenerates: bool
    # The class's one-line meaning, recorded as the validation's error_message.
    meaning: str
    # What the customer must change, answered with a not-retryable class.
    # Empty for COMPLETE and for TRANSIENT, which ask for nothing. May carry
    # CONNECTION_ID_PLACEHOLDER; answer with `requiredChangeFor`.
    required_change: str

    def requiredChangeFor(self, cloud_connection_id: str) -> str:
        """`required_change` naming `cloud_connection_id` where it names the connection."""
        return self.required_change.replace(CONNECTION_ID_PLACEHOLDER, cloud_connection_id)


COMPLETE = "COMPLETE"
SA_NAME_COLLISION = "SA_NAME_COLLISION"
TRANSIENT = "TRANSIENT"

# CONNECTION_GATEWAY_DESIGN.md section 8's table: COMPLETE and ten failure
# classes. A class not in it is malformed.
SETUP_CODE_CLASSES: dict[str, SetupCodeClass] = {
    entry.name: entry
    for entry in (
        SetupCodeClass(
            name=COMPLETE,
            retryable=False,
            regenerates=False,
            meaning="every step succeeded",
            required_change="",
        ),
        SetupCodeClass(
            name=SA_NAME_COLLISION,
            retryable=True,
            regenerates=True,
            meaning="the service account exists without Lumesof's description",
            # Answered only when the lock wins (section 7): the account was
            # Lumesof's under this name, and its description was changed.
            required_change=(
                "the service account name is locked and the account no longer carries Lumesof's "
                f"description; restore its description to lumesof-connection:{CONNECTION_ID_PLACEHOLDER}, "
                "then run the script again"
            ),
        ),
        SetupCodeClass(
            name=TRANSIENT,
            retryable=True,
            regenerates=False,
            meaning="gcloud answered 429 or 5xx, or the network failed",
            required_change="",
        ),
        SetupCodeClass(
            name="NOT_AUTHENTICATED",
            retryable=False,
            regenerates=False,
            meaning="no active gcloud account",
            required_change="sign in with gcloud auth login, then run the script again",
        ),
        SetupCodeClass(
            name="PROJECT_NOT_FOUND",
            retryable=False,
            regenerates=False,
            meaning="the project does not resolve",
            required_change=(
                "check the connection's project id and that your gcloud account can see the project, "
                "then run the script again"
            ),
        ),
        SetupCodeClass(
            name="PERMISSION_DENIED",
            retryable=False,
            regenerates=False,
            meaning="the caller lacks IAM or Service Usage admin on the project",
            required_change=(
                "run the script as an account holding IAM admin and Service Usage admin on the project"
            ),
        ),
        SetupCodeClass(
            name="API_ENABLE_FAILED",
            retryable=False,
            regenerates=False,
            meaning="a required API could not be enabled",
            required_change=(
                "make sure billing is enabled on the project and the required APIs can be enabled, "
                "then run the script again"
            ),
        ),
        SetupCodeClass(
            name="ORG_POLICY_DENIED",
            retryable=False,
            regenerates=False,
            meaning="an organization policy forbids service-account creation or custom roles",
            required_change=(
                "ask your organization administrator to allow service-account creation and custom "
                "roles in the project, then run the script again"
            ),
        ),
        SetupCodeClass(
            name="ROLE_CREATE_FAILED",
            retryable=False,
            regenerates=False,
            meaning="a role step of the retired v2 script; kept so old setup codes still parse",
            required_change=(
                "run the script as an account that can create and update custom roles in the project"
            ),
        ),
        SetupCodeClass(
            name="BINDING_FAILED",
            retryable=False,
            regenerates=False,
            meaning="a role binding could not be made",
            required_change=(
                "run the script as an account that can set the project's and the service account's "
                "IAM policies"
            ),
        ),
        SetupCodeClass(
            # From script v2: the federation setup of the OIDC federation switch.
            name="WIF_SETUP_FAILED",
            retryable=False,
            regenerates=False,
            meaning="the Workload Identity pool, its provider or the subject grant could not be made",
            required_change=(
                "run the script as an account that can create Workload Identity pools and providers "
                "and set the service account's IAM policy, then run the script again"
            ),
        ),
    )
}


# The longest code the grammar admits: the prefix, "v9999", the longest class
# (ROLE_CREATE_FAILED, 18 characters), a 30-character id and a 64-character
# detail with their separators -- 134 characters, within varchar(160).
SETUP_CODE_MAX_LENGTH = (
    len(SETUP_CODE_PREFIX) + len("v9999") + 1 + max(len(name) for name in SETUP_CODE_CLASSES) + 1 + 30 + 1 + 64
)


@dataclass(frozen=True)
class SetupCode:
    version: str
    class_name: str
    account_id: str
    # Empty when the code carries no `~<detail>`.
    detail: str

    @property
    def setupClass(self) -> SetupCodeClass:
        return SETUP_CODE_CLASSES[self.class_name]


def parseSetupCode(text: str) -> SetupCode:
    """Parse `text` as section 8 reads it, or raise `SetupCodeError`.

    The fixed prefix; the version up to the next hyphen; the class up to the
    next hyphen; the account id up to the tilde or the end; the detail after
    the tilde. Nothing is stripped or case-folded.
    """
    if len(text) > SETUP_CODE_MAX_LENGTH:
        raise SetupCodeError(REASON_LENGTH, f"a setup code is at most {SETUP_CODE_MAX_LENGTH} characters")
    if not text.startswith(SETUP_CODE_PREFIX):
        raise SetupCodeError(REASON_PREFIX, f"a setup code starts with {SETUP_CODE_PREFIX}")
    version, _, rest = text[len(SETUP_CODE_PREFIX):].partition("-")
    if not _VERSION.fullmatch(version):
        raise SetupCodeError(REASON_VERSION, "the script version is v followed by one to four digits")
    className, _, rest = rest.partition("-")
    if className not in SETUP_CODE_CLASSES:
        raise SetupCodeError(REASON_CLASS, "the outcome class is not one the setup script prints")
    accountId, tilde, detail = rest.partition("~")
    if not _ACCOUNT_ID.fullmatch(accountId):
        raise SetupCodeError(REASON_ACCOUNT_ID, "the service account id is not a GCP service account id")
    if tilde and not _DETAIL.fullmatch(detail):
        raise SetupCodeError(
            REASON_DETAIL, "the detail after ~ is 1 to 64 letters, digits, underscores or dots",
        )
    return SetupCode(version=version, class_name=className, account_id=accountId, detail=detail)


# A COMPLETE code from script v2 on carries the project number as its detail
# (CONNECTION_GATEWAY_DESIGN.md section 8; SCP design section 6.3). At most 19
# digits: the column is a signed 64-bit integer.
_PROJECT_NUMBER_DETAIL = re.compile(r"pn\.([1-9][0-9]{0,18})")
_MAX_PROJECT_NUMBER = 2**63 - 1


def projectNumberOf(code: SetupCode) -> int | None:
    """The project number a COMPLETE code carries as `pn.<digits>`, else None.

    Only a COMPLETE code carries one; a failure class's detail is a gcloud
    command and status, never a number to persist.
    """
    if code.class_name != COMPLETE:
        return None
    match = _PROJECT_NUMBER_DETAIL.fullmatch(code.detail)
    if match is None:
        return None
    number = int(match.group(1))
    return number if number <= _MAX_PROJECT_NUMBER else None


class SetupCodeAnswer(enum.Enum):
    # No code, or COMPLETE: Start, SCP's checks, Record.
    RUN_CHECKS = "RUN_CHECKS"
    # Record the failure, then regenerate the name and send the customer back
    # for the new script.
    REGENERATE = "REGENERATE"
    # Record the failure; running the same script again can succeed.
    RERUN = "RERUN"
    # Record the failure; the customer must change something first.
    NOT_RETRYABLE = "NOT_RETRYABLE"


def classifyAnswer(code: SetupCode | None, *, source: str, locked: bool) -> SetupCodeAnswer:
    """What Validate does with `code` on a connection with this `source` and lock.

    CONNECTION_GATEWAY_DESIGN.md section 7's table. A regenerate class
    regenerates only a provisional GENERATED name. On a CUSTOMER name the
    customer re-runs or chooses another id. On a locked name the lock wins:
    the account has been Lumesof's under that name, so the class is treated
    as not retryable.
    """
    if code is None or code.class_name == COMPLETE:
        return SetupCodeAnswer.RUN_CHECKS
    setupClass = code.setupClass
    if not setupClass.retryable:
        return SetupCodeAnswer.NOT_RETRYABLE
    if not setupClass.regenerates:
        return SetupCodeAnswer.RERUN
    if locked:
        return SetupCodeAnswer.NOT_RETRYABLE
    if source == SOURCE_GENERATED:
        return SetupCodeAnswer.REGENERATE
    return SetupCodeAnswer.RERUN
