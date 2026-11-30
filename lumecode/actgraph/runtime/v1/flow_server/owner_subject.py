"""The user id a job capability token's `sub` must name for a given owner.

Its own module, and pure standard library, because both sides of the check need
it and they cannot share a target. `capability_token_source.py` mints with it
and depends on `//lumecode/iam/job_capability_tokens:minter`, which carries
`cryptography`; `flow_server.py` refuses with it and is embedded in the SDK
wheel, which must not gain a crypto dependency for a check that verifies
nothing. A single import edge between the two would put one there.

`capability_token_source` re-exports both names, so a caller that already spells
them there keeps working and there is still only one definition.
"""

from __future__ import annotations

import uuid

__all__ = [
    "OWNER_SERVICE_PREFIX",
    "OWNER_USER_ID_NAMESPACE",
    "OWNER_USER_PREFIX",
    "ownerSubject",
    "ownerUserId",
]

#: The prefix an owner carries when it already *is* a Lumesof user id.
#: `user:<uuid>` is the form lumectl sends in `lumesof` mode, where it has
#: authenticated and knows the caller's user UUID.
OWNER_USER_PREFIX = "user:"

#: The prefix an owner carries when it is a WORKLOAD accessor's subject,
#: `service:<identity UUID>` (unified design §4.2): what lumectl sends when its
#: active account is a workload, and what the Capability Token Service mints as
#: the token's `sub` for one.
OWNER_SERVICE_PREFIX = "service:"

#: The fallback mapping, for owners that are not user ids. A developer minting
#: for themselves with a local signing key has no Lumesof user id, so one is
#: derived from the owner name: deterministic, so repeated submissions by one
#: developer share a subject, and namespaced under a UUID of its own so it can
#: never collide with a real user id. It is retired when the Capability Token
#: Service exists and every token's `sub` is a real user.
OWNER_USER_ID_NAMESPACE = uuid.UUID("6f9d2f28-0f2a-5c53-9d2a-3f7f0a1b8c44")


def ownerUserId(owner: str) -> uuid.UUID:
    """The subject a token minted for `owner` carries.

    Flow Server compares this against the token's `sub` before admission, so a
    change to this mapping is a change to who may submit as whom. It is not a
    formatting helper.

    Two owner forms exist and both are supported on purpose:

    - **`user:<uuid>`** -- the owner *is* the identity the submitter
      authenticated as, and the subject is that UUID unchanged. This is the
      form the Capability Token Service will mint against: CTS sets
      `sub = <caller's user UUID>` from its own authentication, and knows
      nothing about `OWNER_USER_ID_NAMESPACE`. A CTS built to the handoff would
      otherwise mint tokens Flow Server refused, because the only subject Flow
      Server accepted was one produced by importing this module.
    - **anything else** -- the developer/fake form, mapped through
      `OWNER_USER_ID_NAMESPACE` as above.

    An owner whose `user:` payload is not a UUID falls through to the uuid5
    mapping rather than raising: it is not a user id, so it is a name, and a
    name is exactly what the fallback is for.
    """
    if owner.startswith(OWNER_USER_PREFIX):
        try:
            return uuid.UUID(owner[len(OWNER_USER_PREFIX) :])
        except ValueError:
            pass
    return uuid.uuid5(OWNER_USER_ID_NAMESPACE, f"lumesof:owner:{owner}")


def ownerSubject(owner: str) -> str:
    """The `sub` a capability token minted for `owner` carries, in either
    accessor form (unified design §4.2).

    - **`service:<uuid>`** -- a WORKLOAD's identity UUID, unchanged, in
      canonical lowercase; Flow Server compares the token's `sub` against it.
    - **anything else** -- `user:<ownerUserId(owner)>`, the user forms above.

    A `service:` owner whose payload is not a canonical UUID is not a workload
    subject; it falls through to the user mapping, as a malformed `user:` owner
    does, so it can never match a workload's token.
    """
    if owner.startswith(OWNER_SERVICE_PREFIX):
        payload = owner[len(OWNER_SERVICE_PREFIX) :]
        try:
            if str(uuid.UUID(payload)) == payload:
                return owner
        except ValueError:
            pass
    return f"user:{ownerUserId(owner)}"
