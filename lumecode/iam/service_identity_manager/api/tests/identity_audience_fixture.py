"""The one test value of the ordinary, identity and services audiences (SIM design §5, §13).

Every SIM-side suite configures them: the token environment of `auth-sim` and
`auth-simapi` (`LUMESOF_ORDINARY_AUDIENCE`, `LUMESOF_IDENTITY_AUDIENCE`,
`LUMESOF_SERVICES_AUDIENCE`, unified design §4.5), `SimIssuer`,
`ServiceTokenPrincipalResolver`, `FakeSimApi(token_env=...)` and
`SimApiScenarioHarness.audience` -- the cluster routes verify the services
audience (unified design §4.4). They are the audiences of the shared test
environment (`//lumecode/iam/common:token_env_fixture`), which the SIM
harnesses read through `readTokenEnv`, so a suite and its harness agree. It
links no requirements, so every suite can link it -- the in-process and served
fakes, the keys tests, and SIM's own tests through `tests/sim_test_support.py`
-- without changing another suite's lock. The ordinary audience is not any
real environment's, so a route that still assumed `lumesof.dev` fails; the
services audience is never the ordinary one, so a cluster route that verified
the ordinary audience fails too.
"""

from __future__ import annotations

from lumecode.iam.common.testing.token_env_fixture import (
    TEST_IDENTITY_AUDIENCE,
    TEST_ORDINARY_AUDIENCE,
    TEST_SERVICES_AUDIENCE,
)

__all__ = ["TEST_IDENTITY_AUDIENCE", "TEST_ORDINARY_AUDIENCE", "TEST_SERVICES_AUDIENCE"]
