"""The ingress Promise namespace of a job (Promise state design section 3).

OpNet Manager binds each job's controller node to one Promise namespace in
`GetOrCreateSyncScatterGatherHandles`, so the job's synchronous caller (the cluster
API gateway's sync client) can create Promise roots on its scatterer connection.
Both sides derive the namespace id from the job id alone with
`ingressPromiseNamespaceId`; it travels in no response.

An operator's namespace is `uuid5(job_id, logical_operator_name)`, and nothing
validates operator names. The ingress namespace is derived from a fixed base
instead of the job id, so no operator name can collide with it.
"""

import uuid

INGRESS_PROMISE_NAMESPACE_BASE = uuid.UUID("789284f0-23bc-4e12-af6f-d55443659645")


def ingressPromiseNamespaceId(jobId: uuid.UUID | str) -> uuid.UUID:
    """Returns the ingress Promise namespace id of the job.

    The job id is canonicalized first, so any accepted UUID spelling of one
    job names the same namespace.
    """
    return uuid.uuid5(INGRESS_PROMISE_NAMESPACE_BASE, str(uuid.UUID(str(jobId))))
