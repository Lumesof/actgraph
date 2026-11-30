"""The job artifact shape (LORE_API_DESIGN.md "Job Artifacts").

A job is a signed protobuf file published as an OCI 1.1 artifact: an image manifest
whose `artifactType` names the job format, whose config is the empty descriptor, and
whose single layer is the job file byte for byte. LORe checks this shape on publish
into a `jobs/` repository; the client builds manifests from the same constants.
"""

from __future__ import annotations

# A job is a single OCI image manifest, never an index.
JOB_MANIFEST_MEDIA_TYPE = "application/vnd.oci.image.manifest.v1+json"
JOB_MANIFEST_SCHEMA_VERSION = 2

JOB_ARTIFACT_TYPE = "application/vnd.lumesof.job.v1"
JOB_LAYER_MEDIA_TYPE = "application/vnd.lumesof.job.v1+protobuf"

# The OCI empty descriptor: the two-byte body `{}`.
EMPTY_CONFIG_MEDIA_TYPE = "application/vnd.oci.empty.v1+json"
EMPTY_CONFIG_DIGEST = (
    "sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a"
)
EMPTY_CONFIG_SIZE = 2

# Far above any realistic signed job protobuf, and under the 32 MiB Cloud Run HTTP/1
# request cap.
JOB_LAYER_MAX_BYTES = 16 * 1024 * 1024
