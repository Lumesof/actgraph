"""`deriveMessageId` and `deriveTraceId`: an idempotency key to the ids the gateway sends (design §9, §12).

Each derivation is pinned against a vector worked out by hand below, and the
message id's
properties are checked: the same inputs give the same id, a change to any one
input gives a different id, and every id has braft's UUID shape. That an id
derived here is accepted and stored by the real OpNet Manager is shown by
`jobs_integration_test`. The trace id's `trace:` tag keeps it apart from
the message id derived from the same inputs.
"""

from __future__ import annotations

import logging
import re
import unittest
import uuid

from lumecode.actgraph.runtime.v1.cluster_api.idempotency import (
    JOB_PIN_PATTERN,
    deriveJobPin,
    deriveMessageId,
    deriveTraceId,
)

#: The shape braft's `validateUuidField` accepts, as OpNet Manager checks it
#: (`_UUID_SHAPE` in `opnet/opnet_server_substrate.py`).
_BRAFT_UUID_SHAPE = re.compile(
    r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
)

_CLUSTER_ID = "00000000-0000-4000-8000-000000000001"
_JOB_ID = "11111111-2222-4333-8444-555555555555"


class DeriveMessageIdTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)

    def test_aFixedVectorDerivesItsPinnedId(self) -> None:
        # The bytes hashed are the 36 + 36 ASCII characters of the two UUIDs
        # and the key's UTF-8 bytes, concatenated:
        #   "00000000-0000-4000-8000-000000000001"
        #   "11111111-2222-4333-8444-555555555555"
        #   "order-42"
        # sha256 of those 80 bytes (`printf '%s' '...' | sha256sum`) is
        #   8a4b8e23536d6af3eb746efe975203f5 95bfcd5f2976a8c2fdb3e834e72ed68b
        # Its first 16 bytes (32 hex digits), split 8-4-4-4-12, are the id.
        self.assertEqual(
            deriveMessageId(clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="order-42"),
            "8a4b8e23-536d-6af3-eb74-6efe975203f5",
        )

    def test_aNonAsciiKeyIsHashedAsItsUtf8Bytes(self) -> None:
        # "café" is 63 61 66 c3 a9 in UTF-8; sha256 of the UUIDs then those
        # five bytes is a74f9bac eae40e9e 28215116 5cae4b31 7da2f8db...
        self.assertEqual(
            deriveMessageId(clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="café"),
            "a74f9bac-eae4-0e9e-2821-51165cae4b31",
        )

    def test_theSameInputsDeriveTheSameId(self) -> None:
        clusterId, jobId = str(uuid.uuid4()), str(uuid.uuid4())
        first = deriveMessageId(clusterId=clusterId, jobId=jobId, idempotencyKey="k")
        second = deriveMessageId(clusterId=clusterId, jobId=jobId, idempotencyKey="k")
        self.assertEqual(first, second)

    def test_aChangeToAnyInputDerivesAnotherId(self) -> None:
        base = deriveMessageId(clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="order-42")
        changed = {
            "cluster": deriveMessageId(
                clusterId="00000000-0000-4000-8000-000000000002",
                jobId=_JOB_ID,
                idempotencyKey="order-42",
            ),
            "job": deriveMessageId(
                clusterId=_CLUSTER_ID,
                jobId="11111111-2222-4333-8444-555555555556",
                idempotencyKey="order-42",
            ),
            "key": deriveMessageId(
                clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="order-43"
            ),
            # The cluster and job ids swapped: fixed-length fields, so the
            # concatenation is not the same bytes.
            "swapped": deriveMessageId(
                clusterId=_JOB_ID, jobId=_CLUSTER_ID, idempotencyKey="order-42"
            ),
        }
        for what, derived in changed.items():
            with self.subTest(changed=what):
                self.assertNotEqual(derived, base)
        self.assertEqual(len(set(changed.values())), len(changed))

    def test_everyDerivedIdHasBraftsShapeInLowercase(self) -> None:
        for key in ("a", "x" * 256, "ключ", "with spaces\tand\nnewlines", "🙂"):
            with self.subTest(key=key):
                derived = deriveMessageId(
                    clusterId=str(uuid.uuid4()), jobId=str(uuid.uuid4()), idempotencyKey=key
                )
                self.assertRegex(derived, _BRAFT_UUID_SHAPE)
                self.assertEqual(len(derived), 36)
                self.assertEqual(derived, derived.lower())

    def test_theIdsAreNormalizedBeforeHashing(self) -> None:
        # Flow Server's spelling of a UUID does not change the id.
        canonical = deriveMessageId(clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="k")
        respelled = deriveMessageId(
            clusterId=_CLUSTER_ID.upper(),
            jobId=uuid.UUID(_JOB_ID).hex,
            idempotencyKey="k",
        )
        self.assertEqual(respelled, canonical)

    def test_anIdThatIsNotAUuidIsRefused(self) -> None:
        for clusterId, jobId in (("not-a-uuid", _JOB_ID), (_CLUSTER_ID, ""), (_CLUSTER_ID, "x")):
            with self.subTest(clusterId=clusterId, jobId=jobId):
                with self.assertRaises(ValueError):
                    deriveMessageId(clusterId=clusterId, jobId=jobId, idempotencyKey="k")


class DeriveTraceIdTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)

    def test_aFixedVectorDerivesItsPinnedTraceId(self) -> None:
        # The bytes hashed are the ASCII tag "trace:", then the message id's
        # 80 bytes for the same inputs:
        #   "trace:"
        #   "00000000-0000-4000-8000-000000000001"
        #   "11111111-2222-4333-8444-555555555555"
        #   "order-42"
        # sha256 of those 86 bytes (`printf '%s' '...' | sha256sum`) is
        #   561bc90e4ecf2c98f49c06b1547c1f3d f34c7bd9f55ffc23c15748e4c2ce1f80
        # Its first 16 bytes (32 hex digits), split 8-4-4-4-12, are the id.
        self.assertEqual(
            deriveTraceId(clusterId=_CLUSTER_ID, jobId=_JOB_ID, idempotencyKey="order-42"),
            "561bc90e-4ecf-2c98-f49c-06b1547c1f3d",
        )

    def test_theTraceIdDiffersFromTheMessageIdOfTheSameInputs(self) -> None:
        for key in ("order-42", "k", "café"):
            with self.subTest(key=key):
                inputs = {"clusterId": _CLUSTER_ID, "jobId": _JOB_ID, "idempotencyKey": key}
                self.assertNotEqual(deriveTraceId(**inputs), deriveMessageId(**inputs))

    def test_theTraceIdHasBraftsShapeAndRefusesANonUuid(self) -> None:
        derived = deriveTraceId(
            clusterId=str(uuid.uuid4()), jobId=str(uuid.uuid4()), idempotencyKey="🙂"
        )
        self.assertRegex(derived, _BRAFT_UUID_SHAPE)
        self.assertEqual(derived, derived.lower())
        with self.assertRaises(ValueError):
            deriveTraceId(clusterId="not-a-uuid", jobId=_JOB_ID, idempotencyKey="k")


class DeriveJobPinTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        logging.basicConfig(level=logging.INFO, force=True)

    def test_aFixedVectorDerivesItsPinnedJobPin(self) -> None:
        # The bytes hashed are the ASCII tag "job-pin:", then the two UUIDs:
        #   "job-pin:"
        #   "00000000-0000-4000-8000-000000000001"
        #   "11111111-2222-4333-8444-555555555555"
        # sha256 of those 80 bytes (`printf '%s' '...' | sha256sum`) is
        #   edd32b8b9435f4f2dabf82464b0dead7 136488470ec580d648595f19dbd701f5
        # Its first 16 bytes, as 32 lowercase hex digits, are the pin.
        self.assertEqual(
            deriveJobPin(clusterId=_CLUSTER_ID, jobId=_JOB_ID), "edd32b8b9435f4f2dabf82464b0dead7"
        )

    def test_theSameJobDerivesTheSamePinAndOtherJobsOrClustersDeriveOthers(self) -> None:
        clusterId, jobId = str(uuid.uuid4()), str(uuid.uuid4())
        pin = deriveJobPin(clusterId=clusterId, jobId=jobId)
        self.assertEqual(deriveJobPin(clusterId=clusterId, jobId=jobId), pin)
        # Normalized first: the same UUIDs spelled in upper case pin the same job.
        self.assertEqual(deriveJobPin(clusterId=clusterId.upper(), jobId=jobId.upper()), pin)
        self.assertRegex(pin, JOB_PIN_PATTERN)
        others = {
            deriveJobPin(clusterId=clusterId, jobId=str(uuid.uuid4())),
            deriveJobPin(clusterId=str(uuid.uuid4()), jobId=jobId),
            deriveJobPin(clusterId=jobId, jobId=clusterId),
        }
        self.assertEqual(len(others), 3)
        self.assertNotIn(pin, others)
        # Never the job id, nor the message or trace id of any key.
        self.assertNotIn(jobId.replace("-", ""), pin)
        self.assertNotEqual(
            pin, deriveMessageId(clusterId=clusterId, jobId=jobId, idempotencyKey="").replace("-", "")
        )

    def test_aJobPinRefusesANonUuid(self) -> None:
        with self.assertRaises(ValueError):
            deriveJobPin(clusterId="not-a-uuid", jobId=_JOB_ID)
        with self.assertRaises(ValueError):
            deriveJobPin(clusterId=_CLUSTER_ID, jobId="not-a-uuid")


if __name__ == "__main__":
    unittest.main()
