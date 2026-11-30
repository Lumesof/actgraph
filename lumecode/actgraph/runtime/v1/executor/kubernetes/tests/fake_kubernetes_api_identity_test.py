"""The API-server invariants the fake enforces for the identity verbs.

The fake is the only seam through which Kubernetes is faked for the workload
identity path, so every later PR's namespace, ServiceAccount and token-exchange
test is only as good as the invariants asserted here: a duplicate name is a 409,
a namespaced create into a namespace that does not exist is a 404, deleting a
namespace deletes everything under it, and a TokenReview answers from tokens the
test actually projected. A fake that were merely permissive would let all of
those tests pass against code the real API server rejects.
"""

from __future__ import annotations

import logging
import unittest

from kubernetes.client.models.v1_container import V1Container
from kubernetes.client.models.v1_deployment import V1Deployment
from kubernetes.client.models.v1_deployment_spec import V1DeploymentSpec
from kubernetes.client.models.v1_label_selector import V1LabelSelector
from kubernetes.client.models.v1_object_meta import V1ObjectMeta
from kubernetes.client.models.v1_pod_spec import V1PodSpec
from kubernetes.client.models.v1_pod_template_spec import V1PodTemplateSpec

from lumecode.actgraph.runtime.v1.executor.kubernetes.kubernetes_api import (
    KubernetesApi,
    KubernetesApiError,
    NamespaceSpec,
    RoleBindingSpec,
    ServiceAccountSpec,
)
from lumecode.actgraph.runtime.v1.executor.kubernetes.tests.fake_kubernetes_api import (
    FakeKubernetesApi,
    buildPod,
)

logging.basicConfig(level=logging.INFO)

IDENTITY_NAMESPACE = "lumesof-identity-alpha"
SERVICE_ACCOUNT = "alpha"
AUDIENCE = "security-controller"


def _buildDeployment(*, namespace: str, name: str) -> V1Deployment:
    """A real `V1Deployment`, complete enough for the fake's server defaults.

    The fake fills in the fields a real API server populates on create, so an
    under-populated object would fail inside the fake rather than in the code
    under test.
    """
    labels = {"app": "lumeflow-operator", "lumeflow-deployment": name}
    return V1Deployment(
        api_version="apps/v1",
        kind="Deployment",
        metadata=V1ObjectMeta(name=name, namespace=namespace, labels=dict(labels)),
        spec=V1DeploymentSpec(
            replicas=1,
            selector=V1LabelSelector(match_labels=dict(labels)),
            template=V1PodTemplateSpec(
                metadata=V1ObjectMeta(labels=dict(labels)),
                spec=V1PodSpec(
                    containers=[
                        V1Container(
                            name="operator",
                            image="registry.example.com/operator@sha256:" + "a" * 64,
                        )
                    ]
                ),
            ),
        ),
    )


def _buildRoleBinding(name: str = "executor-control") -> RoleBindingSpec:
    return RoleBindingSpec(
        name=name,
        cluster_role_name="lumeflow-executor-control",
        service_account_name="executor-control",
        service_account_namespace="lumeflow-control",
    )


def _buildNetworkPolicy(name: str = "default-deny") -> dict:
    return {
        "apiVersion": "networking.k8s.io/v1",
        "kind": "NetworkPolicy",
        "metadata": {"name": name},
        "spec": {"podSelector": {}, "policyTypes": ["Ingress", "Egress"]},
    }


class NamespaceInvariantTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.api = FakeKubernetesApi()

    async def test_fakeSatisfiesTheProtocolItStandsInFor(self) -> None:
        self.assertIsInstance(self.api, KubernetesApi)

    async def test_getNamespaceIsNoneBeforeCreateAndTheSpecAfter(self) -> None:
        self.assertIsNone(await self.api.async_getNamespace(name=IDENTITY_NAMESPACE))
        await self.api.async_createNamespace(
            spec=NamespaceSpec(
                name=IDENTITY_NAMESPACE,
                labels={"lumesof.dev/identity": "alpha"},
                annotations={"lumesof.dev/cluster": "c-1"},
            )
        )
        info = await self.api.async_getNamespace(name=IDENTITY_NAMESPACE)
        self.assertIsNotNone(info)
        self.assertEqual(info.name, IDENTITY_NAMESPACE)
        self.assertEqual(info.labels, {"lumesof.dev/identity": "alpha"})
        self.assertEqual(info.annotations, {"lumesof.dev/cluster": "c-1"})

    async def test_duplicateNamespaceIsAConflict(self) -> None:
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createNamespace(
                spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
            )
        self.assertTrue(ctx.exception.isConflict())
        self.assertFalse(ctx.exception.isNotFound())

    async def test_deletingAnAbsentNamespaceIsNotFound(self) -> None:
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_deleteNamespace(name=IDENTITY_NAMESPACE)
        self.assertTrue(ctx.exception.isNotFound())

    async def test_duplicateServiceAccountIsAConflict(self) -> None:
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        await self.api.async_createServiceAccount(
            namespace=IDENTITY_NAMESPACE,
            spec=ServiceAccountSpec(name=SERVICE_ACCOUNT),
        )
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createServiceAccount(
                namespace=IDENTITY_NAMESPACE,
                spec=ServiceAccountSpec(name=SERVICE_ACCOUNT),
            )
        self.assertTrue(ctx.exception.isConflict())

    async def test_duplicateRoleBindingAndNetworkPolicyAreConflicts(self) -> None:
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        await self.api.async_createRoleBinding(
            namespace=IDENTITY_NAMESPACE, spec=_buildRoleBinding()
        )
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createRoleBinding(
                namespace=IDENTITY_NAMESPACE, spec=_buildRoleBinding()
            )
        self.assertTrue(ctx.exception.isConflict())
        await self.api.async_createNetworkPolicy(
            namespace=IDENTITY_NAMESPACE, manifest=_buildNetworkPolicy()
        )
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createNetworkPolicy(
                namespace=IDENTITY_NAMESPACE, manifest=_buildNetworkPolicy()
            )
        self.assertTrue(ctx.exception.isConflict())

    async def test_namespacedCreateIntoAMissingNamespaceIsNotFound(self) -> None:
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createServiceAccount(
                namespace=IDENTITY_NAMESPACE,
                spec=ServiceAccountSpec(name=SERVICE_ACCOUNT),
            )
        self.assertTrue(ctx.exception.isNotFound())
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createRoleBinding(
                namespace=IDENTITY_NAMESPACE, spec=_buildRoleBinding()
            )
        self.assertTrue(ctx.exception.isNotFound())
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createNetworkPolicy(
                namespace=IDENTITY_NAMESPACE, manifest=_buildNetworkPolicy()
            )
        self.assertTrue(ctx.exception.isNotFound())
        # The Deployment too. It is the object the *executor* creates, into an
        # identity namespace the Security Controller owns, so it is the one
        # create that can genuinely race the namespace it needs; a fake that
        # accepted it would let a launch that outran namespace creation pass.
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_createDeployment(
                namespace=IDENTITY_NAMESPACE,
                deployment=_buildDeployment(
                    namespace=IDENTITY_NAMESPACE, name="alpha-operator"
                ),
            )
        self.assertTrue(ctx.exception.isNotFound())
        self.assertEqual(self.api.serviceAccounts, {})
        self.assertEqual(self.api.roleBindings, {})
        self.assertEqual(self.api.networkPolicies, {})
        self.assertEqual(self.api.deployments, {})

    async def test_deletingAnAbsentServiceAccountOrPolicyIsNotFound(self) -> None:
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_deleteServiceAccount(
                namespace=IDENTITY_NAMESPACE, name=SERVICE_ACCOUNT
            )
        self.assertTrue(ctx.exception.isNotFound())
        with self.assertRaises(KubernetesApiError) as ctx:
            await self.api.async_deleteNetworkPolicy(
                namespace=IDENTITY_NAMESPACE, name="default-deny"
            )
        self.assertTrue(ctx.exception.isNotFound())


class CascadeDeleteTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.api = FakeKubernetesApi()
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        await self.api.async_createServiceAccount(
            namespace=IDENTITY_NAMESPACE,
            spec=ServiceAccountSpec(name=SERVICE_ACCOUNT),
        )
        await self.api.async_createRoleBinding(
            namespace=IDENTITY_NAMESPACE, spec=_buildRoleBinding()
        )
        await self.api.async_createNetworkPolicy(
            namespace=IDENTITY_NAMESPACE, manifest=_buildNetworkPolicy()
        )
        await self.api.async_createDeployment(
            namespace=IDENTITY_NAMESPACE,
            deployment=_buildDeployment(namespace=IDENTITY_NAMESPACE, name="op-1"),
        )
        self.api.putPods(
            IDENTITY_NAMESPACE,
            [
                buildPod(
                    namespace=IDENTITY_NAMESPACE,
                    name="op-1-pod",
                    labels={"app": "lumeflow-operator"},
                )
            ],
        )

    async def test_deletingANamespaceDeletesEverythingUnderIt(self) -> None:
        await self.api.async_deleteNamespace(name=IDENTITY_NAMESPACE)
        self.assertIsNone(await self.api.async_getNamespace(name=IDENTITY_NAMESPACE))
        self.assertEqual(self.api.serviceAccounts, {})
        self.assertEqual(self.api.roleBindings, {})
        self.assertEqual(self.api.networkPolicies, {})
        self.assertEqual(self.api.deployments, {})
        self.assertEqual(self.api.pods.get(IDENTITY_NAMESPACE, []), [])
        self.assertEqual(
            await self.api.async_listDeployments(namespace=IDENTITY_NAMESPACE), []
        )

    async def test_deletingANamespaceLeavesAnotherNamespaceAlone(self) -> None:
        other = "lumesof-identity-beta"
        await self.api.async_createNamespace(spec=NamespaceSpec(name=other))
        await self.api.async_createServiceAccount(
            namespace=other, spec=ServiceAccountSpec(name="beta")
        )
        await self.api.async_deleteNamespace(name=IDENTITY_NAMESPACE)
        self.assertIsNotNone(await self.api.async_getNamespace(name=other))
        self.assertIn((other, "beta"), self.api.serviceAccounts)

    async def test_listDeploymentsSeesTheNamespaceItIsAskedAbout(self) -> None:
        listed = await self.api.async_listDeployments(namespace=IDENTITY_NAMESPACE)
        self.assertEqual([entry.name for entry in listed], ["op-1"])
        self.assertEqual(
            await self.api.async_listDeployments(namespace="lumesof-identity-beta"),
            [],
        )


class TokenReviewTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.api = FakeKubernetesApi()
        await self.api.async_createNamespace(
            spec=NamespaceSpec(name=IDENTITY_NAMESPACE)
        )
        await self.api.async_createServiceAccount(
            namespace=IDENTITY_NAMESPACE,
            spec=ServiceAccountSpec(name=SERVICE_ACCOUNT),
        )

    def _issue(self, *, audiences: tuple[str, ...] = (AUDIENCE,)) -> str:
        return self.api.issueProjectedToken(
            namespace=IDENTITY_NAMESPACE,
            serviceAccount=SERVICE_ACCOUNT,
            podName="op-1-pod",
            podUid="uid-1",
            audiences=audiences,
        )

    async def test_aProjectedTokenAuthenticatesAsItsServiceAccount(self) -> None:
        result = await self.api.async_createTokenReview(
            token=self._issue(), audiences=(AUDIENCE,)
        )
        self.assertTrue(result.authenticated)
        self.assertEqual(
            result.username,
            f"system:serviceaccount:{IDENTITY_NAMESPACE}:{SERVICE_ACCOUNT}",
        )
        self.assertEqual(result.audiences, (AUDIENCE,))
        self.assertEqual(result.pod_name, "op-1-pod")
        self.assertEqual(result.pod_uid, "uid-1")

    async def test_anUnknownTokenIsUnauthenticated(self) -> None:
        result = await self.api.async_createTokenReview(
            token="not-a-token", audiences=(AUDIENCE,)
        )
        self.assertFalse(result.authenticated)
        self.assertEqual(result.username, "")

    async def test_anAudienceMismatchIsUnauthenticated(self) -> None:
        token = self._issue(audiences=("some-other-service",))
        result = await self.api.async_createTokenReview(
            token=token, audiences=(AUDIENCE,)
        )
        self.assertFalse(result.authenticated)
        self.assertEqual(result.username, "")

    async def test_deletingTheServiceAccountInvalidatesItsTokens(self) -> None:
        token = self._issue()
        await self.api.async_deleteServiceAccount(
            namespace=IDENTITY_NAMESPACE, name=SERVICE_ACCOUNT
        )
        result = await self.api.async_createTokenReview(
            token=token, audiences=(AUDIENCE,)
        )
        self.assertFalse(result.authenticated)

    async def test_deletingTheNamespaceInvalidatesItsTokens(self) -> None:
        token = self._issue()
        await self.api.async_deleteNamespace(name=IDENTITY_NAMESPACE)
        result = await self.api.async_createTokenReview(
            token=token, audiences=(AUDIENCE,)
        )
        self.assertFalse(result.authenticated)

    async def test_deletingTheBoundPodInvalidatesItsToken(self) -> None:
        """A bound token dies with its Pod, which is what makes the token
        exchange's "fails for a pod that no longer exists" check reachable."""
        deployment = _buildDeployment(namespace=IDENTITY_NAMESPACE, name="op-1")
        await self.api.async_createDeployment(
            namespace=IDENTITY_NAMESPACE, deployment=deployment
        )
        selector = deployment.spec.selector.match_labels
        self.api.putPods(
            IDENTITY_NAMESPACE,
            [
                buildPod(
                    namespace=IDENTITY_NAMESPACE,
                    name="op-1-pod",
                    labels=dict(selector),
                )
            ],
        )
        token = self._issue()
        self.assertTrue(
            (
                await self.api.async_createTokenReview(
                    token=token, audiences=(AUDIENCE,)
                )
            ).authenticated
        )
        await self.api.async_deleteDeployment(
            namespace=IDENTITY_NAMESPACE, name="op-1"
        )
        result = await self.api.async_createTokenReview(
            token=token, audiences=(AUDIENCE,)
        )
        self.assertFalse(result.authenticated)


if __name__ == "__main__":
    unittest.main()
