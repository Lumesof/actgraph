import unittest

from lumecode.actgraph.cluster.models import BuildContext
from lumecode.actgraph.cluster.providers import (
    GkeProvider,
    KubeconfigProvider,
    LocalProvider,
)


class ProviderPolicyTests(unittest.TestCase):
    def test_localProviderDefaultServiceExposure(self) -> None:
        provider = LocalProvider()
        self.assertEqual(provider.defaultServiceExposure("external").service_type, "NodePort")
        self.assertEqual(provider.defaultServiceExposure("internal").service_type, "ClusterIP")
        self.assertFalse(provider.defaultRequireTls())

    def test_gkeProviderDefaultStorageClass(self) -> None:
        provider = GkeProvider()
        self.assertEqual(provider.defaultStorageClass("stateful"), "premium-rwo")
        self.assertIsNone(provider.defaultStorageClass("stateless"))
        self.assertTrue(provider.defaultRequireTls())

    def test_gkeProviderServiceOverlayMutatesServiceTypeAndLabels(self) -> None:
        provider = GkeProvider()
        resource = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "flow-server", "labels": {"service-role": "external"}},
            "spec": {"ports": [{"port": 80}]},
        }

        mutated = provider.applyResourcePolicy(
            component_id="flow-server",
            resources=[resource],
            ctx=BuildContext(provider=provider),
        )[0]
        self.assertEqual(mutated["spec"]["type"], "NodePort")
        self.assertEqual(mutated["metadata"]["labels"]["lumeflow.provider"], "gke")

    def test_providerConstraintValidationRejectsInvalidConstructorArgs(self) -> None:
        with self.assertRaises(ValueError):
            LocalProvider(external_service_type="ExternalName")
        with self.assertRaises(ValueError):
            GkeProvider(stateful_storage_class="")

    def test_noProviderRendersAnInternalLoadBalancer(self) -> None:
        # The `internal-lb` role is gone with the internal load balancers
        # (boundary design section 13): a Service still labelled with it is
        # rendered `ClusterIP`, with no load-balancer annotation, subnet or
        # pinned address, whatever the retired GKE settings say.
        for provider in (GkeProvider(), LocalProvider()):
            with self.subTest(provider=provider.providerId()):
                exposure = provider.defaultServiceExposure("internal-lb")
                self.assertEqual(exposure.service_type, "ClusterIP")
                self.assertEqual(dict(exposure.annotations), {})
                mutated = provider.applyResourcePolicy(
                    component_id="opnet-server",
                    resources=[
                        {
                            "apiVersion": "v1",
                            "kind": "Service",
                            "metadata": {
                                "name": "opnet-server-internal",
                                "labels": {"service-role": "internal-lb"},
                            },
                            "spec": {
                                "selector": {"app": "opnet-server"},
                                "ports": [{"name": "grpc", "port": 50052, "targetPort": "grpc"}],
                            },
                        }
                    ],
                    ctx=BuildContext(
                        provider=provider,
                        config={
                            "gke.internal_load_balancer_subnet": "test-gke-ilb-subnet",
                            "gke.internal_load_balancer_ip_by_service": {
                                "opnet-server-internal": "10.201.0.10",
                            },
                        },
                    ),
                )[0]
                self.assertEqual(mutated["spec"]["type"], "ClusterIP")
                self.assertNotIn("loadBalancerIP", mutated["spec"])
                self.assertNotIn("annotations", mutated["metadata"])

    def test_localProviderStripsSubstratePlacementRequirements(self) -> None:
        provider = LocalProvider()
        resource = {
            "apiVersion": "apps/v1",
            "kind": "Deployment",
            "metadata": {"name": "opnet-substrate-replica0"},
            "spec": {
                "template": {
                    "metadata": {
                        "labels": {
                            "app": "opnet-substrate-replica0",
                            "opnet-substrate-cluster": "opnet-substrate",
                        }
                    },
                    "spec": {
                        "topologySpreadConstraints": [
                            {
                                "topologyKey": "topology.kubernetes.io/zone",
                                "whenUnsatisfiable": "DoNotSchedule",
                            }
                        ],
                        "affinity": {
                            "nodeAffinity": {
                                "requiredDuringSchedulingIgnoredDuringExecution": {
                                    "nodeSelectorTerms": [
                                        {
                                            "matchExpressions": [
                                                {
                                                    "key": "topology.kubernetes.io/zone",
                                                    "operator": "In",
                                                    "values": ["us-central1-a"],
                                                }
                                            ]
                                        }
                                    ]
                                }
                            }
                        },
                    },
                }
            },
        }

        mutated = provider.applyResourcePolicy(
            component_id="opnet-substrate",
            resources=[resource],
            ctx=BuildContext(provider=provider),
        )[0]
        template_spec = mutated["spec"]["template"]["spec"]
        self.assertNotIn("topologySpreadConstraints", template_spec)
        self.assertNotIn("affinity", template_spec)


def _substrateDeployment() -> dict:
    """The substrate replica Deployment as `BraftOpnetSubstrateComponent` renders it.

    Claim volume, fsGroup and the zone spread constraint are the three things the
    provider overlays act on, so all three are present verbatim rather than
    reduced to whichever one a single assertion reads.
    """
    return {
        "apiVersion": "apps/v1",
        "kind": "Deployment",
        "metadata": {"name": "opnet-substrate-replica0"},
        "spec": {
            "template": {
                "metadata": {
                    "labels": {
                        "app": "opnet-substrate-replica0",
                        "opnet-substrate-cluster": "opnet-substrate",
                    }
                },
                "spec": {
                    "securityContext": {"fsGroup": 1001},
                    "topologySpreadConstraints": [
                        {
                            "maxSkew": 1,
                            "topologyKey": "topology.kubernetes.io/zone",
                            "whenUnsatisfiable": "DoNotSchedule",
                        },
                        {
                            "maxSkew": 1,
                            "topologyKey": "kubernetes.io/hostname",
                            "whenUnsatisfiable": "DoNotSchedule",
                        },
                    ],
                    "affinity": {
                        "nodeAffinity": {
                            "requiredDuringSchedulingIgnoredDuringExecution": {
                                "nodeSelectorTerms": [
                                    {
                                        "matchExpressions": [
                                            {
                                                "key": "topology.kubernetes.io/zone",
                                                "operator": "In",
                                                "values": ["us-central1-a"],
                                            }
                                        ]
                                    }
                                ]
                            }
                        }
                    },
                    "volumes": [
                        {
                            "name": "substrate-data",
                            "persistentVolumeClaim": {
                                "claimName": "opnet-substrate-replica0-data"
                            },
                        }
                    ],
                },
            }
        },
    }


def _substrateClaim() -> dict:
    return {
        "apiVersion": "v1",
        "kind": "PersistentVolumeClaim",
        "metadata": {
            "name": "opnet-substrate-replica0-data",
            "labels": {"workload-class": "stateful"},
        },
        "spec": {
            "accessModes": ["ReadWriteOnce"],
            "resources": {"requests": {"storage": "20Gi"}},
        },
    }


class KubeconfigProviderPolicyTests(unittest.TestCase):
    """Render policy for a cluster ActGraph did not create.

    Everything the provider decides comes from what the preflight read, so the
    two constructor arguments are the whole surface: a StorageClass name and
    whether the substrate's raft volume can be a claim at all.
    """

    def test_capabilitiesOmitStatefulStorageWithoutAClass(self) -> None:
        provider = KubeconfigProvider()
        self.assertEqual(provider.providerId(), "kubeconfig")
        self.assertEqual(provider.capabilities(), {"basic", "nodeport"})

    def test_capabilitiesAddStatefulStorageWhenAClassResolved(self) -> None:
        provider = KubeconfigProvider(stateful_storage_class="fast-ssd")
        self.assertEqual(
            provider.capabilities(), {"basic", "nodeport", "stateful-storage"}
        )
        # A bring-your-own cluster has no cloud controller to answer a
        # LoadBalancer, no GCP disk types, and no CloudNativePG operator. A
        # capability that crept in here would render manifests that stay
        # Pending rather than fail, which is the slowest failure to diagnose.
        for absent in ("loadbalancer", "pd-ssd", "cnpg-operator"):
            self.assertNotIn(absent, provider.capabilities())

    def test_defaultRequireTlsIsOff(self) -> None:
        # The only TLS issuer wired today is GCP Certificate Authority Service.
        # Defaulting this on would make a self-hosted cluster call Lumesof
        # infrastructure to come up.
        self.assertFalse(KubeconfigProvider().defaultRequireTls())
        self.assertFalse(
            KubeconfigProvider(stateful_storage_class="fast-ssd").defaultRequireTls()
        )

    def test_externalServicesAreNodePortAndCarryTheProviderLabel(self) -> None:
        provider = KubeconfigProvider()
        resource = {
            "apiVersion": "v1",
            "kind": "Service",
            "metadata": {"name": "flow-server", "labels": {"service-role": "external"}},
            "spec": {"ports": [{"port": 80}]},
        }

        mutated = provider.applyResourcePolicy(
            component_id="flow-server",
            resources=[resource],
            ctx=BuildContext(provider=provider),
        )[0]

        self.assertEqual(mutated["spec"]["type"], "NodePort")
        self.assertEqual(mutated["metadata"]["labels"]["lumeflow.provider"], "kubeconfig")

    def test_storageClassForDiskTypeIsTheOneClassForBothTiers(self) -> None:
        provider = KubeconfigProvider(stateful_storage_class="fast-ssd")
        self.assertEqual(provider.storageClassForDiskType("balanced"), "fast-ssd")
        self.assertEqual(provider.storageClassForDiskType("ssd"), "fast-ssd")
        self.assertEqual(provider.defaultStorageClass("stateful"), "fast-ssd")
        self.assertIsNone(provider.defaultStorageClass("stateless"))

    def test_storageClassForDiskTypeIsNoneWithoutAClass(self) -> None:
        # None means "fall through to the cluster default class", which is the
        # only honest answer when the preflight resolved no name.
        provider = KubeconfigProvider()
        self.assertIsNone(provider.storageClassForDiskType("balanced"))
        self.assertIsNone(provider.storageClassForDiskType("ssd"))
        self.assertIsNone(provider.defaultStorageClass("stateful"))

    def test_storageClassForDiskTypeStillRejectsAnUnknownTier(self) -> None:
        with self.assertRaises(ValueError):
            KubeconfigProvider(stateful_storage_class="fast-ssd").storageClassForDiskType(
                "pd-extreme"
            )

    def test_statefulSetClaimTemplatesGetTheResolvedClass(self) -> None:
        provider = KubeconfigProvider(stateful_storage_class="fast-ssd")
        resource = {
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "flow-db", "labels": {"workload-class": "database"}},
            "spec": {
                "volumeClaimTemplates": [
                    {
                        "metadata": {"name": "pgdata"},
                        "spec": {
                            "accessModes": ["ReadWriteOnce"],
                            "resources": {"requests": {"storage": "10Gi"}},
                        },
                    }
                ]
            },
        }

        mutated = provider.applyResourcePolicy(
            component_id="flow-db",
            resources=[resource],
            ctx=BuildContext(provider=provider),
        )[0]

        self.assertEqual(
            mutated["spec"]["volumeClaimTemplates"][0]["spec"]["storageClassName"],
            "fast-ssd",
        )

    def test_statefulSetClaimTemplatesAreLeftAloneWithoutAClass(self) -> None:
        provider = KubeconfigProvider()
        resource = {
            "apiVersion": "apps/v1",
            "kind": "StatefulSet",
            "metadata": {"name": "flow-db", "labels": {"workload-class": "database"}},
            "spec": {
                "volumeClaimTemplates": [
                    {
                        "metadata": {"name": "pgdata"},
                        "spec": {
                            "accessModes": ["ReadWriteOnce"],
                            "resources": {"requests": {"storage": "10Gi"}},
                        },
                    }
                ]
            },
        }

        mutated = provider.applyResourcePolicy(
            component_id="flow-db",
            resources=[resource],
            ctx=BuildContext(provider=provider),
        )[0]

        self.assertNotIn(
            "storageClassName", mutated["spec"]["volumeClaimTemplates"][0]["spec"]
        )

    def test_ephemeralSubstrateSwapsTheClaimForAnEmptyDirAndDropsTheClaim(self) -> None:
        provider = KubeconfigProvider(
            stateful_storage_class="standard", ephemeral_substrate=True
        )

        rendered = provider.applyResourcePolicy(
            component_id="opnet-substrate",
            resources=[_substrateDeployment(), _substrateClaim()],
            ctx=BuildContext(provider=provider),
        )

        self.assertEqual([resource["kind"] for resource in rendered], ["Deployment"])
        pod_spec = rendered[0]["spec"]["template"]["spec"]
        volume = pod_spec["volumes"][0]
        self.assertEqual(volume["emptyDir"], {})
        self.assertNotIn("persistentVolumeClaim", volume)
        # The fsGroup goes with the claim: an emptyDir is created 0777, and the
        # pass that would have applied fsGroup is the one that never runs on the
        # provisioners this flag exists for.
        self.assertNotIn("securityContext", pod_spec)

    def test_substrateKeepsItsClaimWithoutTheEphemeralFlag(self) -> None:
        provider = KubeconfigProvider(stateful_storage_class="fast-ssd")

        rendered = provider.applyResourcePolicy(
            component_id="opnet-substrate",
            resources=[_substrateDeployment(), _substrateClaim()],
            ctx=BuildContext(provider=provider),
        )

        self.assertEqual(
            [resource["kind"] for resource in rendered],
            ["Deployment", "PersistentVolumeClaim"],
        )
        pod_spec = rendered[0]["spec"]["template"]["spec"]
        self.assertEqual(
            pod_spec["volumes"][0]["persistentVolumeClaim"]["claimName"],
            "opnet-substrate-replica0-data",
        )
        self.assertEqual(pod_spec["securityContext"]["fsGroup"], 1001)

    def test_substrateZonePlacementIsStripped(self) -> None:
        """A kubeconfig cluster is not promised to label its nodes with zones.

        kind, k3s and kubeadm commonly label none, and the substrate's spread
        constraint is strict: kube-scheduler's PodTopologySpread filter rejects
        every node without the topology key, so the constraint is unsatisfiable
        everywhere and all three substrate Pods sit Pending. That surfaces only
        as an unschedulable event, never as a render error, which is why the
        strip has to happen here rather than being left to the operator.

        The whole spread list goes, hostname included -- the pre-existing
        `local` behaviour, which `_stripSubstratePlacementPolicy` documents.
        """
        provider = KubeconfigProvider()

        rendered = provider.applyResourcePolicy(
            component_id="opnet-substrate",
            resources=[_substrateDeployment()],
            ctx=BuildContext(provider=provider),
        )[0]

        template_spec = rendered["spec"]["template"]["spec"]
        self.assertNotIn("topologySpreadConstraints", template_spec)
        self.assertNotIn("affinity", template_spec)

    def test_substrateZonePlacementIsKeptOnGke(self) -> None:
        """The positive control for the strip above.

        GKE is the one provider whose provisioner resolves the zones it created
        node pools in, so its nodes carry `topology.kubernetes.io/zone` by
        construction and the spread is satisfiable. If this ever stops holding,
        the strip above is no longer a kubeconfig-specific concession.
        """
        provider = GkeProvider()

        rendered = provider.applyResourcePolicy(
            component_id="opnet-substrate",
            resources=[_substrateDeployment()],
            ctx=BuildContext(provider=provider),
        )[0]

        template_spec = rendered["spec"]["template"]["spec"]
        self.assertEqual(
            [
                constraint["topologyKey"]
                for constraint in template_spec["topologySpreadConstraints"]
            ],
            ["topology.kubernetes.io/zone", "kubernetes.io/hostname"],
        )
        self.assertEqual(
            template_spec["affinity"]["nodeAffinity"][
                "requiredDuringSchedulingIgnoredDuringExecution"
            ]["nodeSelectorTerms"][0]["matchExpressions"][0]["key"],
            "topology.kubernetes.io/zone",
        )

if __name__ == "__main__":  # pragma: no cover
    unittest.main()
