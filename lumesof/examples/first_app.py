"""First app on a self-hosted ActGraph: submit the even/odd graph and call it.

Needs only the public wheel (`pip install lumesof-actgraph`) and a cluster
created with `lumectl clusters create dev --provider=local` on
this machine. The steps are in `lumecode/sdk_artifacts/SELF_HOSTED_QUICKSTART.md`.

The cluster is named by `--cluster <name|uuid>`, else `$LUMECTL_CLUSTER`, and
resolved as `lumectl` resolves it, among the clusters `lumectl clusters list`
shows. Its record supplies the cluster API URL and the fixed capability token.
The app talks to the cluster's cluster API only. For a local cluster the
recorded URL is a port-forward to the gateway's `cluster-api` Service (port
80): run `kubectl port-forward service/cluster-api 8080:80` in the cluster's
control namespace first. `--cluster-api-url` overrides the recorded URL.
"""
import argparse
import asyncio
import os
import urllib.request

from lumesof.examples.even_odd import (
    CLUSTER_ENV_VAR,
    EvenOddGraph,
    NumberMessage,
    VerdictMessage,
    readLocalCapabilityToken,
    resolveLocalCluster,
)
from lumesof.actgraph import Client, dag_pb2

REGISTRY = "us-central1-docker.pkg.dev/lumesof-sdk-infra/sdk-docker-registry"
SORTER = f"{REGISTRY}/lumecode-lumeflow-runtime-v1-operator-even_odd_sync_sorter_operator_image"
VERIFIER = f"{REGISTRY}/lumecode-lumeflow-runtime-v1-operator-even_odd_sync_verifier_operator_image"
NUMBER_TYPE_URL = f"type.googleapis.com/{NumberMessage.DESCRIPTOR.full_name}"


def pinByDigest(image: str, tag: str) -> str:
    """Return `image@sha256:...` for the manifest the registry serves at `tag`.

    The cluster accepts operator images only by digest, so a tag is resolved
    once, here, and the job carries what was resolved.
    """
    host, _, repository = image.partition("/")
    # The registry is https. The local test server on 127.0.0.1 is not.
    scheme = "http" if host.partition(":")[0] == "127.0.0.1" else "https"
    request = urllib.request.Request(
        f"{scheme}://{host}/v2/{repository}/manifests/{tag}",
        method="HEAD",
        headers={
            "Accept": ", ".join([
                "application/vnd.oci.image.index.v1+json",
                "application/vnd.oci.image.manifest.v1+json",
                "application/vnd.docker.distribution.manifest.list.v2+json",
                "application/vnd.docker.distribution.manifest.v2+json",
            ])
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        digest = response.headers.get("Docker-Content-Digest", "")
    if not digest.startswith("sha256:"):
        raise RuntimeError(f"no digest for {image}:{tag}")
    return f"{image}@{digest}"


def buildFirstAppDag(*, sorterImage: str, verifierImage: str) -> dag_pb2.Dag:
    """Return the even/odd DAG for the two digest-pinned operator images."""
    graph = EvenOddGraph(sorterImage=sorterImage, verifierImage=verifierImage)
    return graph.materializeDag()


def resolveClusterConnection(args: argparse.Namespace) -> tuple[str, str]:
    """The cluster API URL and capability token for the cluster `--cluster` names.

    Both come from the cluster's record; `--cluster-api-url` overrides the URL.

    Raises:
        ValueError: no cluster named, more than one matching, or a record with
            no cluster API URL and no `--cluster-api-url`.
        LookupError: no recorded cluster matches.
        FileNotFoundError: the cluster has no fixed capability token here.
    """
    record = resolveLocalCluster(args.cluster)
    clusterApiUrl = (args.cluster_api_url or "").strip() or (record.clusterApiUrl or "")
    if not clusterApiUrl:
        raise ValueError(
            f"the record of {record.provider}:{record.clusterName} has no cluster API URL; "
            "pass --cluster-api-url"
        )
    return clusterApiUrl, readLocalCapabilityToken(clusterId=record.clusterUuid)


async def async_main(args: argparse.Namespace) -> int:
    clusterApiUrl, capabilityToken = resolveClusterConnection(args)
    client = Client(clusterApiUrl)
    try:
        dag = buildFirstAppDag(
            sorterImage=pinByDigest(SORTER, args.release),
            verifierImage=pinByDigest(VERIFIER, args.release),
        )
        # startJob: the call returns once the job is running.
        info = await client.async_submitJob(
            owner="first-app@example.com",
            serializedDag=dag.SerializeToString(),
            appId="first-app-even-odd",
            capabilityToken=capabilityToken,
            startJob=True,
        )
        print(f"submitted job {info.jobId}")
        print("job started; calling it")
        try:
            job = await client.async_getJob(jobId=info.jobId)
            sync = job.syncClient()
            failures = 0
            for number in range(1, 11):
                reply = await sync.async_call(
                    payload=NumberMessage(number=number).SerializeToString(),
                    payloadTypeUrl=NUMBER_TYPE_URL,
                    timeoutMs=30_000,
                )
                verdict = VerdictMessage.FromString(reply)
                ok = verdict.verdict == "pass"
                failures += 0 if ok else 1
                print(f"  number={number} verdict={verdict.verdict}")
            return 1 if failures else 0
        finally:
            await client.async_cancelJob(jobId=info.jobId, reason="first app done")
            print("job cancelled")
    finally:
        await client.async_close()


def parseArguments(
    argv: list[str] | None = None, *, environ: dict[str, str] | None = None
) -> argparse.Namespace:
    environ = os.environ if environ is None else environ
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--cluster",
        default=environ.get(CLUSTER_ENV_VAR, ""),
        help=(
            "the cluster, by name or UUID, as `lumectl clusters list` shows it; "
            f"defaults to ${CLUSTER_ENV_VAR}"
        ),
    )
    parser.add_argument(
        "--cluster-api-url",
        default="",
        help="overrides the cluster's recorded cluster API URL, e.g. http://127.0.0.1:8080",
    )
    parser.add_argument("--release", default="stable", help="operator image tag, a release X.Y.Z or stable")
    args = parser.parse_args(argv)
    if not args.cluster.strip():
        parser.error(f"name the cluster with --cluster <name|uuid> or ${CLUSTER_ENV_VAR}")
    return args


def main() -> int:
    return asyncio.run(async_main(parseArguments()))


if __name__ == "__main__":
    raise SystemExit(main())
