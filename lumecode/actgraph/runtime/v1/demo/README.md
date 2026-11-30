# Lumeflow Demo Scripts

The canonical cluster-management surface is now:

```bash
bazel run //lumecode/actgraph/lumectl:lumectl -- clusters ...
```

The demo scripts remain as compatibility wrappers over that `lumectl clusters` surface.

The demo flow still uses one deploy entrypoint, while the smoke test now lives in
its own app package:

- [`deploy_cluster.sh`](/home/scaicedo/lumesof/lumecode/actgraph/runtime/v1/demo/deploy_cluster.sh)
- [`launch_test.sh`](/home/scaicedo/lumesof/lumecode/test_apps/smoke_test/even_odd/launch_test.sh)
- [`smoke_test.sh`](/home/scaicedo/lumesof/lumecode/actgraph/runtime/v1/demo/smoke_test.sh) compatibility wrapper

Cluster lifecycle is handled separately by:

- [`manage_local_cluster.sh`](/home/scaicedo/lumesof/lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh)
- [`manage_gke_cluster.sh`](/home/scaicedo/lumesof/lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh)
- [`validate_local_cluster_flow.sh`](/home/scaicedo/lumesof/lumecode/actgraph/runtime/v1/demo/validate_local_cluster_flow.sh)

## Deploy

`deploy_cluster.sh` creates a cluster through `lumectl clusters create`: on `--profile=kubeconfig` it
deploys cluster-generated runtime manifests onto an already-prepared kube context, on `local` and `gke`
it provisions the cluster first. A cluster already recorded on this machine is deployed again with
`lumectl clusters redeploy <name>` (or `manage_local_cluster.sh redeploy`).

Required flags:

- `--context=<kubectl-context>`
- `--public-host=<host-or-ip>`

Optional flags:

- `--namespace=<namespace>`
- `--oci-registry-type=<none|gcr>`
- `--build`
- `--clean`
- `--image-tag=<tag>`

Example:

```bash
./lumecode/actgraph/runtime/v1/demo/deploy_cluster.sh \
  --context=minikube \
  --namespace=actgraph \
  --public-host=192.168.49.2 \
  --oci-registry-type=none \
  --build \
  --clean
```

## Smoke Test

`launch_test.sh` runs the canonical even-odd smoke test against a deployed
cluster. The old `runtime/v1/demo/smoke_test.sh` path remains as a
compatibility wrapper.

It reaches the cluster only through its cluster API (managed cluster API
boundary design §14), so it takes two required flags:

- `--cluster-api-url=<url>`
- `--cluster-id=<uuid>`, the cluster's UUID as `lumectl clusters list` shows it; there is no
  default cluster

For a local or self-hosted cluster the gateway's `cluster-api` Service is not
exposed outside the cluster; forward it first and pass the forwarded URL. The
old `--public-host`, `--flow-server`, `--config-service` and TLS flags are
refused.

Optional flags:

- `--app-id=<string>`
- `--sorter-image=<image-ref>`
- `--verifier-image=<image-ref>`
- `--image-tag=<tag>`
- `--build`

Example:

```bash
kubectl -n actgraph port-forward svc/cluster-api 8080:80 &
./lumecode/test_apps/smoke_test/even_odd/launch_test.sh \
  --cluster-api-url=http://127.0.0.1:8080 \
  --cluster-id=<uuid from lumectl clusters list> \
  --build
```

`run_cluster_smoke_tests.sh` and `validate_local_cluster_flow.sh` start that
port-forward themselves (`cluster_api_port_forward.sh`, with a local port
kubectl picks) and stop it when they finish.

Treat the run as successful only if it ends with:

```text
SMOKE TEST PASSED (100/100 assertions passed)
```

## Local Workflow

Direct `lumectl` workflow:

```bash
bazel run //lumecode/actgraph/lumectl:lumectl -- clusters create dev --provider=local
bazel run //lumecode/actgraph/lumectl:lumectl -- clusters list
```

One `create` provisions minikube, deploys ActGraph onto it and records the cluster; `clusters
redeploy dev` deploys it again from its record. Or through the wrapper, which records it
as `minikube`:

```bash
./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh create
```

Then run the smoke app against it, with the UUID `clusters list` shows.

The required end-to-end validation gate for the consolidated local flow is:

```bash
./lumecode/actgraph/runtime/v1/demo/validate_local_cluster_flow.sh
```

That script is the canonical local validation path for this stack. It uses:

1. `bazel run //lumecode/actgraph/lumectl:lumectl -- clusters create --provider=local ...`, which
   provisions and deploys (`clusters redeploy minikube` when the cluster is recorded already)
2. `bazel run //lumecode/actgraph/lumectl:lumectl -- --output json clusters list`, for the cluster's UUID
3. `kubectl port-forward svc/cluster-api` and `./lumecode/test_apps/smoke_test/even_odd/launch_test.sh --cluster-api-url=... --cluster-id=...`
4. `bazel run //lumecode/actgraph/lumectl:lumectl -- clusters delete minikube --provider=local`

By default it reuses the default published images for the current `--image-tag` and only counts as passing when the smoke output ends with:

```text
SMOKE TEST PASSED (100/100 assertions passed)
```

Use `--build` to republish runtime and smoke-test images before validation, and use `--keep-cluster` if you need to inspect the environment after a failure.

Structured log verification runs against Pod stdout, which is what GKE Cloud Logging ingests. The in-cluster OTEL collectors have been removed, and the check no longer reads them:

```bash
./lumecode/actgraph/runtime/v1/demo/verify_structured_logs_e2e.sh \
  --context=minikube \
  --namespace=actgraph \
  --skip-create --skip-deploy --skip-smoke
```

It asserts that the Python services emit `JsonLogFormatter` records carrying `lumesof.*` attributes, `service.name` and `service.instance.id`, and that the C++ sidecar and braft substrate emit `JsonStderrLogSink` records carrying `file`, `line` and the same service identity. Drop the `--skip-*` flags to have it stand the cluster up and run the smoke flow itself.

Run it while the Pods it reads still exist. A collector retained records exported by Pods that were already gone; `kubectl logs` does not, so tearing the app down first leaves nothing to verify.

The assertions themselves are covered without a cluster by `bazel test //lumecode/actgraph/runtime/v1/demo:verify_structured_logs_e2e_test`.

When you are done:

```bash
./lumecode/actgraph/runtime/v1/demo/manage_local_cluster.sh delete --yolo-confirm=local:minikube
```

## GKE

Direct canonical cloud workflow:

```bash
export GCLOUD_ACCESS_TOKEN="$(gcloud auth print-access-token)"
bazel run //lumecode/actgraph/lumectl:lumectl -- clusters print-launch-command \
  --provider=gke \
  --gcloud-access-token="${GCLOUD_ACCESS_TOKEN}"
```

Direct GKE `lumectl` calls require `--gcloud-access-token`; Python provisioning does
not use ADC or invoke `gcloud`. The compatibility wrapper requires an installed
`gcloud`, obtains a token with `gcloud auth print-access-token`, and suggests
`gcloud auth login` when authentication is unavailable. It does not print the token.

Compatibility wrapper workflow:

```bash
./lumecode/actgraph/runtime/v1/demo/manage_gke_cluster.sh print-launch-command
```
