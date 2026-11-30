# Lumectl V1 Design
## Title/Status
- Title: `Lumectl V1 Design`
- Status: `Implemented, except sections marked Planned`; the restore of the pre-gateway call shape
  ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)) is designed, code pending;
  submission by reference (`jobs submit --job-ref`, [Jobs](#jobs)) and the LORe version commands
  ([Jobs](#jobs), [Operators](#operators)) are built
- Last updated: `2026-11-27` (the LORe version commands built: `jobs untag`, `jobs delete-version`,
  `jobs list-artifacts`, `jobs describe-artifact`, `operators untag` and `operators delete-version`, #9032. Earlier the same day, `jobs submit --job-ref` built, #9031.
  Earlier, `2026-11-26`, every `clusters` command names its cluster as its argument:
  `create <name>`, `redeploy|delete <name|uuid>`, `podhealth [<name|uuid>]`; their `--cluster` and
  `create`'s `--cluster-name` removed; the jobs and requests commands keep `--cluster`. Earlier,
  `2026-11-25`, workload connections: `connections ... --purpose platform|workload`
  in [Connections](#connections), built; `list` filters client-side, and a gateway answer without a
  purpose reads as `PLATFORM`. Earlier, `2026-11-25`, LORe plan PR 6d: `jobs pull`, a job `jobs push` stored written back as DAG JSON.
  Earlier, `2026-11-25`, LORe plan PR 6c: `operators pull` of an image, to an image layout or `--docker`.
  Earlier, `2026-11-25`, LORe plan PR 1, #8353: `### Registries` and `### Operators`, planned.
  Earlier, `2026-11-22`, a note on managed hibernation in [Clusters](#clusters):
  direct clusters are out of its scope; no `lumectl` change. Earlier, `2026-11-22`, #8719: the federation identity selector -- the global
  `--workload-identity` and the `external_account` configuration's `workload_identity`, sent as
  `resource` -- the global `--external-token`, and the identity UUID in the `iam` output, built;
  designed in #8705. Earlier,
  `2026-11-21`, #8653: `iam workload-identities`, their `keys` and `iam federation-grants` built. #8650: workload accounts -- `auth login
  --cred-file` with an external-account configuration or a workload identity key, one caller-token
  source per account kind for clusters, connections and jobs, `--access-token-file`, `auth list`'s
  `KIND`, `tab_accounts.kind` and `credential_config` -- built. Earlier, `2026-11-17`, #8514, `jobs
  push`: a job's DAG stored in LORe as a job artifact, the `lore.api.<d>` override `--lore-url` /
  `LUMECTL_LORE_URL`. Earlier, `2026-11-15`, #8471: the `lumesof` provider through Cluster
  Manager's gateway is built: `create --provider lumesof`, its `delete`, the merged `list` and the
  live list in `--cluster` resolution. Earlier, `2026-11-14`, cluster shapes: `clusters create --shape`, `redeploy` from the stored
  shape, compatibility adjustments and `--suppress-compatibility-warnings`, kubeconfig `--node-names`
  and the zone flags retired, `jobs submit --node-pool` and the `jobs list` `nodePool` column removed;
  [cluster shapes design](../cluster/CLUSTER_SHAPES_DESIGN.md), designed, not built. The cluster
  lifecycle guidance of PR #7989 (draft) absorbed: one `clusters create` per provider including
  `lumesof`, `redeploy`, `up` and `deploy` retired, the kubeconfig warning, `--cluster <name|uuid>`
  resolution, the logout direction; the [local state](#local-state) database and `clusters list`; the
  [dev domain](#environments) selection and `delete`'s confirmation (user decisions, 2026-11-14);
  designed, not built)
- Scope: CLI surface for cluster management, the jobs commands, request injection, auth, Cloud Connections, and
  LORe registries and operators.

## Goals
- Provide one CLI for Lumeflow cluster provisioning and deployment across `local` and `gke`.
- Provide jobs commands that reach a cluster only through its cluster API
  ([managed cluster API boundary design §14](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#14-sdk-lumectl-and-caller-migration)).
- Keep command behavior scriptable with stable output formats and exit codes.
- Let an organization make and remove LORe registries in its Cloud Connections' GCP projects, and push, list,
  describe and pull operator files and images in them, from the CLI.

## Non-Goals
- Re-implementing cluster orchestration inside `lumectl`.
- Reintroducing named profiles or implicit runtime environments.
- Defining job lifecycle commands the cluster API has no route for.
- Dialing Flow Server, Config Query, OpNet or substrate targets directly.

## V1 Scope
- `lumectl clusters ...` is the only supported cluster-management entrypoint.
- The actual provisioning and deploy logic remains in `lumecode/actgraph/cluster`.
- `lumecode/actgraph/lumectl/clusters` contains parser and adapter logic only.
- `lumectl jobs ...` and `lumectl requests submit-sync` talk to one cluster API base URL
  through the ActGraph SDK's `lumesof.actgraph.Client`. Every request is the SDK's; lumectl adds only
  an `httpx` Unix-socket transport for a `unix:///` URL.

## CLI Command Surface
### Clusters
Status: built (#8461): one `create --provider <local|gke|kubeconfig>` that
provisions and deploys, `redeploy <name|uuid> [--provider]`, `print-launch-command`
(emitting a `clusters create` command) and `reconcile-host-routing` (`clusters/parsers.py`,
`clusters/commands.py`); `list` and the direct `delete <name|uuid> [--provider] [--yolo-confirm]`
(`clusters/direct_clusters.py`, #8449); and `local status|logs|port-forward|smoke` (`clusters/local.py`).
`up`, `deploy` and `local start|stop` are removed (#8461) and `node-pools` is retired (#8459).
Built (#8471): the `lumesof` provider through Cluster Manager's gateway
(`core/cluster_manager_client.py`): `create --provider lumesof`, `delete` of a `lumesof` cluster,
its clusters in `list` and in `--cluster` resolution. The shapes are built (#8454, #8466). This absorbs
R1 and R2 of the lifecycle guidance (PR #7989, draft):

```bash
lumectl clusters create [<name>] --provider <lumesof|local|gke|kubeconfig>
lumectl clusters redeploy <name|uuid> [--provider <local|gke|kubeconfig>]
lumectl clusters delete <name|uuid> [--provider <lumesof|local|gke|kubeconfig>] [--yolo-confirm <provider>:<name>] [--wait [--wait-timeout <seconds>]]
lumectl clusters list
lumectl clusters podhealth <name|uuid> [--provider <lumesof|local|gke|kubeconfig>]
lumectl clusters podhealth --cluster-api-url <url> --cluster-id <uuid> [--service-identity-authority <fake|lumesof>]
lumectl clusters attach-pull-connection <name|uuid> --connection <uuid> --repository-prefix <prefix> [--wait [--wait-timeout <seconds>]]
lumectl clusters detach-pull-connection <name|uuid> <attachment id> [--wait [--wait-timeout <seconds>]]
lumectl clusters list-pull-connections <name|uuid>
lumectl clusters print-launch-command --provider <local|gke|kubeconfig>
lumectl clusters reconcile-host-routing --provider local
lumectl clusters local status|logs|port-forward|smoke
```

Every `clusters` command names its cluster as its positional argument, before or after its flags
(`lumectl clusters delete mj-gke --provider gke` and `lumectl clusters delete --provider gke mj-gke`
are the same): `redeploy`, `delete` and `podhealth` take the cluster's name or UUID as `CLUSTER`
(required on `redeploy` and `delete`; optional on `podhealth`, which can name it by URL instead), and
`create` takes the new cluster's name as `NAME` (optional: a direct provider falls back to `--context`,
then to the resolved kube context; `--provider lumesof` requires it). They take no `--cluster` and
`create` no `--cluster-name`: argparse refuses either as a usage error (exit `2`). A `clusters`
command matches a flag by its full name only (`allow_abbrev=False`, as the root parser), so neither is
read as the prefix of another flag (`--cluster` of `--cluster-default-workload-identity`), and an
abbreviation such as `--prov` is refused too; the jobs and requests commands are unchanged. The jobs
commands and `requests submit-sync` keep `--cluster <name|uuid>`. `print-launch-command` keeps
`--cluster-name` as its input and prints it as the name argument of the `clusters create` it emits.

`--provider` takes the values each line above lists: `lumesof` only on `create`, `delete` and the
[resolution](#local-state) of a cluster's name or UUID (the `clusters` commands' argument, the jobs
commands' `--cluster`). `--output <text|json>` is common to every command, and so
is `--verbosity <debug|info|warning|error>` (gcloud's name, default `info`): the level of the log
records lumectl prints on stderr (`core/verbosity.py`). The request loggers (`httpx`, `httpcore` and
CTS's client) log a line per HTTP request at INFO; they are kept at WARNING unless `--verbosity debug`,
which shows every request. `--access-token-file <path>` is global too, beside `--verbosity`, with
`$LUMECTL_AUTH_ACCESS_TOKEN_FILE` behind it, and so are `--external-token -|<file>` and
`--workload-identity <uuid|service:uuid>`, with `$LUMECTL_EXTERNAL_TOKEN_FILE` and
`$LUMECTL_WORKLOAD_IDENTITY` behind them ([Auth](#auth)). Beside them, `--identity-api-url <origin>`
overrides the identity API (`oidc-api`, default `https://identity.api.<d>`) that `iam federation-grants`
calls and `--external-token`'s exchange posts its `/token` to, as `--cts-api-url` overrides CTS: an
origin, `https://`, or `http://` on `127.0.0.1` or `localhost` only (anything else exits `10`, naming the
flag); it has no environment variable.

`--provider` selects who owns the cluster's lifecycle; there is no separate managed/unmanaged flag, which
would repeat `--provider` and allow contradictory combinations. One `create` leaves a usable ActGraph
cluster:

| Provider | Lifecycle owner | `create` |
| --- | --- | --- |
| `lumesof` | Cluster Manager | Cluster Manager's create on the Kubernetes-capable Cloud Connection `--connection=<uuid>`, which fixes the cloud and its credentials; no second cloud selector is asked for; `--shape` is sent to `CreateCluster`, and `--region` (default `us-central1`) as its `cluster_spec.region`, which Cluster Manager requires (built, #8471) |
| `local` | `lumectl` | provisions minikube and deploys ActGraph |
| `gke` | `lumectl` | provisions from the explicit direct inputs (project, region or zone, network) and deploys |
| `kubeconfig` | `lumectl` | validates the existing target and deploys ActGraph onto it; provisions and owns nothing |

Command notes:
- A direct `create` (`local`, `gke`, `kubeconfig`) generates the cluster's UUID and records the cluster
  in the [local state](#local-state) under its name argument, else `--context`, else the resolved kube context; a name the
  provider already has recorded, or one that parses as a UUID, is refused
  ([Cluster name](#local-state)). `lumesof` clusters are never recorded there.
- Built (#8471): `create <name> --provider lumesof --connection <uuid> [--shape]
  [--region] [--no-wait] [--wait-timeout <seconds>]` sends `POST https://cmgr.api.<d>/api/v1/clusters`
  with the current dev domain's active account's user token and a fresh idempotency key. Every other
  `create` flag is a direct provider's and is refused beside it (exit `10`), and `--connection`,
  `--no-wait` and `--wait-timeout` are refused beside a direct provider; a flag counts as given when
  it is on the command line, even at its default value. `--wait-timeout` must be a finite positive
  number of seconds (exit `10`). No `--connection`, one that
  is not a UUID, no name argument or one that parses as a UUID exits `10` before any request; no
  usable account exits `15` with the sign-in instruction. Cluster Manager's refusals follow the
  connections commands' table: `409` (`ALREADY_EXISTS`, `FAILED_PRECONDITION`), `403` and `404` exit
  `15`, `422` (`INVALID_ARGUMENT`, an unknown shape among them) `10`, `5xx` and no answer `12`, a `401`
  `user_token_expired` refreshing the token and retrying once (and, for a workload source, a `401`
  `authentication_required`; cluster-manager-grpc sends the reason in its `x-user-token-reason`
  trailer). `create` waits for the operation
  (`GET /api/v1/operations/<id>`, every 10 s) until it succeeds, printing
  `Created ActGraph cluster lumesof:<name> (shape <shape>).` and the cluster's UUID and cluster API URL
  (the operation id and status are in the JSON data only; or, when the live list cannot be read then, that the UUID could
  not be read back, exit `0`); a `FAILED` or `CANCELLED` operation exits `12`, and one still
  running after `--wait-timeout` (default 3600 s) exits `13`, Cluster Manager going on with it. A poll
  that fails as a dependency (`12`: a `5xx`, no answer) is logged and retried until `--wait-timeout`,
  then exits `13` naming the last error; any other poll failure exits at once.
  `--no-wait` returns once the create is accepted, saying the cluster is being created in the background and
  may take up to 30 minutes, with the operation id. A waiting create first writes
  `Creating ActGraph cluster lumesof:<name> (shape <shape>). This may take up to 30 minutes...` to stderr
  (text output only); Cluster Manager's acceptance is a debug record.
  While it waits, `create` shows the operation's steps on stderr as Cluster Manager reports them
  (`current_step` and `steps` of the operation, [Cluster Manager design §9](../../platform/cluster_manager/CLUSTER_MANAGER_DESIGN.md#9-the-operation-record)),
  gcloud-style: on a terminal `Creating GKE cluster... ` with a spinner that turns locally between
  the 10 s polls, the line ending `done.` when the step is done, or `failed.` (Cluster Manager's error
  text is in the error `create` then exits with); off a terminal, or with `--output json`, no spinner and one line per transition
  (`<step>: started`, `<step>: done`, `<step>: failed: <error text>`). Step identifiers are shown
  under lumectl's labels (one table, `clusters/operation_progress.py`: `Creating GKE cluster`,
  `Preparing Lumesof control plane`, `Provisioning Lumesof control plane` for the deploy's apply, observe
  and finish, `Setting up routing`; consecutive steps with one label, such as the deploy's apply and
  observe across waves, show as one), an identifier lumectl does not
  know as it is, and every identifier as printable ASCII; a step that started and ended between two
  polls shows started and done at once, and a label shown done whose step runs again (the deploy
  going back to its prepare) shows started again. lumectl's own per-poll log records are debug, so
  none lands on the spinner's line. The
  JSON data, and a failure's or timeout's details, carry the last steps read as `operation_steps`
  (`name`, `label`, `state`).
- `redeploy` and `delete` select their cluster with their `<name|uuid>` argument, narrowed by `--provider`,
  through the one [resolution rule](#local-state): `redeploy` over direct records only, `delete` over
  direct records and, with a usable account, Cluster Manager's live list.
- `redeploy` refreshes ActGraph on a direct cluster tracked in the local state, from its record and
  stored shape; an untracked cluster cannot be redeployed, and `--provider lumesof` is refused,
  because Cluster Manager redeploys its own clusters.
- `up` and `deploy` are retired (built, #8461): a user asks for a usable cluster, not for its internal phases.
  So are `local start` and `stop`, a second way to deploy (a kustomize apply) and delete a local cluster
  that records nothing: they become `create --provider local` and `delete` (#8461). `local status`,
  `logs`, `port-forward` and `smoke` stay as local utilities; `node-pools` is retired by the shapes work
  (below).
- `delete` works per provider: `local` and `gke` delete the cluster `lumectl` provisioned; `kubeconfig`
  removes the ActGraph deployment and never deletes the underlying Kubernetes cluster
  (`kubeconfig_provisioner.py` tears down only ActGraph namespaces). A direct delete runs the provider
  teardown, then removes the cluster's record; a teardown that fails keeps the record. `lumesof` delete
  resolves the name or UUID against the live list and calls Cluster Manager's delete
  (`DELETE /api/v1/clusters/<id>`) with that cluster's id, printing that the cluster is being deleted in
  the background, usually in a few minutes, and the operation id, without waiting for it (built, #8471).
- Built for direct clusters (#8449) and for `lumesof` (#8471): `delete`, for every provider,
  asks the user to type `<provider>:<name>` of the cluster
  its argument resolved to before anything is deleted; any other input exits `15` and deletes nothing.
  Without a TTY (scripts, CI) the same text must be passed as `--yolo-confirm <provider>:<name>`, and a
  missing or different value exits `15`. `--yolo-confirm` is the non-interactive form of the same check,
  never a blanket skip.
- Built (#8469, `clusters/kubeconfig_warning.py`): every `kubeconfig` mutation
  (`create`, `redeploy`, `delete`) prints, unconditionally, this yellow warning on stderr, uncoloured
  off a TTY or under `NO_COLOR`, and asks for no confirmation of its own (#7989 R2):

  > This Kubernetes cluster must be dedicated exclusively to one single-owner ActGraph
  > deployment. Conflicting workloads or administration can cause nondeterministic
  > behavior, including data loss.

  It is separate from the shapes compatibility prompt below.
- `create` and `print-launch-command` take explicit provider-specific flags, and `create` stores the
  provisioning and deploy inputs in the cluster's record ([local state](#local-state)). `redeploy` and
  `delete` take no provider-specific flags beyond credentials (`--gcloud-access-token`, token files such
  as `--security-controller-bootstrap-token-file`), which are passed on every call and never stored.
  A `gke` cluster's Google access token is `--gcloud-access-token` when given, else
  `gcloud auth print-access-token` when gcloud is installed, else Application Default Credentials
  through google-auth (`core/google_access_token.py`); with none, the command exits `11` naming the
  three. gcloud stays optional: the kube context `create` writes holds no credential or exec plugin
  (#5108), and every kubectl call, the gateway forward's included, is handed the token.
  `redeploy` also takes `create`'s deploy-time overrides that are not shape values (e.g. `--image-tag`);
  a successful `redeploy` writes them to the record.
- Built (#8466): `--shape <test|small|standard>` is a `create`-only flag, default `test`, loaded through the
  cluster package's shape loader ([cluster shapes design §4](../cluster/CLUSTER_SHAPES_DESIGN.md#4-shape-documents)); an unknown name
  is a validation error (exit `10`). The shape replaces the sizing flags `--machine-type`,
  `--node-count`, `--opnet-quorum`, `--flow-db-ha-profile`, `--executor-operator-node-pool`,
  `--executor-operator-pod-range-name`, `--executor-operator-pod-range-cidr`,
  `--executor-operator-machine-type` and `--executor-operator-{cpu,memory}-{request,limit}`, and the
  zone flags `--opnet-zone-spread-policy`, `--topology-requested-zones` and
  `--topology-resolved-zones` on every command that takes them; `clusters node-pools` is retired with
  per-job pools ([cluster shapes design §9](../cluster/CLUSTER_SHAPES_DESIGN.md#9-retired)). Every
  provider takes every shape.
- Built (#8469): `create` lists the provider's compatibility adjustments on stderr and asks for
  confirmation before creating or recording anything; `--suppress-compatibility-warnings` skips only
  the confirmation. Declining exits `15`, and with no TTY and no flag `create` exits `15` naming the
  flag, creating and recording nothing in each case; a shape the provider runs as written (`test`)
  prints and asks nothing. The listing, the exit code and the no-TTY rule are the
  [cluster shapes design §8.1](../cluster/CLUSTER_SHAPES_DESIGN.md#81-provider-compatibility-adjustments)'s.
- Built (#8466, adjusted by #8469): a direct `create` stores the adjusted document once in the [local state](#local-state)'s
  hash-keyed shapes table, and the cluster's record holds that hash and the requested shape's name
  ([cluster shapes design §4.5](../cluster/CLUSTER_SHAPES_DESIGN.md#45-canonical-form-and-the-shapes-table)).
- Built (#8466): `redeploy` renders the stored document and takes no `--shape`, the shape being frozen; and
  `print-launch-command` takes `--shape` and emits a `lumectl clusters create ...` command, with `--shape`
  ([cluster shapes design §4.4](../cluster/CLUSTER_SHAPES_DESIGN.md#44-selection-storage-and-rendering)).
- Built (#8469): with `--provider=kubeconfig`, `--node-names` is retired with no replacement: lumectl
  writes nothing to the cluster's nodes, and the preflight prints the `kubectl label` and `kubectl taint`
  commands for missing control or operator nodes and stops; a one-node cluster is refused
  ([cluster shapes design §8](../cluster/CLUSTER_SHAPES_DESIGN.md#8-the-local-provider-is-a-simulation)).
- `create` takes the provisioning flags and the deploy flags `deploy` took (`--context`,
  `--namespace`, `--public-host`, `--external-host`, the Security Controller and identity flags),
  but no `--cluster-id`: lumectl's global `--cluster-id` beside `create` or `redeploy` exits `10`.
  `redeploy` takes `--image-tag`, `--build`, `--release`, `--image`, `--no-pin`, `--clean` and
  `--log-level` as its non-shape overrides; `--build` and `--clean` act on that run only and are
  never replayed from the record.
- The [local state](#local-state) holds the cluster-name rule, which commands write and read it, `list`
  and the resolution of a cluster's name or UUID.
- Planned future: a direct `create` that survives the death of the invoking `lumectl`
  ([Planned future updates](#planned-future-updates)).
- `reconcile-host-routing` is local-only and delegates to the local provisioner through the shared cluster library.
- Built (`lumectl-send-cluster-capability`): `podhealth <name|uuid> [--provider]
  [--cts-api-url] [--request-timeout]`, or, without the argument, with the cluster named as the jobs
  commands name it without `--cluster` (`--cluster-api-url`, `--cluster-id`, `--service-identity-authority`), calls the cluster API's `GET /v1/podhealth`
  ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)) through the SDK's
  `async_getPodHealth`: the pods of the cluster's control namespace, grouped by their `app` label.
  Text output is `Pod health of <provider>:<name>: <n> services, <m> pods.` and a table with the columns
  `APP`, `POD`, `PHASE`, `READY` (`yes`/`no`) and `RESTARTS`, one row per pod; `--output json`'s `data`
  is the route's body (`cluster_id`, `services[]` of `app` and `pods[]` of `name`, `phase`, `ready`,
  `restart_count`). On a cluster whose authority is not `fake` it sends the reusable capability
  (`cluster.read`, [Local state](#local-state), Secrets). The cluster API's refusals exit as the jobs
  commands' do.
- Built (2026-11-29, `clusters/pull_connections.py`): image pull connection attachments of a
  managed cluster, over Cluster Manager's routes
  ([Cluster Manager design §3](../../platform/cluster_manager/CLUSTER_MANAGER_DESIGN.md#3-attachment-rpcs-and-routes))
  through `core/cluster_manager_client.py`. Each command resolves its `<name|uuid>` argument by the one
  [resolution rule](#local-state) narrowed to `lumesof`, as `--provider lumesof` narrows it, and
  addresses the cluster by its UUID: attachments exist only on `lumesof` clusters, so a direct
  record's name is not found (`11`), and no usable account exits `15` with the sign-in instruction.
  - `attach-pull-connection <name|uuid> --connection <uuid> --repository-prefix <prefix> [--wait]
    [--wait-timeout <seconds>]` sends `POST /api/v1/clusters/<id>/image-pull-connections` with the
    prefix, the connection as `provider_connection_reference` and a fresh idempotency key.
    `--connection` must be a UUID and `--repository-prefix` a registry host with an optional
    repository path, no scheme and no trailing slash; either refused exits `10` naming the flag,
    before any request. lumectl's pre-check of the prefix covers the scheme, the leading and trailing
    slash, the host's shape and the path segments' characters (`[a-z0-9._-]`, lower case only) only;
    Cluster Manager's `normalizeRepositoryPrefix` decides the rest (an empty or over-long host label,
    the overall length), and its refusal is a `422`, exit `10` with the gateway's message and no
    `details.flag`. Without `--wait` it prints the operation id (`data.operation_id`). With
    `--wait` it follows the operation as `delete --wait` does (default `--wait-timeout` 600 s), then
    lists the cluster's attachments and prints the one whose `latest_operation_id` is the attach's
    operation, its prefix as Cluster Manager normalized it (`Attachment: <id>`;
    `data.attachment` with the route's seven fields `id`, `cluster_id`, `repository_url_prefix`,
    `provider_connection_reference`, `created_at`, `latest_operation_id`, `latest_operation_status`);
    a succeeded operation with no such attachment, or whose attachments cannot be read back, exits
    `12` with `details.operation_id` and `details.operation_status` `SUCCEEDED`. The prefix as typed
    is in the text message only; the JSON data's one prefix is `data.attachment.repository_url_prefix`,
    and unwaited `data` carries the cluster, the connection and `data.operation_id`.
  - `detach-pull-connection <name|uuid> <attachment id> [--wait] [--wait-timeout <seconds>]` sends
    `DELETE .../image-pull-connections/<attachment id>` with a fresh idempotency key (an id that is
    not a UUID is Cluster Manager's `INVALID_ARGUMENT`, exit `10`); without `--wait`
    `data.operation_id`, with it `data.attachment_id` and `data.operation_status`.
  - `list-pull-connections <name|uuid>` prints one line per attachment,
    `<id> <prefix> connection=<uuid> <latest operation status>`, or
    `No image pull connections on lumesof:<name>.`; `data.connections` (each with the seven fields)
    and `data.version`, the attachment set's version.
  - Exits: a cluster that is not `READY` (`FAILED_PRECONDITION`, `409`), a prefix the cluster
    already has attached (`ALREADY_EXISTS`, `409`) and an unknown cluster or attachment at Cluster
    Manager (`NOT_FOUND`, `404`) exit `15` with the gateway's message; an
    invalid prefix or body (`422`) exits `10`; a name or UUID no cluster has exits `11`, as resolution
    does for every command. A waited operation that ends `FAILED` or `CANCELLED` exits `12`, and one
    past `--wait-timeout` exits `13`, each with `details.operation_id`; such an error after the
    attach or detach was accepted says `lumectl clusters list-pull-connections <cluster>` shows the
    cluster's attachments. `--output json` envelopes as
    every command, `command` being `clusters attach-pull-connection`, `clusters detach-pull-connection`
    or `clusters list-pull-connections`.
- Managed hibernation ([hibernation design §2](../MANAGED_CLUSTER_HIBERNATION_DESIGN.md#2-scope-eligibility-and-non-goals);
  designed, not built) excludes direct clusters (`local`, `gke`, `kubeconfig`): they use
  `fake` identity, the default authority, so CTS and Cluster Manager are not on their path and a Cluster Manager
  outage does not stop them. `--service-identity-authority=lumesof` stays accepted on a
  direct cluster, but CTS's eligibility check, on in staging (#8675), refuses its mints,
  because Cluster Manager has no row for it. Managed clusters are the `lumesof`
  provider's, created through Cluster Manager's gateway with nothing stored locally
  (above, #8471). The hibernation stack adds no `lumectl` change.

### Jobs
Every jobs command that reaches a cluster calls its cluster API
([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)) with the SDK's
`Client` (`core/cluster_api_client.py`). On a cluster whose authority is not `fake`, that `Client`
carries the reusable cluster capability's source (`RuntimeConfig.capabilityTokenProvider`, built by
`core/profiles.py`), so list, get, start, cancel and delete -- including `jobs submit`'s read-back, polls
and start -- send `X-Lumesof-Capability-Token` ([Local state](#local-state), Secrets); every jobs command
takes `--cts-api-url` for its mint. A cluster not named with `--cluster` (`clusters podhealth`: its argument) is named by `--cluster-api-url`,
`--cluster-id` and `--service-identity-authority` (`fake`, the default, or `lumesof`), which every jobs
command and `clusters podhealth` take after the command (`--cluster-api-url` and `--cluster-id` before it
too, as global flags), so a managed cluster reached by URL gets its capability on every command.
`jobs submit` asks for the capability before it sends the submit: a missing sign-in or an unreachable
Capability Token Service fails the command before any job exists. Once the submit has answered, the
SDK's read-back answers a failed mint with the submit's answer, as it answers a failed read. No `jobs` or `requests` module builds a Flow Server client;
`jobs_flow_server_free_test` checks the sources.

```bash
lumectl jobs submit
lumectl jobs list
lumectl jobs status
lumectl jobs wait
lumectl jobs cancel
lumectl jobs start
lumectl jobs delete
lumectl jobs logs
lumectl jobs push
lumectl jobs pull
lumectl jobs untag
lumectl jobs delete-version
lumectl jobs list-artifacts
lumectl jobs describe-artifact
```

Every jobs command takes `--cluster <name|uuid>` and `--provider`, except `jobs push`, `jobs pull` and the
four LORe version commands below them, which reach LORe only and take no cluster
selection.

Each lifecycle command is one cluster API route, which is one Flow Server RPC; lumectl, not the
gateway, runs submit → poll → start. Every deadline a command controls is a flag: on the lifecycle
routes the new `--request-timeout`, sent as the per-request `X-Lumesof-Timeout-Ms`, and on invoke and
inject `requests submit-sync --timeout`, sent as the body's `timeout_ms`; without one the gateway
imposes none, except on `jobs submit` and `jobs start`, which bound every request at 80 s (below) ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)).

`jobs submit` (`--dag-file`, `--app-id`, optional `--owner`, `--allow-loop`, repeatable
`--init-args-override` and the capability-token flags `--capability-token-file`, `--service-identity-authority`,
`--cluster-default-workload-identity`, `--cts-api-url`):
- Takes no `--node-pool` (removed, #8464): operators name no pool, and the
  submission hash covers none ([cluster shapes design §9](../cluster/CLUSTER_SHAPES_DESIGN.md#9-retired)).
- `--init-args-override <operator>.<key>=<value>` overrides one operator's init-arg for this job,
  without editing the DAG file. The value splits on its first `=` and the left side on its first
  `.` (`a.b.c=x` sets key `b.c` of operator `a`); operator and key are non-empty, the value may be
  empty. A malformed value or an operator's key given twice exits `10` before any request. The
  mapping is parsed once, sent as the request's `operator_init_args_overrides` (Flow Server merges
  it into the DAG and refuses an unknown operator), and hashed into the capability token, minted or
  from a file; with none the hash is that of the DAG alone.
- Reads and validates the DAG locally, serializes it once, and acquires its capability token: a
  `--capability-token-file` always wins, used as given and needing no sign-in; otherwise a `fake`
  cluster's fixed token is read from this machine's `lumectl` state for `--cluster-id`, and for a
  `lumesof` cluster lumectl mints one (`jobs/capability_token.py`, closing
  [CTS design O1](../../iam/capability_token_service/CAPABILITY_TOKEN_SERVICE_DESIGN.md#open-questions)):
  - the signed-in user's token, from the current dev domain's active account through
    `UserTokenSource` ([Connections](#connections), "User token"); not signed in, or an expired
    session, exits `15` naming `lumectl auth login`, before any request;
  - the identities admission will check: the graph resolved by Flow Server's own
    `identity_resolution.py`, the cluster default being `--cluster-default-workload-identity` when
    given, else the organization's `default-wp`
    (`service:default-wp@<organization_id>-workloads.lumesof.dev`, from the user token's
    `organization_id`), built by `service_identity_tokens/default_workload.py`, the same function
    Cluster Manager registers the cluster with. A graph with no annotation asks for exactly that one;
  - `POST /v1/job-capability-tokens` at `https://cts.api.<d>` ([Environments](#environments)) through
    CTS's `HttpxCtsApiClient`, with the hash of the bytes the request carries
    (`jobSubmissionHashHex`, over the DAG bytes and the `--init-args-override` mapping). A `401` is retried once with a freshly exchanged
    user token, then exits `15` with the sign-in instruction; a `400` exits `10`; a `403`, `404` or
    `409` exits `15`; anything else, or no answer, `12`. Each carries CTS's `code` and `message` in
    the message and `details`. The token is used once, immediately, and never written or logged.

  Built (#8650): the bearer is the active account's caller token, a user's or a
  workload's ([Auth](#auth)), or `--access-token-file`'s; `default-wp` is the accessor's
  organization's, from that token's `organization_id`; the one `401` retry refreshes whichever source
  is active (an access token file is never refreshed, so its refusal exits `15` at once); and
  `--owner` defaults to the token's subject, `user:<uuid>` or `service:<identity UUID>`
  ([identity design §4.2](../../iam/IDENTITY_FEDERATION_DESIGN.md#42-job-capability-token-format)).
  No SDK change.

  The mint happens in the process that sends the request, over the one serialization it sends:
  nothing relies on two processes serializing a graph to the same bytes. A separate mint command was
  rejected for that reason; `--capability-token-file` overrides with a token minted over bytes its
  caller also sends.

  `--owner` defaults to the signed-in user's subject (`user:<uuid>`, the user token's `sub`) when
  lumectl mints: Flow Server refuses any other owner for that token. An explicit `--owner` still wins.
  On a `fake` cluster it defaults to this host's login name (`getpass.getuser()`, else `developer`):
  the fixed token carries no subject, so Flow Server checks no owner against it and only stores the
  name, but it refuses an empty one. With a token file `--owner` is required, the owner the token
  was minted for; without it `jobs submit` exits `10` before any request. Built (#8449): `--cluster <name|uuid>`
  takes the cluster id, URL and authority from the [local state](#local-state) or Cluster Manager's
  live list instead.
- Requires `--app-id`: the job's handle, unique among the cluster's active jobs; parallel copies of
  one DAG take distinct app ids. The job type follows the DAG's links, not the app id
  ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)).
- Submits (`POST /v1/jobs`, the token in `X-Lumesof-Capability-Token`, never `Authorization`), polls get until the job is
  `CREATED`, then starts it (`POST /v1/jobs/{job_id}:start`). The new `--submit-wait-timeout` and
  `--poll-interval` default to the pre-gateway constants 60 s (`_SUBMIT_WAIT_TIMEOUT_SECONDS`) and 2 s
  (`_DEFAULT_POLL_INTERVAL_SECONDS`). An identical retry with the same token is the same job.
- `--debug-hold=<seconds>` (whole seconds, e.g. `--debug-hold=3600`) and `--enable-debug`
  (= `--debug-hold=3600`) set the start's debug hold
  ([boundary design §9.2](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#92-debug-hold)).
- Shows its work on stderr as steps (`jobs/submit_steps.py`, the style of `clusters create`'s
  operation steps): `Minting job capability token` (only when lumectl mints), `Submitting job
  <app-id> to <target>` and `Starting job` (the wait until the job is started, or found already past
  starting). On a terminal each is `<label>... ` with a spinner, the line ending `done.` or `failed.`;
  off one, or at `--verbosity debug`, one line per step once it ends, `<label>: done` or
  `<label>: failed: <error text>`; with `--output json`, none. The steps are best-effort: a stderr that
  fails is written no more, and the command's outcome never depends on it, its exit code included
  (a broken `sys.stderr` is replaced with `os.devnull`, so the interpreter's flush at shutdown cannot
  turn exit `0` into `120`). `<target>` is `<provider>:<name>` for `--cluster`, else `cluster <uuid>` for
  `--cluster-id`, else the cluster API URL. The mint's own log lines are DEBUG.
- Prints `Job <app-id> (<job id>) is <STATE> on <target>.` (`STATE` e.g. `STARTED`); `data` is
  `{jobId, status}` (`status` e.g. `JOB_STATUS_STARTED`).

`jobs submit --job-ref <instance>/jobs/<name>@sha256:<digest>` (built, #9031;
`jobs/submit.py`, the reference parsed by
`jobs/job_reference.py`) submits a job stored in LORe by reference, and the cluster fetches it
([identity design §8](../../iam/IDENTITY_FEDERATION_DESIGN.md#8-scheduling-a-job-with-service-identities)
step 3, "Submission by reference"). Everything above holds except where the DAG comes from and what the
submit carries:
- `--job-ref` and `--dag-file` are mutually exclusive and one is required: both or neither is argparse's
  `2`. The reference is digest only, the form `jobs push` prints as `reference`; a tag reference exits
  `10`, naming the digest-only rule, before any request. LORe is `--lore-url`, else `$LUMECTL_LORE_URL`,
  else `https://lore.api.<d>`, as for `jobs push`.
- On a `fake`-authority cluster it exits `10` before any request, naming the reason: LORe does not trust
  the fake authority. `--capability-token-file` beside it exits `10` (the token is minted over the fetched
  bytes), and so does `--allow-loop`: the bytes are hashed as fetched and the cluster runs them, so the
  artifact's own `allow_loops` applies.
- lumectl fetches the artifact itself, through `async_fetchJobArtifact` with the signed-in user's token,
  as `jobs pull` does: the client keeps no refusal reason, so any first `401` is retried once after a
  forced refresh. Fetch failures exit as `jobs pull`'s **Exits** list maps them (an instance LORe does not
  know: `15`). Why the submitter fetches too: identity design §8 step 3, "Submission by reference".
- The submit bound is unchanged: 80 s, as for `--dag-file` (the edge's origin limit, below), and the
  cluster's fetch deadlines are sized to fit under it
  ([Security Controller design §8.3](../security_controller/SECURITY_CONTROLLER_DESIGN.md#83-workload-identity), "Deadlines").
- The fetch is shown as the step `Fetching the job artifact from LORe`, before the mint; its failures
  name the fetch, not a pull.
- It parses the fetched layer as a `Dag` for identity resolution only (a layer that is not one exits
  `15`), validates it as a file's DAG is (`10`), never re-serializes it, hashes the fetched bytes exactly
  as `--dag-file`'s serialized bytes are hashed (`jobSubmissionHashHex`, with the same
  `--init-args-override` mapping), and mints at CTS as above.
- It sends the reference, the `--init-args-override` mapping and the token, not the bytes, through the SDK's `async_submitJob(jobArtifact=...)`
  ([API reference, `Client`](../../../docs/actgraph/API_REFERENCE.md#client)). The
  cluster's refusals of a reference
  ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)) exit by the
  [Error/Exit-Code Model](#errorexit-code-model): a `503` `12`, any other refusal `14`. `data` adds
  `job_ref`, the reference as given.

`jobs list [--all]` calls list (`GET /v1/jobs`); terminal jobs only with `--all`. Each job reports
`jobId`, `status`, `owner`, `appId`, `jobType` (`SYNCHRONOUS` / `ASYNCHRONOUS`), `createdAt` and
`updatedAt`; the `nodePool` column was removed with the job-level node pool (#8464, [cluster shapes design §9](../cluster/CLUSTER_SHAPES_DESIGN.md#9-retired)). The cluster API does not report a job's controller, substrate or
injector link, so `controllerId`, `substrate` and `injectorLinkRef` are no longer columns.

`jobs status --job-id` calls get (`GET /v1/jobs/{job_id}`): `jobId`, `status`, `message`, and
`updatedAt`, which is new.

`jobs wait --job-id [--for created|started|terminal|finished|failed|cancelled] [--poll-interval]
[--timeout]` polls get until the condition holds (exit 0), the job reaches a terminal status that
cannot satisfy it (exit 15), or `--timeout` elapses (exit 13).

`jobs cancel --job-id [--reason] [--delete]` reads the job and, unless it is already cancelled or
pending cancel, calls cancel (`POST /v1/jobs/{job_id}:cancel`). Cancel keeps the job's record.
With `--delete` it does not read the job first, as before the gateway: it calls cancel, waits for a
terminal status within `--delete-timeout` (the pre-gateway flag, default 60 s,
`_CANCEL_DELETE_WAIT_TIMEOUT_SECONDS`), and deletes the job.

`jobs start --job-id [--debug-hold | --enable-debug]` starts a submitted job
(`POST /v1/jobs/{job_id}:start`).

A start can outlast Cloudflare's ~100 s origin response limit (staging, 2026-11-19: admission and
launch on a fresh cluster), and the edge then answers 404 `CLUSTER_NOT_REACHABLE` for a start the
cluster goes on to complete. So every request of `jobs submit` and `jobs start` -- the start among
them -- carries `X-Lumesof-Timeout-Ms` of `START_REQUEST_TIMEOUT_SECONDS` (80 s, `jobs/shared.py`),
or `--request-timeout` when shorter: the gateway's own bound answers first, with its 504
`DEADLINE_EXCEEDED`. A start whose outcome is unknown -- the SDK's `SyncCallOutcomeUnknownError`
(including the gateway's 504 `OUTCOME_UNKNOWN`), a 504 `DEADLINE_EXCEEDED`, or the edge's 404
`CLUSTER_NOT_REACHABLE` -- is not an error: the job's status says what happened. With direct connect
(built, `edge-direct-connect-code`; [boundary design §14](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#14-sdk-lumectl-and-caller-migration))
there is no edge: the SDK's own `CLUSTER_NOT_REACHABLE` means nothing was sent and is plain unreachable,
and a start whose connection broke after sending is `OUTCOME_UNKNOWN`, followed as here. Both commands then
follow the start (`async_followStart`, `jobs/shared.py`): no start is sent again in that run, since
one may still be in flight, and the status is read at once and every poll interval (`jobs submit`'s
`--poll-interval`, 2 s for `jobs start`) while the job is `SUBMITTED`, `CREATED` or `READY`, for up
to `START_FOLLOW_SECONDS` (600 s: the first job on a fresh managed cluster reached `STARTED` about 5
minutes after its start, with node scale-up and image pulls, past Flow Server's 180 s start lease)
from that start's answer, whatever is left of `--submit-wait-timeout` (which bounds only
the wait before a start). `STARTED` (or `FINISHED`: a job finishes only after it started) ends the follow well (`jobs start`'s `data` adds `status`).
Any other status -- `FAILED`, `CANCELLED`, `CANCEL_PENDING` -- exits `15`
(`precondition.error`, as `jobs wait` reports a job that ended before its condition) with "Job <id>
is <STATUS> after its start, not STARTED." and `details` `jobId` and `status`. A job still not
started at the end of the window exits `13`, "Timed out waiting for job <id> to start; the start may
still complete." (`details` `jobId`, `lastStatus`). A status read that fails during the follow exits
`12`, `dependency.outcome_unknown`: "The start of job <id> was sent and its outcome is unknown:
<cause>. `lumectl jobs status` shows it; running the start again is safe." (`details` `jobId` and
the cluster API's error).

`jobs delete --job-id` deletes a terminal job and its resources,
debug-held or not (`POST /v1/jobs/{job_id}:delete`).

Status names keep lumectl's `JOB_STATUS_` prefix (the cluster API answers `STARTED`), so scripts
reading `status` are unchanged.

`jobs logs --job-id [--tail] [--since] [--request-timeout]` restores the pre-gateway path
(`jobs/logs.py`) until the logs stack lands: kubectl snapshots (`collectKubectlLogSnapshot`) of the `flow-server` and
`executor-control` resources, keeping the lines that contain the job id or the job's app id.
Pre-gateway it also matched the controller id; that is dropped, list keeping topology fields hidden.
The cluster API serves no logs
([boundary design §15](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#15-logging-and-observability)).

`jobs push --dag-file <f> --lore-instance <slug> --job-name <n> [--tag <t>] [--lore-url <url>]`
stores a job in LORe as a job artifact
([LORe API design, Job Artifacts](../../lumesof/lore/v1/LORE_API_DESIGN.md#job-artifacts)), in the
repository `<lore-instance>/jobs/<job-name>`:
- Reads and validates the DAG as `jobs submit` does and serializes it exactly once; those bytes are
  the job file (the layer), so the layer digest is the job's content address. Nothing re-serializes
  the DAG: `Operator.init_args` is a protobuf map whose fields serialize in a per-process random
  order. The payload is the raw serialized `Dag`. A consumer now exists, the Security Controller's fetch
  ([LORe design, Job Artifacts](../../lumesof/lore/v1/LORE_API_DESIGN.md#job-artifacts), "Producer" and
  "Consumer"); the signing envelope stays deferred, its verification to sit at that fetch.
- Pushes through LORe's job artifact client (`lore/v1/client/job_artifact_client.py`): the layer and
  the empty config, each probed first and uploaded only when LORe lacks it, then the manifest,
  published under `--tag` or, without one, by its digest. The bearer is the signed-in user's token
  from the stored session ([Connections](#connections), "User token"). A push LORe refuses with
  `401 user_token_expired` is retried once, whole, after a forced token refresh; push is
  idempotent. The reason is the refusal body's `reason`, or LORe's `X-Lore-Auth-Reason` header when
  there is no body, so a blob `HEAD` probe's refusal is retried too.
- LORe is `--lore-url`, else `$LUMECTL_LORE_URL`, else `https://lore.api.<d>`
  ([Environments](#environments)): an `https://` base URL, or `unix:///<socket>`. The push carries
  the user's token, so plain `http://` is accepted only for `127.0.0.1` and `localhost`, as for
  `--auth-url`.
- Prints `data` `{lore_instance, job_name, tag, manifest_digest, layer_digest, size_bytes,
  reference}`; `tag` is `null` without `--tag`, and `reference` is
  `<instance>/jobs/<name>@<manifest-digest>` (the digests carry their `sha256:` prefix).
- Exits: a missing required flag is an argparse usage error (`2`); an empty flag value, an
  unreadable or invalid DAG, or a serialized DAG over the 16 MiB job cap, before any request: `10`; a
  `--cluster-id` (a root flag, before the subcommand): `10`; a `--lore-url` that is `http://` off
  this machine or of another form: `11`; no stored session or a refused token exchange: `15`, as
  `UserTokenSource` raises it; a second `401`, a `401` with another reason, or a `403` (which is also
  how LORe answers an instance that does not exist): `15`; any other `4xx` from LORe, with the
  client's stage and LORe's message: `14`; LORe unreachable, a transport failure or a `5xx`: `12`;
  the client's own deadline: `13`.

`jobs pull --lore-instance <slug> --job-name <n> (--tag <t> | --digest <sha256:...>) [-o <path>] [--lore-url <url>]`
writes a job `jobs push` stored back out as the DAG JSON `jobs submit --dag-file` reads (LORe plan PR 6d; user
decision, 2026-11-24: JSON, not the stored bytes):
- Fetches `<lore-instance>/jobs/<job-name>` through the job artifact client's `async_fetchJobArtifact`, which checks
  the manifest against LORe's `Docker-Content-Digest` (and against `--digest`), refuses anything that is not a job
  artifact before reading its layer, and returns the layer only once it matches the layer digest. Storage is reached
  through LORe's `307` with no credential. LORe and the bearer are `jobs push`'s. A fetch answered `401` is retried
  once with a refreshed token: the client keeps no refusal reason, and a read is safe to repeat.
- Parses the layer as a `Dag` and writes `json_format.MessageToJson` of it, so a pulled job can be submitted or
  pushed again as it is; pushed again, a DAG without map fields gets the same digest. It is not the pushed file byte
  for byte: formatting and key order are protobuf's.
- Writes `-o <path>`, or `<job-name>.json` in the current directory; the instance and the job name are checked by
  the registry- and operator-name rule (`lore/names.py`), so the default is a single safe file name. A temporary file
  beside the target, `0600` with `O_EXCL`, fsynced; with `-o` `os.replace`, without it `os.link`, which never
  replaces. An existing target without `-o`, a directory, or a path ending in `/` exits `11` before any request; a
  target that appears during the fetch exits `11` and is left untouched.
- Prints `data` `{lore_instance, job_name, tag, digest, layer_digest, path, size_bytes}`; `tag` or `digest` is
  `null`, whichever was not given, and `size_bytes` is the JSON written.
- Exits: an empty flag value, a name, tag or digest outside its rule, or a `--cluster-id`: `10`, before any request;
  neither or both of `--tag` and `--digest`: argparse's `2`; a bad `--lore-url` or target: `11`; no session: `15`; a
  `401` after the retry, a `403` (also an instance that does not exist) or a `404` (no such job, tag or digest)
  from LORe: `15`; any other `4xx` from LORe: `14`; any status from storage (the signed URL LORe redirected to):
  `12`, retryable, LORe having granted the read; an answer that does not verify, bytes that are not a `Dag`, a
  `5xx` or no answer: `12`; the client's deadline: `13`. A message never carries a signed storage URL's query,
  which is a credential, and for the fetch's duration a request log record that does (`--verbosity debug`
  opens httpx's) is dropped.

`jobs untag`, `jobs delete-version`, `jobs list-artifacts` and `jobs describe-artifact` (designed 2026-11-27,
built by #9032; `jobs/artifacts.py`) manage the job repositories `jobs push` writes, over LORe's job
management endpoints ([LORe API design, Job Endpoints](../../lumesof/lore/v1/LORE_API_DESIGN.md#job-endpoints)).
Addressed by `--lore-instance` like `jobs push` and `jobs pull`, each takes `--lore-url` with `jobs push`'s
resolution (`--lore-url`, else `$LUMECTL_LORE_URL`, else `https://lore.api.<d>`). The resolved URL is the origin of
`LoreClient` (`lore/client.py`), the client `registries` and `operators` use, so it must be a bare origin: a URL with a
path (`https://host/lore`), which `jobs push` accepts as a base URL, exits `11` before any request. The token is the
signed-in user's, sent as `ServiceClient` sends it, and a `401 user_token_expired` is refreshed and retried once:

| Command | Request | `data` |
| --- | --- | --- |
| `jobs untag --lore-instance <i> --job-name <n> --tag <t>` | `DELETE .../instances/{i}/jobs/{n}/tags/{t}` | names the instance, the job and the removed tag |
| `jobs delete-version --lore-instance <i> --job-name <n> --digest <d>` | `DELETE .../instances/{i}/jobs/{n}/versions/{d}` | names the instance, the job and the removed digest |
| `jobs list-artifacts --lore-instance <i>` | `GET .../instances/{i}/jobs`, paged to the end | as `operators list`, for jobs |
| `jobs describe-artifact --lore-instance <i> --job-name <n>` | `GET .../instances/{i}/jobs/{n}`, paged to the end: versions with digests, sizes and tags | as `operators describe`, for jobs, except two keys: `lore_instance` for `registry`, and each version's `size_bytes` (LORe's stored size) for `size` |

`data`: `untag` `{lore_instance, job_name, tag}`; `delete-version` `{lore_instance, job_name, digest}`;
`list-artifacts` `{jobs: [{id, name, created_at_unix, updated_at_unix}]}`; `describe-artifact` `{id, name,
lore_instance, created_at_unix, updated_at_unix, versions: [{digest, size_bytes, tags, created_at_unix}]}`, versions
newest first. A version's `size_bytes` is LORe's stored size: the manifest, the empty config and the layer.

- Names, tags and digests are checked locally as for `jobs pull`, each failure `10` before any request; so is a
  `--cluster-id`, as `jobs push` and `jobs pull` refuse it.
- Errors follow the `### Registries` table, and these rows: `409 job_version_tagged` exits `15` naming the
  version's tags (untag first); `409 job_version_referenced` exits `15` naming the referencing versions;
  `503 work_permit_unavailable` exits `12`, retryable; an unknown instance, job, tag or version exits `15`.
- Untagging and deleting every version leaves the job listed: LORe has no repository delete
  ([LORe API design, Open Items](../../lumesof/lore/v1/LORE_API_DESIGN.md#open-items)).
- `jobs list` is unchanged: it lists the cluster's runtime jobs, and `jobs list-artifacts` lists LORe's job
  repositories.

### Requests

```bash
lumectl requests submit-sync --app-id <app-id> [--async-mode] --payload <text> --payload-type-url <url>
    [--timeout <seconds>] [--ready-wait-timeout <seconds>] [--idempotency-key <key>]
lumectl requests submit-sync --app-id <app-id> [--async-mode] --payloads-file <path|-> --payload-type-url <url>
    [--output-file <path|->] [--parallelism <1..64>] [--idempotency-key-prefix <prefix>]
    [--timeout <seconds>] [--ready-wait-timeout <seconds>]
```

- The app is named by `--app-id` in both modes; the app's job must be synchronous for invoke and
  asynchronous for inject, a type its DAG's links decide. Without `--async-mode` the command invokes
  (`POST /v1/apps/{app_id}:invoke`) and prints the response; with it, it injects
  (`POST /v1/apps/{app_id}:inject`). Both send the payload's UTF-8 bytes and its type URL as a `PROTO`
  payload, so `--payload` must be the serialized message the job's entry port expects and
  `--payload-type-url` that message's type URL.
- `--timeout` (new; default 60 s, the SDK's `_SYNC_CALL_DEFAULT_TIMEOUT_MS`) is the body's
  `timeout_ms` for invoke and inject alike. With `--idempotency-key`, the deadline (and replay window)
  is fixed at the first attempt as ready-wait plus timeout (`--ready-wait-timeout` + `--timeout`), and
  every attempt sends the time left to it as the body's `timeout_ms`, so the call still gets at least
  `--timeout` once the job has started.
- An app whose job is not started yet answers retryable `JOB_NOT_STARTED`; the command retries within
  `--ready-wait-timeout` (new; default 60 s). An app with no active job is not found.
- `--idempotency-key` (optional; 1 to 256 bytes of UTF-8, an empty, longer or non-UTF-8 one a
  validation error before any request) is sent as the body's `idempotency_key` in both modes, the
  same on every ready-wait retry, and echoed as `data.idempotencyKey`. The same key again on the
  same job is delivered once: an inject is stored once and answered again; an invoke, still running
  or finished, answers the first call's reply until the deadline, which is also the key's replay
  window. A re-run computes a new deadline, so it returns the stored reply only while the first
  call's window is open, and after that window has closed is refused with the rpc error
  `ALREADY_EXISTS` (409): for at-most-once across re-runs inside the window, re-running with the
  same key is the way; after it, the outcome is the app's to read. A reply too large to retain is `FAILED_PRECONDITION` (400) with reason
  `IDEMPOTENT_REPLY_TOO_LARGE`, though the call ran
  ([boundary design §9, §11, §12](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)).
- `--payloads-file <path>` (exclusive with `--payload`; `-` reads stdin) sends many calls from one
  process: one resolved cluster API endpoint, one SDK `Client` and so one connection pool, so each
  call costs its round trip rather than a process start, a token exchange, a cluster lookup and a new
  connection. Each call goes through the same code path as a lone `--payload`, and `--app-id`,
  `--async-mode`, `--payload-type-url`, `--timeout`, `--ready-wait-timeout`, `--cluster` and
  `--provider` apply to every call. lumectl invokes the job and writes what came back; it is not a
  test harness and computes no statistics. Verifying the results is the caller's script's job.
  - The input is JSON Lines: each non-blank line is `{"payload_base64": "<standard base64>"}`,
    optionally with `"payload_type_url"` overriding the flag; no other key. Lines are split on `\n`
    only, one trailing `\r` stripped from each (a bare `\r` or a U+2028 inside a JSON string does not
    end a line). Blank lines are skipped and still counted, so a line is named by the input's own
    number from 1. A malformed line (a blank type URL or a line that is not UTF-8 included) is a
    validation error (exit 10) naming it; so is a file that cannot be read.
  - The input is streamed, never read whole. A path is read twice: pass 1 validates every line
    before any call is sent, holding nothing, and pass 2 hands lines to the workers as they free up.
    stdin is read once, through asyncio's pipe reader, so the event loop never blocks waiting for
    the next line. A long-running producer can feed it while calls are made
    (`producer | lumectl requests submit-sync ... --payloads-file - --output-file out.jsonl`).
    lumectl reads only as far ahead as its workers need, about a 64 KiB chunk plus the reader's own
    buffer, and the producer blocks on a full pipe while lumectl is busy. Each stdin line is
    validated as it is read. The first malformed one stops the reading: the calls already sent
    finish (reply, error or their own `--timeout`) and are recorded, the malformed line gets no
    record and later lines are never read, and the command then exits 10 naming that line. EOF ends
    the batch once the calls in flight are recorded. A regular file redirected to stdin, which the
    pipe reader refuses, is read a chunk at a time directly, since such a read never waits on a
    writer.
  - `--parallelism <n>` (1 to 64, default 1) is how many workers run, and so how many calls are in
    flight at once (fewer when the path holds fewer requests). Each worker takes the next line only
    when its call has finished, so live tasks are bounded by `--parallelism` whatever the input's
    length, and neither requests nor results are held.
  - `--idempotency-key-prefix <prefix>` (exclusive with `--idempotency-key`) keys each line's call
    `<prefix>-<line>`, so a re-run of the same input is delivered once per line, as
    `--idempotency-key` is for one call; each key has the same 1-to-256-byte bound.
    `--parallelism`, `--idempotency-key-prefix` and `--output-file` need `--payloads-file`.
  - `--output-file <path>` (default `-`, stdout) receives one record per call. It is created or
    truncated before any call is sent (for a path input, after pass 1, so a malformed input leaves
    an existing output untouched). A path that cannot be opened, or that is the `--payloads-file`
    itself (for `--payloads-file -`, the file stdin is redirected from), is exit 10 before it is
    truncated. The records are JSON Lines whatever `--output` says, each written and
    flushed as its call finishes, so they arrive in completion order and a consumer of
    `--output-file -` streams too. Keys are sorted: `line` (int), `latency_ms` (int),
    `idempotency_key` (with a prefix), then the reply, `reply_base64` (standard base64), or for
    `--async-mode` `accepted` and `trace_id`, or `error`: `{"code", "message", "retryable",
    "details"?}`. A record without `error` succeeded. To read the records back:

    ```bash
    jq -s 'sort_by(.line)' out.jsonl          # file order
    jq -c 'select(.error)' out.jsonl          # the failures
    jq -s 'map(.latency_ms) | sort' out.jsonl # your own latency statistics
    ```
  - Exit code: 0 when every request was sent and its record written, whatever the replies were. A
    line whose call fails, including one that raises something lumectl does not map
    (`internal.error`, message `<ExceptionType>: <text>`, not retryable), is only that line's
    record, and the other lines go on. Non-zero only when the command itself fails: invalid input,
    flags or output path (10), the auth, cluster-lookup and client errors every cluster API command
    has, or an output write failing mid-batch. That last one stops the taking of new lines and is a
    validation error (exit 10) naming the output, since lumectl has no local-I/O error class; the
    calls in flight finish and their records are dropped. A stdout whose reader has gone
    (`lumectl ... | head -1`) is such a failure: lumectl points stdout at `/dev/null` so the
    interpreter's own flush at exit cannot fail too, and exits 10 without a traceback.
  - Command errors go to stderr, never stdout: every error that fails the command (invalid input,
    a malformed stdin line, a failed write, auth, cluster lookup, an unreachable cluster API) is
    rendered on stderr in the `--output` format any lumectl error uses, after the
    `sent=<n> errors=<m>` line when the batch had started. stdout carries only records, so
    `lumectl ... --output-file - | jq ...` never parses an error document as a record.
  - An interrupt (Ctrl-C) leaves the records already written in place, since each was flushed. The
    command exits as any interrupted command does. Calls already sent may have been applied, so
    re-run with `--idempotency-key-prefix` to send each line at most once.
  - stderr: on a terminal, one progress line, `Sending <n> requests (<p> at a time)... <done>/<n>`
    (stdin: `Sending requests (<p> at a time)... <done>`, no total), ending `done.`, `stopped.` (a
    malformed stdin line or a failed write) or `interrupted.`. Then, on a terminal or not, one line
    `sent=<records written> errors=<records with an error>`. Nothing else, save the command's error
    when it fails.

### Auth
Supported auth command surface:

```bash
lumectl auth login --email <email> [--auth-url <url>] [--app-url <url>] [--no-browser]
lumectl auth login --cred-file <path> [--workload-identity <uuid|service:uuid>]
lumectl auth print-session [--auth-url <url>]
lumectl auth list
```

`lumectl auth status` and `lumectl auth logout` are not provided. The connections work left them to
#8231 and #8213; #8231 landed without them and #8213 was closed unmerged. `auth status` stays open.
Logout has a decided direction (#7989 R5 as the user amended it), not built in this stack:
`lumectl auth logout` and `lumectl auth revoke` are aliases; the command tries to invalidate the server
session, then erases the account's local state (its `tab_accounts` row) whether or not that succeeded;
when the server invalidation failed it exits non-zero, saying the server session stays live until it
expires and can be revoked online. Direct cluster records are never touched. The Auth API Server's
CLI-compatible revocation is not designed here: its `POST /signout` requires an allowed `Origin`
([Auth API Server design](../../iam/auth_api_server/AUTH_API_SERVER_DESIGN.md#post-signout)). Activating one of
several stored accounts is open (#7989 open item 1); signing in is the only way an account becomes
active.

`auth login` signs in through the Auth API Server's `mode=cli` flow
(`lumecode/iam/auth_api_server/AUTH_API_SERVER_DESIGN.md`) and stores the session:
- `--auth-url` defaults to `https://auth.api.<d>` for the current [dev domain](#environments), as
  does `print-session`'s ([`core/environments.py`](core/environments.py)). It must be `https://`; plain `http://` is accepted only for `127.0.0.1` and `localhost`, for tests.
- `--app-url` is the web app, which serves the sign-in page `lumectl` opens or prints and the page the
  browser is sent to after a loopback sign-in. It defaults to the auth URL with a leading `auth.api.`
  host label replaced by `app.` (`https://auth.api.lumesof-staging.dev` ->
  `https://app.lumesof-staging.dev`). When the auth host does not start with `auth.api.` and no
  `--app-url` is given, the sign-in link is the Auth API Server's own `/signin` (below) and the
  listener answers with a plain-text page of its own instead.
- The sign-in link is `{app}/cli/signin#email=...&mode=cli&code_challenge=...&code_challenge_method=S256`,
  with `&redirect_port=<port>` on the loopback path. That page shows progress at once and hands the
  browser to the Auth API Server's `{auth}/signin?<same parameters>`, so the user sees a page instead
  of a blank tab while the server reaches WorkOS. The parameters ride in the URL fragment, which a
  browser never sends to a server, so the app's host never receives the email or the challenge. With
  no app URL, `lumectl` links to `{auth}/signin?<parameters>` directly. The page hands off to its own
  environment's Auth API Server, not to `--auth-url`, so `--app-url` and `--auth-url` must name the
  same environment: a sign-in code minted by one environment's Auth API Server is rejected by
  another's `/cli/exchange` (`code_invalid`).
- The sign-in is PKCE-bound (RFC 7636, `S256`). `lumectl` makes a fresh verifier per attempt and sends
  only its challenge to `/signin`. The browser receives a short-lived, single-use sign-in code, never
  a session; the code is worth nothing without the verifier, which only the `lumectl` process holds.
  `lumectl` then calls `POST /cli/exchange {code, verifier}` directly over HTTPS (30 s timeout, no
  cookies) and receives the session.
- Loopback is used only when the browser is on this machine. All must hold: not Windows (the wait
  watches stdin and the listener together through `selectors`, which on Windows takes sockets only, so
  Windows always copies and pastes); no `--no-browser`; neither
  `SSH_CONNECTION` nor `SSH_TTY` set; no VS Code remote marker (`VSCODE_IPC_HOOK_CLI` set, or
  `BROWSER` containing `vscode`); on Linux, `DISPLAY` or `WAYLAND_DISPLAY` set; and `webbrowser.open`
  reports success. `lumectl` then binds a listener on `127.0.0.1` and a port the OS picks, *before*
  building the URL, and passes it as `redirect_port`. The listener takes one
  `GET /callback?code=` (redirecting the browser to `{app}/cli-login/success`) or
  `GET /callback?error=<reason>` (redirecting to `{app}/cli-login/error?reason=<reason>`, with any
  reason outside `[a-z_]{1,64}` reported as `auth_failed`). Other paths and methods get `404`; a
  callback with both or neither of `code` and `error` gets `400`; both keep the listener open. The
  browser is redirected before the exchange runs, so a failed exchange is reported in the terminal
  after the browser has shown success.
- While waiting (at most 600 s), `lumectl` prints `Opened your browser. If nothing appeared, press
  Enter for a link you can open anywhere.` Enter on a terminal stdin closes the listener and starts a
  copy-and-paste attempt with a fresh URL and verifier; the abandoned attempt expires on the server.
- Otherwise, the copy-and-paste path prints the sign-in URL without a port to stderr and prompts
  `Paste the code shown in your browser: `. A paste must match `[A-Za-z0-9_-]{16,128}`; up to three
  re-prompts follow a malformed one.
- Exchange failures map the server's `reason` to a message and an exit code: `code_invalid`,
  `code_expired`, `account_disabled`, `no_account` and the other sign-in refusals exit `15`;
  `invalid_request` and `invalid_email` exit `10`; `temporarily_unavailable` and an unreachable server
  exit `12` (so does a response that is not valid HTTP); `origin_not_allowed` and any other reason exit
  `14`. An HTTP error whose body carries no JSON `reason` did not come from the Auth API Server's
  sign-in code, typically a proxy or Cloudflare's Browser Integrity Check: `lumectl` reports `The Auth
  API Server at <auth> refused the request (HTTP <code>) without a sign-in reason. A proxy or firewall
  in front of it may be blocking lumectl.`, with `details.http_status`, and exits `12`. A loopback
  wait that runs out exits `13`. No session is written on any failure.
- After the exchange, `auth login` obtains a user token (`POST /auth/user-token` with the new session
  cookie, through the [connections commands](#connections)' `UserTokenSource`) and reads its `sub`,
  the account id, without verifying the signature: the id only keys this machine's own row. When it
  cannot (the route is not served, the request is refused, or the server is unreachable or answers
  something unusable) `auth login` fails with exit `12` and stores nothing.
- When the session cannot be saved (the config directory cannot be created or written, its path is
  not a directory, or the database cannot be used), `auth login` exits `11`; a database another
  process holds locked past the busy timeout exits `12`. The server-side session is
  already active at that point; fix the directory and run `auth login` again.
- Success prints `Signed in as <email>`; the JSON `data` carries `email`, `expires_at_unix` and
  `auth_url`, never the cookie.
- `/cli/exchange`, the one request `lumectl` sends to the Auth API Server, carries
  `User-Agent: lumectl/<version> (<os> <arch>)`, where `<version>` is the stamped `VERSION`
  (`core/version.py`) that `lumectl --version` prints, and `<os>` and `<arch>` are
  `platform.system()` and `platform.machine()`. urllib's default `Python-urllib/<version>` is refused
  by Cloudflare's Browser Integrity Check in front of the server. User Manager labels the CLI session
  from it for the account page's session list (`lumecode/iam/user_manager/USER_MANAGER_DESIGN.md`,
  `tab_sessions`). Each part is reduced to `[0-9A-Za-z._-]` (the version may also carry `+`), cut to
  32 characters, and `unknown` when empty, so for an unusual version it can differ from what
  `lumectl --version` prints.

The stored session:
- The session is the signed-in account's row of `tab_accounts` in `lumectl`'s local state database
  ([`auth/session_store.py`](auth/session_store.py)): `auth_url`, `cookie_name`, `session_cookie`,
  `expires_at_unix` and `display_email`, and the [dev domain](#environments) it was signed in under;
  signing in upserts the account's row and makes it the only active one for that dev domain
  ([Local state](#local-state)). Every reader reads the current dev domain's active account.

`auth print-session` writes exactly one line to stdout, `<cookie_name>=<session_cookie>`, raw and the
same under `--output text` and `--output json`, so it pipes straight into a request:
`curl -b "$(lumectl auth print-session)" ...` or `curl -H "Cookie: $(lumectl auth print-session)" ...`.
No status line follows it. It fails with exit `15` and prints no cookie when no session is
stored, when the stored one belongs to a different `--auth-url`, or when it has expired.

`auth list` lists every account stored in `tab_accounts`, across all dev domains, and writes no account
data (opening an older database still upgrades its schema).
One row per account, grouped by dev domain with that dev domain's active account first: a `*` marker
when the row's dev domain is the current one (`--dev-domain`, `$LUMESOF_DEV_DOMAIN` or the default,
named in the header line), `DEV DOMAIN`, `EMAIL` (`display_email`), `ACTIVE` (`yes` for the account
readers use for that dev domain), `STATUS` (`expired` when `expires_at_unix` is not after now, the
test `print-session` refuses on, else `valid`), `EXPIRES (UTC)`, `AUTH URL` and `ACCOUNT ID` (the user
token's `sub`). The JSON `data` is `current_dev_domain` and `accounts`, each with `dev_domain`,
`account_id`, `display_email`, `auth_url`, `active`, `expired`, `expires_at_unix` and
`current_dev_domain`. No cookie or token is read into the listing, in either output: its query selects
no `session_cookie`. Every text cell passes through `core/printable.py`, as the connections tables'
do, so a control character in a stored value prints as a space. With no database,
or no stored account, it prints `No stored sign-ins.` and exits `0`; it never creates the database.

**Workload accounts** (built, #8650; [`auth/caller_token_source.py`](auth/caller_token_source.py),
[`auth/caller_tokens.py`](auth/caller_tokens.py), [`auth/external_account.py`](auth/external_account.py),
[`auth/workload_key.py`](auth/workload_key.py), [`auth/workload_login.py`](auth/workload_login.py)).
An account is a user or a workload
([identity design §3](../../iam/IDENTITY_FEDERATION_DESIGN.md#3-principal-model-and-naming)).
`auth login --cred-file <path>` signs in as a workload, with no browser, and the account becomes
the active one for the current dev domain. The file is one of two types, told apart by its `type`:

- `external_account`, modelled on Google's external-account configuration: `audience` is the
  identity audience, `subject_token_type` `urn:ietf:params:oauth:token-type:jwt`, `token_url`
  `https://identity.api.<d>/token`, and a `credential_source` that is a `file` (re-read on every
  exchange), or a `url` with optional `headers` and a `format` naming a JSON field. A GCE VM's
  Google ID token for the audience is the `url` form on the metadata server. A top-level
  `workload_identity` names the target workload identity (the forms are
  "The target workload identity" below), so one configuration serves every external subject
  granted that identity. `--workload-identity` supplies it when the file has none; a file and a
  flag that disagree, or neither naming it, are a configuration error (exit `11`). lumectl
  performs the RFC 8693 exchange of inbound federation
  ([OIDC services design §4](../../iam/oidc/OIDC_SERVICES_DESIGN.md#4-inbound-federation)) and
  exchanges again before the token expires:

  ```json
  {
    "type": "external_account",
    "workload_identity": "<identity UUID>",
    "audience": "identity.lumesof-staging.dev",
    "subject_token_type": "urn:ietf:params:oauth:token-type:jwt",
    "token_url": "https://identity.api.lumesof-staging.dev/token",
    "credential_source": {
      "url": "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/identity?audience=identity.lumesof-staging.dev&format=full",
      "headers": {"Metadata-Flavor": "Google"}
    }
  }
  ```

  The credential source is one of `{"file": <path>}` (re-read on every exchange; a relative path is
  resolved where `auth login` ran and stored absolute), `{"url": <url>, "headers": {...}}` (`GET`;
  `https`, or plain `http` only on loopback (`127.0.0.1`, `localhost`, `::1`) or the cloud metadata
  server (`169.254.169.254`, `metadata.google.internal`), since the request carries the headers and the
  answer is an exchangeable subject token), or `{"environment_id": "gce"}`: the GCE
  metadata server's ID token for the configuration's `audience` (`format=full`, `Metadata-Flavor:
  Google`, at `metadata.google.internal` or `$GCE_METADATA_HOST` as google-auth reads it). `file` and
  `url` take an optional `format`, `{"type": "text"}` (the default) or `{"type": "json",
  "subject_token_field_name": <field>}`. `token_url` must be `https`, or `http` on `127.0.0.1`,
  `localhost` or `::1` for tests. The exchange form carries `grant_type` token-exchange, `requested_token_type`
  access token, `subject_token`, `subject_token_type`, `audience` and `resource`,
  `service:<identity UUID>`; the answer's `expires_in` dates
  the token, which is exchanged again once it has five minutes or fewer left. No redirect is followed.

- `lumesof_workload_identity_key`, the key file `iam workload-identities keys create` writes
  ([identity design §7.1](../../iam/IDENTITY_FEDERATION_DESIGN.md#71-workload-identity-keys)):
  `workload_identity`, `email`, `organization_id`, `key_id`, `private_key` (PKCS #8 PEM, Ed25519),
  `certificate_chain` (base64 DER, the delegation certificate first), `expires_at`, and `issuer` and
  `audience`, which `keys create` copies from SIM's registration response. lumectl mints tokens
  locally with the key and the certificate (`service_identity_tokens.minter`): one hour, or less when
  the certificate ends sooner, `binding = key` from the certificate, and `iss` and `aud` the file's
  `issuer` and `audience`, never derived from the dev domain; minted again once five minutes or fewer
  are left. The key must be the certificate's key and the certificate must certify `binding = key`.
  Signing in with a key whose certificate has expired exits `10` (a usage error), naming `iam
  workload-identities keys create`; a stored key account whose key has expired since exits `15`,
  naming it too, and one whose key file has gone `11`. A certificate whose `notBefore` is ahead of
  this machine's clock by at most the verifiers' clock skew (`MAX_CLOCK_SKEW_SECONDS`) is used from
  its `notBefore`; further ahead, the key is not yet valid and exits `15`, naming the key file and the
  time it becomes valid. A key file at the stored path that now holds another identity's key (its
  certificate's `service:<identity UUID>` is not the stored account id) exits `11`, naming both. lumectl
  reads the key file again from its stored path on every invocation; it imports `cryptography` only
  for a key.

The login obtains one token to learn the account: its `sub` (`service:<identity UUID>`) is the
account id and its certified `email`, the readable principal, the display name, both read without
verifying, as for a user; a token naming no `service:` subject and certified `email` exits `12`. A
file that cannot be read or does not parse, or of another `type`, exits `10`; a refused exchange
(`4xx`) `15`; an unreachable endpoint, a `5xx`, or an answer lumectl cannot use `12`. The row's
`credential_config` stores `cred_file` (the credential file's absolute path) and, for an external
account, `external_account` (the checked configuration, its `workload_identity` included whether
the file or the flag supplied it); never a token. Tokens live in process
memory. `--auth-url`, `--app-url` and `--no-browser` are refused beside `--cred-file` (exit `10`).

`--access-token-file <path>` (global), or `$LUMECTL_AUTH_ACCESS_TOKEN_FILE`, supplies a ready caller
token, user or workload, for one invocation: it overrides the active account, is never stored and
is never refreshed, so a refused token exits `15`. The flag wins over the variable. The file holds one
compact JWT naming a `sub` and an `organization_id` (read unverified, as for every caller token, to
name the organization); a file that cannot be read or holds anything else exits `10`, repeating
nothing of it. With no user session to derive Connection Gateway from, `connections` reaches
`https://conngw.api.<d>` ([Environments](#environments)).

Deviation from gcloud: the variable is `LUMECTL_AUTH_ACCESS_TOKEN_FILE`, gcloud's
`CLOUDSDK_AUTH_ACCESS_TOKEN_FILE` pattern under lumectl's prefix rather than gcloud's own name,
which gcloud itself reads and would hand a Lumesof token to (`connections setup --run` runs
gcloud).

Every command builds its caller token from one source chosen by the account's kind -- the session
exchange for a user, the exchange or the key for a workload, the file when one is given -- and
carries it as `Authorization: Basic` with the username `_token` and the token as the password
([HTTP token transport design](../../iam/HTTP_TOKEN_TRANSPORT_DESIGN.md) §2), as the user token is
carried: Connection Gateway (`connections/client.py`), sim-api and oidc-api for the `iam` commands
(`iam/client.py`, [IAM](#iam)), and the Capability Token Service (`HttpxCtsApiClient`,
`capability_token_service/api/client.py`). The Cluster Manager client
(`core/cluster_manager_client.py`) still sends `Authorization: Bearer <token>`. A service's refusal names
the source's own instruction (a workload source also retries once after a `401` `authentication_required`, which the gateways answer for an expired service token): sign in again for a user, check the federation grant and sign in again
with `--cred-file` for an external account, create a new key for a key account, put a fresh token in
the file for `--access-token-file`, obtain a fresh external token for `--external-token` once its
token has expired. `auth list` gains `KIND`
(`user` or `workload`; JSON `kind`); a workload row shows its readable principal under `EMAIL`,
its `service:<identity UUID>` under `ACCOUNT ID`, and `-` under `STATUS`, `EXPIRES (UTC)` and `AUTH URL`
(JSON `expired` false, `expires_at_unix` null, `auth_url` null). `auth print-session` refuses a workload account (exit
`15`): it has no session.

**`--external-token -|<file>` with `--workload-identity`** (global; [`auth/external_account.py`](auth/external_account.py) `ExternalTokenSource`), or
`$LUMECTL_EXTERNAL_TOKEN_FILE` and `$LUMECTL_WORKLOAD_IDENTITY`, runs one invocation as the
workload with an external OIDC token the caller already holds, from gcloud, aws, az, a CI helper
or anything else. Like `--access-token-file` it is not a sign-in: it overrides the active account,
and nothing is stored, no account row and no local-state change. Each flag wins over its variable;
`--external-token` beside `--access-token-file` exits `10`. The invocation exchanges once, as
above, with `resource` `service:<identity UUID>`, at `https://identity.api.<d>/token` (or
`--identity-api-url`'s `/token`) with the
audience `identity.<d>` of the [dev domain](#environments), and holds the Lumesof token in memory.
The external token is read from stdin (`-`) or a file, never from the command line: no target
identity, empty stdin, and a token file that cannot be read or is empty each exit `10`. A refused
exchange exits `15`, saying that the external identity has no federation grant to that workload
identity or the identity is not active, and to check the grant and the UUID. There is no refresh:
a command that outlives the Lumesof token fails with `the federated token expired; obtain a fresh
external token and run again` (exit `15`). This is the primary, provider-neutral
path; `auth login --cred-file` with an `external_account` configuration stays for unattended
renewal. The OIDC side, the selector and its refusals, is
[OIDC services design §4](../../iam/oidc/OIDC_SERVICES_DESIGN.md#4-inbound-federation).

**The target workload identity.** `--workload-identity` has one meaning everywhere, the target
workload identity, and only the forms differ:
- global, for the federated exchange (`--external-token`, or `auth login --cred-file` and an
  `external_account` configuration's `workload_identity`): the identity UUID, bare or as
  `service:<uuid>`; lumectl sends `service:<uuid>`, the only form `/token` accepts;
- `iam federation-grants create --workload-identity` ([IAM](#iam)): a name or a `service:`
  principal, as the Grant API takes
  ([OIDC services design §7](../../iam/oidc/OIDC_SERVICES_DESIGN.md#7-oidc-grants)).

`$LUMECTL_WORKLOAD_IDENTITY` feeds only the federated exchange, never a subcommand argument:
- at `auth login --cred-file` it fills a missing `workload_identity` as the flag does, and the
  result is stored with the account;
- on a later command with a cred-file account active, a global `--workload-identity` or the
  variable that matches the account's stored identity changes nothing, and one that differs is
  refused (exit `11`); `--external-token` is per-invocation, so it has no stored identity to
  conflict with;
- `--workload-identity` with no `--external-token` and no active cred-file account, outside
  `auth login --cred-file`, is a usage error (exit `10`).
- `auth login --cred-file` also takes `--workload-identity` after `login`, the same value as the
  global flag; beside `--email` it is refused (exit `10`). A workload identity key file names its
  own identity: a target identity that matches it is accepted, one that differs is refused (exit
  `11`), at sign-in and, against the active key account, on every later command. A configuration's `workload_identity` that is not
  an identity UUID is a configuration error (exit `11`), as a missing or conflicting one is.
- `--external-token` read from stdin is read once per invocation and exchanged once, however many
  requests the command makes; a token that looks like a JWT given as the flag's value is refused
  (exit `10`), naming `--external-token -`. A command that would then prompt on stdin (a `[y/N]`
  confirmation, `connections setup`'s paste) is refused before the prompt (exit `10`), naming `--yes`
  or a token file; `connections setup` is refused before it creates anything, naming `--run --yes`.

### Connections
Status: `list`, `describe`, `create`, `setup-script`, `validate`, `delete` and `setup` Implemented.
Built by #8252 (user token), #8271 (gateway client), #8334 (commands) and #8338 (guided setup).

Supported connections command surface:

```bash
lumectl connections list [--purpose {platform,workload}]
lumectl connections describe <name>
lumectl connections create <name> --gcp-project <id> --purpose {platform,workload} [--region <region> ...]
lumectl connections setup-script <name> [-o <path>]
lumectl connections validate <name> [--setup-code '<line>']
lumectl connections delete <name> [--yes]
lumectl connections setup <name> --gcp-project <id> --purpose {platform,workload} [--region <region> ...]
    [-o <path>] [--run [--yes]]
```

- `list`: the organization's Cloud Connections at a glance: name, status, purpose, GCP project and
  when each was last validated.
- `describe`: one connection in full: id, project, service account, status, and its latest validation
  with each check's result. Allowed regions are not shown: the gateway does not store them
  ([§2](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#2-the-record),
  [§14](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#14-open-questions) item 2).
- `create`: register a new connection for a GCP project; it is not usable until set up and validated.
- `setup-script`: download the setup script Lumesof generated for the connection, to run in the GCP
  project.
- `validate`: ask Lumesof to check the connection's grant and move it to `ACTIVE` (or
  `VALIDATION_FAILED`), optionally passing the `LUMESOF-SETUP-...` line the script printed.
- `delete`: remove a connection the organization no longer needs.
- `setup`: the guided path from nothing to an `ACTIVE` connection; with `--run`, lumectl runs the setup
  script for the user.

**Purpose** (built, 2026-11-25). A connection is `PLATFORM`, used by Lumesof's own
services, or `WORKLOAD`, used by the organization's users and workloads
([identity design §9.4](../../iam/IDENTITY_FEDERATION_DESIGN.md#94-connection-purposes); Connection
Gateway design [§2](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#2-the-record)). The commands
take `--purpose platform|workload`: `create` and `setup` require it, with no default, and it sets the
connection's purpose, fixed for its life (missing, an argparse usage error, `2`, before any request); on `list` it is
optional and selects connections of that purpose (lumectl filters the gateway's list); `list` and
`describe` show each connection's purpose, and a read answered without one (a gateway that predates
purpose) reads as `platform`; `create` and `setup` need a gateway from #8846 on, since an older one
answers `422` to the unknown field. `setup` resumes an existing connection only when its purpose is the one passed; another
is `10`, naming both. A gateway whose Cloud Connection service cannot store the purpose answers `503`
on `create` with its own message (`12`), and lumectl does not retry. A project may hold any number of `workload` connections and one `platform`
connection. Connections stay their own command group, apart from `iam`: IAM is trust into Lumesof,
a connection trust out of it; per-connection access, when built, lives under `iam`
(`lumectl iam connection-grants`). The web app's **Connections** page mirrors this with a Purpose
column and filter and a create flow per template.

A Cloud Connection lives in Connection Gateway, which owns its record and lifecycle
([Connection Gateway design §1](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#1-role-and-trust-boundary)).
Connections are addressed by display name, which is unique per organization among live connections
([§2](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#2-the-record)); lumectl resolves the name to the
connection's id through `list`, so a deleted or unknown name exits `15` naming it.

- **Signed in first.** Every `connections` subcommand reads the session `auth login` stored before any
  prompt, request, file write or script run, through `session_store.readSession`
  ([`auth/session_store.py`](auth/session_store.py)): the current [dev domain](#environments)'s
  active `tab_accounts` row in the [local state](#local-state). No stored session, an expired one, or one the
  Auth API Server refuses at the token exchange (`401`) exits `15` with the sign-in instruction.
  lumectl applies `requireUsableSession`'s expiry rule to the session it read (expired when
  `expires_at_unix` is at or before now) and uses its wording (today's
  [`auth/session_store.py`](auth/session_store.py) lines 181–207), with the command completed so that
  it signs in to the same environment again:
  - no session: "Not signed in to `<dev domain>`: no session is stored at `<database path>`. Run
    `lumectl auth login --email <you>` first.";
  - an expired session: "The stored session for `<display email>` has expired. Run
    `lumectl auth login --auth-url <auth_url> --email <display email>` again.";
  - a session the exchange refuses: the same command, saying the Auth API Server refused the session.

  Every sign-in instruction for a stored session carries `--auth-url <the session's auth_url>` and
  `--email <its display_email>`, shell-quoted (`shlex.join`; a display email that is not printable is
  shown as `<you>`), so a staging user is never sent to another environment's Auth API Server. A
  database that cannot be read exits `11` (`12` when it stays locked), as `readSession` raises it. `lumectl connections --help`
  and each subcommand's `--help` work signed out.
- **Which servers.** The session records the Auth API origin it was obtained from (`auth_url`,
  `StoredSession.authUrl`). lumectl uses that origin for the token exchange and derives the Connection
  Gateway origin as the same scheme and domain with the leading `auth.api.` host label replaced by
  `conngw.api.` (`https://auth.api.lumesof-staging.dev` -> `https://conngw.api.lumesof-staging.dev`).
  This is SVCDEP's own host rule, `<route namespace>.<environment externalDomain>`
  (`svcdep/graph/routes.py`): `auth-api` holds route namespace `auth` and `conngw-api` holds `conngw`
  ([`services.yaml`](../../services/service_deployments/cloudconnections/services.yaml) lines 6–9,
  `route_ns_authority/conngw`). No `connections` command takes an auth or gateway flag. When the auth host
  does not start with `auth.api.` (a loopback test server, say), there is no gateway origin to derive: the
  command refuses with a configuration error (`11`) naming the host, before any request. That is the only
  way the derivation fails. [Environments](#environments) lists every host. Today `conngw-api` is declared for `staging` only, as is `auth-api`; neither
  declares `production`. Gateway calls go through the same proxy settings (`HTTPS_PROXY`, `NO_PROXY`) as
  the token exchange.
- **User token.** lumectl exchanges the session for a user token with `POST <auth_url>/auth/user-token`,
  `Cookie: <cookie_name>=<session_cookie>`, no body and no `Origin` header, with lumectl's `User-Agent`
  (Cloudflare refuses urllib's; as `/cli/exchange`, #8231); the Auth API Server accepts an
  absent `Origin` from a CLI client and refuses a request body
  ([User Token design, Auth API Server CLI HTTP Contract](../../iam/user_manager/USER_TOKEN_DESIGN.md#auth-api-server-cli-http-contract);
  `iam/auth_api_server/app.py`, `/auth/user-token`). The token is held in memory, replaced 60 s before
  its `expires_at_unix`, sent as `Authorization: Basic` with the username `_token` and the token as
  the password on every gateway route
  ([HTTP token transport design](../../iam/HTTP_TOKEN_TRANSPORT_DESIGN.md) §2), and never written to
  disk. An exchange answered `503` or `500`, or not answered, exits `12`. A stored session
  whose `auth_url` is not the bare origin `lumectl auth login` stores, or whose cookie name or value is
  not a valid cookie, exits `11` before any request, with the sign-in instruction, whose `--auth-url` and `--email` are placeholders; a request urllib
  cannot send for another reason (a redirect's malformed `Location`, a malformed proxy setting) exits
  `12` ([`auth/user_token_source.py`](auth/user_token_source.py) `_checkStoredSession`).
  - **The route is optional.** The Auth API Server serves `/auth/user-token` only when
    `USER_TOKEN_ROUTE_ENABLED` is set (`userTokenRouteEnabled`, default `False`,
    `iam/auth_api_server/config.py` lines 34 and 70–73; registered under `if config.userTokenRouteEnabled:`,
    `iam/auth_api_server/app.py` line 460). An exchange answered `404` therefore exits `12`: "this Lumesof
    environment does not offer CLI tokens", never "connection not found"; the error table's `404` row
    applies to gateway routes only. Staging sets it
    ([`auth/services.yaml`](../../services/service_deployments/auth/services.yaml) line 127), under the
    comment "Staging only, so the smoke can mint a real user token for strict LORe."
  - **`customer_id`** is sent only on the routes that take it: as a query parameter on `list`
    (`GET /api/v1/cloud-connections`) and `describe` (`GET /{id}`), and in the body on `create`,
    `validate` and `delete` (`CreateCloudConnectionBody`, `ValidateCloudConnectionBody`,
    `DeleteCloudConnectionBody`, `gateway_app.py`). `GET /{id}/setup-script` takes none
    (`async_getSetupScript`). It is the organization the token names, never a flag. The exchange's
    answer carries no organization (`token`, `token_type`, `issued_at_unix`, `expires_at_unix`, `key_id`,
    `cache_ttl_seconds`: `_buildUserTokenSuccessResponse`, `iam/auth_api_server/app.py`), so lumectl
    decodes the token's payload and reads its `organization_id` claim (`REQUIRED_CLAIM_NAMES`,
    `iam/user_tokens/contract.py`) without verifying it, and uses it for this field only. The gateway,
    not lumectl, verifies the token; a connection's owner is the caller's user-token organization
    (Connection Gateway design [§1](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#1-role-and-trust-boundary)).
  - **An expired token at the gateway.** A gateway `401` whose `reason` is `user_token_expired` (a clock
    behind the server's, say) makes lumectl exchange the session once more and retry the request once;
    that reason means "refresh at auth-api and retry", every other reason "send the user to sign in"
    (`CallerAuthenticationReason`, `iam/user_tokens/contract.py` lines 116–123). A workload source
    ([Auth](#auth)) also retries once after a `401` `authentication_required`, which the gateways
    answer for an expired service token; a user's or an access token file's does not. Any other `401`
    reason, or a second refusal, exits `15` with the source's instruction.
- **Nothing stored locally** beyond the session `auth login` already wrote
  ([local state](#local-state)): no connection cache, no token file. Every command is a request to
  Connection Gateway.
- **`list`** is `GET /api/v1/cloud-connections?customer_id=<org>&include_disabled=true`, so `DISABLED`
  connections are listed with the rest; deleted ones are not. **`describe`** is `GET /{id}`: the live
  connection with its latest validation
  ([§6](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#6-rpc-surface), `GetCloudConnection`). Both are
  read-only. A connection's status is one of `PENDING_CUSTOMER_SETUP`, `VALIDATING`, `ACTIVE`,
  `VALIDATION_FAILED`, `DISABLED` ([§4](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#4-lifecycle)).
- **`create`** sends `POST /api/v1/cloud-connections` with
  `{customer_id, display_name: <name>, gcp_config: {project_id, allowed_regions}}`
  (`CreateCloudConnectionBody`, `GcpConnectionConfigBody` in
  [`gateway_app.py`](../connection_gateway/gateway/gateway_app.py)). lumectl sends no
  `service_account_id`, so Lumesof generates the account's name
  ([§3](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#3-service-account-naming)). The connection
  starts `PENDING_CUSTOMER_SETUP` (§4). A display name or project the organization already uses is
  refused (`ALREADY_EXISTS`, the gateway's `409`) and lumectl exits `15` with the gateway's message (§6,
  §7). `--region` is passed as `allowed_regions`, which the gateway accepts and does not yet persist
  ([§14](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#14-open-questions) item 2).
- **`setup-script`** fetches `GET /{id}/setup-script`, which answers the script SCP rendered for that
  connection as `text/x-shellscript`, with its version in `X-Lumesof-Script-Version` and the account in
  `X-Lumesof-Service-Account` (`gateway_app.py`, `async_getSetupScript`;
  [§7](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#7-gateway-routes)). lumectl writes it to `-o
  <path>`, by default `./lumesof-setup-<connection-id>.sh`, prints the version from the header, and never
  runs it. The default name is built only from the id in canonical UUID form, never from the display
  name: the gateway's ids are UUIDs (`_parseConnectionId`,
  [`cloud_connection_service.py`](../connection_gateway/cloud_connection_service.py)), and an id that is
  not already a canonical UUID (lower-case, hyphenated) exits `12`; lumectl never rewrites an id. The
  refusal names the gateway and comes before anything is written; `-o` still works. The working
  directory is read only when the target is relative (the default name, or a relative `-o`); if it has
  been removed, the command exits `11` saying to pass `-o` with an absolute path. Writing replaces that
  file atomically: a temporary file in the same directory, renamed over it. The file is `0600`; a write
  failure exits `11` and leaves no temporary file behind.
- **`validate`** sends `POST /{id}/validate` with `{customer_id, setup_outcome_code}`
  (`ValidateCloudConnectionBody`). On the server this is one request: Start moves the connection to
  `VALIDATING` and opens a validation record, SCP runs its checks against the customer's project, and
  Record closes it, moving the connection to `ACTIVE` or `VALIDATION_FAILED` (§4, §7). `describe` changes
  nothing and shows the last recorded result. `validate` and `setup-script` wait up to 150 s for an answer,
  because the gateway waits up to 120 s for Scope Credential Provider inside both. A `validate` that fails
  while lumectl reads the answer, or is answered with a `5xx` or a body lumectl cannot use, says the
  validation may still have been recorded; one that fails to connect or send says nothing of it, since the
  gateway never had the request. A `--setup-code` line that does not match the §8 grammar,
  or names a class outside it, is refused locally with exit `10` after the signed-in gate and before any
  request to Connection Gateway; the gateway would answer it `422` with nothing recorded (§7).
  `--setup-code` is stripped of surrounding whitespace and checked with the gateway's own parser
  ([`gateway/setup_code.py`](../connection_gateway/gateway/setup_code.py); lumectl depends on that
  stdlib-only grammar, not on the gateway's routes). Outcomes:
  - With no code, or a `COMPLETE` one, on a connection whose project number is known, the answer is the
    recorded validation: exit `0` when the connection is `ACTIVE`; exit `15` when it is
    `VALIDATION_FAILED`, printing each check's result.
  - With no code, or a `COMPLETE` code without `pn.`, on a connection that has no project number recorded
    (none was ever recorded, or a project change before the lock cleared it), Start refuses with
    `FAILED_PRECONDITION` and writes no validation row; the gateway answers `409` "project number unknown:
    run the setup script and validate with its code"
    ([§4](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#4-lifecycle), Start row;
    [SCP design §6.4](../scope_credential_provider/SCOPE_CREDENTIAL_PROVIDER_DESIGN.md#64-validation-and-errors);
    `PROJECT_NUMBER_UNKNOWN_MESSAGE`, `cloud_connection_service.py`). On the wire it is a plain `409` whose
    body is `{detail}`, the message string (`cc_client.py`, `_GRPC_STATUS_TO_HTTP`), so lumectl handles it
    like every other `409`: it prints the gateway's `detail` and exits `15`, adding nothing of its own. A
    code-less `validate` therefore works only once a `COMPLETE` code carrying `pn.` has been recorded.
  - **Sent back to the script.** `validate` answers `409` through `_sendBackResponse`
    (`gateway_app.py`), with `{detail, setup_code_class, service_account_email, setup_script}`, in these
    cases:
    - a stale code: its account id is no longer the connection's, refused at Start with nothing
      recorded, or at the regenerate after the validation is recorded `FAILED` (`_staleCodeDetail`:
      "the setup code names `<old id>`; the connection's service account is now `<current id>`; fetch
      the script again");
    - a regenerated name: a retryable class that regenerates the name, on an unlocked `GENERATED` name,
      after the validation is recorded `FAILED` ("the service account name was regenerated; fetch the
      script again");
    - a rerun: a retryable class that keeps the name ("re-run the script");
    - a collision on a customer-chosen name: `SA_NAME_COLLISION` on a `CUSTOMER` name ("re-run the
      script or choose another id").

    The body looks the same in every case, and `setup_code_class` is the class the code named, even
    for a stale `COMPLETE` code. lumectl therefore prints the gateway's `detail` verbatim as the
    instruction, and `service_account_email` when present, and exits `15`; it never chooses advice of
    its own from `setup_code_class`.
  - With a class that is not retryable, or a retryable regenerate class on a locked name (the lock
    wins), the gateway records the validation `FAILED` without calling SCP (one `setup_script` check,
    `error_code` `SETUP_<CLASS>`) and answers `422` with `setup_code_class` and a `detail` naming the
    change the customer must make (§7, "Validate with a setup code"). The connection is
    `VALIDATION_FAILED`; lumectl prints the class's meaning from the table below and the gateway's
    `detail` as the instruction, and exits `15`.
  - A failure of SCP's call after Start is still recorded as a failed validation; the route re-raises
    SCP's own status or answers `503` (`gateway_app.py`, `_async_runChecksAndRecord`). lumectl cannot
    tell that apart from any other answer of the same status, so it follows the error table below.
  - **Waiting for IAM.** A `COMPLETE` code means the script just made (or verified) the connection's
    `roles/iam.serviceAccountTokenCreator` grant, which Google IAM can take minutes to apply. So when
    `validate --setup-code` or `setup` (after `--run` or a pasted line) validates with a `COMPLETE` code and
    the answer is a recorded `VALIDATION_FAILED` whose `last_error_code` is `GCP_FEDERATION_FAILED`,
    lumectl sends the same request again every 15 s until another answer, or until the next wait would end
    more than 300 s after the first answer (`validateWithPropagationRetry`, `connections/commands.py`). On a
    terminal it shows `Waiting for IAM to apply the connection's new grant... ` with a spinner, ending
    `done.` or `failed.`; off one it prints nothing extra. The last answer is shown as above; when the budget
    ran out, the failure adds "Still failing after <n>s of retries" with the `gcloud iam service-accounts
    get-iam-policy` command that shows the grant. No other answer, and no code-less `validate`, is retried. A failed
    request on a retry (a timeout, a `5xx`) ends the wait with its own error; running `validate` again resumes.
- **The setup-code classes.** The script ends every run with
  `LUMESOF-SETUP-<version>-<CLASS>-<account-id>[~<detail>]`
  ([§8](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#8-the-setup-code)). The script is safe to
  re-run: every step checks before it changes
  ([`gcp_setup.sh.tmpl`](../scope_credential_provider/setup/gcp_setup.sh.tmpl) header). The "Retryable"
  column is §8's. The table only explains what a class means; what to do is always the gateway's
  `detail`, which lumectl prints beside it (above), so lumectl adds no advice that could contradict it.

  | Class | Retryable | What it means |
  | --- | --- | --- |
  | `COMPLETE` | — | every step succeeded; Lumesof's checks decide the validation |
  | `SA_NAME_COLLISION` | yes | an account with the connection's name already exists in the project and was not made by Lumesof |
  | `TRANSIENT` | yes | `gcloud` hit a rate limit, a server error or a network failure |
  | `NOT_AUTHENTICATED` | no | `gcloud` has no active account, or `gcloud` is not installed (`gcp_setup.sh.tmpl` lines 620–621, `gcloud.missing`) |
  | `PROJECT_NOT_FOUND` | no | the project does not resolve |
  | `PERMISSION_DENIED` | no | your account lacks IAM or Service Usage admin on the project |
  | `API_ENABLE_FAILED` | no | a required API could not be enabled |
  | `ORG_POLICY_DENIED` | no | an organization policy forbids service-account creation or custom roles |
  | `ROLE_CREATE_FAILED` | no | no longer produced; a code from the retired `v2` script |
  | `BINDING_FAILED` | no | a role binding could not be made |
  | `WIF_SETUP_FAILED` | no | the workload identity pool, its provider or this connection's grant could not be made |
- **`setup`** (guided) creates the connection, or resumes an existing connection of the same name. On
  an existing one, before any script work, it checks in this order:
  1. a `--gcp-project` different from the connection's: exit `10`, naming both, whatever the
     connection's status; updating a connection is out of scope;
  2. a `--purpose` different from the connection's: exit `10`, naming both, whatever the connection's
     status; a purpose is fixed for the connection's life;
  3. `ACTIVE`: lumectl reports it and exits `0`, changing nothing;
  4. `DISABLED`: exit `15`, saying the connection is disabled, that enabling it is not a lumectl command,
     and naming the gateway's `POST /api/v1/cloud-connections/{id}/enable` (`async_enableCloudConnection`,
     `gateway_app.py`); Start refuses a `DISABLED` connection
     ([§4](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#4-lifecycle), Start row), so running its
     script could not lead to a validation;
  5. otherwise (`PENDING_CUSTOMER_SETUP`, `VALIDATING`, `VALIDATION_FAILED`) it resumes.

  It saves the connection's script to `-o <path>`, by default `./lumesof-setup-<connection-id>.sh`,
  replacing that file atomically as `setup-script` does, and prints numbered instructions: the
  prerequisite (`gcloud auth login` as a principal with IAM and Service Usage admin on the project), the
  exact command to run the script, with the path shell-quoted, and "paste the last line it prints". It
  then reads the `LUMESOF-SETUP-...` line, validates as `validate` does, explains the outcome in plain
  language from the class table with the gateway's `detail` as the instruction, and ends with the next
  step. `lumectl connections --help` carries the same steps as a short how-to.
- **`setup --run`** runs the script for the user. Before running, lumectl shows what the script will
  change and asks for confirmation unless `--yes` is given. The summary lists the project, the service
  account, the roles to grant and the APIs to enable, and the issuer the provider trusts, read from the
  script's filled variable block (`PROJECT_ID`, `SERVICE_ACCOUNT_ID`, `REQUIRED_ROLES`,
  `REQUIRED_SERVICES`, `OIDC_ISSUER`); the impersonation grant: this connection's Lumesof identity,
  `CONNECTION_SUBJECT`, through the pool, is granted `roles/iam.serviceAccountTokenCreator` on the
  account (step 8; `gcp_setup.sh.tmpl` lines 17–18, 37, 46 and 570–575); whether the name is locked
  (`LOCKED`, line 39: when `true` the run repairs grants only, lines 23–24); whether the account is
  customer-supplied (`SERVICE_ACCOUNT_SOURCE`, line 35: `CUSTOMER` means the customer owns the account,
  lines 24–26); the shared pool `lumesof-connections` and provider `lumesof-oidc`, fixed names in the
  script (`POOL_ID`, `PROVIDER_ID`), with the warning that restoring or enabling either one, if it was
  deleted or disabled, re-trusts every other Lumesof connection in that project whose grant survives
  (`gcp_setup.sh.tmpl` lines 13–16); the active `gcloud` account, from
  `gcloud auth list --filter=status:ACTIVE`; and the script's path. `bash` then runs the exact rendered
  script under the user's own `gcloud` login and environment, its output streamed; no cloud credential
  passes through lumectl. lumectl captures the final `LUMESOF-SETUP-...` line itself and validates with
  it. A missing `bash` or `gcloud` exits `12` naming what to install. The account check is lumectl's
  only own `gcloud` call, and it is read-only.
- **`setup` details** (as built, where the bullets above are silent):
  - `--yes` without `--run` exits `10` before the signed-in gate: it is a usage error.
  - The order is the gate; the existing connection's checks; with `--run`, `bash` and `gcloud` and the
    account; then the create. A `--run` refused for a missing tool or account creates nothing.
  - `bash` and `gcloud` are looked up on the environment's `PATH` (`/bin:/usr/bin` when unset), and the
    script and `gcloud auth list` run with the resolved absolute path and the user's environment.
  - Both children get `PATH` set to the one lumectl searched, never an empty or missing one.
  - `gcloud auth list` waits 30 s: no answer exits `13`, a non-zero exit `12` with its first stderr
    line (200 characters at most), and no active account `15` ("run `gcloud auth login` first").
  - `--region` on a resumed connection is ignored, with a one-line note on stderr.
  - The instructions, the summary, the prompts and the script's output go to stderr; the outcome to
    stdout.
  - A malformed pasted line (an empty one too) prints why and asks again; the third exits `10`, and EOF
    exits `15`; both name the connection, the saved script and the `validate --setup-code` command.
  - `--run` reads the field block between `# --- lumesof:fields:begin ---` and
    `# --- lumesof:fields:end ---` (`gcp_setup.sh.tmpl` lines 32–42), each name exactly once, and
    `SCRIPT_VERSION` above it; any other shape, or a `PROJECT_ID`, `SERVICE_ACCOUNT_ID`,
    `CONNECTION_ID`, `SERVICE_ACCOUNT_SOURCE` or `LOCKED` that is not the connection's, exits `12` and
    the script is not run.
  - Each line of the block must be exactly the renderer's single-quoted form, `NAME='…'` or
    `NAME=('…' '…')`; double quotes, `$`, backticks, braces, bare words or backslashes exit `12`.
  - Right before `bash` starts, the saved file is opened once, read and compared with the script that
    was summarized; a difference exits `12` and nothing runs. `bash` runs that open file
    (`/dev/fd/N`), never the path again; the printed path is the saved file's.
  - The script's exit code decides nothing: its EXIT trap prints the setup line on every exit
    (`gcp_setup.sh.tmpl` lines 579–616), so lumectl validates with the last `LUMESOF-SETUP-` line it
    printed; none exits `12`, and so does one lumectl cannot parse.
  - The script runs in its own process group, and every way the run ends (its end, an interrupt, a
    stop) ends the whole group: SIGTERM to what is left, SIGKILL 5 s later. Any other way out once
    `bash` has started and before the group is known to be gone (an error writing its output to
    stderr, for one, even after `bash` itself has exited) kills the group at once; whether the group
    is gone is tracked on its own, not read off `bash`'s exit code.
  - The script runs in its own session, so lumectl forwards Ctrl-C (SIGINT) to it, and only that: a
    closed terminal (SIGHUP), Ctrl-\, Ctrl-Z or a SIGTERM to lumectl's group does not reach it. The
    script then stops at its next write (SIGPIPE) once lumectl is gone; what it has done by then are
    steps the user confirmed.
  - Interrupted while the script runs: lumectl sends the group SIGINT and reads its output for 10 s
    more (its trap prints a line), then stops the group, and exits `15`, naming the captured line's
    `validate` command when there is one; a second interrupt kills the group at once, with the same
    `15`. An interrupt anywhere else exits `15`, naming what exists.
  - The ending follows the outcome's kind, never the class table: a recorded failure says to fix what
    the failed checks name and run `setup` again; a send-back that `setup` again fetches the current
    script; a failure class that rerunning the script will not help until the change is made. Every
    ending but `ACTIVE` exits `15`.
- **Declining a confirmation** (`setup --run`, `delete`) exits `15` with "aborted": `delete` sends
  nothing, and `setup --run` runs nothing in the GCP project (the connection and its saved script
  remain).
- **`delete`** warns that anything built on the connection (LORe registries, clusters) stops working,
  because the gateway deletes a connection from any status and does not refuse one in use (§4), and asks
  for confirmation unless `--yes` is given. The warning and the `[y/N]` prompt go to stderr; only `y` or
  `yes` (any case) confirms, and EOF or an interrupt declines. It sends `DELETE /{id}` with `{customer_id}`
  (`DeleteCloudConnectionBody`): Connection Gateway retires the connection's Lumesof identity in SIM,
  then soft-deletes the connection (`DELETED`) (§4). Nothing in the customer's GCP project is undone
  (§14 item 5), so lumectl then prints "Cleanup in the GCP project (lumectl changes nothing there):"
  and lists what the setup script may have made there for the user to remove, by the connection's
  `gcp_config.service_account_source` (`GENERATED` when Lumesof drew the id, `CUSTOMER` when the
  customer chose it; `cloud_connection_types.proto` lines 54–56):
  - `GENERATED`: if the user ran the setup script, it created the connection's service account, with
    description `lumesof-connection:<id>`, which the user should check before deleting anything; then
    the account's project role grants, and the account itself, whose deletion takes the impersonation
    grant on it with it;
  - `CUSTOMER`: the account is the customer's own and is not listed for removal; the project role
    grants the script added for Lumesof are listed, keeping any the customer granted. Each Lumesof
    connection that uses the account has its own `roles/iam.serviceAccountTokenCreator` grant on it, and
    lumectl cannot tell which is this connection's: remove those grants only if no other Lumesof
    connection uses the account. If no account of that name existed, the script created it, with
    description `lumesof-connection:<id>` (`gcp_setup.sh.tmpl` lines 383–405); keeping or removing it is
    the customer's call.

  Either way it also names the workload identity pool `lumesof-connections` with its provider
  `lumesof-oidc`, which other Lumesof connections in that project may still use. lumectl changes nothing
  in the customer's project.
- **Output.** `list` prints a table with the columns `NAME`, `STATUS`, `PURPOSE`, `PROJECT`,
  `LAST VALIDATED` and `ID`, sorted by name; `LAST VALIDATED` is the latest validation's time, or `never`. lumectl replaces
  control and format characters in gateway text it prints (Unicode categories `Cc`, `Cf`, `Cs`, `Zl`,
  `Zp`, each with a space) and shows the connection id beside every name. It never truncates the text it
  prints from connections, checks and validation outcomes; the `detail` of an error the client raises
  from the error table is bounded to 200 characters (`sanitizeDetail`, `auth/user_token_source.py`,
  through `ServiceClient.readErrorDetail`, `services/client.py`). `--output json` keeps the raw values.
  Its `data`, with snake_case keys:
  - `list`: `{connections: [{id, display_name, status, project_id, last_validated_at}]}`;
  - `describe`: `{id, display_name, status, project_id, project_number, service_account_email,
    service_account_source, service_account_locked, last_validation}`, where `last_validation` is `null`
    or `{status, last_validated_at, last_error_code, last_error_message, checks: [{name, status,
    message}]}`;
  - `create`: `{id, display_name, status, project_id}`;
  - `setup-script`: `{id, path, version, service_account_email}`, never the script;
  - `validate` (exit `0`): `{id, display_name, status, checks}`;
  - `delete`: `{id, display_name, deleted: true, cleanup: [<line>, ...]}`;
  - `setup` (exit `0`): `{id, display_name, status, project_id, script_path, created, validated}`, where
    `script_path` is `null` and `validated` `false` for a connection that was already `ACTIVE`.
- **Errors.** Every gateway route requires the user token and answers a missing or refused one `401`
  `{reason, detail}`; the gateway maps `NOT_FOUND` to `404`, `PERMISSION_DENIED` to `403`,
  `FAILED_PRECONDITION` and `ALREADY_EXISTS` to `409`, and `INVALID_ARGUMENT` to `422` (§7). SCP's
  refusals reach lumectl the same way and follow the same rows. lumectl maps them:

  | Answer | Exit |
  | --- | --- |
  | `401` from the exchange; gateway `401` with any reason but `user_token_expired`, or after its one retry | `15`, with the sign-in instruction |
  | `404` from the exchange | `12`, "this Lumesof environment does not offer CLI tokens" |
  | gateway `403`, `404` | `15`, naming the connection |
  | `409` | `15`, with the gateway's message (`validate`'s send-back `409`s print `detail` and `service_account_email`, above) |
  | `422` | `10`, with the gateway's message (`validate`'s failure-class `422` is `15`, above) |
  | `5xx`, transport failure | `12` |
  | any other status | `12`, with the status and the server's message |

  Exit `14` (RPC error) is not used by these commands.

  No message, detail, log or output carries the session cookie or the user token.

### IAM
Status: built (#8653; [`iam/commands.py`](iam/commands.py),
[`iam/client.py`](iam/client.py), [`iam/parsers.py`](iam/parsers.py)); `--external-token`, the
identity selector and the identity UUID output built in #8719. Client-only commands over existing APIs, under the active account,
user or workload, `--access-token-file` or `--external-token` ([Auth](#auth)):

```bash
lumectl iam workload-identities create <name>
lumectl iam workload-identities list [--include-deleted]
lumectl iam workload-identities describe <name>
lumectl iam workload-identities delete <name> [--yes]
lumectl iam workload-identities keys create <workload-identity> --key-file <path> [--lifetime-days <n>] [--force]
lumectl iam workload-identities keys list <workload-identity>
lumectl iam workload-identities keys delete <workload-identity> <key-id> [--yes]
lumectl iam federation-grants create --workload-identity <name|service:principal> --issuer <url> --subject <sub> [--description <text>]
lumectl iam federation-grants list
lumectl iam federation-grants describe <grant-id>
lumectl iam federation-grants delete <grant-id> [--yes]
```

- `workload-identities` calls `sim-api`'s `/v1/workload-identities` routes at `sim.api.<d>`
  ([SIM design §5](../../iam/service_identity_manager/SERVICE_IDENTITY_MANAGER_DESIGN.md#5-https-frontend)).
- `keys create` generates an Ed25519 key pair locally, registers the public half for the identity,
  and writes the key file of
  [identity design §7.1](../../iam/IDENTITY_FEDERATION_DESIGN.md#71-workload-identity-keys) to
  `--key-file`, mode `0600`; the private key never leaves the machine. `--lifetime-days` is the
  key's lifetime, default and maximum 180; above 180 is refused locally (exit `10`). Registration
  needs a user token with the `services` audience: for a user account lumectl obtains one from the
  Auth API Server's `POST /auth/user-token` with the `services` audience parameter
  ([Auth API Server design](../../iam/auth_api_server/AUTH_API_SERVER_DESIGN.md#post-authuser-token)),
  from the stored session; a workload account can never hold `services`, so lumectl refuses it
  locally (exit `15`), before any request. At the limit of active keys the server's `409` is exit `15`, naming the limit
  and `keys delete`. **Deviation from gcloud**, whose `iam service-accounts keys create` generates
  the key on the server: here the server never sees the private key.
- `keys create` writes exactly the key file `auth login --cred-file` reads ([Auth](#auth), "Workload
  accounts"): `type`, `workload_identity`, `email`, `organization_id` (the `services` token's),
  `key_id`, `private_key` (PKCS #8 PEM), `certificate_chain` (the returned certificate),
  `expires_at`, and `issuer` and `audience` copied verbatim from the registration response. The CSR
  names the identity's principal, read from `describe` first. It refuses an existing `--key-file`
  unless `--force`, a `--key-file` that is a directory or whose directory does not exist (exit `10`),
  `--lifetime-days` below 1 too, and an access token file as it
  refuses a workload account (exit `15`), all before any request. The file is created `0600`
  (with `--force`, written beside it and renamed over it); a failed write removes the file it
  created, so no partial key file is left; a registration whose answer is not a
  usable key file, or a file that cannot be written, names the registered key id and `keys delete`.
- `keys list` shows each key's id, state (`ACTIVE`, `EXPIRED`, `REVOKED`, `DELETED`), creation, expiry
  and creator; `keys delete` revokes the key, refused by every verifier within five minutes.
- `delete` (identities, keys, grants) asks `[y/N]` on stderr unless `--yes`; anything but `y` or `yes`
  aborts (exit `15`). `list` and `describe` print a table or `Field: value` lines, and `--output
  json` the services' own JSON objects.
- Errors follow the connections commands' table: a `401` `user_token_expired` (or, for a workload
  source, `authentication_required` or no reason) refreshes the caller token and retries once, any
  other `401` exits `15` with the source's instruction; `403`, `404`, `409` exit `15` with the
  service's message (`WORKLOAD_KEY_LIMIT` among them); `400` and `422` `10`; anything else, an
  unusable body or no answer, `12`.
- Help for `workload-identities keys` points to federation first: a platform that can present an
  OIDC token should use a federation Grant, with `--external-token` or `auth login --cred-file` and
  an `external_account` file, instead of a key.
- `federation-grants create --workload-identity` names the target workload identity in its
  subcommand forms ([Auth](#auth), "The target workload identity"), which the Grant API resolves
  ([OIDC services design §7](../../iam/oidc/OIDC_SERVICES_DESIGN.md#7-oidc-grants)); today lumectl
  resolves a name to its principal at `sim-api`. `list` follows `next_page_token`.
- `federation-grants` calls `oidc-api`'s `/grants` routes at `identity.api.<d>`
  ([OIDC services design §7](../../iam/oidc/OIDC_SERVICES_DESIGN.md#7-oidc-grants)): one Grant maps
  one external `(issuer, subject)` to one workload identity, and one subject may hold Grants to
  several. gcloud has no counterpart; its nearest is
  `iam workload-identity-pools providers`, which federates a pool rather than one subject.
- The identity UUID, which the global `--workload-identity` and an `external_account`
  configuration take, is shown: `federation-grants create`, `describe` and `list` show the
  Grant's `workload_identity_uuid` and `grant_id`, and `workload-identities describe` and `list`
  the identity's UUID, in the table and in `--output json`. `federation-grants create` also prints the
  ready-to-use line `<your OIDC token command> | lumectl --external-token - --workload-identity
  <uuid> <command>`.

### Registries
Status: Implemented. Built by the LORe stack (plan #8353).

Supported registries command surface:

```bash
lumectl registries list
lumectl registries describe <registry>
lumectl registries create <registry> [--connection <name>] [--region <region>] [--no-wait]
lumectl registries delete <registry> [--yes] [--no-wait]
```

`--output json` works on every command; each command's `data` is under **Output** below.

- `list`: the organization's registries at a glance: name, status, region, bucket and id.
- `describe`: one registry in full.
- `create`: make a registry in the GCP project of one of the organization's `ACTIVE` Cloud Connections.
- `delete`: remove a registry, its bucket and every operator in it.

A registry is a LORe instance. LORe ([`LORE_API_DESIGN.md`](../../lumesof/lore/v1/LORE_API_DESIGN.md)) is an OCI
registry, and each of its instances stores its objects in its own GCS bucket, `lore-<registry>`, in the Cloud
Connection's GCP project. LORe makes and deletes that bucket itself, with the connection's
`gcp.gcs.bucket-admin` credential from Scope Credential Provider
([`storage/provisioning.py`](../../lumesof/lore/v1/storage/provisioning.py) lines 528–615;
`BUCKET_ADMIN`, `storage/scp_client_adapter.py` line 61). A registry is addressed by its name, LORe's `slug`.
Slugs are unique across all organizations, not per organization (the unique index `tab_lore_instances_slug_uk`,
[`20260827203958.sql`](../../crdb/schemas/lore/migrations/20260827203958.sql) line 4).

- **Signed in first.** Every `registries` subcommand runs the gate `### Connections` describes before any prompt or
  request: it reads the session, derives the server's origin and exchanges the session for a user token, with the
  same sign-in instructions and exit codes (no session, an expired one, or one the exchange refuses, for instance,
  exits `15`; a database that cannot be read exits `11`, `12` when it stays locked). `lumectl registries --help` and each subcommand's
  `--help` work signed out.
- **Names.** Every registry name lumectl is given, here and in `### Operators`, is checked locally after the gate
  and before any LORe or Connection Gateway request (the gate's own token exchange with the Auth API Server comes
  first); one that fails exits `10`. It must match the OCI distribution spec's path-component
  grammar, `[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*`, in full, and be at most 63 characters. The grammar keeps `/`
  and `:` out of every path lumectl builds. `registries create` alone adds two limits, both because of the bucket
  LORe makes for a new registry. The name must be at most 58 characters: LORe names the bucket `lore-<registry>`
  and cuts that name to 63 characters, GCS's bucket-name limit (`_bucketNameForLoreInstance`,
  [`storage/provisioning.py`](../../lumesof/lore/v1/storage/provisioning.py) lines 598–609), and the `lore-` prefix
  takes 5 of those 63, so 58 is the longest name whose bucket name is never cut. The name must also not contain
  `google` or `g00gle`: GCS refuses a bucket name that contains `google` or a close misspelling of it (the known
  gap below). Every other command, `describe`, `delete`, `operators … --registry` and the `<registry>/…` of
  `operators describe` and `pull`, applies only the path-component rule. LORe does not validate slugs itself, so
  another client can make a registry with a longer name or one containing `google`, and lumectl can still address
  it.
- **Full matches.** Every name, tag and digest rule in `### Registries` and `### Operators` is matched against the
  whole string (`re.fullmatch`), never with `re.match` and a `$` anchor, which also matches before a final newline:
  `model` followed by a newline fails every rule.
- **Which server.** lumectl derives the LORe origin from the stored `auth_url` as it derives the gateway's: the
  leading `auth.api.` host label becomes `lore.api.`, keeping scheme and port
  (`https://auth.api.lumesof-staging.dev` -> `https://lore.api.lumesof-staging.dev`). `lore-api` holds route
  namespace `lore` ([`services.yaml`](../../services/service_deployments/lore/services.yaml) lines 121–123), and its
  staging `LORE_PUBLIC_BASE_URL` is that host (line 36). No command takes a LORe origin flag. An auth host that does
  not start with `auth.api.` exits `11` naming the host, before any request. `lore-api` is declared for `staging` only
  (lines 32–34), as are `auth-api` and its `/auth/user-token` route, so these commands work only after
  `lumectl auth login --auth-url https://auth.api.lumesof-staging.dev --email <you>`.
- **Auth.** Every LORe request carries the user token the connections gate exchanges for, as `_token` Basic
  (`Authorization: Basic` with the username `_token` and the token as the password), as every lumectl service
  request does; LORe also still accepts `Bearer`. LORe verifies it strictly in staging (`LORE_USER_TOKEN_VALIDATOR_MODE: strict`, `services.yaml` line 53),
  requires it to be bound to a live session (`requireSessionBinding=True`,
  [`runtime/caller_auth.py`](../../lumesof/lore/v1/runtime/caller_auth.py) lines 188–231) and takes the caller's
  organization from it. lumectl sends no `customer_id`; every check is against the token's organization. A `401`
  carries `{reason, message}` (`http/request_context.py` line 308), so the single refresh and retry on
  `user_token_expired` applies as at the gateway.
- **Nothing stored locally**, as for connections: every command is a request to LORe (and, for `create`, to
  Connection Gateway).
- **`list`** is `GET /management/v1/instances`. LORe pages it (`page_size` at most 200, `_MAX_PAGE_SIZE`,
  `services/metadata_service.py` line 90; `next_page_token`), and lumectl follows `next_page_token` until it is empty,
  so the list is whole. Only the caller's organization's registries are listed, in every status.
  **`describe`** is `GET /management/v1/instances/{registry}`
  ([`runtime/app.py`](../../lumesof/lore/v1/runtime/app.py) lines 375–421; `http/management_api.py`
  `async_handleListInstances`, `_async_getInstance`). LORe answers both with the same record per registry: id,
  organization, name, connection id, storage backend, region, bucket, status, creator and creation and update times
  (`_loreInstanceJson`, `http/management_api.py` lines 947–965). `list` prints a table with the columns `NAME`,
  `STATUS`, `REGION`, `BUCKET` and `ID`, sorted by name; `describe` prints every field. LORe sends `status` and
  `storage_backend` as proto enum integers; lumectl prints names, the enum value's name without its prefix and
  lower-cased (`active`, `provisioning_failed`, `gcs`), from
  [`proto/lore_types.proto`](../../lumesof/lore/v1/proto/lore_types.proto) lines 27–41, in text and in
  `--output json`. A value lumectl does not know prints as the integer. The statuses are
  `provisioning_pending`, `active`, `deletion_pending`, `provisioning_failed` and `deletion_failed`.
- **`create`** sends `POST /management/v1/instances` with `{slug, cloud_connection_id, cloud_region}`. Before that,
  in this order:
  1. **The name**, by the rule under **Names** above.
  2. **The connection.** With `--connection <name>`, lumectl resolves it as `### Connections` does (`findByName`,
     [`connections/client.py`](connections/client.py) line 280); an unknown name exits `15`. Without it, lumectl
     lists the organization's connections and uses the one that is `ACTIVE`. With several `ACTIVE`, it exits `10`
     naming them and asking for `--connection`; with none, it exits `15` and points to `lumectl connections setup`.
  3. **The pre-check.** The connection must be `ACTIVE`; otherwise lumectl exits `15` before calling LORe, pointing
     to `lumectl connections validate <connection>`. LORe's own creation smoke makes the same check
     ([`runtime/instance_creation_smoke.py`](../../lumesof/lore/v1/runtime/instance_creation_smoke.py)
     lines 930–994); LORe itself does not. lumectl checks no region: Connection Gateway accepts `allowed_regions`
     and does not store them, so a connection carries none to check against
     ([§14](../connection_gateway/CONNECTION_GATEWAY_DESIGN.md#14-open-questions) item 2).
  4. **An existing registry.** lumectl runs `GET /management/v1/instances` and follows every page, as `list` does.
     When the organization already has a registry of that name, in any status, lumectl sends nothing. That
     registry is the one this `create` asks for only when its `cloud_connection_id` is the id of the connection
     steps 2 and 3 settled on and, when `--region` is given, its `cloud_region` equals `--region`; without
     `--region`, any region matches. If either differs, lumectl exits `15` with "registry <registry> already exists
     on connection <connection> in <region>", naming that registry's connection (by the name in the connection
     list lumectl has just read, with its id; by the id alone when the list does not have it) and its region. If
     both match, lumectl reports the registry as `describe` does, with `created`: `false`: `active` exits `0`;
     `provisioning_pending` is polled exactly as after the `POST` (below), under the same 10-minute bound, and
     `--no-wait` skips that polling as it does there; any other status exits `15`. So rerunning a `create` whose
     answer was lost reports the registry it made instead of refusing the name. LORe itself would answer a second
     create of the same name `500` (below). A name another organization holds is not in that list; LORe refuses it
     `403` (`async_assignLoreInstanceOwners`, [`authz/authorizer.py`](../../lumesof/lore/v1/authz/authorizer.py)
     lines 262–293), which exits `15`.

  `--region` is passed to LORe as `cloud_region`. Without it lumectl sends none and LORe uses its default,
  `LORE_DEFAULT_CLOUD_REGION` (`us-central1`, `services.yaml` line 14). LORe refuses a region it does not accept
  with `400` (the error rows below).

  The `POST` is effectively synchronous. LORe makes the bucket inside the request and answers `202` only once the
  registry is `active` (`async_provisionLoreInstanceForPrincipal`,
  [`storage/provisioning.py`](../../lumesof/lore/v1/storage/provisioning.py) lines 177–258): a User Manager work
  permit, then up to two attempts at an SCP credential and a bucket create, each failed one cleaned up (lines
  528–572). Cloud Run gives a LORe request at most 300 s (`timeoutSeconds`, `services.yaml` line 132), so lumectl
  gives the `POST` a request timeout of 330 s, above it, not the gateway client's 30 s (`GATEWAY_TIMEOUT_SECONDS`,
  [`connections/client.py`](connections/client.py) line 97). The `202` carries an `operation_id` that is random,
  stored nowhere and cannot be looked up, and names the registry's id and slug but not its status
  (`_operationJson`, `http/management_api.py` lines 813–827 and 931–945). lumectl ignores the id and reads the
  registry with `describe`:
  - `active`: done, exit `0`;
  - `provisioning_pending`: lumectl polls `describe` until the registry is `active` (exit `0`) or
    `provisioning_failed` (exit `12`), for at most 10 minutes; running out exits `13`, "still provisioning; check
    with `lumectl registries describe <registry>`". `--no-wait` skips this polling, and only this: it reports the
    registry as read and exits `0`;
  - `provisioning_failed`: exit `12`.

  A failure of the `POST` follows the shared service client's phase rule (`_TransportFailure.sent`,
  [`services/client.py`](services/client.py) lines 200–213; `### Connections`, `validate`). A failure to
  connect or send means LORe never had the request: exit `12`. Every failure after the `POST` was sent, a timeout,
  a transport failure or a `5xx` answer, exits `12` with "the registry may still be created; check with
  `lumectl registries describe <registry>`". Because lumectl's 330 s timeout is above Cloud Run's 300 s, a slow
  create ends in the `504` Cloud Run answers for a request that runs past its limit, not in lumectl's own timeout,
  and that `504` carries the note too. Rerunning `create` then finds the registry (step 4): `active` is reported,
  and `provisioning_pending` is polled as after the `POST`. A failed provisioning answers `503` and leaves a
  `provisioning_failed` registry that still holds the name (lines 235–258); `delete` frees it.
- **`delete`** warns that the registry's operators, and anything that pulls from them, stop working, and that its
  bucket is deleted with everything in it. It asks `[y/N]` unless `--yes` is given; the warning and the prompt go to
  stderr, only `y` or `yes` (any case) confirms, and EOF or an interrupt declines with `15` and "aborted", sending
  nothing. It sends `DELETE /management/v1/instances/{registry}`.
  - **By name, not by id.** LORe's `DELETE` takes the name and checks no id, so it marks whichever registry holds the
    name when it arrives; LORe offers no way to make it conditional on the id lumectl read. lumectl therefore
    confirms the name, not the id: the warning ends "The delete is by name: it deletes whichever registry is named
    <registry> when lumectl sends it", beside the id it read. If another registry took the name while the prompt
    was open, LORe marks that one. The `202`'s body names the id LORe marked; when that is not the id read before
    the prompt, one stderr line says so ("Registry <registry> is now <marked id>, not the <read id> you confirmed"),
    and the wait, the message and `data.id` all follow the marked id.
  - **The wait.** LORe answers `202` (its body's id is the marked registry's; no route looks a registry up by id,
    line 864) and marks the registry `deletion_pending`, from any status
    (`async_beginLoreInstanceDeletion`, `services/metadata_service.py` lines 525–546). A sweep every 300 s
    (`instanceCleanup`, `services.yaml` lines 92–95) empties and deletes the bucket and then the record, after which
    `describe` answers `404` (`async_finalizeLoreInstanceDeletion`, `storage/provisioning.py` lines 378–463). Each
    tick handles at most 25 registries (`_DEFAULT_DELETION_BATCH_SIZE`,
    [`maintenance/workflows.py`](../../lumesof/lore/v1/maintenance/workflows.py) line 71) and retries a registry whose
    SCP or storage call failed on the next tick, indefinitely (`async_finalizeDueInstanceDeletions`, lines 294–322).
    lumectl polls `describe` until the marked registry is gone (exit `0`): LORe's `404` whose `error` is
    `lore_instance_not_found`, or the name now held by a registry with another id (the marked one's record is gone
    and a new registry took the name, which one stderr line reports). Any other `404`, one without that `error` (from
    a proxy, say), is not "gone": it is the error table's `404` row. It polls for at most 20 minutes, four sweep
    periods; running out exits `13`, "still deleting, not failed; check with `lumectl registries describe <registry>`". `--no-wait`
    returns after the `202`. A registry that reaches `deletion_failed` (the sweep could not redeem the delete's work
    permit) exits `12` and says the bucket was kept; running `delete` again issues a new delete.
- **Output.** Text output follows the `### Connections` rule (its **Output**): lumectl replaces control and format
  characters (Unicode categories `Cc`, `Cf`, `Cs`, `Zl`, `Zp`, each with a space) in every string a pusher or LORe
  controls, such as registry and operator names, tags and LORe's messages, never truncates it, and shows the
  record's id beside every name it prints. The `detail` of an error is bounded to 200 characters, as there.
  `--output json` keeps the raw values. Its `data`, with snake_case keys, where `<registry>` is
  `{id, name, organization_id, connection_id, storage_backend, region, bucket, status, created_by_user_id,
  created_at_unix, updated_at_unix}` with `storage_backend` and `status` as names:
  - `list`: `{registries: [<registry>, ...]}`;
  - `describe`: `<registry>`;
  - `create`: `<registry>` as last read, with `created`: `false` when step 4 found it;
  - `delete`: `{id, name, deleted}`, where `deleted` is `false` only under `--no-wait`.
- **Errors.** LORe's management answers follow the `### Connections` error table (its rows for the token exchange
  apply unchanged), with the registry named where that table names the connection: a `401` with
  `user_token_expired` gets one refresh and one retry; any other `401` exits `15` with the sign-in instruction;
  `403`, `404` and `409` exit `15`; `422` exits `10`; `5xx`, a transport failure and a body lumectl cannot use exit
  `12`; any other status exits `12` with the status and LORe's `message`. LORe adds two rows:

  | Answer | Exit |
  | --- | --- |
  | `412` with `code` `CLOUD_CONNECTION_INACTIVE` | `15`, pointing to `lumectl connections validate <connection>` |
  | `400` | `10`, with LORe's `message` |

  LORe answers `412 CLOUD_CONNECTION_INACTIVE` for a `FAILED_PRECONDITION` saying "not ACTIVE" and `400` for
  `INVALID_ARGUMENT` and an invalid region (`http/management_api.py` lines 1023–1065). On `create` a refusal from
  SCP inside provisioning is wrapped and answers `503` instead (`storage/provisioning.py` lines 236–258), which is
  why lumectl checks the connection first. The `/v2` answers `### Operators` uses have their own table there. Exit
  `14` is not used by these commands. No message, detail, log or output carries the session cookie or the user
  token.

### Operators
Status: Implemented. Built by the LORe stack (plan #8353). `untag` and `delete-version`: designed (2026-11-27),
built by #9032.

Supported operators command surface:

```bash
lumectl operators push <file|image layout> --registry <registry> [--name <name>] [--tag <tag>]
lumectl operators list --registry <registry>
lumectl operators describe <registry>/<name>
lumectl operators pull <registry>/<name>(:<tag>|@<digest>) [-o <path> | --docker]
lumectl operators untag <registry>/<name> --tag <tag>
lumectl operators delete-version <registry>/<name> --digest <digest>
```

`--output json` works on every command; each command's `data` is under **Output** below. Every `operators`
subcommand runs the signed-in gate first and talks to the same LORe origin with the same user token as
`### Registries`. Its management requests follow the error table there; its `/v2` requests follow the table under
**Errors** below.

An operator can be any file. lumectl stores it as an OCI artifact in its registry's repository
`<registry>/operators/<name>`; LORe accepts no other repository shape
([`metadata/repository_paths.py`](../../lumesof/lore/v1/metadata/repository_paths.py) lines 26–56).

- **Names and tags.** Checked locally after the gate and before any LORe or Connection Gateway request, as registry
  names are; each failure exits `10`:
  - the registry, by the rule under `### Registries`, **Names**;
  - the operator name: the same path-component grammar, at most 63 characters. The 58-character limit and the
    `google` rule of `registries create` are the bucket's and do not apply. It holds for every `<name>` lumectl is
    given, and it keeps `/` out of the name and a leading `.` off it, so a name is never `.` or `..`;
  - `--tag` and a pulled `:<tag>`: `[A-Za-z0-9_][A-Za-z0-9._-]{0,127}`, the OCI distribution spec's tag
    grammar. A `:` or `/` therefore never reaches the URL; LORe would read a reference containing `:` as a digest
    (`_looksLikeDigestReference`, [`http/registry_api.py`](../../lumesof/lore/v1/http/registry_api.py)
    lines 1149–1150);
  - a pulled `@<digest>`: `sha256:[a-f0-9]{64}`.

  Each is a full match (`### Registries`, **Full matches**), so a trailing newline never passes.
- **`push`** pushes the file as a one-layer OCI image manifest:
  - `schemaVersion` `2`, `mediaType` `application/vnd.oci.image.manifest.v1+json`, sent as the `PUT`'s
    `Content-Type`, which LORe requires to match it;
  - `artifactType` `application/vnd.lumesof.operator.file.v1`;
  - the empty config, `mediaType` `application/vnd.oci.empty.v1+json`, whose content is `{}`
    (`sha256:44136fa355b3678a1146ad16f7e8649e94fb4fc21fe77e8310c060f61caaff8a`, size `2`);
  - one layer, the file's bytes, `mediaType` `application/octet-stream`, annotated
    `org.opencontainers.image.title` with the file's base name.

  LORe accepts these as they are. It takes an image manifest or an index, with `schemaVersion` `2` and a
  `mediaType` equal to the `Content-Type` (`_parseAndValidateManifestPayload`,
  [`services/upload_service.py`](../../lumesof/lore/v1/services/upload_service.py) lines 1840–1894). It requires
  every descriptor to carry a digest, a non-empty `mediaType` and a size, and refuses one without them
  `INVALID_MANIFEST` (`_descriptorFromJson`, lines 1964–2003), but it restricts no descriptor's media type;
  `application/octet-stream` is also what it records an uploaded blob as (`_DEFAULT_BLOB_MEDIA_TYPE`, line 57). It
  takes a config that is not an image config as "not an operator, not a bad one" (lines 1771–1772), and it requires
  the manifest's descriptors to be uploaded first (`_async_validateManifestDescriptors`, line 857). So both blobs,
  the config and the file, go up before the manifest, each by the upload protocol below, and the manifest `PUT` is
  the publish: there is no separate publish route
  ([LORe design, Manifest Publish](../../lumesof/lore/v1/LORE_API_DESIGN.md#manifest-publish)).
  - `--name` defaults to the file's base name, lower-cased, with every character outside `[a-z0-9._-]` replaced by
    `-`, every run of two or more separators (`.`, `_`, `-`) collapsed to one `-`, and leading and trailing
    separators stripped: `My Model (v2).bin` becomes `my-model-v2-bin`, and `model.bin` stays `model.bin`. A result
    outside the operator-name rule (empty, say, or longer than 63 characters) exits `10`, "pass --name".
  - `--tag` is optional and is the manifest's reference: `PUT .../manifests/<tag>`. Without it the reference is the
    manifest's digest. Either way lumectl prints the digest LORe returns in `Docker-Content-Digest`.
- **The upload protocol** ([`http/registry_api.py`](../../lumesof/lore/v1/http/registry_api.py) lines 486–917):
  - **Dedup.** `HEAD /v2/<registry>/operators/<name>/blobs/<digest>` first (lines 486–530); a blob that is present is
    not uploaded again, so re-pushing the same bytes uploads no blob. A `404` here is the expected "absent: upload
    it" (lines 549–553), not an error.
  - **Open.** `POST /v2/<registry>/operators/<name>/blobs/uploads/` answers `202` with the upload's `Location` and
    `Range: 0-0` (lines 657–697).
  - **`Location`.** Every answer of an upload carries a `Location`: the `POST`'s, then each `PATCH`'s (lines
    788–800) and each state `GET`'s (lines 745–757). Each replaces the one before, and lumectl follows the latest as
    given, keeping any query it carries. lumectl sends the user token only to the LORe origin, so it checks every
    `Location` it is about to follow, every time: one on any other origin exits `12`. In staging the upload base is
    the LORe origin (`LORE_UPLOAD_PUBLIC_BASE_URL`, `services.yaml` line 44).
  - **Chunks.** The blob goes in `PATCH` chunks, in order, then a closing `PUT ?digest=<digest>` that answers `201`
    and may carry the last bytes (lines 759–849). The bounds come from
    [`chunker.py`](../../base/python/chunking/chunker.py) lines 43–75: every chunk but the final one is at least
    256 KiB (GCS refuses a shorter non-final write), every request stays below 32 MiB (Cloud Run refuses a body at or
    above it), and the default chunk is 4 MiB
    ([LORe design, Chunk Sizing](../../lumesof/lore/v1/LORE_API_DESIGN.md#chunk-sizing)).
  - **Recovery.** lumectl follows the semantics `blob_uploader.py` implements
    ([`client/blob_uploader.py`](../../lumesof/lore/v1/client/blob_uploader.py) lines 26–48 and 491–553). A `PATCH`
    that fails in transport or with `408`, `429`, `500`, `502`, `503` or `504` (`_RETRYABLE_STATUS_CODES`,
    line 100; `501` and `505` are not among them) is ambiguous: its bytes may have landed with only the answer lost.
    (Any other refusal is not retried.) lumectl then asks
    `GET /v2/<registry>/operators/<name>/blobs/uploads/<id>`, with the latest `Location`'s query, which answers `204`
    with the committed `Range` (`http/registry_api.py` lines 699–757), and never resends without that answer
    ([Recovery And Verification](../../lumesof/lore/v1/LORE_API_DESIGN.md#recovery-and-verification)). LORe
    renders `Range` from the upload's committed `next_offset` (`_uploadRangeHeader`, lines 1189–1195): `0-<n>` means
    bytes `0` through `<n>` are committed, so the next offset is `<n>+1`; `0-0` means nothing is committed (LORe
    renders an upload with nothing committed, and one with one byte committed, the same way, and a non-final chunk
    is never one byte), and so does an absent `Range` (`_confirmedOffsetFromRange`, `blob_uploader.py`
    lines 763–776). A committed offset at
    the chunk's end means the chunk landed and lumectl moves on. One at the chunk's start means it did not, and
    lumectl resends the same chunk: the same start, the same length, the same bytes, because LORe holds the pending
    proposal and refuses a resend whose length or bytes differ ("retried chunk size does not match the pending
    proposal", `services/upload_service.py` lines 1117–1127). Any other offset exits `12`: resuming would need bytes
    lumectl no longer holds. A chunk gets at most three attempts, with up to three state queries after each failed
    one (`_DEFAULT_MAX_ATTEMPTS`, line 125); then the push exits `12`. A failed closing `PUT` is settled by `HEAD` on
    the blob instead: present means it was finalized (lines 555–622).
  - `//lumecode/lumesof/lore/v1/client:blob_uploader` implements this protocol on httpx. It follows a `Location`
    wherever it points, with the caller's headers (`_async_appendChunk`, lines 470–489), so the origin check above
    is lumectl's own.
- **Images** (LORe PR 6b; user decisions, 2026-11-16: LORe is not changed, and its own upload logic is used). A
  `push` path that is a directory is an OCI image layout, `oci-layout` and `index.json` as Bazel's
  `lumesof_oci_image` writes it under `bazel-bin` (`operators/image_push.py`); one without both is `11`.
  - **Checked locally, before any LORe request:** exactly one manifest in `index.json` (`10` naming the count), its
    bytes from `blobs/sha256/<hex>` hashing to that digest, and a file present for every blob it names (`11`).
    Nothing else is checked up front: each blob's digest and size are checked as the uploader sends it, so a blob
    whose bytes do not match its descriptor fails the push after earlier blobs may have gone up. Those blobs are
    all the push changed: the manifest is published last, so a failed push moves no tag and makes no version.
  - **The upload.** Each blob, the config then the layers, goes up through
    `//lumecode/lumesof/lore/v1/client:blob_uploader` (`LoreBlobUploader.async_uploadBlob` with the descriptor's
    digest as `expectedDigest`, so a blob LORe holds is skipped), then `async_publishManifest` `PUT`s the manifest's
    exact bytes under `--tag` or its digest. The uploader runs on an httpx client to the LORe origin with the same
    user token, as `_token` Basic, and `User-Agent`. It follows an upload `Location` wherever it points, so an httpx
    request hook checks every request before it is sent: one bound anywhere but `<LORe origin>/v2/` (scheme, host
    and port, and the path) is refused, `12`, and that destination receives nothing.
  - **Errors (image-specific).** The uploader's failures map to the `/v2` table under **Errors**, with one
    difference: the uploader holds one user token for the whole push, so a `401`, `user_token_expired` included, is
    `15`, sign in, with no refresh and retry; running the push again gets a fresh token and skips every blob LORe
    already holds. Otherwise as the table: a `404` on a `PATCH`, closing `PUT`, upload-state `GET` or the manifest
    `PUT` is `12`, "the upload session or a descriptor is gone; run the push again"; `403` and any other `404` are
    `15`; `412` and `503` read the registry as the table says (not `active` is `15` naming its status; a read that
    fails other than with `15` keeps the `/v2` answer's row); anything else, and a transport failure, is `12`,
    LORe's message through `printable`.
  - `--name` defaults from the directory's base name. `pull` writes an image back as an image layout, or loads it
    into Docker (`pull`, **Images**, below).
- **`list`** is `GET /management/v1/instances/{registry}/operators` (`runtime/app.py` lines 441–465), paged like
  `registries list` and followed to the end: each operator's name, id, and creation and update times
  (`_operatorJson`, `http/management_api.py` lines 752–761).
- **`describe`** is `GET /management/v1/instances/{registry}/operators/{name}`: the operator and its live versions,
  each with its digest, stored size, creation time and tags (`async_handleGetOperator`, `http/management_api.py`
  lines 350–441; `runtime/app.py` lines 467–493), paged and followed to the end. An unknown operator answers `404`
  (`operator_not_found`) and exits `15`.
- **`untag`** and **`delete-version`** (built by #9032) are LORe's untag,
  `DELETE /management/v1/instances/{registry}/operators/{name}/tags/{tag}`, and version delete,
  `DELETE .../operators/{name}/versions/{digest}`
  ([LORe API design, External API 3](../../lumesof/lore/v1/LORE_API_DESIGN.md#external-api-3-ui-management-surface)).
  The name, `--tag` and `--digest` (`sha256:[a-f0-9]{64}`) are checked as above. Errors follow the
  `### Registries` table and the rows of `jobs untag`, for operators: `409 operator_version_tagged` exits `15`
  naming the tags (untag first); `409 operator_version_referenced` exits `15` naming the referencing versions;
  `503 work_permit_unavailable` exits `12`, retryable; an unknown operator, tag or version exits `15`. `data`
  names the registry, the operator and the removed tag or digest. LORe's origin is `operators list`'s, with
  no `--lore-url`. Deleting every version leaves the operator
  listed (whole-operator delete, under **Maybe later**).
- **`pull`** takes a reference: `<registry>/<name>:<tag>` or `<registry>/<name>@<digest>`. Without one it exits
  `10`, "pass :<tag> or @<digest>; `lumectl operators describe <registry>/<name>` lists them". There is no implicit
  `latest`: a push without `--tag` makes none.
  - **Where it writes.** `-o <path>`, or by default `<name>`, the operator name the user typed, in the current
    directory: the file, or for an image its layout directory. The operator-name rule already makes that a single
    safe file name, and nothing the server sends forms a path. Without `-o`, an existing path is never replaced:
    lumectl checks with `os.path.lexists`, so a dangling symlink counts as existing, and exits `11` with "<path>
    exists; pass -o <path> to replace it", before any LORe or Connection Gateway request. The final step (**The
    write**, below, and **Images**) enforces the same rule against a path that appears during the download. When the
    existing path is a directory that is not an image layout, the message is instead "<path> is a directory; pass
    -o <path>/<file>". With `-o`, a directory (or a symlink to one) that holds anything and is not an image layout
    exits `11` with "<path> is a directory; pass -o <path>/<file>" before any request. An image layout or an empty
    directory, and a path ending in `/`, wait for the manifest: only an image may be written there. For an operator
    file, once the manifest is read and before its layer is, a directory exits `11` with "<path> is a directory;
    pass -o <path>/<file>" and a path ending in `/` with "<path> names a directory; pass -o <path>/<file>", whether
    or not it exists; a file, a symlink to a file or a dangling symlink is replaced atomically. For an image, a
    target that is neither an image layout nor an empty directory, a file included, exits `11` with "<path> exists
    and is not an image layout; -o replaces only an image layout or an empty directory", before any blob is read.
  - **The manifest.** lumectl fetches `GET /v2/<registry>/operators/<name>/manifests/<ref>`, accepting the OCI image
    manifest and index media types, the only two LORe stores (`upload_service._descriptorEntriesFromPayload`). LORe
    answers manifest and blob `GET`s with `307` to a signed storage URL (`http/registry_api.py` lines 281–432).
    lumectl follows each redirect itself and sends no `Authorization` header, and no other credential, to storage;
    a storage answer other than `200` exits `12`. The manifest's bytes must hash to the requested `@<digest>`, or,
    for a tag, to the `Docker-Content-Digest` LORe set on the `307` (lines 336–344). A manifest whose
    `artifactType` is `application/vnd.lumesof.operator.file.v1` is an operator file and must have exactly one
    layer. Any other must be an OCI image manifest (`mediaType` `application/vnd.oci.image.manifest.v1+json`) with a
    config descriptor and a list of layer descriptors, each a `sha256:` digest with a size: an image. An image index
    exits `12` ("the manifest is an image index; lumectl pulls an image with one manifest"), as does anything else.
  - **The layer.** lumectl then fetches the layer's blob the same way and streams it to a temporary file, hashing
    as it goes. Its bytes must match the layer descriptor's `digest` and `size`: a body shorter or longer than
    `size`, or any mismatch, exits `12`, removes the temporary file and writes nothing.
  - **The write.** A bytes writer with the same atomic rules as `### Connections`' `setup-script`: the temporary
    file is created `0600` with `O_EXCL` in the target's directory and the bytes are streamed into it and fsynced.
    With `-o`, `os.replace` puts it in place. Without `-o`, the final step never replaces: `os.link(temp, target)`
    then unlinking the temporary file, so a target that appeared after the up-front check, a concurrent `pull` into
    the same directory for instance, makes `os.link` raise `FileExistsError`, which exits `11` with the same
    "<path> exists" message and removes the temporary file. Any other `OSError` from `os.link`, such as the `EPERM`
    or `EOPNOTSUPP` of a filesystem without hard links (FAT32 or exFAT, some SMB or FUSE mounts), also removes the
    temporary file and exits `11`, with "this filesystem cannot write <path> without risking a replace; pass -o <path>
    to write it": with `-o`, `os.replace` is used, and it works there. It is not the shared text writer
    (`writeAtomically`, [`services/commands.py`](services/commands.py) line 135), which encodes a string held in
    memory. A write failure exits `11` and leaves no temporary file.
  - **Images** (LORe PR 6c; user decisions, 2026-11-24: an image layout directory by default, `--docker` to load it
    into Docker, in a PR of its own above 6b). `operators/image_pull.py`.
    - **The layout.** Every blob the manifest names, the config then the layers, is fetched the same way as a file's
      layer (`LoreClient.downloadBlob`, its size and digest checked as it streams) into a temporary directory beside
      the target, created `0700`, each file `0600` with `O_EXCL` and fsynced: `oci-layout`, the manifest's exact
      bytes and every blob under `blobs/sha256/`, and `index.json` naming the manifest, the layout `push` reads, so a
      pulled image pushes back with the same digest. The index annotates the manifest with
      `io.containerd.image.name` `<LORe host>/<registry>/operators/<name>:<tag>`, the name `docker pull` gives it,
      and `org.opencontainers.image.ref.name` `<tag>`; pulled by digest, the tag is `sha256-<hex>`. Any failure
      removes the temporary directory and writes nothing.
    - **The placement.** Without `-o`, `os.rename(temporary, target)`, which never replaces a file or a directory
      holding anything: a target that appeared during the download exits `11` with "<path> exists" and is left
      untouched. An empty directory is the one thing `rename` replaces, and nothing is lost with it. With `-o`, an
      image layout or an empty directory at the target is renamed aside, the new layout renamed in, and the old one
      removed; a failed rename puts the old one back.
    - **`--docker`** writes the same layout into a private temporary directory, packs it as an uncompressed tar and
      runs `docker load -q -i <tar>` from `PATH` (at most 600 s), which loads an OCI layout archive under its
      `io.containerd.image.name` since Docker 25: the image is in Docker under the name above, its image id the
      manifest's digest, as `docker pull` would leave it, with no `docker login` and no token outside lumectl. It
      writes nothing in the current directory, and the temporary directory is removed on every exit path. `-o` with
      `--docker` exits `10` before any request; `--docker` for an operator file exits `10` once the manifest is read.
      No `docker` on `PATH` exits `11`; `docker load` exiting non-zero exits `12` with its output, printable and
      bounded to 400 characters; a timeout exits `12`.
  - **The title.** `pull` never reads the layer's `org.opencontainers.image.title`. lumectl does not show it
    either: LORe's operator answer carries no annotations (`async_handleGetOperator`, above), so `describe` has none
    to show.
- **Output.** Text output follows the rule under `### Registries`, **Output**. `--output json` keeps the raw
  values. Its `data`, with snake_case keys:
  - `push`: `{registry, name, tag, digest, size, kind}`, where `tag` is `null` without `--tag`, `digest` is the
    manifest's, `kind` is `file` or `image`, and `size` is the file's bytes, or for an image the manifest's and
    every blob's (the version's size in `describe`);
  - `list`: `{operators: [{id, name, created_at_unix, updated_at_unix}]}`;
  - `describe`: `{id, name, registry, created_at_unix, updated_at_unix, versions: [{digest, size, tags,
    created_at_unix}]}`;
  - `pull`: `{path, digest, size, kind}`, where `digest` is the manifest's (the version `describe` lists), `kind`
    is `file` or `image`, and `size` is the file's bytes, or for an image the manifest's and every blob's, as `push`
    reports it. With `--docker`, `path` is `null` and `image` is the name it was loaded as.
- **Errors.** `/v2` error bodies are `{errors: [{code, message}]}` (`_errorResponse`, `http/registry_api.py`
  lines 1046–1068); the detail lumectl shows is `errors[0].code: errors[0].message`, printable and bounded to 200
  characters. The two exceptions are the authentication `401`, `{reason, message}` as at the management routes, and
  the authorization `403`, `{error, message}` (`_forbiddenResponse`, lines 997–1011). LORe maps `NOT_FOUND` to
  `404`, `FAILED_PRECONDITION` to `412`, `INVALID_ARGUMENT` to `400` and `UNAVAILABLE` to `503`
  (`_httpStatusCodeForGrpcStatus`, lines 1153–1166).

  On an upload's `PATCH` and closing `PUT`, **Recovery** above comes first: a transport failure or a `408`, `429`,
  `500`, `502`, `503` or `504` (`_RETRYABLE_STATUS_CODES`, `client/blob_uploader.py` line 100) is retried, at most
  three attempts per chunk, and only what remains, the answer to the last attempt or a status recovery does not
  retry, meets the table. Every other request meets the table directly. lumectl maps:

  | Answer | Exit |
  | --- | --- |
  | `404` on a `PATCH`, a closing `PUT`, an upload-state `GET` or the manifest `PUT` | `12`, "the upload session or a descriptor is gone; run the push again" |
  | `401`, `403`, any other `404`, `5xx`, transport failure | as in the `### Registries` table, naming the registry and the operator |
  | `HEAD` on a blob, `404` | not an error: the blob is absent, so lumectl uploads it |
  | `409` with `errors[0].code` `object_deletion_in_progress` | waited out, then `12` naming the code |
  | `400` | `12`: a request lumectl built wrongly, never the user's input |
  | `412`, or `503`, on any `/v2` request | read the registry: not `active` → `15` naming its status; `active` → `412` is `12` with the detail, `503` is the `5xx` row; the read's own `15` is raised as is; any other failure of the read → the `/v2` answer's own row (as for `active`), with `registry_read_error` |
  | any other status | `12`, with the status and the detail |

  - **The gone-upload `404`.** On a `PATCH`, a closing `PUT` or the upload-state `GET` that **Recovery** sends, it is
    `UPLOAD_SESSION_NOT_FOUND`, an upload session LORe no longer has (`async_getUploadSessionRecord`,
    `async_commitUploadSessionRecord`, `services/metadata_service.py` lines 1583–1587, 1619–1623 and 1658–1662; the
    `GET` reads the session through `async_getUploadSessionForPrincipal`, `services/upload_service.py`
    lines 262–274, and answers it with `errors[0].code` `BLOB_UPLOAD_UNKNOWN`, `http/registry_api.py`
    lines 737–743); on the manifest `PUT` it is
    `DESCRIPTOR_NOT_FOUND`, a blob the manifest names that is absent or no longer `active`
    (`_async_lookupDescriptorObject`, `services/upload_service.py` lines 1396–1424). Neither means the registry or
    the operator is missing, and running the push again uploads afresh.
  - **`409 object_deletion_in_progress`.** LORe answers it when a push meets an object its reclamation sweep owns,
    on an upload's closing `PUT` or on the manifest `PUT`, never on a `PATCH` (`http/registry_api.py` lines 41–44,
    822–826, 879–883 and 1027–1044). The `PATCH` and the closing `PUT` share the handler at lines 822–826, but
    only finalizing and publishing raise it (`_async_publishObjectRecord`, `_async_lookupDescriptorObject` and
    `_async_completeObjectRecordForDigest`, `services/upload_service.py` lines 1328–1346, 1418 and 1528); the
    append path does not. It means "not now": lumectl asks again every 10 s for up to 900 s, three sweep ticks, as
    `blob_uploader.py` does on the same two requests (`OBJECT_DELETION_POLL_INTERVAL_SECONDS`,
    `OBJECT_DELETION_WAIT_BUDGET_SECONDS`, lines 104–123; `_async_waitOutObjectDeletion`, lines 210–242, called
    from `async_publishManifest` and `_async_finalizeReconciling`), so a push can wait up to 15 minutes on one
    request. Still refused after that, it exits `12` naming the code.
  - **`400`.** LORe answers it for `INVALID_MANIFEST` (`core/errors.py` line 49) and for a closing `PUT` without a
    digest (`DIGEST_INVALID`, `http/registry_api.py` lines 806–811). The names and tags lumectl sends are checked before any LORe request, so a `400`
    is lumectl's defect.
  - **`412` and `503`.** On reads LORe answers `412` for a registry that is not `active`,
    `LORE_INSTANCE_NOT_READY` or `LORE_INSTANCE_DELETION_PENDING` (`_assertObjectIsReadable`, lines 560–577), and
    for other preconditions, such as a redirect target that is not eligible yet (lines 325–333) or a digest
    mismatch. An upload into a registry that is not `active` is refused with `503`, whatever the status:
    `storagePlacementFromLoreInstance` (`storage/placement.py` lines 69–76) raises `STORAGE_LOCATION_UNAVAILABLE`
    for every status but `active`, and `_placementFromLoreInstance` (`services/upload_service.py` lines 2045–2054)
    calls it before its own `LORE_INSTANCE_DELETION_PENDING` and `LORE_INSTANCE_NOT_READY` checks
    (lines 2055–2067), which are therefore unreachable. The upload's `POST` answers it with `errors[0].code`
    `BLOB_UPLOAD_INVALID` (`http/registry_api.py` lines 677–683); its `PATCH`, closing `PUT` and state `GET` meet
    the same placement and answer it with `BLOB_UPLOAD_UNKNOWN` (lines 827–833 and 738–741). lumectl keys on the
    status, not the code. Neither status's `errors[0].code` tells these apart, so lumectl reads the registry with
    `describe`: one that is not `active` exits `15` naming its status; for an `active` one a `412` exits `12` with
    the detail and a `503` is the `5xx` row. On an upload's `PATCH`, closing `PUT` and state `GET`, **Recovery**
    retries a `503` first, and only the answer that remains is read this way. When the read itself fails, its own
    `15` (LORe's `404`, the registry gone or another organization's; a `403`; a refused token) is raised as is,
    since it says why the `/v2` request failed. Any other failure of the read (`11`, `12`) cannot classify the
    `/v2` answer, so lumectl keeps that answer's own row, as for an `active` registry, and records the read's error
    code in `details` as `registry_read_error`; the `/v2` status and detail are never replaced by the read's.
- **Maybe later.** Not commands in this design; LORe serves all but whole-operator delete (untag and version
  delete are now `untag` and `delete-version`, above):
  - whole-operator delete: LORe has no route for it. Untagging and deleting every version does not remove the
    operator: its record stays `active`, and `list` keeps showing it (`async_listOperatorRecordsPage` lists "the
    instance's active operators", `services/metadata_service.py` lines 949–958). Nothing moves an operator out of
    that status: `async_markDeletionPending` and `async_softDeleteOperator` in `metadata/lore_operators_repo.py` are
    called only from tests. Opening an upload creates the operator (`async_ensureOperatorRecord`,
    `services/upload_service.py` lines 178–187), so a first push that fails leaves an empty operator too;
  - registry permissions: `GET /management/v1/instances/{slug}/permissions` and
    `PUT /management/v1/instances/{slug}/permissions` (`get_permissions`, `update_permissions` in
    `http/management_api.py`);
  - a separate upload host: lumectl requires every upload `Location` on the LORe origin. LORe's base configuration
    names `https://lore-upload.api.lumesof.dev` (`LORE_UPLOAD_PUBLIC_BASE_URL`, `services.yaml` line 12) and a
    per-region template, `https://lore-upload-{region}.api.lumesof.dev` (`LORE_UPLOAD_REGIONAL_BASE_URL_TEMPLATE`,
    line 13). Staging points the first at the LORe origin until "a separate upload service is actually declared"
    (lines 37–44) and empties the template, so uploads fall back to the first (lines 45–49). When either is set to
    another host, lumectl will need to accept that origin, derived as the LORe origin is, and with the template one
    upload origin per region, or every push exits `12`.
- **Known LORe gaps**, recorded for LORe's owners and not worked around beyond what is said above:
  - a duplicate slug within one organization answers `500`: the insert's unique-index violation is not mapped
    (`_async_createInstance` catches only `LoreStorageProvisioningError` and `GRPCError`,
    `http/management_api.py` lines 803–812);
  - bucket names can collide: `lore-<slug>` is cut to 63 characters, and `.` and `_` become `-`
    (`_bucketNameForLoreInstance`, `_bucketComponent`, `storage/provisioning.py` lines 598–615). The 58-character
    limit of `registries create` means no name it sends is cut, but `a.b` and `a-b` still share the bucket
    `lore-a-b`;
  - GCS refuses a bucket name that contains `google` or a close misspelling of it, such as `g00gle` (GCS bucket
    naming rules), and LORe does not check: such a slug answers `503` and leaves a `provisioning_failed` registry
    holding the name (`storage/provisioning.py` lines 235–258) until `delete` frees it. `registries create`
    refuses `google` and `g00gle` locally (**Names**); another misspelling GCS refuses still reaches LORe;
  - GCS bucket names are global, so `lore-<slug>` can be taken by anyone, in any project. LORe then raises
    `LoreStorageLocationAlreadyExistsError` (`storage/provisioning.py` lines 554–560), `create` answers `503`, and a
    `provisioning_failed` registry holds the name (lines 235–258) until `delete` frees it;
  - create and delete return an `operation_id` that nothing stores or answers (lines 813 and 864);
  - there is no whole-operator delete.

## Config/Input Model
- Lumectl does not use named profiles.
- All cluster commands take explicit provider and deployment flags.
- The jobs commands and `requests submit-sync` take the cluster API URL from
  `--cluster-api-url`, else `$LUMECTL_CLUSTER_API_URL`:
  - a managed cluster's is Cluster Manager's `cluster_api_url`, never derived (built, `edge-direct-connect-code`;
    [boundary design §14](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#14-sdk-lumectl-and-caller-migration));
  - a direct cluster (`local`, `gke`, `kubeconfig`) exposes its gateway to nothing outside the
    cluster. Named with `--cluster` and neither the flag nor the variable, it needs no URL: the
    command forwards a local port to the gateway itself (`core/gateway_tunnel.py`) --
    `kubectl --context <ctx> -n <ns> port-forward svc/cluster-api :80 --address 127.0.0.1`, with the
    record's kube context and namespace and a port kubectl picks -- for as long as it runs, and stops
    it when it ends, on success, failure or Ctrl-C. A forward kubectl refuses (an unknown context,
    expired credentials, no ready gateway Pod) or that does not start within 30 s is a
    `dependency.error` (exit 12) quoting kubectl's stderr. kubectl is `$LUMECTL_KUBECTL_BIN`, else
    `kubectl`. A record's URL other than the guidance's `http://127.0.0.1:8080`, which every
    direct `create` recorded, is used as recorded instead;
  - for the SDK and the smoke apps, the URL of a port-forward the user runs:
    `kubectl -n <namespace> port-forward svc/cluster-api 8080:80` (or `lumectl clusters local
    port-forward`, which forwards the gateway by default and prints the URL), then
    `--cluster-api-url http://127.0.0.1:8080`. `clusters create` and `redeploy` print that command
    and URL after a deploy, beside the note that lumectl's own commands need only `--cluster`;
  - `unix:///<socket>` reaches a gateway listening on a Unix socket on this host.

  With none, the command fails (exit 11) naming the flag, the variable and the local port-forward.
- Built over direct records (#8449, `core/cluster_resolution.py`) and the live
  list (#8471): `--cluster <name|uuid>`, narrowed by `--provider`,
  resolves the cluster across direct records and Cluster Manager's live list
  ([Local state, Resolution](#local-state)); `--cluster-api-url` and `$LUMECTL_CLUSTER_API_URL` stay
  overrides of the URL it yields.
- `--target`, `--flow-server` and `--config-service` are retired: they derive no target, and a jobs or
  requests command given one fails (exit 11) naming `--cluster-api-url`, even beside a cluster API URL.
- `--cluster-id` is read only to find a `fake` cluster's stored fixed token or to name the cluster a
  `lumesof` token is minted for, and only when no `--cluster` is given. There is no default cluster (#8461): `jobs submit` with neither, and no
  `--capability-token-file`, is a validation error (exit `10`) naming both flags.
- Demo compatibility wrappers under `runtime/v1/demo` delegate into `lumectl clusters`.

### Environments
Status: built in #8438 ([`core/environments.py`](core/environments.py)); the
Cluster Manager host's first caller is the `lumesof` provider (#8471,
`core/cluster_manager_client.py`).

`LUMESOF_DEV_DOMAIN`, overridden by the global flag `--dev-domain`, names the product environment's
base domain `<d>`: `lumesof.dev` by default, `lumesof-staging.dev` for staging. lumectl derives every
service from it in one place:

| Host | Service | Explicit override |
| --- | --- | --- |
| `auth.api.<d>` | Auth API Server | `--auth-url` |
| `app.<d>` | the web app | `--app-url` ([Auth](#auth) derives it from the auth URL) |
| `conngw.api.<d>` | Connection Gateway; for a user, derived from the stored session's `auth_url` ([Which servers](#connections)), so it equals this host under the default `auth.api.<d>`; for a workload or `--access-token-file`, this host (`connectionGatewayUrl`) | |
| `lore.api.<d>` | LORe. `registries` and `operators` derive it from the stored session's `auth_url` as the gateway's is ([Which server](#registries)) | `--lore-url`, env `LUMECTL_LORE_URL`, on `jobs push`, `jobs pull`, `jobs submit --job-ref`, `jobs untag`, `jobs delete-version`, `jobs list-artifacts` and `jobs describe-artifact` only |
| `cmgr.api.<d>` | Cluster Manager's gateway, route namespace `cmgr` ([`clustermgr/services.yaml`](../../services/service_deployments/clustermgr/services.yaml) `identity.namespace`) | |
| `clusters.<d>` | the edge Worker's managed cluster API, `https://clusters.<d>/<cluster-id>` ([boundary design §9](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#9-proposed-http-api)), until the Worker's retirement ([boundary design §6.2](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#62-worker)); lumectl no longer derives it: a managed cluster's URL is Cluster Manager's `cluster_api_url` (built, `edge-direct-connect-code`) | `--cluster-api-url` |
| `sim.api.<d>` | Service Identity Manager's frontend, route namespace `sim`, for the `iam workload-identities` commands | |
| `identity.api.<d>` | `oidc-api`, for `iam federation-grants` and the `external_account` exchange's `token_url` | `--identity-api-url` (`iam federation-grants` and the `--external-token` exchange) |
| `cts.api.<d>` | the Capability Token Service's HTTPS API, route namespace `cts` ([CTS design §8](../../iam/capability_token_service/CAPABILITY_TOKEN_SERVICE_DESIGN.md#8-https-api)), where `jobs submit` mints | `--cts-api-url` |

The overrides serve local servers and tests. Precedence is the flag, then the environment variable
where there is one (`LUMECTL_LORE_URL`, `LUMECTL_CLUSTER_API_URL`), then the host derived from the
dev domain, as for `--auth-url`; a blank environment variable counts as unset. Accounts are kept per dev domain
([Local state](#local-state)), so signing in to staging does not sign production out. The name says
`DEV`: Lumesof has several domains, and only the `.dev` product domain is meant.

## Local state
Status: the store (#8432), the session and the fixed token in it, and the interim writers (#8438, replaced by #8461) were
built, and so are `clusters list`, the direct `delete` and the resolution of a cluster's name or UUID over direct records
(#8449), and the one `create` and `redeploy` writers (#8461); the shapes (#8466) and the `lumesof`
rows of the tables below (#8471) are built too. This section absorbs R3-R6 of the
lifecycle guidance (PR #7989, draft) as the user reconciled them.

- **The file.** `lumectl.db` in the `lumectl` config directory: `$LUMESOF_CONFIG_DIR` when set, else
  `~/.config/lumesof`. The directory is created `0700`. The file is created `0600` with
  `os.open(O_CREAT|O_EXCL)` before SQLite opens it and is never chmod-ed afterwards. SQLite's default
  rollback journal is kept; its journal file takes the database file's mode.
- **The package.** `//lumecode/actgraph/local_state`, standard library only (`sqlite3`), importing
  nothing from `lumectl` or the runtime. `lumectl`, the cluster deploy path (`deploy_orchestration.py`)
  and Flow Server's `capability_token_source.py` depend on it. `CONFIG_DIR_ENV_VAR` and
  `DEFAULT_CONFIG_DIR` live in it (they moved from the removed `flow_server/cluster_state.py`), so the
  deploy path and `lumectl` share a dependency without forming a cycle.
- **Schema versioning.** `PRAGMA user_version`. The package carries an ordered list of schema steps;
  version 1 is the initial schema; version 2 adds `tab_accounts.kind` (default `user`) and
  `credential_config` (#8650). Opening a database at a lower version applies the missing steps in
  one transaction. A version higher than the package knows is refused (exit `11`), naming the file and
  both versions.
- **Concurrency.** `busy_timeout` is 30 s and every write is one `BEGIN IMMEDIATE` transaction, so a
  second `lumectl` waits instead of reading half a change. A lock still held after 30 s is a dependency
  error (exit `12`).
- **Secrets.** The session cookie and a `fake` cluster's fixed token are the only credentials on disk
  (a workload's `credential_config` names files and URLs; an external account's `url` source headers
  are stored as the configuration gave them);
  the file mode is their only protection. Reusable capability tokens
  (`jobs.read`, `jobs.cancel`, `cluster.read`; built, `lumectl-send-cluster-capability`) are cached in
  process memory only (`jobs/cluster_capability.py`): on a cluster whose authority is not `fake`, the first
  request that needs one (for `jobs submit`, before the submit is sent) mints a single token for all three actions at the Capability Token Service's
  `POST /v1/cluster-capability-tokens`, as the invocation's active caller -- a signed-in user, a workload
  key account, a federated (external) account or `--access-token-file` -- and with `--cts-api-url` as the
  launch mint takes it. The caller's local state is read once before the command's event loop; a user
  token is exchanged and the token minted over `httpx`, any other caller's token obtained on a worker
  thread, so no request blocks the loop. Only a signed-in user's capability is cached: every later
  request of that process for the same cluster, dev domain and stored session reuses it until 60 s
  before its `expires_at`. Any other caller mints on every request, since nothing read without I/O tells
  one such caller from another (an access token file's contents change under the same path). A `401`
  re-obtains the caller token once (an `--access-token-file` token is never refreshed, so its refusal
  exits `15` after that one mint) and refusals exit as the launch mint's do. A `fake` profile mints nothing. A `jobs.submit` token is obtained per launch (#7989
  R6). No cookie or token reaches a log or `clusters list` output.
- **No import.** Pre-MVP, the former `session.json` and `clusters/<id>/capability-token` files are
  neither read, imported nor deleted, and their code was removed (#8438). A user signs in and recreates their clusters once.

Tables (the repository's `tab_<name>` rule; times are Unix seconds):

| Table | Column | Type | Meaning |
| --- | --- | --- | --- |
| `tab_accounts` (one row per account signed in on this machine; at most one active per dev domain, by a partial unique index on `dev_domain` where `is_active` is 1) | `account_id` | `TEXT` primary key | the `sub` of the user token `auth login` obtains through `POST /auth/user-token`, so `auth login` needs the Auth API Server's user-token route enabled in that environment (today: staging; [The route is optional](#connections)) |
| | `dev_domain` | `TEXT` | the [dev domain](#environments) `auth login` ran under; every account lookup uses the current dev domain's active account |
| | `auth_url` | `TEXT` | Auth API Server the session belongs to |
| | `display_email` | `TEXT` | the signed-in email |
| | `cookie_name`, `session_cookie` | `TEXT` | the session cookie |
| | `expires_at_unix` | `INTEGER` | credential expiry, independent of `is_active`: an active account's credential may have expired |
| | `is_active` | `INTEGER` (0 or 1) | signing in upserts the account's row and makes it the only active one for its dev domain |
| | `kind` | `TEXT`, `user`, `workload_federated` or `workload_key` (schema version 2; existing rows `user`) | what the account signed in as; a workload row's session columns are empty (`''`, `0`) |
| | `credential_config` | `TEXT` (JSON), null for a user | a workload's `cred_file` and, for an external account, its checked configuration; never a token |
| | `created_at` | `INTEGER` | first sign-in |
| `tab_clusters` (one row per direct-provider cluster; `UNIQUE(cluster_name, provider)`; not scoped to a dev domain: direct clusters are self-hosted and belong to no product environment) | `cluster_uuid` | `TEXT` primary key | canonical UUID text, generated (uuid4) by the direct `create` that inserts the row; every deploy runs under its record's `cluster_uuid`. There is no default cluster: `DEFAULT_CLUSTER_ID` and the interim default-id rules were retired in #8461 |
| | `cluster_name` | `TEXT` not null | unique per provider only; see Cluster name below |
| | `provider` | `TEXT` | `local`, `gke` or `kubeconfig`; never `lumesof` |
| | `kube_context`, `namespace` | `TEXT` | where the cluster was deployed |
| | `cluster_api_url` | `TEXT` | the URL the jobs commands use; a local cluster's is the port-forward URL its deploy prints |
| | `service_identity_authority` | `TEXT` | the authority the cluster was deployed with |
| | `provision_inputs`; `deploy_inputs` | `TEXT`; `TEXT` (JSON) | the provider's provisioning inputs (e.g. `--project-id`, `--region`, `--network-name`) and the deploy inputs (e.g. `--public-host`, `--external-host`, `--image-tag`, executor and runtime settings) `create` used, from which `delete` and `redeploy` work; never a credential: `--gcloud-access-token` and token files are passed on each call |
| | `fixed_capability_token` | `TEXT`, null | a `fake` cluster's fixed capability token; null for any other authority and until written |
| | `shape_name`; `shape_hash` | `TEXT`; `TEXT` references `tab_cluster_shapes` | written by a direct `create` (#8466); a record with a null `shape_hash` counts as untracked, so it cannot be redeployed ([cluster shapes design §4.4](../cluster/CLUSTER_SHAPES_DESIGN.md#44-selection-storage-and-rendering)) |
| | `created_at`, `deployed_at` | `INTEGER` | first record; last successful deploy, null until a deploy succeeds |
| `tab_cluster_shapes` | `shape_hash` (primary key), `name`, `canonical_document`, `created_at` | `TEXT`, `TEXT`, `TEXT`, `INTEGER` | inserted if absent, never updated ([cluster shapes design §4.5](../cluster/CLUSTER_SHAPES_DESIGN.md#45-canonical-form-and-the-shapes-table)) |

Replaced from #7802's assumptions: a `tab_sessions` holding one signed-in session, which leaves no stable account to scope
state to; `tab_cluster_capability_tokens`, a token table keyed by cluster id, whose one nullable column
the cluster row carries; a cache of `lumesof` clusters, because Cluster Manager is their authority and
`list` asks it live.

**Cluster name.** A direct `create` names its cluster by its name argument when given, else `--context`,
else the kube context the provider resolved for the deploy. A `create` whose (name, provider) is
already in `tab_clusters`, whether that deploy finished or not, is refused (exit `15`), naming
`lumectl clusters redeploy` and `lumectl clusters delete`. `create` refuses a name that parses as a
UUID (exit `10`), so no direct record's name equals a UUID. Only `create` uses this rule; `redeploy` and
`delete` find their record by [Resolution](#local-state) below. When the arguments name the cluster the
rule is checked before anything is provisioned; a name only the provider resolves is checked when
the row is inserted, before the deploy starts.

**Row before token.** A direct `create` inserts the cluster's row at its start, under the UUID it
generated, with `deployed_at` null, once the provider has answered and before the deploy's first
kubectl call; every deploy (`create` or `redeploy`) writes the fixed token on that row, as today, after the namespace and the `fake`-authority token Secret are applied and before the
manifest apply (`deploy_orchestration.py`); and a deploy that succeeds sets `deployed_at`. A create
that never completed therefore stays visible in `clusters list`.

**Resolution.** The jobs commands and `requests submit-sync` take `--cluster <name|uuid>` and
`--provider`; `clusters redeploy`, `clusters delete` and `clusters podhealth` take the same value as
their `CLUSTER` argument, and `--provider`; `redeploy` considers direct records only. Each refusal names
the cluster as its command takes it (`--cluster` or `CLUSTER`). A value
that parses as a UUID is matched against UUIDs only, any other value against names only: a direct
record's `cluster_uuid` or `cluster_name` and, when the current [dev domain](#environments) has a
usable account (active, its credential not expired), a cluster's id or name in Cluster Manager's live
list (built, #8471). The live list is Cluster Manager's clusters that are not `DELETED`: Cluster Manager
keeps a deleted cluster's row and lists it, and frees its name, so lumectl leaves it out everywhere the
list is read (resolution, `clusters list`, `delete`, the `create` read-back). A `lumesof` cluster whose
name parses as a UUID (Cluster Manager does not refuse one) is therefore reached by its id, never by that
name. Names and UUIDs are unique within a provider -- for `lumesof`, within that live list -- so
`--provider` leaves at most one candidate. Exactly one match is used. More than one fails (exit `10`)
naming each match and `--provider`. None fails (exit `11`) naming `lumectl clusters list`; when the live list was not searched for want of a
usable account, the message adds that managed clusters were not searched and why. `--provider lumesof`
on any command, and `create --provider lumesof`, with no usable account exit `15` with the sign-in
instruction, as the [connections commands](#connections) do. A live list that cannot be read while
it is to be searched fails with that error (`12`, or `15` for a refused credential), naming
`--provider <local|gke|kubeconfig>`, which searches the direct records only (built, #8471). A direct record supplies the cluster API
URL, UUID, identity authority and fixed token; a `lumesof` cluster's URL is Cluster Manager's
`cluster_api_url` (built, `edge-direct-connect-code`), and a command that needs the cluster API fails (`config.error`,
exit `11`) naming a cluster whose URL is empty: private or not reachable.
`--cluster-api-url`, then `$LUMECTL_CLUSTER_API_URL`, still override the URL. `--cluster` beside
`--cluster-id` or `--service-identity-authority` is a validation error (exit `10`) naming both flags
(`details.flags`), because the match supplies them; `clusters podhealth`'s `CLUSTER` argument beside
either is the same error naming the argument and the flag (`details` `{"argument": "CLUSTER",
"flags": ["<the flag>"]}`, e.g. `["--cluster-id"]`). A local cluster's record holds the port-forward URL its deploy
printed; running the port-forward is still the user's job.

**`clusters list`.** Direct records -- name, provider, UUID, context, cluster API URL, shape and last
deploy, a null `deployed_at` shown as a deploy that never completed -- and, when the current
[dev domain](#environments) has an active account whose credential is usable, Cluster Manager's live
list, fetched on every run and never cached (built, #8471): provider `lumesof`, name, UUID, shape,
state (Cluster Manager's observed state), cluster API URL, Cluster Manager's `cluster_api_url`
(empty for a private cluster, shown `-`; built, `edge-direct-connect-code`), and the Cloud Connection it runs on.
With an expired credential (or one the Auth API Server or Cluster Manager refuses), or with Cluster
Manager unavailable, it still lists the direct records and prints a yellow warning on stderr naming
which of the two happened, uncoloured off a TTY or under `NO_COLOR`. With no active account for the
current dev domain it lists the direct records, with a note saying managed clusters were not listed.
The JSON `data` is the list of clusters, each with its provider (`"provider": "lumesof"` with `name`,
`clusterUuid`, `clusterApiUrl`, `shapeName`, `state` and `cloudConnectionId` for a live entry), without tokens, and
`managedClusters`: `listed`, `not_signed_in`, `credential_expired` or `unavailable`.

Writers and readers; nothing else touches the store:

| Command | Writes | Reads | PR |
| --- | --- | --- | --- |
| `auth login` | after the exchange and the user token whose `sub` is the account id, upserts the account's `tab_accounts` row under the current dev domain and makes it the only active one there; nothing when either fails | | #8438 |
| `auth print-session`; the user-token source (`connections ...`, Cluster Manager calls, a capability-token mint) | | the current dev domain's active account | #8438 |
| `auth list` | | every `tab_accounts` row, without the cookie | #8547 |
| `auth login --cred-file` | after the one token that names the workload, upserts the workload account's row, with `kind` and `credential_config` and empty session columns, and makes it the only active one for the dev domain; nothing on any failure | | #8650 |
| the caller-token source (`clusters`, `connections`, `jobs submit`'s mint) | | the current dev domain's active account, by `kind`; nothing with `--access-token-file` or `--external-token` | #8650 |
| a direct `clusters create` (the only insert) | once the provider has answered, before the deploy's first kubectl call, inserts the `tab_clusters` row under a generated UUID, with `provision_inputs` and `deploy_inputs`; the fixed token, after the token Secret is applied and before the manifest apply; on success, `deployed_at`; the shape row and the cluster's shape columns | `tab_clusters`, for the name rule | one `create` #8461; shapes #8466 |
| `clusters redeploy` (the only update) | the fixed token, as any deploy; on success, `deployed_at`, and `deploy_inputs` with the overrides given | the direct record its argument resolves to, with its `deploy_inputs`; its `tab_cluster_shapes` document ([cluster shapes design §4.4](../cluster/CLUSTER_SHAPES_DESIGN.md#44-selection-storage-and-rendering)) | #8461; shapes #8466 |
| a direct `clusters delete` | after the typed or `--yolo-confirm` `<provider>:<name>` matches and the provider teardown succeeds, removes the cluster's record; nothing on a mismatch or a failed teardown | the record its argument resolves to, with its `provision_inputs` | #8449 |
| `clusters list` (new) | | `tab_clusters`, without tokens; the current dev domain's active account, for Cluster Manager's live list | #8449; `lumesof` #8471 |
| the jobs commands, `requests submit-sync` with `--cluster <name\|uuid>` | | the matched record; the current dev domain's active account, for the live list | #8449; `lumesof` #8471 |
| `jobs submit` without `--cluster` | | `fixed_capability_token` of the record whose `cluster_uuid` is `--cluster-id` | #8438 |
| `clusters create --provider lumesof` | nothing | the current dev domain's active account | #8471 |
| `clusters delete --provider lumesof` | nothing | the current dev domain's active account, for the live list its argument resolves against; after the typed or `--yolo-confirm` `<provider>:<name>` matches, Cluster Manager's delete takes the matched cluster's id; with `--wait`, the operation is followed as `clusters create` follows its own (failed `12`, past `--wait-timeout`, default 3600 s, `13`) | #8471, #8654 |

Rejected: a JSON file per kind of state (the shape #8438 replaced), which gives no transaction across kinds and a
new file format for each new kind; cluster records kept on the cluster, which `lumectl` must find
before it can reach it; a third-party ORM, which would stop the runtime importing a
standard-library-only package. Open: activating one of several stored accounts (#7989 open item 1).

## Error/Exit-Code Model
- Exit `0`: command completed successfully.
- Exit `10`: validation error.
- Exit `11`: configuration error.
- Exit `12`: dependency or environment error:
  - `dependency.error`: a cluster API that is unreachable -- the request could not be sent -- or a
    failure it or something in front of it marks retryable that applied nothing: its 503
    `UNAVAILABLE`, its 504 `DEADLINE_EXCEEDED` on a read (e.g. `jobs cancel`'s status read), or a
    proxy's 502/503/504 answering a read. The code, request ID and retryability are in `details`.
    A `jobs submit` whose submit answered with a job id reports that job even if the SDK's read
    of it afterwards fails, so neither label is given to a job that was made;
  - `dependency.outcome_unknown`: a request that was sent and not answered, which may have been
    applied; `details.retryable` is false. It covers a request not answered in time and -- for the
    mutating requests of `jobs submit` (its submit), `jobs cancel`, `jobs delete` and
    `requests submit-sync` -- a connection broken after it was sent, the gateway's 504
    `DEADLINE_EXCEEDED`, or a server error from anything in front of the gateway. A start
    (`jobs submit`'s or `jobs start`'s) whose outcome is unknown is not this error: it is followed by
    the job's status (the start-follow paragraph under `jobs start`), and only a status read that
    fails during that follow is reported as `dependency.outcome_unknown`. `jobs submit` says
    running the same command again returns the same job -- except under a token it minted, where a
    re-run mints a new token and is refused while the first job holds the app id, so it says the job
    may have been submitted and to find it with `lumectl jobs list --cluster <c>` (its app id) before
    re-running; `requests submit-sync` says the message
    may have been sent and to check before re-sending, or, with `--idempotency-key`, to re-run with
    the same key, which delivers it at most once. A read made before the mutating request
    (cancel's status read) that is not answered in time gives the generic message.
- Exit `13`: timeout.
- Exit `14`: RPC error: a refusal the cluster API answered that is not retryable (its envelope's code,
  HTTP status, request ID and retryability are in `details`), or a job it does not list.
- Exit `15`: explicit precondition failure.
- Exit `16`: internal error (`internal.error`): an exception lumectl does not map to any class
  above, a defect rather than the cluster's answer. Today it appears only as the error code of one
  `requests submit-sync --payloads-file` record; the batch itself still exits 0.
- Errors are rendered in both text and JSON forms, with machine-readable codes and optional details.

## Implementation Notes
- `lumectl` is the only supported CLI entrypoint for cluster management.
- `lumecode/actgraph/cluster` remains the single source of truth for provisioners, deployment orchestration, manifest materialization, and ordered apply.
- `lumectl/clusters` adapts parsed CLI arguments into the shared cluster request models and renders `CommandResponse` output.

## Planned future updates
Decided direction, outside this stack (post-MVP or other owners; #7989):
- **Durable detached direct create** (R2): a direct `create` records its cluster and operation, then runs
  as detached local work that survives the death of the invoking `lumectl`; survival across logout or
  reboot is not required. No mechanism is chosen.
- **Logout and revoke** (R5): the direction in [Auth](#auth), and the Auth API Server's CLI-compatible
  revocation it needs.
- **Activating one of several stored accounts** (open item 1).
- ~~**The reusable capability token's wire contract** (open item 3)~~: closed by
  [identity design §4.2](../../iam/IDENTITY_FEDERATION_DESIGN.md#42-job-capability-token-format) and
  [boundary design §10.2](../MANAGED_CLUSTER_API_BOUNDARY_DESIGN.md#102-reusable-cluster-capability).
- **Direct EKS and AKS providers** (open item 2): open, direction post-MVP; those clouds are reachable
  through `lumesof` connections meanwhile.
- **A `create-cred-config` command** that writes the `external_account` configuration of
  [Auth](#auth), as gcloud's does. Not part of the per-identity Grant change (2026-11-22).
- **An `executable` credential source** for `external_account`, which runs a command for the
  subject token. Not part of the per-identity Grant change (2026-11-22).

## Acceptance Criteria
- File exists at `lumecode/actgraph/lumectl/LUMECTL_DESIGN.md`.
- The canonical cluster surface is exactly `lumectl clusters create|redeploy|delete|list|podhealth|print-launch-command|reconcile-host-routing`
  and `lumectl clusters local status|logs|port-forward|smoke`, with the `--provider` values each command
  accepts (built, #8461, and for `lumesof` #8471; `node-pools` retired by #8459), including the
  provider table, `redeploy` for tracked direct clusters only, kubeconfig delete keeping the underlying
  cluster, `delete`'s `<provider>:<name>` confirmation and `--yolo-confirm`, and the kubeconfig warning.
- No profile-based command context is required.
- The jobs commands and `lumectl requests submit-sync` are documented with their current implemented
  behavior, against the cluster API.
- `lumectl auth login`, `lumectl auth print-session` and `lumectl auth list` are documented, including the loopback rule, the Enter fallback, and the session file; so is the decided logout and revoke direction.
- The connections surface is documented: the commands, the signed-in rule, the server derivation, `validate` versus `describe`, the setup-code classes, `setup --run`, and `delete`'s guidance.
- The registries surface is documented: the commands, the name rule, the server derivation, `create`'s checks, its synchronous `POST` and wait, `delete`'s bounded wait, the `data` shapes, and the error table.
- The operators surface is documented: the commands, the name and tag rules, the push format, the upload protocol and its recovery, `pull`'s reference, default path and verification, the `data` shapes, and the `/v2` error table.
- The design describes `lumecode/actgraph/cluster` as the implementation library behind `lumectl clusters`.
- The environment selection is documented: `LUMESOF_DEV_DOMAIN` and `--dev-domain`, the default, the
  hosts derived from it, and the explicit overrides.
- The local state is documented: the one database file and its modes, the package, schema versioning,
  the three tables, accounts per dev domain, each command's reads and writes, cluster naming, the resolution of `--cluster <name|uuid>` and the `clusters` commands' argument, its ambiguity and signed-out rules,
  `clusters list` and its warnings, concurrency, secrets, and no import.
