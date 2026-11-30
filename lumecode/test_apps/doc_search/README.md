# doc_search in your own Google Cloud project

doc_search is a chat app that crawls and indexes documentation sites and
answers questions from them ([APP_DESIGN.md](APP_DESIGN.md)). Its operators
run on a Lumesof cluster and reach Vertex AI, Cloud SQL and Cloud Storage in
your Google Cloud project through a workload Cloud Connection.
[`setup/doc_search_setup.sh`](setup/doc_search_setup.sh) makes everything that
needs, and removes it again.

## Prerequisites

- A checkout of this repository, with `bazel`, `docker`, `bash` 4.4 or newer
  and `python3` on `PATH`.
- `gcloud`, signed in as yourself (`gcloud auth login`) with Owner on the
  project, or roles that cover every step (enabling APIs, Cloud SQL, Cloud
  Storage, Artifact Registry, project IAM, service accounts and workload
  identity pools). The script grants you no IAM role (your Cloud SQL database
  user does get `cloudsqlsuperuser`, below); a refused step stops with the
  command that failed. It runs every command as the account
  `gcloud config get account` names, never Application Default Credentials.
  It refuses any account ending in `.gserviceaccount.com` (on a VM without
  `gcloud auth login`, that is the VM's attached service account) unless you
  pass `--allow-service-account`.
- `lumectl`, signed in to your Lumesof organization
  (`lumectl auth login --email <you>`), on `PATH` or named with `--lumectl`.

## Set up

```bash
lumecode/test_apps/doc_search/setup/doc_search_setup.sh up --project <project> [--region us-central1] \
    [--name doc-search] [--platform-connection <id or name>] [--with-cluster] [--out <dir>] \
    [--allow-service-account] [--chat-model <model>] [--chat-region <region or global>]
```

The chat operator uses Vertex AI's Gemini model `--chat-model` (default
`gemini-3.8-flash`) from the Vertex AI location `--chat-region`. That location
defaults to `global`, not `--region`, because Vertex AI answers 404 ("Publisher
model ... was not found or your project does not have access to it") for chat
models in some regions, `us-central1` among them, and serves them from `global`.
The embeddings (`text-embedding-005`) stay in `--region`.

`--name` is 1-24 lowercase letters, digits and hyphens, starting with a
letter.

`up` makes, in the region, with names from `--name` (default `doc-search`):

| Resource | Name |
|---|---|
| APIs | `aiplatform`, `sqladmin`, `artifactregistry`, `storage` |
| Platform Cloud Connection (hosts the cluster) | `<name>-platform`, unless `--platform-connection` names an `ACTIVE` one to reuse |
| Artifact Registry Docker repository, with the eight operators' images | `<name>` |
| Bucket (uniform bucket-level access) | `gs://<name>-<project>` |
| Cloud SQL for PostgreSQL 16 instance, IAM authentication on (an existing one is reused only if it is PostgreSQL with `cloudsql.iam_authentication=on`) | `<name>` |
| Database | `doc_search` |
| IAM database users | you (with `cloudsqlsuperuser`, so the front end can create the progress tables as you) and the workload connection's service account |
| Workload Cloud Connection (the operators' identity) | `<name>` |
| Grants to the workload connection's service account | `roles/aiplatform.user`, `roles/cloudsql.client` and `roles/cloudsql.instanceUser` on the project; `roles/storage.objectAdmin` on the bucket |
| Grant to the platform project's default compute service account, which the cluster's nodes pull images as | `roles/artifactregistry.reader` on the repository |
| Lumesof cluster, with `--with-cluster`, in the region | `<name>` |

Each connection is set up the way `lumectl connections` documents: `create`,
`setup-script`, the saved script run with `bash`, then `validate` with the
`LUMESOF-SETUP-...` line it prints. Creating the Cloud SQL instance takes ten
minutes or more; `up` waits up to 30.

Everything goes into `--out` (default `./doc-search-<project>`): the
connections' setup scripts and their output, `images.txt` (each operator's
pushed image and digest), `ledger.txt`, the front end's `doc_search.json`
and `doc_search_dag.json`, and `docker/`: the Docker config the image step
uses (mode 700), which holds the short-lived registry token from `docker
login`. Your own Docker config is never written. Since that config has no
Docker context, the image step talks to the daemon your current context names
(`docker context inspect`), unless `DOCKER_HOST` is set.

`up` checks each resource before making it and reuses what exists; it never
deletes or recreates anything. Run it again after a failure and it continues;
run it again after a code change and it pushes the new images and rewrites the
DAG. `ledger.txt` starts with the project, region and name it was written
for. Every resource gets a line in it: its kind, its identifier, its state and
the command that deletes it. A `creating` line is written before each create
and a `created` line after it, so something whose create stopped half way (an
interrupted run, a cluster create lumectl stopped waiting for) still counts as
created, also when the create failed: gcloud retries a create whose answer was
lost, so a failed create may still have made the resource.

Two `up` runs on the same project with the same `--name` (from different
`--out` directories) can each record the same resource as created, and either
one's `down` then deletes it. Give each deployment in a project its own
`--name`.

Two changes `up` makes to things it reuses are neither recorded nor undone by
`down`: your database user gets `cloudsqlsuperuser` (so the front end can
create the progress tables as you) even when the user already existed, and
each operator's `:latest` image in the repository is overwritten.

Without `--with-cluster`, the config names a cluster called `<name>`; create
it with the command `up` prints, or edit `cluster` in `doc_search.json`.

## Chat

```bash
bazel run //lumecode/test_apps/doc_search/frontend:doc_search_frontend -- --config <out>/doc_search.json
```

The first start deploys the job: it applies the progress database's
migrations as you and submits the DAG.

Type `/reset` to start over: after a second `/reset` within 30 s it cancels
the job, deletes every index and all crawl progress from the database, deletes
the app's crawled pages and shards (`indexes/` in the bucket `up` wrote to
`doc_search.json` as `storageBucket`), and deploys the job again, all as you.
`/exit` or Ctrl+D quits.

## Remove

```bash
lumecode/test_apps/doc_search/setup/doc_search_setup.sh down --project <project> [--region <region>] \
    [--name <name>] [--out <dir>]          # prints the plan
lumecode/test_apps/doc_search/setup/doc_search_setup.sh down --project <project> [--region <region>] \
    [--name <name>] [--out <dir>] --yes    # deletes
```

Pass the `--project`, `--region`, `--name` and `--out` values `up` was run with.

`down` deletes only what the ledger says `up` created, newest first, and
never touches anything `up` reused. Without `--yes` it prints what it would
delete and changes nothing. A database, user, image or grant that goes with
an instance, repository or bucket `up` created is deleted with it. Something
already gone (deleted by hand, or by a delete that stopped waiting) is marked
deleted; any other failure stops `down`, and running it again continues. The
APIs stay enabled.

`down` refuses a ledger written for another `--project`, `--region` or
`--name`. It also refuses to delete a connection while a Lumesof cluster runs
on it, such as a cluster you created yourself with the command `up` printed:
it names the clusters and the command that deletes them, and deletes nothing.
Delete them first (this also ends the doc_search job running on them), then run
`down` again. It needs a `lumectl` whose `clusters list` reports each
cluster's connection, and Cluster Manager answering.

`lumectl connections delete` removes a connection from Lumesof only; it
changes nothing in your project. So for each connection `up` created, `down`
also removes the project role bindings of the service account the setup
script generated for it, then deletes that account. The workload identity
pool `lumesof-connections` and its provider `lumesof-oidc` stay: other
connections in the project may use them. A connection whose service account
was your own (source `CUSTOMER`) keeps it.

Cloud SQL does not let a deleted instance's name be reused for up to a week;
pass another `--name` to set up again sooner.
