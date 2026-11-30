#!/usr/bin/env bash
# Sets up (up) or removes (down) what the doc_search app needs in your own
# Google Cloud project: the APIs, a Cloud SQL instance with the progress
# database and its IAM database users, a bucket, an Artifact Registry
# repository with the operators' images, a platform and a workload Cloud
# Connection, the workload connection's grants, optionally a managed cluster,
# and the front end's config and DAG. See ../README.md.
#
#   doc_search_setup.sh up|down --project P [--region us-central1] [--name doc-search]
#       [--platform-connection <id or name>] [--with-cluster] [--out DIR] [--lumectl PATH]
#       [--allow-service-account] [--chat-model MODEL] [--chat-region REGION] [--yes]
#
# `up` checks each resource first and reuses what exists; it never deletes or
# recreates. <out>/ledger.txt starts with the project, region and name it was
# written for, then gets one line per resource: its kind, its identifier, its
# state and the command that deletes it. A `creating` line goes in before every
# create and a `created` line after it, so a create that stopped half way still
# counts as created. Re-running `up` after a failure continues where it stopped.
# Two changes to reused things are neither recorded nor undone: the caller's
# database user gets `cloudsqlsuperuser` even when it already existed, and each
# operator's `:latest` image is overwritten.
#
# `down` deletes only what the ledger says `up` created, newest first, and
# never touches what was reused. It prints the plan and acts only with --yes;
# it refuses a ledger written for another project, region or name, and refuses
# to delete a connection a cluster still runs on. A resource already gone is
# marked deleted. The APIs stay enabled.
#
# Everything runs as gcloud's account (`gcloud config get account`), pinned for
# the whole run; never Application Default Credentials. A service account is
# refused unless --allow-service-account says it is meant. The script grants the
# caller no IAM role: a refused step stops with the command that failed.

set -euo pipefail

readonly OPERATORS=(chat index_tool status_tool search_tool frontier fetch extract embed)
readonly APIS=(aiplatform.googleapis.com sqladmin.googleapis.com artifactregistry.googleapis.com storage.googleapis.com)
readonly DATABASE=doc_search
readonly WORKLOAD_PROJECT_ROLES=(roles/aiplatform.user roles/cloudsql.client roles/cloudsql.instanceUser)
readonly BUCKET_ROLE=roles/storage.objectAdmin
readonly REPO_READER_ROLE=roles/artifactregistry.reader
# Cloud SQL create takes 10+ minutes; a managed cluster's create has lumectl's own bound.
readonly INSTANCE_WAIT_SECONDS="${DOC_SEARCH_SETUP_INSTANCE_WAIT_SECONDS:-1800}"
readonly POLL_SECONDS="${DOC_SEARCH_SETUP_POLL_SECONDS:-20}"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)"

COMMAND=""
PROJECT=""
REGION="us-central1"
NAME="doc-search"
PLATFORM_CONNECTION=""
WITH_CLUSTER=0
OUT=""
LUMECTL="lumectl"
YES=0
# chat's Gemini model and Vertex AI location; empty takes write_app_config's
# defaults (gemini-3.8-flash, from global).
CHAT_MODEL=""
CHAT_REGION=""
ALLOW_SERVICE_ACCOUNT=0

# The not-found answers of gcloud's describes and deletes; nothing else counts as absent.
# Each is gcloud's own text (Google Cloud SDK 591): the HTTP 404 forms
# (`api_lib/util/exceptions.py`: `<STATUS>: <message>`, else `HTTPError 404`, or
# the reason `Not Found`), Cloud Storage's URL that expanded to nothing
# (`command_lib/storage/name_expansion.py`: `The following URLs matched no objects
# or files`), Artifact Registry's image (`command_lib/artifacts/docker_util.py`:
# `Image not found.`) and IAM's missing binding (`command_lib/iam/iam_util.py`:
# `Policy binding(s) with the specified principal ...`). Cloud SQL's `There was no
# instance found at ... or you are not authorized` is its 403, not a 404, and is
# not here. Cloud Storage's `gs://<name> not found: 404.` (`api_lib/storage/
# errors.py`) is the same for an object as for a bucket, so it is matched only for
# the exact bucket a command names (`bucketNotFound`).
readonly GCLOUD_NOT_FOUND='NOT_FOUND|was not found|does not exist|HTTPError 404|Not Found|matched no objects or files|^ERROR: \([^)]*\) Image not found\.|[Pp]olicy bindings? with the specified principal'

say() {
  printf 'doc_search_setup: %s\n' "$*" >&2
}

fail() {
  say "error: $*"
  exit 1
}

usage() {
  cat >&2 <<'EOF'
usage: doc_search_setup.sh up|down --project P [--region us-central1] [--name doc-search]
           [--platform-connection <id or name>] [--with-cluster] [--out DIR] [--lumectl PATH]
           [--allow-service-account] [--chat-model MODEL] [--chat-region REGION] [--yes]

  up    make (or reuse) what the app needs and write the front end's config
  down  delete what up created, as recorded in <out>/ledger.txt (needs --yes to act)
EOF
  exit 2
}

parseArgs() {
  [[ $# -ge 1 ]] || usage
  COMMAND="$1"
  shift
  [[ "${COMMAND}" == up || "${COMMAND}" == down ]] || usage
  while [[ $# -gt 0 ]]; do
    local flag="$1" value=""
    if [[ "${flag}" == --*=* ]]; then
      value="${flag#*=}"
      flag="${flag%%=*}"
      shift
    else
      shift
      case "${flag}" in
        --project | --region | --name | --platform-connection | --out | --lumectl | --chat-model | --chat-region)
          [[ $# -ge 1 ]] || fail "${flag} needs a value"
          value="$1"
          shift
          ;;
      esac
    fi
    case "${flag}" in
      --project) PROJECT="${value}" ;;
      --region) REGION="${value}" ;;
      --name) NAME="${value}" ;;
      --platform-connection) PLATFORM_CONNECTION="${value}" ;;
      --out) OUT="${value}" ;;
      --lumectl) LUMECTL="${value}" ;;
      --chat-model) CHAT_MODEL="${value}" ;;
      --chat-region) CHAT_REGION="${value}" ;;
      --with-cluster) WITH_CLUSTER=1 ;;
      --allow-service-account) ALLOW_SERVICE_ACCOUNT=1 ;;
      --yes) YES=1 ;;
      -h | --help) usage ;;
      *) fail "unknown flag ${flag}" ;;
    esac
  done
  [[ -n "${PROJECT}" ]] || fail "--project is required"
  # The name goes into resource names (the bucket is <name>-<project>, at most
  # 63 characters) and into the ledger's space-separated fields.
  [[ "${PROJECT}" =~ ^[a-z][a-z0-9-]{4,28}[a-z0-9]$ ]] || fail "--project ${PROJECT} is not a project id"
  [[ "${NAME}" =~ ^[a-z]([a-z0-9-]{0,22}[a-z0-9])?$ ]] ||
    fail "--name ${NAME} must be 1-24 lowercase letters, digits or hyphens, starting with a letter"
  [[ "${REGION}" =~ ^[a-z]+-[a-z]+[0-9]+$ ]] || fail "--region ${REGION} is not a region such as us-central1"
  [[ -z "${CHAT_REGION}" || "${CHAT_REGION}" == global || "${CHAT_REGION}" =~ ^[a-z]+-[a-z]+[0-9]+$ ]] ||
    fail "--chat-region ${CHAT_REGION} is neither global nor a region such as us-central1"
  [[ -z "${CHAT_MODEL}" || "${CHAT_MODEL}" =~ ^[a-z0-9][a-z0-9.-]*$ ]] ||
    fail "--chat-model ${CHAT_MODEL} is not a model id"
  [[ -n "${OUT}" ]] || OUT="./doc-search-${PROJECT}"
  mkdir -p "${OUT}"
  OUT="$(cd "${OUT}" && pwd)"
  LEDGER="${OUT}/ledger.txt"
  INSTANCE="${NAME}"
  BUCKET="gs://${NAME}-${PROJECT}"
  REPO="${NAME}"
  WORKLOAD_CONNECTION="${NAME}"
  CLUSTER="${NAME}"
  REGISTRY="${REGION}-docker.pkg.dev"
}

# -- running commands -------------------------------------------------------

quoted() {
  local text
  printf -v text '%q ' "$@"
  printf '%s' "${text% }"
}

refused() {
  local status="$1"
  shift
  say "this command failed (exit ${status}): $(quoted "$@")"
  say "if it was refused, the account ${CALLER:-gcloud is signed in as} needs permission for it in project" \
    "${PROJECT} (Owner, or the specific role the error names); this script grants the caller nothing."
  exit 1
}

# Runs a command, its stdout to ours; stops naming it when it fails.
run() {
  say "+ $(quoted "$@")"
  local status=0
  "$@" || status=$?
  [[ ${status} -eq 0 ]] || refused "${status}" "$@"
}

# bucketNotFound gs://NAME: Cloud Storage's 404 for that bucket, as an extended
# regex. It does not match `gs://NAME/<object> not found: 404.`, an object's. A
# bucket name holds only lowercase letters, digits, `-`, `_` and `.`; the dots
# are escaped.
bucketNotFound() {
  printf '%s not found: 404\\.' "${1//./\\.}"
}

# A describe: returns 0 when the resource exists, 1 when it does not (gcloud's
# not-found text, or NOT_FOUND_EXTRA's); any other failure stops the script. Never call it in a command substitution, where the
# stop would only end the subshell.
probe() {
  local errFile status=0
  errFile="$(mktemp)"
  "$@" >/dev/null 2>"${errFile}" || status=$?
  if [[ ${status} -eq 0 ]]; then
    rm -f "${errFile}"
    return 0
  fi
  if grep -qE "${GCLOUD_NOT_FOUND}${NOT_FOUND_EXTRA:+|${NOT_FOUND_EXTRA}}" "${errFile}"; then
    rm -f "${errFile}"
    return 1
  fi
  cat "${errFile}" >&2
  rm -f "${errFile}"
  refused "${status}" "$@"
}

# -- the ledger --------------------------------------------------------------
#
# A header line (`#` project region name), then one tab-separated line per
# event: kind, identifier, creating|created|reused|deleted, and the command that
# deletes it. Since a resource's last `deleted` line, it is `created` if any line
# says `creating` or `created`, else `reused` if one says so; a rerun of `up`
# never turns something it created into something reused.

ledgerHeader() {
  printf '#\tproject=%s\tregion=%s\tname=%s' "${PROJECT}" "${REGION}" "${NAME}"
}

# Refuses a ledger written for another project, region or name; `up` starts a new one.
checkLedger() {
  if [[ ! -f "${LEDGER}" ]]; then
    [[ "${COMMAND}" == up ]] || fail "no ledger at ${LEDGER}: nothing recorded, nothing to delete"
    ledgerHeader >"${LEDGER}"
    printf '\n' >>"${LEDGER}"
    return 0
  fi
  local header written tab=$'\t'
  header="$(head -n 1 "${LEDGER}")"
  # A variable, not $'...' inside the expansion: bash 5.1 (Ubuntu 22.04) does
  # not expand $'...' within a double-quoted ${...#...}.
  written="${header#"#${tab}"}"
  [[ "${header}" == "$(ledgerHeader)" ]] ||
    fail "${LEDGER} was written for ${written//"${tab}"/ }, not project=${PROJECT} region=${REGION} name=${NAME};" \
      "pass the --project, --region and --name it was written with"
}

# ledgerFinal KIND ID: created, creating (a create with no outcome yet), reused, or nothing.
ledgerFinal() {
  awk -F'\t' -v kind="$1" -v id="$2" '
    /^#/ { next }
    $1 == kind && $2 == id {
      if ($3 == "deleted") { created = 0; creating = 0; reused = 0 }
      else if ($3 == "created") { created = 1 }
      else if ($3 == "creating") { creating = 1 }
      else if ($3 == "reused") { reused = 1 }
    }
    END { print (created ? "created" : creating ? "creating" : reused ? "reused" : "") }' "${LEDGER}"
}

# ledgerStatus KIND ID: created (a `creating` line counts) or reused or nothing.
ledgerStatus() {
  local final
  final="$(ledgerFinal "$1" "$2")"
  [[ "${final}" == creating ]] && final=created
  printf '%s\n' "${final}"
}

appendLedger() {
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" "$3" "$(deleteCommand "$1" "$2")" >>"${LEDGER}"
}

# beginCreate KIND ID: the intent line, written before the create runs.
beginCreate() {
  appendLedger "$1" "$2" creating
}

# runCreate KIND ID CMD...: the intent line, then the create, as `run` runs it.
# The `creating` line always stays: a failed create may still have applied (gcloud
# retries a create whose answer was lost), so up and down count it as created.
# With REFUSAL_MATCH and REFUSAL_HINT set, a refusal whose stderr matches
# REFUSAL_MATCH also says REFUSAL_HINT.
runCreate() {
  local kind="$1" id="$2" errFile status=0
  shift 2
  beginCreate "${kind}" "${id}"
  say "+ $(quoted "$@")"
  errFile="$(mktemp)"
  # stdout stays stdout; stderr is shown as it comes (a cluster create reports
  # its progress there) and kept for the hint.
  set +e
  {
    "$@" 2>&1 1>&3 3>&- | tee "${errFile}" >&2
    status=${PIPESTATUS[0]}
  } 3>&1
  set -e
  if [[ ${status} -ne 0 && -n "${REFUSAL_MATCH:-}" ]] && grep -qE "${REFUSAL_MATCH}" "${errFile}"; then
    say "${REFUSAL_HINT}"
  fi
  rm -f "${errFile}"
  [[ ${status} -eq 0 ]] || refused "${status}" "$@"
}

# record KIND ID created|reused: says what happened and records it. A resource
# with a `creating` line that exists now is `created`; `created` is never
# turned into `reused`; a `reused` resource that up had to make again is `created`.
record() {
  local kind="$1" id="$2" status="$3" final
  final="$(ledgerFinal "${kind}" "${id}")"
  case "${final}:${status}" in
    created:reused) say "reused ${kind} ${id} (created by an earlier up)" ;;
    created:created) say "created ${kind} ${id} (again; the ledger already has it as created)" ;;
    creating:created | reused:created | :created)
      say "created ${kind} ${id}"
      appendLedger "${kind}" "${id}" created
      ;;
    creating:reused)
      say "created ${kind} ${id} (an earlier up's create finished)"
      appendLedger "${kind}" "${id}" created
      ;;
    reused:reused) say "reused ${kind} ${id}" ;;
    :reused)
      say "reused ${kind} ${id}"
      appendLedger "${kind}" "${id}" reused
      ;;
    *) fail "cannot record ${kind} ${id} as ${status}" ;;
  esac
}

# -- JSON --------------------------------------------------------------------

# lumectl's `--output json` envelope on stdin: the connection whose id or
# display name is $1, as id, display name, status, purpose, project id,
# service account email, its source and project number, separated by `|` (not
# a tab: `read` would merge the tabs around an empty field).
connectionFields() {
  python3 -c '
import json, sys
want = sys.argv[1]
for item in json.load(sys.stdin)["data"]["connections"]:
    if want in (item.get("id"), item.get("display_name")):
        print("|".join(str(item.get(key) or "") for key in (
            "id", "display_name", "status", "purpose", "project_id",
            "service_account_email", "service_account_source", "project_number")))
        break
' "$1"
}

# `lumectl --output json connections describe` on stdin, as a one-entry list.
describeAsList() {
  python3 -c 'import json, sys; print(json.dumps({"data": {"connections": [json.load(sys.stdin)["data"]]}}))'
}

# An IAM policy (JSON) on stdin: exit 0 when $1 (role) binds $2 (member) unconditionally.
policyBinds() {
  python3 -c '
import json, sys
role, member = sys.argv[1], sys.argv[2]
text = sys.stdin.read().strip()
policy = json.loads(text) if text else {}
bound = any(
    binding.get("role") == role and member in binding.get("members", []) and not binding.get("condition")
    for binding in policy.get("bindings", [])
)
sys.exit(0 if bound else 1)
' "$1" "$2"
}

# Sets CLUSTERS_JSON to `lumectl --output json clusters list`, and stops unless
# Cluster Manager's clusters were listed: a list without them says nothing about
# which clusters exist (not signed in, an expired credential, Cluster Manager down).
listClusters() {
  local managed
  CLUSTERS_JSON="$(run "${LUMECTL}" --output json clusters list)"
  managed="$(python3 -c 'import json, sys; print(json.load(sys.stdin)["data"].get("managedClusters", ""))' \
    <<<"${CLUSTERS_JSON}")"
  [[ "${managed}" == listed ]] ||
    fail "lumectl clusters list did not list Cluster Manager's clusters (managedClusters=${managed:-absent});" \
      "sign in with lumectl auth login, or retry when Cluster Manager answers"
}

# clusterNamed NAME: exit 0 when CLUSTERS_JSON has a lumesof cluster named NAME.
clusterNamed() {
  python3 -c '
import json, sys
name = sys.argv[1]
clusters = json.load(sys.stdin)["data"]["clusters"]
sys.exit(0 if any(c.get("name") == name and c.get("provider") == "lumesof" for c in clusters) else 1)
' "$1" <<<"${CLUSTERS_JSON}"
}

# clustersOn ID...: the name of each lumesof cluster in CLUSTERS_JSON that runs
# on one of these connections, one per line. Stops when lumectl does not say
# which connection a cluster runs on, rather than assume none does.
clustersOn() {
  local found status=0
  found="$(python3 -c '
import json, sys
ids = set(sys.argv[1:])
clusters = [c for c in json.load(sys.stdin)["data"]["clusters"] if c.get("provider") == "lumesof"]
if any("cloudConnectionId" not in c for c in clusters):
    sys.exit(4)
for c in clusters:
    if c["cloudConnectionId"] in ids:
        print(c["name"])
' "$@" <<<"${CLUSTERS_JSON}")" || status=$?
  [[ ${status} -ne 4 ]] || fail "this lumectl does not report cluster connections; upgrade lumectl"
  [[ ${status} -eq 0 ]] || fail "could not read lumectl clusters list's output"
  printf '%s' "${found}"
}

# The id of the connection named $1, or nothing when the organization has none of that name.
connectionIdNamed() {
  local listing
  listing="$(run "${LUMECTL}" --output json connections list)"
  connectionFields "$1" <<<"${listing}" | cut -d'|' -f1
}

# instanceUsable: a reused instance's describe JSON on stdin; exit 0 when it is
# PostgreSQL with IAM database authentication on.
instanceUsable() {
  python3 -c '
import json, sys
instance = json.load(sys.stdin)
flags = {f.get("name"): f.get("value") for f in instance.get("settings", {}).get("databaseFlags", [])}
ok = instance.get("databaseVersion", "").startswith("POSTGRES") and flags.get("cloudsql.iam_authentication") == "on"
sys.exit(0 if ok else 1)
'
}

# A project IAM policy (JSON) on stdin: each role that binds member $1, one per line.
rolesOf() {
  python3 -c '
import json, sys
member = sys.argv[1]
for binding in json.load(sys.stdin).get("bindings", []):
    if member in binding.get("members", []):
        print(binding["role"])
' "$1"
}

# -- the caller ----------------------------------------------------------------

resolveCaller() {
  for tool in gcloud "${LUMECTL}" python3; do
    command -v "${tool}" >/dev/null 2>&1 || fail "${tool} is not on PATH"
  done
  CALLER="$(gcloud config get account 2>/dev/null || true)"
  [[ -n "${CALLER}" && "${CALLER}" != "(unset)" ]] || fail "gcloud has no account; run: gcloud auth login"
  # On a VM with no `gcloud auth login`, gcloud's account is the VM's attached
  # service account: never act as it by accident.
  if [[ "${CALLER}" == *.gserviceaccount.com && ${ALLOW_SERVICE_ACCOUNT} -ne 1 ]]; then
    fail "gcloud's account is ${CALLER}, a service account; sign in as yourself (gcloud auth login)," \
      "or pass --allow-service-account to run as it"
  fi
  # Every gcloud below, the connection setup scripts' included, runs as this account.
  export CLOUDSDK_CORE_ACCOUNT="${CALLER}"
  if [[ "${CALLER}" == *.gserviceaccount.com ]]; then
    CALLER_DB_USER="${CALLER%.gserviceaccount.com}"
    CALLER_DB_TYPE=cloud_iam_service_account
  else
    CALLER_DB_USER="${CALLER}"
    CALLER_DB_TYPE=cloud_iam_user
  fi
  say "running as ${CALLER} in project ${PROJECT}, region ${REGION}; recording in ${LEDGER}"
}

# -- up ------------------------------------------------------------------------

ensureApis() {
  local enabled missing=() api
  enabled="$(run gcloud services list --enabled --project "${PROJECT}" --format='value(config.name)')"
  for api in "${APIS[@]}"; do
    if grep -qxF "${api}" <<<"${enabled}"; then
      record api "${api}" reused
    else
      missing+=("${api}")
    fi
  done
  if [[ ${#missing[@]} -gt 0 ]]; then
    for api in "${missing[@]}"; do
      beginCreate api "${api}"
    done
    run gcloud services enable "${missing[@]}" --project "${PROJECT}"
    for api in "${missing[@]}"; do
      record api "${api}" created
    done
  fi
}

# ensureConnection NAME platform|workload: sets CONNECTION_ID, CONNECTION_SA,
# CONNECTION_PROJECT_NUMBER. Creates the connection when absent, and runs its
# setup script and validates it while it is not ACTIVE.
ensureConnection() {
  local name="$1" purpose="$2" upperPurpose listing fields
  local id displayName status actualPurpose projectId sa saSource projectNumber
  upperPurpose="$(tr '[:lower:]' '[:upper:]' <<<"${purpose}")"
  listing="$(run "${LUMECTL}" --output json connections list)"
  fields="$(connectionFields "${name}" <<<"${listing}")"
  if [[ -z "${fields}" ]]; then
    # Connection Gateway refuses a PLATFORM connection when the project already
    # has one (under any name) or the name is taken; a WORKLOAD connection only
    # when its name is taken (`cloud_connection_service.py`,
    # `duplicateConnectionMessage`). The list above did not have the name, so a
    # WORKLOAD refusal means another run with the same --name made it meanwhile.
    local hint
    if [[ "${purpose}" == platform ]]; then
      hint="connection ${name} was refused as existing: project ${PROJECT} may already have a PLATFORM"
      hint+=" connection under another name; pass --platform-connection <id or name> to use it"
    else
      hint="connection name ${name} is already taken, likely by another up with the same --name;"
      hint+=" use a distinct --name"
    fi
    REFUSAL_MATCH="already exists" REFUSAL_HINT="${hint}" runCreate connection "${name}" \
      "${LUMECTL}" connections create --gcp-project "${PROJECT}" --purpose "${purpose}" -- "${name}" >&2
    record connection "${name}" created
  else
    IFS='|' read -r id displayName status actualPurpose projectId sa saSource projectNumber <<<"${fields}"
    [[ "${actualPurpose}" == "${upperPurpose}" ]] ||
      fail "connection ${name} is a ${actualPurpose} connection, not ${upperPurpose}; pass another --name"
    [[ "${projectId}" == "${PROJECT}" ]] ||
      fail "connection ${name} is for project ${projectId}, not ${PROJECT}; pass another --name"
    record connection "${name}" reused
  fi
  fields="$(run "${LUMECTL}" --output json connections describe -- "${name}" | describeAsList | connectionFields "${name}")"
  IFS='|' read -r id displayName status actualPurpose projectId sa saSource projectNumber <<<"${fields}"
  if [[ "${status}" != ACTIVE ]]; then
    local script="${OUT}/lumesof-setup-${name}.sh" log="${OUT}/lumesof-setup-${name}.log" code
    run "${LUMECTL}" connections setup-script -o "${script}" -- "${name}" >&2
    say "+ bash ${script}"
    # The script prints its setup line last, also when it fails: validation says why.
    bash "${script}" </dev/null 2>&1 | tee "${log}" >&2 || true
    code="$(grep -E '^LUMESOF-SETUP-' "${log}" | tail -n 1 || true)"
    [[ -n "${code}" ]] || fail "the setup script ${script} printed no LUMESOF-SETUP line; see ${log}"
    run "${LUMECTL}" connections validate --setup-code "${code}" -- "${name}" >&2
    fields="$(run "${LUMECTL}" --output json connections describe -- "${name}" | describeAsList | connectionFields "${name}")"
    IFS='|' read -r id displayName status actualPurpose projectId sa saSource projectNumber <<<"${fields}"
    [[ "${status}" == ACTIVE ]] || fail "connection ${name} is ${status} after validation, not ACTIVE"
  fi
  [[ -n "${sa}" ]] || fail "connection ${name} names no service account"
  # The setup script made a GENERATED account for this connection; `lumectl
  # connections delete` leaves it and its grants in the project. A CUSTOMER
  # account is the user's own and is never deleted.
  if [[ -n "$(ledgerFinal service-account "${sa}")" ]]; then
    record service-account "${sa}" reused
  elif [[ "$(ledgerStatus connection "${name}")" == created && "${saSource}" == GENERATED ]]; then
    record service-account "${sa}" created
  else
    record service-account "${sa}" reused
  fi
  CONNECTION_ID="${id}"
  CONNECTION_SA="${sa}"
  CONNECTION_PROJECT_NUMBER="${projectNumber}"
  CONNECTION_PROJECT="${projectId}"
}

ensurePlatformConnection() {
  local listing fields id displayName status purpose rest
  if [[ -n "${PLATFORM_CONNECTION}" ]]; then
    listing="$(run "${LUMECTL}" --output json connections list)"
    fields="$(connectionFields "${PLATFORM_CONNECTION}" <<<"${listing}")"
    [[ -n "${fields}" ]] || fail "no connection ${PLATFORM_CONNECTION} (lumectl connections list)"
    IFS='|' read -r id displayName status purpose rest <<<"${fields}"
    [[ "${purpose}" == PLATFORM ]] || fail "connection ${PLATFORM_CONNECTION} is ${purpose}, not PLATFORM"
    [[ "${status}" == ACTIVE ]] || fail "connection ${PLATFORM_CONNECTION} is ${status}, not ACTIVE"
    record connection "${displayName}" reused
    fields="$(run "${LUMECTL}" --output json connections describe -- "${displayName}" | describeAsList |
      connectionFields "${displayName}")"
    IFS='|' read -r PLATFORM_ID _ _ _ PLATFORM_PROJECT _ _ PLATFORM_PROJECT_NUMBER <<<"${fields}"
    return 0
  fi
  ensureConnection "${NAME}-platform" platform
  PLATFORM_ID="${CONNECTION_ID}"
  PLATFORM_PROJECT="${CONNECTION_PROJECT}"
  PLATFORM_PROJECT_NUMBER="${CONNECTION_PROJECT_NUMBER}"
}

ensureRepo() {
  if probe gcloud artifacts repositories describe "${REPO}" --location "${REGION}" --project "${PROJECT}" \
    --format='value(name)'; then
    record repository "${REGION}/${REPO}" reused
  else
    runCreate repository "${REGION}/${REPO}" \
      gcloud artifacts repositories create "${REPO}" --repository-format docker --location "${REGION}" \
      --project "${PROJECT}"
    record repository "${REGION}/${REPO}" created
  fi
}

ensureBucket() {
  if NOT_FOUND_EXTRA="$(bucketNotFound "${BUCKET}")" \
    probe gcloud storage buckets describe "${BUCKET}" --project "${PROJECT}" --format='value(name)'; then
    record bucket "${BUCKET}" reused
  else
    runCreate bucket "${BUCKET}" \
      gcloud storage buckets create "${BUCKET}" --project "${PROJECT}" --location "${REGION}" \
      --uniform-bucket-level-access
    record bucket "${BUCKET}" created
  fi
}

ensureInstance() {
  local state deadline described
  if probe gcloud sql instances describe "${INSTANCE}" --project "${PROJECT}" --format='value(state)'; then
    if [[ "$(ledgerStatus sql-instance "${INSTANCE}")" != created ]]; then
      described="$(run gcloud sql instances describe "${INSTANCE}" --project "${PROJECT}" --format=json)"
      instanceUsable <<<"${described}" ||
        fail "Cloud SQL instance ${INSTANCE} exists but is not PostgreSQL with cloudsql.iam_authentication=on;" \
          "pass another --name"
    fi
    record sql-instance "${INSTANCE}" reused
  else
    runCreate sql-instance "${INSTANCE}" \
      gcloud sql instances create "${INSTANCE}" --project "${PROJECT}" --database-version POSTGRES_16 \
      --edition ENTERPRISE --tier db-custom-1-3840 --storage-size 10 \
      --database-flags cloudsql.iam_authentication=on --no-backup --region "${REGION}" --async
    record sql-instance "${INSTANCE}" created
  fi
  deadline=$((SECONDS + INSTANCE_WAIT_SECONDS))
  while true; do
    state="$(run gcloud sql instances describe "${INSTANCE}" --project "${PROJECT}" --format='value(state)')"
    case "${state}" in
      RUNNABLE) break ;;
      PENDING_CREATE) ;;
      *) fail "Cloud SQL instance ${INSTANCE} is ${state}, not RUNNABLE" ;;
    esac
    [[ ${SECONDS} -lt ${deadline} ]] ||
      fail "Cloud SQL instance ${INSTANCE} is still ${state} after ${INSTANCE_WAIT_SECONDS}s; run up again to keep waiting"
    say "Cloud SQL instance ${INSTANCE} is ${state}; waiting"
    sleep "${POLL_SECONDS}"
  done
  INSTANCE_CONNECTION_NAME="$(run gcloud sql instances describe "${INSTANCE}" --project "${PROJECT}" \
    --format='value(connectionName)')"
}

ensureDatabase() {
  if probe gcloud sql databases describe "${DATABASE}" --instance "${INSTANCE}" --project "${PROJECT}" \
    --format='value(name)'; then
    record sql-database "${INSTANCE}/${DATABASE}" reused
  else
    runCreate sql-database "${INSTANCE}/${DATABASE}" \
      gcloud sql databases create "${DATABASE}" --instance "${INSTANCE}" --project "${PROJECT}"
    record sql-database "${INSTANCE}/${DATABASE}" created
  fi
}

# ensureDbUser NAME TYPE
ensureDbUser() {
  local user="$1" type="$2" users
  users="$(run gcloud sql users list --instance "${INSTANCE}" --project "${PROJECT}" --format='value(name)')"
  if grep -qxF "${user}" <<<"${users}"; then
    record sql-user "${INSTANCE}/${user}" reused
  else
    runCreate sql-user "${INSTANCE}/${user}" \
      gcloud sql users create "${user}" --instance "${INSTANCE}" --type "${type}" --project "${PROJECT}"
    record sql-user "${INSTANCE}/${user}" created
  fi
}

ensureCallerDbUser() {
  ensureDbUser "${CALLER_DB_USER}" "${CALLER_DB_TYPE}"
  # The front end migrates the progress database as the caller, who must be
  # able to create tables in schema public. No postgres password anywhere. On a
  # user that already existed this is not recorded, and down does not undo it.
  run gcloud sql users assign-roles "${CALLER_DB_USER}" --instance "${INSTANCE}" --type "${CALLER_DB_TYPE}" \
    --database-roles cloudsqlsuperuser --project "${PROJECT}"
}

ensureWorkloadConnection() {
  ensureConnection "${WORKLOAD_CONNECTION}" workload
  WORKLOAD_ID="${CONNECTION_ID}"
  WORKLOAD_SA="${CONNECTION_SA}"
  WORKLOAD_DB_USER="${WORKLOAD_SA%.gserviceaccount.com}"
  ensureDbUser "${WORKLOAD_DB_USER}" cloud_iam_service_account
}

ensureGrants() {
  local member="serviceAccount:${WORKLOAD_SA}" role policy puller
  policy="$(run gcloud projects get-iam-policy "${PROJECT}" --format=json)"
  for role in "${WORKLOAD_PROJECT_ROLES[@]}"; do
    if policyBinds "${role}" "${member}" <<<"${policy}"; then
      record project-grant "${role} ${member}" reused
    else
      runCreate project-grant "${role} ${member}" \
        gcloud projects add-iam-policy-binding "${PROJECT}" --member "${member}" --role "${role}" \
        --condition=None >/dev/null
      record project-grant "${role} ${member}" created
    fi
  done
  policy="$(run gcloud storage buckets get-iam-policy "${BUCKET}" --format=json)"
  if policyBinds "${BUCKET_ROLE}" "${member}" <<<"${policy}"; then
    record bucket-grant "${BUCKET} ${BUCKET_ROLE} ${member}" reused
  else
    runCreate bucket-grant "${BUCKET} ${BUCKET_ROLE} ${member}" \
      gcloud storage buckets add-iam-policy-binding "${BUCKET}" --member "${member}" --role "${BUCKET_ROLE}" \
      >/dev/null
    record bucket-grant "${BUCKET} ${BUCKET_ROLE} ${member}" created
  fi
  # The managed cluster's GKE nodes pull as the platform project's default
  # compute service account.
  [[ -n "${PLATFORM_PROJECT_NUMBER}" ]] ||
    fail "the platform connection ${PLATFORM_ID} reports no project number for project ${PLATFORM_PROJECT};" \
      "validate it again (lumectl connections validate), then rerun up"
  puller="serviceAccount:${PLATFORM_PROJECT_NUMBER}-compute@developer.gserviceaccount.com"
  policy="$(run gcloud artifacts repositories get-iam-policy "${REPO}" --location "${REGION}" \
    --project "${PROJECT}" --format=json)"
  if policyBinds "${REPO_READER_ROLE}" "${puller}" <<<"${policy}"; then
    record repository-grant "${REGION}/${REPO} ${REPO_READER_ROLE} ${puller}" reused
  else
    runCreate repository-grant "${REGION}/${REPO} ${REPO_READER_ROLE} ${puller}" \
      gcloud artifacts repositories add-iam-policy-binding "${REPO}" --location "${REGION}" \
      --project "${PROJECT}" --member "${puller}" --role "${REPO_READER_ROLE}" >/dev/null
    record repository-grant "${REGION}/${REPO} ${REPO_READER_ROLE} ${puller}" created
  fi
}

# Builds, loads and pushes each operator's image; writes <out>/images.txt.
pushImages() {
  local op dagName url loaded imageId pushed digest existed endpoint
  for tool in docker bazel; do
    command -v "${tool}" >/dev/null 2>&1 || fail "${tool} is not on PATH"
  done
  # Docker keeps the login's registry token in its config directory. The run
  # never writes the user's own (it may be read-only, and is not ours): the image
  # step uses <out>/docker for the login, the loads, the tags and the pushes. A
  # fresh config has no current context, so the daemon the user's context names
  # is kept as DOCKER_HOST, unless DOCKER_HOST already says which.
  if [[ -z "${DOCKER_HOST:-}" ]]; then
    endpoint="$(docker context inspect --format '{{.Endpoints.docker.Host}}' 2>/dev/null || true)"
    if [[ -n "${endpoint}" ]]; then
      local -x DOCKER_HOST="${endpoint}"
      say "using the Docker daemon at ${DOCKER_HOST} (the current docker context)"
    fi
  fi
  mkdir -p "${OUT}/docker"
  chmod 700 "${OUT}/docker"
  local -x DOCKER_CONFIG="${OUT}/docker"
  say "+ gcloud auth print-access-token | docker login -u oauth2accesstoken --password-stdin https://${REGISTRY}"
  gcloud auth print-access-token | docker login -u oauth2accesstoken --password-stdin "https://${REGISTRY}" >&2 ||
    fail "docker login to ${REGISTRY} as ${CALLER} failed"
  : >"${OUT}/images.txt.new"
  for op in "${OPERATORS[@]}"; do
    dagName="${op//_/-}"
    url="${REGISTRY}/${PROJECT}/${REPO}/${dagName}-operator"
    existed=0
    if probe gcloud artifacts docker images describe "${url}:latest" --format='value(image_summary.digest)'; then
      existed=1
    fi
    loaded="$(cd "${REPO_ROOT}" && run bazel run "//lumecode/test_apps/doc_search:${op}_operator_test_load")"
    imageId="$(sed -n 's/^Loaded image ID: //p' <<<"${loaded}" | tail -n 1)"
    [[ -n "${imageId}" ]] || fail "bazel run //lumecode/test_apps/doc_search:${op}_operator_test_load printed no image ID"
    run docker tag "${imageId}" "${url}:latest"
    [[ ${existed} -eq 1 ]] || beginCreate image "${url}"
    pushed="$(run docker push "${url}:latest")"
    printf '%s\n' "${pushed}" >&2
    digest="$(grep -oE 'digest: sha256:[0-9a-f]{64}' <<<"${pushed}" | tail -n 1 | cut -d' ' -f2)"
    [[ -n "${digest}" ]] || fail "docker push ${url}:latest printed no digest"
    printf '%s %s@%s\n' "${dagName}" "${url}" "${digest}" >>"${OUT}/images.txt.new"
    if [[ ${existed} -eq 1 ]]; then
      record image "${url}" reused
    else
      record image "${url}" created
    fi
  done
  mv "${OUT}/images.txt.new" "${OUT}/images.txt"
}

ensureCluster() {
  listClusters
  if clusterNamed "${CLUSTER}"; then
    record cluster "${CLUSTER}" reused
  else
    runCreate cluster "${CLUSTER}" \
      "${LUMECTL}" clusters create "${CLUSTER}" --provider lumesof --connection "${PLATFORM_ID}" --shape small \
      --region "${REGION}" >&2
    record cluster "${CLUSTER}" created
  fi
}

writeConfig() {
  local chatArgs=()
  [[ -z "${CHAT_MODEL}" ]] || chatArgs+=(--chat_model "${CHAT_MODEL}")
  [[ -z "${CHAT_REGION}" ]] || chatArgs+=(--chat_region "${CHAT_REGION}")
  (cd "${REPO_ROOT}" && run bazel run //lumecode/test_apps/doc_search/setup:write_app_config -- \
    --out_dir "${OUT}" \
    --images_file "${OUT}/images.txt" \
    --project "${PROJECT}" \
    --region "${REGION}" \
    --app_id "${NAME}" \
    --cluster "${CLUSTER}" \
    --cloud_sql_instance "${INSTANCE_CONNECTION_NAME}" \
    --database "${DATABASE}" \
    --bucket "${BUCKET#gs://}" \
    --connection_id "${WORKLOAD_ID}" \
    --connection_db_user "${WORKLOAD_DB_USER}" \
    --caller_db_user "${CALLER_DB_USER}" \
    ${chatArgs[@]+"${chatArgs[@]}"}) >&2
}

up() {
  resolveCaller
  checkLedger
  ensureApis
  ensurePlatformConnection
  ensureRepo
  ensureBucket
  ensureInstance
  ensureCallerDbUser
  ensureWorkloadConnection
  # After both users: down, newest first, drops the database before the users
  # that own or are granted its tables, which PostgreSQL would refuse to drop.
  ensureDatabase
  ensureGrants
  pushImages
  if [[ ${WITH_CLUSTER} -eq 1 ]]; then
    ensureCluster
  fi
  writeConfig
  say "done. Ledger: ${LEDGER}"
  if [[ ${WITH_CLUSTER} -eq 0 ]]; then
    say "the config names cluster ${CLUSTER}; create it with --with-cluster, or:" \
      "${LUMECTL} clusters create ${CLUSTER} --provider lumesof --connection ${PLATFORM_ID} --shape small" \
      "--region ${REGION}"
  fi
  say "chat: bazel run //lumecode/test_apps/doc_search/frontend:doc_search_frontend -- --config ${OUT}/doc_search.json"
}

# -- down ----------------------------------------------------------------------

# deleteCommand KIND ID: the command that deletes the resource, as text.
deleteCommand() {
  DRY_RUN=1 deleteResource "$1" "$2"
}

# act CMD...: runs the command, or with DRY_RUN prints it.
act() {
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    quoted "$@"
    return 0
  fi
  run "$@" >&2
}

# actDelete CMD...: a gcloud delete, as `act` runs it, except that gcloud's
# not-found answer counts as done: the resource is already gone. Any other
# failure stops the script.
actDelete() {
  if [[ "${DRY_RUN:-0}" == 1 ]]; then
    quoted "$@"
    return 0
  fi
  say "+ $(quoted "$@")"
  local errFile status=0
  errFile="$(mktemp)"
  "$@" >&2 2>"${errFile}" || status=$?
  if [[ ${status} -ne 0 ]] && grep -qE "${GCLOUD_NOT_FOUND}${NOT_FOUND_EXTRA:+|${NOT_FOUND_EXTRA}}" "${errFile}"; then
    say "already gone: $(quoted "$@")"
    status=0
  fi
  cat "${errFile}" >&2
  rm -f "${errFile}"
  [[ ${status} -eq 0 ]] || refused "${status}" "$@"
}

# refuseClusters WHAT NAMES: stops because clusters still run on WHAT (a connection, or the ones down would delete).
refuseClusters() {
  local connection="$1" names="$2" name commands=()
  while IFS= read -r name; do
    [[ -n "${name}" ]] && commands+=("$(quoted "${LUMECTL}" clusters delete "${name}" --provider lumesof)")
  done <<<"${names}"
  fail "clusters still run on ${connection}: ${names//$'\n'/, }. Nothing was deleted for it;" \
    "delete them first (${commands[*]}), then run down again"
}

deleteResource() {
  local kind="$1" id="$2" role member location rest connectionId hosted
  case "${kind}" in
    api) printf '%s' "- (down leaves APIs enabled)" ;;
    cluster)
      if [[ "${DRY_RUN:-0}" != 1 ]]; then
        listClusters
        if ! clusterNamed "${id}"; then
          say "already gone: cluster ${id}"
          return 0
        fi
      fi
      act "${LUMECTL}" clusters delete "${id}" --provider lumesof --yolo-confirm "lumesof:${id}" --wait
      ;;
    image) actDelete gcloud artifacts docker images delete "${id}" --delete-tags --quiet ;;
    repository-grant)
      read -r rest role member <<<"${id}"
      actDelete gcloud artifacts repositories remove-iam-policy-binding "${rest#*/}" --location "${rest%%/*}" \
        --project "${PROJECT}" --member "${member}" --role "${role}"
      ;;
    bucket-grant)
      read -r rest role member <<<"${id}"
      NOT_FOUND_EXTRA="$(bucketNotFound "${rest}")" \
        actDelete gcloud storage buckets remove-iam-policy-binding "${rest}" --member "${member}" --role "${role}"
      ;;
    project-grant)
      read -r role member <<<"${id}"
      actDelete gcloud projects remove-iam-policy-binding "${PROJECT}" --member "${member}" --role "${role}" \
        --condition=None
      ;;
    service-account)
      if [[ "${DRY_RUN:-0}" == 1 ]]; then
        printf '%s' "remove ${id}'s project role bindings, then $(quoted gcloud iam service-accounts delete "${id}" \
          --project "${PROJECT}" --quiet)"
        return 0
      fi
      local policy
      policy="$(run gcloud projects get-iam-policy "${PROJECT}" --format=json)"
      while IFS= read -r role; do
        [[ -n "${role}" ]] || continue
        actDelete gcloud projects remove-iam-policy-binding "${PROJECT}" --member "serviceAccount:${id}" \
          --role "${role}" --all
      done < <(rolesOf "serviceAccount:${id}" <<<"${policy}")
      actDelete gcloud iam service-accounts delete "${id}" --project "${PROJECT}" --quiet
      ;;
    connection)
      if [[ "${DRY_RUN:-0}" != 1 ]]; then
        connectionId="$(connectionIdNamed "${id}")"
        if [[ -z "${connectionId}" ]]; then
          say "already gone: connection ${id}"
          return 0
        fi
        # `lumectl connections delete` does not refuse a connection a cluster runs on.
        listClusters
        hosted="$(clustersOn "${connectionId}")"
        [[ -z "${hosted}" ]] || refuseClusters "connection ${id}" "${hosted}"
      fi
      act "${LUMECTL}" connections delete --yes -- "${id}"
      ;;
    sql-user)
      actDelete gcloud sql users delete "${id#*/}" --instance "${id%%/*}" --project "${PROJECT}" --quiet
      ;;
    sql-database)
      actDelete gcloud sql databases delete "${id#*/}" --instance "${id%%/*}" --project "${PROJECT}" --quiet
      ;;
    sql-instance) actDelete gcloud sql instances delete "${id}" --project "${PROJECT}" --quiet ;;
    bucket) NOT_FOUND_EXTRA="$(bucketNotFound "${id}")" actDelete gcloud storage rm --recursive "${id}" ;;
    repository)
      location="${id%%/*}"
      actDelete gcloud artifacts repositories delete "${id#*/}" --location "${location}" --project "${PROJECT}" \
        --quiet
      ;;
    *) fail "the ledger names an unknown kind ${kind}" ;;
  esac
}

# Each resource's state (created, which a `creating` line counts as, or
# reused), as kind TAB id TAB state, newest first.
ledgerResources() {
  awk -F'\t' '
    /^#/ || NF < 3 { next }
    {
      key = $1 FS $2
      if ($3 == "deleted") { delete state[key]; delete position[key]; next }
      if (!(key in position)) { position[key] = NR }
      if ($3 == "created" || $3 == "creating") { state[key] = "created" }
      else if (!(key in state)) { state[key] = $3 }
    }
    END { for (key in state) print position[key] FS key FS state[key] }' "${LEDGER}" |
    sort -t$'\t' -k1,1nr | cut -f2-
}

# Before anything is deleted: refuse while a cluster the plan does not delete
# runs on a connection the plan deletes.
checkNoClustersOnConnections() {
  local kind id line ids=() names=() planned=() connectionId hosted name blocking=""
  for line in "$@"; do
    IFS=$'\t' read -r kind id <<<"${line}"
    case "${kind}" in
      connection)
        connectionId="$(connectionIdNamed "${id}")"
        if [[ -n "${connectionId}" ]]; then
          ids+=("${connectionId}")
          names+=("${id}")
        fi
        ;;
      cluster) planned+=("${id}") ;;
    esac
  done
  [[ ${#ids[@]} -gt 0 ]] || return 0
  listClusters
  hosted="$(clustersOn "${ids[@]}")"
  while IFS= read -r name; do
    [[ -n "${name}" ]] || continue
    if [[ " ${planned[*]-} " != *" ${name} "* ]]; then
      blocking+="${blocking:+$'\n'}${name}"
    fi
  done <<<"${hosted}"
  [[ -z "${blocking}" ]] || refuseClusters "the connections down would delete (${names[*]})" "${blocking}"
}

# createdParent KIND ID: prints KIND TAB ID when the ledger says up created this parent.
createdParent() {
  [[ "$(ledgerStatus "$1" "$2")" == created ]] && printf '%s\t%s' "$1" "$2"
}

# createdParentOf KIND ID: prints the created parent that deleting removes this
# resource with (the instance of a database or user, the repository of an
# image or its grant, the bucket of its grant); fails when there is none.
createdParentOf() {
  local kind="$1" id="$2" rest
  case "${kind}" in
    sql-user | sql-database) createdParent sql-instance "${id%%/*}" ;;
    image) [[ "${id}" == "${REGISTRY}/${PROJECT}/${REPO}/"* ]] && createdParent repository "${REGION}/${REPO}" ;;
    repository-grant) read -r rest _ <<<"${id}" && createdParent repository "${rest}" ;;
    bucket-grant) read -r rest _ <<<"${id}" && createdParent bucket "${rest}" ;;
    *) return 1 ;;
  esac
}

markDeleted() {
  printf '%s\t%s\t%s\t%s\n' "$1" "$2" deleted - >>"${LEDGER}"
}

down() {
  checkLedger
  local kind id state parent plan=() children=() line child childKind childId
  while IFS=$'\t' read -r kind id state; do
    if [[ "${state}" != created ]]; then
      say "keep ${kind} ${id} (reused, not created by up)"
    elif [[ "${kind}" == api ]]; then
      say "keep ${kind} ${id} (down leaves APIs enabled)"
    elif parent="$(createdParentOf "${kind}" "${id}")"; then
      say "delete ${kind} ${id} with ${parent/$'\t'/ }"
      children+=("${parent}"$'\t'"${kind}"$'\t'"${id}")
    else
      say "delete ${kind} ${id}: $(deleteCommand "${kind}" "${id}")"
      plan+=("${kind}"$'\t'"${id}")
    fi
  done < <(ledgerResources)
  if [[ ${#plan[@]} -eq 0 ]]; then
    say "nothing to delete"
    return 0
  fi
  if [[ ${YES} -ne 1 ]]; then
    say "nothing was changed; run down again with --yes to delete the above"
    return 0
  fi
  resolveCaller
  checkNoClustersOnConnections "${plan[@]}"
  for line in "${plan[@]}"; do
    IFS=$'\t' read -r kind id <<<"${line}"
    deleteResource "${kind}" "${id}"
    markDeleted "${kind}" "${id}"
    say "deleted ${kind} ${id}"
    for child in ${children[@]+"${children[@]}"}; do
      if [[ "${child}" == "${kind}"$'\t'"${id}"$'\t'* ]]; then
        IFS=$'\t' read -r _ _ childKind childId <<<"${child}"
        markDeleted "${childKind}" "${childId}"
        say "deleted ${childKind} ${childId} with its parent"
      fi
    done
  done
  say "done; the APIs stay enabled"
}

main() {
  parseArgs "$@"
  case "${COMMAND}" in
    up) up ;;
    down) down ;;
  esac
}

main "$@"
