"""Rules that consume the SQL toolchain to perform actions."""

load("@rules_python//python:defs.bzl", "PyInfo")
load("//bazel/pkg:rules.bzl", "lumesof_oci_image")
load("//bazel/python:rules.bzl", "LumesofPipRequirementsInfo")
load("//bazel/python:rules.bzl", "lumesof_py_binary")

# -----------------------------------------------------------------------------
# Providers
# -----------------------------------------------------------------------------
SqlDbInfo = provider(
    doc = "Base DB metadata (no user). Communicates exactly one JSON file.",
    fields = {
        # JSON with: cluster, host, port, project, database, ca_cert
        "db_info_file": "File",
        # For composing downstream connection providers and libraries:
        "cluster": "string",
        "host": "string",
        "port": "string",
        "project": "string",
        "database": "string",
        "ca_cert_file": "File",
    },
)

SqlClusterInfo = provider(
    doc = "Cluster metadata shared by database instances and management tools.",
    fields = {
        "cluster_info_file": "Generated JSON description.",
        "cluster": "Repository cluster identifier.",
        "cloud_cluster_id": "Cockroach Cloud cluster UUID.",
        "host": "SQL hostname.",
        "port": "SQL port.",
        "project": "GCP project containing cluster secrets.",
        "api_key_secret": "Secret Manager name for the Cockroach Cloud API key.",
        "admin_user": "Bootstrap SQL administrator.",
        "admin_password_secret": "Secret Manager name for the administrator password.",
        "ca_cert_file": "CA certificate file.",
    },
)

SqlConnInfo = provider(
    doc = "Connection metadata (includes user). Communicates JSON, and exposes fields for embedding.",
    fields = {
        # JSON with: cluster, host, user, port, project, database, ca_cert
        "db_info_file": "File",

        # Direct fields for embedding into generated code (no JSON read at runtime):
        "cluster": "string",
        "host": "string",
        "user": "string",
        "port": "string",
        "project": "string",
        "database": "string",
        "ca_cert_file": "File",
    },
)

# -----------------------------------------------------------------------------
# In-memory test DB provider (migration artifacts from atlas_diff)
# -----------------------------------------------------------------------------
SqlInMemoryTestDbInfo = provider(
    doc = "Migration artifacts for in-memory test Cockroach instances used in tests.",
    fields = {
        # Directory (TreeArtifact) containing generated migrations
        "migration_dir": "File",
        # Convenience: flat SQL manifest emitted by atlas_diff (optional for consumers)
        "manifest_sql": "File",
        # Machine-readable diff/apply plan emitted by atlas_diff
        "manifest_json": "File",
    },
)

# -----------------------------------------------------------------------------
# Helpers
# -----------------------------------------------------------------------------
def _j(s):
    # Minimal JSON-escape for strings (quotes + backslashes).
    return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\""

def _is_letter(ch):
    return (("A" <= ch and ch <= "Z") or ("a" <= ch and ch <= "z"))

def _is_digit(ch):
    return ("0" <= ch and ch <= "9")

def _sanitize_py_identifier(raw):
    out = []
    for idx in range(len(raw)):
        ch = raw[idx:idx + 1]
        if _is_letter(ch) or _is_digit(ch) or ch == "_":
            out.append(ch)
        else:
            out.append("_")
    if not out:
        return "_"
    first = out[0]
    if not (_is_letter(first) or first == "_"):
        out = ["_"] + out
    return "".join(out)

def _to_pascal_case(raw):
    normalized = []
    for idx in range(len(raw)):
        ch = raw[idx:idx + 1]
        if _is_letter(ch) or _is_digit(ch):
            normalized.append(ch)
        else:
            normalized.append("_")

    parts = [p for p in "".join(normalized).split("_") if p]
    if not parts:
        return "InmemoryDb"

    out = []
    for part in parts:
        head = part[0:1]
        tail = part[1:]
        if _is_letter(head):
            out.append(head.upper() + tail)
        else:
            out.append(part)
    merged = "".join(out)
    if _is_digit(merged[0:1]):
        return "Db" + merged
    return merged

def _sql_runtime_tools_impl(ctx):
    """Expose the database engine binaries this dialect needs, as runfiles.

    Split by dialect so a CockroachDB image does not carry a PostgreSQL tree and
    vice versa; the layer builder dereferences these symlinks, so anything named
    here is copied into the image in full.
    """
    tc = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo

    atlas_out = ctx.actions.declare_symlink(ctx.label.name + "_atlas")
    ctx.actions.symlink(
        output = atlas_out,
        target_path = tc.atlas_binary_path,
    )
    outputs = [atlas_out]

    if ctx.attr.dialect == "postgres":
        if not tc.postgres_root_path:
            fail("The pinned SQL toolchain exposes no postgres_root_path; a " +
                 "postgres-dialect target needs a CAS image that ships PostgreSQL.")
        postgres_out = ctx.actions.declare_symlink(ctx.label.name + "_postgres")
        ctx.actions.symlink(
            output = postgres_out,
            target_path = tc.postgres_root_path,
        )
        outputs.append(postgres_out)
    else:
        cockroach_out = ctx.actions.declare_symlink(ctx.label.name + "_cockroach")
        ctx.actions.symlink(
            output = cockroach_out,
            target_path = tc.pgsql_binary_path,
        )
        outputs.append(cockroach_out)

    return DefaultInfo(files = depset(outputs))

sql_runtime_tools = rule(
    implementation = _sql_runtime_tools_impl,
    attrs = {
        "dialect": attr.string(
            default = "cockroachdb",
            values = ["cockroachdb", "postgres"],
        ),
    },
    toolchains = ["//bazel/sql:toolchain_type"],
)

def validate_atlas_migration_files(migration_files, expected_dir):
    for f in migration_files:
        if f.dirname != expected_dir:
            fail("File '%s' is not inside migration_dir '%s'." % (f.path, expected_dir))

        b = f.basename
        if b == "atlas.sum":
            continue
        if b == "mig_info.json":
            continue
        if b.endswith(".sql"):
            continue

        fail("Unexpected file '%s' in '%s'. Only *.sql, atlas.sum, and mig_info.json are allowed."
             % (b, expected_dir))

# -----------------------------------------------------------------------------
# sql_cluster: central metadata shared by every database instance in a cluster
# -----------------------------------------------------------------------------
def _sql_cluster_impl(ctx):
    ca_files = ctx.attr.ca_cert[DefaultInfo].files
    ca_list = ca_files.to_list()
    if len(ca_list) != 1:
        fail("ca_cert must produce exactly one file")
    ca = ca_list[0]

    values = {
        "cluster": ctx.attr.cluster,
        "cloud_cluster_id": ctx.attr.cloud_cluster_id,
        "host": ctx.attr.host,
        "port": ctx.attr.port,
        "project": ctx.attr.project,
        "api_key_secret": ctx.attr.api_key_secret,
        "admin_user": ctx.attr.admin_user,
        "admin_password_secret": ctx.attr.admin_password_secret,
    }
    for field, value in values.items():
        if not value:
            fail("sql_cluster %s must be non-empty" % field)

    out = ctx.actions.declare_file(ctx.label.name + ".json")
    content = "{\n" + "\n".join([
        "  \"cluster\": " + _j(ctx.attr.cluster) + ",",
        "  \"cloud_cluster_id\": " + _j(ctx.attr.cloud_cluster_id) + ",",
        "  \"host\": " + _j(ctx.attr.host) + ",",
        "  \"port\": " + _j(ctx.attr.port) + ",",
        "  \"project\": " + _j(ctx.attr.project) + ",",
        "  \"api_key_secret\": " + _j(ctx.attr.api_key_secret) + ",",
        "  \"admin_user\": " + _j(ctx.attr.admin_user) + ",",
        "  \"admin_password_secret\": " + _j(ctx.attr.admin_password_secret),
    ]) + "\n}\n"
    ctx.actions.write(output = out, content = content)

    return [
        DefaultInfo(files = depset([out], transitive = [ca_files])),
        SqlClusterInfo(
            cluster_info_file = out,
            cluster = ctx.attr.cluster,
            cloud_cluster_id = ctx.attr.cloud_cluster_id,
            host = ctx.attr.host,
            port = ctx.attr.port,
            project = ctx.attr.project,
            api_key_secret = ctx.attr.api_key_secret,
            admin_user = ctx.attr.admin_user,
            admin_password_secret = ctx.attr.admin_password_secret,
            ca_cert_file = ca,
        ),
    ]

_sql_cluster = rule(
    implementation = _sql_cluster_impl,
    attrs = {
        "cluster": attr.string(mandatory = True),
        "cloud_cluster_id": attr.string(mandatory = True),
        "host": attr.string(mandatory = True),
        "port": attr.string(mandatory = True),
        "project": attr.string(mandatory = True),
        "api_key_secret": attr.string(mandatory = True),
        "admin_user": attr.string(mandatory = True),
        "admin_password_secret": attr.string(mandatory = True),
        "ca_cert": attr.label(mandatory = True, allow_files = True),
    },
)

# -----------------------------------------------------------------------------
# sql_db: emits JSON with base DB info (NO user) and forwards ca_cert files
# -----------------------------------------------------------------------------
def _sql_db_impl(ctx):
    out = ctx.actions.declare_file(ctx.label.name + ".json")

    if ctx.attr.cluster_info:
        if ctx.attr.cluster or ctx.attr.host or ctx.attr.port or ctx.attr.project or ctx.attr.ca_cert:
            fail("sql_db: cluster_info cannot be combined with legacy cluster attributes")
        cluster_info = ctx.attr.cluster_info[SqlClusterInfo]
        cluster = cluster_info.cluster
        host = cluster_info.host
        port = cluster_info.port
        project = cluster_info.project
        ca = cluster_info.ca_cert_file
        ca_files = ctx.attr.cluster_info[DefaultInfo].files
    else:
        legacy_values = {
            "cluster": ctx.attr.cluster,
            "host": ctx.attr.host,
            "port": ctx.attr.port,
            "project": ctx.attr.project,
        }
        for field, value in legacy_values.items():
            if not value:
                fail("sql_db: %s is required when cluster_info is not set" % field)
        if not ctx.attr.ca_cert:
            fail("sql_db: ca_cert is required when cluster_info is not set")

        ca_files = ctx.attr.ca_cert[DefaultInfo].files
        ca_list = ca_files.to_list()
        if len(ca_list) != 1:
            fail("ca_cert must produce exactly one file")
        ca = ca_list[0]
        cluster = ctx.attr.cluster
        host = ctx.attr.host
        port = ctx.attr.port
        project = ctx.attr.project

    content = "{\n" + "\n".join([
        "  \"cluster\": " + _j(cluster) + ",",
        "  \"host\": " + _j(host) + ",",
        "  \"port\": " + _j(port) + ",",
        "  \"project\": " + _j(project) + ",",
        "  \"database\": " + _j(ctx.attr.database) + ",",
        "  \"ca_cert\": " + _j(ca.path),
    ]) + "\n}\n"

    ctx.actions.write(output = out, content = content)

    return [
        DefaultInfo(files = depset([out], transitive = [ca_files])),
        SqlDbInfo(
            db_info_file = out,
            cluster = cluster,
            host = host,
            port = port,
            project = project,
            database = ctx.attr.database,
            ca_cert_file = ca,
        ),
    ]

sql_db = rule(
    implementation = _sql_db_impl,
    attrs = {
        "cluster_info": attr.label(providers = [SqlClusterInfo]),
        "cluster": attr.string(),
        "host": attr.string(),
        "port": attr.string(),
        "project": attr.string(),
        "database": attr.string(mandatory = True),
        "ca_cert": attr.label(allow_files = True),
    },
)

# -----------------------------------------------------------------------------
# sql_conn: takes sql_db (SqlDbInfo) + user, emits full-connection JSON and fields
# -----------------------------------------------------------------------------
def _sql_conn_impl(ctx):
    dbi = ctx.attr.db[SqlDbInfo]

    out = ctx.actions.declare_file(ctx.label.name + ".json")
    content = "{\n" + "\n".join([
        "  \"cluster\": " + _j(dbi.cluster) + ",",
        "  \"host\": " + _j(dbi.host) + ",",
        "  \"user\": " + _j(ctx.attr.user) + ",",
        "  \"port\": " + _j(dbi.port) + ",",
        "  \"project\": " + _j(dbi.project) + ",",
        "  \"database\": " + _j(dbi.database) + ",",
        "  \"ca_cert\": " + _j(dbi.ca_cert_file.path)
    ]) + "\n}\n"

    ctx.actions.write(output = out, content = content)

    # Forward all files from sql_db (notably the CA cert) alongside our JSON.
    return [
        DefaultInfo(files = depset([out], transitive = [ctx.attr.db[DefaultInfo].files])),
        SqlConnInfo(
            db_info_file = out,
            cluster = dbi.cluster,
            host = dbi.host,
            user = ctx.attr.user,
            port = dbi.port,
            project = dbi.project,
            database = dbi.database,
            ca_cert_file = dbi.ca_cert_file,
        ),
    ]

sql_conn = rule(
    implementation = _sql_conn_impl,
    attrs = {
        "db":   attr.label(mandatory = True, providers = [SqlDbInfo]),
        "user": attr.string(mandatory = True),
    },
)

# -----------------------------------------------------------------------------
# atlas_diff: run sql_tool migdiff against a disposable local CockroachDB.
# -----------------------------------------------------------------------------
def _atlas_diff_impl(ctx):
    atlas_binary_path = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo.atlas_binary_path
    cockroach_binary_path = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo.pgsql_binary_path
    postgres_root_path = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo.postgres_root_path

    mig_info = ctx.file.mig_info_file
    mig_src_dir = mig_info.dirname

    migration_files = ctx.files.migration_files
    if migration_files:
        validate_atlas_migration_files(migration_files, mig_src_dir)

    schema_file = ctx.file.schema_file  # may be None for multi-file HCL mode
    hcl_files = ctx.files.schema_hcl_files

    if schema_file and hcl_files and len(hcl_files) > 0:
        fail("atlas_diff: use exactly one of schema_file (single SQL/HCL) OR schema_hcl_files (one or more HCL files), not both.")
    if (not schema_file) and (not hcl_files or len(hcl_files) == 0):
        fail("atlas_diff: you must set either schema_file or schema_hcl_files.")

    mig_out_dir = ctx.actions.declare_directory(ctx.label.name + "_migrations")
    out_sql  = ctx.actions.declare_file(ctx.label.name + "_migrations_out.sql")
    out_json = ctx.actions.declare_file(ctx.label.name + "_migdiff.json")

    # ---- Tool launcher & runfiles (use private attr) ----
    tool_exec     = ctx.executable._sql_tool
    tool_di       = ctx.attr._sql_tool[DefaultInfo]
    tool_ftr      = tool_di.files_to_run
    tool_runfiles = tool_di.default_runfiles.files

    # If provided with HCL files, generate an Atlas config bundle that references them.
    bundle_cfg = None
    env_name = "bundle"
    inputs = [mig_info] + migration_files

    if hcl_files and len(hcl_files) > 0:
        for f in hcl_files:
            base = f.basename.lower()
            if not (base.endswith(".hcl") or base.endswith(".tf")):
                fail("schema_hcl_files must contain only .hcl/.tf files. Got: %s" % f.path)

        bundle_cfg = ctx.actions.declare_file(ctx.label.name + "_atlas_bundle.hcl")
        paths_list = ",\n    ".join(['"%s"' % f.path for f in hcl_files])
        cfg_content = """data "hcl_schema" "bundle" {{
  paths = [
    {paths}
  ]
}}

env "{env}" {{
  src = data.hcl_schema.bundle.url
}}
""".format(paths = paths_list, env = env_name)
        ctx.actions.write(output = bundle_cfg, content = cfg_content)
        inputs += [bundle_cfg] + hcl_files

    argv = [
        "migdiff",
        "--dialect", ctx.attr.dialect,
        "--atlas-path", atlas_binary_path,
        "--cockroach-path", cockroach_binary_path,
        "--postgres-root", postgres_root_path,
        "--migration-in", mig_src_dir,
        "--migration-out", mig_out_dir.path,
        "--out-sql", out_sql.path,
        "--out-json", out_json.path,
    ]
    if bundle_cfg:
        # Multi-file HCL mode via config+env
        argv += ["--atlas-config", bundle_cfg.path, "--env", env_name]
    else:
        # Single-file mode (SQL or HCL)
        if not schema_file:
            fail("Provide either schema_hcl_files (one or more HCL files) or schema_file (single SQL/HCL).")
        argv += ["--schema", schema_file.path]
        inputs = [schema_file] + inputs

    env = {
        # Avoid AppImage FUSE mounts in constrained CI/remote executors.
        "APPIMAGE_EXTRACT_AND_RUN": "1",
    }

    ctx.actions.run(
        executable = tool_exec,
        arguments = argv,
        inputs = depset(inputs, transitive = [tool_runfiles]),
        tools = [tool_ftr],
        outputs = [mig_out_dir, out_sql, out_json],
        env = env,
        use_default_shell_env = True,
        execution_requirements = {
            "runfiles_manifests": "",
        },
        mnemonic = "AtlasDiff",
        progress_message = "atlas migrate diff -> %s" % mig_out_dir.path,
    )

    return [
        DefaultInfo(files = depset([mig_out_dir, out_sql, out_json])),
        SqlInMemoryTestDbInfo(
            migration_dir = mig_out_dir,
            manifest_sql = out_sql,
            manifest_json = out_json,
        ),
    ]

atlas_diff = rule(
    implementation = _atlas_diff_impl,
    attrs = {
        # Backward-compatible: one SQL or one HCL file
        "schema_file": attr.label(allow_single_file = True),
        # New: many HCL files (or one)
        "schema_hcl_files": attr.label_list(allow_files = True),
        "migration_files": attr.label_list(allow_files = True),
        "mig_info_file": attr.label(allow_single_file = True, mandatory = True),
        "dialect": attr.string(
            default = "cockroachdb",
            values = ["cockroachdb", "postgres"],
            doc = (
                "Database engine this schema targets. Must agree with the " +
                "'dialect' field in mig_info.json; the cross-check happens at " +
                "action time because Bazel cannot read file contents during " +
                "analysis."
            ),
        ),
        "_sql_tool": attr.label(
            cfg = "exec",
            executable = True,
            default = Label("//bazel/sql:sql_tool"),
        ),
    },
    toolchains = ["//bazel/sql:toolchain_type"],
)

# -----------------------------------------------------------------------------
# atlas_apply: emit runner invoking sql_tool migapply (tx-mode handled inside sql_tool)
# -----------------------------------------------------------------------------
def _atlas_apply_impl(ctx):
    conn_info_file = ctx.attr.conn[SqlConnInfo].db_info_file
    ca_cert_file = ctx.attr.conn[SqlConnInfo].ca_cert_file

    tc = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo
    atlas_binary_path = tc.atlas_binary_path

    mig_info = ctx.file.mig_info_file
    mig_dir = mig_info.dirname
    migration_files = ctx.files.migration_files  # may be empty

    if migration_files:
        validate_atlas_migration_files(migration_files, mig_dir)

    runner = ctx.actions.declare_file(ctx.label.name + "_runner.sh")

    # ---- Tool launcher & runfiles (use private attr) ----
    tool_exec     = ctx.executable._sql_tool
    tool_di       = ctx.attr._sql_tool[DefaultInfo]
    tool_runfiles = tool_di.default_runfiles.files
    workspace = ctx.workspace_name
    tool_short_path = tool_exec.short_path
    conn_short_path = conn_info_file.short_path
    ca_cert_short_path = ca_cert_file.short_path
    mig_info_short_path = mig_info.short_path

    script_lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "",
        "rlocation() {",
        "  local path=\"$1\"",
        "  if [[ -n \"${RUNFILES_DIR:-}\" ]]; then",
        "    echo \"${RUNFILES_DIR}/${path}\"",
        "    return 0",
        "  fi",
        "  if [[ -n \"${RUNFILES_MANIFEST_FILE:-}\" ]]; then",
        "    local result",
        "    result=$(grep \"^${path} \" \"${RUNFILES_MANIFEST_FILE}\" | head -n1 | cut -d' ' -f2-)",
        "    if [[ -n \"${result}\" ]]; then",
        "      echo \"${result}\"",
        "      return 0",
        "    fi",
        "  fi",
        "  if [[ -f \"$0.runfiles_manifest\" ]]; then",
        "    local result",
        "    result=$(grep \"^${path} \" \"$0.runfiles_manifest\" | head -n1 | cut -d' ' -f2-)",
        "    if [[ -n \"${result}\" ]]; then",
        "      echo \"${result}\"",
        "      return 0",
        "    fi",
        "  fi",
        "  local base=\"$0.runfiles\"",
        "  if [[ -d \"${base}\" ]]; then",
        "    echo \"${base}/${path}\"",
        "    return 0",
        "  fi",
        "  echo \"unable to locate ${path}\" >&2",
        "  return 1",
        "}",
        "",
        "workspace=%s" % workspace,
        "sql_tool_path=$(rlocation \"${workspace}/%s\")" % tool_short_path,
        "conn_info_path=$(rlocation \"${workspace}/%s\")" % conn_short_path,
        "ca_cert_path=$(rlocation \"${workspace}/%s\")" % ca_cert_short_path,
        "mig_info_path=$(rlocation \"${workspace}/%s\")" % mig_info_short_path,
        "mig_dir_path=$(dirname \"${mig_info_path}\")",
        "out_json_path=$(mktemp \"${TMPDIR:-/tmp}/atlas_apply_result.XXXXXX.json\")",
        "export APPIMAGE_EXTRACT_AND_RUN=1",
        "",
        "args=(",
        "  \"migapply\"",
        "  \"--dialect\"",
        "  \"%s\"" % ctx.attr.dialect,
        "  \"--atlas-path\"",
        "  \"%s\"" % atlas_binary_path,
        "  \"--migration-dir\"",
        "  \"${mig_dir_path}\"",
        "  \"--db-info\"",
        "  \"${conn_info_path}\"",
        "  \"--ca-cert\"",
        "  \"${ca_cert_path}\"",
        ")",
        "args+=(\"--out-json\")",
        "args+=(\"${out_json_path}\")",
    ]

    if ctx.attr.access_token_var:
        script_lines.append("args+=(\"--access-token-var\")")
        script_lines.append("args+=(\"%s\")" % ctx.attr.access_token_var)

    script_lines.append("")
    script_lines.append("if \"${sql_tool_path}\" \"${args[@]}\" \"$@\"; then")
    script_lines.append("  echo \"atlas_apply result written to ${out_json_path}\"")
    script_lines.append("else")
    script_lines.append("  status=$?")
    script_lines.append("  echo \"atlas_apply failed; see logs above. Partial result (if any) at ${out_json_path}\" >&2")
    script_lines.append("  exit ${status}")
    script_lines.append("fi")
    script_lines.append("")

    ctx.actions.write(output = runner, is_executable = True, content = "\n".join(script_lines))

    inputs = [mig_info, conn_info_file, ca_cert_file, tool_exec] + migration_files
    transitive_inputs = [tool_runfiles, ctx.attr.conn[DefaultInfo].files]

    runfiles = ctx.runfiles(files = inputs)
    runfiles = runfiles.merge(ctx.runfiles(transitive_files = depset(transitive = transitive_inputs)))

    conn_default_runfiles = ctx.attr.conn[DefaultInfo].default_runfiles
    if conn_default_runfiles:
        runfiles = runfiles.merge(conn_default_runfiles)

    runfiles = runfiles.merge(tool_di.default_runfiles)

    return [
        DefaultInfo(
            executable = runner,
            files = depset([runner]),
            runfiles = runfiles,
        ),
    ]

atlas_apply = rule(
    implementation = _atlas_apply_impl,
    executable = True,
    attrs = {
        "conn": attr.label(mandatory = True, providers = [SqlConnInfo]),
        "migration_files": attr.label_list(allow_files = True),
        "mig_info_file": attr.label(allow_single_file = True, mandatory = True),
        "dialect": attr.string(
            default = "cockroachdb",
            values = ["cockroachdb", "postgres"],
            doc = (
                "Database engine this schema targets. Must agree with the " +
                "'dialect' field in mig_info.json; the cross-check happens at " +
                "action time because Bazel cannot read file contents during " +
                "analysis."
            ),
        ),
        "_sql_tool": attr.label(
            cfg = "exec",
            executable = True,
            default = Label("//bazel/sql:sql_tool_app_image"),
        ),
        "access_token_var": attr.string(default = ""),
    },
    toolchains = ["//bazel/sql:toolchain_type"],
)

# -----------------------------------------------------------------------------
# crdb_cluster: runnable, idempotent CockroachDB cluster bootstrap.
# -----------------------------------------------------------------------------
def _crdb_cluster_impl(ctx):
    ci = ctx.attr.cluster_info[SqlClusterInfo]
    crdbm = ctx.executable._crdbm
    cluster_apply = ctx.executable.cluster_apply
    workspace = ctx.workspace_name
    runner = ctx.actions.declare_file(ctx.label.name + "_runner.sh")

    script_lines = [
        "#!/usr/bin/env bash",
        "set -euo pipefail",
        "",
        "# Preserve this executable's runfiles context for nested Bazel executables.",
        "if [[ -z \"${RUNFILES_DIR:-}\" && -d \"$0.runfiles\" ]]; then",
        "  export RUNFILES_DIR=\"$0.runfiles\"",
        "fi",
        "if [[ -z \"${RUNFILES_MANIFEST_FILE:-}\" && -f \"$0.runfiles_manifest\" ]]; then",
        "  export RUNFILES_MANIFEST_FILE=\"$0.runfiles_manifest\"",
        "fi",
        "",
        "rlocation() {",
        "  local path=\"$1\"",
        "  if [[ -n \"${RUNFILES_DIR:-}\" ]]; then",
        "    echo \"${RUNFILES_DIR}/${path}\"",
        "    return 0",
        "  fi",
        "  if [[ -n \"${RUNFILES_MANIFEST_FILE:-}\" ]]; then",
        "    local result",
        "    result=$(grep \"^${path} \" \"${RUNFILES_MANIFEST_FILE}\" | head -n1 | cut -d' ' -f2-)",
        "    if [[ -n \"${result}\" ]]; then",
        "      echo \"${result}\"",
        "      return 0",
        "    fi",
        "  fi",
        "  if [[ -f \"$0.runfiles_manifest\" ]]; then",
        "    local result",
        "    result=$(grep \"^${path} \" \"$0.runfiles_manifest\" | head -n1 | cut -d' ' -f2-)",
        "    if [[ -n \"${result}\" ]]; then",
        "      echo \"${result}\"",
        "      return 0",
        "    fi",
        "  fi",
        "  local base=\"$0.runfiles\"",
        "  if [[ -d \"${base}\" ]]; then",
        "    echo \"${base}/${path}\"",
        "    return 0",
        "  fi",
        "  echo \"unable to locate ${path}\" >&2",
        "  return 1",
        "}",
        "",
        "workspace=%s" % workspace,
        "crdbm_path=$(rlocation \"${workspace}/%s\")" % crdbm.short_path,
        "cluster_apply_path=$(rlocation \"${workspace}/%s\")" % cluster_apply.short_path,
        "cluster_info_path=$(rlocation \"${workspace}/%s\")" % ci.cluster_info_file.short_path,
        "ca_cert_path=$(rlocation \"${workspace}/%s\")" % ci.ca_cert_file.short_path,
        "if [[ \"${1:-}\" == \"--help\" || \"${1:-}\" == \"-h\" ]]; then",
        "  echo \"Usage: bazel run //path/to/cluster [-- bootstrap flags]\"",
        "  echo \"       bazel run //path/to/cluster -- <crdbm-command> [flags]\"",
        "  exit 0",
        "fi",
        "case \"${1:-}\" in",
        "  createdb|grant|revoke|deletedb|reset-password|cluster-status|bootstrap-cluster|validate-cluster)",
        "    if [[ \"${2:-}\" == \"--help\" || \"${2:-}\" == \"-h\" ]]; then",
        "      exec \"${crdbm_path}\" \"$1\" --help",
        "    fi",
        "    ;;",
        "esac",
        "if [[ -z \"${GCLOUD_ACCESS_TOKEN:-}\" ]]; then",
        "  GCLOUD_ACCESS_TOKEN=$(gcloud auth print-access-token)",
        "  export GCLOUD_ACCESS_TOKEN",
        "fi",
        "cluster_args=(",
        "  \"--cluster-info\" \"${cluster_info_path}\"",
        "  \"--ca-cert\" \"${ca_cert_path}\"",
        "  \"--access_token\" \"${GCLOUD_ACCESS_TOKEN}\"",
        ")",
        "",
        "case \"${1:-}\" in",
        "  createdb|grant|revoke|deletedb|reset-password|cluster-status|bootstrap-cluster|validate-cluster)",
        "    command=$1",
        "    shift",
        "    exec \"${crdbm_path}\" \"${command}\" \"${cluster_args[@]}\" \"$@\"",
        "    ;;",
        "esac",
        "",
        "\"${crdbm_path}\" bootstrap-cluster \"${cluster_args[@]}\" \"$@\"",
        "for arg in \"$@\"; do",
        "  if [[ \"${arg}\" == \"--dry-run\" ]]; then",
        "    exit 0",
        "  fi",
        "done",
        "\"${cluster_apply_path}\"",
        "\"${crdbm_path}\" validate-cluster \"${cluster_args[@]}\"",
        "\"${crdbm_path}\" cluster-status \"${cluster_args[@]}\"",
        "",
    ]
    ctx.actions.write(
        output = runner,
        content = "\n".join(script_lines),
        is_executable = True,
    )

    runfiles = ctx.runfiles(files = [
        crdbm,
        cluster_apply,
        ci.cluster_info_file,
        ci.ca_cert_file,
    ])
    runfiles = runfiles.merge(ctx.attr._crdbm[DefaultInfo].default_runfiles)
    runfiles = runfiles.merge(ctx.attr.cluster_apply[DefaultInfo].default_runfiles)

    return [
        DefaultInfo(executable = runner, runfiles = runfiles),
        ci,
    ]

_crdb_cluster = rule(
    implementation = _crdb_cluster_impl,
    executable = True,
    attrs = {
        "cluster_info": attr.label(mandatory = True, providers = [SqlClusterInfo]),
        "cluster_apply": attr.label(mandatory = True, executable = True, cfg = "target"),
        "_crdbm": attr.label(
            default = Label("//lumecode/crdb/management:crdbm"),
            executable = True,
            cfg = "target",
        ),
    },
)

def crdb_cluster(
        name,
        cluster_name,
        cloud_cluster_id,
        host,
        project,
        ca_cert,
        port = "26257",
        api_key_secret = "cockroach-cloud-api-key-cluster-bootstrap",
        admin_user = "cluster-admin",
        admin_password_secret = None,
        visibility = None):
    """Defines reusable cluster metadata and an idempotent bootstrap executable."""
    if admin_password_secret == None:
        admin_password_secret = "crdb-password-%s-%s" % (cluster_name, admin_user)

    info_name = name + "_info"
    management_db_name = name + "_management_db"
    management_conn_name = name + "_management_conn"
    management_apply_name = name + "_management_apply"
    _sql_cluster(
        name = info_name,
        cluster = cluster_name,
        cloud_cluster_id = cloud_cluster_id,
        host = host,
        port = port,
        project = project,
        api_key_secret = api_key_secret,
        admin_user = admin_user,
        admin_password_secret = admin_password_secret,
        ca_cert = ca_cert,
    )
    sql_db(
        name = management_db_name,
        cluster_info = ":" + info_name,
        database = "cluster_management_db",
        visibility = ["//lumecode/crdb/management:__pkg__"],
    )
    sql_conn(
        name = management_conn_name,
        db = ":" + management_db_name,
        user = admin_user,
    )
    atlas_apply(
        name = management_apply_name,
        access_token_var = "GCLOUD_ACCESS_TOKEN",
        conn = ":" + management_conn_name,
        mig_info_file = "//lumecode/crdb/schemas/cluster_management_db:mig_info_file",
        migration_files = ["//lumecode/crdb/schemas/cluster_management_db:migration_files"],
        tags = ["manual"],
    )
    _crdb_cluster(
        name = name,
        cluster_info = ":" + info_name,
        cluster_apply = ":" + management_apply_name,
        tags = ["manual"],
        visibility = visibility,
    )

# -----------------------------------------------------------------------------
# sql_py_lib: generate a minimal Python module exposing raw connection fields.
# -----------------------------------------------------------------------------

def _sql_py_lib_impl(ctx):
    ci = ctx.attr.db_conn[SqlConnInfo]
    module_path = ctx.attr.module_path
    class_name  = ctx.attr.class_name

    # Validate module_path like "pkg.subpkg.module"
    if not module_path:
        fail("module_path must be non-empty (e.g., 'pkg.subpkg.module').")
    parts = module_path.split(".")
    for seg in parts:
        if not seg:
            fail("module_path contains an empty segment (e.g., consecutive dots).")
        c0 = seg[0:1]
        if not c0 or not (_is_letter(c0) or c0 == "_"):
            fail("segment %r must start with [A-Za-z_]" % seg)
        n = len(seg)
        for i in range(n):
            ch = seg[i:i+1]
            if not (_is_letter(ch) or _is_digit(ch) or ch == "_"):
                fail("segment %r must contain only [A-Za-z0-9_]" % seg)

    # Layout -> .../pkg/subpkg/module.py (PEP 420: no __init__.py anywhere)
    mod_file = parts[-1] + ".py"
    py_out = ctx.actions.declare_file(mod_file)

    # Build header/footer via join (no implicit concat)
    cluster_q  = _j(ci.cluster)
    host_q     = _j(ci.host)
    user_q     = _j(ci.user)
    port_q     = _j(ci.port)
    project_q  = _j(ci.project)
    database_q = _j(ci.database)

    header_lines = [
        "# Generated by sql_py_lib. Do not edit.",
        "# Minimal, stdlib-only connection descriptor.",
        "from __future__ import annotations",
        "",
        "class %s:" % class_name,
        "    def __init__(self):",
        "        self._cluster  = %s" % cluster_q,
        "        self._host     = %s" % host_q,
        "        self._user     = %s" % user_q,
        "        self._port     = %s" % port_q,
        "        self._project  = %s" % project_q,
        "        self._database = %s" % database_q,
        "        self._cert_pem = \"\"\"",
    ]
    header_content = "\n".join(header_lines) + "\n"

    footer_lines = [
        "\"\"\"",
        "",
        "    # ---- getters (intentionally simple) ----",
        "    def getCluster(self) -> str:  return self._cluster",
        "    def getHost(self) -> str:     return self._host",
        "    def getUser(self) -> str:     return self._user",
        "    def getPort(self) -> str:     return self._port",
        "    def getProject(self) -> str:  return self._project",
        "    def getDatabase(self) -> str: return self._database",
        "    def getCertPem(self) -> str:  return self._cert_pem",
        "",
        "    def toDict(self, include_cert_pem: bool = False) -> dict:",
        "        d = {",
        "            \"cluster\":  self._cluster,",
        "            \"host\":     self._host,",
        "            \"user\":     self._user,",
        "            \"port\":     self._port,",
        "            \"project\":  self._project,",
        "            \"database\": self._database,",
        "        }",
        "        if include_cert_pem:",
        "            d[\"ca_cert_pem\"] = self._cert_pem",
        "        return d",
        "",
        "    # ---- asyncpg helpers ----",
        "    async def async_getAsyncPgConn(self, password: str | None = None, **kwargs):",
        "        import asyncpg, ssl, os",
        "        ssl_ctx = ssl.create_default_context()",
        "        pem = self._cert_pem.strip()",
        "        if pem:",
        "            ssl_ctx.load_verify_locations(cadata=pem)",
        "        if password is None:",
        "            password = os.getenv('DB_PASSWORD', '')",
        "        return await asyncpg.connect(",
        "            host=self._socket_dir,",
        "            port=int(self._port) if self._port is not None else 26257,",
        "            user=self._user,",
        "            password=password,",
        "            database=self._database,",
        "            ssl=ssl_ctx,",
        "            **kwargs,",
        "        )",
        "",
        "    async def async_getAsyncPgConnPool(self, min_size: int = 1, max_size: int = 5, password: str | None = None, **kwargs):",
        "        import asyncpg, ssl, os",
        "        ssl_ctx = ssl.create_default_context()",
        "        pem = self._cert_pem.strip()",
        "        if pem:",
        "            ssl_ctx.load_verify_locations(cadata=pem)",
        "        if password is None:",
        "            password = os.getenv('DB_PASSWORD', '')",
        "        return await asyncpg.create_pool(",
        "            host=self._socket_dir,",
        "            port=int(self._port) if self._port is not None else 26257,",
        "            user=self._user,",
        "            password=password,",
        "            database=self._database,",
        "            ssl=ssl_ctx,",
        "            min_size=min_size,",
        "            max_size=max_size,",
        "            **kwargs,",
        "        )",
    ]
    footer_content = "\n".join(footer_lines) + "\n"

    hdr = ctx.actions.declare_file(ctx.label.name + "_pyhdr.pyfrag")
    ftr = ctx.actions.declare_file(ctx.label.name + "_pyftr.pyfrag")
    ctx.actions.write(output = hdr, content = header_content)
    ctx.actions.write(output = ftr, content = footer_content)

    # Concatenate: header + PEM + footer -> final module (PEM embedded at exec time)
    ctx.actions.run_shell(
        inputs = [hdr, ci.ca_cert_file, ftr],
        outputs = [py_out],
        command = "cat \"$1\" \"$2\" \"$3\" > \"$4\"",
        arguments = [hdr.path, ci.ca_cert_file.path, ftr.path, py_out.path],
        mnemonic = "GenSqlPyLib",
        progress_message = "Generating %s" % py_out.short_path,
    )

    runfiles = ctx.runfiles(files = [py_out])

    pyinfo = PyInfo(
        transitive_sources = depset([py_out]),
        imports = depset([]),  # runfiles root is on sys.path
        has_py3_only_sources = True,
    )

    return [
        DefaultInfo(files = depset([py_out]), runfiles = runfiles),
        pyinfo,
    ]

sql_py_lib = rule(
    implementation = _sql_py_lib_impl,
    attrs = {
        "db_conn":     attr.label(mandatory = True, providers = [SqlConnInfo]),
        "module_path": attr.string(mandatory = True),  # e.g., "my.pkg.conninfo"
        "class_name":  attr.string(mandatory = True),  # e.g., "ConnInfo"
    },
)

# -----------------------------------------------------------------------------
# sql_live_db_py_lib: generate a Python module that:
#  - embeds SqlConnInfo fields,
#  - derives the Secret Manager secret name from the connection user,
#  - fetches and caches the live DB password from Secret Manager,
#  - exposes the same asyncpg-friendly connection surface as the in-memory DB
#    provider, without creating a disposable database or applying migrations.
# -----------------------------------------------------------------------------

def _sql_live_db_py_lib_impl(ctx):
    ci = ctx.attr.db_conn[SqlConnInfo]
    module_path = ctx.attr.module_path
    class_name = ctx.attr.class_name
    schema_name = ctx.attr.schema_name

    if not schema_name:
        fail("schema_name must be non-empty.")
    first_schema_char = schema_name[0:1]
    if not ("a" <= first_schema_char and first_schema_char <= "z"):
        fail("schema_name must start with [a-z].")
    for idx in range(len(schema_name)):
        schema_char = schema_name[idx:idx + 1]
        if not (
            ("a" <= schema_char and schema_char <= "z") or
            _is_digit(schema_char) or
            schema_char == "_"
        ):
            fail("schema_name must contain only [a-z0-9_].")

    if not module_path:
        fail("module_path must be non-empty (e.g., 'pkg.subpkg.module').")
    parts = module_path.split(".")
    for seg in parts:
        if not seg:
            fail("module_path contains an empty segment (e.g., consecutive dots).")
        c0 = seg[0:1]
        if not c0 or not (_is_letter(c0) or c0 == "_"):
            fail("segment %r must start with [A-Za-z_]" % seg)
        n = len(seg)
        for i in range(n):
            ch = seg[i:i+1]
            if not (_is_letter(ch) or _is_digit(ch) or ch == "_"):
                fail("segment %r must contain only [A-Za-z0-9_]" % seg)

    mod_file = parts[-1] + ".py"
    py_out = ctx.actions.declare_file(mod_file)

    cluster_q = _j(ci.cluster)
    host_q = _j(ci.host)
    user_q = _j(ci.user)
    port_q = _j(ci.port)
    project_q = _j(ci.project)
    database_q = _j(ci.database)
    secret_name_q = _j("crdb-password-%s-%s" % (ci.cluster, ci.user))
    schema_name_q = _j(schema_name)

    header_lines = [
        "# Generated by sql_live_db_py_lib. Do not edit.",
        "from __future__ import annotations",
        "import asyncio",
        "import os",
        "import ssl",
        "from urllib.parse import quote, urlencode",
        "from lumecode.base.python.gcp.secret_keeper import SecretKeeper",
        "",
        "SCHEMA_NAME = %s" % schema_name_q,
        "",
        "class %s:" % class_name,
        "    def __init__(",
        "        self,",
        "        secretProject: str | None = None,",
        "        accessToken: str | None = None,",
        "        accessTokenEnvVar: str | None = 'GCLOUD_ACCESS_TOKEN',",
        "        password: str | None = None,",
        "    ):",
        "        self._cluster = %s" % cluster_q,
        "        self._host = %s" % host_q,
        "        self._user = %s" % user_q,
        "        self._port = %s" % port_q,
        "        self._project = %s" % project_q,
        "        self._database = %s" % database_q,
        "        self._schemaName = SCHEMA_NAME",
        "        self._secretName = %s" % secret_name_q,
        "        self._secretProject = secretProject or self._project",
        "        self._accessToken = accessToken",
        "        self._accessTokenEnvVar = accessTokenEnvVar or ''",
        "        self._password = password",
        "        if self._password is None:",
        "            self._password = self._getPassword(refresh=True)",
        "        self._certPem = \"\"\"",
    ]
    header_content = "\n".join(header_lines) + "\n"

    footer_lines = [
        "\"\"\"",
        "",
        "    def getCluster(self) -> str: return self._cluster",
        "    def getHost(self) -> str: return self._host",
        "    def getUser(self) -> str: return self._user",
        "    def getPort(self) -> str: return self._port",
        "    def getProject(self) -> str: return self._project",
        "    def getDatabase(self) -> str: return self._database",
        "    def getSchemaName(self) -> str: return self._schemaName",
        "    def getCertPem(self) -> str: return self._certPem",
        "    def getSecretProject(self) -> str: return self._secretProject",
        "    def getPasswordSecretName(self) -> str: return self._secretName",
        "",
        "    def toDict(self, include_cert_pem: bool = False) -> dict:",
        "        data = {",
        "            'cluster': self._cluster,",
        "            'host': self._host,",
        "            'user': self._user,",
        "            'port': self._port,",
        "            'project': self._project,",
        "            'database': self._database,",
        "            'schema': self._schemaName,",
        "        }",
        "        if include_cert_pem:",
        "            data['ca_cert_pem'] = self._certPem",
        "        return data",
        "",
        "    def clearCachedPassword(self) -> None:",
        "        self._password = None",
        "",
        "    def _getAccessToken(self) -> str | None:",
        "        if self._accessToken:",
        "            return self._accessToken",
        "        if not self._accessTokenEnvVar:",
        "            return None",
        "        token = os.getenv(self._accessTokenEnvVar, '')",
        "        return token or None",
        "",
        "    def _buildSslContext(self) -> ssl.SSLContext:",
        "        ctx = ssl.create_default_context(cadata=self._certPem)",
        "        if hasattr(ssl, 'TLSVersion'):",
        "            ctx.minimum_version = ssl.TLSVersion.TLSv1_2",
        "        ctx.check_hostname = True",
        "        return ctx",
        "",
        "    def _getPassword(self, refresh: bool = False) -> str:",
        "        if not refresh and self._password is not None:",
        "            return self._password",
        "        keeper = SecretKeeper(",
        "            project=self._secretProject,",
        "            access_token=self._getAccessToken(),",
        "        )",
        "        self._password = keeper.get(self._secretName)",
        "        return self._password",
        "",
        "    async def async_getPassword(self, refresh: bool = False) -> str:",
        "        return await asyncio.to_thread(self._getPassword, refresh)",
        "",
        "    def getUrl(self) -> str:",
        "        authUser = quote(self._user, safe='')",
        "        dbPart = quote(self._database, safe='')",
        "        query = urlencode({'sslmode': 'verify-full'})",
        "        return f'postgresql://{authUser}@{self._host}:{self._port}/{dbPart}?{query}'",
        "",
        "    async def async_getAsyncPgConn(self, password: str | None = None, **kwargs):",
        "        import asyncpg",
        "        resolvedPassword = password if password is not None else await self.async_getPassword()",
        "        return await asyncpg.connect(",
        "            host=self._host,",
        "            port=int(self._port),",
        "            user=self._user,",
        "            password=resolvedPassword,",
        "            database=self._database,",
        "            ssl=self._buildSslContext(),",
        "            **kwargs,",
        "        )",
        "",
        "    async def async_getAsyncPgConnPool(",
        "        self,",
        "        min_size: int = 1,",
        "        max_size: int = 5,",
        "        password: str | None = None,",
        "        **kwargs,",
        "    ):",
        "        import asyncpg",
        "        resolvedPassword = password if password is not None else await self.async_getPassword()",
        "        return await asyncpg.create_pool(",
        "            host=self._host,",
        "            port=int(self._port),",
        "            user=self._user,",
        "            password=resolvedPassword,",
        "            database=self._database,",
        "            ssl=self._buildSslContext(),",
        "            min_size=min_size,",
        "            max_size=max_size,",
        "            **kwargs,",
        "        )",
        "",
        "    def close(self) -> None:",
        "        return None",
        "",
        "    def tearDown(self) -> None:",
        "        self.close()",
        "",
        "def createConnectionInfo(**kwargs):",
        "    return %s(**kwargs)" % class_name,
    ]
    footer_content = "\n".join(footer_lines) + "\n"

    hdr = ctx.actions.declare_file(ctx.label.name + "_live_pyhdr.pyfrag")
    ftr = ctx.actions.declare_file(ctx.label.name + "_live_pyftr.pyfrag")
    ctx.actions.write(output = hdr, content = header_content)
    ctx.actions.write(output = ftr, content = footer_content)

    ctx.actions.run_shell(
        inputs = [hdr, ci.ca_cert_file, ftr],
        outputs = [py_out],
        command = "cat \"$1\" \"$2\" \"$3\" > \"$4\"",
        arguments = [hdr.path, ci.ca_cert_file.path, ftr.path, py_out.path],
        mnemonic = "GenSqlLiveDbPyLib",
        progress_message = "Generating %s" % py_out.short_path,
    )

    base_default_info = ctx.attr._gcp_pylib[DefaultInfo]
    runfiles = ctx.runfiles(files = [py_out])
    if base_default_info.default_runfiles:
        runfiles = runfiles.merge(base_default_info.default_runfiles)
    if base_default_info.data_runfiles:
        runfiles = runfiles.merge(base_default_info.data_runfiles)

    base_py_info = ctx.attr._gcp_pylib[PyInfo]
    base_req_info = ctx.attr._gcp_pylib[LumesofPipRequirementsInfo]
    pyinfo = PyInfo(
        transitive_sources = depset([py_out], transitive = [base_py_info.transitive_sources]),
        imports = depset(transitive = [base_py_info.imports]),
        has_py3_only_sources = True,
    )

    return [
        DefaultInfo(
            files = depset([py_out], transitive = [base_default_info.files]),
            runfiles = runfiles,
        ),
        pyinfo,
        base_req_info,
    ]

sql_live_db_py_lib = rule(
    implementation = _sql_live_db_py_lib_impl,
    attrs = {
        "db_conn": attr.label(mandatory = True, providers = [SqlConnInfo]),
        "module_path": attr.string(mandatory = True),
        "class_name": attr.string(mandatory = True),
        "schema_name": attr.string(mandatory = True),
        "_gcp_pylib": attr.label(
            default = Label("//lumecode/base/python/gcp:pylib"),
            providers = [PyInfo, LumesofPipRequirementsInfo],
        ),
    },
)

# -----------------------------------------------------------------------------
# sql_inmemory_db_py_lib: generate a Python module that:
#  - launches an in-memory CockroachDB (single-node) instance,
#  - creates the requested DB,
#  - applies migrations from atlas_diff using the Atlas binary,
#  - exposes accessors (host/port/user/db/url) for pg8000/asyncpg/psycopg,
#  - provides asyncpg convenience methods,
#  - logs lifecycle events, and enforces a 180s readiness watchdog.
# Requires the SQL toolchain to obtain paths to cockroach and atlas binaries.
# -----------------------------------------------------------------------------

# -----------------------------------------------------------------------------
# PostgreSQL variant of the generated in-memory database module.
#
# Exposes the same surface the CockroachDB variant does, because
# inmemory_db_server.py drives both: __init__(**initArgs), getSocketPath(),
# a Popen in ._proc, and close().
#
# Three things differ from CockroachDB and are worth knowing:
#   * PostgreSQL has no --store=type=mem. A throwaway data directory with fsync
#     disabled is the standard substitute.
#   * The CAS image ships no psql and no pg_isready (Debian's is a Perl
#     wrapper), so readiness is detected from the server log and CREATE DATABASE
#     runs through `postgres --single`, which needs no client at all.
#   * `postgres --single` requires exclusive access, so the database is created
#     after initdb and before the server starts.
# -----------------------------------------------------------------------------

def _postgres_inmemory_module_content(
        dialect,
        postgres_root_path,
        atlas_binary_path,
        mig_dir_basename,
        class_name,
        database,
        migrate_timeout = 300.0,
        ready_timeout = 60.0):
    if not postgres_root_path:
        fail("The pinned SQL toolchain exposes no postgres_root_path; a " +
             "postgres-dialect schema needs a CAS image that ships PostgreSQL.")

    return "\n".join([
        "# Generated by sql_inmemory_db_py_lib (postgres dialect). Do not edit.",
        "from __future__ import annotations",
        "import json, os, subprocess, tempfile, time, shutil, signal, logging",
        "",
        "DIALECT = " + _j(dialect),
        "POSTGRES_ROOT = " + _j(postgres_root_path),
        "ATLAS_BIN = " + _j(atlas_binary_path),
        "DEFAULT_DATABASE = " + _j(database),
        "READY_TIMEOUT = %r" % ready_timeout,
        "MIGRATE_TIMEOUT = %r" % migrate_timeout,
        "DEFAULT_PORT = 5432",
        "",
        "MIG_DIR = os.path.join(os.path.dirname(__file__), " + _j(mig_dir_basename) + ")",
        "logger = logging.getLogger(__name__)",
        "",
        "",
        "def _assert_dialect_matches_mig_info():",
        "    # mig_info.json is the source of truth for the engine this schema",
        "    # targets; the rule carries a `dialect` attribute because Bazel",
        "    # cannot read the file during analysis. Verify they agree.",
        "    path = os.path.join(MIG_DIR, 'mig_info.json')",
        "    if not os.path.exists(path):",
        "        raise RuntimeError('mig_info.json not found at %s' % path)",
        "    with open(path, 'r', encoding='utf-8') as f:",
        "        recorded = (json.load(f) or {}).get('dialect')",
        "    if recorded != DIALECT:",
        "        raise RuntimeError(",
        "            'dialect mismatch: build target declares %r but %s records %r'",
        "            % (DIALECT, path, recorded)",
        "        )",
        "",
        "",
        "def _tail(path, n=60):",
        "    try:",
        "        with open(path, 'r', encoding='utf-8', errors='replace') as f:",
        "            return '\\n'.join(f.read().splitlines()[-n:])",
        "    except Exception:",
        "        return ''",
        "",
        "",
        "class " + class_name + ":",
        "    \"\"\"Disposable PostgreSQL instance with this schema's migrations applied.\"\"\"",
        "",
        "    def __init__(",
        "        self,",
        "        database=None,",
        "        socket_dir=None,",
        "        internal_socket_dir=None,",
        "        sql_port=None,",
        "        store_size=None,",
        "        cockroach_bin=None,",
        "        atlas_bin=None,",
        "        postgres_root=None,",
        "        **kwargs,",
        "    ):",
        "        _ = (socket_dir, store_size, cockroach_bin, kwargs)",
        "        _assert_dialect_matches_mig_info()",
        "",
        "        self._database = database or DEFAULT_DATABASE",
        "        self._atlas_bin = atlas_bin or ATLAS_BIN",
        "        self._postgres_root = postgres_root or POSTGRES_ROOT",
        "        self._initdb_bin = os.path.join(self._postgres_root, 'bin', 'initdb')",
        "        self._postgres_bin = os.path.join(self._postgres_root, 'bin', 'postgres')",
        "        self._port = int(sql_port) if sql_port else DEFAULT_PORT",
        "        self._proc = None",
        "        self._logf = None",
        "",
        "        self._tmpdir = tempfile.mkdtemp(prefix='pg_mem_')",
        "        self._pgdata = os.path.join(self._tmpdir, 'data')",
        "        self._log_path = os.path.join(self._tmpdir, 'postgres.log')",
        "        if internal_socket_dir:",
        "            self._socket_dir = internal_socket_dir",
        "            self._owns_socket_dir = False",
        "        else:",
        "            self._socket_dir = os.path.join(self._tmpdir, 'sock')",
        "            self._owns_socket_dir = True",
        "        os.makedirs(self._socket_dir, exist_ok=True)",
        "",
        "        longest = os.path.join(self._socket_dir, '.s.PGSQL.65535')",
        "        if len(os.fsencode(longest)) >= 108:",
        "            self.close()",
        "            raise RuntimeError('PostgreSQL UDS path is too long: %s' % longest)",
        "",
        "        try:",
        "            self._initdb()",
        "            self._create_database()",
        "            self._start_postgres()",
        "            self._apply_migrations()",
        "        except Exception:",
        "            self.close()",
        "            raise",
        "",
        "    # ---- lifecycle -------------------------------------------------",
        "",
        "    def _initdb(self):",
        "        logger.info('Running initdb into %s', self._pgdata)",
        "        res = subprocess.run(",
        "            [self._initdb_bin, '-D', self._pgdata, '-U', 'postgres',",
        "             '--no-sync', '-E', 'UTF8'],",
        "            check=False, capture_output=True, text=True,",
        "        )",
        "        if res.returncode != 0:",
        "            raise RuntimeError('initdb failed: %s' % (res.stderr or res.stdout))",
        "",
        "    def _create_database(self):",
        "        # Single-user mode needs exclusive access, so this runs before the",
        "        # server starts. It avoids needing psql, which the CAS image does",
        "        # not ship. PostgreSQL has no CREATE DATABASE IF NOT EXISTS.",
        "        logger.info('Creating database %s via single-user backend', self._database)",
        "        res = subprocess.run(",
        "            [self._postgres_bin, '--single', '-D', self._pgdata, 'postgres'],",
        "            input='CREATE DATABASE \\\"%s\\\";\\n' % self._database,",
        "            check=False, capture_output=True, text=True,",
        "        )",
        "        if res.returncode != 0:",
        "            raise RuntimeError('CREATE DATABASE failed: %s' % (res.stderr or res.stdout))",
        "",
        "    def _start_postgres(self):",
        "        self._logf = open(self._log_path, 'wb')",
        "        cmd = [",
        "            self._postgres_bin,",
        "            '-D', self._pgdata,",
        "            '-k', self._socket_dir,",
        "            '-p', str(self._port),",
        "            '-c', 'listen_addresses=',",
        "            '-c', 'fsync=off',",
        "            '-c', 'full_page_writes=off',",
        "            '-c', 'synchronous_commit=off',",
        "        ]",
        "        logger.info('Launching postgres: %s', ' '.join(cmd))",
        "        self._proc = subprocess.Popen(cmd, stdout=self._logf, stderr=subprocess.STDOUT)",
        "        if not self._wait_ready():",
        "            raise RuntimeError(",
        "                'PostgreSQL did not become ready in %.0fs. Log tail:\\n%s'",
        "                % (READY_TIMEOUT, _tail(self._log_path))",
        "            )",
        "        logger.info('PostgreSQL ready on %s', self.getSocketPath())",
        "",
        "    def _wait_ready(self):",
        "        # No psql and no pg_isready in the CAS image, so readiness comes",
        "        # from the socket appearing plus the server's own log line.",
        "        deadline = time.time() + READY_TIMEOUT",
        "        sock = self.getSocketPath()",
        "        while time.time() < deadline:",
        "            if self._proc is not None and self._proc.poll() is not None:",
        "                return False",
        "            if os.path.exists(sock) and 'ready to accept connections' in _tail(self._log_path, 200):",
        "                return True",
        "            time.sleep(0.1)",
        "        return False",
        "",
        "    def _apply_migrations(self):",
        "        # PostgreSQL supports transactional DDL, so no --tx-mode=none and",
        "        # no retry for CockroachDB's transient idle-transaction error.",
        "        args = [",
        "            self._atlas_bin, 'migrate', 'apply',",
        "            '--dir', 'file://' + MIG_DIR,",
        "            '--url', self.getUrl(),",
        "        ]",
        "        env = os.environ.copy()",
        "        env.setdefault('ATLAS_NO_PROMPT', 'true')",
        "        logger.info('Running Atlas migrate: %s', ' '.join(args))",
        "        res = subprocess.run(",
        "            args, check=False, timeout=MIGRATE_TIMEOUT, env=env,",
        "            capture_output=True, text=True,",
        "        )",
        "        if res.returncode != 0:",
        "            raise RuntimeError('atlas migrate apply failed: %s' % (res.stderr or res.stdout))",
        "        if res.stdout:",
        "            logger.info('Atlas: %s', res.stdout.strip())",
        "",
        "    def close(self):",
        "        proc, self._proc = self._proc, None",
        "        if proc is not None:",
        "            try:",
        "                # SIGQUIT is PostgreSQL's immediate shutdown; SIGTERM asks",
        "                # for a smart shutdown that waits for clients.",
        "                proc.send_signal(signal.SIGQUIT)",
        "                proc.wait(timeout=10)",
        "            except Exception:",
        "                try:",
        "                    proc.kill()",
        "                except Exception:",
        "                    pass",
        "        if self._logf is not None:",
        "            try:",
        "                self._logf.close()",
        "            except Exception:",
        "                pass",
        "            self._logf = None",
        "        if self._tmpdir and os.path.isdir(self._tmpdir):",
        "            logger.info('Cleaning temp dir %s', self._tmpdir)",
        "            shutil.rmtree(self._tmpdir, ignore_errors=True)",
        "",
        "    # ---- accessors ---------------------------------------------------",
        "",
        "    def getSocketPath(self):",
        "        return os.path.join(self._socket_dir, '.s.PGSQL.%d' % self._port)",
        "",
        "    def getSocketDir(self):",
        "        return self._socket_dir",
        "",
        "    def getPort(self):",
        "        return self._port",
        "",
        "    def getDatabase(self):",
        "        return self._database",
        "",
        "    def getUrl(self, database=None):",
        "        # The authority must stay empty: a hostname there outranks the",
        "        # host= parameter and clients dial TCP instead.",
        "        db = database or self._database",
        "        return ('postgresql://postgres@/%s?host=%s&port=%d&sslmode=disable'",
        "                % (db, self._socket_dir, self._port))",
        "",
        "    def getSqlAlchemyUrl(self, database=None):",
        "        return self.getUrl(database).replace(",
        "            'postgresql://', 'postgresql+asyncpg://', 1)",
        "",
        "    def getSqlAlchemyDialectUrl(self) -> str:",
        "        # Dialect selector for create_async_engine(..., async_creator=...).",
        "        # Callers must use this rather than naming an engine, so that",
        "        # switching a schema's dialect stays invisible to them.",
        "        return 'postgresql+asyncpg://'",
        "",
        "    def getHost(self):",
        "        # UDS only; the socket directory stands in for a hostname, which",
        "        # is what libpq and asyncpg expect as `host`.",
        "        return self._socket_dir",
        "",
        "    def getPortStr(self):",
        "        return str(self._port)",
        "",
        "    def getUser(self):",
        "        # initdb creates this superuser; CockroachDB's equivalent is root.",
        "        return 'postgres'",
        "",
        "    def tearDown(self):",
        "        # Name the CockroachDB fixture uses, so test teardown is identical",
        "        # for both dialects.",
        "        self.close()",
        "",
        "    # ---- asyncpg helpers (connect via UDS directory + port) ----",
        "    async def async_getAsyncPgConn(self, **kwargs):",
        "        import asyncpg",
        "        return await asyncpg.connect(",
        "            host=self._socket_dir,",
        "            port=self._port,",
        "            user='postgres',",
        "            database=self._database,",
        "            ssl=False,",
        "            **kwargs,",
        "        )",
        "",
        "    async def async_getAsyncPgConnPool(self, min_size: int = 1, max_size: int = 5, **kwargs):",
        "        import asyncpg",
        "        return await asyncpg.create_pool(",
        "            host=self._socket_dir,",
        "            port=self._port,",
        "            user='postgres',",
        "            database=self._database,",
        "            ssl=False,",
        "            min_size=min_size,",
        "            max_size=max_size,",
        "            **kwargs,",
        "        )",
        "",
    ]) + "\n"


def _sql_inmemory_db_py_lib_impl(ctx):
    mig_info = ctx.file.mig_info_file
    mig_src_dir = mig_info.dirname

    migration_files = ctx.files.migration_files
    if migration_files:
        validate_atlas_migration_files(migration_files, mig_src_dir)

    mig_out_dir = ctx.actions.declare_directory(ctx.label.name + "_migrations")

    # mig_info.json travels with the migrations so the generated server can
    # verify at runtime that the dialect it was built for matches the one the
    # schema records. sqlalchemy_orm copies it for the same reason; atlas
    # tolerates the extra file and validate_atlas_migration_files allows it.
    mig_copy_inputs = [mig_info] + migration_files

    ctx.actions.run_shell(
        inputs = mig_copy_inputs,
        outputs = [mig_out_dir],
        command = """
            set -e
            OUT_DIR="{out_dir}"
            mkdir -p "$OUT_DIR"
            # Copy only if we actually have inputs (handles empty migration set).
            if [ -n "{input_files}" ]; then
              cp {input_files} "$OUT_DIR"
            fi
        """.format(
            out_dir = mig_out_dir.path,
            input_files = " ".join([f.path for f in mig_copy_inputs]),
        ),
    )

    module_path = ctx.attr.module_path
    class_name  = ctx.attr.class_name

    # Validate module_path like "pkg.subpkg.module"
    if not module_path:
        fail("module_path must be non-empty (e.g., 'pkg.subpkg.module').")
    parts = module_path.split(".")
    for seg in parts:
        if not seg:
            fail("module_path contains an empty segment (e.g., consecutive dots).")
        c0 = seg[0:1]
        if not c0 or not (_is_letter(c0) or c0 == "_"):
            fail("segment %r must start with [A-Za-z_]" % seg)
        n = len(seg)
        for i in range(n):
            ch = seg[i:i+1]
            if not (_is_letter(ch) or _is_digit(ch) or ch == "_"):
                fail("segment %r must contain only [A-Za-z0-9_]" % seg)

    # Layout -> .../pkg/subpkg/module.py (PEP 420)
    mod_file = parts[-1] + ".py"
    py_out = ctx.actions.declare_file(mod_file)

    # Toolchain paths
    tc = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo
    atlas_binary_path = tc.atlas_binary_path
    cockroach_binary_path = tc.pgsql_binary_path
    postgres_root_path = tc.postgres_root_path

    content = "\n".join([
        "# Generated by sql_inmemory_db_py_lib. Do not edit.",
        "from __future__ import annotations",
        "import json, os, subprocess, tempfile, time, shutil, signal, threading, logging, re, traceback",
        "from urllib.parse import quote_plus, urlparse",
        "",
        "DIALECT = " + _j(ctx.attr.dialect),
        "COCKROACH_BIN = " + _j(cockroach_binary_path),
        "ATLAS_BIN = " + _j(atlas_binary_path),
        "STORE_SIZE = " + _j(ctx.attr.store_size),
        "WATCHDOG_SECS = 180.0",
        "PROBE_TIMEOUT = 20.0",
        "QUIT_TIMEOUT = 10.0",
        "CREATE_DB_TIMEOUT = 30.0",
        "MIGRATE_TIMEOUT = 300.0",
        "",
        "MIG_DIR = os.path.join(os.path.dirname(__file__), " + _j(mig_out_dir.basename) + ")",
        "logger = logging.getLogger(__name__)",
        "",
        "def _assert_dialect_matches_mig_info():",
        "    # mig_info.json is the source of truth for the engine this schema",
        "    # targets. Bazel cannot read it during analysis, so the rule carries",
        "    # a `dialect` attribute and we verify the two agree here.",
        "    path = os.path.join(MIG_DIR, 'mig_info.json')",
        "    if not os.path.exists(path):",
        "        raise RuntimeError('mig_info.json not found at %s' % path)",
        "    with open(path, 'r', encoding='utf-8') as f:",
        "        recorded = (json.load(f) or {}).get('dialect')",
        "    if not recorded:",
        "        raise RuntimeError('%s does not declare a dialect field' % path)",
        "    if recorded != DIALECT:",
        "        raise RuntimeError(",
        "            'dialect mismatch: build target declares %r but %s records %r'",
        "            % (DIALECT, path, recorded)",
        "        )",
        "    if DIALECT != 'cockroachdb':",
        "        raise RuntimeError(",
        "            'in-memory server for dialect %r is not wired up in this "
        + "revision' % DIALECT",
        "        )",
        "",
        "def _tail(path: str, n: int = 40) -> str:",
        "    try:",
        "        with open(path, 'rb') as f:",
        "            f.seek(0, os.SEEK_END)",
        "            size = f.tell()",
        "            block = 4096",
        "            data = b''",
        "            while len(data.splitlines()) <= n and f.tell() > 0:",
        "                f.seek(max(0, f.tell() - block))",
        "                data = f.read(min(block, f.tell())) + data",
        "                f.seek(max(0, f.tell() - block))",
        "            lines = data.decode(errors='replace').splitlines()[-n:]",
        "            return '\\n'.join(lines)",
        "    except Exception:",
        "        return ''",
        "",
        "# ---- helper to build a UDS URL for cockroach/atlas/sql clients ----",
        "def _uds_url(user: str, sock_dir: str, port: int, db: str | None = None) -> str:",
        "    db_part = (db or 'defaultdb')",
        "    return f'postgres://{user}@/{db_part}?host={sock_dir}&port={port}&sslmode=disable'",
        "",
        "class %s:" % class_name,
        "    def __init__(",
        "        self,",
        "        database: str = 'testdb',",
        "        socket_dir: str | None = None,",
        "        internal_socket_dir: str | None = None,",
        "        sql_port: int | None = None,",
        "        store_size: str | None = None,",
        "        cockroach_bin: str | None = None,",
        "        atlas_bin: str | None = None,",
        "        watchdog_secs: float | None = None,",
        "        probe_timeout: float | None = None,",
        "        quit_timeout: float | None = None,",
        "        create_db_timeout: float | None = None,",
        "        migrate_timeout: float | None = None,",
        "        # Tolerate init args meant for other dialects (e.g. postgres_root)",
        "        # so adding one does not silently fall back to a degraded ctor.",
        "        **kwargs,",
        "    ):",
        "        _ = kwargs",
        "        self._tmpdir = tempfile.mkdtemp(prefix='crdb_mem_')",
        "        self._bootstrap_id = os.path.basename(self._tmpdir)",
        "        self._bootstrap_started_at = time.time()",
        "        self._phase_start_times = {}",
        "        self._phase_durations = {}",
        "        self._database = database",
        "        self._user = 'root'",
        "        self._host = '127.0.0.1'",
        "        self._port = None  # discovered from UDS filename",
        "        self._socket_dir = socket_dir or os.path.join(self._tmpdir, 'sock')",
        "        self._internal_socket_dir = internal_socket_dir or self._socket_dir",
        "        self._configured_sql_port = sql_port",
        "        self._store_size = store_size or STORE_SIZE",
        "        self._cockroach_bin = cockroach_bin or COCKROACH_BIN",
        "        self._atlas_bin = atlas_bin or ATLAS_BIN",
        "        self._watchdog_secs = float(WATCHDOG_SECS if watchdog_secs is None else watchdog_secs)",
        "        self._probe_timeout = float(PROBE_TIMEOUT if probe_timeout is None else probe_timeout)",
        "        self._quit_timeout = float(QUIT_TIMEOUT if quit_timeout is None else quit_timeout)",
        "        self._create_db_timeout = float(CREATE_DB_TIMEOUT if create_db_timeout is None else create_db_timeout)",
        "        self._migrate_timeout = float(MIGRATE_TIMEOUT if migrate_timeout is None else migrate_timeout)",
        "        os.makedirs(self._socket_dir, exist_ok=True)",
        "        os.makedirs(self._internal_socket_dir, exist_ok=True)",
        "        self._socket_path = None  # discovered from UDS filename",
        "        self._pidfile = os.path.join(self._tmpdir, 'cockroach.pid')",
        "        self._urlfile = os.path.join(self._tmpdir, 'sql.url')  # fallback only",
        "        self._stdout_log = os.path.join(self._tmpdir, 'cockroach.stdout.log')",
        "        self._stderr_log = os.path.join(self._tmpdir, 'cockroach.stderr.log')",
        "        self._proc = None  # Popen handle to the *server* (no --background)",
        "        _assert_dialect_matches_mig_info()",
        "        logger.info('Temp dir: %s', self._tmpdir)",
        "        logger.info('bootstrap_id=%s bootstrap status=begin', self._bootstrap_id)",
        "        logger.info('Socket dir (public): %s', self._socket_dir)",
        "        logger.info('Socket dir (internal): %s', self._internal_socket_dir)",
        "        logger.info('PID file: %s; URL file: %s', self._pidfile, self._urlfile)",
        "        logger.info('Starting Cockroach single-node (insecure), store=%s', self._store_size)",
        "        self._start_cockroach()",
        "        # Watchdog",
        "        self._watchdog_fired = False",
        "        self._watchdog = threading.Timer(self._watchdog_secs, self._on_watchdog_timeout)",
        "        self._watchdog.daemon = True",
        "        self._watchdog.start()",
        "        try:",
        "            self._begin_phase('readiness')",
        "            self._wait_ready(timeout=self._watchdog_secs)",
        "            self._complete_phase('readiness')",
        "            try: self._watchdog.cancel()",
        "            except Exception: pass",
        "            logger.info('Cockroach is ready; creating database %r', self._database)",
        "            self._begin_phase('create_database')",
        "            self._create_database()",
        "            self._complete_phase('create_database')",
        "            self._begin_phase('migration_readiness')",
        "            self._wait_for_migration_ready(timeout=self._create_db_timeout)",
        "            self._complete_phase('migration_readiness')",
        "            logger.info('Applying migrations from %s', MIG_DIR)",
        "            self._begin_phase('atlas_apply')",
        "            self._apply_migrations()",
        "            self._complete_phase('atlas_apply')",
        "            total_s = time.time() - self._bootstrap_started_at",
        "            logger.info(",
        "                'bootstrap_id=%s bootstrap_complete total_s=%.3f readiness_s=%.3f create_db_s=%.3f migration_ready_s=%.3f atlas_apply_s=%.3f',",
        "                self._bootstrap_id,",
        "                total_s,",
        "                self._phase_durations.get('readiness', -1.0),",
        "                self._phase_durations.get('create_database', -1.0),",
        "                self._phase_durations.get('migration_readiness', -1.0),",
        "                self._phase_durations.get('atlas_apply', -1.0),",
        "            )",
        "        except Exception:",
        "            logger.exception('Error during in-memory Cockroach setup; tearing down. Stderr tail:\\n%s', _tail(self._stderr_log))",
        "            self.close()",
        "            raise",
        "        finally:",
        "            try: self._watchdog.cancel()",
        "            except Exception: pass",
        "",
        "    # ---- lifecycle ----",
        "    def tearDown(self):",
        "        self.close()",
        "",
        "    def close(self):",
        "        logger.info('Shutting down Cockroach (socket=%s)', self._socket_path or self._internal_socket_dir)",
        "        # 1) Try graceful quit via URL over UDS.",
        "        try:",
        "            if self._port is not None:",
        "                quit_url = _uds_url(self._user, self._internal_socket_dir, self._port, db='defaultdb')",
        "                quit_cmd = [self._cockroach_bin, 'quit', '--insecure', '--drain-wait=0s', '--wait=0s', '--url', quit_url]",
        "            else:",
        "                # Fallback to a bare quit if port discovery failed.",
        "                quit_cmd = [self._cockroach_bin, 'quit', '--insecure', '--drain-wait=0s', '--wait=0s']",
        "            logger.info('Running quit command: %s', ' '.join(quit_cmd))",
        "            subprocess.run(quit_cmd, check=False, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=self._quit_timeout)",
        "        except subprocess.TimeoutExpired:",
        "            logger.warning('cockroach quit timed out; will force-terminate')",
        "        except Exception:",
        "            logger.warning('Graceful quit failed; will force-terminate', exc_info=True)",
        "",
        "        # 2) Ensure the *server* process dies even if quit failed.",
        "        try:",
        "            if self._proc is not None:",
        "                logger.info('Proc poll()=%s, PID=%s', self._proc.poll(), getattr(self._proc, 'pid', None))",
        "            if self._proc is not None and self._proc.poll() is None:",
        "                try:",
        "                    os.killpg(self._proc.pid, signal.SIGTERM)",
        "                    logger.info('Sent SIGTERM to process group %s', self._proc.pid)",
        "                except Exception:",
        "                    logger.debug('SIGTERM process-group failed; trying single PID', exc_info=True)",
        "                    try:",
        "                        os.kill(self._proc.pid, signal.SIGTERM)",
        "                        logger.info('Sent SIGTERM to PID %s', self._proc.pid)",
        "                    except Exception:",
        "                        pass",
        "                t0 = time.time()",
        "                while self._proc.poll() is None and time.time() - t0 < 3.0:",
        "                    time.sleep(0.05)",
        "                if self._proc.poll() is None:",
        "                    try:",
        "                        os.killpg(self._proc.pid, signal.SIGKILL)",
        "                        logger.warning('Sent SIGKILL to process group %s', self._proc.pid)",
        "                    except Exception:",
        "                        try:",
        "                            os.kill(self._proc.pid, signal.SIGKILL)",
        "                            logger.warning('Sent SIGKILL to PID %s', self._proc.pid)",
        "                        except Exception:",
        "                            pass",
        "        finally:",
        "            try:",
        "                if self._proc is not None:",
        "                    try: self._proc.wait(timeout=2.0)",
        "                    except Exception: pass",
        "            finally:",
        "                self._proc = None",
        "                logger.info('Cleaning temp dir %s', self._tmpdir)",
        "                shutil.rmtree(self._tmpdir, ignore_errors=True)",
        "",
        "    def __del__(self):",
        "        try: self.close()",
        "        except Exception: pass",
        "",
        "    # ---- helpers ----",
        "    def _on_watchdog_timeout(self):",
        "        self._watchdog_fired = True",
        "        logger.error('Watchdog fired after %.0fs: Cockroach did not become ready. Tearing down. Stderr tail:\\n%s', self._watchdog_secs, _tail(self._stderr_log))",
        "        try: self.close()",
        "        except Exception: logger.debug('Error while tearing down after watchdog timeout', exc_info=True)",
        "",
        "    def _begin_phase(self, name: str):",
        "        self._phase_start_times[name] = time.time()",
        "        logger.info('bootstrap_id=%s phase=%s status=begin', self._bootstrap_id, name)",
        "",
        "    def _complete_phase(self, name: str):",
        "        started_at = self._phase_start_times.get(name)",
        "        elapsed_s = 0.0 if started_at is None else time.time() - started_at",
        "        self._phase_durations[name] = elapsed_s",
        "        logger.info('bootstrap_id=%s phase=%s status=success elapsed_s=%.3f', self._bootstrap_id, name, elapsed_s)",
        "        return elapsed_s",
        "",
        "    def _parse_host_port_from_url(self, url: str):",
        "        # fallback only",
        "        u = urlparse(url.strip())",
        "        net = u.netloc or ''",
        "        if '@' in net: net = net.split('@', 1)[1]",
        "        host, port = None, None",
        "        if net.startswith('['):",
        "            s = net.rfind(']:')",
        "            if s != -1:",
        "                host = net[1:s]",
        "                port = int(net[s+2:])",
        "        else:",
        "            if ':' in net:",
        "                host, p = net.rsplit(':', 1)",
        "                port = int(p)",
        "            else:",
        "                host = net",
        "        if not host or port is None:",
        "            raise RuntimeError(f'Could not parse host/port from listening URL: {url!r}')",
        "        user = u.username or 'root'",
        "        return host, port, user",
        "",
        "    def _start_cockroach(self):",
        "        # IMPORTANT: no '--background' here. We keep a handle to the *server*.",
        "        sql_addr = '--sql-addr=:0'",
        "        if self._configured_sql_port is not None:",
        "            sql_addr = f'--sql-addr=127.0.0.1:{self._configured_sql_port}'",
        "        cmd = [",
        "            self._cockroach_bin, 'start-single-node',",
        "            '--insecure',",
        "            f'--store=type=mem,size={self._store_size}',",
        "            '--listen-addr=127.0.0.1:0',     # randomize RPC port to avoid :26257 collisions",
        "            sql_addr,",
        "            '--http-addr=127.0.0.1:0',     # OS chooses a free HTTP port; local only",
        "            '--advertise-addr=127.0.0.1',",
        "            f'--socket-dir={self._internal_socket_dir}',  # internal UDS readiness gate",
        "            f'--pid-file={self._pidfile}',",
        "            f'--listening-url-file={self._urlfile}',  # fallback (we do not wait on it)",
        "        ]",
        "        logger.info('Launching cockroach: %s', ' '.join(cmd))",
        "        env = os.environ.copy()",
        "        env.setdefault('COCKROACH_SKIP_ENABLING_DIAGNOSTIC_REPORTING', 'true')",
        "        self._stdout_fh = open(self._stdout_log, 'wb')",
        "        self._stderr_fh = open(self._stderr_log, 'wb')",
        "        self._proc = subprocess.Popen(",
        "            cmd,",
        "            stdin=subprocess.DEVNULL, stdout=self._stdout_fh, stderr=self._stderr_fh,",
        "            close_fds=True, start_new_session=True, env=env,",
        "        )",
        "        logger.info('Cockroach PID=%s; logs: stdout=%s stderr=%s', self._proc.pid, self._stdout_log, self._stderr_log)",
        "",
        "    def _discover_socket_from_dir(self):",
        "        \"\"\"Find a Cockroach UDS under self._internal_socket_dir: '.s.PGSQL.<port>'\"\"\"",
        "        try:",
        "            names = []",
        "            try:",
        "                names = os.listdir(self._internal_socket_dir)",
        "            except FileNotFoundError:",
        "                logger.info('Socket dir not present yet: %s', self._internal_socket_dir)",
        "                return False",
        "            logger.info('Socket dir contents: %s', names)",
        "            for name in names:",
        "                m = re.fullmatch(r\"\\.s\\.PGSQL\\.(\\d+)\", name)",
        "                if not m:",
        "                    logger.debug('Ignoring non-socket candidate: %s', name)",
        "                    continue",
        "                port = int(m.group(1))",
        "                path = os.path.join(self._internal_socket_dir, name)",
        "                if not os.path.exists(path):",
        "                    logger.debug('Socket candidate disappeared: %s', path)",
        "                    continue",
        "                self._socket_path = path",
        "                self._port = port",
        "                logger.info('Discovered Cockroach UDS: %s (port=%d)', self._socket_path, self._port)",
        "                return True",
        "        except Exception:",
        "            logger.debug('Error while scanning socket dir; will retry\\n%s', traceback.format_exc())",
        "        return False",
        "",
        "    def _run_sql(self, db: str, sql: str, timeout: float, *, capture_output: bool = False):",
        "        if self._port is None and not self._discover_socket_from_dir():",
        "            raise RuntimeError('Cockroach socket not discovered before running SQL command')",
        "        if self._port is None:",
        "            raise RuntimeError('Cockroach SQL port not discovered from socket filename before running SQL command')",
        "        url = _uds_url(self._user, self._internal_socket_dir, self._port, db=db)",
        "        cmd = [self._cockroach_bin, 'sql', '--url', url, f'--execute={sql}']",
        "        kwargs = {}",
        "        if capture_output:",
        "            kwargs.update(stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)",
        "        else:",
        "            kwargs.update(stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)",
        "        return subprocess.run(cmd, check=True, timeout=timeout, **kwargs)",
        "",
        "    def _wait_for_sql_stability(self, db: str, timeout: float):",
        "        logger.info('Waiting for SQL stability on %s (timeout=%.0fs)', db, timeout)",
        "        start = time.time()",
        "        deadline = start + timeout",
        "        probe_backoff = 0.2",
        "        probe_tries = 0",
        "        consecutive_successes = 0",
        "        while True:",
        "            now = time.time()",
        "            if now >= deadline:",
        "                break",
        "            per_call_timeout = min(self._probe_timeout, max(0.1, deadline - now))",
        "            probe_tries += 1",
        "            logger.info('SQL stability probe #%d for %s (timeout=%.2fs)', probe_tries, db, per_call_timeout)",
        "            try:",
        "                self._run_sql(db, 'SELECT 1', per_call_timeout)",
        "                consecutive_successes += 1",
        "                logger.info('SQL stability success #%d for %s', consecutive_successes, db)",
        "                if consecutive_successes >= 2:",
        "                    return",
        "            except subprocess.TimeoutExpired:",
        "                consecutive_successes = 0",
        "                logger.info('SQL stability probe timed out after %.2fs; stderr tail:\\n%s', per_call_timeout, _tail(self._stderr_log))",
        "            except Exception as e:",
        "                consecutive_successes = 0",
        "                logger.info('SQL stability probe failed (%s); stderr tail:\\n%s', e.__class__.__name__, _tail(self._stderr_log))",
        "            time.sleep(probe_backoff)",
        "            logger.info('SQL stability retry backoff=%.2fs', probe_backoff)",
        "            probe_backoff = min(probe_backoff * 1.5, 2.0)",
        "        raise RuntimeError('Cockroach SQL did not stabilize for %s in time (%.0fs). Stderr tail:\\n%s' % (db, timeout, _tail(self._stderr_log)))",
        "",
        "    def _wait_ready(self, timeout: float = 180.0):",
        "        logger.info('Waiting for Cockroach to become ready (timeout=%.0fs)', timeout)",
        "        logger.info('Will gate on UDS in: %s', self._internal_socket_dir)",
        "        start = time.time()",
        "        deadline = start + timeout",
        "",
        "        # 1) Wait for a socket file to appear; exponential backoff.",
        "        backoff = 0.05",
        "        tries = 0",
        "        while time.time() < deadline:",
        "            tries += 1",
        "            if self._socket_path is None:",
        "                if self._discover_socket_from_dir():",
        "                    logger.info('Socket discovered after %d scans', tries)",
        "                    break",
        "            else:",
        "                break",
        "            time.sleep(backoff)",
        "            logger.info('No socket yet; retry #%d, backoff=%.3fs', tries, backoff)",
        "            backoff = min(backoff * 1.7, 0.5)",
        "",
        "        if self._socket_path is None:",
        "            # Best-effort fallback: try the URL file once, then give up.",
        "            try:",
        "                if os.path.exists(self._urlfile) and os.path.getsize(self._urlfile) > 0:",
        "                    with open(self._urlfile, 'r') as f:",
        "                        url_text = f.read().strip()",
        "                    logger.info('Read listening URL file: %s', url_text)",
        "                    host, port, user = self._parse_host_port_from_url(url_text)",
        "                    self._host = host or self._host",
        "                    self._port = port or self._port",
        "                    self._user = user or self._user",
        "                else:",
        "                    logger.info('Listening URL file not present or empty: %s', self._urlfile)",
        "            except Exception:",
        "                logger.info('Fallback URL parsing failed:\\n%s', traceback.format_exc())",
        "",
        "        # 2) Probe SQL via URL over the UDS (authoritative readiness).",
        "        if self._port is None:",
        "            raise RuntimeError('Cockroach SQL port not discovered from socket filename before deadline. Stderr tail:\\n' + _tail(self._stderr_log))",
        "        self._wait_for_sql_stability('defaultdb', max(1.0, deadline - time.time()))",
        "        logger.info('Cockroach is accepting stable SQL connections via UDS URL')",
        "",
        "    def _wait_for_migration_ready(self, timeout: float):",
        "        self._wait_for_sql_stability(self._database, timeout)",
        "",
        "    def _create_database(self):",
        "        logger.info('Creating database %r (timeout=%.0fs)', self._database, self._create_db_timeout)",
        "        deadline = time.time() + self._create_db_timeout",
        "        attempt = 0",
        "        backoff = 0.2",
        "        while True:",
        "            now = time.time()",
        "            if now >= deadline:",
        "                break",
        "            per_call_timeout = min(self._create_db_timeout, max(0.1, deadline - now))",
        "            attempt += 1",
        "            logger.info('Create database attempt #%d for %r (timeout=%.2fs)', attempt, self._database, per_call_timeout)",
        "            try:",
        "                res = self._run_sql('defaultdb', f'CREATE DATABASE IF NOT EXISTS {self._database}', per_call_timeout, capture_output=True)",
        "                if res.stdout:",
        "                    logger.info(res.stdout.strip())",
        "                return",
        "            except subprocess.TimeoutExpired:",
        "                logger.info('Create database timed out after %.2fs; stderr tail:\\n%s', per_call_timeout, _tail(self._stderr_log))",
        "            except Exception as e:",
        "                logger.info('Create database attempt failed (%s); stderr tail:\\n%s', e.__class__.__name__, _tail(self._stderr_log))",
        "            time.sleep(backoff)",
        "            logger.info('Create database retry backoff=%.2fs', backoff)",
        "            backoff = min(backoff * 1.5, 2.0)",
        "        raise RuntimeError('CREATE DATABASE did not succeed in time (%.0fs). Stderr tail:\\n%s' % (self._create_db_timeout, _tail(self._stderr_log)))",
        "",
        "    def _apply_migrations(self):",
        "        # CRDB-friendly settings + retry once on transient txn-state error.",
        "        if self._port is None and not self._discover_socket_from_dir():",
        "            raise RuntimeError('Cockroach socket not discovered before applying migrations')",
        "        if self._port is None:",
        "            raise RuntimeError('Cockroach SQL port not discovered from socket filename')",
        "        url = _uds_url(self._user, self._internal_socket_dir, self._port, db=self._database)",
        "        args = [",
        "            self._atlas_bin, 'migrate', 'apply',",
        "            '--dir', 'file://' + MIG_DIR,",
        "            '--url', url,",
        "            '--tx-mode', 'none',",
        "            '--lock-timeout', '0s',",
        "        ]",
        "        env = os.environ.copy()",
        "        env.setdefault('ATLAS_NO_PROMPT', 'true')",
        "        logger.info('Running Atlas migrate: %s', ' '.join(args))",
        "        logger.info('Atlas URL: %s', url)",
        "",
        "        def _run_once():",
        "            return subprocess.run(",
        "                args, check=True, timeout=self._migrate_timeout, env=env,",
        "                stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True,",
        "            )",
        "",
        "        try:",
        "            attempt_start = time.time()",
        "            logger.info('bootstrap_id=%s phase=atlas_apply atlas_attempt=1 status=begin', self._bootstrap_id)",
        "            res = _run_once()",
        "            logger.info(",
        "                'bootstrap_id=%s phase=atlas_apply atlas_attempt=1 status=success elapsed_s=%.3f',",
        "                self._bootstrap_id,",
        "                time.time() - attempt_start,",
        "            )",
        "            if res.stdout:",
        "                logger.info('Atlas output (truncated 2k):\\n%s', res.stdout[-2000:])",
        "        except subprocess.CalledProcessError as e:",
        "            out = (e.stdout or '') + ('\\n' + e.stderr if e.stderr else '')",
        "            low = out.lower()",
        "            if 'unexpected transaction status idle' in low or 'pq: unexpected transaction status idle' in low:",
        "                logger.info(",
        "                    'bootstrap_id=%s phase=atlas_apply atlas_attempt=1 status=retryable_failure elapsed_s=%.3f retry_reason=unexpected_transaction_status_idle',",
        "                    self._bootstrap_id,",
        "                    time.time() - attempt_start,",
        "                )",
        "                logger.info('Atlas migrate apply hit transient CRDB txn-state error; retrying once...')",
        "                time.sleep(0.5)",
        "                retry_start = time.time()",
        "                logger.info('bootstrap_id=%s phase=atlas_apply atlas_attempt=2 status=begin', self._bootstrap_id)",
        "                res2 = _run_once()",
        "                logger.info(",
        "                    'bootstrap_id=%s phase=atlas_apply atlas_attempt=2 status=success elapsed_s=%.3f',",
        "                    self._bootstrap_id,",
        "                    time.time() - retry_start,",
        "                )",
        "                logger.info('Atlas migration apply completed successfully on retry')",
        "                if res2.stdout:",
        "                    logger.info('Atlas output (retry, truncated 2k):\\n%s', res2.stdout[-2000:])",
        "            else:",
        "                logger.error(",
        "                    'bootstrap_id=%s phase=atlas_apply atlas_attempt=1 status=failed elapsed_s=%.3f',",
        "                    self._bootstrap_id,",
        "                    time.time() - attempt_start,",
        "                )",
        "                logger.error('Atlas migrate apply failed (truncated 4k):\\n%s', out[-4000:])",
        "                raise",
        "        else:",
        "            logger.info('Atlas migration apply completed successfully')",
        "",
        "    # ---- accessors ----",
        "    def getHost(self) -> str: return self._host",
        "    def getPort(self) -> int:",
        "        if self._port is None:",
        "            raise RuntimeError('Socket port not discovered yet')",
        "        return int(self._port)",
        "    def getPortStr(self) -> str:",
        "        if self._port is None:",
        "            raise RuntimeError('Socket port not discovered yet')",
        "        return str(self._port)",
        "    def getUser(self) -> str: return self._user",
        "    def getDatabase(self) -> str: return self._database",
        "    def getSocketDir(self) -> str: return self._socket_dir",
        "    def getSocketPath(self) -> str: return self._socket_path or ''",
        "    def getUrl(self) -> str:",
        "        if self._port is None:",
        "            raise RuntimeError('SQL port not discovered yet')",
        "        return f'postgres://{self._user}@{self._host}:{self._port}/{self._database}?sslmode=disable'",
        "",
        "    def getSqlAlchemyDialectUrl(self) -> str:",
        "        # Dialect selector for create_async_engine(..., async_creator=...).",
        "        # Callers must use this rather than naming an engine, so that",
        "        # switching a schema's dialect stays invisible to them.",
        "        return 'cockroachdb+asyncpg://'",
        "",
        "    # ---- asyncpg helpers (connect via UDS directory + port) ----",
        "    async def async_getAsyncPgConn(self, **kwargs):",
        "        import asyncpg",
        "        if self._socket_path is None and not self._discover_socket_from_dir():",
        "            raise RuntimeError('Cockroach socket not ready for async connection')",
        "        if self._port is None:",
        "            raise RuntimeError('Cockroach SQL port not discovered yet')",
        "        return await asyncpg.connect(",
        "            host=self._internal_socket_dir,",
        "            port=int(self._port),",
        "            user=self._user,",
        "            database=self._database,",
        "            ssl=False,",
        "            **kwargs,",
        "        )",
        "",
        "    async def async_getAsyncPgConnPool(self, min_size: int = 1, max_size: int = 5, **kwargs):",
        "        import asyncpg",
        "        if self._socket_path is None and not self._discover_socket_from_dir():",
        "            raise RuntimeError('Cockroach socket not ready for async connection pool')",
        "        if self._port is None:",
        "            raise RuntimeError('Cockroach SQL port not discovered yet')",
        "        return await asyncpg.create_pool(",
        "            host=self._internal_socket_dir,",
        "            port=int(self._port),",
        "            user=self._user,",
        "            database=self._database,",
        "            ssl=False,",
        "            min_size=min_size,",
        "            max_size=max_size,",
        "            **kwargs,",
        "        )",
    ]) + "\n"

    if ctx.attr.dialect == "postgres":
        content = _postgres_inmemory_module_content(
            dialect = ctx.attr.dialect,
            postgres_root_path = postgres_root_path,
            atlas_binary_path = atlas_binary_path,
            mig_dir_basename = mig_out_dir.basename,
            class_name = class_name,
            database = "testdb",
        )

    ctx.actions.write(output = py_out, content = content)

    runfiles = ctx.runfiles(files = [py_out, mig_out_dir])

    pyinfo = PyInfo(
        transitive_sources = depset([py_out]),
        imports = depset([]),
        has_py3_only_sources = True,
    )

    return [DefaultInfo(files = depset([py_out]), runfiles = runfiles), pyinfo]

sql_inmemory_db_py_lib = rule(
    implementation = _sql_inmemory_db_py_lib_impl,
    attrs = {
        "migration_files": attr.label_list(allow_files = True),
        "mig_info_file": attr.label(allow_single_file = True, mandatory = True),
        "dialect": attr.string(
            default = "cockroachdb",
            values = ["cockroachdb", "postgres"],
            doc = (
                "Database engine this schema targets. Must agree with the " +
                "'dialect' field in mig_info.json; the cross-check happens at " +
                "action time because Bazel cannot read file contents during " +
                "analysis."
            ),
        ),
        "module_path": attr.string(mandatory = True),
        "class_name":  attr.string(mandatory = True),
        "store_size":  attr.string(default = "1GiB"),
    },
    toolchains = ["//bazel/sql:toolchain_type"],
)

# -----------------------------------------------------------------------------
# sql_inmemory_db_oci_image: compose generated in-memory DB python module,
# schema-specific launcher, python binary, and OCI image.
# -----------------------------------------------------------------------------
def _sql_inmemory_db_entrypoint_py_impl(ctx):
    out = ctx.actions.declare_file(ctx.label.name)
    content = "\n".join([
        "from __future__ import annotations",
        "import importlib",
        "",
        "from bazel.sql.inmemory_db_server import runServerMain",
        "",
        "GENERATED_MODULE_PATH = " + _j(ctx.attr.generated_module_path),
        "GENERATED_CLASS_NAME = " + _j(ctx.attr.generated_class_name),
        "DEFAULT_BIND_TARGET = " + _j(ctx.attr.default_bind_target),
        "DEFAULT_DATABASE = " + _j(ctx.attr.default_database),
        "DEFAULT_SQL_PORT = " + str(ctx.attr.default_sql_port),
        "DEFAULT_STORE_SIZE = " + _j(ctx.attr.default_store_size),
        "",
        "def main(argv: list[str] | None = None) -> int:",
        "    generated_module = importlib.import_module(GENERATED_MODULE_PATH)",
        "    return runServerMain(",
        "        generatedModule=generated_module,",
        "        generatedClassName=GENERATED_CLASS_NAME,",
        "        defaultBindTarget=DEFAULT_BIND_TARGET,",
        "        defaultDatabase=DEFAULT_DATABASE,",
        "        defaultSqlPort=DEFAULT_SQL_PORT,",
        "        defaultStoreSize=DEFAULT_STORE_SIZE,",
        "        argv=argv,",
        "    )",
        "",
        "if __name__ == \"__main__\":",
        "    raise SystemExit(main())",
    ]) + "\n"
    ctx.actions.write(output = out, content = content)
    return [DefaultInfo(files = depset([out]))]

_sql_inmemory_db_entrypoint_py = rule(
    implementation = _sql_inmemory_db_entrypoint_py_impl,
    attrs = {
        "generated_module_path": attr.string(mandatory = True),
        "generated_class_name": attr.string(mandatory = True),
        "default_bind_target": attr.string(mandatory = True),
        "default_database": attr.string(mandatory = True),
        "default_sql_port": attr.int(mandatory = True),
        "default_store_size": attr.string(mandatory = True),
    },
)

def sql_inmemory_db_oci_image(
        name,
        migration_files,
        mig_info_file,
        database = "testdb",
        dialect = "cockroachdb",
        bind_target = None,
        sql_port = 26257,
        store_size = "1GiB",
        visibility = None,
        testonly = False,
        package_dir = "/app",
        base = "@lumesof_base_image",
        extra_sonames = [],
        keep_empty_dirs = False,
        build_image = True):
    """Generate the in-memory DB module, its server binary, and (optionally) an image.

    ``build_image`` exists because the OCI packaging tool cannot tar a directory
    symlink, and the PostgreSQL runtime tools are a whole install tree rather
    than a single binary. Fixture schemas that only need the server binary for
    tests set it to False.
    """
    package_segments = []
    package_name = native.package_name()
    if package_name:
        package_segments = [_sanitize_py_identifier(seg) for seg in package_name.split("/") if seg]
    module_name = _sanitize_py_identifier("_" + name + "_inmemory_db")
    module_path = ".".join(package_segments + [module_name]) if package_segments else module_name

    class_name = "Inmemory" + _to_pascal_case(name) + "Db"

    generated_lib_name = "_" + name + "_inmemory_db_lib"
    entrypoint_name = "_" + name + "_server_main.py"
    server_name = name + "_server"
    image_impl_name = "_" + name + "_oci_image_impl"

    sql_inmemory_db_py_lib(
        name = generated_lib_name,
        migration_files = migration_files,
        mig_info_file = mig_info_file,
        module_path = module_path,
        class_name = class_name,
        dialect = dialect,
        store_size = store_size,
        visibility = ["//visibility:private"],
        testonly = testonly,
    )

    resolved_bind_target = bind_target if bind_target != None else "unix:///var/run/lumesof-inmemory-db"

    _sql_inmemory_db_entrypoint_py(
        name = entrypoint_name,
        generated_module_path = module_path,
        generated_class_name = class_name,
        default_bind_target = resolved_bind_target,
        default_database = database,
        default_sql_port = sql_port,
        default_store_size = store_size,
        visibility = ["//visibility:private"],
        testonly = testonly,
    )

    lumesof_py_binary(
        name = server_name,
        srcs = [":" + entrypoint_name],
        main = entrypoint_name,
        std_deps = [
            ":" + generated_lib_name,
            "//bazel/sql:inmemory_db_server",
        ],
        data = [
            "//bazel/sql:sql_runtime_tools_postgres" if dialect == "postgres" else "//bazel/sql:sql_runtime_tools",
        ],
        visibility = visibility,
        testonly = testonly,
    )

    if not build_image:
        return

    lumesof_oci_image(
        name = image_impl_name,
        binary = ":" + server_name,
        package_dir = package_dir,
        base = base,
        extra_sonames = extra_sonames,
        keep_empty_dirs = keep_empty_dirs,
    )

    native.alias(
        name = name + "_oci_image",
        actual = ":" + image_impl_name,
        visibility = visibility,
        testonly = testonly,
    )

# -----------------------------------------------------------------------------
# sql_migration_runner_oci_image: a one-shot image that applies a schema's
# migrations to an already-running database.
#
# The in-memory image bundles a database engine and applies migrations to
# itself. A persistent deployment needs the opposite: no engine, just atlas and
# the migration directory, pointed at a URL supplied at run time. Atlas' own
# revision table makes re-runs idempotent, which is what a persistent volume
# requires -- migrations must be safe to apply on every upgrade, not only at
# first boot.
# -----------------------------------------------------------------------------

def _sql_migration_runner_py_impl(ctx):
    mig_info = ctx.file.mig_info_file
    migration_files = ctx.files.migration_files
    if migration_files:
        validate_atlas_migration_files(migration_files, mig_info.dirname)

    mig_out_dir = ctx.actions.declare_directory(ctx.label.name + "_migrations")
    copy_inputs = [mig_info] + migration_files
    ctx.actions.run_shell(
        inputs = copy_inputs,
        outputs = [mig_out_dir],
        command = """
            set -e
            mkdir -p "{out_dir}"
            cp {input_files} "{out_dir}"
        """.format(
            out_dir = mig_out_dir.path,
            input_files = " ".join([f.path for f in copy_inputs]),
        ),
        mnemonic = "CopyMigrationsForRunner",
    )

    out = ctx.outputs.main_out
    content = "\n".join([
        "# Generated by sql_migration_runner_oci_image. Do not edit.",
        "from __future__ import annotations",
        "import argparse, json, os, subprocess, sys",
        "",
        "DIALECT = " + _j(ctx.attr.dialect),
        "DEFAULT_URL_ENV = " + _j(ctx.attr.url_env),
        "MIG_DIR = os.path.join(os.path.dirname(os.path.abspath(__file__)), " +
            _j(mig_out_dir.basename) + ")",
        "ATLAS_RUNFILES = (",
        "    '_main/bazel/sql/sql_runtime_tools_atlas',",
        "    '_main/bazel/sql/sql_runtime_tools_postgres_atlas',",
        ")",
        "",
        "",
        "def _resolve_atlas():",
        "    try:",
        "        from python.runfiles import Runfiles",
        "        r = Runfiles.Create()",
        "    except Exception:",
        "        r = None",
        "    for rel in ATLAS_RUNFILES:",
        "        if r is not None:",
        "            p = r.Rlocation(rel)",
        "            if p and os.path.exists(p):",
        "                return p",
        "        p = os.path.join(os.getcwd(), rel)",
        "        if os.path.exists(p):",
        "            return p",
        "    raise RuntimeError('atlas binary not found in runfiles')",
        "",
        "",
        "def _assert_dialect():",
        "    path = os.path.join(MIG_DIR, 'mig_info.json')",
        "    with open(path, 'r', encoding='utf-8') as f:",
        "        recorded = (json.load(f) or {}).get('dialect')",
        "    if recorded != DIALECT:",
        "        raise RuntimeError(",
        "            'dialect mismatch: image built for %r but %s records %r'",
        "            % (DIALECT, path, recorded)",
        "        )",
        "",
        "",
        "def main(argv=None) -> int:",
        "    parser = argparse.ArgumentParser(",
        "        description='Apply this schema\\'s migrations to a running database.'",
        "    )",
        "    parser.add_argument(",
        "        '--url',",
        "        default=os.environ.get(DEFAULT_URL_ENV, ''),",
        "        help='Database URL. Defaults to the %s environment variable.' % DEFAULT_URL_ENV,",
        "    )",
        "    args = parser.parse_args(argv)",
        "    if not args.url:",
        "        print('ERROR: no database URL; pass --url or set %s' % DEFAULT_URL_ENV,",
        "              file=sys.stderr)",
        "        return 2",
        "",
        "    _assert_dialect()",
        "    atlas = _resolve_atlas()",
        "    cmd = [atlas, 'migrate', 'apply', '--dir', 'file://' + MIG_DIR, '--url', args.url]",
        "    env = os.environ.copy()",
        "    env.setdefault('ATLAS_NO_PROMPT', 'true')",
        "    print('Running: %s' % ' '.join(cmd), flush=True)",
        "    return subprocess.run(cmd, env=env, check=False).returncode",
        "",
        "",
        "if __name__ == '__main__':",
        "    raise SystemExit(main())",
    ]) + "\n"
    ctx.actions.write(output = out, content = content)

    runfiles = ctx.runfiles(files = [out, mig_out_dir])
    return [
        DefaultInfo(files = depset([out, mig_out_dir]), runfiles = runfiles),
        PyInfo(transitive_sources = depset([out]), imports = depset([]), has_py3_only_sources = True),
    ]

_sql_migration_runner_py = rule(
    implementation = _sql_migration_runner_py_impl,
    attrs = {
        "migration_files": attr.label_list(allow_files = True),
        "mig_info_file": attr.label(allow_single_file = True, mandatory = True),
        "dialect": attr.string(default = "cockroachdb", values = ["cockroachdb", "postgres"]),
        "url_env": attr.string(default = "DATABASE_URL_BOOTSTRAP"),
        # Predeclared so //pkg:<name>_main.py is a real, single-file target.
        # py_binary's `main` is a label attribute: a file created with
        # declare_file() is an output artifact but owns no label, so `main`
        # would reference a phantom source file. Building the py_binary still
        # worked (main is matched by name against srcs), but building that
        # label directly failed -- which CI does, because bazel-diff lists it
        # among impacted targets. This rule emits two outputs, so the label
        # cannot be the rule's own; it needs its own.
        "main_out": attr.output(mandatory = True),
    },
)

def sql_migration_runner_oci_image(
        name,
        migration_files,
        mig_info_file,
        dialect = "cockroachdb",
        url_env = "DATABASE_URL_BOOTSTRAP",
        visibility = None,
        testonly = False,
        package_dir = "/app",
        base = "@lumesof_base_image"):
    """Package atlas plus a schema's migrations as a one-shot migration Job image."""
    lib_name = "_" + name + "_runner"
    _sql_migration_runner_py(
        name = lib_name,
        main_out = lib_name + "_main.py",
        migration_files = migration_files,
        mig_info_file = mig_info_file,
        dialect = dialect,
        url_env = url_env,
        visibility = ["//visibility:private"],
        testonly = testonly,
    )

    lumesof_py_binary(
        name = name,
        srcs = [":" + lib_name],
        main = lib_name + "_main.py",
        data = [
            "//bazel/sql:sql_runtime_tools_postgres" if dialect == "postgres" else "//bazel/sql:sql_runtime_tools",
        ],
        std_deps = ["@rules_python//python/runfiles"],
        visibility = visibility,
        testonly = testonly,
    )

    lumesof_oci_image(
        name = "_" + name + "_oci_image_impl",
        binary = ":" + name,
        package_dir = package_dir,
        base = base,
    )

    native.alias(
        name = name + "_oci_image",
        actual = ":_" + name + "_oci_image_impl",
        visibility = visibility,
        testonly = testonly,
    )


# -----------------------------------------------------------------------------
# sqlalchemy_orm: generate a SQLAlchemy ORM module from migrations
# Uses sql_tool 'create-orm' (Atlas + Cockroach dev node + sqlacodegen)
# -----------------------------------------------------------------------------

def _sqlalchemy_orm_impl(ctx):
    # Validate that all files live alongside mig_info_file.
    mig_info = ctx.file.mig_info_file
    mig_src_dir = mig_info.dirname

    migration_files = ctx.files.migration_files
    if migration_files:
        validate_atlas_migration_files(migration_files, mig_src_dir)

    # Hermetic copy of migrations into a TreeArtifact.
    mig_dir = ctx.actions.declare_directory(ctx.label.name + "_migrations")
    ctx.actions.run_shell(
        inputs = [mig_info] + migration_files,
        outputs = [mig_dir],
        command = """
            set -e
            OUT_DIR="{out_dir}"
            mkdir -p "$OUT_DIR"
            {copy_cmds}
        """.format(
            out_dir = mig_dir.path,
            copy_cmds = " && ".join(
                ["cp %s \"$OUT_DIR\"" % f.path for f in ([mig_info] + migration_files)]
            ) if (migration_files or mig_info) else ":",
        ),
        mnemonic = "CopyMigrationsForOrmGen",
        progress_message = "Copying migrations -> %s" % mig_dir.path,
    )

    # Output module: <rule_name>_models.py (in current package at runtime).
    out_py = ctx.actions.declare_file(ctx.label.name + "_models.py")

    # Toolchain paths.
    tc = ctx.toolchains["//bazel/sql:toolchain_type"].sqlinfo
    atlas_binary_path = tc.atlas_binary_path
    cockroach_binary_path = tc.pgsql_binary_path
    postgres_root_path = tc.postgres_root_path

    # sql_tool executable + runfiles.
    tool_exec     = ctx.executable._sql_tool
    tool_di       = ctx.attr._sql_tool[DefaultInfo]
    tool_ftr      = tool_di.files_to_run
    tool_runfiles = tool_di.default_runfiles.files

    # Invoke: sql_tool create-orm
    argv = [
        "create-orm",
        "--dialect", ctx.attr.dialect,
        "--atlas-path", atlas_binary_path,
        "--cockroach-path", cockroach_binary_path,
        "--postgres-root", postgres_root_path,
        "--migration-dir", mig_dir.path,
        "--out-py", out_py.path,
        "--mem-size", ctx.attr.store_size,
    ]

    env = {
        # Avoid AppImage FUSE mounts in constrained CI/remote executors.
        "APPIMAGE_EXTRACT_AND_RUN": "1",
    }

    ctx.actions.run(
        executable = tool_exec,
        arguments = argv,
        inputs = depset([mig_dir], transitive = [tool_runfiles]),
        tools = [tool_ftr],
        outputs = [out_py],
        env = env,
        use_default_shell_env = True,
        execution_requirements = {
            "runfiles_manifests": "",
        },
        mnemonic = "SqlAlchemyCreateOrm",
        progress_message = "Generating SQLAlchemy ORM -> %s" % out_py.path,
    )

    runfiles = ctx.runfiles(files = [out_py])

    pyinfo = PyInfo(
        transitive_sources = depset([out_py]),
        imports = depset([]),
        has_py3_only_sources = True,
    )

    return [DefaultInfo(files = depset([out_py]), runfiles = runfiles), pyinfo]

sqlalchemy_orm = rule(
    implementation = _sqlalchemy_orm_impl,
    attrs = {
        "migration_files": attr.label_list(allow_files = True),
        "mig_info_file":   attr.label(allow_single_file = True, mandatory = True),
        "dialect": attr.string(
            default = "cockroachdb",
            values = ["cockroachdb", "postgres"],
            doc = (
                "Database engine this schema targets. Must agree with the " +
                "'dialect' field in mig_info.json; the cross-check happens at " +
                "action time because Bazel cannot read file contents during " +
                "analysis."
            ),
        ),
        "store_size":      attr.string(default = "1GiB"),
        "_sql_tool": attr.label(
            cfg = "exec",
            executable = True,
            default = Label("//bazel/sql:sql_tool"),
        ),
    },
    toolchains = ["//bazel/sql:toolchain_type"],
)
