"""SQL toolchain: expose absolute paths for Atlas, Cockroach and PostgreSQL from a single CAS mount."""

load("//bazel/archive_paths:archive_paths_info.bzl", "lumesof_archive_paths_info")

# Define the provider for the SQL toolchain information
SqlToolchainInfo = provider(
    "A provider for the SQL toolchain",
    fields = {
        "atlas_binary_path": "Absolute path to the Atlas executable.",
        "pgsql_binary_path": "Absolute path to the Cockroach/Postgres executable.",
        "postgres_root_path": (
            "Absolute path to the root of a relocatable PostgreSQL install " +
            "tree (containing bin/, lib/ and share/), or empty when the CAS " +
            "image does not ship one. PostgreSQL is not a single self-" +
            "contained binary: initdb resolves share/ relative to the " +
            "executable, so the tree root is exposed rather than individual " +
            "binaries."
        ),
    },
)

def _join(*parts):
    """Helper function to join paths properly."""
    cleaned = [p.strip("/") for p in parts if p]
    return "/" + "/".join(cleaned)

def _assert_rel(name, what):
    """Ensure that the name is a relative path."""
    if name.startswith("/"):
        fail("{} must be a relative path inside the CAS dir, got: {}".format(what, name))

def _sql_toolchain_impl(ctx):
    """Implementation of the SQL toolchain."""
    cas_dir = _join(ctx.attr.cas_root, ctx.attr.sha256)

    # Ensure that the binary names are relative paths inside the CAS directory
    _assert_rel(ctx.attr.atlas_binary_name, "atlas_binary_name")
    _assert_rel(ctx.attr.pgsql_binary_name, "pgsql_binary_name")

    # Construct absolute paths to the Atlas and Cockroach binaries
    atlas_path = _join(cas_dir, ctx.attr.atlas_binary_name)
    pgsql_path = _join(cas_dir, ctx.attr.pgsql_binary_name)

    # PostgreSQL is optional: older CAS images do not ship one.
    postgres_root_path = ""
    if ctx.attr.postgres_root_name:
        _assert_rel(ctx.attr.postgres_root_name, "postgres_root_name")
        postgres_root_path = _join(cas_dir, ctx.attr.postgres_root_name)

    # Return the toolchain info with the paths to the binaries and the CAS directory
    toolchain_info = platform_common.ToolchainInfo(
        sqlinfo = SqlToolchainInfo(
            atlas_binary_path = atlas_path,
            pgsql_binary_path = pgsql_path,
            postgres_root_path = postgres_root_path,
        ),
    )
    return [toolchain_info]

sql_toolchain = rule(
    implementation = _sql_toolchain_impl,
    attrs = {
        "cas_root": attr.string(
            default = "/lumesof/build-infra/ro-repos/repo-cas",
            doc = "Root of the Content-Addressable Store.",
        ),
        "sha256": attr.string(
            mandatory = True,
            doc = "SHA256 of the mounted CAS directory that contains both binaries.",
        ),
        "atlas_binary_name": attr.string(
            mandatory = True,
            doc = "Relative path to the Atlas binary inside the CAS dir (e.g. 'atlas_linux_amd64').",
        ),
        "pgsql_binary_name": attr.string(
            mandatory = True,
            doc = "Relative path to the Cockroach/Postgres binary (e.g. 'cockroach/cockroach').",
        ),
        "postgres_root_name": attr.string(
            default = "",
            doc = (
                "Relative path to the root of a relocatable PostgreSQL install " +
                "tree inside the CAS dir (e.g. 'postgres-16.14'), containing " +
                "bin/, lib/ and share/. Optional; empty means the CAS image " +
                "ships no PostgreSQL."
            ),
        ),
    },
)

def sql_archive_paths(
        name,
        sha256,
        atlas_binary_name,
        pgsql_binary_name,
        postgres_root_name = "",
        cas_root = "/lumesof/build-infra/ro-repos/repo-cas",
        visibility = None):
    """Expose SQL toolchain binaries as archive paths metadata."""
    _assert_rel(atlas_binary_name, "atlas_binary_name")
    _assert_rel(pgsql_binary_name, "pgsql_binary_name")

    cas_dir = _join(cas_root, sha256)
    archive_paths = [
        _join(cas_dir, atlas_binary_name),
        _join(cas_dir, pgsql_binary_name),
    ]
    if postgres_root_name:
        _assert_rel(postgres_root_name, "postgres_root_name")
        archive_paths.append(_join(cas_dir, postgres_root_name))

    lumesof_archive_paths_info(
        name = name,
        archive_paths = archive_paths,
        visibility = visibility,
    )
