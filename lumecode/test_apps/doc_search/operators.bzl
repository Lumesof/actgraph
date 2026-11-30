"""One doc_search operator: its library, its own lock, its binary, its image and the image's test loader."""

load("@rules_oci//oci:defs.bzl", "oci_load")
load("//bazel/pkg:rules.bzl", "lumesof_oci_image")
load(
    "//bazel/python:rules.bzl",
    "lumesof_pip_install",
    "lumesof_py_binary",
    "lumesof_py_library",
    "lumesof_req_lock",
)

def doc_search_operator(name, lumesof_deps = [], std_deps = []):
    """Declares the targets of the operator whose source is `<name>.py`.

    `<name>_lib`, `<name>_requirements` (its lock, committed as
    `<name>_requirements.lock` and checked by `<name>_requirements_lock_check`),
    `<name>` (the binary), `<name>_image`, and `<name>_test_load`, which loads
    the image untagged for the shape test: the test reads the image id from the
    load's output, so no host-global tag that another CI slot could overwrite
    stands between the load and the push.

    Args:
        name: the operator module's name, without `.py`.
        lumesof_deps: the app's libraries the operator imports, besides the SDK and the protos.
        std_deps: other non-Lumesof-library targets the operator imports (the generated ORM).
    """
    src = name + ".py"
    lumesof_py_library(
        name = name + "_lib",
        srcs = [src],
        requirements = [":requirements.txt"],
        lumesof_deps = ["//lumesof:actgraph_lib"] + lumesof_deps,
        std_deps = [":doc_search_py_pb2"] + std_deps,
    )
    lockfile = name + "_requirements.lock"
    lumesof_req_lock(
        name = name + "_requirements",
        lockfile = lockfile,
        requirements = [":" + name + "_lib"],
        tags = ["manual"],
    )
    lumesof_pip_install(
        name = name + "_site_packages",
        lockfile = lockfile,
        tags = ["manual"],
    )
    lumesof_py_binary(
        name = name,
        srcs = [src],
        main = src,
        lumesof_deps = [":" + name + "_lib"],
        pip_install = ":" + name + "_site_packages",
    )
    lumesof_oci_image(
        name = name + "_image",
        binary = ":" + name,
    )
    # No repo tags: `oci_load` requires the file, and an empty one loads the image untagged.
    native.genrule(
        name = name + "_test_repo_tags",
        outs = [name + "_test_repo_tags.txt"],
        cmd = "touch $@",
    )
    oci_load(
        name = name + "_test_load",
        image = ":" + name + "_image",
        repo_tags = ":" + name + "_test_repo_tags",
    )
