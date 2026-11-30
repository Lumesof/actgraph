load("@rules_cc//cc/common:cc_common.bzl", "cc_common")
load(
    "@rules_cc//cc/private/toolchain_config:cc_toolchain_config_info.bzl",
    "CcToolchainConfigInfo",
)
load("//bazel/archive_paths:archive_paths_info.bzl", "lumesof_archive_paths_info")
load(
    "@bazel_tools//tools/cpp:cc_toolchain_config_lib.bzl",
    "feature",
    "flag_group",
    "flag_set",
    "tool_path",
)
load("@bazel_tools//tools/build_defs/cc:action_names.bzl", "ACTION_NAMES")
load("@rules_cc//cc/toolchains:cc_toolchain.bzl", "cc_toolchain")

def _lumesof_cc_toolchain_config_impl(ctx):

    llvm_path = ctx.attr.clang_bin
    clang_pp_path = ctx.attr.clang_pp_bin
    lld_path = ctx.attr.lld_bin
    llvm_ar_path = ctx.attr.llvm_ar_bin
    llvm_cov_path = ctx.attr.llvm_cov_bin
    llvm_profdata_path = ctx.attr.llvm_profdata_bin
    llvm_nm_path = ctx.attr.llvm_nm_bin
    llvm_objdump_path = ctx.attr.llvm_objdump_bin
    llvm_strip_path = ctx.attr.llvm_strip_bin

    # Define tool_paths using canonical names and execution paths.
    # This list maps Bazel's internal tool names to their actual binary paths.
    tool_paths = [
            tool_path(name = "ar", path = llvm_ar_path),
            tool_path(name = "clang", path = llvm_path),
            tool_path(name = "clang++", path = clang_pp_path),
            tool_path(name = "ld", path = lld_path),
            tool_path(name = "llvm-cov", path = llvm_cov_path),
            tool_path(name = "llvm-profdata", path = llvm_profdata_path),
            tool_path(name = "nm", path = llvm_nm_path),
            tool_path(name = "objdump", path = llvm_objdump_path),
            tool_path(name = "strip", path = llvm_strip_path),
            tool_path(name = "gcc", path = llvm_path),
            tool_path(name = "g++", path = clang_pp_path),
            tool_path(name = "cpp", path = llvm_path),
        ]

    sysroot_path = ctx.attr.sysroot
    include_paths = []
    for f in ctx.attr.include_paths:
        include_paths.append(f)

    sys_include_paths = ctx.attr.sys_include_paths
    sys_include_flags = []
    for f in ctx.attr.sys_include_paths:
        sys_include_flags.append("-isystem")
        sys_include_flags.append(f)

    lib_path_flags = []
    for f in ctx.attr.lib_search_paths:
        lib_path_flags.append("-L")
        lib_path_flags.append(f)

    rpath_flags = []
    for p in ctx.attr.lib_search_paths:
        rpath_flags.append("-Wl,-rpath=" + p)

    return [cc_common.create_cc_toolchain_config_info(
        ctx = ctx,
        toolchain_identifier = "llvm_19_1_7",
        host_system_name = "x86_64-lumesof-linux",
        target_cpu = ctx.attr.target_cpu,
        target_libc = ctx.attr.target_libc,
        target_system_name = "x86_64-lumesof-linux",
        compiler = "clang",
        tool_paths = tool_paths,
        cxx_builtin_include_directories = include_paths + sys_include_paths,
        
        features = [
            feature(
                name = "cpp_std_20",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.cpp_compile,
                            ACTION_NAMES.cpp_module_codegen,
                            ACTION_NAMES.cpp_module_compile,
                        ],
                        flag_groups = [
                            flag_group(flags = ["-std=c++20"]),
                        ],
                    ),
                ],
            ),
            feature(
                name = "production_compile_flags",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.c_compile,
                            ACTION_NAMES.cpp_compile,
                            ACTION_NAMES.cpp_module_codegen,
                            ACTION_NAMES.cpp_module_compile,
                        ],
                        flag_groups = [
                            flag_group(flags = ["-fPIC", "-O3"]),
                        ],
                    ),
                ],
            ),
            feature(
                name = "debug_compile_flags",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.c_compile,
                            ACTION_NAMES.cpp_compile,
                            ACTION_NAMES.cpp_module_codegen,
                            ACTION_NAMES.cpp_module_compile,
                        ],
                        flag_groups = [
                            flag_group(flags = ["-fPIC", "-g"]),
                        ],
                    ),
                ],
            ),
            # This is the crucial feature for linker flags
            feature(
                name = "lumesof_linker_flags_combined",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.cpp_link_executable,
                            ACTION_NAMES.cpp_link_dynamic_library,
                            ACTION_NAMES.cpp_link_nodeps_dynamic_library,
                        ],
                        flag_groups = [
                            flag_group(flags = [
                                "-fuse-ld=lld",
                                "-Wl,--dynamic-linker=" + sysroot_path + "/lib/x86_64-linux-gnu/ld-linux-x86-64.so.2",
                            ] + lib_path_flags + rpath_flags + [
                                "-lc++",
                                "-lc++abi",
                            ]),
                        ],
                    ),
                ],
            ),
            feature(
                name = "sysroot",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.c_compile,
                            ACTION_NAMES.cpp_compile,
                            ACTION_NAMES.cpp_module_codegen,
                            ACTION_NAMES.cpp_module_compile,
                            ACTION_NAMES.cpp_link_executable,
                            ACTION_NAMES.cpp_link_dynamic_library,
                            ACTION_NAMES.cpp_link_nodeps_dynamic_library,
                            ACTION_NAMES.assemble,
                            ACTION_NAMES.preprocess_assemble,
                        ],
                        flag_groups = [
                            flag_group(flags = ["--sysroot=" + sysroot_path]),
                        ],
                    ),
                ],
            ),
            feature(
                name = "libcxx_compile_support",
                enabled = True,
                flag_sets = [
                    flag_set(
                        actions = [
                            ACTION_NAMES.cpp_compile,
                            ACTION_NAMES.cpp_module_codegen,
                            ACTION_NAMES.cpp_module_compile,
                        ],
                        flag_groups = [
                            flag_group(flags = [
                                "-stdlib=libc++",
                            ] + sys_include_flags),
                        ],
                    ),
                ],
            ),
        ],
    )
]

lumesof_cc_toolchain_config = rule(
    implementation = _lumesof_cc_toolchain_config_impl,
    attrs = {
        "clang_bin": attr.string(mandatory = True),
        "clang_pp_bin": attr.string(mandatory = True),
        "lld_bin": attr.string(mandatory = True),
        "llvm_ar_bin": attr.string(mandatory = True),
        "llvm_cov_bin": attr.string(mandatory = True),
        "llvm_profdata_bin": attr.string(mandatory = True),
        "llvm_nm_bin": attr.string(mandatory = True),
        "llvm_objdump_bin": attr.string(mandatory = True),
        "llvm_strip_bin": attr.string(mandatory = True),
        "target_cpu": attr.string(mandatory = True),
        "target_libc": attr.string(mandatory = True),
        "sysroot": attr.string(mandatory = True),
        "include_paths": attr.string_list(mandatory = False),
        "sys_include_paths": attr.string_list(mandatory = False),
        "lib_search_paths": attr.string_list(mandatory = False),
    },
    provides = [CcToolchainConfigInfo],
)

def _derive_archive_lib_search_paths(lib_search_paths, sysroot_path):
    archive_paths = []
    lib_root = sysroot_path + "/lib"

    for path in lib_search_paths:
        # Keep `/lib` in linker search paths, but exclude it from the archived
        # runtime closure. On usr-merged distros (e.g., jammy/noble), `/lib` is
        # a symlink to `usr/lib`; archiving both the symlink root and the
        # descendant lib trees creates conflicting payload entries.
        if path == lib_root:
            # The sysroot's linker scripts may still reference `/lib64/...`,
            # which resolves through `lib64 -> usr/lib64`, so keep that narrow
            # closure even though `/lib` itself is excluded from the package.
            archive_paths.append(sysroot_path + "/lib64")
            archive_paths.append(sysroot_path + "/usr/lib64")
            continue

        archive_paths.append(path)

    return archive_paths

def lumesof_cc_toolchain(
        name,
        llvm_id,
        llvm_sha256,
        sysroot_id,
        sysroot_sha256,
        cas_root = "/lumesof/build-infra/ro-repos/repo-cas"):
    """ Lumesof C++ Toolchain Instantiation

    Args:
        name: Name of the toolchain
        llvm_id: Identifier that identifies the LLVM dist. E.g., llvm_19.1.7
        llvm_sha256: Sha256 hash of the LLVM CAS image
        sysroot_id:: Identifier for the sysroot. E.g., lubuntu_sysroot_2025-07-28
        sysroot_sha256: Sha256 hash of the sysroot CAS image
        cas_root: CAS root. For Lubuntu, this should be "/lumesof/build-infra/ro-repos/repo-cas"
    """
    llvm_path = "/".join([cas_root, llvm_sha256])
    sysroot_path = "/".join([cas_root, sysroot_sha256])

    toolchain_identifier = "lubuntu_x86-64_" + llvm_id + "_" + sysroot_id
    config_name = name + "_config"
    archive_paths_name = name + "_archive_paths"
    build_archive_paths_name = name + "_build_archive_paths"
    dev_archive_paths_name = name + "_dev_archive_paths"
    all_bin = name + "_all_bin"

    lib_search_paths = [
        sysroot_path + "/lib",
        sysroot_path + "/lib/x86_64-linux-gnu",
        sysroot_path + "/usr/lib",
        sysroot_path + "/usr/lib/gcc/x86_64-linux-gnu/13",
        sysroot_path + "/usr/lib/x86_64-linux-gnu",
        sysroot_path + "/usr/local/lib",
        llvm_path + "/lib",
        llvm_path + "/lib/clang/19/lib/linux",
        llvm_path + "/lib/clang/19/lib/linux/x86_64",
    ]

    archive_lib_search_paths = _derive_archive_lib_search_paths(
        lib_search_paths = lib_search_paths,
        sysroot_path = sysroot_path,
    )
    # Keep the build-time archive disjoint from the runtime library archive so
    # consumers can package the groups independently without duplicate files.
    # The compiler binaries and header roots belong here; the runtime and
    # linker-side trees stay in `archive_lib_search_paths`.
    build_archive_paths = [
        llvm_path + "/bin",
        llvm_path + "/include/c++/v1",
        sysroot_path + "/usr/include",
        sysroot_path + "/usr/local/include",
    ]

    native.filegroup(
        name = all_bin,
    )

    lumesof_cc_toolchain_config(
        name = config_name,
        clang_bin = llvm_path + "/bin/clang",
        clang_pp_bin = llvm_path + "/bin/clang++",
        lld_bin = llvm_path + "/bin/lld",
        llvm_ar_bin = llvm_path + "/bin/llvm-ar",
        llvm_cov_bin = llvm_path + "/bin/llvm-cov",
        llvm_profdata_bin = llvm_path + "/bin/llvm-profdata",
        llvm_nm_bin = llvm_path + "/bin/llvm-nm",
        llvm_objdump_bin = llvm_path + "/bin/llvm-objdump",
        llvm_strip_bin = llvm_path + "/bin/llvm-strip",
        sysroot = sysroot_path,
        include_paths = [],
        sys_include_paths = [
            llvm_path + "/include/c++/v1",
            llvm_path + "/include/c++/v1/x86_64-linux-gnu",
            llvm_path + "/lib/clang/19/include",
            llvm_path + "/lib/clang/19/include/sanitizer",
            sysroot_path + "/usr/include",
            sysroot_path + "/usr/include/asm",
            sysroot_path + "/usr/include/bits",
            sysroot_path + "/usr/include/linux",
            sysroot_path + "/usr/include/sys",
            sysroot_path + "/usr/include/x86_64-linux-gnu",
            sysroot_path + "/usr/local/include",
        ],
        lib_search_paths = lib_search_paths,
        target_cpu = "x86_64",
        target_libc = "glibc",
    )

    lumesof_archive_paths_info(
        name = archive_paths_name,
        archive_paths = archive_lib_search_paths,
        visibility = ["//visibility:public"],
    )

    lumesof_archive_paths_info(
        name = build_archive_paths_name,
        archive_paths = build_archive_paths,
        visibility = ["//visibility:public"],
    )

    # Keep the legacy target name as an alias for downstream consumers that may
    # already reference `<toolchain>_dev_archive_paths`.
    native.alias(
        name = dev_archive_paths_name,
        actual = ":" + build_archive_paths_name,
        visibility = ["//visibility:public"],
    )

    cc_toolchain(
        name = name,
        toolchain_identifier = toolchain_identifier,
        toolchain_config = ":" + config_name,
        all_files = all_bin,
        compiler_files = all_bin,
        linker_files = all_bin,
        dwp_files = all_bin,
        objcopy_files = all_bin,
        strip_files = all_bin,
        exec_compatible_with = [
            "@platforms//os:linux",
            "@platforms//cpu:x86_64",
        ],
        # Target platform compatibility (what this toolchain can build for)
        target_compatible_with = [
            "@platforms//os:linux",
            "@platforms//cpu:x86_64",
        ],
        features = [
            "cpp_std_20",
            "production_compile_flags",
            "sysroot",
            "libcxx_support",
            "lumesof_linker_flags_combined",
        ],
    )

