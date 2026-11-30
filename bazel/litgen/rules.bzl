"""Rules for generating litgen binding artifacts."""


def _lumesof_litgen_bindings_impl(ctx):
    headers = sorted(ctx.files.headers, key = lambda file: file.path)
    if len(headers) == 0:
        fail("headers must not be empty")

    output_cc = ctx.actions.declare_file(ctx.attr.out_cc)
    output_stub = ctx.actions.declare_file(ctx.attr.out_stub)

    args = ctx.actions.args()
    args.add("--module-name", ctx.attr.module_name)
    args.add("--output-cc", output_cc.path)
    args.add("--output-stub", output_stub.path)
    for header in headers:
        args.add("--header", header.path)

    ctx.actions.run(
        executable = ctx.executable._generator,
        inputs = headers,
        outputs = [output_cc, output_stub],
        arguments = [args],
        tools = [ctx.executable._generator],
        mnemonic = "LumesofLitgenBindings",
        progress_message = "Generating litgen bindings for %s" % ctx.label,
    )

    return [
        DefaultInfo(files = depset([output_cc, output_stub])),
    ]


_lumesof_litgen_bindings = rule(
    implementation = _lumesof_litgen_bindings_impl,
    attrs = {
        "headers": attr.label_list(
            allow_files = [".h", ".hpp", ".hh", ".hxx", ".inc"],
            mandatory = True,
        ),
        "module_name": attr.string(mandatory = True),
        "out_cc": attr.string(mandatory = True),
        "out_stub": attr.string(mandatory = True),
        "_generator": attr.label(
            executable = True,
            cfg = "exec",
            default = Label("//bazel/litgen:litgen_codegen"),
        ),
    },
)


def lumesof_litgen_bindings(
        name,
        headers,
        module_name,
        out_cc = None,
        out_stub = None,
        tags = None,
        visibility = None):
    """Generate litgen pydef (.cc) and stub (.pyi) artifacts from C++ headers.

    Args:
      name: Bazel target name.
      headers: Header labels to feed into litgen.
      module_name: Python module name used for generated binding function naming.
      out_cc: Optional generated C++ output filename (defaults to <name>.litgen.cc).
      out_stub: Optional generated stub output filename (defaults to <name>.litgen.pyi).
      tags: Optional tags list.
      visibility: Optional visibility list.
    """
    cc_name = out_cc if out_cc != None else name + ".litgen.cc"
    stub_name = out_stub if out_stub != None else name + ".litgen.pyi"

    _lumesof_litgen_bindings(
        name = name,
        headers = headers,
        module_name = module_name,
        out_cc = cc_name,
        out_stub = stub_name,
        tags = tags,
        visibility = visibility,
    )
