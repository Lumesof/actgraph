"""Exposes a string build setting as a make variable for `py_wheel.version`."""

load("@bazel_skylib//rules:common_settings.bzl", "BuildSettingInfo")

def _is_release_version(value):
    parts = value.split(".")
    return len(parts) == 3 and all([p.isdigit() for p in parts])

def _wheel_version_variable_impl(ctx):
    value = ctx.attr.setting[BuildSettingInfo].value
    if not _is_release_version(value):
        label = ctx.attr.setting.label
        fail("pass --//{}:{}=X.Y.Z to build the wheel (got {})".format(
            label.package,
            label.name,
            repr(value),
        ))
    return [platform_common.TemplateVariableInfo({ctx.attr.variable: value})]

# `py_wheel` names its output file at analysis time, so the version must be
# known then. A workspace status key is read only when the action runs, so it
# cannot set the file name; a build setting can.
wheel_version_variable = rule(
    implementation = _wheel_version_variable_impl,
    attrs = {
        "setting": attr.label(mandatory = True, providers = [BuildSettingInfo]),
        "variable": attr.string(mandatory = True),
    },
)
