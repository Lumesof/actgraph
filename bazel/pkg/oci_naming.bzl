"""Pure naming helpers for lumesof_oci_image_publish repository paths.

The repository file written by `lumesof_oci_image_publish` has the form
`<registry repo prefix>/<path>`. The prefix comes from build settings; this
file owns how `<path>` is chosen and which explicit values are accepted.
"""

_LOWER_ALNUM = "abcdefghijklmnopqrstuvwxyz0123456789"
_SEPARATOR_CHARS = "_-"

def _character_runs(value):
    """Splits a non-empty string into maximal runs of alnum / non-alnum characters."""
    runs = []
    current = ""
    current_is_alnum = None
    for ch in value.elems():
        is_alnum = ch in _LOWER_ALNUM
        if current and is_alnum != current_is_alnum:
            runs.append(current)
            current = ""
        current += ch
        current_is_alnum = is_alnum
    if current:
        runs.append(current)
    return runs

def oci_repository_name_error(value):
    """Validates an explicit OCI repository name.

    The accepted shape is the OCI distribution path-component grammar without
    dots: one or more `[a-z0-9]+` segments joined by separators, where a
    separator is exactly `_`, exactly `__`, or one or more `-`.

    Args:
      value: The candidate repository name (the final path segment appended
        to the registry repo prefix).

    Returns:
      An error string naming the value and the broken rule, or None when the
      value is acceptable.
    """
    if type(value) != "string":
        return "repository_name %r must be a string" % (value,)
    if not value:
        return "repository_name %r must not be empty" % value
    if "/" in value:
        return ("repository_name %r must not contain '/': absolute or " +
                "registry-qualified names are not allowed; the registry " +
                "prefix comes from //bazel/pkg:oci_dev_repo or " +
                "//bazel/pkg:oci_prod_repo") % value
    if ":" in value:
        return "repository_name %r must not contain ':' (no tags or ports)" % value
    if "." in value:
        return ("repository_name %r must not contain '.' (registry hosts " +
                "contain dots; repository names do not)") % value
    if value.lower() != value:
        return "repository_name %r must not contain uppercase letters" % value
    runs = _character_runs(value)
    for run in runs:
        if run[0] in _LOWER_ALNUM:
            continue
        for ch in run.elems():
            if ch not in _SEPARATOR_CHARS:
                return ("repository_name %r contains %r; allowed characters " +
                        "are a-z, 0-9, '_' and '-'") % (value, ch)
    if runs[0][0] not in _LOWER_ALNUM:
        return ("repository_name %r must start with a lowercase letter or " +
                "digit, not %r") % (value, runs[0])
    if runs[-1][0] not in _LOWER_ALNUM:
        return ("repository_name %r must end with a lowercase letter or " +
                "digit, not %r") % (value, runs[-1])
    for run in runs:
        if run[0] in _LOWER_ALNUM:
            continue
        if run != "_" and run != "__" and run.replace("-", "") != "":
            return ("repository_name %r has separator %r; a separator " +
                    "between letters or digits must be exactly '_', exactly " +
                    "'__', or one or more '-'") % (value, run)
    return None

def oci_image_label_error(image_label):
    """Checks that a path-style or repository image label names its target.

    The derived repository path uses the text after the last ':' of the label.
    Two string forms lack a ':' and would derive a wrong path, so they are
    rejected:

    - a label containing '/' but no ':', such as `//pkg/foo` (shorthand for
      `//pkg/foo:foo`), which would derive `//pkg/foo` instead of `foo`;
    - a label starting with '@' but containing no ':', such as `@repo` or
      `@repo//pkg/img`.

    A bare name such as `img` is accepted: in a BUILD attribute it is the
    relative label `:img`, and the text after the last ':' (the whole string)
    is already the target name. Any label containing ':' is accepted,
    including every `Label(...)`.

    Args:
      image_label: The image label as given to the macro.

    Returns:
      An error string naming the label and suggesting the explicit form, or
      None when the label is acceptable.
    """
    label = str(image_label)
    if ":" in label:
        return None
    if label.startswith("@"):
        return ("image label %r has no ':target' part; write the explicit " +
                "form @repo//<pkg>:<target> so the derived repository name " +
                "uses the image target name") % label
    if "/" in label:
        return ("image label %r has no ':target' part; pass the explicit " +
                "form (for example %r) so the derived repository name uses " +
                "the image target name") % (label, "%s:%s" % (label, label.split("/")[-1]))
    return None

def oci_repository_path(package_name, image_label, repository_name = None):
    """Returns the repository path written after the registry repo prefix.

    Args:
      package_name: The Bazel package of the publish target, e.g.
        `native.package_name()`.
      image_label: The image label as given to the macro (`:name` or a full
        label); only its target name is used for the derived path.
      repository_name: Optional explicit override. When set it is returned
        verbatim after validation.

    Returns:
      The repository path string.
    """
    if repository_name != None:
        error = oci_repository_name_error(repository_name)
        if error != None:
            fail(error)
        return repository_name
    error = oci_image_label_error(image_label)
    if error != None:
        fail(error)
    return package_name.replace("/", "-") + "-" + str(image_label).split(":")[-1]
