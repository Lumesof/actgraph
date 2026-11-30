"""Unit tests for //bazel/pkg:oci_naming.bzl."""

load("@bazel_skylib//lib:unittest.bzl", "asserts", "unittest")
load("//bazel/pkg:oci_naming.bzl", "oci_image_label_error", "oci_repository_name_error", "oci_repository_path")

# The repository names pinned by explicit `repository_name` overrides. Every
# one must pass validation, or the BUILD file that pins it fails to load.
_PINNED_NAMES = [
    "lumecode-apps-scatter_gather_smoketest-entrypoint_operator_image",
    "lumecode-apps-scatter_gather_smoketest-lcm_calculator_operator_image",
    "lumecode-apps-scatter_gather_smoketest-gcd_calculator_operator_image",
    "lumecode-apps-scatter_gather_smoketest-product_calculator_operator_image",
    "lumecode-example_app-server_oci_image",
    "lumecode-example_app-cc-hello_server_oci_image",
    "services-otel_collector-otelcol_image",
    "services-vm_waker-vm_waker_server_pkg",
    "lumecode-lumeflow-security_controller-security_controller_oci_image",
    "lumecode-lumeflow-scope_credential_provider-scope_credential_provider_image",
    "lumecode-lumeflow-scope_credential_provider-api-scp_api_image",
    "lumecode-lumeflow-connection_gateway-cloud_connection_image",
    "lumecode-lumeflow-connection_gateway-gateway-gateway_image",
    "lumecode-lumeflow-runtime-v1-config_query_server-config_query_server_oci_image",
    "lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image",
    "lumecode-lumeflow-runtime-v1-executor-executor_control_oci_image",
    "lumecode-lumeflow-runtime-v1-opnet-opnet_server_substrate_oci_image",
    "lumecode-lumeflow-runtime-v1-opnet-braft_opnet-braft_substrate_main_oci_image",
    "lumecode-lumeflow-runtime-v1-opnet-braft_opnet-sidecar-braft_opnet_sidecar_oci_image",
    "lumecode-lumeflow-runtime-v1-operator-ping_pong_operator_image",
    "lumecode-lumeflow-runtime-v1-operator-even_odd_sync_sorter_operator_image",
    "lumecode-lumeflow-runtime-v1-operator-even_odd_sync_verifier_operator_image",
    "lumecode-lumeflow-runtime-v1-operator-even_odd_async_sorter_operator_image",
    "lumecode-lumeflow-runtime-v1-operator-even_odd_async_evaluator_operator_image",
]

def _derived_path_nested_package_test_impl(ctx):
    env = unittest.begin(ctx)
    asserts.equals(
        env,
        "lumecode-lumesof-lore-v1-runtime-lore_v1_service_image",
        oci_repository_path("lumecode/lumesof/lore/v1/runtime", ":lore_v1_service_image"),
    )
    return unittest.end(env)

derived_path_nested_package_test = unittest.make(_derived_path_nested_package_test_impl)

def _derived_path_label_forms_test_impl(ctx):
    env = unittest.begin(ctx)
    expected = "lumecode-service_src-vm_waker-vm_waker_server_pkg"
    asserts.equals(env, expected, oci_repository_path("lumecode/service_src/vm_waker", ":vm_waker_server_pkg"))
    asserts.equals(env, expected, oci_repository_path("lumecode/service_src/vm_waker", "//lumecode/service_src/vm_waker:vm_waker_server_pkg"))
    asserts.equals(env, expected, oci_repository_path("lumecode/service_src/vm_waker", "@@//lumecode/service_src/vm_waker:vm_waker_server_pkg"))
    asserts.equals(env, expected, oci_repository_path("lumecode/service_src/vm_waker", Label("//lumecode/service_src/vm_waker:vm_waker_server_pkg")))
    asserts.equals(env, expected, oci_repository_path("lumecode/service_src/vm_waker", ":vm_waker_server_pkg", None))
    return unittest.end(env)

derived_path_label_forms_test = unittest.make(_derived_path_label_forms_test_impl)

def _override_returned_verbatim_test_impl(ctx):
    env = unittest.begin(ctx)
    asserts.equals(
        env,
        "lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image",
        oci_repository_path(
            "lumecode/actgraph/runtime/v1/flow_server",
            ":flow_server_oci_image",
            "lumecode-lumeflow-runtime-v1-flow_server-flow_server_oci_image",
        ),
    )
    asserts.equals(env, "0abc_def-9", oci_repository_path("some/pkg", ":img", "0abc_def-9"))
    asserts.equals(env, "a--b", oci_repository_path("some/pkg", ":img", "a--b"))
    asserts.equals(env, "a__b", oci_repository_path("some/pkg", ":img", "a__b"))
    asserts.equals(env, None, oci_repository_name_error("a---b"))
    asserts.equals(env, None, oci_repository_name_error("a_b-c__d"))
    asserts.equals(env, None, oci_repository_name_error("x"))
    return unittest.end(env)

override_returned_verbatim_test = unittest.make(_override_returned_verbatim_test_impl)

def _pinned_names_valid_test_impl(ctx):
    env = unittest.begin(ctx)
    asserts.equals(env, 24, len(_PINNED_NAMES))
    for value in _PINNED_NAMES:
        asserts.equals(env, None, oci_repository_name_error(value), "pinned name %r" % value)
    return unittest.end(env)

pinned_names_valid_test = unittest.make(_pinned_names_valid_test_impl)

def _invalid_names_rejected_test_impl(ctx):
    env = unittest.begin(ctx)
    cases = {
        "": "must not be empty",
        "/abs": "must not contain '/'",
        "us-central1-docker.pkg.dev/x/y": "must not contain '/'",
        "us-central1-docker.pkg.dev": "must not contain '.'",
        "a:b": "must not contain ':'",
        "Upper": "uppercase",
        "has.dot": "must not contain '.'",
        "-leading": "must start with a lowercase letter or digit",
        "_leading": "must start with a lowercase letter or digit",
        "foo-": "must end with a lowercase letter or digit",
        "foo_": "must end with a lowercase letter or digit",
        "a_-b": 'has separator "_-"',
        "a___b": 'has separator "___"',
        "sp ace": "allowed characters",
        "plus+sign": "allowed characters",
    }
    for value, rule in cases.items():
        error = oci_repository_name_error(value)
        asserts.true(env, error != None, "expected %r to be rejected" % value)
        if error != None:
            asserts.true(env, rule in error, "error for %r should mention %r, got %r" % (value, rule, error))
            asserts.true(env, repr(value) in error, "error for %r should name the value, got %r" % (value, error))
    asserts.true(env, oci_repository_name_error(None) != None, "None must be rejected")
    return unittest.end(env)

invalid_names_rejected_test = unittest.make(_invalid_names_rejected_test_impl)

def _image_label_guard_test_impl(ctx):
    env = unittest.begin(ctx)
    for label in [":img", "img", "//lumecode/service_src/vm_waker:vm_waker_server_pkg", Label("//lumecode/service_src/vm_waker:vm_waker_server_pkg")]:
        asserts.equals(env, None, oci_image_label_error(label), "label %r" % (label,))
    for label in ["//lumecode/service_src/vm_waker", "@repo//pkg/img", "@repo"]:
        error = oci_image_label_error(label)
        asserts.true(env, error != None, "expected shorthand label %r to be rejected" % label)
        if error != None:
            asserts.true(env, repr(label) in error, "error for %r should name the label, got %r" % (label, error))
            asserts.true(env, "':target'" in error, "error for %r should ask for ':target', got %r" % (label, error))

    # The suggestion appends ':<last path segment>' to the path form; it is
    # never a doubled bare name such as 'vm_waker:vm_waker' or '@repo:@repo'.
    error = oci_image_label_error("//lumecode/service_src/vm_waker") or ""
    asserts.true(env, repr("//lumecode/service_src/vm_waker:vm_waker") in error, "suggestion should be '//lumecode/service_src/vm_waker:vm_waker', got %r" % error)
    asserts.true(env, ":vm_waker" in error, "suggestion should contain ':vm_waker', got %r" % error)
    asserts.false(env, repr("vm_waker:vm_waker") in error, "suggestion must not be the doubled bare name, got %r" % error)
    error = oci_image_label_error("@repo") or ""
    asserts.true(env, "@repo//<pkg>:<target>" in error, "@repo error should ask for @repo//<pkg>:<target>, got %r" % error)
    asserts.false(env, "@repo:@repo" in error, "@repo error must not suggest '@repo:@repo', got %r" % error)
    return unittest.end(env)

image_label_guard_test = unittest.make(_image_label_guard_test_impl)

def oci_naming_test_suite(name):
    """Instantiates every oci_naming unit test, each as a named target, under one test_suite."""
    cases = {
        "derived_path_nested_package": derived_path_nested_package_test,
        "derived_path_label_forms": derived_path_label_forms_test,
        "override_returned_verbatim": override_returned_verbatim_test,
        "pinned_names_valid": pinned_names_valid_test,
        "invalid_names_rejected": invalid_names_rejected_test,
        "image_label_guard": image_label_guard_test,
    }
    tests = []
    for case_name, rule in cases.items():
        test_name = "%s_%s" % (name, case_name)
        rule(name = test_name)
        tests.append(":" + test_name)
    native.test_suite(name = name, tests = tests)
