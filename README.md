# ActGraph

ActGraph runs graphs of operators on a Kubernetes cluster. This repository
holds the ActGraph runtime and security controller, the ActGraph SDK
(`lumesof.actgraph`), `lumectl` with its GKE, kubeconfig and local cluster
providers, the example applications, the Bazel rules they are built with
(`bazel/`), and their tests.

## Set up a build host

Ubuntu 24.04 LTS or 26.04 LTS on amd64. Add the Lumesof apt repository and
install the developer environment, as
[Getting started](docs/actgraph/GETTING_STARTED.md) describes:

```bash
sudo apt-get install -y lumesof-dev-env
sudo usermod -aG docker "$USER"   # then log out and in again
```

`lumesof-dev-env` installs Bazel (through bazelisk, which picks the version in
`.bazelversion`), Ubuntu's C++ compiler and linker, the SQL toolchain, Docker,
`lumectl` and the local Kubernetes tools.

## Build and test

```bash
bazel build //...
bazel test //...
```

## Run the examples

The example applications live in `examples/actgraph/` and
`lumecode/test_apps/`; each one's README shows how to build its operator images
and run it on a local or managed cluster with `bazel run`.

## Documentation

- [Getting started](docs/actgraph/GETTING_STARTED.md)
- [Writing an ActGraph application](docs/actgraph/WRITING_AN_ACTGRAPH_APPLICATION.md)
- [API reference](docs/actgraph/API_REFERENCE.md)
- [Architecture](docs/actgraph/ARCHITECTURE.md)

## Layout

| Path | What it is |
|------|------------|
| `lumesof/` | The public SDK: `import lumesof.actgraph`, `import lumesof.pylib` |
| `examples/actgraph/`, `lumecode/test_apps/` | Example applications and their tests |
| `lumecode/actgraph/` | The ActGraph runtime, security controller, `lumectl` and its cluster providers |
| `lumecode/` (rest) | Modules the SDK, the runtime and the apps are built from. Import only `lumesof.actgraph` and `lumesof.pylib`; `lumecode` modules may move or change without notice. |
| `bazel/` | Bazel rules: operators and graphs (`bazel/lore`), Python, packaging, toolchains |
| `third_party/` | Patches for third-party dependencies |

## Contributing and security

See [CONTRIBUTING.md](CONTRIBUTING.md) and [SECURITY.md](SECURITY.md).
