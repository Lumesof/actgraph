# ActGraph - Getting Started

The supported ActGraph SDK is published by the repository's GitHub Release
workflow. A release contains:

- the `lumectl` Debian package;
- the `actgraph-local-k8s-tools` Debian package;
- the `lumesof-actgraph` Python wheel;
- the `lumesof-dev-env` and `lumesof-sql-toolchain` Debian packages, on the
  apt repository only;
- versioned and `stable` ActGraph control-plane and example OCI images.

Every Debian package except `actgraph-local-k8s-tools` carries the release
version. Ubuntu 24.04 LTS and 26.04 LTS on amd64 are supported.

## 1. Add the Lumesof apt repository

Run on an Ubuntu 24.04 or 26.04 amd64 host:

```bash
curl -fsSL https://us-central1-apt.pkg.dev/doc/repo-signing-key.gpg \
  | sudo gpg --dearmor -o /usr/share/keyrings/lumesof-sdk.gpg
echo "deb [signed-by=/usr/share/keyrings/lumesof-sdk.gpg] https://us-central1-apt.pkg.dev/projects/lumesof-sdk-infra sdk-debian-registry main" \
  | sudo tee /etc/apt/sources.list.d/lumesof-sdk.list
sudo apt-get update
```

## 2. Install the developer environment

```bash
sudo apt-get install -y lumesof-dev-env
sudo usermod -aG docker "$USER"
```

Log out and in again, or run `newgrp docker`, so the Docker group membership
applies to the current shell.

### What lumesof-dev-env installs

- Bazel: bazelisk, installed as `bazel`; the repository's `.bazelversion`
  picks the Bazel release. The package conflicts with and replaces the Ubuntu
  `bazel-bootstrap` package and any `bazel` or `bazelisk` package;
- Ubuntu's C++ compiler and linker (`build-essential`, `lld`). Bazel builds
  the repository's C++ with them;
- the SQL toolchain (`lumesof-sql-toolchain`: Atlas, CockroachDB, PostgreSQL),
  where the repository's Bazel SQL toolchain looks for it;
- `/opt/lumesof/host-rt`, a link to `/lib/x86_64-linux-gnu`. Binaries the
  repository builds load the C runtime through it, so an OCI image carries
  its own copy of that runtime instead of replacing the base image's;
- `lumectl` and `actgraph-local-k8s-tools`;
- Docker (`docker.io`, or `docker-ce` if Docker's repository is configured),
  `git`, `jq`, `socat`, and the development libraries some Python
  dependencies compile against.

`lumesof-sql-toolchain` and `lumectl` carry the same version as
`lumesof-dev-env`; the other packages keep their own versions. Both developer
packages are published only to the apt repository, not attached to the GitHub
Release.

## 3. Clone and build ActGraph

```bash
git clone https://github.com/Lumesof/actgraph.git
cd actgraph
bazel build //...
bazel test //...
```

A release's source is the tag of its version (`git checkout vX.Y.Z`). The
first build compiles gRPC, folly and braft and takes a while; later builds are
incremental.

## 4. Run an example on a local cluster

The repository's README and each example application's README
(`examples/actgraph/`, `lumecode/test_apps/`) show how to bring up a local
cluster with `lumectl` and run the application on it with `bazel run`. The
cluster pulls the `stable` release images from the public SDK registry and
pins them by digest.
