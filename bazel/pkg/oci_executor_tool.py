import argparse
import os
import stat
import sys
from pathlib import Path

from lumecode.actgraph.runtime.v1.executor.local.ci_slot_label import CI_SLOT_LABEL


# The generated script is a cached build output, so the CI slot cannot be baked
# in: it is derived each time the script runs, by the same rule as
# `ci_slot_label.ciSlot()` -- `LUMESOF_CI_SLOT` if set, else the path segment
# after `output-bases/` in `TEST_TMPDIR`, else in the working directory.
# `oci_executor_tool_test` holds the two to the same answer.
_CI_SLOT_BASH = r"""
ci_slot_from_path() {
  local slot="" prev="" part
  local -a parts=()
  IFS=/ read -r -a parts <<< "$1"
  for part in ${parts[@]+"${parts[@]}"}; do
    [[ -z "$part" ]] && continue
    if [[ "$prev" == "output-bases" ]]; then
      slot="$part"
    fi
    prev="$part"
  done
  printf '%s' "$slot"
}

ci_slot() {
  local override="${LUMESOF_CI_SLOT:-}"
  override="${override#"${override%%[![:space:]]*}"}"
  override="${override%"${override##*[![:space:]]}"}"
  if [[ -n "$override" ]]; then
    printf '%s' "$override"
    return
  fi
  local slot
  slot="$(ci_slot_from_path "${TEST_TMPDIR:-}")"
  if [[ -z "$slot" ]]; then
    slot="$(ci_slot_from_path "$PWD")"
  fi
  printf '%s' "$slot"
}
"""


def _writeExecutableScript(out_path: Path, image_name: str, digest: str) -> None:
    """Write a self-contained bash script that runs the image by tag (digest sans 'sha256:').

    The container carries the CI-slot label whenever the script runs in a CI
    slot, so the slot's cleanup reclaims it (AGENTS.md, "Docker in tests").
    """
    tag = digest.split(":", 1)[-1]  # strip 'sha256:' if present

    script = f"""#!/usr/bin/env bash
set -euo pipefail

# Optional override: export DOCKER_BIN=podman
DOCKER_BIN="${{DOCKER_BIN:-docker}}"

IMAGE_NAME="{image_name}"
TAG="{tag}"
{_CI_SLOT_BASH}
CI_SLOT_LABEL_ARGS=()
CI_SLOT="$(ci_slot)"
if [[ -n "$CI_SLOT" ]]; then
  CI_SLOT_LABEL_ARGS=(--label "{CI_SLOT_LABEL}=$CI_SLOT")
fi

exec "$DOCKER_BIN" run --pull=never ${{CI_SLOT_LABEL_ARGS[@]+"${{CI_SLOT_LABEL_ARGS[@]}}"}} "${{IMAGE_NAME}}:${{TAG}}" "$@"
"""
    out_path.write_text(script, encoding="utf-8")
    mode = out_path.stat().st_mode
    out_path.chmod(mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Generate an executable script that runs an OCI image by digest."
    )
    parser.add_argument("--image_name", required=True, help='e.g. "localhost/app:dev"')
    parser.add_argument("--digest_file", required=True, help='Path to file with "sha256:..."')
    parser.add_argument("--out", required=True, help="Path to output executable script")

    args = parser.parse_args()
    digest = Path(args.digest_file).read_text(encoding="utf-8").strip()
    if not digest.startswith("sha256:"):
        print(f"ERROR: digest did not look like sha256:... (got: {digest[:32]}...)", file=sys.stderr)
        return 2

    out = Path(args.out)
    out.parent.mkdir(parents=True, exist_ok=True)
    _writeExecutableScript(out, args.image_name, digest)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
