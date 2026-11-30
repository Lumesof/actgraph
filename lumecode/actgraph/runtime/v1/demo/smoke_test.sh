#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../../../../.." && pwd)"  # lumesof/
APP_SMOKE_WRAPPER="${REPO_ROOT}/lumecode/test_apps/smoke_test/even_odd/launch_test.sh"

exec "${APP_SMOKE_WRAPPER}" "$@"
